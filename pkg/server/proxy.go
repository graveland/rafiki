// SPDX-License-Identifier: Apache-2.0

package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"go.graveland.dev/rafiki/internal/providerhttp"
	"go.graveland.dev/rafiki/pkg/anthropicreq"
	"go.graveland.dev/rafiki/pkg/capture"
	"go.graveland.dev/rafiki/pkg/claudethread"
	"go.graveland.dev/rafiki/pkg/compactops"
	"go.graveland.dev/rafiki/pkg/conv"
	"go.graveland.dev/rafiki/pkg/errclass"
	"go.graveland.dev/rafiki/pkg/prefixpart"
	"go.graveland.dev/rafiki/pkg/providers"
	"go.graveland.dev/rafiki/pkg/quota"
	"go.graveland.dev/rafiki/pkg/rawtrace"
	"go.graveland.dev/rafiki/pkg/routing"
)

type proxyStore interface {
	EnsureConversationByExternalRef(ctx context.Context, ref capture.ConversationRef) (string, error)
	ResolveThreadConversation(ctx context.Context, ref capture.ConversationRef, threadID string) (string, error)
	ThreadOfPredecessorInSession(ctx context.Context, session, prevMessageID string) (string, error)
	InsertTurnIntent(ctx context.Context, t capture.TurnIntent) (turnID string, createdAt time.Time, err error)
	CompleteTurn(ctx context.Context, r capture.TurnResult) error
	CompleteCapturedTurn(ctx context.Context, c capture.TurnCompletion) error
	FailTurn(ctx context.Context, turnID string, createdAt time.Time, errMsg string) error
	FailCompletedTurn(ctx context.Context, r capture.TurnResult, errMsg string) error
	DecomposeRequest(ctx context.Context, convID, turnID string, createdAt time.Time, prefixKey string, req *anthropicreq.Request, prevMessageID string) (headID string, err error)
	RecordThread(ctx context.Context, session, convID, turnID string, createdAt time.Time, prevMessageID, ownMessageID string, isSubagent bool) error
	ConversationTokens(ctx context.Context, convID string) ([]capture.ModelTokens, error)
	MessagesSince(ctx context.Context, convID string, since time.Time) ([]*conv.Node, error)
}

// rawTraceRecorder is the one method the proxy needs from
// *rawtrace.RawTraceStore, extracted so the four uncovered failure paths can
// be pinned by a test. Insert is best-effort and returns nil on failure.
type rawTraceRecorder interface {
	Insert(ctx context.Context, r rawtrace.RawHTTPRequest) error
}

type MessagesProxy struct {
	store       proxyStore
	auth        Authenticator // nil → anonymous capture (no owner)
	apiKey      string
	upstreamURL string // e.g. https://api.anthropic.com
	httpClient  *http.Client
	logger      *slog.Logger

	// Fallback (OpenRouter) target, set via setFallback. When orKey is empty
	// (the default) and no resolver is attached, the proxy behaves exactly as
	// primary-only: no breaker consultation, no failover.
	orKey   string
	orURL   string
	breaker *routing.Breaker

	// keyResolver resolves the caller's provider key per request. When nil,
	// apiKey and orKey are used exactly as before.
	keyResolver ProviderKeyResolver
	// breakers is the daemon's per-(provider, key) breaker set; used when a
	// resolver is attached so one user's exhausted key never pins another's.
	breakers *routing.BreakerSet

	// Model resolution (server-owned default + -latest). catalog may be nil
	// (resolution then no-ops and the incoming model is forwarded as-is).
	catalog      *routing.ModelCatalog
	defaultModel string // e.g. "anthropic/haiku-latest"

	// effortCache clamps/strips output_config.effort per model, learned at runtime
	// from provider rejections (never a static snapshot). Empty until a model
	// rejects an effort; see effortRetry.
	effortCache *routing.EffortCache

	metrics *Metrics // optional Prometheus instrumentation

	rawTrace    rawTraceRecorder // nil when no pool configured
	rawTraceAll bool             // record all sessions (RAFIKI_RECORD_REQUESTS=1); else per-session via X-Rafiki-Record-Requests header

	guard *routing.ProviderGuard // nil = disabled (RAFIKI_PROVIDER_GUARD=off)

	quotaStore *quota.Store // nil = no agent database; quota capture disabled

	// threadObserver is told when a captured request belongs to a Claude Code
	// thread other than the session's root, so the daemon can materialize a
	// child record for it. Optional: nil in a proxy with no daemon behind it,
	// which is the client-driven path.
	threadObserver ThreadObserver

	// rateLimitObserver is told when a captured main-thread request is rejected
	// with 429 and when one completes cleanly, so the daemon can auto-resume a
	// claude child whose turn a rate limit killed (see the Controller side,
	// cmd/rafikid's ratelimit_resume.go). Optional; nil on the client-driven
	// path. Calls are gated on cr.on, so a proxy without capture never notifies.
	rateLimitObserver RateLimitObserver

	// routingResolver resolves the routing spec a session's OpenRouter requests
	// must carry (see RoutingResolver). Optional; nil on the client-driven
	// path, which keeps the pre-spec provider-routing behaviour exactly.
	routingResolver RoutingResolver

	// aliasResolver resolves a slash-free model name a client sent through the
	// request owner's model aliases (see ModelAliasResolver). Optional; nil on
	// the client-driven path, which never consults an alias.
	aliasResolver ModelAliasResolver

	// tracer and spanParent instrument the proxy's LLM calls (see
	// SetTracing). Both are inert until wiring calls SetTracing.
	tracer     trace.Tracer
	spanParent SpanParentResolver

	// captureSink receives one CaptureReport per begun capture of a request that
	// declares client tools. Optional; nil on the client-driven path.
	captureSink CaptureSink

	// providerSet is the provider registry, consulted only to map a model id to
	// the id the catalog indexes it under (see catalogIDs). Optional: nil prices
	// by the raw id, exactly as before.
	providerSet *providers.Set
}

// SetMetrics attaches Prometheus instrumentation (optional).
func (p *MessagesProxy) SetMetrics(m *Metrics) { p.metrics = m }

// SetTracing attaches tracing (optional). A nil tp leaves the noop tracer in
// place; a nil resolver leaves chat spans as roots unless the request already
// carries a span.
func (p *MessagesProxy) SetTracing(tp trace.TracerProvider, r SpanParentResolver) {
	if tp != nil {
		p.tracer = tp.Tracer("rafiki.server")
	}
	p.spanParent = r
}

// SetRawTrace enables raw HTTP request/response capture for debug. Pass nil to
// disable (the default).
func (p *MessagesProxy) SetRawTrace(s rawTraceRecorder, recordAll bool) {
	p.rawTrace = s
	p.rawTraceAll = recordAll
}

// ThreadObserver is notified the first time a request is seen for a non-root
// Claude Code thread. Implemented by the daemon's Controller.
type ThreadObserver interface {
	EnsureThreadChild(parentChildID, threadID, conversationID string) error
}

// SetThreadObserver attaches the daemon's child-record synthesizer (optional).
// Written once during daemon startup before any child can exist, the same
// ordering guarantee SetMetrics and SetRawTrace rely on; not synchronized.
func (p *MessagesProxy) SetThreadObserver(o ThreadObserver) { p.threadObserver = o }

// RateLimitObserver is notified of the two upstream verdicts a rate-limit
// auto-resume policy needs: a 429 rejection of a main-thread request, and a
// clean completion of one. session is the X-Rafiki-Session value, which for a
// daemon-spawned child is that child's id (see proxyChildEnv) and for an
// interactive or hand-configured client is an id that resolves to no child —
// implementations must ignore what they cannot resolve. resetAt is the
// best-known time the rejecting limit clears, from the response's reset
// headers; the zero time means unknown.
//
// Implemented by the daemon's Controller.
type RateLimitObserver interface {
	RateLimited(session string, resetAt time.Time)
	TurnSucceeded(session string)
}

// SetRateLimitObserver attaches the daemon's rate-limit auto-resume watch
// (optional). Same startup-once ordering guarantee as SetThreadObserver; not
// synchronized.
func (p *MessagesProxy) SetRateLimitObserver(o RateLimitObserver) { p.rateLimitObserver = o }

// RoutingResolver resolves the routing spec carried by a session's OpenRouter
// requests. sessionID is the X-Rafiki-Session value — for a daemon-spawned
// child that child's id, for an interactive or hand-configured client an id
// that resolves to no child; an empty value is normal, and implementations
// must answer it with their policy-only resolution rather than filter on it
// (the proxy passes the header through verbatim). modelID is the OpenRouter
// model id the request is about to carry.
//
// Implemented by the daemon's Controller.
type RoutingResolver interface {
	RoutingFor(sessionID, modelID string) routing.Spec
}

// SetRoutingResolver attaches the daemon's per-session routing resolver
// (optional). Same startup-once ordering guarantee as SetRateLimitObserver;
// not synchronized.
func (p *MessagesProxy) SetRoutingResolver(o RoutingResolver) { p.routingResolver = o }

// ModelAliasResolver resolves a slash-free model name through the request
// owner's model aliases. ownerUserID is the identity the request's credential
// resolved to (empty for an anonymous caller). model is the raw, slash-free,
// bracket-free string the client sent. A miss — no alias of that name for that
// owner — is ("", false, nil); a hit is the alias's target with the caller's
// spec merged over the target's, rendered base or base[spec]. An error means
// the lookup itself failed (a store outage) and must never be read as a miss.
//
// Implemented by the daemon's Controller.
type ModelAliasResolver interface {
	LookupModelAlias(ctx context.Context, ownerUserID, model string) (target string, ok bool, err error)
}

// SetModelAliasResolver attaches the alias resolver (optional; nil = no
// aliases). Same startup-once ordering guarantee as SetRoutingResolver; not
// synchronized.
func (p *MessagesProxy) SetModelAliasResolver(o ModelAliasResolver) { p.aliasResolver = o }

// SetQuotaStore enables capture of Anthropic's per-account subscription
// rate-limit headers off OAuth-passthrough responses. Pass nil to disable
// (the default) -- a nil store is inert at the call site.
func (p *MessagesProxy) SetQuotaStore(s *quota.Store) { p.quotaStore = s }

// SetProviderGuard attaches the provider cache guard, which ejects an
// OpenRouter provider from routing after it stops serving prompt-cache hits.
// Pass nil to disable (RAFIKI_PROVIDER_GUARD=off); a nil guard is inert at
// every call site.
func (p *MessagesProxy) SetProviderGuard(g *routing.ProviderGuard) { p.guard = g }

// SetProviders attaches the daemon's provider registry, used only to map a
// provider-local model id to the id the catalog indexes it under (see
// catalogIDs). Optional, same startup-once ordering guarantee as
// SetRateLimitObserver, and not synchronized: nil prices by the raw id, which
// is what every client-driven proxy (no providers.toml behind it) still does.
func (p *MessagesProxy) SetProviders(s *providers.Set) { p.providerSet = s }

// latency renders a turn duration for logs, rounded to 100ms.
func latency(d time.Duration) string { return d.Round(100 * time.Millisecond).String() }

// costFields prices a finished turn for the log line, returning slog key/value
// pairs to append: cost_turn (this turn) and cost_total (the conversation so
// far, including this turn). Returns nil when the model has no resolvable list
// price — an unpriced model must log nothing rather than a confident 0.00,
// which would read as "this turn was free".
//
// cost_total is a rollup over the capture store rather than an in-process
// counter, so it stays correct across a daemon restart mid-conversation and
// needs no per-conversation state to evict. The extra indexed aggregate rides
// on the same conv+created_at index the capture path already maintains, runs
// after the client's bytes are already delivered, and is best-effort: a rollup
// failure downgrades the line to cost_turn only rather than losing the log.
//
// The current turn is added on top of the rollup because this runs BEFORE
// CompleteCapturedTurn writes it; reordering those to avoid the addition would
// put a DB write between the stream ending and the operator seeing the line.
func (p *MessagesProxy) costFields(r *http.Request, convID, model string, usage routing.CapturedUsage) []any {
	price, ok := p.pricingFor(model)
	if !ok {
		return nil
	}
	turn := price.CostOfCacheTTL(usage.InputTokens, usage.OutputTokens, usage.CacheReadTokens, usage.CacheCreationTokens, usage.CacheCreation1hTokens).Total
	fields := []any{"cost_turn", fmt.Sprintf("%.6f", turn)}
	if p.store == nil || convID == "" {
		return fields
	}
	// Detached from the request: a client that hung up mid-stream cancelled
	// r.Context(), and the rollup would fail for a reason that has nothing to
	// do with the database.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), 3*time.Second)
	defer cancel()
	prior, err := p.store.ConversationTokens(ctx, convID)
	if err != nil {
		p.logger.WarnContext(r.Context(), "proxy: conversation cost rollup failed", "conversation", convID, "error", err)
		return fields
	}
	total := turn
	for _, m := range prior {
		// Each model prices separately: a conversation that switched models
		// mid-flight cannot be summed and priced once.
		mp, ok := p.pricingFor(m.Model)
		if !ok {
			continue
		}
		total += mp.CostOfCacheTTL(m.InputTokens, m.OutputTokens, m.CacheReadTokens, m.CacheCreationTokens, m.CacheCreation1hTokens).Total
	}
	return append(fields, "cost_total", fmt.Sprintf("%.2f", total))
}

// pricingFor resolves a model id recorded on a turn to its list price, trying
// every catalog id that id may be indexed under (see catalogIDs). ok=false
// when none of them resolves, which costFields renders as no cost fields at
// all rather than a confident 0.00.
func (p *MessagesProxy) pricingFor(model string) (routing.ModelPricing, bool) {
	for _, id := range p.catalogIDs(model) {
		if mp, ok := p.catalog.Pricing(id); ok {
			return mp, true
		}
	}
	return routing.ModelPricing{}, false
}

// catalogIDs lists the catalog ids a recorded model id may be indexed under, in
// the order to try them. A row does not always hold a catalog-shaped id, and a
// missed lookup bills a real-money turn at 0 (costFields then logs nothing, and
// nothing else in the daemon learns what the turn cost).
//
// The candidate list itself is providers.Set.CatalogIDs, which owns the rule:
// the raw id FIRST (so a conversation that failed over BETWEEN provider kinds
// still bills each turn at its own model's rate), then each configured kind's
// rewrite of it, then the rewrite of a provider-QUALIFIED id ("oa/gpt-6.1-sol",
// the string this proxy records once it has resolved a spawn's provider) with
// the prefix stripped. A nil registry has no rewrites, so the raw id is all
// there is.
func (p *MessagesProxy) catalogIDs(model string) []string {
	if p.providerSet == nil {
		return []string{model}
	}
	return p.providerSet.CatalogIDs(model)
}

// cachePct returns the percentage of input tokens served from cache, rounded to
// one decimal place.
func cachePct(u routing.CapturedUsage) float64 {
	total := u.InputTokens + u.CacheReadTokens + u.CacheCreationTokens
	if total == 0 {
		return 0
	}
	return math.Round(float64(u.CacheReadTokens)/float64(total)*1000) / 10
}

// mergeIgnore unions ignore into whatever provider object is already on the
// payload — a routing.ProviderPrefs the spec built, a caller-supplied map, or
// nothing at all — and returns the value to store back. Existing entries are
// preserved and duplicates dropped.
func mergeIgnore(existing any, ignore []string) any {
	out := map[string]any{}
	switch v := existing.(type) {
	case routing.ProviderPrefs:
		if len(v.Only) > 0 {
			out["only"] = v.Only
		}
		ignore = append(ignore, v.Ignore...)
	case map[string]any:
		for k, val := range v {
			out[k] = val
		}
		if prior, ok := v["ignore"].([]any); ok {
			for _, s := range prior {
				if str, ok := s.(string); ok {
					ignore = append(ignore, str)
				}
			}
		}
	}
	seen := map[string]bool{}
	merged := make([]string, 0, len(ignore))
	for _, s := range ignore {
		if !seen[s] {
			seen[s] = true
			merged = append(merged, s)
		}
	}
	sort.Strings(merged)
	out["ignore"] = merged
	return out
}

func NewMessagesProxy(store *capture.CaptureStore, auth Authenticator, apiKey, upstreamURL, defaultModel string, catalog *routing.ModelCatalog, logger *slog.Logger) *MessagesProxy {
	// ResponseHeaderTimeout bounds connect + time-to-first-byte so a hung
	// upstream can't wedge the stream-copy loop forever. It does NOT cap
	// total streaming duration, so legitimate multi-minute SSE conversations
	// are unaffected — unlike http.Client.Timeout, which would cap the whole
	// stream and must not be set here.
	transport := &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		ResponseHeaderTimeout: 60 * time.Second,
	}
	// h2 keepalive: without SendPingTimeout a silently dead upstream TCP
	// connection (NAT/LB drop) leaves the stream-copy Read hanging forever;
	// the client sees a stalled stream with no error. With it, a quiet
	// connection is pinged and torn down in about 40s, surfacing a real read
	// error. Anthropic's SSE ping events reset the timer, so healthy long turns
	// are unaffected. ForceAttemptHTTP2 keeps HTTP/2 negotiated even if a dial
	// or TLS hook is added to this transport later.
	transport.ForceAttemptHTTP2 = true
	transport.HTTP2 = &http.HTTP2Config{SendPingTimeout: 30 * time.Second, PingTimeout: 10 * time.Second}
	httpClient := &http.Client{CheckRedirect: providerhttp.CheckRedirect, Transport: transport}
	p := &MessagesProxy{auth: auth, apiKey: apiKey, upstreamURL: upstreamURL, defaultModel: defaultModel, catalog: catalog, httpClient: httpClient, logger: logger, tracer: noopTracer()}
	if store != nil {
		p.store = store // avoid a typed-nil interface: nil *CaptureStore = capture-less
	}
	p.effortCache = routing.NewEffortCache()
	return p
}

// SetFallback enables OpenRouter failover. Until called, p.breaker is nil and
// ServeHTTP behaves exactly as primary-only (C-2 semantics).
func (p *MessagesProxy) SetFallback(orKey, orURL string, b *routing.Breaker) {
	p.orKey = orKey
	p.orURL = orURL
	p.breaker = b
}

// SetProviderKeyResolver attaches the daemon's per-request provider key
// resolver (optional; nil leaves the fixed apiKey/orKey behaviour unchanged).
func (p *MessagesProxy) SetProviderKeyResolver(r ProviderKeyResolver) {
	p.keyResolver = r
}

// SetBreakers attaches the per-(provider, key) breaker set (optional).
func (p *MessagesProxy) SetBreakers(s *routing.BreakerSet) {
	p.breakers = s
}

// doUpstream forwards req to url with the real key (stripping the
// caller's inbound auth) and the caller's anthropic-version/anthropic-beta
// headers. bearer selects the auth scheme: Anthropic's API takes the key in
// x-api-key, OpenRouter takes it in Authorization: Bearer.
func (p *MessagesProxy) doUpstream(ctx context.Context, url, key, path string, bearer bool, req *anthropicreq.Request, r *http.Request) (*http.Response, error) {
	return p.buildAndDo(ctx, url, key, path, bearer, req, r, false, "")
}

// upstreamRequest is the OpenRouter variant: additionally forwards
// x-session-id (OpenRouter session pinning). A caller-supplied value (e.g.
// sentinel's own session) always wins; otherwise convID (rafiki's own
// conversation id) is used, so OpenRouter-routed traffic that never sets the
// header (Claude Code) still gets a stable, correlatable pin. The Anthropic
// primary never sees this header at all.
func (p *MessagesProxy) upstreamRequest(ctx context.Context, url, key, path string, bearer bool, req *anthropicreq.Request, r *http.Request, convID string) (*http.Response, error) {
	return p.buildAndDo(ctx, url, key, path, bearer, req, r, true, convID)
}

func (p *MessagesProxy) buildAndDo(ctx context.Context, url, key, path string, bearer bool, req *anthropicreq.Request, r *http.Request, forwardSession bool, convID string) (*http.Response, error) {
	// Raw() is the body as it stands: the inbound bytes, or the rewrite that
	// resolveAndAdapt/effortRetry produced.
	up, err := http.NewRequestWithContext(ctx, http.MethodPost, url+path, bytes.NewReader(req.Raw()))
	if err != nil {
		return nil, err
	}
	if forwardSession {
		sid := r.Header.Get("x-session-id")
		if sid == "" {
			sid = convID
		}
		if sid != "" {
			up.Header.Set("x-session-id", sid)
		}
		// OpenRouter app attribution: identify rafiki as the calling app.
		up.Header.Set("X-OpenRouter-Title", "rafiki")
		src := r.Header.Get("X-Rafiki-Source")
		if src == "rafiki-claude" || src == "fundi" {
			up.Header.Set("X-OpenRouter-Categories", "cli-agent")
		}
	}
	up.Header.Set("Content-Type", "application/json")
	// A passthrough request carries the caller's own upstream credential.
	// Forward it verbatim and attach nothing of ours: Anthropic rejects a
	// request bearing both Authorization and x-api-key. The bearer case is
	// checked first because OpenRouter authenticates with rafiki's key and
	// must never see a caller credential — selectUpstream already refuses
	// that route, and this is the second lock on the same door.
	cred := PassthroughCredential(r.Context())
	switch {
	case bearer:
		// A keyless OpenRouter-compatible provider needs no credential at all;
		// sending an empty bearer would be a credential it cannot use.
		if key != "" {
			up.Header.Set("Authorization", "Bearer "+key)
		}
	case cred != "":
		up.Header.Set("Authorization", cred)
	case key != "":
		up.Header.Set("x-api-key", key)
	}
	if v := r.Header.Get("anthropic-version"); v != "" {
		up.Header.Set("anthropic-version", v)
	}
	if b := r.Header.Get("anthropic-beta"); b != "" {
		up.Header.Set("anthropic-beta", b)
	}
	// Forward the Referer header that OpenRouter uses for app attribution
	// in their dashboard and OTLP traces.  Use the client-supplied value
	// when present; otherwise default to rafiki itself.
	if v := r.Header.Get("Referer"); v != "" {
		up.Header.Set("Referer", v)
	} else {
		up.Header.Set("Referer", "https://github.com/graveland/rafiki")
	}
	if cred != "" && !bearer {
		// This endpoint alone was entrusted with the caller's credential.
		// Go's default redirect policy could replay it even to another port
		// on the same host. Share the transport, not the redirect policy.
		client := *p.httpClient
		client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
		return client.Do(up)
	}
	return providerhttp.Do(p.httpClient, up)
}

// doOpenRouter rewrites the request's model to its OpenRouter equivalent and
// forwards to OpenRouter. Reached both on Anthropic-primary failover and as the
// direct path for user-requested slash (OpenRouter-native) models. OpenRouter
// authenticates via Authorization: Bearer (its universal convention), not
// Anthropic's x-api-key.
func (p *MessagesProxy) doOpenRouter(ctx context.Context, path string, req *anthropicreq.Request, r *http.Request, convID, key string) (*http.Response, error) {
	// Only "model" and "provider" are decoded: the rewrite translates the model
	// id and layers provider routing onto that one key, so every other field is
	// forwarded byte-exact out of the parse rather than through a whole-body
	// map[string]any round trip.
	fields := req.Fields()
	translated := ""
	hasModel := false
	if raw, ok := fields["model"]; ok {
		var m string
		if err := json.Unmarshal(raw, &m); err == nil {
			translated = p.catalog.OpenRouterModel(m)
			hasModel = true
		}
	}
	if !hasModel {
		p.logger.WarnContext(r.Context(), "proxy: openrouter request has no string model; forwarding untranslated")
	} else {
		encoded, err := json.Marshal(translated)
		if err != nil {
			return nil, err
		}
		fields["model"] = encoded
	}
	// Pinned model lines get their provider preferences injected; a
	// caller-supplied provider object still wins for the pin. The guard's
	// ignore list is different: it is merged in even when the caller supplied
	// its own provider object — a budget guard that any caller can switch off
	// by sending a provider block is not a guard. A resolver (the daemon's
	// Controller) layers the session's routing spec on top of all of it.
	if hasModel {
		// applyProviderRouting edits one value (payload["provider"], as general
		// JSON so it can carry a caller map or the spec's own object), so it gets a
		// scratch map holding just that key rather than the whole body.
		payload := map[string]any{}
		if raw, ok := fields["provider"]; ok {
			var v any
			if err := json.Unmarshal(raw, &v); err != nil {
				return nil, err
			}
			payload["provider"] = v
		}
		p.applyProviderRouting(payload, translated, r)
		if v, ok := payload["provider"]; ok {
			encoded, err := json.Marshal(v)
			if err != nil {
				return nil, err
			}
			fields["provider"] = encoded
		}
	}
	rewritten, err := req.WithFields(fields)
	if err != nil {
		return nil, err
	}
	resp, err := p.upstreamRequest(ctx, p.orURL, key, path, true /* bearer */, rewritten, r, convID)
	return resp, err
}

// routingSessionID is the session id the routing resolver is asked with: the
// credential's bound child when the request carries a per-child token — that
// token names exactly ONE child, and a caller-supplied X-Rafiki-Session must
// not let it (or any other proxy caller) adopt another child's stored spec
// (e.g. one predating a new "*" nodata row). Non-child callers — a user
// token, anonymous, no authenticator — fall back to the header: that is the
// daemon's own children on the per-boot credential (ChildID empty, the child
// named in the header) and hand-configured clients.
func routingSessionID(r *http.Request) string {
	if id := IdentityFromContext(r.Context()); id != nil && id.Via == ProvenanceChildToken && id.ChildID != "" {
		return id.ChildID
	}
	return r.Header.Get("X-Rafiki-Session")
}

// requestOwner is the OWNER the request's credential resolves to, or "" for an
// anonymous caller. It is the authenticator's answer and nothing else: an
// owner-scoped lookup driven by a caller-supplied header or body field would let
// any caller read another user's aliases (or conversations — capture uses this
// same owner).
func (p *MessagesProxy) requestOwner(r *http.Request) string {
	if p.auth == nil {
		return ""
	}
	if id := p.auth.Identify(r); id != nil {
		return id.UserID
	}
	return ""
}

// aliasSpecKey is the request-context key carrying the routing spec an alias
// target declared (see withAliasSpec). A private struct type, so no other
// package can collide with or forge it.
type aliasSpecKey struct{}

// withAliasSpec attaches the spec an alias target carried ("ds" ->
// "openrouter/x/y[sort=price]") to the request, so the provider-routing layer
// can apply it without re-parsing anything downstream.
func withAliasSpec(ctx context.Context, spec routing.Spec) context.Context {
	return context.WithValue(ctx, aliasSpecKey{}, spec)
}

// aliasSpecFrom reads the spec withAliasSpec attached. ok=false when the request
// resolved no alias, which is the ordinary case.
func aliasSpecFrom(ctx context.Context) (routing.Spec, bool) {
	spec, ok := ctx.Value(aliasSpecKey{}).(routing.Spec)
	return spec, ok
}

// modelAliasLookupError is a request whose alias lookup failed — a store
// outage, never a miss. Both callers answer it 503: forwarding the alias NAME
// upstream instead would silently send traffic somewhere the caller did not ask
// for.
type modelAliasLookupError struct{ err error }

func (e *modelAliasLookupError) Error() string { return "model alias lookup failed: " + e.err.Error() }
func (e *modelAliasLookupError) Unwrap() error { return e.err }

// modelAliasTargetError is an alias this proxy cannot serve: a target naming a
// provider this face does not route to (anything but openrouter/ or anthropic/),
// or a target that does not parse. Answered 400 — the alias is the caller's own
// configuration, so the fix is theirs.
type modelAliasTargetError struct{ msg string }

func (e *modelAliasTargetError) Error() string { return e.msg }

// writeModelAliasError answers a request whose model resolution failed for a
// reason alias resolution owns, returning false for any other error so the
// caller applies its own (pre-existing) mapping.
func writeModelAliasError(w http.ResponseWriter, err error) bool {
	var lookup *modelAliasLookupError
	if errors.As(err, &lookup) {
		http.Error(w, lookup.Error(), http.StatusServiceUnavailable)
		return true
	}
	var target *modelAliasTargetError
	if errors.As(err, &target) {
		http.Error(w, target.Error(), http.StatusBadRequest)
		return true
	}
	return false
}

// applyProviderRouting decides the OpenRouter provider-routing object for one
// request, mutating payload in place. Three layers, weakest first:
//
//   - A caller-supplied provider object: used as the caller wrote it.
//   - The guard's ignore list: merged in even over a caller-supplied object —
//     a budget guard any caller can switch off by sending a provider block is
//     not a guard — except when that object names a non-empty `only`: an
//     explicit routing decision bypasses bans.
//   - The session's routing spec (routingResolver, the daemon's Controller):
//     the resolved spec builds the whole object for a request with no caller
//     provider — spec.Prefs folds the guard's ignore in under its own rules,
//     including dropping the ignore when the spec names an only — and on a
//     caller-supplied object it forces the one boundary a spec exists to hold,
//     data_collection "deny" and zdr, over whatever the caller asked for. No
//     resolver means none of this runs: the pre-spec behaviour, exactly, which
//     now sends no provider object unless the guard has something to ignore —
//     and, for the same reason, an alias target's own spec (see withAliasSpec)
//     is NOT applied when there is no routing resolver: nobody consults it.
func (p *MessagesProxy) applyProviderRouting(payload map[string]any, model string, r *http.Request) {
	ignore := p.guard.IgnoredFor(time.Now(), model)
	_, hasCaller := payload["provider"]

	if p.routingResolver != nil {
		// A JSON null provider is OpenRouter's "no preferences": treat it
		// exactly like an absent key so the spec's whole object (data policy
		// included) is built rather than skipped. Any other non-object value
		// (string, number, array) is malformed — OpenRouter would reject it,
		// but data policy must hold regardless — so it is REPLACED with an
		// empty map that then receives the forced keys, with a warning naming
		// what it was.
		if hasCaller {
			switch payload["provider"].(type) {
			case nil:
				hasCaller = false
			case map[string]any:
			default:
				p.logger.WarnContext(r.Context(), "proxy: caller provider field is not an object; replacing it to hold data policy",
					"provider", payload["provider"])
				payload["provider"] = map[string]any{}
			}
		}
		spec := p.routingResolver.RoutingFor(routingSessionID(r), model)
		// An alias target's spec is the caller's own, most specific declaration:
		// it merges OVER the session/policy spec (its keys win; nodata/zdr stay
		// monotone, so an alias can never clear a policy's data boundary).
		if a, ok := aliasSpecFrom(r.Context()); ok {
			spec = a.Merge(spec)
		}
		if !hasCaller {
			// spec.Prefs owns the whole object — its only drops the bans, the
			// ignore fills in otherwise, and the data flags are built in — so
			// the separate guard merge must not run on top of it.
			if prefs, send := spec.Prefs(nil, ignore); send {
				payload["provider"] = prefs
			}
			return
		}
		if !callerCarriesOnly(payload["provider"]) {
			// The caller's own provider object does not know about this line's
			// exclusions, so they ride with the guard's bans — a line's exclude=
			// is a ban, and a caller object is no more authority over it than
			// over an operator ban. A caller-supplied only= is the explicit
			// decision that skips this merge, exactly as a spec only= does.
			bans := append(append([]string{}, spec.Exclude...), ignore...)
			if len(bans) > 0 {
				payload["provider"] = mergeIgnore(payload["provider"], bans)
			}
		}
		// Data policy is the one boundary: a caller object must not clear it,
		// so the spec's flags are SET over the caller's own values.
		if obj, ok := payload["provider"].(map[string]any); ok {
			if spec.NoData {
				obj["data_collection"] = "deny"
			}
			if spec.ZDR {
				obj["zdr"] = true
			}
		}
		return
	}

	if len(ignore) > 0 {
		payload["provider"] = mergeIgnore(payload["provider"], ignore)
	}
}

// callerCarriesOnly reports whether a caller-supplied provider object names a
// non-empty `only` list — an explicit routing decision, which skips the
// guard's ignore merge the same way a spec only does.
func callerCarriesOnly(v any) bool {
	obj, ok := v.(map[string]any)
	if !ok {
		return false
	}
	only, ok := obj["only"].([]any)
	return ok && len(only) > 0
}

// resolveAndAdapt rewrites the request body in one decode/marshal pass: it
// resolves "model" through the request owner's model aliases (a slash-free,
// bracket-free name, see ModelAliasResolver) and then via routing.ResolveModel
// (empty -> default, "<family>-latest" -> concrete newest), and proactively
// adapts output_config.effort to what the resolved model is known to allow
// (clamp/strip per the runtime effort cache; a cold cache is a no-op and any
// rejection is caught by effortRetry). A decode failure — the request did not
// parse at all — forwards the input unchanged (nothing was resolved, so nothing
// can be misrouted); a MARSHAL
// failure forwards it unchanged only when no alias was resolved — after an
// alias hit the input still names the alias, so it becomes an error the callers
// answer 502 rather than forwarding traffic to a model the caller never asked
// for. An unresolvable "<family>-latest" returns an error too, so the caller
// fails cleanly. Returns the (possibly-rewritten) body, the
// resolved model, and the routing spec the alias target carried (zero when no
// alias was resolved).
//
// An alias miss falls through to ResolveModel unchanged: Claude Code's
// background calls and its own /model menu send bare claude-* ids, which are
// not aliases and must keep resolving exactly as they do without this face.
// A slashed id is never an alias, so it never reaches the store.
func (p *MessagesProxy) resolveAndAdapt(r *http.Request, req *anthropicreq.Request) (*anthropicreq.Request, string, routing.Spec, error) {
	// A body that did not decode is forwarded untouched with no model resolved:
	// nothing was resolved from it, so nothing can be misrouted, and the upstream
	// is the authority on what it will accept. This is deliberately NOT the same
	// as an empty request — a body that decodes without a model still resolves
	// through the default.
	if !req.Parsed() {
		return req, "", routing.Spec{}, nil
	}
	// Only the top-level keys are touched: a request carries the whole
	// conversation, and the rewrite edits just model and output_config. Raw
	// values also keep numbers byte-exact, which map[string]any would round
	// through float64.
	body := req.Fields()
	requested := req.Model()
	model := requested
	var aliasSpec routing.Spec
	aliasHit := false
	if p.aliasResolver != nil && model != "" && !strings.ContainsAny(model, "/[") {
		target, ok, err := p.aliasResolver.LookupModelAlias(r.Context(), p.requestOwner(r), model)
		if err != nil {
			return req, "", routing.Spec{}, &modelAliasLookupError{err: err}
		}
		if ok {
			base, spec, perr := routing.ParseModel(target)
			if perr != nil {
				return req, "", routing.Spec{}, &modelAliasTargetError{msg: fmt.Sprintf(
					"model alias %q has an unparsable target %q: %v", model, target, perr)}
			}
			// The target names its provider. openrouter/ is the OpenRouter
			// prefix this face strips (an OR id is already slash-shaped for
			// RouteModel); anthropic/ is fine as-is, because ResolveModel strips
			// it into the native-Anthropic path. Any other leading provider
			// segment names a provider this proxy has no route to.
			if name, _ := providers.SplitRaw(base); name != "" && name != "openrouter" && name != "anthropic" {
				return req, "", routing.Spec{}, &modelAliasTargetError{msg: fmt.Sprintf(
					"model alias %q targets provider %q, which this proxy cannot route", model, name)}
			}
			base = strings.TrimPrefix(base, "openrouter/")
			model = base
			aliasSpec = spec
			aliasHit = true
		}
	}
	resolved, err := routing.ResolveModel(p.catalog, p.defaultModel, model)
	if err != nil {
		return req, "", routing.Spec{}, err
	}
	changed := false
	if aliasHit || resolved != requested {
		encoded, err := json.Marshal(resolved)
		if err != nil {
			return req, "", routing.Spec{}, fmt.Errorf("encode resolved model %q: %w", resolved, err)
		}
		body["model"] = encoded
		changed = true
	}
	if p.adaptEffortMap(body, resolved) {
		changed = true
	}
	if !changed {
		return req, resolved, aliasSpec, nil
	}
	out, err := req.WithFields(body)
	if err != nil {
		if aliasHit {
			// The body in hand still names the ALIAS, so forwarding it would send
			// traffic to a model the caller never asked for — the exact
			// fall-through alias resolution exists to prevent. Fail the request
			// (the callers answer a plain error 502) rather than rewrite nothing.
			p.logger.Warn("proxy: request rewrite marshal failed after an alias hit; refusing to forward the alias",
				"alias", requested, "model", resolved, "error", err)
			return req, "", routing.Spec{}, fmt.Errorf("model alias %q could not be applied: %w", requested, err)
		}
		p.logger.Warn("proxy: request rewrite marshal failed; forwarding original", "model", requested, "error", err)
		return req, requested, aliasSpec, nil
	}
	return out, resolved, aliasSpec, nil
}

// adaptEffortMap clamps or strips body["output_config"]["effort"] for the model
// per the runtime effort cache, mutating body in place. Returns true if it
// changed anything. No-op (false) when the cache has nothing for the model
// (unconstrained), output_config.effort is absent, or the value is already
// allowed.
func (p *MessagesProxy) adaptEffortMap(body map[string]json.RawMessage, model string) bool {
	if p.effortCache == nil {
		return false
	}
	rawOC, ok := body["output_config"]
	if !ok {
		return false
	}
	var oc map[string]json.RawMessage
	if err := json.Unmarshal(rawOC, &oc); err != nil {
		return false
	}
	var eff string
	if err := json.Unmarshal(oc["effort"], &eff); err != nil {
		return false
	}
	newEff, action := p.effortCache.Clamp(model, eff)
	switch action {
	case "strip":
		delete(oc, "effort")
		if len(oc) == 0 {
			delete(body, "output_config")
		} else if !storeRaw(body, "output_config", oc) {
			return false
		}
		p.logger.Info("proxy: stripped unsupported effort", "model", model, "effort", eff)
		return true
	case "clamp":
		v, err := json.Marshal(newEff)
		if err != nil {
			return false
		}
		oc["effort"] = v
		if !storeRaw(body, "output_config", oc) {
			return false
		}
		p.logger.Info("proxy: clamped effort to allowed value", "model", model, "from", eff, "to", newEff)
		return true
	default: // "keep"
		return false
	}
}

// storeRaw marshals v into body[key], reporting whether it succeeded.
func storeRaw(body map[string]json.RawMessage, key string, v any) bool {
	raw, err := json.Marshal(v)
	if err != nil {
		return false
	}
	body[key] = raw
	return true
}

// captureRef bundles the identifiers for a begun capture turn so the failTurn /
// completion helpers don't each take four positional args. on=false means
// capture is disabled for this turn (the proxy still forwards).
type captureRef struct {
	convID         string
	turnID         string
	createdAt      time.Time
	on             bool
	session        string // X-Rafiki-Session the thread was routed on; the family RecordThread scopes its lookup to
	prevMessageID  string // diagnostics.previous_message_id, parsed once in beginCapture
	authenticated  bool
	isSubagent     bool // cc_is_subagent, parsed once in beginCapture (absent billing header means false)
	hasBilling     bool // a billing header was present (gates the claude thread debug log)
	billing        claudethread.Billing
	req            *anthropicreq.Request // the request as sent upstream, decoded ONCE (see beginCapture); nil when capture is off
	prefixHash     string
	prefixKey      string
	recordRequests bool // per-session recording opt-in (X-Rafiki-Record-Requests)
	threadID       string
	generation     uint64
	claudeSession  string
	replacement    bool
	handover       string
	// refused is non-empty when capture could not begin for a session request:
	// the reason. ServeHTTP answers 503 rather than forward a turn nothing records.
	refused string
	outcome *captureOutcome
}

// captureOutcome is what the request's exit paths learned, read by the
// deferred report: the first failure reason of each kind, or the stored
// response's id. failure is a capture write that failed; turnFailure is a turn
// that failed upstream or mid-stream, with the capture itself intact.
type captureOutcome struct {
	failure           string
	turnFailure       string
	responseMessageID string
	complete          bool
	compactCalls      [][32]byte
}

// parseRequest decodes a /v1/messages body ONCE for the whole request. A body
// that does not decode is still a usable Request — it is forwarded verbatim,
// exactly as it always was — so the returned value is never nil and the log is
// the only trace of the failure.
func (p *MessagesProxy) parseRequest(body []byte) *anthropicreq.Request {
	req, err := anthropicreq.Parse(body)
	if err != nil {
		p.logger.Warn("proxy: request rewrite decode failed", "error", err)
	}
	return req
}

func (p *MessagesProxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	var permit CapturePermit
	in := captureIntake(r, p.store != nil)
	if sink, ok := p.captureSink.(CaptureAdmitter); ok {
		var admitted bool
		permit, admitted = sink.ReserveCapture(r.Context(), in)
		if !admitted {
			http.Error(w, "rafiki capture intake unavailable", http.StatusServiceUnavailable)
			return
		}
		if permit.Done != nil {
			defer permit.Done()
		}
	}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "read body", http.StatusBadRequest)
		return
	}
	// ONE decode of the body: every step below reads this Request's lazily
	// parsed keys instead of unmarshalling the conversation again. A body that
	// does not decode is still forwarded verbatim, exactly as before.
	req := p.parseRequest(body)
	req, model, aliasSpec, err := p.resolveAndAdapt(r, req)
	if err != nil {
		if writeModelAliasError(w, err) {
			return
		}
		// An unresolvable "<family>-latest" (offline cold catalog): fail cleanly
		// before capture begins rather than forward an unusable alias upstream.
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	// An alias target's spec rides the request context to the provider-routing
	// layer (applyProviderRouting), which merges it over the session's spec.
	if !aliasSpec.IsZero() {
		r = r.WithContext(withAliasSpec(r.Context(), aliasSpec))
	}
	// The chat span is opened once the model is known (it names the span) and
	// before capture, so every downstream log and step carries it.
	ctx, span := startChatSpan(r.Context(), p.tracer, p.spanParent,
		routingSessionID(r), req.PreviousMessageID(), model, "", "anthropic")
	thread := "main"
	if billing, ok := req.Billing(); ok && billing.IsSubagent {
		thread = "subagent"
	}
	span.SetAttributes(attribute.String("rafiki.thread", thread))
	r = r.WithContext(ctx)
	defer span.End()

	// Best-effort capture setup (never blocks the proxy on failure).
	cr := p.beginCapture(r, req, model, prefixpart.Key, permit)
	cr.generation, cr.claudeSession, cr.replacement = permit.Generation, in.ClaudeSession, permit.Replacement
	cr.authenticated = in.Authenticated
	cr.handover = permit.Handover
	defer p.reportCapture(r, cr, req)
	p.observeCapturedMainRequest(in, cr, req)
	if cr.refused != "" {
		http.Error(w, "rafiki capture unavailable: "+cr.refused, http.StatusServiceUnavailable)
		return
	}
	// Record the selected key for this request so an upstream key rejection
	// can name it in the turn error.
	r, _ = withUsedKeyHolder(r)
	// Whether the client asked for a stream decides what a well-formed 2xx
	// Content-Type must be — see the guard in streamAndCapture.
	stream := req.Stream()

	resp, upstream, err, handled := p.selectUpstream(w, r, req, model, "/v1/messages", cr)
	if handled {
		return // selectUpstream already wrote the response and resolved the turn
	}
	if err != nil {
		recordSpanError(r.Context(), err.Error())
		p.failTurn(r, cr, err.Error())
		http.Error(w, "upstream request failed", http.StatusBadGateway)
		return
	}
	// If the upstream rejected the request for an unsupported effort value, learn
	// the constraint from its error, clamp, and retry once — so a Claude Code
	// subagent (which can't self-correct on a 400) gets a working response instead
	// of a dead turn. Only output_config.effort changes; the messages are
	// untouched, so the begun capture still describes this turn.
	if resp.StatusCode == http.StatusBadRequest {
		if retryReq, ok := p.effortRetry(resp, req, model); ok {
			resp, upstream, err, handled = p.selectUpstream(w, r, retryReq, model, "/v1/messages", cr)
			if handled {
				return
			}
			if err != nil {
				p.failTurn(r, cr, err.Error())
				http.Error(w, "upstream request failed", http.StatusBadGateway)
				return
			}
		}
	}
	span.SetAttributes(attribute.String("gen_ai.provider.name", upstream))
	defer resp.Body.Close()
	p.streamAndCapture(w, r, resp, cr, upstream, model, start, stream)
}

// effortRetry inspects a 400 upstream response. If it is a provider rejection
// enumerating supported effort values, it learns the constraint into the cache,
// clamps this request's effort to it, and returns the retry request (ok=true).
// Otherwise it restores resp.Body (consumed while inspecting) so the caller can
// surface the original error, and returns ok=false. Either way it reads and
// replaces resp.Body.
func (p *MessagesProxy) effortRetry(resp *http.Response, req *anthropicreq.Request, model string) (*anthropicreq.Request, bool) {
	raw, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	allowed, ok := routing.ParseSupportedEfforts(raw)
	if !ok || !mentionsEffortParam(raw) {
		resp.Body = io.NopCloser(bytes.NewReader(raw)) // restore so the caller surfaces it
		return nil, false
	}
	p.effortCache.Learn(model, allowed)
	p.logger.Info("proxy: learned effort constraint from upstream rejection", "model", model, "allowed", allowed)
	retryReq := p.clampEffortBody(req, model)
	if bytes.Equal(retryReq.Raw(), req.Raw()) {
		// Nothing to clamp (the request carried no effort to adjust); an identical
		// retry would just fail again. Surface the original error.
		resp.Body = io.NopCloser(bytes.NewReader(raw))
		return nil, false
	}
	return retryReq, true
}

// mentionsEffortParam guards against mistaking a non-effort "Supported values
// are:" rejection (some other enum parameter) for an effort constraint.
func mentionsEffortParam(body []byte) bool {
	return bytes.Contains(body, []byte("verbosity")) ||
		bytes.Contains(body, []byte("effort")) ||
		bytes.Contains(body, []byte("reasoning"))
}

// clampEffortBody returns req with output_config.effort clamped or stripped per
// the cache's current knowledge of the model. Best-effort: a no-op clamp or a
// marshal failure returns req itself, which is what the caller's identity check
// turns into "nothing to retry".
func (p *MessagesProxy) clampEffortBody(req *anthropicreq.Request, model string) *anthropicreq.Request {
	body := req.Fields()
	if !p.adaptEffortMap(body, model) {
		return req
	}
	out, err := req.WithFields(body)
	if err != nil {
		return req
	}
	return out
}

// statusOf returns resp's HTTP status, or 0 if resp is nil (a transport error
// with no response).
func statusOf(resp *http.Response) int {
	if resp == nil {
		return 0
	}
	return resp.StatusCode
}

// primaryOutOfCredit reports whether the primary rejected the request because
// the account is out of credit. Reading the (small) rejection body is the only
// way to tell — the status alone is an ordinary 400 — so the body is restored
// afterwards: the caller may still forward this very response to the client
// when there is no fallback to fail over to.
func (p *MessagesProxy) primaryOutOfCredit(resp *http.Response, status int) bool {
	if resp == nil || status < 400 {
		return false
	}
	orig := resp.Body
	raw, rerr := io.ReadAll(orig)
	// Restore the buffered bytes, keeping the ORIGINAL Closer: the caller
	// still owns closing this response, and a NopCloser here would leak the
	// upstream connection on every path that forwards or discards it.
	resp.Body = struct {
		io.Reader
		io.Closer
	}{bytes.NewReader(raw), orig}
	if rerr != nil {
		// A partial read still classifies (the marker is early in the body);
		// note it so a truncated rejection isn't a silent mystery later.
		p.logger.Warn("proxy: reading primary rejection body failed", "status", status, "bytes", len(raw), "error", rerr)
	}
	if !routing.CreditExhausted(status, raw) {
		return false
	}
	p.logger.Warn("proxy: primary account is out of credit; failing over", "status", status, "body", boundedErrorBody(raw))
	return true
}

// selectUpstream routes the request and returns the upstream response. The
// routing decision is RouteModel's; a refusal is answered here without
// contacting an upstream.
func (p *MessagesProxy) selectUpstream(w http.ResponseWriter, r *http.Request, req *anthropicreq.Request, model, path string, cr captureRef) (resp *http.Response, upstream string, err error, handled bool) {
	passthrough := PassthroughCredential(r.Context()) != ""

	var (
		primaryKey, primaryID string
		orKey, orID           string
		openRouter            bool
		caller                KeyCaller
		orLookupErr           error
	)
	switch {
	case passthrough:
		// Passthrough never resolves a key: the caller supplies the upstream
		// credential and this face keeps its pre-resolver path exactly. The
		// provenance is still recorded so a user-token session can mark an
		// empty selection on its conversation.
		primaryKey, primaryID = p.apiKey, "central"
		orKey, orID = p.orKey, "central"
		openRouter = p.orKey != ""
		if owner, ok := userTokenOwner(r); ok {
			caller = KeyCaller{OwnerUserID: owner, UserToken: true}
		}
	case p.keyResolver != nil:
		var kerr error
		caller, kerr = keyCallerForRequest(r)
		if kerr != nil {
			p.failTurn(r, cr, kerr.Error())
			http.Error(w, kerr.Error(), http.StatusBadRequest)
			return nil, "", nil, true
		}
		orKey, orID, orLookupErr = p.keyResolver.ProxyKey(r.Context(), caller, "openrouter")
		openRouter = orLookupErr == nil
	default:
		primaryKey, primaryID = p.apiKey, "central"
		orKey, orID = p.orKey, "central"
		openRouter = p.orKey != ""
	}

	route, rerr := RouteModel(model, passthrough, openRouter)
	if rerr != nil {
		if errors.Is(rerr, ErrOpenRouterNotConfigured) && orLookupErr != nil {
			status, msg := providerKeyFailure(orLookupErr)
			p.failTurn(r, cr, msg)
			http.Error(w, msg, status)
			return nil, "", nil, true
		}
		status := http.StatusBadRequest
		if errors.Is(rerr, ErrOpenRouterNotConfigured) {
			status = http.StatusBadGateway
		}
		p.failTurn(r, cr, rerr.Error())
		http.Error(w, rerr.Error(), status)
		return nil, "", nil, true
	}
	if route == RouteOpenRouter {
		// No failover: the caller asked for this specific model.
		// doOpenRouter forwards slash ids untranslated.
		usedKeyFrom(r).set("openrouter", orID)
		usedKeyFrom(r).setUnkeyed(p.keyResolver != nil && !passthrough && orKey == "")
		if p.keyResolver == nil || orKey != "" {
			p.noteConversationKey(r.Context(), cr, caller, "openrouter", orID)
		}
		resp, err = p.doOpenRouter(r.Context(), path, req, r, cr.convID, orKey)
		return resp, "openrouter", err, false
	}
	if p.upstreamURL == "" {
		p.failTurn(r, cr, ErrAnthropicNotConfigured.Error())
		http.Error(w, ErrAnthropicNotConfigured.Error(), http.StatusBadGateway)
		return nil, "", nil, true
	}
	if passthrough {
		// A user-token passthrough session uses no key of ours, but it still
		// records an explicit empty selection so a pre-feature NULL keeps its
		// meaning.
		p.noteConversationKey(r.Context(), cr, caller, "", "")
		// No breaker and no failover: every fallback path this function owns
		// leads to OpenRouter on rafiki's key. An upstream error surfaces to
		// the caller verbatim instead.
		resp, err = p.doUpstream(r.Context(), p.upstreamURL, "" /*key unused; the credential comes from the context*/, path, false, req, r)
		// Only a transport error is retried: it means no response byte arrived
		// (a pooled h2 connection that died, a reset on connect), so the replay
		// is invisible to the caller and the next attempt dials fresh. A status
		// the upstream actually returned goes back verbatim for the client to
		// judge, and the retry never leaves Anthropic.
		for i := 0; err != nil && routing.ClassifyFailure(0, err) && i < len(routing.RetryBackoffs); i++ {
			select {
			case <-time.After(routing.RetryBackoffs[i]):
			case <-r.Context().Done():
				return nil, "anthropic", r.Context().Err(), false
			}
			p.logger.WarnContext(r.Context(), "proxy: passthrough upstream transport error, retrying",
				"attempt", i+1, "error", err)
			resp, err = p.doUpstream(r.Context(), p.upstreamURL, "", path, false, req, r)
		}
		if resp != nil && resp.StatusCode >= 300 && resp.StatusCode < 400 && resp.Header.Get("Location") != "" {
			resp.Body.Close()
			// Do not relay Location and let the caller follow it either.
			const reason = "native Anthropic passthrough upstream returned a redirect; configure its final base_url"
			p.failTurn(r, cr, reason)
			http.Error(w, reason, http.StatusBadGateway)
			return nil, "", nil, true
		}
		return resp, "anthropic", err, false
	}
	if p.keyResolver != nil {
		primaryKey, primaryID, err = p.keyResolver.ProxyKey(r.Context(), caller, "anthropic")
		if err != nil {
			status, msg := providerKeyFailure(err)
			p.failTurn(r, cr, msg)
			http.Error(w, msg, status)
			return nil, "", nil, true
		}
	}
	if primaryID == "" {
		primaryID = "central"
	}
	usedKeyFrom(r).set("anthropic", primaryID)
	usedKeyFrom(r).setUnkeyed(p.keyResolver != nil && primaryKey == "")
	// Failover needs a key: without one the fallback would be sent the prompt
	// only to refuse it, replacing the primary's answer.
	openRouter = openRouter && (p.keyResolver == nil || orKey != "")
	unkeyed := p.keyResolver != nil && primaryKey == ""
	// Noting a key that does not exist would pin later background work to
	// central even after the owner adds a default.
	if !unkeyed {
		p.noteConversationKey(r.Context(), cr, caller, "anthropic", primaryID)
	}
	breaker := p.breaker
	if p.keyResolver != nil {
		// A breaker pins to the fallback, so it only applies when this caller
		// has a fallback key: otherwise a primary failure returns its own
		// response and the next request tries the primary again.
		breaker = nil
		if p.breakers != nil && openRouter {
			breaker = p.breakers.For("anthropic", primaryID)
		}
	}
	now := time.Now()
	if breaker == nil || breaker.UsePrimary(now) {
		resp, err = p.doUpstream(r.Context(), p.upstreamURL, primaryKey, path, false /* x-api-key */, req, r)
		if breaker == nil {
			return resp, "anthropic", err, false
		}
		status := statusOf(resp)
		primaryFailed := routing.ClassifyFailure(status, err)
		// An out-of-credit rejection is a 400, so ClassifyFailure (rightly)
		// says "not retryable" — the identical request will be rejected the
		// same way until someone tops up the account. But the primary IS
		// unusable, which is precisely what the fallback is for: fail over
		// immediately, skipping a retry burst that could only burn the backoff
		// schedule on a guaranteed rejection.
		outOfCredit := !primaryFailed && p.primaryOutOfCredit(resp, status)
		// A retryable primary failure is usually a transient blip, not an
		// outage — retry a few times before failing over to OpenRouter, so we
		// don't lose Anthropic prompt-cache locality on noise.
		for i := 0; primaryFailed && i < len(routing.RetryBackoffs); i++ {
			if resp != nil {
				resp.Body.Close()
			}
			select {
			case <-time.After(routing.RetryBackoffs[i]):
			case <-r.Context().Done():
				return resp, "anthropic", r.Context().Err(), false
			}
			p.logger.WarnContext(r.Context(), "proxy: primary failed, retrying before failover",
				"attempt", i+1, "status", status, "error", err)
			resp, err = p.doUpstream(r.Context(), p.upstreamURL, primaryKey, path, false, req, r)
			status = statusOf(resp)
			primaryFailed = routing.ClassifyFailure(status, err)
		}
		// Both an exhausted retry budget and an out-of-credit account trip the
		// breaker: each means "stop sending traffic to the primary", and the
		// breaker's periodic probe is what notices the account is funded again.
		// An unauthenticated refusal says nothing about the primary's health,
		// and must not close a breaker keyed callers share.
		if !unkeyed || (status != http.StatusUnauthorized && status != http.StatusForbidden) {
			breaker.RecordResult(now, primaryFailed || outOfCredit)
		}
		p.observeBreakerState()
		if (!primaryFailed && !outOfCredit) || !openRouter {
			return resp, "anthropic", err, false
		}
		// Failing over to OpenRouter. Log it (mirrors core.go's in-process path) so
		// an Anthropic outage masked by a successful failover isn't invisible.
		// The failover answers the turn, so no error ever reaches the sites
		// that count a failed turn: this is the only place the primary's
		// failure is seen, and a primary out of credit is exactly the failure
		// an operator must hear about.
		p.metrics.ObserveLLMError("proxy", "anthropic", maskedPrimaryClass(status, err, outOfCredit))
		p.logger.WarnContext(r.Context(), "proxy: primary failed, failing over to openrouter", "status", status, "out_of_credit", outOfCredit, "error", err)
		if resp != nil {
			resp.Body.Close()
		}
		usedKeyFrom(r).set("openrouter", orID)
		resp, err = p.doOpenRouter(r.Context(), path, req, r, cr.convID, orKey)
		return resp, "openrouter", err, false
	}
	if !openRouter {
		p.failTurn(r, cr, "no upstream available")
		http.Error(w, "no upstream available", http.StatusBadGateway)
		return nil, "", nil, true
	}
	usedKeyFrom(r).set("openrouter", orID)
	resp, err = p.doOpenRouter(r.Context(), path, req, r, cr.convID, orKey)
	return resp, "openrouter", err, false
}

// noteConversationKey records the key name a user-token request used on its
// conversation row, so a later background job can bill the same account. Only
// a real user credential writes: a verified child is stamped by its own row,
// and a per-boot or unauthenticated request never writes. A passthrough request
// calls it with an empty provider and id to record an explicit empty selection.
// The resolver enforces the owner and child-session checks in its UPDATE.
func (p *MessagesProxy) noteConversationKey(ctx context.Context, cr captureRef, caller KeyCaller, provider, id string) {
	if p.keyResolver == nil || !caller.UserToken || caller.OwnerUserID == "" || cr.convID == "" {
		return
	}
	p.keyResolver.NoteConversation(ctx, caller.OwnerUserID, cr.convID, provider, id)
}

// observeBreakerState refreshes the upstream breaker metric after a result:
// the gauge reports whether ANY breaker for this provider is open.
func (p *MessagesProxy) observeBreakerState() {
	if p.metrics == nil {
		return
	}
	if p.breakers != nil {
		p.metrics.ObserveBreakerSet("anthropic", p.breakers)
		return
	}
	if p.breaker != nil {
		p.metrics.ObserveBreakerState("anthropic", p.breaker.Open())
	}
}

// maskedPrimaryClass classifies the primary failure a failover is about to
// hide. outOfCredit is the proxy's own peek at the body (a 400 that status
// alone cannot tell from a bad request).
func maskedPrimaryClass(status int, err error, outOfCredit bool) errclass.Class {
	switch {
	case outOfCredit:
		return errclass.UsageLimit
	case err != nil:
		return errclass.FromError(err)
	}
	return errclass.FromHTTP(status, nil)
}

// contentTypeMatches reports whether a 2xx response's Content-Type is the one
// the request asked for: text/event-stream for stream=true, JSON otherwise.
func contentTypeMatches(ct string, stream bool) bool {
	if stream {
		return strings.Contains(ct, "text/event-stream")
	}
	return strings.Contains(ct, "json")
}

// handleMalformedSuccess surfaces a 2xx response whose Content-Type betrayed
// it (a gateway error page, not an API response) as a 502 the client can
// retry, preserving the upstream body in the log, the turn reason, and —
// bounded — the client-facing error message. Mirrors handleUpstreamError.
func (p *MessagesProxy) handleMalformedSuccess(w http.ResponseWriter, r *http.Request, resp *http.Response, cr captureRef, upstream, model string, start time.Time, stream bool) {
	// The body is a small error page in practice; cap the read anyway so a
	// genuinely large mislabeled response can't be slurped unbounded.
	raw, rerr := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	elapsed := time.Since(start)
	user := p.requestUser(r)
	want := "application/json"
	if stream {
		want = "text/event-stream"
	}
	bodyPreview := boundedErrorBody(raw)
	p.logger.WarnContext(r.Context(), "proxy: upstream 2xx with wrong content type; surfacing as 502",
		"conversation", cr.convID, "user", user, "upstream", upstream, "model", model,
		"status", resp.StatusCode, "content_type", resp.Header.Get("Content-Type"), "want", want,
		"body", bodyPreview, "latency", latency(elapsed))
	reason := "upstream " + strconv.Itoa(resp.StatusCode) + " content-type " + strconv.Quote(resp.Header.Get("Content-Type")) + " (want " + want + ")"
	if rerr != nil {
		reason += " (body read failed: " + rerr.Error() + ")"
	}
	if bodyPreview != "" {
		reason += ": " + bodyPreview
	}
	recordSpanError(r.Context(), reason)
	p.metrics.ObserveTurnError(r.Context(), upstream, "anthropic", errclass.FromHTTP(resp.StatusCode, []byte(bodyPreview)), elapsed)
	p.failTurn(r, cr, reason)
	msg := "upstream returned HTTP " + strconv.Itoa(resp.StatusCode) + " with an unexpected content type (" + resp.Header.Get("Content-Type") + ")"
	if bodyPreview != "" {
		msg += ": " + bodyPreview
	}
	clientBody, _ := json.Marshal(map[string]any{
		"type":  "error",
		"error": map[string]string{"type": "api_error", "message": msg},
	})
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Content-Length", strconv.Itoa(len(clientBody)))
	w.WriteHeader(http.StatusBadGateway)
	if _, werr := w.Write(clientBody); werr != nil {
		p.logger.WarnContext(r.Context(), "proxy: client write failed on malformed-success response", "conversation", cr.convID, "error", werr)
	}
	// After the client write: the insert has a 60s retry budget, and the client
	// must not wait on it for an error response it is owed now (same shape as
	// handleUpstreamError).
	rawCtx, rawCancel := context.WithTimeout(context.WithoutCancel(r.Context()), 60*time.Second)
	p.recordRawTrace(rawCtx, r, resp, cr, upstream, model, raw, bodyPreview, elapsed)
	rawCancel()
}

// streamAndCapture transparently streams the upstream response to the client
// while teeing a copy, then records the turn: a 4xx/5xx or a mid-stream read
// error fails it; a clean stream completes it with the reassembled canonical
// response. The per-turn "llm turn" log fires regardless of whether DB capture
// is on, so a log-based consumer still sees every proxied turn.
// captureQuota records the caller's Anthropic subscription rate-limit
// snapshot off resp's anthropic-ratelimit-unified-* headers, when present.
// Fire-and-forget on a detached context: it must never add latency to
// time-to-first-byte (this runs before headers are written to the client) and
// must never fail the turn. OpenRouter-routed traffic never carries these
// headers, so this silently no-ops there; ParseHeaders' own ok=false does the
// same for any other upstream that doesn't emit them.
func (p *MessagesProxy) captureQuota(r *http.Request, resp *http.Response, upstream, convID string) {
	if p.quotaStore == nil || upstream != "anthropic" {
		return
	}
	st, ok := quota.ParseHeaders(resp.Header)
	if !ok {
		return
	}
	var id *Identity
	if p.auth != nil {
		id = p.auth.Identify(r)
	}
	if id == nil || id.UserID == "" {
		return
	}
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := p.quotaStore.Upsert(ctx, id.UserID, st); err != nil {
			p.logger.WarnContext(r.Context(), "proxy: quota upsert failed", "conversation", convID, "user", id.Username, "error", err)
		}
	}()
}

// recordRawTrace writes the debug request/response pair, if recording is on
// for this request. Every terminal path in streamAndCapture calls it, because
// the turns worth switching this on for are the ones that fail: a mislabeled
// 2xx, a truncated stream, an unparseable body. respBody may be partial.
func (p *MessagesProxy) recordRawTrace(ctx context.Context, r *http.Request, resp *http.Response, cr captureRef, upstream, model string, respBody []byte, errText string, elapsed time.Duration) {
	if p.rawTrace == nil || (!p.rawTraceAll && !cr.recordRequests) {
		return
	}
	respStatus := resp.StatusCode
	convID := cr.convID
	// cr.req is set only when capture began, which is when this field was filled
	// before the parse was threaded through: a capture-less proxy still records
	// the pair, without the request body.
	var reqBody json.RawMessage
	if cr.req != nil {
		reqBody = cr.req.Raw()
	}
	_ = p.rawTrace.Insert(ctx, rawtrace.RawHTTPRequest{
		Source:         "proxy",
		Model:          model,
		Upstream:       upstream,
		ReqMethod:      "POST",
		ReqPath:        "/v1/messages",
		ReqHeaders:     upstreamReqHeaders(resp),
		ReqBody:        reqBody,
		RespStatus:     &respStatus,
		RespHeaders:    upstreamRespHeaders(resp),
		RespBody:       respBody,
		Error:          errText,
		LatencyMS:      int(elapsed.Milliseconds()),
		ConversationID: &convID,
	})
}

func (p *MessagesProxy) streamAndCapture(w http.ResponseWriter, r *http.Request, resp *http.Response, cr captureRef, upstream, model string, start time.Time, stream bool) {
	// Runs on every branch below (error, malformed, success) — a 429 is
	// exactly the response most worth capturing quota data off.
	p.captureQuota(r, resp, upstream, cr.convID)
	// A 4xx/5xx is a small, non-streamed error body — handle it before touching
	// the streaming path so we can buffer, surface the provider's real message
	// to the client, and capture it. (The Messages API never responds 3xx, so
	// treating <400 as a stream to tee is safe.)
	if resp.StatusCode >= 400 {
		p.handleUpstreamError(w, r, resp, cr, upstream, model, start)
		return
	}
	// A 2xx whose Content-Type doesn't match the requested shape is not a
	// response — it's a gateway error page wearing a success status (seen from
	// OpenRouter's shared pool under provider exhaustion: HTTP 200 with a plain
	// text error body). Forwarding it hands the client an unparseable "success"
	// it cannot retry; surface it as the upstream failure it actually is.
	if !contentTypeMatches(resp.Header.Get("Content-Type"), stream) {
		p.handleMalformedSuccess(w, r, resp, cr, upstream, model, start, stream)
		return
	}
	for k, vs := range resp.Header {
		for _, v := range vs {
			w.Header().Add(k, v)
		}
	}
	w.WriteHeader(resp.StatusCode)
	var acc bytes.Buffer
	body := io.TeeReader(resp.Body, &acc)
	flusher, _ := w.(http.Flusher)
	if flusher == nil {
		// Without a Flusher every SSE event (including keep-alive pings) sits in
		// net/http's buffer until it fills — the client's stall detector will
		// abort long turns. Loud because it means a middleware broke streaming.
		p.logger.WarnContext(r.Context(), "proxy: ResponseWriter is not an http.Flusher; SSE responses will buffer", "conversation", cr.convID)
	}
	buf := make([]byte, 16*1024)
	var streamErr error    // a real mid-stream read error (not clean io.EOF)
	clientGone := false    // client disconnected mid-stream (w.Write failed)
	lastByte := time.Now() // when the last upstream byte arrived (starts at header time)
	for {
		n, rerr := body.Read(buf)
		if n > 0 {
			lastByte = time.Now()
			if _, werr := w.Write(buf[:n]); werr != nil {
				p.logger.WarnContext(r.Context(), "proxy: client write failed mid-stream", "conversation", cr.convID, "error", werr)
				clientGone = true
				break // client went away; record as aborted below, not complete
			}
			if flusher != nil {
				flusher.Flush()
			}
		}
		if rerr != nil {
			if !errors.Is(rerr, io.EOF) {
				streamErr = rerr // surfaced once below as "llm turn truncated"
			}
			break
		}
	}

	elapsed := time.Since(start)
	user := p.requestUser(r)
	// A mid-stream read error that truncated the body is a failed turn, not a
	// clean completion. (Upstream 4xx/5xx is handled before streaming begins, in
	// handleUpstreamError.)
	if streamErr != nil {
		// last_byte_ago disambiguates the two stall stories: ~0 means bytes were
		// still flowing when the stream died (proxy→client hop or client gave up
		// early); tens of seconds means upstream went quiet first and the client's
		// stall detector correctly bailed.
		stall := latency(time.Since(lastByte))
		if r.Context().Err() != nil {
			// Inbound request context canceled — the client hung up (stall-detector
			// abort, Esc, disconnect) and the cancel propagated into our upstream
			// read. Upstream is not implicated.
			p.logger.WarnContext(r.Context(), "llm turn aborted", "conversation", cr.convID, "user", user, "upstream", upstream, "model", model, "reason", "client canceled", "bytes", acc.Len(), "last_byte_ago", stall, "latency", latency(elapsed))
			reason := "client canceled mid-stream (last upstream byte " + stall + " earlier)"
			recordSpanError(r.Context(), reason)
			p.metrics.ObserveTurnError(r.Context(), upstream, "anthropic", errclass.ClientCanceled, elapsed)
			rawCtx, rawCancel := context.WithTimeout(context.WithoutCancel(r.Context()), 60*time.Second)
			p.recordRawTrace(rawCtx, r, resp, cr, upstream, model, acc.Bytes(), reason, elapsed)
			rawCancel()
			p.failTurn(r, cr, reason)
			return
		}
		p.logger.WarnContext(r.Context(), "llm turn truncated", "conversation", cr.convID, "user", user, "upstream", upstream, "model", model, "error", streamErr, "bytes", acc.Len(), "last_byte_ago", stall, "latency", latency(elapsed))
		reason := "mid-stream read error: " + streamErr.Error()
		recordSpanError(r.Context(), reason)
		p.metrics.ObserveTurnError(r.Context(), upstream, "anthropic", errclass.StreamError, elapsed)
		rawCtx, rawCancel := context.WithTimeout(context.WithoutCancel(r.Context()), 60*time.Second)
		p.recordRawTrace(rawCtx, r, resp, cr, upstream, model, acc.Bytes(), reason, elapsed)
		rawCancel()
		p.failTurn(r, cr, reason)
		return
	}
	if clientGone {
		// The client disconnected mid-stream: the accumulated body is a partial
		// response with undercounted usage. Record it errored, not 'complete', so
		// truncated turns don't pollute the capture store as clean completions.
		p.logger.WarnContext(r.Context(), "llm turn aborted", "conversation", cr.convID, "user", user, "upstream", upstream, "model", model, "reason", "client disconnected mid-stream", "bytes", acc.Len(), "last_byte_ago", latency(time.Since(lastByte)), "latency", latency(elapsed))
		recordSpanError(r.Context(), "client disconnected mid-stream")
		p.metrics.ObserveTurnError(r.Context(), upstream, "anthropic", errclass.ClientCanceled, elapsed)
		rawCtx, rawCancel := context.WithTimeout(context.WithoutCancel(r.Context()), 60*time.Second)
		p.recordRawTrace(rawCtx, r, resp, cr, upstream, model, acc.Bytes(), "client disconnected mid-stream", elapsed)
		rawCancel()
		p.failTurn(r, cr, "client disconnected mid-stream")
		return
	}

	stop, usage, canonical, diag, perr := routing.ParseCapturedResponse(resp.Header.Get("Content-Type"), acc.Bytes())
	if perr != nil {
		// A stream we could not parse must not be persisted as a clean
		// completion — record it errored (the client already got the bytes).
		// The body prefix is the only forensic trace of what the upstream
		// actually sent; without it the body vanishes with the connection.
		p.logger.WarnContext(r.Context(), "llm turn capture-parse failed", "conversation", cr.convID, "upstream", upstream, "model", model, "error", perr, "body_prefix", boundedErrorBody(acc.Bytes()))
		reason := "capture parse failed: " + perr.Error()
		recordSpanError(r.Context(), reason)
		p.metrics.ObserveTurnError(r.Context(), upstream, "anthropic", errclass.CaptureParse, time.Since(start))
		rawCtx, rawCancel := context.WithTimeout(context.WithoutCancel(r.Context()), 60*time.Second)
		p.recordRawTrace(rawCtx, r, resp, cr, upstream, model, acc.Bytes(), reason, elapsed)
		rawCancel()
		p.failTurn(r, cr, reason)
		return
	}
	if len(diag.Anomalies) > 0 {
		// Reassembly skipped one or more events it could not fold in — an
		// unsupported content delta, an out-of-order block index, an in-band
		// error event. Capture is best-effort: the client already has the bytes
		// and the events that did accumulate are intact, so the turn is recorded
		// as the completion it was and the anomaly is reported here instead.
		// Loud on purpose — this is the only signal that a provider shipped a
		// stream shape the codec does not model yet.
		p.logger.WarnContext(r.Context(), "llm turn: capture skipped stream events",
			"conversation", cr.convID, "message", capture.MessageIDFromCanonical(canonical),
			"user", user, "upstream", upstream, "model", model,
			"reported", len(diag.Anomalies), "detail", diag.Anomalies)
	}
	if len(diag.Repaired) > 0 {
		// A tool_use input block failed to reassemble cleanly (an upstream SSE
		// glitch, not a client-visible problem — the client already got the
		// correct bytes); usage/canonical are otherwise intact, so the turn is
		// still recorded as a normal completion below.
		p.logger.WarnContext(r.Context(), "llm turn: tool input repaired", "conversation", cr.convID, "upstream", upstream, "model", model, "detail", diag.Repaired)
	}
	turnFields := []any{
		"conversation", cr.convID, "user", user, "upstream", upstream, "model", model,
		"upstream_provider", p.guard.Slug(usage.Provider),
		"input_tokens", usage.InputTokens, "output_tokens", usage.OutputTokens,
		"cache_read_tokens", usage.CacheReadTokens, "cache_creation_tokens", usage.CacheCreationTokens,
		"cache_pct", cachePct(usage),
		"stop_reason", stop, "latency", latency(elapsed),
	}
	p.logger.InfoContext(r.Context(), "llm turn", append(turnFields, p.costFields(r, cr.convID, model, usage)...)...)
	setUsageAttributes(trace.SpanFromContext(r.Context()), usage)
	turnOutcome := "complete"
	if diag.StreamError != "" {
		// The provider ended the stream with an in-band error: what arrived is
		// stored, but the turn did not finish. Report it as a failed turn.
		turnOutcome = "error"
		reason := "stream error: " + diag.StreamError
		recordSpanError(r.Context(), reason)
		p.logger.WarnContext(r.Context(), "llm turn ended by an in-band stream error",
			"conversation", cr.convID, "user", user, "upstream", upstream, "model", model, "error", diag.StreamError)
		if cr.outcome != nil && cr.outcome.turnFailure == "" {
			cr.outcome.turnFailure = reason
		}
	}
	p.metrics.ObserveTurn(r.Context(), upstream, turnOutcome, "anthropic", elapsed, usage)
	// A clean completion is the upstream verdict that clears the rate-limit
	// watch: the model answered, so nothing is waiting on a reset (see the
	// Controller side, ratelimit_resume.go). A stream cut short by an in-band
	// error is not one.
	if s := rateLimitWatchable(cr); s != "" && diag.StreamError == "" && p.rateLimitObserver != nil {
		p.rateLimitObserver.TurnSucceeded(s)
	}
	if upstream == "openrouter" {
		p.guard.Observe(time.Now(), routing.Observation{
			Provider: usage.Provider, Model: model, Conversation: cr.convID,
			PrefixHash: cr.prefixHash, InputTokens: usage.InputTokens, CacheReadTokens: usage.CacheReadTokens,
		})
	}
	// Detached: a mid-stream client disconnect cancels r.Context(), but capture
	// writes (including the raw trace below) happen after streaming ends and
	// must still complete so the turn isn't stranded 'pending' and the trace
	// isn't silently dropped by the same cancellation.
	capCtx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), 60*time.Second)
	defer cancel()
	// Raw trace: record the debug request/response pair.
	p.recordRawTrace(capCtx, r, resp, cr, upstream, model, acc.Bytes(), "", elapsed)
	if !cr.on {
		return
	}
	// The whole call is recorded in one transaction; a failure records nothing
	// of it and the failure path below keeps what cannot be re-derived.
	ownMsg := capture.MessageIDFromCanonical(canonical)
	if cr.hasBilling {
		p.logger.DebugContext(r.Context(), "claude thread",
			"conversation", cr.convID, "turn", cr.turnID,
			"is_subagent", cr.isSubagent, "entrypoint", cr.billing.Entrypoint,
			"prev_message_id", cr.prevMessageID, "own_message_id", ownMsg,
			"chained", cr.prevMessageID != "")
	}
	result := capture.TurnResult{
		TurnID: cr.turnID, CreatedAt: cr.createdAt, ConversationID: cr.convID, Model: usage.Model,
		Response: nil, StopReason: stop, Upstream: upstream,
		InputTokens: usage.InputTokens, OutputTokens: usage.OutputTokens,
		CacheReadTokens: usage.CacheReadTokens, CacheCreationTokens: usage.CacheCreationTokens, CacheCreation1hTokens: usage.CacheCreation1hTokens,
		LatencyMS: int(elapsed.Milliseconds()),
	}
	if cr.replacement && cr.threadID == "" {
		handover := cr.handover
		if cr.outcome.turnFailure != "" {
			handover = ""
		}
		capCtx = capture.WithReplacementClear(capCtx, handover)
	}
	if cerr := p.store.CompleteCapturedTurn(capCtx, capture.TurnCompletion{
		TurnResult: result, Session: cr.session, PrevMessageID: cr.prevMessageID, OwnMessageID: ownMsg,
		IsSubagent: cr.isSubagent, Req: cr.req, PrefixHash: cr.prefixHash, PrefixKey: cr.prefixKey, Canonical: canonical,
	}); cerr != nil {
		p.logger.WarnContext(r.Context(), "proxy capture: complete captured turn failed", "conversation", cr.convID, "error", cerr)
		p.failCompletion(r, cr, result, ownMsg, cerr)
		return
	}
	cr.outcome.responseMessageID = ownMsg
	cr.outcome.complete = true
	if cr.authenticated && cr.generation != 0 && cr.claudeSession != "" && stop == "tool_use" && cr.outcome.turnFailure == "" {
		cr.outcome.compactCalls = compactInvocations(canonical)
	}
}

// failTurn resolves a begun capture turn as errored (best-effort) so a handled
// error path never strands the row 'pending'. No-op when capture is off. Uses a
// detached context: r.Context() may already be canceled (client disconnect).
func (p *MessagesProxy) failTurn(r *http.Request, cr captureRef, reason string) {
	if !cr.on {
		return
	}
	capCtx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), 15*time.Second)
	defer cancel()
	p.failTurnCtx(capCtx, cr, reason)
}

// failCompletion records a call whose response arrived but whose capture
// transaction failed. Best-effort and in this order, on detached contexts so the
// tail stays inside gateStallTimeout: the call's usage (the provider billed it
// whatever happened to our write), the thread identity (a founding subagent turn
// must keep it), and the request nodes (the last call of a session has no later
// call to re-send them).
//
// A turn that is already complete is left alone by the store methods themselves:
// the transaction landed and only the answer was lost, so re-writing its thread or
// its request nodes would move the head back onto nodes a later turn has moved
// past.
func (p *MessagesProxy) failCompletion(r *http.Request, cr captureRef, result capture.TurnResult, ownMsg string, cerr error) {
	reason := "capture completion failed: " + cerr.Error()
	if cr.outcome != nil && cr.outcome.failure == "" {
		cr.outcome.failure = reason
	}
	if cr.outcome != nil && cr.outcome.turnFailure == "" {
		cr.outcome.turnFailure = reason
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), 15*time.Second)
	defer cancel()
	if ferr := p.store.FailCompletedTurn(ctx, result, reason); ferr != nil {
		// The billed usage must not be lost to a transient failure of the one write
		// that carries it, so the usage-bearing update gets a second, fresh context
		// before anything falls back to a status-only write.
		p.logger.WarnContext(ctx, "proxy capture: fail-completed-turn failed; retrying", "conversation", cr.convID, "error", ferr)
		rctx, rcancel := context.WithTimeout(context.WithoutCancel(r.Context()), 15*time.Second)
		defer rcancel()
		if ferr2 := p.store.FailCompletedTurn(rctx, result, reason); ferr2 != nil {
			p.logger.WarnContext(rctx, "proxy capture: fail-completed-turn retry failed; the turn keeps no usage", "conversation", cr.convID, "error", ferr2)
			if ferr3 := p.store.FailTurn(rctx, cr.turnID, cr.createdAt, reason); ferr3 != nil {
				p.logger.WarnContext(rctx, "proxy capture: fail-turn failed", "conversation", cr.convID, "error", ferr3)
			}
		}
	}
	if terr := p.store.RecordThread(ctx, cr.session, cr.convID, cr.turnID, cr.createdAt, cr.prevMessageID, ownMsg, cr.isSubagent); terr != nil {
		p.logger.WarnContext(ctx, "proxy capture: record thread failed", "conversation", cr.convID, "error", terr)
	}
	_ = p.decomposeRequestCtx(ctx, cr)
}

// failTurnCtx is failTurn against a caller-supplied context, so a fail path that
// also issues other capture writes can share one detached context instead of
// opening a second. No-op when capture is off.
func (p *MessagesProxy) failTurnCtx(ctx context.Context, cr captureRef, reason string) {
	if cr.outcome != nil && cr.outcome.turnFailure == "" {
		cr.outcome.turnFailure = reason
	}
	if !cr.on {
		return
	}
	if ferr := p.store.FailTurn(ctx, cr.turnID, cr.createdAt, reason); ferr != nil {
		p.logger.WarnContext(ctx, "proxy capture: fail-turn failed", "conversation", cr.convID, "error", ferr)
	}
}

// maxCapturedErrorBody bounds how much of an upstream error body is folded into
// a failed turn's reason. Provider 4xx bodies are small JSON; the cap only
// guards against a pathological upstream, not normal errors.
const maxCapturedErrorBody = 8 << 10 // 8 KiB

// boundedErrorBody returns a trimmed, size-bounded copy of an upstream error
// body suitable for storing and logging. Empty in → empty out.
func boundedErrorBody(b []byte) string {
	b = bytes.TrimSpace(b)
	if len(b) == 0 {
		return ""
	}
	if len(b) > maxCapturedErrorBody {
		// Cut on a valid UTF-8 boundary: a raw byte offset can split a multi-byte
		// rune, and the invalid tail would break a UTF8 log sink or a text/jsonb
		// column insert (dropping the very capture this preserves).
		return strings.ToValidUTF8(string(b[:maxCapturedErrorBody]), "") + "…(truncated)"
	}
	return string(b)
}

// decomposeRequestCtx decomposes cr.req into conversation_message rows on a
// fail path against a caller-supplied context, so it can share the fail path's
// one detached context. No-op (nil) when capture is off. A failure is returned:
// the request rows were not stored and the caller records that on the turn.
func (p *MessagesProxy) decomposeRequestCtx(ctx context.Context, cr captureRef) error {
	if !cr.on {
		return nil
	}
	if cr.replacement && cr.threadID == "" {
		ctx = capture.WithReplacementClear(ctx, "")
	}
	if _, derr := p.store.DecomposeRequest(ctx, cr.convID, cr.turnID, cr.createdAt, cr.prefixKey, cr.req, cr.prevMessageID); derr != nil {
		p.logger.WarnContext(ctx, "proxy capture: decompose request (failed turn) failed", "conversation", cr.convID, "error", derr)
		return derr
	}
	return nil
}

// handleUpstreamError forwards a non-2xx upstream response to the client and
// records the failed turn. It buffers the (small) error body so it can (a)
// surface the provider's real message — OpenRouter wraps the actionable detail
// in error.metadata.raw, which a client showing only the top-level
// error.message otherwise never sees — and (b) store it, making the failure
// diagnosable from the capture store alone.
func (p *MessagesProxy) handleUpstreamError(w http.ResponseWriter, r *http.Request, resp *http.Response, cr captureRef, upstream, model string, start time.Time) {
	raw, rerr := io.ReadAll(resp.Body)
	if rerr != nil {
		// The error body is small; a read failure means the upstream connection
		// dropped mid-delivery. Note it so the failed turn isn't a silent,
		// bodyless mystery, and still forward whatever bytes did arrive.
		p.logger.WarnContext(r.Context(), "proxy: reading upstream error body failed", "conversation", cr.convID, "error", rerr, "bytes", len(raw))
	}
	elapsed := time.Since(start)
	user := p.requestUser(r)

	clientBody, surfaced := raw, false
	if s, ok := surfaceProviderError(raw); ok {
		clientBody, surfaced = s, true
	}
	keyNote := ""
	if hint, ok := noKeyHint(usedKeyFrom(r), resp.StatusCode); ok {
		clientBody = appendErrorNote(clientBody, " ("+hint+")")
		surfaced = true
		keyNote = "; " + hint
	}
	if u := usedKeyFrom(r); u != nil && (resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusPaymentRequired || resp.StatusCode == http.StatusForbidden || routing.CreditExhausted(resp.StatusCode, raw)) {
		if provider, name, ok := userKeyLabel(u.id); ok {
			clientBody = annotateProviderKeyError(clientBody, provider, name)
			surfaced = true
			keyNote = fmt.Sprintf("; provider key %q for %s failed", name, provider)
		}
	}
	for k, vs := range resp.Header {
		// Content-Length is recomputed below. When we rewrote the body to
		// plaintext, an upstream Content-Encoding would mislabel it, so drop that
		// too — but only then; a passthrough body keeps upstream's encoding.
		if strings.EqualFold(k, "Content-Length") || (surfaced && strings.EqualFold(k, "Content-Encoding")) {
			continue
		}
		for _, v := range vs {
			w.Header().Add(k, v)
		}
	}
	w.Header().Set("Content-Length", strconv.Itoa(len(clientBody)))
	w.WriteHeader(resp.StatusCode)
	if _, werr := w.Write(clientBody); werr != nil {
		p.logger.WarnContext(r.Context(), "proxy: client write failed on error response", "conversation", cr.convID, "error", werr)
	}

	// Store the ORIGINAL upstream body (the richest form) on the turn, not the
	// client-facing rewrite.
	errBody := boundedErrorBody(raw)
	reason := "upstream status " + strconv.Itoa(resp.StatusCode)
	if rerr != nil {
		reason += " (error body read failed: " + rerr.Error() + ")"
	}
	if errBody != "" {
		reason += ": " + errBody
	}
	reason += keyNote
	p.logger.WarnContext(r.Context(), "llm turn failed", "conversation", cr.convID, "user", user, "upstream", upstream, "model", model, "status", resp.StatusCode, "body", errBody, "latency", latency(elapsed))
	recordSpanError(r.Context(), reason)
	p.metrics.ObserveTurnError(r.Context(), upstream, "anthropic", errclass.FromHTTP(resp.StatusCode, []byte(errBody)), elapsed)
	// A 429 is the one upstream rejection the daemon acts on itself: the
	// auto-resume watch marks the child rate-limited (with the reset time when
	// the response names one) so the child's idle transition can schedule a
	// resume instead of leaving the task stalled until a human notices.
	p.notifyRateLimited(cr, resp)
	// Detached: r.Context() may already be canceled (client hung up) by the time
	// these capture writes — including the raw trace below — run. Same budget as
	// the success-path capCtx above: this does the same raw-trace-insert +
	// fail-turn + decompose sequence, and each of those now retries transient DB
	// errors internally (retryDB), so the outer budget must be wide enough to
	// cover more than one attempt.
	capCtx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), 60*time.Second)
	defer cancel()
	// Raw trace: record the failed request/response pair.
	p.recordRawTrace(capCtx, r, resp, cr, upstream, model, raw, errBody, elapsed)
	// Resolve the failed turn and decompose the request (so the turn is inspectable —
	// the messages/prefix that triggered the error are what you need to see) under the
	// same shared detached context.
	if cr.on {
		p.failTurnCtx(capCtx, cr, reason)
		if derr := p.decomposeRequestCtx(capCtx, cr); derr != nil {
			if cr.outcome != nil && cr.outcome.failure == "" {
				cr.outcome.failure = "decompose request failed: " + derr.Error()
			}
			p.failTurnCtx(capCtx, cr, reason+"; decompose request failed: "+derr.Error())
		}
	}
}

// notifyRateLimited tells the daemon's auto-resume watch that a main-thread
// request was rejected with 429, carrying the best-known reset time from the
// response's reset headers. Called from handleUpstreamError, which owns every
// upstream 4xx/5xx; a 429 retried away against a fallback never reaches here,
// and a 429 Claude Code later recovers from is cleared by the success path's
// TurnSucceeded before the child's next idle transition can schedule on it.
func (p *MessagesProxy) notifyRateLimited(cr captureRef, resp *http.Response) {
	if resp.StatusCode != http.StatusTooManyRequests || p.rateLimitObserver == nil {
		return
	}
	s := rateLimitWatchable(cr)
	if s == "" {
		return
	}
	p.rateLimitObserver.RateLimited(s, rateLimitResetAt(resp.Header))
}

// rateLimitWatchable returns the session id to report to the rate-limit
// observer, or "" when this response must not drive it: capture is off (the
// request is not attributable to a child), the request belongs to a Task
// subagent's thread (its 429 must not schedule a resume for the parent — the
// parent sees the failed tool call itself and decides), or the request carried
// no X-Rafiki-Session at all (a hand-configured client). For a daemon-spawned
// child the session header IS the child id (see proxyChildEnv / cmd_daraja.go).
func rateLimitWatchable(cr captureRef) string {
	if !cr.on || cr.isSubagent || cr.session == "" || (cr.replacement && cr.threadID != "") {
		return ""
	}
	return cr.session
}

// rateLimitResetAt extracts the best-known time a rejecting rate limit clears
// from an upstream 429's headers, for the auto-resume scheduler. Priority:
// the Anthropic unified-limit reset headers (OAuth passthrough — the window
// whose status is not "allowed" is the one doing the limiting; when none is
// identifiable, the earliest reset of any window, since firing early only
// re-arms), then the generic Retry-After header, then zero (unknown — the
// scheduler falls back to its own backoff ladder).
func rateLimitResetAt(h http.Header) time.Time {
	if st, ok := quota.ParseHeaders(h); ok {
		var limiting, anyReset []time.Time
		for _, w := range []quota.Window{st.FiveH, st.SevenD} {
			if w.ResetAt == nil {
				continue
			}
			anyReset = append(anyReset, *w.ResetAt)
			if w.Status != "" && w.Status != "allowed" {
				limiting = append(limiting, *w.ResetAt)
			}
		}
		if len(limiting) > 0 {
			return earliestTime(limiting)
		}
		if len(anyReset) > 0 {
			return earliestTime(anyReset)
		}
	}
	return parseRetryAfterHeader(h.Get("Retry-After"))
}

func earliestTime(ts []time.Time) time.Time {
	out := ts[0]
	for _, t := range ts[1:] {
		if t.Before(out) {
			out = t
		}
	}
	return out
}

// parseRetryAfterHeader parses an RFC 7231 §7.1.1.1 Retry-After value: either
// a delay-seconds integer or an HTTP-date. Zero on absence or an unparseable
// value — the caller treats that as unknown, never as "already reset".
func parseRetryAfterHeader(v string) time.Time {
	if v == "" {
		return time.Time{}
	}
	if secs, err := strconv.Atoi(strings.TrimSpace(v)); err == nil && secs >= 0 {
		return time.Now().Add(time.Duration(secs) * time.Second)
	}
	if t, err := http.ParseTime(v); err == nil {
		return t
	}
	return time.Time{}
}

// requestUser resolves the caller's username for turn logs, or "<unknown>".
func (p *MessagesProxy) requestUser(r *http.Request) string {
	if p.auth != nil {
		if id := p.auth.Identify(r); id != nil && id.Username != "" {
			return id.Username
		}
	}
	return "<unknown>"
}

// surfaceProviderError unwraps OpenRouter's provider-error envelope so the
// client sees the real reason. On a provider rejection OpenRouter returns
//
//	{"error":{"message":"Provider returned error","metadata":{"raw":"<json>",
//	 "provider_name":"OpenAI"}}}
//
// where the actionable detail (e.g. an unsupported value and the allowed set)
// lives in metadata.raw. Lift raw.error.message into the top-level
// error.message, prefixed with the provider name when present (e.g.
// "OpenAI: ..."), preserving the rest of the body, so a client that displays
// error.message (Claude Code) shows it. Returns (nil, false) when the body is
// not such an envelope — the caller then passes the original through unchanged.
func surfaceProviderError(body []byte) ([]byte, bool) {
	var env struct {
		Error struct {
			Metadata struct {
				Raw          string `json:"raw"`
				ProviderName string `json:"provider_name"`
			} `json:"metadata"`
		} `json:"error"`
	}
	if err := json.Unmarshal(body, &env); err != nil || env.Error.Metadata.Raw == "" {
		return nil, false
	}
	var inner struct {
		Error struct {
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal([]byte(env.Error.Metadata.Raw), &inner); err != nil || inner.Error.Message == "" {
		return nil, false
	}
	detail := inner.Error.Message
	if pn := env.Error.Metadata.ProviderName; pn != "" {
		detail = pn + ": " + detail
	}
	// Rewrite only the top-level error.message, preserving the rest of the
	// structure the client expects. UseNumber keeps integer fields exact through
	// the round-trip (a plain map decode would widen them to float64).
	var generic map[string]any
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	if err := dec.Decode(&generic); err != nil {
		return nil, false
	}
	errObj, ok := generic["error"].(map[string]any)
	if !ok {
		return nil, false
	}
	errObj["message"] = detail
	out, err := json.Marshal(generic)
	if err != nil {
		return nil, false
	}
	return out, true
}

// authorAttribution decides a turn's author_kind and source from the request.
//
// author_kind exists to separate "the human typed this" from "the human's agent
// typed this" (migration 0001: 'human' | 'agent' | 'system'), and it was
// hardcoded "human", so every Claude Code Task subagent turn was recorded as
// human-authored. cc_is_subagent is present-only-when-true, so an absent key
// and an absent header both mean the main thread.
//
// The source suffix is applied ONLY to a claude entrypoint: X-Rafiki-Source is
// how one proxy serves a TUI, a slack bot and diagnose, and a subagent marker
// must not overwrite an entrypoint it did not set.
func authorAttribution(reqBody []byte, source string) (authorKind, outSource string) {
	b, ok := claudethread.BillingFromRequest(reqBody)
	return authorAttributionParsed(b, ok, source)
}

// authorAttributionParsed is the decision table behind authorAttribution,
// taking an already-parsed billing header so the client-driven path (which
// reads it off the request's one parse in beginCapture) does not lex the body a
// second time. The reqBody variant remains for callers with no parsed header in
// hand (the OpenAI face) and for the unit tests pinning the table.
func authorAttributionParsed(b claudethread.Billing, ok bool, source string) (authorKind, outSource string) {
	if !ok || !b.IsSubagent {
		return "human", source
	}
	if source == "claude" {
		return "agent", "claude-subagent"
	}
	return "agent", source
}

// beginCapture correlates the session and write-aheads the request
// (InsertTurnIntent — deliberately synchronous, before the upstream call).
// Decomposing reqBody into conversation_message rows is DB I/O and is
// deferred to streamAndCapture's post-stream block so it never gates the
// proxied request; beginCapture computes NO response ordinal at all —
// DecomposeRequest resolves the (possibly rebased) horizon itself, post-stream,
// where the DB read belongs. cr.on=false (proxy still forwards) on any failure
// setting up the turn itself.
//
// Thread routing (three cases):
//
//  1. The request's diagnostics.previous_message_id resolves to a turn in the
//     session's family → that turn's thread (the main thread keeps the bare
//     session ref; a subagent thread resolves to its branch).
//
//  2. No resolvable predecessor AND the session family does not exist yet →
//     the session's MAIN founding turn: bare ref, thread_id NULL.
//
//  3. No resolvable predecessor AND the family exists AND the request carries
//     cc_is_subagent → an INDEPENDENT thread founding its first request (a
//     Task subagent; the titler and the quota probe do NOT carry the flag in
//     measured traffic and keep the root-row behavior): the turn id is
//     pre-minted HERE, threadID = that id, and the request routes to
//     <session>:<id> from its first request. Founding on
//     the branch is what gives the thread its own conversation, and therefore
//     its own tree: landed on the root row, a founding request that names no
//     predecessor opens a second root inside the main thread's history, and the
//     thread has no row of its own for later turns to resolve. A synthetic child is
//     materialized here too — but only when the founder DECLARES CLIENT TOOLS,
//     so a single-turn subagent still appears in the rail while Claude Code's
//     tool-call helpers (WebFetch, WebSearch), which carry the same flag and
//     fork the same way, do not. See the EnsureThreadChild call below.
//
//     The cc_is_subagent requirement is load-bearing, not decorative: a
//     MAIN-thread request can also arrive with no resolvable predecessor on
//     an existing family (Claude Code's post-compaction request, whose
//     history was replaced by a summary (TestMessagesProxyCompactionRebases)
//     drives exactly that shape). The flag is absent on every main-thread
//     turn and present on every non-main one, so it is what separates "the
//     main thread continues" from "an independent thread starts". A founder
//     that omits the flag keeps the pre-fix behavior (root row), never a
//     spuriously forked main thread.
func (p *MessagesProxy) beginCapture(r *http.Request, req *anthropicreq.Request, model string, keyForEnvelope func([]byte) (string, error), permit CapturePermit) captureRef {
	if p.store == nil {
		return captureRef{} // capture-less (no store configured)
	}
	ownerUserID := p.requestOwner(r)
	// Source lets a single proxy serve multiple entrypoints (Claude Code, a TUI, a
	// slack bot): the client stamps X-Rafiki-Source; default to the conversation's
	// own entrypoint. These are interactive, human-driven sessions.
	//
	// Conversation-row population on this (client-driven) path: owner_user_id
	// comes from the Authenticator (a conversations.users id; NULL when
	// anonymous or when the caller is not a user — the username is resolved at
	// read time through the FK and is never stored on the row); model is
	// backfilled by the first turn's resolved model
	// (first-seen wins); external_ref is X-Rafiki-Session — WITHOUT the
	// header each request DELIBERATELY becomes its own conversation (no
	// implicit correlation heuristics: guessing by owner or time would merge
	// genuinely separate sessions); persona is intentionally NULL — personas
	// are a launcher/library concept the proxy never sees (an
	// X-Rafiki-Persona header is the future hook if that changes).
	source := r.Header.Get("X-Rafiki-Source")
	if source == "" {
		source = "claude"
	}
	session := r.Header.Get("X-Rafiki-Session")
	baseRef := capture.ConversationRef{
		OriginEntrypoint: source, DrivenBy: "client",
		OwnerUserID: ownerUserID, ExternalRef: session,
	}
	// Which of the session's threads is this? Claude Code sends the main
	// thread, every Task subagent and the titler under one session header, so
	// without this they share a conversation row and therefore one tree.
	// One indexed lookup; a miss is a thread root, never a guess.
	// The thread signals come off the request's ONE decode and are carried on the
	// captureRef: streamAndCapture and RecordThread's call site use the carried
	// values, so a multi-MB conversation body is never re-read for the same two
	// fields.
	prevMsg := req.PreviousMessageID()
	billing, hasBilling := req.Billing()
	isSubagent := billing.IsSubagent
	threadID := ""
	mintedTurnID := "" // set only for an independent thread's founding request
	if session != "" {
		tid, terr := p.store.ThreadOfPredecessorInSession(r.Context(), session, prevMsg)
		switch {
		case terr != nil:
			p.logger.WarnContext(r.Context(), "proxy capture: thread lookup failed", "session", session, "error", terr)
		case tid != "":
			threadID = tid
		default:
			// No resolvable predecessor. Family absent → the session's main
			// founding turn (bare ref, threadID ""). Family present AND the
			// request carries cc_is_subagent → an independent thread (Task
			// subagent): pre-mint the founding turn's id and route this request
			// to the branch named after it, so its ordinal space never touches
			// the main thread's rows. An unflagged founder (the titler and the
			// quota probe in measured traffic) keeps the pre-fix root-row
			// behavior. A probe error is treated as family-absent (the pre-fix
			// behavior), never as evidence of a thread.
			family := false
			if probe, ok := p.store.(interface {
				SessionFamilyExists(ctx context.Context, session string) (bool, error)
			}); ok {
				family, terr = probe.SessionFamilyExists(r.Context(), session)
				if terr != nil {
					p.logger.WarnContext(r.Context(), "proxy capture: session family probe failed", "session", session, "error", terr)
					family = false
				}
			}
			if family && isSubagent {
				mintedTurnID = uuid.Must(uuid.NewV7()).String()
				threadID = mintedTurnID
			}
		}
	}
	// At cutover, helper traffic cannot claim the main conversation's
	// clear marker even if there is no thread hint or the predecessor is main.
	if permit.Replacement && threadID == "" && (isSubagent || !req.DeclaresClientTools()) {
		mintedTurnID = uuid.Must(uuid.NewV7()).String()
		threadID = mintedTurnID
	}

	convID, err := p.store.ResolveThreadConversation(r.Context(), baseRef, threadID)
	if err != nil {
		p.logger.WarnContext(r.Context(), "proxy capture: ensure-conversation failed", "error", err)
		if session != "" {
			return captureRef{session: session, threadID: threadID, refused: "ensure conversation: " + err.Error(), outcome: &captureOutcome{}}
		}
		return captureRef{}
	}
	// A non-root thread that can ACT is a Task subagent. Give it a child record
	// so lineage, the rail, rafiki list, agent_list and cost rollup all see it.
	// Never for the root thread, which is already a real child. Called from
	// here (not only after a later turn resolves) so a single-turn subagent's
	// synthetic child materializes on its founding request.
	//
	// The client-tools gate is what keeps Claude Code's per-tool-call model
	// helpers out of the rail: the WebFetch summarizer and the WebSearch driver
	// both carry cc_is_subagent (the flag means "not the main thread"), both
	// arrive predecessor-less, and both correctly fork — but neither declares a
	// tool it could call, so neither is an agent. Without the gate one session
	// grew 299 single-turn synthetic children against 10 real subagents. Their
	// spend is not lost: it folds into the parent child's own cost through
	// SubtreeSelector.ExternalRefPrefixes, which is where a tool call the
	// parent made belongs anyway.
	if threadID != "" && p.threadObserver != nil && req.DeclaresClientTools() {
		if eerr := p.threadObserver.EnsureThreadChild(session, threadID, convID); eerr != nil {
			p.logger.WarnContext(r.Context(), "proxy capture: ensure thread child failed",
				"session", session, "thread", threadID, "error", eerr)
		}
	}
	// Ordering on the client path is by created_at; ordinal is unused here.
	// Request is no longer stored verbatim on the turn row — DecomposeRequest
	// below covers it as conversation_message rows.
	prefixHash := req.PrefixHash()
	// EnvelopeAndBreakpoints caches the result on req for completion and fallback.
	envelope, _, keyErr := req.EnvelopeAndBreakpoints()
	var prefixKey string
	if keyErr == nil {
		prefixKey, keyErr = keyForEnvelope(envelope)
	}
	if keyErr != nil {
		p.logger.WarnContext(r.Context(), "proxy capture: compute prefix key failed", "conversation", convID, "error", keyErr)
	}
	authorKind, turnSource := authorAttributionParsed(billing, hasBilling, source)
	turnID, createdAt, err := p.store.InsertTurnIntent(r.Context(), capture.TurnIntent{
		ID: mintedTurnID, ConversationID: convID, Ordinal: 0, Model: model,
		Source: turnSource, AuthorUserID: ownerUserID, AuthorKind: authorKind, PrefixHash: prefixHash, PrefixKey: prefixKey,
	})
	if err != nil {
		p.logger.WarnContext(r.Context(), "proxy capture: insert-intent failed", "conversation", convID, "error", err)
		if session != "" {
			return captureRef{session: session, threadID: threadID, convID: convID, refused: "insert turn intent: " + err.Error(), outcome: &captureOutcome{}}
		}
		return captureRef{convID: convID}
	}
	return captureRef{
		convID: convID, turnID: turnID, createdAt: createdAt, on: true,
		session: session, prevMessageID: prevMsg,
		isSubagent: isSubagent, hasBilling: hasBilling, billing: billing,
		req: req, prefixHash: prefixHash, prefixKey: prefixKey,
		recordRequests: r.Header.Get("X-Rafiki-Record-Requests") == "1",
		threadID:       threadID, outcome: &captureOutcome{},
	}
}

// upstreamReqHeaders builds a JSON object of the headers ACTUALLY placed on
// the wire to upstream. resp.Request is what net/http.Client.Do sent (no
// redirects occur on this path, so it is never a later hop) — reading it here
// means this reflects reality rather than a hand-picked guess at which
// headers matter, which used to silently drop everything but Content-Type,
// anthropic-version and anthropic-beta. The credential is redacted, not
// omitted, so a captured row still shows one was sent.
func upstreamReqHeaders(resp *http.Response) json.RawMessage {
	if resp.Request == nil {
		return nil
	}
	return redactedHeaderJSON(resp.Request.Header, "Authorization", "X-Api-Key")
}

// upstreamRespHeaders builds a JSON object of every header the upstream
// returned. Previously hand-picked to Content-Type and x-request-id only,
// silently dropping everything else (rate-limit headers, retry-after,
// OpenRouter's own routing metadata).
func upstreamRespHeaders(resp *http.Response) json.RawMessage {
	return redactedHeaderJSON(resp.Header)
}

// redactedHeaderJSON marshals h as a flat map, replacing the value of every
// header named in redact (case-insensitively) with the literal string
// "<redacted>" — the header stays visible (so a captured row shows a
// credential was sent at all), just not its value. Nil/empty input maps to
// SQL NULL, matching nilJSON's convention.
func redactedHeaderJSON(h http.Header, redact ...string) json.RawMessage {
	if len(h) == 0 {
		return nil
	}
	strip := make(map[string]bool, len(redact))
	for _, k := range redact {
		strip[http.CanonicalHeaderKey(k)] = true
	}
	out := make(map[string]string, len(h))
	for k, vs := range h {
		if strip[http.CanonicalHeaderKey(k)] {
			out[k] = "<redacted>"
			continue
		}
		out[k] = strings.Join(vs, ", ")
	}
	b, err := json.Marshal(out)
	if err != nil {
		return nil
	}
	return b
}

// maxPassthroughBody caps how much of a small passthrough response is buffered
// for forwarding and raw-trace recording. count_tokens and the hello probe
// return tiny JSON bodies; the cap only guards against a pathological upstream.
const maxPassthroughBody = 1 << 20 // 1 MiB

// shouldRecord reports whether raw request/response capture is on for this
// request: either globally (RAFIKI_RECORD_REQUESTS=1) or per-session via the
// X-Rafiki-Record-Requests header.
func (p *MessagesProxy) shouldRecord(r *http.Request) bool {
	return p.rawTrace != nil && (p.rawTraceAll || r.Header.Get("X-Rafiki-Record-Requests") == "1")
}

// ServeCountTokens proxies Anthropic's token-counting endpoint
// (/v1/messages/count_tokens). It shares the /v1/messages model resolution and
// upstream routing (primary + breaker + OpenRouter failover), but it does NOT
// open a capture turn: a token count is metadata, not a conversation turn. The
// response is streamed back verbatim and, when request recording is on, the
// pair is written to the raw trace store.
func (p *MessagesProxy) ServeCountTokens(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "read body", http.StatusBadRequest)
		return
	}
	req := p.parseRequest(body)
	req, model, aliasSpec, err := p.resolveAndAdapt(r, req)
	if err != nil {
		if writeModelAliasError(w, err) {
			return
		}
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	// An alias target's spec rides the request context to the provider-routing
	// layer exactly as it does on /v1/messages: a count_tokens body carries the
	// prompt, so a target asking for nodata/zdr must get them here too.
	if !aliasSpec.IsZero() {
		r = r.WithContext(withAliasSpec(r.Context(), aliasSpec))
	}
	const path = "/v1/messages/count_tokens"
	resp, upstream, err, handled := p.selectUpstream(w, r, req, model, path, captureRef{})
	if handled {
		return
	}
	if err != nil {
		http.Error(w, "upstream request failed", http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()
	p.forwardPassthrough(w, r, resp, upstream, model, path, req, start)
}

// ServeHello proxies the Anthropic connectivity preflight probe Claude Code
// sends as HEAD /api/hello. It forwards the request to the Anthropic primary
// with no model resolution or failover — a probe that fails when the primary is
// unreachable is the correct answer — and records the pair when request
// recording is on.
func (p *MessagesProxy) ServeHello(w http.ResponseWriter, r *http.Request) {
	if p.upstreamURL == "" {
		http.Error(w, ErrAnthropicNotConfigured.Error(), http.StatusBadGateway)
		return
	}
	start := time.Now()
	body, _ := io.ReadAll(r.Body) // a probe carries no body; read anyway so recording sees any bytes
	up, err := http.NewRequestWithContext(r.Context(), r.Method, p.upstreamURL+r.URL.Path, bytes.NewReader(body))
	if err != nil {
		http.Error(w, "build upstream request", http.StatusInternalServerError)
		return
	}
	if v := r.Header.Get("anthropic-version"); v != "" {
		up.Header.Set("anthropic-version", v)
	}
	if b := r.Header.Get("anthropic-beta"); b != "" {
		up.Header.Set("anthropic-beta", b)
	}
	resp, err := providerhttp.Do(p.httpClient, up)
	if err != nil {
		http.Error(w, "upstream request failed", http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()
	// A probe body is not a Messages request and nothing is derived from it; it
	// is wrapped only so the forwarder and the raw trace take one shape.
	req, _ := anthropicreq.Parse(body)
	p.forwardPassthrough(w, r, resp, "anthropic", "", r.URL.Path, req, start)
}

// forwardPassthrough copies a small, non-streamed upstream response back to the
// client and, when request recording is on, captures the request/response pair
// in the raw trace store. It deliberately does NOT open a capture turn: these
// are metadata endpoints (token counting, connectivity probes), not
// conversation turns. HEAD responses carry no body, so the body is written only
// for other methods.
func (p *MessagesProxy) forwardPassthrough(w http.ResponseWriter, r *http.Request, resp *http.Response, upstream, model, path string, req *anthropicreq.Request, start time.Time) {
	raw, rerr := io.ReadAll(io.LimitReader(resp.Body, maxPassthroughBody))
	if rerr != nil {
		p.logger.Warn("proxy: passthrough read failed", "path", path, "error", rerr)
	}
	for k, vs := range resp.Header {
		for _, v := range vs {
			w.Header().Add(k, v)
		}
	}
	w.WriteHeader(resp.StatusCode)
	if r.Method != http.MethodHead {
		if _, werr := w.Write(raw); werr != nil {
			p.logger.Warn("proxy: passthrough write failed", "path", path, "error", werr)
		}
	}
	if !p.shouldRecord(r) {
		return
	}
	respStatus := resp.StatusCode
	// Detached: recording must not fail with the request's context, and it is
	// best-effort — a slow insert must not stall the probe.
	capCtx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), 5*time.Second)
	defer cancel()
	_ = p.rawTrace.Insert(capCtx, rawtrace.RawHTTPRequest{
		Source:      "proxy",
		Model:       model,
		Upstream:    upstream,
		ReqMethod:   r.Method,
		ReqPath:     path,
		ReqHeaders:  upstreamReqHeaders(resp),
		ReqBody:     req.Raw(),
		RespStatus:  &respStatus,
		RespHeaders: upstreamRespHeaders(resp),
		RespBody:    raw,
		LatencyMS:   int(time.Since(start).Milliseconds()),
	})
}

// Parse only the tool-use blocks of the exact committed response, never the
// overlapping read-back rows used for event projection.
func compactInvocations(canonical []byte) [][32]byte {
	var response struct {
		Content []struct {
			Type  string          `json:"type"`
			Name  string          `json:"name"`
			Input json.RawMessage `json:"input"`
		} `json:"content"`
	}
	if json.Unmarshal(canonical, &response) != nil {
		return nil
	}
	var found [][32]byte
	for _, b := range response.Content {
		if b.Type == "tool_use" && b.Name == compactops.ClaudeToolName {
			if invocation, ok := compactops.ParseInvocation(b.Input); ok {
				found = append(found, invocation)
			}
		}
	}
	return found
}
