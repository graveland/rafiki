// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5/pgxpool"

	"go.graveland.dev/rafiki/pkg/conv"
	"go.graveland.dev/rafiki/pkg/embed"
	"go.graveland.dev/rafiki/pkg/fundi/tools"
	"go.graveland.dev/rafiki/pkg/insights"
	"go.graveland.dev/rafiki/pkg/llm"
	"go.graveland.dev/rafiki/pkg/memwatchdb"
	"go.graveland.dev/rafiki/pkg/msg"
	"go.graveland.dev/rafiki/pkg/providerkeys"
	"go.graveland.dev/rafiki/pkg/providerkeysdb"
	"go.graveland.dev/rafiki/pkg/providers"
	"go.graveland.dev/rafiki/pkg/recall"
	"go.graveland.dev/rafiki/pkg/recalldb"
	"go.graveland.dev/rafiki/pkg/server"
	"go.graveland.dev/rafiki/pkg/store"
	"go.graveland.dev/rafiki/pkg/users"
)

// llmCompleter issues the summarizer's completions on the daemon's own llm
// client. Every call is captured as a conversation with origin_entrypoint
// recall.SummaryEntrypoint, which recall.ExcludedEntrypoints filters out of
// the indexer's candidate queries — without that, the summarizer would
// summarize its own summaries forever.
type llmCompleter struct {
	client *llm.Client
	model  string
	// providerName is the model's provider prefix; providerKind drives the
	// ChatGPT-login summary path.
	providerName     string
	providerKind     providers.Kind
	providerFallback []string
	providers        *providers.Set
	// Background key resolution and the ChatGPT per-owner sender path.
	keys           *providerKeys
	creds          providerSenderCreds
	pool           *pgxpool.Pool
	convs          *conv.Store
	logger         *slog.Logger
	mu             sync.Mutex
	chatGPTClients map[string]*llm.Client
	// catalogModel is the model id the shared catalog indexes — the provider-
	// local half of model ("z-ai/glm-5.3-flash" for "openrouter/z-ai/glm-5.3-flash").
	// The pricing fallback queries the catalog with it: the snapshot holds
	// OpenRouter-native ids, so a provider-qualified string never matches and
	// would silently degrade every lookup to the fallback. Falls back to model
	// itself when model names no provider (a bare id is already catalog-shaped)
	// or names an unknown one.
	catalogModel string
	// catalogIDs are the ids the catalog may index the model under, in the order
	// to try them (providers.Set.CatalogIDs): catalogModel first, then a
	// Responses-kind rewrite of it ("openai/gpt-…"). Empty when no provider set
	// was supplied, in which case catalogModel alone is the one candidate.
	catalogIDs []string
	// pricer prices the call exactly like pkg/analyze's detector does; nil (a
	// client with no catalog pricing) leaves CostUSD 0.
	pricer insights.Pricer
}

var _ recall.Completer = (*llmCompleter)(nil)

// recallDeps carries the daemon services background recall work needs: key
// resolution, ChatGPT owner logins and the shared conversation store.
type recallDeps struct {
	keys   *providerKeys
	creds  providerSenderCreds
	pool   *pgxpool.Pool
	convs  *conv.Store
	logger *slog.Logger
}

// newLLMCompleter resolves the configured model against the provider set once,
// at construction: model stays the configured string (the stable identity the
// summarizer records and keys eligibility on), catalogModel is what the shared
// catalog indexes, and catalogIDs is every id it may be indexed under.
func newLLMCompleter(client *llm.Client, prov *providers.Set, model string, pricer insights.Pricer, deps ...recallDeps) *llmCompleter {
	c := &llmCompleter{client: client, model: model, catalogModel: model, pricer: pricer, providers: prov}
	c.providerName, _ = providers.SplitRaw(model)
	if len(deps) > 0 {
		d := deps[0]
		c.keys, c.creds, c.pool, c.convs, c.logger = d.keys, d.creds, d.pool, d.convs, d.logger
	}
	if prov != nil {
		if p, id, err := prov.Split(model); err == nil {
			c.catalogModel = id
			c.providerName = p.Name
			c.providerKind = p.Kind
			c.providerFallback = p.Fallback
		}
		c.catalogIDs = prov.CatalogIDs(c.catalogModel)
	}
	return c
}

// newSummaryCompleter builds the completer a summarizer pass prices its calls
// with. The pricer is catalogPricer over the client's catalog and the same
// provider registry, not the catalog's Pricing, for the reason every other
// daemon pricer goes through it: the raw lookup only resolves catalog-SHAPED
// ids, so a [summaries] model on an openai-responses provider ("gpt-6.1-sol",
// or the qualified "oa/gpt-6.1-sol") priced as 0 and the pass recorded a real
// spend as free. A nil catalog still leaves the pricer nil (unpriced).
func newSummaryCompleter(client *llm.Client, prov *providers.Set, model string, deps ...recallDeps) *llmCompleter {
	return newLLMCompleter(client, prov, model, catalogPricer(client.Catalog(), prov), deps...)
}

func (c *llmCompleter) Model() string { return c.model }

// ContextWindow resolves the model's context length from the shared catalog,
// trying every id the catalog may index the model under (see catalogIDs), the
// same candidate list the pricer uses: a Responses-kind model sized by its bare
// "gpt-…" alone would miss the "openai/gpt-…" entry and fall back to the
// unknown window, silently turning a healthy conversation's segment budget into
// the fallback. ok=false (unknown model, cold cache) is the Summarizer's
// fallback signal, not an error, and every candidate missing still reports it.
func (c *llmCompleter) ContextWindow() (int, bool) {
	ids := c.catalogIDs
	if len(ids) == 0 {
		ids = []string{c.catalogModel}
	}
	cat := c.client.Catalog()
	for _, id := range ids {
		if tokens, _, ok := cat.ContextWindow(id); ok {
			return tokens, true
		}
	}
	return 0, false
}

func (c *llmCompleter) Complete(ctx context.Context, ownerUserID, system, user string, maxTokens int) (recall.Completion, error) {
	// ownerUserID is a conversations.users id; "" is the analyze path's
	// unattributed shape for the daemon's own LLM jobs.
	sendCtx, effective, fallbacks, _, err := c.backgroundContext(ctx)
	if err != nil {
		return recall.Completion{}, err
	}
	client := c.client
	if c.providerKind == providers.KindOpenAIResponsesChatGPT {
		owner := ownerUserID
		if selOwner, _, ok := providerkeys.SelectionFrom(ctx); ok && selOwner != "" {
			owner = selOwner
		}
		chatClient, skip, err := c.chatGPTClient(ctx, owner)
		if err != nil {
			return recall.Completion{}, err
		}
		if skip {
			return recall.Completion{}, &recall.KeyUnavailableError{
				Provider: c.providerName, Name: effective, Err: recall.ErrSummarySkipped,
			}
		}
		client = chatClient
	}
	fallbackChain := fallbacks
	if fallbackChain == nil {
		fallbackChain = emptyBackgroundFallback
	}
	conv, err := client.Conversation(sendCtx,
		llm.NewConversation(ownerUserID, recall.SummaryEntrypoint),
		llm.Model(c.model), llm.SystemText(system),
		llm.Fallback(fallbackChain...))
	if err != nil {
		return recall.Completion{}, c.summaryError(sendCtx, err, effective)
	}
	resp, err := conv.Send(sendCtx, llm.UserText(user),
		llm.WithMaxTokens(int64(maxTokens)), llm.WithSource(recall.SummaryEntrypoint))
	if err != nil {
		return recall.Completion{}, c.summaryError(sendCtx, err, effective)
	}
	var text strings.Builder
	for _, blk := range resp.Content {
		if t, ok := blk.(msg.Text); ok {
			text.WriteString(t.Text)
		}
	}
	model := resp.Model
	return recall.Completion{
		Text:         text.String(),
		Model:        model,
		InputTokens:  msg.Val(resp.Usage.Input),
		OutputTokens: msg.Val(resp.Usage.Output),
		CostUSD:      completionCost(c.pricer, model, c.catalogModel, resp.Usage),
	}, nil
}

// emptyBackgroundFallback is a non-nil empty fallback chain: llm.Fallback
// treats nil as "use the provider's configured chain" and an empty non-nil
// slice as "no failover".
var emptyBackgroundFallback = []string{}

// backgroundContext attaches the background selection the summary model's
// provider uses. Background failover runs only from a central key to a central
// key: if the primary resolves to a named key there is no failover at all, and
// a fallback stays in the chain only when its own key for this conversation is
// central too. A context with no selection resolves to central only.
func (c *llmCompleter) backgroundContext(ctx context.Context) (context.Context, string, []string, bool, error) {
	owner, sel, ok := providerkeys.SelectionFrom(ctx)
	primary := c.providerName
	if primary == "" {
		return ctx, providerkeys.Central, nil, false, nil
	}
	if !ok || sel == nil {
		// No selection context means central only for every provider.
		return ctx, providerkeys.Central, c.providerFallback, false, nil
	}
	metaKeys, centralOnly, metaOK := recall.ConversationKeysFrom(ctx)
	primaryName, err := backgroundEffectiveName(ctx, c.keys, owner, primary, metaKeys, metaOK, centralOnly, sel, primary)
	if err != nil {
		return ctx, backgroundKeyFallbackName(sel[primary]), nil, false, err
	}
	named := primaryName != providerkeys.Central
	var allowed []string
	out := providerkeys.Selection{primary: primaryName}
	if !named {
		for _, fb := range c.providerFallback {
			fbName, err := backgroundEffectiveName(ctx, c.keys, owner, fb, metaKeys, metaOK, centralOnly, sel, fb)
			if err != nil {
				return ctx, primaryName, nil, false, err
			}
			if fbName == providerkeys.Central {
				allowed = append(allowed, fb)
				out[fb] = providerkeys.Central
			}
		}
	}
	if named && c.client != nil && c.client.Breakers() != nil {
		if b := c.client.Breakers().For(primary, backgroundKeyID(owner, primary, primaryName)); b != nil && b.Open() {
			return ctx, primaryName, nil, true, &recall.KeyUnavailableError{
				Provider: primary, Name: primaryName, BlockFor: 5 * time.Minute,
				Err: errors.New("provider breaker is open"),
			}
		}
	}
	return providerkeys.WithSelection(ctx, owner, out), primaryName, allowed, named, nil
}

// backgroundEffectiveName resolves the effective key name for provider from a
// conversation's authoritative map and central-only marker, then the selection
// map, then the owner's default, then central.
func backgroundEffectiveName(ctx context.Context, keys *providerKeys, owner, provider string, named map[string]string, metaOK, centralOnly bool, sel providerkeys.Selection, providerKey string) (string, error) {
	if owner == "" || centralOnly {
		return providerkeys.Central, nil
	}
	name := ""
	if sel != nil {
		name = sel[providerKey]
	}
	if name == "" && metaOK {
		name = named[provider]
	}
	if name == "" && sel != nil {
		name = sel[providerKey]
	}
	return keys.backgroundKeyName(ctx, owner, provider, name)
}

// backgroundKeyID matches the llm credential ID providerKeys.credential builds.
func backgroundKeyID(owner, provider, name string) string {
	if owner == "" || name == "" || name == providerkeys.Central {
		return "central"
	}
	return owner + "/" + provider + "/" + name
}

// summaryError translates a completion failure. Only a definitive key failure
// (missing or undecryptable key) or an upstream 401/402/403 becomes a
// *recall.KeyUnavailableError, which records a block; a transient error stays
// an ordinary error and counts as a summary failure. A refusal from a fallback
// provider is attributed to that provider and its key.
func (c *llmCompleter) summaryError(ctx context.Context, err error, effective string) error {
	if err == nil {
		return nil
	}
	if !isKeyBlockFailure(err) {
		return fmt.Errorf("recall summaries: %w", err)
	}
	provider := c.providerName
	if fb := llm.FallbackProvider(err); fb != "" {
		provider = fb
	}
	var keyErr *llm.KeyUnavailableError
	if errors.As(err, &keyErr) && keyErr.Provider != "" {
		provider = keyErr.Provider
	}
	name := effective
	if provider != c.providerName {
		name = ""
		if _, sel, ok := providerkeys.SelectionFrom(ctx); ok && sel != nil {
			name = sel[provider]
		}
		if name == "" {
			name = providerkeys.Central
		}
	}
	if name == "" {
		var missing *providerkeys.MissingError
		if errors.As(err, &missing) && missing.Name != "" {
			name = missing.Name
		}
	}
	if name == "" {
		name = providerkeys.Central
	}
	return &recall.KeyUnavailableError{Provider: provider, Name: name, Err: err}
}

// statusCoder is implemented by an upstream refusal carrying its HTTP status.
type statusCoder interface {
	HTTPStatus() (int, []byte)
}

// isDefinitiveKeyFailure reports that the key itself is unusable: it is
// missing, or sealed under another secrets key. A transient store, context or
// database error is not definitive and must never create a block.
func isDefinitiveKeyFailure(err error) bool {
	if err == nil {
		return false
	}
	var missing *providerkeys.MissingError
	if errors.As(err, &missing) {
		return true
	}
	return errors.Is(err, providerkeysdb.ErrUndecryptable)
}

// isKeyBlockFailure reports whether err is a key failure that blocks its key:
// MissingError/undecryptable or an upstream 401, 402 or 403.
func isKeyBlockFailure(err error) bool {
	if err == nil {
		return false
	}
	if isDefinitiveKeyFailure(err) {
		return true
	}
	var sc statusCoder
	if errors.As(err, &sc) {
		status, _ := sc.HTTPStatus()
		switch status {
		case 401, 402, 403:
			return true
		}
	}
	return false
}

// keyRefusalReason renders a value-free block reason: the HTTP status when the
// failure is an upstream refusal, otherwise "key unavailable". No upstream
// body or arbitrary error text is ever stored.
func keyRefusalReason(err error) string {
	if err == nil {
		return "key unavailable"
	}
	var sc statusCoder
	if errors.As(err, &sc) {
		status, _ := sc.HTTPStatus()
		if status != 0 {
			return fmt.Sprintf("upstream refused with HTTP %d", status)
		}
	}
	return "key unavailable"
}

// ownerCredentialChecker reports whether an owner has a usable stored login
// for a provider. *providerCreds implements it.
type ownerCredentialChecker interface {
	HasCredential(ctx context.Context, owner, provider string) (bool, error)
}

// chatGPTClient builds (once per owner) a client carrying that owner's
// ChatGPT-login sender for the summary provider. skip is true when the owner
// has no usable login, so the summary pass skips the conversation silently.
func (c *llmCompleter) chatGPTClient(ctx context.Context, owner string) (*llm.Client, bool, error) {
	if c.providers == nil || c.creds == nil {
		return nil, true, nil
	}
	p, ok := c.providers.Get(c.providerName)
	if !ok || p.Kind != providers.KindOpenAIResponsesChatGPT {
		return nil, true, nil
	}
	if checker, ok := c.creds.(ownerCredentialChecker); ok {
		has, err := checker.HasCredential(ctx, owner, p.Name)
		if err != nil {
			if c.logger != nil {
				c.logger.Warn("recall summaries: could not check the owner's ChatGPT login",
					"provider", p.Name, "error", err)
			}
			return nil, false, fmt.Errorf("recall summaries: check ChatGPT login: %w", err)
		}
		if !has {
			return nil, true, nil
		}
	}
	sender, why, err := chatGPTSenderFor(p, owner, c.creds)
	if err != nil {
		return nil, false, err
	}
	if sender == nil {
		if c.logger != nil {
			c.logger.Debug("recall summaries: ChatGPT provider has no owner sender; skipping",
				"provider", p.Name, "reason", why)
		}
		return nil, true, nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.chatGPTClients == nil {
		c.chatGPTClients = make(map[string]*llm.Client)
	}
	if cl, ok := c.chatGPTClients[owner]; ok {
		return cl, false, nil
	}
	opts := []llm.ClientOption{
		llm.WithProviders(c.providers),
		llm.WithProviderSender(p.Name, sender),
	}
	if c.logger != nil {
		opts = append(opts, llm.WithLogger(c.logger))
	}
	if c.client != nil && c.client.Catalog() != nil {
		opts = append(opts, llm.WithCatalog(c.client.Catalog()))
	}
	if c.pool != nil {
		opts = append(opts, llm.WithStore(c.pool))
	}
	if c.convs != nil {
		opts = append(opts, llm.WithConvStore(c.convs))
	}
	if c.keys != nil {
		opts = append(opts, llm.WithKeySource(c.keys.SourceFromContext()))
	}
	cl, err := llm.NewClient(opts...)
	if err != nil {
		return nil, false, fmt.Errorf("recall summaries: ChatGPT client: %w", err)
	}
	c.chatGPTClients[owner] = cl
	return cl, false, nil
}

// backgroundKeyFallbackName names a key whose name could not be resolved: the
// requested name, else central.
func backgroundKeyFallbackName(name string) string {
	if name != "" {
		return name
	}
	return providerkeys.Central
}

// completionCost prices one response's usage via pricer, returning 0 when the
// pricer is nil or has no entry for the model — the same arithmetic as
// pkg/analyze/detect.go's detectCost, which routes through
// routing.ModelPricing.Cost so every cost consumer shares one formula. The
// response echoes the serving provider's id, but an echo that misses the
// catalog falls back to the configured model's provider-local id before
// giving up, so a summary's cost is never silently zero just because the
// responder spelled the id differently than the catalog does.
func completionCost(pricer insights.Pricer, model, catalogModel string, usage msg.Usage) float64 {
	if pricer == nil {
		return 0
	}
	price, ok := pricer(model)
	if !ok && catalogModel != "" && catalogModel != model {
		price, ok = pricer(catalogModel)
	}
	if !ok {
		return 0
	}
	return price.Cost(usage).Total
}

// recallCaps is what the DATABASE can do, probed once at startup
// (recalldb.Store.InstalledExtensions) — not what the config asks for. An
// embedded install has neither extension: search is off entirely without
// pg_textsearch, and embeddings are skipped without vector (their columns are
// bytea placeholders there).
type recallCaps struct{ textsearch, vector bool }

// recallBinding is recall + memories for one caller, bound at construction —
// the caller's conversation scope and own owner id are the constructor's
// inputs, never method arguments, so a tool argument can never widen them.
type recallBinding struct {
	st        recall.Store
	emb       recall.Embedder // nil = BM25-only search
	scope     recall.Scope
	owner     string
	actor     recall.Actor
	inProcess bool // only this binding can use the fundi engine turn context
	// c is the daemon the binding belongs to. It is how a child's memory
	// write reaches the owner's scrub set; a nil controller (a hand-built
	// binding in a test) simply has no set to check.
	c *Controller
	// searchOff is the database's lack of pg_textsearch, copied from the
	// runtime: search is refused before the store is touched.
	searchOff bool
}

var _ tools.RecallBinding = (*recallBinding)(nil)

// recallOwner is the identity a recall binding is built for: the caller's
// user id, and the admin bit only when the credential IS a real user
// credential. A per-child credential carries its owner's UserID but is
// never admin, so a child of an admin is bound to that admin's own rows,
// not Scope{All: true}.
func recallOwner(id *server.Identity) users.Identity {
	return users.Identity{UserID: id.UserID, Username: id.Username, IsAdmin: id.IsAdmin && id.IsUserCredential()}
}

// newRecallBinding is only for a daemon-owned in-process child. An empty
// child ID declines the binding, never upgrades it to a top-level agent.
// Keep typed nils out of the interface-valued tool options at the caller.
func newRecallBinding(c *Controller, owner users.Identity, writerChildID string) *recallBinding {
	if writerChildID == "" {
		return nil
	}
	actor := recall.Actor{}
	if owner.UserID != "" {
		actor = recall.Actor{Kind: recall.ActorChildAgent, OwnerUserID: owner.UserID, ChildID: writerChildID}
	}
	return makeRecallBinding(c, owner, actor, true)
}

func makeRecallBinding(c *Controller, owner users.Identity, actor recall.Actor, inProcess bool) *recallBinding {
	if c.recall == nil {
		return nil
	}
	owner.UserID = actor.OwnerUserID
	owner.IsAdmin = owner.IsAdmin && actor.Kind != recall.ActorInvalid && actor.Kind != recall.ActorChildAgent
	return &recallBinding{st: c.recall.st, emb: c.recall.emb, scope: recallScopeFor(owner), owner: actor.OwnerUserID,
		actor: actor, inProcess: inProcess, c: c, searchOff: c.recall.searchOff}
}

// refuseChildSecretInput refuses a memory write from a CHILD caller whose
// content carries one of its owner's secret values. The memory is source data
// that is never deleted, so a pasted value stays readable for as long as the
// row lives; the child is told to refer to its environment variable instead.
//
// Only a child is checked. A user's own write is not refused: the value is
// theirs, and memory is where they are allowed to keep it.
func (b *recallBinding) refuseChildSecretInput(ctx context.Context, texts ...string) error {
	actor := recall.ActorFromContext(ctx)
	if actor.Kind != recall.ActorChildAgent || actor.ChildID == "" || b.c == nil {
		return nil
	}
	for _, text := range texts {
		if err := b.c.refuseSecretInput(actor.OwnerUserID, text); err != nil {
			return err
		}
	}
	return nil
}

func (b *recallBinding) Recall(ctx context.Context, q tools.RecallQuery) (string, error) {
	ctx = b.bindActor(ctx)
	// A database with no bm25 access method has nothing to search: refuse
	// before the store is reached, so the caller reads the degradation
	// instead of a missing-index SQL error.
	if b.searchOff {
		return "", recall.ErrSearchUnavailable
	}
	sq := recall.SearchQuery{
		Scope:          b.scope,
		MemoryOwner:    b.owner,
		Text:           q.Query,
		Under:          q.Under,
		Repo:           q.Repo,
		Since:          q.Since,
		Until:          q.Until,
		Limit:          q.Limit,
		Meta:           q.Meta,
		VerifiedSince:  q.VerifiedSince,
		ExcludeExpired: q.ExcludeExpired,
	}
	// Sources arrive as NAMES and the tool layer does not validate them: an
	// unknown one is an error here, never a silently-dropped filter.
	for _, name := range q.Sources {
		src, err := recallSourceFromName(name)
		if err != nil {
			return "", err
		}
		sq.Sources = append(sq.Sources, src)
	}
	hits, err := recall.Search(ctx, b.st, b.emb, sq, q.Limit)
	if err != nil {
		return "", err
	}
	return recall.FormatHits(hits), nil
}

// recallSourceFromName maps a tool-facing source name onto its recall.Source.
func recallSourceFromName(name string) (recall.Source, error) {
	switch name {
	case string(recall.SourceMemory):
		return recall.SourceMemory, nil
	case string(recall.SourceSummary):
		return recall.SourceSummary, nil
	case string(recall.SourceWindow):
		return recall.SourceWindow, nil
	}
	return "", fmt.Errorf("recall: unknown source %q (want %q, %q or %q)",
		name, recall.SourceMemory, recall.SourceSummary, recall.SourceWindow)
}

func (b *recallBinding) Context(ctx context.Context, hitID string, before, after, maxChars int) (string, error) {
	return b.expandContext(ctx, hitID, before, after, maxChars, false)
}

func (b *recallBinding) expandContext(ctx context.Context, hitID string, before, after, maxChars int, inspect bool) (string, error) {
	ctx = b.bindActor(ctx)
	src, id, err := recall.ParseHitID(hitID)
	if err != nil {
		return "", err
	}
	switch src {
	case recall.SourceWindow:
		w, err := b.st.Window(ctx, b.scope, id)
		if err != nil {
			return "", err
		}
		ms, err := b.st.Messages(ctx, b.scope, w.ConversationID, w.OrdinalFrom-before, w.OrdinalTo+after)
		if err != nil {
			return "", err
		}
		return truncateContext(recall.RenderContext(ms), maxChars), nil
	case recall.SourceSummary:
		s, err := b.st.Summary(ctx, b.scope, id)
		if err != nil {
			return "", err
		}
		conv, err := b.st.Conversation(ctx, b.scope, s.ConversationID)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("conversation %s · %s · ordinals %d-%d\n\n%s\n\n%s",
			s.ConversationID, conv.Name, s.OrdinalFrom, s.OrdinalTo, s.Title, s.Summary), nil
	case recall.SourceMemory:
		// The hit ID locates a row; it grants neither an owner nor human
		// authority. Both store paths enforce the same live-only policy;
		// inspect changes only whether the read timestamp is refreshed.
		actor := recall.ActorFromContext(ctx)
		if actor.Kind == recall.ActorInvalid || actor.OwnerUserID == "" {
			return "", recall.ErrNoOwner
		}
		read := b.st.MemoryByID
		if inspect {
			read = b.st.InspectMemoryByID
		}
		m, err := read(ctx, actor.OwnerUserID, id)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("%s\n\n%s", m.Path, m.Body), nil
	}
	return "", fmt.Errorf("recall: bad hit id %q", hitID)
}

// truncateContext caps rendered context at maxChars, telling the model how to
// get the rest rather than leaving it to guess.
func truncateContext(text string, maxChars int) string {
	runes := []rune(text)
	if maxChars <= 0 || len(runes) <= maxChars {
		return text
	}
	return string(runes[:maxChars]) + "\n… (truncated; narrow before/after or use conversation_export)"
}

func (b *recallBinding) bindActor(ctx context.Context) context.Context {
	actor := b.actor
	if b.inProcess && actor.Kind == recall.ActorChildAgent {
		actor.ConversationID = tools.ConversationIDFromContext(ctx)
	}
	return recall.WithActor(ctx, actor)
}

func (b *recallBinding) MemoryPutOpts(ctx context.Context, path, body string, meta json.RawMessage, validUntil *time.Time, opts recall.PutOpts) (recall.Memory, error) {
	ctx = b.bindActor(ctx)
	if err := recall.ValidWritePath(path); err != nil {
		return recall.Memory{}, err
	}
	if err := b.refuseChildSecretInput(ctx, path, body, string(meta)); err != nil {
		return recall.Memory{}, err
	}
	if err := memoryMutationAccess(ctx, b.st, path); err != nil {
		return recall.Memory{}, err
	}
	if len(meta) == 0 && recall.ClassifyKey(path) != recall.KeyInstruction {
		meta = json.RawMessage("{}")
	}
	opts.Writer = actorMemoryWriter(ctx)
	return b.st.PutMemory(ctx, b.owner, recall.Memory{
		Path: path, Body: body, Meta: meta, ValidUntil: validUntil,
	}, opts)
}

func (b *recallBinding) MemoryGet(ctx context.Context, path string) (recall.Memory, error) {
	ctx = b.bindActor(ctx)
	if err := memoryKeyAccess(ctx, b.st, path); err != nil {
		return recall.Memory{}, err
	}
	return b.st.GetMemory(ctx, b.owner, path)
}

func (b *recallBinding) MemoryRead(ctx context.Context, path string, offset, limit int) (string, error) {
	m, err := b.MemoryGet(ctx, path)
	if err != nil {
		return "", err
	}
	if m.Body == "" {
		return "(empty memory)", nil
	}
	if offset <= 0 {
		offset = 1
	}
	if limit <= 0 {
		limit = 200
	}
	var out strings.Builder
	var total, first, last int
	for line := range strings.Lines(m.Body) {
		total++
		if total < offset || total-offset >= limit {
			continue
		}
		if first == 0 {
			first = total
		}
		last = total
		fmt.Fprintf(&out, "%6d\t%s\n", total, strings.TrimSuffix(line, "\n"))
	}
	if first == 0 {
		return fmt.Sprintf("(line offset %d out of range; %d lines total)", offset, total), nil
	}
	if first != 1 || last != total {
		fmt.Fprintf(&out, "(lines %d-%d of %d)\n", first, last, total)
	}
	return strings.TrimSuffix(out.String(), "\n"), nil
}

func (b *recallBinding) MemoryEdit(ctx context.Context, path, oldString, newString string) (recall.Memory, error) {
	ctx = b.bindActor(ctx)
	if err := b.refuseChildSecretInput(ctx, path, newString); err != nil {
		return recall.Memory{}, err
	}
	if err := memoryMutationAccess(ctx, b.st, path); err != nil {
		return recall.Memory{}, err
	}
	return b.st.EditMemory(ctx, b.owner, path, oldString, newString, actorMemoryWriter(ctx))
}

func (b *recallBinding) MemoryAppend(ctx context.Context, path, text string) (recall.Memory, error) {
	ctx = b.bindActor(ctx)
	if err := b.refuseChildSecretInput(ctx, path, text); err != nil {
		return recall.Memory{}, err
	}
	if err := memoryMutationAccess(ctx, b.st, path); err != nil {
		return recall.Memory{}, err
	}
	return b.st.AppendMemory(ctx, b.owner, path, text, actorMemoryWriter(ctx))
}

func (b *recallBinding) MemoryVerify(ctx context.Context, path string) (recall.Memory, error) {
	ctx = b.bindActor(ctx)
	if err := memoryMutationAccess(ctx, b.st, path); err != nil {
		return recall.Memory{}, err
	}
	return b.st.VerifyMemory(ctx, b.owner, path)
}

func (b *recallBinding) MemoryPaths(ctx context.Context, prefix string, depth int) ([]recall.PathCount, error) {
	return b.st.MemoryPaths(b.bindActor(ctx), b.owner, prefix, depth)
}

func (b *recallBinding) MemoryTree(ctx context.Context, path string, depth int) (string, error) {
	ctx = b.bindActor(ctx)
	ms, total, err := b.st.MemoryTreeOutline(ctx, b.owner, path, depth)
	if err != nil {
		return "", err
	}
	if len(ms) == 0 {
		const prefix = "no memories under "
		return prefix + abbreviateMemoryPath(path, recall.TreeMaxChars-len(prefix)), nil
	}
	return memoryOutline(ms, path, total), nil
}

func abbreviateMemoryPath(path string, maxChars int) string {
	if len(path) <= maxChars {
		return path
	}
	return path[:maxChars-3] + "..."
}

func memoryOutline(ms []recall.Memory, path string, total int) string {
	const tail = "; call memory_tree on a narrower path or use memory_paths with a narrow prefix and depth)"
	footer := func(omitted int) string {
		head := fmt.Sprintf("(%d more memories under ", omitted)
		return head + abbreviateMemoryPath(path, recall.TreeMaxChars-len(head)-len(tail)) + tail
	}
	var outline strings.Builder
	var chars, keptBytes, kept int
	for i, m := range ms {
		line := fmt.Sprintf("%s (%d bytes, v%d): %s", m.Path, m.Size, m.Version, strings.ReplaceAll(m.Body, "\r", `\r`))
		if i > 0 {
			line = "\n" + line
		}
		chars += utf8.RuneCountInString(line)
		if chars > recall.TreeMaxChars {
			break
		}
		outline.WriteString(line)
		if i+1 == total {
			return outline.String()
		}
		if chars+1+len(footer(total-i-1)) <= recall.TreeMaxChars {
			keptBytes, kept = outline.Len(), i+1
		}
	}
	if kept == 0 {
		return footer(total)
	}
	return outline.String()[:keptBytes] + "\n" + footer(total-kept)
}

func (b *recallBinding) MemoryMove(ctx context.Context, fromPath, toPath string) (recall.Memory, error) {
	ctx = b.bindActor(ctx)
	if err := memoryMutationAccess(ctx, b.st, fromPath); err != nil {
		return recall.Memory{}, err
	}
	if err := recall.ValidWritePath(toPath); err != nil {
		return recall.Memory{}, err
	}
	if err := memoryMutationAccess(ctx, b.st, toPath); err != nil {
		return recall.Memory{}, err
	}
	return b.st.MoveMemory(ctx, b.owner, fromPath, toPath, actorMemoryWriter(ctx), nil)
}

func (b *recallBinding) MemoryCopy(ctx context.Context, fromPath, toPath string) (recall.Memory, error) {
	ctx = b.bindActor(ctx)
	if err := memoryMutationAccess(ctx, b.st, fromPath); err != nil {
		return recall.Memory{}, err
	}
	if err := recall.ValidWritePath(toPath); err != nil {
		return recall.Memory{}, err
	}
	if err := memoryMutationAccess(ctx, b.st, toPath); err != nil {
		return recall.Memory{}, err
	}
	return b.st.CopyMemory(ctx, b.owner, fromPath, toPath, actorMemoryWriter(ctx))
}

func (b *recallBinding) MemoryDelete(ctx context.Context, path string) error {
	_, err := b.MemoryDeleteWithReview(ctx, path)
	return err
}

func (b *recallBinding) MemoryDeleteWithReview(ctx context.Context, path string) (recall.ReviewDisposition, error) {
	return deleteMemoryWithReview(b.bindActor(ctx), b.st, path)
}

func (b *recallBinding) MemoryDeleteTree(ctx context.Context, path string, expectCount *int32) (recall.DeleteTreeResult, error) {
	ctx = b.bindActor(ctx)
	if b.actor.Kind == recall.ActorInvalid || b.actor.Kind == recall.ActorChildAgent {
		return recall.DeleteTreeResult{}, recall.ErrInvalidScope
	}
	if err := requireGuardedMemory(b.st); err != nil {
		return recall.DeleteTreeResult{}, err
	}
	return b.st.DeleteMemoryTree(recall.WithWriterChild(ctx, b.actor.ChildID), b.owner, path, expectCount)
}

// backgroundKeyName resolves the effective key name for background work: the
// named key when one is given, else the owner's default key for provider, else
// central. An ownerless row uses central.
func (k *providerKeys) backgroundKeyName(ctx context.Context, owner, provider, name string) (string, error) {
	if owner == "" {
		return providerkeys.Central, nil
	}
	if name != "" {
		return name, nil
	}
	if provider == "" || k == nil || k.store == nil {
		return providerkeys.Central, nil
	}
	rows, err := k.store.List(ctx, owner)
	if err != nil {
		return "", err
	}
	for _, r := range rows {
		if r.Provider == provider && r.Default {
			return r.Name, nil
		}
	}
	return providerkeys.Central, nil
}

// backgroundEmbedKey resolves the embeddings credential for one group from the
// selection stored on ctx. Only a definitive key failure (missing or
// undecryptable) becomes a *recall.KeyUnavailableError naming the effective
// key; a transient store or context error is returned as-is so it stops the
// pass without blocking the key.
func (k *providerKeys) backgroundEmbedKey(ctx context.Context, provider, owner, name string) (embed.ResolvedKey, error) {
	effective, err := k.backgroundKeyName(ctx, owner, provider, name)
	if err != nil {
		return embed.ResolvedKey{}, err
	}
	if k == nil {
		return embed.ResolvedKey{}, errors.New("provider keys are not configured")
	}
	value, err := k.Value(ctx, providerkeys.Ref{Owner: owner, Provider: provider, Name: effective})
	if err != nil {
		if isDefinitiveKeyFailure(err) {
			return embed.ResolvedKey{}, &recall.KeyUnavailableError{Provider: provider, Name: effective, Err: err}
		}
		return embed.ResolvedKey{}, err
	}
	return embed.ResolvedKey{Value: value, Name: effective}, nil
}

// providerKeyBlocker is the block operation of the Postgres provider-key
// store, asserted off the store interface this daemon's adapter exposes.
type providerKeyBlocker interface {
	Block(ctx context.Context, ref providerkeys.Ref, reason string, until time.Time) error
}

// blockBackgroundKey records a failed key for background work. A store that
// cannot block is a no-op; ownerless rows have no block row.
func (k *providerKeys) blockBackgroundKey(ctx context.Context, owner, provider, name, reason string, until time.Time) error {
	if k == nil || k.store == nil || owner == "" || provider == "" || name == "" {
		return nil
	}
	blocker, ok := k.store.(providerKeyBlocker)
	if !ok {
		return nil
	}
	return blocker.Block(ctx, providerkeys.Ref{Owner: owner, Provider: provider, Name: name}, reason, until)
}

// backgroundSelectionFor resolves the selection background work on a
// conversation uses: every provider that takes a key gets the conversation's
// effective named key for it (its map, central-only rule, owner's default,
// then central).
func backgroundSelectionFor(ctx context.Context, keys *providerKeys, prov *providers.Set, owner string, named map[string]string, centralOnly bool) (providerkeys.Selection, error) {
	if prov == nil && keys != nil {
		prov = keys.providerSet()
	}
	out := providerkeys.Selection{}
	if prov == nil {
		if centralOnly {
			return out, nil
		}
		for provider, name := range named {
			if name != "" {
				out[provider] = name
			}
		}
		return out, nil
	}
	for _, provider := range prov.Names() {
		p, ok := prov.Get(provider)
		if !ok || !providerTakesKey(p) {
			continue
		}
		name, err := backgroundEffectiveName(ctx, keys, owner, provider, named, true, centralOnly, nil, provider)
		if err != nil {
			return nil, err
		}
		out[provider] = name
	}
	return out, nil
}

// recallRuntime is the daemon's wired recall subsystem. Nil on a DB-less
// daemon; the store is present whenever the runtime is, the embedder and
// summarizer follow their provider tables.
type recallRuntime struct {
	st      recall.Store
	render  *recalldb.Store    // Same store as st, for snapshots below the write observer.
	emb     recall.Embedder    // nil = BM25-only
	sums    recall.SummaryPass // nil = no summaries
	indexer *recall.Indexer
	// summaryModel is the configured [summaries] model, "" when none.
	summaryModel string
	// searchOff is true when the database has no pg_textsearch: Recall answers
	// recall.ErrSearchUnavailable, no indexer runs.
	searchOff bool
}

// buildRecallRuntime assembles the runtime without starting anything: the
// store, then the embedder and summarizer strictly behind their config-nil
// branches, then the indexer over both.
//
// The two interface variables are declared as the INTERFACE type and assigned
// ONLY inside the != nil branches. Assigning a typed-nil (*embed.Client or
// *recall.Summarizer built from a nil dependency) would enter the interface as
// non-nil and the indexer would then dereference it — the zero-value/typed-nil
// trap, mirrored by every caller of newRecallBinding.
//
// caps is what the DATABASE can do, not what the config asks for: the embedder
// is built only when embeddings are configured AND the vector extension is
// installed, because without it the embedding columns are bytea placeholders
// that no vector query can read. searchOff records the missing bm25 access
// method, which startRecall uses to skip the indexer entirely.
func buildRecallRuntime(pool *pgxpool.Pool, prov *providers.Set, client *llm.Client, logger *slog.Logger, caps recallCaps, deps ...recallDeps) *recallRuntime {
	var d recallDeps
	if len(deps) > 0 {
		d = deps[0]
	}
	if d.logger == nil {
		d.logger = logger
	}
	if d.pool == nil {
		d.pool = pool
	}
	st := recalldb.New(pool)
	var emb recall.Embedder
	var sums recall.SummaryPass
	var summaryModel string
	if prov != nil {
		if prov.Embeddings != nil && caps.vector {
			if prov.Embeddings.Provider != "" {
				var src embed.KeySource
				if d.keys != nil {
					src = d.keys.backgroundEmbedKey
				}
				emb = embed.New(*prov.Embeddings, nil, src)
			} else {
				emb = embed.New(*prov.Embeddings, nil)
			}
		}
		if prov.Summaries != nil {
			summaryModel = prov.Summaries.Model
			if client != nil {
				summaryProvider := ""
				if p, _, err := prov.Split(prov.Summaries.Model); err == nil {
					summaryProvider = p.Name
				}
				sums = recall.NewSummarizer(recall.SummarizerOptions{
					Store:            st,
					Completer:        newSummaryCompleter(client, prov, prov.Summaries.Model, d),
					Provider:         summaryProvider,
					MaxSegmentTokens: prov.Summaries.MaxSegmentTokens,
					Logger:           logger,
				})
			}
		}
	}
	ix := recall.NewIndexer(recall.IndexerOptions{
		Store:     st,
		Embedder:  emb,
		Summaries: sums,
		Logger:    logger,
	})
	return &recallRuntime{st: st, render: st, emb: emb, sums: sums, indexer: ix, summaryModel: summaryModel, searchOff: !caps.textsearch}
}

// startRecall wires the recall subsystem on a daemon with a database: the
// store behind every recall/memory tool, the background indexer (windows,
// embeddings, rolling summaries) started on ctx and waited on by Stop().
//
// A nil pool disables recall entirely — the DB-less daemon's posture, logged
// once at Info like every other degradation, never an error.
//
// The two extensions are probed ONCE here, and the runtime degrades by what the
// database actually has rather than by what providers.toml asks for: an
// embedded install has neither pg_textsearch nor vector. A failed probe keeps
// today's behaviour (both assumed present) — the alternative, assuming them
// absent, would disable search on every install that simply could not answer.
func startRecall(ctx context.Context, c *Controller, pool *pgxpool.Pool, prov *providers.Set, client *llm.Client, logger *slog.Logger) {
	if pool == nil {
		logger.Info("recall disabled: no agent database")
		return
	}
	// The review worker's client resolves background keys from the request's
	// selection, the same resolver the recall paths use.
	if c.reviewQ != nil {
		c.reviewQ.setKeys(c.keys)
	}
	caps := recallCaps{textsearch: true, vector: true}
	ts, vec, err := recalldb.New(pool).InstalledExtensions(ctx)
	if err != nil {
		logger.Warn("recall: could not read installed extensions; assuming pg_textsearch and vector are present", "error", err)
	} else {
		caps = recallCaps{textsearch: ts, vector: vec}
	}
	if !caps.vector && prov != nil && prov.Embeddings != nil {
		logger.Warn("recall: embeddings are configured but the vector extension is not installed; search is BM25-only")
	}
	var creds providerSenderCreds
	if c.providerCreds != nil {
		creds = c.providerCreds
	}
	rt := buildRecallRuntime(pool, prov, client, logger, caps, recallDeps{
		keys: c.keys, creds: creds, pool: pool, convs: c.convs, logger: logger,
	})
	if prov != nil && prov.Summaries != nil && client == nil {
		logger.Warn("recall summaries configured but the daemon has no llm client; continuing without summaries")
	}
	// The store is assigned in EVERY case: memories are plain SQL and keep
	// working on a database that can search nothing.
	c.startMemoryWatches(ctx, memwatchdb.New(pool))
	rt.st = recall.ObservingWithBatch(rt.st, c.publishTreeChange, c.publishLifecycleChanges)
	c.recall = rt
	if rt.searchOff {
		logger.Info("recall search disabled: the pg_textsearch extension is not installed; memory tools still work")
		return
	}
	if rt.emb != nil {
		// Once, at startup: the HNSW indexes the vector search needs. A failure
		// degrades to BM25-only on a table that may still be empty; refusing to
		// start the daemon for an index that the next boot would create is
		// worse than a degraded search.
		if err := rt.st.EnsureVectorIndexes(ctx, rt.emb.Model(), rt.emb.Dimensions()); err != nil {
			logger.Warn("recall: could not ensure vector indexes; vector search degraded to BM25", "error", err)
		}
	}
	registerRecallMetrics(c.metricsReg, rt.indexer)
	c.recallWg.Add(1)
	go func() {
		defer c.recallWg.Done()
		// New messages schedule their own indexing: every conversation write
		// commits through store.ConvBackend, which reports the conversation.
		defer store.ObserveMessageCommits(rt.indexer.Mark)()
		rt.indexer.Run(ctx)
	}()
	logger.Info("recall index started",
		"embeddings", rt.emb != nil,
		"summaries", rt.sums != nil,
		"summary_model", rt.summaryModel)
}
