package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"connectrpc.com/connect"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.opentelemetry.io/otel/trace"

	"go.graveland.dev/rafiki/pkg/capture"
	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/conv"
	"go.graveland.dev/rafiki/pkg/ejection"
	"go.graveland.dev/rafiki/pkg/llm"
	"go.graveland.dev/rafiki/pkg/paths"
	"go.graveland.dev/rafiki/pkg/providers"
	"go.graveland.dev/rafiki/pkg/quota"
	"go.graveland.dev/rafiki/pkg/rawtrace"
	"go.graveland.dev/rafiki/pkg/routing"
	"go.graveland.dev/rafiki/pkg/server"
	"go.graveland.dev/rafiki/pkg/turntrace"
	"go.graveland.dev/rafiki/pkg/users"
	"go.graveland.dev/rafiki/pkg/version"
)

// providerGuardEnabled reports whether the provider cache guard runs. Anything
// but an explicit off-switch leaves it on: a guard that disables itself on a
// typo'd value is worse than no guard, because you would believe you had one.
func providerGuardEnabled(v string) bool {
	switch strings.ToLower(strings.TrimSpace(v)) {
	case "off", "false", "0", "no":
		return false
	default:
		return true
	}
}

// buildProviderGuard constructs the guard and seeds it from the durable
// ejection log. It is ALWAYS built: disabling the guard turns off automatic
// ejection only, because the guard also carries operator bans, and a nil
// guard would silently drop them.
//
// With no pool the guard still runs, memory-only: it protects the budget for
// this process's lifetime and simply forgets across restarts, which is strictly
// better than not guarding at all.
func buildProviderGuard(ctx context.Context, pool *pgxpool.Pool, logger *slog.Logger) *routing.ProviderGuard {
	guard := routing.NewProviderGuard(routing.DefaultEjectTTL, logger)
	if !providerGuardEnabled(paths.Get(paths.ProviderGuard)) {
		logger.Warn("provider cache guard disabled; a provider that stops serving cache hits will not be ejected (operator bans still apply)",
			"env", paths.ProviderGuard)
		guard.SetObserve(false)
	}
	if pool == nil {
		return guard
	}
	guard.SetSink(ejection.NewEjectionStore(pool))
	// Bounded: a slow database delays startup by at most this, and Rehydrate
	// logs and swallows its own failure — ejection state is a cost
	// optimisation, never a reason to refuse to boot.
	rctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	guard.Rehydrate(rctx, time.Now())
	return guard
}

// routesViaOpenRouter reports whether any configured provider sends requests
// to OpenRouter (an anthropic-openrouter provider with a key). Only then does
// the guard need OpenRouter's provider directory: a daemon without one never
// sends a provider.ignore, so fetching the directory would be a pointless
// call to a service it does not use.
func routesViaOpenRouter(set *providers.Set) bool {
	if set == nil {
		set = providers.Default()
	}
	for _, name := range set.Names() {
		if p, ok := set.Get(name); ok && p.Kind == providers.KindAnthropicOpenRouter && p.APIKey() != "" {
			return true
		}
	}
	return false
}

// proxyFace is the daemon's own rafiki HTTP face: the same /v1/messages and
// /v1/chat/completions handlers `rafiki serve` mounts, served in-process.
//
// The point is that rafikid IS rafiki. The agent kind already reaches the
// library directly through pkg/llm and pkg/routing; pi and claude are separate
// processes and can only speak HTTP, so they need a face to point at — but that
// face has no business being a second daemon someone has to remember to start.
// Serving it here means a child cannot outlive its proxy, there is no
// "unreachable" case to handle, and a child that talks to a provider directly
// stops being something that can happen by accident.
type proxyFace struct {
	URL   string // http://127.0.0.1:<port>
	Token string
	srv   *http.Server
	ln    net.Listener

	// Handler is the face's routes, exposed so the TLS listener can serve them
	// too.
	//
	// The face keeps its own plaintext loopback listener regardless: children
	// reach it over 127.0.0.1 and must not need a certificate to talk to their
	// own daemon. Mounting the same handler on the TLS listener is what puts
	// /v1/messages on the public host alongside /control and
	// /executor/connect — one hostname, one port, one certificate.
	Handler http.Handler

	// Control is the underlying Connect server, exposed so main.go can wire
	// its ConversationResolver once the Controller exists — the proxy face is
	// constructed before the Controller (see cmd/rafikid/main.go), so this
	// can't be a constructor argument. Nil when there is no capture pool (no
	// Connect plane mounted at all).
	Control *connectapi.Server

	// MCP is the MCP agent-control surface, exposed for the same reason as
	// Control: built here, before the Controller exists, and wired by main.go
	// with SetController once it does. An MCP client reaching it before that
	// binding gets 503 with Retry-After: 1 — a transient it can retry, not a
	// server that answers like a real one.
	MCP *mcpFace

	// QuotaStore is the same store instance the proxy captures into, exposed
	// so main.go can wire Control.SetQuotaReader onto it — one store, read by
	// GetRateLimitStatus and written by the proxy's capture path. Nil when
	// there is no pool.
	QuotaStore *quota.Store

	// captureStore is the store this face captures turns into, retained so the
	// daemon's one-conversation-store invariant is assertable from a test (see
	// TestConvStoreSharedByControllerAndProxyFace) rather than only readable in
	// this file. Nil when there is no pool.
	captureStore *capture.CaptureStore

	// TokenAuth is the same identity resolver the TCP/TLS face requires a
	// credential through, exposed so the UDS Connect listener can OPTIONALLY
	// resolve identity too (see UserTokenAuth.IdentifyStrict, used by the
	// optionalIdentityInterceptor) — the socket remains the trust boundary for
	// admission; this enriches a request with identity when a credential is
	// attached and REFUSES one that does not resolve, which is what lets a
	// per-user read like GetRateLimitStatus work locally and keeps the two
	// control planes agreeing on a bad credential.
	TokenAuth *server.UserTokenAuth

	// messages is the /v1/messages proxy, retained so main.go can wire the
	// Controller into it after construction. The face is built before the
	// Controller exists, for the same reason as Control and MCP above.
	messages *server.MessagesProxy

	// LLM is the client the face builds for its own routing — exposed so the
	// daemon's recall summarizer can issue completions through the same
	// provider set, catalog and capture path instead of building a second
	// client. Nil when the face failed to start (main.go logs and continues);
	// startRecall treats a nil client as "no summaries".
	LLM *llm.Client
}

// defaultProxyListen is where the face binds unless RAFIKI_PROXY_LISTEN says
// otherwise.
//
// Port 8035 is the one `rafiki serve` has always used, so anything already
// pointed at a local rafiki — `make claude`, an editor plugin, a shell alias —
// keeps working with the daemon serving instead.
//
// All interfaces, not loopback: the point of one face is that everything on the
// network can have the capture store and the failover, including other hosts
// and sentinel. A loopback default would make that a knob to discover rather
// than the behaviour. Auth is mandatory either way — see the token handling in
// startProxyFace, and the warning when the face is reachable off-box with no
// token anyone else could know.
const defaultProxyListen = ":8035"

// faceOptions carries everything the proxy face needs from the daemon. A struct
// rather than parameters because the fold (config, dev mode, listen override)
// adds fields, and a seven-argument constructor is a bug waiting to happen.
type faceOptions struct {
	// Startup holds Control calls and fails /healthz until the daemon is
	// ready; nil = ready from the start.
	Startup     *startupGate
	Pool        *pgxpool.Pool           // nil = route but do not capture
	Logger      *slog.Logger            // required
	Tracer      trace.TracerProvider    // nil = no-op
	Registry    *prometheus.Registry    // nil = metrics not mounted
	Config      Config                  // openai routes, default model
	Listen      string                  // overrides RAFIKI_PROXY_LISTEN when non-empty
	Catalog     *routing.ModelCatalog   // shared with the Controller (ChildSummary's ContextWindow) via llm.WithCatalog; nil = the client builds its own
	RawTrace    *rawtrace.RawTraceStore // nil when no pool configured
	RawTraceAll bool                    // RAFIKI_RECORD_REQUESTS=1: record all sessions unconditionally
	Users       users.Store             // nil = RAFIKI_DB unset; only the per-boot child token authenticates
	Providers   *providers.Set          // loaded once from providers.toml; nil falls back to providers.Default()
	// StreamRevoke is the daemon's one stream-revocation registry, built in
	// main.go before the face and shared with the UDS mount and the
	// Controller. Nil = this face's admitted streams are never cut (tests).
	StreamRevoke *streamRegistry
	// Guard is the daemon's one provider cache guard (buildProviderGuard),
	// built in main.go and shared with the Controller so in-process children
	// carry the same bans and ejections. Nil = the face builds its own (tests).
	Guard *routing.ProviderGuard
	// Metrics is the daemon's Prometheus instrumentation, built ONCE in main.go
	// and shared with the Controller's span observer (turn/tool metrics) and
	// this face. NewMetrics registers its families, so constructing it twice
	// panics; nil (tests) leaves the face to build its own when Registry is set.
	Metrics *server.Metrics
	// SpanParent is the daemon's span observer, used as the proxy's span-parent
	// resolver for a child's proxied LLM calls. Nil = no resolver, so those
	// spans stay roots unless the request already carries one.
	SpanParent *turntrace.Observer
	// ConnectTrace traces unary RPCs on the Control mount (newConnectTracing).
	// Nil = tracing off; the route is still served, just untraced.
	ConnectTrace connect.Interceptor
	// ConvStore is the daemon's one conversation store (newConvStore), shared
	// with every in-daemon llm.Client and the capture store so a node one of
	// them appends is cached for all. Nil = each builds its own (tests).
	ConvStore *conv.Store

	// UsageWrite is shared by HTTP capture and the face's internal LLM client.
	UsageWrite capture.UsageWriteHook

	// CaptureReady is optional startup admission, installed before serving.
	CaptureReady func() bool

	// ProviderKeys is the daemon's per-user provider key resolver, shared with
	// the Controller. Nil leaves the proxy on the fixed central keys.
	ProviderKeys *providerKeys

	// ToolTimes is the daemon's registry of live tool-call times, shared with
	// the Controller so a capture row written on the next call carries them.
	// Nil records no tool times (tests, or a fixture with no daemon).
	ToolTimes *toolTimes
}

func captureStartupGate(ready func() bool, next http.Handler) http.Handler {
	if ready == nil {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/messages" && !ready() {
			http.Error(w, "capture recovery is not ready", http.StatusServiceUnavailable)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// bindProxyFace builds the proxy face and binds its address without answering
// on it; serve does that.
//
// The two are separate because the daemon needs the address long before it can
// answer correctly. A busy port must be reported at once, and recovered
// children are launched with the face's URL, but until recovery has loaded the
// child store a control call would be told that existing children do not exist.
// A client that connects in between waits in the kernel's accept queue.
//
// A busy address is a hard error, not a reason to pick another port. The
// address is a contract: clients are configured to find it, and silently
// landing somewhere else would leave them talking to whatever *did* claim
// 8035 — most likely a stale `rafiki serve` with different credentials and a
// different database.
//
// pool may be nil, in which case turns are proxied but not captured — the
// routing, failover and model resolution are still worth having, and refusing
// to start over a missing database would take pi and claude children down for a
// feature they may not use.
// unroutedSeen dedupes the unrouted-request warning by method+path. A package
// var rather than a field because the face is built once per process and this
// is diagnostics, not state anything reads back.
var unroutedSeen sync.Map

// unroutedHandler answers anything the face does not route, and says so.
//
// Logged once per method+path so an unhandled endpoint called every turn costs
// one line rather than a flood, and at WARN because a client asking for
// something we do not serve is a real gap even when it degrades quietly.
// Nothing from the body or headers is logged: they carry credentials.
func unroutedHandler(logger *slog.Logger, seen *sync.Map) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if _, already := seen.LoadOrStore(r.Method+" "+r.URL.Path, struct{}{}); !already {
			logger.Warn("proxy: unrouted request; this face serves /v1/messages, "+
				"/v1/messages/count_tokens, /v1/chat/completions, /rafiki.v1.Login/, "+
				"/api/hello, /healthz and /metrics",
				"method", r.Method, "path", r.URL.Path)
		}
		http.NotFound(w, r)
	}
}

func bindProxyFace(ctx context.Context, opts faceOptions) (*proxyFace, error) {
	logger := opts.Logger
	pool := opts.Pool
	defaultModel := resolveDefaultModel(opts.Config)
	set := providersOrDefault(opts.Providers)
	anthropic := faceAnthropic(set)
	anthropicKey := anthropic.APIKey()
	// A named variable that is empty may be deliberate (users bring their own
	// keys) or a misspelling, so say which one was read.
	if anthropicKey == "" && anthropic.APIKeyEnv != "" {
		logger.Warn("native Anthropic key is unset; there is no central key, so requests need a user key or caller auth passthrough", "api_key_env", anthropic.APIKeyEnv)
	}
	openrouterURL, openrouterKey, openrouterConfigured := faceOpenRouter(set)
	// A fallback chain needs a fallback key to resolve: the central OpenRouter
	// key when there is one, or the user-key resolver this face is wired with.
	// With neither, no request could carry an OpenRouter key, so the face keeps
	// the single-provider shape it had before user keys existed.
	hasOpenRouterFallback := openrouterConfigured && (openrouterKey != "" || opts.ProviderKeys != nil)

	// The daemon's one conversation store, in scope here because this function
	// also mounts the Connect plane below. Nil (tests) leaves every store and
	// client this face builds with a private cache of its own.
	convs := opts.ConvStore

	var captureStore *capture.CaptureStore
	if pool != nil {
		captureStore = capture.NewCaptureStore(pool).WithUsageWriteHook(opts.UsageWrite)
		if convs != nil {
			captureStore = captureStore.WithConv(convs)
		}
		if opts.ToolTimes != nil {
			captureStore = captureStore.WithToolTimes(opts.ToolTimes.lookup)
		}
	} else {
		logger.Warn("no agent database; proxied turns will be routed but NOT captured", "env", paths.DB)
	}
	// nil-safe: quota.NewStore(nil) returns nil, and every *quota.Store method
	// no-ops on a nil receiver.
	quotaStore := quota.NewStore(pool)

	llmOpts := []llm.ClientOption{llm.WithProviders(set), llm.WithLogger(logger)}
	if defaultModel != "" {
		llmOpts = append(llmOpts, llm.WithDefaultModel(defaultModel))
	}
	if opts.Catalog != nil {
		llmOpts = append(llmOpts, llm.WithCatalog(opts.Catalog))
	}
	if pool != nil {
		llmOpts = append(llmOpts, llm.WithStore(pool), llm.WithUsageWriteHook(opts.UsageWrite))
	}
	if convs != nil {
		llmOpts = append(llmOpts, llm.WithConvStore(convs))
	}
	if hasOpenRouterFallback {
		llmOpts = append(llmOpts, llm.WithBreaker(15*time.Minute))
	}
	if opts.ProviderKeys != nil {
		llmOpts = append(llmOpts, llm.WithKeySource(opts.ProviderKeys.SourceFromContext()))
	}
	if opts.Tracer != nil {
		llmOpts = append(llmOpts, llm.WithTracerProvider(opts.Tracer))
	}
	if obs := llmErrorObserver(opts.Metrics); obs != nil {
		llmOpts = append(llmOpts, llm.WithErrorObserver(obs))
	}
	client, err := llm.NewClient(llmOpts...)
	if err != nil {
		return nil, fmt.Errorf("build llm client: %w", err)
	}
	go client.Catalog().Warm()

	// The provider cache guard is shared by every request path — the proxy face
	// below, the llm client above, and (via the Controller) every in-process
	// child — because OpenRouter routes them all and any can be the one that
	// notices a provider has stopped caching.
	guard := opts.Guard
	if guard == nil {
		guard = buildProviderGuard(ctx, pool, logger)
	}
	client.SetProviderGuard(guard)

	auth := server.ContextAuthenticator{}
	messages := server.NewMessagesProxy(captureStore, auth, anthropicKey,
		messagesUpstreamURL(set), defaultModel, client.Catalog(), logger)
	// The SAME registry the client's senders were built from, so a turn it
	// prices is the turn they sent: without it costFields looks a
	// provider-local id up raw, and a Responses-kind model's row (recorded bare,
	// "gpt-6.1-sol", or provider-qualified, "oa/gpt-6.1-sol") logs no cost at all
	// for a turn that spent real money.
	messages.SetProviders(set)
	messages.SetBreakers(client.Breakers())
	if hasOpenRouterFallback {
		messages.SetFallback(openrouterKey, openrouterURL, client.Breaker("anthropic"))
	}
	var keyResolver server.ProviderKeyResolver
	if opts.ProviderKeys != nil {
		keyResolver = newProviderKeysProxy(opts.ProviderKeys, pool, logger)
		messages.SetProviderKeyResolver(keyResolver)
	}
	if opts.RawTrace != nil {
		messages.SetRawTrace(opts.RawTrace, opts.RawTraceAll)
	}
	messages.SetQuotaStore(quotaStore)
	messages.SetProviderGuard(guard)

	var metrics *server.Metrics
	if opts.Registry != nil {
		opts.Registry.MustRegister(
			collectors.NewGoCollector(),
			collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
		)
		// One Metrics per process: main.go builds it and passes it down. The
		// fallback keeps tests (and a caller that only hands a Registry) able
		// to build the face without registering a second set of families.
		metrics = opts.Metrics
		if metrics == nil {
			metrics = server.NewMetrics(opts.Registry)
		}
		metrics.WatchBreakerSet("anthropic", client.Breakers())
		metrics.WatchProviderGuard(guard)
		messages.SetMetrics(metrics)
		messages.SetTracing(opts.Tracer, spanParentResolver(opts.SpanParent))
	}

	routes := make([]server.OpenAIRoute, 0, len(opts.Config.OpenAIRoutes))
	for _, r := range opts.Config.OpenAIRoutes {
		routes = append(routes, server.OpenAIRoute{Prefix: r.Prefix, Upstream: r.Upstream})
	}
	upstreams := make([]server.OpenAIUpstream, 0, 1)
	if openrouterConfigured {
		upstreams = append(upstreams, server.OpenAIUpstream{Name: "openrouter", BaseURL: openrouterURL + "/v1", APIKey: openrouterKey})
	}
	chat := server.NewChatCompletionsProxy(captureStore, auth, upstreams, routes, "openrouter", logger)
	if keyResolver != nil {
		chat.SetProviderKeyResolver(keyResolver)
	}
	if metrics != nil {
		chat.SetMetrics(metrics)
	}
	chat.SetTracing(opts.Tracer, spanParentResolver(opts.SpanParent))

	token, err := randomToken()
	if err != nil {
		return nil, err
	}
	// A token even on loopback: any process on this machine can reach a
	// local port, and this one forwards to a paid API on the daemon's
	// credentials. The per-boot token is generated fresh, written nowhere,
	// and handed only to the children the daemon spawns.
	//
	// Everything else authenticates as a USER. opts.Users is nil when
	// RAFIKI_DB is unset, which leaves the child token as the only accepted
	// credential — exactly the DB-less daemon's situation.
	tokenAuth := server.NewUserTokenAuth(opts.Users, token, server.DefaultAuthCacheTTL)

	mux := http.NewServeMux()
	h := &server.Handler{Messages: messages, Chat: chat}
	// Unconditional. The pool is never nil now that the daemon requires a
	// database (Phase C design 2.1), so the gate protected nothing — it only
	// made "this daemon has no database" and "this daemon predates the Connect
	// control plane" produce the same bodiless 404, which net/http answers and
	// Connect reports as CodeUnimplemented.
	// History pages the conversation tree, so the Connect plane reads through
	// the daemon's shared conv store. Assigned through the interface so a
	// store-less face leaves the seam nil rather than a typed nil that
	// GetHistory would dereference.
	var history connectapi.HistoryLoader
	if convs != nil {
		history = convs
	}
	connectServer := connectapi.NewServer(history)
	connectServer.SetProviderBanManager(connectProviderBans{g: guard})
	// connectControlRoute adds the policy interceptor and, innermost behind
	// it, the stream-revocation interceptor: the proxy face's Connect route
	// accepts child credentials (the per-boot secret every child holds, the
	// per-child MCP secrets), and the policy table is what stops them at
	// operator verbs; the registry is what lets a revocation cut an admitted
	// stream.
	h.ControlPath, h.Control = connectControlRoute(connectServer, opts.StreamRevoke, opts.ConnectTrace, opts.Startup)
	// Login mounts OUTSIDE the token middleware — Handler.Mount registers it
	// without wrap, and here WITHOUT any interceptor either: Login is how a
	// caller without a valid credential gets one, and wrap would 401 exactly
	// that caller. The engine's own guards bound the surface (single-use
	// logins, the pending cap, constant-time state/nonce compares).
	h.LoginPath, h.Login = connectServer.LoginRoutes()
	mcpFace := newMCPFace(logger, quotaStore, version.String())
	h.MCPPath, h.MCP = mcpFace.Routes()
	h.MCPServersPath, h.MCPServers = mcpFace.ServerRoutes()
	h.Mount(mux, func(next http.Handler) http.Handler {
		return captureStartupGate(opts.CaptureReady, tokenAuth.Middleware(traceMiddleware(next)))
	})
	mux.HandleFunc("/healthz", opts.Startup.serveHealthz)

	// /api/hello is Claude Code's connectivity preflight probe (HEAD). Like
	// /healthz and /metrics it sits outside the token middleware: the real
	// Anthropic endpoint is unauthenticated and the probe may not carry the
	// child token. It forwards to the Anthropic primary so the check reflects
	// whether the proxy can actually reach upstream.
	mux.HandleFunc("/api/hello", messages.ServeHello)

	// /metrics and /healthz sit deliberately OUTSIDE the token middleware:
	// scrapers and probes do not carry client tokens. Only the LLM faces
	// require authentication.
	if opts.Registry != nil {
		mux.Handle("/metrics", promhttp.HandlerFor(opts.Registry, promhttp.HandlerOpts{EnableOpenMetrics: true}))
	}

	// Everything unrouted lands here, and says so.
	//
	// The face serves six paths. Anything else — and a real client asks for
	// more than /v1/messages — used to 404 out of the ServeMux with no trace at
	// all, so "which endpoints does this client actually need?" was
	// unanswerable without reading the client's binary. Claude Code alone wants
	// /v1/messages/count_tokens (token counting, proxied now rather than pushed
	// onto local estimation by a 404) and a HEAD /api/hello connectivity probe.
	//
	// Logged once per method+path so an unhandled endpoint called every turn
	// costs one line rather than a log flood, and at WARN because a client
	// asking for something we do not serve is a real gap even when it degrades
	// quietly. Nothing from the request body or headers is logged: they carry
	// credentials.
	mux.HandleFunc("/", unroutedHandler(logger, &unroutedSeen))

	addr := opts.Listen
	if addr == "" {
		addr = paths.Get(paths.ProxyListen)
	}
	if addr == "" {
		addr = defaultProxyListen
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("listen on %s (is a `rafiki serve` or another rafikid already there?): %w", addr, err)
	}
	// Children get a loopback URL with the real port, NOT ln.Addr(): binding
	// every interface reports "[::]:8035", which is a valid bind address and a
	// useless destination. Children are local by construction, so loopback is
	// both correct and the shortest path.
	_, port, err := net.SplitHostPort(ln.Addr().String())
	if err != nil {
		_ = ln.Close()
		return nil, fmt.Errorf("resolve proxy port from %s: %w", ln.Addr(), err)
	}
	f := &proxyFace{
		URL:          "http://127.0.0.1:" + port,
		Token:        token,
		srv:          &http.Server{Handler: mux, ReadHeaderTimeout: 10 * time.Second},
		ln:           ln,
		Handler:      mux,
		Control:      connectServer,
		MCP:          mcpFace,
		QuotaStore:   quotaStore,
		TokenAuth:    tokenAuth,
		messages:     messages,
		LLM:          client,
		captureStore: captureStore,
	}
	logger.Info("proxy face listening",
		"addr", ln.Addr().String(), "children_use", f.URL, "captured", pool != nil)
	return f, nil
}

// serve starts answering on the address bindProxyFace took. Nil-safe, because
// a face that failed to bind leaves the daemon running without one.
func (f *proxyFace) serve() {
	if f == nil {
		return
	}
	go func() {
		if err := f.srv.Serve(f.ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			slog.Error("proxy face stopped", "error", err)
		}
	}()
}

// Close stops the face. Children are shut down before this runs, so there is
// nothing left to serve by then.
func (f *proxyFace) Close(ctx context.Context) {
	if f == nil || f.srv == nil {
		return
	}
	if err := f.srv.Shutdown(ctx); err != nil {
		slog.Warn("proxy face shutdown", "error", err)
	}
}

// SetController binds the daemon's controller, once main.go has built it. The
// face is constructed first (see proxyFace.messages), so this cannot be a
// constructor argument. It threads the Controller into the messages proxy as
// the ThreadObserver that materializes a child record per captured thread.
func (f *proxyFace) SetController(c *Controller) {
	if f == nil || f.messages == nil {
		return
	}
	if c == nil {
		// A typed-nil Controller would enter the interface as non-nil and the
		// hook's nil check would pass, dereferencing nil inside the request path.
		return
	}
	f.messages.SetThreadObserver(c)
	// Same nil-guarded seam, for the rate-limit auto-resume watch: the proxy
	// reports main-thread 429s and clean completions, and the controller
	// schedules a claude child's resume against the reset time.
	f.messages.SetRateLimitObserver(c)
	// The proxy reports each capture's stored rows; the controller publishes
	// them as message events and releases the child's message gate.
	f.messages.SetCaptureSink(c)
	// And for the per-session routing resolver: an OpenRouter request on this
	// face carries the routing spec recorded on the request's child (or the
	// policy's), resolved by the same Controller that recorded it.
	f.messages.SetRoutingResolver(c)
	// And the model-alias resolver: a slash-free model name on this face is a
	// user alias, looked up for the request's authenticated owner.
	f.messages.SetModelAliasResolver(c)
}

// startBroadcastListener binds a dedicated HTTP listener for OpenRouter's OTLP
// broadcast webhook, gated by RAFIKI_BROADCAST_LISTEN. Returns (nil, nil) when
// the var is unset (the feature is off). The listener runs on its own port with
// no auth — it receives only from OpenRouter, not rafiki clients.
func startBroadcastListener(ctx context.Context, pool *pgxpool.Pool, logger *slog.Logger) (*http.Server, error) {
	addr := paths.Get(paths.BroadcastListen)
	if addr == "" {
		return nil, nil
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/", server.HandleOTLP(pool, logger))

	srv := &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
	}

	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("broadcast listener on %s: %w", addr, err)
	}

	go func() {
		logger.Info("broadcast listener started", "addr", addr)
		if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("broadcast listener stopped", "error", err)
		}
	}()

	return srv, nil
}

// resolveDefaultModel picks the model used when a request names none: the
// config file's default_model wins when set, otherwise the environment
// variable (RAFIKI_DEFAULT_MODEL) is the fallback, matching `rafiki serve`'s
// own config-over-env precedence.
func resolveDefaultModel(cfg Config) string {
	if cfg.DefaultModel != "" {
		return cfg.DefaultModel
	}
	return paths.Get(paths.DefaultModel)
}

// faceAnthropic returns the registry's native Messages provider. A registry
// that declares no native entry under that name (or declares one of another
// kind) falls back to the built-in native provider, so a custom registry that
// only names other providers keeps the default Messages route: the public
// endpoint, or ANTHROPIC_API_KEY for non-passthrough requests.
func faceAnthropic(set *providers.Set) providers.Provider {
	if p, ok := providersOrDefault(set).Get("anthropic"); ok && p.Kind == providers.KindAnthropic {
		return p
	}
	p, _ := providers.Default().Get("anthropic")
	return p
}

// messagesUpstreamURL returns the native base URL. A native entry with no
// base_url, and a registry with no native entry, use the public API.
func messagesUpstreamURL(set *providers.Set) string {
	p := faceAnthropic(set)
	if p.BaseURL == "" {
		return "https://api.anthropic.com"
	}
	return strings.TrimRight(p.BaseURL, "/")
}

// faceOpenRouter resolves the named OpenRouter HTTP upstream. configured is
// false when the registry has no openrouter provider of that kind; key may be
// empty when only user keys exist, and the endpoint is still usable then.
func faceOpenRouter(set *providers.Set) (baseURL, key string, configured bool) {
	p, ok := providersOrDefault(set).Get("openrouter")
	if !ok || p.Kind != providers.KindAnthropicOpenRouter {
		return "", "", false
	}
	key = p.APIKey()
	if p.BaseURL == "" {
		return "https://openrouter.ai/api", key, true
	}
	return strings.TrimRight(p.BaseURL, "/"), key, true
}

// providersOrDefault returns set when non-nil, otherwise providers.Default().
func providersOrDefault(set *providers.Set) *providers.Set {
	if set != nil {
		return set
	}
	return providers.Default()
}

func randomToken() (string, error) {
	b := make([]byte, 24)
	if _, err := rand.Read(b); err != nil {
		return "", fmt.Errorf("generate proxy token: %w", err)
	}
	return hex.EncodeToString(b), nil
}

// spanParentResolver converts the optional observer into the proxy's
// SpanParentResolver. A nil *turntrace.Observer must become a nil INTERFACE:
// storing the typed nil would make the resolver non-nil, and although every
// Observer method nil-checks today, the proxy seam should not depend on that.
func spanParentResolver(obs *turntrace.Observer) server.SpanParentResolver {
	if obs == nil {
		return nil
	}
	return obs
}
