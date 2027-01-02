package fundi

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel/trace"

	"go.graveland.dev/rafiki/pkg/agentloop"
	"go.graveland.dev/rafiki/pkg/capture"
	"go.graveland.dev/rafiki/pkg/conv"
	"go.graveland.dev/rafiki/pkg/llm"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/providers"
	"go.graveland.dev/rafiki/pkg/rawtrace"
	"go.graveland.dev/rafiki/pkg/routing"
	"go.graveland.dev/rafiki/pkg/store"
)

// thinkingBudgets maps the --thinking flag's named levels to the Anthropic
// extended-thinking token budget. "off" (and the zero value) disables
// thinking entirely.
var thinkingBudgets = map[string]int64{
	"":       0,
	"off":    0,
	"low":    4096,
	"medium": 8192,
	"high":   16384,
	"xhigh":  32768,
}

// ThinkingBudgetFor maps a --thinking level to its token budget. An unknown
// level is a returned error, not a silent fallback to "off" - a typo in the
// flag should fail fast at startup, not quietly disable thinking.
func ThinkingBudgetFor(level string) (int64, error) {
	budget, ok := thinkingBudgets[level]
	if !ok {
		return 0, fmt.Errorf("agent: unknown --thinking level %q (want off|low|medium|high|xhigh)", level)
	}
	return budget, nil
}

// Config is the fully-resolved input to BuildEngine. Every field is either a
// flag value taken as-is, or something cmd/rafikid has already produced via
// I/O (env lookups, file reads, the assembled tool registry, the shared DB
// pool) before calling BuildEngine - BuildEngine itself parses no flags and
// does no filesystem or network discovery.
//
// Tools is a pre-built agentloop.ToolSet so callers can assemble a registry
// (file tools, bash, skills, MCP) and hand it in; this decouples BuildEngine
// from the concrete registry and lets tests inject a fake toolset. This
// architecture was originally forced by an import cycle (internal/fundi/tools
// importing this package for SkillMeta), which the extraction of internal/skills
// removed. The interface design remains the right choice for the decoupling alone.
// cmd/rafikid builds the Registry and passes it in; see cmd/rafikid/agent.go.
type Config struct {
	// Model is the provider-qualified model id, e.g. "anthropic/sonnet-latest"
	// or "openrouter/deepseek/deepseek-chat". The first segment names the
	// configured provider; the rest is the provider-local model id.
	// cmd/rafikid requires --model to be provider-qualified (see
	// parseAgentFlags) - BuildEngine validates it via Config.Validate.
	Model string
	// ThinkingBudget is the resolved extended-thinking token budget (0
	// disables it) — see ThinkingBudgetFor.
	ThinkingBudget int64

	// ContextWindow, when > 0, is the model's context window as the serving
	// provider reports it (the owner's ChatGPT /models entry). It outranks
	// the catalog. 0 = ask the catalog.
	ContextWindow   int
	LongPromptCache bool

	// MaxOutputTokens is the per-turn output cap sent as max_tokens to the
	// upstream API. Zero means the model's maximum completion from the catalog
	// (at most half its context window), or 16384 when the catalog does not
	// know the model. This is NOT a hard
	// limit the agent enforces — the upstream enforces it — and hitting it
	// is recoverable: the agent loop fails any truncated tool calls and
	// continues to give the model another turn budget.
	MaxOutputTokens int

	// System prompt sections assembled via BuildSystemPrompt.
	// SystemPromptOverride replaces the runtime's default base prompt when
	// non-empty (SpawnRequest.SystemPrompt / --system-prompt);
	// AppendSystemPrompt, ContextFiles and SkillsInventory are optional and
	// omitted when empty.
	SystemPromptOverride    string
	AppendSystemPrompt      string
	MemoryBlock             string
	PinsOperator, PinsAgent string
	ContextFiles            string
	SkillsInventory         string
	// Recall emits the recall section: the child has the recall and memory
	// tools, so nudge it to use them.
	Recall bool
	// Wait emits the waiting section: the child can start subagents or
	// background jobs, so tell it to end its turn rather than poll.
	Wait bool
	// Outcome emits the reporting section: the child has agent_result, so its
	// turn end is something a watching parent needs to be told. BuildRuntime
	// suppresses it for a top-level agent (RuntimeOptions.TopLevel): it has no
	// parent watching.
	Outcome bool
	// Questions emits the asking-the-operator section: the child has the
	// question tools, so how to ask (and how to fall back when it cannot) is
	// worth saying. A child without them is told nothing, because naming a
	// tool it does not have is worse than silence.
	Questions       bool
	CompactGuidance bool
	// Cwd is reported in the system prompt's environment block.
	Cwd string
	// TimeZone is the owner's IANA zone name, rendered as one static line in
	// the system prompt. Empty omits it.
	TimeZone string

	// Workspace, when non-nil and Isolation != "none", appends a per-child
	// machine block to the system prompt. Resolved by the daemon at spawn.
	Workspace *WorkspaceInfo

	// Ref correlates the conversation across restarts (llm.ByExternalRef);
	// empty means no correlation (a fresh conversation every run).
	Ref string
	// Name is the session name reported through get_state.
	Name string
	// OwnerUserID is the conversations.users id of the person this child runs
	// for — an id, never a username. It is stamped onto the conversation row
	// at creation via llm.NewConversation; empty means unattributed, which is
	// a legitimate shape (an anonymous spawn, or the standalone `rafikid
	// fundi` process, which runs as the daemon). The wiring is invisible at
	// the call site: llm.Entrypoint alone sets the entrypoint and leaves the
	// owner empty, and NewConversation is the ONLY way cfg.ownerUserID is ever
	// populated — see CLAUDE.md's owner-attribution entry.
	OwnerUserID string

	// ForkFromNodeID, when set, creates this child's conversation as a fork of
	// that node (llm.ForkFrom): its history is the source's up to that node, by
	// reference. The daemon resolves it ONCE at spawn and carries it verbatim
	// across resume; a resume reopens the conversation the fork already created,
	// where llm.ForkFrom is ignored. Empty means no fork.
	ForkFromNodeID string

	// Pool is the database pool backing conversation persistence, supplied by
	// the owning process. A nil Pool means an in-memory (capture-less)
	// conversation, exactly as an empty DBURL used to behave. BuildEngine
	// never opens or closes a pool itself — one daemon can share a single
	// Pool across N engines, and only the owner (cmd/rafikid's standalone CLI
	// path, or the daemon in Task 5) may open or close it.
	Pool *pgxpool.Pool

	// FakeTurns, when non-empty, is a path to a LoadFakeSender script that
	// replaces the real upstream sender(s). This is the hidden --fake-turns
	// test seam: it drives BuildEngine end to end with no API key and no
	// network.
	FakeTurns string

	// Providers is the resolved provider registry. cmd/rafikid loads it once
	// (paths.ProvidersFile) and shares one *providers.Set across every child.
	// Required: without it a model id cannot be resolved to a sender.
	Providers *providers.Set

	// ProviderSenders overrides the sender for specific providers by name —
	// see RuntimeOptions.ProviderSenders, whose doc comment carries the full
	// reasoning. nil means every provider dials as its providers.toml entry
	// says.
	ProviderSenders map[string]llm.Sender

	// APIKeyOverride, when non-empty, replaces the resolved credential for the
	// provider this child's model names — and for no other. It carries a
	// per-spawn key (SpawnRequest.APIKey) that the daemon's own environment
	// does not have. The provider is identified by Model, so a forwarded key
	// can never land on a provider the caller did not address.
	APIKeyOverride string

	// KeySource resolves each request's API key at request time, passed to
	// the engine's llm.Client via llm.WithKeySource. A per-spawn APIKeyOverride
	// still wins for its provider because its sender does not resolve from the
	// source. nil keeps the client's static environment key behaviour.
	KeySource llm.KeySource

	// Routing is the DECLARED canonical routing spec (routing.Spec.String(),
	// e.g. "sort=price,nodata"): the spawn bracket merged with its preset's,
	// resolved once by the daemon and stamped on this child. The routing policy
	// is not part of it (it is resolved live per request). clientOptions parses
	// it (a parse failure is a config validation error — a child that cannot
	// state its routing must not start half-configured) and hands the spec to
	// the engine's llm.Client via llm.WithRouting. Empty = no declared spec:
	// the client keeps the pre-spec provider-routing behaviour byte-for-byte.
	Routing string

	// RoutingSource, when non-nil, overrides Routing: clientOptions hands it to
	// the engine's llm.Client via llm.WithRoutingSource, so the client resolves
	// the spec LIVE on every request — declared spec merged with the routing
	// policy's current row. The daemon sets it for in-process fundi children so
	// an operator's steer AND a `rafiki providers route set` edit reach the
	// child's next request instead of being frozen at spawn. nil (standalone
	// `rafikid fundi`, and any caller with only a static spec) keeps the
	// once-parsed Routing.
	RoutingSource func() routing.Spec

	// Catalog is the shared model catalog handed to the engine's llm.Client
	// via llm.WithCatalog — see RuntimeOptions.Catalog, whose doc comment
	// carries the reasoning. nil means the client builds its own, which is
	// what the standalone `rafikid fundi` process (no daemon catalog) keeps
	// doing.
	Catalog *routing.ModelCatalog

	// ConvStore is the daemon's one conversation store, handed to the engine's
	// llm.Client via llm.WithConvStore — see RuntimeOptions.ConvStore, whose doc
	// comment carries the reasoning. nil means the client keeps its own private
	// store, which is what the standalone `rafikid fundi` process (no daemon
	// cache to share) does. That nil is honoured by OMITTING the option below,
	// never by passing it to llm.WithConvStore, which refuses nil outright.
	ConvStore *conv.Store

	// UsageWrite observes the child's Postgres turn writes; nil for standalone callers.
	UsageWrite capture.UsageWriteHook

	// LLMErrors, when non-nil, is told about every failed upstream call the
	// engine's llm.Client makes (llm.WithErrorObserver). The daemon uses it to
	// count failures by class; nil (standalone `rafikid fundi`) observes
	// nothing.
	LLMErrors llm.ErrorObserver

	// Batcher is the daemon's parked-call batcher, handed to the engine's
	// llm.Client via llm.WithBatcher. nil (the standalone `rafikid fundi`
	// process, or a daemon with no OpenRouter provider) means a :batch first
	// call fails with pkg/llm's "no batcher configured" error instead of
	// parking. Deliberately the INTERFACE, not a concrete type: an interface
	// field can only be nil or a real Batcher — see RuntimeOptions.Batcher's
	// doc comment for why the concrete-pointer route is a trap here.
	Batcher llm.Batcher

	// ProviderGuard is the daemon's provider cache guard, handed to the
	// engine's llm.Client via llm.WithProviderGuard — see
	// RuntimeOptions.ProviderGuard. nil means no operator bans and no
	// ejections reach this child's requests.
	ProviderGuard *routing.ProviderGuard

	// TracerProvider, when non-nil, is handed to the engine's llm.Client via
	// llm.WithTracerProvider, so this child's chat spans reach the daemon's one
	// exporter. nil leaves the client's noop tracer — the standalone `rafikid
	// fundi` process has no daemon to share.
	TracerProvider trace.TracerProvider

	// SpanParent, when non-nil, is handed to the engine's llm.Client via
	// llm.WithSpanParent: it supplies the span a chat call attaches to when the
	// caller's context carries none. The daemon sets it to the observer's open
	// turn for this child, which is what nests a child's `chat <model>` span
	// under its `invoke_agent` turn. nil leaves every chat call a root.
	SpanParent func() trace.SpanContext

	// Tools is the assembled tool registry (file tools + bash + skills +
	// MCP), built by cmd/rafikid before calling BuildEngine.
	Tools agentloop.ToolSet

	// OnFatal is handed straight to EngineConfig.OnFatal: the owner's hook for
	// ending this child when a turn panics. See EngineConfig.OnFatal. Nil is
	// legal (a standalone `rafikid fundi` process has nothing to hand back to).
	OnFatal func(error)

	// NativeSink receives this engine's rafiki-native events. Optional.
	NativeSink NativeSink

	// OnConsumed is handed straight to EngineConfig.OnConsumed: it is called
	// with the inbox frame ids a message carried, at the moment that message
	// enters a turn. Optional; nil means nothing is tracking delivery.
	OnConsumed func(ids []string)

	// OnTurnEnded is handed straight to EngineConfig.OnTurnEnded: it reports
	// how the most recent turn ended. Optional; nil means nobody is
	// listening.
	OnTurnEnded func(TurnOutcome)

	// MaxCost is this child's OWN cost budget in USD (0 = unlimited),
	// checked after every LLM reply — see Engine.events()'s ShouldStop wiring.
	// This is distinct from a subtree-wide budget: it only ever sees costs
	// this engine itself has incurred, not descendants it may have spawned.
	// A coordinator's subtree-wide enforcement is cmd/rafikid's periodic
	// sweepBudgets, unaffected by this field.
	MaxCost float64

	// CurrentMaxCost is handed straight to EngineConfig.CurrentMaxCost: see
	// its doc comment for the full contract. Optional; nil means MaxCost
	// above is fixed for the engine's lifetime.
	CurrentMaxCost func() float64

	// Halted is handed straight to EngineConfig.Halted; see its doc comment.
	// Optional.
	Halted func() (bool, string)

	// RefreshSystemPrompt is handed straight to
	// EngineConfig.RefreshSystemPrompt. BuildRuntime supplies it; nil keeps
	// the spawn-time prompt.
	RefreshSystemPrompt func(ctx context.Context) (llm.PreparedSystemPrompt, error)
	CommitCompaction    compactionCommit

	// ApplyToolEdit is handed straight to EngineConfig.ApplyToolEdit.
	// BuildRuntime supplies it; nil means this engine's tools cannot be edited.
	ApplyToolEdit func(ctx context.Context, conv *llm.Conversation, em *Emitter) error

	// AutoResume asks the engine to call agentloop.Resume before accepting
	// any inbound prompts — see EngineConfig.AutoResume.
	AutoResume bool

	// Prefill is handed straight to EngineConfig.Prefill: the spawn's
	// pre-fill (see protocol.PrefillRead), run by the engine at worker start
	// on a fresh conversation. Empty means none.
	Prefill []protocol.PrefillRead

	// PrefillTools is handed straight to EngineConfig.PrefillTools: the
	// INTERNAL read/glob reader the pre-fill executes through, never offered
	// to the model. BuildRuntime materializes it (RuntimeOptions.PrefillTools
	// carries the override); nil means the reads go through Tools.
	PrefillTools agentloop.ToolSet

	// RawTrace, when non-nil, enables raw LLM API request/response capture.
	// Nil disables capture; passed directly to llm.WithRecordRequests.
	RawTrace *rawtrace.RawTraceStore

	// OnConversationResolved is called once, after the engine resolves its
	// conversation and before any turn can run, and returns the write lease for
	// that conversation.
	//
	// This is the ONLY lease-acquisition site. The conversation id does not
	// exist until NewEngine resolves it, so the daemon cannot acquire one
	// beforehand; and every path that runs an agent — spawn, resume, startup
	// recovery — reaches BuildEngine, so one hook here covers all three.
	//
	// An error refuses the engine: another daemon drives this conversation, and
	// starting anyway is the double-write the lease exists to prevent. Nil
	// means unfenced.
	OnConversationResolved func(ctx context.Context, conversationID string) (store.Lease, error)
}

// BuildEngine constructs the llm.Client (wiring c.Pool via llm.WithStore when
// non-nil), assembles the conversation options, and wires the Engine to fe.
// ctx becomes the Engine's BaseCtx - the root every turn's cancellable
// context derives from, so a caller deriving ctx from signal.NotifyContext
// gets SIGINT/SIGTERM cancellation of in-flight turns for free.
//
// BuildEngine never opens or closes c.Pool - the owning process does, so N
// engines in one daemon can share one pool. The returned shutdown func is
// therefore a no-op today, kept for signature stability; it does NOT close
// MCP sessions or the Engine's worker goroutine either - those are
// cmd/rafikid's to own (ConnectMCP's shutdown, Engine.Close). cmd/rafikid/agent.go
// combines all three (plus its own pool.Close()) on its shutdown path.
func (c Config) BuildEngine(ctx context.Context, fe *Frontend) (*Engine, func(), error) {
	if c.Tools == nil {
		return nil, nil, errors.New("agent: Config.Tools is required")
	}

	clientOpts, err := c.clientOptions()
	if err != nil {
		return nil, nil, err
	}

	pool := c.Pool
	if pool != nil {
		clientOpts = append(clientOpts, llm.WithStore(pool))
	}
	clientOpts = append(clientOpts, llm.WithRecordRequests(c.RawTrace))
	shutdown := func() {}

	client, err := llm.NewClient(clientOpts...)
	if err != nil {
		return nil, nil, fmt.Errorf("agent: build llm client: %w", err)
	}

	p, modelID, err := c.Providers.Split(c.Model)
	if err != nil {
		return nil, nil, fmt.Errorf("agent: %w", err)
	}

	// The catalog indexes concrete ids, and Conversation() pins a
	// "<name>-latest" request to one before the first request. Resolve the same
	// pin here so the compaction and pre-fill window lookups below ask the
	// catalog about the model the child actually runs, not about a name no
	// entry carries.
	//
	// The two steps below are EXACTLY Conversation()'s, in its order: the
	// provider pin, then routing.ResolveModel. A half-pin is how the native
	// spelling got missed — ResolveProviderLatest returns "anthropic/<tier>-latest"
	// unchanged on purpose (that arm is ResolveModel's), so stopping after the
	// first step leaves "opus-latest" as the id every catalog lookup sees.
	if pinned, perr := llm.ResolveProviderLatest(c.Providers, client.Catalog(), c.Model); perr == nil {
		if resolved, rerr := routing.ResolveModel(client.Catalog(), "", pinned); rerr == nil && resolved != "" {
			pinned = resolved
		}
		// Set.Split reports (provider, provider-local id, error); the pinned id
		// came from this same registry (or a slash-free native id, which Split
		// resolves against DefaultProvider), so the error arm is a guard, not a
		// path.
		if _, local, serr := c.Providers.Split(pinned); serr == nil && local != "" {
			modelID = local
		}
	}

	convOpts := []llm.ConvOption{
		// NewConversation, never bare Entrypoint: it sets the entrypoint AND
		// the owner, and is the only way cfg.ownerUserID is populated. Empty
		// OwnerUserID stays valid and means unattributed, exactly as before.
		llm.NewConversation(c.OwnerUserID, "agent"),
		llm.Model(c.Model),
		llm.ThinkingBudget(c.ThinkingBudget),
		llm.WithName(c.Name),
		llm.SystemText(BuildSystemPrompt(c.systemPromptConfig())),
		// Proactive compaction: when the child's context nears the model's
		// window, summarise older history rather than let the request overflow.
		// modelID is the provider-local id — the same value prefillContextWindow
		// documents it needs, since the catalog indexes OpenRouter-native ids
		// and both lookups map it through catalogModelID for p.Kind (a
		// Responses-kind provider's bare "gpt-…" finds "openai/gpt-…").
		// An unknown window resolves to 0, which the policy reads as "no
		// proactive trigger" (overflow still handled reactively).
		llm.WithCompaction(llm.CompactionPolicy{
			ContextWindowFn: func() int { return compactionContextWindow(client, p.Kind, modelID, c.ContextWindow) },
		}),
	}
	if c.LongPromptCache && p.Kind == providers.KindAnthropic {
		policy := llm.DefaultCachePolicy()
		// Anthropic requires longer-lived breakpoints to precede shorter-lived ones.
		policy.SystemTTL, policy.MessagesTTL = llm.Cache1h, llm.Cache1h
		convOpts = append(convOpts, llm.WithCache(policy))
	}
	if c.Ref != "" {
		convOpts = append(convOpts, llm.ByExternalRef(c.Ref))
	}
	if c.ForkFromNodeID != "" {
		convOpts = append(convOpts, llm.ForkFrom(c.ForkFromNodeID))
	}
	// The output cap: the operator's when set, else the model's own maximum
	// from the catalog (see outputCaps). The ceiling bounds the raise the agent
	// loop makes after a response is cut off, so it never asks for more than
	// the model accepts.
	catalogCap, ceiling := outputCaps(client, p.Kind, modelID, c.ContextWindow)
	switch {
	case c.MaxOutputTokens > 0:
		convOpts = append(convOpts, llm.MaxTokens(int64(c.MaxOutputTokens)))
	case catalogCap > 0:
		convOpts = append(convOpts, llm.MaxTokens(int64(catalogCap)))
	}
	if ceiling > 0 {
		convOpts = append(convOpts, llm.OutputCeiling(int64(max(ceiling, c.MaxOutputTokens))))
	}

	eng, err := NewEngine(EngineConfig{
		Client:         client,
		ConvOpts:       convOpts,
		Tools:          c.Tools,
		Provider:       p.Name,
		ModelID:        modelID,
		Kind:           p.Kind,
		ContextWindow:  c.ContextWindow,
		Name:           c.Name,
		BaseCtx:        ctx,
		AutoResume:     c.AutoResume,
		Prefill:        c.Prefill,
		PrefillTools:   c.PrefillTools,
		OnFatal:        c.OnFatal,
		NativeSink:     c.NativeSink,
		OnConsumed:     c.OnConsumed,
		OnTurnEnded:    c.OnTurnEnded,
		MaxCost:        c.MaxCost,
		CurrentMaxCost: c.CurrentMaxCost,
		Halted:         c.Halted,

		RefreshSystemPrompt: c.RefreshSystemPrompt,
		CommitCompaction:    c.CommitCompaction,
		ApplyToolEdit:       c.ApplyToolEdit,
	}, fe)
	if err != nil {
		return nil, nil, fmt.Errorf("agent: build engine: %w", err)
	}

	// Acquire the write lease now: the conversation is resolved (eng.conv.ID is
	// set) and nothing has written yet. Ordering is load-bearing in both
	// directions — it must follow NewEngine, which resolves the id, and precede
	// RepairOrphans below, which WRITES.
	if c.OnConversationResolved != nil && pool != nil {
		lease, lerr := c.OnConversationResolved(ctx, eng.conv.ID)
		if lerr != nil {
			// The engine is discarded unstarted: Close releases its gated
			// worker, which would otherwise park on the start gate forever.
			eng.Close()
			return nil, nil, fmt.Errorf("agent: conversation lease: %w", lerr)
		}
		client.SetLease(lease)
	}

	// Boot-time orphan repair: distinct from runTurn's abort-path repair
	// (engine.go), which only ever cleans up a turn cancelled WITHIN this
	// process. A DB-backed conversation reattached via ByExternalRef (see
	// convOpts above) can carry a dangling tool_use left by a PREVIOUS
	// process that crashed or was killed mid-turn — before that process's
	// own abort handling ever ran. Repair here, once, while the engine's
	// worker is still gated (see Engine.Start): NewEngine started the worker
	// goroutine, but nothing it does — pre-fill, startupResume, any turn —
	// can run until the eng.Start() below, so this write cannot race the
	// pre-fill persisting r1/r2 into the very history being scanned.
	// RepairOrphans also leaves prefill_-prefixed ids alone (completing an
	// interrupted pre-fill is runPrefill's prefillHasR1 job), so the two
	// passes cannot fabricate results for each other's rows.
	// In-memory mode (c.Pool == nil) has nothing to reattach — Conversation
	// always mints a fresh "mem-..." id — so this is a clean no-op there,
	// not an error.
	if pool != nil {
		repairCtx, repairCancel := context.WithTimeout(context.Background(), repairTimeout)
		repaired, rErr := RepairOrphans(repairCtx, eng.conv)
		repairCancel()
		if rErr != nil {
			slog.Error("agent: boot-time orphan repair failed", "conversation", eng.conv.ID, "error", rErr)
		} else if repaired > 0 {
			slog.Info("agent: boot-time orphan repair", "conversation", eng.conv.ID, "repaired", repaired)
		}
	}

	// Release the worker — LAST, after the lease above and the repair above:
	// the invariant the worker's startup paths rely on is that when the gate
	// opens, the conversation is fenced and repair is done.
	eng.Start()

	return eng, shutdown, nil
}

// systemPromptConfig is the ONE place Config's prompt inputs become a
// SysPromptConfig. BuildEngine renders it at spawn; BuildRuntime's /clear
// refresh copies the Config, swaps the two file-derived sections
// (ContextFiles, SkillsInventory), and renders it again — so a rebuild can
// only change what was re-read, never the identity, memory, recall, wait or
// environment sections computed at spawn.
func (c Config) systemPromptConfig() SysPromptConfig {
	return SysPromptConfig{
		Base:            defaultBasePrompt,
		Override:        c.SystemPromptOverride,
		Append:          c.AppendSystemPrompt,
		MemoryBlock:     c.MemoryBlock,
		PinsOperator:    c.PinsOperator,
		PinsAgent:       c.PinsAgent,
		ContextFiles:    c.ContextFiles,
		SkillsInventory: c.SkillsInventory,
		Recall:          c.Recall,
		Wait:            c.Wait,
		Outcome:         c.Outcome,
		Questions:       c.Questions,
		Compact:         c.CompactGuidance,
		Cwd:             c.Cwd,
		ModelID:         c.Model,
		TimeZone:        c.TimeZone,
		Workspace:       c.Workspace,
	}
}

// Validate checks everything that can fail before any client, pool or network
// exists, so BuildEngine fails at startup rather than on the first turn.
func (c Config) Validate() error {
	if c.Providers == nil {
		return errors.New("agent: no provider registry configured (providers.toml)")
	}
	if _, _, err := c.Providers.Split(c.Model); err != nil {
		return fmt.Errorf("agent: %w", err)
	}
	return nil
}

// clientOptions builds the llm.ClientOptions for this config. The old version
// of this required an ANTHROPIC_API_KEY unconditionally, because llm.NewClient
// did; a keyless local-only child is constructible now.
func (c Config) clientOptions() ([]llm.ClientOption, error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	opts := []llm.ClientOption{llm.WithProviders(c.Providers)}

	// The shared catalog is appended before the FakeTurns early-return below:
	// a --fake-turns child must end up with the caller's catalog just as a
	// real one does. nil (standalone `rafikid fundi`) keeps the client
	// defaulting its own, exactly as before — see llm.NewClient.
	if c.Catalog != nil {
		opts = append(opts, llm.WithCatalog(c.Catalog))
	}

	// The daemon's shared batcher, before the FakeTurns early-return below:
	// a --fake-turns child must end up with the caller's batcher just as it
	// ends up with the caller's catalog. nil (no daemon batcher) keeps the
	// client's nil default, which fails a :batch first call rather than
	// parking — see llm.WithBatcher.
	//
	// Consequence, deliberate: the fake replaces the live SENDERS, not the
	// batcher, and parking precedes the sender (parkSend runs before any
	// callModel) — so a --fake-turns child on a :batch model submits REAL
	// batch jobs through the daemon's OpenRouter key. Reachable only by an
	// operator who configures both; the same trade as the catalog above.
	if c.Batcher != nil {
		opts = append(opts, llm.WithBatcher(c.Batcher))
	}
	if c.KeySource != nil {
		opts = append(opts, llm.WithKeySource(c.KeySource))
	}
	if c.ProviderGuard != nil {
		opts = append(opts, llm.WithProviderGuard(c.ProviderGuard))
	}

	// The daemon's one conversation store, before the FakeTurns early-return
	// below: a --fake-turns child must end up with the caller's cache just as it
	// ends up with the caller's catalog and batcher. nil (standalone `rafikid
	// fundi`) keeps the client's private default — by omitting the option, since
	// llm.WithConvStore(nil) is a programming error, not "use the default".
	if c.ConvStore != nil {
		opts = append(opts, llm.WithConvStore(c.ConvStore))
	}
	if c.UsageWrite != nil {
		opts = append(opts, llm.WithUsageWriteHook(c.UsageWrite))
	}
	if c.LLMErrors != nil {
		opts = append(opts, llm.WithErrorObserver(c.LLMErrors))
	}

	// Tracing, before the FakeTurns early-return below — the same placement rule
	// Catalog, Batcher and ProviderGuard follow: a --fake-turns child must carry
	// the daemon's tracer and its live span parent exactly as a real one does,
	// so its chat spans still nest under the turn the observer holds open even
	// though the fake sender makes no request.
	if c.TracerProvider != nil {
		opts = append(opts, llm.WithTracerProvider(c.TracerProvider))
	}
	if c.SpanParent != nil {
		opts = append(opts, llm.WithSpanParent(c.SpanParent))
	}

	// The declared routing spec, before the FakeTurns early-return below: a
	// --fake-turns child must end up with the caller's spec just as it ends up
	// with the caller's catalog and batcher (it does not reach the
	// provider-routing code through the fake sender, but the client carries it
	// the same way a real child would). Parse failure is a config validation
	// error: the spec was canonical at spawn, so a spec that no longer parses
	// means corrupted plumbing, which must fail loudly rather than start a
	// child with silently-dropped routing.
	//
	// A non-nil RoutingSource WINS over the static Routing: it is the daemon's
	// live reader — the declared spec merged with the routing policy's current
	// row — so the child follows an operator steer AND a `rafiki providers
	// route set` edit from its next request on.
	if c.RoutingSource != nil {
		opts = append(opts, llm.WithRoutingSource(c.RoutingSource))
	} else if c.Routing != "" {
		spec, err := routing.ParseSpec(c.Routing)
		if err != nil {
			return nil, fmt.Errorf("agent: routing spec %q: %w", c.Routing, err)
		}
		opts = append(opts, llm.WithRouting(spec))
	}

	if c.FakeTurns != "" {
		fake, err := LoadFakeSender(c.FakeTurns)
		if err != nil {
			return nil, err
		}
		// Every provider gets the fake: --fake-turns must survive a failover
		// as well as a direct send.
		for _, name := range c.Providers.Names() {
			opts = append(opts, llm.WithProviderSender(name, fake))
		}
		return opts, nil
	}

	if c.APIKeyOverride != "" {
		p, _, err := c.Providers.Split(c.Model)
		if err != nil {
			return nil, fmt.Errorf("agent: %w", err)
		}
		sender, err := llm.SenderForKey(p, c.APIKeyOverride, nil)
		if err != nil {
			return nil, fmt.Errorf("agent: %w", err)
		}
		opts = append(opts, llm.WithProviderSender(p.Name, sender))
	}

	// c.ProviderSenders wins last, and unconditionally, for the names it
	// carries: cmd/rafikid only puts a provider in this map after resolving
	// its via_executor relay, and that resolution — not the direct dial
	// APIKeyOverride's SenderForKey(p, key, nil) would otherwise build — is
	// the one allowed to reach that provider's base_url. A provider absent
	// from this map (the common case: no via_executor configured) is
	// unaffected.
	for name, sender := range c.ProviderSenders {
		opts = append(opts, llm.WithProviderSender(name, sender))
	}
	return opts, nil
}

// shutdown := func() {} (no-op) kept for signature stability.
