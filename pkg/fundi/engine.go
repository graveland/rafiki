package fundi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"runtime/debug"
	"slices"
	"sync"
	"time"

	"go.graveland.dev/rafiki/pkg/agentloop"
	"go.graveland.dev/rafiki/pkg/compactops"
	"go.graveland.dev/rafiki/pkg/conv"
	"go.graveland.dev/rafiki/pkg/fundi/tools"
	"go.graveland.dev/rafiki/pkg/inject"
	"go.graveland.dev/rafiki/pkg/llm"
	"go.graveland.dev/rafiki/pkg/msg"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/providers"
	"go.graveland.dev/rafiki/pkg/routing"
	"go.graveland.dev/rafiki/pkg/slashcmd"
	"go.graveland.dev/rafiki/pkg/store"
	"go.graveland.dev/rafiki/pkg/toolmeta"
)

// repairTimeout bounds the post-abort orphan-repair call (see runTurn) — it
// runs on its own context independent of the turn's cancelled context and
// independent of the engine's baseCtx, so it isn't cut short by whatever
// cancelled the turn in the first place.
const repairTimeout = 10 * time.Second

// fatalEmitTimeout bounds how long fatal() will wait for its parting
// agent_error frame to reach stdout before ending the child regardless. A
// reader that is consuming normally takes microseconds; this only ever expires
// when nothing is reading at all, in which case the frame was never going to
// arrive and ending the child is what matters. See fatal().
const fatalEmitTimeout = 2 * time.Second

// clearRefreshTimeout bounds the /clear system-prompt rebuild. The rebuild reads
// the workspace's project tier over an executor RPC, and a stuck executor must
// not wedge the turn queue: on timeout the previous prompt stays installed and
// the failure is reported. Generous next to the two cheap reads involved,
// because a first-use workspace provision can be slower than a steady-state
// call.
const clearRefreshTimeout = 30 * time.Second

// compactGateTimeout is a fail-closed backstop, not permission to resume on
// the old root. It leaves room for the daemon's five-minute retry window.
const compactGateTimeout = 6 * time.Minute

// streamFlushInterval is the coalescing cadence for streamed message_update
// frames: at most one flush per interval, regardless of how many stream events
// arrive. Each frame carries the WHOLE accumulated message (see events' doc),
// so emitting one per stream event makes wire volume O(response²)
// — a 16 KB reply at realistic 15-50 char chunks is 330-1100 frames
// averaging ~8 KB, 2.6-8.8 MB for a single LLM call, and agentloop allows 20
// iterations per turn. 250ms is ~4 frames/second: imperceptible for a
// reading surface, a ~25x reduction in both frame count and bytes. Chosen
// deliberately over a smaller interval — this is not a game that needs
// realtime updates.
const streamFlushInterval = 250 * time.Millisecond

// TurnOutcome describes how one runTurn (or startupResume) call ended.
// agentloop.Result already distinguishes a clean finish from a
// guardrail-forced wrap-up (LimitReached/LimitReason); TurnOutcome carries
// that plus the third case agentloop's Result cannot express on its own — a
// turn that failed outright — so a caller (the daemon's parent-settle
// notification) can tell a coordinator the real reason instead of a generic
// "it's idle now".
type TurnOutcome struct {
	Clean       bool
	LimitReason string
	Err         error
}

// EngineConfig is the wiring for one agent child: the rafiki client and the
// conversation options that identify its conversation, the tools it may call,
// and the identity it reports through get_state.
type EngineConfig struct {
	Client   *llm.Client
	ConvOpts []llm.ConvOption
	Tools    agentloop.ToolSet
	Provider string
	ModelID  string
	Name     string
	// ContextWindow, when > 0, is the model's context window as the serving
	// provider reports it (the owner's ChatGPT /models entry). It outranks
	// the catalog. 0 = ask the catalog.
	ContextWindow int
	// Kind is the kind of the provider ModelID is served by
	// (providers.Set.Split's Provider.Kind). It decides how a bare,
	// provider-local id maps onto the catalog: a Responses-kind provider
	// serves OpenAI models under ids the OpenRouter catalog prefixes with
	// "openai/". The zero Kind changes nothing, so an EngineConfig built
	// without it keeps the pre-Responses catalog behavior.
	Kind providers.Kind
	// BaseCtx is the engine-lifetime root every turn's cancellable context
	// derives from — the seam for wiring process shutdown (a
	// signal.NotifyContext parent) into in-flight turns. Nil defaults to
	// context.Background(), matching every pre-Task-14 caller.
	BaseCtx context.Context

	// AutoResume asks the engine to call agentloop.Resume on its
	// conversation before accepting any inbound prompts. The daemon sets
	// this on boot-time auto-recovery of fundi children whose persisted
	// LastStatus indicates they were alive when the daemon went down.
	// agentloop.Resume handles every recoverable state (clean end_turn,
	// dangling tool_use, truncated max_tokens) and reports failure only
	// when resume is impossible (cap exceeded, empty history).
	AutoResume bool

	// Prefill is the spawn's pre-fill (see protocol.PrefillRead), run by the
	// engine at worker start on a fresh conversation. Empty means none.
	Prefill []protocol.PrefillRead

	// PrefillTools is the INTERNAL reader the pre-fill executes its reads
	// through — the read/glob-only registry BuildRuntime materializes from
	// the same executor routing and confinement as the model's tools. It is
	// never offered to the model: a tool-less child's pre-fill renders as one
	// text row (see runPrefill) instead of tool_use/tool_result rows. nil
	// means the pre-fill reads through Tools (engines built outside
	// BuildRuntime), where the model's tool set gates the pre-fill as before.
	PrefillTools agentloop.ToolSet

	// OnFatal is called at most once, from the turn worker, when the engine
	// has hit something it cannot continue past — today that means a panic
	// escaped a turn. The engine has already stopped accepting work and
	// released every outstanding Wait() count by the time it fires, so the
	// owner's job is only to END THE CHILD: record a non-zero exit and unblock
	// whatever is reading the child's stdin so its stdout closes and the
	// daemon sees an ordinary EOF (inproc.Runner does exactly this).
	//
	// A nil OnFatal is legal and means "log it and stop taking turns", which
	// is all a standalone `rafikid fundi` process can do; the in-process daemon
	// path always supplies one, because a silently-stopped queue there is a
	// wedged child that answers prompts forever and never runs one.
	OnFatal func(error)

	// NativeSink receives this engine's rafiki-native events. Optional.
	NativeSink NativeSink

	// OnConsumed reports that inbox frames have entered a turn and may be
	// retired. Nil is legal: a standalone agent has no inbox behind it.
	//
	// It is called SYNCHRONOUSLY, on the turn worker, immediately before the
	// message runs. On the daemon side that is one UPDATE; running it on a
	// goroutine would let the turn start before its message is confirmed,
	// reopening the very window this exists to close.
	OnConsumed func(ids []string)

	// OnTurnEnded reports how the most recent runTurn/startupResume call
	// ended: cleanly, via a guardrail (LimitReason set), or via a real error
	// (Err set). Nil is legal and means nobody is listening. Unlike OnFatal,
	// this fires on every ordinary turn boundary, not just a panic — it is
	// the coordinator-notification seam, not the child-lifecycle one.
	OnTurnEnded func(TurnOutcome)

	// MaxCost is this child's OWN cost budget in USD (0 = unlimited),
	// checked after every LLM reply — see Engine.events()'s ShouldStop wiring.
	// This is distinct from a subtree-wide budget: it only ever sees costs
	// this engine itself has incurred, not descendants it may have spawned.
	// A coordinator's subtree-wide enforcement is cmd/rafikid's periodic
	// sweepBudgets, unaffected by this field.
	MaxCost float64

	// CurrentMaxCost, when set, is consulted by ShouldStop on every check
	// INSTEAD of the fixed MaxCost above, so a coordinator raising or
	// lowering this child's budget after construction
	// (cmd/rafikid's Controller.SetChildBudget) is observed on the very next
	// LLM reply rather than requiring a restart. Nil means "use the fixed
	// MaxCost above, unchanged for the engine's lifetime" — the behavior
	// every existing caller keeps with no changes required of it.
	CurrentMaxCost func() float64

	// Halted, when set, is consulted by ShouldStop BEFORE the cost guardrail:
	// true ends the turn through the same wrap-up path (tools refused, a
	// text-only reply forced), with the returned reason. cmd/rafikid wires it
	// to its budget-tree predicate so a child breached only through an
	// ancestor's budget stops working too. Nil means never halted.
	Halted func() (bool, string)

	// RefreshSystemPrompt prepares the system prompt for a fresh root. It runs
	// on the turn worker before the compact command commits, or after a clear
	// or summary commit. It may do I/O and must honor cancellation. Nil keeps
	// the original prompt.
	RefreshSystemPrompt func(ctx context.Context) (llm.PreparedSystemPrompt, error)
	CommitCompaction    compactionCommit

	// ApplyToolEdit applies the operator's current tool selection to the
	// running engine: it appends the notice message and then swaps the active
	// tools, never changing the request's tool list. It runs on the turn
	// worker between turns and may do I/O, so it must honor cancellation. Nil
	// means this engine's tools cannot be edited.
	ApplyToolEdit func(ctx context.Context, conv *llm.Conversation, em *Emitter) error
}

type compactionCommit func(ctx context.Context, x conv.TxExec, operationID, boundaryNodeID string) error

// Engine is the agent runtime: it turns inbound prompt/steer/abort frames into
// a driven rafiki agent loop and emits pi protocol frames throughout. It
// implements Handler.
//
// Turns are serialized: prompts are queued FIFO and executed one at a time on
// a dedicated worker goroutine, so the Frontend's reader loop is never blocked
// (see Handler — a blocking HandlePrompt would make in-band abort impossible).
// A steer arriving during a turn is buffered and injected mid-turn through the
// loop's PendingUser seam; a steer arriving while idle is just a prompt. An
// abort cancels the running turn's context.
type Engine struct {
	conv       *llm.Conversation
	client     *llm.Client
	tools      agentloop.ToolSet
	fe         *Frontend
	em         *Emitter
	state      StateData
	autoResume bool
	// prefill is the spawn's pre-fill (see EngineConfig.Prefill); run by the
	// engine at worker start on a fresh conversation. Empty means none.
	prefill []protocol.PrefillRead
	// prefillTools is the internal reader the pre-fill executes through (see
	// EngineConfig.PrefillTools); nil means the reads go through tools.
	prefillTools agentloop.ToolSet
	// baseCtx is the engine-lifetime root every turn's cancellable context
	// derives from — the single seam for wiring process shutdown (a
	// signal.NotifyContext parent) into in-flight turns.
	baseCtx context.Context
	onFatal func(error)
	// onConsumed reports that inbox frames have entered a turn and may be
	// retired. Nil is legal: a standalone agent has no inbox behind it.
	onConsumed func(ids []string)
	// onTurnEnded reports how the most recent turn ended. Nil is legal: most
	// callers (a standalone `rafikid agent` process, most tests) have nobody
	// listening.
	onTurnEnded func(TurnOutcome)
	// maxCost is this child's own cost budget in USD (0 = unlimited) — see
	// events()'s ShouldStop wiring and costGuardrail.
	maxCost float64
	// currentMaxCost, when non-nil, is consulted by effectiveMaxCost INSTEAD
	// of the fixed maxCost field above. See EngineConfig.CurrentMaxCost.
	currentMaxCost func() float64
	// halted, when non-nil, is consulted by stopReason BEFORE the cost
	// guardrail. See EngineConfig.Halted.
	halted              func() (bool, string)
	refreshSystemPrompt func(ctx context.Context) (llm.PreparedSystemPrompt, error)
	commitCompaction    compactionCommit
	// applyToolEdit applies an operator's tool selection; nil when this engine
	// was built without an editable tool set. See EngineConfig.ApplyToolEdit.
	applyToolEdit func(ctx context.Context, conv *llm.Conversation, em *Emitter) error
	// toolRetry asks the worker to try an unapplied edit again before the next
	// prompt. A failure re-arms it, so the edit is retried once per later
	// prompt until it applies and is never stranded. Worker-only state, like
	// the queue itself.
	toolRetry bool
	// kind is the kind of the provider state.ModelID is served by. See
	// EngineConfig.Kind.
	kind providers.Kind
	// contextWindow, when > 0, outranks the catalog's figure for the model's
	// context window. See EngineConfig.ContextWindow.
	contextWindow int

	// Nonzero after live admission, until the worker installs the new root.
	// OnToolEnd sets it from a tool goroutine joined by agentloop before the
	// worker reads it. No frontend handler reads or changes it.
	compactDeadline time.Time

	mu       sync.Mutex
	pending  []queued           // compact commands first; FIFO within each priority
	cancel   context.CancelFunc // non-nil while a turn is running
	steerBuf []queued           // steers accepted during the running turn
	dead     bool               // queue admission closed; no more turns will run

	// wake carries at most one pending "queue is non-empty" signal. Sends are
	// non-blocking: a dropped send means a signal is already buffered, so the
	// worker is guaranteed at least one more pass over the queue.
	wake chan struct{}
	wg   sync.WaitGroup // one count per queued-but-unfinished turn

	// started gates the worker's first pass. NewEngine starts the goroutine,
	// but worker() blocks on this channel until Start() closes it, so the
	// constructor's caller can finish its own boot-time work — BuildEngine's
	// lease acquisition and RepairOrphans — before the worker runs the
	// pre-fill, startupResume, or any turn. Idempotent via startOnce.
	started   chan struct{}
	startOnce sync.Once
	// stopped is closed by Close() so a worker still parked on the gate — a
	// never-started engine, e.g. one BuildEngine discarded after a lease
	// failure — exits instead of leaking its goroutine.
	stopped chan struct{}
}

// queued is one entry in the turn queue: the text, and the inbox frame ids it
// discharges when it enters a turn. ids is a slice rather than a single id
// because orphaned steers share one requeued turn, and every id in that
// batch must be retired when the turn runs.
type queued struct {
	ids  []string
	text string
	// attachments ride with the text of the SAME message. Images first when
	// the turn is built (see llm.UserContent) — the common shape is a
	// screenshot followed by a question about it.
	attachments []llm.UserImage
	// command marks an entry that arrived as a PROMPT frame, the only kind the
	// daemon classifies as a slash command. A steer that fell back to a prompt
	// while idle, and the requeued steer batch, are never commands: the daemon
	// does not interpret steer text, so neither may the engine.
	command bool
	// steers is set only for a requeued batch; keep its message boundaries.
	steers  []queued
	compact *compactFrame
	// tools marks an operator's tool edit: it applies the current selection
	// without starting a turn.
	tools bool
}

// idSlice wraps a frame id for a queued entry. An empty id means "no inbox row
// behind this message" — a standalone agent, or a test — and must produce no
// ids at all rather than one empty string, so consume has nothing to report.
func idSlice(id string) []string {
	if id == "" {
		return nil
	}
	return []string{id}
}

// toolSetWithConvID wraps an agentloop.ToolSet to inject the conversation ID
// into the context before every tool execution. Tools that need per-conversation
// persistence (the task_* tools) read it via tools.ConversationIDFromContext.
type toolSetWithConvID struct {
	agentloop.ToolSet
	convID string
}

func (t toolSetWithConvID) Execute(ctx context.Context, name string, input json.RawMessage) (toolmeta.Result, error) {
	ctx = context.WithValue(ctx, tools.ConversationIDKey{}, t.convID)
	return t.ToolSet.Execute(ctx, name, input)
}

func (t toolSetWithConvID) PrepareToolNotice(ctx context.Context, text string) (string, func(bool)) {
	if source, ok := t.ToolSet.(toolmeta.NoticePreparer); ok {
		return source.PrepareToolNotice(ctx, text)
	}
	return text, nil
}

// ResolveCall forwards the loop's optional call resolution; embedding the
// interface alone would hide it.
func (t toolSetWithConvID) ResolveCall(name string, input json.RawMessage) (string, json.RawMessage, error) {
	if resolver, ok := t.ToolSet.(agentloop.CallResolver); ok {
		return resolver.ResolveCall(name, input)
	}
	return name, input, nil
}

// NewEngine creates the engine's conversation and starts its turn worker
// goroutine. The worker blocks on the start gate until Start() closes it —
// every constructor path that relies on the worker running (BuildEngine,
// BuildRuntime via it, and each test harness) must call Start() once its own
// boot-time work is done.
func NewEngine(cfg EngineConfig, fe *Frontend) (*Engine, error) {
	if cfg.Client == nil {
		return nil, errors.New("agent: EngineConfig.Client is required")
	}
	if cfg.Tools == nil {
		return nil, errors.New("agent: EngineConfig.Tools is required")
	}
	if fe == nil {
		return nil, errors.New("agent: a Frontend is required")
	}
	baseCtx := cfg.BaseCtx
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	conv, err := cfg.Client.Conversation(baseCtx, cfg.ConvOpts...)
	if err != nil {
		return nil, fmt.Errorf("agent: create conversation: %w", err)
	}

	// Wrap the tool set so every tool execution receives the conversation ID
	// in its context — tools that need per-conversation persistence (the task_* tools)
	// read it from there.
	tools := toolSetWithConvID{ToolSet: cfg.Tools, convID: conv.ID}

	e := &Engine{
		conv:                conv,
		client:              cfg.Client,
		tools:               tools,
		fe:                  fe,
		em:                  NewEmitter(fe, cfg.Provider, pricerFor(cfg.Client, cfg.Kind)),
		baseCtx:             baseCtx,
		autoResume:          cfg.AutoResume,
		prefill:             cfg.Prefill,
		prefillTools:        cfg.PrefillTools,
		onFatal:             cfg.OnFatal,
		onConsumed:          cfg.OnConsumed,
		onTurnEnded:         cfg.OnTurnEnded,
		maxCost:             cfg.MaxCost,
		currentMaxCost:      cfg.CurrentMaxCost,
		halted:              cfg.Halted,
		refreshSystemPrompt: cfg.RefreshSystemPrompt,
		commitCompaction:    cfg.CommitCompaction,
		applyToolEdit:       cfg.ApplyToolEdit,
		kind:                cfg.Kind,
		contextWindow:       cfg.ContextWindow,
		state: StateData{
			SessionID:   conv.ID,
			SessionName: cfg.Name,
			ModelID:     cfg.ModelID,
			Provider:    cfg.Provider,
		},
		wake:    make(chan struct{}, 1),
		started: make(chan struct{}),
		stopped: make(chan struct{}),
	}
	if cfg.NativeSink != nil {
		e.em.SetNativeSink(cfg.NativeSink)
	}
	// The compaction observer: llm reports every compaction boundary on the
	// conversation, and the engine turns each into a pi frame pair (which
	// pkg/child's state machine renders as the `compacting` status) plus the
	// durable native boundary. Registered here, where both conv and em exist.
	conv.OnCompaction(e.onCompaction)
	if cfg.RefreshSystemPrompt != nil {
		conv.SetSystemRefresh(cfg.RefreshSystemPrompt)
	}
	// fe's Handler is wired here rather than by the caller: Engine and
	// Frontend are the same package, but BuildEngine (cmd/rafikid's entry
	// point, per the import-direction constraint) constructs fe before the
	// Engine exists and cannot reach Frontend's unexported handler field
	// itself.
	fe.handler = e
	go e.worker()
	// Warm the model catalog off the hot path. Pricing a turn resolves the
	// served model through the catalog, and a cold catalog resolves it with a
	// SYNCHRONOUS OpenRouter fetch — that would land inside the first
	// AssistantTurn's emit, delaying the frame. Best-effort: a failed fetch is
	// logged by the catalog and simply leaves that turn's cost at 0.
	//
	// It runs on its own goroutine, which nothing else covers, and its body is
	// an HTTP GET plus a JSON decode of a third party's response — so it gets
	// its own recover. Swallowing the panic with a log is correct HERE and
	// nowhere else in this file: warming is already best-effort by
	// construction (a failure costs a turn's cost figure, nothing more), so
	// there is no child-ending decision to make.
	if cat := catalogOf(cfg.Client); cat != nil {
		go func() {
			defer func() {
				if v := recover(); v != nil {
					slog.Error("agent: model catalog warm panicked; pricing falls back to zero-cost",
						"panic", v, "stack", string(debug.Stack()))
				}
			}()
			cat.Warm()
		}()
	}
	slog.Info("agent: engine started", "conversation", conv.ID,
		"provider", upstreamLabel(cfg.Provider), "model", fullModel(cfg.Provider, cfg.ModelID))
	return e, nil
}

// catalogOf returns c's model catalog, or nil when there is no client. Split
// from pricerFor so the caller can both warm the catalog and price through it
// without reaching into the client twice.
func catalogOf(c *llm.Client) *routing.ModelCatalog {
	if c == nil {
		return nil
	}
	return c.Catalog()
}

// catalogModelID maps a provider-local model id to the id the OpenRouter
// catalog indexes. Responses-kind providers serve OpenAI models under bare
// ids; everything else is already catalog-shaped.
//
// It delegates to providers.CatalogModelID, the one implementation: pkg/llm's
// cost rollups price the same ids, and two copies of this rule would drift.
func catalogModelID(kind providers.Kind, modelID string) string {
	return providers.CatalogModelID(kind, modelID)
}

// isResponsesKind reports whether kind is one of the OpenAI Responses kinds:
// the pair whose provider-local ids are bare OpenAI model names.
func isResponsesKind(kind providers.Kind) bool {
	return kind == providers.KindOpenAIResponses || kind == providers.KindOpenAIResponsesChatGPT
}

// compactionContextWindow returns the context window compaction is measured
// against: the override when the serving provider reported one, else the
// catalog's figure for the child's model when it knows it, else 0.
//
// 0 is deliberate and is NOT prefillFallbackContext. The policy reads a
// non-positive window as "unknown", which never triggers proactive compaction —
// a guessed window would summarise a healthy conversation, and an overflow the
// model genuinely cannot hold is handled reactively by the overflow net. modelID
// must be the provider-local id (EngineConfig.ModelID), the same value
// prefillContextWindow needs: the catalog indexes OpenRouter-native ids, so the
// id goes through catalogModelID (which is what lets a Responses-kind provider's
// bare "gpt-…" find its "openai/gpt-…" entry).
func compactionContextWindow(client *llm.Client, kind providers.Kind, modelID string, override int) int {
	if override > 0 {
		return override
	}
	if cat := catalogOf(client); cat != nil {
		if ctxLen, _, ok := cat.ContextWindow(catalogModelID(kind, modelID)); ok {
			return ctxLen
		}
	}
	return 0
}

// defaultOutputCap is the per-call output cap when neither the operator nor the
// catalog names one.
const defaultOutputCap = 16384

// outputCaps returns the per-call output cap (max_tokens) and the ceiling a
// raised cap may reach after a truncated turn, both from the catalog's maximum
// completion for the child's model. A model the catalog does not know returns
// 0, 0: the conversation keeps its own default and a raise is unclamped.
//
// The cap is at most half the context window, so a long conversation still
// leaves room for its prompt on a small-window model; it never drops below
// defaultOutputCap unless the model's own maximum is lower. window is the
// serving provider's context window when it reported one (EngineConfig's
// ContextWindow), else the catalog's.
func outputCaps(client *llm.Client, kind providers.Kind, modelID string, window int) (maxTokens, ceiling int) {
	cat := catalogOf(client)
	if cat == nil {
		return 0, 0
	}
	ctxLen, maxCompletion, ok := cat.ContextWindow(catalogModelID(kind, modelID))
	if !ok || maxCompletion <= 0 {
		return 0, 0
	}
	if window <= 0 {
		window = ctxLen
	}
	limit := maxCompletion
	if window > 0 && limit > window/2 {
		limit = window / 2
	}
	if floor := min(defaultOutputCap, maxCompletion); limit < floor {
		limit = floor
	}
	return limit, limit
}

// pricerFor derives the turn pricer from the client's model catalog, mapping
// the provider-local model id through catalogModelID first.
//
// llm.NewClient always defaults a catalog in when the caller supplies none, so
// this is non-nil in practice; it stays nil-tolerant because tests construct
// Engines with hand-built Configs.
//
// An unpriced Responses-kind model is warned about once per model per engine: a
// ChatGPT-only model may be absent from the catalog entirely, and a turn priced
// at 0 with no word said looks like a free model rather than a lookup that
// missed. Other kinds stay silent: their ids were catalog-shaped all along, so
// a miss there is the pre-existing cold-catalog case, not news.
func pricerFor(c *llm.Client, kind providers.Kind) Pricer {
	cat := catalogOf(c)
	if cat == nil {
		return nil
	}
	var warned sync.Map
	return func(model string) (routing.ModelPricing, bool) {
		id := catalogModelID(kind, model)
		price, ok := cat.Pricing(id)
		if ok {
			return price, true
		}
		if isResponsesKind(kind) {
			if _, seen := warned.LoadOrStore(model, struct{}{}); !seen {
				slog.Warn("agent: no list price for model; turn cost recorded as 0",
					"model", model, "catalog_id", id)
			}
		}
		return price, false
	}
}

// HandlePrompt queues text as a turn with no inbox id behind it.
func (e *Engine) HandlePrompt(text string) { e.HandlePromptID("", text) }

// HandleSteer buffers text for mid-turn injection with no inbox id behind it.
func (e *Engine) HandleSteer(text string) { e.HandleSteerID("", text) }

// HandlePromptID queues text as a turn and returns immediately — the Handler
// contract. Queued turns run in order, one at a time.
func (e *Engine) HandlePromptID(id, text string) {
	e.enqueue(queued{ids: idSlice(id), text: text, command: true})
}

// HandlePromptWithAttachments queues a prompt carrying non-text payloads.
//
// Separate from HandlePromptID rather than replacing it: the text path is by
// far the common one, it has several callers that will never have an
// attachment, and widening every one of them to pass nil buys nothing.
func (e *Engine) HandlePromptWithAttachments(id, text string, images []llm.UserImage) {
	e.enqueue(queued{ids: idSlice(id), text: text, attachments: images, command: true})
}

func (e *Engine) handleCompact(frame compactFrame) {
	e.enqueue(queued{compact: &frame})
}

// enqueue queues q and wakes the worker. It is the only
// writer to pending, shared by the inbound prompt path and runTurn's
// orphaned-steer requeue.
//
// An entry arriving after fatal() is dropped rather than queued. The
// alternative is worse than it looks: wg.Add on a dead worker is a count
// nothing will ever Done, so the next Wait() (the owner's shutdown path)
// would block forever. The Add is inside the lock for exactly that reason —
// it has to be atomic with the dead check. A dropped entry is deliberately
// NOT acked: it never entered a turn, and leaving its rows unconfirmed is what
// lets a restart deliver them to the replacement child.
func (e *Engine) enqueue(q queued) {
	e.mu.Lock()
	if e.dead {
		e.mu.Unlock()
		slog.Warn("agent: prompt dropped; the turn worker is no longer running",
			"conversation", e.conv.ID)
		return
	}
	switch {
	case q.tools:
		// At most one pending edit: a later frame re-reads the selection when
		// it runs, so one queued entry already covers every edit stored before
		// it. It runs after pending compactions and before prompts.
		for _, p := range e.pending {
			if p.tools {
				e.mu.Unlock()
				return
			}
		}
		i := 0
		for i < len(e.pending) && e.pending[i].compact != nil {
			i++
		}
		e.wg.Add(1)
		e.pending = slices.Insert(e.pending, i, q)
	case q.compact == nil:
		e.wg.Add(1)
		e.pending = append(e.pending, q)
	default:
		i := 0
		for i < len(e.pending) && e.pending[i].compact != nil {
			i++
		}
		e.wg.Add(1)
		e.pending = slices.Insert(e.pending, i, q)
	}
	e.mu.Unlock()
	select {
	case e.wake <- struct{}{}:
	default: // a wakeup is already pending; the worker will see this entry
	}
}

// HandleSteerID buffers text for mid-turn injection when a turn is running,
// and otherwise treats it as a plain prompt.
func (e *Engine) HandleSteerID(id, text string) {
	e.HandleSteerWithAttachments(id, text, nil)
}

// HandleSteerWithAttachments is HandleSteerID for a steer carrying images. A
// steer that arrives between turns becomes a prompt, attachments included.
func (e *Engine) HandleSteerWithAttachments(id, text string, images []llm.UserImage) {
	e.mu.Lock()
	if e.cancel != nil {
		e.steerBuf = append(e.steerBuf, queued{ids: idSlice(id), text: text, attachments: images})
		e.mu.Unlock()
		return
	}
	e.mu.Unlock()
	e.enqueue(queued{ids: idSlice(id), text: text, attachments: images})
}

// consume reports that ids have entered a turn and their inbox rows may be
// retired.
//
// Synchronous on purpose: it is one UPDATE, and running it on a goroutine
// would let a turn start before its message is confirmed, reopening the window
// this whole mechanism exists to close.
func (e *Engine) consume(ids []string) {
	if e.onConsumed == nil || len(ids) == 0 {
		return
	}
	e.onConsumed(ids)
}

// HandleAbort cancels the running turn's context, if any. An abort arriving
// with nothing in flight (queued-but-unstarted prompts, or the narrow window
// in runTurn before cancel is published) is logged rather than silently
// dropped — in-band abort is this project's entire reason for existing, so a
// no-op abort must still leave a trace.
func (e *Engine) HandleAbort() {
	e.mu.Lock()
	cancel := e.cancel
	e.mu.Unlock()
	if cancel == nil {
		slog.Info("agent: abort requested with no turn running", "conversation", e.conv.ID)
		return
	}
	slog.Info("agent: turn abort requested", "conversation", e.conv.ID)
	cancel()
}

// State reports the identity the daemon sniffs out of the get_state response.
func (e *Engine) State() StateData { return e.state }

// Wait blocks until every queued turn has finished. Intended for tests and
// shutdown; it does not stop new work from being queued. A never-started
// engine with queued work would block here forever — a constructor path that
// queues before calling Start() is a bug the test suite pins (see Start).
func (e *Engine) Wait() { e.wg.Wait() }

// Start releases the engine's worker goroutine. NewEngine starts the worker
// but gates it: the pre-fill, startupResume, and every turn wait until the
// constructor's caller has finished its own boot-time work — for BuildEngine
// that is lease acquisition plus boot-time RepairOrphans, both of which must
// strictly precede the pre-fill's own writes (a pre-fill racing boot repair
// writes r1/r2 into exactly the history the repair scans, and runs unfenced,
// before the write lease exists).
//
// Every constructor path that relies on the worker running must call Start()
// once its boot work is done; NewEngine deliberately does not. Idempotent via
// sync.Once, so a wrapper may call it without knowing whether an inner
// builder already did.
func (e *Engine) Start() {
	e.startOnce.Do(func() { close(e.started) })
}

// Close stops the engine's worker goroutine. Call it only after Wait() has
// returned and after nothing can call HandlePrompt/HandleSteer/HandleAbort
// again — in cmd/rafikid's shutdown path that means: stop reading frames
// (Frontend.Run has already returned), then Wait(), then Close(). Sending on
// wake after Close (i.e. a HandlePrompt racing a Close) would panic on a
// closed channel; the ordering above is what rules that race out.
//
// Close also opens the start gate's abort side (stopped), so a worker still
// parked on it — a never-started engine, e.g. one BuildEngine discarded after
// a lease failure — exits instead of leaking. On a started engine nothing
// selects on stopped anymore, so this is inert there.
func (e *Engine) Close() {
	close(e.stopped)
	close(e.wake)
}

// worker drains the prompt queue serially for the engine's lifetime, and
// stops for good the first time a turn panics.
//
// Startup order: the START GATE first — nothing below runs until Start()
// closes e.started, which is what keeps the pre-fill, startupResume, and every
// turn from racing the constructor caller's boot-time work (BuildEngine's
// lease acquisition and RepairOrphans). Then the pre-fill classification runs
// BEFORE any resume, on a history loaded whenever the spawn configured a
// pre-fill or auto-recovery is enabled. A pre-fill-shaped tail (either shape)
// is never handed to agentloop.Resume — the 3-row shape's tail is user
// tool_results, the text shape's a user text row; Resume would Continue and
// call the model with the files and no task in both cases. startupResume
// therefore only runs on a non-empty, non-prefill-shaped history — an empty
// one has nothing to resume and skips it (see the prefillNone case below).
func (e *Engine) worker() {
	// The start gate. stopped is the abort side: Close() on a never-started
	// engine must end this goroutine, not park it forever.
	select {
	case <-e.started:
	case <-e.stopped:
		return
	}
	resume := e.autoResume
	if len(e.prefill) > 0 || e.autoResume {
		history, err := e.conv.History(e.baseCtx)
		if err != nil {
			slog.Error("agent: load history before startup failed; ending this child",
				"conversation", e.conv.ID, "error", err)
			e.fe.Emit(map[string]any{"type": "agent_error", "error": err.Error()})
			e.fatal(err)
			return
		}
		// A tool edit ends in a user row with no answer; it is context for the
		// next prompt, not a turn a restart may re-issue.
		trimmed := stripToolNotices(history)
		st := classifyPrefill(trimmed, len(e.prefill) > 0)
		switch st {
		case prefillEmpty, prefillHasR0, prefillHasR1:
			if err := e.runPrefill(e.baseCtx, trimmed, st); err != nil {
				slog.Error("agent: prefill failed; ending this child",
					"conversation", e.conv.ID, "error", err)
				e.fe.Emit(map[string]any{"type": "agent_error", "error": err.Error()})
				e.fatal(err)
				return
			}
			resume = false
		case prefillComplete, prefillTextComplete:
			// Skip startupResume whether or not the pre-fill field survived
			// the restart: a pre-fill-shaped tail must never Continue — the
			// 3-row shape's tail is user tool_results, the text shape's a
			// user text row; Resume would call the model with the files and
			// no task either way.
			resume = false
		case prefillNone:
			// No pre-fill shape in sight. An EMPTY history, though, has nothing
			// to resume: agentloop.Resume errors on it by design
			// (EngineConfig.AutoResume's doc names "empty history" as a
			// resume-impossible case), and fataling there killed the
			// crash-recovered child before the recovery replay could deliver
			// its queued rows. Non-empty, non-prefill histories keep
			// startupResume.
			if len(trimmed) == 0 {
				if len(history) > 0 {
					slog.Info("agent: skipping startup resume; only tool notices persisted",
						"conversation", e.conv.ID)
				} else {
					slog.Info("agent: skipping startup resume; no persisted messages",
						"conversation", e.conv.ID)
				}
				resume = false
			} else if endsAtBoundary(trimmed) {
				// A /clear, or a /compact that kept no tail, leaves the working
				// set ending on its boundary row with nothing for the model to
				// answer; resuming would bill a turn nobody asked for.
				slog.Info("agent: skipping startup resume; working set ends at a boundary",
					"conversation", e.conv.ID)
				resume = false
			} else if len(trimmed) < len(history) && agentloop.Complete(trimmed) {
				// The edit landed after a finished turn, so the remaining
				// history is complete: there is nothing to continue, and
				// answering the notice would bill a turn nobody asked for.
				slog.Info("agent: skipping startup resume; the turn completed before a tool edit",
					"conversation", e.conv.ID)
				resume = false
			}
		}
	}
	if resume {
		e.startupResume()
	}
	for {
		q, ok := e.nextQueued()
		if !ok {
			return
		}
		// An unapplied tool edit is retried before every prompt until it
		// applies, ahead of the ack: a crash during the retry's connect leaves
		// the prompt pending for redelivery instead of already acknowledged.
		// Its own recover ends the child through e.fatal, as a turn panic
		// does.
		if !q.tools && q.compact == nil && e.toolRetry {
			if !e.runToolRetryGuarded() {
				// fatal() has ended the child; release this entry's count so
				// Wait() returns.
				e.wg.Done()
				return
			}
		}
		// Ack HERE, not after the turn: a turn can run for minutes and
		// replaying a prompt the model already worked on duplicates the
		// work.
		//
		// Two residual exposures, both accepted, and neither of them
		// microseconds — do not repeat that claim:
		//
		// 1. A crash between this ack and agentloop.Run's AppendUser loses
		//    the prompt. The gap is NOT small. runTurn does two slow things
		//    first: e.em.UserMessage, a stdout write that Frontend.Emit
		//    holds a mutex across and which blocks indefinitely on a reader
		//    that has stopped consuming (see fatal()'s own comment on
		//    exactly that hazard); and e.events(), whose
		//    priorConversationCost is a DATABASE rollup with a 3-second
		//    timeout. Call it seconds. Still far better than the
		//    turn-length window acking-on-write leaves open, which is what
		//    this ack point buys.
		//
		// 2. agentloop.Run RETRACTS the user row it wrote when the first
		//    send fails llm.IsPromptTooLarge, so an oversized prompt ends
		//    up acked in the inbox AND erased from the conversation,
		//    leaving only an agent_error frame as its record. This is the
		//    one deterministic — not crash-window — path where an acked
		//    message keeps no durable copy of its content, and it is
		//    DELIBERATE. Do not "fix" it by treating IsPromptTooLarge as
		//    "never entered a turn": an oversized prompt is
		//    deterministically oversized, so leaving it unacked makes it a
		//    poison pill that redelivers on every restart, forever. One
		//    loud failure beats an infinite loop.
		e.consume(q.ids)

		if !e.runTurnGuarded(q) {
			return // fatal() has already been called; this child is ending
		}
	}
}

// nextQueued parks ordinary work (including slash commands and requeued
// steers) until the daemon's priority compact command succeeds. Park even
// with an empty queue: a missing frame must not leave a live idle child stuck.
func (e *Engine) nextQueued() (queued, bool) {
	var deadline <-chan struct{}
	if !e.compactDeadline.IsZero() {
		ctx, cancel := context.WithDeadline(e.baseCtx, e.compactDeadline)
		defer cancel()
		deadline = ctx.Done()
	}
	for {
		select {
		case <-e.stopped:
			return queued{}, false
		case <-deadline:
			if e.baseCtx.Err() != nil {
				// Kill/Terminate cancels the runner context before it waits
				// for us. Leave every unstarted inbox entry unacknowledged.
				e.discardPending()
			} else {
				e.fatal(errors.New("compact: timed out awaiting a committed hand-over"))
			}
			return queued{}, false
		default:
		}
		e.mu.Lock()
		if len(e.pending) != 0 && (deadline == nil || e.pending[0].compact != nil) {
			q := e.pending[0]
			e.pending = e.pending[1:]
			e.mu.Unlock()
			return q, true
		}
		e.mu.Unlock()
		select {
		case <-e.wake:
		case <-e.stopped:
			return queued{}, false
		case <-deadline:
			// Recheck at the top before taking any work.
		}
	}
}

// startupResume calls agentloop.Resume on the conversation once, before any
// inbound prompt arrives. Called by worker when the history is resumable
// (prefillNone) and EngineConfig.AutoResume is set.
//
// agentloop.Resume handles every recoverable state: a clean end_turn returns
// immediately; a dangling tool_use fabricates synthetic is_error results and
// Continues; a truncated max_tokens Continues.
//
// A FAILED resume survives, exactly as a failed runTurn does — the error is
// published, the turn ends, the child goes idle. It used to fatal, and the
// asymmetry with runTurn orphaned whole fleets: restart the daemon while the
// provider is down and every recovered child failed its re-issued turn after
// continueWithRetry's ladder, exited, and persisted status=exited — which
// every later boot reads as terminal, so the children stayed dead even after
// the provider recovered. Surviving keeps the child alive (inspectable,
// re-resumable) and leaves the cycle dangling for the NEXT restart's
// auto-resume to re-submit. Only the structural case still fatals: the resume
// cap exceeded marks the conversation failed durably, so re-attempting it on
// every boot is noise, not recovery.
func (e *Engine) startupResume() {
	// Abortable like a turn: the cancel is published before anything can block,
	// or an abort during a resumed turn finds e.cancel nil and is dropped.
	ctx, cancel := context.WithCancel(e.baseCtx)
	e.mu.Lock()
	e.cancel = cancel
	e.mu.Unlock()

	e.em.AgentStart()
	events, sendOpts := e.events()
	result, err := agentloop.Resume(ctx, e.conv, e.tools, events, sendOpts...)
	aborted := errors.Is(ctx.Err(), context.Canceled)

	e.mu.Lock()
	e.cancel = nil
	orphanedSteers := e.steerBuf
	e.steerBuf = nil
	e.mu.Unlock()
	cancel()

	switch {
	case errors.Is(err, agentloop.ErrResumeCapExceeded):
		slog.Error("agent: startup resume exceeded its attempt cap; ending this child",
			"conversation", e.conv.ID, "error", err)
		e.fe.Emit(map[string]any{"type": "agent_error", "error": err.Error()})
		e.fatal(err)
	case err != nil && aborted:
		repaired := e.repairAfterAbort()
		slog.Info("agent: startup resume cancelled", "conversation", e.conv.ID, "error", err, "orphans_repaired", repaired)
		e.em.AgentEnd()
	case err != nil:
		slog.Error("agent: startup resume failed; the child stays live", "conversation", e.conv.ID, "error", err)
		e.em.publishError(err)
		e.fe.Emit(map[string]any{"type": "agent_error", "error": err.Error()})
		e.turnEnded(TurnOutcome{Err: err})
		e.em.AgentEnd()
	case result.LimitReached:
		slog.Info("agent: startup resume wrapped up by guardrail",
			"conversation", e.conv.ID, "reason", result.LimitReason)
		e.turnEnded(TurnOutcome{LimitReason: result.LimitReason})
		e.em.AgentEnd()
	default:
		slog.Info("agent: startup resume completed",
			"conversation", e.conv.ID)
		e.turnEnded(TurnOutcome{Clean: true})
		e.em.AgentEnd()
	}
	e.requeueSteers(orphanedSteers)
}

// runToolRetryGuarded runs the retry of an unapplied tool edit, ahead of the
// prompt it precedes and before that prompt is acknowledged, so a crash during
// the retry leaves the prompt pending for redelivery. The flag is cleared for
// the attempt and re-armed by a failure, which is what keeps the retry to one
// per prompt. A panic on the retry path ends the child through e.fatal, exactly
// as a turn panic does; it reports whether the worker may continue.
func (e *Engine) runToolRetryGuarded() (ok bool) {
	defer func() {
		if v := recover(); v != nil {
			slog.Error("agent: tool edit retry panicked; ending this conversation",
				"conversation", e.conv.ID, "panic", v, "stack", string(debug.Stack()))
			e.fatal(fmt.Errorf("agent tool edit retry panicked: %v", v))
			ok = false
		}
	}()
	e.toolRetry = false
	e.runToolEditAttempt()
	return true
}

// runTurnGuarded runs one turn and reports whether the worker may continue.
//
// The recover lives here rather than in a top-level defer on the worker
// goroutine so the WaitGroup accounting stays exact: wg.Done() for THIS turn
// runs unconditionally, panic or not, and fatal() below then releases exactly
// the turns still queued. A recover on the goroutine as a whole would have to
// guess how many counts were outstanding, and guessing high trips "sync:
// negative WaitGroup counter" — a second, worse panic on the recovery path.
//
// A turn panic ends the child rather than being swallowed and retried. The
// panic can land anywhere in agentloop.Run — mid-stream inside
// MapAssistantMessage, or between a tool_use being emitted and
// its tool_result being appended — so the conversation may now carry a
// dangling tool_use that the API rejects outright on the next request. A child
// that keeps accepting prompts and fails every one of them is worse than a
// child that exits and can be resumed.
func (e *Engine) runTurnGuarded(q queued) (ok bool) {
	defer func() {
		// Unconditional, and deliberately before the recover: this turn is
		// over either way, and nothing else will ever call Done for it.
		e.wg.Done()
		if v := recover(); v != nil {
			slog.Error("agent: turn panicked; ending this conversation",
				"conversation", e.conv.ID, "panic", v, "stack", string(debug.Stack()))
			e.fatal(fmt.Errorf("agent turn panicked: %v", v))
			ok = false
		}
	}()
	if q.tools {
		e.runToolEditAttempt()
		return true
	}
	if q.compact != nil {
		e.runCompact(*q.compact)
		return true
	}
	if q.command && e.runSlash(q.text, q.attachments) {
		return true
	}
	e.runTurn(q)
	return true
}

// runCompact installs the new working set without making a model call. The
// daemon holds delivery until it reconciles the durable operation; neither a
// status frame nor a silent phase conflict is proof that the CAS committed.
func (e *Engine) runCompact(frame compactFrame) {
	if e.commitCompaction == nil {
		e.emitMaintenanceError(errors.New("compact: operation store is not configured"))
		return
	}
	if frame.OperationID == "" || frame.Message == "" {
		e.emitMaintenanceError(errors.New("compact: missing operation id or hand-over"))
		return
	}
	// Use the same deadline for retries and their writes, not a fresh allowance
	// per attempt. Recovery may send a frame without a live tool admission.
	deadline := e.compactDeadline
	if deadline.IsZero() {
		deadline = time.Now().Add(compactGateTimeout)
	}
	ctx, cancel := context.WithDeadline(e.baseCtx, deadline)
	e.mu.Lock()
	e.cancel = cancel
	e.mu.Unlock()
	e.em.CompactionStart()
	defer func() {
		cancel()
		e.mu.Lock()
		e.cancel = nil
		orphanedSteers := e.steerBuf
		e.steerBuf = nil
		e.mu.Unlock()
		e.requeueSteers(orphanedSteers)
		e.em.CompactionEnd(llm.CompactionEvent{})
	}()

	// Prepare before advancing the head: if live pins cannot be rendered,
	// keep the old root and leave the terminal gate armed for the retry.
	var prompt llm.PreparedSystemPrompt
	if e.refreshSystemPrompt != nil {
		var ok bool
		prompt, ok = e.prepareSystemPrompt(ctx, "compact")
		if !ok {
			return
		}
	}
	handover, err := e.conv.ClearWithHandover(ctx, frame.Message, func(ctx context.Context, x conv.TxExec, boundaryID string) error {
		return e.commitCompaction(ctx, x, frame.OperationID, boundaryID)
	})
	if errors.Is(err, compactops.ErrPhase) {
		return
	}
	if err != nil {
		e.emitMaintenanceError(fmt.Errorf("compact: %w", err))
		return
	}
	// A successful commit must be paired with its prepared prompt even if
	// cancellation raced the commit reply. A failed commit installs nothing.
	if e.refreshSystemPrompt != nil {
		e.conv.InstallSystemPrompt(prompt)
	}
	e.em.CompactBoundary(frame.OperationID, frame.HandoverBytes, frame.HandoverSource)
	e.em.publishUserRow(handover.ConversationID, handover.Msg.Content, store.Appended{
		ID: handover.ID, CreatedAt: handover.CreatedAt, Ordinal: handover.Ordinal, Depth: handover.Depth,
	}, nil)
	if e.baseCtx.Err() == nil {
		e.compactDeadline = time.Time{}
	}
}

// prepareSystemPrompt builds without changing the live prompt. The caller
// owns e.cancel, checks the result and decides when to install it.
func (e *Engine) prepareSystemPrompt(ctx context.Context, command string) (llm.PreparedSystemPrompt, bool) {
	rctx, cancel := context.WithTimeout(ctx, clearRefreshTimeout)
	defer cancel()
	prompt, err := e.refreshSystemPrompt(rctx)
	if err == nil {
		err = rctx.Err()
	}
	switch {
	case err == nil:
		return prompt, true
	case errors.Is(rctx.Err(), context.Canceled):
		slog.Info("agent: prompt rebuild aborted; keeping previous prompt", "conversation", e.conv.ID, "command", command)
	default:
		slog.Error("agent: could not rebuild system prompt; keeping previous prompt",
			"conversation", e.conv.ID, "command", command, "error", err)
		e.emitMaintenanceError(fmt.Errorf("%s: rebuild system prompt: %w", command, err))
	}
	return llm.PreparedSystemPrompt{}, false
}

// runSlash executes a /compact or /clear prompt against the conversation
// instead of running a turn, and reports whether it consumed the prompt.
//
// The daemon already vetted the command (slashcmd.Supports) before the prompt
// was persisted; the engine interprets the text itself so the command rides the
// ordinary durable inbox path and runs in queue order — strictly after any turn
// in flight, which holds the conversation lease and the working set. /exit
// never reaches here (the daemon kills the child), and a prompt carrying
// attachments is never a command. Neither command produces a turn, so neither
// reports turnEnded. /clear additionally rebuilds the system prompt through
// EngineConfig.RefreshSystemPrompt, like every fresh root.
func (e *Engine) runSlash(text string, images []llm.UserImage) bool {
	if len(images) > 0 {
		return false
	}
	cmd, args, ok := slashcmd.Parse(text)
	if !ok {
		return false
	}
	switch cmd {
	case slashcmd.Compact:
		// Abortable like a turn: the summary call over a near-full context can
		// take minutes. Steers arriving meanwhile buffer in steerBuf (cancel is
		// non-nil) and are requeued below, exactly as runTurn does.
		ctx, cancel := context.WithCancel(e.baseCtx)
		e.mu.Lock()
		e.cancel = cancel
		e.mu.Unlock()

		// Only the tool definitions matter for the cached prefix: compaction drops
		// the stream and batch hooks a turn's options would add.
		done, attempted, err := e.conv.CompactDetailed(ctx, args, llm.WithTools(e.tools.Definitions()))
		aborted := errors.Is(ctx.Err(), context.Canceled)

		e.mu.Lock()
		e.cancel = nil
		orphanedSteers := e.steerBuf
		e.steerBuf = nil
		e.mu.Unlock()
		cancel()

		if !attempted {
			// No compaction frames were emitted, so nothing else moves the
			// child off idle. The command's work (a policy check and a
			// history read) has already returned; emit the maintenance pair
			// now so a queued-command waiter still observes a non-idle status,
			// with any error reported between the two so it precedes idle.
			e.fe.Emit(map[string]any{"type": "maintenance_start"})
			defer e.fe.Emit(map[string]any{"type": "maintenance_end"})
		}
		switch {
		case err != nil && aborted:
			slog.Info("agent: /compact aborted", "conversation", e.conv.ID)
		case err != nil:
			// An attempted summary reported its error from onCompaction,
			// before compaction_end could publish idle.
			if !attempted {
				e.emitManualCompactError(err)
			}
		case !done:
			slog.Info("agent: /compact wrote nothing", "conversation", e.conv.ID)
		}
		e.requeueSteers(orphanedSteers)
		return true
	case slashcmd.Clear:
		// Publish activity on the worker, not at admission, so a waiter
		// observes a queued clear without it opening a turn or moving ahead of
		// in-flight work. The deferred end also balances the error paths.
		e.fe.Emit(map[string]any{"type": "maintenance_start"})
		defer e.fe.Emit(map[string]any{"type": "maintenance_end"})
		if err := e.conv.Clear(e.baseCtx); err != nil {
			slog.Error("agent: /clear failed", "conversation", e.conv.ID, "error", err)
			e.emitMaintenanceError(err)
			return true
		}
		// The prompt was frozen at spawn for prefix-cache stability; the clear
		// just started a new root, so refresh the workspace content and pins.
		// A failed refresh keeps the previous prompt and does not undo the clear.
		//
		// The rebuild reads the workspace over an executor RPC, so it is bounded
		// and abortable exactly like /compact's summary call: e.cancel is
		// installed for the duration (a steer arriving meanwhile is buffered and
		// requeued) and a timeout keeps a stuck executor from wedging the queue.
		if e.refreshSystemPrompt != nil {
			rctx, refreshCancel := context.WithCancel(e.baseCtx)
			e.mu.Lock()
			e.cancel = refreshCancel
			e.mu.Unlock()

			if prompt, ok := e.prepareSystemPrompt(rctx, "clear"); ok {
				e.conv.InstallSystemPrompt(prompt)
			}

			e.mu.Lock()
			e.cancel = nil
			orphanedSteers := e.steerBuf
			e.steerBuf = nil
			e.mu.Unlock()
			refreshCancel()

			e.requeueSteers(orphanedSteers)
		}
		e.em.ClearBoundary()
		return true
	}
	return false
}

// endsAtBoundary reports whether the working set's last row is a clear or
// compaction-summary boundary: nothing after it for the model to answer.
func endsAtBoundary(history []*conv.Node) bool {
	if len(history) == 0 {
		return false
	}
	last := history[len(history)-1]
	if conv.IsClearBoundary(last) || last.Kind == conv.KindCompactionSummary {
		return true
	}
	// An agent-written hand-over immediately after its clear root is
	// context for the next prompt, not a new turn to resume after a crash.
	if len(history) != 2 || !conv.IsClearBoundary(history[0]) || last.Msg.Role != msg.User || len(last.Msg.Content) != 1 {
		return false
	}
	text, ok := last.Msg.Content[0].(msg.Text)
	if !ok {
		return false
	}
	kind, _, ok := inject.Classify(text.Text)
	return ok && kind == inject.KindHandover
}

// turnEnded reports how the turn just finished. Nil-safe: most callers
// (a standalone `rafikid agent` process, most tests) have nobody listening.
func (e *Engine) turnEnded(o TurnOutcome) {
	if e.onTurnEnded != nil {
		e.onTurnEnded(o)
	}
}

// fatal marks the engine dead, releases every outstanding Wait() count, and
// hands the failure to the owner so the CHILD ends — not just the queue.
//
// Stopping the queue on its own would wedge the child: the Frontend keeps
// reading frames and answering get_state, so the daemon still sees a healthy
// idle child, and every prompt from that point on is accepted and never run.
// The owner's OnFatal is what turns this into an ordinary child exit.
func (e *Engine) fatal(err error) {
	if !e.discardPending() {
		return
	}
	onFatal := e.onFatal

	// Emit the parting agent_error on a BOUNDED wait, then end the child.
	//
	// The hazard: Frontend.Emit holds its mutex across the stdout write, so if
	// the reader has stopped consuming — the daemon hit a frame-too-large error,
	// or is simply gone — it blocks with no error and no timeout. A plain
	// `e.fe.Emit(...)` here therefore blocked inside the very path whose only
	// job is to END this child, and nothing would unblock it short of an
	// external Kill. Narrow in practice (64 KB of kernel buffer plus a
	// continuously-reading daemon) but exactly the wrong way round.
	//
	// Why this shape and not a plain reversal (onFatal first, emit after): the
	// frame would then usually be LOST, not merely delayed. OnFatal unblocks
	// Frontend.Run, and run()'s remaining path — Wait, Close, shutdown, and the
	// stdout close — is microseconds, so it routinely wins the race against this
	// write. Measured, not assumed: reversing alone fails
	// TestRunnerPanicInTurnWorkerEndsTheChild, which requires the daemon to
	// receive the one frame that explains why the child died.
	//
	// So: emit off this goroutine, WAIT for it (which keeps delivery
	// deterministic and the frame strictly ahead of the child's stdout close),
	// but give up after fatalEmitTimeout and end the child anyway. The
	// abandoned emit goroutine cannot outlive the child: OnFatal's teardown
	// closes stdout, and the blocked write then fails. Preferred over a write
	// deadline, which is not reachable through the io.Writer a Frontend holds.
	emitted := make(chan struct{})
	go func() {
		defer close(emitted)
		e.fe.Emit(map[string]any{"type": "agent_error", "error": err.Error()})
	}()
	select {
	case <-emitted:
	case <-time.After(fatalEmitTimeout):
		slog.Error("agent: could not emit agent_error before ending the child; "+
			"nothing is reading this child's stdout",
			"conversation", e.conv.ID, "waited", fatalEmitTimeout, "error", err)
	}

	if onFatal == nil {
		slog.Error("agent: engine is no longer running turns and has no OnFatal owner to end the child",
			"conversation", e.conv.ID, "error", err)
		return
	}
	onFatal(err)
}

// discardPending closes queue admission and retires only the unstarted work.
// It runs on the worker after its current entry has been accounted for.
func (e *Engine) discardPending() bool {
	e.mu.Lock()
	if e.dead { // fatal is once-only; the worker calls it and then returns
		e.mu.Unlock()
		return false
	}
	e.dead = true
	// The panicked turn may have died before runTurn's own cancel(), leaving
	// its context registered on baseCtx forever. Release it here.
	cancel := e.cancel
	e.cancel = nil
	// Queued-but-unstarted turns each hold a wg count that no worker will ever
	// retire, and HandlePrompt refuses to add more now that dead is set — so
	// this is the complete outstanding set, and Wait() can return.
	// Named outstanding, not queued: queued is a package type (the turn-queue
	// entry) and shadowing it here is a trap for the next edit.
	outstanding := len(e.pending)
	e.pending = nil
	e.steerBuf = nil
	e.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	for range outstanding {
		e.wg.Done()
	}
	return true
}

// runTurn drives one prompt through the agent loop, emitting the pi frames
// that bracket it. The user echo precedes agent_start: a pi child echoes the
// user message itself, and the attach TUI renders the bubble before the
// agent's activity indicator. That order is the PI FRAMES' only: the durable
// native UserMessage is published after the prompt's row is inserted (it
// carries the row's created_at), which is after the native TurnStart.
func (e *Engine) runTurn(q queued) {
	// Publish cancel BEFORE the Emit calls below: those write JSON to stdout
	// and can block on a slow reader, and an abort landing in that window
	// used to find cancel still nil and vanish silently (see HandleAbort).
	// Frame order on the wire is unchanged — user echo still precedes
	// agent_start — only the cancel publication moved earlier.
	ctx, cancel := context.WithCancel(e.baseCtx)
	e.mu.Lock()
	e.cancel = cancel
	e.mu.Unlock()

	var content []msg.Block
	if len(q.steers) != 0 {
		content = e.steerContent(q.steers)
	} else {
		e.em.UserMessage(q.text)
		content = llm.UserContent(q.text, q.attachments)
	}
	e.em.AgentStart()

	// A child that is already halted (it, or an ancestor, is over budget) must
	// not buy a turn: even the wrap-up the loop gives a guardrail stop is a
	// paid LLM call. The prompt still lands in the conversation, so whatever
	// woke the child is in its context once the budget is raised.
	var result *agentloop.Result
	var err error
	if stop, why := e.haltedNow(); stop {
		var row store.Appended
		if row, err = e.conv.AppendUser(ctx, content); err == nil {
			e.em.publishUserRow(e.conv.ID, content, row, nil)
			result = &agentloop.Result{LimitReached: true, LimitReason: why}
		}
	} else {
		events, sendOpts := e.events()
		result, err = agentloop.Run(ctx, e.conv, e.tools, events, content, sendOpts...)
	}
	// Read the abort signal BEFORE releasing the context: our own cancel() would
	// otherwise make every failure look like an abort.
	aborted := errors.Is(ctx.Err(), context.Canceled)

	e.mu.Lock()
	e.cancel = nil
	// A steer that landed after the loop's last PendingUser poll has nowhere to
	// go in this turn; requeue it as the next prompt rather than dropping it.
	orphanedSteers := e.steerBuf
	e.steerBuf = nil
	e.mu.Unlock()
	cancel()

	switch {
	case err != nil && aborted:
		repaired := e.repairAfterAbort()
		slog.Info("agent: turn cancelled", "conversation", e.conv.ID, "error", err, "orphans_repaired", repaired)
	case err != nil:
		slog.Error("agent: turn failed", "conversation", e.conv.ID, "error", err)
		// The native error event goes FIRST: publishNative is non-blocking
		// (NativeSink's contract) while the framed Emit below can block
		// indefinitely on a stopped stdout reader, and a subscriber that misses
		// the frame should still get the failure durably. turn_end follows in
		// AgentEnd with the PREVIOUS turn's stop reason — read publishError's
		// doc before deriving "the turn failed" from that field.
		e.em.publishError(err)
		e.fe.Emit(map[string]any{"type": "agent_error", "error": err.Error()})
		e.turnEnded(TurnOutcome{Err: err})
	case result.LimitReached:
		// Not a failure: the model got a forced-text wrap-up call and
		// answered (see agentloop.wrapUp) instead of being cut off
		// mid-loop. Surfaced at Info so an operator (or a future
		// coordinator watching this child) can tell a budget-limited turn
		// apart from an ordinary clean completion.
		slog.Info("agent: turn hit its guardrail and was wrapped up", "conversation", e.conv.ID, "reason", result.LimitReason)
		e.turnEnded(TurnOutcome{LimitReason: result.LimitReason})
	default:
		// EndedByTool is a clean finish too: the result is persisted and the
		// loop has already stopped, so emit the ordinary end-of-turn frames.
		e.turnEnded(TurnOutcome{Clean: true})
	}
	e.em.AgentEnd()

	e.requeueSteers(orphanedSteers)
}

// repairAfterAbort resolves the tool_use blocks a cancelled turn left without a
// tool_result and returns how many it repaired. A dangling tool_use would make
// the next request carry an orphan the API rejects outright.
//
// It runs on its own short-lived context, NOT e.baseCtx and not the turn's own
// (already cancelled) ctx — the repair itself must not be aborted by the very
// cancellation it exists to clean up after. This matters even more now that
// baseCtx can be a signal.NotifyContext: a SIGINT-triggered abort would
// otherwise cancel baseCtx and the repair together, leaving the orphan behind
// for the process's next start.
func (e *Engine) repairAfterAbort() int {
	repairCtx, repairCancel := context.WithTimeout(context.Background(), repairTimeout)
	defer repairCancel()
	repaired, err := RepairOrphans(repairCtx, e.conv)
	if err != nil {
		slog.Error("agent: orphan repair failed after abort", "conversation", e.conv.ID, "error", err)
	}
	return repaired
}

// requeueSteers keeps steers that missed the last PendingUser poll in one
// extra turn, without merging the envelopes. The batch is not a slash command.
func (e *Engine) requeueSteers(orphanedSteers []queued) {
	if len(orphanedSteers) == 0 {
		return
	}
	var ids []string
	for _, q := range orphanedSteers {
		ids = append(ids, q.ids...)
	}
	// Requeue unacked. The next turn's dequeue retires every id in the batch.
	e.enqueue(queued{ids: ids, steers: orphanedSteers})
}

// priorConversationCost fetches the list-price cost of every completed turn
// that precedes the current one, priced per model. It runs detached from the
// turn's cancellable context on a short timeout, so a client that hung up
// mid-stream (cancelling the turn) cannot also take the cost rollup down with
// it. Returns 0 when the client has no capture store (no persistent
// conversation) or the rollup fails — best-effort, exactly like the proxy's
// costFields.
func (e *Engine) priorConversationCost() float64 {
	if e.client == nil {
		return 0
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(e.baseCtx), 3*time.Second)
	defer cancel()
	return e.client.ConversationCost(ctx, e.conv.ID)
}

// events wires the agent loop's observation callbacks to the pi emitter, and
// returns the llm.SendOptions that must ride along on every conv.Continue call
// of THIS turn so the loop actually streams and parks honestly.
//
// The stream handler and OnTurn are built together, sharing one coalescing
// window, because of how agentloop.drive is structured: it builds its
// sendOpts ONCE (llm.WithTools(defs) plus whatever this method returns)
// and reuses that same slice — and therefore this same handler closure — for
// every iteration of the turn's tool-use loop (drive calls conv.Continue
// once per iteration, stopping only at end_turn). Both stream events and
// OnTurn fire on the loop's own goroutine, and the handler for iteration N is
// always fully done (conv.Continue has returned) before OnTurn(N) runs and
// before conv.Continue(N+1) can start — so it's safe for OnTurn to reset
// the closure's streamed/lastFlush state with no locking, but the reset is
// mandatory: without it, iteration N+1 would inherit iteration N's
// coalescing window and suppress its own first flush.
//
// OnTurn also has to decide, per iteration, whether anything actually
// streamed: a send that delivers no content event (a pre-delivery failure, a
// sender that ignores the stream) makes the handler never fire at all.
// Unconditionally calling StreamEnd there would emit a message_end with no
// preceding message_start — so streamed tracks whether the handler ran THIS
// iteration, and OnTurn falls back to the plain AssistantTurn triple when it
// didn't.
func (e *Engine) events() (*agentloop.Events, []llm.SendOption) {
	// Fetched once per turn: prior completed turns don't change while THIS
	// turn is in flight, so the conversation-lifetime rollup is constant across
	// the turn's iterations and only the current turn's running cost (tracked
	// in e.em.usage) moves iteration to iteration.
	priorCost := e.priorConversationCost()

	var streamed bool
	var lastFlush time.Time
	// runningTotal is the CONVERSATION-LIFETIME cost-so-far (every completed
	// prior turn plus every iteration of THIS turn), refreshed by OnTurn on
	// every LLM reply. ShouldStop reads it — agentloop calls OnTurn before
	// ShouldStop within the same iteration (see drive's ordering), so by the
	// time ShouldStop runs it always reflects the reply that was just
	// received. This is deliberately the lifetime figure: a per-agent cost
	// budget (maxCost) is meant to bound everything the agent has ever spent,
	// not reset every turn.
	//
	// turnCost is the companion TURN-LOCAL figure — everything THIS turn has
	// cost so far, deliberately excluding priorCost — and is what gets
	// published to the wire (publishAssistant) for the TUI rail to render.
	// The two must stay separate: rail.Node.CostLive is added to the child's
	// already-settled Cost (TotalCost() = Cost + CostLive), so publishing the
	// lifetime total there would double-count every prior turn on every
	// in-flight reply.
	var runningTotal float64
	var turnCost float64

	handler := func(partial *msg.Response) {
		// Emit only once content actually exists: a text or thinking block's
		// content_block_start carries no text, so without this every streamed
		// turn would open with an empty message_start, and a trim-retry that
		// fails before any real content would leave that message_start
		// orphaned. See hasContent's doc.
		if !hasContent(partial) {
			return
		}
		streamed = true
		// Coalesce: one frame per streamFlushInterval, not one per stream event.
		// Each frame carries the whole accumulated message, so emitting per
		// event makes wire volume O(response^2) — thousands of multi-KB
		// frames per turn, which saturates the per-subscriber bus buffer and
		// evicts the ring (see streamFlushInterval's doc). The handler is
		// synchronous on the send goroutine (rafiki guarantees it is never
		// called concurrently and never after Send returns), so comparing
		// against lastFlush inline needs no lock, timer, or goroutine.
		// lastFlush is zero at the start of every iteration (reset in OnTurn
		// below), so the first content-bearing event of a turn always
		// flushes immediately regardless of the interval — otherwise a short
		// turn could emit nothing before StreamEnd. The final partial is
		// never lost to this gate: StreamEnd (from OnTurn) always emits the
		// fully accumulated message regardless of when the last flush here
		// landed, so there is no need (and no correctness reason) to force a
		// flush at end-of-stream from inside this handler.
		now := time.Now()
		if !lastFlush.IsZero() && now.Sub(lastFlush) < streamFlushInterval {
			return
		}
		lastFlush = now
		m := e.em.mapMessage(partial)
		e.em.StreamStart(m)
		e.em.StreamDelta(m)
		// The native plane's copy of the same flush: the frames above reach
		// only an attached child stream, and a cockpit subscriber sees nothing
		// of a turn until it commits without these deltas.
		e.em.publishStreamDelta(partial)
	}

	ev := &agentloop.Events{
		ExclusiveTools: map[string]bool{"compact": true},
		OnTurn: func(iteration int, resp *msg.Response, dur time.Duration, err error) {
			// The fundi-side equivalent of the proxy's per-turn "llm turn"
			// log line (pkg/server/proxy.go) — without it, a fundi child's
			// turns are invisible in the daemon's own logs even though they
			// are captured identically to a proxied turn in the DB. Fields
			// are fundi-flavored (child name, loop iteration) rather than an
			// exact mirror, since a fundi turn is one iteration of a
			// multi-call tool-use loop, not a single proxied request.
			if err != nil {
				slog.Warn("agent: turn", "conversation", e.conv.ID, "name", e.state.SessionName,
					"provider", upstreamLabel(e.state.Provider), "model", fullModel(e.state.Provider, e.state.ModelID), "iteration", iteration,
					"latency", dur.Round(100*time.Millisecond), "cost_total", fmt.Sprintf("%.2f", priorCost+e.em.usage.Cost.Total), "error", err)
			} else {
				// cost_total is the conversation-lifetime spend: every completed
				// prior turn (priorCost, rolled up over the capture store) plus this
				// turn's running cost (prior iterations already folded into
				// e.em.usage, this iteration added here). It mirrors the proxy's
				// "llm turn" cost_total so the two log lines agree, and it does NOT
				// reset at a turn boundary the way a per-turn running total would.
				iterCost := costOf(e.em.pricer, resp.Model, resp.Usage)
				conversationTotal := priorCost + e.em.usage.Cost.Total + iterCost.Total
				runningTotal = conversationTotal
				// turnCost excludes priorCost deliberately — see its declaration
				// above. e.em.usage.Cost.Total already holds every PRIOR iteration
				// of this same turn (folded in by addUsage inside
				// StreamEnd/AssistantTurn, which run before publishAssistant in OnAssistantRow);
				// iterCost.Total is this iteration's own contribution.
				turnCost = e.em.usage.Cost.Total + iterCost.Total
				cachePct := cacheHitPct(resp.Usage)
				slog.Info("agent: turn", "conversation", e.conv.ID, "name", e.state.SessionName,
					"provider", upstreamLabel(e.state.Provider), "model", fullModel(e.state.Provider, e.state.ModelID), "iteration", iteration,
					"upstream_provider", e.client.ProviderSlug(llm.ProviderOf(resp)),
					"input_tokens", msg.Val(resp.Usage.Input), "output_tokens", msg.Val(resp.Usage.Output),
					"cache_read_tokens", msg.Val(resp.Usage.CacheRead), "cache_creation_tokens", msg.Val(resp.Usage.CacheWrite),
					"cache_pct", cachePct,
					"stop_reason", resp.StopReasonWire(), "latency", dur.Round(100*time.Millisecond),
					"cost_total", fmt.Sprintf("%.2f", conversationTotal))
			}
			// Reset for the next iteration regardless of outcome, BEFORE any
			// early return below, so a failed or non-streamed iteration never
			// leaks state into the next conv.Continue call. lastFlush resets
			// alongside streamed for the same reason: agentloop runs
			// Continue once per tool-calling iteration, reusing this same
			// closure (see this method's doc), so each iteration must start
			// its own coalescing window rather than inheriting the previous
			// iteration's lastFlush and suppressing its own first flush.
			wasStreamed := streamed
			streamed, lastFlush = false, time.Time{}
			if err != nil {
				return // a failed call has no assistant message to render
			}
			// The pi frames here; the ONE durable native publication for both
			// paths is OnAssistantRow, below, once the assistant row is
			// committed. The early return above is why a failed call
			// publishes nothing: there is no assistant message.
			if wasStreamed {
				// The tail of the reply arrived inside the last flush window, so
				// it would never reach a native viewer before the committed
				// message replaced the block: publish the remainder first, or a
				// slow-turn transcript loses its last fragment.
				e.em.publishStreamDelta(resp)
				e.em.StreamEnd(e.em.mapMessage(resp))
			} else {
				e.em.AssistantTurn(resp)
			}
		},
		// The durable assistant event waits for the committed row: its ts is
		// the row's created_at. It runs on the turn goroutine right after
		// OnTurn, so turnCost is the figure OnTurn just computed.
		OnAssistantRow: func(resp *msg.Response, row store.Appended) {
			e.em.publishAssistant(resp, turnCost, row)
		},
		OnUserRow: func(content []msg.Block, row store.Appended, toolTimes map[string]conv.ToolTime) {
			e.em.publishUserRow(e.conv.ID, content, row, toolTimes)
		},
		// OnToolStart/OnToolEnd are the only callbacks here that do NOT run on
		// the turn goroutine: agentloop invokes them from inside its per-tool
		// errgroup goroutine (one g.Go per tool_use block), which nothing
		// recovers — runTurnGuarded's recover cannot see them. Each therefore
		// gets its own. Recovering INSIDE the closure also keeps agentloop's
		// own emitMu discipline intact: the callback returns normally, so the
		// Unlock on the far side of it still runs.
		//
		// An emit panic does not invalidate the tool result. Arm the compact
		// gate before emitting so it survives even that failure.
		OnToolStart: func(id, name string, input json.RawMessage) {
			defer recoverEmit("OnToolStart", name)
			e.em.ToolStart(id, name, input)
		},
		OnToolEnd: func(id, name string, result toolmeta.Result, err error) {
			defer recoverEmit("OnToolEnd", name)
			if name == "compact" && err == nil && result.EndTurn {
				// Arm before the idle frame, even if persisting the tool
				// result subsequently fails: admission already committed.
				e.compactDeadline = time.Now().Add(compactGateTimeout)
			}
			e.em.ToolEnd(id, name, result, err != nil)
		},
		PendingUser: e.drainSteers,
		ShouldStop: func() (bool, string) {
			return stopReason(e.halted, runningTotal, e.effectiveMaxCost())
		},
	}
	// The batch-wait bracket: a :batch FIRST call is handed to the daemon's
	// Batcher, whose Park blocks for the batch's whole lifetime (minutes to
	// hours). llm calls the fn synchronously around Park — true just before,
	// false when it returns, on every path including errors and ctx
	// cancellation — so the child's status can show the parked state. It rides
	// on EVERY send rather than only batch ones: pkg/llm fires it only on the
	// park path, so a live send never calls it. Same recoverEmit guard as the
	// tool callbacks: a panicking emitter must not kill the turn, and
	// recovering inside the closure keeps the send's own Unlock discipline
	// intact.
	batchWait := func(waiting bool) {
		defer recoverEmit("OnBatchWait", "")
		if waiting {
			e.em.BatchWaitStart()
		} else {
			e.em.BatchWaitEnd()
		}
	}
	return ev, []llm.SendOption{llm.WithStreamHandler(handler), llm.WithBatchWait(batchWait)}
}

// effectiveMaxCost returns the live cap when an accessor was configured,
// falling back to the value captured at construction otherwise. The only
// difference between a bare EngineConfig.MaxCost and a wired
// EngineConfig.CurrentMaxCost is whether a change made after construction is
// ever observed.
func (e *Engine) effectiveMaxCost() float64 {
	if e.currentMaxCost != nil {
		return e.currentMaxCost()
	}
	return e.maxCost
}

// haltedNow reports whether the child may not start a turn at all. Only the
// halt predicate is consulted: the lifetime-cost guardrail needs a turn's own
// running total, which is zero before the first reply.
func (e *Engine) haltedNow() (bool, string) {
	if e.halted == nil {
		return false, ""
	}
	return e.halted()
}

// stopReason is ShouldStop's decision: the halt check first, then the cost
// guardrail.
func stopReason(halted func() (bool, string), runningTotal, maxCost float64) (bool, string) {
	if halted != nil {
		if stop, why := halted(); stop {
			return true, why
		}
	}
	return costGuardrail(runningTotal, maxCost)
}

// costGuardrail decides whether a turn's running cost has reached its
// budget. maxCost <= 0 means unlimited (matching the daemon's grantedCost
// convention) and never stops. Extracted from events()'s ShouldStop closure
// so the threshold logic is unit-testable without needing a real pricing
// catalog wired into a test client.
func costGuardrail(runningTotal, maxCost float64) (bool, string) {
	if maxCost <= 0 {
		return false, ""
	}
	if runningTotal >= maxCost {
		return true, fmt.Sprintf(
			"agent's own cost budget ($%.2f of $%.2f) exhausted",
			runningTotal, maxCost)
	}
	return false, ""
}

// onCompaction is the conversation's compaction observer: llm calls it on the
// turn goroutine (compact runs inside Continue), so it shares recoverEmit's
// guard with the other emission callbacks — a panicking emitter must not fail
// the turn. Start and End frames stay balanced because llm fires End on every
// path out of compact, including a failed or empty summary (with zero tokens).
func (e *Engine) onCompaction(ev llm.CompactionEvent) {
	defer recoverEmit("OnCompaction", "")
	switch ev.Phase {
	case llm.CompactionStart:
		e.em.CompactionStart()
	case llm.CompactionEnd:
		// A manual attempt settles at CompactionEnd, so report its error
		// before that frame can publish idle. Automatic attempts keep the
		// log-only path: the turn that triggered them reports its own outcome.
		if ev.Trigger == "manual" && ev.Err != nil && !ev.Aborted {
			e.emitManualCompactError(ev.Err)
		} else if !ev.Succeeded {
			// A failed attempt writes nothing and is otherwise invisible: the
			// child's own llm.Client logger is ERROR-level, so the Warn pkg/llm
			// emits on a failed compaction is dropped. Surface it here at ERROR
			// so the daemon's log carries it.
			slog.Error("compaction attempt failed; history unchanged",
				"trigger", ev.Trigger)
		}
		e.em.CompactionEnd(ev)
	}
}

func (e *Engine) emitManualCompactError(err error) {
	slog.Error("agent: /compact failed", "conversation", e.conv.ID, "error", err)
	e.emitMaintenanceError(err)
}

// emitMaintenanceError publishes to the native sink before writing any
// framed output: a framed maintenance_end or compaction_end can move the child
// to idle immediately, and the durable error must already precede it.
func (e *Engine) emitMaintenanceError(err error) {
	e.em.publishError(err)
	e.fe.Emit(map[string]any{"type": "agent_error", "error": err.Error()})
}

// recoverEmit contains a panic raised inside one of the observation callbacks
// agentloop runs on a goroutine of its own (see events). Call it as
// `defer recoverEmit(...)`, never as a bare call.
func recoverEmit(callback, tool string) {
	if v := recover(); v != nil {
		slog.Error("agent: emit callback panicked; the tool result is unaffected",
			"callback", callback, "tool", tool, "panic", v, "stack", string(debug.Stack()))
	}
}

// hasContent reports whether a partial response carries anything renderable
// yet. A text or thinking block's content_block_start carries no text — the
// text arrives as deltas — so the first content-bearing event of a streamed
// turn is not yet something a TUI can render. Guards the first emission:
// sendWithTrim can retry a prompt-too-large failure, and that failure lands
// before any real content, so gating on this keeps an abandoned attempt from
// putting a message_start (and therefore text) into an attached TUI.
func hasContent(m *msg.Response) bool {
	for _, b := range m.Content {
		switch blk := b.(type) {
		case msg.Text:
			if blk.Text != "" {
				return true
			}
		case msg.Thinking:
			if blk.Text != "" {
				return true
			}
		case msg.ToolUse:
			return true
		}
	}
	return false
}

// upstreamLabel maps a model prefix (from splitModel) to the upstream provider
// name used in log lines. The label is the provider name as-is: the old
// hardcoded mapping (anthropic→anthropic, everything else→openrouter) predates
// the provider registry and stopped being correct once any provider could be
// configured.
func upstreamLabel(modelPrefix string) string {
	return modelPrefix
}

// fullModel reconstructs the provider-qualified model id from the split
// components stored in StateData (e.g. "deepseek" + "deepseek-v4-pro" →
// "deepseek/deepseek-v4-pro"). A bare model with no prefix returns as-is.
func fullModel(prefix, bareID string) string {
	if prefix == "" {
		return bareID
	}
	return prefix + "/" + bareID
}

// cacheHitPct returns the cache-read hit rate for an input as a percentage
// rounded to one decimal place (e.g. 75.3). Returns 0 when there are no
// input tokens.
func cacheHitPct(u msg.Usage) float64 {
	total := msg.Val(u.Input) + msg.Val(u.CacheRead) + msg.Val(u.CacheWrite)
	if total == 0 {
		return 0
	}
	return math.Round(float64(msg.Val(u.CacheRead))/float64(total)*1000) / 10
}

// drainSteers is the loop's mid-turn steer seam: it takes everything buffered
// since the last poll, echoes each entry so the TUI renders the user bubble,
// and returns them as one user message.
//
// This is the steer half of the ack point. A steer is retired HERE, as it is
// handed to the running turn — not when its frame arrived, which may be a
// whole tool call earlier, and not at turn end.
func (e *Engine) drainSteers() []msg.Block {
	e.mu.Lock()
	entries := e.steerBuf
	e.steerBuf = nil
	e.mu.Unlock()
	var ids []string
	for _, q := range entries {
		ids = append(ids, q.ids...)
	}
	e.consume(ids)
	return e.steerContent(entries)
}

// steerContent builds independent text blocks so live and history can classify
// each envelope. Keep each entry's images with its text, in arrival order.
func (e *Engine) steerContent(entries []queued) []msg.Block {
	var blocks []msg.Block
	for _, q := range entries {
		e.em.UserMessage(q.text)
		blocks = append(blocks, llm.UserContent(q.text, q.attachments)...)
	}
	return blocks
}
