package fundi

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel/trace"

	"go.graveland.dev/rafiki/pkg/agentloop"
	"go.graveland.dev/rafiki/pkg/capture"
	"go.graveland.dev/rafiki/pkg/conv"
	"go.graveland.dev/rafiki/pkg/fundi/lsp"
	"go.graveland.dev/rafiki/pkg/fundi/lspadapter"
	"go.graveland.dev/rafiki/pkg/fundi/tools"
	"go.graveland.dev/rafiki/pkg/llm"
	"go.graveland.dev/rafiki/pkg/paths"
	"go.graveland.dev/rafiki/pkg/projectctx"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/providers"
	"go.graveland.dev/rafiki/pkg/rawtrace"
	"go.graveland.dev/rafiki/pkg/routing"
	"go.graveland.dev/rafiki/pkg/skills"
	"go.graveland.dev/rafiki/pkg/store"
	"go.graveland.dev/rafiki/pkg/tasks"
	"go.graveland.dev/rafiki/pkg/tasksdb"
	"go.graveland.dev/rafiki/pkg/toolmeta"
)

// RuntimeOptions is everything BuildRuntime needs to assemble an Engine. It is
// deliberately free of process globals: Cwd is explicit because the daemon's
// working directory is never the child's, and ctx is a parameter because a
// daemon must not install per-child signal handlers.
type RuntimeOptions struct {
	Model                string
	ThinkingBudget       int64
	MaxOutputTokens      int // 0 = the catalog maximum for the model (16384 when unknown); per-turn output cap sent to upstream
	SystemPromptOverride string
	AppendSystemPrompt   string
	// TimeZone is the owner's IANA zone name, resolved by the daemon through
	// the same lookup cron uses. Empty omits the system prompt's time zone line.
	TimeZone                          string
	MemoryBlock                       string
	PinsOperatorBlock, PinsAgentBlock string
	// RenderPins supplies checked live blocks for a fresh root and optionally
	// an opaque generation ID. Rendering (even with no error) is not proof
	// of installation. An empty generation means no notification is needed.
	RenderPins func(ctx context.Context) (operator, agent, generation string, err error)
	// OnSystemInstalled witnesses the exact generation returned by RenderPins
	// after its prompt is installed, never at launch or on a discarded refresh.
	// Runs inline on the turn worker before any next model request; use bounded
	// work and do not call back into the engine.
	OnSystemInstalled func(generation string)

	Pins    tools.PinService
	Context tools.ContextService
	Compact tools.CompactService
	Notices toolmeta.NoticeSource

	// CommitCompaction fences and finalizes an admitted operation inside the
	// clear-root append's transaction. Bind a stable per-operation timestamp
	// before dispatch; do not allocate it or perform external I/O in the hook.
	// Nil refuses compact frames.
	CommitCompaction    func(ctx context.Context, x conv.TxExec, operationID, boundaryNodeID string) error
	SuppressRecallNudge bool
	// ContextWindow, when > 0, is the model's context window as the serving
	// provider reports it (the owner's ChatGPT /models entry). It outranks
	// the catalog. 0 = ask the catalog.
	ContextWindow int
	// LongPromptCache requests one-hour breakpoints for direct Anthropic conversations.
	LongPromptCache bool
	// Prefill is the spawn's pre-fill (see protocol.PrefillRead), run by the
	// engine at worker start on a fresh conversation. Empty means none.
	Prefill []protocol.PrefillRead

	// PrefillTools, when set, overrides the internal reader BuildRuntime
	// materializes for a configured Prefill (the injection seam tests use).
	// nil with a non-empty Prefill means BuildRuntime builds it: a second
	// registry over the SAME ToolOpts — the model's registry may have been
	// retained down (a tool-less child), but its reads still have to run,
	// through the same executor routing and confinement this process's tools
	// use. The reader is never offered to the model (see EngineConfig.
	// PrefillTools).
	PrefillTools agentloop.ToolSet
	Cwd          string // must be absolute
	Ref          string
	Name         string
	// OwnerUserID is the conversations.users id of the person this child runs
	// for (an id, never a username). The daemon sets it from the
	// authenticated caller's identity at spawn, and re-resolves it on resume
	// (see cmd/rafikid's resumeOwnerUserID). Empty means unattributed, which
	// is legitimate — the standalone `rafikid fundi` process runs as the
	// daemon, not as a person.
	OwnerUserID string
	SpillDir    string   // defaults to paths.SpillDir(Ref) when empty
	SkillsDirs  []string // already assembled; see assembleSkillDirs in cmd/rafikid
	Skills      string   // comma-separated allowlist; empty means all
	NoSkills    bool
	// Tools is a comma-separated allowlist of BUILT-IN tools; empty means all.
	// MCP tools are not affected (see MCPServers/NoMCP).
	Tools string
	// NoBuiltinTools drops every built-in tool. It wins over Tools.
	NoBuiltinTools bool
	NoContextFiles bool
	// ContextFilesBudget is the approximate token budget context files may
	// occupy; 0 means no cap. Set from a model's declaration — see
	// cmd/rafikid's resolveModelDefaults — never computed here.
	ContextFilesBudget int
	// ProjectContext, when non-nil, is the project tier of instruction files
	// (CLAUDE.md / AGENTS.md at the git root and at cwd, includes expanded)
	// already fetched from the machine holding the workspace. nil means "no
	// executor is bound — there is no machine to answer this, and the
	// daemon's own filesystem is not a stand-in for it" (resolveContent
	// treats a nil pointer as an empty project tier, never as "read cwd on
	// this machine"); a non-nil pointer, even one to "", means "the executor
	// answered" and must be used verbatim, so an executor-backed child with an
	// empty workspace never silently falls back to the daemon's files.
	ProjectContext *string
	// RefreshProjectContext, when non-nil, re-reads that project tier (plus
	// the project skill list) from the machine holding the workspace on demand.
	// BuildRuntime calls it when a /clear rebuilds the system prompt, so an
	// edited CLAUDE.md/AGENTS.md reaches a running agent instead of only its
	// next spawn. A failed read is returned to the caller, which keeps the
	// spawn-time prompt rather than starting from a half-known one. nil means
	// ProjectContext is the only source — the standalone CLI, or a child with
	// no executor.
	RefreshProjectContext func(ctx context.Context) (string, []skills.SkillMeta, error)
	// RemoteSkills, when non-nil, is the project-tier skills already fetched
	// from the child's executor. They are merged into the local discovery result
	// with project shadowing user. nil means no executor — all skills are local.
	RemoteSkills []skills.SkillMeta
	// RemoteSkillBody fetches a project skill's body from the child's executor.
	// nil when the child has no executor, in which case no SkillMeta carries Remote.
	RemoteSkillBody func(ctx context.Context, name string) (body, dir string, err error)
	// InlineSkills is the database-backed skill tier, already fetched by the
	// daemon and already RESOLVED for this child's owner: a user override of a
	// core or global skill arrives here as the user's row, never as both. It is
	// the BASE layer of the fold — a daemon-local directory or a workspace
	// project skill of the same qualified name shadows it.
	InlineSkills []skills.SkillMeta
	// InlineSkillBody fetches one of those skills' bodies from the daemon's
	// store, on the turn the model asks, keyed by the meta the inventory named.
	// A non-empty dir means the skill's supporting files were materialized where
	// this child can read them. nil when there is no store.
	InlineSkillBody func(ctx context.Context, s skills.SkillMeta) (body, dir string, err error)
	MCPConfig       string // absolute path, or empty to skip MCP entirely
	// MCPServers is a comma-separated allowlist of MCPConfig's mcpServers
	// keys to actually connect; empty or "*" means all (today's behavior).
	// Set from a model's declaration by default — see cmd/rafikid's
	// resolveModelDefaults — or an explicit caller override.
	MCPServers string
	// NoMCP disables MCP entirely, overriding MCPConfig even when it is set.
	NoMCP bool
	// MCPSource resolves this agent's servers. It runs at start, at every
	// rebuild and when an operator's edit changes the server list. When nil,
	// the servers come from MCPConfig as before. With a source set, MCPConfig
	// and MCPServers are ignored.
	//
	// sel is the operator's current selection: a nil MCPServers list leaves
	// the spawn's own chain, an empty one is none, and ["all"] is everything.
	//
	// MCPSource has no error return: a source that cannot read its store must
	// return the servers it returned last time, because an empty answer means
	// "this agent has no servers" and removes their tools.
	MCPSource func(ctx context.Context, env []string, sel Selection) (servers []tools.MCPServer, warnings []string)
	// MCPWarn presents the warnings from MCPSource and each reload. nil logs
	// them only.
	MCPWarn func(warnings []string)

	// Selection reads the operator's choice of tools, MCP servers and skills
	// stored after the spawn. BuildRuntime reads it once and applies it before
	// it builds anything; the engine reads it again when a tools frame
	// arrives. nil means never edited.
	Selection func() Selection

	LSPConfig      string // absolute path, or empty to skip LSP entirely
	FakeTurns      string
	Providers      *providers.Set
	APIKeyOverride string
	// KeySource resolves each request's API key at request time. nil keeps
	// the client's static environment key behaviour.
	KeySource llm.KeySource
	// Routing is the child's DECLARED canonical routing spec
	// (routing.Spec.String()) — the spawn bracket merged with its preset's,
	// plus every steer, resolved once by the daemon. The routing policy is NOT
	// part of it: policy rows are resolved live per request. Carried verbatim
	// into Config.Routing → llm.WithRouting; parsed once in clientOptions (a
	// parse failure is a config validation error). Empty = no declared spec:
	// the client's pre-spec provider-routing behaviour.
	Routing string

	// ForkFromNodeID is carried verbatim into Config.ForkFromNodeID: the node
	// this child's conversation forks from. Resolved once at spawn by the
	// daemon, never re-resolved on resume. Empty = no fork.
	ForkFromNodeID string

	// RoutingSource, when non-nil, is carried into Config.RoutingSource and
	// overrides Routing: the engine's llm.Client resolves the spec LIVE on
	// every request (llm.WithRoutingSource), merging the child's declared spec
	// with the routing policy's current row — so a steer AND a
	// `rafiki providers route set` edit reach the child's next request rather
	// than being frozen at spawn. The daemon sets it for in-process fundi
	// children; nil keeps Routing.
	RoutingSource func() routing.Spec

	// Catalog is the daemon's shared model catalog, passed to the child's
	// llm.Client via llm.WithCatalog. nil = the client builds its own
	// (standalone `rafikid fundi`, which has no daemon catalog to share).
	//
	// Without it every in-process child fetches OpenRouter's whole model list
	// itself and holds its own copy for the client's TTL — N children, N
	// fetches and N copies of the same data. The daemon owns ONE instance
	// (Controller.catalog); handing the same pointer to every child makes the
	// fetch and the memory daemon-wide, not per-child.
	Catalog *routing.ModelCatalog

	// ConvStore is the daemon's ONE conversation store, passed to the child's
	// llm.Client via llm.WithConvStore. nil = the client builds a private one
	// (standalone `rafikid fundi`, which has no daemon cache to share).
	//
	// Without it every in-process child holds its own node cache over the same
	// rows, so a turn the daemon's proxy face just captured is a cache miss for
	// the child resuming that conversation. The daemon owns ONE instance
	// (Controller.convs); handing the same pointer to every child makes the
	// cache daemon-wide, not per-child.
	ConvStore *conv.Store

	// UsageWrite observes the child's Postgres turn writes; nil for standalone callers.
	UsageWrite capture.UsageWriteHook

	// LLMErrors is told about every failed upstream call the child's llm.Client
	// makes; the daemon's is the failure counter. nil observes nothing.
	LLMErrors llm.ErrorObserver

	// Batcher is the daemon's ONE parked-call batcher, passed to the child's
	// llm.Client via llm.WithBatcher. nil = no batcher: a :batch first call
	// fails with pkg/llm's "no batcher configured" error (the standalone
	// `rafikid fundi` process, and any daemon without a usable OpenRouter
	// provider).
	//
	// The field is deliberately the llm.Batcher INTERFACE, never a concrete
	// *batch.Batcher pointer: pkg/fundi would then have to decide at every
	// use whether a non-nil pointer was handed in, and a caller that stores a
	// typed-nil pointer in the interface — the classic trap — makes the
	// interface non-nil while every Park call nil-panics. cmd/rafikid's
	// SetBatcher refuses a nil *batch.Batcher for exactly that reason, so
	// this field is nil ONLY when there is genuinely no batcher.
	Batcher llm.Batcher

	// TracerProvider is the daemon's one OpenTelemetry provider, passed to the
	// child's llm.Client via llm.WithTracerProvider so its chat spans reach the
	// same exporter as the turn spans. nil = the client's noop tracer (the
	// standalone `rafikid fundi` process, which has no daemon provider).
	TracerProvider trace.TracerProvider

	// SpanParent is passed to the child's llm.Client via llm.WithSpanParent: it
	// returns the span context a chat call should attach to when the caller's
	// own context carries none — the daemon's observer, positioned on this
	// child's open turn. nil leaves every chat call a root.
	SpanParent func() trace.SpanContext

	// ProviderGuard is the daemon's ONE provider cache guard, passed to the
	// child's llm.Client via llm.WithProviderGuard. It carries the operator's
	// provider bans and the guard's cache ejections, merged into every
	// OpenRouter request as provider.ignore, and observes the child's turns
	// so a provider that stops caching for it gets ejected. nil (standalone
	// `rafikid fundi`) sends no ignore list at all.
	ProviderGuard *routing.ProviderGuard

	// ProviderSenders overrides the sender for specific providers, keyed by
	// provider name. The daemon populates this for every provider with a
	// via_executor table — it has already resolved the executor and built
	// the relay transport (relayTransport, cmd/rafikid) by the time
	// BuildRuntime runs, because doing that resolution here would require
	// pkg/fundi to know about the executor pool and the label selector
	// matcher. nil (the common case: no via_executor providers configured)
	// changes nothing.
	ProviderSenders map[string]llm.Sender

	// Pool is the shared database pool. A nil Pool means an in-memory
	// conversation. BuildRuntime never opens a pool itself, so a unit test does
	// not need postgres.
	Pool *pgxpool.Pool

	// Tasks, when non-nil, replaces the ledger BuildRuntime would build
	// (postgres with a Pool, in-memory without). The daemon passes a store that
	// publishes tasks_changed.
	Tasks tasks.Store

	// AutoResume asks the engine to call agentloop.Resume before accepting
	// any inbound prompts — see EngineConfig.AutoResume.
	AutoResume bool

	// OnConversationResolved is passed through to Config; see its doc comment
	// there for why it is the only acquisition site.
	OnConversationResolved func(ctx context.Context, conversationID string) (store.Lease, error)

	// Env carries per-child environment variables forwarded from the caller's
	// shell (via `rafiki create --forward-env` / SpawnRequest.Env). BuildRuntime
	// overlays them ON TOP of the serving process's environment into this
	// child's ToolOpts.Env (tools.MergeEnv), so the subprocesses this child's
	// tools spawn see them — and ONLY this child's: the serving process's own
	// environment is never mutated, so a sibling child forwarded different
	// values cannot see these, and nothing leaks after this child closes.
	// Keys that the runtime itself reads (AnthropicAPIKey, OpenRouterAPIKey)
	// are extracted into the named fields above rather than relying on the
	// environment; they still appear in Env as well so subprocesses can see
	// them.
	Env map[string]string

	// OnFatal is the owner's hook for ending this child when a turn panics. It
	// is passed straight through to EngineConfig.OnFatal, whose doc comment
	// carries the contract. Nil is legal and means "log it and stop taking
	// turns" — correct for the standalone `rafikid fundi` process, wrong for
	// the daemon, which supplies one (inproc.Runner) so a panicked
	// conversation becomes an ordinary child exit rather than a wedged child.
	OnFatal func(error)

	// NativeSink receives this child's rafiki-native events. Optional: a nil
	// sink leaves the Emitter behaving exactly as before, which is what lets
	// this be additive.
	NativeSink NativeSink

	// OnConsumed reports that inbox frames have entered a turn and may be
	// retired — passed straight through to EngineConfig.OnConsumed, whose doc
	// comment carries the contract. Nil is legal and means nothing is tracking
	// delivery: correct for the standalone `rafikid fundi` process, which has
	// no durable inbox behind it.
	OnConsumed func(ids []string)

	// OnTurnEnded reports how the most recent turn ended — passed straight
	// through to EngineConfig.OnTurnEnded, whose doc comment carries the
	// contract. Nil is legal and means nobody is listening.
	OnTurnEnded func(TurnOutcome)

	// MaxCost is this child's OWN cost budget in USD (0 = unlimited),
	// checked after every LLM reply — see Engine.events()'s ShouldStop wiring.
	// This is distinct from a subtree-wide budget: it only ever sees costs
	// this engine itself has incurred, not descendants it may have spawned.
	// A coordinator's subtree-wide enforcement is cmd/rafikid's periodic
	// sweepBudgets, unaffected by this field.
	MaxCost float64

	// CurrentMaxCost is handed straight to Config.CurrentMaxCost: see
	// EngineConfig.CurrentMaxCost's doc comment (engine.go) for the full
	// contract. Optional; nil means MaxCost above is fixed for the engine's
	// lifetime — the behavior every existing caller keeps.
	CurrentMaxCost func() float64

	// Halted is handed straight to EngineConfig.Halted; see its doc comment.
	// Optional.
	Halted func() (bool, string)

	// RawTrace, when non-nil, enables raw LLM API request/response capture to
	// the debug raw_http_request table. Created at daemon startup when
	// RAFIKI_RECORD_REQUESTS=1. Nil disables capture.
	RawTrace *rawtrace.RawTraceStore

	// Agents, when non-nil, gives this child the agent_* tools. Supplied by
	// the daemon as a per-child adapter over the Controller; nil for the
	// standalone `rafikid fundi` process, which has no controller and so no
	// subtree to steer.
	Agents tools.AgentSpawner

	// Parent, when non-nil, gives this child agent_report and agent_result.
	// Supplied by the daemon as a per-child adapter over the same hub the
	// Connect Report/SetResult verbs run; nil for the standalone `rafikid
	// fundi` process, which has no parent to report to.
	Parent tools.ParentReporter

	// TopLevel marks this child as having no parent in the agent tree. It
	// reaches two gates, both about a parent that does not exist: the
	// Reporting-back prompt section (Outcome below) is suppressed, and
	// agent_result's description says the verdict is for the operator's
	// clients rather than for a parent's settle notification. The tool itself
	// stays available: a top-level agent's result is published to its own
	// event log so clients can surface it.
	TopLevel bool

	// Schedules backs the four schedule tools; nil declines them.
	Schedules tools.ScheduleManager

	// Sandboxes, when non-nil, gives this child the sandbox_create/list/remove
	// tools. Supplied by the daemon as a per-child adapter over the Controller,
	// bound to the child's id and its owner's NON-admin identity; nil when no
	// sandbox table is wired (a DB-less daemon) or for the standalone `rafikid
	// fundi` process, which has no daemon store behind it. Like Agents the
	// binding takes no caller identity in any method — see tools.SandboxManager.
	Sandboxes tools.SandboxManager

	// ExecutorInstaller, when non-nil, gives this child executor_install and
	// executor_uninstall. Supplied by the daemon as a per-child adapter over the
	// Controller, bound to the child's id and its owner; nil when no install
	// recipe table is wired (a DB-less daemon) or for the standalone `rafikid
	// fundi` process. Same no-caller-identity rule as Sandboxes — see
	// tools.ExecutorInstaller.
	ExecutorInstaller tools.ExecutorInstaller

	// Executors, when non-nil, gives this child executor_list — the executors it
	// may inspect, with their live health. Supplied by the daemon as a per-child
	// adapter over the Controller; nil when no executor store is wired (a
	// DB-less daemon) or for the standalone `rafikid fundi` process. Same
	// no-caller-identity rule as Sandboxes — see tools.ExecutorLister.
	Executors tools.ExecutorLister

	// Quota, when non-nil, gives this child the quota_status tool -- its own
	// captured Anthropic subscription rate-limit snapshot. Supplied by the
	// daemon as a per-user adapter; nil when no quota source is configured
	// (a DB-less daemon) or for the standalone `rafikid fundi` process.
	Quota tools.QuotaReader

	// Conversations, when non-nil, gives this child the conversation_search,
	// conversation_list and conversation_export tools -- reads over its OWN
	// conversation history. Supplied by the daemon as a per-owner adapter; nil
	// when no conversation-insights source is configured (a DB-less daemon) or
	// for the standalone `rafikid fundi` process.
	Conversations tools.ConversationReader

	// PyModules, when non-nil, gives this child the pymodule_put and
	// pymodule_get tools -- saving a reusable Python snippet to, and
	// fetching a saved one back from, its own owner-scoped store.
	// Supplied by the daemon as a per-owner adapter; nil when no pymodule
	// store is configured (a DB-less daemon) or for the standalone
	// `rafikid fundi` process.
	PyModules tools.PyModuleStore

	// PyModulesInventory, when non-nil, renders this child's saved pymodule
	// names and descriptions as the body of the dynamic "rafiki:python-modules"
	// skill. nil means no pymodule store is configured, and the dynamic skill
	// is not advertised.
	PyModulesInventory func(ctx context.Context) (string, error)

	// Presets, when non-nil, gives this child the preset_list, preset_get,
	// preset_put and preset_delete tools over its own owner's presets.
	// Supplied by the daemon as a per-owner adapter; nil when no preset store
	// is configured (a DB-less daemon) or for the standalone `rafikid fundi`
	// process.
	Presets tools.PresetStore

	// Recall, when non-nil, gives this child the recall, recall_context and
	// memory_* tools -- search over the conversation history its credential
	// can see and over its own saved memories. Supplied by the daemon as a
	// per-caller adapter; nil when no recall store is configured (a DB-less
	// daemon) or for the standalone `rafikid fundi` process.
	Recall tools.RecallBinding

	// Watches binds memory subscriptions to this child.
	Watches tools.WatchBinding

	// Questions, when non-nil, gives this child the question_create,
	// question_update, question_withdraw, question_reply, question_list and
	// question_get tools -- asking the operator a question and reading the
	// answer back. Supplied by the daemon as a per-child adapter bound to this
	// child; nil for a child that may not ask (parented, script, native or
	// ownerless), which is what declines all six, and for the standalone
	// `rafikid fundi` process, which has no question store behind it.
	Questions tools.QuestionService

	// Operator, when non-nil, gives this child the notify_operator tool, by the
	// same rule as Questions.
	Operator tools.OperatorNotifier

	// Executor, when non-nil, runs the filesystem and shell tools in a
	// separate process. nil means no workspace tier at all: the workspace
	// tools are not registered, so the child reasons over the daemon tier
	// only.
	Executor tools.ExecutorClient

	// ExecutorTools, when non-nil, is the exact set of tool names the chosen
	// executor serves (from its Describe). nil means unknown and leaves the
	// child's routed set unfiltered.
	ExecutorTools []string

	// Secrets, when non-nil, resolves the names a bash call grants into that
	// call's environment. Supplied by the daemon, bound to this child; nil
	// leaves a call that names secrets refused rather than run with no
	// environment (a daemon with no executor pool has no bash to use one).
	Secrets tools.SecretResolver

	// Scrub hides the owner's secret values in text that does not come from an
	// executor response: an MCP server's result, a tool panic, a bash run
	// error. Supplied by the daemon, bound to this child's owner; nil is
	// identity, which is right for the standalone runtime and for a daemon with
	// no secret store.
	//
	// It reaches three places: the MCP tools (ConnectMCP's options), the tool
	// registry (Registry.SetScrub, for a recovered panic) and the bash tool
	// (ToolOpts.Scrub, for a run error's text).
	Scrub func(string) string

	// InProcessWorkspace marks a process that is its own workspace — the
	// standalone `rafikid fundi` mode. BuildRuntime satisfies the executor
	// rule with an in-process ExecutorClient rather than an exemption, so
	// there is one rule for every process.
	InProcessWorkspace bool

	// Workspace, when non-nil and Isolation != "none", appends a per-child
	// machine block to the system prompt. Resolved by the daemon at spawn.
	Workspace *WorkspaceInfo

	// RTK selects the bash tool's rtk mode: "auto", "on", or "off".
	// Empty means auto. See tools.ParseRTKMode.
	RTK string

	// ToolsWeb enables the fundi webfetch and websearch tools when true.
	// Default false: fundi runs unattended and may have no egress.
	ToolsWeb bool

	// NoLSP suppresses all LSP integration — no config files are read and
	// no auto-detection runs. Set to opt out of the default auto-detect
	// behaviour: without an lsp.json and with NoLSP false (the zero value),
	// BuildRuntime scans PATH for well-known language servers.
	NoLSP bool
}

// resolveContent loads the cwd-relative context files and discovers skills.
// Split out of BuildRuntime so a test can assert both were resolved from
// opts.Cwd and not from the process working directory — the regression this
// function's caller exists to prevent, and one that is otherwise invisible
// because LoadContextFiles skips absent files silently rather than erroring.
func resolveContent(opts RuntimeOptions) (contextFiles string, discovered []skills.SkillMeta, err error) {
	if !opts.NoContextFiles {
		// A nil ProjectContext means no executor is bound for this child —
		// there is no machine to answer "what's the project tier", and the
		// daemon's own filesystem is never a stand-in for it (see the field
		// doc). Treat that as an empty project tier rather than falling back
		// to loadContextFiles' own "read opts.Cwd on this machine" behavior,
		// which is only correct for a caller that IS the workspace machine.
		projectTier := opts.ProjectContext
		if projectTier == nil {
			if opts.InProcessWorkspace {
				// The standalone process IS the workspace machine, so its cwd's
				// project tier is real rather than the daemon's own disk. Read
				// it here so spawn and /clear agree on what this agent sees.
				local, lerr := projectctx.LoadProjectContext(opts.Cwd)
				if lerr != nil {
					return "", nil, fmt.Errorf("runtime: load project context: %w", lerr)
				}
				projectTier = &local
			} else {
				empty := ""
				projectTier = &empty
			}
		}
		contextFiles, err = loadContextFiles(opts.Cwd, projectTier, opts.ContextFilesBudget)
		if err != nil {
			return "", nil, fmt.Errorf("runtime: load context files: %w", err)
		}
	}

	// NOTE: the local is `discovered`, not `skills` — a variable named `skills`
	// would shadow the imported package of the same name.
	if !opts.NoSkills {
		// nil means "all skills"; a non-nil slice restricts to those names.
		// "*" is spelled out as the same thing so a shell glob that survived
		// quoting does not silently select nothing.
		var only []string
		if opts.Skills != "" && opts.Skills != "*" {
			only = strings.Split(opts.Skills, ",")
		}

		local, err := skills.DiscoverSkills(opts.SkillsDirs, only)
		if err != nil {
			return "", nil, fmt.Errorf("runtime: discover skills: %w", err)
		}

		// Neither the inline nor the project tier went through
		// DiscoverSkills, so the --skills filter has to be applied to both
		// here. Filtering is by QUALIFIED name, matching what the model sees
		// in the inventory and passes back to the skill tool.
		inline := filterByQualifiedName(opts.InlineSkills, only)
		project := filterByQualifiedName(opts.RemoteSkills, only)

		// Least specific first: the database is the curated default, a
		// daemon-local dir is the per-machine escape hatch, and the workspace
		// knows its own skills best.
		discovered = FoldSkills(inline, local, project)
	}

	return contextFiles, discovered, nil
}

// freshContent is what one prompt refresh resolved: the instruction files and
// the skills the model is offered, plus the project tier they were read from.
// The tier rides back so a caller that installs the result can keep it: an
// operator's edit resolves the skills from the cached tier and makes no
// executor call of its own, so it must see what the rebuild just read rather
// than the snapshot the engine was built with.
type freshContent struct {
	contextFiles string
	skills       []skills.SkillMeta
	// projectTier is the project instruction tier the skills were read beside,
	// and remoteSkills the project skills themselves.
	projectTier  *string
	remoteSkills []skills.SkillMeta
}

// resolveFreshContent is resolveContent for a prompt refresh: it asks the live project
// source for the workspace's instruction files as they are NOW, then
// re-discovers the local and daemon tiers. This is the one difference between
// spawn and refresh; everything else reuses the same resolver, so the two
// cannot drift.
func resolveFreshContent(ctx context.Context, opts RuntimeOptions) (freshContent, error) {
	ro := opts
	projectTier := opts.ProjectContext
	remoteSkills := opts.RemoteSkills
	if opts.RefreshProjectContext != nil && (!opts.NoContextFiles || !opts.NoSkills) {
		text, remote, err := opts.RefreshProjectContext(ctx)
		if err != nil {
			return freshContent{}, fmt.Errorf("runtime: refresh project context: %w", err)
		}
		ro.ProjectContext = &text
		ro.RemoteSkills = remote
		projectTier = &text
		remoteSkills = remote
	}
	// InProcessWorkspace is handled inside resolveContent, where the process is
	// its own workspace and reads its cwd directly.
	contextFiles, discovered, err := resolveContent(ro)
	if err != nil {
		return freshContent{}, err
	}
	return freshContent{
		contextFiles: contextFiles,
		skills:       discovered,
		projectTier:  projectTier,
		remoteSkills: remoteSkills,
	}, nil
}

// refreshSkillTool keeps the `skill` tool's inventory in step with a system
// prompt rebuilt at a fresh root. It is gated on the SPAWN-TIME permission — discovery
// enabled and the built-in allowlist retaining `skill` — never on whether the
// tool happens to be registered right now: an empty inventory at spawn leaves
// the permitted tool absent, and a later refresh must be able to add it, just as
// it must be able to drop one whose skills disappeared. A refresh must not widen
// `--no-skills`/`--tools`, which the permission check is what enforces.
func refreshSkillTool(registry *tools.Registry, toolOpts tools.ToolOpts, opts RuntimeOptions, discovered []skills.SkillMeta) {
	name := (tools.SkillBlueprint{}).Name()
	if opts.NoSkills || !opts.AllowsBuiltin(name) {
		return
	}
	to := toolOpts
	to.Skills = discovered
	t, err := (tools.SkillBlueprint{}).Materialize(to)
	if err != nil {
		// The old inventory stays in place: a skill tool that answers from a
		// slightly stale list is better than none at all.
		slog.Warn("runtime: refresh skill tool failed; keeping its previous inventory", "error", err)
		return
	}
	if t == nil {
		registry.Remove(name)
		return
	}
	registry.Register(t)
}

// FoldSkills combines skill tiers into one inventory. Later tiers shadow
// earlier ones on a QUALIFIED-name collision, which is DiscoverSkills' own
// "later dirs win" rule carried up a level: callers pass tiers least-specific
// first (database, then daemon-local dirs, then the workspace project).
//
// Shadowing is by qualified name rather than bare name because a namespaced
// database skill and a bare directory skill of the same short name are
// different skills — "rafiki:deploy" is rafiki's and "deploy" is this
// machine's, and collapsing them would let a local directory silently replace
// curated content it never mentioned.
//
// The result is sorted by qualified name. This is load-bearing, not cosmetic:
// the inventory feeds SkillsInventory, which sits in the system prompt under
// rafiki's prompt-cache breakpoint, so unstable ordering busts the cache
// prefix on every turn.
func FoldSkills(tiers ...[]skills.SkillMeta) []skills.SkillMeta {
	byQN := make(map[string]skills.SkillMeta)
	for _, tier := range tiers {
		for _, s := range tier {
			byQN[s.QualifiedName()] = s
		}
	}
	names := make([]string, 0, len(byQN))
	for qn := range byQN {
		names = append(names, qn)
	}
	sort.Strings(names)
	out := make([]skills.SkillMeta, 0, len(names))
	for _, qn := range names {
		out = append(out, byQN[qn])
	}
	return out
}

// filterByQualifiedName restricts in to the qualified names in only. A nil
// only means "keep everything", matching DiscoverSkills' own convention.
func filterByQualifiedName(in []skills.SkillMeta, only []string) []skills.SkillMeta {
	if only == nil {
		return in
	}
	keep := make(map[string]bool, len(only))
	for _, n := range only {
		keep[n] = true
	}
	out := make([]skills.SkillMeta, 0, len(in))
	for _, s := range in {
		if keep[s.QualifiedName()] {
			out = append(out, s)
		}
	}
	return out
}

// wantsLSP reports whether BuildRuntime should construct a language-server
// manager. Only a process that is its own workspace can reach the lsp_* tools
// through opts.LSP; everywhere else they are proxied to the executor or not
// registered at all.
func wantsLSP(opts RuntimeOptions) bool {
	return opts.InProcessWorkspace
}

// checkRipgrep verifies the ripgrep dependency. It does its own lookup
// rather than consulting tools.RipgrepAvailable so the result is not
// cached across a PATH change (which is what the test exercises).
func checkRipgrep() error {
	if _, err := exec.LookPath("rg"); err != nil {
		return fmt.Errorf("runtime: ripgrep (rg) is required but was not found on PATH; " +
			"install it with `apt-get install ripgrep` or `brew install ripgrep`")
	}
	return nil
}

// checkRTK enforces the one thing that distinguishes RTKOn from RTKAuto.
//
// Both modes use rtk when it is present and fall through to plain bash when
// it is not; the whole point of `on` is that an operator who sized a
// deployment's context budget around rtk compression gets told at startup
// when the binary is missing, rather than silently burning 5-10x the tokens
// on git/docker/kubectl output for the life of the process. Without this
// check `on` was byte-identical to `auto` — a documented flag value that
// did nothing.
//
// The per-call path in rtkRewrite deliberately keeps failing open even in
// this mode: a compression layer must never be able to fail a command. The
// guarantee belongs at startup, which is the only place it can be stated
// once instead of N times per turn.
//
// Like checkRipgrep, this does its own lookup rather than consulting the
// cached probe so the result is not fixed across a PATH change.
func checkRTK(mode tools.RTKMode) error {
	if mode != tools.RTKOn {
		return nil
	}
	if _, err := exec.LookPath("rtk"); err != nil {
		return fmt.Errorf("runtime: --bash-rtk=on (or RAFIKI_BASH_RTK=on) requires rtk, " +
			"but it was not found on PATH; install it, or use `auto` to fall back to " +
			"plain bash when rtk is absent")
	}
	return nil
}

// filterMCPServers narrows cfg to the comma-separated allowlist. Empty or
// "*" means all (no filtering, cfg returned as-is); any other value keeps
// only the named servers, dropping the rest before ConnectMCP ever dials
// them — so a restricted server is never even attempted, not merely hidden
// after connecting.
func filterMCPServers(cfg map[string]tools.MCPServerConfig, allowlist string) map[string]tools.MCPServerConfig {
	return tools.FilterMCPServers(cfg, allowlist)
}

// AllowsBuiltin reports whether the built-in allowlist retains an available tool.
// Materialization may still decline tools whose capabilities were not wired.
// Names are canonicalized case-insensitively ("glob" admits "Glob") through
// the blueprint registry, so a fold collision such as read/Read never admits
// the wrong one.
func (opts RuntimeOptions) AllowsBuiltin(name string) bool {
	if opts.NoBuiltinTools {
		return false
	}
	if opts.Tools == "" {
		return true
	}
	for _, entry := range splitToolList(opts.Tools) {
		if entry == name {
			return true
		}
		if canonical, ok := tools.DefaultBlueprint.CanonicalName(entry); ok && canonical == name {
			return true
		}
	}
	return false
}

// splitToolList splits a comma-separated tool list into names, trimming
// spaces and dropping empties, so "read, bash," behaves the same as the tight
// form. Any input that names no tools returns nil, and at the BuildRuntime
// call site the two empty cases are NOT the same: an empty --tools string
// short-circuits the allowlist switch entirely (no filtering, every tool
// kept), while a non-empty string whose split is empty — e.g. ", " — flows
// into Retain(nil), whose empty keep-set drops every built-in tool, silently
// (nothing is "missing", so nothing is warned about).
func splitToolList(s string) []string {
	var out []string
	for _, part := range strings.Split(s, ",") {
		if name := strings.TrimSpace(part); name != "" {
			out = append(out, name)
		}
	}
	return out
}

// waitTools are the tools whose presence means this child can leave work
// running and be told about it later — the gate for the system prompt's
// waiting section.
//
// bash belongs here even though it reads as a synchronous tool: every bash
// call is auto-background-eligible (pkg/execpool sets AutoBackground for
// `tool == "bash"`), and a command still running at its own timeout is
// promoted to a job that reports back later. A preset whose allowlist keeps
// bash but drops bash_start and agent_spawn is therefore a child that waits,
// and an earlier gate of "agent_spawn or bash_start" told it nothing.
//
// pymodule_start and the agent_* verbs are here for the same reason: each can
// put work in flight whose settlement arrives as a message. Naming a tool the
// child does not have is the failure mode this list prevents — the section is
// emitted when ANY of them survives the allowlist.
var waitTools = []string{
	(tools.BashBlueprint{}).Name(),
	(tools.BashStartBlueprint{}).Name(),
	(tools.AgentSpawnBlueprint{}).Name(),
	(tools.AgentViewBlueprint{}).Name(),
	(tools.AgentSendBlueprint{}).Name(),
	(tools.PyModuleStartBlueprint{}).Name(),
	(tools.ScheduleWakeupBlueprint{}).Name(),
	(tools.TaskListBlueprint{}).Name(),
}

// canWait reports whether the child has any tool that can leave work running.
// A child with none — a read/edit-only reviewer, say — has nothing to wait on,
// and the section would be tokens spent conveying nothing.
// canReport reports whether the child has the outcome verb its parent watches.
// A child without it (an interactive session's engine, a tool-less worker) is
// not told to report: naming a tool it does not have is worse than silence.
func canReport(registry *tools.Registry) bool {
	return registry.Retains((tools.AgentResultBlueprint{}).Name())
}

// recallGuidance reports whether the legacy recall nudge applies: an owned
// child whose active tools can search, expand and keep memories.
func recallGuidance(opts RuntimeOptions, registry *tools.Registry) bool {
	return !opts.SuppressRecallNudge && opts.OwnerUserID != "" &&
		registry.Retains((tools.MemoryGetBlueprint{}).Name()) &&
		registry.Retains((tools.MemoryPutBlueprint{}).Name()) &&
		registry.Retains((tools.RecallBlueprint{}).Name()) &&
		registry.Retains((tools.RecallContextBlueprint{}).Name())
}

// copyBuiltins makes registry hold exactly the built-in tools full carries that
// opts allows: the selected ones are copied in, the rest removed. full keeps
// every materialized built-in tool, so an operator's edit can add one back.
func copyBuiltins(registry, full *tools.Registry, opts RuntimeOptions) {
	for _, d := range full.Definitions() {
		if opts.AllowsBuiltin(d.Name) {
			registry.CopyEntry(full, d.Name)
		} else {
			registry.Remove(d.Name)
		}
	}
}

// missingBuiltins returns the allowlist entries full has no materialized tool
// for, sorted, so the operator is told about a name that will do nothing.
func missingBuiltins(full *tools.Registry, toolsList string) []string {
	seen := make(map[string]bool)
	var missing []string
	for _, name := range tools.CanonicalNames(splitToolList(toolsList)) {
		if seen[name] || full.Retains(name) {
			continue
		}
		seen[name] = true
		missing = append(missing, name)
	}
	sort.Strings(missing)
	return missing
}

func canWait(registry *tools.Registry) bool {
	for _, name := range waitTools {
		if registry.Retains(name) {
			return true
		}
	}
	return false
}

// childEnv joins the serving process's environment with one child's
// forwarded environment (RuntimeOptions.Env): the process env is the base,
// the forwarded map overlays it (forwarded wins per key), and the result
// rides exec.Cmd per spawn via ToolOpts.Env — never os.Setenv. The
// difference matters because a long-lived process hosts MANY children: a
// process global would make the last spawner win on every duplicated
// variable, leak one child's forwarded variables into another child's
// subprocesses, and silently replace what the operator's environment files
// deliberately set. Pure so tests can pin the join without an engine.
func childEnv(base []string, forwarded map[string]string) []string {
	return tools.MergeEnv(base, envSlice(forwarded))
}

// envSlice renders a forwarded-env map as an environ slice in KEY order.
// Deterministic because the map feeds exec.Cmd.Environ where duplicates are
// resolved last-wins and the operator reading a child's environment should
// not see the join order flatter with Go's map iteration.
func envSlice(env map[string]string) []string {
	if len(env) == 0 {
		return nil
	}
	keys := make([]string, 0, len(env))
	for k := range env {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := make([]string, 0, len(keys))
	for _, k := range keys {
		out = append(out, k+"="+env[k])
	}
	return out
}

// BuildRuntime assembles the tool registry, skills, MCP connections, and the
// Engine. The returned shutdown func releases MCP connections and engine
// resources; call it exactly once.
//
// MCPConfig is required to exist when non-empty. The "silently skip an absent
// defaulted <cwd>/.mcp.json" rule lives in the caller, which passes an empty
// MCPConfig in that case — keeping the policy decision where the default is
// computed rather than duplicating it here.
func BuildRuntime(ctx context.Context, fe *Frontend, opts RuntimeOptions) (*Engine, func(), error) {
	if !filepath.IsAbs(opts.Cwd) {
		return nil, nil, fmt.Errorf("runtime: cwd must be absolute: %q", opts.Cwd)
	}

	if err := checkRipgrep(); err != nil {
		return nil, nil, err
	}
	if err := checkRTK(tools.ParseRTKMode(opts.RTK)); err != nil {
		return nil, nil, err
	}

	// An operator's stored selection is the spawn's choice replaced before
	// anything is resolved or materialized, so skills discovery and the
	// allowlist both see it.
	baseOpts := opts
	initialSel := Selection{}
	if opts.Selection != nil {
		initialSel = opts.Selection()
	}
	opts = opts.WithSelection(initialSel)

	// Build THIS child's environment for the subprocesses its tools spawn
	// (bash, rtk, pymodule_run, stdio MCP servers, language servers): the
	// serving process's environment as the base, the caller's forwarded env
	// (RuntimeOptions.Env — the daemon env < forwarded env precedence
	// agent_runtime.go documents) overlaid on top. The merge rides each
	// exec.Cmd via ToolOpts.Env instead of os.Setenv, and that difference is
	// the point: a long-lived process hosts MANY children, and a process
	// global would make the last spawner win on every duplicated variable,
	// leak one child's forwarded variables into another child's subprocesses
	// (nothing un-applies them), and silently replace what the operator's
	// environment files deliberately set. Per-Command env keeps each child's
	// view independent and the process's own environment untouched.
	mergedEnv := tools.AgentEnv(childEnv(os.Environ(), opts.Env), opts.Ref)

	spillDir := opts.SpillDir
	if spillDir == "" {
		ref := opts.Ref
		if ref == "" {
			ref = "standalone"
		}
		spillDir = paths.SpillDir(ref)
	}
	outputPolicy := tools.OutputPolicy{SpillDir: spillDir}

	contextFiles, discovered, err := resolveContent(opts)
	if err != nil {
		return nil, nil, err
	}

	// One FileTracker for every tool, including the LSP mutation path: the
	// read-before-edit invariant and the per-path locks are only meaningful
	// if all writers share the same instance.
	fileTracker := tools.NewFileTracker()

	lspShutdown := func() {}
	var lspClient tools.LSPClient
	var lspNotifier tools.FileChangeNotifier

	// Only a process that is its own workspace can reach these. With a remote
	// executor the lsp_* tools are proxied and executorProxy.Execute never
	// touches opts.LSP; with no executor they are not registered at all. The
	// cost of building it anyway is an exec.LookPath per configured server, per
	// child, for a manager nothing can call.
	if wantsLSP(opts) {
		var lspCfg lsp.Config
		lspCfg.Servers = make(map[string]lsp.ServerConfig)
		if opts.LSPConfig != "" {
			if _, err := os.Stat(opts.LSPConfig); err != nil {
				return nil, nil, fmt.Errorf("runtime: lsp config %s: %w", opts.LSPConfig, err)
			}
			var err error
			lspCfg, err = lsp.LoadConfig(opts.LSPConfig)
			if err != nil {
				return nil, nil, fmt.Errorf("runtime: load lsp config %s: %w", opts.LSPConfig, err)
			}
		} else if !opts.NoLSP {
			lspCfg = lsp.AutoDetect()
			if len(lspCfg.Servers) > 0 {
				names := make([]string, 0, len(lspCfg.Servers))
				for n := range lspCfg.Servers {
					names = append(names, n)
				}
				slog.Info("runtime: auto-detected language servers on PATH", "servers", names)
			}
		}

		if len(lspCfg.Servers) > 0 {
			lspMgr := lsp.NewManager(lspCfg, opts.Cwd, mergedEnv)
			// A config naming a server that is not installed (or an empty
			// {"servers":{}}) would otherwise put eight tools in tools[] that can
			// only fail with `executable file not found in $PATH`, burning a turn
			// every time the model reaches for one.
			if lspMgr.HasInstalledServer() {
				lspShutdown = func() { lspMgr.Shutdown(context.Background()) }
				lspClient = lspadapter.New(lspMgr, fileTracker)
				lspNotifier = lspMgr
			} else {
				slog.Warn("runtime: no configured language server found on PATH; lsp tools disabled",
					"config", opts.LSPConfig)
			}
		}
	}

	// opts.Tasks wins over the built default: the daemon hands down the store
	// that publishes tasks_changed on this child's bus, and a second ledger
	// beside it would take the writes and stay silent. See RuntimeOptions.Tasks.
	taskStore := opts.Tasks
	if taskStore == nil {
		taskStore = tasks.NewMemoryStore()
		if opts.Pool != nil {
			taskStore = tasksdb.NewPostgresStore(opts.Pool)
		}
	}

	toolOpts := tools.ToolOpts{
		Env:                mergedEnv,
		Cwd:                opts.Cwd,
		FileTracker:        fileTracker,
		OutputPolicy:       outputPolicy,
		Skills:             discovered,
		RTK:                tools.ParseRTKMode(opts.RTK),
		Web:                opts.ToolsWeb,
		LSP:                lspClient,
		FileChanged:        lspNotifier,
		Tasks:              taskStore,
		OwnerUserID:        opts.OwnerUserID,
		ChildID:            opts.Ref,
		Agents:             opts.Agents,
		Sandboxes:          opts.Sandboxes,
		ExecutorInstaller:  opts.ExecutorInstaller,
		Executors:          opts.Executors,
		Parent:             opts.Parent,
		TopLevel:           opts.TopLevel,
		Schedules:          opts.Schedules,
		Quota:              opts.Quota,
		Conversations:      opts.Conversations,
		PyModules:          opts.PyModules,
		PyModulesInventory: opts.PyModulesInventory,
		Presets:            opts.Presets,
		HideProviderKeys:   true,
		Questions:          opts.Questions,
		Operator:           opts.Operator,
		Recall:             opts.Recall,
		Watches:            opts.Watches,
		Executor:           opts.Executor,
		ExecutorTools:      tools.ServedSet(opts.ExecutorTools),
		Secrets:            opts.Secrets,
		Scrub:              opts.Scrub,
		RemoteSkillBody:    opts.RemoteSkillBody,
		InlineSkillBody:    opts.InlineSkillBody,
		Pins:               opts.Pins,
		Context:            opts.Context,
		Compact:            opts.Compact,
		Notices:            opts.Notices,
	}
	// A process that is its own workspace satisfies the executor rule with a
	// real in-process client rather than an exemption. Build it here, where the
	// opts it materializes from are the same ones the main registry uses, so
	// the two can never drift apart.
	if opts.InProcessWorkspace && toolOpts.Executor == nil {
		exec, served := tools.NewInProcessExecutor(toolOpts)
		toolOpts.Executor = exec
		toolOpts.ExecutorTools = served
	}
	// full keeps every materialized built-in tool so an operator's edit can
	// add one the spawn's allowlist left out; the active registry holds only
	// the tools the selection allows.
	full := tools.DefaultBlueprint.MaterializeAll(toolOpts)
	// The owner's scrub set for text a tool PANICS with: the registry logs that
	// value and hands it to the model as the failed result. It rides here rather
	// than through ToolOpts because MaterializeAll builds the Registry and the
	// panic is recovered by the Registry, not by any one tool.
	full.SetScrub(opts.Scrub)
	registry := full.CloneEmpty()
	registry.SetScrub(opts.Scrub)

	// Built-in tool selection, applied BEFORE the MCP block below so MCP tools
	// registered afterwards are never filtered: MCP stays governed by
	// --mcp-servers/--no-mcp. Warn rather than fail on unknown names: a tool
	// can legitimately decline for these opts (e.g. skill with zero skills),
	// so a missing name is not proof of a typo.
	copyBuiltins(registry, full, opts)
	if !opts.NoBuiltinTools && opts.Tools != "" {
		if missing := missingBuiltins(full, opts.Tools); len(missing) > 0 {
			slog.Warn("runtime: tool allowlist names tools this agent does not have",
				"missing", missing)
		}
	}

	// The pre-fill's INTERNAL reader: a second registry over the same
	// toolOpts, retained to read+glob, materialized BEFORE the model's
	// allowlist above could strip it — the allowlist filters `registry` only,
	// so a tool-less child keeps a working reader while offering the model
	// nothing. Same MaterializeAll rules as the model's tools: no executor
	// means no workspace tools (the engine refuses the pre-fill at worker
	// start), and a served set without read drops the routed read. Warn on a
	// missing name here rather than fail: runPrefill's
	// prefillToolsAvailable names the missing internal tool at worker start,
	// and the common cause (a spawn that asked for a pre-fill with no
	// workspace to read from) is a shaping mistake the error there explains.
	var prefillTools agentloop.ToolSet
	if len(opts.Prefill) > 0 {
		switch {
		case opts.PrefillTools != nil:
			prefillTools = opts.PrefillTools
		default:
			reader := tools.DefaultBlueprint.MaterializeAll(toolOpts)
			reader.SetScrub(opts.Scrub)
			if missing := reader.Retain([]string{"read", "Glob"}); len(missing) > 0 {
				slog.Warn("runtime: pre-fill reader is missing tools; reads cannot run",
					"missing", missing)
			}
			prefillTools = reader
		}
	}

	var mcpSet *tools.MCPSet
	var mcpServers func(ctx context.Context, env []string, sel Selection) ([]tools.MCPServer, []string)
	mcpShutdown := func() {}
	emitMCPWarnings := func(warnings []string) {
		if len(warnings) == 0 {
			return
		}
		if opts.MCPWarn != nil {
			opts.MCPWarn(warnings)
			return
		}
		for _, w := range warnings {
			slog.Warn("runtime: mcp", "warning", w)
		}
	}
	reloadMCP := func(runCtx context.Context, sel Selection) {
		if mcpSet == nil || mcpServers == nil {
			return
		}
		servers, sourceWarnings := mcpServers(runCtx, mergedEnv, sel)
		reloadWarnings := mcpSet.Reload(runCtx, servers)
		combined := append(append([]string(nil), sourceWarnings...), reloadWarnings...)
		emitMCPWarnings(combined)
	}
	switch {
	case opts.MCPSource != nil && !opts.NoMCP:
		mcpSet = tools.NewMCPSet(registry, outputPolicy, opts.Scrub)
		mcpShutdown = mcpSet.Close
		mcpServers = func(runCtx context.Context, env []string, sel Selection) ([]tools.MCPServer, []string) {
			return opts.MCPSource(runCtx, env, sel)
		}
		srcCtx, srcCancel := context.WithTimeout(ctx, 6*time.Second)
		reloadMCP(srcCtx, initialSel)
		srcCancel()
	case opts.MCPConfig != "" && !opts.NoMCP:
		if _, err := os.Stat(opts.MCPConfig); err != nil {
			return nil, nil, fmt.Errorf("runtime: mcp config %s: %w", opts.MCPConfig, err)
		}
		mcpCfg, err := tools.LoadMCPConfig(opts.MCPConfig)
		if err != nil {
			return nil, nil, fmt.Errorf("runtime: load mcp config %s: %w", opts.MCPConfig, err)
		}
		// Filter before connecting anything, so a restricted server is never
		// even attempted, not merely hidden after connecting.
		mcpCfg.MCPServers = filterMCPServers(mcpCfg.MCPServers, opts.MCPServers)
		servers := tools.MCPServersFromConfig(mcpCfg, mergedEnv, nil, nil)
		mcpSet = tools.NewMCPSet(registry, outputPolicy, opts.Scrub)
		mcpShutdown = mcpSet.Close
		mcpServers = func(context.Context, []string, Selection) ([]tools.MCPServer, []string) { return servers, nil }
		srcCtx, srcCancel := context.WithTimeout(ctx, 6*time.Second)
		reloadMCP(srcCtx, initialSel)
		srcCancel()
	}

	// The listed snapshot is taken once the launch tools exist; an edit and a
	// rebuild each retake it.
	toolbox := tools.NewToolbox(registry)
	toolbox.Relist()
	editor := &toolEditor{
		full:       full,
		registry:   registry,
		toolbox:    toolbox,
		baseOpts:   baseOpts,
		toolOpts:   toolOpts,
		mcpSet:     mcpSet,
		mcpServers: mcpServers,
		mergedEnv:  mergedEnv,
		warn:       emitMCPWarnings,
		applied:    initialSel,
		opts:       opts,
		discovered: discovered,
	}
	cfg := Config{
		Model:                  opts.Model,
		ThinkingBudget:         opts.ThinkingBudget,
		MaxOutputTokens:        opts.MaxOutputTokens,
		SystemPromptOverride:   opts.SystemPromptOverride,
		AppendSystemPrompt:     opts.AppendSystemPrompt,
		MemoryBlock:            opts.MemoryBlock,
		PinsOperator:           opts.PinsOperatorBlock,
		PinsAgent:              opts.PinsAgentBlock,
		CommitCompaction:       opts.CommitCompaction,
		ContextWindow:          opts.ContextWindow,
		LongPromptCache:        opts.LongPromptCache,
		Prefill:                opts.Prefill,
		PrefillTools:           prefillTools,
		ContextFiles:           contextFiles,
		SkillsInventory:        skills.SkillsInventory(discovered),
		Recall:                 recallGuidance(opts, registry),
		Wait:                   canWait(registry),
		Outcome:                canReport(registry) && !opts.TopLevel,
		Questions:              opts.Questions != nil,
		CompactGuidance:        opts.Compact != nil && registry.Retains((tools.CompactBlueprint{}).Name()),
		Cwd:                    opts.Cwd,
		TimeZone:               opts.TimeZone,
		Workspace:              opts.Workspace,
		Ref:                    opts.Ref,
		Name:                   opts.Name,
		OwnerUserID:            opts.OwnerUserID,
		FakeTurns:              opts.FakeTurns,
		Providers:              opts.Providers,
		APIKeyOverride:         opts.APIKeyOverride,
		KeySource:              opts.KeySource,
		Routing:                opts.Routing,
		ForkFromNodeID:         opts.ForkFromNodeID,
		RoutingSource:          opts.RoutingSource,
		ProviderSenders:        opts.ProviderSenders,
		Catalog:                opts.Catalog,
		ConvStore:              opts.ConvStore,
		UsageWrite:             opts.UsageWrite,
		LLMErrors:              opts.LLMErrors,
		Batcher:                opts.Batcher,
		ProviderGuard:          opts.ProviderGuard,
		TracerProvider:         opts.TracerProvider,
		SpanParent:             opts.SpanParent,
		Pool:                   opts.Pool,
		Tools:                  toolbox,
		AutoResume:             opts.AutoResume,
		OnConversationResolved: opts.OnConversationResolved,
		OnFatal:                opts.OnFatal,
		NativeSink:             opts.NativeSink,
		OnConsumed:             opts.OnConsumed,
		OnTurnEnded:            opts.OnTurnEnded,
		RawTrace:               opts.RawTrace,
		MaxCost:                opts.MaxCost,
		CurrentMaxCost:         opts.CurrentMaxCost,
		Halted:                 opts.Halted,
	}

	// A fresh root already breaks the cached prefix. Rebuild workspace
	// sections and live pins, retaining the other launch-time sections.
	cfg.RefreshSystemPrompt = func(refreshCtx context.Context) (llm.PreparedSystemPrompt, error) {
		// A rebuild follows the selection last APPLIED, never a newer stored
		// one: an edit made during a turn waits for that turn to end.
		appliedOpts := editor.opts
		resolved, err := resolveFreshContent(refreshCtx, appliedOpts)
		if err != nil {
			return llm.PreparedSystemPrompt{}, err
		}
		fresh := cfg
		var generation string
		if opts.RenderPins != nil {
			fresh.PinsOperator, fresh.PinsAgent, generation, err = opts.RenderPins(refreshCtx)
			if err != nil {
				return llm.PreparedSystemPrompt{}, fmt.Errorf("render pins: %w", err)
			}
		}
		fresh.ContextFiles = resolved.contextFiles
		fresh.SkillsInventory = skills.SkillsInventory(resolved.skills)
		// Sections that name tools follow the active registry an edit may have
		// changed.
		fresh.Recall = recallGuidance(appliedOpts, registry)
		fresh.Wait = canWait(registry)
		fresh.Outcome = canReport(registry) && !opts.TopLevel
		fresh.CompactGuidance = appliedOpts.Compact != nil && registry.Retains((tools.CompactBlueprint{}).Name())
		return llm.PreparedSystemPrompt{
			Text: BuildSystemPrompt(fresh.systemPromptConfig()),
			OnInstalled: func() {
				// Only an installed rebuild becomes the editor's cached project
				// tier: a failed one changes nothing.
				editor.adoptProjectTier(resolved.projectTier, resolved.remoteSkills)
				editor.installRebuild(resolved.skills)
				if generation != "" && opts.OnSystemInstalled != nil {
					opts.OnSystemInstalled(generation)
				}
			},
		}, nil
	}
	cfg.ApplyToolEdit = editor.apply

	eng, engShutdown, err := cfg.BuildEngine(ctx, fe)
	if err != nil {
		lspShutdown()
		mcpShutdown()
		return nil, nil, fmt.Errorf("runtime: build engine: %w", err)
	}
	return eng, func() {
		lspShutdown()
		mcpShutdown()
		engShutdown()
	}, nil
}
