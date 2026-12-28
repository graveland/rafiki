// Package tools implements fundi's native agent tool layer: a Registry that
// satisfies rafiki's agentloop.ToolSet, and the core file-manipulation tools
// (read, write, edit, glob, grep) the model calls through it.
package tools

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"runtime/debug"
	"sort"
	"strings"
	"sync"
	"time"

	"go.graveland.dev/rafiki/pkg/msg"
	skillspkg "go.graveland.dev/rafiki/pkg/skills"
	"go.graveland.dev/rafiki/pkg/tasks"
	"go.graveland.dev/rafiki/pkg/toolmeta"
)

// ToolInput is the raw JSON input a tool receives from the model. It is a
// named type wrapping json.RawMessage so the tool interface is
// self-documenting.
type ToolInput json.RawMessage

// Unmarshal decodes this input into v using encoding/json.
func (i ToolInput) Unmarshal(v any) error {
	return json.Unmarshal(json.RawMessage(i), v)
}

// ContentBlock is one piece of a tool result: a text block or an image block.
type ContentBlock interface{ isContentBlock() }

// TextBlock is a plain-text content block.
type TextBlock struct{ Text string }

func (TextBlock) isContentBlock() {}

// ImageBlock is an image content block — what `read` returns for a PNG. Data
// is the raw bytes; the base64 encoding happens at the transport boundary.
type ImageBlock struct {
	MediaType string
	Data      []byte
}

func (ImageBlock) isContentBlock() {}

// ToolResult is what a tool hands back to the model. Text carries the common
// case; Blocks, when set, takes precedence over Text and is how a tool returns
// an image alongside its text.
type ToolResult struct {
	Text        string
	Blocks      []ContentBlock
	PromotedJob string
	EndTurn     bool
}

// IsEmpty reports whether this result carries no text.
func (r ToolResult) IsEmpty() bool { return r.Text == "" }

// NewTextResult builds a ToolResult from a plain string.
func NewTextResult(s string) ToolResult { return ToolResult{Text: s} }

// NewErrorResult builds a ToolResult from an error value's message.
func NewErrorResult(err error) ToolResult {
	if err == nil {
		return ToolResult{}
	}
	return ToolResult{Text: err.Error()}
}

// ContentBlocks normalizes a result into blocks. A result with explicit
// Blocks yields those; otherwise a non-empty Text yields one TextBlock;
// an empty result yields none.
func (r ToolResult) ContentBlocks() []ContentBlock {
	if len(r.Blocks) > 0 {
		return r.Blocks
	}
	if r.Text == "" {
		return nil
	}
	return []ContentBlock{TextBlock{Text: r.Text}}
}

// toToolmeta flattens a ToolResult into the loop-facing toolmeta.Result: text
// concatenated, images collected. It is the one place a tool result crosses
// into the shape the agent loop — and through it the model request, the
// persisted message row, and the event log — actually carries.
func (r ToolResult) toToolmeta() toolmeta.Result {
	out := toolmeta.Result{PromotedJob: r.PromotedJob, EndTurn: r.EndTurn}
	var images []toolmeta.Image
	for _, b := range r.ContentBlocks() {
		switch v := b.(type) {
		case TextBlock:
			out.Text += v.Text
		case ImageBlock:
			images = append(images, toolmeta.Image{MediaType: v.MediaType, Data: v.Data})
		}
	}
	out.Images = images
	return out
}

// Tool is the interface every agent tool implements. A tool value that
// implements the full interface can be registered on a Registry.
type Tool interface {
	Name() string
	Description() string
	InputSchema() Schema
	Execute(ctx context.Context, input ToolInput) (ToolResult, error)
}

// RTKMode controls whether the bash tool routes commands through rtk, a
// CLI proxy that compresses dev-command output. Phase 2 supplies the
// command mapping; this type is the switch.
type RTKMode string

const (
	// RTKAuto uses rtk when it is installed and the command maps to a
	// known rtk subcommand, and runs bash directly otherwise.
	RTKAuto RTKMode = "auto"
	// RTKOn behaves like RTKAuto but makes a missing rtk a startup error.
	RTKOn RTKMode = "on"
	// RTKOff never invokes rtk.
	RTKOff RTKMode = "off"
)

// ParseRTKMode maps a config value to a mode, defaulting to RTKAuto for
// empty or unrecognised input: an unreadable setting must not disable a
// tool outright.
func ParseRTKMode(s string) RTKMode {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "on":
		return RTKOn
	case "off":
		return RTKOff
	default:
		return RTKAuto
	}
}

// LSPDiagnostic is a diagnostic message from a language server, translated
// from the LSP protocol into tool-agnostic fields.
type LSPDiagnostic struct {
	Path     string
	Line     int    // 0-based
	Column   int    // 0-based
	Severity string // "error", "warning", "info", "hint"
	Message  string
}

// LSPLocation is a file location returned by navigation operations.
type LSPLocation struct {
	URI  string
	Line int // 0-based
	Col  int // 0-based
	// Name and Kind are set for symbol results. Without them lsp_symbols
	// rendered every hit as a bare "  :3:6" — no name, no kind, and for
	// document symbols no path either — which made the tool useless in its
	// primary mode.
	Name string
	Kind string
	// EndLine and EndCol are the 0-based END of the symbol's full range, set
	// for document-symbol results only. lsp_replace_symbol needs the whole
	// symbol span, not just its start; a client that leaves them zero yields a
	// zero-width range the tool widens to the start line rather than
	// mis-editing.
	EndLine int
	EndCol  int
}

// FileChangeNotifier is told when a tool has written to a file, so a
// language server's view of the workspace can be kept in sync.
//
// Without this the navigation tools answer from whatever the server last
// parsed: after the edit tool inserts lines, lsp_definition either errors
// with "line number N out of range" or — when the line count is unchanged,
// as in a rename or a constant change — returns a confidently wrong
// location with no error at all.
type FileChangeNotifier interface {
	NotifyChange(ctx context.Context, path string) error
}

// LSPCallHierarchyItem is a node in the call graph.
type LSPCallHierarchyItem struct {
	Name string
	URI  string
	Line int
	Col  int
}

// LSPClient is the interface the LSP tools use to talk to language servers.
// It is satisfied by *lsp.Manager from the lsp package, keeping the tools
// package free of direct LSP protocol types.
type LSPClient interface {
	// Diagnostics returns cached diagnostics for a file, or nil when no
	// language server handles it. The caller should first ensure the file
	// is open (DidOpen) so the server has processed it.
	Diagnostics(ctx context.Context, path string) ([]LSPDiagnostic, error)

	// DidOpen notifies the language server that a file has been opened.
	DidOpen(ctx context.Context, path, content string) error

	// DidChange notifies the server that a file's content changed.
	DidChange(ctx context.Context, path, content string) error

	// WaitForDiagnostics blocks until new diagnostics arrive after the
	// given start version, or the timeout expires.
	WaitForDiagnostics(ctx context.Context, path string, timeoutSec int) error

	// --- navigation ---

	// Definition returns the definition location(s) for the symbol at
	// the given 0-based line and column.
	Definition(ctx context.Context, path string, line, col int) ([]LSPLocation, error)

	// References returns all reference locations for the symbol.
	References(ctx context.Context, path string, line, col int) ([]LSPLocation, error)

	// DocumentSymbols returns the symbol outline for a file.
	DocumentSymbols(ctx context.Context, path string) ([]LSPLocation, error)

	// WorkspaceSymbols searches the workspace by name.
	WorkspaceSymbols(ctx context.Context, query string) ([]LSPLocation, error)

	// PrepareCallHierarchy resolves a call hierarchy item at the given position.
	PrepareCallHierarchy(ctx context.Context, path string, line, col int) ([]LSPCallHierarchyItem, error)

	// IncomingCalls returns callers of the given call hierarchy item.
	IncomingCalls(ctx context.Context, item LSPCallHierarchyItem) ([]LSPCallHierarchyItem, error)

	// OutgoingCalls returns callees of the given call hierarchy item.
	OutgoingCalls(ctx context.Context, item LSPCallHierarchyItem) ([]LSPCallHierarchyItem, error)

	// --- mutation ---

	// Rename renames the symbol at the given position across the workspace.
	// It returns the list of files that were modified.
	Rename(ctx context.Context, path string, line, col int, newName string) ([]string, error)

	// Restart restarts the language server for the given path.
	Restart(ctx context.Context, path string) error
}

// ToolOpts carries the per-agent runtime state a Materializer needs to
// build a concrete Tool from a blueprint that carries only its static
// metadata (name, description, input schema).
type ToolOpts struct {
	Cwd          string
	FileTracker  *FileTracker
	OutputPolicy OutputPolicy

	// Env is the environment subprocess-spawning tools run children under:
	// bash (and its rtk rewrites), pymodule_run, and the stdio MCP servers
	// this registry itself connects to. Each spawn sets cmd.Env to exactly
	// this slice; nil means inherit the process environment, which is what a
	// bare ToolOpts{} — every test constructing one, and any caller that has
	// not thought about environments — gets.
	//
	// The point of setting it is PINNING: a long-lived process serving many
	// children builds this once, at startup, after its environment files are
	// applied — so a variable the environment files deliberately set (the
	// executor's executor-overrides.env beats the service manager's PATH)
	// keeps winning over anything that later mutates the process environment,
	// and children of different callers cannot see each other's forwarded
	// variables. See cmd/rafiki/cmd_executor_serve.go's loadExecutorEnv for
	// the executor-side construction.
	Env []string

	// Backgrounder lets bash hand a long command off as a job (executor only).
	Backgrounder Backgrounder

	// BashPromoteAfter overrides how long a bash call blocks before moving to
	// the background. Zero means the BashPromoteAfter constant; only tests set
	// it, because the real value is deliberately not an argument.
	BashPromoteAfter time.Duration

	Skills []skillspkg.SkillMeta
	// InlineSkillBody fetches a database-backed skill's body on the turn the
	// model asks for it, keyed by the meta the inventory was built from — its
	// ID names the row, which is what makes a name shadowed in a higher layer
	// resolve to the row this child was actually offered.
	//
	// dir is non-empty when the skill has supporting files this agent can
	// read: the daemon materializes them onto its executor and hands back the
	// directory. Empty means the body stands alone, either because the skill
	// has no files or because there is no machine to put them on (the body
	// says so itself).
	//
	// nil means no inline skill can be served — which is correct when the
	// daemon has no skills store.
	InlineSkillBody func(ctx context.Context, s skillspkg.SkillMeta) (body, dir string, err error)
	RTK             RTKMode
	Web             bool

	// HTTPClient, when non-nil, is used for outbound HTTP requests.
	// nil means the tool creates its own client with SSRF protection.
	// Set by tests that provide an httptest server on loopback.
	HTTPClient *http.Client

	// LSP, when non-nil, provides access to language server diagnostics
	// and document sync. nil means LSP tools decline to materialize.
	LSP LSPClient

	// FileChanged, when non-nil, is notified after edit/write modify a
	// file so a language server can re-read it. nil disables the
	// notification, which is correct when no LSP server is configured.
	FileChanged FileChangeNotifier

	// Tasks backs task_* tools. The tools stay declared when no ledger can be
	// bound, so invoking one can explain why it cannot run.
	Tasks tasks.Store
	// TaskUserAssignee is the server-derived user attribution for claims without a child ID.
	TaskUserAssignee string
	// OwnerUserID is the owner of the caller's own task ledger.
	OwnerUserID string
	// ChildID is the caller's daemon child id, if it has one.
	ChildID string

	// Executor, when non-nil, runs the filesystem and shell tools in a
	// separate process. nil means no workspace tier: the workspace tools are
	// not registered at all.
	Executor ExecutorClient

	// Secrets, when non-nil, resolves the names a bash call grants into that
	// call's environment. nil means a call that names secrets is refused: a
	// command run without the credential the model asked for fails in a way it
	// reads as a broken tool.
	//
	// Supplied by the daemon, bound to ONE child, from RuntimeOptions.Secrets
	// (a fundi child) or directly (the MCP face). A daemon with no executor
	// pool leaves it nil, and then there is no bash to use a name anyway.
	Secrets SecretResolver

	// Scrub hides the owner's secret values in text this package LOGS on a
	// tool's behalf: a recovered panic's value, a bash command's run error. It
	// reaches the Registry through Registry.SetScrub and the bash tool through
	// Materialize. nil is identity: a process with no owner (the standalone
	// runtime, every test) has nothing to hide.
	//
	// The call context cannot supply this: a tool's Execute carries a call id,
	// never an owner, and the owner lives on the runtime that built the opts.
	Scrub func(string) string

	// ClaudeShapedWorkspace, set only for a claude child in rafiki
	// workspace-tools mode, serves Read/Write/Edit/Bash in Claude Code's shape
	// and withholds read/write/edit/bash. A model offered both spellings of one
	// operation picks between them by guesswork, and the native spelling
	// carries fundi's own descriptions — which a claude child's prompt, its
	// permission rules and its --disallowedTools list were never written
	// against. See claude_shaped.go.
	ClaudeShapedWorkspace bool

	// ExecutorTools, when non-nil, is the exact set of tool names the configured
	// executor serves (its Describe.tools). nil means the set is unknown — the
	// legacy socket path, or a pool that has not reported Describe — and routing
	// is left unfiltered. A routed tool absent from a non-nil set is omitted from
	// the registry rather than proxied to an executor that will answer
	// "unknown tool".
	ExecutorTools map[string]bool

	// Agents, when non-nil, lets this agent spawn and steer its own
	// descendants. nil means the six agent_* tools decline to materialize —
	// the SkillBlueprint rule, not the Tasks rule: an agent with no spawner
	// has no subtree, and a spawn tool that can only answer "not configured"
	// costs a turn to learn nothing.
	//
	// The implementation is bound to ONE child at construction and takes no
	// caller identity in any method. That is deliberate: a self id passed as
	// an argument is a tool argument, and a tool argument is produced by an
	// LLM that can be prompt-injected into naming somebody else.
	Agents AgentSpawner

	// Sandboxes, when non-nil, gives this agent the sandbox_create/list/remove
	// and sandbox_sync/sandbox_sync_repo tools. nil means the daemon has no
	// sandbox table (a DB-less daemon), so they all decline to materialize — the
	// same nil-means-decline rule as Agents. Like Agents it is bound to ONE
	// caller at construction and takes no caller identity in any method: the
	// daemon closes over the child id and the owner's NON-admin identity, so a
	// tool argument can never name a different owner or act as an operator.
	Sandboxes SandboxManager

	// ExecutorInstaller, when non-nil, gives this agent executor_install and
	// executor_uninstall — putting a rafiki executor on a machine reachable
	// over ssh from one of the caller's own executors, and taking it away
	// again. nil means the daemon has no install recipe table (a DB-less
	// daemon), so both decline — the same nil-means-decline rule as Sandboxes.
	// Like Sandboxes it is bound to ONE caller at construction and takes no
	// caller identity in any method: the daemon closes over the caller's child
	// id and owner, so a launcher named in an argument can only narrow which of
	// the caller's machines runs the ssh.
	ExecutorInstaller ExecutorInstaller

	// Executors, when non-nil, gives this agent executor_list — the health and
	// provenance of the executors the bound caller may inspect: for a child, its
	// own lineage's installs plus the machine it runs on; for a human, its
	// owner's fleet. nil means the daemon has no executor store (a DB-less
	// daemon), so the tool declines — the same nil-means-decline rule as
	// Sandboxes. Kept SEPARATE from ExecutorInstaller because a listing needs no
	// launch recipe: a daemon that can answer one may not be able to answer the
	// other. Bound to ONE caller at construction; see ExecutorLister.
	Executors ExecutorLister

	// Parent, when non-nil, gives this caller agent_report and agent_result.
	Parent ParentReporter

	// TopLevel marks the calling agent as having no parent in the agent tree
	// (spawned by an operator or an MCP client). agent_result still
	// materializes for it — as an optional verdict channel clients surface —
	// but its description is the top-level one rather than the parent-framed
	// one, which promises a notification no parent will ever receive.
	TopLevel bool

	// Schedules backs CronCreate/CronDelete/CronList/ScheduleWakeup, bound
	// to this agent's own child id by the daemon. Nil declines all four.
	Schedules ScheduleManager

	// RemoteSkillBody fetches a skill body from the child's executor. nil when
	// the child has no executor, in which case no SkillMeta carries Remote.
	//
	// A function rather than an interface: it is one call, and the tool layer
	// has no business knowing what an executor is.
	RemoteSkillBody func(ctx context.Context, name string) (body, dir string, err error)

	// ExecutorAnnotator, when non-nil, enables the executor_annotate tool
	// for agents running on a remote executor. nil means the tool declines
	// to materialize (agent is running in-process, nothing to annotate).
	ExecutorAnnotator ExecutorAnnotator

	// Quota, when non-nil, gives this agent the quota_status tool -- its own
	// captured Anthropic subscription rate-limit snapshot, so it can inform a
	// spawn or model choice (e.g. prefer OpenRouter once utilization is high)
	// without a human in the loop. nil means no quota source is configured
	// (a DB-less daemon); the tool also declines when Agents is nil, since
	// its whole purpose is informing a spawn decision an agent with no
	// subtree has no use for.
	Quota QuotaReader

	// Conversations, when non-nil, gives this agent the conversation_search,
	// conversation_list, conversation_export and conversation_query tools --
	// reads over its OWN conversation history. nil means no
	// conversation-insights source is configured (a DB-less daemon), matching
	// Quota's degrade rule.
	Conversations ConversationReader

	// PyModules, when non-nil, gives this agent the pymodule_put and
	// pymodule_get tools -- saving a reusable Python snippet to, and
	// fetching a saved one back from, its own owner-scoped store. nil
	// means no pymodule store is configured (a DB-less daemon), same
	// nil-means-decline rule as Quota/Conversations. Bound to ONE owner at
	// construction, same reasoning as Agents/ConversationReader: no method
	// takes a caller-supplied identity, so a tool argument can never name a
	// different owner.
	PyModules PyModuleStore

	// PyModulesInventory, when non-nil, renders the calling child's saved
	// pymodule names and descriptions as the body of the dynamic
	// "rafiki:python-modules" skill. A function rather than exposing the
	// store directly to skillTool: skill.go has no business knowing what a
	// pymodule record looks like, only that calling this produces text.
	// nil means no pymodule store is configured.
	PyModulesInventory func(ctx context.Context) (string, error)

	// PyModuleList, when non-nil, gives this caller the pymodule_list tool on
	// the MCP face -- fundi never sets this field; it renders the same
	// inventory as a dynamic skill instead (PyModulesInventory above). nil
	// means decline, same rule as PyModules.
	PyModuleList PyModuleLister

	// PyModuleExecutor, when non-nil, gives an MCP-connected claude child the
	// pymodule_run tool, proxied to that child's own bound executor. nil
	// means either this daemon has no executor pool at all, or this
	// particular caller has no live executor binding -- see mcp_face.go's
	// getServer for which. Never set by fundi: fundi's own pymodule_run
	// executes via its own tiered tool-routing and does not use this field.
	PyModuleExecutor PyModuleExecutor

	// PyModuleStarter, when non-nil, gives an MCP-connected child the
	// pymodule_start tool -- the same AgentSpawner the face already bound
	// for agent_spawn, re-exposed under the pymodule family's delegate-verb
	// gate so the tool appears exactly where pymodule_run does (a child
	// whose own row carries a live executor binding; the interactive human
	// uses `rafiki create --kind script`). nil means decline, same rule as
	// PyModuleExecutor. Never set by fundi: the registry surfaces
	// pymodule_start through Agents, like agent_spawn.
	PyModuleStarter AgentSpawner

	// Presets, when non-nil, gives this agent the preset_list/get/put/delete
	// tools over its owner's preset store -- reading, and (only on request)
	// writing, the operator's seat policy. nil declines the preset_* tools,
	// same nil-means-decline rule as PyModules. Bound to ONE owner at
	// construction (and to the agent's child id as write attribution), so no
	// tool argument can ever name a different owner.
	Presets PresetStore

	// HideProviderKeys omits provider_keys from preset reads for an agent
	// caller. User credentials on the MCP face still see key names.
	HideProviderKeys bool

	// Questions, when non-nil, gives this agent the question_create,
	// question_update, question_withdraw, question_reply, question_list and
	// question_get tools -- asking the operator a question and reading the
	// answer back. nil declines all six: a child that may not ask (parented,
	// script, native or ownerless) is offered no way to ask, which is the
	// SkillBlueprint rule rather than the Tasks rule. Bound to ONE child at
	// construction, so no tool argument can name a different asker or owner.
	Questions QuestionService

	// Operator, when non-nil, gives this agent the notify_operator tool. Nil
	// declines it, by the same rule as Questions.
	Operator OperatorNotifier

	// Recall, when non-nil, gives this agent the recall, recall_context and
	// memory_* tools -- search over the conversation history its credential
	// can see and over its own saved memories, plus putting, fetching and
	// deleting those memories. nil declines all six, same nil-means-decline
	// rule as Presets. Bound to ONE caller at construction (conversation scope
	// plus memory owner), so no tool argument can ever name a different owner.
	Recall RecallBinding

	// Watches binds memory watch tools to this child. Nil omits the tools.
	Watches WatchBinding

	// These services are bound to the calling child. A nil service omits its tools.
	Pins    PinService
	Context ContextService
	Compact CompactService

	// Notices reserves a notice for a successful nonterminal result at delivery.
	Notices toolmeta.NoticeSource
}

// ConversationIDKey is the context key for the conversation ID injected by the
// engine before each tool execution. Tools that need per-conversation persistence
// read it from ctx via ConversationIDFromContext. It is exported so the engine
// wrapper (pkg/fundi) can set it without importing this package.
type ConversationIDKey struct{}

// ConversationIDFromContext extracts the conversation ID set by the engine, or
// returns "" when none was set (in-memory conversation, tests).
func ConversationIDFromContext(ctx context.Context) string {
	if id, ok := ctx.Value(ConversationIDKey{}).(string); ok {
		return id
	}
	return ""
}

// Materializer is an optional extension of Tool that a blueprint implements
// when its concrete Execute needs runtime state. A blueprint with no such
// state is its own concrete tool and does not implement Materializer.
//
// Returning (nil, nil) declines the tool for these opts: MaterializeAll leaves
// it out of the Registry entirely. Use that instead of returning a tool that
// can only fail when opts lack what it needs.
type Materializer interface {
	Materialize(opts ToolOpts) (Tool, error)
}

// Registry is a name -> (definition, executor) map implementing rafiki's
// agentloop.ToolSet. The loop runs a tool batch concurrently (ergroup,
// concurrency limit 6), so every Registry method is safe to call from
// multiple goroutines at once.
type Registry struct {
	mu   sync.RWMutex
	defs map[string]msg.ToolDef
	fns  map[string]func(context.Context, json.RawMessage) (toolmeta.Result, error)
	// scrub hides the owner's secret values in text this registry logs on a
	// tool's behalf and in a result that carries a notice. Guarded by mu
	// because SetScrub runs at build time while
	// tool calls are already possible.
	scrub   func(string) string
	notices toolmeta.NoticeSource // immutable after construction
}

// NewRegistry returns an empty Registry.
func NewRegistry() *Registry {
	return newRegistry(ToolOpts{})
}

func newRegistry(opts ToolOpts) *Registry {
	return &Registry{
		scrub:   opts.Scrub,
		notices: opts.Notices,
		defs:    make(map[string]msg.ToolDef),
		fns:     make(map[string]func(context.Context, json.RawMessage) (toolmeta.Result, error)),
	}
}

// SetScrub installs the function that hides the owner's secret values in text
// this registry logs (a recovered panic's value). nil clears it, which is the
// right state for a process with no owner.
//
// A setter rather than a NewRegistry argument: the daemon builds the registry
// from ToolOpts via MaterializeAll, and a registry a caller assembles by hand
// (every test, the MCP face's materialized tools) must stay constructible with
// no extra argument.
func (r *Registry) SetScrub(f func(string) string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.scrub = f
}

// scrubText hides the owner's secret values in one string this registry is
// about to log. A nil scrub is identity.
func (r *Registry) scrubText(s string) string {
	r.mu.RLock()
	f := r.scrub
	r.mu.RUnlock()
	if f == nil {
		return s
	}
	return f(s)
}

// Register adds a Tool to the registry. The tool's native definition is
// built from its Name(), Description(), and InputSchema().JSON().
func (r *Registry) Register(t Tool) {
	def := BuildDef(t)
	r.mu.Lock()
	defer r.mu.Unlock()
	r.defs[def.Name] = def
	r.fns[def.Name] = func(ctx context.Context, input json.RawMessage) (toolmeta.Result, error) {
		result, err := t.Execute(ctx, ToolInput(input))
		if err != nil {
			return toolmeta.Result{}, err
		}
		return result.toToolmeta(), nil
	}
}

// Definitions returns every registered tool's definition, sorted by name.
// The sort is load-bearing, not cosmetic: Definitions backs the tools array
// sent on every turn, and a reordered array silently busts the Anthropic
// prompt-cache prefix (see rafiki's agentloop.ToolSet).
func (r *Registry) Definitions() []msg.ToolDef {
	r.mu.RLock()
	defer r.mu.RUnlock()
	names := make([]string, 0, len(r.defs))
	for name := range r.defs {
		names = append(names, name)
	}
	sort.Strings(names)
	out := make([]msg.ToolDef, 0, len(names))
	for _, name := range names {
		out = append(out, r.defs[name])
	}
	return out
}

// Retain drops every registered tool whose name is not in keep. A nil or
// empty keep drops everything. It returns the names in keep that were not
// registered, sorted, so a caller can report an allowlist naming a tool
// this agent does not have.
func (r *Registry) Retain(keep []string) (missing []string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	wanted := make(map[string]bool, len(keep))
	for _, name := range keep {
		wanted[name] = true
	}
	for name := range r.defs {
		if !wanted[name] {
			delete(r.defs, name)
			delete(r.fns, name)
		}
	}

	seen := make(map[string]bool, len(keep))
	for _, name := range keep {
		if _, ok := r.defs[name]; !ok && !seen[name] {
			seen[name] = true
			missing = append(missing, name)
		}
	}
	sort.Strings(missing)
	return missing
}

// Retains reports whether the named tool is currently registered, after any
// Retain filter. Callers use it to decide whether text that names a tool is
// worth emitting: a tool stripped by the allowlist must not be advertised.
func (r *Registry) Retains(name string) bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	_, ok := r.defs[name]
	return ok
}

// Swap replaces the named tools in one lock: remove is dropped and add is
// registered together, so a turn never sees half a dynamic tool set.
func (r *Registry) Swap(remove []string, add []Tool) {
	type entry struct {
		def msg.ToolDef
		fn  func(context.Context, json.RawMessage) (toolmeta.Result, error)
	}
	entries := make([]entry, 0, len(add))
	for _, t := range add {
		t := t
		def := BuildDef(t)
		entries = append(entries, entry{def: def, fn: func(ctx context.Context, input json.RawMessage) (toolmeta.Result, error) {
			result, err := t.Execute(ctx, ToolInput(input))
			if err != nil {
				return toolmeta.Result{}, err
			}
			return result.toToolmeta(), nil
		}})
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, name := range remove {
		delete(r.defs, name)
		delete(r.fns, name)
	}
	for _, e := range entries {
		r.defs[e.def.Name] = e.def
		r.fns[e.def.Name] = e.fn
	}
}

// Remove unregisters the named tool if it is present. It exists for a runtime
// that rebuilds a DYNAMIC tool inventory (the skill tool after a /clear) and
// finds it now has nothing to offer, so tools[] and the prompt cannot disagree.
// A static tool is added at build time and never removed.
func (r *Registry) Remove(name string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.defs, name)
	delete(r.fns, name)
}

// Execute runs the named tool. An unknown name is a returned error, not a
// panic — agentloop converts it to an is_error tool result the model can see.
//
// A panic inside a tool's Execute is recovered here and converted into that
// same returned error. This is the containment boundary for the ENTIRE tool
// surface — the file tools, bash, skill, and every MCP tool — and it is the
// only place that containment can live: agentloop runs each tool call on its
// own errgroup goroutine (one g.Go per tool_use block) and errgroup
// deliberately does not recover. Without this, a panic in any tool body
// unwinds a goroutine nothing owns and kills the whole daemon, taking every
// unrelated conversation with it.
func (r *Registry) Execute(ctx context.Context, name string, input json.RawMessage) (result toolmeta.Result, err error) {
	r.mu.RLock()
	fn, ok := r.fns[name]
	r.mu.RUnlock()
	if !ok {
		return toolmeta.Result{}, fmt.Errorf("unknown tool %q", name)
	}
	defer func() {
		if v := recover(); v != nil {
			// The panic value is text a tool body produced, and the same text
			// reaches the model as the failed result, so it is scrubbed once
			// here and used for both.
			text := r.scrubText(fmt.Sprint(v))
			slog.Error("tools: tool panicked; reporting a failed tool result to the model",
				"tool", name, "panic", text, "stack", string(debug.Stack()))
			result = toolmeta.Result{}
			err = fmt.Errorf("tool %q panicked: %s", name, text)
		}
	}()
	return fn(ctx, input)
}

// PrepareToolNotice is called only by the agent loop, immediately before
// persisting a successful, nonterminal result. Other Execute callers have no
// persistence boundary and must not claim notices.
func (r *Registry) PrepareToolNotice(ctx context.Context, text string) (string, func(bool)) {
	return toolmeta.PrepareNotice(ctx, text, r.notices, r.scrubText)
}

// notifyFileChanged tells a language server that path was rewritten.
//
// Best-effort by design: the write already succeeded, so a sync failure must
// not turn a successful edit into a tool error. It is logged rather than
// swallowed silently so a server that has stopped accepting notifications is
// still diagnosable.
func notifyFileChanged(ctx context.Context, n FileChangeNotifier, path string) {
	if n == nil {
		return
	}
	if err := n.NotifyChange(ctx, path); err != nil {
		slog.Debug("tools: lsp change notification failed", "path", path, "err", err)
	}
}
