package childstore

import (
	"sync"
	"time"

	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/ring"
)

// Session is the controller's per-child record. Pure metadata —
// I/O lives on the Child struct (internal/child).
//
// Holders must use Snapshot() to read; never expose *Session pointers
// outside this package.
// WorkspaceProjectContext is an immutable snapshot of the project files read
// for a fundi child. A nil pointer means no successful read yet.
type WorkspaceProjectContext struct {
	Executor string `json:"executor"`
	Text     string `json:"text"`
}

// HomeExecutorTools is the tool set a child's home executor served when the
// child was last launched with that executor connected. Tools is non-nil: an
// executor that serves nothing is an empty list, and an unknown set is a nil
// *HomeExecutorTools.
type HomeExecutorTools struct {
	Executor string   `json:"executor"`
	Tools    []string `json:"tools"`
}

// Copy returns a deep copy; nil stays nil.
func (h *HomeExecutorTools) Copy() *HomeExecutorTools {
	if h == nil {
		return nil
	}
	return &HomeExecutorTools{Executor: h.Executor, Tools: append([]string{}, h.Tools...)}
}

type Session struct {
	// mu guards every exported field below. All field reads should go through
	// Snapshot() (which takes the lock). Writes within the store package must
	// also hold mu.
	mu sync.Mutex

	ChildID string
	PID     int
	Name    string
	Cwd     string
	Kind    string // "pi" (default) or "claude"; selects the child protocol

	// Native marks a child that has no OS process: a Claude Code Task subagent
	// the proxy synthesized from a captured thread. It is a real conversation
	// with a real cost, and it is not a budgeted cross-process agent, so it is
	// excluded from LiveDescendantCount and Descendants.
	Native bool

	// RecoveryPlaceholder marks an exited snapshot awaiting recovery of a
	// nonterminal launch. It is local to this boot and is not persisted.
	RecoveryPlaceholder bool

	// OwnerUserID is the id of the user who spawned this child (empty for an
	// anonymous/unauthenticated spawn, e.g. from the local unix socket).
	// Populated at fresh spawn (Controller.Spawn) and carried across
	// resume/recovery (SessionFromRecord). Used by the proxy face to
	// attribute a daraja/local-subprocess child's LLM traffic to its real
	// owner instead of an anonymous identity — see
	// docs/plans/2026-09-05-daraja-proxy-identity-design.md, Piece 1/2.
	OwnerUserID string

	// ConfigDir, for claude children, is exported as CLAUDE_CONFIG_DIR.
	ConfigDir string

	Provider string
	Model    string
	Thinking string

	SessionID   string
	SessionFile string

	Status       protocol.Status
	StartedAt    time.Time
	LastActivity time.Time
	ExitedAt     time.Time
	ExitCode     *int
	ExitSignal   string

	// Spawn configuration (subset persisted to state record).

	// NoSession means the child runs in ephemeral mode with no session.jsonl
	// (pi's --no-session flag). Not the same as having no SessionID.
	NoSession bool

	SessionDir string

	// ResumeSession is an absolute path to an existing session.jsonl that the
	// child should open via pi's --session flag.
	ResumeSession string

	// ForkSession is an absolute path to an existing session.jsonl that the
	// child should fork from via pi's --fork flag.
	ForkSession    string
	Tools          []string
	NoTools        bool
	NoBuiltinTools bool
	// Routing is the child's DECLARED routing spec (routing.Spec.String()):
	// the spawn's bracket merged with its preset's, plus every later steer, all
	// resolved ONCE and carried across resume verbatim. The routing policy is
	// deliberately NOT part of it — policy rows are resolved live on every
	// request (RoutingFor on the proxy face, the fundi child's routing source),
	// so an operator's `rafiki providers route set` can fix a running child.
	// Empty = no declared spec. Model carries the base id; the spec lives only
	// here and in the rafiki/routing label.
	Routing      string
	Extensions   []string
	NoExtensions bool
	Skills       []string
	NoSkills     bool
	// SkillsDirs are extra skill directories for an agent-kind child, so a
	// resumed child rejoins with the same skill inventory it was spawned with.
	SkillsDirs []string
	// MCPConfig is the .mcp.json path for an agent-kind child, carried across
	// resume for the same reason.
	MCPConfig string
	// MCPServers is the allowlist of MCPConfig's mcpServers keys the child
	// connects (empty means all), and NoMCP disables MCP outright. Carried
	// across resume for the same reason as MCPConfig: a child whose tool
	// inventory was narrowed to fit a small context window must not come back
	// with the full .mcp.json connected.
	MCPServers []string
	NoMCP      bool
	// HomeTools lets a relaunch with the home executor offline offer the model
	// the same tools as before. nil means the served set was never known.
	HomeTools *HomeExecutorTools
	// MCPChain is the server sets of every ancestor and of this child, as
	// patterns per set. nil is a row from before the chain existed; an inner
	// empty list means none and stays distinct from nil. Written once at spawn
	// and never changes, so it needs no column.
	MCPChain           [][]string
	PromptTemplates    []string
	NoPromptTemplates  bool
	Themes             []string
	NoThemes           bool
	NoContextFiles     bool
	SystemPrompt       string
	AppendSystemPrompt string
	WorkspaceProject   *WorkspaceProjectContext
	// ForkFromNodeID is the conversation node this child's conversation was
	// forked from. It resolves ONCE at spawn — from a fork_from reference or
	// from a tag — and is carried across resume verbatim: moving a tag never
	// reaches an existing fork, and a resume reopens the conversation the fork
	// already created, where llm.ForkFrom is ignored. Empty means no fork.
	ForkFromNodeID string
	// Prefill is the spawn's pre-fill (see protocol.PrefillRead): the files
	// (or globs) the child reads through its own Read tool before turn 1,
	// recorded as real tool_use/tool_result history. Persisted and carried
	// across resume like the other argv-shaped spawn config, so a daemon
	// restart or a respawn replays the same pre-fill the child started with.
	Prefill   []protocol.PrefillRead
	Verbose   bool
	PiBinary  string
	ExtraArgs []string

	// RecordRequests, when true, enables raw LLM API request/response capture
	// for this child (see protocol.SpawnRequest.RecordRequests). Persisted and
	// carried across resume so a child started with --record-requests keeps
	// capturing after the daemon restarts or the session is respawned.
	RecordRequests bool

	// ExecutorSelector is the label selector this child was spawned with
	// (or the empty string for "no selector"). Persisted so the narrowing
	// property survives resume: a resumed child's effective set is still its
	// parent's set intersected with what IT asked for.
	ExecutorSelector string
	// ExecutorSet is this child's executor set: ids, or [ExecutorSetAll]. nil for a row that predates executor sets; see ResolveSetSpec.
	ExecutorSet []string

	// SecretSet is this child's OWN secret patterns: "all", a definition
	// name, or a glob over names. It is a permission filter on names, stored
	// as patterns and never expanded, so a glob covers a definition created
	// later. nil on a row that predates the column and on a spawn that named
	// none; both read as the empty set, which matches nothing. Resolved once
	// at spawn (secret_set.go) and never re-resolved on resume.
	SecretSet []string

	// SkipDerivedIndex is true when this child's conversations are not embedded
	// or summarised by the recall indexer; resolved once at spawn (OR of the
	// request and the parent) and never re-resolved on resume.
	SkipDerivedIndex bool

	// NotifyPolicy is protocol.NotifyResult for a quiet child and empty for the default (all); it is set at spawn and changed afterwards only by the operator's SetSettings.
	NotifyPolicy string
	// ContextWarning is the operator-set warning level as a fraction of the window; 0 is the adaptive default. It changes only through the operator's SetSettings.
	ContextWarning float64

	// ProviderKeys is this child's selection of user provider keys: provider
	// name to key name. nil is a row from before user keys, which uses the
	// daemon's key for every provider; a non-nil empty map is a child for
	// which no key was available. Resolved once at spawn and changed afterwards
	// only by the operator's SetSettings.
	ProviderKeys map[string]string

	// WorkspaceTools is protocol.WorkspaceToolsRafiki for a claude child using
	// rafiki's executor-routed tools, and empty for Claude Code's own built-ins.
	// It is the mode RESOLVED at spawn — the daemon's default (rafiki wherever it
	// can serve it) is already applied — and is never re-resolved on resume: the
	// mode is launch argv, so a resumed child must not regain its native tools.
	WorkspaceTools string

	// WorkspaceMode is "ephemeral" or "pinned" as requested at spawn.
	// Empty means the default (pinned). Persisted for the same reason.
	WorkspaceMode string

	// ClaudeMCPServers is which of Claude Code's own MCP servers a claude child
	// connects. nil means no choice was stored and the child keeps every server
	// Claude Code loads; a non-nil empty list means none.
	ClaudeMCPServers []string
	// ClaudeTools is which of Claude Code's built-in tools a claude child gets.
	// nil means no choice was stored and the child keeps every tool; a non-nil
	// empty list means none.
	ClaudeTools []string

	// ToolSet, SkillSet and MCPServerSet are what an operator chose after the
	// spawn. nil means never edited and the spawn's own choice in Config applies;
	// a non-nil empty list means none; the single entry "all" means everything.
	// They change only through the operator's SetSettings.
	ToolSet      []string
	SkillSet     []string
	MCPServerSet []string

	// Resource grants, daemon-stamped at spawn and never re-read from the
	// child. These are the FACTS the controller enforces against; a value
	// arriving in a request is a request.
	MaxDepth    int
	MaxCost     float64
	MaxChildren int

	// Counters
	ExtensionErrors int
	AutoRetries     int
	LastRetryError  string
	LastRetryFinal  string

	// ExitedRing holds a snapshot of the ring buffer captured when the child
	// exited. It is populated by handleChildExit before the live Child is
	// removed, so GetRecent remains queryable after exit (spec §11.4).
	ExitedRing []ring.Event

	// ExitedRenderRing snapshots the render-ring at exit (normalizing children
	// only), so the rendered recent view survives the child's removal.
	ExitedRenderRing []ring.Event

	// Labels holds arbitrary user-defined and auto-derived key=value metadata.
	// Keys with the "rafiki/" prefix are reserved for auto-labels set by the daemon.
	//
	// The prefix was "fundi/" before the rename to rafiki, and labels are a
	// persisted value, not just a code identifier. Migration 0076 rewrites every
	// stored "fundi/<k>" key to "rafiki/<k>" (the rafiki value winning when both
	// exist), so a `--has-label rafiki/kind=…` filter matches a child spawned
	// before the rename too. "fundi/" stays reserved so no user label can be
	// renamed into the daemon's namespace. See docs/MIGRATING.md.
	Labels map[string]string

	// SlashCommands is the claude child's advertised slash-command list (names),
	// captured from its init frame. Empty for pi children.
	SlashCommands []string

	// Result is the child's final result (Connect SetResult): verbatim JSON,
	// last write wins. Empty when the child has not set one — a stored result
	// is always non-empty, because SetResult validates that it parses as a
	// complete JSON value. Carried in the settle fragment and GetChild. For a
	// NON-SCRIPT child the result is per turn: the daemon clears it when the
	// child's next turn starts (handleStatusChange), so an earlier turn's
	// result never rides a later settle fragment; a script child's result is
	// the work product of its whole run and is never cleared this way.
	Result string

	// LastTurnError is why the child's last turn failed, written from
	// fundi.TurnOutcome at settle. Empty means unset (the turn did not fail, or
	// no turn has settled). Cleared when the child's next turn starts.
	LastTurnError string
}

// Snapshot is a defensive copy used at every boundary.
type Snapshot struct {
	ChildID   string
	PID       int
	Name      string
	Cwd       string
	Kind      string
	ConfigDir string

	// Native marks a child that has no OS process: a Claude Code Task subagent
	// the proxy synthesized from a captured thread. See Session.Native.
	Native bool
	// RecoveryPlaceholder mirrors Session.RecoveryPlaceholder.
	RecoveryPlaceholder bool

	// OwnerUserID mirrors Session.OwnerUserID — see its doc comment.
	OwnerUserID string

	Provider string
	Model    string
	Thinking string

	SessionID   string
	SessionFile string

	Status       protocol.Status
	StartedAt    time.Time
	LastActivity time.Time
	ExitedAt     time.Time
	ExitCode     *int
	ExitSignal   string

	NoSession      bool
	SessionDir     string
	ResumeSession  string
	ForkSession    string
	Tools          []string
	NoTools        bool
	NoBuiltinTools bool
	// Routing mirrors Session.Routing — see its doc comment.
	Routing      string
	Extensions   []string
	NoExtensions bool
	Skills       []string
	NoSkills     bool
	SkillsDirs   []string
	MCPConfig    string
	MCPServers   []string
	NoMCP        bool
	// HomeTools mirrors Session.HomeTools; see its doc comment.
	HomeTools *HomeExecutorTools
	// MCPChain mirrors Session.MCPChain; see its doc comment.
	MCPChain           [][]string
	PromptTemplates    []string
	NoPromptTemplates  bool
	Themes             []string
	NoThemes           bool
	NoContextFiles     bool
	SystemPrompt       string
	AppendSystemPrompt string
	WorkspaceProject   *WorkspaceProjectContext
	// ForkFromNodeID mirrors Session.ForkFromNodeID — see its doc comment.
	ForkFromNodeID string
	Prefill        []protocol.PrefillRead
	Verbose        bool
	PiBinary       string
	ExtraArgs      []string

	RecordRequests bool

	// ExecutorSelector is the label selector this child was spawned with.
	ExecutorSelector string
	// ExecutorSet is this child's executor set: ids, or [ExecutorSetAll]. nil for a row that predates executor sets; see ResolveSetSpec.
	ExecutorSet []string

	// SecretSet mirrors Session.SecretSet; see its doc comment.
	SecretSet []string

	// SkipDerivedIndex mirrors Session.SkipDerivedIndex — see its doc comment.
	SkipDerivedIndex bool

	// NotifyPolicy is protocol.NotifyResult for a quiet child and empty for the default (all); it is set at spawn and changed afterwards only by the operator's SetSettings.
	NotifyPolicy string
	// ContextWarning is the operator-set warning level as a fraction of the window; 0 is the adaptive default. It changes only through the operator's SetSettings.
	ContextWarning float64

	// ProviderKeys mirrors Session.ProviderKeys; see its doc comment.
	ProviderKeys map[string]string

	// WorkspaceTools mirrors Session.WorkspaceTools — see its doc comment.
	WorkspaceTools string

	// WorkspaceMode is "ephemeral" or "pinned".
	WorkspaceMode string

	// ClaudeMCPServers mirrors Session.ClaudeMCPServers; see its doc comment.
	ClaudeMCPServers []string
	// ClaudeTools mirrors Session.ClaudeTools; see its doc comment.
	ClaudeTools []string

	// ToolSet, SkillSet and MCPServerSet mirror Session's fields of the same
	// names; see their doc comment.
	ToolSet      []string
	SkillSet     []string
	MCPServerSet []string

	// Resource grants, daemon-stamped at spawn and never re-read from the
	// child. These are the FACTS the controller enforces against; a value
	// arriving in a request is a request.
	MaxDepth    int
	MaxCost     float64
	MaxChildren int

	ExtensionErrors int
	AutoRetries     int
	LastRetryError  string
	LastRetryFinal  string

	// ExitedRing is a snapshot of the ring buffer taken at exit time.
	// Populated for exited sessions; nil for live sessions. Shared with the
	// Session: read-only.
	ExitedRing []ring.Event

	// ExitedRenderRing is a snapshot of the render-ring taken at exit time.
	// Populated for exited normalizing sessions; nil otherwise. Shared with
	// the Session: read-only.
	ExitedRenderRing []ring.Event

	// Labels holds arbitrary user-defined and auto-derived key=value metadata.
	// This is a defensive copy; callers may mutate it freely.
	Labels map[string]string

	// SlashCommands is the claude child's advertised slash-command list (names),
	// captured from its init frame. Empty for pi children.
	SlashCommands []string

	// Result mirrors Session.Result — see its doc comment.
	Result string

	// LastTurnError mirrors Session.LastTurnError — see its doc comment.
	LastTurnError string
}

// Snapshot returns a copy of the session's fields. The caller may freely
// mutate the returned value, with one exception: ExitedRing and
// ExitedRenderRing are shared with the Session and must be treated as
// read-only. They are written once, by MarkExited, and never modified in
// place, and a list copies a Snapshot per child on every call, so deep-copying
// every exited child's event bytes there cost more than the rest of the list.
func (s *Session) Snapshot() Snapshot {
	s.mu.Lock()
	defer s.mu.Unlock()

	exitCode := s.ExitCode
	if exitCode != nil {
		v := *exitCode
		exitCode = &v
	}
	return Snapshot{
		ChildID: s.ChildID, Name: s.Name, Cwd: s.Cwd, PID: s.PID,
		Kind: s.Kind, ConfigDir: s.ConfigDir,
		Native:              s.Native,
		RecoveryPlaceholder: s.RecoveryPlaceholder,
		OwnerUserID:         s.OwnerUserID,
		Provider:            s.Provider, Model: s.Model, Thinking: s.Thinking,
		SessionID: s.SessionID, SessionFile: s.SessionFile,
		Status: s.Status, StartedAt: s.StartedAt, LastActivity: s.LastActivity,
		ExitedAt: s.ExitedAt, ExitCode: exitCode, ExitSignal: s.ExitSignal,

		NoSession: s.NoSession, SessionDir: s.SessionDir,
		ResumeSession: s.ResumeSession, ForkSession: s.ForkSession,
		Tools:   copyStrings(s.Tools),
		NoTools: s.NoTools, NoBuiltinTools: s.NoBuiltinTools,
		Routing:           s.Routing,
		Extensions:        copyStrings(s.Extensions),
		NoExtensions:      s.NoExtensions,
		Skills:            copyStrings(s.Skills),
		NoSkills:          s.NoSkills,
		SkillsDirs:        copyStrings(s.SkillsDirs),
		MCPConfig:         s.MCPConfig,
		MCPServers:        copyStrings(s.MCPServers),
		NoMCP:             s.NoMCP,
		HomeTools:         s.HomeTools.Copy(),
		MCPChain:          copyChain(s.MCPChain),
		PromptTemplates:   copyStrings(s.PromptTemplates),
		NoPromptTemplates: s.NoPromptTemplates,
		Themes:            copyStrings(s.Themes),
		NoThemes:          s.NoThemes,
		NoContextFiles:    s.NoContextFiles,
		SystemPrompt:      s.SystemPrompt, AppendSystemPrompt: s.AppendSystemPrompt,
		WorkspaceProject: s.WorkspaceProject,
		ForkFromNodeID:   s.ForkFromNodeID,
		Prefill:          copyPrefill(s.Prefill),
		Verbose:          s.Verbose, PiBinary: s.PiBinary,
		ExtraArgs: copyStrings(s.ExtraArgs),

		RecordRequests: s.RecordRequests,

		ExecutorSelector: s.ExecutorSelector,
		ExecutorSet:      copySet(s.ExecutorSet),
		SecretSet:        copySet(s.SecretSet),
		SkipDerivedIndex: s.SkipDerivedIndex,
		NotifyPolicy:     s.NotifyPolicy,
		ContextWarning:   s.ContextWarning,
		ProviderKeys:     copyProviderKeys(s.ProviderKeys),
		WorkspaceTools:   s.WorkspaceTools,
		WorkspaceMode:    s.WorkspaceMode,
		ClaudeMCPServers: copySet(s.ClaudeMCPServers),
		ClaudeTools:      copySet(s.ClaudeTools),
		ToolSet:          copySet(s.ToolSet),
		SkillSet:         copySet(s.SkillSet),
		MCPServerSet:     copySet(s.MCPServerSet),

		MaxDepth: s.MaxDepth, MaxCost: s.MaxCost, MaxChildren: s.MaxChildren,

		ExtensionErrors:  s.ExtensionErrors,
		AutoRetries:      s.AutoRetries,
		LastRetryError:   s.LastRetryError,
		LastRetryFinal:   s.LastRetryFinal,
		ExitedRing:       s.ExitedRing,
		ExitedRenderRing: s.ExitedRenderRing,
		Labels:           copyLabels(s.Labels),
		SlashCommands:    copyStrings(s.SlashCommands),
		Result:           s.Result,
		LastTurnError:    s.LastTurnError,
	}
}

// EffectiveMCPChain is the server-pattern chain for this child: the operator's
// edit when one was stored, else the stored chain, or for a row from before the
// chain existed one set built from NoMCP (empty), MCPServers (that list), or
// {"all"}. The legacy list used "*" for all, which already matches as a glob.
// An operator's edit replaces the whole chain, including what a parent or a
// preset allowed. The result is a deep copy.
func (s Snapshot) EffectiveMCPChain() [][]string {
	if s.MCPServerSet != nil {
		return [][]string{copySet(s.MCPServerSet)}
	}
	if s.MCPChain != nil {
		return copyChain(s.MCPChain)
	}
	if s.NoMCP {
		return [][]string{{}}
	}
	if len(s.MCPServers) > 0 {
		return [][]string{copyStrings(s.MCPServers)}
	}
	return [][]string{{"all"}}
}

// copyChain returns a fresh outer slice with a fresh inner slice per set,
// keeping nil distinct from empty at the outer level and making every inner
// list a non-nil slice so an empty set stays empty rather than becoming nil.
func copyChain(chain [][]string) [][]string {
	if chain == nil {
		return nil
	}
	out := make([][]string, len(chain))
	for i, set := range chain {
		out[i] = make([]string, len(set))
		copy(out[i], set)
	}
	return out
}

// copyLabels returns a defensive copy of a label map. Both nil and empty
// inputs return nil.
func copyLabels(m map[string]string) map[string]string {
	if len(m) == 0 {
		return nil
	}
	out := make(map[string]string, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

// copyProviderKeys returns a defensive copy of a provider key selection and
// keeps nil and empty distinct: nil is a row from before user keys, empty is
// nothing available.
func copyProviderKeys(in map[string]string) map[string]string {
	if in == nil {
		return nil
	}
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

// copyPrefill returns a deep copy of a pre-fill list. Both nil and empty
// inputs return nil, matching copyStrings.
func copyPrefill(entries []protocol.PrefillRead) []protocol.PrefillRead {
	if len(entries) == 0 {
		return nil
	}
	out := make([]protocol.PrefillRead, len(entries))
	copy(out, entries)
	return out
}

// copyStrings returns a fresh slice with a copy of s's elements.
// Both nil and empty inputs return nil — callers that need to distinguish
// "set to empty" from "absent" should handle that at the field level.
func copyStrings(s []string) []string {
	if len(s) == 0 {
		return nil
	}
	out := make([]string, len(s))
	copy(out, s)
	return out
}
