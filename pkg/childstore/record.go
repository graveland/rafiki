// SPDX-License-Identifier: Apache-2.0

package childstore

import (
	"context"
	"errors"
	"time"

	"go.graveland.dev/rafiki/pkg/protocol"
)

// ClaudeKillOpLabel is the operation whose current managed generation an
// operator killed. It is intent, not evidence of remote death.
const ClaudeKillOpLabel = "rafiki/compaction-kill-op"

const DarajaLaunchLabel = "rafiki/daraja-notice-launch"
const DarajaIntentLabel = "rafiki/daraja-launch-intent"

// IsDaraja recognizes pre-RPC intents as well as historical launched rows.
func IsDaraja(labels map[string]string) bool {
	return labels[DarajaLaunchLabel] != "" || labels["rafiki/daraja-pgid"] != ""
}

// ChildRecord is one child's durable state: the flat columns of
// conversations.child plus the config blob.
//
// The split between flat columns and Config is not aesthetic. A field is flat
// when something filters, sorts or joins on it, or when it is written
// independently of the rest of the row. Ordinary spawn options belong in
// Config, where adding a field costs no migration.
type ChildRecord struct {
	ChildID        string
	ConversationID string // empty means unknown; stored as SQL NULL
	OwnerUserID    string // empty means unattributed; stored as SQL NULL

	Kind      string
	Name      string
	Cwd       string
	ConfigDir string
	PID       int
	DaemonID  string
	NSToken   string

	Provider string
	Model    string
	Thinking string

	SessionFile string
	SessionDir  string
	SessionID   string
	NoSession   bool

	// Status is the child's current state. LastStatus is the state it was in
	// before it exited, written only by the exit path, and it is what the
	// recovery predicate reads.
	Status       string
	LastStatus   string
	SpawnedAt    time.Time
	LastActivity time.Time
	ExitedAt     time.Time
	ExitCode     *int
	ExitSignal   string

	// ClosedAt is when the child was closed, zero for a live row. It is read
	// from the row and never written from here.
	ClosedAt time.Time
	// UpdatedAt is when this row was last written, maintained by the database
	// itself (DEFAULT now() on insert, updated_at = now() on every upsert). It
	// is the one liveness signal a reader can trust without trusting the
	// writer: a fresh row proves its daemon was alive when it wrote, which is
	// what recovery's adoption gate keys on (see cmd/rafikid's
	// foreignFreshGrace) — a lease can be absent because it was never yet
	// acquired, but a row cannot be fresh unless its writer was alive.
	UpdatedAt time.Time

	ExecutorSelector string
	// ExecutorSet: see Session.ExecutorSet.
	ExecutorSet []string
	// SecretSet: see Session.SecretSet. NULL in the column is a nil slice.
	SecretSet []string
	// ClaudeMCPServers: see Session.ClaudeMCPServers. NULL in the column is a
	// nil slice.
	ClaudeMCPServers []string
	// ClaudeTools: see Session.ClaudeTools. NULL in the column is a nil slice.
	ClaudeTools []string
	// ToolSet, SkillSet and MCPServerSet: see Session.ToolSet. NULL in the
	// column is a nil slice.
	ToolSet       []string
	SkillSet      []string
	MCPServerSet  []string
	WorkspaceMode string

	// SkipDerivedIndex gates recall indexing (embeddings and summaries) for this
	// child's conversations. See childstore.Session.SkipDerivedIndex.
	SkipDerivedIndex bool

	// NotifyPolicy is protocol.NotifyResult for a quiet child and empty for the default (all); it is set at spawn and changed afterwards only by the operator's SetSettings.
	NotifyPolicy string
	// ContextWarning is the operator-set warning level as a fraction of the window; 0 is the adaptive default. It changes only through the operator's SetSettings.
	ContextWarning float64

	// ProviderKeys is the child's selection of user provider keys: provider
	// name to key name. NULL in the column is a nil map (a row from before
	// user keys, central for every provider); {} is a non-nil empty map.
	ProviderKeys map[string]string

	// WorkspaceTools is protocol.WorkspaceToolsRafiki for a claude child using
	// rafiki's executor-routed tools, and empty for Claude Code's own built-ins;
	// it is resolved once at spawn and never changes. Empty records the RESOLVED
	// mode, not "undeclared": the daemon's default (rafiki wherever it can serve
	// it) was already applied when this was written.
	WorkspaceTools string

	MaxDepth    int
	MaxCost     float64
	MaxChildren int

	// WorkspaceProject is the saved workspace snapshot; only WorkspaceProjectWriter persists it.
	WorkspaceProject *WorkspaceProjectContext

	Config ChildConfig
	Labels map[string]string

	// Result is the child's final result (Connect SetResult): verbatim JSON,
	// empty when unset. See childstore.Session.Result for the per-turn rule.
	Result string

	// LastTurnError is why the child's last turn failed. Empty when unset
	// (stored as SQL NULL). See childstore.Session.LastTurnError.
	LastTurnError string

	// RefuseIfClosed prevents a snapshot write from clearing a tombstone,
	// including a late write racing close and a write for a deterministic
	// native thread id. A tombstoned row is left as it was.
	RefuseIfClosed bool
}

// ChildConfig is the spawn configuration that only matters on resume. It is
// stored as the config JSONB column.
type ChildConfig struct {
	ResumeSession  string   `json:"resumeSession,omitempty"`
	ForkSession    string   `json:"forkSession,omitempty"`
	Tools          []string `json:"tools,omitempty"`
	NoTools        bool     `json:"noTools,omitempty"`
	NoBuiltinTools bool     `json:"noBuiltinTools,omitempty"`
	// Routing is the resolved routing spec (routing.Spec.String()). It rides
	// the config JSONB like Tools, so adding it costs no migration, and is
	// carried across resume verbatim — the spec resolves ONCE, at spawn.
	Routing      string   `json:"routing,omitempty"`
	Extensions   []string `json:"extensions,omitempty"`
	NoExtensions bool     `json:"noExtensions,omitempty"`
	Skills       []string `json:"skills,omitempty"`
	NoSkills     bool     `json:"noSkills,omitempty"`
	SkillsDirs   []string `json:"skillsDirs,omitempty"`
	MCPConfig    string   `json:"mcpConfig,omitempty"`
	MCPServers   []string `json:"mcpServers,omitempty"`
	// HomeTools is the home executor's served tool set; see Session.HomeTools.
	HomeTools *HomeExecutorTools `json:"homeTools,omitzero"`
	// MCPChain is the ancestor-plus-own server pattern chain. nil is a row from
	// before the chain existed and is omitted from the document (omitzero), so
	// an old row's config bytes do not change; an empty outer or inner list is
	// non-zero and survives the round trip instead of collapsing to nil.
	MCPChain           [][]string `json:"mcpChain,omitzero"`
	NoMCP              bool       `json:"noMcp,omitempty"`
	PromptTemplates    []string   `json:"promptTemplates,omitempty"`
	NoPromptTemplates  bool       `json:"noPromptTemplates,omitempty"`
	Themes             []string   `json:"themes,omitempty"`
	NoThemes           bool       `json:"noThemes,omitempty"`
	NoContextFiles     bool       `json:"noContextFiles,omitempty"`
	SystemPrompt       string     `json:"systemPrompt,omitempty"`
	AppendSystemPrompt string     `json:"appendSystemPrompt,omitempty"`
	// ForkFromNodeID is the node this child's conversation forked from,
	// resolved once at spawn. It rides the config JSONB like Routing, so a
	// resume replays the same edge and never re-resolves a tag.
	ForkFromNodeID string `json:"forkFromNodeID,omitempty"`
	// Prefill is the spawn's pre-fill (see protocol.PrefillRead). It rides the
	// config JSONB, so adding it costs no migration.
	Prefill        []protocol.PrefillRead `json:"prefill,omitempty"`
	Verbose        bool                   `json:"verbose,omitempty"`
	PiBinary       string                 `json:"piBinary,omitempty"`
	ExtraArgs      []string               `json:"extraArgs,omitempty"`
	RecordRequests bool                   `json:"recordRequests,omitempty"`
}

// ErrNameTaken is returned by an upsert that would give a live child a name a
// live sibling already holds. The database's child_sibling_name_live index is
// the authoritative rule; this sentinel is how a violation of it reaches Go
// code that has to tell it apart from every other write failure.
var ErrNameTaken = errors.New("childstore: name taken by a live sibling")

// ErrClosed is returned by an upsert whose ChildRecord.RefuseIfClosed met a row
// that already carries a close tombstone. For a managed write the tombstone
// must match the daemon, owner, and launch. The snapshot was not written; a
// close retry may finish cleanup, but the tombstone must not be reopened.
var ErrClosed = errors.New("childstore: row is closed")

// ChildStore persists child state records.
//
// One implementation exists (Postgres). The interface is a seam that keeps SQL
// out of the controller and makes the store testable without a live database,
// not an invitation to write a second backend.
type ChildStore interface {
	Upsert(ctx context.Context, rec ChildRecord) error
	Delete(ctx context.Context, childID string) error
	List(ctx context.Context) ([]ChildRecord, error)
	// NameHolder returns the live (non-closed) child holding name among the
	// children of parentID ("" = top level) owned by ownerUserID ("" = the
	// anonymous owner, owner_user_id IS NULL). ok is false when none does.
	//
	// Its predicate mirrors the child_sibling_name_live index exactly, so a
	// name it reports as free is a name the next Upsert can write.
	NameHolder(ctx context.Context, ownerUserID, parentID, name string) (childID, status string, ok bool, err error)
	// AdoptOwnership re-stamps who owns a child row without touching its
	// contents: daemon_id, the rafiki/daemon label and updated_at move;
	// status and ns_token do not. Used by boot recovery when it adopts a
	// foreign-lapsed row — see Controller.adoptOwnership for why both
	// ownership fields must move together.
	AdoptOwnership(ctx context.Context, childID, daemonID string) error
	// IsClosed reports whether childID's row exists WITH A CLOSE TOMBSTONE. It
	// is the one question List cannot answer (List returns live rows only), and
	// it exists because a native thread child's id is deterministic: the same
	// (parent, thread) is rematerialized on every turn, so "the row already
	// exists and is CLOSED" is a reachable state that Upsert — which clears
	// closed_at on purpose — would otherwise silently un-close. A missing row is
	// false, not an error.
	IsClosed(ctx context.Context, childID string) (bool, error)
}

// ExecutorSetWriter updates one durable column of a child row: its executor
// set. It is its own seam, not part of ChildStore, because a set update must
// never be a full-row upsert from a snapshot: such a write can land after a
// Close or an exit and clear closed_at or overwrite a newer status.
type ExecutorSetWriter interface {
	// SetExecutorSet stores set (nil is a legacy row, empty addresses nothing)
	// on childID's row if the row is not closed. A closed or missing row is a
	// no-op, never an error and never a resurrection.
	SetExecutorSet(ctx context.Context, childID string, set []string) error
}

// SettingsWrite names the post-spawn settings columns one write changes. A nil
// pointer leaves that column alone; ClearSelector empties executor_selector.
type SettingsWrite struct {
	ClearSelector  bool
	SecretSet      *[]string
	NotifyPolicy   *string
	ContextWarning *float64
	// ProviderKeys is a pointer so absent (nil) leaves the column alone while
	// a pointer to a nil map writes SQL NULL and a pointer to an empty map
	// writes {}.
	ProviderKeys *map[string]string
	// ClaudeMCPServers and ClaudeTools are pointers for the same reason as
	// ProviderKeys: absent leaves the column alone, a pointer to a nil list
	// writes SQL NULL, and a pointer to an empty list writes '{}'.
	ClaudeMCPServers *[]string
	ClaudeTools      *[]string
	// ToolSet, SkillSet and MCPServerSet are pointers for the same reason:
	// absent leaves the column alone, a pointer to a nil list writes SQL NULL,
	// and a pointer to an empty list writes '{}'.
	ToolSet      *[]string
	SkillSet     *[]string
	MCPServerSet *[]string
}

// SettingsWriter updates the operator-editable settings columns of a child row
// in place. It is its own seam, like ExecutorSetWriter, because a settings
// write must never be a full-row upsert from a snapshot: such a write can land
// after a Close or an exit and clear closed_at or overwrite a newer status.
type SettingsWriter interface {
	// SetChildSettings writes the present settings columns of childID's row if
	// the row is not closed, in one statement so a multi-field edit lands
	// together. A closed or missing row is a no-op, never an error and never a
	// resurrection.
	SetChildSettings(ctx context.Context, childID string, write SettingsWrite) error
}

// WorkspaceProjectWriter records the first project snapshot without updating
// child status or reopening a closed child.
type WorkspaceProjectWriter interface {
	SetWorkspaceProject(ctx context.Context, childID string, project *WorkspaceProjectContext) error
}

// RecordFromSnapshot builds a durable record from a store snapshot.
//
// LastStatus is deliberately left empty: only the exit path knows a child's
// pre-exit state, and the upsert in pkg/childstoredb COALESCEs an empty value
// so an ordinary status write cannot blank the column.
func RecordFromSnapshot(snap Snapshot) ChildRecord {
	return ChildRecord{
		ChildID:     snap.ChildID,
		OwnerUserID: snap.OwnerUserID,
		Kind:        snap.Kind,
		Name:        snap.Name,
		Cwd:         snap.Cwd,
		ConfigDir:   snap.ConfigDir,
		PID:         snap.PID,

		Provider: snap.Provider,
		Model:    snap.Model,
		Thinking: snap.Thinking,

		SessionFile: snap.SessionFile,
		SessionDir:  snap.SessionDir,
		SessionID:   snap.SessionID,
		NoSession:   snap.NoSession,

		Status:       string(snap.Status),
		SpawnedAt:    snap.StartedAt,
		LastActivity: snap.LastActivity,
		ExitedAt:     snap.ExitedAt,
		ExitCode:     snap.ExitCode,
		ExitSignal:   snap.ExitSignal,

		ExecutorSelector: snap.ExecutorSelector,
		ExecutorSet:      copySet(snap.ExecutorSet),
		SecretSet:        copySet(snap.SecretSet),
		SkipDerivedIndex: snap.SkipDerivedIndex,
		NotifyPolicy:     snap.NotifyPolicy,
		ContextWarning:   snap.ContextWarning,
		ProviderKeys:     copyProviderKeys(snap.ProviderKeys),
		WorkspaceTools:   snap.WorkspaceTools,
		WorkspaceMode:    snap.WorkspaceMode,
		ClaudeMCPServers: copySet(snap.ClaudeMCPServers),
		ClaudeTools:      copySet(snap.ClaudeTools),
		ToolSet:          copySet(snap.ToolSet),
		SkillSet:         copySet(snap.SkillSet),
		MCPServerSet:     copySet(snap.MCPServerSet),

		MaxDepth:    snap.MaxDepth,
		MaxCost:     snap.MaxCost,
		MaxChildren: snap.MaxChildren,

		Config: ChildConfig{
			ResumeSession:      snap.ResumeSession,
			ForkSession:        snap.ForkSession,
			Tools:              snap.Tools,
			NoTools:            snap.NoTools,
			NoBuiltinTools:     snap.NoBuiltinTools,
			Routing:            snap.Routing,
			Extensions:         snap.Extensions,
			NoExtensions:       snap.NoExtensions,
			Skills:             snap.Skills,
			NoSkills:           snap.NoSkills,
			SkillsDirs:         snap.SkillsDirs,
			MCPConfig:          snap.MCPConfig,
			MCPServers:         snap.MCPServers,
			HomeTools:          snap.HomeTools.Copy(),
			MCPChain:           copyChain(snap.MCPChain),
			NoMCP:              snap.NoMCP,
			PromptTemplates:    snap.PromptTemplates,
			NoPromptTemplates:  snap.NoPromptTemplates,
			Themes:             snap.Themes,
			NoThemes:           snap.NoThemes,
			NoContextFiles:     snap.NoContextFiles,
			SystemPrompt:       snap.SystemPrompt,
			AppendSystemPrompt: snap.AppendSystemPrompt,
			ForkFromNodeID:     snap.ForkFromNodeID,
			Prefill:            snap.Prefill,
			Verbose:            snap.Verbose,
			PiBinary:           snap.PiBinary,
			ExtraArgs:          snap.ExtraArgs,
			RecordRequests:     snap.RecordRequests,
		},
		WorkspaceProject: snap.WorkspaceProject,
		Labels:           snap.Labels,

		Result:        snap.Result,
		LastTurnError: snap.LastTurnError,
	}
}

// SessionFromRecord rebuilds a Session from a durable record.
//
// ExitedRing and ExitedRenderRing are NOT restored — they are not persisted
// (they can be megabytes and they die with the daemon today), so a recovered
// session has nil rings, which GetRecent already handles.
func SessionFromRecord(rec ChildRecord) *Session {
	return &Session{
		ChildID:     rec.ChildID,
		OwnerUserID: rec.OwnerUserID,
		PID:         rec.PID,
		Name:        rec.Name,
		Cwd:         rec.Cwd,
		Kind:        rec.Kind,
		ConfigDir:   rec.ConfigDir,

		Provider: rec.Provider,
		Model:    rec.Model,
		Thinking: rec.Thinking,

		SessionID:   rec.SessionID,
		SessionFile: rec.SessionFile,
		SessionDir:  rec.SessionDir,
		NoSession:   rec.NoSession,

		Status:       protocol.Status(rec.Status),
		StartedAt:    rec.SpawnedAt,
		LastActivity: rec.LastActivity,
		ExitedAt:     rec.ExitedAt,
		ExitCode:     rec.ExitCode,
		ExitSignal:   rec.ExitSignal,

		ExecutorSelector: rec.ExecutorSelector,
		ExecutorSet:      copySet(rec.ExecutorSet),
		SecretSet:        copySet(rec.SecretSet),
		SkipDerivedIndex: rec.SkipDerivedIndex,
		NotifyPolicy:     rec.NotifyPolicy,
		ContextWarning:   rec.ContextWarning,
		ProviderKeys:     copyProviderKeys(rec.ProviderKeys),
		WorkspaceTools:   rec.WorkspaceTools,
		WorkspaceMode:    rec.WorkspaceMode,
		ClaudeMCPServers: copySet(rec.ClaudeMCPServers),
		ClaudeTools:      copySet(rec.ClaudeTools),
		ToolSet:          copySet(rec.ToolSet),
		SkillSet:         copySet(rec.SkillSet),
		MCPServerSet:     copySet(rec.MCPServerSet),

		MaxDepth:    rec.MaxDepth,
		MaxCost:     rec.MaxCost,
		MaxChildren: rec.MaxChildren,

		ResumeSession:      rec.Config.ResumeSession,
		ForkSession:        rec.Config.ForkSession,
		Tools:              rec.Config.Tools,
		NoTools:            rec.Config.NoTools,
		NoBuiltinTools:     rec.Config.NoBuiltinTools,
		Routing:            rec.Config.Routing,
		Extensions:         rec.Config.Extensions,
		NoExtensions:       rec.Config.NoExtensions,
		Skills:             rec.Config.Skills,
		NoSkills:           rec.Config.NoSkills,
		SkillsDirs:         rec.Config.SkillsDirs,
		MCPConfig:          rec.Config.MCPConfig,
		MCPServers:         rec.Config.MCPServers,
		HomeTools:          rec.Config.HomeTools.Copy(),
		MCPChain:           copyChain(rec.Config.MCPChain),
		NoMCP:              rec.Config.NoMCP,
		PromptTemplates:    rec.Config.PromptTemplates,
		NoPromptTemplates:  rec.Config.NoPromptTemplates,
		Themes:             rec.Config.Themes,
		NoThemes:           rec.Config.NoThemes,
		NoContextFiles:     rec.Config.NoContextFiles,
		SystemPrompt:       rec.Config.SystemPrompt,
		AppendSystemPrompt: rec.Config.AppendSystemPrompt,
		WorkspaceProject:   rec.WorkspaceProject,
		ForkFromNodeID:     rec.Config.ForkFromNodeID,
		Prefill:            rec.Config.Prefill,
		Verbose:            rec.Config.Verbose,
		PiBinary:           rec.Config.PiBinary,
		ExtraArgs:          rec.Config.ExtraArgs,
		RecordRequests:     rec.Config.RecordRequests,

		Labels: rec.Labels,

		Result:        rec.Result,
		LastTurnError: rec.LastTurnError,
	}
}
