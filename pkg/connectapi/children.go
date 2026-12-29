// SPDX-License-Identifier: Apache-2.0

package connectapi

import (
	"context"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	"go.graveland.dev/rafiki/pkg/eventlog"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/protocol"
)

// ChildLister is the narrow slice of the daemon's Controller this package
// needs to answer ListChildren and GetChild.
//
// It carries protocol.ChildSummary rather than a package-local struct:
// pkg/protocol is zero-dependency pure data, the summary is already the
// daemon's canonical child shape, and the Snapshot -> ChildSummary mapping
// (pkg/control's SnapshotToSummary) is non-obvious enough that reimplementing
// it would introduce bugs rather than remove a dependency.
type ChildLister interface {
	// ListChildren returns every child whose status is in statuses. An empty
	// or nil statuses means no filter.
	ListChildren(statuses []string) []protocol.ChildSummary
	// GetChild returns one child; false means unknown.
	GetChild(childID string) (protocol.ChildSummary, bool)
	// GetClosedChild returns a closed child that the caller of ctx may read.
	// False covers a child that is not closed, an unknown one and one the
	// caller may not read, so the answer reveals nothing about the last two.
	GetClosedChild(ctx context.Context, childID string) (protocol.ChildSummary, bool, error)
}

// SetChildLister attaches the child source. Post-construction setter for the
// same reason as SetChildResolver: the Controller is built after this Server.
func (s *Server) SetChildLister(l ChildLister) { s.children.Store(&l) }

// toProtoChild maps one summary onto the wire type. The two optional int
// fields stay nil when the source is nil — an exited child has no pid, a live
// one has no exit code, and 0 is a legal value for both.
func toProtoChild(c protocol.ChildSummary, elog eventlog.Store, ctx context.Context) *rafikiv1.ChildSummary {
	out := &rafikiv1.ChildSummary{
		ChildId:       c.ChildID,
		Name:          c.Name,
		Kind:          c.Kind,
		Status:        c.Status,
		Model:         c.Model,
		Cwd:           c.Cwd,
		SessionId:     c.SessionID,
		Labels:        c.Labels,
		ContextWindow: int32(c.ContextWindow),
	}
	if !c.StartedAt.IsZero() {
		out.StartedAt = timestamppb.New(c.StartedAt)
	}
	// last_activity is always sent, even for a zero time: the old wire set
	// started_at/last_activity from UnixMilli unconditionally, and a zero time
	// is the year-1 Timestamp, not an absent one.
	out.LastActivity = timestamppb.New(c.LastActivity)
	if c.PID != nil {
		pid := int32(*c.PID)
		out.Pid = &pid
	}
	if c.ExitCode != nil {
		code := int32(*c.ExitCode)
		out.ExitCode = &code
	}
	if c.CostUSD != nil {
		cost := *c.CostUSD
		out.CostUsd = &cost
	}
	if c.MaxCost != nil {
		maxCost := *c.MaxCost
		out.MaxCost = &maxCost
	}
	if c.MaxChildren != nil {
		maxChildren := int32(*c.MaxChildren)
		out.MaxChildren = &maxChildren
	}
	out.Result = c.Result
	out.SessionFile = c.SessionFile
	out.ExitSignal = c.ExitSignal
	out.SlashCommands = c.SlashCommands
	out.Routing = c.Routing
	// The workspace tools mode resolved at spawn, so a client can reconstruct
	// the spawn a child came from: the cockpit's model switch carries it onto
	// the fork instead of reverting the continuation to native.
	out.WorkspaceTools = c.WorkspaceTools
	out.MaxCompletionTokens = int32(c.MaxCompletionTokens)
	out.DisplayState = string(c.DisplayState)
	out.WaitingOn = string(c.WaitingOn)
	out.DisplayMsg = c.DisplayMsg
	out.ParentChildId = c.ParentChildID
	// in_subtree is presence-typed on the wire because false is a CLAIM, not an
	// absence: set only by a child caller's owner-scope list, nil everywhere
	// else (an operator has no position in the tree for it to describe).
	out.InSubtree = c.InSubtree
	if c.ExecutorSet != nil {
		out.ExecutorSet = &rafikiv1.StringList{Items: append([]string{}, (*c.ExecutorSet)...)}
	}
	out.SecretSet = c.SecretSet
	// claude_mcp_servers and claude_tools are TRI-STATE through the StringList
	// wrapper: a nil slice stays absent, a non-nil empty slice stays present
	// and empty ("none"), and a list carries its items.
	if c.ClaudeMCPServers != nil {
		out.ClaudeMcpServers = &rafikiv1.StringList{Items: append([]string{}, (*c.ClaudeMCPServers)...)}
	}
	if c.ClaudeTools != nil {
		out.ClaudeTools = &rafikiv1.StringList{Items: append([]string{}, (*c.ClaudeTools)...)}
	}
	out.Notify = c.Notify
	out.ContextWarning = c.ContextWarning
	out.ContextOverheadWarning = c.ContextOverheadWarning
	if c.ContextOverheadTokens != nil {
		tokens := *c.ContextOverheadTokens
		out.ContextOverheadTokens = &tokens
	}
	// A child credential never sees its owner's provider key names. The
	// child's own selection still governs its requests; only the wire field is
	// withheld.
	if ctx == nil || !childCredential(ctx) {
		out.ProviderKeys = providerKeysToProto(c.ProviderKeys)
	}
	if c.ClosedAt != nil {
		out.ClosedAt = timestamppb.New(*c.ClosedAt)
	}
	if elog != nil && ctx != nil {
		if latest, err := elog.Latest(ctx, c.ChildID); err == nil {
			out.LatestOrdinal = &latest
		}
	}
	return out
}

// timestampTime maps a wire Timestamp onto a time.Time, treating an unset
// message AND the epoch (the message's zero value) as the zero time. Every
// filter reads the zero time as "unbounded", matching the old integer 0.
func timestampTime(ts *timestamppb.Timestamp) time.Time {
	if ts == nil || (ts.GetSeconds() == 0 && ts.GetNanos() == 0) {
		return time.Time{}
	}
	return ts.AsTime()
}

// SpawnParams is the narrow set of spawn inputs a client controls. The three
// budget fields are POINTERS and must stay pointers all the way to the daemon:
// unset and zero mean different things, in opposite directions per field
// (unset depth = 1, zero = may not spawn; unset cost = unlimited, zero = spend
// nothing; unset children = 4). Flattening any of them to a value silently
// converts one meaning into the other.
type SpawnParams struct {
	Cwd    string
	Name   string
	Model  string
	Kind   string
	Preset string
	// PresetKindOverride: see SpawnRequest.preset_kind_override; child-allowed.
	PresetKindOverride bool
	ParentChildID      string
	// CarrySchedulesFrom: see SpawnRequest.carry_schedules_from; operator-only.
	CarrySchedulesFrom string
	// AdoptChildrenFrom: see SpawnRequest.adopt_children_from; operator-only.
	AdoptChildrenFrom string
	ExecutorSelector  string
	// Executors: see SpawnRequest.executors; child-allowed.
	Executors []string
	// Secrets: see SpawnRequest.secrets; child-allowed. TRI-STATE, carried as a
	// pointer so the daemon can tell "absent, inherit the spawner's set" (nil)
	// from "none" (non-nil empty). Never expanded here: the daemon stores the
	// patterns and checks them at use.
	Secrets *[]string
	// MCPServers: see SpawnRequest.mcp_servers; child-allowed. TRI-STATE like
	// Secrets: nil is "not stated" (the preset, profile and inheritance apply),
	// a non-nil empty slice is none and a non-empty slice is that set.
	MCPServers *[]string
	// ClaudeMCPServers: see SpawnRequest.claude_mcp_servers; child-allowed.
	// TRI-STATE like Secrets: nil is no choice (the preset's value, then the
	// daemon's default), a non-nil empty slice is none and a non-empty slice
	// is that selection.
	ClaudeMCPServers *[]string
	// ClaudeTools: see SpawnRequest.claude_tools; child-allowed. TRI-STATE like
	// ClaudeMCPServers.
	ClaudeTools *[]string
	// ProviderKeys: see SpawnRequest.provider_keys; operator-only. TRI-STATE,
	// nil when the wire carried no ProviderKeys message and a non-nil map
	// (even empty) when it did, so an explicit empty selection stays distinct
	// from no choice.
	ProviderKeys map[string]string
	// Pins are the caller's own instructions, never inherited pins.
	Pins []protocol.PinSpec
	// SkipDerivedIndex: see SpawnRequest.skip_derived_index; child-allowed.
	SkipDerivedIndex bool
	// Notify: see SpawnRequest.notify; child-allowed.
	Notify      string
	ExecutorRef string
	// HomeExecutor: see SpawnRequest.home_executor; child-allowed. Empty means
	// the daemon resolves a home itself, or the child has none.
	HomeExecutor string
	// WorkspaceTools: see SpawnRequest.workspace_tools; child-allowed. The value
	// reaches the lifecycle verbatim; the controller normalizes and resolves it
	// once at spawn.
	WorkspaceTools string
	Labels         map[string]string

	// Prefill is the pre-fill list: files (or globs) the child reads through
	// its own Read tool before its first turn. Nil = none. Validated by the
	// controller, never here.
	Prefill []protocol.PrefillRead

	// Script, for kind=script, names the pymodule the child runs. Nil for
	// every other kind; the controller refuses a script spawn without one.
	Script *protocol.ScriptSpec

	// Sandbox, when non-nil, is the spawn block's sandbox (proto field 31,
	// child-allowed). Nil means the child runs on the ordinary executor set;
	// the controller provisions and validates the container (pkg/sandbox).
	Sandbox *protocol.SandboxSpec

	// ForkFrom is fork_from as the wire sent it: the point in another child's
	// history this child starts from (proto field 32, child-allowed). Nil
	// means the wire sent none. The daemon resolves it once, at spawn.
	ForkFrom *protocol.ForkFrom

	// FromTag is from_tag as the wire sent it: the tag naming the node to fork
	// from (proto field 33, child-allowed). Empty means the wire sent none.
	// The daemon resolves it once, at spawn; it is exclusive with ForkFrom.
	FromTag string

	MaxDepth    *int
	MaxCost     *float64
	MaxChildren *int

	// The remaining fields mirror SpawnRequest's OPERATOR-ONLY range (proto
	// fields 15-29, control.proto) — verbs.go's Spawn handler refuses to let a
	// child-provenance caller set any of them before this struct is even
	// built. EnvOverride stays false and is never carried on the wire: it is
	// an escape hatch with no Connect equivalent.
	ConfigDir          string
	AppendSystemPrompt string
	Thinking           string
	NoSession          bool
	ResumeSession      string
	ForkSession        string
	Extensions         []string
	NoExtensions       bool
	Verbose            bool
	ExtraArgs          []string
	SkillsDirs         []string
	MCPConfig          string
	Env                map[string]string
	RecordRequests     bool
	PassthroughAuth    string
}

// ChildLifecycle is the narrow slice of the daemon's Controller needed to
// create and end children.
type ChildLifecycle interface {
	// Spawn creates a child and reports its id plus any non-fatal spawn
	// diagnostics (SpawnResponse.warnings).
	Spawn(ctx context.Context, p SpawnParams) (SpawnResult, error)
	// Kill ends a child and reports how it ended.
	Kill(ctx context.Context, childID string, shutdownTimeout, killTimeout time.Duration) (KillOutcome, error)
	// Close finalizes an exited child: it leaves the daemon's store and can
	// never be resumed again. The transcript is NOT deleted. Closing a live
	// child is an error, not an implicit kill.
	Close(ctx context.Context, childID string) error
	// SetBudget applies a partial budget change to childID with operator
	// authority: no lineage check, no remaining-budget check against a
	// parent's grant. Only a negative or non-finite value is refused; 0 cost
	// means unlimited and 0 children means it may not spawn, both accepted
	// and intentional. At least one field must be set.
	SetBudget(ctx context.Context, childID string, change protocol.BudgetChange) error
	// Rename sets childID's name and the name of every conversation linked
	// to it. name is already trimmed and non-empty. An unregistered child is
	// a protocol.ErrNotFound ControllerError.
	Rename(ctx context.Context, childID, name string) error
	// SetRouting merges a routing-spec delta over childID's stored routing
	// spec and returns the canonical stored spec after the merge. Operator
	// authority for a user credential (or the socket's nil identity); for a
	// per-child credential it is bounded to the caller's subtree and may set
	// only prefer/sort/quant — never only= (see SetRoutingRequest).
	SetRouting(ctx context.Context, childID, delta string) (string, error)
	// SetSettings applies a partial settings change to childID with OPERATOR
	// authority only: it replaces the executor set, secret set, notify policy
	// and/or context warning level. A child credential never reaches it.
	SetSettings(ctx context.Context, childID string, change protocol.SettingsChange) (protocol.SettingsResult, error)
}

// SpawnResult is what a successful spawn reports: the new child's id, plus
// any NON-FATAL diagnostics the caller should see (SpawnResponse.warnings).
// Warnings never fail a spawn — a child whose selector matches no live
// executor yet still starts, unbound.
type SpawnResult struct {
	ChildID  string
	Warnings []string
}

// KillOutcome mirrors protocol.KillResponseData, which is what the daemon's
// Kill actually returns. There is deliberately no status string: that struct
// has none, and a client wanting the settled status calls GetChild.
type KillOutcome struct {
	ExitCode  *int
	Signal    string
	Duration  time.Duration
	Escalated bool
}

// SetChildLifecycle attaches the spawn/kill source.
func (s *Server) SetChildLifecycle(l ChildLifecycle) { s.lifecycle.Store(&l) }
