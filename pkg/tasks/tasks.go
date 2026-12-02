// Package tasks defines the task ledger: a durable, hierarchical record of
// what an agent is doing, readable across agent boundaries.
//
// It exists so a coordinator can answer "what is this subagent actually
// doing" with one indexed query instead of replaying a transcript. Rows
// survive a daemon restart, and a dying child's unfinished work is swept to
// StatusOrphaned rather than lost.
//
// This file declares the contract only. Implementations live in memory.go
// (used when no database is configured) and postgres.go; both must satisfy
// the same conformance suite, because a divergence between them is how a
// DB-less unit test passes while production breaks.
package tasks

import (
	"context"
	"errors"
	"regexp"
	"strings"
)

// Status is a task's lifecycle state.
type Status string

const (
	StatusPending    Status = "pending"
	StatusInProgress Status = "in_progress"
	StatusBlocked    Status = "blocked"
	StatusCompleted  Status = "completed"
	StatusFailed     Status = "failed"
	// StatusOrphaned marks work whose owning agent died. The assignee is
	// RETAINED — "c_abc died holding this" is exactly what a coordinator
	// needs, and nulling it destroys that.
	StatusOrphaned Status = "orphaned"
	// StatusDropped marks work its owner decided not to do. Always carries a
	// reason: "decomposed wrong", "turned out unnecessary" and "superseded"
	// are legitimate, quietly giving up is not — and that last case is
	// StatusFailed, not this.
	StatusDropped Status = "dropped"
)

// Terminal reports whether s is an end state a task cannot leave.
//
// StatusOrphaned is deliberately NOT terminal: it exists precisely to be
// reassigned. StatusDropped IS terminal — an agent that changes its mind
// adds a new row, so the dropped row's reason survives as a record of the
// earlier decision.
func (s Status) Terminal() bool {
	return s == StatusCompleted || s == StatusFailed || s == StatusDropped
}

// Valid reports whether s is a recognised status.
func (s Status) Valid() bool {
	switch s {
	case StatusPending, StatusInProgress, StatusBlocked,
		StatusCompleted, StatusFailed, StatusOrphaned, StatusDropped:
		return true
	}
	return false
}

// UserSettable reports whether an agent may set s directly via task_update.
//
// StatusDropped is excluded because a drop requires a reason (the DB enforces
// it with tasks_drop_reason_required) and that is task_drop's job.
// StatusOrphaned is excluded because it is daemon-stamped: it means "the
// agent holding this died", which is a fact the thing it describes cannot
// assert about itself.
func (s Status) UserSettable() bool {
	switch s {
	case StatusPending, StatusInProgress, StatusBlocked,
		StatusCompleted, StatusFailed:
		return true
	}
	return false
}

// Ledger identifies a task tree. An empty owner identifies the unowned ledger.
type Ledger struct {
	OwnerUserID string
	Scope       string
}

func ChildLedger(ownerUserID, childID string) Ledger {
	return Ledger{OwnerUserID: ownerUserID, Scope: "child." + childID}
}

func (l Ledger) IsChild() bool { return l.Scope == "child" || strings.HasPrefix(l.Scope, "child.") }

// ScopeContains reports whether scope is under root, including root itself.
func ScopeContains(root, scope string) bool {
	return root == "" || root == scope || strings.HasPrefix(scope, root+".")
}

// FrontierMaxRows is the maximum caller-facing frontier response size in rows.
const FrontierMaxRows = 2000

type LedgerSummary struct {
	Ledger Ledger
	Counts map[Status]int
}

var taskName = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,63}$`)

// ValidName requires a lowercase ASCII letter so a name cannot be a handle.
func ValidName(name string) bool {
	return taskName.MatchString(name) && strings.ContainsAny(name, "abcdefghijklmnopqrstuvwxyz")
}

// Task is one row of the ledger.
type Task struct {
	ID             string
	ConversationID string // Optional creation provenance.
	OwnerUserID    string
	Scope          string
	Name           string
	BlockedBy      []string
	ParentID       string // "" for a top-level task
	// Ordinal is monotonic per (ledger, ParentID) and is NEVER
	// derived from a count of live siblings. A handle freed by a dropped
	// task and then reused would make a coordinator's stale reference
	// silently address a different task.
	Ordinal    int
	Content    string
	ActiveForm string
	Status     Status
	DropReason string
	// Assignee is a childID, not a UUID and not a foreign key:
	// Controller.Spawn returns a childID before the child's engine creates
	// its conversation row, so a FK would make delegation race startup.
	Assignee string
	// Metadata is agent-authored and selectable, never consulted for
	// authority — the same rule executor annotations follow. A label that
	// gates access cannot be asserted by the thing it gates.
	Metadata map[string]string
	// Handle is the dotted ordinal path ("2.1"). Stable for the lifetime of the row. Tools address rows by handle so the model never carries a
	// UUID across turns.
	Handle string
}

func (t Task) Ledger() Ledger { return Ledger{OwnerUserID: t.OwnerUserID, Scope: t.Scope} }

// NewTask is an item being added to the ledger.
type NewTask struct {
	Name                  string
	CreatedByConversation string
	Content               string
	ActiveForm            string
	Metadata              map[string]string
}

// Change is a single status transition, addressed by handle.
type Change struct {
	Handle string
	Status Status
}

// ListFilter selects rows. Without Ledger or OwnerUserID the view spans owners.
type ListFilter struct {
	Ledger     *Ledger
	ScopeUnder string
	// OwnerUserID restricts a non-exact listing to one owner. A non-nil
	// pointer to an empty string selects only unowned rows.
	OwnerUserID    *string
	Assignee       string
	Status         Status
	Metadata       map[string]string
	IncludeDropped bool
	// Limit caps the returned rows, applied last — after handles are
	// assigned and after filtering — so a truncated list never renumbers.
	// Zero means no limit.
	Limit int
	// After is the exclusive scope/handle boundary of an owner-scoped list.
	After ListKey
}

// ListKey orders scopes by name and handles by their numeric ordinal path.
type ListKey struct{ Scope, Handle string }

// Store is the ledger. Every mutation names its target: there is no
// replace-all and no delete, which is what makes it safe for a coordinator
// and a subagent to write to the same tree.
type Store interface {
	// Add appends items under parentHandle ("" for top level).
	Add(ctx context.Context, l Ledger, parentRef string, items []NewTask) ([]Task, error)
	// Update applies changes atomically and returns the named rows.
	Update(ctx context.Context, l Ledger, changes []Change) ([]Task, error)
	// Drop abandons handle and its subtree. Refuses with ErrAssigned when
	// the task or any descendant has a live assignee, changing nothing.
	// Returns the rows newly dropped.
	Drop(ctx context.Context, l Ledger, ref, reason string) ([]Task, error)
	// List returns matching rows with Handle populated.
	List(ctx context.Context, f ListFilter) ([]Task, error)
	// Assign binds a task to an agent by childID.
	Assign(ctx context.Context, l Ledger, ref, assignee string) (Task, error)
	// OrphanAssigned moves an agent's unfinished work to StatusOrphaned,
	// retaining the assignee. Returns the rows it changed, Handle populated;
	// an empty assignee changes nothing and returns nil.
	OrphanAssigned(ctx context.Context, assignee string) ([]Task, error)
	SetContent(ctx context.Context, l Ledger, ref, content string) (Task, error)
	SetName(ctx context.Context, l Ledger, ref, name string) (Task, error)
	// SetBlockedBy may distinguish foreign-ledger UUIDs internally. Caller-facing
	// adapters must hide foreign-owner row existence.
	SetBlockedBy(ctx context.Context, l Ledger, ref string, blockerRefs []string) (Task, error)
	Frontier(ctx context.Context, l Ledger, metadata map[string]string, limit int) ([]Task, error)
	Claim(ctx context.Context, l Ledger, ref, assignee string) (Task, error)
	Release(ctx context.Context, l Ledger, ref string) (Task, error)
	Ledgers(ctx context.Context, ownerUserID, under string) ([]LedgerSummary, error)
}

// Notice reports one committed ledger mutation.
type Notice struct {
	// Kind is one of the Notice* constants.
	Kind   string
	Ledger Ledger
	// Tasks are the rows the mutation changed, Handle populated.
	Tasks []Task
}

// The kinds of mutation a Notice reports.
const (
	NoticeAdded    = "added"
	NoticeUpdated  = "updated"
	NoticeDropped  = "dropped"
	NoticeAssigned = "assigned"
	NoticeOrphaned = "orphaned"
)

var (
	ErrClaimed       = errors.New("tasks: task is already claimed")
	ErrNotClaimable  = errors.New("tasks: task is not pending")
	ErrCycle         = errors.New("tasks: blocked_by would create a cycle")
	ErrCrossLedger   = errors.New("tasks: blocker is in another ledger")
	ErrBadName       = errors.New("tasks: invalid task name")
	ErrNameTaken     = errors.New("tasks: task name already used in this ledger")
	ErrEmptyAssignee = errors.New("tasks: a claim requires an assignee")
	ErrNotFound      = errors.New("tasks: no such handle")
	ErrAssigned      = errors.New("tasks: task is assigned to a live agent")
	ErrInvalidStatus = errors.New("tasks: invalid status")
	ErrDropReason    = errors.New("tasks: a drop requires a reason")
)

// ResolutionChange carries the complete task_update intent. Ref may be a
// handle or alias; a transactional writer resolves it after taking the ledger
// lock and uses the resolved handle for its resolution memory key.
type ResolutionChange struct {
	Ref              string
	Status           *Status
	Name, Resolution *string
}

type ResolutionWriter interface {
	UpdateTaskResolution(context.Context, Ledger, []ResolutionChange) ([]Task, error)
}
