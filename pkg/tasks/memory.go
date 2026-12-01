package tasks

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"sync"

	"github.com/google/uuid"
)

// NewMemoryStore returns a process-local ledger store.
func NewMemoryStore() Store { return &memoryStore{rows: make(map[string]*Task)} }

type memoryStore struct {
	mu   sync.Mutex
	rows map[string]*Task
}

func (ms *memoryStore) ledger(l Ledger) []Task {
	var all []Task
	for _, t := range ms.rows {
		if t.Ledger() == l {
			all = append(all, *t)
		}
	}
	return AssignHandles(all)
}

func (ms *memoryStore) snapshot(t Task) Task {
	t.Metadata = maps.Clone(t.Metadata)
	var blockers []string
	for _, id := range t.BlockedBy {
		blockers = append(blockers, ms.rows[id].Handle)
	}
	slices.Sort(blockers)
	t.BlockedBy = blockers
	return t
}

func (ms *memoryStore) snapshots(rows []Task) []Task {
	for i, t := range rows {
		rows[i] = ms.snapshot(t)
	}
	return rows
}

func (ms *memoryStore) resolve(l Ledger, ref string) (*Task, error) {
	var named *Task
	for _, t := range ms.rows {
		if t.Ledger() != l {
			continue
		}
		if t.Handle == ref {
			return t, nil
		}
		if ref != "" && t.Name == ref {
			named = t
		}
	}
	if named != nil {
		return named, nil
	}
	return nil, fmt.Errorf("%w: %q", ErrNotFound, ref)
}

func (ms *memoryStore) Add(ctx context.Context, l Ledger, parentRef string, items []NewTask) ([]Task, error) {
	ms.mu.Lock()
	defer ms.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var parentID string
	if parentRef != "" {
		t, err := ms.resolve(l, parentRef)
		if err != nil {
			return nil, err
		}
		parentID = t.ID
	}
	names := make(map[string]bool)
	next := 0
	for _, t := range ms.rows {
		if t.Ledger() == l {
			names[t.Name] = true
			if t.ParentID == parentID {
				next = max(next, t.Ordinal)
			}
		}
	}
	for _, item := range items {
		if item.Name == "" {
			continue
		}
		if !ValidName(item.Name) {
			return nil, ErrBadName
		}
		if names[item.Name] {
			return nil, ErrNameTaken
		}
		names[item.Name] = true
	}
	added := make(map[string]bool, len(items))
	for _, item := range items {
		next++
		t := &Task{ID: uuid.Must(uuid.NewV7()).String(), ParentID: parentID, Ordinal: next, OwnerUserID: l.OwnerUserID, Scope: l.Scope,
			ConversationID: item.CreatedByConversation, Name: item.Name, Content: item.Content, ActiveForm: item.ActiveForm, Metadata: maps.Clone(item.Metadata), Status: StatusPending}
		if t.Metadata == nil {
			t.Metadata = map[string]string{}
		}
		ms.rows[t.ID] = t
		added[t.ID] = true
	}
	var out []Task
	for _, t := range ms.ledger(l) {
		if added[t.ID] {
			ms.rows[t.ID].Handle = t.Handle
			out = append(out, ms.snapshot(t))
		}
	}
	return out, nil
}

func (ms *memoryStore) Update(ctx context.Context, l Ledger, changes []Change) ([]Task, error) {
	ms.mu.Lock()
	defer ms.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// Validate the whole batch before making any changes.
	targets := make([]*Task, len(changes))
	for i, ch := range changes {
		if !ch.Status.UserSettable() {
			return nil, ErrInvalidStatus
		}
		t, err := ms.resolve(l, ch.Handle)
		if err != nil {
			return nil, err
		}
		targets[i] = t
	}
	for i, t := range targets {
		t.Status = changes[i].Status
	}
	var out []Task
	seen := make(map[string]bool, len(targets))
	for _, t := range targets {
		if !seen[t.ID] {
			seen[t.ID] = true
			out = append(out, ms.snapshot(*t))
		}
	}
	SortTasks(out)
	return out, nil
}

func (ms *memoryStore) Drop(ctx context.Context, l Ledger, ref, reason string) ([]Task, error) {
	ms.mu.Lock()
	defer ms.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if reason == "" {
		return nil, ErrDropReason
	}
	root, err := ms.resolve(l, ref)
	if err != nil {
		return nil, err
	}
	var targets []*Task
	for _, t := range ms.rows {
		if t.Ledger() == l && ScopeContains(root.Handle, t.Handle) {
			if t.Assignee != "" {
				return nil, fmt.Errorf("%w: %s", ErrAssigned, t.Assignee)
			}
			if !t.Status.Terminal() {
				targets = append(targets, t)
			}
		}
	}
	var out []Task
	for _, t := range targets {
		t.Status = StatusDropped
		t.DropReason = reason
		out = append(out, ms.snapshot(*t))
	}
	SortTasks(out)
	return out, nil
}

func (ms *memoryStore) List(ctx context.Context, f ListFilter) ([]Task, error) {
	ms.mu.Lock()
	defer ms.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var out []Task
	for _, t := range ms.rows {
		out = append(out, *t)
	}
	SortTasks(out)
	return ms.snapshots(FilterTasks(out, f)), nil
}

func (ms *memoryStore) mutate(ctx context.Context, l Ledger, ref string, fn func(*Task) error) (Task, error) {
	ms.mu.Lock()
	defer ms.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return Task{}, err
	}
	t, err := ms.resolve(l, ref)
	if err != nil {
		return Task{}, err
	}
	if err := fn(t); err != nil {
		return Task{}, err
	}
	return ms.snapshot(*t), nil
}

func (ms *memoryStore) Assign(ctx context.Context, l Ledger, ref, assignee string) (Task, error) {
	return ms.mutate(ctx, l, ref, func(t *Task) error { t.Assignee = assignee; return nil })
}

func releaseTask(t *Task) {
	t.Metadata["released_from"] = t.Assignee
	t.Assignee = ""
	t.Status = StatusPending
	t.DropReason = ""
}

func (ms *memoryStore) Release(ctx context.Context, l Ledger, ref string) (Task, error) {
	return ms.mutate(ctx, l, ref, func(t *Task) error {
		if t.Status.Terminal() {
			return ErrNotClaimable
		}
		releaseTask(t)
		return nil
	})
}

func (ms *memoryStore) Claim(ctx context.Context, l Ledger, ref, assignee string) (Task, error) {
	if assignee == "" {
		return Task{}, ErrEmptyAssignee
	}
	return ms.mutate(ctx, l, ref, func(t *Task) error {
		if t.Assignee != "" {
			return ErrClaimed
		}
		if t.Status != StatusPending {
			return ErrNotClaimable
		}
		t.Assignee = assignee
		t.Status = StatusInProgress
		return nil
	})
}

func (ms *memoryStore) OrphanAssigned(ctx context.Context, assignee string) ([]Task, error) {
	if assignee == "" {
		return nil, nil
	}
	ms.mu.Lock()
	defer ms.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var out []Task
	for _, t := range ms.rows {
		if t.Assignee != assignee {
			continue
		}
		switch t.Status {
		case StatusPending, StatusInProgress, StatusBlocked:
			if t.Ledger().IsChild() {
				t.Status = StatusOrphaned
			} else {
				releaseTask(t)
			}
			out = append(out, ms.snapshot(*t))
		}
	}
	SortTasks(out)
	return out, nil
}

func (ms *memoryStore) SetContent(ctx context.Context, l Ledger, ref, content string) (Task, error) {
	return ms.mutate(ctx, l, ref, func(t *Task) error {
		t.Content = content
		return nil
	})
}

func (ms *memoryStore) SetName(ctx context.Context, l Ledger, ref, name string) (Task, error) {
	if name != "" && !ValidName(name) {
		return Task{}, ErrBadName
	}
	return ms.mutate(ctx, l, ref, func(t *Task) error {
		if name != "" {
			for _, other := range ms.rows {
				if other.ID != t.ID && other.Ledger() == l && other.Name == name {
					return ErrNameTaken
				}
			}
		}
		t.Name = name
		return nil
	})
}

func (ms *memoryStore) SetBlockedBy(ctx context.Context, l Ledger, ref string, blockerRefs []string) (Task, error) {
	return ms.mutate(ctx, l, ref, func(t *Task) error {
		seen := make(map[string]bool)
		var reaches func(id string) bool
		reaches = func(id string) bool {
			if id == t.ID {
				return true
			}
			if seen[id] {
				return false
			}
			seen[id] = true
			return slices.ContainsFunc(ms.rows[id].BlockedBy, reaches)
		}
		var ids []string
		for _, ref := range blockerRefs {
			b, err := ms.resolve(l, ref)
			if err != nil {
				b = ms.rows[ref]
				if b == nil || b.OwnerUserID != l.OwnerUserID {
					return err
				}
				if b.Ledger() != l {
					return ErrCrossLedger
				}
			}
			if reaches(b.ID) {
				return ErrCycle
			}
			if !slices.Contains(ids, b.ID) {
				ids = append(ids, b.ID)
			}
		}
		t.BlockedBy = ids
		return nil
	})
}

func (ms *memoryStore) Frontier(ctx context.Context, l Ledger, metadata map[string]string, limit int) ([]Task, error) {
	ms.mu.Lock()
	defer ms.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if limit <= 0 {
		limit = 100
	}
	var candidates []Task
	for _, t := range ms.rows {
		if t.Ledger() != l || t.Status != StatusPending || t.Assignee != "" {
			continue
		}
		if slices.ContainsFunc(t.BlockedBy, func(id string) bool { s := ms.rows[id].Status; return s != StatusCompleted && s != StatusDropped }) {
			continue
		}
		candidates = append(candidates, *t)
	}
	SortTasks(candidates)
	return ms.snapshots(FilterTasks(candidates, ListFilter{Metadata: metadata, Limit: limit})), nil
}

func (ms *memoryStore) Ledgers(ctx context.Context, owner, under string) ([]LedgerSummary, error) {
	ms.mu.Lock()
	defer ms.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	byScope := make(map[string]map[Status]int)
	for _, t := range ms.rows {
		if t.OwnerUserID == owner && ScopeContains(under, t.Scope) {
			if byScope[t.Scope] == nil {
				byScope[t.Scope] = make(map[Status]int)
			}
			byScope[t.Scope][t.Status]++
		}
	}
	var out []LedgerSummary
	for _, scope := range slices.Sorted(maps.Keys(byScope)) {
		out = append(out, LedgerSummary{Ledger: Ledger{owner, scope}, Counts: byScope[scope]})
	}
	return out, nil
}
