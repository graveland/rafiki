package tasks

import (
	"context"
	"sort"
)

// Notifying reports committed mutations synchronously to notify.
func Notifying(inner Store, notify func(Notice)) Store {
	if notify == nil {
		return inner
	}
	return &notifyingStore{Store: inner, notify: notify}
}

type notifyingStore struct {
	Store
	notify func(Notice)
}

func (s *notifyingStore) report(kind string, l Ledger, rows []Task, err error) ([]Task, error) {
	if err == nil && len(rows) > 0 {
		s.notify(Notice{Kind: kind, Ledger: l, Tasks: rows})
	}
	return rows, err
}

func (s *notifyingStore) one(kind string, l Ledger, t Task, err error) (Task, error) {
	if err == nil {
		s.notify(Notice{Kind: kind, Ledger: l, Tasks: []Task{t}})
	}
	return t, err
}

func (s *notifyingStore) Add(ctx context.Context, l Ledger, parent string, items []NewTask) ([]Task, error) {
	rows, err := s.Store.Add(ctx, l, parent, items)
	return s.report(NoticeAdded, l, rows, err)
}
func (s *notifyingStore) Update(ctx context.Context, l Ledger, changes []Change) ([]Task, error) {
	rows, err := s.Store.Update(ctx, l, changes)
	return s.report(NoticeUpdated, l, rows, err)
}
func (s *notifyingStore) Drop(ctx context.Context, l Ledger, ref, reason string) ([]Task, error) {
	rows, err := s.Store.Drop(ctx, l, ref, reason)
	return s.report(NoticeDropped, l, rows, err)
}
func (s *notifyingStore) Assign(ctx context.Context, l Ledger, ref, assignee string) (Task, error) {
	t, err := s.Store.Assign(ctx, l, ref, assignee)
	return s.one(NoticeAssigned, l, t, err)
}
func (s *notifyingStore) Claim(ctx context.Context, l Ledger, ref, assignee string) (Task, error) {
	t, err := s.Store.Claim(ctx, l, ref, assignee)
	return s.one(NoticeAssigned, l, t, err)
}
func (s *notifyingStore) Release(ctx context.Context, l Ledger, ref string) (Task, error) {
	t, err := s.Store.Release(ctx, l, ref)
	return s.one(NoticeUpdated, l, t, err)
}
func (s *notifyingStore) SetContent(ctx context.Context, l Ledger, ref, content string) (Task, error) {
	t, err := s.Store.SetContent(ctx, l, ref, content)
	return s.one(NoticeUpdated, l, t, err)
}

func (s *notifyingStore) SetName(ctx context.Context, l Ledger, ref, name string) (Task, error) {
	t, err := s.Store.SetName(ctx, l, ref, name)
	return s.one(NoticeUpdated, l, t, err)
}
func (s *notifyingStore) SetBlockedBy(ctx context.Context, l Ledger, ref string, refs []string) (Task, error) {
	t, err := s.Store.SetBlockedBy(ctx, l, ref, refs)
	return s.one(NoticeUpdated, l, t, err)
}
func (s *notifyingStore) OrphanAssigned(ctx context.Context, assignee string) ([]Task, error) {
	rows, err := s.Store.OrphanAssigned(ctx, assignee)
	if err != nil {
		return rows, err
	}
	NotifyOrphaned(rows, s.notify)
	return rows, nil
}

// NotifyOrphaned projects committed exits to the same ledger notices whether
// they completed in the exit path or in the durable reconciliation pass.
func NotifyOrphaned(rows []Task, notify func(Notice)) {
	ordered := append([]Task(nil), rows...)
	SortTasks(ordered)
	for len(ordered) > 0 {
		l := ordered[0].Ledger()
		n := sort.Search(len(ordered), func(i int) bool { return ordered[i].Ledger() != l })
		kind := NoticeOrphaned
		if !l.IsChild() {
			kind = NoticeUpdated
		}
		notify(Notice{Kind: kind, Ledger: l, Tasks: ordered[:n]})
		ordered = ordered[n:]
	}
}
