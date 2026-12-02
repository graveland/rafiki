package recall

import (
	"context"
	"strings"
	"time"
)

// OpDeleteTree identifies one deletion event at the root of a removed subtree.
const OpDeleteTree = "delete_tree"

// Change reports one committed change to an owner's tree.
type Change struct {
	Kind          string
	OwnerUserID   string
	Path          string
	Name          string
	Op            string
	WriterChildID string
	FirstLine     string
	At            time.Time
}

// HumanOnly reports whether a change belongs exclusively on an authorized
// named-owner stream. An aggregate delete has no member list, so a subtree
// which could contain an anchor is private even if it only removed other rows.
func (ch Change) HumanOnly() bool {
	if ch.Kind != "memory" {
		return false
	}
	if ch.Op == OpDeleteTree {
		return TreeDeleteNeedsMemberNotices(ch.Path)
	}
	return ClassifyKey(ch.Path, ch.Name) == KeyAnchor
}

func TreeDeleteNeedsMemberNotices(path string) bool {
	return path == "projects" || (strings.HasPrefix(path, "projects.") && strings.Count(path, ".") == 1)
}

// ObserveMemoryTreeDeletion publishes only after a successful commit. For an
// anchor-capable root, send exact deletes so a subscriber receives only events
// for members visible to it and within its own prefix. A legacy/incomplete
// receipt can only yield a human-only aggregate at those roots (see HumanOnly).
func ObserveMemoryTreeDeletion(publish func(Change), owner, path, writerChild string, deletedCount int64, committedKeys []MemoryKey) {
	if deletedCount <= 0 {
		return
	}
	ch := Change{Kind: "memory", OwnerUserID: owner, Path: path, Op: OpDeleteTree, WriterChildID: writerChild, At: time.Now()}
	if TreeDeleteNeedsMemberNotices(path) && int64(len(committedKeys)) == deletedCount {
		ch.Op = "delete"
		for _, key := range committedKeys {
			ch.Path, ch.Name = key.Path, key.Name
			publish(ch)
		}
		return
	}
	publish(ch)
}

type writerChildKey struct{}

// WithWriterChild attaches the writer to deletes, which have no Writer argument.
func WithWriterChild(ctx context.Context, childID string) context.Context {
	return context.WithValue(ctx, writerChildKey{}, childID)
}

func writerChildFrom(ctx context.Context) string {
	id, _ := ctx.Value(writerChildKey{}).(string)
	return id
}

type observingStore struct {
	Store
	fn func(Change)
}

// Observing calls fn after successful content changes, never inside the store's
// transaction. Reads and verification do not notify. A move emits two changes.
func Observing(st Store, fn func(Change)) Store {
	return &observingStore{Store: st, fn: fn}
}

// ChangeFirstLine renders the single-line preview shared by tree changes.
func ChangeFirstLine(body string) string {
	line, _, _ := strings.Cut(body, "\n")
	line = strings.TrimSuffix(line, "\r")
	n := 0
	for i := range line {
		if n == 120 {
			return line[:i]
		}
		n++
	}
	return line
}

func (s *observingStore) report(owner, path, name, op, child, body string, at time.Time) {
	s.fn(Change{Kind: "memory", OwnerUserID: owner, Path: path, Name: name, Op: op, WriterChildID: child, FirstLine: ChangeFirstLine(body), At: at})
}

func (s *observingStore) write(owner, op string, w Writer, m Memory, err error) (Memory, error) {
	if err == nil && !m.Unchanged && m.WriteReviewDisposition() != ReviewPending {
		s.report(owner, m.Path, m.Name, op, w.ChildID, m.Body, time.Now())
	}
	return m, err
}

func (s *observingStore) PutMemory(ctx context.Context, owner string, m Memory, o PutOpts) (Memory, error) {
	out, err := s.Store.PutMemory(ctx, owner, m, o)
	return s.write(owner, "put", o.Writer, out, err)
}

func (s *observingStore) EditMemory(ctx context.Context, owner, path, name, oldString, newString string, w Writer) (Memory, error) {
	m, err := s.Store.EditMemory(ctx, owner, path, name, oldString, newString, w)
	return s.write(owner, "edit", w, m, err)
}

func (s *observingStore) AppendMemory(ctx context.Context, owner, path, name, text string, w Writer) (Memory, error) {
	m, err := s.Store.AppendMemory(ctx, owner, path, name, text, w)
	return s.write(owner, "append", w, m, err)
}

func (s *observingStore) MoveMemory(ctx context.Context, owner, fromPath, fromName, toPath, toName string, w Writer, expectSourceID *string) (Memory, error) {
	m, err := s.Store.MoveMemory(ctx, owner, fromPath, fromName, toPath, toName, w, expectSourceID)
	if err == nil {
		at := time.Now()
		s.report(owner, fromPath, fromName, "delete", w.ChildID, "", at)
		if m.WriteReviewDisposition() != ReviewPending {
			s.report(owner, m.Path, m.Name, "move", w.ChildID, m.Body, at)
		}
	}
	return m, err
}

func (s *observingStore) CopyMemory(ctx context.Context, owner, fromPath, fromName, toPath, toName string, w Writer) (Memory, error) {
	m, err := s.Store.CopyMemory(ctx, owner, fromPath, fromName, toPath, toName, w)
	return s.write(owner, "copy", w, m, err)
}

func (s *observingStore) DeleteMemory(ctx context.Context, owner, path, name string) error {
	_, err := s.DeleteMemoryWithReview(ctx, owner, path, name)
	return err
}

var _ MemoryDeleteReviewer = (*observingStore)(nil)

func (s *observingStore) DeleteMemoryWithReview(ctx context.Context, owner, path, name string) (ReviewDisposition, error) {
	var outcome ReviewDisposition
	var err error
	if backend, ok := s.Store.(MemoryDeleteReviewer); ok {
		outcome, err = backend.DeleteMemoryWithReview(ctx, owner, path, name)
	} else {
		// Legacy stores can delete ordinary memory but cannot give a reliable
		// receipt or implement the protected mutation contract.
		if ClassifyKey(path, name) != KeyOrdinary {
			return ReviewNone, ErrProtectedMemory
		}
		err = s.Store.DeleteMemory(ctx, owner, path, name)
	}
	if err != nil {
		return ReviewNone, err
	}
	if outcome == ReviewNone {
		s.report(owner, path, name, "delete", writerChildFrom(ctx), "", time.Now())
	}
	return outcome, nil
}

func (s *observingStore) DeleteMemoryTree(ctx context.Context, owner, path string, expectCount *int32) (DeleteTreeResult, error) {
	var result DeleteTreeResult
	var keys []MemoryKey
	var err error
	if backend, ok := s.Store.(MemoryTreeDeleteObserver); ok && TreeDeleteNeedsMemberNotices(path) {
		result, keys, err = backend.DeleteMemoryTreeWithKeys(ctx, owner, path, expectCount)
	} else {
		result, err = s.Store.DeleteMemoryTree(ctx, owner, path, expectCount)
	}
	if err == nil {
		ObserveMemoryTreeDeletion(s.fn, owner, path, writerChildFrom(ctx), int64(result.Deleted), keys)
	}
	return result, err
}

func (s *observingStore) DeleteMemoriesByID(ctx context.Context, owner string, ids []string) ([]MemoryKey, error) {
	keys, err := s.Store.DeleteMemoriesByID(ctx, owner, ids)
	if err == nil {
		at := time.Now()
		for _, key := range keys {
			s.report(owner, key.Path, key.Name, "delete", writerChildFrom(ctx), "", at)
		}
	}
	return keys, err
}

// MemoryLifecycleStore is the observed lifecycle port. Raw stores expose
// receipts on a separate interface, so callers cannot drop notices by mistake.
type MemoryLifecycleStore interface {
	ListMemoryTrash(context.Context, MemoryTrashQuery) (MemoryTrashPage, error)
	RestoreMemory(context.Context, RestoreMemorySpec) (LifecycleResult, error)
	MoveMemoryTree(context.Context, MoveMemoryTreeSpec) (LifecycleResult, error)
	DeleteMemoryTreeLifecycle(context.Context, string, *int32, bool) (LifecycleResult, error)
	DeleteMemoriesLifecycle(context.Context, []string, bool) (LifecycleResult, error)
}

type MemoryLifecycleReceipts interface {
	ListMemoryTrash(context.Context, MemoryTrashQuery) (MemoryTrashPage, error)
	RestoreMemoryLifecycle(context.Context, RestoreMemorySpec) (LifecycleResult, []Change, error)
	MoveMemoryTreeLifecycle(context.Context, MoveMemoryTreeSpec) (LifecycleResult, []Change, error)
	DeleteMemoryTreeLifecycle(context.Context, string, *int32, bool) (LifecycleResult, []MemoryKey, error)
	DeleteMemoriesLifecycle(context.Context, []string, bool) (LifecycleResult, []MemoryKey, error)
}

// ObservedMemoryLifecycle fails closed if either the observer or the guarded
// backend is missing. Both Control and MCP share the same observed instance.
func ObservedMemoryLifecycle(st Store) (MemoryLifecycleStore, bool) {
	obs, ok := st.(*observingStore)
	if !ok {
		return nil, false
	}
	raw, ok := obs.Store.(MemoryLifecycleReceipts)
	if !ok {
		return nil, false
	}
	return observingLifecycle{obs, raw}, true
}

type observingLifecycle struct {
	obs *observingStore
	raw MemoryLifecycleReceipts
}

func (s observingLifecycle) ListMemoryTrash(ctx context.Context, q MemoryTrashQuery) (MemoryTrashPage, error) {
	return s.raw.ListMemoryTrash(ctx, q)
}
func (s observingLifecycle) RestoreMemory(ctx context.Context, spec RestoreMemorySpec) (LifecycleResult, error) {
	r, ch, err := s.raw.RestoreMemoryLifecycle(ctx, spec)
	if err == nil {
		s.obs.committed(ctx, ch)
	}
	return r, err
}
func (s observingLifecycle) MoveMemoryTree(ctx context.Context, spec MoveMemoryTreeSpec) (LifecycleResult, error) {
	r, ch, err := s.raw.MoveMemoryTreeLifecycle(ctx, spec)
	if err == nil {
		s.obs.committed(ctx, ch)
	}
	return r, err
}
func (s observingLifecycle) DeleteMemoryTreeLifecycle(ctx context.Context, path string, count *int32, lift bool) (LifecycleResult, error) {
	r, keys, err := s.raw.DeleteMemoryTreeLifecycle(ctx, path, count, lift)
	a := ActorFromContext(ctx)
	if err == nil {
		ObserveMemoryTreeDeletion(s.obs.fn, a.OwnerUserID, path, a.ChildID, r.Memories, keys)
	}
	return r, err
}
func (s observingLifecycle) DeleteMemoriesLifecycle(ctx context.Context, ids []string, lift bool) (LifecycleResult, error) {
	r, keys, err := s.raw.DeleteMemoriesLifecycle(ctx, ids, lift)
	if err == nil {
		ch := make([]Change, 0, len(keys))
		for _, k := range keys {
			ch = append(ch, Change{Kind: "memory", Op: "delete", Path: k.Path, Name: k.Name})
		}
		s.obs.committed(ctx, ch)
	}
	return r, err
}
func (s *observingStore) committed(ctx context.Context, changes []Change) {
	a := ActorFromContext(ctx)
	at := time.Now()
	for _, ch := range changes {
		ch.OwnerUserID, ch.WriterChildID, ch.At = a.OwnerUserID, a.ChildID, at
		s.fn(ch)
	}
}

// EnlistedMemoryObserver obtains the existing observer before starting an
// enlisted write. Invoke the result only after its owning transaction commits.
func EnlistedMemoryObserver(st Store) (func(context.Context, []Memory), bool) {
	obs, ok := st.(*observingStore)
	if !ok {
		return nil, false
	}
	return func(ctx context.Context, ms []Memory) {
		a := ActorFromContext(ctx)
		for _, m := range ms {
			_, _ = obs.write(a.OwnerUserID, "put", Writer{ChildID: a.ChildID, ConversationID: a.ConversationID}, m, nil)
		}
	}, true
}
