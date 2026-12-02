package recalldb

import (
	"context"
	"github.com/jackc/pgx/v5"
	"testing"
	"time"

	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/recall"
	"go.graveland.dev/rafiki/pkg/tasks"
	"go.graveland.dev/rafiki/pkg/tasksdb"
)

func TestMemoryRenameInverseAndExpiry(t *testing.T) {
	s, p := testStore(t)
	c := assert.NewAborting(t)
	owner := insertUser(t, p, "owner")
	ctx := humanMemoryContext(t.Context(), owner)
	old, err := s.PutMemory(ctx, owner, recall.Memory{Path: "projects.src.notes", Name: "note", Body: "original"}, recall.PutOpts{})
	c.NoError(err)
	spec := recall.MoveMemoryTreeSpec{Source: "projects.src", Destination: "projects.dst", ExpectCount: new(int64(1))}
	r, ch, err := s.MoveMemoryTreeLifecycle(ctx, spec)
	c.NoError(err)
	c.Eq(int64(1), r.Memories)
	c.Len(ch, 2)
	m, err := s.GetMemory(ctx, owner, "projects.dst.notes", "note")
	c.NoError(err)
	c.Eq(old.ID, m.ID)
	c.Eq(old.Version+1, m.Version)
	r, _, err = s.MoveMemoryTreeLifecycle(ctx, recall.MoveMemoryTreeSpec{InverseBatchID: r.BatchID})
	c.NoError(err)
	c.Eq(int64(1), r.Memories)
	m, err = s.GetMemory(ctx, owner, old.Path, old.Name)
	c.NoError(err)
	c.Eq(old.ID, m.ID)
	_, err = s.PutMemory(ctx, owner, recall.Memory{Path: old.Path, Name: "expiring", Body: "original", ValidUntil: new(time.Now().Add(time.Hour))}, recall.PutOpts{})
	c.NoError(err)
	r, ch, err = s.MoveMemoryTreeLifecycle(ctx, recall.MoveMemoryTreeSpec{Source: old.Path, Destination: "user.auto-load"})
	c.ErrorIs(err, recall.ErrInvalidInstruction)
	c.Len(ch, 0)
	c.Eq(int64(0), r.Memories)
	_, err = s.GetMemory(ctx, owner, old.Path, old.Name)
	c.NoError(err)
}

func TestMemoryRenameInverseRefusesLaterAdditions(t *testing.T) {
	s, p := testStore(t)
	c := assert.NewAborting(t)
	owner := insertUser(t, p, "owner")
	ctx := humanMemoryContext(t.Context(), owner)
	_, err := s.PutMemory(ctx, owner, recall.Memory{Path: "source", Name: "note", Body: "x"}, recall.PutOpts{})
	c.NoError(err)
	r, _, err := s.MoveMemoryTreeLifecycle(ctx, recall.MoveMemoryTreeSpec{Source: "source", Destination: "destination"})
	c.NoError(err)
	_, err = s.PutMemory(ctx, owner, recall.Memory{Path: "destination", Name: "second", Body: "x"}, recall.PutOpts{})
	c.NoError(err)
	extra, err := s.GetMemory(ctx, owner, "destination", "second")
	c.NoError(err)
	c.NoError(s.DeleteMemory(ctx, owner, "destination", "second"))
	rekey, _, err := s.RestoreMemoryLifecycle(ctx, recall.RestoreMemorySpec{ID: extra.ID, RestoreAs: &recall.MemoryKey{Path: "elsewhere", Name: "second"}})
	c.NoError(err)
	c.Eq(int64(1), rekey.Memories)
	out, ch, err := s.MoveMemoryTreeLifecycle(ctx, recall.MoveMemoryTreeSpec{InverseBatchID: r.BatchID})
	c.NoError(err)
	c.Len(ch, 0)
	c.Len(out.Conflicts, 1)
	c.Eq(recall.ConflictDiverged, out.Conflicts[0].Kind)
}

func TestMemoryRenameTaskOnlyAndInverseRevision(t *testing.T) {
	s, p := testStore(t)
	c := assert.NewAborting(t)
	owner := insertUser(t, p, "owner")
	ctx := humanMemoryContext(t.Context(), owner)
	db := tasksdb.NewPostgresStore(p)
	from := tasks.Ledger{OwnerUserID: owner, Scope: "projects.src.implicit"}
	to := tasks.Ledger{OwnerUserID: owner, Scope: "projects.dst.implicit"}
	rows, err := db.Add(ctx, from, "", []tasks.NewTask{{Content: "before", Name: "alias"}})
	c.NoError(err)
	_, err = db.Add(ctx, to, "", []tasks.NewTask{{Content: "occupied", Name: "alias"}})
	c.NoError(err)
	spec := recall.MoveMemoryTreeSpec{Source: "projects.src", Destination: "projects.dst", ExpectCount: new(int64(1))}
	r, ch, err := s.MoveMemoryTreeLifecycle(ctx, spec)
	c.NoError(err)
	c.Len(ch, 0)
	c.Len(r.Conflicts, 1)
	c.Eq(recall.ConflictOccupied, r.Conflicts[0].Kind)
	spec.Destination = "projects.new"
	to.Scope = "projects.new.implicit"
	r, ch, err = s.MoveMemoryTreeLifecycle(ctx, spec)
	c.NoError(err)
	c.Eq(int64(1), r.Tasks)
	c.Eq(int64(0), r.Memories)
	c.Len(ch, 2)
	restored, _, err := s.MoveMemoryTreeLifecycle(ctx, recall.MoveMemoryTreeSpec{InverseBatchID: r.BatchID})
	c.NoError(err)
	c.Eq(int64(1), restored.Tasks)
	r, _, err = s.MoveMemoryTreeLifecycle(ctx, spec)
	c.NoError(err)
	c.Eq(int64(1), r.Tasks)
	edited, err := db.SetContent(ctx, to, "alias", "after")
	c.NoError(err)
	c.Eq(rows[0].ID, edited.ID)
	c.Eq(rows[0].Ordinal, edited.Ordinal)
	refused, ch, err := s.MoveMemoryTreeLifecycle(ctx, recall.MoveMemoryTreeSpec{InverseBatchID: r.BatchID})
	c.NoError(err)
	c.Len(ch, 0)
	c.Len(refused.Conflicts, 1)
	c.Eq(recall.ConflictDiverged, refused.Conflicts[0].Kind)
}

func TestMemoryRenameCarriesTaskResolution(t *testing.T) {
	s, p := testStore(t)
	c := assert.NewAborting(t)
	owner := insertUser(t, p, "owner")
	ctx := humanMemoryContext(t.Context(), owner)
	db := tasksdb.NewPostgresStore(p)
	from := tasks.Ledger{OwnerUserID: owner, Scope: "projects.src"}
	_, err := db.Add(ctx, from, "", []tasks.NewTask{{Content: "before", Name: "alias"}})
	c.NoError(err)
	_, err = s.PutMemory(ctx, owner, recall.Memory{Path: "projects.src.tasks.1", Name: "resolution", Body: "saved"}, recall.PutOpts{})
	c.NoError(err)
	r, _, err := s.MoveMemoryTreeLifecycle(ctx, recall.MoveMemoryTreeSpec{Source: "projects.src", Destination: "projects.dst", ExpectCount: new(int64(2))})
	c.NoError(err)
	c.Eq(int64(1), r.Memories)
	c.Eq(int64(1), r.Tasks)
	m, err := s.GetMemory(ctx, owner, "projects.dst.tasks.1", "resolution")
	c.NoError(err)
	c.Eq("saved", m.Body)
}

func TestMemoryRenameInverseRechecksAfterNamespaceWait(t *testing.T) {
	s, p := testStore(t)
	c := assert.NewAborting(t)
	owner := insertUser(t, p, "owner")
	ctx := humanMemoryContext(t.Context(), owner)
	_, err := s.PutMemory(ctx, owner, recall.Memory{Path: "source", Name: "note", Body: "x"}, recall.PutOpts{})
	c.NoError(err)
	r, _, err := s.MoveMemoryTreeLifecycle(ctx, recall.MoveMemoryTreeSpec{Source: "source", Destination: "destination"})
	c.NoError(err)
	var result recall.LifecycleResult
	errs := blockedMemoryWrites(t, s, func(ctx context.Context, tx pgx.Tx) error {
		if err := LockMemoryNamespace(ctx, tx, owner); err != nil {
			return err
		}
		_, err := s.PutMemoryTx(humanMemoryContext(ctx, owner), tx, owner, recall.Memory{Path: "destination", Name: "later", Body: "added"}, recall.PutOpts{})
		return err
	}, func(ctx context.Context) error {
		var err error
		result, _, err = s.MoveMemoryTreeLifecycle(humanMemoryContext(ctx, owner), recall.MoveMemoryTreeSpec{InverseBatchID: r.BatchID})
		return err
	})
	c.NoError(errs[0])
	c.Len(result.Conflicts, 1)
	c.Eq(recall.ConflictDiverged, result.Conflicts[0].Kind)
}

func TestMemoryRenameRechecksDestinationAfterNamespaceWait(t *testing.T) {
	s, p := testStore(t)
	c := assert.NewAborting(t)
	owner := insertUser(t, p, "owner")
	ctx := humanMemoryContext(t.Context(), owner)
	_, err := s.PutMemory(ctx, owner, recall.Memory{Path: "source", Name: "m", Body: "before"}, recall.PutOpts{})
	c.NoError(err)
	var result recall.LifecycleResult
	errs := blockedMemoryWrites(t, s, func(ctx context.Context, tx pgx.Tx) error {
		if err := LockMemoryNamespace(ctx, tx, owner); err != nil {
			return err
		}
		_, err := s.PutMemoryTx(humanMemoryContext(ctx, owner), tx, owner, recall.Memory{Path: "destination", Name: "new", Body: "create wins"}, recall.PutOpts{})
		return err
	}, func(ctx context.Context) error {
		var err error
		result, _, err = s.MoveMemoryTreeLifecycle(humanMemoryContext(ctx, owner), recall.MoveMemoryTreeSpec{Source: "source", Destination: "destination"})
		return err
	})
	c.NoError(errs[0])
	c.Len(result.Conflicts, 1)
	c.Eq(recall.ConflictOccupied, result.Conflicts[0].Kind)
}

func TestMemoryRenameRefusesResolutionCommittedWhileWaiting(t *testing.T) {
	s, p := testStore(t)
	c := assert.NewAborting(t)
	owner := insertUser(t, p, "owner")
	ctx := humanMemoryContext(t.Context(), owner)
	db := tasksdb.NewPostgresStore(p)
	l := tasks.Ledger{OwnerUserID: owner, Scope: "projects.src"}
	_, err := db.Add(ctx, l, "", []tasks.NewTask{{Content: "work", Name: "alias"}})
	c.NoError(err)
	ready, finish := make(chan struct{}), make(chan struct{})
	defer func() {
		select {
		case <-finish:
		default:
			close(finish)
		}
	}()
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	result := make(chan error, 1)
	go func() {
		_, err := db.UpdateWithResolution(ctx, l, []tasks.ResolutionChange{{Ref: "alias", Status: new(tasks.StatusCompleted), Resolution: new("decision")}}, func(tx pgx.Tx, row tasks.Task, body string) error {
			_, err := s.PutMemoryTx(ctx, tx, owner, recall.Memory{Path: l.Scope + ".tasks." + row.Handle, Name: "resolution", Body: body}, recall.PutOpts{})
			close(ready)
			select {
			case <-finish:
			case <-ctx.Done():
			}
			return err
		})
		result <- err
	}()
	select {
	case <-ready:
	case err := <-result:
		t.Fatal(err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	moved := make(chan struct {
		r   recall.LifecycleResult
		err error
	}, 1)
	go func() {
		r, _, err := s.MoveMemoryTreeLifecycle(ctx, recall.MoveMemoryTreeSpec{Source: l.Scope, Destination: "projects.dst", ExpectCount: new(int64(1))})
		moved <- struct {
			r   recall.LifecycleResult
			err error
		}{r, err}
	}()
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for {
		var waiting bool
		c.NoError(p.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE datname=current_database() AND wait_event_type='Lock' AND position('rafiki.memory.namespace:' IN query)>0)`).Scan(&waiting))
		if waiting {
			break
		}
		select {
		case early := <-moved:
			t.Fatalf("rename did not wait: %+v", early)
		case <-ticker.C:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	close(finish)
	c.NoError(<-result)
	out := <-moved
	c.NoError(out.err)
	c.True(out.r.ActualCount != nil)
	c.Eq(int64(2), *out.r.ActualCount)
}
