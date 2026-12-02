package recalldb

import (
	"testing"
	"time"

	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/recall"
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
	c.NoError(s.DeleteMemory(ctx, owner, "destination", "second"))
	out, ch, err := s.MoveMemoryTreeLifecycle(ctx, recall.MoveMemoryTreeSpec{InverseBatchID: r.BatchID})
	c.NoError(err)
	c.Len(ch, 0)
	c.Len(out.Conflicts, 1)
	c.Eq(recall.ConflictDiverged, out.Conflicts[0].Kind)
}

func TestMemoryRenameMemoryOnlyRefusesTaskScopes(t *testing.T) {
	s, p := testStore(t)
	c := assert.NewAborting(t)
	owner := insertUser(t, p, "owner")
	ctx := humanMemoryContext(t.Context(), owner)
	_, err := p.Exec(ctx, `INSERT INTO conversations.tasks(owner_user_id,scope,handle,ordinal,content,active_form) VALUES($1::uuid,'projects.src.implicit','1',1,'t','doing')`, owner)
	c.NoError(err)
	for _, spec := range []recall.MoveMemoryTreeSpec{{Source: "projects.src", Destination: "projects.dst"}, {Source: "projects.dst", Destination: "projects.src"}} {
		r, ch, err := s.MoveMemoryTreeLifecycle(ctx, spec)
		c.ErrorIs(err, recall.ErrLifecycleConflict)
		c.Eq(int64(0), r.Memories)
		c.Len(ch, 0)
	}
}
