// SPDX-License-Identifier: Apache-2.0

package childstoredb

import (
	"testing"
	"time"

	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/protocol"
)

func TestAdoptLineageWriteAndNameFence(t *testing.T) {
	ck := assert.NewAborting(t)
	pool := testPool(t)
	s := New(pool)
	ctx := t.Context()
	p := lineagePrefix()
	source, dest, a, b, collision := p+"_source", p+"_dest", p+"_a", p+"_b", p+"_collision"
	cleanupLineage(t, pool, source, dest, a, b, collision)
	insertLineageChild(t, s, source, "", "", false)
	insertLineageChild(t, s, dest, "", "", false)
	insertLineageChild(t, s, a, source, source, false)
	insertLineageChild(t, s, b, source, source, false)
	insertLineageChild(t, s, collision, dest, dest, false)
	_, err := pool.Exec(ctx, `UPDATE conversations.child SET name = 'worker' WHERE child_id=ANY($1)`, []string{b, collision})
	ck.NoError(err)
	tx, err := pool.Begin(ctx)
	ck.NoError(err)
	_, err = AdoptChildrenTx(ctx, tx, source, dest, "")
	ck.ErrorIs(err, childstore.ErrNameTaken)
	ck.NoError(tx.Rollback(ctx))
	x, _, err := s.ForkSource(ctx, a)
	ck.NoError(err)
	ck.Eq(source, x.ParentID, "the transaction must roll back the earlier successful write")
	ck.NoError(s.Delete(ctx, collision))
	tx, err = pool.Begin(ctx)
	ck.NoError(err)
	changes, err := AdoptChildrenTx(ctx, tx, source, dest, "")
	ck.NoError(err)
	ck.Len(changes, 2)
	ck.NoError(tx.Commit(ctx))
	ck.NoError(s.Upsert(ctx, childstore.ChildRecord{ChildID: a, Kind: protocol.KindFundi,
		Status: string(protocol.StatusIdle), SpawnedAt: time.Now(),
		Labels: map[string]string{childstore.LabelParent: source, childstore.LabelRoot: source}}))
	x, _, err = s.ForkSource(ctx, a)
	ck.NoError(err)
	ck.Eq(dest, x.ParentID, "a stale full-row write must not undo adoption")
	ck.Eq(dest, x.RootID)
}
