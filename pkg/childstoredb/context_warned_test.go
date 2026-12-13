// SPDX-License-Identifier: Apache-2.0

package childstoredb

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/protocol"
)

func TestContextWarnedRoundTrip(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := t.Context()
	pool := testPool(t)
	s := New(pool)
	id := "c_warned_" + uuid.NewString()
	t.Cleanup(func() {
		_, err := pool.Exec(context.Background(), `DELETE FROM conversations.child WHERE child_id = $1`, id)
		c.NoError(err)
	})
	rec := childstore.ChildRecord{ChildID: id, Kind: protocol.KindFundi, Status: string(protocol.StatusExited), SpawnedAt: time.Now()}
	c.NoError(s.Upsert(ctx, rec))
	got, err := s.ContextWarned(ctx, id)
	c.NoError(err)
	c.False(got)
	before := findRecord(t, s, id)
	c.NoError(s.SetContextWarned(ctx, id, true))
	c.EqDeep(before, findRecord(t, s, id), "targeted update leaves child snapshot untouched")
	c.NoError(s.Upsert(ctx, rec), "stale snapshot does not clear warning")
	got, err = s.ContextWarned(ctx, id)
	c.NoError(err)
	c.True(got)
	c.NoError(s.SetContextWarned(ctx, id, false))
	got, err = s.ContextWarned(ctx, id)
	c.NoError(err)
	c.False(got)
	c.NoError(s.Delete(ctx, id))
	c.NoError(s.SetContextWarned(ctx, id, true))
	_, err = s.ContextWarned(ctx, id)
	c.True(errors.Is(err, childstore.ErrNotFound))
	c.NoError(pool.QueryRow(ctx, `SELECT context_warned FROM conversations.child WHERE child_id = $1`, id).Scan(&got))
	c.False(got, "closed row was not rewritten")
}
