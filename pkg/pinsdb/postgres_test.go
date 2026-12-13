// SPDX-License-Identifier: Apache-2.0

package pinsdb_test

import (
	"context"

	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/pins"
	"go.graveland.dev/rafiki/pkg/pinsdb"
	"go.graveland.dev/rafiki/pkg/store"
)

func TestPinStoreLifecycle(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := t.Context()
	dsn := os.Getenv("RAFIKI_TEST_DSN")
	if dsn == "" {
		t.Skip("RAFIKI_TEST_DSN not set")
	}
	pool, err := pgxpool.New(ctx, dsn)
	c.NoError(err)
	t.Cleanup(pool.Close)
	c.NoError(store.Migrate(ctx, pool))
	s := pinsdb.New(pool)
	from := uuid.NewString()
	to := uuid.NewString()
	t.Cleanup(func() {
		_, err := pool.Exec(context.Background(), `DELETE FROM conversations.child_pin WHERE child_id IN ($1, $2)`, from, to)
		c.NoError(err)
	})
	stamp := time.Unix(1, 0)
	fields := pins.Pin{ChildID: from, OwnerUserID: "owner", Source: pins.SourceOperator,
		Kind: pins.KindMemory, Path: "project.example", Why: "reason", CreatedAt: stamp}
	second, err := s.Add(ctx, fields)
	c.NoError(err)
	c.True(strings.HasPrefix(second.ID, "pin_"))
	id, err := uuid.Parse(strings.TrimPrefix(second.ID, "pin_"))
	c.NoError(err)
	c.Eq(uuid.Version(7), id.Version())
	first, err := s.Add(ctx, pins.Pin{ID: "a_" + from, ChildID: from, OwnerUserID: "owner",
		Source: pins.SourceAgent, Kind: pins.KindText, Body: "verbatim\n", CreatedAt: stamp})
	c.NoError(err)
	removed, err := s.Add(ctx, pins.Pin{ChildID: from, Source: pins.SourceAgent, Kind: pins.KindText, Body: "deleted"})
	c.NoError(err)
	c.True(!removed.CreatedAt.IsZero())
	c.True(errors.Is(s.Delete(ctx, to, removed.ID), pins.ErrNotFound))
	c.NoError(s.Delete(ctx, from, removed.ID))
	c.True(errors.Is(s.Delete(ctx, from, removed.ID), pins.ErrNotFound))
	var tombstone bool
	c.NoError(pool.QueryRow(ctx, `SELECT deleted_at IS NOT NULL FROM conversations.child_pin WHERE id = $1`, removed.ID).Scan(&tombstone))
	c.True(tombstone)
	got, err := s.List(ctx, from)
	c.NoError(err)
	c.EqDeep([]pins.Pin{first, second}, got)
	count, err := s.CopyTo(ctx, from, to, "new-owner")
	c.NoError(err)
	c.Eq(2, count)
	copied, err := s.List(ctx, to)
	c.NoError(err)
	c.Eq(2, len(copied))
	for i, cp := range copied {
		c.True(got[i].ID != cp.ID)
		want := got[i]
		want.ID, want.CreatedAt, want.ChildID, want.OwnerUserID = cp.ID, cp.CreatedAt, to, "new-owner"
		c.EqDeep(want, cp)
	}
	still, err := s.List(ctx, from)
	c.NoError(err)
	c.EqDeep(got, still)
}
