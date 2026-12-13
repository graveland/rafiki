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
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/pins"
	"go.graveland.dev/rafiki/pkg/pinsdb"
	"go.graveland.dev/rafiki/pkg/store"
)

var allowPolicy = pins.Policy{Check: func(context.Context, string) error { return nil },
	ResolveMemory: func(context.Context, pins.Pin) (string, string, error) { return "resolved", "", nil }}

func setup(t *testing.T) (*pgxpool.Pool, string, string) {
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
	from := uuid.NewString()
	to := uuid.NewString()
	t.Cleanup(func() {
		_, err := pool.Exec(context.Background(), `DELETE FROM conversations.child WHERE child_id IN ($1, $2)`, from, to)
		c.NoError(err)
		_, err = pool.Exec(context.Background(), `DELETE FROM conversations.child_pin_launch WHERE child_id IN ($1, $2)`, from, to)
		c.NoError(err)
		_, err = pool.Exec(context.Background(), `DELETE FROM conversations.child_pin WHERE child_id IN ($1, $2)`, from, to)
		c.NoError(err)
	})
	return pool, from, to
}

func TestPinStoreLifecycle(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := t.Context()
	pool, from, to := setup(t)
	s := pinsdb.New(pool)
	stamp := time.Unix(1, 0)
	fields := pins.Pin{ChildID: from, OwnerUserID: "owner", Source: pins.SourceOperator,
		Kind: pins.KindMemory, Path: "project.example", Why: "reason", CreatedAt: stamp}
	second, err := s.Add(ctx, fields, allowPolicy)
	c.NoError(err)
	c.True(strings.HasPrefix(second.ID, "pin_"))
	id, err := uuid.Parse(strings.TrimPrefix(second.ID, "pin_"))
	c.NoError(err)
	c.Eq(uuid.Version(7), id.Version())
	first, err := s.Add(ctx, pins.Pin{ID: "a_" + from, ChildID: from, OwnerUserID: "owner",
		Source: pins.SourceAgent, Kind: pins.KindText, Body: "verbatim\n", CreatedAt: stamp}, allowPolicy)
	c.NoError(err)
	removed, err := s.Add(ctx, pins.Pin{ChildID: from, Source: pins.SourceAgent, Kind: pins.KindText, Body: "deleted"}, allowPolicy)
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
	count, err := s.CopyTo(ctx, from, to, "new-owner", allowPolicy)
	c.NoError(err)
	c.Eq(2, count)
	copied, err := s.List(ctx, to)
	c.NoError(err)
	c.Eq(2, len(copied))
	for i, cp := range copied {
		c.True(got[i].ID != cp.ID)
		want := got[i]
		want.ID, want.CreatedAt, want.ChildID, want.OwnerUserID = cp.ID, cp.CreatedAt, to, "new-owner"
		want.Source = pins.SourceOperator
		c.EqDeep(want, cp)
	}
	launch, err := allowPolicy.BuildLaunch(ctx, copied)
	c.NoError(err)
	c.Eq("## Pinned instructions\n\nverbatim\n\n\nresolved", launch.Snapshot().Section())
	still, err := s.List(ctx, from)
	c.NoError(err)
	c.EqDeep(got, still)
}

func TestPinAdmissionSerializesCountAndRenderedBytes(t *testing.T) {
	for _, test := range []string{"count", "joined-rendered-bytes", "grown-memory"} {
		t.Run(test, func(t *testing.T) {
			c := assert.NewAborting(t)
			ctx := t.Context()
			pool, child, _ := setup(t)
			s := pinsdb.New(pool)
			policy := allowPolicy
			text := pins.Pin{ChildID: child, Source: pins.SourceAgent, Kind: pins.KindText, Body: "new"}
			switch test {
			case "count":
				for range pins.MaxPins - 1 {
					_, err := s.Add(ctx, text, policy)
					c.NoError(err)
				}
			case "joined-rendered-bytes":
				// Exactly fits one note plus its block, including the block join, but not two.
				op := pins.Pin{ChildID: child, Source: pins.SourceOperator, Kind: pins.KindText, Body: "body"}
				frame, err := policy.BuildLaunch(ctx, []pins.Pin{op, text})
				c.NoError(err)
				op.Body += strings.Repeat("x", pins.MaxRenderedBytes-len(frame.Snapshot().Section()))
				_, err = s.Add(ctx, op, policy)
				c.NoError(err)
			case "grown-memory":
				body := "old"
				policy.ResolveMemory = func(context.Context, pins.Pin) (string, string, error) { return body, "", nil }
				mem := pins.Pin{ChildID: child, Source: pins.SourceOperator, Kind: pins.KindMemory, Path: "note.path"}
				_, err := s.Add(ctx, mem, policy)
				c.NoError(err)
				frame, err := policy.BuildLaunch(ctx, []pins.Pin{mem, text})
				c.NoError(err)
				body += strings.Repeat("x", pins.MaxRenderedBytes-len(frame.Snapshot().Section()))
			}
			start, result := make(chan struct{}), make(chan error, 2)
			for range 2 {
				go func() { <-start; _, err := s.Add(ctx, text, policy); result <- err }()
			}
			close(start)
			a, b := <-result, <-result
			if a != nil {
				a, b = b, a
			}
			c.NoError(a)
			c.True(errors.Is(b, pins.ErrLimit))
		})
	}
}

func TestPinCopyCannotBypassLimit(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := t.Context()
	pool, from, to := setup(t)
	s := pinsdb.New(pool)
	p := pins.Pin{ChildID: from, Source: pins.SourceAgent, Kind: pins.KindText, Body: "copy"}
	_, err := s.Add(ctx, p, allowPolicy)
	c.NoError(err)
	p.ChildID, p.Body = to, "x"
	frame, err := allowPolicy.BuildLaunch(ctx, []pins.Pin{p})
	c.NoError(err)
	p.Body += strings.Repeat("x", pins.MaxRenderedBytes-len(frame.Snapshot().Section()))
	_, err = s.Add(ctx, p, allowPolicy)
	c.NoError(err)
	_, err = s.CopyTo(ctx, from, to, "", allowPolicy)
	c.True(errors.Is(err, pins.ErrLimit))
	rows, err := s.List(ctx, to)
	c.NoError(err)
	c.Eq(1, len(rows))
}

func TestPinStoreCheckConstraints(t *testing.T) {
	c := assert.NewAborting(t)
	pool, child, _ := setup(t)
	for _, v := range [][4]string{{"agent", "text", "body", "path"}, {"agent", "memory", "body", "path"}, {"agent", "text", "", ""}, {"unknown", "text", "body", ""}} {
		_, err := pool.Exec(t.Context(), `INSERT INTO conversations.child_pin (id, child_id, source, kind, body, path) VALUES ($1,$2,$3,$4,$5,$6)`, uuid.NewString(), child, v[0], v[1], v[2], v[3])
		var pe *pgconn.PgError
		c.True(errors.As(err, &pe) && pe.Code == "23514", "expected check violation, got %v", err)
	}
}

func TestPinLaunchSnapshotSurvivesRestartAndPendingEdits(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := t.Context()
	pool, child, other := setup(t)
	s := pinsdb.New(pool)
	policy := allowPolicy
	body := "first memory ✓\nwith exact whitespace\n"
	policy.ResolveMemory = func(context.Context, pins.Pin) (string, string, error) { return body, "", nil }
	mem, err := s.Add(ctx, pins.Pin{ChildID: child, Source: pins.SourceOperator, Kind: pins.KindMemory, Path: "memory.path"}, policy)
	c.NoError(err)
	old, err := s.Add(ctx, pins.Pin{ChildID: child, Source: pins.SourceAgent, Kind: pins.KindText, Body: "old-only"}, policy)
	c.NoError(err)
	list, err := s.List(ctx, child)
	c.NoError(err)
	active, err := policy.BuildLaunch(ctx, list)
	c.NoError(err)
	// A detached accessor must not let the caller mutate the checked artifact.
	_, err = pool.Exec(ctx, `INSERT INTO conversations.child (child_id, kind, daemon_id, spawned_at, status)
 VALUES ($1, 'claude', 'launch-daemon', now(), 'idle')`, child)
	c.NoError(err)
	active.Snapshot().Entries[0].Text = "unchecked bytes"
	c.NoError(s.SaveLaunch(ctx, child, "live-generation", active))
	c.NoError(s.SaveLaunch(ctx, child, "live-generation", active))
	_, _, err = s.LoadActive(ctx, child)
	c.True(errors.Is(err, pins.ErrNotFound))
	c.NoError(s.ActivateLaunch(ctx, child, "launch-daemon", "", "live-generation"))
	c.NoError(s.ActivateLaunch(ctx, child, "launch-daemon", "", "live-generation"))
	c.NoError(s.Delete(ctx, child, old.ID))
	body = "changed memory"
	added, err := s.Add(ctx, pins.Pin{ChildID: child, Source: pins.SourceAgent, Kind: pins.KindText, Body: "new-only"}, policy)
	c.NoError(err)
	pending, err := s.List(ctx, child)
	c.NoError(err)
	next, err := policy.BuildLaunch(ctx, pending)
	c.NoError(err)
	c.True(errors.Is(s.SaveLaunch(ctx, child, "live-generation", next), pins.ErrLaunchConflict))
	c.True(errors.Is(s.SaveLaunch(ctx, child, "unchecked", pins.Launch{}), pins.ErrPolicy))
	c.NoError(s.SaveLaunch(ctx, child, "unreleased-intent", next))
	restartPool, err := pgxpool.New(ctx, os.Getenv("RAFIKI_TEST_DSN"))
	c.NoError(err)
	defer restartPool.Close()
	rebooted := pinsdb.New(restartPool)
	id, got, err := rebooted.LoadActive(ctx, child)
	c.NoError(err)
	c.Eq("live-generation", id)
	byID, err := rebooted.LoadLaunch(ctx, child, id)
	c.NoError(err)
	c.EqDeep(got, byID)
	c.NoError(err)
	c.EqDeep(active.Snapshot(), got)
	c.Eq(mem.ID, got.Entries[0].Pin.ID)
	c.Eq("first memory ✓\nwith exact whitespace\n", got.Entries[0].Text)
	c.Eq(old.ID, got.Entries[1].Pin.ID)
	c.Eq("old-only", got.Entries[1].Text)
	pending, err = rebooted.List(ctx, child)
	c.NoError(err)
	c.EqDeep([]pins.Pin{mem, added}, pending)
	_, err = restartPool.Exec(ctx, `UPDATE conversations.child SET daemon_id='new-daemon' WHERE child_id=$1`, child)
	c.NoError(err)
	c.True(errors.Is(rebooted.ActivateLaunch(ctx, child, "launch-daemon", id, "unreleased-intent"), pins.ErrActiveConflict))
	c.NoError(rebooted.ActivateLaunch(ctx, child, "new-daemon", id, "unreleased-intent"))
	c.True(errors.Is(rebooted.ActivateLaunch(ctx, child, "new-daemon", "", id), pins.ErrActiveConflict))
	current, newActive, err := rebooted.LoadActive(ctx, child)
	c.NoError(err)
	c.Eq("unreleased-intent", current)
	c.EqDeep(next.Snapshot(), newActive)
	_, err = rebooted.LoadLaunch(ctx, other, "live-generation")
	c.True(errors.Is(err, pins.ErrNotFound))
	empty, err := policy.BuildLaunch(ctx, nil)
	c.NoError(err)
	c.NoError(rebooted.SaveLaunch(ctx, other, "empty", empty))
	got, err = rebooted.LoadLaunch(ctx, other, "empty")
	c.NoError(err)
	c.Eq("", got.Section())
}

func TestPinPolicyRefusesSecretsAndDoesNotPersistResolvedSecrets(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := t.Context()
	pool, child, _ := setup(t)
	s := pinsdb.New(pool)
	policy := allowPolicy
	const sentinel = "not-a-real-secret"
	policy.Check = func(_ context.Context, text string) error {
		if strings.Contains(text, sentinel) {
			return pins.ErrSecret
		}
		return nil
	}
	text := pins.Pin{ChildID: child, Source: pins.SourceOperator, Kind: pins.KindText, Body: sentinel}
	_, err := s.Add(ctx, text, policy)
	c.True(errors.Is(err, pins.ErrSecret))
	body := sentinel
	policy.ResolveMemory = func(context.Context, pins.Pin) (string, string, error) { return body, "", nil }
	mem := pins.Pin{ChildID: child, Source: pins.SourceAgent, Kind: pins.KindMemory, Path: "memory.path"}
	_, err = s.Add(ctx, mem, policy)
	c.True(errors.Is(err, pins.ErrSecret))
	body = "safe"
	_, err = s.Add(ctx, mem, policy)
	c.NoError(err)
	// A value learned after admission becomes a marker at render, not durable content.
	body = sentinel
	list, err := s.List(ctx, child)
	c.NoError(err)
	c.Eq(1, len(list))
	c.Eq("", list[0].Body)
	launch, err := policy.BuildLaunch(ctx, list)
	c.NoError(err)
	c.NoError(s.SaveLaunch(ctx, child, "marker", launch))
	var raw string
	c.NoError(pool.QueryRow(ctx, `SELECT snapshot::text FROM conversations.child_pin_launch WHERE child_id=$1 AND launch_id='marker'`, child).Scan(&raw))
	c.True(strings.Contains(raw, "contains a secret value"))
	c.False(strings.Contains(raw, sentinel))
	// Also refuse when the body alone was clean but the composed framing wasn't.
	policy.Check = func(_ context.Context, text string) error {
		if strings.Contains(text, "\n\nsafe") {
			return pins.ErrSecret
		}
		return nil
	}
	body = "safe"
	_, err = policy.BuildLaunch(ctx, list)
	c.True(errors.Is(err, pins.ErrSecret))
}
