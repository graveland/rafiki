// SPDX-License-Identifier: Apache-2.0

package pinsdb_test

import (
	"context"
	"errors"
	"fmt"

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
	c.NoError(s.SaveLaunch(ctx, child, "launch-daemon", "live-generation", active))
	c.NoError(s.SaveLaunch(ctx, child, "launch-daemon", "live-generation", active))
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
	c.True(errors.Is(s.SaveLaunch(ctx, child, "launch-daemon", "live-generation", next), pins.ErrLaunchConflict))
	c.True(errors.Is(s.SaveLaunch(ctx, child, "launch-daemon", "unchecked", pins.Launch{}), pins.ErrPolicy))
	c.NoError(s.SaveLaunch(ctx, child, "launch-daemon", "unreleased-intent", next))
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
	_, err = restartPool.Exec(ctx, `INSERT INTO conversations.child (child_id, kind, daemon_id, spawned_at, status)
 VALUES ($1, 'claude', 'launch-daemon', now(), 'idle')`, other)
	c.NoError(err)
	c.NoError(rebooted.SaveLaunch(ctx, other, "launch-daemon", "empty", empty))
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
	_, err = pool.Exec(ctx, `INSERT INTO conversations.child (child_id, kind, daemon_id, spawned_at, status)
 VALUES ($1, 'claude', 'launch-daemon', now(), 'idle')`, child)
	c.NoError(err)
	c.NoError(s.SaveLaunch(ctx, child, "launch-daemon", "marker", launch))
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

func TestPinFreshUnavailableRefusedAndExistingMetadataRedacted(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := t.Context()
	pool, child, _ := setup(t)
	s := pinsdb.New(pool)
	policy := allowPolicy
	p := pins.Pin{ID: "pin_" + child, ChildID: child, Source: pins.SourceOperator, Kind: pins.KindMemory, Path: "current.path", Why: "sensitive reason"}
	policy.ResolveMemory = func(context.Context, pins.Pin) (string, string, error) { return "", "memory is unavailable", nil }
	_, err := s.Add(ctx, p, policy)
	c.True(errors.Is(err, pins.ErrMemoryUnavailable))
	got, err := s.List(ctx, child)
	c.NoError(err)
	c.Eq(0, len(got))
	_, err = s.Add(ctx, p, allowPolicy)
	c.NoError(err)
	got, err = s.List(ctx, child)
	c.NoError(err)
	missing, err := policy.BuildLaunch(ctx, got)
	c.NoError(err)
	c.Eq("memory is unavailable", missing.Snapshot().Entries[0].Marker)
	_, err = pool.Exec(ctx, `INSERT INTO conversations.child (child_id, kind, daemon_id, spawned_at, status)
 VALUES ($1,'claude','owner',now(),'idle')`, child)
	c.NoError(err)
	for i, secret := range []string{p.ID, p.Path, p.Why} {
		policy.Check = func(_ context.Context, value string) error {
			if strings.Contains(value, secret) {
				return pins.ErrSecret
			}
			return nil
		}
		policy.ResolveMemory = func(context.Context, pins.Pin) (string, string, error) {
			t.Fatal("resolved despite known secret metadata")
			return "", "", nil
		}
		_, err = s.Add(ctx, p, policy)
		c.True(errors.Is(err, pins.ErrSecret))
		launch, err := policy.BuildLaunch(ctx, got)
		c.NoError(err)
		c.Eq("contains a secret value", launch.Snapshot().Entries[0].Marker)
		id := fmt.Sprintf("redacted-%d", i)
		c.NoError(s.SaveLaunch(ctx, child, "owner", id, launch))
		var raw string
		c.NoError(pool.QueryRow(ctx, `SELECT snapshot::text FROM conversations.child_pin_launch
 WHERE child_id=$1 AND launch_id=$2`, child, id).Scan(&raw))
		c.False(strings.Contains(raw, secret))
	}
}

func TestPinMergedBatchAdmissionIsOrderedDeduplicatedAndAtomic(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := t.Context()
	pool, child, fork := setup(t)
	s := pinsdb.New(pool)
	text := func(body, why string) pins.Pin { return pins.Pin{Kind: pins.KindText, Body: body, Why: why} }
	mem := pins.Pin{Kind: pins.KindMemory, Path: "shared", Why: "preset"}
	copied, err := s.Add(ctx, pins.Pin{ChildID: fork, Source: pins.SourceAgent, Kind: pins.KindText, Body: "fork-only", Why: "fork"}, allowPolicy)
	c.NoError(err)
	input := []pins.Pin{text("shared", "spawn"), text("shared", "preset"), mem, copied, {Kind: pins.KindMemory, Path: "shared", Why: "fork"}}
	resolveCount := 0
	policy := allowPolicy
	policy.ResolveMemory = func(_ context.Context, p pins.Pin) (string, string, error) {
		resolveCount++
		c.Eq(child, p.ChildID)
		c.Eq("new-owner", p.OwnerUserID)
		return "memory body", "", nil
	}
	denied := policy
	denied.Check = func(_ context.Context, value string) error {
		if value == "fork-only" {
			return pins.ErrSecret
		}
		return nil
	}
	_, err = s.AddAll(ctx, child, "new-owner", input, denied)
	c.True(errors.Is(err, pins.ErrSecret))
	empty, err := s.List(ctx, child)
	c.NoError(err)
	c.Eq(0, len(empty))
	// A database rejection after the first INSERT must also roll back the batch.
	_, err = s.AddAll(ctx, child, "new-owner", []pins.Pin{text("ok", ""), text("bad\x00", "none")}, policy)
	c.True(err != nil)
	empty, err = s.List(ctx, child)
	c.NoError(err)
	c.Eq(0, len(empty))
	resolveCount = 0
	added, err := s.AddAll(ctx, child, "new-owner", input, policy)
	c.NoError(err)
	c.Eq(1, resolveCount)
	c.Eq(3, len(added))
	c.Eq("spawn", added[0].Why)
	c.Eq("preset", added[1].Why)
	c.Eq("fork", added[2].Why)
	for _, p := range added {
		c.Eq(pins.SourceOperator, p.Source)
		c.Eq(child, p.ChildID)
		c.Eq("new-owner", p.OwnerUserID)
		c.True(p.ID != copied.ID)
	}
	got, err := s.List(ctx, child)
	c.NoError(err)
	c.EqDeep(added, got)
	launch, err := policy.BuildLaunch(ctx, got)
	c.NoError(err)
	c.Eq("## Pinned instructions\n\nshared\n\nmemory body\n\nfork-only", launch.Snapshot().Section())
	original, err := s.List(ctx, fork)
	c.NoError(err)
	c.EqDeep([]pins.Pin{copied}, original)
}

func TestPinAdmissionRetryIsBounded(t *testing.T) {
	c := assert.NewAborting(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	pool, child, _ := setup(t)
	s := pinsdb.New(pool)
	toggle := false
	checks := 0
	policy := allowPolicy
	policy.ResolveMemory = func(context.Context, pins.Pin) (string, string, error) {
		checks++
		// Change the pending set after every optimistic read. A successful
		// admission would prove the retry silently ignored a changed set.
		if toggle {
			_, err := pool.Exec(ctx, `DELETE FROM conversations.child_pin WHERE id=$1`, child)
			c.NoError(err)
		} else {
			_, err := pool.Exec(ctx, `INSERT INTO conversations.child_pin (id,child_id,source,kind,body) VALUES ($1,$1,'agent','text','competing')`, child)
			c.NoError(err)
		}
		toggle = !toggle
		return "memory body", "", nil
	}
	_, err := s.Add(ctx, pins.Pin{ChildID: child, Source: pins.SourceAgent, Kind: pins.KindMemory, Path: "path"}, policy)
	c.True(errors.Is(err, pins.ErrAdmissionConflict), "%v", err)
	c.Eq(4, checks)
}

func TestPinLaunchReadersAndActivationRefuseInvalidJSON(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := t.Context()
	pool, child, _ := setup(t)
	s := pinsdb.New(pool)
	_, err := pool.Exec(ctx, `INSERT INTO conversations.child (child_id, kind, daemon_id, spawned_at, status)
 VALUES ($1,'claude','owner',now(),'idle')`, child)
	c.NoError(err)
	for _, raw := range []string{`{"Operator":"historical secret"}`, `{"version":900}`, `{"version":1,"entries":null}`} {
		_, err = pool.Exec(ctx, `INSERT INTO conversations.child_pin_launch VALUES ($1,'bad',$2::jsonb)
 ON CONFLICT (child_id,launch_id) DO UPDATE SET snapshot=excluded.snapshot`, child, raw)
		c.NoError(err)
		_, err = s.LoadLaunch(ctx, child, "bad")
		c.True(errors.Is(err, pins.ErrSnapshot))
		c.True(errors.Is(s.ActivateLaunch(ctx, child, "owner", "", "bad"), pins.ErrSnapshot))
		_, _, err = s.LoadActive(ctx, child)
		c.True(errors.Is(err, pins.ErrNotFound))
		// Model old software or corruption leaving an already-confirmed row.
		_, err = pool.Exec(ctx, `UPDATE conversations.child SET active_pin_launch_id='bad' WHERE child_id=$1`, child)
		c.NoError(err)
		id, snap, err := s.LoadActive(ctx, child)
		c.True(errors.Is(err, pins.ErrSnapshot))
		c.Eq("", id)
		c.EqDeep(pins.Snapshot{}, snap)
		_, err = pool.Exec(ctx, `UPDATE conversations.child SET active_pin_launch_id=NULL WHERE child_id=$1`, child)
		c.NoError(err)
	}
}

func TestPinLaunchRetentionReconcilesOnlyProvenIDs(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := t.Context()
	pool, child, other := setup(t)
	s := pinsdb.New(pool)
	p := allowPolicy
	p.ResolveMemory = func(context.Context, pins.Pin) (string, string, error) { return "historical copy", "", nil }
	mem, err := s.Add(ctx, pins.Pin{ChildID: child, Source: pins.SourceAgent, Kind: pins.KindMemory, Path: "artifact.path"}, p)
	c.NoError(err)
	launch, err := p.BuildLaunch(ctx, []pins.Pin{mem})
	c.NoError(err)
	c.True(errors.Is(s.SaveLaunch(ctx, child, "owner", "missing-child", launch), pins.ErrActiveConflict))
	_, err = pool.Exec(ctx, `INSERT INTO conversations.child (child_id, kind, daemon_id, spawned_at, status)
 VALUES ($1,'claude','owner',now(),'idle'),($2,'claude','owner',now(),'idle')`, child, other)
	c.NoError(err)
	c.True(errors.Is(s.SaveLaunch(ctx, child, "foreign", "active", launch), pins.ErrActiveConflict))
	c.NoError(s.SaveLaunch(ctx, child, "owner", "active", launch))
	c.NoError(s.ActivateLaunch(ctx, child, "owner", "", "active"))
	for _, id := range []string{"in-doubt", "replacement", "never-sent"} {
		c.NoError(s.SaveLaunch(ctx, child, "owner", id, launch))
	}
	empty, err := p.BuildLaunch(ctx, nil)
	c.NoError(err)
	c.NoError(s.SaveLaunch(ctx, other, "owner", "never-sent", empty))
	zero := time.Time{}
	_, err = s.RetireLaunches(ctx, child, "owner", zero, []string{"active", "never-sent"})
	c.True(errors.Is(err, pins.ErrActiveConflict))
	_, err = s.LoadLaunch(ctx, child, "never-sent")
	c.NoError(err)
	_, err = s.RetireLaunches(ctx, child, "foreign", zero, []string{"never-sent"})
	c.True(errors.Is(err, pins.ErrActiveConflict))
	n, err := s.RetireLaunches(ctx, child, "owner", zero, []string{"never-sent"})
	c.NoError(err)
	c.Eq(1, n)
	_, err = s.LoadLaunch(ctx, other, "never-sent")
	c.NoError(err)
	c.NoError(s.ActivateLaunch(ctx, child, "owner", "active", "replacement"))
	n, err = s.RetireLaunches(ctx, child, "owner", zero, []string{"active"})
	c.NoError(err)
	c.Eq(1, n)
	_, err = s.LoadLaunch(ctx, child, "active")
	c.True(errors.Is(err, pins.ErrNotFound))
	var closedAt time.Time
	c.NoError(pool.QueryRow(ctx, `UPDATE conversations.child SET closed_at=now(),status='exited' WHERE child_id=$1 RETURNING closed_at`, child).Scan(&closedAt))
	c.True(errors.Is(s.SaveLaunch(ctx, child, "owner", "late", launch), pins.ErrActiveConflict))
	_, err = s.RetireLaunches(ctx, child, "owner", closedAt.Add(-time.Second), []string{"replacement"})
	c.True(errors.Is(err, pins.ErrActiveConflict))
	n, err = s.RetireLaunches(ctx, child, "owner", closedAt, []string{"replacement"})
	c.NoError(err)
	c.Eq(1, n)
	var cleared bool
	c.NoError(pool.QueryRow(ctx, `SELECT active_pin_launch_id IS NULL FROM conversations.child WHERE child_id=$1`, child).Scan(&cleared))
	c.True(cleared)
	ids, err := s.ListLaunchIDs(ctx, child, "")
	c.NoError(err)
	c.EqDeep([]string{"in-doubt"}, ids)
	old, err := s.LoadLaunch(ctx, child, "in-doubt")
	c.NoError(err)
	c.Eq("historical copy", old.Entries[0].Text)
	n, err = s.RetireLaunches(ctx, child, "owner", closedAt, ids) // only after independent stop reconciliation
	c.NoError(err)
	c.Eq(1, n)
	ids, err = s.ListLaunchIDs(ctx, child, "")
	c.NoError(err)
	c.Eq(0, len(ids))
}

func TestPinLaunchRetentionCapacityDoesNotEvictUnderRace(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := t.Context()
	pool, child, _ := setup(t)
	s := pinsdb.New(pool)
	_, err := pool.Exec(ctx, `INSERT INTO conversations.child (child_id, kind, daemon_id, spawned_at, status)
 VALUES ($1,'claude','owner',now(),'idle')`, child)
	c.NoError(err)
	launch, err := allowPolicy.BuildLaunch(ctx, nil)
	c.NoError(err)
	for i := range pins.MaxLaunches - 1 {
		c.NoError(s.SaveLaunch(ctx, child, "owner", fmt.Sprintf("before-%02d", i), launch))
	}
	c.NoError(s.ActivateLaunch(ctx, child, "owner", "", "before-00"))
	results := make(chan error, 2)
	for _, id := range []string{"candidate-a", "candidate-b"} {
		go func() { results <- s.SaveLaunch(ctx, child, "owner", id, launch) }()
	}
	a, b := <-results, <-results
	if a == nil {
		a, b = b, a
	}
	c.True(errors.Is(a, pins.ErrLaunchLimit), "%v", a)
	c.NoError(b)
	ids, err := s.ListLaunchIDs(ctx, child, "")
	c.NoError(err)
	c.Eq(pins.MaxLaunches, len(ids))
	for i := range pins.MaxLaunches - 1 {
		c.Eq(fmt.Sprintf("before-%02d", i), ids[i])
	}
	// Exact retries are allowed at capacity; new writes don't evict evidence.
	c.NoError(s.SaveLaunch(ctx, child, "owner", ids[len(ids)-1], launch))
	_, err = s.RetireLaunches(ctx, child, "owner", time.Time{}, append(ids, "over-limit"))
	c.True(errors.Is(err, pins.ErrInvalid))
	page, err := s.ListLaunchIDs(ctx, child, ids[0])
	c.NoError(err)
	c.EqDeep(ids[1:], page)
}
