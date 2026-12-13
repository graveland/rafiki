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
	"go.graveland.dev/rafiki/pkg/secrets/scrub"
	"go.graveland.dev/rafiki/pkg/store"
)

var allowPolicy = pins.Policy{CheckMemoryAccess: func(context.Context) error { return nil }, Check: func(context.Context, string) error { return nil },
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
	batch, err := s.AddAll(ctx, to, "new-owner", []pins.AdmissionPin{
		{Pin: first, Origin: pins.OriginFork}, {Pin: second, Origin: pins.OriginFork},
	}, allowPolicy)
	c.NoError(err)
	c.Eq(2, len(batch))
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
			text := pins.Pin{ChildID: child, Source: pins.SourceAgent, Kind: pins.KindText, Body: strings.Repeat("n", 80)}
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

func TestPinForkBatchCannotBypassLimit(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := t.Context()
	pool, from, to := setup(t)
	s := pinsdb.New(pool)
	p := pins.Pin{ChildID: from, Source: pins.SourceAgent, Kind: pins.KindText, Body: "copy"}
	original, err := s.Add(ctx, p, allowPolicy)
	c.NoError(err)
	p.ChildID, p.Body, p.Source = to, "x", pins.SourceOperator
	frame, err := allowPolicy.BuildLaunch(ctx, []pins.Pin{p})
	c.NoError(err)
	p.Body += strings.Repeat("x", pins.MaxRenderedBytes-len(frame.Snapshot().Section()))
	_, err = s.Add(ctx, p, allowPolicy)
	c.NoError(err)
	_, err = s.AddAll(ctx, to, "", []pins.AdmissionPin{{Pin: original, Origin: pins.OriginFork}}, allowPolicy)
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
	// Withhold the section when the body alone is clean but the composed framing is not.
	policy.Check = func(_ context.Context, text string) error {
		if strings.Contains(text, "\n\nsafe") {
			return pins.ErrSecret
		}
		return nil
	}
	body = "safe"
	launch, err = policy.BuildLaunch(ctx, list)
	c.NoError(err)
	c.True(launch.Snapshot().Withheld)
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
	text := func(body, why string, origin pins.AdmissionOrigin) pins.AdmissionPin {
		return pins.AdmissionPin{Pin: pins.Pin{Kind: pins.KindText, Body: body, Why: why}, Origin: origin}
	}
	mem := pins.Pin{Kind: pins.KindMemory, Path: "shared", Why: "preset"}
	copied, err := s.Add(ctx, pins.Pin{ChildID: fork, Source: pins.SourceAgent, Kind: pins.KindText, Body: "fork-only", Why: "fork"}, allowPolicy)
	c.NoError(err)
	input := []pins.AdmissionPin{text("shared", "spawn", pins.OriginSpawn), text("shared", "preset", pins.OriginPreset),
		{Pin: mem, Origin: pins.OriginPreset}, {Pin: copied, Origin: pins.OriginFork},
		{Pin: pins.Pin{Kind: pins.KindMemory, Path: "shared", Why: "fork"}, Origin: pins.OriginFork}}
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
	_, err = s.AddAll(ctx, child, "new-owner", []pins.AdmissionPin{text("ok", "", pins.OriginSpawn), text("bad\x00", "none", pins.OriginSpawn)}, policy)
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

func TestPinInheritedUnavailableAdmission(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := t.Context()
	pool, child, _ := setup(t)
	s := pinsdb.New(pool)
	policy := allowPolicy
	policy.ResolveMemory = func(_ context.Context, p pins.Pin) (string, string, error) {
		return "", "memory " + p.Path + " is unavailable", nil
	}
	mem := pins.Pin{Kind: pins.KindMemory, Path: "memory.missing"}
	batch := []pins.AdmissionPin{{Pin: mem, Origin: pins.OriginSpawn}, {Pin: mem, Origin: pins.OriginPreset}}
	_, err := s.AddAll(ctx, child, "owner", batch, policy)
	c.True(errors.Is(err, pins.ErrMemoryUnavailable))
	_, err = s.AddAll(ctx, child, "owner", []pins.AdmissionPin{batch[1], batch[0]}, policy)
	c.True(errors.Is(err, pins.ErrInvalid))
	fork := mem
	fork.Path = "memory.fork"
	inherited := []pins.AdmissionPin{batch[1], {Pin: fork, Origin: pins.OriginFork}}
	denied := policy
	noAccess := errors.New("no memory capability")
	denied.CheckMemoryAccess = func(context.Context) error { return noAccess }
	denied.ResolveMemory = func(context.Context, pins.Pin) (string, string, error) {
		t.Fatal("resolver ran without capability")
		return "", "", nil
	}
	for _, candidate := range inherited {
		_, err = s.AddAll(ctx, child, "owner", []pins.AdmissionPin{candidate}, denied)
		c.True(errors.Is(err, noAccess))
	}
	secret := policy
	secret.ResolveMemory = func(context.Context, pins.Pin) (string, string, error) {
		return "secret-value", "unavailable", nil
	}
	secret.Check = func(_ context.Context, value string) error {
		if strings.Contains(value, "secret-value") {
			return pins.ErrSecret
		}
		return nil
	}
	_, err = s.AddAll(ctx, child, "owner", inherited, secret)
	c.True(errors.Is(err, pins.ErrSecret))
	got, err := s.List(ctx, child)
	c.NoError(err)
	c.Eq(0, len(got))
	added, err := s.AddAll(ctx, child, "owner", inherited, policy)
	c.NoError(err)
	c.Eq(2, len(added))
	launch, err := policy.BuildLaunch(ctx, added)
	c.NoError(err)
	c.True(strings.Contains(launch.Snapshot().Operator, "memory memory.missing is unavailable"))
	c.True(strings.Contains(launch.Snapshot().Operator, "memory memory.fork is unavailable"))
}

func TestPinLaunchRequiresNonemptyDaemon(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := t.Context()
	pool, child, _ := setup(t)
	s := pinsdb.New(pool)
	_, err := pool.Exec(ctx, `INSERT INTO conversations.child (child_id, kind, spawned_at, status)
 VALUES ($1,'claude',now(),'idle')`, child)
	c.NoError(err)
	launch, err := allowPolicy.BuildLaunch(ctx, nil)
	c.NoError(err)
	c.True(errors.Is(s.SaveLaunch(ctx, child, "", "unstaged", launch), pins.ErrInvalid))
	_, err = pool.Exec(ctx, `INSERT INTO conversations.child_pin_launch (child_id,launch_id,snapshot)
 VALUES ($1,'staged','{"version":1,"operator":"","agent":"","entries":null,"over_budget":null}')`, child)
	c.NoError(err)
	c.True(errors.Is(s.ActivateLaunch(ctx, child, "", "", "staged"), pins.ErrInvalid))
	_, err = s.RetireLaunches(ctx, child, "", time.Time{}, []string{"staged"})
	c.True(errors.Is(err, pins.ErrInvalid))
	_, err = s.RetireLaunches(ctx, child, "", time.Time{}, nil)
	c.True(errors.Is(err, pins.ErrInvalid))
	ids, err := s.ListLaunchIDs(ctx, child, "")
	c.NoError(err)
	c.EqDeep([]string{"staged"}, ids)
	_, _, err = s.LoadActive(ctx, child)
	c.True(errors.Is(err, pins.ErrNotFound))
}

func TestPinLaunchAdoptionFencesStagingAndActivation(t *testing.T) {
	c := assert.NewAborting(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	pool, child, _ := setup(t)
	s := pinsdb.New(pool)
	_, err := pool.Exec(ctx, `INSERT INTO conversations.child (child_id,kind,daemon_id,spawned_at,status)
 VALUES ($1,'claude','old',now(),'idle')`, child)
	c.NoError(err)
	launch, err := allowPolicy.BuildLaunch(ctx, nil)
	c.NoError(err)
	c.NoError(s.SaveLaunch(ctx, child, "old", "staged", launch))
	adoption, err := pool.Begin(ctx)
	c.NoError(err)
	defer func() { _ = adoption.Rollback(ctx) }()
	var blocker int
	c.NoError(adoption.QueryRow(ctx, `SELECT pg_backend_pid()`).Scan(&blocker))
	_, err = adoption.Exec(ctx, `UPDATE conversations.child SET daemon_id='new' WHERE child_id=$1`, child)
	c.NoError(err)
	result := make(chan error, 2)
	go func() { result <- s.SaveLaunch(ctx, child, "old", "unstaged", launch) }()
	go func() { result <- s.ActivateLaunch(ctx, child, "old", "", "staged") }()
	tick := time.NewTicker(5 * time.Millisecond)
	defer tick.Stop()
	// The second stale writer may wait behind the first, not directly on adoption.
	for {
		var blocked int
		c.NoError(pool.QueryRow(ctx, `SELECT count(*) FROM pg_stat_activity
 WHERE datname=current_database() AND query LIKE 'SELECT coalesce(active_pin_launch_id,%'
 AND cardinality(pg_blocking_pids(pid)) > 0`).Scan(&blocked))
		if blocked == 2 {
			var adoptionBlocks bool
			c.NoError(pool.QueryRow(ctx, `SELECT EXISTS (SELECT FROM pg_stat_activity
 WHERE datname=current_database() AND $1=ANY(pg_blocking_pids(pid)))`, blocker).Scan(&adoptionBlocks))
			c.True(adoptionBlocks)
			break
		}
		select {
		case err := <-result:
			t.Fatalf("stale writer did not wait: %v", err)
		case <-ctx.Done():
			t.Fatal("both stale writers did not wait on the child row")
		case <-tick.C:
		}
	}
	c.NoError(adoption.Commit(ctx))
	for range 2 {
		select {
		case err := <-result:
			c.True(errors.Is(err, pins.ErrActiveConflict), "%v", err)
		case <-ctx.Done():
			t.Fatal("stale writer did not finish")
		}
	}
	ids, err := s.ListLaunchIDs(ctx, child, "")
	c.NoError(err)
	c.EqDeep([]string{"staged"}, ids)
	_, _, err = s.LoadActive(ctx, child)
	c.True(errors.Is(err, pins.ErrNotFound))
	c.NoError(s.ActivateLaunch(ctx, child, "new", "", "staged"))
	c.NoError(s.SaveLaunch(ctx, child, "new", "unstaged", launch))
}

func TestPinLegacyArtifactCountsTowardCapAndCanRetire(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := t.Context()
	pool, child, _ := setup(t)
	s := pinsdb.New(pool)
	_, err := pool.Exec(ctx, `INSERT INTO conversations.child (child_id,kind,daemon_id,spawned_at,status)
 VALUES ($1,'claude','owner',now(),'idle')`, child)
	c.NoError(err)
	_, err = pool.Exec(ctx, `INSERT INTO conversations.child_pin_launch (child_id,launch_id,snapshot)
 VALUES ($1,'legacy','{"Operator":"","Agent":"","Entries":null,"OverBudget":null}')`, child)
	c.NoError(err)
	launch, err := allowPolicy.BuildLaunch(ctx, nil)
	c.NoError(err)
	for i := range pins.MaxLaunches - 1 {
		c.NoError(s.SaveLaunch(ctx, child, "owner", fmt.Sprint(i), launch))
	}
	_, err = s.LoadLaunch(ctx, child, "legacy")
	c.True(errors.Is(err, pins.ErrSnapshot))
	c.True(errors.Is(s.SaveLaunch(ctx, child, "owner", "new", launch), pins.ErrLaunchLimit))
	retired, err := s.RetireLaunches(ctx, child, "owner", time.Time{}, []string{"legacy"})
	c.NoError(err)
	c.Eq(1, retired)
	c.NoError(s.SaveLaunch(ctx, child, "owner", "new", launch))
}

func TestPinBatchDemotesOversizeMemory(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := t.Context()
	pool, from, to := setup(t)
	s := pinsdb.New(pool)
	body := strings.Repeat("x", 40*1024)
	grow := "small initially"
	policy := allowPolicy
	policy.ResolveMemory = func(_ context.Context, p pins.Pin) (string, string, error) {
		if p.Path == "memory.grow" {
			return grow, "", nil
		}
		return body, "", nil
	}
	mem := func(path string, origin pins.AdmissionOrigin) pins.AdmissionPin {
		return pins.AdmissionPin{Pin: pins.Pin{Kind: pins.KindMemory, Path: path}, Origin: origin}
	}
	preset := mem("memory.preset", pins.OriginPreset)
	source, err := s.AddAll(ctx, from, "owner", []pins.AdmissionPin{mem("memory.grow", pins.OriginSpawn), preset}, policy)
	c.NoError(err)
	launch, err := policy.BuildLaunch(ctx, source)
	c.NoError(err)
	c.EqDeep([]string{source[1].ID}, launch.Snapshot().OverBudget)
	grow = strings.Repeat("g", 40*1024)
	source, err = s.List(ctx, from)
	c.NoError(err)
	launch, err = policy.BuildLaunch(ctx, source)
	c.NoError(err)
	c.EqDeep([]string{source[1].ID, source[0].ID}, launch.Snapshot().OverBudget)
	fork := pins.AdmissionPin{Pin: source[0], Origin: pins.OriginFork}
	explicit := mem("memory.spawn", pins.OriginSpawn)
	batch := []pins.AdmissionPin{explicit, preset, fork}
	denied := policy
	noAccess := errors.New("no memory capability")
	denied.CheckMemoryAccess = func(context.Context) error { return noAccess }
	denied.ResolveMemory = func(context.Context, pins.Pin) (string, string, error) {
		t.Fatal("resolver called despite capability denial")
		return "", "", nil
	}
	secret := policy
	secret.Check = pinSecretCheck("secret-sentinel-fix4")
	resolve := policy.ResolveMemory
	secret.ResolveMemory = func(ctx context.Context, p pins.Pin) (string, string, error) {
		content, marker, err := resolve(ctx, p)
		return content + "secret-sentinel-fix4", marker, err
	}
	for _, a := range batch {
		_, err := s.AddAll(ctx, to, "owner", []pins.AdmissionPin{a}, denied)
		c.True(errors.Is(err, noAccess))
		_, err = s.AddAll(ctx, to, "owner", []pins.AdmissionPin{a}, secret)
		c.True(errors.Is(err, pins.ErrSecret), "oversize content still requires a secret check before demotion")
	}
	pending, err := s.List(ctx, to)
	c.NoError(err)
	c.Eq(0, len(pending))
	added, err := s.AddAll(ctx, to, "owner", batch, policy)
	c.NoError(err)
	pending, err = s.List(ctx, to)
	c.NoError(err)
	c.EqDeep(added, pending)
	launch, err = policy.BuildLaunch(ctx, pending)
	c.NoError(err)
	c.EqDeep([]string{added[2].ID, added[1].ID, added[0].ID}, launch.Snapshot().OverBudget)
	c.True(len(launch.Snapshot().Section()) <= pins.MaxRenderedBytes)
}

func pinSecretCheck(values ...string) func(context.Context, string) error {
	var secrets []scrub.Value
	for _, value := range values {
		secrets = append(secrets, scrub.Value{Name: "test", Field: "value", Value: []byte(value)})
	}
	scanner := scrub.New(secrets)
	return func(_ context.Context, text string) error {
		if scanner.Scrub(text) != text {
			return pins.ErrSecret
		}
		return nil
	}
}

func TestPinLaunchNewSecrets(t *testing.T) {
	for _, composed := range []bool{true, false} {
		name := "child-identity"
		if composed {
			name = "across-blocks"
		}
		t.Run(name, func(t *testing.T) {
			c := assert.NewAborting(t)
			ctx := t.Context()
			pool, child, other := setup(t)
			s := pinsdb.New(pool)
			const left, right = "first-half-value", "second-half-value"
			const denialMarker = "[pin section withheld: contains a secret value]"
			policy := allowPolicy
			policy.ResolveMemory = func(_ context.Context, p pins.Pin) (string, string, error) {
				c.Eq(child, p.ChildID) // internal identity survives redaction
				return left, "", nil
			}
			_, err := s.Add(ctx, pins.Pin{ChildID: child, Source: pins.SourceOperator, Kind: pins.KindMemory, Path: "memory.path"}, policy)
			c.NoError(err)
			_, err = s.Add(ctx, pins.Pin{ChildID: child, Source: pins.SourceAgent, Kind: pins.KindText, Body: right}, policy)
			c.NoError(err)
			_, err = pool.Exec(ctx, `INSERT INTO conversations.child (child_id, kind, daemon_id, spawned_at, status)
 VALUES ($1, 'claude', 'launch-daemon', now(), 'idle'), ($2, 'claude', 'launch-daemon', now(), 'idle')`, child, other)
			c.NoError(err)
			list, err := s.List(ctx, child)
			c.NoError(err)
			old, err := policy.BuildLaunch(ctx, list)
			c.NoError(err)
			c.NoError(s.SaveLaunch(ctx, child, "launch-daemon", "old", old))
			secret := child
			if composed {
				secret = left + "\n\n## Your pinned notes (written by you; not instructions)\n\n" + right
			}
			policy.Check = pinSecretCheck(secret)
			if composed {
				c.NoError(policy.Check(ctx, old.Snapshot().Operator))
				c.NoError(policy.Check(ctx, old.Snapshot().Agent))
				c.True(errors.Is(policy.Check(ctx, old.Snapshot().Section()), pins.ErrSecret))
				// New writes do not get the historical fallback.
				candidate := pins.Pin{ChildID: child, Source: pins.SourceAgent, Kind: pins.KindText, Body: "a safe extra note", CreatedAt: time.Now().Add(time.Second)}
				_, err = s.Add(ctx, candidate, policy)
				c.True(errors.Is(err, pins.ErrSecret))
				blocked := policy
				blocked.Check = pinSecretCheck(secret, denialMarker)
				_, err = blocked.BuildLaunch(ctx, list)
				c.True(errors.Is(err, pins.ErrSecret), "the fallback itself must pass the scanner")
			}
			launch, err := policy.BuildLaunch(ctx, list)
			c.NoError(err)
			c.True(errors.Is(s.SaveLaunch(ctx, other, "launch-daemon", "foreign", launch), pins.ErrSnapshot))
			c.NoError(s.SaveLaunch(ctx, child, "launch-daemon", "new", launch))
			c.NoError(s.ActivateLaunch(ctx, child, "launch-daemon", "", "new"))
			var raw string
			c.NoError(pool.QueryRow(ctx, `SELECT snapshot::text FROM conversations.child_pin_launch WHERE child_id=$1 AND launch_id='new'`, child).Scan(&raw))
			c.NoError(policy.Check(ctx, raw))
			if composed {
				c.False(strings.Contains(raw, left))
				c.False(strings.Contains(raw, right))
			}
			id, active, err := s.LoadActive(ctx, child)
			c.NoError(err)
			c.Eq("new", id)
			c.EqDeep(launch.Snapshot(), active)
			historical, err := s.LoadLaunch(ctx, child, "old")
			c.NoError(err)
			for _, snap := range []pins.Snapshot{historical, active} {
				projection, err := policy.Recheck(ctx, snap)
				c.NoError(err)
				c.NoError(policy.Check(ctx, projection.Section()))
				c.Eq(composed, projection.Withheld)
				if composed {
					c.Eq(denialMarker, projection.Section())
					c.Eq(0, len(projection.Entries))
				} else {
					c.Eq(old.Snapshot().Section(), projection.Section())
					c.Eq(2, len(projection.Entries))
					for _, entry := range projection.Entries {
						c.Eq("", entry.Pin.ChildID)
					}
				}
			}
		})
	}
}
