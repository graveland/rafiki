// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"encoding/json"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/conv"
	"go.graveland.dev/rafiki/pkg/ctxbreakdown"
	"go.graveland.dev/rafiki/pkg/ctxoverheaddb"
	"go.graveland.dev/rafiki/pkg/protocol"
)

func warningGroup(kind, name string, count int, bytes, tokens int64) ctxbreakdown.Group {
	return ctxbreakdown.Group{
		Section: "overhead",
		Kind:    kind,
		Name:    name,
		Count:   count,
		Bytes:   bytes,
		Tokens:  tokens,
	}
}

func warningRow(t *testing.T, loading bool, groups ...ctxbreakdown.Group) ctxoverheaddb.Row {
	t.Helper()
	raw, err := json.Marshal(groups)
	assert.NewAborting(t).NoError(err, "marshal groups")
	return ctxoverheaddb.Row{Loading: loading, Groups: raw}
}

func warningReport(overheadTokens int64, loading bool, groups ...ctxbreakdown.Group) *ctxbreakdown.Report {
	return &ctxbreakdown.Report{
		OverheadTokens: overheadTokens,
		Loading:        loading,
		Groups:         groups,
	}
}

func TestContextOverheadWarningTable(t *testing.T) {
	const window = 1_000_000
	const level = 0.15

	baseLinear := warningGroup("tools", "linear", 20, 200_000, 40_000)
	grownLinear := warningGroup("tools", "linear", 140, 725_000, 145_000)
	baseSmall := warningGroup("tools", "linear", 20, 40_000, 40_000)
	ownLinear := warningRow(t, false, baseLinear)
	ownLoading := warningRow(t, true, baseLinear)

	cases := []struct {
		name  string
		cur   *ctxbreakdown.Report
		win   int
		level float64
		own   []ctxoverheaddb.Row
		prev  []ctxoverheaddb.Row
		want  string
	}{
		{
			name:  "under the level",
			cur:   warningReport(100_000, false),
			win:   window,
			level: level,
			want:  "",
		},
		{
			name:  "over the level",
			cur:   warningReport(270_000, false),
			win:   window,
			level: level,
			want:  "overhead is 27% of the context window (270k tokens)",
		},
		{
			name:  "level 0 turns both warnings off",
			cur:   warningReport(900_000, false, grownLinear),
			win:   window,
			level: 0,
			own:   []ctxoverheaddb.Row{ownLinear},
			want:  "",
		},
		{
			name:  "window 0 skips the large warning",
			cur:   warningReport(900_000, false),
			win:   0,
			level: level,
			want:  "",
		},
		{
			name:  "growth under 25 percent",
			cur:   warningReport(100_000, false, warningGroup("tools", "linear", 21, 240_000, 110_000)),
			win:   window,
			level: level,
			own:   []ctxoverheaddb.Row{ownLinear},
			want:  "",
		},
		{
			name:  "growth under 20000 bytes",
			cur:   warningReport(10_000, false, warningGroup("tools", "linear", 21, 52_000, 50_000)),
			win:   window,
			level: level,
			own:   []ctxoverheaddb.Row{warningRow(t, false, baseSmall)},
			want:  "",
		},
		{
			name:  "growth over both limits",
			cur:   warningReport(100_000, false, grownLinear),
			win:   window,
			level: level,
			own:   []ctxoverheaddb.Row{ownLinear},
			want:  "linear grew from 40k to 145k tokens (+120 tools)",
		},
		{
			name:  "a new group counts the previous size as zero",
			cur:   warningReport(10_000, false, warningGroup("tools", "linear", 5, 50_000, 10_000)),
			win:   window,
			level: level,
			own:   []ctxoverheaddb.Row{warningRow(t, false, warningGroup("system", "", 1, 20_000, 5_000))},
			want:  "linear grew from 0 to 10k tokens (+5 tools)",
		},
		{
			name:  "own rows that are loading are not a baseline",
			cur:   warningReport(100_000, false, grownLinear),
			win:   window,
			level: level,
			own:   []ctxoverheaddb.Row{ownLoading},
			want:  "",
		},
		{
			name:  "a loading measurement is not compared with its own conversation",
			cur:   warningReport(100_000, true, grownLinear),
			win:   window,
			level: level,
			own:   []ctxoverheaddb.Row{ownLinear},
			want:  "",
		},
		{
			name:  "a loading measurement still compares the previous launch",
			cur:   warningReport(100_000, true, grownLinear),
			win:   window,
			level: level,
			prev:  []ctxoverheaddb.Row{ownLinear},
			want:  "linear grew from 40k to 145k tokens (+120 tools)",
		},
		{
			name:  "both warnings join with a semicolon",
			cur:   warningReport(270_000, false, grownLinear),
			win:   window,
			level: level,
			own:   []ctxoverheaddb.Row{ownLinear},
			want:  "overhead is 27% of the context window (270k tokens); linear grew from 40k to 145k tokens (+120 tools)",
		},
		{
			name:  "no baseline is not compared",
			cur:   warningReport(100_000, false, grownLinear),
			win:   window,
			level: level,
			want:  "",
		},
		{
			name:  "count that did not rise leaves the bracket out",
			cur:   warningReport(100_000, false, warningGroup("tools", "linear", 20, 725_000, 145_000)),
			win:   window,
			level: level,
			own:   []ctxoverheaddb.Row{ownLinear},
			want:  "linear grew from 40k to 145k tokens",
		},
		{
			name:  "subject falls back to the group kind",
			cur:   warningReport(20_000, false, warningGroup("system", "", 2, 100_000, 20_000)),
			win:   window,
			level: level,
			own:   []ctxoverheaddb.Row{warningRow(t, false, warningGroup("system", "", 1, 20_000, 5_000))},
			want:  "system grew from 5k to 20k tokens (+1 system)",
		},
		{
			name:  "the previous launch is a baseline",
			cur:   warningReport(100_000, false, grownLinear),
			win:   window,
			level: level,
			prev:  []ctxoverheaddb.Row{ownLinear},
			want:  "linear grew from 40k to 145k tokens (+120 tools)",
		},
		{
			name:  "baseline uses the group's largest recorded size",
			cur:   warningReport(100_000, false, grownLinear),
			win:   window,
			level: level,
			own: []ctxoverheaddb.Row{
				warningRow(t, false, warningGroup("tools", "linear", 10, 100_000, 10_000)),
				warningRow(t, false, warningGroup("tools", "linear", 30, 300_000, 60_000)),
			},
			want: "linear grew from 60k to 145k tokens (+110 tools)",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := overheadWarning(tc.cur, tc.win, tc.level, tc.own, tc.prev)
			assert.NewCollecting(t).Eq(tc.want, got, "overheadWarning()")
		})
	}
}

func overheadTestController(t *testing.T) *Controller {
	t.Helper()
	c := newTestController(t)
	// A non-nil pool and conv store pass observe's daemon checks; the test's
	// measureFn replaces the measurement itself.
	c.pool = &pgxpool.Pool{}
	c.convs = conv.NewStore(nil, conv.Options{})
	return c
}

func insertOverheadChild(c *Controller, id, kind string, native bool) {
	c.st.Insert(&childstore.Session{
		ChildID:   id,
		Kind:      kind,
		Native:    native,
		Status:    protocol.StatusIdle,
		StartedAt: time.Now(),
	})
}

func TestContextOverheadSignatureClaudeOnly(t *testing.T) {
	ck := assert.NewCollecting(t)
	base := childstore.Snapshot{
		ChildID:        "c_sig",
		Kind:           protocol.KindClaude,
		OwnerUserID:    "u1",
		WorkspaceTools: protocol.WorkspaceToolsRafiki,
		MCPServers:     []string{"zeta", "alpha"},
		Labels:         map[string]string{"rafiki/executor": "machine-a"},
	}
	sig := overheadSignature(base)
	ck.Len(sig, 64, "a claude signature must be a sha256 hex digest")

	reordered := base
	reordered.MCPServers = []string{"alpha", "zeta"}
	ck.Eq(sig, overheadSignature(reordered), "MCP server order must not change the signature")

	other := base
	other.OwnerUserID = "u2"
	ck.NotEq(sig, overheadSignature(other), "owner must be part of the signature")

	otherExec := base
	otherExec.Labels = map[string]string{"rafiki/executor": "machine-b"}
	ck.NotEq(sig, overheadSignature(otherExec), "executor must be part of the signature")

	parented := base
	parented.Labels = map[string]string{
		"rafiki/executor":      "machine-a",
		childstore.LabelParent: "c_parent",
	}
	ck.NotEq(sig, overheadSignature(parented), "top-level status must be part of the signature")

	tools := base
	tools.WorkspaceTools = protocol.WorkspaceToolsNative
	ck.NotEq(sig, overheadSignature(tools), "workspace tools must be part of the signature")

	fundi := base
	fundi.Kind = protocol.KindFundi
	ck.Eq("", overheadSignature(fundi), "a fundi child has no signature")
}

func TestContextOverheadObserveCoalesces(t *testing.T) {
	ck := assert.NewAborting(t)
	c := overheadTestController(t)
	insertOverheadChild(c, "c_coal", protocol.KindFundi, false)
	o := c.overhead
	ck.Require().NotNil(o, "NewController must build the overhead observer")

	started := make(chan struct{})
	release := make(chan struct{})
	var calls atomic.Int32
	o.measureFn = func(context.Context, string) error {
		if calls.Add(1) == 1 {
			close(started)
			<-release
		}
		return nil
	}

	o.observe("c_coal")
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("the first measurement never started")
	}

	returned := make(chan struct{})
	go func() {
		for range 50 {
			o.observe("c_coal")
		}
		close(returned)
	}()
	select {
	case <-returned:
	case <-time.After(5 * time.Second):
		t.Fatal("observe blocked behind a running measurement")
	}

	close(release)
	o.wg.Wait()
	ck.Eq(int32(2), calls.Load(), "one measurement plus exactly one coalesced rerun")
}

func TestContextOverheadObservePanicIsContained(t *testing.T) {
	ck := assert.NewAborting(t)
	c := overheadTestController(t)
	insertOverheadChild(c, "c_panic", protocol.KindFundi, false)
	o := c.overhead
	var calls atomic.Int32
	o.measureFn = func(context.Context, string) error {
		calls.Add(1)
		panic("measurement exploded")
	}

	o.observe("c_panic")
	o.wg.Wait()
	ck.Eq(int32(1), calls.Load(), "the panicking measurement ran once")

	// The panic must not leave the child marked as running forever.
	o.observe("c_panic")
	o.wg.Wait()
	ck.Eq(int32(2), calls.Load(), "a later turn measures again after a contained panic")
}

func TestContextOverheadSkipsNativeScriptAndNoPool(t *testing.T) {
	ck := assert.NewAborting(t)
	c := overheadTestController(t)
	var calls atomic.Int32
	c.overhead.measureFn = func(context.Context, string) error {
		calls.Add(1)
		return nil
	}
	insertOverheadChild(c, "c_native", protocol.KindClaude, true)
	insertOverheadChild(c, "c_script", protocol.KindScript, false)
	insertOverheadChild(c, "c_fundi", protocol.KindFundi, false)

	c.overhead.observe("c_native")
	c.overhead.observe("c_script")
	c.overhead.observe("c_missing")

	c.pool = nil
	c.overhead.observe("c_fundi")
	c.pool = &pgxpool.Pool{}
	c.convs = nil
	c.overhead.observe("c_fundi")

	c.overhead.wg.Wait()
	ck.Eq(int32(0), calls.Load(), "native, script, unknown and DB-less daemons must not measure")
}

func TestContextOverheadSeededFromStore(t *testing.T) {
	ck := assert.NewAborting(t)
	pool := scratchPool(t)
	c := newTestController(t)
	c.pool = pool
	c.convs = convStoreFor(t, pool)
	ctx := context.Background()

	const (
		childID   = "c_seeded_overhead"
		missingID = "c_not_live_overhead"
		warning   = "overhead is 27% of the context window (270k tokens)"
	)
	newConversation := func() string {
		t.Helper()
		var id string
		ck.NoError(pool.QueryRow(ctx,
			`INSERT INTO conversations.conversation (origin_entrypoint, driven_by)
			 VALUES ('test','server') RETURNING id::text`).Scan(&id), "insert conversation")
		return id
	}
	store := ctxoverheaddb.New(pool)
	groups, err := json.Marshal([]ctxbreakdown.Group{warningGroup("tools", "linear", 140, 725_000, 145_000)})
	ck.NoError(err, "marshal groups")

	convID := newConversation()
	inserted, err := store.Insert(ctx, ctxoverheaddb.Row{
		ConversationID: convID,
		ChildID:        childID,
		MeasureKey:     "mk:root",
		Loading:        false,
		OverheadTokens: 270_000,
		Groups:         groups,
		Warning:        warning,
	})
	ck.NoError(err, "insert stored measurement")
	ck.True(inserted, "stored measurement must be new")

	missingConvID := newConversation()
	_, err = store.Insert(ctx, ctxoverheaddb.Row{
		ConversationID: missingConvID,
		ChildID:        missingID,
		MeasureKey:     "mk:missing",
		OverheadTokens: 1,
		Groups:         groups,
	})
	ck.NoError(err, "insert unused child's measurement")

	c.st.Insert(&childstore.Session{
		ChildID:   childID,
		Kind:      protocol.KindFundi,
		Status:    protocol.StatusExited,
		StartedAt: time.Now(),
	})
	c.seedContextOverhead(t.Context())

	tokens, gotWarning, ok := c.overhead.state(childID)
	ck.True(ok, "seeding must load the live child's overhead state from the store")
	ck.Eq(int64(270_000), tokens, "seeded overhead tokens")
	ck.Eq(warning, gotWarning, "seeded warning")
	ck.Eq("mk:root", c.overhead.lastKey(childID), "seeded measure key")

	_, _, missingOK := c.overhead.state(missingID)
	ck.False(missingOK, "a stored row for a child this daemon does not hold must not be seeded")
}
