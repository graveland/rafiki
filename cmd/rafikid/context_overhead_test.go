// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anthropics/anthropic-sdk-go"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/childstore"
	convpkg "go.graveland.dev/rafiki/pkg/conv"
	"go.graveland.dev/rafiki/pkg/ctxbreakdown"
	"go.graveland.dev/rafiki/pkg/ctxoverheaddb"
	"go.graveland.dev/rafiki/pkg/paths"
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
	c.convs = convpkg.NewStore(nil, convpkg.Options{})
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
	noSelection := claudeLaunchSelection{}
	sig := overheadSignature(base, noSelection)
	ck.Len(sig, 64, "a claude signature must be a sha256 hex digest")

	reordered := base
	reordered.MCPServers = []string{"alpha", "zeta"}
	ck.Eq(sig, overheadSignature(reordered, noSelection), "MCP server order must not change the signature")

	other := base
	other.OwnerUserID = "u2"
	ck.NotEq(sig, overheadSignature(other, noSelection), "owner must be part of the signature")

	otherExec := base
	otherExec.Labels = map[string]string{"rafiki/executor": "machine-b"}
	ck.NotEq(sig, overheadSignature(otherExec, noSelection), "executor must be part of the signature")

	parented := base
	parented.Labels = map[string]string{
		"rafiki/executor":      "machine-a",
		childstore.LabelParent: "c_parent",
	}
	ck.NotEq(sig, overheadSignature(parented, noSelection), "top-level status must be part of the signature")

	tools := base
	tools.WorkspaceTools = protocol.WorkspaceToolsNative
	ck.NotEq(sig, overheadSignature(tools, noSelection), "workspace tools must be part of the signature")

	// The claude selection is the one the running process was LAUNCHED with,
	// not the stored one: between an edit and its relaunch the requests still
	// carry the old tools.
	stored := base
	stored.ClaudeMCPServers = []string{"linear"}
	ck.Eq(sig, overheadSignature(stored, noSelection), "the stored selection must not be in the signature")

	selected := claudeLaunchSelection{servers: []string{"linear"}, tools: []string{"Skill"}}
	sigSelected := overheadSignature(base, selected)
	ck.NotEq(sig, sigSelected, "the launched selection must be part of the signature")
	emptyServers := claudeLaunchSelection{servers: []string{}, tools: []string{"Skill"}}
	ck.NotEq(sigSelected, overheadSignature(base, emptyServers), "absent and empty selections must differ")
	sameSelection := claudeLaunchSelection{servers: []string{"linear"}, tools: []string{"Skill"}}
	ck.Eq(sigSelected, overheadSignature(base, sameSelection), "the same launched selection is the same signature")
	absentTools := claudeLaunchSelection{servers: []string{"linear"}}
	ck.NotEq(sigSelected, overheadSignature(base, absentTools), "an absent tool list must differ from a set one")

	// An edited gateway server list is part of the launched selection: nil is
	// never edited, a non-nil empty list is none, and a set list is that set.
	gatewaySet := claudeLaunchSelection{servers: []string{"linear"}, tools: []string{"Skill"}, gateway: []string{"linear"}}
	sigGateway := overheadSignature(base, gatewaySet)
	ck.NotEq(sigSelected, sigGateway, "an edited gateway list must change the signature")
	gatewayEmpty := claudeLaunchSelection{servers: []string{"linear"}, tools: []string{"Skill"}, gateway: []string{}}
	ck.NotEq(sigGateway, overheadSignature(base, gatewayEmpty), "absent and empty gateway lists must differ")
	sameGateway := claudeLaunchSelection{servers: []string{"linear"}, tools: []string{"Skill"}, gateway: []string{"linear"}}
	ck.Eq(sigGateway, overheadSignature(base, sameGateway), "the same gateway list is the same signature")
	storedGateway := base
	storedGateway.MCPServerSet = []string{"linear"}
	ck.Eq(sigSelected, overheadSignature(storedGateway, selected), "the stored gateway list must not be in the signature")

	fundi := base
	fundi.Kind = protocol.KindFundi
	ck.Eq("", overheadSignature(fundi, selected), "a fundi child has no signature")
}

// An unedited claude row's signature is byte for byte what it was before the
// gateway server list joined the launched selection: every claude agent in
// existence would otherwise look like a new launch. The payload adds the
// gateway element only when the launched list is an edit.
func TestContextOverheadSignatureUneditedIsByteForByteUnchanged(t *testing.T) {
	ck := assert.NewCollecting(t)
	base := childstore.Snapshot{
		ChildID:        "c_sig",
		Kind:           protocol.KindClaude,
		OwnerUserID:    "u1",
		WorkspaceTools: protocol.WorkspaceToolsRafiki,
		MCPServers:     []string{"zeta", "alpha"},
		Labels:         map[string]string{"rafiki/executor": "machine-a"},
	}
	// The legacy seven-element payload, written out here so a change to the
	// signature's own marshal cannot move it silently.
	payload, err := json.Marshal([]any{
		"u1", "machine-a", protocol.WorkspaceToolsRafiki, true,
		[]string{"alpha", "zeta"}, nil, nil,
	})
	ck.Require().NoError(err, "legacy payload")
	sum := sha256.Sum256(payload)
	want := hex.EncodeToString(sum[:])
	ck.Eq(want, overheadSignature(base, claudeLaunchSelection{}), "an unedited launch keeps the legacy payload")
	claudeLists := claudeLaunchSelection{servers: []string{"linear"}, tools: []string{"Skill"}}
	listsPayload, err := json.Marshal([]any{
		"u1", "machine-a", protocol.WorkspaceToolsRafiki, true,
		[]string{"alpha", "zeta"}, []string{"linear"}, []string{"Skill"},
	})
	ck.Require().NoError(err, "lists payload")
	listsSum := sha256.Sum256(listsPayload)
	ck.Eq(hex.EncodeToString(listsSum[:]), overheadSignature(base, claudeLists),
		"editing Claude's own lists alone keeps the seven-element payload")
	ck.Eq(want, overheadSignature(base, claudeLaunchSelection{gateway: nil}),
		"a nil gateway list adds no payload element")
}

// overheadRowsWithSignature keeps only the conversation rows recorded under the
// current signature, so the first measurement after an operator's edit has no
// earlier row to grow from.
func TestContextOverheadRowsWithSignature(t *testing.T) {
	ck := assert.NewAborting(t)
	rows := []ctxoverheaddb.Row{
		{MeasureKey: "old", Signature: "sig-a"},
		{MeasureKey: "new", Signature: "sig-b"},
		{MeasureKey: "old2", Signature: "sig-a"},
	}
	got := overheadRowsWithSignature(rows, "sig-b")
	ck.Require().Len(got, 1, "rows of the current signature")
	ck.Eq("new", got[0].MeasureKey, "kept row")
	ck.Len(overheadRowsWithSignature(rows, "sig-c"), 0, "a first measurement under a new signature has no baseline")
	fundi := []ctxoverheaddb.Row{{MeasureKey: "f1"}, {MeasureKey: "f2"}}
	ck.Len(overheadRowsWithSignature(fundi, ""), 2, "a fundi child's empty signature matches every row as before")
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

func overheadMeasureFixture(t *testing.T) (*Controller, *pgxpool.Pool) {
	t.Helper()
	pool := scratchPool(t)
	c := newTestController(t)
	c.pool = pool
	c.convs = convStoreFor(t, pool)
	c.contextOverheadWarning = defaultContextOverheadWarning
	return c, pool
}

func insertOverheadConversation(t *testing.T, pool *pgxpool.Pool, externalRef string) string {
	t.Helper()
	var id string
	err := pool.QueryRow(context.Background(),
		`INSERT INTO conversations.conversation (origin_entrypoint, driven_by, external_ref)
		 VALUES ('test','client', nullif($1::text,'')) RETURNING id::text`, externalRef).Scan(&id)
	assert.NewAborting(t).NoError(err, "insert overhead conversation")
	return id
}

func insertOverheadTurn(t *testing.T, pool *pgxpool.Pool, convID, headID, prefixKey string, prefixContent []byte, inputTokens int64, at time.Time) {
	t.Helper()
	ck := assert.NewAborting(t)
	var ordinal int
	ck.NoError(pool.QueryRow(context.Background(),
		`SELECT coalesce(max(ordinal)+1, 0) FROM conversations.conversation_turn WHERE conversation_id=$1::uuid`,
		convID).Scan(&ordinal), "next overhead turn ordinal")
	var content any
	if len(prefixContent) > 0 {
		content = prefixContent
	}
	_, err := pool.Exec(context.Background(), `
		INSERT INTO conversations.conversation_turn
		  (conversation_id, ordinal, status, request_head_id, input_tokens, prefix_key, prefix_content, created_at)
		VALUES ($1::uuid, $2, 'complete', $3::uuid, $4, nullif($5::text,''), $6::jsonb, $7)`,
		convID, ordinal, headID, inputTokens, prefixKey, content, at)
	ck.NoError(err, "insert overhead turn")
}

func appendOverheadUser(t *testing.T, pool *pgxpool.Pool, convID, text string) string {
	t.Helper()
	return appendNode(t, pool, convID, anthropic.NewUserMessage(anthropic.NewTextBlock(text)), nil).ID
}

func appendOverheadAssistant(t *testing.T, pool *pgxpool.Pool, convID, text string) string {
	t.Helper()
	return appendNode(t, pool, convID, anthropic.NewAssistantMessage(anthropic.NewTextBlock(text)), nil).ID
}

func overheadEnvelope(t *testing.T, tools ...map[string]any) []byte {
	t.Helper()
	raw, err := json.Marshal(map[string]any{
		"model":  "m",
		"system": "overhead system prompt",
		"tools":  tools,
	})
	assert.NewAborting(t).NoError(err, "marshal overhead envelope")
	return raw
}

func storedOverheadGroups(t *testing.T, row ctxoverheaddb.Row) []ctxbreakdown.Group {
	t.Helper()
	var groups []ctxbreakdown.Group
	assert.NewAborting(t).NoError(json.Unmarshal(row.Groups, &groups), "unmarshal stored overhead groups")
	return groups
}

func TestContextOverheadMeasureDedupsAndDistinguishesRoots(t *testing.T) {
	ck := assert.NewAborting(t)
	c, pool := overheadMeasureFixture(t)
	ctx := context.Background()
	store := ctxoverheaddb.New(pool)

	conv := insertOverheadConversation(t, pool, "")
	const childID = "c_overhead_dedup"
	c.st.Insert(&childstore.Session{
		ChildID: childID, Kind: protocol.KindFundi, Status: protocol.StatusIdle,
		SessionID: conv, StartedAt: time.Now(),
	})
	root := appendOverheadUser(t, pool, conv, "hi")
	appendOverheadAssistant(t, pool, conv, "a1")
	appendOverheadAssistant(t, pool, conv, "a2")
	head := appendOverheadAssistant(t, pool, conv, "a3")
	envelope := overheadEnvelope(t, map[string]any{
		"name": "mcp__linear__issue", "description": "short",
	})
	now := time.Now()
	insertOverheadTurn(t, pool, conv, head, "prefix-1", envelope, 1000, now)

	ck.NoError(c.measureOverhead(ctx, childID), "first measure")
	rows, err := store.InConversation(ctx, conv)
	ck.NoError(err, "rows")
	ck.Require().Len(rows, 1, "one measurement stored")
	row := rows[0]
	ck.Eq("prefix-1:"+root, row.MeasureKey, "measure key names the prefix and root")
	ck.False(row.Loading, "three assistants is a settled measurement")
	groups := storedOverheadGroups(t, row)
	ck.True(len(groups) > 0, "stored groups")
	var sawLinear, sawSystem bool
	for _, g := range groups {
		ck.Eq("overhead", g.Section, "stored group %s/%s must be an overhead group", g.Kind, g.Name)
		if g.Kind == "tools" && g.Name == "linear" {
			sawLinear = true
		}
		if g.Kind == "system" {
			sawSystem = true
		}
	}
	ck.True(sawLinear, "stored groups must include the linear tools group")
	ck.True(sawSystem, "stored groups must include the system group")
	tokens, _, ok := c.overhead.state(childID)
	ck.True(ok, "in-memory state")
	ck.Eq(row.OverheadTokens, tokens, "in-memory tokens")
	ck.Eq(row.MeasureKey, c.overhead.lastKey(childID), "in-memory key")
	ck.False(c.overhead.lastLoading(childID), "in-memory loading state")

	ck.NoError(c.measureOverhead(ctx, childID), "second measure of the same key")
	rows, err = store.InConversation(ctx, conv)
	ck.NoError(err, "rows after repeat")
	ck.Len(rows, 1, "the same settled key must not add a row")

	boundary := appendBoundary(t, pool, conv, convpkg.KindCompactionSummary)
	insertOverheadTurn(t, pool, conv, boundary.ID, "prefix-1", nil, 1000, now.Add(time.Minute))
	ck.NoError(c.measureOverhead(ctx, childID), "measure a new root")
	rows, err = store.InConversation(ctx, conv)
	ck.NoError(err, "rows after new root")
	ck.Require().Len(rows, 2, "a new root under the same prefix must add a row")
	ck.Eq("prefix-1:"+boundary.ID+overheadLoadingKeyMarker, rows[1].MeasureKey,
		"the new root's key differs through path[0]")

	emptyConv := insertOverheadConversation(t, pool, "")
	const emptyChild = "c_overhead_empty_prefix"
	c.st.Insert(&childstore.Session{
		ChildID: emptyChild, Kind: protocol.KindFundi, Status: protocol.StatusIdle,
		SessionID: emptyConv, StartedAt: time.Now(),
	})
	emptyRoot := appendOverheadUser(t, pool, emptyConv, "hi")
	insertOverheadTurn(t, pool, emptyConv, emptyRoot, "", envelope, 100, now)
	ck.NoError(c.measureOverhead(ctx, emptyChild), "measure a turn without a prefix key")
	emptyRows, err := store.InConversation(ctx, emptyConv)
	ck.NoError(err, "empty prefix rows")
	ck.Len(emptyRows, 0, "an empty prefix key must stop before measuring")
	_, _, emptyOK := c.overhead.state(emptyChild)
	ck.False(emptyOK, "an empty prefix key must leave no state")
}

func TestContextOverheadMeasureRemeasuresLoadingPrefix(t *testing.T) {
	ck := assert.NewAborting(t)
	c, pool := overheadMeasureFixture(t)
	ctx := context.Background()
	store := ctxoverheaddb.New(pool)

	conv := insertOverheadConversation(t, pool, "")
	const childID = "c_overhead_loading"
	c.st.Insert(&childstore.Session{
		ChildID: childID, Kind: protocol.KindFundi, Status: protocol.StatusIdle,
		SessionID: conv, StartedAt: time.Now(),
	})
	root := appendOverheadUser(t, pool, conv, "hi")
	envelope := overheadEnvelope(t, map[string]any{
		"name": "mcp__linear__issue", "description": strings.Repeat("d", 200),
	})
	now := time.Now()
	insertOverheadTurn(t, pool, conv, root, "key-load", envelope, 100, now)

	ck.NoError(c.measureOverhead(ctx, childID), "loading measurement")
	rows, err := store.InConversation(ctx, conv)
	ck.NoError(err, "rows after loading")
	ck.Require().Len(rows, 1, "loading measurement stored")
	loadingRow := rows[0]
	ck.True(loadingRow.Loading, "the first measurement is loading")
	ck.Eq("key-load:"+root+overheadLoadingKeyMarker, loadingRow.MeasureKey,
		"a loading row's key carries the loading marker")
	tokens, _, ok := c.overhead.state(childID)
	ck.True(ok, "loading state")
	ck.Eq(loadingRow.OverheadTokens, tokens, "loading in-memory tokens")
	ck.Eq(loadingRow.MeasureKey, c.overhead.lastKey(childID), "loading in-memory key")
	ck.True(c.overhead.lastLoading(childID), "loading flag")

	appendOverheadAssistant(t, pool, conv, "a1")
	appendOverheadAssistant(t, pool, conv, "a2")
	head := appendOverheadAssistant(t, pool, conv, "a3")
	insertOverheadTurn(t, pool, conv, head, "key-load", nil, 300, now.Add(time.Minute))

	ck.NoError(c.measureOverhead(ctx, childID), "settled measurement of the same prefix")
	rows, err = store.InConversation(ctx, conv)
	ck.NoError(err, "rows after settling")
	ck.Require().Len(rows, 2, "the same prefix measured non-loading must add a settled row")
	settledRow := rows[1]
	ck.False(settledRow.Loading, "the second row is settled")
	ck.Eq("key-load:"+root, settledRow.MeasureKey, "the settled row uses the base key")
	ck.NotEq(loadingRow.OverheadTokens, settledRow.OverheadTokens, "the settled tokens differ from the loading tokens")
	tokens, warning, ok := c.overhead.state(childID)
	ck.True(ok, "settled state")
	ck.Eq(settledRow.OverheadTokens, tokens, "in-memory tokens updated to the settled row")
	ck.Eq(settledRow.Warning, warning, "in-memory warning updated to the settled row")
	ck.Eq(settledRow.MeasureKey, c.overhead.lastKey(childID), "settled in-memory key")
	ck.False(c.overhead.lastLoading(childID), "settled loading flag")

	insertOverheadTurn(t, pool, conv, head, "key-load", nil, 999, now.Add(2*time.Minute))
	ck.NoError(c.measureOverhead(ctx, childID), "and the same settled key again")
	rows, err = store.InConversation(ctx, conv)
	ck.NoError(err, "rows after repeat settled")
	ck.Len(rows, 2, "a later settled key must be skipped")
	tokens, _, ok = c.overhead.state(childID)
	ck.True(ok, "state after repeat")
	ck.Eq(settledRow.OverheadTokens, tokens, "repeated settled turn must not change the state")
}

func TestContextOverheadMeasureUsesPreviousLaunchBaseline(t *testing.T) {
	ck := assert.NewAborting(t)
	c, pool := overheadMeasureFixture(t)
	ctx := context.Background()
	store := ctxoverheaddb.New(pool)
	now := time.Now()

	baseline := childstore.Snapshot{
		ChildID:        "c_overhead_prev_old",
		Kind:           protocol.KindClaude,
		OwnerUserID:    "u_overhead",
		WorkspaceTools: protocol.WorkspaceToolsRafiki,
		MCPServers:     []string{"linear"},
		Labels:         map[string]string{"rafiki/executor": "machine-a"},
	}
	signature := overheadSignature(baseline, claudeLaunchSelection{})
	ck.Len(signature, 64, "baseline signature")
	convOld := insertOverheadConversation(t, pool, baseline.ChildID)
	baselineGroups, err := json.Marshal([]ctxbreakdown.Group{
		warningGroup("tools", "linear", 20, 200_000, 40_000),
	})
	ck.NoError(err, "marshal baseline groups")
	inserted, err := store.Insert(ctx, ctxoverheaddb.Row{
		ConversationID: convOld,
		ChildID:        baseline.ChildID,
		MeasureKey:     "old:root",
		Signature:      signature,
		Loading:        false,
		OverheadTokens: 40_000,
		Groups:         baselineGroups,
	})
	ck.NoError(err, "insert baseline row")
	ck.True(inserted, "baseline row must be new")

	current := baseline
	current.ChildID = "c_overhead_prev_new"
	ck.Eq(signature, overheadSignature(current, claudeLaunchSelection{}), "the two launches share a signature")
	convNew := insertOverheadConversation(t, pool, current.ChildID)
	c.st.Insert(&childstore.Session{
		ChildID: current.ChildID, Kind: protocol.KindClaude,
		OwnerUserID: current.OwnerUserID, WorkspaceTools: current.WorkspaceTools,
		MCPServers: append([]string(nil), current.MCPServers...),
		Labels:     map[string]string{"rafiki/executor": "machine-a"},
		Status:     protocol.StatusIdle, StartedAt: now,
	})
	appendOverheadUser(t, pool, convNew, "hi")
	appendOverheadAssistant(t, pool, convNew, "a1")
	appendOverheadAssistant(t, pool, convNew, "a2")
	head := appendOverheadAssistant(t, pool, convNew, "a3")
	envelope := overheadEnvelope(t, map[string]any{
		"name": "mcp__linear__issue", "description": strings.Repeat("x", 260_000),
	})
	insertOverheadTurn(t, pool, convNew, head, "prefix-new", envelope, 145_000, now)

	ck.NoError(c.measureOverhead(ctx, current.ChildID), "measure the new launch")
	rows, err := store.InConversation(ctx, convNew)
	ck.NoError(err, "new launch rows")
	ck.Require().Len(rows, 1, "new launch measurement")
	row := rows[0]
	ck.Eq(signature, row.Signature, "stored signature")
	ck.StrContains(row.Warning, "linear grew from 40k to ", "previous-launch Grew warning")
	ck.StrContains(row.Warning, " tokens", "warning must carry the new token total")
	_, warning, ok := c.overhead.state(current.ChildID)
	ck.True(ok, "in-memory state")
	ck.Eq(row.Warning, warning, "in-memory warning")
}

// An operator's edit that adds a large server raises no Grew: the request sent
// between the edit and the relaunch is recorded under the OLD (launched)
// signature, and the first measurement under the new one has no earlier row to
// grow from; later growth under the same selection is still reported.
func TestContextOverheadEditDoesNotRaiseGrew(t *testing.T) {
	ck := assert.NewAborting(t)
	c, pool := overheadMeasureFixture(t)
	ctx := context.Background()
	store := ctxoverheaddb.New(pool)
	now := time.Now()

	const childID = "c_overhead_edit"
	conv := insertOverheadConversation(t, pool, childID)
	c.st.Insert(&childstore.Session{
		ChildID: childID, Kind: protocol.KindClaude,
		OwnerUserID: "u_overhead_edit", WorkspaceTools: protocol.WorkspaceToolsRafiki,
		Labels:    map[string]string{"rafiki/executor": "machine-a"},
		SessionID: conv, Status: protocol.StatusIdle, StartedAt: now,
		ClaudeMCPServers: []string{"claude_docs"}, ClaudeTools: []string{"Skill"},
	})
	launched := claudeLaunchSelection{servers: []string{"claude_docs"}, tools: []string{"Skill"}}
	c.noteLaunchedClaudeSelection(childID, launched)
	oldSignature := overheadSignature(mustSnapshot(t, c, childID), launched)

	appendOverheadAssistant(t, pool, conv, "a1")
	appendOverheadAssistant(t, pool, conv, "a2")
	smallEnvelope := overheadEnvelope(t, map[string]any{
		"name": "mcp__linear__issue", "description": strings.Repeat("x", 4_000),
	})
	head := appendOverheadAssistant(t, pool, conv, "a3")
	insertOverheadTurn(t, pool, conv, head, "p1", smallEnvelope, 40_000, now)
	ck.NoError(c.measureOverhead(ctx, childID), "baseline measurement")

	// The operator adds a large server; the running process still carries the
	// old tools until its relaunch.
	ck.Require().NoError(c.st.Update(childID, func(s *childstore.Session) {
		s.ClaudeMCPServers = []string{"claude_docs", "linear"}
	}), "store the edit")
	head = appendOverheadAssistant(t, pool, conv, "a4")
	insertOverheadTurn(t, pool, conv, head, "p2", smallEnvelope, 40_000, now.Add(time.Minute))
	ck.NoError(c.measureOverhead(ctx, childID), "measurement between the edit and the relaunch")

	rows, err := store.InConversation(ctx, conv)
	ck.Require().NoError(err, "rows")
	ck.Require().Len(rows, 2, "two measurements so far")
	ck.Eq(oldSignature, rows[0].Signature, "baseline signature")
	ck.Eq(oldSignature, rows[1].Signature, "a request between the edit and the relaunch is recorded under the old signature")
	ck.NotStrContains(rows[1].Warning, "grew", "the pre-relaunch request carries the old tools and does not grow")

	// The relaunch starts the process on the edited selection with a large
	// server: the new signature has no earlier row to grow from.
	relaunched := claudeLaunchSelection{servers: []string{"claude_docs", "linear"}, tools: []string{"Skill"}}
	c.noteLaunchedClaudeSelection(childID, relaunched)
	newSignature := overheadSignature(mustSnapshot(t, c, childID), relaunched)
	ck.NotEq(oldSignature, newSignature, "the edited selection has its own signature")
	largeEnvelope := overheadEnvelope(t, map[string]any{
		"name": "mcp__linear__issue", "description": strings.Repeat("y", 600_000),
	})
	head = appendOverheadAssistant(t, pool, conv, "a5")
	insertOverheadTurn(t, pool, conv, head, "p3", largeEnvelope, 60_000, now.Add(2*time.Minute))
	ck.NoError(c.measureOverhead(ctx, childID), "first measurement after the relaunch")
	rows, err = store.InConversation(ctx, conv)
	ck.Require().NoError(err, "rows after the relaunch")
	ck.Require().Len(rows, 3, "first measurement under the new signature")
	ck.Eq(newSignature, rows[2].Signature, "the post-relaunch request is recorded under the new signature")
	ck.NotStrContains(rows[2].Warning, "grew", "adding a large server by an edit must not raise Grew")

	// Later growth under the same selection is still reported.
	head = appendOverheadAssistant(t, pool, conv, "a6")
	insertOverheadTurn(t, pool, conv, head, "p4", overheadEnvelope(t, map[string]any{
		"name": "mcp__linear__issue", "description": strings.Repeat("y", 1_200_000),
	}), 120_000, now.Add(3*time.Minute))
	ck.NoError(c.measureOverhead(ctx, childID), "growth under the same selection")
	rows, err = store.InConversation(ctx, conv)
	ck.Require().NoError(err, "rows after growth")
	ck.Require().Len(rows, 4, "growth measurement")
	ck.Eq(newSignature, rows[3].Signature, "the growth row keeps the new signature")
	ck.StrContains(rows[3].Warning, "grew from", "growth after the relaunch with the same selection is still reported")
}

func TestContextOverheadResolveWarningTable(t *testing.T) {
	t.Run("unset uses the default", func(t *testing.T) {
		prev, had := os.LookupEnv(paths.ContextOverheadWarning)
		assert.NewAborting(t).NoError(os.Unsetenv(paths.ContextOverheadWarning), "unset env")
		t.Cleanup(func() {
			if had {
				_ = os.Setenv(paths.ContextOverheadWarning, prev)
			} else {
				_ = os.Unsetenv(paths.ContextOverheadWarning)
			}
		})
		assert.NewCollecting(t).Eq(0.15, resolveContextOverheadWarning(), "unset env")
	})
	cases := []struct {
		name  string
		value string
		want  float64
	}{
		{"zero disables", "0", 0},
		{"fraction", "0.25", 0.25},
		{"one", "1", 1},
		{"negative", "-0.1", 0.15},
		{"above one", "1.5", 0.15},
		{"not a number", "nope", 0.15},
		{"NaN", "NaN", 0.15},
		{"positive infinity", "+Inf", 0.15},
		{"empty", "", 0.15},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(paths.ContextOverheadWarning, tc.value)
			assert.NewCollecting(t).Eq(tc.want, resolveContextOverheadWarning(), tc.value)
		})
	}
}

func TestContextOverheadCloseDropsState(t *testing.T) {
	ck := assert.NewAborting(t)
	c := newTestController(t)
	const childID = "c_overhead_close"
	c.st.Insert(&childstore.Session{
		ChildID: childID, Kind: protocol.KindFundi, Status: protocol.StatusExited, StartedAt: time.Now(),
	})
	c.overhead.seed(map[string]ctxoverheaddb.Row{
		childID: {MeasureKey: "k:root", OverheadTokens: 10, Warning: "w"},
	})
	_, _, ok := c.overhead.state(childID)
	ck.True(ok, "seeded before close")
	ck.NoError(c.Close(childID), "Close")
	_, _, ok = c.overhead.state(childID)
	ck.False(ok, "Close must drop the child's in-memory overhead state")
	ck.Eq("", c.overhead.lastKey(childID), "dropped measure key")
	c.overhead.setState(childID, "k:late", 1, "", false)
	_, _, ok = c.overhead.state(childID)
	ck.False(ok, "a measurement finishing after Close must not resurrect the entry")
}

func TestContextOverheadLookupErrorsAreReturned(t *testing.T) {
	ck := assert.NewAborting(t)
	c, _ := overheadMeasureFixture(t)
	const childID = "c_overhead_lookup_err"
	c.st.Insert(&childstore.Session{
		ChildID: childID, Kind: protocol.KindClaude, Status: protocol.StatusIdle, StartedAt: time.Now(),
	})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err := c.ContextBreakdown(ctx, childID)
	ck.Require().Error(err, "a conversation lookup failure must be returned, not answered as no turn")
	ck.NotStrContains(err.Error(), "has not completed", "a lookup error is not the no-turn answer")

	err = c.measureOverhead(ctx, childID)
	ck.Require().Error(err, "measureOverhead must return a lookup failure")
	var staged *overheadStageError
	ck.True(errors.As(err, &staged) && staged.stage == "conversation lookup",
		"the error must name the conversation lookup stage: %v", err)
}

func TestContextOverheadSummaryCarriesTokensAndWarning(t *testing.T) {
	ck := assert.NewAborting(t)
	c := newTestController(t)
	const (
		childID = "c_overhead_summary"
		warning = "overhead is 27% of the context window (270k tokens)"
	)
	c.overhead.seed(map[string]ctxoverheaddb.Row{
		childID: {MeasureKey: "k:root", OverheadTokens: 270_000, Warning: warning},
	})
	var sum protocol.ChildSummary
	c.applyContextOverhead(&sum, childID)
	ck.Require().NotNil(sum.ContextOverheadTokens, "measured tokens")
	ck.Eq(int64(270_000), *sum.ContextOverheadTokens, "tokens")
	ck.Eq(warning, sum.ContextOverheadWarning, "warning string")

	var none protocol.ChildSummary
	c.applyContextOverhead(&none, "c_unmeasured")
	ck.Nil(none.ContextOverheadTokens, "unmeasured tokens stay absent")
	ck.Eq("", none.ContextOverheadWarning, "unmeasured warning is empty")
}

// breakdownFixture builds a child whose completed request is stored, so
// ContextBreakdown has a report and a known model window to work with.
func breakdownFixture(t *testing.T) (*Controller, *pgxpool.Pool, string, string) {
	t.Helper()
	c, pool := overheadMeasureFixture(t)
	c.SetCatalog(seedTestCatalog(t, map[string]int{floorTestModel: floorTestWindow}))
	c.contextWarningMinTokens = 0
	convID := insertOverheadConversation(t, pool, "")
	childID := uniqueForkName("breakdown")
	c.st.Insert(&childstore.Session{
		ChildID: childID, Kind: protocol.KindFundi,
		Provider: "anthropic", Model: "claude-opus-5",
		SessionID: convID, Status: protocol.StatusIdle, StartedAt: time.Now(),
	})
	appendOverheadUser(t, pool, convID, "hi")
	appendOverheadAssistant(t, pool, convID, "a1")
	appendOverheadAssistant(t, pool, convID, "a2")
	head := appendOverheadAssistant(t, pool, convID, "a3")
	envelope := overheadEnvelope(t, map[string]any{
		"name": "mcp__linear__issue", "description": "short",
	})
	insertOverheadTurn(t, pool, convID, head, "prefix-cb", envelope, 1000, time.Now())
	return c, pool, childID, convID
}

func TestContextOverheadBreakdownFloorErrorUsesBaseLevel(t *testing.T) {
	ck := assert.NewAborting(t)
	c, pool, childID, convID := breakdownFixture(t)
	c.contextWarning = adaptiveContextWarning
	at := time.Now().Add(-time.Hour)
	insertFloorOp(t, pool, childID, "done", "handover", at)
	insertFloorTurn(t, pool, convID, "complete", int64Ptr(560_000), int64Ptr(0), int64Ptr(0), at.Add(time.Minute))

	resp, err := c.ContextBreakdown(t.Context(), childID)
	ck.NoError(err, "breakdown")
	ck.Eq(int64(710_000), resp.GetContextWarningTokens(), "raised level with the compaction floor")

	_, err = pool.Exec(t.Context(), `ALTER TABLE conversations.child_compaction RENAME TO child_compaction_breakdown_lookup_failure`)
	ck.NoError(err, "rename compaction table")
	t.Cleanup(func() {
		_, _ = pool.Exec(context.Background(), `ALTER TABLE conversations.child_compaction_breakdown_lookup_failure RENAME TO child_compaction`)
	})
	resp, err = c.ContextBreakdown(t.Context(), childID)
	ck.NoError(err, "a floor lookup error must not fail the breakdown")
	ck.Eq(int64(500_000), resp.GetContextWarningTokens(), "floor lookup error leaves the base level")
}

func TestContextWarningSampleAndBreakdownAgree(t *testing.T) {
	ck := assert.NewAborting(t)
	c, pool, childID, convID := breakdownFixture(t)
	c.contextWarning = adaptiveContextWarning
	at := time.Now().Add(-time.Hour)
	insertFloorOp(t, pool, childID, "done", "handover", at)
	insertFloorTurn(t, pool, convID, "complete", int64Ptr(560_000), int64Ptr(0), int64Ptr(0), at.Add(time.Minute))

	resp, err := c.ContextBreakdown(t.Context(), childID)
	ck.NoError(err, "breakdown")
	level := resp.GetContextWarningTokens()
	ck.Eq(int64(710_000), level, "raised warning level")

	n, w := c.contextWarningSample(childID, usageTokensEvent(childID, level))
	ck.Eq(level, n, "the sample warns at the breakdown's level")
	ck.Eq(floorTestWindow, w, "sample window")
	n, w = c.contextWarningSample(childID, usageTokensEvent(childID, level-1))
	ck.Eq(int64(0), n, "the sample does not warn below the breakdown's level")
	ck.Eq(0, w, "no window when not warned")
}

// A fractional threshold fires on the first integer prompt at or above it, so
// the breakdown must report its ceiling rather than the truncated floor.
func TestContextWarningBreakdownCeilsFractionalThreshold(t *testing.T) {
	ck := assert.NewAborting(t)
	c, _, childID, _ := breakdownFixture(t)
	// 0.5000005 of the 1,000,000-token window is 500000.5.
	c.contextWarning = 0.5000005

	snap, ok := c.st.Get(childID)
	ck.Require().True(ok, "child in store")
	level, _, ok := c.contextWarningLevel(t.Context(), snap, childID, -1)
	ck.Require().True(ok, "level resolved")
	ck.True(level > 500_000 && level < 500_001, "the threshold is fractional: %v", level)

	resp, err := c.ContextBreakdown(t.Context(), childID)
	ck.NoError(err, "breakdown")
	ck.Eq(int64(500_001), resp.GetContextWarningTokens(), "breakdown reports the ceiling")

	n, w := c.contextWarningSample(childID, usageTokensEvent(childID, 500_001))
	ck.Eq(int64(500_001), n, "the sample fires at the breakdown's threshold")
	ck.Eq(floorTestWindow, w, "sample window")
	n, w = c.contextWarningSample(childID, usageTokensEvent(childID, 500_000))
	ck.Eq(int64(0), n, "the sample does not fire below the breakdown's threshold")
	ck.Eq(0, w, "no window when not warned")
}
