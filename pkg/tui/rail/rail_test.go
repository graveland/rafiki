// SPDX-License-Identifier: Apache-2.0

package rail_test

import (
	"slices"
	"strings"
	"testing"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/tui/rail"

	"github.com/multigres/testkit/assert"
)

func summary(id, name, parent, status string, latest int32) *rafikiv1.ChildSummary {
	s := &rafikiv1.ChildSummary{
		ChildId:       id,
		Name:          name,
		Status:        status,
		Labels:        map[string]string{},
		LatestOrdinal: &latest,
	}
	if parent != "" {
		s.Labels[rail.ParentLabel] = parent
	}
	return s
}

func spawned(id, parent, name string, ord int32) *rafikiv1.Event {
	return spawnedKind(id, parent, name, "", ord)
}

func spawnedKind(id, parent, name, kind string, ord int32) *rafikiv1.Event {
	return &rafikiv1.Event{
		ChildId: id, Ordinal: &ord,
		Payload: &rafikiv1.Event_ChildSpawned{ChildSpawned: &rafikiv1.ChildSpawned{
			ChildId: id, ParentId: parent, Name: name, Kind: kind,
		}},
	}
}

func exited(id string, code, ord int32) *rafikiv1.Event {
	return &rafikiv1.Event{
		ChildId: id, Ordinal: &ord,
		Payload: &rafikiv1.Event_ChildExited{ChildExited: &rafikiv1.ChildExited{
			ChildId: id, ExitCode: &code,
		}},
	}
}

func TestSeedKeepsExitedChildrenMarkedExited(t *testing.T) {
	c := assert.NewCollecting(t)
	r := rail.New()
	code := int32(137)
	dead := summary("c_dead", "old worker", "", "exited", 99)
	dead.ExitCode = &code
	r.Seed([]*rafikiv1.ChildSummary{summary("c_live", "coordinator", "", "idle", 3), dead})
	c.Require().Eq(2, r.Len(), "Len")
	n, ok := r.Get("c_dead")
	c.Require().True(ok, "c_dead must be in the rail: rafiki list shows it")
	c.True(n.Exited, "Exited")
	c.Require().NotNil(n.ExitCode, "ExitCode")
	c.Eq(int32(137), *n.ExitCode, "ExitCode")
}

// A status event newer than the exit means the child was resumed.
func TestStatusAfterExitMarksTheRowLiveAgain(t *testing.T) {
	c := assert.NewCollecting(t)
	r := rail.New()
	r.Seed([]*rafikiv1.ChildSummary{summary("c1", "w", "", "exited", 10)})
	r.Apply(statusEvt("c1", 11, "idle"))
	n, _ := r.Get("c1")
	c.False(n.Exited, "Exited")
	c.Eq("idle", n.Status, "Status")
}

func TestSeedAcceptsEveryLiveStatus(t *testing.T) {
	c := assert.NewAborting(t)
	var sums []*rafikiv1.ChildSummary
	for i, st := range rail.LiveStatuses() {
		sums = append(sums, summary("c_"+st, st, "", st, int32(i)))
	}
	r := rail.New()
	r.Seed(sums)
	c.Eq(len(sums), r.Len(), "seed must admit every live status: %v", rail.LiveStatuses())
}

// A script child sits at "running" -- never "streaming"; its whole life is one
// run -- so the seed filter must admit it. LiveStatuses is what the cockpit
// sends as ListChildrenRequest.Statuses, and a filter without running made a
// script spawned before the cockpit attached invisible: no rail row, and every
// event from the unknown child then re-armed the reseed self-heal, which could
// not find it either. Pinned here at the rail level; the seed request itself
// is cockpit.go's seedCmd.
func TestSeedAcceptsRunningScriptChild(t *testing.T) {
	c := assert.NewAborting(t)
	c.True(slices.Contains(rail.LiveStatuses(), "running"),
		"LiveStatuses must include running or the cockpit's seed filter hides script children")
	r := rail.New()
	r.Seed([]*rafikiv1.ChildSummary{summary("c_script", "runner", "", "running", 4)})
	n, ok := r.Get("c_script")
	c.Require().True(ok, "a seeded running child must appear in the rail")
	c.Eq("running", n.Status, "Status")
}

func TestSeedPopulatesCwd(t *testing.T) {
	c := assert.NewCollecting(t)
	r := rail.New()
	r.Seed([]*rafikiv1.ChildSummary{
		{ChildId: "c_1", Name: "scout", Status: "idle", Cwd: "/work/scout", Labels: map[string]string{}},
	})
	n, ok := r.Get("c_1")
	c.Require().True(ok, "c_1 not seeded")
	c.Eq("/work/scout", n.Cwd, "Cwd")

	// A re-seed refreshes Cwd the same way it refreshes Name and SessionID --
	// it is daemon-authoritative, not client reading history.
	r.Seed([]*rafikiv1.ChildSummary{
		{ChildId: "c_1", Name: "scout", Status: "idle", Cwd: "/work/scout-renamed", Labels: map[string]string{}},
	})
	n, _ = r.Get("c_1")
	c.Eq("/work/scout-renamed", n.Cwd, "Cwd after re-seed")
}

func TestSeedPopulatesMaxCost(t *testing.T) {
	c := assert.NewCollecting(t)
	cap1 := 5.0
	r := rail.New()
	r.Seed([]*rafikiv1.ChildSummary{
		{ChildId: "c_1", Name: "capped", Status: "idle", Labels: map[string]string{}, MaxCost: &cap1},
		{ChildId: "c_2", Name: "uncapped", Status: "idle", Labels: map[string]string{}},
	})
	n, ok := r.Get("c_1")
	c.Require().True(ok, "c_1 not seeded")
	c.Eq(5.0, n.MaxCost, "MaxCost")
	n2, ok := r.Get("c_2")
	c.Require().True(ok, "c_2 not seeded")
	c.Eq(0, n2.MaxCost, "MaxCost")

	// A re-seed refreshes MaxCost the same way it refreshes Cwd/SessionID --
	// daemon-authoritative, not client reading history.
	cap2 := 10.0
	r.Seed([]*rafikiv1.ChildSummary{
		{ChildId: "c_1", Name: "capped", Status: "idle", Labels: map[string]string{}, MaxCost: &cap2},
	})
	n, _ = r.Get("c_1")
	c.Eq(10.0, n.MaxCost, "MaxCost after re-seed")
}

func TestSeedCarriesKind(t *testing.T) {
	c := assert.NewCollecting(t)
	r := rail.New()
	r.Seed([]*rafikiv1.ChildSummary{
		{ChildId: "c_a", Name: "worker", Kind: "claude", Status: "idle"},
		{ChildId: "c_b", Name: "native", Kind: "fundi", Status: "idle"},
	})
	for _, tc := range []struct{ id, want string }{{"c_a", "claude"}, {"c_b", "fundi"}} {
		n, ok := r.Get(tc.id)
		c.Require().True(ok, "no node for %q", tc.id)
		c.Eq(tc.want, n.Kind, "Node(%q).Kind = %q, want", tc.id, n.Kind)
	}
	// Re-seed refresh: a row introduced by traffic (or by a daemon that predates
	// ChildSpawned.kind) arrives Kind-less and only a later Seed fills it, so the
	// refresh path must update Kind too.
	r.Seed([]*rafikiv1.ChildSummary{
		{ChildId: "c_a", Name: "worker", Kind: "fundi", Status: "idle"},
	})
	if n, ok := r.Get("c_a"); !ok || n.Kind != "fundi" {
		t.Errorf("Kind after re-seed = %q (ok=%v), want fundi", n.Kind, ok)
	}
}

func TestRailCopiesMaxChildrenFromSummary(t *testing.T) {
	c := assert.NewAborting(t)
	r := rail.New()
	three := int32(3)
	r.Seed([]*rafikiv1.ChildSummary{
		{ChildId: "c_1", Name: "team", Status: "idle", Labels: map[string]string{}, MaxChildren: &three},
		{ChildId: "c_2", Name: "solo", Status: "idle", Labels: map[string]string{}},
	})
	n, ok := r.Get("c_1")
	c.Require().True(ok, "c_1 not seeded")
	c.Eq(3, n.MaxChildren, "MaxChildren")
	// A summary with MaxChildren 0 is a real cap (may not spawn), not unset.
	n2, ok := r.Get("c_2")
	c.Require().True(ok, "c_2 not seeded")
	c.Eq(0, n2.MaxChildren, "MaxChildren for a zero-cap child")

	// A re-seed refreshes MaxChildren like MaxCost: daemon-authoritative.
	one := int32(1)
	r.Seed([]*rafikiv1.ChildSummary{
		{ChildId: "c_1", Name: "team", Status: "idle", Labels: map[string]string{}, MaxChildren: &one},
	})
	n, _ = r.Get("c_1")
	c.Eq(1, n.MaxChildren, "MaxChildren after re-seed")

	// SetMaxChildren is a plain assignment, so a lower really lowers it.
	r.SetMaxChildren("c_1", 0)
	n, _ = r.Get("c_1")
	c.Eq(0, n.MaxChildren, "MaxChildren after SetMaxChildren")
	r.SetMaxChildren("c_unknown", 5)
}

func TestSetMaxCostAssignsDirectly(t *testing.T) {
	c := assert.NewAborting(t)
	r := rail.New()
	capVal := 10.0
	r.Seed([]*rafikiv1.ChildSummary{
		{ChildId: "c_1", Name: "capped", Status: "idle", Labels: map[string]string{}, MaxCost: &capVal},
	})

	// Raising MaxCost
	r.SetMaxCost("c_1", 20.0)
	n, ok := r.Get("c_1")
	c.False(!ok || n.MaxCost != 20.0, "MaxCost = %v, want 20.0", n.MaxCost)

	// Lowering MaxCost (must actually lower, unlike SetCost which takes max)
	r.SetMaxCost("c_1", 5.0)
	n, _ = r.Get("c_1")
	c.Eq(5.0, n.MaxCost, "MaxCost")

	// Clearing MaxCost (setting to 0)
	r.SetMaxCost("c_1", 0)
	n, _ = r.Get("c_1")
	c.Eq(0, n.MaxCost, "MaxCost")

	// Unknown child ID is a silent no-op
	r.SetMaxCost("c_unknown", 100.0)
}

func TestWorkingMatchesTheMidTurnStatuses(t *testing.T) {
	c := assert.NewCollecting(t)
	// "running" is a script's whole run: working for as long as the process
	// is alive, every consumer that asks "is it working" included.
	for _, st := range []string{"streaming", "running", "tool_running", "compacting"} {
		c.True(rail.Working(st), "Working(%q) = false, want true", st)
	}
	for _, st := range []string{"spawning", "idle", "blocked_ui", "shutting_down", "exited", ""} {
		c.False(rail.Working(st), "Working(%q) = true, want false", st)
	}
}

func TestChildSpawnedAddsARow(t *testing.T) {
	c := assert.NewCollecting(t)
	r := rail.New()
	r.Seed([]*rafikiv1.ChildSummary{summary("c_root", "coordinator", "", "idle", 0)})
	r.Apply(spawned("c_kid", "c_root", "scout", 0))

	c.Require().Eq(2, r.Len(), "Len")
	n, ok := r.Get("c_kid")
	c.Require().True(ok, "c_kid missing")
	c.False(n.ParentID != "c_root" || n.Name != "scout", "node = %+v, want parent c_root name scout", n)
}

// The event that introduces a row carries the child's kind, because the kind is
// known when the child is created and immutable afterwards. It is load-bearing
// beyond the row's readouts: the cockpit picks a send's acknowledgement from it
// (text echo for fundi, delivery receipt for everything else), and a fundi child
// never sends a receipt, so a Kind-less row stranded the first message to a new
// agent.
func TestChildSpawnedCarriesTheKind(t *testing.T) {
	c := assert.NewCollecting(t)
	r := rail.New()
	r.Apply(spawnedKind("c_kid", "", "worker", "fundi", 0))

	n, ok := r.Get("c_kid")
	c.Require().True(ok, "c_kid missing")
	c.Eq("fundi", n.Kind, "the spawn event's kind must land on the row it introduces")

	// A resume re-announces the same child; an event with no kind (an older
	// daemon, or a resume built before the field) must not WIPE a known one.
	r.Apply(spawned("c_kid", "", "worker", 1))
	n, _ = r.Get("c_kid")
	c.Eq("fundi", n.Kind, "a Kind-less re-announcement erased the kind")

	// A Kind-less first sighting stays unknown rather than guessing: the next
	// Seed is what fills it.
	r.Apply(spawned("c_kid2", "", "worker", 2))
	n, _ = r.Get("c_kid2")
	c.Eq("", n.Kind, "an absent kind must stay unknown")

	// A row first seen from a Kind-less source takes the kind a later
	// re-announcement carries (a resume, or a spawn event that arrives after the
	// row was introduced by traffic).
	r.Apply(spawnedKind("c_kid2", "", "worker", "fundi", 3))
	n, _ = r.Get("c_kid2")
	c.Eq("fundi", n.Kind, "a Kind-less row must take the kind a later re-announcement carries")
}

func TestChildExitedKeepsTheRow(t *testing.T) {
	r := rail.New()
	r.Seed([]*rafikiv1.ChildSummary{summary("c_kid", "scout", "", "idle", 0)})
	r.Apply(exited("c_kid", 0, 1))

	n, ok := r.Get("c_kid")
	if !ok {
		t.Fatal("an exited child's row must be KEPT for the session -- dropping it deletes " +
			"the row out from under a reader at the moment its output became final")
	}
	assert.NewCollecting(t).False(!n.Exited || n.ExitCode == nil || *n.ExitCode != 0, "node = %+v, want exited with code 0", n)
}

func TestDisplayOrderIsParentThenChildren(t *testing.T) {
	c := assert.NewAborting(t)
	r := rail.New()
	r.Seed([]*rafikiv1.ChildSummary{
		summary("c_root", "coordinator", "", "idle", 0),
		summary("c_b", "builder", "c_root", "idle", 0),
		summary("c_a", "scout", "c_root", "idle", 0),
	})
	var got []string
	for _, n := range r.Nodes() {
		got = append(got, n.ChildID)
	}
	// Both children are idle, so the state key ties and NAME breaks it:
	// builder before scout.
	want := []string{"c_root", "c_b", "c_a"}
	c.Len(got, len(want), "order = %v, want %v", got, want)
	for i := range want {
		c.Eq(want[i], got[i], "order = %v, want %v", got, want)
	}
	if d, _ := r.Get("c_a"); d.Depth != 1 {
		t.Errorf("c_a depth = %d, want 1", d.Depth)
	}
}

// Siblings BELOW the top level sort by STATE before name: a busy family is
// read to find the live agents, so a killed row sits below every live one
// however it is named, and the live rows follow the daemon's own display
// precedence (working, waiting on a human, failed, waiting on rafiki, idle).
func TestDisplayOrderSortsByStateThenName(t *testing.T) {
	c := assert.NewAborting(t)
	r := rail.New()
	r.Seed([]*rafikiv1.ChildSummary{
		summary("c_root", "coordinator", "", "idle", 0),
		// Named alphabetically, so a pure name sort would put the killed row
		// first and the busy one fourth.
		summary("c_dead", "alpha", "c_root", "exited", 0),
		displaySummary("c_idle", "bravo", "c_root", "idle", "idle", "", "", 0),
		displaySummary("c_job", "charlie", "c_root", "idle", "waiting", "job", "running a job", 0),
		displaySummary("c_work", "delta", "c_root", "streaming", "working", "", "", 0),
		displaySummary("c_op", "echo", "c_root", "idle", "waiting", "operator", "need a decision", 0),
		displaySummary("c_fail", "foxtrot", "c_root", "idle", "failed", "", "turn failed", 0),
	})
	var got []string
	for _, n := range r.Nodes() {
		got = append(got, n.ChildID)
	}
	want := []string{"c_root", "c_work", "c_op", "c_fail", "c_job", "c_idle", "c_dead"}
	c.EqDeep(want, got, "order")
}

// The TOP level sorts by name and only by name: an agent starting or finishing
// a turn must never move the row the operator's cursor is resting on.
func TestDisplayOrderTopLevelSortsByNameWhateverTheState(t *testing.T) {
	c := assert.NewAborting(t)
	r := rail.New()
	r.Seed([]*rafikiv1.ChildSummary{
		displaySummary("c_a", "alpha", "", "idle", "idle", "", "", 0),
		displaySummary("c_b", "bravo", "", "streaming", "working", "", "", 0),
		displaySummary("c_c", "charlie", "", "idle", "failed", "", "boom", 0),
		summary("c_d", "delta", "", "exited", 0),
	})
	order := func() []string {
		var got []string
		for _, n := range r.Nodes() {
			got = append(got, n.ChildID)
		}
		return got
	}
	want := []string{"c_a", "c_b", "c_c", "c_d"}
	c.EqDeep(want, order(), "order by name, whatever the states")

	// bravo stops working and charlie starts: the states swap buckets, the
	// rows do not move.
	r.Apply(opState("c_b", "idle", "", "", 1))
	r.Apply(opState("c_c", "working", "", "", 1))
	c.EqDeep(want, order(), "order after one agent started a turn and another stopped")
}

// A row introduced by child_spawned carries no display state until the daemon
// publishes one, so its machine status decides the bucket: "spawning" is work
// in progress and sorts above an idle sibling.
func TestDisplayOrderFallsBackToStatusWithoutADisplayState(t *testing.T) {
	c := assert.NewAborting(t)
	r := rail.New()
	r.Seed([]*rafikiv1.ChildSummary{summary("c_root", "coordinator", "", "idle", 0)})
	r.Apply(spawned("c_quiet", "c_root", "alpha", 0))
	r.Apply(spawned("c_starting", "c_root", "bravo", 0))
	r.Apply(&rafikiv1.Event{ChildId: "c_quiet", Ordinal: ptr(int32(1)),
		Payload: &rafikiv1.Event_AgentStatus{AgentStatus: &rafikiv1.AgentStatus{State: "idle"}}})

	var got []string
	for _, n := range r.Nodes() {
		got = append(got, n.ChildID)
	}
	c.EqDeep([]string{"c_root", "c_starting", "c_quiet"}, got, "order")
}

func TestEventForAnUnknownChildIsIgnored(t *testing.T) {
	r := rail.New()
	r.Apply(exited("c_ghost", 1, 0))
	assert.NewAborting(t).Eq(0, r.Len(), "Len")
}

// A reconnect re-seeds to discover children spawned during the disconnect,
// whose child_spawned is in the past. That must not wipe reading history.
func TestReSeedPreservesWatermarkAndBadge(t *testing.T) {
	c := assert.NewCollecting(t)
	r := rail.New()
	r.Seed([]*rafikiv1.ChildSummary{summary("c_1", "scout", "", "idle", 0)})
	r.Apply(&rafikiv1.Event{ChildId: "c_1", Ordinal: ptr(int32(4)),
		Payload: &rafikiv1.Event_TurnEnd{TurnEnd: &rafikiv1.TurnEnd{}}})
	if n, _ := r.Get("c_1"); n.Attention != 1 {
		t.Fatalf("attention = %d, want 1 before the re-seed", n.Attention)
	}

	r.Seed([]*rafikiv1.ChildSummary{
		summary("c_1", "scout", "", "idle", 9),
		summary("c_2", "builder", "c_1", "idle", 0),
	})

	n, _ := r.Get("c_1")
	c.Eq(1, n.Attention, "attention")
	c.Eq(0, n.Seen, "seen")
	c.Eq(2, r.Len(), "Len")
}

func ptr[T any](v T) *T { return &v }

// costTurnEnd is a turn_end carrying a cost.
func costTurnEnd(childID string, ordinal int32, cost float64) *rafikiv1.Event {
	return &rafikiv1.Event{
		ChildId: childID,
		Ordinal: &ordinal,
		Payload: &rafikiv1.Event_TurnEnd{TurnEnd: &rafikiv1.TurnEnd{CostUsd: &cost}},
	}
}

// assistantMessageWithCost is an assistant_message carrying a running
// in-flight cost total.
func assistantMessageWithCost(childID string, ordinal int32, cost float64) *rafikiv1.Event {
	return &rafikiv1.Event{
		ChildId: childID,
		Ordinal: &ordinal,
		Payload: &rafikiv1.Event_AssistantMessage{AssistantMessage: &rafikiv1.AssistantMessage{CostUsd: &cost}},
	}
}

// turnEndWithUsage is a turn_end carrying token usage but no cost, for
// exercising CtxTokens/CtxThrough independently of the cost fold.
func turnEndWithUsage(childID string, ordinal int32, input, cacheRead, cacheWrite int64) *rafikiv1.Event {
	return &rafikiv1.Event{
		ChildId: childID,
		Ordinal: &ordinal,
		Payload: &rafikiv1.Event_TurnEnd{TurnEnd: &rafikiv1.TurnEnd{Usage: &rafikiv1.Usage{
			InputTokens:      &input,
			CacheReadTokens:  &cacheRead,
			CacheWriteTokens: &cacheWrite,
		}}},
	}
}

// turnEndWithUsageNoOrdinal is turnEndWithUsage but without an ordinal --
// the unreproducible-event case the reading/bill distinction admits.
func turnEndWithUsageNoOrdinal(childID string, input, cacheRead, cacheWrite int64) *rafikiv1.Event {
	return &rafikiv1.Event{
		ChildId: childID,
		Payload: &rafikiv1.Event_TurnEnd{TurnEnd: &rafikiv1.TurnEnd{Usage: &rafikiv1.Usage{
			InputTokens:      &input,
			CacheReadTokens:  &cacheRead,
			CacheWriteTokens: &cacheWrite,
		}}},
	}
}

func TestLiveCostMovesOnEveryReplyWithinATurn(t *testing.T) {
	r := rail.New()
	r.Apply(spawned("c1", "", "root", 0))

	r.Apply(assistantMessageWithCost("c1", 1, 0.10))
	if n, _ := r.Get("c1"); n.TotalCost() != 0.10 {
		t.Errorf("TotalCost after 1 reply = %v, want 0.10", n.TotalCost())
	}

	r.Apply(assistantMessageWithCost("c1", 2, 0.25))
	if n, _ := r.Get("c1"); n.TotalCost() != 0.25 {
		t.Errorf("TotalCost after 2nd reply = %v, want 0.25 (running total, not a sum)", n.TotalCost())
	}
}

// TurnEnd folds the live number into the settled total and resets the live
// counter, so the NEXT turn's first reply does not start from the previous
// turn's leftover running total.
func TestTurnEndFoldsLiveCostAndResetsIt(t *testing.T) {
	c := assert.NewCollecting(t)
	r := rail.New()
	r.Apply(spawned("c1", "", "root", 0))
	r.Apply(assistantMessageWithCost("c1", 1, 0.50))
	r.Apply(costTurnEnd("c1", 2, 0.60)) // the turn's own final total, slightly
	// different from the last live reading
	// (pricing can differ per-component
	// between a partial and final usage)

	n, _ := r.Get("c1")
	c.Eq(0.60, n.Cost, "Cost")
	c.Eq(0, n.CostLive, "CostLive")
	c.Eq(0.60, n.TotalCost(), "TotalCost")

	// A second turn's first reply starts its own running total.
	r.Apply(assistantMessageWithCost("c1", 3, 0.05))
	n, _ = r.Get("c1")
	c.Eq(0.65, n.TotalCost(), "TotalCost after 2nd turn's 1st reply")
}

func TestSubtreeCostIncludesLiveCost(t *testing.T) {
	r := rail.New()
	r.Apply(spawned("c1", "", "root", 0))
	r.Apply(spawned("c2", "c1", "worker", 0))
	r.Apply(costTurnEnd("c1", 0, 1.0))
	r.Apply(assistantMessageWithCost("c2", 1, 0.30))

	assert.NewCollecting(t).Eq(1.30, r.SubtreeCost("c1"), "SubtreeCost(c1)")
}

// A script node's cost IS its subtree's spend -- the daemon prices the whole
// subtree in one rollup -- so the walk must stop there, exactly as the CLI
// half of the same rule (output.go's subtreeCosts) does. A script→fundi pair
// at 1.0 each must total 1.0, not 2.0.
func TestSubtreeCostStopsAtScriptNodes(t *testing.T) {
	c := assert.NewCollecting(t)
	r := rail.New()
	r.Seed([]*rafikiv1.ChildSummary{
		summary("c1", "root", "", "idle", 0),
		{ChildId: "cs", Name: "run", Status: "running", Kind: "script",
			Labels: map[string]string{rail.ParentLabel: "c1"}},
		summary("cf", "inner", "cs", "idle", 0),
	})
	r.Apply(costTurnEnd("c1", 1, 2.0))
	r.Apply(costTurnEnd("cs", 1, 1.0))
	r.Apply(costTurnEnd("cf", 1, 1.0))
	c.Eq(1.0, r.SubtreeCost("cs"), "SubtreeCost(script) = its own cost, not the sum with the fundi child")
	c.Eq(3.0, r.SubtreeCost("c1"), "SubtreeCost(root) = its own + the script's subtree once")
}

// TurnEnd carries the cost of ONE turn (Emitter.AgentEnd resets its usage), so
// costs are summed.
func TestRailSumsTurnCost(t *testing.T) {
	c := assert.NewCollecting(t)
	r := rail.New()
	r.Apply(spawned("c1", "", "root", 0))
	r.Apply(costTurnEnd("c1", 0, 0.25))
	r.Apply(costTurnEnd("c1", 1, 0.75))

	n, ok := r.Get("c1")
	c.Require().True(ok, "c1 missing")
	c.Eq(1.0, n.Cost, "Cost")
}

// The rail and focus subscriptions overlap on the durable tier, so the same
// turn_end arrives twice. Summing without a watermark doubles the bill.
func TestRailDoesNotDoubleCountADuplicateTurnEnd(t *testing.T) {
	r := rail.New()
	r.Apply(spawned("c1", "", "root", 0))
	r.Apply(costTurnEnd("c1", 7, 0.50))
	r.Apply(costTurnEnd("c1", 7, 0.50))

	n, _ := r.Get("c1")
	assert.NewCollecting(t).Eq(0.50, n.Cost, "Cost")
}

// A focused agent's headline number includes what its subagents spent.
func TestSubtreeCostSumsDescendants(t *testing.T) {
	c := assert.NewCollecting(t)
	r := rail.New()
	r.Apply(spawned("c1", "", "root", 0))
	r.Apply(spawned("c2", "c1", "worker", 0))
	r.Apply(spawned("c3", "c2", "deep", 0))
	r.Apply(costTurnEnd("c1", 0, 1.0))
	r.Apply(costTurnEnd("c2", 0, 2.0))
	r.Apply(costTurnEnd("c3", 0, 4.0))

	c.Eq(7.0, r.SubtreeCost("c1"), "SubtreeCost(c1)")
	c.Eq(6.0, r.SubtreeCost("c2"), "SubtreeCost(c2)")
	c.Eq(4.0, r.SubtreeCost("c3"), "SubtreeCost(c3)")
}

// A seed from ListChildren must not be undone by a later stream event, and
// must not be added to twice.
func TestSetCostSeedsWithoutDoubleCounting(t *testing.T) {
	r := rail.New()
	r.Apply(spawned("c1", "", "root", 0))
	r.SetCost("c1", 5.0)
	r.SetCost("c1", 5.0)
	n, _ := r.Get("c1")
	assert.NewCollecting(t).Eq(5.0, n.Cost, "Cost")
}

// A re-seed carrying a rollup computed before the newest conversation_turn
// rows were visible must not erase cost this rail already counted: those
// ordinals are below CostThrough and Apply will never re-add them.
func TestSetCostNeverLowersAnAccumulatedTotal(t *testing.T) {
	c := assert.NewCollecting(t)
	r := rail.New()
	r.Apply(spawned("c1", "", "root", 0))
	r.Apply(costTurnEnd("c1", 0, 3.0))
	r.SetCost("c1", 1.0) // a lagging server rollup

	n, _ := r.Get("c1")
	c.Eq(3.0, n.Cost, "Cost")

	// The seed IS authoritative for turns that predate this client, which the
	// stream never replays -- those only ever raise the number.
	r.SetCost("c1", 9.0)
	n, _ = r.Get("c1")
	c.Eq(9.0, n.Cost, "Cost")
}

// statusEvt is an agent_status carrying a status at a given ordinal.
func statusEvt(childID string, ordinal int32, state string) *rafikiv1.Event {
	return &rafikiv1.Event{
		ChildId: childID,
		Ordinal: &ordinal,
		Payload: &rafikiv1.Event_AgentStatus{AgentStatus: &rafikiv1.AgentStatus{State: state}},
	}
}

// The rail and focus subscriptions overlap on the durable tier with no
// ordering between the two goroutines that deliver them, so an older
// agent_status can arrive after a newer one. Without an ordinal gate the
// glyph/spinner would flip backwards until the newer state re-arrives --
// visibly out of sync with reality.
func TestApplyIgnoresAnOlderStatusArrivingAfterANewerOne(t *testing.T) {
	r := rail.New()
	r.Apply(spawned("c1", "", "root", 0))
	r.Apply(statusEvt("c1", 5, "idle"))
	r.Apply(statusEvt("c1", 2, "streaming")) // stale, delivered late by the other feed

	n, _ := r.Get("c1")
	assert.NewCollecting(t).Eq("idle", n.Status, "Status")
}

func renamedEvt(childID string, ordinal int32, name string) *rafikiv1.Event {
	return &rafikiv1.Event{
		ChildId: childID,
		Ordinal: &ordinal,
		Payload: &rafikiv1.Event_ChildRenamed{ChildRenamed: &rafikiv1.ChildRenamed{Name: name}},
	}
}

func TestApplyChildRenamedSetsTheNameAndIgnoresAStaleOne(t *testing.T) {
	c := assert.NewCollecting(t)
	r := rail.New()
	r.Apply(spawned("c1", "", "root", 0))
	r.Apply(renamedEvt("c1", 5, "new"))
	r.Apply(renamedEvt("c1", 2, "older")) // delivered late by the other feed

	n, _ := r.Get("c1")
	c.Eq("new", n.Name, "Name")
}

// A ChildExited must not be undone by a stale AgentStatus that outraces it
// through the other feed.
func TestApplyIgnoresAStaleStatusArrivingAfterExit(t *testing.T) {
	c := assert.NewCollecting(t)
	r := rail.New()
	r.Apply(spawned("c1", "", "root", 0))
	r.Apply(exited("c1", 0, 10))
	r.Apply(statusEvt("c1", 3, "tool_running"))

	n, _ := r.Get("c1")
	c.True(n.Exited, "Exited = false, want true: a stale status must not un-exit the row")
	c.Eq("exited", n.Status, "Status")
}

func TestRemoveDropsTheNodeAndClearsFocus(t *testing.T) {
	c := assert.NewCollecting(t)
	r := rail.New()
	r.Seed([]*rafikiv1.ChildSummary{
		{ChildId: "c_1", Name: "alpha", Status: "idle"},
		{ChildId: "c_2", Name: "beta", Status: "idle"},
	})
	r.SetFocus("c_1")

	r.Remove("c_1")

	if _, ok := r.Get("c_1"); ok {
		t.Error("removed node is still present")
	}
	c.Eq("", r.Focus(), "Focus()")
	_, ok := r.Get("c_2")
	c.True(ok, "Remove took an unrelated node with it")
}

func TestRemoveIsIdempotent(t *testing.T) {
	r := rail.New()
	r.Seed([]*rafikiv1.ChildSummary{{ChildId: "c_1", Status: "idle"}})
	r.Remove("c_1")
	r.Remove("c_1") // must not panic
	assert.NewCollecting(t).Eq(0, r.Len(), "Len()")
}

// A close publishes nothing -- the child is gone from the daemon's store, so
// nothing will ever speak for it again -- which makes ListChildren the ONLY
// report that a child closed elsewhere is gone. That report is worth nothing
// unless seeding retires rows the daemon no longer lists: while Seed only
// upserted, a row closed by another client (or by the daemon's grace reaper)
// sat dimmed and exited for the rest of the session.
func TestSeedRetiresRowsTheDaemonNoLongerLists(t *testing.T) {
	c := assert.NewCollecting(t)
	r := rail.New()
	r.Seed([]*rafikiv1.ChildSummary{
		summary("c_keep", "kept", "", "idle", 1),
		summary("c_gone", "closed elsewhere", "", "exited", 2),
	})
	r.SetFocus("c_gone")

	retired := r.Seed([]*rafikiv1.ChildSummary{summary("c_keep", "kept", "", "idle", 1)})

	c.Require().Eq(1, len(retired), "retired count")
	c.Eq("c_gone", retired[0].ChildID, "retired id")
	c.Eq("closed elsewhere", retired[0].Name, "the retired node comes back whole, so the caller can name it")
	_, ok := r.Get("c_gone")
	c.False(ok, "a row the daemon no longer lists is still in the rail")
	_, ok = r.Get("c_keep")
	c.True(ok, "seeding retired a row the daemon still lists")
	c.Eq("", r.Focus(), "focus stayed on a retired row")
}

// An EXITED row the daemon still lists is the resume/close affordance, not a
// tombstone: retiring is driven by absence from ListChildren, never by status.
func TestSeedKeepsAnExitedRowTheDaemonStillLists(t *testing.T) {
	c := assert.NewCollecting(t)
	r := rail.New()
	code := int32(0)
	dead := summary("c_dead", "old worker", "", "exited", 9)
	dead.ExitCode = &code
	r.Seed([]*rafikiv1.ChildSummary{summary("c_live", "coordinator", "", "idle", 1), dead})

	retired := r.Seed([]*rafikiv1.ChildSummary{summary("c_live", "coordinator", "", "idle", 1), dead})

	c.Eq(0, len(retired), "an exited child the daemon still lists must not be retired")
	_, ok := r.Get("c_dead")
	c.True(ok, "the row is gone")
}

// The poll's snapshot is milliseconds old by the time it lands, so an exit that
// arrived while the RPC was out is NEWER than it. Reconcile must not let the
// snapshot win: un-exiting a dead child is permanent, because a dead child
// publishes nothing that would ever correct it.
func TestReconcileNeverRewritesStatus(t *testing.T) {
	c := assert.NewCollecting(t)
	r := rail.New()
	r.Seed([]*rafikiv1.ChildSummary{summary("c_1", "worker", "", "idle", 1)})
	r.Apply(exited("c_1", 1, 2))

	// The snapshot predates the exit: it still says idle.
	r.Reconcile([]*rafikiv1.ChildSummary{summary("c_1", "worker", "", "idle", 1)})

	n, ok := r.Get("c_1")
	c.Require().True(ok, "row")
	c.True(n.Exited, "Reconcile un-exited a row on a snapshot older than its exit event")
	c.Eq("exited", n.Status, "Status")
	c.Require().NotNil(n.ExitCode, "ExitCode")
	c.Eq(int32(1), *n.ExitCode, "ExitCode")
}

// Reconcile still installs a row it has never seen: a child whose child_spawned
// this client missed is discovered by the poll, status included (there is no
// newer event to lose to).
func TestReconcileInstallsAnUnknownChild(t *testing.T) {
	c := assert.NewCollecting(t)
	r := rail.New()
	r.Seed([]*rafikiv1.ChildSummary{summary("c_1", "worker", "", "idle", 1)})

	r.Reconcile([]*rafikiv1.ChildSummary{
		summary("c_1", "worker", "", "idle", 1),
		summary("c_2", "newcomer", "", "streaming", 4),
	})

	n, ok := r.Get("c_2")
	c.Require().True(ok, "the poll did not discover a child it had never seen")
	c.Eq("streaming", n.Status, "Status")
}

// turn_end usage sets CtxTokens to the prompt size the NEXT call will carry:
// input + cache-read + cache-write, and records the watermark it landed at.
func TestTurnEndUsageSetsCtxTokens(t *testing.T) {
	c := assert.NewCollecting(t)
	r := rail.New()
	r.Apply(spawned("c1", "", "root", 0))
	r.Apply(turnEndWithUsage("c1", 1, 10_000, 50_000, 2_000))

	n, _ := r.Get("c1")
	c.Eq(62_000, n.CtxTokens, "CtxTokens")
	c.Eq(1, n.CtxThrough, "CtxThrough")
}

// The rail and focus subscriptions overlap on the durable tier, so an older
// turn_end can arrive after a newer one already landed. The watermark must
// stop it from regressing the displayed figure, same as CostThrough.
func TestTurnEndUsageReplayDoesNotRegressCtxTokens(t *testing.T) {
	c := assert.NewCollecting(t)
	r := rail.New()
	r.Apply(spawned("c1", "", "root", 0))
	r.Apply(turnEndWithUsage("c1", 5, 100_000, 0, 0))
	r.Apply(turnEndWithUsage("c1", 2, 1_000, 0, 0)) // stale replay, lower ordinal

	n, _ := r.Get("c1")
	c.Eq(100_000, n.CtxTokens, "CtxTokens")
	c.Eq(5, n.CtxThrough, "CtxThrough")
}

// Unlike Cost, CtxTokens is a reading, not a running total -- ordinal 0 is
// both a legal ordinal and CtxThrough's zero value, so the child's very
// first turn_end must still be admitted. HasCtx is what makes that so.
func TestTurnEndUsageAtOrdinalZeroIsAccepted(t *testing.T) {
	c := assert.NewCollecting(t)
	r := rail.New()
	r.Apply(spawned("c1", "", "root", 0))
	r.Apply(turnEndWithUsage("c1", 0, 42_000, 0, 0))

	n, _ := r.Get("c1")
	c.Eq(42_000, n.CtxTokens, "CtxTokens")
	c.True(n.HasCtx, "HasCtx = false, want true after the first turn_end")
}

// An ordinal-less turn_end can never be deduped by ordinal, but taking it is
// safe: CtxTokens converges on the latest reading rather than accumulating,
// so there is nothing to double. CtxThrough stays untouched -- it has no
// ordinal to record.
func TestTurnEndUsageWithoutOrdinalIsAccepted(t *testing.T) {
	c := assert.NewCollecting(t)
	r := rail.New()
	r.Apply(spawned("c1", "", "root", 0))
	r.Apply(turnEndWithUsageNoOrdinal("c1", 7_000, 0, 0))

	n, _ := r.Get("c1")
	c.Eq(7_000, n.CtxTokens, "CtxTokens")
	c.Eq(0, n.CtxThrough, "CtxThrough")

	// A later ordinalized turn_end still replaces it normally.
	r.Apply(turnEndWithUsage("c1", 3, 20_000, 0, 0))
	n, _ = r.Get("c1")
	c.Eq(20_000, n.CtxTokens, "CtxTokens")
	c.Eq(3, n.CtxThrough, "CtxThrough")
}

// A turn_end with no usage (Usage nil) must leave CtxTokens untouched -- it
// says nothing about the prompt size, so there is nothing to fold.
func TestTurnEndWithoutUsageLeavesCtxTokensAlone(t *testing.T) {
	c := assert.NewCollecting(t)
	r := rail.New()
	r.Apply(spawned("c1", "", "root", 0))
	r.Apply(turnEndWithUsage("c1", 1, 10_000, 0, 0))
	r.Apply(costTurnEnd("c1", 2, 0.10)) // no Usage set

	n, _ := r.Get("c1")
	c.Eq(10_000, n.CtxTokens, "CtxTokens")
	c.Eq(1, n.CtxThrough, "CtxThrough")
}

// Seed copies ContextWindow into both a freshly-discovered node and one
// already in the rail -- the daemon is authoritative for it either way.
func TestSeedCopiesContextWindow(t *testing.T) {
	c := assert.NewCollecting(t)
	r := rail.New()
	r.Seed([]*rafikiv1.ChildSummary{
		{ChildId: "c_1", Name: "fresh", Status: "idle", ContextWindow: 200_000},
	})
	n, ok := r.Get("c_1")
	c.Require().True(ok, "c_1 not seeded")
	c.Eq(200_000, n.ContextWindow, "ContextWindow")

	r.Seed([]*rafikiv1.ChildSummary{
		{ChildId: "c_1", Name: "fresh", Status: "idle", ContextWindow: 1_000_000},
	})
	n, _ = r.Get("c_1")
	c.Eq(1_000_000, n.ContextWindow, "ContextWindow after re-seed")
}

// NamePath is what the cockpit shows instead of a child id: the ancestors'
// names and the child's own, from the top-level agent down.
func TestNamePathWalksTheParentChain(t *testing.T) {
	c := assert.NewCollecting(t)
	r := rail.New()
	r.Seed([]*rafikiv1.ChildSummary{
		summary("c_root", "Sentinel", "", "idle", 1),
		summary("c_mid", "reviewer", "c_root", "idle", 2),
		summary("c_leaf", "worker", "c_mid", "idle", 3),
	})
	c.Eq("Sentinel/reviewer/worker", r.NamePath("c_leaf"), "leaf path")
	c.Eq("Sentinel/reviewer", r.NamePath("c_mid"), "middle path")
	c.Eq("Sentinel", r.NamePath("c_root"), "a top-level child is its own name")
	c.Eq("", r.NamePath("c_unknown"), "a child the rail does not hold has no path")
	c.Eq("", r.NamePath(""), "no id, no path")
}

// A parent the rail does not hold ends the path where the tree ends, so a child
// attached under a row this client never saw still reads as a name.
func TestNamePathStopsAtAParentTheRailDoesNotHold(t *testing.T) {
	c := assert.NewCollecting(t)
	r := rail.New()
	r.Seed([]*rafikiv1.ChildSummary{summary("c_leaf", "worker", "c_absent", "idle", 1)})
	c.Eq("worker", r.NamePath("c_leaf"), "path")
}

// A nameless row falls back to its id at that position rather than leaving a
// blank segment, and a parent cycle terminates instead of looping.
func TestNamePathFallsBackToTheIDAndTerminatesACycle(t *testing.T) {
	c := assert.NewCollecting(t)
	r := rail.New()
	r.Seed([]*rafikiv1.ChildSummary{
		{ChildId: "c_named", Name: "", Status: "idle", Labels: map[string]string{}},
		summary("c_loop_a", "a", "c_loop_b", "idle", 2),
		summary("c_loop_b", "b", "c_loop_a", "idle", 3),
	})
	c.Eq("c_named", r.NamePath("c_named"), "an unnamed row shows its id")
	got := r.NamePath("c_loop_a")
	c.True(strings.Contains(got, "a") && strings.Contains(got, "b"), "a cycle terminates with both names, got %q", got)
}

func TestApplySpawnAdoptionRegroupsWorker(t *testing.T) {
	ck := assert.NewAborting(t)
	r := rail.New()
	r.Apply(spawned("source", "", "source", 0))
	r.Apply(spawned("worker", "source", "worker", 0))
	r.Apply(spawned("grandchild", "worker", "grandchild", 0))
	r.Apply(exited("worker", 0, 1))
	event := spawned("continuation", "", "continuation", 0)
	event.GetChildSpawned().AdoptedChildIds = []string{"worker"}
	r.Apply(event)
	worker, ok := r.Get("worker")
	ck.True(ok)
	ck.Eq("continuation", worker.ParentID)
	ck.True(worker.Exited, "regrouping must not reset the worker's status")
	grandchild, ok := r.Get("grandchild")
	ck.True(ok)
	ck.Eq("worker", grandchild.ParentID)
}

// Seed and Reconcile both carry ChildSummary.result onto the node: it is the
// backfill source for a top-level agent's verdict a client attached too late
// to receive as an event.
func TestSeedCarriesTheStoredResult(t *testing.T) {
	c := assert.NewCollecting(t)
	r := rail.New()
	s := summary("c_top", "top", "", "idle", 3)
	s.Result = `"DONE"`
	r.Seed([]*rafikiv1.ChildSummary{s})
	n, ok := r.Get("c_top")
	c.Require().True(ok, "node")
	c.Eq(`"DONE"`, n.Result, "seeded result")

	s.Result = ""
	r.Reconcile([]*rafikiv1.ChildSummary{s})
	n, _ = r.Get("c_top")
	c.Eq("", n.Result, "cleared result after reconcile")
}

// A top-level agent's result event updates the rail node's Result, so a focus
// fetch issued after the rail tier saw the event can backfill it even though
// the focus stream resumes past the event's ordinal.
func TestApplyResultReportFoldsIntoResult(t *testing.T) {
	c := assert.NewCollecting(t)
	r := rail.New()
	r.Seed([]*rafikiv1.ChildSummary{summary("c_top", "top", "", "streaming", 0)})
	r.Apply(&rafikiv1.Event{ChildId: "c_top", Payload: &rafikiv1.Event_ScriptReport{
		ScriptReport: &rafikiv1.ScriptReport{Kind: protocol.ResultKind, DataJson: `"DONE"`},
	}})
	n, ok := r.Get("c_top")
	c.Require().True(ok, "node")
	c.Eq(`"DONE"`, n.Result, "result folded from the event")

	// A non-result report (agent_report) is not a verdict and must not touch it.
	r.Apply(&rafikiv1.Event{ChildId: "c_top", Payload: &rafikiv1.Event_ScriptReport{
		ScriptReport: &rafikiv1.ScriptReport{Kind: "progress", DataJson: `"working"`},
	}})
	n, _ = r.Get("c_top")
	c.Eq(`"DONE"`, n.Result, "progress report must not replace the verdict")
}

// Seed copies ChildSummary.context_overhead_tokens and
// context_overhead_warning on both paths. A measured zero keeps
// HasCtxOverhead, an absent field clears it, and a later summary without the
// fields clears the values it used to carry.
func TestRailSeedCopiesContextOverhead(t *testing.T) {
	ck := assert.NewAborting(t)
	r := rail.New()

	zero := int64(0)
	measuredZero := summary("c_1", "worker", "", "idle", 1)
	measuredZero.ContextOverheadTokens = &zero
	measuredZero.ContextOverheadWarning = "overhead is high"
	r.Seed([]*rafikiv1.ChildSummary{measuredZero})
	n, ok := r.Get("c_1")
	ck.Require().True(ok, "c_1 missing after create seed")
	ck.True(n.HasCtxOverhead, "a measured zero must be distinguishable from unmeasured")
	ck.Eq(int64(0), n.CtxOverhead, "CtxOverhead on create path")
	ck.Eq("overhead is high", n.OverheadWarning, "OverheadWarning on create path")

	value := int64(270_000)
	measured := summary("c_1", "worker", "", "idle", 2)
	measured.ContextOverheadTokens = &value
	measured.ContextOverheadWarning = ""
	r.Seed([]*rafikiv1.ChildSummary{measured})
	n, _ = r.Get("c_1")
	ck.True(n.HasCtxOverhead, "HasCtxOverhead on update path")
	ck.Eq(int64(270_000), n.CtxOverhead, "CtxOverhead on update path")
	ck.Eq("", n.OverheadWarning, "OverheadWarning cleared on update path")

	unmeasured := summary("c_1", "worker", "", "idle", 3)
	r.Seed([]*rafikiv1.ChildSummary{unmeasured})
	n, _ = r.Get("c_1")
	ck.False(n.HasCtxOverhead, "HasCtxOverhead cleared when a later summary has no overhead")
	ck.Eq(int64(0), n.CtxOverhead, "CtxOverhead cleared when a later summary has no overhead")
	ck.Eq("", n.OverheadWarning, "OverheadWarning stays empty")
}

// ── the claude child's own tool selection ───────────────────────────────────

// Seed carries both claude tool lists on the create and update paths, with
// the Known flags keeping absent distinct from an explicit none even though
// the two empty slices look alike.
func TestRailSeedCarriesClaudeToolSelection(t *testing.T) {
	ck := assert.NewAborting(t)
	r := rail.New()

	absent := summary("c_1", "worker", "", "idle", 1)
	absent.Kind = protocol.KindClaude
	r.Seed([]*rafikiv1.ChildSummary{absent})
	n, ok := r.Get("c_1")
	ck.Require().True(ok, "c_1 missing after create seed")
	ck.False(n.ClaudeMCPServersKnown, "absent claude_mcp_servers stays unknown")
	ck.False(n.ClaudeToolsKnown, "absent claude_tools stays unknown")

	chosen := summary("c_1", "worker", "", "idle", 2)
	chosen.Kind = protocol.KindClaude
	chosen.ClaudeMcpServers = &rafikiv1.StringList{Items: []string{"claude_docs", "linear/a"}}
	chosen.ClaudeTools = &rafikiv1.StringList{Items: []string{}}
	r.Seed([]*rafikiv1.ChildSummary{chosen})
	n, _ = r.Get("c_1")
	ck.True(n.ClaudeMCPServersKnown, "claude_mcp_servers is known on the update path")
	ck.EqDeep([]string{"claude_docs", "linear/a"}, n.ClaudeMCPServers, "claude_mcp_servers on the update path")
	ck.True(n.ClaudeToolsKnown, "a present empty claude_tools is known")
	ck.Len(n.ClaudeTools, 0, "a present empty claude_tools is none")

	cleared := summary("c_1", "worker", "", "idle", 3)
	cleared.Kind = protocol.KindClaude
	r.Seed([]*rafikiv1.ChildSummary{cleared})
	n, _ = r.Get("c_1")
	ck.False(n.ClaudeMCPServersKnown, "a later absent summary resets the server list to unknown")
	ck.Nil(n.ClaudeMCPServers, "ClaudeMCPServers cleared")
	ck.False(n.ClaudeToolsKnown, "a later absent summary resets the tool list to unknown")
}

// SetClaudeTools patches only the non-nil argument and marks that list known;
// an unknown id is a no-op.
func TestRailSetClaudeToolsPatchesOnlyNonNil(t *testing.T) {
	ck := assert.NewAborting(t)
	r := rail.New()
	s := summary("c_1", "worker", "", "idle", 1)
	s.Kind = protocol.KindClaude
	s.ClaudeMcpServers = &rafikiv1.StringList{Items: []string{"claude_docs"}}
	r.Seed([]*rafikiv1.ChildSummary{s})

	r.SetClaudeTools("c_1", nil, nil)
	n, _ := r.Get("c_1")
	ck.EqDeep([]string{"claude_docs"}, n.ClaudeMCPServers, "nil leaves servers as stored")
	ck.False(n.ClaudeToolsKnown, "nil leaves an unknown tools list unknown")

	servers := []string{}
	r.SetClaudeTools("c_1", &servers, nil)
	n, _ = r.Get("c_1")
	ck.True(n.ClaudeMCPServersKnown, "a present empty servers patch is known")
	ck.EqDeep([]string{}, n.ClaudeMCPServers, "an empty servers patch is none")
	ck.False(n.ClaudeToolsKnown, "tools still unknown")

	tools := []string{"Skill"}
	r.SetClaudeTools("c_1", nil, &tools)
	n, _ = r.Get("c_1")
	ck.True(n.ClaudeToolsKnown, "a tools patch is known")
	ck.EqDeep([]string{"Skill"}, n.ClaudeTools, "tools patch")
	ck.EqDeep([]string{}, n.ClaudeMCPServers, "servers untouched by a tools patch")

	r.SetClaudeTools("c_missing", &servers, &tools)
	n, ok := r.Get("c_missing")
	ck.False(ok, "an unknown id stays absent")
	ck.Eq("", n.ChildID, "no row was created")
}
