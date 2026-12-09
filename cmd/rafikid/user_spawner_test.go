package main

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/fundi/tools"
	"go.graveland.dev/rafiki/pkg/inbox"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/users"

	"github.com/multigres/testkit/assert"
)

// userSpawnerFixture builds a Controller with a hand-populated childstore, on
// the same principle as spawnerFixture: the authority checks must be
// observable against STORED state, with no live child.
//
//	a_top
//	 └── b_mid
//	      └── c_leaf
func userSpawnerFixture(t *testing.T) *Controller {
	t.Helper()
	c := &Controller{st: childstore.New(), cm: newChildManager()}
	insert := func(id, parent string) {
		labels := map[string]string{}
		if parent != "" {
			labels[childstore.LabelParent] = parent
			labels[childstore.LabelRoot] = "a_top"
		}
		c.st.Insert(&childstore.Session{
			ChildID: id, Status: protocol.StatusIdle, Labels: labels,
			StartedAt: time.Now(), Kind: protocol.KindFundi, OwnerUserID: "u_1",
		})
	}
	insert("a_top", "")
	insert("b_mid", "a_top")
	insert("c_leaf", "b_mid")
	return c
}

// A parented child's budget belongs to the agent that spawned it, at ANY
// depth: testing only the direct child would leave the grandchild case open,
// which is exactly the shape of the SetBudget hole the interface contract
// warns about.
func TestUserSpawnerSetBudgetRefusesEveryParentedChild(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := userSpawnerFixture(t)
	sp := newUserSpawner(c, users.Identity{UserID: "u_1", Username: "op"})
	ctx := context.Background()

	ck.Require().NoError(sp.SetBudget(ctx, "a_top", maxCostChange(25.00)), "SetBudget on the top-level agent must succeed")
	snap, _ := c.st.Get("a_top")
	ck.Require().Eq(25.00, snap.MaxCost, "a_top.MaxCost")

	for _, tc := range []struct{ target, parent string }{
		{"b_mid", "a_top"},
		{"c_leaf", "b_mid"},
	} {
		err := sp.SetBudget(ctx, tc.target, maxCostChange(5.00))
		if err == nil {
			t.Errorf("SetBudget(%s) must refuse — it was spawned by %s", tc.target, tc.parent)
			continue
		}
		ck.StrContains(err.Error(), tc.parent, "SetBudget(%s) refusal must name the parent %s; got %v", tc.target, tc.parent, err)
	}
}

// A listing must survive an indeterminate depth: AbsoluteDepth's refuse
// sentinel (a parent chain past the walk bound) must not crash the tool-facing
// render — RenderAgents indents by Depth and panics on a negative count — nor
// show a fabricated number. The display clamps it to the root level; the
// legitimate nodes around it keep their real depths.
func TestUserSpawnerListToleratesIndeterminateDepth(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := &Controller{st: childstore.New(), cm: newChildManager()}
	prev := ""
	for i := 0; i < 66; i++ {
		id := fmt.Sprintf("x_%02d", i)
		if prev == "" {
			c.st.Insert(&childstore.Session{
				ChildID: id, Status: protocol.StatusIdle,
				StartedAt: time.Now(), Kind: protocol.KindFundi,
			})
		} else {
			c.st.Insert(&childstore.Session{
				ChildID: id, Status: protocol.StatusIdle,
				StartedAt: time.Now(), Kind: protocol.KindFundi,
				Labels: map[string]string{
					childstore.LabelParent: prev,
					childstore.LabelRoot:   "x_00",
				},
			})
		}
		prev = id
	}

	sp := newUserSpawner(c, users.Identity{UserID: "u_1", Username: "op", IsAdmin: true})
	kids, err := sp.List(context.Background(), tools.ListOpts{})
	ck.Require().NoError(err)
	var deep, shallow *tools.AgentInfo
	for i := range kids {
		switch kids[i].ChildID {
		case "x_65":
			deep = &kids[i]
		case "x_01":
			shallow = &kids[i]
		}
	}
	ck.Require().False(deep == nil || shallow == nil, "listing must contain the deep and shallow children, got %+v", kids)
	ck.Eq(0, deep.Depth, "an indeterminate depth must display as 0 (root level), got")
	ck.Eq(1, shallow.Depth, "the clamp must not touch a resolvable chain: x_01.Depth")
	// RenderAgents indents by Depth; this must not panic on the clamped row.
	_ = tools.RenderAgents(kids)
}

// A user caller already sees every agent it may, so the scope argument changes
// nothing: the same rows in the same order, and no InSubtree claim, because "in
// your subtree" is meaningless for a caller with no position in the tree.
func TestUserSpawnerListIgnoresScope(t *testing.T) {
	c := assert.NewCollecting(t)
	sp := newUserSpawner(userSpawnerFixture(t), users.Identity{UserID: "u_1", Username: "op"})
	ctx := context.Background()

	subtree, err := sp.List(ctx, tools.ListOpts{Scope: tools.ListScopeSubtree})
	c.Require().NoError(err)
	owner, err := sp.List(ctx, tools.ListOpts{Scope: tools.ListScopeOwner})
	c.Require().NoError(err)
	c.Len(owner, 3, "want every child, got %d", len(owner))
	c.EqDeep(subtree, owner, "an owner-scope list must be identical to a subtree list")
	for _, k := range owner {
		c.Nil(k.InSubtree, "%s must carry no InSubtree claim on a user's list; got %v", k.ChildID, k.InSubtree)
	}
}

func TestUserSpawnerListReportsAbsoluteDepth(t *testing.T) {
	c := assert.NewCollecting(t)
	sp := newUserSpawner(userSpawnerFixture(t), users.Identity{UserID: "u_1", Username: "op"})
	kids, err := sp.List(context.Background(), tools.ListOpts{})
	c.Require().NoError(err)
	c.Require().Len(kids, 3, "want all three children, got")
	for i, want := range []struct {
		id    string
		depth int
	}{
		{"a_top", 0}, {"b_mid", 1}, {"c_leaf", 2},
	} {
		c.Eq(want.id, kids[i].ChildID, "kids[%d].ChildID = %s, want", i, kids[i].ChildID)
		c.Eq(want.depth, kids[i].Depth, "kids[%d] (%s).Depth = %d, want", i, kids[i].ChildID, kids[i].Depth)
	}
}

// A refusal for cwd must happen before the controller is asked, so no spawn
// is even attempted: the store must still hold only the fixture's children.
func TestUserSpawnerSpawnRefusesRelativeAndEmptyCwd(t *testing.T) {
	c := userSpawnerFixture(t)
	sp := newUserSpawner(c, users.Identity{UserID: "u_1", Username: "op"})
	ctx := context.Background()

	for _, cwd := range []string{"", "relative/path"} {
		_, err := sp.Spawn(ctx, tools.SpawnSpec{Cwd: cwd, Prompt: "x"})
		if err == nil {
			t.Errorf("Spawn with cwd %q must refuse", cwd)
		} else if !strings.Contains(err.Error(), "absolute") {
			t.Errorf("Spawn with cwd %q must refuse for absoluteness; got %v", cwd, err)
		}
	}
	assert.NewAborting(t).Eq(3, len(c.st.List()), "a refused spawn must not be attempted; store holds")
}

func TestUserSpawnerSpawnRefusesTaskAtSpawn(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := userSpawnerFixture(t)
	sp := newUserSpawner(c, users.Identity{UserID: "u_1", Username: "op"})

	// A valid absolute cwd, so the ONLY refusal this spec can trigger is the
	// task one — the assertion would otherwise pass for the wrong reason.
	_, err := sp.Spawn(context.Background(), tools.SpawnSpec{Cwd: "/tmp", Task: "T-1"})
	ck.Require().Error(err, "task assignment at spawn must refuse")
	ck.StrContains(err.Error(), "task", "refusal must name the reason; got %v", err)
	ck.Require().Eq(3, len(c.st.List()), "the refusal must fire before the controller is reached; store holds")
}

func TestUserSpawnerViewSendKillRejectUnknownChild(t *testing.T) {
	sp := newUserSpawner(userSpawnerFixture(t), users.Identity{UserID: "u_1", Username: "op"})
	ctx := context.Background()

	if _, err := sp.View(ctx, tools.ViewSpec{ChildID: "c_missing"}); err == nil || !strings.Contains(err.Error(), "is not owned by you") {
		t.Errorf("View(c_missing) must reject an unregistered id; got %v", err)
	}
	if _, err := sp.Send(ctx, tools.SendSpec{ChildID: "c_missing", Message: "hi"}); err == nil || !strings.Contains(err.Error(), "is not owned by you") {
		t.Errorf("Send(c_missing) must reject an unregistered id; got %v", err)
	}
	if err := sp.Kill(ctx, "c_missing"); err == nil || !strings.Contains(err.Error(), "is not owned by you") {
		t.Errorf("Kill(c_missing) must reject an unregistered id; got %v", err)
	}
}

// The user-credential MCP surface must carry the executor list too: it is the
// path an operator's own client takes.
func TestUserSpawnRequestCarriesExecutors(t *testing.T) {
	c := assert.NewCollecting(t)
	got := userSpawnRequest("fundi", tools.SpawnSpec{Cwd: "/work", Executors: []string{"greyshift", "x_1"}})
	c.EqDeep([]string{"greyshift", "x_1"}, got.Executors, "executors did not reach the framed request")
}

func TestUserSpawnerSendStaysPlain(t *testing.T) {
	c := ownerReadBase(t)
	st := sendTestQueue(c)
	ctx := context.Background()
	ck := assert.NewAborting(t)
	runner := &sendTestRunner{}
	sp := &userSpawner{c: c, owner: users.Identity{UserID: "u1"}, runner: runner}
	_, err := sp.Send(ctx, tools.SendSpec{ChildID: "c_b", Steps: []protocol.SendStep{{Read: &protocol.PrefillRead{Path: "result"}}}})
	ck.EqualError(err, "message is required")
	ck.Empty(runner.steps, "non-agent steps alone must not run")
	_, err = sp.Send(ctx, tools.SendSpec{ChildID: "c_b", Message: "m", Steps: []protocol.SendStep{{Read: &protocol.PrefillRead{Path: "result"}}}})
	ck.NoError(err)
	ck.Len(runner.steps, 1)
	ck.Eq(protocol.StepSiteChild, runner.steps[0].Where)
	ck.Eq("", runner.caller)
	rows, err := st.Pending(ctx, "c_b")
	ck.NoError(err)
	ck.Len(rows, 1)
	ck.Eq(inbox.ModePrompt, rows[0].Mode)
	ck.Eq("m\n\nstep output", rows[0].Text)
}

func TestUserSpawnerEmptyNonAdminIdentityRefuses(t *testing.T) {
	ck := assert.NewAborting(t)
	c := userSpawnerFixture(t)
	sp := newUserSpawner(c, users.Identity{})
	ctx := t.Context()
	rows, err := sp.List(ctx, tools.ListOpts{})
	ck.NoError(err)
	ck.Empty(rows)
	_, viewErr := sp.View(ctx, tools.ViewSpec{ChildID: "a_top"})
	_, sendErr := sp.Send(ctx, tools.SendSpec{ChildID: "a_top", Message: "probe"})
	_, routeErr := sp.SetRouting(ctx, "a_top", "sort=price")
	for _, err := range []error{viewErr, sendErr, routeErr, sp.Kill(ctx, "a_top"), sp.SetBudget(ctx, "a_top", maxCostChange(12))} {
		ck.Error(err)
		ck.StrContains(err.Error(), "is not owned by you")
	}
}
