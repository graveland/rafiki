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

	"connectrpc.com/connect"
	"github.com/multigres/testkit/assert"
)

// userSpawnerFixture builds a Controller with a hand-populated childstore, on
// the same principle as spawnerFixture: the authority checks must be
// observable against STORED state, with no live child.
//
//	a_top     (owned by u_1; b_mid and c_leaf inherit it through the parent walk)
//	 └── b_mid
//	      └── c_leaf
func userSpawnerFixture(t *testing.T) *Controller {
	t.Helper()
	c := &Controller{st: childstore.New(), cm: newChildManager()}
	insert := func(id, parent string) {
		labels := map[string]string{}
		owner := ""
		if parent != "" {
			labels[childstore.LabelParent] = parent
			labels[childstore.LabelRoot] = "a_top"
		} else {
			owner = "u_1"
		}
		c.st.Insert(&childstore.Session{
			ChildID: id, Status: protocol.StatusIdle, Labels: labels,
			StartedAt: time.Now(), Kind: protocol.KindFundi, OwnerUserID: owner,
		})
	}
	insert("a_top", "")
	insert("b_mid", "a_top")
	insert("c_leaf", "b_mid")
	return c
}

// ownerScopeFixture extends userSpawnerFixture with a top-level agent owned by
// another user (z_other) and one whose lineage has no owner at all
// (n_unowned, the anonymous unix-socket spawn shape).
func ownerScopeFixture(t *testing.T) *Controller {
	t.Helper()
	c := userSpawnerFixture(t)
	c.st.Insert(&childstore.Session{
		ChildID: "z_other", Status: protocol.StatusIdle, StartedAt: time.Now(),
		Kind: protocol.KindFundi, OwnerUserID: "u_2", Labels: map[string]string{},
	})
	c.st.Insert(&childstore.Session{
		ChildID: "n_unowned", Status: protocol.StatusIdle, StartedAt: time.Now(),
		Kind: protocol.KindFundi, Labels: map[string]string{},
	})
	return c
}

func listIDs(t *testing.T, sp *userSpawner) []string {
	t.Helper()
	kids, err := sp.List(context.Background(), tools.ListOpts{})
	assert.NewAborting(t).NoError(err)
	ids := make([]string, 0, len(kids))
	for _, k := range kids {
		ids = append(ids, k.ChildID)
	}
	return ids
}

// A non-admin user lists exactly the agents its user owns, including a
// descendant that inherits the owner through its parent; an admin lists every
// agent; a user identity with an empty user id lists nothing.
func TestUserSpawnerListFiltersByOwner(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := ownerScopeFixture(t)
	ck.EqDeep([]string{"a_top", "b_mid", "c_leaf"}, listIDs(t, newUserSpawner(c, users.Identity{UserID: "u_1"})))
	ck.EqDeep([]string{"z_other"}, listIDs(t, newUserSpawner(c, users.Identity{UserID: "u_2"})))
	ck.Len(listIDs(t, newUserSpawner(c, users.Identity{UserID: "u_admin", IsAdmin: true})), 5)
	ck.Empty(listIDs(t, newUserSpawner(c, users.Identity{})))
}

// userSpawnerTargetVerbs runs every target-taking verb against one id and
// returns the errors in a fixed order.
func userSpawnerTargetVerbs(sp *userSpawner, id string) map[string]error {
	ctx := context.Background()
	_, viewErr := sp.View(ctx, tools.ViewSpec{ChildID: id})
	_, sendErr := sp.Send(ctx, tools.SendSpec{ChildID: id, Message: "probe"})
	_, routeErr := sp.SetRouting(ctx, id, "sort=price")
	return map[string]error{
		"View":       viewErr,
		"Send":       sendErr,
		"Kill":       sp.Kill(ctx, id),
		"SetBudget":  sp.SetBudget(ctx, id, maxCostChange(7)),
		"SetRouting": routeErr,
	}
}

// A non-admin user is refused a foreign, an unknown and an unowned target with
// the Connect owner guard's own error, so the three are indistinguishable
// apart from the id the caller named. The refusal comes before any effect: the
// foreign agent's budget is untouched.
func TestUserSpawnerOwnerGuardRefusesForeignUnknownUnowned(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := ownerScopeFixture(t)
	sp := newUserSpawner(c, users.Identity{UserID: "u_1"})
	for _, id := range []string{"z_other", "c_missing", "n_unowned"} {
		want := ownerGuard{c: c, userID: "u_1"}.Authorize(id)
		ck.Require().Error(want)
		for verb, err := range userSpawnerTargetVerbs(sp, id) {
			ck.Require().Error(err, "%s(%s) must refuse", verb, id)
			ck.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "%s(%s) code", verb, id)
			ck.Eq(want.Error(), err.Error(), "%s(%s) must answer the Connect owner guard's refusal", verb, id)
			ck.Eq(
				strings.ReplaceAll(want.Error(), id, "<id>"),
				strings.ReplaceAll(ownerGuard{c: c, userID: "u_1"}.Authorize("z_other").Error(), "z_other", "<id>"),
				"%s(%s) must read exactly like a foreign id", verb, id)
		}
	}
	snap, _ := c.st.Get("z_other")
	ck.Eq(0.0, snap.MaxCost, "a refused SetBudget must not change the foreign agent")
}

// A user identity with an empty user id owns nothing: it is refused even an
// agent of the daemon's only user, with the same refusal.
func TestUserSpawnerEmptyUserIDOwnsNothing(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := ownerScopeFixture(t)
	sp := newUserSpawner(c, users.Identity{})
	for _, id := range []string{"a_top", "n_unowned"} {
		want := ownerGuard{c: c, userID: ""}.Authorize(id)
		for verb, err := range userSpawnerTargetVerbs(sp, id) {
			ck.Require().Error(err, "%s(%s) must refuse", verb, id)
			ck.Eq(want.Error(), err.Error(), "%s(%s)", verb, id)
		}
	}
}

// An admin is not owner-scoped: it acts on a foreign and an unowned agent.
func TestUserSpawnerAdminActsOnEveryAgent(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := ownerScopeFixture(t)
	sp := newUserSpawner(c, users.Identity{UserID: "u_admin", IsAdmin: true})
	ctx := context.Background()
	for _, id := range []string{"z_other", "n_unowned"} {
		ck.NoError(sp.SetBudget(ctx, id, maxCostChange(9)), "admin SetBudget(%s)", id)
		snap, _ := c.st.Get(id)
		ck.Eq(9.0, snap.MaxCost, "admin SetBudget(%s) must apply", id)
		for verb, err := range userSpawnerTargetVerbs(sp, id) {
			if err != nil {
				ck.NotStrContains(err.Error(), "not owned by you", "admin %s(%s) must not be owner-guarded", verb, id)
			}
		}
	}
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
	sp := newUserSpawner(userSpawnerFixture(t), users.Identity{UserID: "u_1", Username: "op", IsAdmin: true})
	ctx := context.Background()

	if _, err := sp.View(ctx, tools.ViewSpec{ChildID: "c_missing"}); err == nil || !strings.Contains(err.Error(), "is not registered") {
		t.Errorf("View(c_missing) must reject an unregistered id; got %v", err)
	}
	if _, err := sp.Send(ctx, tools.SendSpec{ChildID: "c_missing", Message: "hi"}); err == nil || !strings.Contains(err.Error(), "is not registered") {
		t.Errorf("Send(c_missing) must reject an unregistered id; got %v", err)
	}
	if err := sp.Kill(ctx, "c_missing"); err == nil || !strings.Contains(err.Error(), "is not registered") {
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
	sp := &userSpawner{c: c, runner: runner}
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
