// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/anthropics/anthropic-sdk-go"
	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/fundi/tools"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/server"
	"go.graveland.dev/rafiki/pkg/users"
)

var protection = map[string]string{protocol.LabelCloseProtection: protocol.CloseProtectionOn}

func insertProtectable(t *testing.T, c *Controller, id string, status protocol.Status) {
	t.Helper()
	now := time.Now()
	c.st.Insert(&childstore.Session{
		ChildID: id, Kind: protocol.KindFundi, Status: status, Cwd: t.TempDir(), StartedAt: now, ExitedAt: now,
	})
}

func TestSetLabelsWritesCloseProtectionAndNoOtherReservedKey(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestController(t)
	const id = "c_protect_labels"
	insertProtectable(t, c, id, protocol.StatusIdle)

	labels, err := c.SetLabels(id, protection, nil)
	ck.NoError(err, "protect")
	ck.True(protocol.CloseProtected(labels), "protected")
	labels, err = c.SetLabels(id, nil, []string{protocol.LabelCloseProtection})
	ck.NoError(err, "clear")
	_, present := labels[protocol.LabelCloseProtection]
	ck.False(present, "clearing removes the key")

	_, err = c.SetLabels(id, map[string]string{protocol.LabelCloseProtection: "0"}, nil)
	ck.Eq(protocol.ErrInvalidArgs, controllerError(t, err).Code, "only one value means protected")
	for _, key := range []string{childstore.LabelParent, childstore.LabelRoot, "rafiki/preset", "rafiki/close-protection2", "owner"} {
		_, err = c.SetLabels(id, map[string]string{key: "1"}, nil)
		ck.Eq(protocol.ErrInvalidArgs, controllerError(t, err).Code, "set %s", key)
		_, err = c.SetLabels(id, nil, []string{key})
		ck.Eq(protocol.ErrInvalidArgs, controllerError(t, err).Code, "remove %s", key)
	}
}

// A spawn or a preset that could set the label would let an agent protect
// itself or its children.
func TestSpawnLabelsCannotProtectFromClose(t *testing.T) {
	ck := assert.NewCollecting(t)
	ck.Error(validateUserLabelKeys(protection), "the validator a spawn and a preset go through")
	req := agentSpawnRequest(protocol.KindFundi, "/w", "c_parent", tools.SpawnSpec{})
	ck.True(req.SpawnedByAgent, "agent_spawn marks its request")
}

func TestCloseProtectionNotStoredIsAnError(t *testing.T) {
	ck := assert.NewAborting(t)
	c := newTestController(t)
	c.children = &failingChildStore{}
	const id = "c_protect_unstored"
	insertProtectable(t, c, id, protocol.StatusIdle)
	_, err := c.SetLabels(id, protection, nil)
	ck.Eq(protocol.ErrInternal, controllerError(t, err).Code)
	_, err = c.SetLabels(id, map[string]string{"team": "x"}, nil)
	ck.NoError(err, "an ordinary label stays best effort")
}

func TestCloseRefusesAProtectedChildWhateverItsStatus(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestController(t)
	for _, status := range []protocol.Status{protocol.StatusExited, protocol.StatusIdle} {
		id := "c_protect_close_" + string(status)
		insertProtectable(t, c, id, status)
		_, err := c.SetLabels(id, protection, nil)
		ck.Require().NoError(err, "protect")
		ce := controllerError(t, c.Close(id))
		ck.Eq(protocol.ErrCloseProtected, ce.Code, "%s", status)
		ck.StrContains(ce.Message, protocol.LabelCloseProtection, "the refusal names what to clear")
		ck.True(connectLifecycle{c: c}.CloseProtected(id), "the cascade's own check agrees")
	}
	const id = "c_protect_close_exited"
	_, err := c.SetLabels(id, nil, []string{protocol.LabelCloseProtection})
	ck.NoError(err, "clear")
	ck.NoError(c.Close(id), "a cleared child closes")
}

func TestCloseAllExitedKeepsProtectedChildren(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestController(t)
	const kept, gone, young, live, foreign = "c_sweep_kept", "c_sweep_gone", "c_sweep_young", "c_sweep_live", "c_sweep_foreign"
	for _, id := range []string{kept, gone, young, foreign} {
		insertProtectable(t, c, id, protocol.StatusExited)
	}
	insertProtectable(t, c, live, protocol.StatusIdle)
	old := time.Now().Add(-time.Hour)
	for _, id := range []string{kept, gone, foreign} {
		ck.Require().NoError(c.st.Update(id, func(s *childstore.Session) { s.ExitedAt = old }), "age")
	}
	for _, id := range []string{kept, young, live, foreign} {
		_, err := c.SetLabels(id, protection, nil)
		ck.Require().NoError(err, "protect")
	}
	closed, keptIDs, err := c.CloseAllExited(time.Minute, func(id string) bool { return id != foreign })
	ck.NoError(err, "sweep")
	ck.EqDeep([]string{gone}, closed, "closed")
	ck.EqDeep([]string{kept}, keptIDs, "only what would have closed is reported as kept")
	_, ok := c.st.Get(kept)
	ck.True(ok, "the protected child is still there")
}

// A model switch is a fork that replaces its source, so the protection has to
// come along; an agent that forks itself must not hand it out.
func TestForkCarriesCloseProtectionOnlyForAnOperator(t *testing.T) {
	ck := assert.NewCollecting(t)
	f := newForkFixture(t)
	owner := users.Identity{UserID: f.owner}
	const model = "openrouter/~deepseek/deepseek-flash-latest"
	src := spawnAliasChild(t, f.ctrl, owner, protocol.SpawnRequest{Name: uniqueForkName("psrc"), Model: model})
	srcConv, _, err := f.store.ForkSource(context.Background(), src.ChildID)
	ck.Require().NoError(err, "source row")
	appendNode(t, f.pool, srcConv.ConversationID, anthropic.NewUserMessage(anthropic.NewTextBlock("prompt")), nil)
	appendNode(t, f.pool, srcConv.ConversationID, anthropic.NewAssistantMessage(anthropic.NewTextBlock("reply")), nil)
	_, err = f.ctrl.SetLabels(src.ChildID, protection, nil)
	ck.Require().NoError(err, "protect the source")

	spawn := func(name string, change func(*protocol.SpawnRequest)) string {
		req := protocol.SpawnRequest{
			Name: uniqueForkName(name), Model: model, ForkFrom: &protocol.ForkFrom{ChildID: src.ChildID},
		}
		change(&req)
		return spawnAliasChild(t, f.ctrl, owner, req).ChildID
	}
	protected := func(id string) bool { return protocol.CloseProtected(mustSnapshot(t, f.ctrl, id).Labels) }

	forked := spawn("pfork", func(*protocol.SpawnRequest) {})
	ck.True(protected(forked), "an operator's fork")
	ck.False(protected(spawn("pagent", func(r *protocol.SpawnRequest) { r.SpawnedByAgent = true })), "an agent's fork")
	ck.False(protected(spawn("pplain", func(r *protocol.SpawnRequest) { r.ForkFrom = nil })), "no fork")

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	_, err = f.ctrl.Kill(ctx, forked, 2*time.Second, 500*time.Millisecond)
	ck.Require().NoError(err, "a protected child can still be stopped")
	waitForExited(t, f.ctrl.st, forked, 5*time.Second)
	_, err = f.ctrl.Resume(ctx, forked, "")
	ck.Require().NoError(err, "and resumed")
	ck.True(protected(forked), "and stays protected")
}

// The mounted route decides who may write the label and who may list tools.
func TestCloseProtectionAndToolListAreOperatorOnly(t *testing.T) {
	c := assert.NewCollecting(t)
	client := proxyFaceConnectRoute(t)
	for _, cred := range childCredentials() {
		set := connect.NewRequest(&rafikiv1.SetLabelsRequest{ChildId: "c_child", Set: protection})
		cred.set(set.Header())
		_, err := client.SetLabels(context.Background(), set)
		c.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "SetLabels with %s", cred.name)
		list := connect.NewRequest(&rafikiv1.ListBuiltinToolsRequest{})
		cred.set(list.Header())
		_, err = client.ListBuiltinTools(context.Background(), list)
		c.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "ListBuiltinTools with %s", cred.name)
	}
	list := connect.NewRequest(&rafikiv1.ListBuiltinToolsRequest{})
	list.Header().Set("Authorization", "Bearer "+proxyUserToken)
	_, err := client.ListBuiltinTools(context.Background(), list)
	c.Eq(connect.CodeUnavailable, connect.CodeOf(err), "a user reaches the handler, which nothing is wired to here")
	c.False((&server.Identity{Via: server.ProvenanceChildToken}).IsUserCredential(), "what connectLifecycle.Spawn marks as an agent")
}

func TestBuiltinToolsNamesEveryBlueprint(t *testing.T) {
	c := assert.NewCollecting(t)
	blueprints := tools.DefaultBlueprint.All()
	list := builtinTools(blueprints)
	c.Eq(len(blueprints), len(list), "every blueprint")
	names := map[string]bool{}
	for _, tool := range list {
		names[tool.GetName()] = true
		canonical, ok := tools.DefaultBlueprint.CanonicalName(tool.GetName())
		c.True(ok && canonical == tool.GetName(), "%s is the spelling an allowlist holds", tool.GetName())
		c.NotEq("", tool.GetSummary(), "%s has a summary", tool.GetName())
		c.NotStrContains(tool.GetSummary(), "\n", "%s", tool.GetName())
		c.True(len([]rune(tool.GetSummary())) <= maxToolSummary, "%s is too long", tool.GetName())
	}
	for _, want := range []string{"read", "bash", "agent_spawn", "memory_get", "question_create"} {
		c.True(names[want], "%s is missing", want)
	}
	c.Eq("One. ", toolSummary("One. Two.\n\nThree.")+" ", "the first sentence")
}
