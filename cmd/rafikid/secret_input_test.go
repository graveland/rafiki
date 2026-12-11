// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/clock"
	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/fundi/tools"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/recall"
	"go.graveland.dev/rafiki/pkg/recalldb"
	"go.graveland.dev/rafiki/pkg/secrets"
	"go.graveland.dev/rafiki/pkg/tasks"
	"go.graveland.dev/rafiki/pkg/tasksdb"
	"go.graveland.dev/rafiki/pkg/telemetry"
	"go.graveland.dev/rafiki/pkg/turntrace"
	"go.graveland.dev/rafiki/pkg/users"

	"github.com/multigres/testkit/assert"
)

// secretInputRefusal is the exact sentence a refused write answers with, so a
// wording change has to be deliberate: the model reads it and is told what to
// do next.
const secretInputRefusal = "this input contains the value of secret github.token; " +
	"refer to its environment variable instead of the value"

// installScrubSet gives owner one sealed value on c, the shape a daemon has
// after a user stores a definition and its value.
func installScrubSet(c *Controller, owner string) {
	src := &fakeScrubSource{onlyOwner: owner}
	src.set(scrubValue())
	c.secrets.scrubSources = []secrets.ScrubSource{src}
}

// scrubOwnerController is a Controller whose owner "u1" has one sealed value.
func scrubOwnerController(t *testing.T) *Controller {
	t.Helper()
	c := newScrubTestController()
	installScrubSet(c, "u1")
	return c
}

// TestSecretInputRefusesTheValueAndNamesTheLabel pins the refusal's two
// obligations: it names the definition and field so the model can switch to the
// environment variable, and it never repeats the value it found.
func TestSecretInputRefusesTheValueAndNamesTheLabel(t *testing.T) {
	ck := assert.NewAborting(t)
	c := scrubOwnerController(t)

	// The raw form and an encoded one: the encoded case is what proves the
	// check goes through the scrubber instead of comparing strings.
	encoded := base64.StdEncoding.EncodeToString([]byte(scrubSecret))
	for _, text := range []string{
		"token is " + scrubSecret,
		"token is " + encoded,
		"prefix\n" + scrubSecret + "\nsuffix",
	} {
		err := c.refuseSecretInput("u1", text)
		ck.Require().NotNil(err, "input %q must be refused", text)
		ck.Eq(secretInputRefusal, err.Error(), "refusal text")
		ck.NotStrContains(err.Error(), scrubSecret, "the refusal repeated the value")
		ck.NotStrContains(err.Error(), encoded, "the refusal repeated the encoded value")
		ck.Eq(connect.CodeInvalidArgument, connect.CodeOf(connectapi.ConnectErr(err)),
			"the refusal must classify as InvalidArgument")
	}

	// The same sentence naming the environment variable is exactly what the
	// model should have written, so it is accepted.
	ck.NoError(c.refuseSecretInput("u1", "token is in $GH_TOKEN"), "an env var reference is not a value")
	ck.NoError(c.refuseSecretInput("u1", ""), "empty input carries nothing")

	// No owner, or an owner with nothing to hide: never refused. The rule is
	// "there is a set to check", not "the text looks suspicious".
	ck.NoError(c.refuseSecretInput("", "token is "+scrubSecret), "an ownerless lineage has no set")
	ck.NoError(c.refuseSecretInput("u2", "token is "+scrubSecret), "another owner's value is not this owner's")
}

// TestSecretInputNamesTheFirstReplacement pins WHICH label is reported: the
// first value the scrubber replaced, not the first marker that happens to
// appear in the text. A model quoting an earlier refusal would otherwise be
// told to use a definition it did not leak.
func TestSecretInputNamesTheFirstReplacement(t *testing.T) {
	ck := assert.NewAborting(t)
	c := newScrubTestController()
	src := &fakeScrubSource{onlyOwner: "u1"}
	src.set(
		secrets.ScrubValue{Name: "github", Field: "token", Value: []byte(scrubSecret)},
		secrets.ScrubValue{Name: "staging-db", Field: "password", Value: []byte("pg-s3cr3t-value")},
	)
	c.secrets.scrubSources = []secrets.ScrubSource{src}

	err := c.refuseSecretInput("u1", "earlier: [secret:github.token] then pg-s3cr3t-value")
	ck.Require().NotNil(err, "the second value must be refused")
	ck.Eq("this input contains the value of secret staging-db.password; "+
		"refer to its environment variable instead of the value", err.Error(),
		"the label must come from the first REPLACEMENT, not the first marker in the text")

	err = c.refuseSecretInput("u1", scrubSecret+" and pg-s3cr3t-value")
	ck.Require().NotNil(err)
	ck.StrContains(err.Error(), "github.token", "the first value replaced names the definition")
}

// secretInputStore answers the three memory writes a refusal must never reach.
// Every other method panics through the embedded nil interface, which is the
// negative check for a path that is supposed to stop earlier.
type secretInputStore struct {
	recall.Store

	puts    []recall.Memory
	edits   int
	appends int
}

func (s *secretInputStore) PutMemory(_ context.Context, _ string, m recall.Memory, _ recall.PutOpts) (recall.Memory, error) {
	s.puts = append(s.puts, m)
	return m, nil
}

func (s *secretInputStore) EditMemory(_ context.Context, _, _, _, newString string, _ recall.Writer) (recall.Memory, error) {
	s.edits++
	return recall.Memory{Body: newString}, nil
}

func (s *secretInputStore) AppendMemory(_ context.Context, _, _, text string, _ recall.Writer) (recall.Memory, error) {
	s.appends++
	return recall.Memory{Body: text}, nil
}

// secretInputBinding binds a caller of the given kind to st, with owner u1's
// scrub set installed on the daemon it belongs to. inProcess is the fundi
// runtime's binding; false is the mounted MCP face's (a credential's actor),
// which reads its actor the same way through bindActor.
func secretInputBinding(t *testing.T, st recall.Store, actor recall.Actor, inProcess bool) *recallBinding {
	t.Helper()
	c := scrubOwnerController(t)
	c.recall = &recallRuntime{st: st}
	owner := users.Identity{UserID: actor.OwnerUserID}
	b := makeRecallBinding(c, owner, actor, inProcess)
	if b == nil {
		t.Fatal("makeRecallBinding declined: the fixture needs a wired runtime")
	}
	return b
}

// TestSecretInputMemoryWritesRefusedForAChild pins the three memory tools: a
// child's write carrying a value is refused before the store is touched, and
// the same write naming the environment variable lands.
func TestSecretInputMemoryWritesRefusedForAChild(t *testing.T) {
	ck := assert.NewAborting(t)
	st := &secretInputStore{}
	b := secretInputBinding(t, st, recall.Actor{Kind: recall.ActorChildAgent, OwnerUserID: "u1", ChildID: "c_kid"}, true)
	const path = "projects.rafiki.notes"

	_, err := b.MemoryPutOpts(t.Context(), path, "here is "+scrubSecret, nil, nil, recall.PutOpts{})
	ck.Require().NotNil(err, "memory_put must refuse the value")
	ck.Eq(secretInputRefusal, err.Error(), "memory_put refusal text")

	_, err = b.MemoryEdit(t.Context(), path, "old", "new is "+scrubSecret)
	ck.Require().NotNil(err, "memory_edit must refuse the value")

	_, err = b.MemoryAppend(t.Context(), path, "appended "+scrubSecret)
	ck.Require().NotNil(err, "memory_append must refuse the value")

	// Nothing reached the store: no row was written by any of the three.
	ck.Len(st.puts, 0, "a refused memory_put persisted a row")
	ck.Eq(0, st.edits, "a refused memory_edit persisted a row")
	ck.Eq(0, st.appends, "a refused memory_append persisted a row")

	// The accepted form is the env var name, and it does land.
	_, err = b.MemoryPutOpts(t.Context(), path, "here is $GH_TOKEN", nil, nil, recall.PutOpts{})
	ck.NoError(err, "an env var reference must be accepted")
	ck.Len(st.puts, 1, "the accepted write must reach the store")
	ck.Eq("here is $GH_TOKEN", st.puts[0].Body, "the accepted body")

	// The mounted MCP face binds the same child through a credential actor and
	// a non-in-process binding. The refusal must not depend on which face the
	// write arrived through.
	mcp := secretInputBinding(t, &secretInputStore{},
		recall.Actor{Kind: recall.ActorChildAgent, OwnerUserID: "u1", ChildID: "c_claude"}, false)
	_, err = mcp.MemoryPutOpts(t.Context(), path, "here is "+scrubSecret, nil, nil, recall.PutOpts{})
	ck.Require().NotNil(err, "the MCP face's child write must be refused too")
	ck.Eq(secretInputRefusal, err.Error(), "MCP face refusal text")
}

// TestSecretInputMemoryWriteFromAUserIsNotChecked pins the boundary: the check
// is for a CHILD's input. A user's own memory write is not refused, because the
// value is theirs and memory is where they may keep it.
func TestSecretInputMemoryWriteFromAUserIsNotChecked(t *testing.T) {
	ck := assert.NewAborting(t)
	st := &secretInputStore{}
	b := secretInputBinding(t, st, recall.Actor{Kind: recall.ActorTopLevelAgent, OwnerUserID: "u1"}, true)

	_, err := b.MemoryPutOpts(t.Context(), "projects.rafiki.notes", "here is "+scrubSecret, nil, nil, recall.PutOpts{})
	ck.NoError(err, "a user's own write must not be refused")
	ck.Len(st.puts, 1, "the user's write must reach the store")
}

// TestAgentMessageRefusesTheValue pins the agent-message path: the text is
// refused before the attributed frame is built, so a delivered message can
// never carry the value.
func TestAgentMessageRefusesTheValue(t *testing.T) {
	ck := assert.NewAborting(t)
	c := scrubOwnerController(t)
	c.st.Insert(&childstore.Session{
		ChildID: "c_sender", Status: protocol.StatusIdle, Kind: protocol.KindFundi,
		OwnerUserID: "u1", StartedAt: time.Now(),
	})

	_, err := c.agentMessageText("c_sender", "the token is "+scrubSecret)
	ck.Require().NotNil(err, "an agent message carrying the value must be refused")
	ck.Eq(secretInputRefusal, err.Error(), "agent message refusal text")

	text, err := c.agentMessageText("c_sender", "the token is in $GH_TOKEN")
	ck.NoError(err, "an env var reference must be accepted")
	ck.StrContains(text, "the token is in $GH_TOKEN", "the accepted message carries its text")

	// An ownerless sender has no set: the same value is not refused for it.
	c.st.Insert(&childstore.Session{
		ChildID: "c_ownerless", Status: protocol.StatusIdle, Kind: protocol.KindFundi, StartedAt: time.Now(),
	})
	_, err = c.agentMessageText("c_ownerless", "the token is "+scrubSecret)
	ck.NoError(err, "an ownerless sender is never refused for a set it does not have")
}

// TestSecretMarkerAtReadsTheChange pins the label reader on the two shapes that
// matter: a marker already in the input before the replacement, and a change
// that is not a marker at all.
func TestSecretMarkerAtReadsTheChange(t *testing.T) {
	ck := assert.NewAborting(t)

	label, ok := secretMarkerAt("a [secret:old.f] b VALUE", "a [secret:old.f] b [secret:new.g]")
	ck.True(ok, "a marker at the change is found")
	ck.Eq("new.g", label, "the marker at the change, not the first marker in the text")

	_, ok = secretMarkerAt("abc", "abc")
	ck.False(ok, "identical text has no change")

	_, ok = secretMarkerAt("abc", "ab[X]")
	ck.False(ok, "a change that is not a marker has no label")

	_, ok = secretMarkerAt("abc", "ab[secret:]")
	ck.False(ok, "an empty label is not a label")

	ck.True(strings.HasPrefix(secretInputRefusal, "this input contains the value of secret github.token"),
		"the refusal names the definition and field")
}

// secretHubController is scriptHubFixture with an owner and a scrub set: c_script
// is a parented child of c_coord, both owned by u1.
func secretHubController(t *testing.T) (*Controller, *capturedFlush, *clock.FakeClock) {
	t.Helper()
	c, cap, _, clk := scriptHubFixture(t)
	installScrubSet(c, "u1")
	c.st.Insert(&childstore.Session{
		ChildID: "c_coord", Name: "coord", Status: protocol.StatusIdle,
		OwnerUserID: "u1", StartedAt: time.Now(),
	})
	c.st.Insert(&childstore.Session{
		ChildID: "c_script", Name: "worker", Status: protocol.StatusStreaming,
		OwnerUserID: "u1", StartedAt: time.Now(),
		Labels: map[string]string{childstore.LabelParent: "c_coord", childstore.LabelRoot: "c_coord"},
	})
	return c, cap, clk
}

// TestSecretInputReportAndResultRefused pins agent_report and agent_result: the
// payload is refused before anything is pushed to the parent or stored on the
// child's row, and the same payload naming the environment variable is
// delivered.
func TestSecretInputReportAndResultRefused(t *testing.T) {
	ck := assert.NewAborting(t)
	c, cap, clk := secretHubController(t)
	// The in-process reporter (a fundi child's tool) calls scriptHub directly and
	// reads the bare message; the Connect face maps the same refusal onto
	// InvalidArgument for a script child.
	hub := scriptHub{c: c}
	payload := func(s string) string {
		enc, err := json.Marshal(s)
		ck.Require().NoError(err, "encode %q", s)
		return string(enc)
	}

	err := hub.Report(t.Context(), "c_script", "message", payload("the token is "+scrubSecret))
	ck.Require().NotNil(err, "agent_report must refuse the value")
	ck.Eq(secretInputRefusal, err.Error(), "report refusal text")
	clk.Advance(6 * time.Second)
	ck.Len(cap.batches(), 0, "a refused report must reach no buffer")

	connectErr := c.connectScriptHub().Report(t.Context(), "c_script", "message", payload("the token is "+scrubSecret))
	ck.Eq(connect.CodeInvalidArgument, connect.CodeOf(connectErr), "the Connect face classifies the refusal: %v", connectErr)
	ck.StrContains(connectErr.Error(), secretInputRefusal, "the Connect refusal keeps the message")

	ck.NoError(hub.Report(t.Context(), "c_script", "message", payload("the token is in $GH_TOKEN")),
		"an env var reference must be accepted")
	clk.Advance(6 * time.Second)
	ck.Len(cap.batches(), 1, "the accepted report must reach the parent's buffer")

	err = hub.SetResult(t.Context(), "c_script", payload("done: "+scrubSecret))
	ck.Require().NotNil(err, "agent_result must refuse the value")
	ck.Eq(secretInputRefusal, err.Error(), "result refusal text")
	snap, _ := c.st.Get("c_script")
	ck.Eq("", snap.Result, "a refused result must not be stored")

	// A non-string JSON payload is checked verbatim: the Connect verb takes any
	// JSON value, and a reader would see the value in it.
	err = hub.Report(t.Context(), "c_script", "message", `{"detail":"`+scrubSecret+`"}`)
	ck.Require().NotNil(err, "a non-string payload carrying the value must be refused")

	ck.NoError(hub.SetResult(t.Context(), "c_script", payload("done, see $GH_TOKEN")),
		"an env var reference must be accepted")
	snap, _ = c.st.Get("c_script")
	ck.StrContains(snap.Result, "$GH_TOKEN", "the accepted result is stored")
}

// TestSecretInputAgentSendToolRefused pins the fundi child's own agent_send
// tool: controllerSpawner.Send shares agentMessageText, so the value is refused
// there too. (The mounted MCP face uses this same spawner; the integration
// test drives it end to end.)
func TestSecretInputAgentSendToolRefused(t *testing.T) {
	ck := assert.NewAborting(t)
	c := scrubOwnerController(t)
	c.cm = newChildManager()
	c.st.Insert(&childstore.Session{
		ChildID: "c_mine", Status: protocol.StatusIdle, Kind: protocol.KindFundi,
		OwnerUserID: "u1", StartedAt: time.Now(),
	})
	c.st.Insert(&childstore.Session{
		ChildID: "c_kid", Status: protocol.StatusIdle, Kind: protocol.KindFundi,
		OwnerUserID: "u1", StartedAt: time.Now(),
		Labels: map[string]string{childstore.LabelParent: "c_mine", childstore.LabelRoot: "c_mine"},
	})
	// sendCaused arms a trace link before the write, so the accepted case needs
	// an observer; without one the nil deref would mask what is being asserted.
	tp, _ := newTraceObserver(t)
	c.trace = turntrace.New(tp, telemetry.Config{}.Policy(), nil, nil)
	sp := newControllerSpawner(c, "c_mine")

	_, err := sp.Send(t.Context(), tools.SendSpec{ChildID: "c_kid", Message: "the token is " + scrubSecret})
	ck.Require().NotNil(err, "the agent_send tool must refuse the value")
	ck.Eq(secretInputRefusal, err.Error(), "agent_send refusal text")
	ck.Eq(connect.CodeInvalidArgument, connect.CodeOf(connectapi.ConnectErr(err)),
		"the tool refusal classifies as InvalidArgument")

	// The accepted text gets past the check: this controller has no live target,
	// so the delivery itself fails, but never for the secret.
	_, err = sp.Send(t.Context(), tools.SendSpec{ChildID: "c_kid", Message: "the token is in $GH_TOKEN"})
	ck.False(err == nil || strings.Contains(err.Error(), "value of secret"),
		"an env var reference must not be refused; got %v", err)
}

// TestSecretInputTaskResolutionRefused pins task resolutions: a child's
// resolution body is refused inside the transaction, so neither the resolution
// memory nor the task's own status change survives. A user's resolution is not
// checked.
func TestSecretInputTaskResolutionRefused(t *testing.T) {
	f := newForkFixture(t)
	installScrubSet(f.ctrl, f.owner)
	raw := recalldb.New(f.pool)
	f.ctrl.tasks = tasksdb.NewPostgresStore(f.pool)
	f.ctrl.recall = &recallRuntime{st: recall.Observing(raw, f.ctrl.publishTreeChange), render: raw}
	ck := assert.NewAborting(t)
	ctx := t.Context()

	childID := fmt.Sprintf("c_kid%d", time.Now().UnixNano())
	l := tasks.ChildLedger(f.owner, childID)
	_, err := f.ctrl.tasks.Add(ctx, l, "", []tasks.NewTask{
		{Content: "refused", Name: "refused"}, {Content: "allowed", Name: "allowed"},
	})
	ck.NoError(err, "seed the child ledger")
	store := taskResolutionStore{db: tasksdb.NewPostgresStore(f.pool), c: f.ctrl, child: childID, notify: func(tasks.Notice) {}}

	childCtx := recall.WithActor(ctx, recall.Actor{Kind: recall.ActorChildAgent, OwnerUserID: f.owner, ChildID: childID})
	status := tasks.StatusCompleted
	body := "finished: " + scrubSecret
	_, err = store.UpdateTaskResolution(childCtx, l, []tasks.ResolutionChange{
		{Ref: "1", Status: &status, Resolution: &body},
	})
	ck.Require().NotNil(err, "a child's resolution carrying the value must be refused")
	ck.Eq(secretInputRefusal, err.Error(), "resolution refusal text")

	// Nothing persisted: no resolution memory row, and the task's status and
	// name are as they were (the refusal rolled the whole transaction back).
	human := recall.WithActor(ctx, recall.Actor{Kind: recall.ActorHuman, OwnerUserID: f.owner})
	_, err = raw.GetMemory(human, f.owner, l.Scope+".tasks.1.resolution")
	ck.ErrorIs(err, recall.ErrNotFound, "a refused resolution must write no memory row")
	rows, err := f.ctrl.tasks.List(ctx, tasks.ListFilter{Ledger: &l})
	ck.NoError(err)
	ck.Require().Len(rows, 2, "both seeded tasks are listed")
	ck.Eq(tasks.StatusPending, rows[0].Status, "a refused resolution must not complete the task")

	// A user's own resolution is not checked. The user path is the OTHER
	// store shape (connectTaskLedger builds tasksFor("")), so this is the
	// production split, not a convenience.
	userLedger := tasks.Ledger{OwnerUserID: f.owner, Scope: fmt.Sprintf("projects.si%d", time.Now().UnixNano())}
	_, err = f.ctrl.tasks.Add(ctx, userLedger, "", []tasks.NewTask{{Content: "mine", Name: "mine"}})
	ck.NoError(err, "seed the user ledger")
	userStore := taskResolutionStore{db: tasksdb.NewPostgresStore(f.pool), c: f.ctrl, notify: func(tasks.Notice) {}}
	ok := "finished, see $GH_TOKEN"
	_, err = userStore.UpdateTaskResolution(human, userLedger, []tasks.ResolutionChange{
		{Ref: "1", Status: &status, Resolution: &ok},
	})
	ck.NoError(err, "a user's resolution must not be refused")
	m, err := raw.GetMemory(human, f.owner, userLedger.Scope+".tasks.1.resolution")
	ck.NoError(err, "the user's resolution must be stored")
	ck.Eq(ok, m.Body, "the stored resolution body")
}

// TestSecretInputTaskResolutionUsesTheCallingChildsOwner pins WHOSE set the
// resolution check consults: the bound ACTOR's owner, never the ledger's. The
// two must match before a write runs, so the rule is pinned where it is decided,
// with two owners whose sets differ by definition name.
func TestSecretInputTaskResolutionUsesTheCallingChildsOwner(t *testing.T) {
	ck := assert.NewAborting(t)
	c := newScrubTestController()
	installScrubSet(c, "u1")
	other := &fakeScrubSource{onlyOwner: "u2"}
	other.set(secrets.ScrubValue{Name: "staging-db", Field: "password", Value: []byte("pg-s3cr3t-value")})
	c.secrets.scrubSources = append(c.secrets.scrubSources, other)
	store := taskResolutionStore{c: c}

	u1Child := recall.Actor{Kind: recall.ActorChildAgent, OwnerUserID: "u1", ChildID: "c_one"}
	err := store.refuseChildResolution(u1Child, "finished: "+scrubSecret)
	ck.Require().NotNil(err, "the calling child's owner set is consulted")
	ck.Eq(secretInputRefusal, err.Error(), "refusal text")

	// A child of the OTHER owner is refused by ITS owner's set and no other:
	// u2's child is not stopped by u1's value, and is stopped by u2's.
	u2Child := recall.Actor{Kind: recall.ActorChildAgent, OwnerUserID: "u2", ChildID: "c_two"}
	ck.NoError(store.refuseChildResolution(u2Child, "finished: "+scrubSecret),
		"another owner's value must not be refused for this child")
	err = store.refuseChildResolution(u2Child, "finished: pg-s3cr3t-value")
	ck.Require().NotNil(err, "this child's own owner's value is refused")
	ck.StrContains(err.Error(), "staging-db.password", "the refusal names the owner's own definition")

	// A user caller is never checked, whatever its owner.
	ck.NoError(store.refuseChildResolution(recall.Actor{Kind: recall.ActorHuman, OwnerUserID: "u1"}, "finished: "+scrubSecret),
		"a user's own resolution is not checked")
}
