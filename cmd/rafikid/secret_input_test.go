// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"encoding/base64"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/recall"
	"go.graveland.dev/rafiki/pkg/secrets"
	"go.graveland.dev/rafiki/pkg/users"

	"github.com/multigres/testkit/assert"
)

// secretInputRefusal is the exact sentence a refused write answers with, so a
// wording change has to be deliberate: the model reads it and is told what to
// do next.
const secretInputRefusal = "this input contains the value of secret github.token; " +
	"refer to its environment variable instead of the value"

// scrubOwnerController is a Controller whose owner "u1" has one sealed value.
func scrubOwnerController(t *testing.T) *Controller {
	t.Helper()
	c := newScrubTestController()
	src := &fakeScrubSource{onlyOwner: "u1"}
	src.set(scrubValue())
	c.secrets.scrubSources = []secrets.ScrubSource{src}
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
