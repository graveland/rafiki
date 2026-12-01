// SPDX-License-Identifier: Apache-2.0

package main

import (
	"errors"
	"fmt"
	"testing"

	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/protocol"

	"github.com/multigres/testkit/assert"
)

// TestAgentNoterBindsTheSenderNotTheTarget is the authority pin for
// agent_note's sender: the noter is constructed with its own child id and that
// id, never the tool's target argument, is the sender Controller.Note records.
// A mutant that passed the target as the sender would land the row keyed by the
// recipient, which is what this asserts against.
func TestAgentNoterBindsTheSenderNotTheTarget(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newNoteFixture(t)
	f.insertChild(t, "c_self", "worker", protocol.StatusIdle)
	f.insertChild(t, "c_peer", "", protocol.StatusIdle)

	noter := newAgentNoter(f.ctrl, "c_self")
	ck.NoError(noter.Note(t.Context(), "c_peer", "holding migration 027"), "agent_note through the binding")

	rows := f.acc.accepted()
	ck.Require().Len(rows, 1, "accepted rows")
	ck.Eq("c_peer", rows[0].ChildID, "the recipient is the tool's target argument")
	ck.Eq(noteEventSource, rows[0].Source, "source")
	ck.Eq("c_self", rows[0].Key, "the row is keyed by the BOUND sender, not by the target")
	ck.Eq("from worker (c_self): holding migration 027", rows[0].Text, "fragment names the bound sender")
}

// TestAgentNoterSurfacesTheDaemonsRefusal: the noter adds nothing to and
// swallows nothing from Controller.Note, so a child calling agent_note on an
// exited agent gets the same tuned refusal the wire verb gives.
func TestAgentNoterSurfacesTheDaemonsRefusal(t *testing.T) {
	f := newNoteFixture(t)
	f.insertChild(t, "c_self", "worker", protocol.StatusIdle)
	f.insertChild(t, "c_gone", "", protocol.StatusExited)

	err := newAgentNoter(f.ctrl, "c_self").Note(t.Context(), "c_gone", "hi")
	requireControllerError(t, err, protocol.ErrChildExited, "does not resume it")
}

// TestAgentNoterRefusesAForeignOwner proves the read boundary reaches the
// MODEL: a child of owner A calling agent_note on a child of owner B gets the
// not-readable refusal, not a delivered note. The tool path never passes through
// the Connect handler, so this is the guard that the Controller checks it too.
// Fails if Controller.Note drops its canReadChild branch: the row is stored in
// another owner's inbox and the model is told the note was sent.
func TestAgentNoterRefusesAForeignOwner(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newNoteFixture(t)
	f.insertChildIn(t, "c_mine", "worker", protocol.StatusIdle, "u_owner_a", "")
	f.insertChildIn(t, "c_theirs", "", protocol.StatusIdle, "u_owner_b", "")

	err := newAgentNoter(f.ctrl, "c_mine").Note(t.Context(), "c_theirs", "hello")
	ck.Require().Error(err, "a note across owners must be refused")
	ck.StrContains(err.Error(), fmt.Sprintf(notReadableText, "c_theirs"), "the refusal the model sees")
	var ce *connectapi.ControllerError
	ck.Require().True(errors.As(err, &ce), "error %v is not a *connectapi.ControllerError", err)
	ck.Eq(protocol.ErrPermissionDenied, ce.Code, "error code")
	ck.Empty(f.acc.accepted(), "a note to another owner's agent was stored")
}
