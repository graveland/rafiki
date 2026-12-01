// SPDX-License-Identifier: Apache-2.0

package main

import (
	"testing"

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
