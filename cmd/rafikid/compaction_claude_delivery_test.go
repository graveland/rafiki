// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"github.com/google/uuid"
	"go.graveland.dev/rafiki/pkg/capture"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/server"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/compactops"
	"go.graveland.dev/rafiki/pkg/inbox"
)

func TestCompactionClaudeHandoverDurableWitness(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newCaptureCutFixture(t, newCaptureHarness(t), nil, true)
	f.c.pool = f.pool
	ck.True(f.c.bindCaptureReplacement(f.cut, captureNew))
	spec := captureHandoverSpec{Conversation: f.convID, PreviousHead: f.oldHead, Text: f.text}
	_, found, err := f.c.readClaudeHandoverWitness(t.Context(), spec, "")
	ck.NoError(err)
	ck.False(found)

	ck.Eq(http.StatusOK, captureServe(f.Handler, captureHTTPRequest(t.Context(), f.child, "", f.text, true, captureNew)))
	live, ok := f.c.captureWitness(f.cut)
	ck.True(ok)
	stored, found, err := f.c.readClaudeHandoverWitness(t.Context(), spec, "")
	ck.NoError(err)
	ck.True(found)
	ck.True(sameClaudeHandoverWitness(live, stored))

	// A different observation of the same request path is the same witness;
	// a different request head is not. Recovery must not key on a report's
	// ephemeral association with one turn.
	stored.Turn = "different turn"
	ck.True(sameClaudeHandoverWitness(live, stored))
	stored.RequestHead = stored.Boundary
	ck.False(sameClaudeHandoverWitness(live, stored))
	wrong := spec
	wrong.Text = strings.ReplaceAll(wrong.Text, "take over", "other body")
	_, found, err = f.c.readClaudeHandoverWitness(t.Context(), wrong, "")
	ck.NoError(err)
	ck.False(found)
	_, found, err = f.c.readClaudeHandoverWitness(t.Context(), spec, f.oldHead)
	ck.NoError(err)
	ck.False(found)
}

func TestCompactionClaudeHandoverOrdinaryInboxCannotDeliver(t *testing.T) {
	ck := assert.NewAborting(t)
	const childID, opID = "c_test", "cop_handover"
	ctrl := &Controller{st: childstore.New()}
	ctrl.holdCompaction(childID, opID)
	ctrl.compactRuns[childID].handoverRow = opID
	ck.True(ctrl.compactionExemptRow(childID, opID))
	ck.False(ctrl.compactionExemptRow(childID, "operator-row"))
	ck.False(ctrl.compactionExemptRow("c_another", opID))
	b := inbox.Batch{ChildID: childID, Mode: inbox.ModePrompt, Source: claudeHandoverSource, IDs: []string{opID}, Frags: []string{compactionEnvelope(compactops.Op{ID: opID, HandoverSource: "text"}, "/exit")}}
	_, err := ctrl.deliverInbox(t.Context(), b)
	ck.Eq(errInboxCompactionHeld, err)
	ctrl.markCompactionStop(childID, true)
	ck.False(ctrl.compactionExemptRow(childID, opID))
	ctrl.releaseCompaction(childID)
	_, err = ctrl.deliverInbox(t.Context(), b)
	ck.Eq(errInboxCompactionHeld, err)
}

func TestCompactionClaudeDrainTimeoutKeepsOldConversationUsable(t *testing.T) {
	ck := assert.NewAborting(t)
	h := newCaptureHarness(t)
	c := h.c
	pool := openTestPool(t)
	c.pool = pool
	c.captureStore = capture.NewCaptureStore(pool)
	c.convs = c.captureStore.ConvStore()
	childID := "c_" + uuid.NewString()
	sess := &childstore.Session{ChildID: childID, Kind: protocol.KindClaude, Status: protocol.StatusIdle, SessionID: captureOld}
	c.st.Insert(sess)
	h.gate[childID] = recordingGate{h: h}
	mux, _ := captureMounted(t, c, c.captureStore, nil, nil)
	ck.Eq(http.StatusOK, captureServe(mux, captureHTTPRequest(t.Context(), childID, "", "old", true, captureOld)))
	snap, _ := c.st.Get(childID)
	cid, err := c.lookupChildConversation(t.Context(), snap)
	ck.NoError(err)
	before, err := c.convs.Open(cid).State(t.Context())
	ck.NoError(err)
	permit, ok := c.ReserveCapture(t.Context(), server.CaptureIntake{Session: childID, ClaudeSession: captureOld, Authenticated: true, HasStore: true})
	ck.True(ok)
	defer permit.Done()
	run := &claudeCompactionRun{}
	op := compactops.Op{ID: "cop_" + uuid.NewString(), ChildID: childID, HandoverSource: "text", Handover: "handover"}
	err = c.drainClaudeCompaction(t.Context(), op, snap, run, time.Millisecond)
	ck.True(errors.Is(err, context.DeadlineExceeded))
	ck.True(run.cut == nil)
	old, err := c.convs.Open(cid).State(t.Context())
	ck.NoError(err)
	ck.Eq(before.HeadID, old.HeadID)
	ck.False(old.ClearPending)
	permit.Done()
	ck.Eq(http.StatusOK, captureServe(mux, captureHTTPRequest(t.Context(), childID, "", "old conversation continues", true, captureOld)))
	after, err := c.convs.Open(cid).State(t.Context())
	ck.NoError(err)
	ck.True(after.HeadID != old.HeadID)
	ck.False(after.ClearPending)
}

func TestCompactionClaudeHandoverRowIsIdempotentAndPhaseFenced(t *testing.T) {
	ck := assert.NewAborting(t)
	f, id, op := compactionFixture(t)
	c := f.ctrl
	t.Cleanup(func() {
		_, _ = f.pool.Exec(context.Background(), `DELETE FROM conversations.agent_inbox WHERE id=$1 AND child_id=$2`, op.ID, id)
	})
	envelope := compactionEnvelope(op, op.Handover)
	count := func() int {
		var n int
		ck.NoError(f.pool.QueryRow(t.Context(), `SELECT count(*) FROM conversations.agent_inbox WHERE child_id=$1 AND source=$2`, id, claudeHandoverSource).Scan(&n))
		return n
	}
	ck.NoError(c.ensureClaudeHandoverRow(t.Context(), op, envelope))
	ck.Eq(0, count())
	_, err := c.compactions.Advance(t.Context(), op.ID, c.daemonID, op.Phase, compactops.PhaseDelivering, compactops.Fields{})
	ck.NoError(err)
	ck.NoError(c.ensureClaudeHandoverRow(t.Context(), op, envelope))
	ck.NoError(c.ensureClaudeHandoverRow(t.Context(), op, "different content on retry"))
	ck.Eq(1, count())
	var rowID, body, state string
	ck.NoError(f.pool.QueryRow(t.Context(), `SELECT id,body,state FROM conversations.agent_inbox WHERE child_id=$1 AND source=$2`, id, claudeHandoverSource).Scan(&rowID, &body, &state))
	ck.Eq(op.ID, rowID)
	ck.Eq(envelope, body)
	ck.Eq("pending", state)
}

func TestCompactionClaudeFreshResumeFencesUnprovenSession(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newCaptureCutFixture(t, newCaptureHarness(t), nil, true)
	c := f.c
	ck.True(c.bindCaptureReplacement(f.cut, captureNew))
	spec := captureHandoverSpec{Conversation: f.convID, PreviousHead: f.oldHead, Text: f.text}
	rerun, err := c.rotatePendingCaptureCut(t.Context(), f.cut, captureNew, spec)
	ck.NoError(err)
	ck.False(c.bindCaptureReplacement(f.cut, uuid.NewString()), "outdated transition handle must not rebind")
	ck.False(c.bindCaptureReplacement(rerun, captureNew), "possibly-live session is not the fresh session")
	fresh := uuid.NewString()
	ck.True(c.bindCaptureReplacement(rerun, fresh))
	ck.Eq(http.StatusServiceUnavailable, captureServe(f.Handler, captureHTTPRequest(t.Context(), f.child, "", f.text, true, captureNew)))
	ck.Eq(http.StatusServiceUnavailable, captureServe(f.Handler, captureHTTPRequest(t.Context(), f.child, "", f.text, true, captureOld)))
	ck.Eq(http.StatusOK, captureServe(f.Handler, captureHTTPRequest(t.Context(), f.child, "", f.text, true, fresh)))
}
