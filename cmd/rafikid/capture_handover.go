// SPDX-License-Identifier: Apache-2.0

package main

import (
	"time"

	"go.graveland.dev/rafiki/pkg/capture"
	"go.graveland.dev/rafiki/pkg/conv"
	"go.graveland.dev/rafiki/pkg/server"
)

type captureHandoverSpec struct {
	Conversation, PreviousHead, Text string
}

type captureHandoverWitness struct {
	Conversation, Turn, RequestHead, Boundary, Handover string
	CreatedAt                                           time.Time
}

func qualifyCaptureHandover(s captureFlight, r server.CaptureReport) *captureHandoverWitness {
	a := r.Attachment
	if !s.pendingHandover() || r.ThreadID != "" || r.ReleaseOnly || r.Err != "" || r.TurnErr != "" || r.WitnessErr != nil ||
		r.ResponseMessageID == "" || a == nil || a.TurnID != r.TurnID || r.ConversationID != s.handover.Conversation || a.ConversationID != r.ConversationID {
		return nil
	}
	boundary, user := a.HandoverNodes(s.handover.Text, s.handover.PreviousHead)
	if boundary == nil {
		return nil
	}
	return &captureHandoverWitness{Conversation: a.ConversationID, Turn: a.TurnID, CreatedAt: a.CreatedAt,
		RequestHead: a.HeadID, Boundary: boundary.ID, Handover: user.ID}
}

// captureWitness is readable only for the specified cut. Publication and gate
// effects run before a witness is exposed to the phase driver.
func (c *Controller) captureWitness(cut *captureCut) (captureHandoverWitness, bool) {
	f := &c.captureFlights
	f.mu.Lock()
	defer f.mu.Unlock()
	s := f.flight(cut.child)
	if s.cut != cut || s.witness == nil {
		return captureHandoverWitness{}, false
	}
	return *s.witness, true
}

func (f *captureFlights) recordWitness(child string, witness *captureHandoverWitness) {
	if witness == nil {
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	s := f.flight(child)
	if s.witness == nil {
		s.witness = witness
		f.save(child, s)
	}
}

// captureDisplayPair is solely a projection of nodes already committed in the
// same append, not evidence that this request carried the handover.
func captureDisplayPair(s captureFlight, r server.CaptureReport) (*conv.Node, *conv.Node) {
	if !s.pendingHandover() || r.ThreadID != "" || r.ConversationID != s.handover.Conversation {
		return nil, nil
	}
	for i, n := range r.Rows {
		if i+1 == len(r.Rows) || !conv.IsClearBoundary(n) {
			continue
		}
		attachment := capture.RequestAttachment{Path: r.Rows[i : i+2]}
		if root, user := attachment.HandoverNodes(s.handover.Text, s.handover.PreviousHead); root != nil {
			return root, user
		}
	}
	return nil, nil
}
