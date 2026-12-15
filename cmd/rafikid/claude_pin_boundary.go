// SPDX-License-Identifier: Apache-2.0

package main

import (
	"crypto/sha256"

	"go.graveland.dev/rafiki/pkg/child"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/server"
)

type claudePinSignal uint8

const (
	pinBoundaryNone claudePinSignal = iota
	pinBoundaryCaptureFirst
	pinBoundaryStdoutFirst
	pinBoundaryPaired
)

// A launch has one current boundary slot. A compacting start opens a fresh
// slot, except that it may join a capture-first slot with no intervening main
// request or stdout start. The first of end/summary queues pins; the other
// only pairs with it. A subsequent main request closes the stdout-first
// correlation window and disambiguates an ensuing stdout start.
// The last summary digest survives the slot so replayed history isn't a new
// compaction. Access and queue insertion serialize with compactHold.
type claudePinBoundary struct {
	lastSummary       [sha256.Size]byte
	signal            claudePinSignal
	started           bool
	intervening       bool
	sawRequestOrStart bool // launch-wide, not reset between boundaries
}

func (c *Controller) observeClaudePinStatus(id string, next, prev protocol.Status) {
	if next == prev {
		return
	}
	s, ok := c.st.Get(id)
	if !ok || s.Kind != protocol.KindClaude || s.Native {
		return
	}
	c.compactMu.Lock()
	defer c.compactMu.Unlock()
	state := c.claudePinBoundaries[id]
	if next == protocol.StatusCompacting {
		state.sawRequestOrStart = true
	}
	if c.compactHold[id] != "" {
		state.signal, state.started, state.intervening = pinBoundaryNone, false, false
	} else if next == protocol.StatusCompacting {
		if state.signal != pinBoundaryCaptureFirst || state.started || state.intervening {
			state.signal = pinBoundaryNone
		}
		state.started, state.intervening = true, false
	} else {
		if state.signal == pinBoundaryCaptureFirst {
			state.signal = pinBoundaryPaired
		} else {
			state.signal = pinBoundaryStdoutFirst
			c.queueClaudePins(id)
		}
		state.started, state.intervening = false, false
	}
	c.saveClaudePinBoundary(id, state)
}

func (c *Controller) CaptureMainRequest(r server.CapturedMainRequest) {
	id := r.Session
	s, ok := c.st.Get(id)
	if !ok || s.Kind != protocol.KindClaude || s.Native {
		return
	}
	unlock, _, current := c.captureFlights.lockReport(server.CaptureReport{
		Session: id, ClaudeSession: r.ClaudeSession, Generation: r.Generation,
	})
	if !current {
		return
	}
	defer unlock()
	c.compactMu.Lock()
	defer c.compactMu.Unlock()
	ch, live := c.cm.Get(id)
	if !live || ch == nil {
		return
	}
	c.reconcileClaudePinRequest(r, ch.ClaudeCodeVersion())
}

// Requires compactMu, also held during child-slot retirement.
func (c *Controller) reconcileClaudePinRequest(r server.CapturedMainRequest, version string) {
	id := r.Session
	state := c.claudePinBoundaries[id]
	firstBeforeStart := !state.sawRequestOrStart
	state.sawRequestOrStart = true
	newSummary := r.Summary != ([sha256.Size]byte{}) && r.Summary != state.lastSummary
	if newSummary {
		state.lastSummary = r.Summary
	}
	switch {
	case c.compactHold[id] != "":
		// The daemon compaction's own handover delivers the pins. Remember
		// the summary so the first replay after release does not requeue.
		state.signal, state.started, state.intervening = pinBoundaryNone, false, false
	case newSummary && state.signal == pinBoundaryStdoutFirst:
		state.signal = pinBoundaryPaired
	case newSummary && firstBeforeStart:
		// A resumed launch can open with a summary from its history. The
		// launch already carries the pins; only keep the digest for dedup.
	case newSummary:
		child.WarnClaudeFrameShape(id, version, "summary_without_stdout_compaction_end")
		state.signal, state.intervening = pinBoundaryCaptureFirst, false
		c.queueClaudePins(id)
	case state.signal == pinBoundaryStdoutFirst:
		child.WarnClaudeFrameShape(id, version, "stdout_compaction_end_without_summary")
		state.signal = pinBoundaryNone
	case state.signal == pinBoundaryCaptureFirst:
		state.intervening = true
	}
	c.saveClaudePinBoundary(id, state)
}

// Requires compactMu. Avoid retaining empty entries.
func (c *Controller) saveClaudePinBoundary(id string, state claudePinBoundary) {
	if state == (claudePinBoundary{}) {
		delete(c.claudePinBoundaries, id)
		return
	}
	if c.claudePinBoundaries == nil {
		c.claudePinBoundaries = make(map[string]claudePinBoundary)
	}
	c.claudePinBoundaries[id] = state
}
