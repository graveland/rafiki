// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"sync"
	"time"

	"go.graveland.dev/rafiki/pkg/inbox"
	"go.graveland.dev/rafiki/pkg/inject"
)

// The wake clock line is stamped at most once per wakeStampMinGap, and the
// "+Nm since last message" note appears only when the child has gone at least
// wakeGapThreshold without a message.
const (
	wakeStampMinGap  = 2 * time.Minute
	wakeGapThreshold = 10 * time.Minute
)

// wakeClockState is the in-memory per-child clock state. A restart starts
// empty on purpose: the first wake after a restart is stamped, and no gap is
// claimed from a message this process never delivered.
type wakeClockState struct {
	mu            sync.Mutex
	lastStampAt   map[string]time.Time
	lastMessageAt map[string]time.Time
}

// wakeClockPlan is what planWakeClock decided for one frame, carried to
// noteWakeFrameDelivered once the frame was actually written.
type wakeClockPlan struct {
	line    string
	at      time.Time
	stamped bool
	message bool
}

// isDaemonEventFrame reports whether every fragment in b is a daemon event, so
// the frame qualifies for a clock line. A frame carrying a direct user prompt
// gets none. Source batches are daemon events by construction; a source-less
// batch is one only when every fragment is already an injected envelope (a
// daemon nudge persisted with its wrapper, or a compaction hand-over).
func isDaemonEventFrame(b inbox.Batch) bool {
	if b.Mode == inbox.ModeAbort {
		return false
	}
	if b.Peer || b.Source != "" {
		return true
	}
	if len(b.Frags) == 0 {
		return false
	}
	for _, f := range b.Frags {
		if _, _, ok := inject.Classify(f); !ok {
			return false
		}
	}
	return true
}

// frameHasClockLine reports whether a source-less frame already starts with a
// clock line (a compaction hand-over does), so delivery never stamps it twice.
// A source batch wraps its fragments in an envelope, so a fragment that happens
// to begin with a clock line is event body text, not a stamp.
func frameHasClockLine(b inbox.Batch) bool {
	if b.Source != "" {
		return false
	}
	for _, f := range b.Frags {
		if _, _, ok := inject.SplitClock(f); ok {
			return true
		}
	}
	return false
}

// planWakeClock decides the clock line for batch b at now without recording
// anything; noteWakeFrameDelivered records it once the frame is written.
func (c *Controller) planWakeClock(ctx context.Context, b inbox.Batch, now time.Time) wakeClockPlan {
	p := wakeClockPlan{at: now, message: b.Mode != inbox.ModeAbort}
	if !isDaemonEventFrame(b) || frameHasClockLine(b) {
		return p
	}
	c.wakeClock.mu.Lock()
	lastStamp := c.wakeClock.lastStampAt[b.ChildID]
	lastMessage := c.wakeClock.lastMessageAt[b.ChildID]
	c.wakeClock.mu.Unlock()
	if !lastStamp.IsZero() && now.Sub(lastStamp) < wakeStampMinGap {
		return p
	}
	gapMinutes := 0
	if !lastMessage.IsZero() && now.Sub(lastMessage) >= wakeGapThreshold {
		gapMinutes = int(now.Sub(lastMessage) / time.Minute)
	}
	_, loc := c.childLocation(ctx, b.ChildID)
	p.line = inject.ClockLine(now, loc, gapMinutes)
	p.stamped = true
	return p
}

// noteWakeFrameDelivered advances the per-child state for one written frame.
func (c *Controller) noteWakeFrameDelivered(b inbox.Batch, p wakeClockPlan) {
	if !p.message {
		return
	}
	c.wakeClock.mu.Lock()
	defer c.wakeClock.mu.Unlock()
	if c.wakeClock.lastMessageAt == nil {
		c.wakeClock.lastMessageAt = make(map[string]time.Time)
	}
	c.wakeClock.lastMessageAt[b.ChildID] = p.at
	if p.stamped {
		if c.wakeClock.lastStampAt == nil {
			c.wakeClock.lastStampAt = make(map[string]time.Time)
		}
		c.wakeClock.lastStampAt[b.ChildID] = p.at
	}
}

// maxWakeClockLine is a clock line at least as long as any the daemon can
// render, so frame size estimates never size a daemon-event frame smaller
// than its delivered form.
func maxWakeClockLine() string {
	return inject.ClockLine(time.Unix(0, 0), time.UTC, 999999999)
}
