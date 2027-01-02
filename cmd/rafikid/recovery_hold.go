// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"log/slog"
	"sync"
	"time"
)

// heldResumeSettle bounds how long control calls stay held for the resumes a
// recoveryHold released. A resume that is slower keeps running; its child is
// listed as exited until it is done.
const heldResumeSettle = 10 * time.Second

// recoveryHold keeps recovered fundi children from being rebuilt before the
// executors that were connected before the restart are back.
//
// A fundi runtime reads its project instructions, its project skills and its
// executor-hosted MCP servers once, when it is built. Built with its executor
// away it still starts, but without them, and nothing adds them until the next
// rebuild. A held resume keeps its lifecycle claim, so a message sent to the
// child meanwhile is queued like one sent during any other relaunch.
//
// A nil hold holds nothing: no executor is expected back, and a fundi child
// starts unbound.
type recoveryHold struct {
	mu       sync.Mutex
	released chan struct{}
	done     []chan struct{}
}

func newRecoveryHold() *recoveryHold { return &recoveryHold{released: make(chan struct{})} }

// enter registers one resume. It returns the channel to wait on before the
// resume, and a function to call once the resume has ended.
func (h *recoveryHold) enter() (released <-chan struct{}, finished func()) {
	if h == nil {
		ch := make(chan struct{})
		close(ch)
		return ch, func() {}
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	done := make(chan struct{})
	h.done = append(h.done, done)
	return h.released, func() { close(done) }
}

// release starts every held resume and waits for them to end, for at most
// limit. Called once.
func (h *recoveryHold) release(ctx context.Context, limit time.Duration) {
	if h == nil {
		return
	}
	h.mu.Lock()
	close(h.released)
	held := h.done
	h.mu.Unlock()

	timer := time.NewTimer(limit)
	defer timer.Stop()
	for i, done := range held {
		select {
		case <-done:
		case <-timer.C:
			slog.Warn("agents are still resuming; answering control calls without waiting for them",
				"unfinished", len(held)-i, "waited", limit)
			return
		case <-ctx.Done():
			return
		}
	}
}
