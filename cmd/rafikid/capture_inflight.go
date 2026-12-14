// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"sync"
	"time"
)

// Zero is reserved for reports that never called CaptureBegan, including
// capture refusals. Even the first launch must stamp a nonzero generation.
const firstCaptureGeneration uint64 = 1

type captureFlight struct {
	generation uint64
	count      int
	drained    chan struct{}
}

type captureFlights struct {
	mu      sync.Mutex // only short in-memory operations; never held across I/O
	byChild map[string]captureFlight
	live    publishLocks // serializes live report effects with generation bumps; not taken by begins or drain waits
}

func (f *captureFlights) flight(childID string) captureFlight {
	s, ok := f.byChild[childID]
	if !ok {
		s.generation = firstCaptureGeneration
	}
	return s
}

// CaptureBegan implements server.CaptureBeginner. The session header names the
// parent process for both the main request and all of its threads; threadID
// routes published rows, not launch accounting.
func (c *Controller) CaptureBegan(session, _ string) uint64 {
	f := &c.captureFlights
	f.mu.Lock()
	defer f.mu.Unlock()
	s := f.flight(session)
	if s.count == 0 {
		s.drained = make(chan struct{})
	}
	s.count++
	if f.byChild == nil {
		f.byChild = make(map[string]captureFlight)
	}
	f.byChild[session] = s
	return s.generation
}

func (f *captureFlights) reported(session string, generation uint64) {
	if generation == 0 {
		return // an unstamped report never incremented the counter
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	s := f.byChild[session]
	if s.count == 0 {
		return
	}
	// A stale report still drains part of the same child's in-flight work.
	s.count--
	if s.count == 0 {
		close(s.drained)
		s.drained = nil
		if s.generation == firstCaptureGeneration {
			delete(f.byChild, session) // no fence to retain
			return
		}
	}
	f.byChild[session] = s
}

func (c *Controller) bumpCaptureGeneration(childID string) uint64 {
	f := &c.captureFlights
	defer f.live.lock(childID)()
	f.mu.Lock()
	defer f.mu.Unlock()
	s := f.flight(childID)
	s.generation++
	if f.byChild == nil {
		f.byChild = make(map[string]captureFlight)
	}
	f.byChild[childID] = s
	return s.generation
}

// lockCurrent admits live effects only while the report's generation is
// current (or unstamped). Its unlock must not span capture row publication.
func (f *captureFlights) lockCurrent(childID string, generation uint64) (unlock func(), current bool) {
	unlock = f.live.lock(childID)
	f.mu.Lock()
	stale := generation != 0 && generation < f.flight(childID).generation
	f.mu.Unlock()
	if stale {
		unlock()
		return nil, false
	}
	return unlock, true
}

func (c *Controller) waitCapturesDrained(ctx context.Context, childID string, timeout time.Duration) (remaining int) {
	f := &c.captureFlights
	f.mu.Lock()
	s := f.flight(childID)
	f.mu.Unlock()
	if s.count == 0 {
		return 0
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	select {
	case <-s.drained:
		return 0
	case <-ctx.Done():
		f.mu.Lock()
		defer f.mu.Unlock()
		return f.flight(childID).count
	}
}
