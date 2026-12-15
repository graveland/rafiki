// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"sync"
	"time"

	"go.graveland.dev/rafiki/pkg/server"
)

const firstCaptureGeneration uint64 = 1
const captureMetadataWait = 500 * time.Millisecond

// captureCut identifies one phase driver's transition. Its immutable fields
// are set before closing intake. Only the driver holding the lifecycle claim
// may start a cut or bind independently verified replacement metadata.
type captureCut struct {
	child, retired string
}

type captureFlight struct {
	generation  uint64
	count       int
	drained     chan struct{}
	closing     *captureCut
	cut         *captureCut
	replacement string
	metadata    chan struct{} // non-nil only while awaiting bind for this generation
	handover    captureHandoverSpec
	witness     *captureHandoverWitness
}

type captureFlights struct {
	mu      sync.Mutex // never held during I/O, publication, or waits
	byChild map[string]captureFlight
	live    publishLocks // serialize report effects with phase changes
}

func (f *captureFlights) flight(child string) captureFlight {
	s := f.byChild[child]
	if s.generation == 0 {
		s.generation = firstCaptureGeneration
	}
	return s
}

func (f *captureFlights) save(child string, s captureFlight) {
	if f.byChild == nil {
		f.byChild = make(map[string]captureFlight)
	}
	f.byChild[child] = s
}

// ReserveCapture implements server.CaptureAdmitter. Intake and reservation
// share a lock so successful drain really means there are no old writers.
func (c *Controller) ReserveCapture(ctx context.Context, in server.CaptureIntake) (server.CapturePermit, bool) {
	f := &c.captureFlights
	child := in.Session
	// A per-child credential cannot bypass a cut on its own child by omitting
	// or substituting the routing header. Ordinary capture is unchanged.
	f.mu.Lock()
	if in.CredentialChild != "" && in.CredentialChild != child && f.flight(in.CredentialChild).cut != nil {
		f.mu.Unlock()
		return server.CapturePermit{}, false
	}
	s := f.flight(child)
	if s.closing != nil && s.metadata == nil {
		f.mu.Unlock()
		return server.CapturePermit{}, false
	}
	if s.cut != nil {
		if !in.Authenticated || in.ClaudeSession == "" || in.ClaudeSession == s.cut.retired {
			f.mu.Unlock()
			return server.CapturePermit{}, false
		}
		if s.metadata != nil {
			ready, cut, gen := s.metadata, s.cut, s.generation
			f.mu.Unlock()
			timer := time.NewTimer(captureMetadataWait)
			defer timer.Stop()
			select {
			case <-ready:
			case <-timer.C:
				return server.CapturePermit{}, false
			case <-ctx.Done():
				return server.CapturePermit{}, false
			}
			f.mu.Lock()
			s = f.flight(child)
			if ctx.Err() != nil || s.cut != cut || s.generation != gen {
				f.mu.Unlock()
				return server.CapturePermit{}, false
			}
		}
		if s.closing != nil || s.replacement != in.ClaudeSession {
			f.mu.Unlock()
			return server.CapturePermit{}, false
		}
	}
	if !in.HasStore || child == "" {
		f.mu.Unlock()
		return server.CapturePermit{}, s.cut == nil
	}
	if s.count == 0 {
		s.drained = make(chan struct{})
	}
	s.count++
	f.save(child, s)
	f.mu.Unlock()
	return server.CapturePermit{
		Generation: s.generation, Replacement: s.cut != nil, Handover: s.handover.Text,
		Done: sync.OnceFunc(func() { f.complete(child) }),
	}, true
}

func (f *captureFlights) complete(child string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	s := f.flight(child)
	s.count--
	if s.count == 0 {
		close(s.drained)
		s.drained = nil
		if s.cut == nil && s.closing == nil && s.generation == firstCaptureGeneration {
			delete(f.byChild, child)
			return
		}
	}
	f.save(child, s)
}

// closeCaptureIntake waits outside both locks. On timeout/cancel it restores
// the same intake policy, not a new generation. A successful caller owns
// closed intake until it either reopens it or advances the generation.
func (c *Controller) closeCaptureIntake(ctx context.Context, child, retired string, timeout time.Duration) (*captureCut, error) {
	if child == "" || !server.ValidClaudeCaptureSession(retired) {
		return nil, errors.New("missing exact retiring capture session")
	}
	f := &c.captureFlights
	f.mu.Lock()
	before := f.flight(child)
	if before.closing != nil || (before.cut != nil && before.replacement != retired) {
		f.mu.Unlock()
		return nil, errors.New("capture intake already closed or session mismatch")
	}
	cut := &captureCut{child: child, retired: retired}
	s := before
	// Keep the admitting identity for reports already in flight. The cut
	// becomes the exact replacement fence only after the drain and bump.
	s.closing = cut
	f.save(child, s)
	f.mu.Unlock()

	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	if s.drained != nil {
		select {
		case <-s.drained:
		case <-ctx.Done():
		}
	}
	if ctx.Err() != nil {
		c.reopenCaptureIntake(cut)
		return nil, ctx.Err()
	}
	return cut, nil
}

// reopenCaptureIntake abandons a drained cut *before* bumping it. The driver
// must serialize lifecycle operations for this child.
func (c *Controller) reopenCaptureIntake(cut *captureCut) {
	f := &c.captureFlights
	f.mu.Lock()
	defer f.mu.Unlock()
	s := f.flight(cut.child)
	if s.closing == cut && s.metadata == nil {
		s.closing = nil
		f.save(cut.child, s)
	}
}

// bumpCaptureGeneration keeps intake closed. A candidate can now wait for
// bindCaptureReplacement, but cannot reserve or run capture setup yet.
func (c *Controller) bumpCaptureGeneration(cut *captureCut, spec captureHandoverSpec) bool {
	f := &c.captureFlights
	defer f.live.lock(cut.child)()
	f.mu.Lock()
	defer f.mu.Unlock()
	s := f.flight(cut.child)
	if s.closing != cut || s.count != 0 || s.metadata != nil || s.cut == cut || (s.cut != nil && s.replacement != cut.retired) {
		return false
	}
	s.generation++
	s.cut, s.replacement, s.metadata, s.handover, s.witness = cut, "", make(chan struct{}), spec, nil
	f.save(cut.child, s)
	return true
}

// bindCaptureReplacement takes the exact session ID from the fresh launch's
// independently attributed metadata, never from the first request header.
func (c *Controller) bindCaptureReplacement(cut *captureCut, session string) bool {
	if !server.ValidClaudeCaptureSession(session) || session == cut.retired {
		return false
	}
	f := &c.captureFlights
	f.mu.Lock()
	defer f.mu.Unlock()
	s := f.flight(cut.child)
	if s.cut != cut {
		return false
	}
	if s.metadata == nil {
		return s.replacement == session
	}
	close(s.metadata)
	s.replacement, s.metadata, s.closing = session, nil, nil
	f.save(cut.child, s)
	return true
}

// resetCaptureIntake restores ordinary admission after the phase driver has
// established that the cut's attribution is no longer needed (e.g. a fresh
// ordinary Resume). It never resets the generation or an active reservation.
func (c *Controller) resetCaptureIntake(cut *captureCut) bool {
	f := &c.captureFlights
	defer f.live.lock(cut.child)()
	f.mu.Lock()
	defer f.mu.Unlock()
	s := f.flight(cut.child)
	if s.cut != cut || s.count != 0 {
		return false
	}
	if s.metadata != nil {
		close(s.metadata)
	}
	f.save(cut.child, captureFlight{generation: s.generation})
	return true
}

func (f *captureFlights) lockReport(r server.CaptureReport) (func(), captureFlight, bool) {
	unlock := f.live.lock(r.Session)
	f.mu.Lock()
	s := f.flight(r.Session)
	f.mu.Unlock()
	if (r.Generation != 0 && r.Generation != s.generation) ||
		(s.cut != nil && (r.Generation == 0 || s.replacement == "" || r.ClaudeSession != s.replacement)) {
		unlock()
		return nil, captureFlight{}, false
	}
	return unlock, s, true
}
