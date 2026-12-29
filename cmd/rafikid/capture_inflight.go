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
	compactCalls   map[compactCallKey]compactCallWitness
	compactCallSeq uint64
	compactEvicted bool
	generation     uint64
	count          int
	drained        chan struct{}
	closing        *captureCut
	cut            *captureCut
	replacement    string
	metadata       chan struct{} // non-nil only while awaiting bind for this generation
	handover       captureHandoverSpec
	witness        *captureHandoverWitness
	finished       bool
	aborting       bool // sealed until marker cleanup succeeds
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
	// A completed cut may drop its in-process state during a later
	// lifecycle transition. The durable exact-capture policy still applies.
	var strictSession string
	var strict bool
	if claudeCompactionAvailable && c.st != nil {
		if snap, ok := c.st.Get(child); ok && snap.Labels[claudeCutStrictCaptureLabel] == "true" {
			strict, strictSession = true, snap.SessionID
		}
	}
	// A per-child credential cannot bypass a cut on its own child by omitting
	// or substituting the routing header. Ordinary capture is unchanged.
	f.mu.Lock()
	credentialFlight := f.flight(in.CredentialChild)
	if in.CredentialChild != "" && in.CredentialChild != child && (credentialFlight.cut != nil || credentialFlight.closing != nil) {
		f.mu.Unlock()
		return server.CapturePermit{}, false
	}
	s := f.flight(child)
	if strict && s.cut == nil && (!in.Authenticated || in.ClaudeSession == "" || in.ClaudeSession != strictSession) {
		f.mu.Unlock()
		return server.CapturePermit{}, false
	}
	if s.closing != nil && (s.metadata == nil || s.aborting) {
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
			wait := captureMetadataWait
			if s.handover.Text != "" {
				// Quiet replacements emit init only after receiving stdin.
				// Give exact init adoption time for its two bounded CAS attempts.
				wait = claudeMetadataWait
			}
			f.mu.Unlock()
			timer := time.NewTimer(wait)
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
		Generation: s.generation, Replacement: s.pendingHandover(), Handover: s.handover.Text,
		Done: sync.OnceFunc(func() {
			if f.complete(child) {
				// The last request of this child finished: a turn whose status
				// has not flipped yet is over, and a relaunch waiting on it
				// (the in-flight hold) checks again now.
				c.checkClaudeRelaunch(child)
			}
		}),
	}, true
}

func (s captureFlight) pendingHandover() bool { return s.cut != nil && !s.finished }

// inFlight reports whether childID has a request whose capture has not
// completed: claude is working on a turn whose status has not flipped yet.
func (f *captureFlights) inFlight(child string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.byChild[child].count > 0
}

// complete releases one reservation and reports whether it was the child's
// last in-flight request (the count reached zero).
func (f *captureFlights) complete(child string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	s := f.flight(child)
	s.count--
	if s.count == 0 {
		close(s.drained)
		s.drained = nil
		if s.cut == nil && s.closing == nil && s.generation == firstCaptureGeneration && len(s.compactCalls) == 0 {
			delete(f.byChild, child)
			return true
		}
		f.save(child, s)
		return true
	}
	f.save(child, s)
	return false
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
	if before.closing != nil || (before.cut != nil && (!before.finished || before.replacement != retired)) {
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
	if s.closing == cut && s.cut != cut && s.metadata == nil && !s.aborting {
		s.closing = nil
		f.save(cut.child, s)
	}
}

// bumpCaptureGeneration keeps intake closed. A candidate can now wait for
// sealPendingCaptureCut refuses new reservations without asserting that an
// unconfirmed launch stopped. The operator's distinct-UUID Resume may rotate
// this sealed cut; ordinary capture may not consume its pending marker.
func (c *Controller) sealPendingCaptureCut(cut *captureCut) {
	if cut == nil {
		return
	}
	f := &c.captureFlights
	f.mu.Lock()
	defer f.mu.Unlock()
	s := f.flight(cut.child)
	if s.cut != cut {
		return
	}
	s.closing, s.aborting = cut, true
	if s.metadata != nil {
		close(s.metadata)
		s.metadata = nil
	}
	f.save(cut.child, s)
}

// rotatePendingCaptureCut fences a dead or intentionally abandoned exact
// candidate before a new launch can start. Keep capture closed while any
// previously permitted reports drain. Only the claimed phase driver may call
// this (after proving stop, or the explicitly authorized fresh-Resume path).
func (c *Controller) rotatePendingCaptureCut(ctx context.Context, previous *captureCut, retired string, spec captureHandoverSpec) (*captureCut, error) {
	if previous == nil || !server.ValidClaudeCaptureSession(retired) {
		return nil, errors.New("no retiring capture candidate")
	}
	f := &c.captureFlights
	f.mu.Lock()
	s := f.flight(previous.child)
	if s.cut != previous || (s.finished && (s.closing != previous || !s.aborting)) {
		f.mu.Unlock()
		return nil, errors.New("capture candidate changed")
	}
	s.closing, s.aborting = previous, true
	if s.metadata != nil {
		close(s.metadata)
		s.metadata = nil
	}
	f.save(previous.child, s)
	f.mu.Unlock()
	if s.drained != nil {
		select {
		case <-s.drained:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	defer f.live.lock(previous.child)()
	f.mu.Lock()
	defer f.mu.Unlock()
	s = f.flight(previous.child)
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if s.cut != previous || s.closing != previous || s.count != 0 {
		return nil, errors.New("capture did not settle")
	}
	cut := &captureCut{child: previous.child, retired: retired}
	f.save(cut.child, captureFlight{generation: s.generation + 1, closing: cut, cut: cut, handover: spec, metadata: make(chan struct{})})
	return cut, nil
}

// setPendingCaptureHead updates the cut predecessor while the exact cut
// is still closed and waiting for its new launch. Operator Resume can only
// read the final predecessor after draining the unconfirmed session.
func (c *Controller) setPendingCaptureHead(cut *captureCut, head string) bool {
	if cut == nil || head == "" {
		return false
	}
	f := &c.captureFlights
	f.mu.Lock()
	defer f.mu.Unlock()
	s := f.flight(cut.child)
	if s.cut != cut || s.closing != cut || s.metadata == nil || s.count != 0 || s.finished || s.aborting {
		return false
	}
	s.handover.PreviousHead = head
	f.save(cut.child, s)
	return true
}

// bumpCaptureGeneration makes an exact replacement eligible to wait on its
// authenticated init, without admitting any capture until it is bound.
func (c *Controller) bumpCaptureGeneration(cut *captureCut, spec captureHandoverSpec) bool {
	return c.bumpCaptureGenerationSaving(cut, spec, nil)
}

func (c *Controller) bumpCaptureGenerationSaving(cut *captureCut, spec captureHandoverSpec, prior *captureFlight) bool {
	f := &c.captureFlights
	defer f.live.lock(cut.child)()
	f.mu.Lock()
	defer f.mu.Unlock()
	s := f.flight(cut.child)
	if s.closing != cut || s.count != 0 || s.metadata != nil || s.aborting || s.cut == cut || (s.cut != nil && s.replacement != cut.retired) {
		return false
	}
	if prior != nil {
		*prior = s
		prior.closing = nil
	}
	s.generation++
	s.compactCalls, s.compactCallSeq, s.compactEvicted = nil, 0, false
	s.cut, s.replacement, s.metadata, s.handover, s.witness, s.finished = cut, "", make(chan struct{}), spec, nil, false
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
	if s.cut != cut || s.finished {
		return false
	}
	if s.metadata == nil {
		return s.closing == nil && s.replacement == session
	}
	if s.closing != cut {
		return false
	}
	close(s.metadata)
	s.replacement, s.metadata, s.closing = session, nil, nil
	f.save(cut.child, s)
	return true
}

// finishCaptureCut takes the exact accepted witness, after the driver has
// committed its phase and verified the clear was consumed. New permits now use
// ordinary capture behavior, but admission still fences the retired session.
// Already admitted requests keep their original permit until Done.
func (c *Controller) finishCaptureCut(cut *captureCut, witness captureHandoverWitness) bool {
	f := &c.captureFlights
	f.mu.Lock()
	defer f.mu.Unlock()
	s := f.flight(cut.child)
	if s.cut != cut || s.closing != nil || s.witness == nil || *s.witness != witness {
		return false
	}
	s.finished = true
	s.handover.Text = ""
	f.save(cut.child, s)
	return true
}

// finishDurableCaptureCut supplies the persisted request witness after a
// lost report. The detached driver runs this only after its phase CAS and
// membership read. A completed turn can become visible before its report;
// do not release the cut while any of those report effects are outstanding.
func (c *Controller) finishDurableCaptureCut(cut *captureCut, w captureHandoverWitness) bool {
	f := &c.captureFlights
	defer f.live.lock(cut.child)()
	f.mu.Lock()
	defer f.mu.Unlock()
	s := f.flight(cut.child)
	if s.cut != cut || (s.closing != nil && (s.closing != cut || !s.aborting)) || s.count != 0 || s.replacement == "" || w.Conversation != s.handover.Conversation || w.RequestHead == "" || w.Handover == "" || w.Boundary == "" {
		return false
	}
	if s.witness != nil && !sameClaudeHandoverWitness(*s.witness, w) {
		return false
	}
	s.witness = &w
	s.closing, s.aborting = nil, false
	s.finished = true
	s.handover.Text = ""
	f.save(cut.child, s)
	return true
}

// finishedCaptureSession tells the ordinary lifecycle whether a finished cut
// still owns attribution. Use it under the same lifecycle claim as closure.
func (c *Controller) finishedCaptureSession(child string) (string, bool) {
	f := &c.captureFlights
	f.mu.Lock()
	defer f.mu.Unlock()
	s := f.flight(child)
	return s.replacement, s.finished
}

// armCaptureClear bridges the first new HTTP request racing trusted /clear
// metadata. Before sending /clear, close/drain the current binding, mark its
// ordinary clear and arm this exact closure. Do not drain synchronously from
// report effects or while holding locks those effects need.
func (c *Controller) armCaptureClear(closure *captureCut) bool {
	f := &c.captureFlights
	f.mu.Lock()
	defer f.mu.Unlock()
	s := f.flight(closure.child)
	if !s.finished || s.closing != closure || s.count != 0 || s.metadata != nil || s.aborting {
		return false
	}
	s.metadata = make(chan struct{})
	f.save(closure.child, s)
	return true
}

// rebindCaptureAfterClear takes only trusted metadata from the armed /clear's
// current launch. Persist adoption before releasing waiting HTTP requests.
// No drain or report lock is taken in the metadata callback.
func (c *Controller) rebindCaptureAfterClear(closure *captureCut, session string) bool {
	if !server.ValidClaudeCaptureSession(session) || session == closure.retired {
		return false
	}
	f := &c.captureFlights
	f.mu.Lock()
	defer f.mu.Unlock()
	s := f.flight(closure.child)
	if !s.finished || s.closing != closure || s.metadata == nil || session == s.cut.retired {
		return false
	}
	close(s.metadata)
	s.replacement, s.metadata, s.closing = session, nil, nil
	f.save(closure.child, s)
	return true
}

// resetCaptureIntake is only for a finished cut with a fresh, drained closure
// (not the original cut handle or an armed clear). The ordinary Resume caller
// must settle prior launches and any ordinary clear before dropping attribution.
func (c *Controller) resetCaptureIntake(closure *captureCut) bool {
	f := &c.captureFlights
	f.mu.Lock()
	defer f.mu.Unlock()
	s := f.flight(closure.child)
	if !s.finished || s.closing != closure || s.count != 0 || s.metadata != nil || s.aborting {
		return false
	}
	f.save(closure.child, captureFlight{generation: s.generation + 1})
	return true
}

// rollbackCaptureCut seals the pending cut (bound or unbound), drains writes
// and report effects, and clears its exact conversation marker before restoring
// ordinary intake. A timeout or DB error leaves intake sealed for a retry.
// The lifecycle owner must stop replacement use and serialize cleanup against
// phase writes, marker creation and any new slash command. Never call from
// a capture report effect, since it waits for that report's Done.
func (c *Controller) rollbackCaptureCut(ctx context.Context, cut *captureCut, timeout time.Duration) error {
	return c.rollbackCaptureMarker(ctx, cut, timeout, false)
}

// abortCaptureClear cancels an ordinary /clear before rebind, if the caller
// knows the old binding still owns the launch (or the launch has been stopped).
// Clear its marker while sealed, then restore the still-fenced old binding.
func (c *Controller) abortCaptureClear(ctx context.Context, closure *captureCut, timeout time.Duration) error {
	return c.rollbackCaptureMarker(ctx, closure, timeout, true)
}

func (c *Controller) rollbackCaptureMarker(ctx context.Context, cut *captureCut, timeout time.Duration, ordinaryClear bool) error {
	return c.rollbackCaptureMarkerWith(ctx, cut, timeout, ordinaryClear, c.captureStore.ClearPendingForConversation)
}

func (c *Controller) rollbackCaptureMarkerWith(ctx context.Context, cut *captureCut, timeout time.Duration, ordinaryClear bool, clear func(context.Context, string) error) error {
	f := &c.captureFlights
	f.mu.Lock()
	s := f.flight(cut.child)
	matches := s.cut == cut && !s.finished
	if ordinaryClear {
		matches = s.finished && s.closing == cut
	}
	if !matches || c.captureStore == nil || s.handover.Conversation == "" {
		f.mu.Unlock()
		return errors.New("no pending capture cut to roll back")
	}
	s.closing, s.aborting = cut, true
	if s.metadata != nil {
		close(s.metadata)
		s.metadata = nil
	}
	f.save(cut.child, s)
	f.mu.Unlock()

	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	if s.drained != nil {
		select {
		case <-s.drained:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if err := clear(ctx, s.handover.Conversation); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	s = f.flight(cut.child)
	if s.closing != cut || !s.aborting || s.count != 0 {
		return errors.New("capture cut changed during rollback")
	}
	if ordinaryClear {
		s.closing, s.aborting = nil, false
		f.save(cut.child, s)
		return nil
	}
	f.save(cut.child, captureFlight{generation: s.generation + 1})
	return nil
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
