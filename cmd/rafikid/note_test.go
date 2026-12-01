// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/clock"
	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/eventbuf"
	"go.graveland.dev/rafiki/pkg/inbox"
	"go.graveland.dev/rafiki/pkg/protocol"

	"github.com/multigres/testkit/assert"
)

// noteAccepter is the event buffer's durable accepter for the note fixture. It
// records every fragment that reached the durable accept (so a test can prove a
// REFUSED note stored nothing) and writes it to the in-memory store, so the
// pending guard reads back exactly what the accept persisted.
//
// delay widens the window between the pending check and the store. The
// concurrency test needs it: without it, a caller that read an empty pending set
// usually stores before the next caller reads, so deleting Controller.noteMu
// changes nothing on most runs and the test passes by luck. With a delay every
// caller is already past Pending before the first row lands, which is the state
// the mutex alone prevents.
type noteAccepter struct {
	mu    sync.Mutex
	st    *inbox.Memory
	rows  []inbox.Inbound
	calls int
	err   error
	delay time.Duration
}

func (a *noteAccepter) Accept(ctx context.Context, in inbox.Inbound) (string, error) {
	a.mu.Lock()
	a.calls++
	fail := a.err
	a.mu.Unlock()
	// Deliberately outside the lock: the delay must not serialize accepts, or it
	// would stand in for the mutex under test.
	if a.delay > 0 {
		time.Sleep(a.delay)
	}
	if fail != nil {
		return "", fail
	}
	rec, err := a.st.Accept(ctx, in)
	if err != nil {
		return "", err
	}
	a.mu.Lock()
	a.rows = append(a.rows, in)
	a.mu.Unlock()
	return rec.ID, nil
}

func (a *noteAccepter) accepted() []inbox.Inbound {
	a.mu.Lock()
	defer a.mu.Unlock()
	return append([]inbox.Inbound(nil), a.rows...)
}

// noteFixture is a Controller with a durable-looking inbox: an in-memory store
// behind both the Controller's pending read and a recording accepter, and an
// event buffer on a fake clock so no debounce ever fires during a test.
type noteFixture struct {
	ctrl  *Controller
	store *inbox.Memory
	acc   *noteAccepter
}

func newNoteFixture(t *testing.T) *noteFixture {
	t.Helper()
	ctrl := newTestController(t)
	store := inbox.NewMemory()
	acc := &noteAccepter{st: store}
	b := eventbuf.New(
		eventbuf.Config{Debounce: time.Minute, MaxWait: time.Hour},
		clock.NewFakeClock(time.Unix(0, 0)),
	)
	b.SetAccepter(acc)
	b.SetFlush(func(string, string, []inbox.Inbound) {})
	b.SetBusy(func(string) bool { return false })
	ctrl.evbuf = b
	ctrl.inboxStore = store
	return &noteFixture{ctrl: ctrl, store: store, acc: acc}
}

func (f *noteFixture) insertChild(t *testing.T, childID, name string, status protocol.Status) {
	t.Helper()
	now := time.Now()
	f.ctrl.st.Insert(&childstore.Session{
		ChildID:      childID,
		Kind:         protocol.KindFundi,
		Name:         name,
		Status:       status,
		StartedAt:    now,
		LastActivity: now,
	})
}

// TestNoteStoresOneNamedFragment pins the delivery shape: one prompt-mode row in
// the recipient's inbox, under the "note" source and keyed by the sender (so
// several senders' notes to one target coalesce into one frame but none
// overwrites another), whose body names the sender both by name and by id.
func TestNoteStoresOneNamedFragment(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newNoteFixture(t)
	f.insertChild(t, "c_coord", "coordinator", protocol.StatusIdle)
	f.insertChild(t, "c_peer", "", protocol.StatusIdle)

	ck.NoError(f.ctrl.Note(t.Context(), "c_coord", "c_peer", "rebased main"), "Note")
	rows := f.acc.accepted()
	ck.Len(rows, 1, "accepted rows")
	ck.Eq("c_peer", rows[0].ChildID, "row target")
	ck.Eq(inbox.ModePrompt, rows[0].Mode, "row mode; a note wakes an idle recipient")
	ck.Eq("note", rows[0].Source, "row source")
	ck.Eq("c_coord", rows[0].Key, "row key is the sender's id")
	ck.Eq("from coordinator (c_coord): rebased main", rows[0].Text, "fragment")

	// An unnamed sender is identified by id alone; the wording must not say
	// "unnamed", which a sender can actually be called.
	f.insertChild(t, "c_anon", "", protocol.StatusIdle)
	ck.NoError(f.ctrl.Note(t.Context(), "c_anon", "c_peer", "heads up"), "Note from an unnamed sender")
	rows = f.acc.accepted()
	ck.Len(rows, 2, "accepted rows")
	ck.Eq("from c_anon: heads up", rows[1].Text, "fragment for an unnamed sender")
}

// TestNoteRefusesUnknownAndExitedTargets pins the two target refusals: an
// unknown id is the Controller's own not-found, and an exited agent is refused
// rather than resumed, with nothing persisted either way.
func TestNoteRefusesUnknownAndExitedTargets(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newNoteFixture(t)
	f.insertChild(t, "c_coord", "coordinator", protocol.StatusIdle)
	f.insertChild(t, "c_gone", "", protocol.StatusExited)

	err := f.ctrl.Note(t.Context(), "c_coord", "c_nobody", "hi")
	requireControllerError(t, err, protocol.ErrChildNotFound, "child not found")

	err = f.ctrl.Note(t.Context(), "c_coord", "c_gone", "hi")
	requireControllerError(t, err, protocol.ErrChildExited, "does not resume it")

	ck.Empty(f.acc.accepted(), "a refused note reached the durable accept")
	ck.Eq(0, f.acc.calls, "accepter calls for refused notes")
}

// TestNoteRefusesASecondUndeliveredNote is the flood guard: one pending note
// per (sender, target). A different sender's note to the same target is not the
// same pair, and once the first row is consumed the sender may write again.
func TestNoteRefusesASecondUndeliveredNote(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newNoteFixture(t)
	f.insertChild(t, "c_coord", "coordinator", protocol.StatusIdle)
	f.insertChild(t, "c_other", "other", protocol.StatusIdle)
	f.insertChild(t, "c_peer", "", protocol.StatusIdle)

	ck.NoError(f.ctrl.Note(t.Context(), "c_coord", "c_peer", "first"), "first note")
	ck.Len(f.acc.accepted(), 1, "accepted rows after the first note")

	err := f.ctrl.Note(t.Context(), "c_coord", "c_peer", "again")
	requireControllerError(t, err, protocol.ErrNotePending, "has not been delivered yet")
	ck.Len(f.acc.accepted(), 1, "a refused second note stored a row")

	// A DIFFERENT sender is a different (sender, target) pair: the guard is per
	// pair, not per target.
	ck.NoError(f.ctrl.Note(t.Context(), "c_other", "c_peer", "mine"), "a different sender's note")
	ck.Len(f.acc.accepted(), 2, "accepted rows after a different sender")

	// Once the first row is consumed the pair is clear again.
	pending, err := f.store.Pending(t.Context(), "c_peer")
	ck.Require().NoError(err, "Pending")
	ck.Require().Len(pending, 2, "pending rows")
	var consume []string
	for _, row := range pending {
		if row.Key == "c_coord" {
			consume = append(consume, row.ID)
		}
	}
	ck.Require().Len(consume, 1, "the first note's row")
	ck.Require().NoError(f.store.MarkConsumed(t.Context(), consume), "MarkConsumed")

	ck.NoError(f.ctrl.Note(t.Context(), "c_coord", "c_peer", "after delivery"), "note after delivery")
	ck.Len(f.acc.accepted(), 3, "accepted rows after the first was consumed")
}

// TestNoteIsNotBlockedByAnotherSourceKeyedOnTheSender pins the pending guard's
// OTHER clause. The pending predicate is (source is a note AND key is this
// sender), not either half alone: a target legitimately holds rows from other
// sources, and every eventbuf fragment uses the key as its last-write-wins slot
// within a source, so another source's row keyed by this sender must not read as
// "your previous note has not been delivered".
func TestNoteIsNotBlockedByAnotherSourceKeyedOnTheSender(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newNoteFixture(t)
	f.insertChild(t, "c_coord", "coordinator", protocol.StatusIdle)
	f.insertChild(t, "c_peer", "", protocol.StatusIdle)

	// A pending row from another source, keyed by the sender's id: exactly the
	// collision a job exit fragment would produce.
	_, err := f.store.Accept(t.Context(), inbox.Inbound{
		ChildID: "c_peer",
		Mode:    inbox.ModePrompt,
		Source:  "jobs",
		Key:     "c_coord",
		Text:    "job 1 exited 0",
	})
	ck.Require().NoError(err, "seed a jobs row keyed by the sender")

	ck.NoError(f.ctrl.Note(t.Context(), "c_coord", "c_peer", "rebased main"), "Note beside another source's row")
	ck.Len(f.acc.accepted(), 1, "accepted note rows")

	pending, err := f.store.Pending(t.Context(), "c_peer")
	ck.Require().NoError(err, "Pending")
	ck.Len(pending, 2, "pending rows")
	var notes int
	for _, row := range pending {
		if row.Source == "note" {
			notes++
		}
	}
	ck.Eq(1, notes, "note rows stored")
}

// TestNoteTrimsItsText pins the Controller's own trim: whitespace alone is not a
// note, and padding is dropped rather than delivered. The handler trims as well,
// but this is the in-process entry point, so the rule has to hold here too.
func TestNoteTrimsItsText(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newNoteFixture(t)
	f.insertChild(t, "c_coord", "coordinator", protocol.StatusIdle)
	f.insertChild(t, "c_peer", "", protocol.StatusIdle)

	ck.Require().Error(f.ctrl.Note(t.Context(), "c_coord", "c_peer", " \n\t "), "a whitespace-only note")
	ck.Empty(f.acc.accepted(), "a whitespace-only note reached the durable accept")

	ck.NoError(f.ctrl.Note(t.Context(), "c_coord", "c_peer", "  rebased main \n"), "a padded note")
	rows := f.acc.accepted()
	ck.Len(rows, 1, "accepted rows")
	ck.Eq("from coordinator (c_coord): rebased main", rows[0].Text, "fragment; want the trimmed body")
}

// TestNoteConcurrentCallsStoreExactlyOneRow is the guard's other half: the
// pending check and the accept are one critical section, so sixteen simultaneous
// notes from one sender to one target cannot all read an empty pending set.
//
// The accepter delay is what makes the assertion meaningful rather than lucky:
// see noteAccepter.delay. Without noteMu every one of the sixteen callers reads
// the empty pending set before the first accept stores, so the test fails on a
// single plain run.
func TestNoteConcurrentCallsStoreExactlyOneRow(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newNoteFixture(t)
	f.insertChild(t, "c_coord", "coordinator", protocol.StatusIdle)
	f.insertChild(t, "c_peer", "", protocol.StatusIdle)
	f.acc.delay = 200 * time.Millisecond

	const callers = 16
	start := make(chan struct{})
	errs := make([]error, callers)
	var wg sync.WaitGroup
	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			errs[i] = f.ctrl.Note(t.Context(), "c_coord", "c_peer", "racing")
		}(i)
	}
	close(start)
	wg.Wait()

	var accepted, pending int
	for _, err := range errs {
		if err == nil {
			accepted++
			continue
		}
		var ce *connectapi.ControllerError
		ck.Require().True(errors.As(err, &ce), "error %v is not a *connectapi.ControllerError", err)
		ck.Eq(protocol.ErrNotePending, ce.Code, "loser's refusal code")
		pending++
	}
	ck.Eq(1, accepted, "accepted notes out of %d concurrent calls", callers)
	ck.Eq(callers-1, pending, "refused notes")
	ck.Len(f.acc.accepted(), 1, "stored rows")
}

// TestNoteAccepterFailureStoresNothing proves a durable accept failure is
// reported, not swallowed: the sender retries, so a row left behind would
// double-deliver.
func TestNoteAccepterFailureStoresNothing(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newNoteFixture(t)
	f.insertChild(t, "c_coord", "coordinator", protocol.StatusIdle)
	f.insertChild(t, "c_peer", "", protocol.StatusIdle)
	f.acc.err = errors.New("inbox store unavailable")

	err := f.ctrl.Note(t.Context(), "c_coord", "c_peer", "hi")
	ck.Require().Error(err, "Note with a failing accepter")
	ck.StrContains(err.Error(), "inbox store unavailable", "the accepter's error in the refusal")
	ck.Empty(f.acc.accepted(), "a failed accept recorded a row")

	pending, err := f.store.Pending(t.Context(), "c_peer")
	ck.Require().NoError(err, "Pending")
	ck.Empty(pending, "a failed accept left a pending row")
}

// TestNoteWithoutDurableWiringIsAnError pins the nil guards: a daemon with no
// event buffer or no inbox store cannot take a note, and must say so rather
// than reporting success for a fragment nobody stored.
func TestNoteWithoutDurableWiringIsAnError(t *testing.T) {
	ck := assert.NewAborting(t)

	noBuffer := newNoteFixture(t)
	noBuffer.insertChild(t, "c_coord", "coordinator", protocol.StatusIdle)
	noBuffer.insertChild(t, "c_peer", "", protocol.StatusIdle)
	noBuffer.ctrl.evbuf = nil
	ck.Require().Error(noBuffer.ctrl.Note(t.Context(), "c_coord", "c_peer", "hi"), "Note with no event buffer")

	noStore := newNoteFixture(t)
	noStore.insertChild(t, "c_coord", "coordinator", protocol.StatusIdle)
	noStore.insertChild(t, "c_peer", "", protocol.StatusIdle)
	noStore.ctrl.inboxStore = nil
	ck.Require().Error(noStore.ctrl.Note(t.Context(), "c_coord", "c_peer", "hi"), "Note with no inbox store")
}

// TestNoteRefusesZeroValuesAndSelf is the Controller-level half of the
// handler's checks: an empty sender, target or text is a zero value that must
// never be read as a default, and a note is addressed to another agent.
func TestNoteRefusesZeroValuesAndSelf(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newNoteFixture(t)
	f.insertChild(t, "c_coord", "coordinator", protocol.StatusIdle)
	f.insertChild(t, "c_peer", "", protocol.StatusIdle)

	for name, args := range map[string][3]string{
		"no sender":       {"", "c_peer", "hi"},
		"no target":       {"c_coord", "", "hi"},
		"no text":         {"c_coord", "c_peer", ""},
		"whitespace text": {"c_coord", "c_peer", " \n\t "},
		"self":            {"c_coord", "c_coord", "hi"},
		"oversized":       {"c_coord", "c_peer", string(make([]byte, connectapi.MaxNoteBytes+1))},
	} {
		err := f.ctrl.Note(t.Context(), args[0], args[1], args[2])
		ck.Require().Error(err, "%s: Note", name)
		var ce *connectapi.ControllerError
		ck.False(errors.As(err, &ce), "%s: a zero-value refusal is not a ControllerError: %v", name, err)
	}
	ck.Empty(f.acc.accepted(), "a refused note reached the durable accept")
}
