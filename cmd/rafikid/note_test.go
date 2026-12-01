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
type noteAccepter struct {
	mu    sync.Mutex
	st    *inbox.Memory
	rows  []inbox.Inbound
	calls int
	err   error
}

func (a *noteAccepter) Accept(ctx context.Context, in inbox.Inbound) (string, error) {
	a.mu.Lock()
	a.calls++
	fail := a.err
	if fail == nil {
		a.rows = append(a.rows, in)
	}
	a.mu.Unlock()
	if fail != nil {
		return "", fail
	}
	rec, err := a.st.Accept(ctx, in)
	if err != nil {
		return "", err
	}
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

// TestNoteConcurrentCallsStoreExactlyOneRow is the guard's other half: the
// pending check and the accept are one critical section, so sixteen simultaneous
// notes from one sender to one target cannot all read an empty pending set.
func TestNoteConcurrentCallsStoreExactlyOneRow(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newNoteFixture(t)
	f.insertChild(t, "c_coord", "coordinator", protocol.StatusIdle)
	f.insertChild(t, "c_peer", "", protocol.StatusIdle)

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
		"no sender": {"", "c_peer", "hi"},
		"no target": {"c_coord", "", "hi"},
		"no text":   {"c_coord", "c_peer", ""},
		"self":      {"c_coord", "c_coord", "hi"},
		"oversized": {"c_coord", "c_peer", string(make([]byte, connectapi.MaxNoteBytes+1))},
	} {
		err := f.ctrl.Note(t.Context(), args[0], args[1], args[2])
		ck.Require().Error(err, "%s: Note", name)
		var ce *connectapi.ControllerError
		ck.False(errors.As(err, &ce), "%s: a zero-value refusal is not a ControllerError: %v", name, err)
	}
	ck.Empty(f.acc.accepted(), "a refused note reached the durable accept")
}
