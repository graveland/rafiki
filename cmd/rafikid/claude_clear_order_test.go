// SPDX-License-Identifier: Apache-2.0

package main

import (
	"os"
	"path/filepath"

	"context"
	"errors"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/capture"
	"go.graveland.dev/rafiki/pkg/child"
	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/eventlog"
	"go.graveland.dev/rafiki/pkg/inbox"
	"go.graveland.dev/rafiki/pkg/inboxdb"
	"go.graveland.dev/rafiki/pkg/protocol"
)

func TestClaudeClearDeliveryDirectRefusal(t *testing.T) {
	c, _, marker := slashFixture(t)
	id := spawnTestChild(t, c, nil)
	err := c.sendFrame(id, []byte(`{"type":"prompt","message":"/clear"}`))
	ck := assert.NewAborting(t)
	ck.Require().Error(err)
	ck.True(strings.Contains(err.Error(), "requires tracked inbox delivery"))
	ck.Empty(marker.called())
}

func TestClaudeClearDeliveryRetiresLegacyWithoutReceipt(t *testing.T) {
	pool := scratchPool(t)
	c, _, marker := slashFixture(t)
	db := inboxdb.New(pool)
	c.inbox = c.newInboxQueue(db)
	c.evlog = eventlog.NewMemory()
	id := spawnTestChild(t, c, nil)
	ck := assert.NewAborting(t)
	legacy, err := db.Accept(t.Context(), inbox.Inbound{ChildID: id, Text: "/clear", Mode: inbox.ModeSteer})
	ck.Require().NoError(err)
	next, err := db.Accept(t.Context(), inbox.Inbound{ChildID: id, Text: "__claude_init:next", Mode: inbox.ModePrompt})
	ck.Require().NoError(err)
	ck.Require().NoError(c.inbox.Deliver(t.Context(), id, ""))
	awaitWithin(t, time.Second, "next row reaches Claude after legacy retirement", func() bool { return mustSnapshot(t, c, id).SessionID == "next" })
	for row, want := range map[string]string{legacy.ID: "dropped", next.ID: "consumed"} {
		var state string
		ck.Require().NoError(pool.QueryRow(t.Context(), `SELECT state FROM conversations.agent_inbox WHERE id=$1`, row).Scan(&state))
		ck.Eq(want, state, "durable inbox disposition")
	}
	ck.Empty(marker.called())
	events, err := c.evlog.Read(t.Context(), id, -1, 100)
	ck.Require().NoError(err)
	errors := 0
	for _, e := range events {
		ev, err := e.Decode()
		ck.NoError(err)
		if ev.GetError().GetCode() == "claude_clear_refused" {
			errors++
		}
		ck.NotEq(legacy.ID, ev.GetMessageDelivered().GetMessageId(), "no false receipt for dropped clear")
	}
	ck.Eq(1, errors, "one refusal after committed drop")
}

func TestClaudeClearDeliveryBudgetHoldAndBackpressure(t *testing.T) {
	for _, mode := range []string{"budget hold", "full queue"} {
		t.Run(mode, func(t *testing.T) {
			c, rec, marker := slashFixture(t)
			r := &clearBlockedInput{writing: make(chan struct{})}
			ch := installClearRunner(t, c, r)
			ck := assert.NewAborting(t)
			row, err := c.inbox.Accept(t.Context(), inbox.Inbound{ChildID: ch.ID, Text: "/clear", Mode: inbox.ModePrompt})
			ck.Require().NoError(err)
			if mode == "budget hold" {
				c.breaches.mark(ch.ID)
			} else {
				ck.Require().NoError(ch.Send([]byte(`{"type":"prompt","message":"block pipe"}`)))
				select {
				case <-r.writing:
				case <-time.After(time.Second):
					t.Fatal("stdin did not block")
				}
				for range 16 {
					ck.Require().NoError(ch.Send([]byte(`{"type":"prompt","message":"fill queue"}`)))
				}
			}
			err = c.inbox.Deliver(t.Context(), ch.ID, "")
			if mode == "budget hold" {
				ck.ErrorIs(err, errInboxBudgetHeld)
			} else {
				ck.Require().Error(err)
				ck.True(strings.Contains(err.Error(), "backpressure"))
			}
			ck.Empty(marker.called(), "held/full must not mark")
			rows, err := rec.Pending(t.Context(), ch.ID)
			ck.Require().NoError(err)
			ck.Require().Len(rows, 1)
			ck.Eq(row, rows[0].ID)
		})
	}
}

// A real PostgreSQL row lock blocks MarkClearPending, with no test-store
// timeout substituted. The configured deadline limits Child.mu's
// shutdown/interrupt exclusion even when the UPDATE itself is blocked.
func TestClaudeClearBlockedCaptureStoreBoundsInterrupt(t *testing.T) {
	pool := scratchPool(t)
	c, rec, _ := slashFixture(t)
	ch := installClearRunner(t, c, &clearBlockedInput{writing: make(chan struct{})})
	ck := assert.NewAborting(t)
	captures := capture.NewCaptureStore(pool)
	id, err := captures.EnsureConversationByExternalRef(t.Context(), capture.ConversationRef{OriginEntrypoint: "claude", DrivenBy: "client", ExternalRef: ch.ID})
	ck.Require().NoError(err)
	tx, err := pool.Begin(t.Context())
	ck.Require().NoError(err)
	defer func() { _ = tx.Rollback(context.Background()) }()
	_, err = tx.Exec(t.Context(), `SELECT id FROM conversations.conversation WHERE id=$1 FOR UPDATE`, id)
	ck.Require().NoError(err)
	marker := &observableClearMarker{inner: captures, entered: make(chan context.Context, 1), result: make(chan error, 1)}
	c.clearMarker = marker
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := c.connectInbox().Accept(ctx, inbox.Inbound{ChildID: ch.ID, Text: "/clear", Mode: inbox.ModePrompt})
		done <- err
	}()
	select {
	case markCtx := <-marker.entered:
		deadline, _ := markCtx.Deadline()
		remaining := time.Until(deadline)
		ck.True(remaining > 0 && remaining <= claudeClearMarkTimeout, "marker deadline is capped below caller deadline: %v", remaining)
	case <-time.After(2 * time.Second):
		t.Fatal("marker did not enter store")
	}
	interrupt := make(chan error, 1)
	go func() { interrupt <- ch.Interrupt() }()
	select {
	case err := <-interrupt:
		t.Fatalf("interrupt overtook the reserved enqueue: err=%v", err)
	case <-time.After(50 * time.Millisecond):
	}
	select {
	case err := <-interrupt:
		ck.NoError(err)
	case <-time.After(claudeClearMarkTimeout + 2*time.Second):
		t.Fatal("interrupt stayed blocked beyond store deadline")
	}
	ck.True(errors.Is(<-marker.result, context.DeadlineExceeded), "real capture UPDATE aborted at deadline")
	ck.NoError(<-done, "accepted row is still pending after marker timeout")
	rows, err := rec.Pending(t.Context(), ch.ID)
	ck.NoError(err)
	ck.Len(rows, 1)
	var pending bool
	ck.Require().NoError(tx.QueryRow(t.Context(), `SELECT clear_pending FROM conversations.conversation WHERE id=$1`, id).Scan(&pending))
	ck.False(pending, "blocked marker did not commit")
}

type observableClearMarker struct {
	inner   clearMarker
	entered chan context.Context
	result  chan error
}

func (m *observableClearMarker) MarkClearPending(ctx context.Context, id string) error {
	m.entered <- ctx
	err := m.inner.MarkClearPending(ctx, id)
	m.result <- err
	return err
}

type clearBlockedInput struct {
	nopRunner
	writing chan struct{}
	once    sync.Once
	stdin   *io.PipeReader
	stdout  *io.PipeWriter
}

func (r *clearBlockedInput) Start() (io.WriteCloser, io.ReadCloser, io.ReadCloser, error) {
	in, w := io.Pipe()
	out, p := io.Pipe()
	r.stdin, r.stdout = in, p
	return &observedClearWriter{PipeWriter: w, r: r}, out, io.NopCloser(strings.NewReader("")), nil
}
func (r *clearBlockedInput) Terminate() error { _ = r.stdin.Close(); return r.stdout.Close() }
func (r *clearBlockedInput) Kill() error      { return r.Terminate() }

type observedClearWriter struct {
	*io.PipeWriter
	r *clearBlockedInput
}

func (w *observedClearWriter) Write(b []byte) (int, error) {
	w.r.once.Do(func() { close(w.r.writing) })
	return w.PipeWriter.Write(b)
}

func installClearRunner(t *testing.T, c *Controller, r *clearBlockedInput) *child.Child {
	t.Helper()
	id := newChildID()
	c.st.Insert(&childstore.Session{ChildID: id, Kind: protocol.KindClaude, SessionID: "A", Status: protocol.StatusIdle})
	spec := child.SpawnSpec{ChildID: id, Cwd: t.TempDir(), Provider: child.ClaudeProvider{}, Runner: r}
	gen := c.installChildHooks(&spec, protocol.KindClaude)
	ch, err := child.Spawn(t.Context(), spec)
	assert.NewAborting(t).Require().NoError(err)
	c.claudeDeliveries.attach(ch, gen)
	c.cm.Add(id, ch)
	t.Cleanup(func() { _ = r.Terminate(); _, _ = ch.Shutdown(time.Second, time.Second); c.cm.Remove(id) })
	return ch
}

// The actual managed subprocess sees two stdin writes for the very same
// pending row. Only the first MarkConsumed is fault-injected; the real
// translator/metadata hook must accept A -> B -> C and receipt R once.
func TestClaudeClearConsumeFailureAllowsTwoResets(t *testing.T) {
	for _, order := range []string{"before", "after"} {
		t.Run(order, func(t *testing.T) {
			ck := assert.NewAborting(t)
			c := newTestController(t)
			log := eventlog.NewMemory()
			c.evlog = log
			input := &clearConsumeFailure{Store: inbox.NewMemory()}
			c.inbox = c.newInboxQueue(input)
			gate := filepath.Join(t.TempDir(), "release")
			id := spawnTestChild(t, c, map[string]string{"FAKE_CLAUDE_EARLY_INIT": "1", "FAKE_CLAUDE_CLEAR_GATE": gate, "FAKE_CLAUDE_CLEAR_ECHO_ORDER": order})
			awaitWithin(t, 5*time.Second, "initial token", func() bool { return mustSnapshot(t, c, id).SessionID == "early-accepted" })
			row, err := c.inbox.Accept(t.Context(), inbox.Inbound{ChildID: id, Text: "/clear", Mode: inbox.ModePrompt})
			ck.NoError(err)
			input.fail = true
			ck.ErrorIs(c.inbox.Deliver(t.Context(), id, ""), errClearConsume)
			ck.NoError(c.inbox.Deliver(t.Context(), id, ""))
			ck.NoError(os.WriteFile(gate, nil, 0o600))
			want := "early-accepted-cleared-cleared"
			awaitWithin(t, 3*time.Second, "both resets must adopt successive tokens", func() bool {
				return mustSnapshot(t, c, id).SessionID == want || mustSnapshot(t, c, id).Status == protocol.StatusExited
			})
			ck.Eq(want, mustSnapshot(t, c, id).SessionID, "both resets must adopt successive tokens")
			ck.Eq("", mustSnapshot(t, c, id).Labels["rafiki/session-error"])
			events, err := log.Read(t.Context(), id, -1, 100)
			ck.NoError(err)
			seen := 0
			for _, rec := range events {
				ev, err := rec.Decode()
				ck.NoError(err)
				if ev.GetMessageDelivered().GetMessageId() == row {
					seen++
				}
			}
			ck.Eq(1, seen, "two commands, one row receipt")
		})
	}
}

var errClearConsume = errors.New("injected consume failure")

type clearConsumeFailure struct {
	inbox.Store
	fail bool
}

func (s *clearConsumeFailure) MarkConsumed(ctx context.Context, ids []string) error {
	if s.fail {
		s.fail = false
		return errClearConsume
	}
	return s.Store.MarkConsumed(ctx, ids)
}
