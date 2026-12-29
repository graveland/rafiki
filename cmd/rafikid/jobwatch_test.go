package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/clock"
	"go.graveland.dev/rafiki/pkg/eventbuf"
	"go.graveland.dev/rafiki/pkg/execpool"
	"go.graveland.dev/rafiki/pkg/inbox"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/routing"

	"github.com/multigres/testkit/assert"
)

// --- helpers ---

// ackRecorder is the test's jobAcks seam: it records every AckJobExits call as
// "executorID|handle" and can also append into a shared order log when a test
// wants push/ack ordering.
type ackRecorder struct {
	mu  sync.Mutex
	got []string
	log *orderLog // optional: records "ack:<executor>|<handle>" for ordering
}

func (r *ackRecorder) AckJobExits(_ context.Context, executorID string, handles []string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, h := range handles {
		r.got = append(r.got, executorID+"|"+h)
		if r.log != nil {
			r.log.add("ack:" + executorID + "|" + h)
		}
	}
	return nil
}

func (r *ackRecorder) calls() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.got...)
}

// orderLog records the interleaving of pushes and acks.
type orderLog struct {
	mu     sync.Mutex
	events []string
}

func (o *orderLog) add(s string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.events = append(o.events, s)
}

func (o *orderLog) all() []string {
	o.mu.Lock()
	defer o.mu.Unlock()
	return append([]string(nil), o.events...)
}

// orderAcceptRecorder stands in for the durable inbox: it records each
// accepted fragment's key synchronously, on the Push call, so a test can prove
// the fragment was handed to the buffer BEFORE the executor was acked.
type orderAcceptRecorder struct{ log *orderLog }

func (a orderAcceptRecorder) Accept(_ context.Context, in inbox.Inbound) (string, error) {
	a.log.add("push:" + in.Key)
	return "row-" + in.Key, nil
}

// jobEventFixture is settleFixture plus the job-event seams: an ack recorder
// installed as the controller's jobAcks. The five workers and the coordinator
// give the handler deliverable owners to route to.
func jobEventFixture(t *testing.T) (*Controller, *clock.FakeClock, *capturedFlush, *ackRecorder) {
	t.Helper()
	c, clk, cap := settleFixture(t)
	acks := &ackRecorder{}
	c.jobAcks = acks
	store := inbox.NewMemory()
	c.inbox = c.newInboxQueue(store)
	c.evbuf.SetAccepter(notifyAccepter{c: c})
	c.evbuf.SetFlush(func(childID, source string, orphans []inbox.Inbound) {
		ck := assert.NewAborting(t)
		rows, err := store.Pending(t.Context(), childID)
		ck.NoError(err)
		var ids []string
		for _, row := range rows {
			if row.Source == source {
				orphans = append(orphans, row)
				ids = append(ids, row.ID)
			}
		}
		ck.NoError(store.MarkConsumed(t.Context(), ids))
		cap.fn(childID, source, orphans)
	})
	return c, clk, cap, acks
}

func jobRunningEvent(executorID, handle, owner, command string) execpool.JobEvent {
	return execpool.JobEvent{
		ExecutorID: executorID, Kind: execpool.JobEventRunning,
		Handle: handle, Owner: owner, Command: command,
	}
}

func jobExitedEvent(executorID, handle, owner, command string, code int) execpool.JobEvent {
	return execpool.JobEvent{
		ExecutorID: executorID, Kind: execpool.JobEventExited,
		Handle: handle, Owner: owner, Command: command, ExitCode: code,
	}
}

func replayCompleteEvent(executorID string) execpool.JobEvent {
	return execpool.JobEvent{ExecutorID: executorID, Kind: execpool.JobEventReplayComplete}
}

func jobReplayStartEvent(executorID string) execpool.JobEvent {
	return execpool.JobEvent{ExecutorID: executorID, Kind: execpool.JobEventReplayStart}
}

// The no-loss rule, pinned directly: the exit fragment must be accepted by the
// buffer BEFORE the executor is acked. Reversing them means a crash between the
// two loses the notification the ack promised was delivered.
func TestJobEventExitedPushesThenAcks(t *testing.T) {
	c, clk, _, acks := jobEventFixture(t)
	order := &orderLog{}
	acks.log = order
	c.evbuf.SetAccepter(orderAcceptRecorder{log: order})

	c.handleJobEvent(jobRunningEvent("exec-1", "h1", "c_coord", "make check"))
	c.handleJobEvent(jobExitedEvent("exec-1", "h1", "c_coord", "make check", 3))
	clk.Advance(6 * time.Second)

	assert.NewAborting(t).EqDeep([]string{"push:h1", "ack:exec-1|h1"}, order.all(),
		"the fragment must be pushed before the ack")
}

type jobAcceptFunc func(context.Context, inbox.Inbound) (string, error)

func (f jobAcceptFunc) Accept(ctx context.Context, in inbox.Inbound) (string, error) {
	return f(ctx, in)
}

func TestRecoveryPlaceholderAcceptsJobExitBeforeAck(t *testing.T) {
	c, _, _, acks := jobEventFixture(t)
	const childID = "c_w1"
	c.st.SetStatus(childID, protocol.StatusExited)
	ck := assert.NewAborting(t)
	ck.NoError(c.st.Update(childID, func(s *childstore.Session) { s.RecoveryPlaceholder = true }))

	order := &orderLog{}
	acks.log = order
	c.evbuf.SetAccepter(jobAcceptFunc(func(ctx context.Context, in inbox.Inbound) (string, error) {
		id, err := (notifyAccepter{c: c}).Accept(ctx, in)
		if err == nil {
			order.add("accepted:" + in.Key)
		}
		return id, err
	}))

	c.handleJobEvent(jobReplayStartEvent("exec-1"))
	c.handleJobEvent(jobExitedEvent("exec-1", "h1", childID, "echo done", 0))
	ck.EqDeep([]string{"accepted:h1", "ack:exec-1|h1"}, order.all(),
		"a recovering owner must have its exit persisted before the ack")
	rows, err := c.inboxStore.Pending(t.Context(), childID)
	ck.NoError(err)
	ck.Len(rows, 1)
	ck.Eq("h1", rows[0].Key)
}

func TestJobEventRetriesFailedAcceptForLiveOwner(t *testing.T) {
	testJobExitRetry(t, false)
}

func TestRecoveryPlaceholderRetriesFailedJobExitAccept(t *testing.T) {
	testJobExitRetry(t, true)
}

func testJobExitRetry(t *testing.T, recovering bool) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		c, clk, delivered, acks := jobEventFixture(t)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		c.baseCtx = ctx
		const childID = "c_coord"
		ck := assert.NewAborting(t)
		if recovering {
			c.st.SetStatus(childID, protocol.StatusExited)
			ck.NoError(c.st.Update(childID, func(s *childstore.Session) { s.RecoveryPlaceholder = true }))
		}
		order := &orderLog{}
		acks.log = order
		attempts := 0
		allowAccept := make(chan struct{})
		c.evbuf.SetAccepter(jobAcceptFunc(func(ctx context.Context, in inbox.Inbound) (string, error) {
			attempts++
			if attempts == 1 {
				return "", errors.New("inbox unavailable")
			}
			select {
			case <-ctx.Done():
				return "", ctx.Err()
			case <-allowAccept:
			}
			id, err := (notifyAccepter{c: c}).Accept(ctx, in)
			if err == nil {
				order.add("accepted:" + in.Key)
			}
			return id, err
		}))

		ev := jobExitedEvent("exec-1", "h1", childID, "echo done", 0)
		c.handleJobEvent(ev)
		clk.Advance(6 * time.Second)
		if recovering {
			ck.Empty(delivered.batches(), "a placeholder must not receive an in-memory notice")
		} else {
			ck.EqDeep([]capturedBatch{{childID, jobEventSource, []string{c.jobExitNotice(ev)}}}, delivered.batches(),
				"the live owner must receive the fallback before the durable retry succeeds")
		}
		time.Sleep(time.Second) // Virtual time: enter the first retry without unblocking its accept.
		synctest.Wait()
		ck.Eq(2, attempts, "retry without waiting for a new subscription")
		ck.Empty(acks.calls(), "the exit must remain unacked while acceptance is blocked")
		close(allowAccept)
		synctest.Wait()
		ck.EqDeep([]string{"accepted:h1", "ack:exec-1|h1"}, order.all())
		rows, err := c.inboxStore.Pending(t.Context(), childID)
		ck.NoError(err)
		ck.Len(rows, 1)
		ck.Eq("h1", rows[0].Key)
		ck.Eq(jobEventSource, rows[0].Source)
		ck.Eq(inbox.ModePrompt, rows[0].Mode)
	})
}

func TestRecoveryPlaceholderJobExitRetryOutlivesThirtySeconds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, clk, delivered, acks := jobEventFixture(t)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		c.baseCtx = ctx
		const id = "c_w1"
		ck := assert.NewAborting(t)
		c.st.SetStatus(id, protocol.StatusExited)
		ck.NoError(c.st.Update(id, func(s *childstore.Session) { s.RecoveryPlaceholder = true }))
		start := time.Now()
		c.evbuf.SetAccepter(jobAcceptFunc(func(ctx context.Context, in inbox.Inbound) (string, error) {
			if time.Since(start) < 35*time.Second {
				return "", errors.New("inbox unavailable")
			}
			return (notifyAccepter{c: c}).Accept(ctx, in)
		}))
		c.handleJobEvent(jobExitedEvent("exec-1", "h1", id, "echo done", 0))
		time.Sleep(34 * time.Second) // Virtual time.
		synctest.Wait()
		ck.Empty(acks.calls())
		time.Sleep(35 * time.Second)
		synctest.Wait()
		ck.EqDeep([]string{"exec-1|h1"}, acks.calls(), "accept and ack without a new subscription")
		rows, err := c.inboxStore.Pending(t.Context(), id)
		ck.NoError(err)
		ck.Len(rows, 1)
		clk.Advance(6 * time.Second)
		ck.Len(delivered.batches(), 1, "only the durable row should be delivered")
	})
}

func TestRecoveryPlaceholderJobExitRetryDropsClosedOwner(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, clk, delivered, acks := jobEventFixture(t)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		c.baseCtx = ctx
		const id = "c_w1"
		ck := assert.NewAborting(t)
		c.st.SetStatus(id, protocol.StatusExited)
		ck.NoError(c.st.Update(id, func(s *childstore.Session) { s.RecoveryPlaceholder = true }))
		attempts := 0
		c.evbuf.SetAccepter(jobAcceptFunc(func(context.Context, inbox.Inbound) (string, error) {
			attempts++
			return "", errors.New("inbox unavailable")
		}))
		c.handleJobEvent(jobExitedEvent("exec-1", "h1", id, "echo done", 0))
		synctest.Wait()
		ck.Empty(acks.calls())
		c.st.Delete(id)
		time.Sleep(time.Minute) // Virtual time.
		synctest.Wait()
		ck.EqDeep([]string{"exec-1|h1"}, acks.calls())
		ck.Eq(1, attempts, "no durable write once the owner is gone")
		ck.Empty(c.jobExits, "the flight must finish")
		clk.Advance(6 * time.Second)
		ck.Empty(delivered.batches())
	})
}

func TestRecoveryPlaceholderJobExitFallbackOnResume(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newTestController(t)
		// Resume starts a real engine, which warms the catalog asynchronously.
		// Serve that request entirely in the bubble; never fall through to DNS
		// or socket I/O, even on unexpected requests.
		catalogRequested := make(chan struct{})
		var catalogRequests atomic.Int32
		c.SetCatalog(routing.NewModelCatalog(&http.Client{Transport: modelsTestTransport(func(req *http.Request) (*http.Response, error) {
			if n := catalogRequests.Add(1); n == 1 {
				close(catalogRequested)
			} else {
				t.Errorf("unexpected additional catalog request (%d)", n)
			}
			if req.Method != http.MethodGet || req.URL.String() != "https://openrouter.ai/api/v1/models" {
				t.Errorf("unexpected catalog request: %s %s", req.Method, req.URL)
				return nil, errors.New("unexpected catalog request")
			}
			return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(`{"data":[]}`))}, nil
		})}, time.Hour, slog.New(slog.DiscardHandler)))
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		const id = "c_recovered"
		seedExitedFundiChild(t, c, id, "", nil)
		ck := assert.NewAborting(t)
		ck.NoError(c.st.Update(id, func(s *childstore.Session) { s.RecoveryPlaceholder = true }))
		clk := clock.NewFakeClock(time.Unix(0, 0))
		c.evbuf = eventbuf.New(eventbuf.Config{Debounce: time.Second}, clk)
		delivered := &capturedFlush{}
		c.evbuf.SetFlush(delivered.fn)
		acks := &ackRecorder{}
		c.jobAcks = acks
		c.baseCtx = ctx
		attempts := 0
		c.evbuf.SetAccepter(jobAcceptFunc(func(ctx context.Context, _ inbox.Inbound) (string, error) {
			attempts++
			if attempts == 1 {
				return "", errors.New("inbox unavailable")
			}
			<-ctx.Done()
			return "", ctx.Err()
		}))
		ev := jobExitedEvent("exec-1", "h1", id, "echo done", 0)
		c.handleJobEvent(ev)
		clk.Advance(2 * time.Second)
		ck.Empty(delivered.batches())
		time.Sleep(jobExitRetryInitial) // Virtual time: suspend the retry inside Accept.
		synctest.Wait()
		ck.Eq(2, attempts)
		_, err := c.Resume(t.Context(), id, "")
		ck.NoError(err)
		clk.Advance(2 * time.Second)
		ck.EqDeep([]capturedBatch{{id, jobEventSource, []string{c.jobExitNotice(ev)}}}, delivered.batches())
		ck.Empty(acks.calls(), "the orphan is not a durable accept")
		// Wait for the transport, not for the whole bubble: the resumed
		// child's live pipes are blocked on real I/O until cleanup.
		<-catalogRequested
	})
}

func TestJobEventRetryDeduplicatesReplays(t *testing.T) {
	for _, recoveredByReplay := range []bool{false, true} {
		name := "retry"
		if recoveredByReplay {
			name = "replay"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c, clk, delivered, acks := jobEventFixture(t)
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				c.baseCtx = ctx
				var attempts atomic.Int32
				var recovered atomic.Bool
				c.evbuf.SetAccepter(jobAcceptFunc(func(ctx context.Context, in inbox.Inbound) (string, error) {
					attempts.Add(1)
					if !recovered.Load() {
						return "", errors.New("inbox unavailable")
					}
					return (notifyAccepter{c: c}).Accept(ctx, in)
				}))
				ck := assert.NewAborting(t)
				ev := jobExitedEvent("exec-1", "h1", "c_coord", "echo done", 0)
				replay := func() {
					c.handleJobEvent(jobReplayStartEvent(ev.ExecutorID))
					c.handleJobEvent(ev)
					c.handleJobEvent(replayCompleteEvent(ev.ExecutorID))
				}
				c.handleJobEvent(ev)
				clk.Advance(6 * time.Second)
				const replays = 10
				for range replays {
					replay()
					clk.Advance(6 * time.Second) // Flush each replay separately, defeating coalescing.
				}
				ck.Len(delivered.batches(), 1, "only one orphan delivery across all replays")
				ck.Empty(acks.calls())
				synctest.Wait()
				before := attempts.Load()
				time.Sleep(jobExitRetryInitial) // Virtual time.
				synctest.Wait()
				ck.Eq(before+1, attempts.Load(), "exactly one retry worker attempted acceptance")
				recovered.Store(true)
				if recoveredByReplay {
					replay()
					ck.EqDeep([]string{"exec-1|h1"}, acks.calls(), "replay completes the sleeping retry")
				}
				time.Sleep(time.Minute)
				synctest.Wait()
				ck.Eq(before+2, attempts.Load(), "no attempt after the flight completed")
				ck.EqDeep([]string{"exec-1|h1"}, acks.calls())
				ck.Empty(c.jobExits)
			})
		})
	}
}

func TestJobEventRetryStopsOnShutdown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, _, _, acks := jobEventFixture(t)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		c.baseCtx = ctx
		attempts := 0
		var stopped bool
		c.evbuf.SetAccepter(jobAcceptFunc(func(ctx context.Context, _ inbox.Inbound) (string, error) {
			attempts++
			if attempts == 1 {
				return "", errors.New("inbox unavailable")
			}
			<-ctx.Done()
			stopped = errors.Is(ctx.Err(), context.Canceled)
			return "", ctx.Err()
		}))

		c.handleJobEvent(jobExitedEvent("exec-1", "h1", "c_coord", "echo done", 0))
		time.Sleep(time.Second) // Virtual time: start a retry and block it in Accept.
		synctest.Wait()
		ck := assert.NewAborting(t)
		ck.Eq(2, attempts)
		cancel()
		synctest.Wait()
		ck.True(stopped, "shutdown must cancel the in-flight accept")
		time.Sleep(time.Minute) // Virtual time: expose any retries scheduled after shutdown.
		synctest.Wait()
		ck.Eq(2, attempts)
		ck.Empty(acks.calls())
		ck.Empty(c.jobExits, "shutdown must clear the flight")
		// synctest also requires every goroutine in the bubble to exit.
	})
}

// An exit for a child that can no longer receive the news (it exited) is still
// acked — the executor may drop it — but nothing is pushed: there is nobody to
// tell. Acking is what stops the executor replaying it forever.
func TestJobEventExitedForExitedChildAcksWithoutPush(t *testing.T) {
	c, clk, cap, acks := jobEventFixture(t)
	c.st.SetStatus("c_w1", protocol.StatusExited)

	c.handleJobEvent(jobExitedEvent("exec-1", "h1", "c_w1", "make check", 0))
	clk.Advance(6 * time.Second)

	assert.NewAborting(t).Empty(cap.batches(), "an exited child must not be pushed to")
	assert.NewAborting(t).EqDeep([]string{"exec-1|h1"}, acks.calls(), "the exit must still be acked")
}

// A job that was running at the end of one subscription and is NOT running at
// the next one's replay is gone: the executor that held it no longer knows it,
// and neither its output nor its exit survived.
func TestJobEventReplayCompleteReportsGoneHandles(t *testing.T) {
	ck := assert.NewAborting(t)
	c, clk, cap, _ := jobEventFixture(t)

	// First replay: h1 and h2 are both running.
	c.handleJobEvent(jobReplayStartEvent("exec-1"))
	c.handleJobEvent(jobRunningEvent("exec-1", "h1", "c_coord", "make check"))
	c.handleJobEvent(jobRunningEvent("exec-1", "h2", "c_coord", "npm test"))
	c.handleJobEvent(replayCompleteEvent("exec-1"))

	// A later replay reports only h1 still running: h2 is gone.
	c.handleJobEvent(jobReplayStartEvent("exec-1"))
	c.handleJobEvent(jobRunningEvent("exec-1", "h1", "c_coord", "make check"))
	c.handleJobEvent(replayCompleteEvent("exec-1"))
	clk.Advance(6 * time.Second)

	batches := cap.batches()
	ck.Len(batches, 1, "want exactly one gone fragment, got")
	ck.Eq("c_coord", batches[0].childID, "gone fragment went to")
	ck.Eq(jobEventSource, batches[0].source, "source")
	ck.Len(batches[0].fragments, 1, "want exactly one fragment, got")
	frag := batches[0].fragments[0]
	ck.StrContains(frag, "h2", "the gone fragment must name the lost handle")
	ck.StrContains(frag, "no longer on its executor", "the fragment must say the job is gone")
	ck.NotStrContains(frag, "h1", "the still-running handle must not be reported gone")
}

func TestJobEventAbandonedReplayReportsNothingAndResets(t *testing.T) {
	for _, tc := range []struct {
		name    string
		partial bool
	}{
		{name: "consecutive_starts"},
		{name: "abandoned_partial_replay", partial: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ck := assert.NewAborting(t)
			c, clk, cap, acks := jobEventFixture(t)
			const executor = "exec-1"
			h1 := jobRunningEvent(executor, "h1", "c_coord", "make check")
			h2 := jobRunningEvent(executor, "h2", "c_coord", "npm test")

			c.handleJobEvent(jobReplayStartEvent(executor))
			c.handleJobEvent(h1)
			c.handleJobEvent(h2)
			c.handleJobEvent(replayCompleteEvent(executor))

			c.handleJobEvent(jobReplayStartEvent(executor))
			if tc.partial {
				// h2 is seen only by the replay that never completes.
				c.handleJobEvent(h2)
			}
			c.handleJobEvent(jobReplayStartEvent(executor))
			clk.Advance(6 * time.Second)
			ck.Empty(cap.batches(), "starting a retry must not reconcile the abandoned replay")

			c.handleJobEvent(h1)
			clk.Advance(6 * time.Second)
			ck.Empty(cap.batches(), "the retry must not reconcile before ReplayComplete")

			c.handleJobEvent(replayCompleteEvent(executor))
			clk.Advance(6 * time.Second)
			batches := cap.batches()
			ck.Len(batches, 1, "only the completed retry may report a gone job")
			ck.Eq("c_coord", batches[0].childID, "gone fragment owner")
			ck.Eq(jobEventSource, batches[0].source, "gone fragment source")
			ck.Len(batches[0].fragments, 1, "expected exactly one gone fragment")
			frag := batches[0].fragments[0]
			ck.StrContains(frag, "h2", "h2 is gone even if seen by the abandoned replay")
			ck.StrContains(frag, "no longer on its executor", "the fragment must say the job is gone")
			ck.NotStrContains(frag, "h1", "h1 was seen in the completed retry")
			ck.Empty(acks.calls(), "gone notices must not ack a job exit")
		})
	}
}

// The first subscription after a daemon start has an empty running set, so its
// ReplayComplete reports nothing gone. Reporting everything the executor did
// NOT replay would spam every child on every reconnect.
func TestJobEventFirstReplayReportsNothingGone(t *testing.T) {
	c, clk, cap, _ := jobEventFixture(t)

	c.handleJobEvent(jobReplayStartEvent("exec-1"))
	c.handleJobEvent(replayCompleteEvent("exec-1"))
	clk.Advance(6 * time.Second)

	assert.NewAborting(t).Empty(cap.batches(), "the first replay must report nothing gone")
}

// A handle whose Running was learned from the CURRENT replay's own stream is in
// the replay set, so the ReplayComplete that closes that replay must NOT call
// it gone — the executor just told us it is still running.
func TestJobEventRunningLearnedThisReplayIsNotGone(t *testing.T) {
	c, clk, cap, _ := jobEventFixture(t)

	c.handleJobEvent(jobReplayStartEvent("exec-1"))
	c.handleJobEvent(jobRunningEvent("exec-1", "h1", "c_coord", "make check"))
	c.handleJobEvent(replayCompleteEvent("exec-1"))
	clk.Advance(6 * time.Second)

	assert.NewAborting(t).Empty(cap.batches(), "a job running at replay time must not be reported gone")
}

// A job the agent killed itself is not "gone": gone means an executor restart
// lost it. boundExecutor.KillJob drops the handle from the running set, so the
// next replay must report nothing.
func TestJobEventSelfKillIsNotReportedGone(t *testing.T) {
	c, clk, cap, _ := jobEventFixture(t)

	// h1 is running on exec-1, learned in a first replay.
	c.handleJobEvent(jobReplayStartEvent("exec-1"))
	c.handleJobEvent(jobRunningEvent("exec-1", "h1", "c_coord", "make check"))
	c.handleJobEvent(replayCompleteEvent("exec-1"))

	// The agent kills it: boundExecutor.KillJob calls the binder, which lands
	// here.
	c.forgetRunningJob("exec-1", "h1")

	// The next replay reports nothing running. Without the kill dropping the
	// entry, h1 would be reported gone.
	c.handleJobEvent(jobReplayStartEvent("exec-1"))
	c.handleJobEvent(replayCompleteEvent("exec-1"))
	clk.Advance(6 * time.Second)

	assert.NewAborting(t).Empty(cap.batches(), "a self-killed job must never be reported gone")
}

// A job killed by the daemon's own workspace release is not "gone" either: the
// executor publishes no exit for it, so releaseWorkspace drops it, and the next
// replay must report nothing.
func TestJobEventReleasedWorkspaceIsNotReportedGone(t *testing.T) {
	c, clk, cap, _ := jobEventFixture(t)
	c.execPool = &fakePool{}

	c.handleJobEvent(jobReplayStartEvent("exec-1"))
	running := jobRunningEvent("exec-1", "h1", "c_coord", "make check")
	running.WorkspaceID = "ws-1"
	c.handleJobEvent(running)
	c.handleJobEvent(replayCompleteEvent("exec-1"))

	c.releaseWorkspace(t.Context(), "exec-1", "ws-1")

	c.handleJobEvent(jobReplayStartEvent("exec-1"))
	c.handleJobEvent(replayCompleteEvent("exec-1"))
	clk.Advance(6 * time.Second)

	assert.NewAborting(t).Empty(cap.batches(), "a job the daemon released must never be reported gone")
}

// A stopping daemon leaves its children to the next one, so it must not kill
// what they wait for. A workspace without a job is released as ever, and once
// the child really ends the workspace of its job can be found and released.
func TestStoppingDaemonKeepsAWorkspaceWithARunningJob(t *testing.T) {
	ck := assert.NewAborting(t)
	c, _, _, _ := jobEventFixture(t)
	pool := &fakePool{}
	c.execPool = pool
	running := jobRunningEvent("exec-1", "h1", "c_coord", "make check")
	running.WorkspaceID = "ws-1"
	c.handleJobEvent(running)

	c.stopping.Store(true)
	c.releaseWorkspace(t.Context(), "exec-1", "ws-1")
	ck.Empty(pool.released, "the job's workspace must survive the daemon")
	ck.Eq(1, c.runningJobsFor("c_coord"))
	c.releaseWorkspace(t.Context(), "exec-1", "ws-2")
	ck.EqDeep([]wsRelease{{"exec-1", "ws-2"}}, pool.released, "nothing runs in it")

	c.stopping.Store(false)
	ck.EqDeep([]jobWorkspace{{"exec-1", "ws-1"}}, c.jobWorkspacesOf("c_coord"))
	ck.Empty(c.jobWorkspacesOf("c_other"))
	c.releaseWorkspace(t.Context(), "exec-1", "ws-1")
	ck.Eq(0, c.runningJobsFor("c_coord"))
}

// A job started LIVE (after a subscription's ReplayComplete) that is missing
// from the NEXT replay is gone. This is F2's scenario: without an explicit
// replay phase the live Running leaks into the seen-set, so the next replay
// skips the lost handle and never reports it — for a whole reconnect cycle.
func TestJobEventLiveJobMissingFromNextReplayIsGone(t *testing.T) {
	ck := assert.NewAborting(t)
	c, clk, cap, _ := jobEventFixture(t)

	// Replay 1: the executor reports h1 running.
	c.handleJobEvent(jobReplayStartEvent("exec-1"))
	c.handleJobEvent(jobRunningEvent("exec-1", "h1", "c_coord", "make check"))
	c.handleJobEvent(replayCompleteEvent("exec-1"))

	// h2 starts LIVE, after the replay: not a replayed event.
	c.handleJobEvent(jobRunningEvent("exec-1", "h2", "c_coord", "npm test"))

	// Replay 2: the executor reports only h1 — it has lost h2.
	c.handleJobEvent(jobReplayStartEvent("exec-1"))
	c.handleJobEvent(jobRunningEvent("exec-1", "h1", "c_coord", "make check"))
	c.handleJobEvent(replayCompleteEvent("exec-1"))
	clk.Advance(6 * time.Second)

	batches := cap.batches()
	ck.Len(batches, 1, "want exactly one gone fragment, got")
	ck.Len(batches[0].fragments, 1, "want exactly one fragment, got")
	frag := batches[0].fragments[0]
	ck.StrContains(frag, "h2", "the live-started, now-lost handle must be reported gone")
	ck.NotStrContains(frag, "h1", "the still-running handle must not be reported gone")
}

// A repeated exit collapses on the (child, source, handle) key while the first
// fragment is still pending, so the child reads one notice, not two. This is
// what lets an unacked exit be replayed without double-notifying.
func TestJobEventDuplicateExitCollapses(t *testing.T) {
	c, clk, cap, acks := jobEventFixture(t)

	c.handleJobEvent(jobExitedEvent("exec-1", "h1", "c_coord", "make check", 0))
	c.handleJobEvent(jobExitedEvent("exec-1", "h1", "c_coord", "make check", 0))
	clk.Advance(6 * time.Second)

	batches := cap.batches()
	assert.NewAborting(t).False(len(batches) != 1 || len(batches[0].fragments) != 1,
		"a duplicate exit must collapse to one fragment, got %+v", batches)
	assert.NewAborting(t).Len(acks.calls(), 2, "each exit is acked; got")
}

// A gone notice is the only copy of a fact that exists nowhere else — the
// executor has just reported it does not know the handle, so replay can never
// back the retry — and a job-waiting child's compensating settle hangs on it
// (notifyTurnEnd). So it retries until accepted like an exit notice, and it is
// NEVER acked: there is no executor record to protect.
func TestJobEventGoneNoticeRetriesFailedAccept(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, clk, delivered, acks := jobEventFixture(t)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		c.baseCtx = ctx
		const childID = "c_coord"
		ck := assert.NewAborting(t)
		order := &orderLog{}
		acks.log = order
		attempts := 0
		allowAccept := make(chan struct{})
		c.evbuf.SetAccepter(jobAcceptFunc(func(ctx context.Context, in inbox.Inbound) (string, error) {
			attempts++
			if attempts == 1 {
				return "", errors.New("inbox unavailable")
			}
			select {
			case <-ctx.Done():
				return "", ctx.Err()
			case <-allowAccept:
			}
			id, err := (notifyAccepter{c: c}).Accept(ctx, in)
			if err == nil {
				order.add("accepted:" + in.Key)
			}
			return id, err
		}))

		// First replay: h1 and h2 both running. Second reports only h1: h2 is
		// gone, and its notice's first durable accept fails.
		c.handleJobEvent(jobReplayStartEvent("exec-1"))
		c.handleJobEvent(jobRunningEvent("exec-1", "h1", childID, "make check"))
		c.handleJobEvent(jobRunningEvent("exec-1", "h2", childID, "npm test"))
		c.handleJobEvent(replayCompleteEvent("exec-1"))
		c.handleJobEvent(jobReplayStartEvent("exec-1"))
		c.handleJobEvent(jobRunningEvent("exec-1", "h1", childID, "make check"))
		c.handleJobEvent(replayCompleteEvent("exec-1"))
		clk.Advance(6 * time.Second)

		gone := c.jobGoneNotice(childID, "exec-1", "h2", "npm test")
		ck.EqDeep([]capturedBatch{{childID, jobEventSource, []string{gone}}}, delivered.batches(),
			"the live owner must receive the fallback before the durable retry succeeds")
		time.Sleep(time.Second) // Virtual time: enter the first retry without unblocking its accept.
		synctest.Wait()
		ck.Eq(2, attempts, "the gone notice retries without waiting for a new subscription")
		ck.Empty(acks.calls(), "a gone notice must remain unacked while acceptance is blocked")
		close(allowAccept)
		synctest.Wait()
		ck.EqDeep([]string{"accepted:h2"}, order.all(),
			"the retry lands the durable row and still never acks a gone notice")
		rows, err := c.inboxStore.Pending(t.Context(), childID)
		ck.NoError(err)
		ck.Len(rows, 1)
		ck.Eq("h2", rows[0].Key)
		ck.Eq(jobEventSource, rows[0].Source)
		ck.Empty(c.jobGones, "the flight must finish once accepted")
	})
}

// A gone flight must not swallow a live exit for the same handle: they live in
// separate maps, so an executor that reports a handle gone and then exits it
// anyway gets the exit delivered and acked (the coalescer keeps the exit, the
// newest row for the key, which is the right last word).
func TestJobEventLiveExitAfterGoneStillDeliversAndAcks(t *testing.T) {
	ck := assert.NewAborting(t)
	c, clk, cap, acks := jobEventFixture(t)

	c.handleJobEvent(jobReplayStartEvent("exec-1"))
	c.handleJobEvent(jobRunningEvent("exec-1", "h1", "c_coord", "make check"))
	c.handleJobEvent(replayCompleteEvent("exec-1"))
	c.handleJobEvent(jobReplayStartEvent("exec-1"))
	c.handleJobEvent(replayCompleteEvent("exec-1")) // h1 is reported gone
	c.handleJobEvent(jobExitedEvent("exec-1", "h1", "c_coord", "make check", 0))
	clk.Advance(6 * time.Second)

	batches := cap.batches()
	ck.Len(batches, 1, "the notices coalesce on the handle key; got %+v", batches)
	frag := strings.Join(batches[0].fragments, "\n")
	ck.StrContains(frag, "finished with exit code 0", "the exit must be the surviving fragment")
	ck.NotStrContains(frag, "no longer on its executor", "the gone notice must not outshout the exit")
	ck.EqDeep([]string{"exec-1|h1"}, acks.calls(), "the live exit is acked")
	ck.Empty(c.jobGones, "the gone flight must finish on its own acceptance")
}

// The resume sweep claims failed gone flights alongside failed exit flights,
// so a resumed child hears a pending gone notice immediately instead of
// whenever the durable retry next lands.
func TestJobNoticeFallbackSweepClaimsGoneAndExitFlights(t *testing.T) {
	ck := assert.NewAborting(t)
	c, _, _, _ := jobEventFixture(t)
	goneFlight := &jobExitFlight{
		key: jobExitKey{"exec-1", "h1"}, gone: true,
		ev:     execpool.JobEvent{ExecutorID: "exec-1", Handle: "h1", Owner: "c_coord", Command: "npm test"},
		failed: true, done: make(chan struct{}),
	}
	exitFlight := &jobExitFlight{
		key:    jobExitKey{"exec-1", "h2"},
		ev:     jobExitedEvent("exec-1", "h2", "c_coord", "make check", 0),
		failed: true, done: make(chan struct{}),
	}
	foreign := &jobExitFlight{
		key: jobExitKey{"exec-2", "h3"}, gone: true,
		ev:     execpool.JobEvent{ExecutorID: "exec-2", Handle: "h3", Owner: "c_other", Command: "x"},
		failed: true, done: make(chan struct{}),
	}
	c.jobExitMu.Lock()
	c.jobGones = map[jobExitKey]*jobExitFlight{goneFlight.key: goneFlight, foreign.key: foreign}
	c.jobExits = map[jobExitKey]*jobExitFlight{exitFlight.key: exitFlight}
	claimed := c.claimJobNoticeFallbacksLocked("c_coord")
	c.jobExitMu.Unlock()

	ck.Len(claimed, 2, "a failed gone flight and a failed exit flight are both claimed; got %+v", claimed)
	ck.True(goneFlight.orphaned, "the gone flight was claimed")
	ck.True(exitFlight.orphaned, "the exit flight was claimed")
	ck.False(foreign.orphaned, "another child's flight is never claimed")
}

// A child's binding must not outlive the child. Close already dropped it, but
// Close is OPTIONAL — a child that exits and is never closed would otherwise
// hold its boundExecutor, and the executor client it references, for the
// daemon's lifetime. This drives the real exit path (Kill waits for cm.Remove,
// the final step of handleChildExit) rather than calling handleChildExit by
// hand, because the drop has to sit on that path to be worth anything.
func TestExitDropsTheChildsBoundExecutor(t *testing.T) {
	c := assert.NewAborting(t)
	ctrl := newTestController(t)
	childID := spawnTestChild(t, ctrl, nil)
	ctrl.noteBoundExecutor(childID, newBoundExecutor(childID, newFakeBinder()))

	c.NotNil(ctrl.boundExecutorFor(childID), "the fixture did not retain a binding to begin with")

	killCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, err := ctrl.Kill(killCtx, childID, 2*time.Second, 500*time.Millisecond)
	c.NoError(err, "kill")
	waitForExited(t, ctrl.st, childID, 5*time.Second)

	c.Nil(ctrl.boundExecutorFor(childID), "an exited child still holds its boundExecutor; nothing will ever drop it")
}

// A child that can reach SEVERAL executors has to be told which one ran the job:
// the follow-up bash_output must name it, and a bare handle is ambiguous the
// moment two machines are in play. A single-executor child's notice is unchanged
// byte for byte — it has nothing to disambiguate.
func TestJobExitNoticeNamesExecutorWhenMulti(t *testing.T) {
	ck := assert.NewAborting(t)

	multi, clk, cap, _ := jobEventFixture(t)
	fb := newFakeBinder()
	fb.reachableTo("ublk-s1", "ublk-c1")
	fb.mu.Lock()
	fb.machines["ublk-s1"] = "box-1"
	fb.mu.Unlock()
	multi.noteBoundExecutor("c_coord", newBoundExecutor("c_coord", fb))
	// The live row is what names the machine in the bash_output argument.
	multi.execPool = &fakePool{live: []execpool.LiveExecutor{nativeExec("ublk-s1", "box-1", "")}}
	multi.handleJobEvent(jobExitedEvent("ublk-s1", "h1", "c_coord", "make check", 3))
	clk.Advance(6 * time.Second)

	batches := cap.batches()
	ck.Len(batches, 1, "want one fragment, got %+v", batches)
	ck.Eq(`background job h1 (make check) on box-1 finished with exit code 3. `+
		`Read what it printed with bash_output {"handle":"h1","executor":"box-1"}.`,
		batches[0].fragments[0], "the multi-executor notice must name the executor, both for reading and for the follow-up call")

	single, clk2, cap2, _ := jobEventFixture(t)
	fb2 := newFakeBinder()
	fb2.reachableTo("ublk-s1")
	single.noteBoundExecutor("c_coord", newBoundExecutor("c_coord", fb2))
	single.handleJobEvent(jobExitedEvent("ublk-s1", "h1", "c_coord", "make check", 3))
	clk2.Advance(6 * time.Second)

	batches = cap2.batches()
	ck.Len(batches, 1, "want one fragment, got %+v", batches)
	ck.Eq(`background job h1 (make check) finished with exit code 3. `+
		`Read what it printed with bash_output {"handle":"h1"}.`,
		batches[0].fragments[0], "a single-executor child's notice is unchanged byte for byte")
}

// The same rule for a job an executor restart lost: name the machine when the
// child can reach more than one, so "re-run it" is actionable.
func TestJobGoneNoticeNamesExecutorWhenMulti(t *testing.T) {
	ck := assert.NewAborting(t)

	multi, clk, cap, _ := jobEventFixture(t)
	fb := newFakeBinder()
	fb.reachableTo("ublk-s1", "ublk-c1")
	fb.mu.Lock()
	fb.machines["ublk-s1"] = "box-1"
	fb.mu.Unlock()
	multi.noteBoundExecutor("c_coord", newBoundExecutor("c_coord", fb))

	multi.handleJobEvent(jobReplayStartEvent("ublk-s1"))
	multi.handleJobEvent(jobRunningEvent("ublk-s1", "h1", "c_coord", "make check"))
	multi.handleJobEvent(replayCompleteEvent("ublk-s1"))
	multi.handleJobEvent(jobReplayStartEvent("ublk-s1"))
	multi.handleJobEvent(replayCompleteEvent("ublk-s1"))
	clk.Advance(6 * time.Second)

	batches := cap.batches()
	ck.Len(batches, 1, "want one gone fragment, got %+v", batches)
	ck.StrContains(batches[0].fragments[0], "on box-1 is no longer on its executor",
		"the gone notice must name the executor; got %q", batches[0].fragments[0])

	single, clk2, cap2, _ := jobEventFixture(t)
	fb2 := newFakeBinder()
	fb2.reachableTo("ublk-s1")
	single.noteBoundExecutor("c_coord", newBoundExecutor("c_coord", fb2))
	single.handleJobEvent(jobReplayStartEvent("ublk-s1"))
	single.handleJobEvent(jobRunningEvent("ublk-s1", "h1", "c_coord", "make check"))
	single.handleJobEvent(replayCompleteEvent("ublk-s1"))
	single.handleJobEvent(jobReplayStartEvent("ublk-s1"))
	single.handleJobEvent(replayCompleteEvent("ublk-s1"))
	clk2.Advance(6 * time.Second)

	batches = cap2.batches()
	ck.Len(batches, 1, "want one gone fragment, got %+v", batches)
	ck.Eq(`background job h1 (make check) is no longer on its executor: neither what it printed nor `+
		`how it ended can be recovered. Re-run the command if you still need the result.`,
		batches[0].fragments[0], "a single-executor child's gone notice is unchanged byte for byte")
}

// A job that ends between the stop and the resume of a relaunch finds its owner
// exited: the notice is queued for the replacement, not acked and dropped.
func TestJobNoticesDuringARelaunchAreQueued(t *testing.T) {
	ck := assert.NewAborting(t)
	c, _, _, _ := jobEventFixture(t)
	store := inbox.NewMemory()
	c.inbox = c.newInboxQueue(store)
	c.st.MarkExited("c_coord", time.Now(), 0, "", nil, nil)
	pending := func() int {
		rows, err := store.Pending(t.Context(), "c_coord")
		ck.Require().NoError(err)
		return len(rows)
	}

	c.handleJobEvent(jobExitedEvent("exec-1", "h0", "c_coord", "make check", 0))
	ck.Eq(0, pending(), "a child that stays exited is told nothing")

	ck.Require().True(c.spawnClaims.tryClaim("c_coord"))
	defer c.spawnClaims.release("c_coord")
	c.handleJobEvent(jobExitedEvent("exec-1", "h1", "c_coord", "make check", 0))
	ck.Eq(1, pending(), "the exit waits for the replacement")
	c.handleJobEvent(jobReplayStartEvent("exec-1"))
	c.handleJobEvent(replayCompleteEvent("exec-1"))
	c.handleJobEvent(jobRunningEvent("exec-1", "h2", "c_coord", "npm test"))
	c.handleJobEvent(jobReplayStartEvent("exec-1"))
	c.handleJobEvent(replayCompleteEvent("exec-1"))
	ck.Eq(2, pending(), "so does the notice of a lost job")
}

// The exit of a relaunch drops the child's binding. A notice in that window must
// still name the executor when the child's calls have to.
func TestJobNoticesWithoutABindingNameTheExecutor(t *testing.T) {
	ck := assert.NewAborting(t)
	c, _, _, _ := jobEventFixture(t)
	ck.Require().True(c.boundExecutorFor("c_coord") == nil)
	set := func(ids []string) {
		ck.Require().NoError(c.st.Update("c_coord", func(s *childstore.Session) { s.ExecutorSet = ids }))
	}
	ev := jobExitedEvent("exec-1", "h1", "c_coord", "make check", 0)

	set([]string{"exec-1", "exec-2"})
	ck.StrContains(c.jobExitNotice(ev), `"executor":"exec-1"`)
	ck.StrContains(c.jobGoneNotice("c_coord", "exec-1", "h1", "make check"), " on exec-1 ")
	set([]string{"exec-1"})
	ck.False(strings.Contains(c.jobExitNotice(ev), "executor"))
}
