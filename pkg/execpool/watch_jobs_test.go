package execpool

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"

	"go.graveland.dev/rafiki/pkg/executorpb"
	"go.graveland.dev/rafiki/pkg/executorpb/executorpbconnect"
	"go.graveland.dev/rafiki/pkg/fundi/tools"

	"github.com/multigres/testkit/assert"
)

// jobWatchFake is a minimal executor service for the WatchJobs tests. Each
// WatchJobs call increments a counter and invokes onSubscribe with the 1-based
// subscription number and the stream, so a test scripts per-subscription
// behaviour (replay once, fail once, and so on).
type jobWatchFake struct {
	executorpbconnect.UnimplementedExecutorServiceHandler
	executorID string

	onSubscribe func(ctx context.Context, n int, stream *connect.ServerStream[executorpb.WatchJobsResponse]) error

	mu    sync.Mutex
	calls int
	subs  chan int // optional: one send per WatchJobs call
}

func (f *jobWatchFake) Describe(context.Context, *connect.Request[executorpb.DescribeRequest]) (*connect.Response[executorpb.DescribeResponse], error) {
	return connect.NewResponse(&executorpb.DescribeResponse{
		ExecutorId: f.executorID,
		Tools:      []string{"read", "bash"},
	}), nil
}

func (f *jobWatchFake) Health(context.Context, *connect.Request[executorpb.HealthRequest]) (*connect.Response[executorpb.HealthResponse], error) {
	return connect.NewResponse(&executorpb.HealthResponse{}), nil
}

func (f *jobWatchFake) WatchJobs(ctx context.Context, _ *connect.Request[executorpb.WatchJobsRequest], stream *connect.ServerStream[executorpb.WatchJobsResponse]) error {
	f.mu.Lock()
	f.calls++
	n := f.calls
	f.mu.Unlock()
	if f.subs != nil {
		select {
		case f.subs <- n:
		default:
		}
	}
	if f.onSubscribe == nil {
		<-ctx.Done()
		return ctx.Err()
	}
	return f.onSubscribe(ctx, n, stream)
}

func watchRunning(handle, owner, command string) *executorpb.WatchJobsResponse {
	return &executorpb.WatchJobsResponse{
		Event: &executorpb.WatchJobsResponse_Running{Running: &executorpb.JobRunning{
			Handle: handle, Owner: owner, Command: command,
		}},
	}
}

func watchExited(handle, owner, command string, code int32) *executorpb.WatchJobsResponse {
	return &executorpb.WatchJobsResponse{
		Event: &executorpb.WatchJobsResponse_Exited{Exited: &executorpb.JobExited{
			Handle: handle, Owner: owner, Command: command, ExitCode: code,
		}},
	}
}

func watchReplayComplete() *executorpb.WatchJobsResponse {
	return &executorpb.WatchJobsResponse{
		Event: &executorpb.WatchJobsResponse_ReplayComplete{ReplayComplete: &executorpb.ReplayComplete{}},
	}
}

func (f *jobWatchFake) subscriptionCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

// The executor call deadline must clear the bash tool's promote window. The
// executor applies ExecuteRequest.Timeout as the call's context deadline, and a
// bash call that reaches its clamped timeout_ms is promoted by a timer firing
// at exactly that timeout: a deadline at or below it races the promote (the
// select's coin-flip), so a command that should become a background job gets
// killed instead. Pin executorCallTimeout STRICTLY above the bash max, with a
// comfortable margin (not merely send_steps.go's 5s drain slack).
func TestExecutorCallTimeoutClearsTheBashPromoteWindow(t *testing.T) {
	ck := assert.NewAborting(t)
	ck.Greater(tools.MaxBashTimeout, executorCallTimeout,
		"executorCallTimeout must STRICTLY exceed the bash max timeout, or a max-timeout bash call is killed instead of promoted")
	// A literal floor, not the constant's own definition restated: this fails if
	// the margin shrinks below 10s, regardless of how the constant is written.
	ck.GreaterOrEqual(10*time.Second, executorCallTimeout-tools.MaxBashTimeout,
		"the margin over the bash max must be at least 10s")
}

// Use a real Connect stream without pool admission or an inverted socket so
// these tests control the subscription boundaries. The connection lifecycle
// tests below exercise the watcher over the inverted transport.
func jobWatchTestConn(t *testing.T, fake *jobWatchFake) *liveConn {
	t.Helper()
	_, h := executorpbconnect.NewExecutorServiceHandler(fake)
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	httpClient := srv.Client()
	httpClient.Timeout = 5 * time.Second
	lc := &liveConn{
		done: make(chan struct{}),
		client: &executorClient{
			inner: executorpbconnect.NewExecutorServiceClient(httpClient, srv.URL),
		},
	}
	t.Cleanup(lc.shutdown)
	return lc
}

const watchTestExecutor = "exec-jobs"

func sendJobReplay(stream *connect.ServerStream[executorpb.WatchJobsResponse]) error {
	for _, msg := range []*executorpb.WatchJobsResponse{
		watchRunning("h1", "c1", "make check"),
		watchExited("h2", "c2", "npm test", 7),
		watchReplayComplete(),
	} {
		if err := stream.Send(msg); err != nil {
			return err
		}
	}
	return nil
}

func wantJobReplay() []JobEvent {
	return []JobEvent{
		{ExecutorID: watchTestExecutor, Kind: JobEventReplayStart},
		{ExecutorID: watchTestExecutor, Kind: JobEventRunning, Handle: "h1", Owner: "c1", Command: "make check"},
		{ExecutorID: watchTestExecutor, Kind: JobEventExited, Handle: "h2", Owner: "c2", Command: "npm test", ExitCode: 7},
		{ExecutorID: watchTestExecutor, Kind: JobEventReplayComplete},
	}
}

func TestWatchJobsDeliversEventsInOrder(t *testing.T) {
	ck := assert.NewAborting(t)
	p := New(nil)
	lc := jobWatchTestConn(t, &jobWatchFake{
		onSubscribe: func(_ context.Context, _ int, stream *connect.ServerStream[executorpb.WatchJobsResponse]) error {
			return sendJobReplay(stream)
		},
	})

	// Check the entire callback trace on one subscription, through EOF. A
	// prefix of the retrying watcher's callback trace can mix two replays.
	var got []JobEvent
	received, err := p.subscribeJobs(watchTestExecutor, lc, func(ev JobEvent) { got = append(got, ev) })
	ck.NoError(err, "clean stream end")
	ck.True(received, "received replay events")
	ck.EqDeep(wantJobReplay(), got, "one replay must arrive in order without duplicates or omissions")
}

func TestWatchJobsResubscribesAfterStreamEnds(t *testing.T) {
	ck := assert.NewAborting(t)
	p := New(nil)
	fake := &jobWatchFake{
		onSubscribe: func(_ context.Context, n int, stream *connect.ServerStream[executorpb.WatchJobsResponse]) error {
			if n == 1 {
				// Connect hands the watcher a stream before it reads the
				// peer's status. The first attempt ends without replay data.
				return connect.NewError(connect.CodeUnavailable, errors.New("subscription ended before replay"))
			}
			return sendJobReplay(stream)
		},
	}
	lc := jobWatchTestConn(t, fake)
	var got []JobEvent
	p.SetJobEventHandler(func(ev JobEvent) {
		got = append(got, ev)
		if ev.Kind == JobEventReplayComplete {
			lc.shutdown()
		}
	})

	finished := make(chan struct{})
	go func() {
		defer close(finished)
		p.watchJobs(watchTestExecutor, lc)
	}()
	select {
	case <-finished:
	case <-time.After(5 * time.Second):
		t.Fatal("watcher did not deliver the retry's replay and stop")
	}

	want := append([]JobEvent{{ExecutorID: watchTestExecutor, Kind: JobEventReplayStart}}, wantJobReplay()...)
	ck.EqDeep(want, got, "a failed attempt can emit a start, but only the retry delivers a complete replay")
	ck.Eq(2, fake.subscriptionCount(), "exactly one resubscription")
}

type watchJobsFailFirstOpen struct {
	executorpbconnect.ExecutorServiceClient
	failed bool
}

func (c *watchJobsFailFirstOpen) WatchJobs(ctx context.Context, req *connect.Request[executorpb.WatchJobsRequest]) (*connect.ServerStreamForClient[executorpb.WatchJobsResponse], error) {
	if !c.failed {
		c.failed = true
		return nil, errors.New("injected failure before WatchJobs returned a stream")
	}
	return c.ExecutorServiceClient.WatchJobs(ctx, req)
}

type watchJobsHTTPClientFunc func(*http.Request) (*http.Response, error)

func (f watchJobsHTTPClientFunc) Do(req *http.Request) (*http.Response, error) {
	return f(req)
}

func TestWatchJobsReplayStartAccountingAfterEarlyFailures(t *testing.T) {
	for _, tc := range []struct {
		name       string
		failInHTTP bool
	}{
		{name: "before stream"},
		{name: "before server", failInHTTP: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ck := assert.NewAborting(t)
			p := New(nil)
			fake := &jobWatchFake{
				onSubscribe: func(_ context.Context, _ int, stream *connect.ServerStream[executorpb.WatchJobsResponse]) error {
					return sendJobReplay(stream)
				},
			}
			_, h := executorpbconnect.NewExecutorServiceHandler(fake)
			srv := httptest.NewServer(h)
			t.Cleanup(srv.Close)

			var httpCalls atomic.Int32
			httpClient := watchJobsHTTPClientFunc(func(req *http.Request) (*http.Response, error) {
				if httpCalls.Add(1) == 1 && tc.failInHTTP {
					// Connect returns a stream, but the request never reaches the server.
					return nil, errors.New("injected failure before reaching the server")
				}
				return srv.Client().Do(req)
			})
			client := executorpbconnect.NewExecutorServiceClient(httpClient, srv.URL)
			if !tc.failInHTTP {
				client = &watchJobsFailFirstOpen{ExecutorServiceClient: client}
			}
			lc := &liveConn{done: make(chan struct{}), client: &executorClient{inner: client}}
			t.Cleanup(lc.shutdown)

			var got []JobEvent
			p.SetJobEventHandler(func(ev JobEvent) {
				got = append(got, ev)
				if ev.Kind == JobEventReplayComplete {
					lc.shutdown()
				}
			})
			finished := make(chan struct{})
			go func() {
				defer close(finished)
				p.watchJobs(watchTestExecutor, lc)
			}()
			select {
			case <-finished:
			case <-time.After(5 * time.Second):
				t.Fatal("watcher did not retry the early failure and deliver a replay")
			}

			want := wantJobReplay()
			wantHTTPCalls := int32(1)
			if tc.failInHTTP {
				want = append([]JobEvent{want[0]}, want...)
				wantHTTPCalls++
			}
			ck.EqDeep(want, got, "only the pre-server failure emits a start without replay")
			ck.Eq(wantHTTPCalls, httpCalls.Load(), "number of WatchJobs HTTP attempts, including any failed HTTP attempt")
			calls := fake.subscriptionCount()
			ck.Eq(1, calls, "only the successful attempt reaches the server")
			ends := p.Stats().JobStreamEnds
			ck.Eq(uint64(1), ends, "the early failure counts as a stream end")
			markers := 0
			for _, ev := range got {
				if ev.Kind == JobEventReplayStart {
					markers++
				}
			}
			assertJobReplayStartCounts(t, calls, markers, ends)
		})
	}
}

func assertJobReplayStartCounts(t *testing.T, calls, markers int, ends uint64) {
	t.Helper()
	ck := assert.NewAborting(t)
	// A stream can emit a marker even if its request never reaches the server.
	// An attempt that fails before obtaining a stream counts as an end but
	// emits no marker. Include the current stream, which has not ended yet.
	ck.LessOrEqual(markers, calls, "every server subscription must have a ReplayStart")
	ck.LessOrEqual(ends+1, uint64(markers), "at most one ReplayStart per watcher attempt, including the current stream")
}

// Exercise the replay and its live handoff through Pool.serve's inverted HTTP/2
// connection. An interrupted subscription may deliver only a prefix, but a
// retry must start over and deliver the entire replay in order.
func TestWatchJobsReplayOverInvertedTransport(t *testing.T) {
	ck := assert.NewAborting(t)
	p := New(newFakeStore(watchTestExecutor))
	want := wantJobReplay()
	live := JobEvent{ExecutorID: watchTestExecutor, Kind: JobEventRunning, Handle: "live-job", Owner: "c3", Command: "go test"}
	fake := &jobWatchFake{
		executorID: watchTestExecutor,
		onSubscribe: func(ctx context.Context, n int, stream *connect.ServerStream[executorpb.WatchJobsResponse]) error {
			if n == 1 {
				if err := stream.Send(watchRunning("h1", "c1", "make check")); err != nil {
					return err
				}
				return connect.NewError(connect.CodeUnavailable, errors.New("subscription ended during replay"))
			}
			if err := sendJobReplay(stream); err != nil {
				return err
			}
			if err := stream.Send(watchRunning(live.Handle, live.Owner, live.Command)); err != nil {
				return err
			}
			// Keep this subscription open until the test has checked the trace.
			<-ctx.Done()
			return ctx.Err()
		},
	}
	got := make(chan JobEvent)
	p.SetJobEventHandler(func(ev JobEvent) {
		select {
		case got <- ev:
		case <-t.Context().Done():
		}
	})
	ck.NoError(joinViaUpgrade(t, p, fake), "join")
	t.Cleanup(func() { p.Evict(watchTestExecutor) })

	var attempts [][]JobEvent
	deadline := time.After(10 * time.Second)
	for {
		select {
		case ev := <-got:
			if ev.Kind == JobEventReplayStart {
				attempts = append(attempts, nil)
			}
			ck.False(len(attempts) == 0, "event before first ReplayStart: %v", ev)
			i := len(attempts) - 1
			attempts[i] = append(attempts[i], ev)
			if ev.Handle != live.Handle {
				continue
			}

			ck.EqDeep(append(want, live), attempts[i], "completed replay and first live event")
			for n, prefix := range attempts[:i] {
				ck.Less(len(want), len(prefix), "abandoned attempt %d must be shorter than a complete replay", n+1)
				ck.EqDeep(want[:len(prefix)], prefix, "abandoned attempt %d must be an ordered replay prefix", n+1)
			}
			calls := fake.subscriptionCount()
			ck.GreaterOrEqual(2, calls, "the scripted interruption must be retried")
			assertJobReplayStartCounts(t, calls, len(attempts), p.Stats().JobStreamEnds)
			return
		case <-deadline:
			t.Fatalf("no replay-to-live handoff: trace %v, server subscriptions %d, stream ends %d", attempts, fake.subscriptionCount(), p.Stats().JobStreamEnds)
		}
	}
}

// When the connection closes, the watcher stops: no resubscription follows.
func TestWatchJobsStopsWhenConnectionCloses(t *testing.T) {
	ck := assert.NewAborting(t)
	p := New(newFakeStore("exec-jobs"))
	p.SetJobEventHandler(func(JobEvent) {})

	fake := &jobWatchFake{executorID: "exec-jobs", subs: make(chan int, 8)}
	// Default onSubscribe (nil) holds the stream until its context is cancelled.
	ck.NoError(joinViaUpgrade(t, p, fake), "join")
	waitFor(t, 5*time.Second, "executor to join", func() bool { return len(p.Live()) == 1 })

	select {
	case <-fake.subs:
	case <-time.After(5 * time.Second):
		t.Fatal("the watcher never subscribed")
	}

	p.Evict("exec-jobs")

	// The initial reconnection backoff is 1s; waiting past it proves no
	// resubscription happened after the connection closed.
	time.Sleep(1500 * time.Millisecond)
	ck.Eq(1, fake.subscriptionCount(), "the watcher must not resubscribe after its connection closes")
}

// ownerRecordFake records what a background-job-aware executor sees on an
// Execute: the request's owner and AutoBackground flag, keyed by tool.
type ownerRecordFake struct {
	executorpbconnect.UnimplementedExecutorServiceHandler

	mu      sync.Mutex
	records []ownerRecord
}

type ownerRecord struct {
	tool           string
	owner          string
	autoBackground bool
	background     bool
}

func (f *ownerRecordFake) Describe(context.Context, *connect.Request[executorpb.DescribeRequest]) (*connect.Response[executorpb.DescribeResponse], error) {
	return connect.NewResponse(&executorpb.DescribeResponse{
		ExecutorId: "exec-owner",
		Tools:      []string{"read", "bash"},
	}), nil
}

func (f *ownerRecordFake) Health(context.Context, *connect.Request[executorpb.HealthRequest]) (*connect.Response[executorpb.HealthResponse], error) {
	return connect.NewResponse(&executorpb.HealthResponse{}), nil
}

func (f *ownerRecordFake) Execute(_ context.Context, req *connect.Request[executorpb.ExecuteRequest], stream *connect.ServerStream[executorpb.ExecuteResponse]) error {
	f.mu.Lock()
	f.records = append(f.records, ownerRecord{
		tool:           req.Msg.GetTool(),
		owner:          req.Msg.GetOwner(),
		autoBackground: req.Msg.GetAutoBackground(),
		background:     req.Msg.GetBackground(),
	})
	f.mu.Unlock()

	if req.Msg.GetBackground() {
		return stream.Send(&executorpb.ExecuteResponse{
			Event: &executorpb.ExecuteResponse_Handle{Handle: "job-1"},
		})
	}
	return stream.Send(&executorpb.ExecuteResponse{
		Event: &executorpb.ExecuteResponse_Result{Result: &executorpb.Result{Content: []*executorpb.ContentBlock{
			{Block: &executorpb.ContentBlock_Text{Text: "ok"}},
		}}},
	})
}

func (f *ownerRecordFake) last() ownerRecord {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.records) == 0 {
		return ownerRecord{}
	}
	return f.records[len(f.records)-1]
}

// The owner and the auto-background flag ride the ExecuteRequest: bash is
// auto-backgroundable, read is not, and StartJob carries the owner too.
func TestOwnerRidesExecuteAndStartJob(t *testing.T) {
	ck := assert.NewAborting(t)
	p := New(newFakeStore("exec-owner"))
	fake := &ownerRecordFake{}
	ck.NoError(joinViaUpgrade(t, p, fake), "join")
	waitFor(t, 5*time.Second, "executor to join", func() bool { return len(p.Live()) == 1 })

	cl, err := p.ClientFor("exec-owner")
	ck.NoError(err, "ClientFor")
	ctx := WithOwner(context.Background(), "child-9")

	if _, err := cl.Execute(ctx, "bash", json.RawMessage(`{"command":"sleep 30"}`)); err != nil {
		t.Fatalf("bash Execute: %v", err)
	}
	rec := fake.last()
	ck.Eq("bash", rec.tool, "tool")
	ck.Eq("child-9", rec.owner, "the owner must ride the ExecuteRequest")
	ck.True(rec.autoBackground, "bash must be auto-backgroundable")
	ck.False(rec.background, "an ordinary bash Execute is not a background start")

	if _, err := cl.Execute(ctx, "read", json.RawMessage(`{"path":"/tmp/x"}`)); err != nil {
		t.Fatalf("read Execute: %v", err)
	}
	rec = fake.last()
	ck.Eq("read", rec.tool, "tool")
	ck.False(rec.autoBackground, "read must NOT be auto-backgroundable")

	if _, err := cl.StartJob(ctx, "ls"); err != nil {
		t.Fatalf("StartJob: %v", err)
	}
	rec = fake.last()
	ck.True(rec.background, "StartJob must set Background")
	ck.Eq("child-9", rec.owner, "the owner must ride StartJob")

	p.Evict("exec-owner")
}

// The recovery gate holds the FIRST WatchJobs open until the daemon closes it.
// Without the hold, an executor reconnecting over the local unix socket (which
// accepts before loadChildren) could replay an unacked exit before its owner is
// loaded, and the handler would drop the fragment and ack it — losing the only
// copy. The gate is not a poll: the watcher waits on a channel the daemon
// closes, and the exit delivered after it opens is the replayed one.
func TestWatchJobsHoldsFirstOpenUntilGateOpens(t *testing.T) {
	ck := assert.NewAborting(t)
	p := New(newFakeStore("exec-jobs"))

	gate := make(chan struct{})
	p.HoldJobEventsUntil(gate)

	got := make(chan JobEvent, 16)
	p.SetJobEventHandler(func(ev JobEvent) { got <- ev })

	fake := &jobWatchFake{executorID: "exec-jobs", subs: make(chan int, 8)}
	fake.onSubscribe = func(ctx context.Context, _ int, stream *connect.ServerStream[executorpb.WatchJobsResponse]) error {
		if err := stream.Send(watchExited("h1", "c1", "make check", 0)); err != nil {
			return err
		}
		<-ctx.Done() // hold the stream open
		return ctx.Err()
	}
	ck.NoError(joinViaUpgrade(t, p, fake), "join")
	waitFor(t, 5*time.Second, "executor to join", func() bool { return len(p.Live()) == 1 })

	// With the gate held closed, NO WatchJobs subscription may open and no event
	// may reach the handler.
	select {
	case n := <-fake.subs:
		t.Fatalf("WatchJobs opened (subscription %d) while the recovery gate was closed", n)
	case <-time.After(300 * time.Millisecond):
	}
	ck.Eq(0, fake.subscriptionCount(), "no subscription may open while the gate is held")
	select {
	case ev := <-got:
		t.Fatalf("a job event (kind %d) was consumed while the recovery gate was closed", ev.Kind)
	default:
	}

	// Opening the gate lets the subscription open and the replay arrive.
	close(gate)
	select {
	case <-fake.subs:
	case <-time.After(5 * time.Second):
		t.Fatal("WatchJobs never opened after the recovery gate closed")
	}
	var exited *JobEvent
	deadline := time.After(5 * time.Second)
	for exited == nil {
		select {
		case ev := <-got:
			if ev.Kind == JobEventExited {
				e := ev
				exited = &e
			}
		case <-deadline:
			t.Fatal("no exit event arrived after the gate opened")
		}
	}
	ck.Eq("h1", exited.Handle, "handle from the exit delivered after the gate opened")

	p.Evict("exec-jobs")
}
