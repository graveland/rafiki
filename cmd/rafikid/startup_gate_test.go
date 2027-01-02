// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"path/filepath"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"connectrpc.com/connect"
	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/executorinstall"
	"go.graveland.dev/rafiki/pkg/executors"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/gen/rafiki/v1/rafikiv1connect"
	"go.graveland.dev/rafiki/pkg/users"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// startProxyFace is the face as it is once startup has finished.
func startProxyFace(ctx context.Context, opts faceOptions) (*proxyFace, error) {
	face, err := bindProxyFace(ctx, opts)
	if err != nil {
		return nil, err
	}
	face.serve()
	return face, nil
}

func seenAt(id string, at time.Time) executors.Executor {
	return executors.Executor{ID: id, Enabled: true, LastSeenAt: at, Labels: map[string]string{"machine": "m-" + id}}
}

func TestExpectedExecutors(t *testing.T) {
	now := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	ago := func(d time.Duration) time.Time { return now.Add(-d) }
	disabled := seenAt("off", ago(time.Second))
	disabled.Enabled = false

	for _, tc := range []struct {
		name string
		rows []executors.Executor
		skip map[string]bool
		want map[string]string
	}{
		{"no rows", nil, nil, map[string]string{}},
		{"never seen", []executors.Executor{seenAt("a", time.Time{})}, nil, map[string]string{}},
		{
			"connected together when the daemon stopped",
			[]executors.Executor{seenAt("a", ago(3*time.Minute)), seenAt("b", ago(3*time.Minute+80*time.Second))},
			nil, map[string]string{"a": "m-a", "b": "m-b"},
		},
		{
			"one had already left",
			[]executors.Executor{seenAt("a", ago(time.Minute)), seenAt("b", ago(5*time.Minute))},
			nil, map[string]string{"a": "m-a"},
		},
		{"the only executor has been off for a day", []executors.Executor{seenAt("a", ago(24*time.Hour))}, nil, map[string]string{}},
		{
			"a disabled or skipped row is neither expected nor the newest sighting",
			[]executors.Executor{disabled, seenAt("tunnel", ago(time.Second)), seenAt("a", ago(4*time.Minute))},
			map[string]bool{"tunnel": true}, map[string]string{"a": "m-a"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.NewAborting(t).EqDeep(tc.want, expectedExecutors(tc.rows, tc.skip, now), "expected executors")
		})
	}
}

type listOnlyExecutors struct {
	executors.Store
	rows []executors.Executor
	err  error
}

func (s listOnlyExecutors) List(context.Context) ([]executors.Executor, error) { return s.rows, s.err }

type listOnlyInstalls struct {
	executorinstall.Store
	rows []executorinstall.Row
	err  error
}

func (s listOnlyInstalls) ListLiveAll(context.Context) ([]executorinstall.Row, error) {
	return s.rows, s.err
}

func TestLoadExpectedExecutors(t *testing.T) {
	c := assert.NewAborting(t)
	now := time.Now()
	store := listOnlyExecutors{rows: []executors.Executor{seenAt("own", now), seenAt("direct", now), seenAt("tunnel", now)}}
	installs := listOnlyInstalls{rows: []executorinstall.Row{
		{ExecutorID: "direct", Mode: executorinstall.ModeDirect},
		{ExecutorID: "tunnel", Mode: executorinstall.ModeTunnel},
	}}
	c.EqDeep(map[string]string{"own": "m-own", "direct": "m-direct"}, loadExpectedExecutors(t.Context(), store, installs), "tunnel installs are skipped")
	c.Eq(3, len(loadExpectedExecutors(t.Context(), store, nil)), "no install store")
	c.Eq(0, len(loadExpectedExecutors(t.Context(), listOnlyExecutors{err: io.ErrUnexpectedEOF}, nil)), "executor list failure waits for nobody")
	c.Eq(0, len(loadExpectedExecutors(t.Context(), store, listOnlyInstalls{err: io.ErrUnexpectedEOF})), "install list failure waits for nobody")
}

func TestOpenWhenExecutorsReturn(t *testing.T) {
	expected := map[string]string{"a": "m-a", "b": ""}
	const limit = 40 * time.Second

	t.Run("nothing expected opens before returning", func(t *testing.T) {
		g := newStartupGate(t.Context())
		openWhenExecutorsReturn(t.Context(), g, nil, limit, func() []string { return nil }, func() {})
		assert.NewAborting(t).True(g.isOpen(), "gate open")
	})
	t.Run("a zero limit opens before returning", func(t *testing.T) {
		g := newStartupGate(t.Context())
		openWhenExecutorsReturn(t.Context(), g, expected, 0, func() []string { return nil }, func() {})
		assert.NewAborting(t).True(g.isOpen(), "gate open")
	})
	t.Run("opens when the last executor has been seen", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c := assert.NewAborting(t)
			g := newStartupGate(t.Context())
			start := time.Now()
			before := 0
			// a leaves again before b arrives: it still counts.
			openWhenExecutorsReturn(t.Context(), g, expected, limit, func() []string {
				switch at := time.Since(start); {
				case at < 2*time.Second:
					return []string{"unrelated"}
				case at < 3*time.Second:
					return []string{"a"}
				case at < 5*time.Second:
					return nil
				default:
					return []string{"b"}
				}
			}, func() { c.False(g.isOpen(), "beforeOpen runs while calls are held"); before++ })
			time.Sleep(4900 * time.Millisecond)
			synctest.Wait()
			c.False(g.isOpen(), "gate open with b missing")
			time.Sleep(200 * time.Millisecond)
			synctest.Wait()
			c.True(g.isOpen(), "gate open once both were seen")
			c.Eq(1, before, "beforeOpen calls")
		})
	})
	t.Run("opens at the limit without a missing executor", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c := assert.NewAborting(t)
			g := newStartupGate(t.Context())
			openWhenExecutorsReturn(t.Context(), g, expected, limit, func() []string { return []string{"a"} }, func() {})
			time.Sleep(limit - time.Millisecond)
			synctest.Wait()
			c.False(g.isOpen(), "gate open before the limit")
			time.Sleep(2 * time.Millisecond)
			synctest.Wait()
			c.True(g.isOpen(), "gate open after the limit")
		})
	})
}

func TestExecutorStartupWait(t *testing.T) {
	for value, want := range map[string]time.Duration{
		"": defaultExecutorStartupWait, "5s": 5 * time.Second, "0": 0, "0s": 0,
		"-1s": defaultExecutorStartupWait, "soon": defaultExecutorStartupWait,
	} {
		t.Setenv("RAFIKI_EXECUTOR_STARTUP_WAIT", value)
		assert.NewAborting(t).Eq(want, executorStartupWait(), "value %q", value)
	}
}

func getStatus(t *testing.T, client *http.Client, url string) int {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, url, nil)
	assert.NewAborting(t).NoError(err, "request")
	resp, err := client.Do(req)
	assert.NewAborting(t).NoError(err, "GET %s", url)
	defer resp.Body.Close()
	return resp.StatusCode
}

// TestBoundFaceAnswersOnlyOnceServed pins what a client sees while children are
// loading: its connection is accepted by the kernel and answered later.
func TestBoundFaceAnswersOnlyOnceServed(t *testing.T) {
	c := assert.NewAborting(t)
	face, err := bindProxyFace(t.Context(), faceOptions{Listen: "127.0.0.1:0", Logger: slog.New(slog.DiscardHandler)})
	c.NoError(err, "bind")
	t.Cleanup(func() { face.Close(context.Background()) })

	_, err = bindProxyFace(t.Context(), faceOptions{Listen: face.ln.Addr().String(), Logger: slog.New(slog.DiscardHandler)})
	c.Error(err, "a second face on the bound address")

	var status atomic.Int64
	done := make(chan struct{})
	go func() {
		defer close(done)
		resp, err := http.Get(face.URL + "/healthz")
		if err != nil {
			return
		}
		status.Store(int64(resp.StatusCode))
		resp.Body.Close()
	}()
	select {
	case <-done:
		t.Fatal("the face answered before serve")
	case <-time.After(200 * time.Millisecond):
	}
	face.serve()
	<-done
	c.Eq(int64(http.StatusOK), status.Load(), "early request's status")
}

// TestStartupGateOnBothMounts drives the real proxy face and the real unix
// socket: Control calls and streams are held on each, and nothing else is.
func TestStartupGateOnBothMounts(t *testing.T) {
	c := assert.NewAborting(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	gate := newStartupGate(ctx)
	store := stubUserStore{token: "rfk_good", id: users.Identity{UserID: "u1", Username: "u"}}
	face, err := startProxyFace(ctx, faceOptions{
		Startup: gate, Users: store, Listen: "127.0.0.1:0", Logger: slog.New(slog.DiscardHandler),
	})
	c.NoError(err, "face")
	t.Cleanup(func() { face.Close(context.Background()) })
	sock := filepath.Join(shortTempDir(t), "controller.sock")
	ln, err := serveConnectUDS(ctx, face.Control, face.TokenAuth, newStreamRegistry(), nil, sock, gate)
	c.NoError(err, "uds")
	defer ln.Close()

	bearer := func(token string) *http.Client {
		return epochClient(&http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			r = r.Clone(r.Context())
			r.Header.Set("Authorization", "Bearer "+token)
			return http.DefaultTransport.RoundTrip(r)
		})})
	}
	controls := map[string]rafikiv1connect.ControlClient{
		"proxy face": rafikiv1connect.NewControlClient(bearer("rfk_good"), face.URL),
		"unix":       rafikiv1connect.NewControlClient(udsHTTPClient(sock), "http://connect.rafiki.invalid"),
	}

	unary := func(ctx context.Context, cl rafikiv1connect.ControlClient) error {
		_, err := cl.GetChild(ctx, connect.NewRequest(&rafikiv1.GetChildRequest{ChildId: "c_nope"}))
		return err
	}
	stream := func(ctx context.Context, cl rafikiv1connect.ControlClient) error {
		s, err := cl.StreamEvents(ctx, connect.NewRequest(&rafikiv1.StreamEventsRequest{
			Subject: &rafikiv1.EventSubject{Scope: &rafikiv1.EventSubject_All{All: true}},
		}))
		if err != nil {
			return err
		}
		defer s.Close()
		s.Receive()
		return s.Err()
	}

	type result struct {
		name string
		err  error
	}
	held := make(chan result, 4)
	for name, cl := range controls {
		// A caller's own deadline still ends a held call.
		short, stop := context.WithTimeout(ctx, 100*time.Millisecond)
		c.Eq(connect.CodeDeadlineExceeded, connect.CodeOf(unary(short, cl)), "%s: held unary past its deadline", name)
		stop()
		go func() { held <- result{name + " unary", unary(ctx, cl)} }()
		go func() { held <- result{name + " stream", stream(ctx, cl)} }()
	}
	select {
	case r := <-held:
		t.Fatalf("%s was answered before the gate opened: %v", r.name, r.err)
	case <-time.After(300 * time.Millisecond):
	}

	c.Eq(http.StatusServiceUnavailable, getStatus(t, http.DefaultClient, face.URL+"/healthz"), "/healthz while held")
	for _, path := range []string{"/mcp", "/v1/messages", "/v1/chat/completions"} {
		c.Eq(http.StatusUnauthorized, getStatus(t, http.DefaultClient, face.URL+path), "%s is answered while held", path)
	}
	_, err = rafikiv1connect.NewLoginClient(epochClient(&http.Client{}), face.URL).
		BeginLogin(ctx, connect.NewRequest(&rafikiv1.BeginLoginRequest{}))
	c.Error(err, "login is not configured here")
	c.NotEq(connect.CodeDeadlineExceeded, connect.CodeOf(err), "login is answered while held")
	c.Eq(connect.CodeUnauthenticated,
		connect.CodeOf(unary(ctx, rafikiv1connect.NewControlClient(bearer("wrong"), face.URL))), "a bad token is refused without waiting")

	gate.open()
	for range 4 {
		r := <-held
		// No lister or lineage is wired, so the handler's own refusal is the
		// proof that the call reached it.
		c.Error(r.err, "%s", r.name)
		c.NotEq(connect.CodeDeadlineExceeded, connect.CodeOf(r.err), "%s", r.name)
	}
	c.Eq(http.StatusOK, getStatus(t, http.DefaultClient, face.URL+"/healthz"), "/healthz once open")
}

func TestStartupGateReleasesHeldCallsAtShutdown(t *testing.T) {
	c := assert.NewAborting(t)
	ctx, cancel := context.WithCancel(t.Context())
	g := newStartupGate(ctx)
	done := make(chan error, 1)
	go func() { done <- g.wait(context.Background()) }()
	cancel()
	c.Eq(connect.CodeUnavailable, connect.CodeOf(<-done), "held call at shutdown")
	c.False(g.isOpen(), "shutdown does not open the gate")
}
