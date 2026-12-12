package execpool

import (
	"context"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/multigres/testkit/assert"
)

// Regression pin: ServeInverted used to run http2.Server.ServeConn with a
// hardcoded context.Background(), so a caller's shutdown context being
// canceled had no effect on it at all — the connection-level frame loop
// never selected on that context (only per-request contexts derive from it;
// see http2's serverConnBaseContext), so ServeConn just blocked on the
// connection until something else closed it. In practice that meant a
// SIGTERM to `rafiki executor serve` did nothing while it was actively
// connected, and only SIGKILL ever actually ended it.
func TestServeInvertedStopsWhenContextIsCanceled(t *testing.T) {
	client, server := net.Pipe()
	defer client.Close()

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		done <- ServeInverted(ctx, server, http.NotFoundHandler())
	}()

	// Let ServeConn start its blocking read for the HTTP/2 preface, which the
	// client side never sends — this is what would hang forever pre-fix.
	time.Sleep(50 * time.Millisecond)

	cancel()

	select {
	case err := <-done:
		assert.NewAborting(t).NoError(err, "ServeInverted shutdown")
	case <-time.After(2 * time.Second):
		t.Fatal("ServeInverted did not return within 2s of its context being canceled")
	}
}

// TestPoolTransportMethods verifies HasUDSEnrolled and IsEnrolledViaUDS
// operate correctly on the live map's network field.
func TestPoolTransportMethods(t *testing.T) {
	c := assert.NewCollecting(t)
	store := newFakeStore("e1")
	pool := New(store)

	lcTCP := &liveConn{
		executor:    store.executor,
		describe:    nil,
		connectedAt: time.Now(),
		network:     "tcp",
		done:        make(chan struct{}),
	}

	lcUDP := &liveConn{
		executor:    store.executor,
		describe:    nil,
		connectedAt: time.Now(),
		network:     "unix",
		done:        make(chan struct{}),
	}

	pool.installLive("e-tcp", lcTCP)
	pool.installLive("e-uds", lcUDP)

	c.True(pool.HasUDSEnrolled(), "HasUDSEnrolled should be true when a UDS executor exists")
	c.True(pool.IsEnrolledViaUDS("e-uds"), "IsEnrolledViaUDS(e-uds) = false, want true")
	c.False(pool.IsEnrolledViaUDS("e-tcp"), "IsEnrolledViaUDS(e-tcp) = true, want false")
	c.False(pool.IsEnrolledViaUDS("nonexistent"), "IsEnrolledViaUDS(nonexistent) = true, want false")

	// Remove UDS — only TCP remains.
	pool.removeLive("e-uds", lcUDP)
	c.False(pool.HasUDSEnrolled(), "HasUDSEnrolled should be false after removing the only UDS executor")
	c.False(pool.IsEnrolledViaUDS("e-uds"), "IsEnrolledViaUDS(e-uds) = true after removal, want false")

	// Remove TCP — empty pool.
	pool.removeLive("e-tcp", lcTCP)
	c.False(pool.HasUDSEnrolled(), "HasUDSEnrolled should be false with no executors")
}

// TestPoolNoExecutors verifies both methods return false when no executors are live.
func TestPoolNoExecutors(t *testing.T) {
	c := assert.NewCollecting(t)
	store := newFakeStore("e1")
	pool := New(store)

	c.False(pool.HasUDSEnrolled(), "HasUDSEnrolled should be false when no executors are live")
	c.False(pool.IsEnrolledViaUDS("any"), "IsEnrolledViaUDS should be false for any id when none are live")
}

// TestStreamLimitWaitsRatherThanFails pins the fix for call #251 on a single
// executor connection: there is ONE connection per executor and the dial hook
// refuses a second, so once the server's MaxConcurrentStreams is reached the
// transport must make an additional caller WAIT for a free stream rather than
// open a second connection. Without StrictMaxConcurrentRequests the transport
// takes the latter path, the hook answers ErrRedialed, and the call fails.
//
// The server is built with the same construction as production
// (newInvertedServer) but with a two-stream limit so the third concurrent call
// is the one that must wait.
func TestStreamLimitWaitsRatherThanFails(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	// Use a buffered byte stream like production, not a synchronous net.Pipe.
	// The executor dials once and serves HTTP/2 on the dialed end.
	listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	deadline, _ := ctx.Deadline()
	if err := listener.SetDeadline(deadline); err != nil {
		t.Fatal(err)
	}
	dialer := net.Dialer{}
	server, err := dialer.DialContext(ctx, "tcp4", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	client, err := listener.AcceptTCP()
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	_ = listener.Close() // There is no second connection to dial.

	entered := make(chan struct{}, 3)
	block := make(chan struct{})
	mux := http.NewServeMux()
	mux.HandleFunc("/warm", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		select {
		case entered <- struct{}{}:
		case <-r.Context().Done():
			return
		}
		select {
		case <-block:
			w.WriteHeader(http.StatusOK)
		case <-r.Context().Done():
		}
	})

	served := make(chan struct{})
	go func() {
		defer close(served)
		_ = serveInvertedOn(ctx, server, mux, newInvertedServer(2))
	}()
	defer func() {
		cancel()
		_ = client.Close()
		_ = server.Close()
		select {
		case <-served:
		case <-time.After(time.Second):
			t.Error("HTTP/2 server did not stop after closing the connection")
		}
	}()

	httpClient, err := ClientForConn(client)
	if err != nil {
		t.Fatal(err)
	}
	get := func(path string) error {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://executor"+path, nil)
		if err != nil {
			return err
		}
		resp, err := httpClient.Do(req)
		if err != nil {
			return err
		}
		return resp.Body.Close()
	}

	// Process the server's SETTINGS (MaxConcurrentStreams: 2) before filling
	// the two slots. Wait for both handlers before issuing the third call:
	// this pins waiting behind active streams, not the HTTP/2 implementation's
	// scheduling of simultaneous stream reservations.
	if err := get("/warm"); err != nil {
		t.Fatalf("warmup request: %v", err)
	}
	results := make(chan error, 3)
	call := func() { results <- get("/") }
	go call()
	go call()
	for range 2 {
		select {
		case <-entered:
		case err := <-results:
			t.Fatalf("a call returned before both slots were occupied: err=%v", err)
		case <-ctx.Done():
			t.Fatalf("waiting for both stream slots to be occupied: %v", ctx.Err())
		}
	}

	go call()
	// At capacity the third call must neither reach a handler nor fail with
	// ErrRedialed (the production dial hook's refusal to hand over another conn).
	select {
	case <-entered:
		t.Fatal("a third handler entered with both stream slots occupied")
	case err := <-results:
		t.Fatalf("a call returned before the handlers were released: err=%v", err)
	case <-time.After(200 * time.Millisecond):
	case <-ctx.Done():
		t.Fatalf("checking the blocked third call: %v", ctx.Err())
	}

	close(block)

	c := assert.NewCollecting(t)
	for range 3 {
		select {
		case err := <-results:
			c.NoError(err, "call after release")
		case <-ctx.Done():
			t.Fatalf("waiting for calls after release: %v", ctx.Err())
		}
	}
}
