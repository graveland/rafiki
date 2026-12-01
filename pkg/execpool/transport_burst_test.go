package execpool

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
	"testing"
	"time"
)

func TestExecutorStreamReservationBurstMakesProgress(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	client := productionLoopbackClient(t, ctx, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	defer cancel()
	get := func(ctx context.Context) error {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://executor/", nil)
		if err != nil {
			return err
		}
		resp, err := client.Do(req)
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusNoContent {
			return fmt.Errorf("unexpected response: %s", resp.Status)
		}
		_, err = io.Copy(io.Discard, resp.Body)
		return err
	}
	// Warm up so the SETTINGS frame carrying the stream limit is in effect.
	if err := get(ctx); err != nil {
		t.Fatalf("warmup: %v", err)
	}

	// Hold each GotConn after HTTP/2 has reserved a stream but before it has
	// written any headers. With 251 such reservations the header writer counts
	// the other 250 against the peer limit and waits, while they need its lock.
	const calls = maxExecutorStreams + 1
	reserved := make(chan struct{}, calls)
	release := make(chan struct{})
	traceCtx := httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{GotConn: func(httptrace.GotConnInfo) {
		reserved <- struct{}{}
		select {
		case <-release:
		case <-ctx.Done():
		}
	}})
	results := make(chan error, calls)
	call := func() { results <- get(traceCtx) }
	for range maxExecutorStreams {
		go call()
	}
	for range maxExecutorStreams {
		select {
		case <-reserved:
		case <-ctx.Done():
			t.Fatalf("waiting for %d reservations: %v", maxExecutorStreams, ctx.Err())
		}
	}
	go call()
	// On the broken transport wait for the extra reservation before opening
	// the gate, to force the bad interleaving. On the fixed transport the extra
	// call is queued outside HTTP/2, so open the gate after a bounded wait.
	select {
	case <-reserved:
	case <-time.After(250 * time.Millisecond):
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	close(release)
	for i := range calls {
		select {
		case err := <-results:
			if err != nil {
				t.Fatalf("request %d/%d: %v", i+1, calls, err)
			}
		case <-ctx.Done():
			t.Fatalf("only %d/%d burst requests completed: %v", i, calls, ctx.Err())
		}
	}
}

func productionLoopbackClient(t *testing.T, ctx context.Context, handler http.Handler) *http.Client {
	t.Helper()
	l, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	deadline, _ := ctx.Deadline()
	if err := l.SetDeadline(deadline); err != nil {
		t.Fatal(err)
	}
	server, err := (&net.Dialer{}).DialContext(ctx, "tcp4", l.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = server.Close() })
	conn, err := l.AcceptTCP()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	done := make(chan error, 1)
	go func() { done <- ServeInverted(ctx, server, handler) }()
	t.Cleanup(func() {
		_ = conn.Close()
		_ = server.Close()
		select {
		case err := <-done:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(time.Second):
			t.Error("HTTP/2 server did not stop")
		}
	})
	client, err := ClientForConn(conn)
	if err != nil {
		t.Fatal(err)
	}
	return client
}
