package sandboxrelay

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/internal/testuds"
)

// shortDir creates a short-named temp dir under /tmp: a default TempDir path
// can exceed the ~104-char unix-socket-path limit.
func shortDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "relay-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

// startRelayAt starts Serve in a test-owned directory. Clients connect using
// their real dial, not a separate readiness probe.
func startRelayAt(t *testing.T, dir string, dial DialFunc) (string, context.CancelFunc, <-chan error) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() { errCh <- Serve(ctx, dir, dial) }()
	t.Cleanup(cancel)
	return filepath.Join(dir, SocketName), cancel, errCh
}

func startRelay(t *testing.T, dial DialFunc) (string, context.CancelFunc, <-chan error) {
	t.Helper()
	return startRelayAt(t, shortDir(t), dial)
}

func dialRelayWhenReady(t *testing.T, path string, stopped <-chan error) net.Conn {
	t.Helper()
	conn, err := testuds.DialWhenReady(path, stopped)
	if err != nil {
		t.Fatalf("dial relay %s: %v", path, err)
	}
	return conn
}

// echoUpstream starts a TCP echo server and returns a DialFunc connecting to
// it: every byte written to a dialled connection is echoed back.
func echoUpstream(t *testing.T) DialFunc {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				_, _ = io.Copy(c, c)
			}(conn)
		}
	}()
	addr := ln.Addr().String()
	return func(ctx context.Context) (net.Conn, error) {
		var d net.Dialer
		return d.DialContext(ctx, "tcp", addr)
	}
}

// expectClosed asserts the peer end of conn has been closed: a read returns an
// error that is not a timeout.
func expectClosed(t *testing.T, conn net.Conn) {
	t.Helper()
	_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	_, err := conn.Read(make([]byte, 1))
	if err == nil {
		t.Fatal("expected the connection to be closed, but Read returned a byte")
	}
	var ne net.Error
	if errors.As(err, &ne) && ne.Timeout() {
		t.Fatal("expected the connection to be closed, but Read timed out")
	}
}

// Bytes must flow both ways through the splice.
func TestRelaySplicesBothDirections(t *testing.T) {
	c := assert.NewAborting(t)
	path, _, stopped := startRelay(t, echoUpstream(t))
	conn := dialRelayWhenReady(t, path, stopped)
	defer conn.Close()

	for _, msg := range []string{"ping", "pong"} {
		_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
		_, err := conn.Write([]byte(msg))
		c.NoError(err)
		buf := make([]byte, len(msg))
		_, err = io.ReadFull(conn, buf)
		c.NoError(err, "echo of %q", msg)
		c.Eq(msg, string(buf), "echoed bytes")
	}
}

// Eight concurrent connections each echo independently.
func TestRelayServesConcurrentConnections(t *testing.T) {
	path, _, stopped := startRelay(t, echoUpstream(t))

	const n = 8
	var wg sync.WaitGroup
	errs := make(chan error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			conn, err := testuds.DialWhenReady(path, stopped)
			if err != nil {
				errs <- err
				return
			}
			defer conn.Close()
			want := fmt.Sprintf("conn-%d-payload", i)
			_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
			if _, err := conn.Write([]byte(want)); err != nil {
				errs <- err
				return
			}
			buf := make([]byte, len(want))
			if _, err := io.ReadFull(conn, buf); err != nil {
				errs <- err
				return
			}
			if string(buf) != want {
				errs <- fmt.Errorf("conn %d: got %q want %q", i, buf, want)
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
}

// When the client closes, the upstream connection is closed too.
func TestRelayClosesUpstreamWhenClientCloses(t *testing.T) {
	c := assert.NewAborting(t)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	c.NoError(err)
	defer ln.Close()

	upstreamClosed := make(chan error, 1)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			upstreamClosed <- err
			return
		}
		defer conn.Close()
		if err := conn.SetReadDeadline(time.Now().Add(3 * time.Second)); err != nil {
			upstreamClosed <- err
			return
		}
		buf := make([]byte, 1)
		if _, err := io.ReadFull(conn, buf); err != nil {
			upstreamClosed <- fmt.Errorf("read first upstream byte: %w", err)
			return
		}
		if string(buf) != "x" {
			upstreamClosed <- fmt.Errorf("first upstream byte: got %q, want x", buf)
			return
		}
		// Acknowledge the byte before the client closes, so the assertion
		// cannot pass on a throwaway startup connection or a dead splice.
		if _, err := conn.Write(buf); err != nil {
			upstreamClosed <- err
			return
		}
		_, err = conn.Read(buf)
		if err != io.EOF {
			upstreamClosed <- fmt.Errorf("expected upstream EOF after client close, got %v", err)
			return
		}
		upstreamClosed <- nil
	}()

	addr := ln.Addr().String()
	dial := func(ctx context.Context) (net.Conn, error) {
		var d net.Dialer
		return d.DialContext(ctx, "tcp", addr)
	}
	path, _, stopped := startRelay(t, dial)
	conn := dialRelayWhenReady(t, path, stopped)
	defer conn.Close()

	// Prove the splice is live before closing.
	c.NoError(conn.SetDeadline(time.Now().Add(3 * time.Second)))
	_, err = conn.Write([]byte("x"))
	c.NoError(err)
	buf := make([]byte, 1)
	_, err = io.ReadFull(conn, buf)
	c.NoError(err)
	c.Eq("x", string(buf))
	c.NoError(conn.Close())

	select {
	case err := <-upstreamClosed:
		c.NoError(err)
	case <-time.After(3 * time.Second):
		t.Fatal("closing the client did not close the upstream connection")
	}
}

// When the upstream closes, the client connection is closed too.
func TestRelayClosesClientWhenUpstreamCloses(t *testing.T) {
	c := assert.NewAborting(t)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	c.NoError(err)
	defer ln.Close()

	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		_ = conn.Close() // the upstream hangs up immediately
	}()

	addr := ln.Addr().String()
	dial := func(ctx context.Context) (net.Conn, error) {
		var d net.Dialer
		return d.DialContext(ctx, "tcp", addr)
	}
	path, _, stopped := startRelay(t, dial)
	conn := dialRelayWhenReady(t, path, stopped)
	defer conn.Close()

	expectClosed(t, conn)
}

// A failed dial closes the client and the relay keeps serving the next one.
func TestRelayDialFailureClosesClientAndKeepsServing(t *testing.T) {
	c := assert.NewAborting(t)
	echo := echoUpstream(t)

	var mu sync.Mutex
	var calls int
	dial := func(ctx context.Context) (net.Conn, error) {
		mu.Lock()
		calls++
		n := calls
		mu.Unlock()
		if n == 1 {
			return nil, errors.New("daemon unreachable")
		}
		return echo(ctx)
	}

	path, _, stopped := startRelay(t, dial)

	// The first connection's dial fails: the relay must close the client.
	first := dialRelayWhenReady(t, path, stopped)
	expectClosed(t, first)
	_ = first.Close()

	// The relay keeps serving: a later connection is spliced and echoes.
	second, err := net.DialTimeout("unix", path, 3*time.Second)
	c.NoError(err)
	defer second.Close()
	_ = second.SetDeadline(time.Now().Add(3 * time.Second))
	_, err = second.Write([]byte("still-alive"))
	c.NoError(err)
	buf := make([]byte, len("still-alive"))
	_, err = io.ReadFull(second, buf)
	c.NoError(err)
	c.Eq("still-alive", string(buf), "the relay must keep serving after a dial failure")
}

// Cancelling ctx closes the listener and every active connection, and Serve
// returns.
func TestRelayCtxCancelClosesActiveConns(t *testing.T) {
	c := assert.NewAborting(t)
	path, cancel, errCh := startRelay(t, echoUpstream(t))
	conn := dialRelayWhenReady(t, path, errCh)
	defer conn.Close()

	// Prove the splice is live before cancelling.
	_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
	_, err := conn.Write([]byte("hi"))
	c.NoError(err)
	buf := make([]byte, 2)
	_, err = io.ReadFull(conn, buf)
	c.NoError(err)

	cancel()

	select {
	case err := <-errCh:
		c.NoError(err, "Serve must return nil when ctx is cancelled")
	case <-time.After(3 * time.Second):
		t.Fatal("Serve did not return after ctx was cancelled")
	}

	expectClosed(t, conn)
}

// A regular file at the socket path is refused and left untouched.
func TestRelayRefusesNonSocketAtPath(t *testing.T) {
	c := assert.NewAborting(t)
	dir := shortDir(t)
	path := filepath.Join(dir, SocketName)
	c.NoError(os.WriteFile(path, []byte("not a socket"), 0o644))

	var dialled atomic.Bool
	err, returned := serveUntilReturn(t, dir, func(ctx context.Context) (net.Conn, error) {
		dialled.Store(true)
		return nil, errors.New("must not dial")
	})
	c.True(returned, "Serve must return promptly for a non-socket path")
	c.Error(err, "a non-socket file at the socket path must be refused")
	c.False(dialled.Load(), "the dialer must not run")

	b, rerr := os.ReadFile(path)
	c.NoError(rerr)
	c.Eq("not a socket", string(b), "the non-socket file must be left untouched")
}

// A stale socket file at the path is replaced.
func TestRelayReplacesStaleSocketFile(t *testing.T) {
	c := assert.NewAborting(t)
	dir := shortDir(t)
	path := filepath.Join(dir, SocketName)

	// Leave a stale socket file behind: bind it, then close without unlinking.
	ln, err := net.Listen("unix", path)
	c.NoError(err)
	ln.(*net.UnixListener).SetUnlinkOnClose(false)
	c.NoError(ln.Close())
	fi, err := os.Lstat(path)
	c.NoError(err)
	c.True(fi.Mode()&os.ModeSocket != 0, "precondition: a stale socket file must exist at the path")

	_, _, stopped := startRelayAt(t, dir, echoUpstream(t))
	conn := dialRelayWhenReady(t, path, stopped)
	defer conn.Close()
	c.NoError(conn.SetDeadline(time.Now().Add(3 * time.Second)))
	_, err = conn.Write([]byte("probe"))
	c.NoError(err)
	buf := make([]byte, len("probe"))
	_, err = io.ReadFull(conn, buf)
	c.NoError(err)
	c.Eq("probe", string(buf), "the replacement listener must splice to the new upstream")
}

// A non-shutdown accept failure must close every live pair and return the
// error, so a caller that restarts Serve does not inherit orphaned relays.
func TestRelayAcceptFailureClosesLivePairsAndReturns(t *testing.T) {
	c := assert.NewAborting(t)
	ln, err := net.Listen("unix", filepath.Join(shortDir(t), "s"))
	c.NoError(err)

	// Upstream echoes until the relay closes it, then signals.
	up, err := net.Listen("tcp", "127.0.0.1:0")
	c.NoError(err)
	defer up.Close()
	upstreamClosed := make(chan struct{})
	go func() {
		conn, err := up.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		_, _ = io.Copy(conn, conn)
		close(upstreamClosed)
	}()
	addr := up.Addr().String()
	dial := func(ctx context.Context) (net.Conn, error) {
		var d net.Dialer
		return d.DialContext(ctx, "tcp", addr)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	errCh := make(chan error, 1)
	go func() { errCh <- ServeListener(ctx, ln, dial) }()

	// Establish a live pair and prove the splice works.
	client, err := net.DialTimeout("unix", ln.Addr().String(), 3*time.Second)
	c.NoError(err)
	defer client.Close()
	_ = client.SetDeadline(time.Now().Add(3 * time.Second))
	_, err = client.Write([]byte("x"))
	c.NoError(err)
	buf := make([]byte, 1)
	_, err = io.ReadFull(client, buf)
	c.NoError(err)

	// Inject a non-shutdown accept failure by closing the listener under it.
	c.NoError(ln.Close())

	select {
	case err := <-errCh:
		c.Error(err, "a non-shutdown accept failure must be reported")
	case <-time.After(3 * time.Second):
		t.Fatal("ServeListener did not return after the accept failure")
	}

	// Every live pair was closed: both the client and the upstream.
	expectClosed(t, client)
	select {
	case <-upstreamClosed:
	case <-time.After(3 * time.Second):
		t.Fatal("the live upstream connection was not closed on accept failure")
	}
}

// ServeListener serves an already-bound TCP listener: it splices an accepted
// TCP connection to an echo upstream and returns nil on ctx cancel.
func TestServeListenerSplicesTCP(t *testing.T) {
	c := assert.NewAborting(t)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	c.NoError(err)

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() { errCh <- ServeListener(ctx, ln, echoUpstream(t)) }()

	conn, err := net.Dial("tcp", ln.Addr().String())
	c.NoError(err)
	defer conn.Close()

	_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
	_, err = conn.Write([]byte("ping\n"))
	c.NoError(err)
	buf := make([]byte, len("ping\n"))
	_, err = io.ReadFull(conn, buf)
	c.NoError(err)
	c.Eq("ping\n", string(buf), "the TCP splice must echo the payload")

	cancel()
	select {
	case err := <-errCh:
		c.NoError(err, "ServeListener must return nil when ctx is cancelled")
	case <-time.After(3 * time.Second):
		t.Fatal("ServeListener did not return after ctx was cancelled")
	}
}

// TCPDial dials the address it was given and reaches an accepted peer.
func TestTCPDialReachesAddr(t *testing.T) {
	c := assert.NewAborting(t)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	c.NoError(err)
	defer ln.Close()

	accepted := make(chan net.Conn, 1)
	go func() {
		conn, err := ln.Accept()
		if err == nil {
			accepted <- conn
		}
	}()

	conn, err := TCPDial(ln.Addr().String())(context.Background())
	c.NoError(err)
	defer conn.Close()

	select {
	case peer := <-accepted:
		defer peer.Close()
	case <-time.After(3 * time.Second):
		t.Fatal("TCPDial's connection never reached an accepted peer")
	}
}

// TCPDial with an already-cancelled context fails with a non-nil error.
func TestTCPDialHonoursContext(t *testing.T) {
	c := assert.NewAborting(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := TCPDial("127.0.0.1:1")(ctx)
	c.Error(err, "an already-cancelled context must fail the dial")
}

// serveUntilReturn runs Serve in the background and reports its error and
// whether it returned within a short deadline. It cancels the context on
// timeout so a hung Serve does not leak.
func serveUntilReturn(t *testing.T, dir string, dial DialFunc) (error, bool) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	errCh := make(chan error, 1)
	go func() { errCh <- Serve(ctx, dir, dial) }()
	select {
	case err := <-errCh:
		return err, true
	case <-time.After(3 * time.Second):
		return nil, false
	}
}
