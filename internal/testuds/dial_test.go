package testuds

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/multigres/testkit/assert"
)

func TestDialWhenReadyReportsServeError(t *testing.T) {
	c := assert.NewAborting(t)
	want := errors.New("mock listener setup error")
	stopped := make(chan error, 1)
	stopped <- want
	conn, err := DialWhenReady(filepath.Join(t.TempDir(), "nonexistent"), stopped)
	c.True(conn == nil, "startup failure must not return a connection")
	c.True(errors.Is(err, want), "startup failure must preserve the Serve error: %v", err)
}

func TestDialWhenReadyDoesNotRetryInvalidPath(t *testing.T) {
	c := assert.NewAborting(t)
	want := &net.OpError{Op: "dial", Net: "unix", Err: &os.SyscallError{Syscall: "connect", Err: syscall.ENOTDIR}}
	attempts := 0
	dial := func(context.Context, string, string) (net.Conn, error) {
		attempts++
		// Stop at the first extra attempt, without racing a real deadline.
		c.True(attempts == 1, "permanent dial failure was retried: attempt %d", attempts)
		return nil, want
	}
	conn, err := dialWhenReady(t.Context(), "unused.sock", nil, dial)
	c.True(attempts == 1, "want exactly one dial attempt, got %d", attempts)
	c.True(conn == nil, "permanent dial failure must not return a connection")
	c.True(err == want, "must return the dial error unchanged: got %v, want %v", err, want)
}

func TestDialWhenReadyReturnsRealInvalidPathError(t *testing.T) {
	c := assert.NewAborting(t)
	file := filepath.Join(shortDir(t), "file")
	c.NoError(os.WriteFile(file, nil, 0o600))
	conn, err := DialWhenReady(filepath.Join(file, "socket"), nil)
	c.True(conn == nil, "invalid path must not return a connection")
	var opErr *net.OpError
	c.True(errors.As(err, &opErr) && errors.Is(err, syscall.ENOTDIR), "must return the real ENOTDIR dial error: %v", err)
	c.True(!errors.Is(err, context.DeadlineExceeded), "permanent failure must not become a startup timeout: %v", err)
}

func TestDialWhenReadyTimesOutOnStaleSocket(t *testing.T) {
	c := assert.NewAborting(t)
	path := filepath.Join(shortDir(t), "stale")
	ln, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
	c.NoError(err)
	ln.SetUnlinkOnClose(false)
	c.NoError(ln.Close())
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	var d net.Dialer
	conn, err := dialWhenReady(ctx, path, nil, d.DialContext)
	c.True(conn == nil, "a stale socket is not a listener")
	c.True(errors.Is(err, context.DeadlineExceeded), "must return a bounded startup failure: %v", err)
}

func shortDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "testuds-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}
