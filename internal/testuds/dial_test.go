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
	file := filepath.Join(shortDir(t), "file")
	c.NoError(os.WriteFile(file, nil, 0o600))
	conn, err := DialWhenReady(filepath.Join(file, "socket"), nil)
	c.True(conn == nil, "invalid path must not return a connection")
	var opErr *net.OpError
	c.True(errors.As(err, &opErr) && errors.Is(err, syscall.ENOTDIR), "must return the original dial error: %v", err)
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
	conn, err := dialWhenReady(ctx, path, nil)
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
