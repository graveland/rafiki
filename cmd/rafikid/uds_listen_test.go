// SPDX-License-Identifier: Apache-2.0

package main

import (
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/multigres/testkit/assert"
)

// shortSockDir returns a temp dir short enough for a unix socket path
// (~104 bytes on darwin); t.TempDir() nests under the full test name.
func shortSockDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "uds")
	assert.NewAborting(t).NoError(err, "MkdirTemp")
	t.Cleanup(func() { os.RemoveAll(dir) })
	return dir
}

func TestListenUnixReadyPublishesAnAcceptingSocket(t *testing.T) {
	c := assert.NewAborting(t)
	dir := shortSockDir(t)
	path := filepath.Join(dir, "controller.sock")

	ln, err := listenUnixReady(path)
	c.NoError(err, "listenUnixReady")
	t.Cleanup(func() { _ = ln.Close() })
	fi, err := os.Stat(path)
	c.NoError(err, "stat path")
	c.True(fi.Mode()&os.ModeSocket != 0, "path is not a socket: %v", fi.Mode())
	c.Eq(os.FileMode(0o600), fi.Mode().Perm(), "socket mode")
	entries, err := os.ReadDir(dir)
	c.NoError(err)
	c.Eq(1, len(entries), "only the published socket should remain")

	conn, err := net.DialTimeout("unix", path, time.Second)
	c.NoError(err, "dial the published socket")
	_ = conn.Close()

	c.NoError(ln.Close(), "Close")
	_, err = os.Stat(path)
	c.True(os.IsNotExist(err), "Close must remove path: %v", err)
}

func TestListenUnixReadyPrivateDuringBindAndConcurrentMkdir(t *testing.T) {
	c := assert.NewAborting(t)
	parent := shortSockDir(t)
	// The staging directory itself must be private even in a searchable parent.
	c.NoError(os.Chmod(parent, 0o755))
	path := filepath.Join(parent, "controller.sock")
	prompts := filepath.Join(parent, "prompts")

	var staging string
	ln, err := listenUnixReadyWithBind(path, func(network, tmp string) (net.Listener, error) {
		staging = filepath.Dir(tmp)
		ln, err := net.Listen(network, tmp)
		// Hold startup at the bind boundary until the independent MkdirAll
		// finishes. It must not inherit any transient socket umask.
		if err != nil {
			return nil, err
		}
		t.Cleanup(func() { _ = ln.Close() })
		mkdirDone := make(chan error, 1)
		go func() { mkdirDone <- os.MkdirAll(filepath.Join(prompts, ".tmp"), 0o700) }()
		c.NoError(<-mkdirDone, "mkdir during bind")
		fi, err := os.Stat(staging)
		c.NoError(err)
		c.Eq(os.FileMode(0o700), fi.Mode().Perm(), "staging directory mode during bind")
		c.Eq(uint32(os.Geteuid()), fi.Sys().(*syscall.Stat_t).Uid, "staging directory owner")
		fi, err = os.Lstat(tmp)
		c.NoError(err)
		c.True(fi.Mode()&os.ModeSocket != 0, "temporary node is not a socket: %v", fi.Mode())
		_, err = os.Lstat(path)
		c.True(os.IsNotExist(err), "socket published before chmod: %v", err)
		conn, err := net.DialTimeout(network, tmp, time.Second)
		c.NoError(err, "owner can dial the unpublished socket")
		_ = conn.Close()
		return ln, nil
	})
	c.NoError(err)
	t.Cleanup(func() { _ = ln.Close() })
	c.Eq(parent, filepath.Dir(staging), "staging directory must be a sibling")
	_, err = os.Lstat(staging)
	c.True(os.IsNotExist(err), "staging directory survives success: %v", err)
	for _, dir := range []string{prompts, filepath.Join(prompts, ".tmp")} {
		fi, err := os.Stat(dir)
		c.NoError(err)
		c.Eq(os.FileMode(0o700), fi.Mode().Perm(), "concurrent directory mode: %s", dir)
	}
}

func TestListenUnixReadyLeavesStaleTemporaryDirectoryAlone(t *testing.T) {
	c := assert.NewAborting(t)
	dir := shortSockDir(t)
	path := filepath.Join(dir, "controller.sock")
	staleDir := filepath.Join(dir, ".u1234567890")
	c.NoError(os.Mkdir(staleDir, 0o700))
	stalePath := filepath.Join(staleDir, "s")
	stale, err := net.ListenUnix("unix", &net.UnixAddr{Name: stalePath, Net: "unix"})
	c.NoError(err)
	stale.SetUnlinkOnClose(false)
	c.NoError(stale.Close())
	before, err := os.Lstat(stalePath)
	c.NoError(err)

	ln, err := listenUnixReady(path)
	c.NoError(err, "a crash-left staging directory must not block startup")
	defer ln.Close()
	conn, err := net.DialTimeout("unix", path, time.Second)
	c.NoError(err, "dial published socket")
	_ = conn.Close()
	after, err := os.Lstat(stalePath)
	c.NoError(err)
	c.True(os.SameFile(before, after), "stale socket must not be reused or removed")
	entries, err := os.ReadDir(dir)
	c.NoError(err)
	c.Eq(2, len(entries), "only the stale directory and published socket should remain")
}

func TestListenUnixReadyCleansUpOnPublishFailure(t *testing.T) {
	c := assert.NewAborting(t)
	dir := shortSockDir(t)
	path := filepath.Join(dir, "controller.sock")
	c.NoError(os.Mkdir(path, 0o700), "block rename with a directory")
	var bound net.Listener
	ln, err := listenUnixReadyWithBind(path, func(network, tmp string) (net.Listener, error) {
		var err error
		bound, err = net.Listen(network, tmp)
		return bound, err
	})
	if ln != nil {
		_ = ln.Close()
	}
	c.True(err != nil && strings.Contains(err.Error(), "publish socket"), "expected rename failure: %v", err)
	c.True(bound != nil, "bind did not run")
	ul := bound.(*net.UnixListener)
	_ = ul.SetDeadline(time.Now().Add(time.Second))
	conn, err := ul.Accept()
	if conn != nil {
		_ = conn.Close()
	}
	c.True(errors.Is(err, net.ErrClosed), "failed startup did not close the listener: %v", err)
	entries, err := os.ReadDir(dir)
	c.NoError(err)
	c.Eq(1, len(entries), "failed startup leaked a staging directory")
	c.True(entries[0].IsDir() && entries[0].Name() == filepath.Base(path), "cleanup touched the destination")
}

func TestListenUnixReadySocketPathLimit(t *testing.T) {
	c := assert.NewAborting(t)
	root := shortSockDir(t)
	const name = "controller.sock"
	parent := filepath.Join(root, strings.Repeat("x", unixSocketPathMax-len(root)-len(name)-2))
	c.NoError(os.Mkdir(parent, 0o700))
	path := filepath.Join(parent, name)
	c.Eq(unixSocketPathMax, len(path), "fixture path length")
	ln, err := listenUnixReady(path)
	c.NoError(err, "longest supported control path must bind")
	t.Cleanup(func() { _ = ln.Close() })
	conn, err := net.DialTimeout("unix", path, time.Second)
	c.NoError(err, "longest supported control path must accept")
	_ = conn.Close()

	tooLong := path + "x"
	_, err = listenUnixReady(tooLong)
	c.True(err != nil && strings.Contains(err.Error(), fmt.Sprintf("is %d bytes", len(tooLong))), "expected path length error: %v", err)

	// A short destination basename can fit even when .u<random>/s does not.
	deep := filepath.Join(root, strings.Repeat("y", unixSocketPathMax-len(root)-3))
	c.NoError(os.Mkdir(deep, 0o700))
	_, err = listenUnixReady(filepath.Join(deep, "s"))
	c.True(err != nil && strings.Contains(err.Error(), "temporary socket path") && strings.Contains(err.Error(), "is "), "expected a temporary path length error: %v", err)
	entries, err := os.ReadDir(deep)
	c.NoError(err)
	c.Eq(0, len(entries), "overlong temporary path leaked its directory")
}
