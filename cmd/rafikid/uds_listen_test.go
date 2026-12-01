// SPDX-License-Identifier: Apache-2.0

package main

import (
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"runtime"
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
	ops := systemUnixReadyOps()
	ops.bind = func(network, tmp string) (net.Listener, error) {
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
	}
	ln, err := ops.listen(path)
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
	ops := systemUnixReadyOps()
	ops.bind = func(network, tmp string) (net.Listener, error) {
		var err error
		bound, err = net.Listen(network, tmp)
		return bound, err
	}
	ln, err := ops.listen(path)
	if ln != nil {
		_ = ln.Close()
	}
	c.True(err != nil && strings.Contains(err.Error(), "publish socket"), "expected rename failure: %v", err)
	assertUnixListenerClosed(t, bound)
	entries, err := os.ReadDir(dir)
	c.NoError(err)
	c.Eq(1, len(entries), "failed startup leaked a staging directory")
	c.True(entries[0].IsDir() && entries[0].Name() == filepath.Base(path), "cleanup touched the destination")
}

func assertUnixListenerClosed(t *testing.T, bound net.Listener) {
	t.Helper()
	c := assert.NewAborting(t)
	c.True(bound != nil, "bind did not run")
	defer bound.Close()
	ul := bound.(*net.UnixListener)
	_ = ul.SetDeadline(time.Now().Add(time.Second))
	conn, err := ul.Accept()
	if conn != nil {
		_ = conn.Close()
	}
	c.True(errors.Is(err, net.ErrClosed), "failed startup did not close the listener: %v", err)
}

func TestListenUnixReadySocketIs0600AtPublication(t *testing.T) {
	c := assert.NewCollecting(t)
	path := filepath.Join(shortSockDir(t), "controller.sock")
	ops := systemUnixReadyOps()
	bind := ops.bind
	ops.bind = func(network, tmp string) (net.Listener, error) {
		ln, err := bind(network, tmp)
		if err != nil {
			return nil, err
		}
		// Start with a different mode regardless of the ambient umask. The
		// socket stays inside the private staging directory throughout.
		if err := os.Chmod(tmp, 0o400); err != nil {
			_ = ln.Close()
			return nil, err
		}
		return ln, nil
	}
	published := false
	ops.rename = func(tmp, dest string) error {
		c.Eq(path, dest)
		if err := os.Rename(tmp, dest); err != nil {
			return err
		}
		published = true
		// Sample the actual public inode before returning to the startup
		// code, so a chmod after rename cannot satisfy this assertion.
		fi, err := os.Lstat(dest)
		if err != nil {
			return err
		}
		c.True(fi.Mode()&os.ModeSocket != 0, "published node must be a socket")
		c.Eq(os.FileMode(0o600), fi.Mode().Perm(), "socket mode at publication")
		return nil
	}
	ln, err := ops.listen(path)
	c.Require().NoError(err)
	defer ln.Close()
	c.True(published, "rename callback did not observe publication")
}

func TestListenUnixReadyCleansUpOnStartupErrors(t *testing.T) {
	for _, phase := range []string{"bind", "chmod", "remove"} {
		t.Run(phase, func(t *testing.T) {
			c := assert.NewAborting(t)
			parent := shortSockDir(t)
			path := filepath.Join(parent, "controller.sock")
			ops := systemUnixReadyOps()
			injected := errors.New("injected startup failure")
			var stage string
			var bound net.Listener
			ops.bind = func(network, tmp string) (net.Listener, error) {
				stage = filepath.Dir(tmp)
				ln, err := net.Listen(network, tmp)
				c.NoError(err)
				t.Cleanup(func() { _ = ln.Close() })
				switch phase {
				case "bind":
					// Model a listen failure that left the bound inode.
					ln.(*net.UnixListener).SetUnlinkOnClose(false)
					c.NoError(ln.Close())
					return nil, injected
				case "chmod":
					// Remove the inode to make the real chmod return ENOENT.
					c.NoError(os.Remove(tmp))
				}
				bound = ln
				return ln, nil
			}
			rejectedRemoval := false
			ops.remove = func(name string) error {
				if phase == "remove" && name == stage && !rejectedRemoval {
					fi, err := os.Lstat(path)
					c.NoError(err, "destination must exist before staging removal")
					c.Eq(os.FileMode(0o600), fi.Mode().Perm(), "published socket permissions")
					rejectedRemoval = true
					return injected
				}
				return os.Remove(name)
			}
			ln, err := ops.listen(path)
			if ln != nil {
				_ = ln.Close()
			}
			c.True(ln == nil, "failed startup returned a listener")
			switch phase {
			case "bind":
				c.True(errors.Is(err, injected) && strings.Contains(err.Error(), "listen "), "bind failure: %v", err)
			case "chmod":
				c.True(errors.Is(err, os.ErrNotExist) && strings.Contains(err.Error(), "chmod socket"), "chmod failure: %v", err)
			case "remove":
				c.True(errors.Is(err, injected) && strings.Contains(err.Error(), "remove private socket directory"), "remove failure: %v", err)
				c.True(rejectedRemoval, "did not exercise post-publication removal")
			}
			if phase != "bind" {
				assertUnixListenerClosed(t, bound)
			}
			entries, err := os.ReadDir(parent)
			c.NoError(err)
			c.Eq(0, len(entries), "failed startup left entries: %v", entries)
		})
	}
}

func TestListenUnixReadySocketPathLimit(t *testing.T) {
	c := assert.NewAborting(t)
	root := shortSockDir(t)
	const name = "controller.sock"
	parent := filepath.Join(root, strings.Repeat("x", unixSocketPathMax-len(root)-len(name)-2))
	c.NoError(os.Mkdir(parent, 0o700))
	path := filepath.Join(parent, name)
	// Pin the native limits independently of the production constant.
	switch runtime.GOOS {
	case "darwin":
		c.Eq(103, len(path), "Darwin pathname limit")
	case "linux":
		c.Eq(107, len(path), "Linux pathname limit")
	}
	ln, err := listenUnixReady(path)
	c.NoError(err, "longest supported control path must bind")
	t.Cleanup(func() { _ = ln.Close() })
	conn, err := net.DialTimeout("unix", path, time.Second)
	c.NoError(err, "longest supported control path must accept")
	_ = conn.Close()

	tooLong := path + "x"
	// Probe Go's actual filesystem bind limit independently of our guard.
	beyond, err := net.Listen("unix", tooLong)
	if beyond != nil {
		_ = beyond.Close()
	}
	c.True(errors.Is(err, syscall.EINVAL), "net.Listen at %d bytes: %v", len(tooLong), err)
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
