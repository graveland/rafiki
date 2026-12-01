// SPDX-License-Identifier: Apache-2.0

package main

import (
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sync"
	"syscall"
)

// listenUnixReady listens on a unix socket so that path only ever names a
// socket that is already accepting connections. net.Listen creates the socket
// file at bind() but accepts only after listen(), and a client watching for
// the file (rafiki setup's waitForSocket) that dials in that window is refused
// and never sees another event. The socket is bound in a fresh private
// directory beside path and renamed into place: the rename is atomic and
// fsnotify reports it as a Create of path.
//
// The 0700 directory prevents access by other local users while the socket
// has its initial mode. Only the 0600 socket is published. Binding never
// changes the process umask. Closing the returned listener removes path.
func listenUnixReady(path string) (net.Listener, error) {
	return listenUnixReadyWithBind(path, net.Listen)
}

// unixSocketPathMax reserves a byte for the terminating NUL in sun_path.
const unixSocketPathMax = len(syscall.RawSockaddrUnix{}.Path) - 1

// bind is injectable so tests can observe the real socket before chmod.
func listenUnixReadyWithBind(path string, bind func(network, address string) (net.Listener, error)) (_ net.Listener, err error) {
	if len(path) > unixSocketPathMax {
		return nil, fmt.Errorf("socket path %s is %d bytes, exceeds Unix socket path limit of %d bytes", path, len(path), unixSocketPathMax)
	}
	dir, err := os.MkdirTemp(filepath.Dir(path), ".u*")
	if err != nil {
		return nil, fmt.Errorf("create private socket directory for %s: %w", path, err)
	}
	tmp := filepath.Join(dir, "s")
	defer func() {
		if err != nil {
			_ = os.Remove(tmp)
			_ = os.Remove(dir)
		}
	}()
	// .u<random>/s fits wherever controller.sock fits in the same parent.
	if len(tmp) > unixSocketPathMax {
		return nil, fmt.Errorf("temporary socket path for %s is %d bytes, exceeds Unix socket path limit of %d bytes", path, len(tmp), unixSocketPathMax)
	}
	ln, err := bind("unix", tmp)
	if err != nil {
		return nil, fmt.Errorf("listen %s: %w", path, err)
	}
	ul := ln.(*net.UnixListener)
	defer func() {
		if err != nil {
			_ = ul.Close()
		}
	}()
	if err := os.Chmod(tmp, 0o600); err != nil {
		return nil, fmt.Errorf("chmod socket %s: %w", path, err)
	}
	if err := os.Rename(tmp, path); err != nil {
		return nil, fmt.Errorf("publish socket %s: %w", path, err)
	}
	// Once published, only readyUnixListener should unlink a socket path.
	ul.SetUnlinkOnClose(false)
	if err := os.Remove(dir); err != nil {
		_ = os.Remove(path)
		return nil, fmt.Errorf("remove private socket directory for %s: %w", path, err)
	}
	return &readyUnixListener{UnixListener: ul, path: path}, nil
}

// readyUnixListener removes its published path on the first Close.
type readyUnixListener struct {
	*net.UnixListener
	path string
	once sync.Once
}

func (l *readyUnixListener) Close() error {
	err := l.UnixListener.Close()
	l.once.Do(func() {
		if rerr := os.Remove(l.path); rerr != nil && !os.IsNotExist(rerr) && err == nil {
			err = rerr
		}
	})
	return err
}
