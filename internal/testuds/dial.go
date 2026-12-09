// Package testuds provides Unix socket fixtures for tests.
package testuds

import (
	"context"
	"errors"
	"fmt"
	"net"
	"syscall"
	"time"
)

// DialWhenReady connects to a test-owned Unix listener under a single startup
// deadline. Bind can publish the path before listen, so retry only missing or
// refused connections. The first successful connection is the test's real
// client, not a probe that could consume the server's first accept.
func DialWhenReady(path string, stopped <-chan error) (net.Conn, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	var d net.Dialer
	return dialWhenReady(ctx, path, stopped, d.DialContext)
}

func dialWhenReady(ctx context.Context, path string, stopped <-chan error, dial func(context.Context, string, string) (net.Conn, error)) (net.Conn, error) {
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()

	for {
		conn, err := dial(ctx, "unix", path)
		if err == nil {
			return conn, nil
		}
		select {
		case serveErr := <-stopped:
			if serveErr != nil {
				return nil, fmt.Errorf("server stopped before accepting at %s: %w", path, serveErr)
			}
			return nil, fmt.Errorf("server stopped before accepting at %s", path)
		default:
		}
		if !errors.Is(err, syscall.ENOENT) && !errors.Is(err, syscall.ECONNREFUSED) {
			return nil, err
		}
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("waiting for listener at %s: %w (last dial: %w)", path, ctx.Err(), err)
		case <-ticker.C:
		}
	}
}
