// SPDX-License-Identifier: Apache-2.0

// Package h2conn speaks unencrypted, prior-knowledge HTTP/2 over a connection
// the caller already holds: a unix socket, an upgraded or hijacked TCP
// connection, or one dialled in the "wrong" direction for an inverted link.
// It uses net/http's own HTTP/2 (Protocols and HTTP2Config) and is standard
// library only, so the client binary may import it.
package h2conn

import (
	"context"
	"errors"
	"net"
	"net/http"
	"sync"
)

// Protocols is the protocol set for prior-knowledge HTTP/2 with no HTTP/1.1
// fallback: both ends of every link built here speak HTTP/2 from the first
// byte.
func Protocols() *http.Protocols {
	p := new(http.Protocols)
	p.SetUnencryptedHTTP2(true)
	return p
}

// Transport returns an http.Transport that speaks prior-knowledge HTTP/2 over
// whatever dial returns, for an http:// URL. The caller sets HTTP2 (keepalive
// pings, stream limits) on the result.
func Transport(dial func(ctx context.Context) (net.Conn, error)) *http.Transport {
	return &http.Transport{
		Protocols: Protocols(),
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return dial(ctx)
		},
	}
}

// ServeConn serves prior-knowledge HTTP/2 on conn until the connection ends or
// ctx is done, and only then returns. ctx is also every request's base
// context.
//
// net/http has no per-connection entry point, so conn is handed to
// http.Server.Serve through a listener that yields it once and then blocks
// until it is closed. The server closes conn when the peer goes away or the
// connection fails, and cancelling ctx closes it here; either way the blocked
// Accept returns, Serve returns, and Close tears down anything still in flight.
func ServeConn(ctx context.Context, conn net.Conn, handler http.Handler, cfg *http.HTTP2Config) error {
	c := &closeConn{Conn: conn, closed: make(chan struct{})}
	srv := &http.Server{
		Handler:     handler,
		Protocols:   Protocols(),
		HTTP2:       cfg,
		BaseContext: func(net.Listener) context.Context { return ctx },
	}
	stop := make(chan struct{})
	defer close(stop)
	go func() {
		select {
		case <-ctx.Done():
			_ = c.Close()
		case <-stop:
		}
	}()
	err := srv.Serve(&oneConnListener{conn: c})
	_ = srv.Close()
	if errors.Is(err, net.ErrClosed) || errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

// closeConn reports its own Close, which is what ends the listener's wait.
type closeConn struct {
	net.Conn
	once   sync.Once
	closed chan struct{}
}

func (c *closeConn) Close() error {
	err := c.Conn.Close()
	c.once.Do(func() { close(c.closed) })
	return err
}

// oneConnListener yields its connection once, then blocks until that
// connection is closed, so Serve lives exactly as long as the connection.
type oneConnListener struct {
	conn   *closeConn
	mu     sync.Mutex
	handed bool
}

func (l *oneConnListener) Accept() (net.Conn, error) {
	l.mu.Lock()
	if !l.handed {
		l.handed = true
		l.mu.Unlock()
		return l.conn, nil
	}
	l.mu.Unlock()
	<-l.conn.closed
	return nil, net.ErrClosed
}

// Close ends the listener by closing the connection: Serve calls it on its way
// out, and the connection has no life outside this server.
func (l *oneConnListener) Close() error { return l.conn.Close() }

func (l *oneConnListener) Addr() net.Addr { return l.conn.LocalAddr() }
