// SPDX-License-Identifier: Apache-2.0

package h2conn

import (
	"context"
	"io"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/multigres/testkit/assert"
)

// pair returns the two ends of one loopback TCP connection.
func pair(t *testing.T) (client, server net.Conn) {
	t.Helper()
	ck := assert.NewAborting(t)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	ck.NoError(err, "listen")
	defer ln.Close()
	accepted := make(chan net.Conn, 1)
	go func() {
		c, _ := ln.Accept()
		accepted <- c
	}()
	client, err = net.Dial("tcp", ln.Addr().String())
	ck.NoError(err, "dial")
	server = <-accepted
	ck.True(server != nil, "accept")
	t.Cleanup(func() { _ = client.Close(); _ = server.Close() })
	return client, server
}

func clientFor(conn net.Conn) *http.Client {
	handed := false
	return &http.Client{Transport: Transport(func(context.Context) (net.Conn, error) {
		if handed {
			return nil, net.ErrClosed
		}
		handed = true
		return conn, nil
	})}
}

func serve(t *testing.T, ctx context.Context, conn net.Conn, h http.Handler) <-chan error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- ServeConn(ctx, conn, h, nil) }()
	return done
}

func waitDone(t *testing.T, done <-chan error, why string) {
	t.Helper()
	select {
	case err := <-done:
		assert.NewAborting(t).NoError(err, "ServeConn returned an error")
	case <-time.After(5 * time.Second):
		t.Fatalf("ServeConn did not return after %s", why)
	}
}

func TestServeConnSpeaksHTTP2(t *testing.T) {
	ck := assert.NewAborting(t)
	cc, sc := pair(t)
	done := serve(t, t.Context(), sc, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, r.Proto)
	}))
	resp, err := clientFor(cc).Get("http://peer/")
	ck.NoError(err, "GET")
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	ck.Eq("HTTP/2.0", string(body), "the request reached the handler as HTTP/2")
	_ = cc.Close()
	waitDone(t, done, "the client closed the connection")
}

func TestServeConnReturnsWhenContextEnds(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	_, sc := pair(t)
	done := serve(t, ctx, sc, http.NotFoundHandler())
	cancel()
	waitDone(t, done, "its context was cancelled")
}

func TestServeConnRequestContextFollowsServeContext(t *testing.T) {
	ck := assert.NewAborting(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	cc, sc := pair(t)
	entered := make(chan struct{})
	ended := make(chan struct{})
	done := serve(t, ctx, sc, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(entered)
		<-r.Context().Done()
		close(ended)
	}))
	go func() {
		resp, err := clientFor(cc).Get("http://peer/")
		if err == nil {
			resp.Body.Close()
		}
	}()
	<-entered
	cancel()
	select {
	case <-ended:
	case <-time.After(5 * time.Second):
		ck.Fail("an in-flight handler's context was not cancelled with ServeConn's")
	}
	waitDone(t, done, "its context was cancelled with a request in flight")
}
