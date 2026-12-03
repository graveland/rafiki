// SPDX-License-Identifier: Apache-2.0

package darajapool

import (
	"context"
	"io"
	"net"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/multigres/testkit/assert"
	"golang.org/x/net/http2"
)

type prefaceGateConn struct {
	net.Conn
	once    sync.Once
	writing chan struct{}
	proceed chan struct{}
	ctx     context.Context
}

func (c *prefaceGateConn) Write(b []byte) (int, error) {
	c.once.Do(func() {
		close(c.writing)
		select {
		case <-c.proceed:
		case <-c.ctx.Done():
		}
	})
	return c.Conn.Write(b)
}

func TestInvertedClientBindsSocketBeforeServingConcurrentCalls(t *testing.T) {
	ck := assert.NewAborting(t)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	nc, peer := net.Pipe()
	defer nc.Close()
	defer peer.Close()
	pipe := &prefaceGateConn{Conn: nc, writing: make(chan struct{}), proceed: make(chan struct{}), ctx: ctx}
	firstActive := make(chan struct{})
	finishFirst := make(chan struct{})
	serverDone := make(chan struct{})
	go func() {
		defer close(serverDone)
		(&http2.Server{}).ServeConn(peer, &http2.ServeConnOpts{Context: ctx, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/relay" {
				close(firstActive)
				select {
				case <-finishFirst:
				case <-ctx.Done():
				}
			}
			_, _ = io.WriteString(w, r.URL.Path)
		})})
	}()
	t.Cleanup(func() { _ = nc.Close(); _ = peer.Close(); <-serverDone })
	type built struct {
		client *http.Client
		err    error
	}
	ready := make(chan built, 1)
	go func() { c, err := clientForConn(pipe); ready <- built{c, err} }()
	call := func(c *http.Client, path string) (string, error) {
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, "http://daraja"+path, nil)
		r, err := c.Do(req)
		if err != nil {
			return "", err
		}
		defer r.Body.Close()
		b, err := io.ReadAll(r.Body)
		return string(b), err
	}
	select {
	case <-pipe.writing:
		// Correct: no usable client can escape ahead of binding the only socket.
		close(pipe.proceed)
	case old := <-ready:
		ck.NoError(old.err)
		go func() { _, _ = call(old.client, "/relay") }()
		select {
		case <-pipe.writing:
		case <-ctx.Done():
			t.Fatal("first request never wrote the preface")
		}
		// In the old pooled implementation, a second caller cannot see the
		// in-flight connection until the first dial writes its preface.
		_, err := call(old.client, "/health")
		t.Fatalf("client escaped before its socket was bound: concurrent call: %v", err)
	case <-ctx.Done():
		t.Fatal("no client and no preface write")
	}
	var c built
	select {
	case c = <-ready:
	case <-ctx.Done():
		t.Fatal("client did not finish binding")
	}
	ck.NoError(c.err)
	_, native := c.client.Transport.(*http.ClientConn)
	ck.True(native, "avoid the x/net Reserve/state-hook lock inversion")
	type result struct {
		body string
		err  error
	}
	first := make(chan result, 1)
	go func() { b, err := call(c.client, "/relay"); first <- result{b, err} }()
	select {
	case <-firstActive:
	case <-ctx.Done():
		t.Fatal("first request did not reach peer")
	}
	body, err := call(c.client, "/health")
	ck.NoError(err)
	ck.Eq("/health", body)
	close(finishFirst)
	got := <-first
	ck.NoError(got.err)
	ck.Eq("/relay", got.body)
}
