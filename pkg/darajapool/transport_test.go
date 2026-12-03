// SPDX-License-Identifier: Apache-2.0

package darajapool

import (
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/darajapb"
	"golang.org/x/net/http2"
)

type prefaceGateConn struct {
	net.Conn
	once          sync.Once
	writing       chan struct{}
	proceed       chan struct{}
	ctx           context.Context
	deadlineMu    sync.Mutex
	writeDeadline time.Time
	prefaceBound  time.Time
}

func (c *prefaceGateConn) SetWriteDeadline(deadline time.Time) error {
	c.deadlineMu.Lock()
	c.writeDeadline = deadline
	c.deadlineMu.Unlock()
	return c.Conn.SetWriteDeadline(deadline)
}

func (c *prefaceGateConn) Write(b []byte) (int, error) {
	c.once.Do(func() {
		c.deadlineMu.Lock()
		c.prefaceBound = c.writeDeadline
		c.deadlineMu.Unlock()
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
	const n = 8
	healthEntered := make(chan struct{}, n)
	finishHealth := make(chan struct{})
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
			} else if r.URL.Path == "/health" {
				healthEntered <- struct{}{}
				select {
				case <-finishHealth:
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
	go func() { c, err := clientForConn(pipe, prefaceWriteLimit); ready <- built{c, err} }()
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
	pipe.deadlineMu.Lock()
	prefaceBound, finalDeadline := pipe.prefaceBound, pipe.writeDeadline
	pipe.deadlineMu.Unlock()
	ck.False(prefaceBound.IsZero(), "preface must start with a bound")
	ck.True(finalDeadline.IsZero(), "the preface deadline must not leak to RPC writes")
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
	health := make(chan result, n)
	for range n {
		go func() { b, err := call(c.client, "/health"); health <- result{b, err} }()
	}
	for range n {
		select {
		case <-healthEntered:
		case early := <-health:
			t.Fatalf("health finished before all calls entered on the shared socket: %v", early)
		case <-ctx.Done():
			t.Fatal("concurrent health calls did not all reach the peer while relay was active")
		}
	}
	close(finishHealth)
	for range n {
		select {
		case got := <-health:
			ck.NoError(got.err)
			ck.Eq("/health", got.body)
		case <-ctx.Done():
			t.Fatal("health call did not finish")
		}
	}
	close(finishFirst)
	got := <-first
	ck.NoError(got.err)
	ck.Eq("/relay", got.body)
}

// Record the actual I/O error, not just the requested deadline: the
// other end of the pipe never reads a byte of the client's preface.
type prefaceErrorConn struct {
	net.Conn
	writes chan error
}

func (c *prefaceErrorConn) Write(b []byte) (int, error) {
	n, err := c.Conn.Write(b)
	select {
	case c.writes <- err:
	default:
	}
	return n, err
}

func TestInvertedClientClosesNonReadingPeerAtPrefaceDeadline(t *testing.T) {
	ck := assert.NewAborting(t)
	raw, peer := net.Pipe()
	defer peer.Close()
	defer raw.Close()
	ck.NoError(peer.SetWriteDeadline(time.Now().Add(3 * time.Second)))
	conn := &prefaceErrorConn{Conn: raw, writes: make(chan error, 1)}
	pool := New(NewRegistry())
	// A preface failure happens before live registration, not a disconnect
	// of a live generation.
	connected := make(chan string, 1)
	defer pool.OnConnect(func(id string) { connected <- id })()
	done := make(chan struct{})
	go func() {
		defer close(done)
		pool.serveWithPrefaceLimit(conn, relayIdentity{childID: "non-reader"}, 40*time.Millisecond)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("serve wedged before relay startup; preface write deadline did not fire")
	}
	select {
	case err := <-conn.writes:
		ck.True(errors.Is(err, os.ErrDeadlineExceeded), "actual blocked preface error: %v", err)
	default:
		t.Fatal("serve never tried writing the HTTP/2 preface")
	}
	ck.Empty(connected)
	// Write, rather than Read, so a missing close cannot accidentally unblock
	// a lurking preface writer.
	_, err := peer.Write([]byte("probe closed socket"))
	ck.True(errors.Is(err, io.ErrClosedPipe), "serve did not close the failed socket: %v", err)
}

func TestInvertedClientFailsAfterLossWithoutRedialAndReportsOneDisconnect(t *testing.T) {
	ck := assert.NewAborting(t)
	reg := NewRegistry()
	pool := New(reg)
	const id = "relay-loss"
	ticket, err := reg.MintTicket(id)
	ck.NoError(err)
	// Join the real HTTP upgrade handler so both the callback count and
	// absence of a late reconnect have a definite synchronization point.
	upgrades := pool.UpgradeHandler()
	handlerDone := make(chan struct{})
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	ck.NoError(err)
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { defer close(handlerDone); upgrades.ServeHTTP(w, r) })}
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() { _ = srv.Close() })
	disconnects := make(chan [sha256.Size]byte, 2)
	pool.OnLaunchDisconnect(func(child string, digest [sha256.Size]byte) {
		if child == id {
			disconnects <- digest
		}
	})
	socket, _, err := dialUpgrade(t, ln.Addr().String(), ticketHeader(id, ticket))
	ck.NoError(err)
	peerDone := serveTestDaraja(t, socket)
	waitLive(t, pool, id)
	holder, err := pool.RelayFor(id)
	ck.NoError(err)
	events, unsub := holder.subscribeLive()
	defer unsub()
	client, err := pool.ClientFor(id)
	ck.NoError(err)
	pool.mu.RLock()
	_, bound := pool.conns[id].httpCli.Transport.(*http.ClientConn)
	pool.mu.RUnlock()
	ck.True(bound, "saved client must be bound to a socket, not a re-dialing transport")
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	health, err := client.Health(ctx, connect.NewRequest(&darajapb.HealthRequest{}))
	ck.NoError(err)
	ck.True(health.Msg.GetRunning())
	ck.NoError(socket.Close())
	select {
	case <-handlerDone:
	case <-time.After(2 * time.Second):
		t.Fatal("live handler did not observe peer loss")
	}
	select {
	case <-peerDone:
	case <-time.After(2 * time.Second):
		t.Fatal("inverted HTTP/2 peer did not return")
	}
	ck.True(errors.Is(holder.ctx.Err(), context.Canceled), "relay holder context still alive")
	// Join this relay's subscriber, not unrelated process-global goroutines.
	deadline := time.After(2 * time.Second)
drain:
	for {
		select {
		case _, ok := <-events:
			if !ok {
				break drain
			}
		case <-deadline:
			t.Fatal("relay subscription leaked after serve returned")
		}
	}
	ck.Len(disconnects, 1)
	ck.Eq(sha256.Sum256([]byte(ticket)), <-disconnects)
	_, err = pool.ClientFor(id)
	ck.True(errors.Is(err, ErrDarajaLost), "pool retained dead relay: %v", err)
	for range 3 {
		callCtx, stop := context.WithTimeout(t.Context(), time.Second)
		_, err = client.Health(callCtx, connect.NewRequest(&darajapb.HealthRequest{}))
		ck.True(err != nil, "saved client succeeded after peer loss")
		ck.NoError(callCtx.Err(), "loss only returned because of the RPC deadline")
		ck.False(connect.CodeOf(err) == connect.CodeDeadlineExceeded, "loss was not a prompt connection error")
		stop()
	}
	ck.Empty(pool.Live())
	ck.Empty(disconnects, "post-loss calls generated another disconnect")
}

func TestInvertedClientSocketDialerHandsOffExactlyOnce(t *testing.T) {
	ck := assert.NewAborting(t)
	conn, peer := net.Pipe()
	defer conn.Close()
	defer peer.Close()
	dial := upgradedSocketDialer(conn)
	const calls = 8
	got := make(chan net.Conn, calls)
	for range calls {
		go func() {
			c, err := dial(t.Context(), "tcp", "unused:80")
			if (c == nil) != (err != nil) {
				t.Error("socket handoff success/error inconsistent")
			}
			got <- c
		}()
	}
	handedOff := 0
	for range calls {
		if c := <-got; c != nil {
			ck.True(c == conn)
			handedOff++
		}
	}
	ck.Eq(1, handedOff)
}
