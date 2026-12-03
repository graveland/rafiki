// SPDX-License-Identifier: Apache-2.0

package execpool

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"

	"go.graveland.dev/rafiki/internal/providerhttp"
	"go.graveland.dev/rafiki/pkg/executor"
	"go.graveland.dev/rafiki/pkg/executorpb"

	"github.com/multigres/testkit/assert"
)

// proxyPoolFixture stands up a real pkg/executor.Server (with the given
// proxy allowlist) behind an in-process inverted connection, joins it to a
// fresh Pool, and returns the pool and the executor ID once the executor is
// live. The mapping under test is proxyTransport's; the transport underneath
// it is the real thing, exercised end to end.
func proxyPoolFixture(t *testing.T, proxies map[string]string) (*Pool, string) {
	t.Helper()
	const executorID = "exec-proxy"

	store := newFakeStore(executorID)
	p := New(store)
	p.healthInterval = time.Hour // no health polling noise in this test

	srv := executor.NewServer(executor.Options{Root: t.TempDir(), NoLSP: true, Proxies: proxies})
	assert.NewAborting(t).NoError(joinViaUpgrade(t, p, srv))

	waitFor(t, 5*time.Second, "executor to join", func() bool { return len(p.Live()) == 1 })
	return p, executorID
}

// The transport turns one http.Request into a ProxyStart plus body chunks, and
// one ProxyHead plus body chunks back into an http.Response.
func TestProxyTransportRoundTrip(t *testing.T) {
	c := assert.NewCollecting(t)
	var gotPath, gotHeader, gotBody string
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.RequestURI()
		gotHeader = r.Header.Get("X-Test")
		b, _ := io.ReadAll(r.Body)
		gotBody = string(b)
		w.Header().Set("X-Reply", "yes")
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte("world"))
	}))
	defer upstream.Close()

	p, executorID := proxyPoolFixture(t, map[string]string{"vmlx": upstream.URL})

	rt := NewProxyTransport(p, executorID, "vmlx")
	req, err := http.NewRequest(http.MethodPost, "http://ignored.invalid/v1/messages?x=1",
		strings.NewReader("hello"))
	c.Require().NoError(err)
	req.Header.Set("X-Test", "yes")

	resp, err := (&http.Client{Transport: rt}).Do(req)
	c.Require().NoError(err, "RoundTrip")
	defer resp.Body.Close()

	c.Eq(http.StatusCreated, resp.StatusCode, "status")
	c.Eq("yes", resp.Header.Get("X-Reply"), "response header X-Reply")
	body, err := io.ReadAll(resp.Body)
	c.Require().NoError(err, "read body")
	c.Eq("world", string(body), "body = %q, want", body)

	c.Eq("/v1/messages?x=1", gotPath, "upstream saw path")
	c.Eq("yes", gotHeader, "upstream saw X-Test")
	c.Eq("hello", gotBody, "upstream saw body")
}

// A response must be readable before the upstream finishes — an SSE stream
// that only arrives at EOF is useless for a streaming turn.
func TestProxyTransportStreamsIncrementally(t *testing.T) {
	c := assert.NewAborting(t)
	release := make(chan struct{})
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		flusher, ok := w.(http.Flusher)
		if !ok {
			t.Errorf("httptest ResponseWriter is not a Flusher")
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("a"))
		flusher.Flush()
		<-release
		_, _ = w.Write([]byte("b"))
	}))
	defer upstream.Close()

	p, executorID := proxyPoolFixture(t, map[string]string{"vmlx": upstream.URL})
	rt := NewProxyTransport(p, executorID, "vmlx")

	resp, err := (&http.Client{Transport: rt}).Get("http://ignored.invalid/stream")
	c.NoError(err, "RoundTrip")
	defer resp.Body.Close()

	first := make([]byte, 1)
	readDone := make(chan error, 1)
	go func() {
		_, err := io.ReadFull(resp.Body, first)
		readDone <- err
	}()

	select {
	case err := <-readDone:
		c.NoError(err, "read first byte")
	case <-time.After(3 * time.Second):
		t.Fatal("did not receive the first chunk before the upstream finished writing")
	}
	c.Eq("a", string(first), "first byte = %q, want", first)

	close(release)
	rest, err := io.ReadAll(resp.Body)
	c.NoError(err, "read rest")
	c.Eq("b", string(rest), "rest = %q, want", rest)
}

func TestProxyTransportUndeclaredNameSurfacesError(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("undeclared proxy name must never reach the upstream")
	}))
	defer upstream.Close()

	p, executorID := proxyPoolFixture(t, map[string]string{"vmlx": upstream.URL})
	rt := NewProxyTransport(p, executorID, "nope")

	resp, err := (&http.Client{Transport: rt}).Get("http://ignored.invalid/v1/messages")
	if err == nil {
		resp.Body.Close()
		t.Fatalf("RoundTrip succeeded with status %d, want an error naming the undeclared proxy", resp.StatusCode)
	}
	assert.NewCollecting(t).StrContains(err.Error(), "nope", "error")
}

// A caller resolving connectClientFor for an executor that never connected
// must get a plain, immediate error rather than a nil-pointer panic reaching
// into Proxy.
func TestProxyTransportUnknownExecutor(t *testing.T) {
	p := New(newFakeStore("exec-other"))
	rt := NewProxyTransport(p, "exec-does-not-exist", "vmlx")

	_, err := (&http.Client{Transport: rt}).Get("http://ignored.invalid/v1/messages")
	assert.NewAborting(t).Error(err, "RoundTrip succeeded against an executor that was never connected")
}

// A background goroutine mutating req.Header while RoundTrip reads it would be
// a caller bug, not this code's — but the transport's OWN concurrent halves
// (the send loop and the body reader) must not race each other. -race is what
// actually enforces this; the assertions just confirm the mapping still comes
// out right under it.
func TestProxyTransportConcurrentRoundTripsDoNotRace(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = io.Copy(w, r.Body)
	}))
	defer upstream.Close()

	p, executorID := proxyPoolFixture(t, map[string]string{"vmlx": upstream.URL})
	rt := NewProxyTransport(p, executorID, "vmlx")
	client := &http.Client{Transport: rt}

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			resp, err := client.Post("http://ignored.invalid/echo", "text/plain", strings.NewReader("ping"))
			if err != nil {
				t.Errorf("RoundTrip: %v", err)
				return
			}
			defer resp.Body.Close()
			b, err := io.ReadAll(resp.Body)
			if err != nil {
				t.Errorf("read body: %v", err)
				return
			}
			assert.NewCollecting(t).Eq("ping", string(b), "body = %q, want", b)
		}()
	}
	wg.Wait()
}

// legacyProviderRelayPeer speaks the same RPC schema but lacks the capability
// header. Count RPCs, not just upstream requests: no provider start, including
// its credential headers, may be sent to this peer.
type legacyProviderRelayPeer struct {
	*executor.Server
	proxyCalls atomic.Int32
}

func (p *legacyProviderRelayPeer) Describe(ctx context.Context, req *connect.Request[executorpb.DescribeRequest]) (*connect.Response[executorpb.DescribeResponse], error) {
	resp, err := p.Server.Describe(ctx, req)
	if err == nil {
		resp.Header().Del("Rafiki-Provider-Relay")
	}
	return resp, err
}

func (p *legacyProviderRelayPeer) Proxy(ctx context.Context, stream *connect.BidiStream[executorpb.ProxyRequest, executorpb.ProxyResponse]) error {
	p.proxyCalls.Add(1)
	return p.Server.Proxy(ctx, stream)
}

func TestProviderProxyTransportRequiresRedirectProtectionOnLiveConnection(t *testing.T) {
	c := assert.NewAborting(t)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(204) }))
	defer upstream.Close()
	const id = "exec-provider-reconnect"
	p := New(newFakeStore(id))
	p.healthInterval = time.Hour
	opts := executor.Options{Root: t.TempDir(), NoLSP: true, Proxies: map[string]string{"test": upstream.URL}}
	supported, err := joinViaUpgradeConn(t, p, executor.NewServer(opts))
	c.NoError(err, "join supported peer")
	waitFor(t, 5*time.Second, "supported peer", func() bool { return len(p.Live()) == 1 })
	hc := &http.Client{Transport: NewProviderProxyTransport(p, id, "test"), Timeout: 10 * time.Second}
	resp, err := hc.Post("http://relay.invalid/messages", "text/plain", strings.NewReader("synthetic"))
	c.NoError(err)
	resp.Body.Close()
	c.Eq(204, resp.StatusCode, "supported peer works")

	// The transport has selected a capable peer and sent its ProxyStart by
	// the first body read. Replace the live connection under the same ID
	// at that exact point, not via a timing race. It must never switch peers.
	legacy := &legacyProviderRelayPeer{Server: executor.NewServer(opts)}
	p.mu.RLock()
	original := p.live[id]
	p.mu.RUnlock()
	c.True(original != nil, "initial peer is live")
	body := &onFirstRelayRead{Reader: strings.NewReader("synthetic prompt"), first: func() {
		c.NoError(supported.Close(), "close pinned peer")
		waitFor(t, 5*time.Second, "supported peer disconnected", func() bool { return p.Parked(id) })
		c.NoError(joinViaUpgrade(t, p, legacy), "join legacy replacement")
		waitFor(t, 5*time.Second, "legacy connection to replace supported peer", func() bool {
			p.mu.RLock()
			defer p.mu.RUnlock()
			return p.live[id] != nil && p.live[id] != original
		})
	}}
	resp, err = hc.Post("http://relay.invalid/messages", "text/plain", body)
	if resp != nil {
		resp.Body.Close()
	}
	c.Error(err, "the pinned connection closed; request must not move to its replacement")
	c.Nil(body.first, "reconnect ran at the body-read boundary")
	c.Eq(int32(0), legacy.proxyCalls.Load(), "legacy replacement received no RPC")

	_, err = hc.Post("http://relay.invalid/messages", "text/plain", strings.NewReader("synthetic prompt"))
	c.True(errors.Is(err, providerhttp.ErrRelayUpgradeRequired), "legacy peer returns the typed refusal")
	c.Eq(int32(0), legacy.proxyCalls.Load(), "old same-epoch peer never receives a provider RPC")

	generic := &http.Client{Transport: NewProxyTransport(p, id, "test"), Timeout: 5 * time.Second}
	resp, err = generic.Get("http://relay.invalid/mcp")
	c.NoError(err)
	resp.Body.Close()
	c.Eq(204, resp.StatusCode, "generic proxy does not require the provider capability")
	c.Eq(int32(1), legacy.proxyCalls.Load())
}

type onFirstRelayRead struct {
	io.Reader
	first func()
}

func (r *onFirstRelayRead) Read(p []byte) (int, error) {
	if r.first != nil {
		f := r.first
		r.first = nil
		f()
	}
	return r.Reader.Read(p)
}

func TestProviderProxyTransportBlocksForeignRedirectEndToEnd(t *testing.T) {
	for _, socket := range []bool{false, true} {
		for _, status := range []int{302, 307} {
			t.Run(fmt.Sprintf("unix=%t/status=%d", socket, status), func(t *testing.T) {
				c := assert.NewCollecting(t)
				var upstreamCalls, foreignCalls atomic.Int32
				foreign := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { foreignCalls.Add(1); w.WriteHeader(204) }))
				defer foreign.Close()
				target := foreign.URL + "/foreign?synthetic-location"
				origin := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.URL.Path == "/foreign" {
						foreignCalls.Add(1)
						w.WriteHeader(204)
						return
					}
					upstreamCalls.Add(1)
					data, _ := io.ReadAll(r.Body)
					if string(data) != "synthetic-prompt" || r.Header.Get("x-api-key") != "synthetic-key" {
						t.Error("original provider must receive the intact synthetic request")
					}
					if r.Header.Get(providerhttp.RelayHeader) != "" {
						t.Error("RPC marker leaked upstream")
					}
					w.Header().Set("Location", target)
					w.WriteHeader(status)
				}))
				base := ""
				if socket {
					path := filepath.Join(t.TempDir(), "provider.sock")
					l, err := net.Listen("unix", path)
					c.Require().NoError(err)
					origin.Listener.Close()
					origin.Listener = l
					base = "unix://" + path
				}
				origin.Start()
				defer origin.Close()
				if !socket {
					base = origin.URL
				}
				p, id := proxyPoolFixture(t, map[string]string{"test": base})
				req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "http://relay.invalid/v1/messages", strings.NewReader("synthetic-prompt"))
				c.Require().NoError(err)
				req.Header.Set("x-api-key", "synthetic-key")
				resp, err := NewProviderProxyTransport(p, id, "test").RoundTrip(req)
				if resp != nil {
					resp.Body.Close()
				}
				c.True(errors.Is(err, providerhttp.ErrUnsafeRedirect), "the real daemon and executor must negotiate the provider marker")
				if err != nil {
					c.NotStrContains(err.Error(), "synthetic-location")
				}
				c.Eq(int32(1), upstreamCalls.Load())
				c.Eq(int32(0), foreignCalls.Load(), "neither redirect dial nor replay")
			})
		}
	}
}
