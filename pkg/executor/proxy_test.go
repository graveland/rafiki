// SPDX-License-Identifier: Apache-2.0

package executor_test

import (
	"bytes"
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

	"connectrpc.com/connect"

	"go.graveland.dev/rafiki/internal/providerhttp"
	"go.graveland.dev/rafiki/pkg/executor"
	"go.graveland.dev/rafiki/pkg/executorpb"
	"go.graveland.dev/rafiki/pkg/protocol"

	"github.com/multigres/testkit/assert"
)

func TestParseProxyFlags(t *testing.T) {
	c := assert.NewCollecting(t)
	got, err := executor.ParseProxyFlags([]string{
		"vmlx=http://localhost:8005",
		"ollama=http://localhost:11434",
	})
	c.Require().NoError(err, "ParseProxyFlags")
	c.False(got["vmlx"] != "http://localhost:8005" || got["ollama"] != "http://localhost:11434", "got %v", got)
}

func TestParseProxyFlagsRejects(t *testing.T) {
	cases := []struct{ name, in, want string }{
		{"no equals", "vmlx", "want name=url"},
		{"empty name", "=http://x", "empty proxy name"},
		{"empty url", "vmlx=", "empty base url"},
		{"not a url", "vmlx=:::", "invalid base url"},
		{"non-http scheme", "vmlx=file:///etc/passwd", "must be http or https"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewCollecting(t)
			_, err := executor.ParseProxyFlags([]string{tc.in})
			c.Require().Error(err, "accepted %q", tc.in)
			c.StrContains(err.Error(), tc.want, "error")
		})
	}
}

func TestParseProxyFlagsRejectsDuplicate(t *testing.T) {
	_, err := executor.ParseProxyFlags([]string{"a=http://1", "a=http://2"})
	assert.NewAborting(t).False(err == nil || !strings.Contains(err.Error(), "duplicate"), "err = %v, want a duplicate-name error", err)
}

func TestProxyUnixFlagRejectsEmptyPath(t *testing.T) {
	c := assert.NewCollecting(t)
	for _, in := range []string{"x=unix://", "x=unix://relative/sock", "x=unix:relative"} {
		_, err := executor.ParseProxyFlags([]string{in})
		c.Require().Error(err, "accepted %q", in)
		c.StrContains(err.Error(), "unix", "error for %q", in)
	}
}

// proxyOnce drives one Proxy round trip through a real Connect server and
// returns the response head, the streamed body, and the stream's final error
// (nil on a clean EOF).
func proxyOnce(t *testing.T, srv *executor.Server, name, method, p string, headers map[string]string, body []byte, provider ...bool) (*executorpb.ProxyHead, []byte, error) {
	t.Helper()
	c := assert.NewAborting(t)
	client := newTestClient(t, srv)
	stream := client.Proxy(context.Background())
	if len(provider) > 0 && provider[0] {
		stream.RequestHeader().Set("Rafiki-Provider-Relay", "1")
	}
	c.NoError(stream.Send(&executorpb.ProxyRequest{
		Msg: &executorpb.ProxyRequest_Start{
			Start: &executorpb.ProxyStart{ProxyName: name, Method: method, Path: p, Headers: headers},
		},
	}), "send start")
	if len(body) > 0 {
		_ = stream.Send(&executorpb.ProxyRequest{
			Msg: &executorpb.ProxyRequest_Body{Body: body},
		})
	}
	_ = stream.CloseRequest()

	var head *executorpb.ProxyHead
	var out bytes.Buffer
	for {
		msg, err := stream.Receive()
		if err != nil {
			if errors.Is(err, io.EOF) {
				return head, out.Bytes(), nil
			}
			return head, out.Bytes(), err
		}
		switch m := msg.Msg.(type) {
		case *executorpb.ProxyResponse_Head:
			head = m.Head
		case *executorpb.ProxyResponse_Body:
			out.Write(m.Body)
		}
	}
}

func TestProxyUnixRelaysToASocket(t *testing.T) {
	c := assert.NewAborting(t)

	sockPath := filepath.Join(t.TempDir(), "docker.sock")
	ln, err := net.Listen("unix", sockPath)
	c.NoError(err, "listen unix")
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotBody, _ := io.ReadAll(r.Body)
		// Echo what arrived so the client can assert each piece.
		w.Header().Set("X-Echo-Path", r.URL.Path)
		w.WriteHeader(200)
		_, _ = w.Write([]byte(r.Method + " " + r.URL.RequestURI() + " " + r.Header.Get("X-Test") + " " + string(gotBody)))
	})}
	t.Cleanup(func() { _ = srv.Close() })
	go func() { _ = srv.Serve(ln) }()

	esrv := executor.NewServer(executor.Options{
		Root:    t.TempDir(),
		Proxies: map[string]string{"llm": "unix://" + sockPath},
	})
	head, body, err := proxyOnce(t, esrv, "llm", "POST", "/v1/chat?x=1", map[string]string{"X-Test": "yes"}, []byte(`{"hi":true}`))
	c.NoError(err, "proxy round trip")
	c.Require().NotNil(head, "head")
	c.Eq(int32(200), head.Status, "status")
	c.Eq("POST /v1/chat?x=1 yes {\"hi\":true}", string(body), "relayed method/path/header/body")
}

// entrypoint records the last request an upstream received.
type recordedRequest struct {
	method string
	path   string
	query  string
	body   []byte
	header string
}

// echoUpstream starts an httptest-style HTTP server that records what it
// received and answers 200 with a fixed body.
func echoUpstream(t *testing.T) (string, *recordedRequest) {
	t.Helper()
	rec := &recordedRequest{}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	assert.NewAborting(t).NoError(err, "listen")
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		rec.method = r.Method
		rec.path = r.URL.Path
		rec.query = r.URL.RawQuery
		rec.body = b
		rec.header = r.Header.Get("X-Test")
		w.WriteHeader(200)
		_, _ = w.Write([]byte("upstream-ok"))
	})}
	t.Cleanup(func() { _ = srv.Close() })
	go func() { _ = srv.Serve(ln) }()
	return "http://" + ln.Addr().String(), rec
}

func TestDockerGuardRefusesOversizeBody(t *testing.T) {
	c := assert.NewAborting(t)
	esrv := executor.NewServer(executor.Options{
		Root:    t.TempDir(),
		Proxies: map[string]string{"docker": "http://127.0.0.1:1"},
	})
	body := bytes.Repeat([]byte("a"), (1<<20)+10)
	_, _, err := proxyOnce(t, esrv, "docker", "POST", "/containers/create", nil, body)
	c.Require().Error(err, "oversize body must be refused")
	c.Eq(connect.CodeInvalidArgument, connect.CodeOf(err), "code")
}

func TestDockerGuardOnlyAppliesToProxyNamedDocker(t *testing.T) {
	c := assert.NewAborting(t)
	url, rec := echoUpstream(t)
	esrv := executor.NewServer(executor.Options{
		Root:    t.TempDir(),
		Proxies: map[string]string{"llm": url},
	})
	body := []byte(`{"HostConfig":{"Binds":["/etc:/host-etc"]}}`)
	head, respBody, err := proxyOnce(t, esrv, "llm", "POST", "/containers/create", nil, body)
	c.NoError(err, "proxy through a non-docker name")
	c.Require().NotNil(head, "head")
	c.Eq(int32(200), head.Status, "status")
	c.Eq("upstream-ok", string(respBody), "upstream body")
	c.Eq("POST", rec.method, "upstream method")
	c.Eq(string(body), string(rec.body), "upstream body intact")
}

func TestDockerGuardOnlyAppliesToContainersCreate(t *testing.T) {
	c := assert.NewAborting(t)
	url, rec := echoUpstream(t)
	esrv := executor.NewServer(executor.Options{
		Root:    t.TempDir(),
		Proxies: map[string]string{"docker": url},
	})
	head, respBody, err := proxyOnce(t, esrv, "docker", "GET", "/containers/json", nil, nil)
	c.NoError(err, "GET docker request")
	c.Require().NotNil(head, "head")
	c.Eq(int32(200), head.Status, "status")
	c.Eq("upstream-ok", string(respBody), "upstream body")
	c.Eq("GET", rec.method, "upstream method")
	c.Eq("/containers/json", rec.path, "upstream path")
}

func TestDockerGuardAppliesToVersionedPath(t *testing.T) {
	c := assert.NewAborting(t)
	url, rec := echoUpstream(t)
	esrv := executor.NewServer(executor.Options{
		Root:    t.TempDir(),
		Proxies: map[string]string{"docker": url},
	})
	body := []byte(`{"HostConfig":{"Binds":["/etc:/host-etc"]}}`)
	_, _, err := proxyOnce(t, esrv, "docker", "POST", "/v1.43/containers/create", nil, body)
	c.Require().Error(err, "versioned create must be guarded")
	c.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "code")
	c.Eq("", rec.method, "upstream must never be reached")
}

func TestDockerGuardReplaysTheBufferedBodyIntact(t *testing.T) {
	c := assert.NewAborting(t)
	url, rec := echoUpstream(t)
	esrv := executor.NewServer(executor.Options{
		Root:    t.TempDir(),
		Proxies: map[string]string{"docker": url},
	})
	// A volume mount passes the guard with no roots declared; the extra fields
	// make sure the whole body is replayed, not just what the guard parsed.
	body := []byte(`{"Image":"alpine","HostConfig":{"Mounts":[{"Type":"volume","Source":"vol","Target":"/data"}]},"Cmd":["true"]}`)
	head, respBody, err := proxyOnce(t, esrv, "docker", "POST", "/containers/create", nil, body)
	c.NoError(err, "create through the guard")
	c.Require().NotNil(head, "head")
	c.Eq(int32(200), head.Status, "status")
	c.Eq("upstream-ok", string(respBody), "upstream body")
	c.Eq(string(body), string(rec.body), "upstream received byte-identical body")
}

func TestDockerGuardAppliesToVersionGrammar(t *testing.T) {
	// Every path form docker's version middleware can route to a container
	// create must be guarded — including three-part, single-part and trailing-
	// dot versions, and a mixed-case route.
	paths := []string{
		"/v1.43/containers/create",
		"/v1.43.0/containers/create",
		"/v1/containers/create",
		"/v1.43./containers/create",
		"/Containers/Create",
	}
	bad := []byte(`{"HostConfig":{"Binds":["/:/host"]}}`)
	for _, p := range paths {
		t.Run(p, func(t *testing.T) {
			c := assert.NewAborting(t)
			url, rec := echoUpstream(t)
			esrv := executor.NewServer(executor.Options{
				Root:    t.TempDir(),
				Proxies: map[string]string{"docker": url},
			})
			_, _, err := proxyOnce(t, esrv, "docker", "POST", p, nil, bad)
			c.Require().Error(err, "create at %q must be guarded", p)
			c.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "code")
			c.Eq("", rec.method, "upstream must never be reached for %q", p)
		})
	}
}

func TestDockerGuardRefusesEncodedCreatePath(t *testing.T) {
	// The engine routes on the decoded path and a Go client drops the
	// fragment, so the guard must treat these as creates rather than stream
	// their body unchecked.
	paths := []string{
		"/containers/create#x",
		"/containers/creat%65",
		"/%63ontainers/create",
	}
	bad := []byte(`{"HostConfig":{"Binds":["/:/host"]}}`)
	for _, p := range paths {
		t.Run(p, func(t *testing.T) {
			c := assert.NewAborting(t)
			url, rec := echoUpstream(t)
			esrv := executor.NewServer(executor.Options{
				Root:    t.TempDir(),
				Proxies: map[string]string{"docker": url},
			})
			_, _, err := proxyOnce(t, esrv, "docker", "POST", p, nil, bad)
			c.Require().Error(err, "create at %q must be guarded", p)
			c.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "code")
			c.Eq("", rec.method, "upstream must never be reached for %q", p)
		})
	}
}

func TestDockerGuardPassesPullThrough(t *testing.T) {
	c := assert.NewAborting(t)
	url, rec := echoUpstream(t)
	esrv := executor.NewServer(executor.Options{
		Root:    t.TempDir(),
		Proxies: map[string]string{"docker": url},
	})
	// A registry-qualified image ref is percent-escaped in the query. The
	// `%`/`#` fail-closed test must apply to the path only, or the daemon cannot
	// pull such an image at all.
	head, respBody, err := proxyOnce(t, esrv, "docker", "POST",
		"/images/create?fromImage=localhost%3A5000%2Fa%2Fb&tag=latest", nil, nil)
	c.NoError(err, "a pull must stream through")
	c.Require().NotNil(head, "head")
	c.Eq(int32(200), head.Status, "status")
	c.Eq("upstream-ok", string(respBody), "upstream body")
	c.Eq("POST", rec.method, "upstream method")
	c.Eq("/images/create", rec.path, "upstream path")
	c.Eq("fromImage=localhost%3A5000%2Fa%2Fb&tag=latest", rec.query, "upstream query")
}

func TestDockerGuardRefusesDuplicateKeyBypass(t *testing.T) {
	c := assert.NewAborting(t)
	url, rec := echoUpstream(t)
	esrv := executor.NewServer(executor.Options{
		Root:    t.TempDir(),
		Proxies: map[string]string{"docker": url},
	})
	// A duplicate HostConfig carries a Binds the guard's map decode would not
	// see; the guard must refuse it, not forward it to the engine.
	body := []byte(`{"HostConfig":{"Binds":["/:/host"]},"HostConfig":{"NetworkMode":"none"}}`)
	_, _, err := proxyOnce(t, esrv, "docker", "POST", "/containers/create", nil, body)
	c.Require().Error(err, "duplicate-key bypass must be refused")
	c.Eq(connect.CodeInvalidArgument, connect.CodeOf(err), "code")
	c.Eq("", rec.method, "upstream must never be reached")
}

func TestDockerGuardPassesNormalPostThrough(t *testing.T) {
	c := assert.NewAborting(t)
	url, rec := echoUpstream(t)
	esrv := executor.NewServer(executor.Options{
		Root:    t.TempDir(),
		Proxies: map[string]string{"docker": url},
	})
	head, respBody, err := proxyOnce(t, esrv, "docker", "POST", "/containers/json", nil, []byte(`{"all":true}`))
	c.NoError(err, "a non-create POST must stream through")
	c.Require().NotNil(head, "head")
	c.Eq(int32(200), head.Status, "status")
	c.Eq("upstream-ok", string(respBody), "upstream body")
	c.Eq("POST", rec.method, "upstream method")
	c.Eq("/containers/json", rec.path, "upstream path")
	c.Eq(`{"all":true}`, string(rec.body), "body reached upstream intact")
}

// eventLog is a mutex-guarded, ordered event recorder shared between a proxy's
// BeforeSandboxCreate hook and an upstream server, so a test can assert that
// the hook ran before the upstream ever saw the request.
type eventLog struct {
	mu     sync.Mutex
	events []string
}

func (l *eventLog) add(e string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.events = append(l.events, e)
}

func (l *eventLog) snapshot() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.events...)
}

// eventUpstream starts an HTTP server that records each request it receives in
// log and answers 200.
func eventUpstream(t *testing.T, log *eventLog) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	assert.NewAborting(t).NoError(err, "listen")
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		log.add("upstream")
		w.WriteHeader(200)
		_, _ = w.Write([]byte("upstream-ok"))
	})}
	t.Cleanup(func() { _ = srv.Close() })
	go func() { _ = srv.Serve(ln) }()
	return "http://" + ln.Addr().String()
}

// guardedCreateBody is a body the docker create guard admits (a bare volume
// mount), so a test reaches the hook without tripping the allowlist.
var guardedCreateBody = []byte(`{"Image":"alpine","HostConfig":{"Mounts":[{"Type":"volume","Source":"vol","Target":"/data"}]}}`)

// TestProxyBeforeSandboxCreateRunsOnceBeforeForwarding: the hook fires exactly
// once, and before the upstream sees the create.
func TestProxyBeforeSandboxCreateRunsOnceBeforeForwarding(t *testing.T) {
	c := assert.NewAborting(t)
	log := &eventLog{}
	url := eventUpstream(t, log)
	esrv := executor.NewServer(executor.Options{
		Root:    t.TempDir(),
		Proxies: map[string]string{"docker": url},
		BeforeSandboxCreate: func(context.Context) error {
			log.add("hook")
			return nil
		},
	})
	head, respBody, err := proxyOnce(t, esrv, "docker", "POST", "/containers/create", nil, guardedCreateBody)
	c.NoError(err, "create through the guard")
	c.Require().NotNil(head, "head")
	c.Eq(int32(200), head.Status, "status")
	c.Eq("upstream-ok", string(respBody), "upstream body")
	c.EqDeep([]string{"hook", "upstream"}, log.snapshot(), "the hook runs exactly once, before the upstream sees the request")
}

// TestProxyBeforeSandboxCreateErrorRefusesCreate: a hook error becomes
// Unavailable and the create is never forwarded.
func TestProxyBeforeSandboxCreateErrorRefusesCreate(t *testing.T) {
	c := assert.NewAborting(t)
	url, rec := echoUpstream(t)
	esrv := executor.NewServer(executor.Options{
		Root:    t.TempDir(),
		Proxies: map[string]string{"docker": url},
		BeforeSandboxCreate: func(context.Context) error {
			return errors.New("foothold unavailable")
		},
	})
	_, _, err := proxyOnce(t, esrv, "docker", "POST", "/containers/create", nil, guardedCreateBody)
	c.Require().Error(err, "a failing hook must refuse the create")
	c.Eq(connect.CodeUnavailable, connect.CodeOf(err), "code")
	c.Eq("", rec.method, "upstream must never be reached")
}

// TestProxyBeforeSandboxCreateNotCalledForOtherRequests: the hook is scoped to
// guarded docker creates — a non-create docker POST and a non-docker proxy
// request never invoke it.
func TestProxyBeforeSandboxCreateNotCalledForOtherRequests(t *testing.T) {
	c := assert.NewAborting(t)
	var calls atomic.Int64
	url, _ := echoUpstream(t)
	esrv := executor.NewServer(executor.Options{
		Root:    t.TempDir(),
		Proxies: map[string]string{"docker": url, "llm": url},
		BeforeSandboxCreate: func(context.Context) error {
			calls.Add(1)
			return nil
		},
	})
	_, _, err := proxyOnce(t, esrv, "docker", "POST", "/containers/json", nil, []byte(`{"all":true}`))
	c.NoError(err, "a non-create docker POST must stream through")
	_, _, err = proxyOnce(t, esrv, "llm", "POST", "/containers/create", nil, []byte(`{}`))
	c.NoError(err, "a non-docker proxy request must stream through")
	c.Eq(int64(0), calls.Load(), "the hook runs only for guarded docker creates")
}

// A request the caller sent without a body must reach the upstream without
// one: no chunked transfer encoding and a zero length. Docker refuses a
// container start that carries a chunked body.
func TestProxyBodylessRequestIsNotChunked(t *testing.T) {
	c := assert.NewAborting(t)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	c.NoError(err, "listen")
	type seen struct {
		encoding []string
		length   int64
	}
	got := make(chan seen, 1)
	up := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		got <- seen{encoding: r.TransferEncoding, length: r.ContentLength}
		w.WriteHeader(204)
	})}
	t.Cleanup(func() { _ = up.Close() })
	go func() { _ = up.Serve(ln) }()

	esrv := executor.NewServer(executor.Options{
		Root:    t.TempDir(),
		Proxies: map[string]string{"up": "http://" + ln.Addr().String()},
	})
	head, _, err := proxyOnce(t, esrv, "up", "POST", "/containers/abc/start", nil, nil)
	c.NoError(err, "proxy round trip")
	c.Require().NotNil(head, "head")
	c.Eq(int32(204), head.Status, "status")

	s := <-got
	c.EqDeep([]string(nil), s.encoding, "a bodyless request must not be chunked")
	c.Eq(int64(0), s.length, "a bodyless request has zero length")
}

func TestProviderProxyRejectsForeignLocationsWithoutChangingGenericProxy(t *testing.T) {
	for _, unix := range []bool{false, true} {
		for _, status := range []int{302, 307} {
			c := assert.NewCollecting(t)
			var crossed, keys atomic.Int32
			foreignHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				crossed.Add(1)
				if r.Header.Get("x-api-key") == "synthetic-key" {
					keys.Add(1)
				}
				w.WriteHeader(204)
			})
			foreign := httptest.NewServer(foreignHandler)
			target := foreign.URL + "/hop?synthetic-untrusted-location"
			if unix {
				target = "http://foreign.invalid/hop?synthetic-untrusted-location"
			}
			original := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/hop" {
					foreignHandler.ServeHTTP(w, r)
					return
				}
				if r.URL.Path == "/canonical" {
					w.WriteHeader(204)
					return
				}
				where := target
				if r.URL.Path == "/same" {
					where = "/canonical"
				}
				w.Header().Set("Location", where)
				w.WriteHeader(status)
			}))
			base := ""
			if unix {
				sock := filepath.Join(t.TempDir(), "provider.sock")
				l, err := net.Listen("unix", sock)
				c.Require().NoError(err)
				original.Listener.Close()
				original.Listener = l
				base = "unix://" + sock
			}
			original.Start()
			if !unix {
				base = original.URL
			}
			esrv := executor.NewServer(executor.Options{Root: t.TempDir(), NoLSP: true, Proxies: map[string]string{"test": base}})
			headers := map[string]string{"x-api-key": "synthetic-key"}
			head, _, err := proxyOnce(t, esrv, "test", "POST", "/cross", headers, []byte("synthetic-prompt"), true)
			c.ErrorContains(err, "provider redirect would leave the configured origin")
			if err != nil {
				c.NotStrContains(err.Error(), "synthetic-untrusted-location")
			}
			c.Nil(head, "do not relay cross-origin Location even on streaming 307")
			c.Eq(int32(0), crossed.Load(), "no redirect recipient")
			c.Eq(int32(0), keys.Load(), "synthetic API key escaped")
			same, _, err := proxyOnce(t, esrv, "test", "GET", "/same", headers, nil, true)
			c.Require().NoError(err)
			c.Eq(int32(204), same.GetStatus(), "provider same-origin follows")
			generic, _, err := proxyOnce(t, esrv, "test", "GET", "/cross", nil, nil)
			c.Require().NoError(err)
			c.Eq(int32(204), generic.GetStatus(), "generic proxy semantics remain unchanged")
			original.Close()
			foreign.Close()
		}
	}
}

// proxyTargetOnce drives one Proxy round trip in the target_url form.
func proxyTargetOnce(t *testing.T, srv *executor.Server, method, targetURL string, headers map[string]string, body []byte) (*executorpb.ProxyHead, []byte, error) {
	t.Helper()
	c := assert.NewAborting(t)
	client := newTestClient(t, srv)
	stream := client.Proxy(context.Background())
	c.NoError(stream.Send(&executorpb.ProxyRequest{
		Msg: &executorpb.ProxyRequest_Start{
			Start: &executorpb.ProxyStart{Method: method, TargetUrl: targetURL, Headers: headers},
		},
	}), "send start")
	for len(body) > 0 {
		n := min(len(body), 1<<20)
		err := stream.Send(&executorpb.ProxyRequest{
			Msg: &executorpb.ProxyRequest_Body{Body: body[:n]},
		})
		c.NoError(err, "send body chunk")
		body = body[n:]
	}
	_ = stream.CloseRequest()

	var head *executorpb.ProxyHead
	var out bytes.Buffer
	for {
		msg, err := stream.Receive()
		if err != nil {
			if errors.Is(err, io.EOF) {
				return head, out.Bytes(), nil
			}
			return head, out.Bytes(), err
		}
		switch m := msg.Msg.(type) {
		case *executorpb.ProxyResponse_Head:
			head = m.Head
		case *executorpb.ProxyResponse_Body:
			out.Write(m.Body)
		}
	}
}

func TestProxyTargetURLRelaysTheConfiguredURL(t *testing.T) {
	base, rec := echoUpstream(t)
	target := base + "/mcp?x=1"
	srv := executor.NewServer(executor.Options{Root: t.TempDir()})

	for _, method := range []string{http.MethodGet, http.MethodPost, http.MethodDelete} {
		t.Run(method, func(t *testing.T) {
			cc := assert.NewCollecting(t)
			target := target
			body := []byte(nil)
			if method == http.MethodPost {
				body = []byte("payload")
			}
			head, respBody, err := proxyTargetOnce(t, srv, method, target, map[string]string{"X-Test": "yes"}, body)
			cc.Require().NoError(err, "proxy target round trip")
			cc.Require().NotNil(head, "head")
			cc.Eq(int32(200), head.Status, "status")
			cc.Eq("upstream-ok", string(respBody), "upstream body")
			cc.Eq(method, rec.method, "upstream method")
			cc.Eq("/mcp", rec.path, "upstream path")
			cc.Eq("x=1", rec.query, "upstream query")
			cc.Eq("yes", rec.header, "upstream header")
			cc.Eq(string(body), string(rec.body), "upstream body")
		})
	}
}

func TestProxyTargetURLRefusesInvalidStart(t *testing.T) {
	base, rec := echoUpstream(t)
	srv := executor.NewServer(executor.Options{Root: t.TempDir()})
	cases := []struct {
		name   string
		start  func() *executorpb.ProxyStart
		code   connect.Code
		phrase string
	}{
		{"relative url", func() *executorpb.ProxyStart {
			return &executorpb.ProxyStart{Method: "GET", TargetUrl: "/mcp"}
		}, connect.CodeInvalidArgument, "absolute http or https"},
		{"unsupported scheme", func() *executorpb.ProxyStart {
			return &executorpb.ProxyStart{Method: "GET", TargetUrl: "ftp://host/mcp"}
		}, connect.CodeInvalidArgument, "absolute http or https"},
		{"unix socket", func() *executorpb.ProxyStart {
			return &executorpb.ProxyStart{Method: "GET", TargetUrl: "unix:///var/run/docker.sock"}
		}, connect.CodeInvalidArgument, "absolute http or https"},
		{"no host", func() *executorpb.ProxyStart {
			return &executorpb.ProxyStart{Method: "GET", TargetUrl: "http:///mcp"}
		}, connect.CodeInvalidArgument, "absolute http or https"},
		{"userinfo", func() *executorpb.ProxyStart {
			return &executorpb.ProxyStart{Method: "GET", TargetUrl: "http://user:pw@127.0.0.1:1/mcp"}
		}, connect.CodeInvalidArgument, "must not carry credentials"},
		{"proxy name with target", func() *executorpb.ProxyStart {
			return &executorpb.ProxyStart{Method: "GET", TargetUrl: base, ProxyName: "vmlx"}
		}, connect.CodeInvalidArgument, "empty proxy_name and path"},
		{"path with target", func() *executorpb.ProxyStart {
			return &executorpb.ProxyStart{Method: "GET", TargetUrl: base, Path: "/x"}
		}, connect.CodeInvalidArgument, "empty proxy_name and path"},
		{"method not supported", func() *executorpb.ProxyStart {
			return &executorpb.ProxyStart{Method: "PUT", TargetUrl: base}
		}, connect.CodeInvalidArgument, "GET, POST or DELETE"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewAborting(t)
			client := newTestClient(t, srv)
			stream := client.Proxy(context.Background())
			c.NoError(stream.Send(&executorpb.ProxyRequest{
				Msg: &executorpb.ProxyRequest_Start{Start: tc.start()},
			}), "send start")
			_ = stream.CloseRequest()
			var gotErr error
			for {
				_, err := stream.Receive()
				if err != nil {
					if !errors.Is(err, io.EOF) {
						gotErr = err
					}
					break
				}
			}
			c.Require().Error(gotErr, "invalid target start was accepted")
			c.Eq(tc.code, connect.CodeOf(gotErr), "code")
			c.StrContains(gotErr.Error(), tc.phrase, "error")
			c.Eq("", rec.method, "upstream must never be reached")
		})
	}
}

func TestProxyTargetURLDeclaredOnlyRefuses(t *testing.T) {
	c := assert.NewAborting(t)
	base, rec := echoUpstream(t)
	srv := executor.NewServer(executor.Options{Root: t.TempDir(), MCPDeclaredOnly: true})
	_, _, err := proxyTargetOnce(t, srv, "GET", base, nil, nil)
	c.Require().Error(err, "target_url accepted on a declared-only executor")
	c.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "code")
	c.Eq("this executor runs only MCP servers declared on its command line", err.(*connect.Error).Message(), "message")
	c.Eq("", rec.method, "upstream must never be reached")
}

func TestProxyTargetURLRefusesCrossOriginRedirect(t *testing.T) {
	for _, status := range []int{http.StatusFound, http.StatusTemporaryRedirect, http.StatusPermanentRedirect} {
		method := http.MethodGet
		if status != http.StatusFound {
			method = http.MethodPost
		}
		t.Run(http.StatusText(status), func(t *testing.T) {
			c := assert.NewAborting(t)
			var originCalls, foreignCalls atomic.Int32
			foreign := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				foreignCalls.Add(1)
			}))
			defer foreign.Close()
			origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				originCalls.Add(1)
				w.Header().Set("Location", foreign.URL+"/stolen?token=secret-location")
				w.WriteHeader(status)
			}))
			defer origin.Close()
			srv := executor.NewServer(executor.Options{Root: t.TempDir()})
			body := []byte(nil)
			if method == http.MethodPost {
				body = []byte("payload")
			}
			_, _, err := proxyTargetOnce(t, srv, method, origin.URL+"/start?token=secret-start", nil, body)
			c.Require().Error(err, "a cross-origin redirect was followed")
			c.Eq(connect.CodeFailedPrecondition, connect.CodeOf(err), "code")
			c.True(errors.Is(err, providerhttp.ErrUnsafeRedirect) || strings.Contains(err.Error(), providerhttp.ErrUnsafeRedirect.Error()),
				"error does not name the unsafe redirect: %v", err)
			c.Eq(int32(1), originCalls.Load(), "origin requests")
			c.Eq(int32(0), foreignCalls.Load(), "the second host received a request")
			c.NotStrContains(err.Error(), "secret-location", "redirect query leaked")
		})
	}
}

func TestProxyTargetURLFollowsSameOriginRedirect(t *testing.T) {
	c := assert.NewAborting(t)
	var calls atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/start" {
			http.Redirect(w, r, "/final", http.StatusFound)
			return
		}
		calls.Add(1)
		_, _ = w.Write([]byte("final"))
	}))
	defer upstream.Close()
	srv := executor.NewServer(executor.Options{Root: t.TempDir()})
	head, body, err := proxyTargetOnce(t, srv, "GET", upstream.URL+"/start", nil, nil)
	c.NoError(err, "same-origin redirect")
	c.Require().True(head != nil, "head missing")
	c.Eq(int32(200), head.Status, "status")
	c.Eq("final", string(body), "final body")
	c.Eq(int32(1), calls.Load(), "final hopped once")
}

// A 307 or 308 on POST replays the request body, which the executor can do
// only because a definition request is buffered up to protocol.MaxFrameBytes.
func TestProxyTargetRedirectPOSTReplaysBody(t *testing.T) {
	for _, status := range []int{http.StatusTemporaryRedirect, http.StatusPermanentRedirect} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			c := assert.NewAborting(t)
			type finalRequest struct {
				method string
				body   []byte
			}
			final := make(chan finalRequest, 1)
			var starts atomic.Int32
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/start" {
					starts.Add(1)
					_, _ = io.Copy(io.Discard, r.Body)
					http.Redirect(w, r, "/final", status)
					return
				}
				body, _ := io.ReadAll(r.Body)
				final <- finalRequest{method: r.Method, body: body}
				_, _ = w.Write([]byte("final"))
			}))
			defer upstream.Close()
			srv := executor.NewServer(executor.Options{Root: t.TempDir()})
			payload := []byte(`{"jsonrpc":"2.0","method":"tools/list"}`)
			head, body, err := proxyTargetOnce(t, srv, http.MethodPost, upstream.URL+"/start", nil, payload)
			c.Require().NoError(err, "same-origin %d on POST", status)
			c.Require().True(head != nil, "head missing")
			c.Eq(int32(200), head.Status, "status")
			c.Eq("final", string(body), "final body")
			c.Eq(int32(1), starts.Load(), "start requests")
			got := <-final
			c.Eq(http.MethodPost, got.method, "redirected method")
			c.Eq(string(payload), string(got.body), "redirected upstream received the replayed body")
		})
	}
}

// A body past the buffer cap streams through the pipe as before, so an ordinary
// large POST is not refused by the redirect replay buffer.
func TestProxyTargetURLLargeBodyPastTheBufferCapStillStreams(t *testing.T) {
	c := assert.NewAborting(t)
	body := bytes.Repeat([]byte("a"), protocol.MaxFrameBytes+(1<<20))
	var received atomic.Int64
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	c.Require().NoError(err, "listen")
	upstream := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n, _ := io.Copy(io.Discard, r.Body)
		received.Store(n)
		w.WriteHeader(200)
		_, _ = w.Write([]byte("upstream-ok"))
	})}
	t.Cleanup(func() { _ = upstream.Close() })
	go func() { _ = upstream.Serve(ln) }()
	srv := executor.NewServer(executor.Options{Root: t.TempDir()})
	head, respBody, err := proxyTargetOnce(t, srv, http.MethodPost, "http://"+ln.Addr().String()+"/mcp", nil, body)
	c.Require().NoError(err, "large POST through a target_url")
	c.Require().True(head != nil, "head missing")
	c.Eq(int32(200), head.Status, "status")
	c.Eq("upstream-ok", string(respBody), "upstream body")
	c.Eq(int64(len(body)), received.Load(), "upstream received the whole body")
}

// net/http quotes a malformed Location header verbatim; the definition error
// path must replace it, because the header may echo a query string.
func TestProxyTargetURLMalformedLocationNeverQuotesIt(t *testing.T) {
	c := assert.NewAborting(t)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Location", "http://origin.invalid/%zz?token=synthetic-location-secret")
		w.WriteHeader(http.StatusFound)
	}))
	defer upstream.Close()
	srv := executor.NewServer(executor.Options{Root: t.TempDir()})
	_, _, err := proxyTargetOnce(t, srv, http.MethodGet, upstream.URL+"/start", nil, nil)
	c.Require().Error(err, "malformed Location was accepted")
	c.Eq(connect.CodeUnavailable, connect.CodeOf(err), "code")
	c.StrContains(err.Error(), "upstream returned an invalid Location header", "error")
	c.NotStrContains(err.Error(), "synthetic-location-secret", "malformed Location leaked")
}

func TestProxyTargetURLIgnoresEnvironmentProxy(t *testing.T) {
	c := assert.NewAborting(t)
	var proxyCalls atomic.Int32
	proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		proxyCalls.Add(1)
		w.WriteHeader(http.StatusBadGateway)
	}))
	defer proxySrv.Close()
	t.Setenv("HTTP_PROXY", proxySrv.URL)
	t.Setenv("http_proxy", proxySrv.URL)
	t.Setenv("NO_PROXY", "")
	t.Setenv("no_proxy", "")
	base, rec := echoUpstream(t)
	srv := executor.NewServer(executor.Options{Root: t.TempDir()})
	head, body, err := proxyTargetOnce(t, srv, "GET", base+"/mcp", nil, nil)
	c.NoError(err, "target round trip with HTTP_PROXY set")
	c.Require().True(head != nil, "head missing")
	c.Eq(int32(200), head.Status, "status")
	c.Eq("upstream-ok", string(body), "body")
	c.Eq("GET", rec.method, "target received the request")
	c.Eq(int32(0), proxyCalls.Load(), "the environment proxy was used")
}

func TestProxyTargetURLErrorNamesHostNotQuery(t *testing.T) {
	c := assert.NewAborting(t)
	dead := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	host := strings.TrimPrefix(dead.URL, "http://")
	dead.Close()
	srv := executor.NewServer(executor.Options{Root: t.TempDir()})
	_, _, err := proxyTargetOnce(t, srv, "GET", dead.URL+"/mcp?token=synthetic-secret-query", nil, nil)
	c.Require().Error(err, "request to a closed server succeeded")
	c.Eq(connect.CodeUnavailable, connect.CodeOf(err), "code")
	c.StrContains(err.Error(), host, "error names the host")
	c.NotStrContains(err.Error(), "synthetic-secret-query", "query string leaked")
}

func TestProxyTargetURLSkipsContainerCreateGuard(t *testing.T) {
	c := assert.NewAborting(t)
	base, rec := echoUpstream(t)
	srv := executor.NewServer(executor.Options{Root: t.TempDir()})
	body := []byte(`{"HostConfig":{"Binds":["/etc:/host-etc"]}}`)
	head, respBody, err := proxyTargetOnce(t, srv, "POST", base+"/containers/create", nil, body)
	c.NoError(err, "target_url container-create request")
	c.Require().True(head != nil, "head missing")
	c.Eq(int32(200), head.Status, "status")
	c.Eq("upstream-ok", string(respBody), "body")
	c.Eq("/containers/create", rec.path, "upstream path")
	c.Eq(string(body), string(rec.body), "upstream body intact")
}
