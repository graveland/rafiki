// SPDX-License-Identifier: Apache-2.0

package executor

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"path"
	"path/filepath"
	"sort"
	"strings"

	"connectrpc.com/connect"

	"go.graveland.dev/rafiki/internal/providerhttp"
	"go.graveland.dev/rafiki/pkg/executorpb"
	"go.graveland.dev/rafiki/pkg/protocol"
)

// ParseProxyFlags parses repeated --proxy name=base_url pairs into the
// allowlist. This is what an executor forwards to by NAME: the operator running
// this process decides what their own localhost is willing to serve. A daemon
// may also send a target_url of its own MCP definition, unless
// MCPDeclaredOnly is set.
func ParseProxyFlags(args []string) (map[string]string, error) {
	out := make(map[string]string, len(args))
	for _, a := range args {
		name, raw, ok := strings.Cut(a, "=")
		if !ok {
			return nil, fmt.Errorf("executor: --proxy %q: want name=url", a)
		}
		if name == "" {
			return nil, fmt.Errorf("executor: --proxy %q: empty proxy name", a)
		}
		if raw == "" {
			return nil, fmt.Errorf("executor: --proxy %q: empty base url", a)
		}
		if _, dup := out[name]; dup {
			return nil, fmt.Errorf("executor: --proxy %q: duplicate proxy name %q", a, name)
		}
		u, err := url.Parse(raw)
		if err != nil {
			return nil, fmt.Errorf("executor: --proxy %q: invalid base url: %w", a, err)
		}
		if u.Scheme == "unix" {
			// A unix base names the socket to dial, not an HTTP origin: the
			// request URL is built against the fixed http://docker origin and
			// the socket path is used only by the dialer. Accept it only in the
			// authority-less absolute form (unix:///var/run/docker.sock) so a
			// relative path or a host component cannot be mistaken for a socket.
			if u.Host != "" || u.Opaque != "" || u.Path == "" || !filepath.IsAbs(u.Path) {
				return nil, fmt.Errorf("executor: --proxy %q: unix base must be an absolute socket path (unix:///path/to.sock)", a)
			}
			out[name] = strings.TrimSuffix(raw, "/")
			continue
		}
		if u.Scheme != "http" && u.Scheme != "https" {
			return nil, fmt.Errorf("executor: --proxy %q: scheme must be http or https", a)
		}
		if u.Host == "" {
			return nil, fmt.Errorf("executor: --proxy %q: invalid base url: no host", a)
		}
		out[name] = strings.TrimSuffix(raw, "/")
	}
	return out, nil
}

// ProxyNames returns the declared proxy names, for DescribeResponse.
func (s *Server) ProxyNames() []string {
	out := make([]string, 0, len(s.opts.Proxies))
	for name := range s.opts.Proxies {
		out = append(out, name)
	}
	sort.Strings(out)
	return out
}

// Proxy relays one HTTP request to a pre-declared LLM endpoint and streams the
// response back. It is an HTTP forwarder, not a generic TCP proxy: the target
// is CONSTRUCTED from the operator's base URL plus a validated path, so a
// compromised daemon reaches only what the operator pre-approved.
func (s *Server) Proxy(
	ctx context.Context,
	stream *connect.BidiStream[executorpb.ProxyRequest, executorpb.ProxyResponse],
) error {
	first, err := stream.Receive()
	if err != nil {
		return connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("proxy: no start message: %w", err))
	}
	start := first.GetStart()
	if start == nil {
		return connect.NewError(connect.CodeInvalidArgument, errors.New("proxy: first message must be a start"))
	}

	// A target_url is a user's own MCP definition: a complete URL this daemon
	// sent, reached with a dedicated client that ignores the environment proxy
	// and follows same-origin redirects only. A proxy_name is the operator's
	// declared base, forwarded as before.
	targetURL := start.GetTargetUrl()
	definition := targetURL != ""
	var (
		target     string
		dialUnix   string
		targetHost string
	)
	if s.opts.MCPDeclaredOnly && definition {
		return connect.NewError(connect.CodePermissionDenied,
			errors.New("this executor runs only MCP servers declared on its command line"))
	}
	if definition {
		if start.GetProxyName() != "" || start.GetPath() != "" {
			return connect.NewError(connect.CodeInvalidArgument,
				errors.New("proxy: target_url requires an empty proxy_name and path"))
		}
		u, uerr := validateTargetURL(targetURL)
		if uerr != nil {
			return connect.NewError(connect.CodeInvalidArgument, uerr)
		}
		targetHost = u.Host
		switch start.GetMethod() {
		case http.MethodGet, http.MethodPost, http.MethodDelete:
		default:
			return connect.NewError(connect.CodeInvalidArgument,
				fmt.Errorf("proxy: method %q is not supported for a target_url (use GET, POST or DELETE)", start.GetMethod()))
		}
		target = targetURL
	} else {
		base, ok := s.opts.Proxies[start.GetProxyName()]
		if !ok {
			return connect.NewError(connect.CodePermissionDenied,
				fmt.Errorf("proxy: undeclared proxy name %q", start.GetProxyName()))
		}
		// A unix base names a socket, not an origin: the target is still built
		// as an http:// URL (joinProxyPath keeps validating the path) and the
		// dialer is what carries the socket. http/https bases join as before.
		httpBase := base
		if strings.HasPrefix(base, "unix://") {
			dialUnix = strings.TrimPrefix(base, "unix://")
			httpBase = "http://docker"
		}
		var jerr error
		target, jerr = joinProxyPath(httpBase, start.GetPath())
		if jerr != nil {
			return connect.NewError(connect.CodeInvalidArgument, jerr)
		}
	}

	// A pipe body has no known length, so Go would send EVERY request chunked,
	// including a bodyless one — and docker refuses a chunked container start.
	// Reading ahead to the first body chunk tells an empty body from a
	// streamed one: only a request that sends bytes gets the pipe.
	firstChunk, more := nextProxyBody(stream)
	var (
		body           io.Reader = http.NoBody
		definitionBody []byte
	)
	pr, pw := io.Pipe()
	defer pr.Close() // unblock the filler goroutine on every return path
	if definition && more {
		// A definition request is buffered up to the protocol frame cap so
		// req.GetBody exists and providerhttp.Guarded can follow a same-origin
		// 307/308 inside the executor, replaying the body. Past the cap the
		// body streams through the pipe as before, which a redirect cannot
		// replay.
		buf := append([]byte(nil), firstChunk...)
		for len(buf) <= protocol.MaxFrameBytes {
			b, ok := nextProxyBody(stream)
			if !ok {
				break
			}
			buf = append(buf, b...)
		}
		if len(buf) <= protocol.MaxFrameBytes {
			definitionBody = buf
			more = false
		} else {
			firstChunk = buf
		}
	}
	if more {
		body = pr
		go func() {
			defer pw.Close()
			if _, err := pw.Write(firstChunk); err != nil {
				return
			}
			for {
				b, ok := nextProxyBody(stream)
				if !ok {
					return // io.EOF on half-close: the body is complete
				}
				if _, err := pw.Write(b); err != nil {
					return
				}
			}
		}()
	}
	if definitionBody != nil {
		body = bytes.NewReader(definitionBody)
	}

	req, err := http.NewRequestWithContext(ctx, start.GetMethod(), target, body)

	if err != nil {
		return connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("proxy: build request: %w", err))
	}
	if definitionBody != nil {
		req.ContentLength = int64(len(definitionBody))
		req.GetBody = func() (io.ReadCloser, error) {
			return io.NopCloser(bytes.NewReader(definitionBody)), nil
		}
	}
	for k, v := range start.GetHeaders() {
		req.Header.Set(k, v)
	}

	// The docker create-guard needs the whole body before it can decide; every
	// other request streams the pipe straight through.
	if guardContainersCreate(start) {
		body, err := io.ReadAll(io.LimitReader(pr, maxContainerCreateBody+1))
		if err != nil {
			return connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("proxy: read container create body: %w", err))
		}
		if len(body) > maxContainerCreateBody {
			return connect.NewError(connect.CodeInvalidArgument,
				fmt.Errorf("proxy: container create body exceeds %d bytes", maxContainerCreateBody))
		}
		if err := checkCreateBody(body, s.opts.SandboxMountRoots, s.opts.SandboxRelayDir, s.opts.SandboxRelayVolume); err != nil {
			return err
		}
		req.Body = io.NopCloser(bytes.NewReader(body))
		req.ContentLength = int64(len(body))
		// The guarded create is the only point at which the executor may need
		// to stand up the foothold relay before the container it serves starts.
		// It runs after the guard has admitted the body and only for guarded
		// creates; a non-create request streams through untouched.
		if hook := s.opts.BeforeSandboxCreate; hook != nil {
			if err := hook(ctx); err != nil {
				return connect.NewError(connect.CodeUnavailable, fmt.Errorf("proxy: before sandbox create: %w", err))
			}
		}
	}

	providerRelay := stream.RequestHeader().Get(providerhttp.RelayHeader) == "1"
	var (
		client *http.Client
		resp   *http.Response
	)
	if definition {
		client = s.definitionProxyClient()
		resp, err = providerhttp.Do(client, req)
	} else {
		client = http.DefaultClient
		if dialUnix != "" {
			client = s.unixProxyClient(start.GetProxyName(), dialUnix)
		}
		if providerRelay {
			client = providerhttp.Guarded(client)
		}
		resp, err = client.Do(req)
	}
	if errors.Is(err, providerhttp.ErrUnsafeRedirect) && (providerRelay || definition) {
		return connect.NewError(connect.CodeFailedPrecondition, providerhttp.ErrUnsafeRedirect)
	}
	if err != nil {
		if definition {
			// The host is the address the caller named; the query string may
			// carry a credential and must not reach an error message.
			return connect.NewError(connect.CodeUnavailable,
				fmt.Errorf("proxy: %s: %w", targetHost, stripTargetError(err)))
		}
		return connect.NewError(connect.CodeUnavailable, fmt.Errorf("proxy: %s: %w", start.GetProxyName(), err))
	}
	defer resp.Body.Close()
	if location := resp.Header.Get("Location"); (providerRelay || definition) && location != "" && resp.StatusCode >= 300 && resp.StatusCode < 400 {
		current := req.URL
		if resp.Request != nil {
			current = resp.Request.URL
		}
		if err := providerhttp.CheckLocation(req.URL, current, location); err != nil {
			return connect.NewError(connect.CodeFailedPrecondition, err)
		}
	}

	head := &executorpb.ProxyHead{Status: int32(resp.StatusCode), Headers: map[string]string{}}
	for k := range resp.Header {
		head.Headers[k] = resp.Header.Get(k)
	}
	if err := stream.Send(&executorpb.ProxyResponse{
		Msg: &executorpb.ProxyResponse_Head{Head: head},
	}); err != nil {
		return err
	}

	buf := make([]byte, 16<<10)
	for {
		n, rerr := resp.Body.Read(buf)
		if n > 0 {
			if err := stream.Send(&executorpb.ProxyResponse{
				Msg: &executorpb.ProxyResponse_Body{Body: append([]byte(nil), buf[:n]...)},
			}); err != nil {
				return err
			}
		}
		if rerr == io.EOF {
			return nil
		}
		if rerr != nil {
			return connect.NewError(connect.CodeUnavailable, fmt.Errorf("proxy: read response: %w", rerr))
		}
	}
}

// nextProxyBody returns the next non-empty request body chunk, skipping
// messages that carry none. It reports false once the stream ends or errors,
// which is how the caller learns the body is complete.
func nextProxyBody(stream *connect.BidiStream[executorpb.ProxyRequest, executorpb.ProxyResponse]) ([]byte, bool) {
	for {
		msg, err := stream.Receive()
		if err != nil {
			return nil, false
		}
		if b := msg.GetBody(); len(b) > 0 {
			return b, true
		}
	}
}

// joinProxyPath builds the target URL. The path must be rooted and must not
// climb out of the base after cleaning — the base is the operator's grant, and
// a path that escapes it is a request for a target nobody approved.
func joinProxyPath(base, p string) (string, error) {
	if !strings.HasPrefix(p, "/") {
		return "", fmt.Errorf("proxy: path %q must be rooted", p)
	}
	raw, query, _ := strings.Cut(p, "?")
	clean := path.Clean(raw)
	if clean != raw && clean+"/" != raw {
		return "", fmt.Errorf("proxy: path %q escapes the declared base", p)
	}
	if strings.HasPrefix(clean, "/..") {
		return "", fmt.Errorf("proxy: path %q escapes the declared base", p)
	}
	// A request for "/" is a request for the base ITSELF, path and all. An
	// MCP endpoint declared as `--proxy codescan=http://host:8080/mcp` is
	// exactly this case: the protocol client names only the origin, and the
	// operator's base carries the path nobody asked it to guess. Appending
	// another slash would ask for /mcp/ instead.
	if u, uerr := url.Parse(base); clean == "/" && uerr == nil && strings.Trim(u.Path, "/") != "" {
		out := base
		if query != "" {
			out += "?" + query
		}
		return out, nil
	}
	out := base + clean
	if query != "" {
		out += "?" + query
	}
	return out, nil
}

// unixProxyClient returns the cached HTTP client for a proxy whose base is a
// unix socket, dialing socket. One client per proxy name, built lazily under
// the mutex and returned before any request is made: the lock is never held
// across a dial or a request, so a slow socket cannot serialize the executor.
func (s *Server) unixProxyClient(name, socket string) *http.Client {
	s.proxyMu.Lock()
	defer s.proxyMu.Unlock()
	if s.proxyClients == nil {
		s.proxyClients = make(map[string]*http.Client)
	}
	if c, ok := s.proxyClients[name]; ok {
		return c
	}
	c := &http.Client{
		Transport: &http.Transport{
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				var d net.Dialer
				return d.DialContext(ctx, "unix", socket)
			},
		},
	}
	s.proxyClients[name] = c
	return c
}

// validateTargetURL checks a user definition's complete URL: absolute http or
// https with a host and no embedded credentials. The error never quotes the
// raw URL because its query may carry a secret.
func validateTargetURL(raw string) (*url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil {
		return nil, errors.New("proxy: target_url is not a valid URL")
	}
	if !u.IsAbs() || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.Hostname() == "" {
		return nil, errors.New("proxy: target_url must be an absolute http or https URL with a host")
	}
	if u.User != nil {
		return nil, errors.New("proxy: target_url must not carry credentials")
	}
	return u, nil
}

// definitionProxyClient returns the shared client for ProxyStart.target_url:
// no environment proxy, and same-origin redirects only. The transport is a
// clone of http.DefaultTransport so its dial, idle and TLS-handshake timeouts
// are kept, with the environment proxy removed.
func (s *Server) definitionProxyClient() *http.Client {
	s.proxyMu.Lock()
	defer s.proxyMu.Unlock()
	if s.definitionClient == nil {
		transport := &http.Transport{}
		if dt, ok := http.DefaultTransport.(*http.Transport); ok {
			transport = dt.Clone()
		}
		transport.Proxy = nil
		s.definitionClient = providerhttp.Guarded(&http.Client{Transport: transport})
	}
	return s.definitionClient
}

// stripTargetError drops net/http's *url.Error wrapper, which quotes the whole
// request URL including its query string. A malformed Location header is also
// quoted verbatim by net/http and may come from the upstream's own query, so it
// is replaced by a fixed message.
func stripTargetError(err error) error {
	var ue *url.Error
	if errors.As(err, &ue) {
		err = ue.Err
	}
	if strings.HasPrefix(err.Error(), "failed to parse Location header") {
		return errors.New("upstream returned an invalid Location header")
	}
	return err
}
