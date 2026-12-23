// SPDX-License-Identifier: Apache-2.0

package execpool

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"

	"connectrpc.com/connect"

	"go.graveland.dev/rafiki/internal/providerhttp"
	"go.graveland.dev/rafiki/pkg/executorpb"
	"go.graveland.dev/rafiki/pkg/executorpb/executorpbconnect"
)

// proxyTransport is an http.RoundTripper that carries a request over an
// executor's existing connection instead of dialing it. A provider with
// via_executor gets one of these as its sender's transport, so nothing above
// the transport layer knows the difference between a direct dial and a
// relayed one.
type proxyTransport struct {
	pool       *Pool
	executorID string
	proxyName  string
	provider   bool
	// targetURL carries a user MCP definition's complete URL; when set,
	// proxyName is empty and this transport rides ProxyStart.target_url.
	targetURL string
	// targetHost is the host of targetURL for messages: never the whole URL,
	// whose query may carry a secret.
	targetHost string
	// target reports that this transport rides ProxyStart.target_url, even
	// when targetURL could not be parsed.
	target bool
}

// NewProxyTransport builds the relay transport for one provider on one
// executor. It turns one http.Request into a ProxyStart plus body chunks, and
// one ProxyHead plus body chunks back into an http.Response.
func NewProxyTransport(p *Pool, executorID, proxyName string) http.RoundTripper {
	return &proxyTransport{pool: p, executorID: executorID, proxyName: proxyName}
}

// NewProviderProxyTransport requires same-origin redirects on the executor.
func NewProviderProxyTransport(p *Pool, executorID, proxyName string) http.RoundTripper {
	return &proxyTransport{pool: p, executorID: executorID, proxyName: proxyName, provider: true}
}

// invalidTargetHost is the fixed placeholder used in errors when a target URL
// has no usable host, so the raw URL and its query are never quoted.
const invalidTargetHost = "<invalid target>"

// NewMCPTargetTransport builds a relay transport for one user MCP definition's
// complete URL on one executor. It checks the executor's mcp_definitions
// capability at CONNECT time, before opening the stream, and refuses any
// request whose URL is not exactly targetURL.
func NewMCPTargetTransport(p *Pool, executorID, targetURL string) http.RoundTripper {
	t := &proxyTransport{
		pool:       p,
		executorID: executorID,
		targetHost: invalidTargetHost,
		target:     targetURL != "",
	}
	if u, err := url.Parse(targetURL); err == nil && u.Host != "" {
		// url.URL.String normalises the scheme's case and escapes the path, so
		// requests must be compared against the parsed target's spelling.
		t.targetURL = u.String()
		t.targetHost = u.Host
	}
	return t
}

// isTarget reports whether this transport rides ProxyStart.target_url.
func (t *proxyTransport) isTarget() bool { return t.target }

// wrap prefixes an error with this transport's subject. A target is named by
// host only; a declared proxy keeps its name.
func (t *proxyTransport) wrap(err error) error {
	if t.isTarget() {
		return fmt.Errorf("execpool: mcp target %s: %w", t.targetHost, err)
	}
	return fmt.Errorf("execpool: proxy %q: %w", t.proxyName, err)
}

func (t *proxyTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	var (
		client executorpbconnect.ExecutorServiceClient
		err    error
	)
	if t.isTarget() {
		if req.URL == nil || t.targetURL == "" || req.URL.String() != t.targetURL {
			return nil, t.wrap(errors.New("request URL is not the configured target"))
		}
		client, err = t.pool.connectClientForMCPDefinitions(t.executorID)
		if err != nil {
			var unsupported *mcpDefinitionsUnsupportedError
			if errors.As(err, &unsupported) {
				return nil, err
			}
			return nil, t.wrap(err)
		}
	} else {
		client, err = t.pool.connectClientForProxy(t.executorID, t.provider)
		if err != nil {
			return nil, t.wrap(err)
		}
	}
	stream := client.Proxy(req.Context())
	if t.provider {
		stream.RequestHeader().Set(providerhttp.RelayHeader, "1")
	}

	headers := make(map[string]string, len(req.Header))
	for k := range req.Header {
		headers[k] = req.Header.Get(k)
	}
	start := &executorpb.ProxyStart{
		Method:  req.Method,
		Headers: headers,
	}
	if t.isTarget() {
		start.TargetUrl = t.targetURL
	} else {
		start.ProxyName = t.proxyName
		start.Path = req.URL.RequestURI()
	}
	if err := stream.Send(&executorpb.ProxyRequest{
		Msg: &executorpb.ProxyRequest_Start{Start: start},
	}); err != nil {
		return nil, t.wrap(fmt.Errorf("send start: %w", err))
	}

	if req.Body != nil {
		buf := make([]byte, 32<<10)
		for {
			n, rerr := req.Body.Read(buf)
			if n > 0 {
				if err := stream.Send(&executorpb.ProxyRequest{
					Msg: &executorpb.ProxyRequest_Body{Body: append([]byte(nil), buf[:n]...)},
				}); err != nil {
					return nil, t.wrap(fmt.Errorf("send body: %w", err))
				}
			}
			if rerr == io.EOF {
				break
			}
			if rerr != nil {
				return nil, t.wrap(fmt.Errorf("read request body: %w", rerr))
			}
		}
	}
	// CloseRequest is the half-close that tells the executor the body is
	// complete. Without it the executor's io.Pipe never reaches EOF and the
	// upstream request never completes.
	if err := stream.CloseRequest(); err != nil {
		return nil, t.wrap(fmt.Errorf("close request: %w", err))
	}

	first, err := stream.Receive()
	if err != nil {
		var refusal *connect.Error
		if (t.provider || t.isTarget()) && errors.As(err, &refusal) && refusal.Code() == connect.CodeFailedPrecondition && refusal.Message() == providerhttp.ErrUnsafeRedirect.Error() {
			return nil, providerhttp.ErrUnsafeRedirect
		}
		return nil, t.wrap(err)
	}
	head := first.GetHead()
	if head == nil {
		return nil, t.wrap(errors.New("first response message was not a head"))
	}
	resp := &http.Response{
		Status:     http.StatusText(int(head.GetStatus())),
		StatusCode: int(head.GetStatus()),
		Proto:      "HTTP/1.1",
		ProtoMajor: 1,
		ProtoMinor: 1,
		Header:     make(http.Header, len(head.GetHeaders())),
		Request:    req,
	}
	for k, v := range head.GetHeaders() {
		resp.Header.Set(k, v)
	}
	// The body is a reader over the remaining stream, NOT a buffer: an SSE
	// response must be readable as it arrives, or a streaming turn stalls
	// until the upstream finishes.
	resp.Body = &proxyBody{stream: stream}
	return resp, nil
}

// proxyBody is an io.ReadCloser that pulls ProxyResponse messages from the
// stream and hands back their body bytes, one chunk at a time.
type proxyBody struct {
	stream *connect.BidiStreamForClient[executorpb.ProxyRequest, executorpb.ProxyResponse]
	// remainder holds bytes from a chunk that did not fit in the caller's
	// buffer on a previous Read.
	remainder []byte
	err       error // sticky: io.EOF or the terminal stream error
}

func (b *proxyBody) Read(p []byte) (int, error) {
	for len(b.remainder) == 0 {
		if b.err != nil {
			return 0, b.err
		}
		msg, err := b.stream.Receive()
		if err != nil {
			// connect signals a clean stream end with an error that WRAPS
			// io.EOF (via errors.Is) rather than being io.EOF itself — the
			// end-of-stream envelope carries protocol-specific flags connect
			// reports as CodeUnknown. io.Copy/io.ReadAll require the exact
			// sentinel to treat it as a clean end rather than a read failure,
			// so it must be normalized here, not left wrapped.
			if errors.Is(err, io.EOF) {
				err = io.EOF
			}
			b.err = err
			continue
		}
		if chunk := msg.GetBody(); len(chunk) > 0 {
			b.remainder = chunk
		}
		// A head-only message this far into the stream would be a protocol
		// error on the executor's part; there is nothing to hand back, so we
		// loop for the next message rather than surface a spurious success.
	}
	n := copy(p, b.remainder)
	b.remainder = b.remainder[n:]
	return n, nil
}

func (b *proxyBody) Close() error {
	return b.stream.CloseResponse()
}
