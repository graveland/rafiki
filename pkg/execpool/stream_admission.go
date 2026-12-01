package execpool

import (
	"context"
	"io"
	"net/http"
	"sync"
)

// streamAdmission bounds the number of requests that can reach HTTP/2's
// reservation machinery on one executor connection. Without it, a burst above
// the server's limit can reserve every slot before any headers are written:
// the header writer waits for the other reservations to drain, but they need
// the same writer lock to turn into streams. HTTP/2 still enforces the peer's
// SETTINGS and StrictMaxConcurrentStreams must remain enabled.
type streamAdmission struct {
	next  http.RoundTripper
	slots chan struct{}
}

func (a *streamAdmission) RoundTrip(req *http.Request) (*http.Response, error) {
	ctx := req.Context()
	select {
	case a.slots <- struct{}{}:
		// When capacity and cancellation race, do not forward a canceled call.
		if ctx.Err() == nil {
			return a.roundTripAdmitted(req)
		}
		<-a.slots
	case <-ctx.Done():
	}
	// RoundTripper owns the request body even when it never forwards the call.
	if req.Body != nil {
		_ = req.Body.Close()
	}
	return nil, ctx.Err()
}

func (a *streamAdmission) roundTripAdmitted(req *http.Request) (*http.Response, error) {
	resp, err := a.next.RoundTrip(req)
	if err != nil || resp == nil || resp.Body == nil {
		<-a.slots
		return resp, err
	}
	// Headers do not end a streaming RPC. Keep the slot until the caller is
	// done with the body or cancels. AfterFunc parks no waiting goroutine.
	release := sync.OnceFunc(func() { <-a.slots })
	stop := context.AfterFunc(req.Context(), release)
	resp.Body = &admittedBody{
		body:  resp.Body,
		close: sync.OnceValue(resp.Body.Close),
		finish: func() {
			stop()
			release()
		},
	}
	return resp, nil
}

func (a *streamAdmission) CloseIdleConnections() {
	if next, ok := a.next.(interface{ CloseIdleConnections() }); ok {
		next.CloseIdleConnections()
	}
}

type admittedBody struct {
	body   io.ReadCloser
	close  func() error
	finish func()
}

func (b *admittedBody) Read(p []byte) (int, error) {
	n, err := b.body.Read(p)
	switch err {
	case nil:
	case io.EOF:
		b.finish()
	default:
		// A decoder error (for example gzip) can precede the wire EOF.
		// Close the broken stream before returning its capacity.
		_ = b.Close()
	}
	return n, err
}

func (b *admittedBody) Close() error {
	defer b.finish()
	return b.close()
}
