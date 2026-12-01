package execpool

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"testing/synctest"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type markedBody struct{ closed bool }

func (*markedBody) Read([]byte) (int, error) { return 0, io.ErrUnexpectedEOF }
func (b *markedBody) Close() error           { b.closed = true; return nil }

func TestStreamAdmissionHoldsAndReleasesSlot(t *testing.T) {
	for _, mode := range []string{"close", "eof", "read error", "cancel"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				body := io.ReadCloser(io.NopCloser(strings.NewReader("stream frame")))
				if mode == "read error" {
					body = &markedBody{}
				}
				started := make(chan struct{}, 2)
				tripErr := errors.New("transport failure")
				admission := &streamAdmission{slots: make(chan struct{}, 1), next: roundTripFunc(func(r *http.Request) (*http.Response, error) {
					started <- struct{}{}
					if r.URL.Path == "/hold" {
						return &http.Response{Body: body}, nil
					}
					return nil, tripErr
				})}
				request := func(ctx context.Context, path string, body io.Reader) *http.Request {
					t.Helper()
					r, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://executor"+path, body)
					if err != nil {
						t.Fatal(err)
					}
					return r
				}
				live, cancelLive := context.WithCancel(t.Context())
				defer cancelLive()
				resp, err := admission.RoundTrip(request(live, "/hold", nil))
				if err != nil {
					t.Fatal(err)
				}
				defer resp.Body.Close()
				<-started
				if mode != "read error" {
					b := make([]byte, 1)
					if n, err := resp.Body.Read(b); n != 1 || err != nil {
						t.Fatalf("stream frame: %d, %v", n, err)
					}
				}
				queued, cancelQueued := context.WithCancel(t.Context())
				defer cancelQueued()
				canceledBody := &markedBody{}
				canceled := make(chan error, 1)
				canceledReq := request(queued, "/queued", canceledBody)
				go func() { _, err := admission.RoundTrip(canceledReq); canceled <- err }()
				synctest.Wait()
				if len(started) != 0 {
					t.Fatal("call entered transport while response body was live")
				}
				cancelQueued()
				synctest.Wait()
				select {
				case err := <-canceled:
					if !errors.Is(err, context.Canceled) || !canceledBody.closed {
						t.Fatalf("queued cancel: %v, request body closed=%v", err, canceledBody.closed)
					}
				default:
					t.Fatal("queued cancel did not return")
				}
				next := make(chan error, 1)
				nextReq := request(t.Context(), "/next", nil)
				go func() { _, err := admission.RoundTrip(nextReq); next <- err }()
				synctest.Wait()
				if len(started) != 0 {
					t.Fatal("canceling a queued call freed the live call's slot")
				}
				switch mode {
				case "close":
					if err := resp.Body.Close(); err != nil {
						t.Fatal(err)
					}
				case "eof":
					if _, err := io.Copy(io.Discard, resp.Body); err != nil {
						t.Fatal(err)
					}
				case "read error":
					if _, err := resp.Body.Read(make([]byte, 1)); !errors.Is(err, io.ErrUnexpectedEOF) {
						t.Fatal(err)
					}
				case "cancel":
					cancelLive()
				}
				synctest.Wait()
				select {
				case err := <-next:
					if !errors.Is(err, tripErr) {
						t.Fatalf("next request: %v", err)
					}
				default:
					t.Fatalf("%s did not release slot", mode)
				}
				if len(admission.slots) != 0 {
					t.Fatal("RoundTrip error leaked capacity")
				}
			})
		})
	}
}
