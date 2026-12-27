// SPDX-License-Identifier: Apache-2.0

package server

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"connectrpc.com/connect"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/gen/rafiki/v1/rafikiv1connect"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/rpcreason"

	"github.com/multigres/testkit/assert"
)

// roundTripFunc lets a test observe the response headers a Connect client saw
// without reimplementing the transport.
type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// TestRequireEpochRefusesMissingAndWrongValues pins the refusal: a missing or
// wrong Rafiki-Protocol is a Connect failed_precondition with ErrorInfo reason
// protocol_mismatch, and the response STILL carries the daemon's own epoch so a
// client can always read it.
func TestRequireEpochRefusesMissingAndWrongValues(t *testing.T) {
	srv := httptest.NewServer(RequireEpoch(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})))
	defer srv.Close()

	var last http.Header
	base := srv.Client().Transport
	client := rafikiv1connect.NewControlClient(&http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			resp, err := base.RoundTrip(r)
			if resp != nil {
				last = resp.Header
			}
			return resp, err
		}),
	}, srv.URL)

	wrongEpoch := strconv.Itoa(protocol.Epoch - 1)
	for _, tc := range []struct {
		name  string
		epoch string
		peer  string
	}{
		{"missing header is epoch 1", "", "none"},
		{"wrong value", wrongEpoch, wrongEpoch},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewAborting(t)
			req := connect.NewRequest(&rafikiv1.ListModelsRequest{})
			if tc.epoch != "" {
				req.Header().Set(protocol.EpochHeader, tc.epoch)
			}
			_, err := client.ListModels(context.Background(), req)
			c.Eq(connect.CodeFailedPrecondition, connect.CodeOf(err), "code")
			c.Eq(protocol.ErrProtocolMismatch, rpcreason.Reason(err), "reason")
			c.StrContains(err.Error(), "this daemon speaks rafiki protocol "+strconv.Itoa(protocol.Epoch)+";", "message")
			c.StrContains(err.Error(), "peer sent "+tc.peer, "message names the peer")
			c.Eq(strconv.Itoa(protocol.Epoch), last.Get(protocol.EpochHeader),
				"a refusal must still carry the daemon's epoch")
			c.Eq(strconv.Itoa(protocol.APILevel), last.Get(protocol.APILevelHeader),
				"a refusal must still carry the daemon's API level")
		})
	}
}

// TestRequireEpochStreamRefusalIsLegible drives a REAL connect-go streaming
// client — no epoch header, an epoch-1 peer — against the gate and asserts the
// refusal arrives as failed_precondition plus the message. The gate forces the
// unary JSON form for everything, and connect-go's streaming client ignores a
// non-200 response body, so a stream would otherwise surface as a bare
// "internal: HTTP status 400 Bad Request" with no message.
func TestRequireEpochStreamRefusalIsLegible(t *testing.T) {
	c := assert.NewAborting(t)
	srv := httptest.NewServer(RequireEpoch(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})))
	defer srv.Close()

	client := rafikiv1connect.NewControlClient(srv.Client(), srv.URL)
	stream, err := client.StreamEvents(context.Background(), connect.NewRequest(&rafikiv1.StreamEventsRequest{}))
	if err == nil {
		stream.Receive()
		err = stream.Err()
	}
	c.Error(err, "a stream from a mismatched peer must be refused")
	c.Eq(connect.CodeFailedPrecondition, connect.CodeOf(err),
		"the stream refusal must carry failed_precondition, not a bare HTTP status")
	c.Eq(protocol.ErrProtocolMismatch, rpcreason.Reason(err), "reason")
	c.StrContains(err.Error(), "this daemon speaks rafiki protocol "+strconv.Itoa(protocol.Epoch)+";", "message names the daemon's epoch")
	c.StrContains(err.Error(), "peer sent none", "message names the peer")
}

// TestEpochStreamRefusalIsLegible is the -run 'Epoch'-visible entry for the
// test above, whose own name does not contain "Epoch".
func TestEpochStreamRefusalIsLegible(t *testing.T) {
	t.Run("RequireEpochStreamRefusalIsLegible", TestRequireEpochStreamRefusalIsLegible)
}

// TestRequireEpochPassesMatching pins the happy path: a matching header reaches
// the handler, and the response carries the epoch.
func TestRequireEpochPassesMatching(t *testing.T) {
	c := assert.NewAborting(t)
	ran := false
	h := RequireEpoch(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		ran = true
		w.WriteHeader(http.StatusOK)
	}))
	req := httptest.NewRequest(http.MethodPost, "/rafiki.v1.Control/ListModels", nil)
	req.Header.Set(protocol.EpochHeader, strconv.Itoa(protocol.Epoch))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	c.True(ran, "handler never ran for a matching epoch")
	c.Eq(http.StatusOK, rec.Code, "status")
	c.Eq(strconv.Itoa(protocol.Epoch), rec.Header().Get(protocol.EpochHeader), "response header")
	c.Eq(strconv.Itoa(protocol.APILevel), rec.Header().Get(protocol.APILevelHeader), "response API level")
}

// TestRequireEpochIgnoresNonConnectPaths pins that the gate is scoped to
// /rafiki.v1.*: the MCP face, /healthz and the upgrade routes are not Connect
// and must pass through untouched, with no epoch header forced onto them.
func TestRequireEpochIgnoresNonConnectPaths(t *testing.T) {
	c := assert.NewAborting(t)
	ran := false
	h := RequireEpoch(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		ran = true
		w.WriteHeader(http.StatusOK)
	}))
	for _, path := range []string{"/mcp/", "/healthz", "/executor/connect", "/daraja/connect"} {
		ran = false
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		c.True(ran, "handler never ran for %s", path)
		c.Eq(http.StatusOK, rec.Code, "status for %s", path)
		c.Eq("", rec.Header().Get(protocol.EpochHeader), "no epoch header on %s", path)
		c.Eq("", rec.Header().Get(protocol.APILevelHeader), "no API level header on %s", path)
	}
}

// connectProcedurePaths returns every RPC path the generated control.proto
// descriptor declares — Control and Login — so the route walk below cannot miss
// a verb when one is added.
func connectProcedurePaths(t *testing.T) []string {
	t.Helper()
	fd := rafikiv1.File_rafiki_v1_control_proto
	svcs := fd.Services()
	var paths []string
	for i := 0; i < svcs.Len(); i++ {
		svc := svcs.Get(i)
		methods := svc.Methods()
		for j := 0; j < methods.Len(); j++ {
			paths = append(paths, "/"+string(svc.FullName())+"/"+string(methods.Get(j).Name()))
		}
	}
	return paths
}

// TestEveryRafikiV1RouteIsGatedOnBothMounts walks every Control and Login
// procedure on both Connect mounts — the proxy face (Handler.Mount) and the UDS
// shape serveConnectUDS builds — and fails if any answers without the epoch
// header refused. On the proxy face the Control mount sits behind a deny-all
// wrap, so the 400 (not a 401) proves the gate is OUTSIDE authentication.
func TestEveryRafikiV1RouteIsGatedOnBothMounts(t *testing.T) {
	c := assert.NewAborting(t)
	paths := connectProcedurePaths(t)
	c.True(len(paths) > 2, "expected Control and Login procedures, got %d", len(paths))

	ok := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	deny := func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusUnauthorized)
		})
	}

	// Mount 1: the proxy face, built by Handler.Mount exactly as proxy.go does.
	proxy := http.NewServeMux()
	h := &Handler{ControlPath: "/rafiki.v1.Control/", Control: ok, LoginPath: "/rafiki.v1.Login/", Login: ok}
	h.Mount(proxy, deny)

	// Mount 2: the UDS shape serveConnectUDS builds — Control and Login each
	// wrapped in RequireEpoch.
	uds := http.NewServeMux()
	uds.Handle("/rafiki.v1.Control/", RequireEpoch(ok))
	uds.Handle("/rafiki.v1.Login/", RequireEpoch(ok))

	for _, mux := range []struct {
		name string
		mux  *http.ServeMux
	}{{"proxy", proxy}, {"uds", uds}} {
		for _, path := range paths {
			req := httptest.NewRequest(http.MethodPost, path, nil)
			handler, pattern := mux.mux.Handler(req)
			c.NotEq("", pattern, "%s: no route for %s", mux.name, path)
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)
			c.Eq(http.StatusBadRequest, rec.Code, "%s: %s answered without the epoch header refused", mux.name, path)
			c.Eq(strconv.Itoa(protocol.Epoch), rec.Header().Get(protocol.EpochHeader),
				"%s: %s refusal must carry the epoch", mux.name, path)
			c.Eq(strconv.Itoa(protocol.APILevel), rec.Header().Get(protocol.APILevelHeader),
				"%s: %s refusal must carry the API level", mux.name, path)
		}
	}

	// The same walk with the current epoch and a client API level below the
	// minimum: both mounts, Control and Login alike, refuse it and still carry
	// the daemon's level.
	for _, mux := range []struct {
		name string
		mux  *http.ServeMux
	}{{"proxy", proxy}, {"uds", uds}} {
		for _, path := range paths {
			req := httptest.NewRequest(http.MethodPost, path, nil)
			req.Header.Set(protocol.EpochHeader, strconv.Itoa(protocol.Epoch))
			req.Header.Set(protocol.APILevelHeader, "7")
			handler, pattern := mux.mux.Handler(req)
			c.NotEq("", pattern, "%s: no route for %s", mux.name, path)
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)
			c.Eq(http.StatusBadRequest, rec.Code, "%s: %s answered a level below the minimum", mux.name, path)
			c.Eq(strconv.Itoa(protocol.APILevel), rec.Header().Get(protocol.APILevelHeader),
				"%s: %s level refusal must carry the API level", mux.name, path)
		}
	}

	// The full level table on one Control and one Login procedure of each
	// mount: no level header, the minimum, below it, far above and malformed
	// all answer with the daemon's API level, served or refused.
	var controlPath, loginPath string
	for _, path := range paths {
		if controlPath == "" && strings.HasPrefix(path, "/rafiki.v1.Control/") {
			controlPath = path
		}
		if loginPath == "" && strings.HasPrefix(path, "/rafiki.v1.Login/") {
			loginPath = path
		}
	}
	c.NotEq("", controlPath, "expected a Control procedure")
	c.NotEq("", loginPath, "expected a Login procedure")
	for _, mux := range []struct {
		name string
		mux  *http.ServeMux
	}{{"proxy", proxy}, {"uds", uds}} {
		for _, path := range []string{controlPath, loginPath} {
			for _, tc := range []struct {
				name   string
				values []string
				allow  bool
			}{
				{name: "no level header", allow: true},
				{name: "minimum", values: []string{strconv.Itoa(protocol.MinClientLevel)}, allow: true},
				{name: "below minimum", values: []string{"7"}},
				{name: "far above", values: []string{strconv.Itoa(protocol.APILevel + 1000)}, allow: true},
				{name: "malformed abc", values: []string{"abc"}},
				{name: "malformed negative", values: []string{"-1"}},
				{name: "malformed zero", values: []string{"0"}},
				{name: "malformed fraction", values: []string{"9.5"}},
				{name: "malformed empty", values: []string{""}},
				{name: "malformed huge", values: []string{"999999999999999999999999999999"}},
			} {
				req := httptest.NewRequest(http.MethodPost, path, nil)
				req.Header.Set(protocol.EpochHeader, strconv.Itoa(protocol.Epoch))
				for _, v := range tc.values {
					req.Header.Add(protocol.APILevelHeader, v)
				}
				handler, pattern := mux.mux.Handler(req)
				c.NotEq("", pattern, "%s: no route for %s", mux.name, path)
				rec := httptest.NewRecorder()
				handler.ServeHTTP(rec, req)
				wantStatus := http.StatusBadRequest
				if tc.allow {
					// The proxy mount's Control handler is behind the deny-all
					// wrap, so an admitted request reaches a 401; the UDS mount
					// answers 200. Either proves the gate let it through.
					wantStatus = http.StatusOK
					if mux.name == "proxy" && strings.HasPrefix(path, "/rafiki.v1.Control/") {
						wantStatus = http.StatusUnauthorized
					}
				}
				c.Eq(wantStatus, rec.Code, "%s: %s %s status", mux.name, path, tc.name)
				c.Eq(strconv.Itoa(protocol.APILevel), rec.Header().Get(protocol.APILevelHeader),
					"%s: %s %s must carry the daemon API level", mux.name, path, tc.name)
			}
		}
	}
}

// TestEpochGatesEveryRafikiV1Route is the -run 'Epoch'-visible entry for the
// route walk above, whose own name does not contain "Epoch" and would otherwise
// be skipped by the task's `-run 'Epoch'` verify pattern.
func TestEpochGatesEveryRafikiV1Route(t *testing.T) {
	t.Run("EveryRafikiV1RouteIsGatedOnBothMounts", TestEveryRafikiV1RouteIsGatedOnBothMounts)
}

// TestRequireAPILevelRefusesBelowMinimumAndMalformed pins the API-level gate:
// no level header and the minimum are served, a level above the daemon's own
// is served, and a level below the minimum or a malformed value is refused as
// a Connect failed_precondition with reason protocol_mismatch, naming the
// client's level, the minimum and the side to upgrade. Every response, served
// or refused, carries the daemon's API level and epoch.
func TestRequireAPILevelRefusesBelowMinimumAndMalformed(t *testing.T) {
	var ran bool
	srv := httptest.NewServer(RequireEpoch(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		ran = true
		w.Header().Set("Content-Type", "application/proto")
		w.WriteHeader(http.StatusOK)
	})))
	defer srv.Close()

	var last http.Header
	base := srv.Client().Transport
	client := rafikiv1connect.NewControlClient(&http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			resp, err := base.RoundTrip(r)
			if resp != nil {
				last = resp.Header
			}
			return resp, err
		}),
	}, srv.URL)

	for _, tc := range []struct {
		name         string
		values       []string
		allow        bool
		wantContains string
	}{
		{name: "no level header is base level", allow: true},
		{name: "exactly the minimum", values: []string{strconv.Itoa(protocol.MinClientLevel)}, allow: true},
		{name: "far above the daemon level", values: []string{strconv.Itoa(protocol.APILevel + 1000)}, allow: true},
		{name: "below the minimum", values: []string{"7"}, wantContains: "7"},
		{name: "malformed abc", values: []string{"abc"}, wantContains: `"abc"`},
		{name: "malformed negative", values: []string{"-1"}, wantContains: `"-1"`},
		{name: "malformed zero", values: []string{"0"}, wantContains: `"0"`},
		{name: "malformed fraction", values: []string{"9.5"}, wantContains: `"9.5"`},
		{name: "malformed empty", values: []string{""}, wantContains: "malformed"},
		{name: "malformed huge", values: []string{"999999999999999999999999999999"}, wantContains: "malformed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewAborting(t)
			ran = false
			req := connect.NewRequest(&rafikiv1.ListModelsRequest{})
			req.Header().Set(protocol.EpochHeader, strconv.Itoa(protocol.Epoch))
			for _, v := range tc.values {
				req.Header().Add(protocol.APILevelHeader, v)
			}
			_, err := client.ListModels(context.Background(), req)
			c.Eq(strconv.Itoa(protocol.APILevel), last.Get(protocol.APILevelHeader),
				"every response carries the daemon's API level")
			c.Eq(strconv.Itoa(protocol.Epoch), last.Get(protocol.EpochHeader),
				"every response carries the daemon's epoch")
			if tc.allow {
				c.NoError(err, "the request should be served")
				c.True(ran, "handler did not run for an admitted level")
				return
			}
			c.False(ran, "handler ran for a refused level")
			c.Eq(connect.CodeFailedPrecondition, connect.CodeOf(err), "code")
			c.Eq(protocol.ErrProtocolMismatch, rpcreason.Reason(err), "reason")
			c.StrContains(err.Error(), "requires rafiki API level "+strconv.Itoa(protocol.MinClientLevel), "message names the minimum")
			c.StrContains(err.Error(), tc.wantContains, "message names the client's level")
			c.StrContains(err.Error(), "upgrade your rafiki client", "message says which side to upgrade")
		})
	}
}

// TestEpochEightClientWithoutAPILevelIsServed pins the v0.9.20 client shape:
// epoch 8 and no Rafiki-Api-Level header is the base level, which is served.
func TestEpochEightClientWithoutAPILevelIsServed(t *testing.T) {
	c := assert.NewAborting(t)
	ran := false
	h := RequireEpoch(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		ran = true
		w.WriteHeader(http.StatusOK)
	}))
	req := httptest.NewRequest(http.MethodPost, "/rafiki.v1.Control/ListModels", nil)
	req.Header.Set(protocol.EpochHeader, "8")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	c.True(ran, "an epoch-8 client with no API level header must be served")
	c.Eq(http.StatusOK, rec.Code, "status")
	c.Eq(strconv.Itoa(protocol.APILevel), rec.Header().Get(protocol.APILevelHeader), "response API level")
}

// TestRequireAPILevelStreamRefusalIsLegible drives a real connect-go streaming
// client against the level gate and asserts the refusal arrives as
// failed_precondition plus the message, like the epoch refusal does.
func TestRequireAPILevelStreamRefusalIsLegible(t *testing.T) {
	c := assert.NewAborting(t)
	srv := httptest.NewServer(RequireEpoch(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})))
	defer srv.Close()

	client := rafikiv1connect.NewControlClient(srv.Client(), srv.URL)
	req := connect.NewRequest(&rafikiv1.StreamEventsRequest{})
	req.Header().Set(protocol.EpochHeader, strconv.Itoa(protocol.Epoch))
	req.Header().Set(protocol.APILevelHeader, "7")
	stream, err := client.StreamEvents(context.Background(), req)
	if err == nil {
		stream.Receive()
		err = stream.Err()
	}
	c.Error(err, "a stream from a client below the minimum level must be refused")
	c.Eq(connect.CodeFailedPrecondition, connect.CodeOf(err),
		"the stream refusal must carry failed_precondition, not a bare HTTP status")
	c.Eq(protocol.ErrProtocolMismatch, rpcreason.Reason(err), "reason")
	c.StrContains(err.Error(), "requires rafiki API level "+strconv.Itoa(protocol.MinClientLevel), "message names the minimum")
}
