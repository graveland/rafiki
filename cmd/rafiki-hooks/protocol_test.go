// SPDX-License-Identifier: Apache-2.0

package main

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"

	"connectrpc.com/connect"

	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/rpcreason"

	"github.com/multigres/testkit/assert"
)

// TestDaemonTransportCarriesAndChecksAPILevel pins the gateway's client half:
// every request carries Rafiki-Protocol and Rafiki-Api-Level, an absent
// daemon level header is the base level and works, a level far above this
// client's is served, and a daemon below the minimum or with a malformed
// level is refused as a terminal failed_precondition with reason
// protocol_mismatch.
func TestDaemonTransportCarriesAndChecksAPILevel(t *testing.T) {
	c := assert.NewAborting(t)
	var gotEpoch, gotLevel string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotEpoch = r.Header.Get(protocol.EpochHeader)
		gotLevel = r.Header.Get(protocol.APILevelHeader)
		w.Header().Set(protocol.EpochHeader, strconv.Itoa(protocol.Epoch))
		w.Header().Set(protocol.APILevelHeader, strconv.Itoa(protocol.APILevel))
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	client := &http.Client{Transport: &daemonTransport{
		base:  http.DefaultTransport,
		token: "tok",
		epoch: strconv.Itoa(protocol.Epoch),
	}}
	resp, err := client.Get(srv.URL)
	c.NoError(err, "a current daemon must be served")
	if resp != nil {
		_ = resp.Body.Close()
	}
	c.Eq(strconv.Itoa(protocol.Epoch), gotEpoch, "request epoch")
	c.Eq(strconv.Itoa(protocol.APILevel), gotLevel, "request API level")

	for _, tc := range []struct {
		name         string
		headers      map[string]string
		allow        bool
		wantContains string
	}{
		{name: "no level header is base level", headers: nil, allow: true},
		{name: "far above the client", headers: map[string]string{protocol.APILevelHeader: strconv.Itoa(protocol.APILevel + 1000)}, allow: true},
		{name: "below the minimum", headers: map[string]string{protocol.APILevelHeader: "7"}, wantContains: "7"},
		{name: "malformed", headers: map[string]string{protocol.APILevelHeader: "abc"}, wantContains: `"abc"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewAborting(t)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set(protocol.EpochHeader, strconv.Itoa(protocol.Epoch))
				for k, v := range tc.headers {
					w.Header().Set(k, v)
				}
				w.WriteHeader(http.StatusOK)
			}))
			defer server.Close()

			client := &http.Client{Transport: &daemonTransport{
				base:  http.DefaultTransport,
				token: "tok",
				epoch: strconv.Itoa(protocol.Epoch),
			}}
			resp, err := client.Get(server.URL)
			if resp != nil {
				_ = resp.Body.Close()
			}
			if tc.allow {
				c.NoError(err, "the response should be accepted")
				return
			}
			c.Error(err, "the response should be refused")
			c.Eq(connect.CodeFailedPrecondition, connect.CodeOf(err), "code")
			c.Eq(protocol.ErrProtocolMismatch, rpcreason.Reason(err), "reason")
			c.StrContains(err.Error(), "upgrade the daemon", "message says which side to upgrade")
			c.StrContains(err.Error(), tc.wantContains, "message names the daemon's level")
		})
	}
}

// TestDaemonTransportLeavesAProxyErrorAlone pins the rule for a response that
// did not come from the daemon: a proxy's 502 has no level header and an HTML
// body, so it stays that status's error (unavailable to the Connect client),
// never a terminal protocol refusal.
func TestDaemonTransportLeavesAProxyErrorAlone(t *testing.T) {
	c := assert.NewAborting(t)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/html")
		w.WriteHeader(http.StatusBadGateway)
		_, _ = io.WriteString(w, "<html>bad gateway</html>")
	}))
	defer srv.Close()

	client := &http.Client{Transport: &daemonTransport{
		base:  http.DefaultTransport,
		token: "tok",
		epoch: strconv.Itoa(protocol.Epoch),
	}}
	resp, err := client.Get(srv.URL)
	c.NoError(err, "a proxy 502 must stay the status's error, not a protocol refusal")
	if resp != nil {
		c.Eq(http.StatusBadGateway, resp.StatusCode, "status")
		_ = resp.Body.Close()
	}
}
