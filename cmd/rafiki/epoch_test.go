// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"

	"connectrpc.com/connect"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/gen/rafiki/v1/rafikiv1connect"
	"go.graveland.dev/rafiki/pkg/profile"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/rpcreason"

	"github.com/multigres/testkit/assert"
)

// TestClientSendsEpochAndRejectsAnOldDaemon pins both halves of the client
// transport: every request carries Rafiki-Protocol, and a response whose header
// is missing (an old daemon) or different is refused with a message naming both
// epochs — never silently accepted.
func TestClientSendsEpochAndRejectsAnOldDaemon(t *testing.T) {
	c := assert.NewAborting(t)

	var gotReq string
	oldDaemon := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotReq = r.Header.Get(protocol.EpochHeader)
		w.WriteHeader(http.StatusOK) // no Rafiki-Protocol on the response
	}))
	defer oldDaemon.Close()

	client := &http.Client{Transport: &bearerTransport{base: http.DefaultTransport, token: "tok"}}
	resp, err := client.Get(oldDaemon.URL)
	if resp != nil {
		_ = resp.Body.Close()
	}
	c.Eq(strconv.Itoa(protocol.Epoch), gotReq, "every request must carry the epoch")
	c.Error(err, "a daemon that omits the response epoch must be rejected")
	c.StrContains(err.Error(),
		"daemon speaks rafiki protocol none; this client speaks "+strconv.Itoa(protocol.Epoch),
		"old-daemon error")
	c.StrContains(err.Error(), "upgrade the daemon")

	futureEpoch := strconv.Itoa(protocol.Epoch + 1)
	futureDaemon := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set(protocol.EpochHeader, futureEpoch)
		w.WriteHeader(http.StatusOK)
	}))
	defer futureDaemon.Close()

	resp, err = client.Get(futureDaemon.URL)
	if resp != nil {
		_ = resp.Body.Close()
	}
	c.Error(err, "a daemon speaking a future epoch must be rejected")
	c.StrContains(err.Error(),
		"daemon speaks rafiki protocol "+futureEpoch+"; this client speaks "+strconv.Itoa(protocol.Epoch),
		"wrong-epoch error")
	c.StrContains(err.Error(), "upgrade the daemon")
}

// TestClientDoesNotMaskAProtocolMismatchError pins the one exception to the
// response-header check: when the daemon itself refuses with a
// protocol_mismatch Connect error (even without the response header), the
// client must surface THAT error, not replace it with its own
// "upgrade the daemon" text.
func TestClientDoesNotMaskAProtocolMismatchError(t *testing.T) {
	c := assert.NewAborting(t)
	// A real Connect error, built the way the daemon's own gate builds it — but
	// answered WITHOUT the Rafiki-Protocol response header, the shape the client
	// must not mask.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		err := rpcreason.Attach(connect.NewError(connect.CodeFailedPrecondition,
			errors.New("this daemon speaks rafiki protocol 4; upgrade your rafiki client (peer sent none)")),
			protocol.ErrProtocolMismatch)
		_ = connect.NewErrorWriter().Write(w, r, err)
	}))
	defer srv.Close()

	client := &http.Client{Transport: &bearerTransport{base: http.DefaultTransport}}
	ctrl := rafikiv1connect.NewControlClient(client, srv.URL)
	_, err := ctrl.ListModels(context.Background(), connect.NewRequest(&rafikiv1.ListModelsRequest{}))
	c.Error(err, "expected the daemon's refusal")
	c.Eq(connect.CodeFailedPrecondition, connect.CodeOf(err), "code must be the daemon's, not a transport error")
	c.Eq(protocol.ErrProtocolMismatch, rpcreason.Reason(err), "the daemon's reason must survive")
	c.NotStrContains(err.Error(), "upgrade the daemon", "the client's own epoch error must not replace the daemon's")
}

// TestEpochClientDoesNotMaskAProtocolMismatchError is the -run 'Epoch'-visible
// entry for the test above, whose own name does not contain "Epoch".
func TestEpochClientDoesNotMaskAProtocolMismatchError(t *testing.T) {
	t.Run("ClientDoesNotMaskAProtocolMismatchError", TestClientDoesNotMaskAProtocolMismatchError)
}

// TestClientEpochRefusalIsTerminalFailedPrecondition drives the REAL generated
// Connect client through bearerTransport against a daemon that omits the
// response epoch (an old daemon). The refusal must be a Connect
// failed_precondition carrying the protocol_mismatch reason — not a plain
// error connect wraps as Unavailable, which would render as "is rafikid
// running?" and make an Unavailable-retrying caller (the cockpit's stream loop
// included) retry an old daemon forever.
func TestClientEpochRefusalIsTerminalFailedPrecondition(t *testing.T) {
	c := assert.NewAborting(t)
	oldDaemon := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK) // no Rafiki-Protocol: an epoch-1 daemon
	}))
	defer oldDaemon.Close()

	client := &http.Client{Transport: &bearerTransport{base: http.DefaultTransport}}
	ctrl := rafikiv1connect.NewControlClient(client, oldDaemon.URL)

	_, err := ctrl.ListModels(context.Background(), connect.NewRequest(&rafikiv1.ListModelsRequest{}))
	c.Error(err, "an old daemon must be refused")
	c.Eq(connect.CodeFailedPrecondition, connect.CodeOf(err),
		"unary: the client's epoch refusal must be failed_precondition, never unavailable")
	c.Eq(protocol.ErrProtocolMismatch, rpcreason.Reason(err),
		"unary: the protocol_mismatch reason must survive")

	stream, err := ctrl.StreamEvents(context.Background(), connect.NewRequest(&rafikiv1.StreamEventsRequest{}))
	if err == nil {
		stream.Receive()
		err = stream.Err()
	}
	c.Error(err, "an old daemon must refuse the stream too")
	c.Eq(connect.CodeFailedPrecondition, connect.CodeOf(err),
		"stream: terminal failed_precondition, never a retried unavailable")
	c.Eq(protocol.ErrProtocolMismatch, rpcreason.Reason(err),
		"stream: the protocol_mismatch reason must survive")

	// The CLI's rendering must show the upgrade message, not the misleading
	// "cannot reach the daemon" advice that an Unavailable produces.
	msg := connectVerbErr(err, oldDaemon.URL).Error()
	c.StrContains(msg, "protocol_mismatch", "the CLI must surface the rafiki reason")
	c.StrContains(msg, "upgrade the daemon", "the CLI must show the upgrade message")
	c.NotStrContains(msg, "is rafikid running", "an old daemon must not read as unreachable")
}

// TestEpochClientRefusalIsTerminal is the -run 'Epoch'-visible entry for the
// test above, whose own name does not contain "Epoch".
func TestEpochClientRefusalIsTerminal(t *testing.T) {
	t.Run("ClientEpochRefusalIsTerminalFailedPrecondition", TestClientEpochRefusalIsTerminalFailedPrecondition)
}

// epochResponseHeader makes a fake daemon answer with the current epoch, the
// way the real daemon's RequireEpoch gate does, so the CLI's client transport
// (which verifies the response header) accepts it.
func epochResponseHeader(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set(protocol.EpochHeader, strconv.Itoa(protocol.Epoch))
		w.Header().Set(protocol.APILevelHeader, strconv.Itoa(protocol.APILevel))
		next.ServeHTTP(w, r)
	})
}

// TestClientSendsAPILevelAndChecksTheDaemonsLevel pins the Go client's API
// level half: every request carries Rafiki-Api-Level, a daemon that sends no
// level header is the base level and works, one far above this client's level
// works, one below the minimum is refused as a terminal failed_precondition
// with reason protocol_mismatch and a message saying to upgrade the daemon.
func TestClientSendsAPILevelAndChecksTheDaemonsLevel(t *testing.T) {
	c := assert.NewAborting(t)
	var gotLevel string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotLevel = r.Header.Get(protocol.APILevelHeader)
		w.Header().Set(protocol.EpochHeader, strconv.Itoa(protocol.Epoch))
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	ep, err := connectEndpointFor(profile.Resolved{Name: "test", URL: srv.URL, Token: "tok"})
	c.NoError(err, "connectEndpointFor")
	resp, err := ep.httpClient.Get(srv.URL)
	c.NoError(err, "a daemon with no API level header must be served")
	if resp != nil {
		_ = resp.Body.Close()
	}
	c.Eq(strconv.Itoa(protocol.APILevel), gotLevel, "every request must carry the client API level")

	for _, tc := range []struct {
		name         string
		levelHeader  string
		allow        bool
		wantContains string
	}{
		{name: "below the minimum", levelHeader: "7", wantContains: "7"},
		{name: "malformed", levelHeader: "abc", wantContains: `"abc"`},
		{name: "far above the client", levelHeader: strconv.Itoa(protocol.APILevel + 1000), allow: true},
		{name: "current level", levelHeader: strconv.Itoa(protocol.APILevel), allow: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewAborting(t)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set(protocol.EpochHeader, strconv.Itoa(protocol.Epoch))
				w.Header().Set(protocol.APILevelHeader, tc.levelHeader)
				w.WriteHeader(http.StatusOK)
			}))
			defer server.Close()

			ep, err := connectEndpointFor(profile.Resolved{Name: "test", URL: server.URL, Token: "tok"})
			c.NoError(err, "connectEndpointFor")
			resp, err := ep.httpClient.Get(server.URL)
			if resp != nil {
				_ = resp.Body.Close()
			}
			if tc.allow {
				c.NoError(err, "the response should be served")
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

// TestClientAPILevelRefusalIsTerminalFailedPrecondition drives the generated
// Connect client through bearerTransport against a daemon below the minimum
// level: unary and stream both fail terminally as failed_precondition with
// reason protocol_mismatch, never as a retried unavailable.
func TestClientAPILevelRefusalIsTerminalFailedPrecondition(t *testing.T) {
	c := assert.NewAborting(t)
	oldDaemon := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set(protocol.EpochHeader, strconv.Itoa(protocol.Epoch))
		w.Header().Set(protocol.APILevelHeader, "7")
		w.WriteHeader(http.StatusOK)
	}))
	defer oldDaemon.Close()

	client := &http.Client{Transport: &bearerTransport{base: http.DefaultTransport}}
	ctrl := rafikiv1connect.NewControlClient(client, oldDaemon.URL)

	_, err := ctrl.ListModels(context.Background(), connect.NewRequest(&rafikiv1.ListModelsRequest{}))
	c.Error(err, "a daemon below the minimum API level must be refused")
	c.Eq(connect.CodeFailedPrecondition, connect.CodeOf(err), "unary: failed_precondition, never unavailable")
	c.Eq(protocol.ErrProtocolMismatch, rpcreason.Reason(err), "unary: the protocol_mismatch reason must survive")

	stream, err := ctrl.StreamEvents(context.Background(), connect.NewRequest(&rafikiv1.StreamEventsRequest{}))
	if err == nil {
		stream.Receive()
		err = stream.Err()
	}
	c.Error(err, "a daemon below the minimum API level must refuse the stream too")
	c.Eq(connect.CodeFailedPrecondition, connect.CodeOf(err), "stream: terminal failed_precondition")
	c.Eq(protocol.ErrProtocolMismatch, rpcreason.Reason(err), "stream: the protocol_mismatch reason must survive")

	msg := connectVerbErr(err, oldDaemon.URL).Error()
	c.StrContains(msg, "upgrade the daemon", "the CLI must show the upgrade message")
	c.NotStrContains(msg, "is rafikid running", "an old daemon must not read as unreachable")
}
