// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"net"
	"net/http"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"connectrpc.com/connect"

	"go.graveland.dev/rafiki/pkg/connectapi"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/gen/rafiki/v1/rafikiv1connect"
	"go.graveland.dev/rafiki/pkg/h2conn"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/rpcreason"
	"go.graveland.dev/rafiki/pkg/server"

	"github.com/multigres/testkit/assert"
)

// epochRoundTripper makes a test client speak the current wire: every request
// carries Rafiki-Protocol and Rafiki-Api-Level. It mirrors cmd/rafiki's client
// transport, which the daemon's gate requires.
type epochRoundTripper struct{ base http.RoundTripper }

func (t epochRoundTripper) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	r.Header.Set(protocol.EpochHeader, strconv.Itoa(protocol.Epoch))
	r.Header.Set(protocol.APILevelHeader, strconv.Itoa(protocol.APILevel))
	return t.base.RoundTrip(r)
}

// epochClient wraps c so every request it makes carries the epoch header.
func epochClient(c *http.Client) *http.Client {
	base := c.Transport
	if base == nil {
		base = http.DefaultTransport
	}
	return &http.Client{Transport: epochRoundTripper{base: base}}
}

// rawUDSHTTPClient dials the unix socket speaking h2c but WITHOUT the epoch —
// the shape of a stale client, used to prove the gate refuses it.
func rawUDSHTTPClient(sock string) *http.Client {
	return &http.Client{Transport: h2conn.Transport(func(ctx context.Context) (net.Conn, error) {
		var d net.Dialer
		return d.DialContext(ctx, "unix", sock)
	})}
}

// TestLoginIsEpochGated pins that the epoch gate covers the Login route on the
// UDS mount even though Login is mounted without authentication: a caller with
// no epoch is refused as a protocol mismatch, and one that carries it reaches
// BeginLogin (answering its own unconfigured error, never a gate refusal).
func TestLoginIsEpochGated(t *testing.T) {
	c := assert.NewAborting(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	srv := connectapi.NewServer(nil)
	auth := server.NewUserTokenAuth(nil, "unused-child-secret", time.Minute)
	sock := filepath.Join(shortTempDir(t), "s")
	ln, err := serveConnectUDS(ctx, srv, auth, newStreamRegistry(), nil, sock, nil)
	c.NoError(err, "serveConnectUDS")
	defer ln.Close()

	client := rafikiv1connect.NewLoginClient(rawUDSHTTPClient(sock), "http://connect.rafiki.invalid")

	// No epoch header: refused at the gate, before Login's own handling.
	req := connect.NewRequest(&rafikiv1.BeginLoginRequest{RedirectPort: 8080, ClientHost: "laptop"})
	req.Header().Set("Authorization", "Bearer definitely-not-a-token")
	_, err = client.BeginLogin(ctx, req)
	c.Eq(connect.CodeFailedPrecondition, connect.CodeOf(err), "code without the epoch")
	c.Eq(protocol.ErrProtocolMismatch, rpcreason.Reason(err), "reason without the epoch")
	c.StrContains(err.Error(), "this daemon speaks rafiki protocol "+strconv.Itoa(protocol.Epoch), "message without the epoch")

	// With the epoch, the credential-less caller reaches BeginLogin and gets
	// Login's own answer (OIDC unconfigured), proving the route is live behind
	// the gate.
	req2 := connect.NewRequest(&rafikiv1.BeginLoginRequest{RedirectPort: 8080, ClientHost: "laptop"})
	req2.Header().Set("Authorization", "Bearer definitely-not-a-token")
	req2.Header().Set(protocol.EpochHeader, strconv.Itoa(protocol.Epoch))
	_, err = client.BeginLogin(ctx, req2)
	c.Eq(connect.CodeFailedPrecondition, connect.CodeOf(err), "code with the epoch")
	c.Eq("", rpcreason.Reason(err), "the gate did not refuse; reason")
	c.StrContains(err.Error(), "OIDC login is not configured", "message with the epoch")
}

// captureRoundTripper records the response headers of the last request so a
// test can assert what the gate stamped on a refusal or a served response.
type captureRoundTripper struct {
	base http.RoundTripper
	last http.Header
}

func (t *captureRoundTripper) RoundTrip(r *http.Request) (*http.Response, error) {
	resp, err := t.base.RoundTrip(r)
	if resp != nil {
		t.last = resp.Header
	}
	return resp, err
}

// TestLoginIsAPILevelGated pins that the API-level gate covers the Login route
// on the real UDS mount: a caller whose client level is below the minimum is
// refused before Login's own handling, a caller at the minimum or with no
// level header (the v0.9.20 shape) reaches BeginLogin, and every response
// carries the daemon's API level.
func TestLoginIsAPILevelGated(t *testing.T) {
	c := assert.NewAborting(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	srv := connectapi.NewServer(nil)
	auth := server.NewUserTokenAuth(nil, "unused-child-secret", time.Minute)
	sock := filepath.Join(shortTempDir(t), "s")
	ln, err := serveConnectUDS(ctx, srv, auth, newStreamRegistry(), nil, sock, nil)
	c.NoError(err, "serveConnectUDS")
	defer ln.Close()

	capture := &captureRoundTripper{base: rawUDSHTTPClient(sock).Transport}
	client := rafikiv1connect.NewLoginClient(&http.Client{Transport: capture}, "http://connect.rafiki.invalid")

	// A level below the minimum is refused at the gate.
	req := connect.NewRequest(&rafikiv1.BeginLoginRequest{RedirectPort: 8080, ClientHost: "laptop"})
	req.Header().Set("Authorization", "Bearer definitely-not-a-token")
	req.Header().Set(protocol.EpochHeader, strconv.Itoa(protocol.Epoch))
	req.Header().Set(protocol.APILevelHeader, "7")
	_, err = client.BeginLogin(ctx, req)
	c.Eq(connect.CodeFailedPrecondition, connect.CodeOf(err), "code below the minimum")
	c.Eq(protocol.ErrProtocolMismatch, rpcreason.Reason(err), "reason below the minimum")
	c.StrContains(err.Error(), "requires rafiki API level "+strconv.Itoa(protocol.MinClientLevel), "message names the minimum")
	c.StrContains(err.Error(), "upgrade your rafiki client", "message says which side to upgrade")
	c.Eq(strconv.Itoa(protocol.APILevel), capture.last.Get(protocol.APILevelHeader),
		"the refusal must carry the daemon's API level")

	// At the minimum, the credential-less caller reaches BeginLogin.
	req2 := connect.NewRequest(&rafikiv1.BeginLoginRequest{RedirectPort: 8080, ClientHost: "laptop"})
	req2.Header().Set("Authorization", "Bearer definitely-not-a-token")
	req2.Header().Set(protocol.EpochHeader, strconv.Itoa(protocol.Epoch))
	req2.Header().Set(protocol.APILevelHeader, strconv.Itoa(protocol.MinClientLevel))
	_, err = client.BeginLogin(ctx, req2)
	c.Eq(connect.CodeFailedPrecondition, connect.CodeOf(err), "code at the minimum")
	c.Eq("", rpcreason.Reason(err), "the gate did not refuse at the minimum; reason")
	c.StrContains(err.Error(), "OIDC login is not configured", "message at the minimum")
	c.Eq(strconv.Itoa(protocol.APILevel), capture.last.Get(protocol.APILevelHeader),
		"a served response must carry the daemon's API level")

	// The v0.9.20 shape: epoch 8 and no API level header is the base level.
	req3 := connect.NewRequest(&rafikiv1.BeginLoginRequest{RedirectPort: 8080, ClientHost: "laptop"})
	req3.Header().Set("Authorization", "Bearer definitely-not-a-token")
	req3.Header().Set(protocol.EpochHeader, strconv.Itoa(protocol.Epoch))
	_, err = client.BeginLogin(ctx, req3)
	c.Eq(connect.CodeFailedPrecondition, connect.CodeOf(err), "code with no level header")
	c.Eq("", rpcreason.Reason(err), "an epoch-8 client with no level header must reach BeginLogin; reason")
	c.StrContains(err.Error(), "OIDC login is not configured", "message with no level header")
}
