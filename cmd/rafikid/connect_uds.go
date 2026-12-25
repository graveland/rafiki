// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"time"

	"connectrpc.com/connect"

	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/server"
)

// serveConnectUDS serves the Connect control plane to local clients over a
// unix socket, using the SAME handler the TCP/TLS listener mounts.
//
// The same handler, deliberately: this repo has twice shipped a correct guard
// that a second code path routed around. The socket changes who can reach the
// daemon, never what the daemon will accept.
//
// No token required: the interceptor is constructed with an empty token,
// which disables the ADMISSION check. Trust here is the 0600 socket inside
// the 0700 directory — auth is who may connect, never gated by a credential
// over UDS.
//
// auth, when non-nil, still OPTIONALLY resolves identity: a request with NO
// credential proceeds anonymously, one whose credential RESOLVES runs as that
// user, and one presenting a credential that does not resolve is refused —
// Unauthenticated for an unknown token, Unavailable for a store that could not
// be checked (never the store's error text). A mount that silently downgraded
// a bad credential to anonymous would answer the same operator as a caller
// who believed a credential meant something. This is what lets a per-user
// read like GetRateLimitStatus resolve "who is asking" over the local socket
// the cockpit and CLI dial by default, without weakening the socket's own
// trust-by-filesystem-permissions model for every other verb that never looks
// at identity at all.
//
// gate holds Control calls until the daemon is ready, exactly as on the proxy
// face; nil is open. The socket itself accepts at once.
//
// h2c rather than TLS: there is no TLS on a unix socket, and Connect's
// server-streaming (StreamEvents) wants HTTP/2. HTTP/1.1 rides the same
// listener for plain clients (see the Protocols setup below). The Go client
// half is in cmd/rafiki/connectclient.go and must match.
func serveConnectUDS(ctx context.Context, srv *connectapi.Server, auth *server.UserTokenAuth, reg *streamRegistry, tel connect.Interceptor, path string, gate *startupGate) (net.Listener, error) {
	// Refuse rather than clobber. Two daemons serving one path means the
	// second bind silently wins and the first's clients connect into a void.
	if c, err := net.DialTimeout("unix", path, 500*time.Millisecond); err == nil {
		c.Close()
		return nil, fmt.Errorf("%s is already served by a live daemon", path)
	}
	if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
		return nil, fmt.Errorf("cannot remove stale socket %s: %w", path, err)
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, fmt.Errorf("create socket directory: %w", err)
	}

	// 0600, and published only once it accepts: see listenUnixReady.
	ln, err := listenUnixReady(path)
	if err != nil {
		return nil, err
	}

	mux := http.NewServeMux()
	// Empty token: the socket IS the credential for ADMISSION. connectControlRoute
	// puts the tracing interceptor (tel) outermost when it is present, the
	// optional identity interceptor behind the admission check, and the policy
	// gate and stream-revocation interceptor innermost — the same table the
	// proxy face serves, so a child credential presented to the local socket is
	// refused on operator verbs exactly as it is remotely, and the refusal is
	// traced the same way on both mounts.
	routePath, handler := connectControlRoute(srv, reg, tel, connectapi.NewAuthInterceptor(""), optionalIdentityInterceptor(auth), gate)
	// RequireEpoch is the OUTERMOST layer of this mount too, before identity
	// resolution and before the policy gate: the socket changes who can reach
	// the daemon, never what wire it accepts. The proxy face applies the same
	// wrapper inside Handler.Mount.
	mux.Handle(routePath, server.RequireEpoch(handler))

	// Login mounts with NO interceptors — deliberately NOT through
	// connectControlRoute: the policy gate fail-closes every non-Control
	// procedure to userOnly, which would refuse exactly the credential-less
	// callers Login exists for (an unknown bearer on Login must reach
	// BeginLogin, not die as Unauthenticated — pinned by the UDS test). The
	// socket's filesystem trust is admission enough; Login itself reads no
	// identity.
	loginPath, loginHandler := srv.LoginRoutes()
	// Login is mounted without authentication on purpose (above), but a stale
	// Login peer is still a stale wire: gate it on the epoch like Control.
	mux.Handle(loginPath, server.RequireEpoch(loginHandler))

	// h2c AND HTTP/1.1, per pkg/childsock's rule for the same situation: a
	// non-nil Protocols lists ONLY the supported protocols, so HTTP/1 must be
	// set explicitly alongside h2c — a plain-httpx/curl client (the Python
	// SDK's standalone face) speaks HTTP/1.1, the Go Connect client speaks
	// prior-knowledge h2c, and both must work on one listener. Connect's
	// server-streaming (StreamEvents) is what wants HTTP/2; unary and
	// server-streaming both ride HTTP/1.1 fine. The Go client half is in
	// cmd/rafiki/connectclient.go and must match.
	proto := &http.Protocols{}
	proto.SetUnencryptedHTTP2(true)
	proto.SetHTTP1(true)
	httpSrv := &http.Server{
		Handler:           mux,
		Protocols:         proto,
		ReadHeaderTimeout: 10 * time.Second,
	}

	go func() {
		<-ctx.Done()
		_ = httpSrv.Close()
	}()
	go func() {
		if err := httpSrv.Serve(ln); err != nil && ctx.Err() == nil {
			slog.Error("connect unix listener stopped", "path", path, "error", err)
		}
	}()
	return ln, nil
}

// optionalIdentityInterceptor resolves caller identity for a request that
// carries a credential:
//
//   - no credential → proceed anonymous, untouched. The socket decided
//     admission; a credential was never the price of entry.
//   - credential resolves → the request runs as that user, which is what lets
//     a per-user read like GetRateLimitStatus resolve "who is asking"
//     over the local socket the cockpit and CLI dial by default.
//   - credential present but unknown → Unauthenticated ("invalid auth token"),
//     never a silent downgrade to anonymous: the caller presented a
//     credential expecting it to mean something, and running the request
//     under another user's (or the daemon bucket's) identity would
//     misattribute its work.
//   - identity store unavailable → Unavailable with the fixed message, never
//     the store's error text — an outage is not a bad credential, and a pgx
//     error carries the DSN.
//
// auth == nil (no identity store wired) passes everything through untouched:
// there is nothing to resolve and nothing to refuse.
func optionalIdentityInterceptor(auth *server.UserTokenAuth) connect.Interceptor {
	return optionalIdentity{auth: auth}
}

type optionalIdentity struct{ auth *server.UserTokenAuth }

// ctxFor resolves the credential carried in h and returns the context the
// handler should run with, or a Connect error to refuse the request with.
func (o optionalIdentity) ctxFor(ctx context.Context, h http.Header) (context.Context, error) {
	if o.auth == nil {
		return ctx, nil
	}
	id, err := o.auth.IdentifyStrict(ctx, h)
	if err != nil {
		if errors.Is(err, server.ErrAuthUnavailable) {
			return nil, connect.NewError(connect.CodeUnavailable,
				errors.New("identity store unavailable"))
		}
		return nil, connect.NewError(connect.CodeUnauthenticated,
			errors.New("invalid auth token"))
	}
	if id == nil {
		return ctx, nil
	}
	return server.WithIdentity(ctx, id), nil
}

func (o optionalIdentity) WrapUnary(next connect.UnaryFunc) connect.UnaryFunc {
	return connect.UnaryFunc(func(ctx context.Context, req connect.AnyRequest) (connect.AnyResponse, error) {
		ctx, err := o.ctxFor(ctx, req.Header())
		if err != nil {
			return nil, err
		}
		return next(ctx, req)
	})
}

func (o optionalIdentity) WrapStreamingClient(next connect.StreamingClientFunc) connect.StreamingClientFunc {
	return next
}

func (o optionalIdentity) WrapStreamingHandler(next connect.StreamingHandlerFunc) connect.StreamingHandlerFunc {
	return connect.StreamingHandlerFunc(func(ctx context.Context, conn connect.StreamingHandlerConn) error {
		ctx, err := o.ctxFor(ctx, conn.RequestHeader())
		if err != nil {
			return err
		}
		return next(ctx, conn)
	})
}
