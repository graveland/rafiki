// SPDX-License-Identifier: Apache-2.0

package server

import (
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"

	"connectrpc.com/connect"

	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/rpcreason"
)

// connectPathPrefix is the URL prefix of every Connect service the daemon
// serves: Control, Login, and any future /rafiki.v1.* service. Only these
// paths carry the epoch and API level; the MCP face, /healthz and the
// executor/daraja upgrade routes are not Connect and are left untouched.
const connectPathPrefix = "/rafiki.v1."

// RequireEpoch is the HTTP-level protocol gate. It is applied at the
// OUTERMOST layer of every Connect mount, before authentication, because the
// Login service is mounted without authentication and must still be gated: a
// credential-less caller is exactly who Login exists to serve, but it must
// still speak a wire this daemon serves.
//
// For a /rafiki.v1.* request it sets Rafiki-Protocol: <Epoch> and
// Rafiki-Api-Level: <APILevel> on the response unconditionally (refusals
// included, so a client can always read the daemon's versions) and passes the
// request through only when:
//
//   - its Rafiki-Protocol header is exactly the daemon's epoch (a missing
//     header is an epoch-1 peer), and
//   - its Rafiki-Api-Level header is at least MinClientLevel. A peer that
//     sends no level header is BaseAPILevel. A level above the daemon's own
//     APILevel is served; only a lower one is refused.
//
// Either refusal is a Connect error with code failed_precondition (HTTP 400)
// and ErrorInfo reason protocol_mismatch, so a stale peer fails with a legible
// message instead of exchanging fields with incompatible semantics.
func RequireEpoch(next http.Handler) http.Handler {
	wantEpoch := strconv.Itoa(protocol.Epoch)
	wantLevel := strconv.Itoa(protocol.APILevel)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.URL.Path, connectPathPrefix) {
			next.ServeHTTP(w, r)
			return
		}
		w.Header().Set(protocol.EpochHeader, wantEpoch)
		w.Header().Set(protocol.APILevelHeader, wantLevel)
		if r.Header.Get(protocol.EpochHeader) != wantEpoch {
			writeProtocolRefusal(w, r, epochRefusalMessage(r))
			return
		}
		values := r.Header.Values(protocol.APILevelHeader)
		if level := protocol.ParseAPILevel(values); level < protocol.MinClientLevel {
			writeProtocolRefusal(w, r, apiLevelRefusalMessage(values, level))
			return
		}
		next.ServeHTTP(w, r)
	})
}

// epochRefusalMessage names the daemon's epoch and what the peer sent.
func epochRefusalMessage(r *http.Request) string {
	peer := r.Header.Get(protocol.EpochHeader)
	if peer == "" {
		peer = "none"
	}
	return fmt.Sprintf(
		"this daemon speaks rafiki protocol %d; upgrade your rafiki client (peer sent %s)",
		protocol.Epoch, peer)
}

// apiLevelRefusalMessage names the client's level, the minimum and the side to
// upgrade.
func apiLevelRefusalMessage(values []string, level int) string {
	return fmt.Sprintf(
		"this daemon requires rafiki API level %d or higher; your client speaks %s; upgrade your rafiki client",
		protocol.MinClientLevel, describePeerAPILevel(values, level))
}

// describePeerAPILevel renders the client's level for a refusal: the parsed
// number, or the raw header when it was absent or malformed.
func describePeerAPILevel(values []string, level int) string {
	if len(values) == 0 {
		return fmt.Sprintf("none (level %d)", level)
	}
	if level == 0 {
		return fmt.Sprintf("%q (level %d, malformed)", strings.Join(values, ", "), level)
	}
	return strconv.Itoa(level)
}

// writeProtocolRefusal answers a request whose epoch or API level the daemon
// refuses. It emits the form the caller's protocol expects. A Connect streaming
// request (Content-Type application/connect+) gets the enveloped HTTP-200
// end-of-stream error connect-go parses into failed_precondition plus the
// message; forcing the unary JSON form there would reach a connect-go streaming
// client as a bare "internal: HTTP status 400 Bad Request", because its
// validateResponse turns any non-200 into an error WITHOUT reading the body. A
// unary (or unknown-protocol) request keeps the connect unary JSON form with code
// failed_precondition at HTTP 400, which every other client reads the code,
// message and reason off. Either way the code, the message and the ErrorInfo
// reason are identical.
func writeProtocolRefusal(w http.ResponseWriter, r *http.Request, msg string) {
	err := rpcreason.Attach(
		connect.NewError(connect.CodeFailedPrecondition, errors.New(msg)),
		protocol.ErrProtocolMismatch)
	req := r.Clone(r.Context())
	if !isConnectStreamRequest(req) {
		req.Header.Set("Content-Type", "application/json")
	}
	_ = connect.NewErrorWriter().Write(w, req, err)
}

// isConnectStreamRequest reports whether r is a Connect streaming request, by
// the documented discriminator: a Content-Type whose media type begins with
// "application/connect+" (parameters and case irrelevant). The ErrorWriter
// classifies on the same prefix.
func isConnectStreamRequest(r *http.Request) bool {
	ctype := r.Header.Get("Content-Type")
	if i := strings.IndexByte(ctype, ';'); i >= 0 {
		ctype = ctype[:i]
	}
	return strings.HasPrefix(strings.ToLower(strings.TrimSpace(ctype)), "application/connect+")
}
