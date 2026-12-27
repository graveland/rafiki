// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"

	"connectrpc.com/connect"

	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/rpcreason"
)

// checkDaemonAPILevel refuses a response whose daemon API level is below this
// client's minimum, with the terminal failed_precondition and
// protocol_mismatch reason the other Go client uses. An absent level header is
// BaseAPILevel, never malformed. A response that did not come from the daemon
// (a proxy's 502 with no Connect error body) is left as that status's error,
// so an outage stays retryable. The daemon's own protocol_mismatch refusal is
// never masked.
func checkDaemonAPILevel(resp *http.Response) error {
	values := resp.Header.Values(protocol.APILevelHeader)
	level := protocol.ParseAPILevel(values)
	if level >= protocol.MinDaemonLevel {
		return nil
	}
	if resp.StatusCode >= 400 {
		isConnect, refused := peekErrorBody(resp)
		if refused {
			return nil
		}
		if len(values) == 0 && !isConnect {
			return nil
		}
	}
	return rpcreason.Attach(
		connect.NewError(connect.CodeFailedPrecondition,
			fmt.Errorf("daemon speaks rafiki API level %s; this client requires at least %d; upgrade the daemon",
				describeDaemonAPILevel(values, level), protocol.MinDaemonLevel)),
		protocol.ErrProtocolMismatch)
}

// describeDaemonAPILevel renders the daemon's level for a refusal: the parsed
// number, or the raw header when it was absent or malformed.
func describeDaemonAPILevel(values []string, level int) string {
	if len(values) == 0 {
		return fmt.Sprintf("none (level %d)", level)
	}
	if level == 0 {
		return fmt.Sprintf("%q (level %d, malformed)", strings.Join(values, ", "), level)
	}
	return strconv.Itoa(level)
}

// peekErrorBody reads and restores resp.Body, reporting whether the body is a
// Connect error (it names a code) and whether it carries the daemon's own
// protocol_mismatch reason. Only an error status is ever read.
func peekErrorBody(resp *http.Response) (isConnect, refused bool) {
	if resp.StatusCode < 400 || resp.Body == nil {
		return false, false
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, 64*1024))
	if err != nil {
		return false, false
	}
	resp.Body = replayReadCloser{Reader: io.MultiReader(bytes.NewReader(data), resp.Body), Closer: resp.Body}
	var body struct {
		Code    string `json:"code"`
		Details []struct {
			Debug struct {
				Reason string `json:"reason"`
			} `json:"debug"`
		} `json:"details"`
	}
	if json.Unmarshal(data, &body) != nil {
		return false, false
	}
	for _, d := range body.Details {
		if d.Debug.Reason == protocol.ErrProtocolMismatch {
			refused = true
		}
	}
	return body.Code != "", refused
}

// replayReadCloser pairs a restored reader with the original body's Closer so
// a peeked-at error body still closes the underlying connection.
type replayReadCloser struct {
	io.Reader
	io.Closer
}
