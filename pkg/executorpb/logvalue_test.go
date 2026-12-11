// SPDX-License-Identifier: Apache-2.0

package executorpb_test

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"

	"go.graveland.dev/rafiki/pkg/executorpb"

	"github.com/multigres/testkit/assert"
)

// TestExecuteRequestLogValueRedactsEnvValues pins the contract the design's
// "Executor wire" section requires: a request carrying granted secret values
// renders its env NAMES and never a value, on both spellings a caller can use:
// an ordinary key/value pair and slog.Any. (The bare `slog.Debug("req", req)`
// spelling is the same code path, AnyValue plus Value.Resolve, and go vet's
// slog analyzer refuses it for the missing key, so it is not written here.)
func TestExecuteRequestLogValueRedactsEnvValues(t *testing.T) {
	c := assert.NewAborting(t)

	const secret = "value-should-not-log-1234"
	req := &executorpb.ExecuteRequest{
		CallId:      "call-1",
		Tool:        "bash",
		InputJson:   []byte(`{"command":"curl -H \"Authorization: Bearer ` + secret + `\""}`),
		WorkspaceId: "ws-1",
		Owner:       "owner-1",
		Env:         map[string]string{"X_SECRET": secret, "GH_TOKEN": "value-should-not-log-5678"},
	}

	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	logger.Debug("req", "request", req)
	logger.Debug("field", slog.Any("req", req))

	logged := buf.String()
	c.StrContains(logged, "X_SECRET", "the env NAME must be logged, or the line says nothing about the call: "+logged)
	c.StrContains(logged, "GH_TOKEN", "the env NAME must be logged: "+logged)
	c.StrContains(logged, "call-1", "the call's identity must survive redaction: "+logged)
	c.NotStrContains(logged, secret, "a secret env value reached the log: "+logged)
	c.NotStrContains(logged, "value-should-not-log-5678", "a secret env value reached the log: "+logged)
	// input_json can carry a secret the model typed into a command, so the
	// rendering omits it rather than trusting the model's text.
	c.NotStrContains(logged, "Authorization", "input_json must not be rendered: "+logged)
}

// TestExecuteRequestLogValueIsNilSafe: a nil request still renders, because a
// log call is exactly where a nil pointer would otherwise panic. Its group
// carries no attributes, so the text handler prints the message alone.
func TestExecuteRequestLogValueIsNilSafe(t *testing.T) {
	c := assert.NewAborting(t)
	var req *executorpb.ExecuteRequest

	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	c.NotPanics(func() { logger.Debug("req", slog.Any("req", req)) })

	logged := buf.String()
	c.StrContains(logged, "msg=req", "the log line must still be written")
	c.NotStrContains(logged, "env=", "a nil request must not invent attributes: "+logged)
}

// TestExecuteRequestLogValueOmitsEnvWhenEmpty: a call with no granted env logs
// no env attribute at all, so its absence is distinguishable from an empty one
// by eye and the line stays as short as the call.
func TestExecuteRequestLogValueOmitsEnvWhenEmpty(t *testing.T) {
	c := assert.NewAborting(t)
	req := &executorpb.ExecuteRequest{CallId: "call-2", Tool: "read"}

	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	logger.Debug("req", slog.Any("req", req))

	logged := strings.TrimSpace(buf.String())
	c.NotStrContains(logged, "env=", "no env attribute without a call env: "+logged)
}
