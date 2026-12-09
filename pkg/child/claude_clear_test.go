// SPDX-License-Identifier: Apache-2.0

package child

import (
	"bytes"
	"os"
	"testing"

	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/protocol"
)

type clearRestartRunner struct{ Runner }

func (clearRestartRunner) TakeResetPending() bool { return true }

func TestClaudeClearCapturedState(t *testing.T) {
	const old = "e68a8ffe-9ddf-4e60-b752-02c9bfbad3ef"
	const next = "f81aa1e1-1806-4bcf-a379-212579eb4372"
	const input = "b5fe2371-a01d-49bf-bd77-7c98d0e0682f"
	capture, err := os.ReadFile("testdata/claude/clear_reset.jsonl")
	assert.NewAborting(t).NoError(err)
	frames := bytes.Split(bytes.TrimSpace(capture), []byte("\n"))
	for _, scenario := range []string{"complete", "unknown UUID", "exit before result", "abort/restart before result", "assistant before result"} {
		t.Run(scenario, func(t *testing.T) {
			ck := assert.NewAborting(t)
			claimed := false
			var meta SnifferMetadata
			c := &Child{provider: newClaudeProvider(), sm: NewStateMachine(), idle: make(chan struct{}), transitionCh: make(chan struct{}, 1), onMeta: func(m SnifferMetadata) { meta = m }}
			c.onClaudeReset = func(id, session string) bool {
				if scenario == "unknown UUID" || claimed || id != input || session != old {
					return false
				}
				claimed = true
				return true
			}
			apply := func(line []byte) bool {
				parsed := c.provider.Parse(line)
				if !c.observeClaudeClear(line, &parsed) {
					return false
				}
				c.applyParsedFrame(parsed)
				return true
			}
			statuses := func() []protocol.Status {
				var out []protocol.Status
				for _, tr := range c.DrainTransitions() {
					out = append(out, tr.To)
				}
				return out
			}
			for _, line := range frames[:13] {
				apply(line)
			}
			ck.EqDeep([]protocol.Status{protocol.StatusIdle, protocol.StatusStreaming, protocol.StatusIdle}, statuses())
			for _, line := range frames[13:17] {
				apply(line)
			}
			ck.Empty(statuses(), "reset/hooks/init are not settlement")
			ck.Eq(next, meta.SessionID)
			if scenario == "unknown UUID" {
				ck.Eq("", meta.ClearFrom, "an unrelated reset cannot authorize the new token")
			} else {
				ck.Eq(old, meta.ClearFrom)
			}
			switch scenario {
			case "exit before result":
				c.recordTransition(c.sm.OnProcessExit())
				ck.EqDeep([]protocol.Status{protocol.StatusExited}, statuses())
				return
			case "abort/restart before result":
				c.runner = clearRestartRunner{}
				c.resetProviderIfDue()
			case "assistant before result":
				apply(frames[19])
				ck.EqDeep([]protocol.Status{protocol.StatusStreaming}, statuses())
			case "complete":
				ck.False(apply(frames[12]), "stale old result cannot idle or overwrite the new session")
				other := bytes.Replace(frames[17], []byte(`"type":"result"`), []byte(`"type":"result","user_message_uuid":"unrelated"`), 1)
				apply(other)
				apply(frames[13]) // duplicate reset cannot replace the in-flight witness
				ck.Empty(statuses(), "an unrelated new-session result cannot complete the clear")
			}
			apply(frames[17])
			switch scenario {
			case "complete":
				ck.EqDeep([]protocol.Status{protocol.StatusMaintenance, protocol.StatusIdle}, statuses())
				ck.False(apply(frames[17]), "exact clear result replay is ignored")
			case "assistant before result":
				ck.EqDeep([]protocol.Status{protocol.StatusIdle}, statuses(), "ordinary settlement only")
			default:
				ck.Empty(statuses(), "no phantom maintenance after an unclaimed or interrupted clear")
			}
			for _, line := range frames[18:] {
				apply(line)
			}
			ck.EqDeep([]protocol.Status{protocol.StatusStreaming, protocol.StatusIdle}, statuses())
		})
	}
}

// Scrubbed Claude Code 2.1.316 stream-json: an isolated /clear with
// --replay-user-messages, no provider. The replay echo uses the new session
// between init and the result, which explicitly names the stdin UUID.
func TestClaudeClearCapturedEchoAfterInit(t *testing.T) {
	ck := assert.NewAborting(t)
	const old = "8a12cb29-c205-44f7-bac6-5efedcc56ec4"
	const next = "95b9c084-3d7c-4559-af56-1d962c0623e1"
	const input = "f4f23369-8afc-448e-a075-401da71ade07"
	capture, err := os.ReadFile("testdata/claude/clear_reset_echo.jsonl")
	ck.NoError(err)
	frames := bytes.Split(bytes.TrimSpace(capture), []byte("\n"))
	ck.Require().Len(frames, 4)
	var seen []string
	var metas []SnifferMetadata
	c := &Child{provider: newClaudeProvider(), sm: NewStateMachine(), idle: make(chan struct{}), transitionCh: make(chan struct{}, 1),
		onMeta: func(m SnifferMetadata) { metas = append(metas, m); seen = append(seen, "meta") },
		onClaudeReset: func(uuid, session string) bool {
			ck.Eq(input, uuid)
			ck.Eq(old, session)
			seen = append(seen, "reset")
			return true
		},
		onUserReplay: func(uuid string) { ck.Eq(input, uuid); seen = append(seen, "echo") },
	}
	c.applyParsedFrame(c.provider.Parse([]byte(`{"type":"system","subtype":"init","session_id":"` + old + `"}`)))
	c.DrainTransitions()
	for _, line := range frames[:3] {
		parsed := c.provider.Parse(line)
		ck.True(c.observeClaudeClear(line, &parsed))
		c.applyParsedFrame(parsed)
	}
	ck.EqDeep([]string{"meta", "reset", "meta", "echo"}, seen)
	ck.Eq(old, metas[1].ClearFrom)
	ck.Eq(next, metas[1].SessionID)
	ck.Empty(c.DrainTransitions(), "echo cannot settle the clear")
	parsed := c.provider.Parse(frames[3])
	ck.True(c.observeClaudeClear(frames[3], &parsed))
	c.applyParsedFrame(parsed)
	var got []protocol.Status
	for _, tr := range c.DrainTransitions() {
		got = append(got, tr.To)
	}
	ck.EqDeep([]protocol.Status{protocol.StatusMaintenance, protocol.StatusIdle}, got)
	ck.EqDeep([]string{"meta", "reset", "meta", "echo", "meta"}, seen)
	ck.Empty(metas[2].ClearFrom, "result cannot authorize a session change")
}
