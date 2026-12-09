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
