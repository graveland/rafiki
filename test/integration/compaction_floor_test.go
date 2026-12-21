// SPDX-License-Identifier: Apache-2.0

package integration_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"connectrpc.com/connect"
	"github.com/multigres/testkit/assert"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/protocol"
)

// The daemon fixture's synthetic catalog contains anthropic/claude-sonnet-4.6,
// so the fundi child's window is known offline and the compaction guard can run.
func TestCompactionFundiRefusesAnUnproductiveSecondCompaction(t *testing.T) {
	a := assert.NewAborting(t)
	daemonID := nextDaemonID()
	d := bootDaemonDB(t, daemonID, noRealProviderEnv()...)
	dsn := os.Getenv("RAFIKI_TEST_DSN")
	pool := openPool(t, dsn)
	defer pool.Close()
	ctx := t.Context()

	const handover = "handover from the first context"
	const secondHandover = "handover from the wake turn"
	compact := `{"id":"msg_compact","type":"message","role":"assistant","model":"claude-x","stop_reason":"tool_use","content":[{"type":"tool_use","id":"toolu_compact","name":"compact","input":{"handover":"` + handover + `"}}],"usage":{"input_tokens":4,"output_tokens":2}}`
	compactAgain := `{"id":"msg_compact_again","type":"message","role":"assistant","model":"claude-x","stop_reason":"tool_use","content":[{"type":"tool_use","id":"toolu_compact_again","name":"compact","input":{"handover":"` + secondHandover + `"}}],"usage":{"input_tokens":4,"output_tokens":2}}`
	settled := `{"id":"msg_settled","type":"message","role":"assistant","model":"claude-x","stop_reason":"end_turn","content":[{"type":"text","text":"settled"}],"usage":{"input_tokens":4,"output_tokens":2}}`
	path := filepath.Join(t.TempDir(), "fake-turns.ndjson")
	a.NoError(os.WriteFile(path, []byte(compact+"\n"+compactAgain+"\n"+settled+"\n"), 0600))

	ctl := d.control(t)
	spawn := &rafikiv1.SpawnRequest{
		Kind:      protocol.KindFundi,
		Model:     "anthropic/claude-sonnet-4.6",
		Cwd:       t.TempDir(),
		NoSession: true,
		ExtraArgs: []string{"--fake-turns", path},
	}
	res, err := ctl.Spawn(ctx, connect.NewRequest(spawn))
	a.NoError(err, "spawn")
	id := res.Msg.GetChildId()
	sendPrompt(t, ctl, id, "old working set")

	waitCompaction(t, d, "second compact refused and turn settled", func() bool {
		var cid string
		return pool.QueryRow(ctx, `SELECT c.id::text FROM conversations.conversation c
			WHERE c.external_ref=$1 AND EXISTS (
			  SELECT 1 FROM conversations.conversation_message m
			   WHERE m.conversation_id=c.id AND m.content::text LIKE '%settled%')`, id).Scan(&cid) == nil
	})

	var total, done int
	a.NoError(pool.QueryRow(ctx, `SELECT count(*), count(*) FILTER (WHERE phase='done') FROM conversations.child_compaction WHERE child_id=$1`, id).Scan(&total, &done))
	a.Eq(1, done, "one done compaction for the child")
	a.Eq(1, total, "the second compact must not be admitted")

	var result *rafikiv1.ToolResultBlock
	for _, ev := range getHistoryEvents(t, ctl, id) {
		for _, block := range ev.GetUserMessage().GetContent() {
			if r := block.GetToolResult(); r.GetToolUseId() == "toolu_compact_again" {
				result = r
			}
		}
	}
	a.NotNil(result, "second compact tool result")
	if result == nil {
		return
	}
	var text strings.Builder
	for _, block := range result.GetContent() {
		text.WriteString(block.GetText().GetText())
	}
	a.True(result.GetIsError(), "second compact must be refused, got %q", text.String())
	a.StrContains(text.String(), "compact: ")
	a.True(strings.Contains(text.String(), "no model call since") || strings.Contains(text.String(), "above the"), "unexpected refusal text: %q", text.String())
}
