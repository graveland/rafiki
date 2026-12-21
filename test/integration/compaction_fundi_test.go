// SPDX-License-Identifier: Apache-2.0

package integration_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/google/uuid"
	"github.com/multigres/testkit/assert"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/inject"
	"go.graveland.dev/rafiki/pkg/protocol"
)

func TestCompactionFundi(t *testing.T) {
	for _, crash := range []bool{false, true} {
		name := "live"
		if crash {
			name = "crash_after_terminal_tool_result"
		}
		t.Run(name, func(t *testing.T) { testCompactionFundi(t, crash, false, false) })
	}
	t.Run("executor_file", func(t *testing.T) { testCompactionFundi(t, false, true, false) })
	t.Run("executor_file_read_denied", func(t *testing.T) { testCompactionFundi(t, false, true, true) })
}

func testCompactionFundi(t *testing.T, crash, fromFile, denyRead bool) {
	a := assert.NewAborting(t)
	daemonID := nextDaemonID()
	env := noRealProviderEnv()
	if fromFile {
		env = append(env, "RAFIKI_EXECUTORS_ENABLED=1")
	}
	d := bootDaemonDB(t, daemonID, env...)
	dsn := os.Getenv("RAFIKI_TEST_DSN")
	pool := openPool(t, dsn)
	defer pool.Close()
	ctx := t.Context()
	const handover = "handover from the abandoned context"
	const after = "operator follow-up held until handover"
	compact := `{"id":"msg_compact","type":"message","role":"assistant","model":"claude-x","stop_reason":"tool_use","content":[{"type":"tool_use","id":"toolu_compact","name":"compact","input":{"handover":"` + handover + `"}}],"usage":{"input_tokens":4,"output_tokens":2}}`
	cwd := t.TempDir()
	source := "text"
	var wantRef string
	if fromFile {
		startLocalExecutor(t, d, dsn, t.TempDir()) // executor root deliberately differs from child cwd
		source = "file"
		wantRef = filepath.Join(cwd, "handover.md")
		a.NoError(os.WriteFile(wantRef, []byte(handover), 0600))
		compact = strings.Replace(compact, `"handover":"`+handover+`"`, `"file":"handover.md"`, 1)
	}
	const reply = `{"id":"msg_reply","type":"message","role":"assistant","model":"claude-x","stop_reason":"end_turn","content":[{"type":"text","text":"after compact"}],"usage":{"input_tokens":4,"output_tokens":2}}`
	path := filepath.Join(t.TempDir(), "fake-turns.ndjson")
	a.NoError(os.WriteFile(path, []byte(compact+"\n"+reply+"\n"), 0600))
	ctl := d.control(t)
	spawn := &rafikiv1.SpawnRequest{Kind: protocol.KindFundi, Model: "anthropic/claude-x", Cwd: cwd, NoSession: true, ExtraArgs: []string{"--fake-turns", path}}
	if denyRead {
		// Keep compact callable while withholding read through the real spawn allowlist.
		spawn.Preset = "compact-only-" + uuid.NewString()
		spawn.ExecutorRef = "compaction-local"
		_, err := ctl.PutPreset(ctx, connect.NewRequest(&rafikiv1.PutPresetRequest{Preset: &rafikiv1.PresetRow{
			Name: spawn.Preset, Tools: &rafikiv1.StringList{Items: []string{"compact"}},
		}}))
		a.NoError(err, "put compact-only preset")
		t.Cleanup(func() {
			cleanupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_, err := ctl.DeletePreset(cleanupCtx, connect.NewRequest(&rafikiv1.DeletePresetRequest{Name: spawn.Preset}))
			assert.NewCollecting(t).NoError(err, "delete compact-only preset")
		})
	}
	res, err := ctl.Spawn(ctx, connect.NewRequest(spawn))
	a.NoError(err, "spawn")
	id := res.Msg.GetChildId()
	if denyRead {
		sendPrompt(t, ctl, id, "try compacting from the file")
		var result *rafikiv1.ToolResultBlock
		waitCompaction(t, d, "durable compact tool result", func() bool {
			for _, ev := range getHistoryEvents(t, ctl, id) {
				for _, block := range ev.GetUserMessage().GetContent() {
					if r := block.GetToolResult(); r.GetToolUseId() == "toolu_compact" {
						result = r
						return true
					}
				}
			}
			return false
		})
		var text strings.Builder
		for _, block := range result.GetContent() {
			text.WriteString(block.GetText().GetText())
		}
		var ops int
		a.NoError(pool.QueryRow(ctx, `SELECT count(*) FROM conversations.child_compaction WHERE child_id=$1`, id).Scan(&ops))
		checks := assert.NewCollecting(t)
		checks.True(result.GetIsError(), "compact must fail without read, got %q", text.String())
		checks.StrContains(text.String(), "compact: file read capability required")
		checks.Eq(0, ops, "no compaction operation may be admitted")
		return
	}
	suffix := strings.ReplaceAll(uuid.NewString(), "-", "")
	fn := "conversations.test_compact_" + suffix
	tr := "test_compact_" + suffix
	// The fixture rejects just this child's admitted -> done CAS, AFTER the
	// engine has persisted its tool result. No production hook or sleep decides
	// when we hit the crash window. An advisory lock lets the test lift the cut.
	conn, err := pool.Acquire(ctx)
	a.NoError(err)
	defer conn.Release()
	key := time.Now().UnixNano()
	_, err = conn.Exec(ctx, `SELECT pg_advisory_lock($1)`, key)
	a.NoError(err)
	_, err = pool.Exec(ctx, fmt.Sprintf(`CREATE FUNCTION %s() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN IF NEW.child_id=%s AND NEW.phase='done' AND NOT pg_try_advisory_xact_lock(%d)
 THEN RAISE EXCEPTION 'compaction integration transaction barrier'; END IF; RETURN NEW; END $$;
 CREATE TRIGGER %s BEFORE UPDATE ON conversations.child_compaction FOR EACH ROW EXECUTE FUNCTION %s()`, fn, "'"+id+"'", key, tr, fn))
	a.NoError(err)
	defer func() {
		_, _ = pool.Exec(ctx, `DROP TRIGGER IF EXISTS `+tr+` ON conversations.child_compaction; DROP FUNCTION IF EXISTS `+fn+`()`)
	}()
	defer func() {
		_, _ = conn.Exec(ctx, `SELECT pg_advisory_unlock($1)`, key)
		_, _ = pool.Exec(ctx, `DELETE FROM conversations.child_compaction WHERE child_id=$1`, id)
	}()
	sendPrompt(t, ctl, id, "old working set")
	var op, head, cid string
	waitCompaction(t, d, "durable terminal tool result", func() bool {
		return pool.QueryRow(ctx, `SELECT op.id,op.head_node_id,c.id::text FROM conversations.child_compaction op JOIN conversations.conversation c ON c.external_ref=op.child_id WHERE op.child_id=$1 AND op.phase='admitted' AND EXISTS (SELECT 1 FROM conversations.conversation_message m WHERE m.conversation_id=c.id AND m.content::text LIKE '%' || 'Compaction ' || op.id || ' accepted%' )`, id).Scan(&op, &head, &cid) == nil
	})
	waitForStatus(t, d, id, string(protocol.StatusCompacting), 5*time.Second)
	sendPrompt(t, ctl, id, after)
	if crash {
		// A new fake sender starts at record zero. Its first reply must belong to
		// the queued prompt, never a resumed call from the old tool-result tail.
		a.NoError(d.proc.Process.Kill())
		_ = d.proc.Wait()
		a.NoError(os.WriteFile(path, []byte(reply+"\n"), 0600))
		d = restartResumeDaemon(t, d, daemonID, "")
	}
	_, err = conn.Exec(ctx, `SELECT pg_advisory_unlock($1)`, key)
	a.NoError(err)
	waitCompaction(t, d, "compaction followed by operator turn", func() bool {
		var yes bool
		err := pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM conversations.conversation_message WHERE conversation_id=$1::uuid AND content::text LIKE '%after compact%')`, cid).Scan(&yes)
		return err == nil && yes
	})
	var phase, boundary, gotSource, gotRef, gotHandover string
	a.NoError(pool.QueryRow(ctx, `SELECT phase,boundary_node_id,handover_source,COALESCE(handover_ref,''),handover FROM conversations.child_compaction WHERE id=$1`, op).Scan(&phase, &boundary, &gotSource, &gotRef, &gotHandover))
	a.Eq("done", phase)
	a.Eq(source, gotSource)
	a.Eq(wantRef, gotRef)
	stamp, rest, ok := inject.SplitClock(gotHandover)
	a.True(ok, "handover must start with a well-formed clock line, got %q", gotHandover)
	a.True(strings.HasSuffix(stamp, "]"), "clock line must close: %q", stamp)
	a.Eq(handover, rest, "the handover text follows the clock line")
	var roots, calls int
	a.NoError(pool.QueryRow(ctx, `SELECT count(*) FROM conversations.conversation_message WHERE conversation_id=$1::uuid AND kind='clear' AND parent_id IS NULL`, cid).Scan(&roots))
	a.Eq(1, roots)
	a.NoError(pool.QueryRow(ctx, `SELECT count(*) FROM conversations.conversation_turn WHERE conversation_id=$1::uuid`, cid).Scan(&calls))
	a.Eq(2, calls, "any old-context auto-resume adds a call")
	var hand, prompt string
	a.NoError(pool.QueryRow(ctx, `SELECT h.content::text,p.content::text FROM conversations.conversation_message h JOIN conversations.conversation_message p ON p.parent_id=h.id WHERE h.parent_id=$1::uuid`, boundary).Scan(&hand, &prompt))
	a.StrContains(hand, handover)
	a.StrContains(hand, "compaction "+op+" from "+source)
	a.StrContains(prompt, after)
	var tag string
	a.NoError(pool.QueryRow(ctx, `SELECT node_id::text FROM conversations.agent_tag WHERE name=$1`, "compact-"+op).Scan(&tag))
	a.Eq(head, tag)
}

// A compacted fundi child with nothing queued still runs a turn on its new
// context: the commit makes no model call, so the daemon's wake row is the only
// thing that starts one.
func TestCompactionFundiWakesIdleChild(t *testing.T) {
	a := assert.NewAborting(t)
	d := bootDaemonDB(t, nextDaemonID(), noRealProviderEnv()...)
	pool := openPool(t, os.Getenv("RAFIKI_TEST_DSN"))
	defer pool.Close()
	ctx := t.Context()
	const handover = "handover with nothing queued behind it"
	compact := `{"id":"msg_compact","type":"message","role":"assistant","model":"claude-x","stop_reason":"tool_use","content":[{"type":"tool_use","id":"toolu_compact","name":"compact","input":{"handover":"` + handover + `"}}],"usage":{"input_tokens":4,"output_tokens":2}}`
	const reply = `{"id":"msg_reply","type":"message","role":"assistant","model":"claude-x","stop_reason":"end_turn","content":[{"type":"text","text":"resumed from handover"}],"usage":{"input_tokens":4,"output_tokens":2}}`
	path := filepath.Join(t.TempDir(), "fake-turns.ndjson")
	a.NoError(os.WriteFile(path, []byte(compact+"\n"+reply+"\n"), 0600))
	ctl := d.control(t)
	res, err := ctl.Spawn(ctx, connect.NewRequest(&rafikiv1.SpawnRequest{Kind: protocol.KindFundi, Model: "anthropic/claude-x", Cwd: t.TempDir(), NoSession: true, ExtraArgs: []string{"--fake-turns", path}}))
	a.NoError(err, "spawn")
	id := res.Msg.GetChildId()
	sendPrompt(t, ctl, id, "old working set")
	var cid string
	waitCompaction(t, d, "turn on the compacted context with no follow-up", func() bool {
		return pool.QueryRow(ctx, `SELECT c.id::text FROM conversations.conversation c WHERE c.external_ref=$1 AND EXISTS (SELECT 1 FROM conversations.conversation_message m WHERE m.conversation_id=c.id AND m.content::text LIKE '%resumed from handover%')`, id).Scan(&cid) == nil
	})
	var calls int
	a.NoError(pool.QueryRow(ctx, `SELECT count(*) FROM conversations.conversation_turn WHERE conversation_id=$1::uuid`, cid).Scan(&calls))
	a.Eq(2, calls, "the wake adds exactly one call after the compact turn")
	var prompt string
	a.NoError(pool.QueryRow(ctx, `SELECT p.content::text FROM conversations.conversation_message h JOIN conversations.conversation_message p ON p.parent_id=h.id WHERE h.conversation_id=$1::uuid AND h.content::text LIKE '%'||$2||'%' AND h.content::text LIKE '%from text%'`, cid, handover).Scan(&prompt))
	a.StrContains(prompt, "Compaction is complete")
	a.StrContains(prompt, string(inject.KindCompacted))
	var rows int
	a.NoError(pool.QueryRow(ctx, `SELECT count(*) FROM conversations.agent_inbox WHERE child_id=$1 AND source=$2`, id, string(inject.KindCompacted)).Scan(&rows))
	a.Eq(1, rows, "one wake row per operation")
}

func waitCompaction(t *testing.T, d *daemon, what string, ready func() bool) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		if ready() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("waiting for %s\n%s", what, d.stderr.tail(8000))
}
