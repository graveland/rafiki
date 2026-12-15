// SPDX-License-Identifier: Apache-2.0
//go:build claude_compaction_candidate

package integration_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/executors"
	"go.graveland.dev/rafiki/pkg/executorsdb"
	pb "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
)

func TestCompactionClaudeManagedFirstHandover(t *testing.T) {
	ck := assert.NewAborting(t)
	ctx, cancel := context.WithTimeout(t.Context(), 80*time.Second)
	defer cancel()
	dsn := requireExecutorDB(t)
	daemonID := nextDaemonID()
	up := newCaptureUpstream(t)
	firstGate := up.gate(1)
	secondGate := up.gate(2)
	thirdGate := up.gate(4)
	defer close(thirdGate)
	releaseFirst := sync.OnceFunc(func() { close(firstGate) })
	releaseSecond := sync.OnceFunc(func() { close(secondGate) })
	defer releaseFirst()
	defer releaseSecond()
	d := bootDaemonDB(t, daemonID, append(noRealProviderEnv(), "RAFIKI_EXECUTORS_ENABLED=1", "RAFIKI_CONTROL_LISTEN=", "RAFIKI_PROXY_KINDS=claude", "RAFIKI_PROVIDERS="+writeAnthropicBaseProviders(t, up.srv.URL))...)
	t.Cleanup(func() { d.stopDaemonNoRemove(); _ = os.RemoveAll(d.homeDir) })
	pool := openPool(t, dsn)
	t.Cleanup(pool.Close)
	owner, token := createRecallUser(t, pool, "compaction-"+uniqueSuffix(), false)
	execStore := executorsdb.NewPostgresStore(pool)
	root, home, events, bin := t.TempDir(), t.TempDir(), t.TempDir(), t.TempDir()
	ck.NoError(os.Symlink(buildFakeClaude(t), filepath.Join(bin, "claude")))
	executor, credential, err := execStore.Create(ctx, executors.NewToken{Labels: map[string]string{"machine": daemonID}, OwnerUserID: owner, WorkspaceMode: "pinned", Isolation: "none"})
	ck.NoError(err)
	t.Cleanup(func() { _ = execStore.Delete(context.Background(), executor.ID) })
	env := []string{"PATH=" + bin + string(os.PathListSeparator) + os.Getenv("PATH"), "FAKE_CLAUDE_DIR=" + events, "FAKE_CLAUDE_COMPACTION=1", "FAKE_CLAUDE_TURNS=1", "FAKE_CLAUDE_REQUEST_MODEL=claude-haiku-4-5", "RAFIKI_EXECUTOR_CREDENTIAL=" + credential}
	ec := newTestExecutorCommand(home, env, "--root", root, "--launch", "claude", "--connect-socket", filepath.Join(d.homeDir, "rafiki", "executor.sock"))
	logs := &stderrBuf{}
	ec.Stderr = logs
	ck.NoError(ec.Start())
	t.Cleanup(func() { _ = ec.Process.Kill(); _ = ec.Wait() })
	client := d.control(t)
	deadline := time.Now().Add(15 * time.Second)
	for {
		rows, err := client.ListExecutors(ctx, authorize(token, connect.NewRequest(&pb.ListExecutorsRequest{Kind: "claude"})))
		if err == nil && slices.ContainsFunc(rows.Msg.GetRows(), func(row *pb.ExecutorRow) bool { return row.GetId() == executor.ID && row.GetConnected() }) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("executor not connected: %s", logs.tail(4000))
		}
		time.Sleep(50 * time.Millisecond)
	}
	pin := "persistent instruction for Claude compaction"
	spawned, err := client.Spawn(ctx, authorize(token, connect.NewRequest(&pb.SpawnRequest{Kind: "claude", Cwd: root, Model: "anthropic/sonnet-latest", ExecutorSelector: "machine=" + daemonID, Pins: []*pb.PinSpec{{Text: pin, Why: "preserve the approved instructions"}}})))
	ck.NoError(err, "%s", d.stderr.tail(6000))
	id := spawned.Msg.GetChildId()
	t.Cleanup(func() {
		_, _ = client.Kill(context.Background(), authorize(token, connect.NewRequest(&pb.KillRequest{ChildId: id})))
	})
	send := func(text string) {
		t.Helper()
		_, err := client.Send(ctx, authorize(token, connect.NewRequest(&pb.SendRequest{ChildId: id, Mode: pb.SendMode_SEND_MODE_PROMPT, Blocks: []*pb.ContentBlock{{Block: &pb.ContentBlock_Text{Text: &pb.TextBlock{Text: text}}}}})))
		ck.NoError(err)
	}
	stream := d.openEvents(t, childEventsSubject(id), nil, eventWatermark(t, client, id))
	oldLaunch := waitFakeEvent(t, events, "launch on the pinned executor", func(e fakeEvent) bool { return e.Event == "launch" })
	send("old active conversation")
	up.expectRequest(t, 0)
	oldInit := waitFakeEvent(t, events, "announce first session", func(e fakeEvent) bool { return e.Event == "init" })
	waitFakeEvent(t, events, "settle the initial turn", func(e fakeEvent) bool { return e.Event == "turn_end" })
	for {
		var hasHead bool
		ck.NoError(pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM conversations.conversation WHERE external_ref=$1 AND head_id IS NOT NULL)`, id).Scan(&hasHead))
		if hasHead {
			break
		}
		if ctx.Err() != nil {
			t.Fatalf("initial capture never committed: %s", d.stderr.tail(6000))
		}
		time.Sleep(10 * time.Millisecond)
	}
	send("initiating turn is still in flight")
	up.expectRequest(t, 1)

	var retired string
	ck.NoError(pool.QueryRow(ctx, `SELECT labels->>'rafiki/daraja-notice-launch' FROM conversations.child WHERE child_id=$1`, id).Scan(&retired))
	raw, err := os.ReadFile(filepath.Join(events, fmt.Sprintf("mcp-%d", oldLaunch.Pid)))
	ck.NoError(err)
	ck.NotEq("", string(raw))
	sess := mcpConnect(t, d.proxyURL, string(raw))
	reply := mcpOK(t, sess, "compact", map[string]any{"handover": "continue from here"})
	ck.StrContains(reply, "accepted")
	send("operator row accepted during the drain")
	for _, e := range fakeEvents(t, events) {
		ck.False(e.Event == "launch" && e.Pid != oldLaunch.Pid, "replacement launched before capture drained")
	}
	releaseFirst()
	newLaunch := waitFakeEvent(t, events, "launch a new managed host", func(e fakeEvent) bool { return e.Event == "launch" && e.Pid != oldLaunch.Pid })
	ck.False(slices.Contains(newLaunch.Argv, "--resume"))
	appendix, err := os.ReadFile(argvValue(newLaunch.Argv, "--append-system-prompt-file"))
	ck.NoError(err)
	ck.StrContains(string(appendix), pin)
	up.expectRequest(t, 2)
	var opID, phase string
	ck.NoError(pool.QueryRow(ctx, `SELECT id,phase FROM conversations.child_compaction WHERE child_id=$1`, id).Scan(&opID, &phase))
	ck.Eq("delivering", phase)
	ck.StrContains(up.body(2), "compaction "+opID+" from text")
	ck.StrContains(up.body(2), "continue from here")
	ck.NotStrContains(up.body(2), "operator row accepted")
	newInit := waitFakeEvent(t, events, "announce replacement session", func(e fakeEvent) bool { return e.Event == "init" && e.Text != oldInit.Text })
	ck.NotEq(oldInit.Text, newInit.Text)
	retiredInit := waitFakeEvent(t, events, "emit buffered metadata from the retiring stream", func(e fakeEvent) bool { return e.Event == "retired_init" })
	ck.NotEq(retiredInit.Text, newInit.Text)
	releaseSecond()
	up.expectRequest(t, 3)
	ck.StrContains(up.body(3), "operator row accepted during the drain")
	var launch, session, boundary string
	ck.NoError(pool.QueryRow(ctx, `SELECT o.phase,o.boundary_node_id,c.labels->>'rafiki/daraja-notice-launch',c.session_id FROM conversations.child_compaction o JOIN conversations.child c USING (child_id) WHERE o.id=$1`, opID).Scan(&phase, &boundary, &launch, &session))
	ck.Eq("done", phase)
	ck.NotEq("", boundary)
	ck.NotEq(retired, launch)
	ck.Eq(newInit.Text, session)
	ck.True(strings.HasPrefix(opID, "cop_"))
	boundaryEvent := func(e *pb.Event) bool {
		b := e.GetCompactionBoundary()
		return b != nil && b.GetTrigger() == "compact" && b.GetOperationId() == opID
	}
	ck.NotNil(stream.waitEvent(t, boundaryEvent, 10*time.Second))
	history, err := client.GetHistory(ctx, authorize(token, connect.NewRequest(&pb.GetHistoryRequest{ChildId: id})))
	ck.NoError(err)
	ck.True(slices.ContainsFunc(history.Msg.GetEvents(), boundaryEvent), "live/history must show the same op boundary")

	send("/clear")
	cleared := waitFakeEvent(t, events, "report the clear's exact new session", func(e fakeEvent) bool { return e.Event == "init" && e.Text != oldInit.Text && e.Text != newInit.Text })
	send("after trusted clear")
	up.expectRequest(t, 4)
	ck.StrContains(up.body(4), "after trusted clear")
	ck.NotStrContains(up.body(4), "continue from here")
	ck.NoError(pool.QueryRow(ctx, `SELECT session_id FROM conversations.child WHERE child_id=$1`, id).Scan(&session))
	ck.Eq(cleared.Text, session)
	// The original Close contract stands: a live cut cannot turn Close into a
	// kill. Kill must cancel the blocked drain and stop the tracked launch.
	nextToken, err := os.ReadFile(filepath.Join(events, fmt.Sprintf("mcp-%d", newLaunch.Pid)))
	ck.NoError(err)
	nextSess := mcpConnect(t, d.proxyURL, string(nextToken))
	mcpOK(t, nextSess, "compact", map[string]any{"handover": "cancel this drain"})
	_, err = client.Close(ctx, authorize(token, connect.NewRequest(&pb.CloseRequest{ChildId: id})))
	ck.True(err != nil, "Close unexpectedly succeeded while the child was still live")
	_, err = client.Kill(ctx, authorize(token, connect.NewRequest(&pb.KillRequest{ChildId: id})))
	ck.NoError(err, "Kill must cancel the draining operation and settle the exact live managed launch")
	ck.NoError(pool.QueryRow(ctx, `SELECT phase FROM conversations.child_compaction WHERE child_id=$1 ORDER BY created_at DESC LIMIT 1`, id).Scan(&phase))
	ck.Eq("cancelled", phase)
	_, err = client.Close(ctx, authorize(token, connect.NewRequest(&pb.CloseRequest{ChildId: id})))
	ck.NoError(err)
	for _, e := range fakeEvents(t, events) {
		ck.False(e.Event == "launch" && e.Pid != oldLaunch.Pid && e.Pid != newLaunch.Pid, "cancelled cut spawned a new process")
	}

}
