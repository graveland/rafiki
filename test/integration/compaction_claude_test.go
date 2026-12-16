// SPDX-License-Identifier: Apache-2.0

package integration_test

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/internal/launchevidence"
	"go.graveland.dev/rafiki/pkg/executors"
	"go.graveland.dev/rafiki/pkg/executorsdb"
	pb "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/gen/rafiki/v1/rafikiv1connect"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/rpcreason"
	"go.graveland.dev/rafiki/pkg/secretbox"
	"go.graveland.dev/rafiki/pkg/tasks"
	"go.graveland.dev/rafiki/pkg/tasksdb"
	"go.graveland.dev/rafiki/pkg/vault"
	"go.graveland.dev/rafiki/pkg/vaultdb"
)

type managedCutFixture struct {
	t                                   *testing.T
	ctx                                 context.Context
	daemonID, root, home, events, token string
	d                                   *daemon
	client                              rafikiv1connect.ControlClient
	pool                                *pgxpool.Pool
	executor                            string
	executorEnv                         []string
	stopExecutor                        func()
	executorProc                        *os.Process
}

func newManagedCutFixture(t *testing.T, ctx context.Context, up *captureUpstream, extra ...string) *managedCutFixture {
	t.Helper()
	ck := assert.NewAborting(t)
	dsn := requireExecutorDB(t)
	id := nextDaemonID()
	env := append(noRealProviderEnv(), "RAFIKI_EXECUTORS_ENABLED=1", "RAFIKI_CONTROL_LISTEN=", "RAFIKI_PROXY_KINDS=claude", "RAFIKI_PROVIDERS="+writeAnthropicBaseProviders(t, up.srv.URL))
	d := bootDaemonDB(t, id, append(env, extra...)...)
	t.Cleanup(func() { d.stopDaemonNoRemove(); _ = os.RemoveAll(d.homeDir) })
	pool := openPool(t, dsn)
	t.Cleanup(pool.Close)
	owner, token := createRecallUser(t, pool, "compaction-"+uniqueSuffix(), false)
	es := executorsdb.NewPostgresStore(pool)
	executor, credential, err := es.Create(ctx, executors.NewToken{Labels: map[string]string{"machine": id}, OwnerUserID: owner, WorkspaceMode: "pinned", Isolation: "none"})
	ck.NoError(err)
	t.Cleanup(func() { _ = es.Delete(context.Background(), executor.ID) })
	bin := t.TempDir()
	ck.NoError(os.Symlink(buildFakeClaude(t), filepath.Join(bin, "claude")))
	f := &managedCutFixture{t: t, ctx: ctx, daemonID: id, d: d, client: d.control(t), pool: pool, token: token, root: t.TempDir(), home: t.TempDir(), events: t.TempDir(), executor: executor.ID}
	f.executorEnv = []string{"PATH=" + bin + string(os.PathListSeparator) + os.Getenv("PATH"), "FAKE_CLAUDE_DIR=" + f.events, "FAKE_CLAUDE_COMPACTION=1", "FAKE_CLAUDE_TURNS=1", "FAKE_CLAUDE_KEEP_RESUMED_SESSION=1", "FAKE_CLAUDE_REQUEST_MODEL=claude-haiku-4-5", "RAFIKI_EXECUTOR_CREDENTIAL=" + credential}
	f.startExecutor()
	return f
}

func (f *managedCutFixture) startExecutor() {
	f.t.Helper()
	ec := newTestExecutorCommand(f.home, f.executorEnv, "--root", f.root, "--launch", "claude", "--connect-socket", filepath.Join(f.d.homeDir, "rafiki", "executor.sock"))
	logs := &stderrBuf{}
	ec.Stderr = logs
	assert.NewAborting(f.t).NoError(ec.Start())
	f.executorProc = ec.Process
	f.stopExecutor = sync.OnceFunc(func() { _ = ec.Process.Signal(syscall.SIGTERM); _ = ec.Wait() })
	f.t.Cleanup(f.stopExecutor)
	cutEventually(f.t, f.ctx, "executor connected", func() bool {
		rows, err := f.client.ListExecutors(f.ctx, authorize(f.token, connect.NewRequest(&pb.ListExecutorsRequest{Kind: "claude"})))
		return err == nil && slices.ContainsFunc(rows.Msg.GetRows(), func(row *pb.ExecutorRow) bool { return row.GetId() == f.executor && row.GetConnected() })
	}, logs)
}

func cutEventually(t *testing.T, ctx context.Context, what string, ready func() bool, logs *stderrBuf) {
	t.Helper()
	wait, cancel := context.WithTimeout(ctx, 40*time.Second)
	defer cancel()
	tick := time.NewTicker(40 * time.Millisecond)
	defer tick.Stop()
	for !ready() {
		select {
		case <-wait.Done():
			t.Fatalf("waiting for %s: %s", what, logs.tail(7500))
		case <-tick.C:
		}
	}
}

// The exit status is published before the exit handler releases its claim.
// Retry only the precise claim conflict, never a refusal from the resume itself.
func (f *managedCutFixture) resumeAfterClaim(id string) {
	f.t.Helper()
	cutEventually(f.t, f.ctx, "Resume after lifecycle claim release", func() bool {
		_, err := f.client.Resume(f.ctx, authorize(f.token, connect.NewRequest(&pb.ResumeRequest{ChildId: id})))
		if rpcreason.Reason(err) == protocol.ErrNotResumable && strings.Contains(err.Error(), "lifecycle operation already in progress") {
			return false
		}
		assert.NewAborting(f.t).NoError(err, "%s", f.d.stderr.tail(6000))
		return true
	}, f.d.stderr)
}

func (f *managedCutFixture) spawn(pin string) string {
	f.t.Helper()
	out, err := f.client.Spawn(f.ctx, authorize(f.token, connect.NewRequest(&pb.SpawnRequest{Kind: "claude", Cwd: f.root, Model: "anthropic/sonnet-latest", ExecutorSelector: "machine=" + f.daemonID, Pins: []*pb.PinSpec{{Text: pin, Why: "preserve checked instructions"}}})))
	assert.NewAborting(f.t).NoError(err, "%s", f.d.stderr.tail(4000))
	id := out.Msg.GetChildId()
	f.t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, _ = f.client.Kill(ctx, authorize(f.token, connect.NewRequest(&pb.KillRequest{ChildId: id})))
	})
	return id
}

func (f *managedCutFixture) send(id, text string) {
	f.t.Helper()
	_, err := f.client.Send(f.ctx, authorize(f.token, connect.NewRequest(&pb.SendRequest{ChildId: id, Mode: pb.SendMode_SEND_MODE_PROMPT, Blocks: []*pb.ContentBlock{{Block: &pb.ContentBlock_Text{Text: &pb.TextBlock{Text: text}}}}})))
	assert.NewAborting(f.t).NoError(err)
}

func (f *managedCutFixture) compact(pid int, text string) {
	f.t.Helper()
	key, err := os.ReadFile(filepath.Join(f.events, fmt.Sprintf("mcp-%d", pid)))
	ck := assert.NewAborting(f.t)
	ck.NoError(err)
	ck.StrContains(mcpOK(f.t, mcpConnect(f.t, f.d.proxyURL, string(key)), "compact", map[string]any{"handover": text}), "accepted")
}

func (f *managedCutFixture) awaitPhase(id, phase string) {
	f.t.Helper()
	cutEventually(f.t, f.ctx, "compaction "+phase, func() bool {
		var got string
		return f.pool.QueryRow(f.ctx, `SELECT phase FROM conversations.child_compaction WHERE child_id=$1 ORDER BY created_at DESC LIMIT 1`, id).Scan(&got) == nil && got == phase
	}, f.d.stderr)
}

// awaitCapturedPrompt waits for the actual persisted initial turn. An upstream
// request and an idle snapshot do not establish that a head has committed.
func (f *managedCutFixture) awaitCapturedPrompt(id, text string) {
	f.t.Helper()
	cutEventually(f.t, f.ctx, "initial captured prompt "+text, func() bool {
		var committed bool
		err := f.pool.QueryRow(f.ctx, `SELECT EXISTS (
			SELECT 1 FROM conversations.conversation c
			JOIN conversations.conversation_turn t ON t.conversation_id=c.id
			JOIN conversations.conversation_message m ON m.id=t.request_head_id
			WHERE c.external_ref=$1 AND c.head_id IS NOT NULL AND t.status='complete'
			AND strpos(m.content::text,$2)>0)`, id, text).Scan(&committed)
		return err == nil && committed
	}, f.d.stderr)
}

func (f *managedCutFixture) awaitIdle(id string) {
	f.t.Helper()
	cutEventually(f.t, f.ctx, "idle child", func() bool {
		row, err := f.client.GetChild(f.ctx, authorize(f.token, connect.NewRequest(&pb.GetChildRequest{ChildId: id})))
		return err == nil && row.Msg.GetChild().GetStatus() == "idle"
	}, f.d.stderr)
}

func TestCompactionClaudeManagedFirstHandover(t *testing.T) {
	ck := assert.NewAborting(t)
	ctx, cancel := context.WithTimeout(t.Context(), 80*time.Second)
	defer cancel()
	dsn := requireExecutorDB(t)
	daemonID := nextDaemonID()
	up := newCaptureUpstream(t)
	up.compactReplyRaw(1, `{"handover":"continue from here","file":""}`)
	up.compactReply(4, "cancel this drain")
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
	// Track a delegated assignment without making the fixture's own
	// task-residue nudge an extra turn racing the later /clear.
	ledger := tasks.Ledger{OwnerUserID: owner, Scope: "projects.cut"}
	ts := tasksdb.NewPostgresStore(pool)
	added, err := ts.Add(ctx, ledger, "", []tasks.NewTask{{Content: "preserve claimed assignment across managed cut", ActiveForm: "running"}})
	ck.NoError(err)
	_, err = ts.Claim(ctx, ledger, added[0].Handle, id)
	ck.NoError(err)
	checkTask := func() {
		rows, err := ts.List(ctx, tasks.ListFilter{Ledger: &ledger})
		ck.NoError(err)
		ck.Eq(1, len(rows))
		ck.Eq(id, rows[0].Assignee)
		ck.Eq(tasks.StatusInProgress, rows[0].Status)
	}
	ck.NoError(os.WriteFile(filepath.Join(root, "workspace-cut-sentinel"), []byte("workspace contents survive"), 0600))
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
	reply := mcpOK(t, sess, "compact", map[string]any{"handover": "continue from here", "file": ""})
	ck.StrContains(reply, "accepted")
	send("operator row accepted during the drain")
	for _, e := range fakeEvents(t, events) {
		ck.False(e.Event == "launch" && e.Pid != oldLaunch.Pid, "replacement launched before capture drained")
	}
	releaseFirst()
	newLaunch := waitFakeEvent(t, events, "launch a new managed host", func(e fakeEvent) bool { return e.Event == "launch" && e.Pid != oldLaunch.Pid })
	ck.False(slices.Contains(newLaunch.Argv, "--resume"))
	ck.NotEq("", oldLaunch.Cwd)
	ck.Eq(oldLaunch.Cwd, newLaunch.Cwd)
	sentinel, readErr := os.ReadFile(filepath.Join(newLaunch.Cwd, "workspace-cut-sentinel"))
	ck.NoError(readErr)
	ck.Eq("workspace contents survive", string(sentinel))
	checkTask()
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
	checkTask()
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

// Lose only the exact replacement's stop evidence in isolated executor state.
// The real driver must surface UNKNOWN and fence the adopted UUID on both
// boots before an operator starts the fresh replacement.
func TestCompactionClaudeManagedUnknownResumeAcrossRestart(t *testing.T) {
	t.Run("before-witness", func(t *testing.T) { managedUnknownResume(t, false, true) })
	t.Run("after-witness", func(t *testing.T) { managedUnknownResume(t, true, true) })
}

func TestCompactionClaudeFaultUnknownResumeInSameDaemon(t *testing.T) {
	requireCutFaults(t)
	managedUnknownResume(t, true, false)
}

func managedUnknownResume(t *testing.T, witnessed, restart bool) {
	ck := assert.NewAborting(t)
	ctx, cancel := context.WithTimeout(t.Context(), 115*time.Second)
	defer cancel()
	up := newCaptureUpstream(t)
	up.compactReply(0, "carry only this hand-over")
	gate := up.gate(1)
	release := sync.OnceFunc(func() { close(gate) })
	defer release()
	barrier := filepath.Join(t.TempDir(), "hold-done")
	if !restart {
		ck.NoError(os.WriteFile(barrier, nil, 0600))
	}
	f := newManagedCutFixture(t, ctx, up, "C31_TEST_DONE_BLOCK="+barrier)
	late := filepath.Join(t.TempDir(), "suspect-pid")
	if witnessed {
		f.stopExecutor()
		f.executorEnv = append(f.executorEnv, "FAKE_CLAUDE_LATER_TURN_PID="+late)
		f.startExecutor()
	}
	freshIndex := 2
	const pin = "pin survives the unknown replacement"
	id := f.spawn(pin)
	first := waitFakeEvent(t, f.events, "first launch", func(e fakeEvent) bool { return e.Event == "launch" })
	const initialPrompt = "the original context"
	f.send(id, initialPrompt)
	up.expectRequest(t, 0)
	f.awaitCapturedPrompt(id, initialPrompt)
	f.awaitIdle(id)
	f.compact(first.Pid, "carry only this hand-over")
	lost := waitFakeEvent(t, f.events, "cut replacement", func(e fakeEvent) bool { return e.Event == "launch" && e.Pid != first.Pid })
	up.expectRequest(t, 1)
	var suspect, launch, op string
	ck.NoError(f.pool.QueryRow(ctx, `SELECT o.id,o.new_session_id,c.labels->>'rafiki/daraja-notice-launch' FROM conversations.child_compaction o JOIN conversations.child c USING(child_id) WHERE c.child_id=$1 AND o.phase='delivering'`, id).Scan(&op, &suspect, &launch))
	ck.NotEq("", suspect)
	unlock := func() {}
	if witnessed {
		// Hold only the op-row CAS, not the conversation append. Crash after
		// its exact completed request is durable but before the done reply.
		if restart {
			tx, err := f.pool.Begin(ctx)
			ck.NoError(err)
			unlock = sync.OnceFunc(func() { _ = tx.Rollback(context.Background()) })
			defer unlock()
			_, err = tx.Exec(ctx, `SELECT id FROM conversations.child_compaction WHERE id=$1 FOR UPDATE`, op)
			ck.NoError(err)
		} else {
			unlock = func() { ck.NoError(os.Remove(barrier)) }
		}
		ck.NoError(os.WriteFile(late, fmt.Appendf(nil, "%d", lost.Pid), 0600))
		release()
		cutEventually(t, ctx, "durable witnessed hand-over before done", func() bool {
			var seen bool
			return f.pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM conversations.conversation_turn t JOIN conversations.conversation k ON k.id=t.conversation_id WHERE k.external_ref=$1 AND t.status='complete' AND t.request_head_id IN (SELECT m.id FROM conversations.conversation_message m JOIN conversations.conversation_message root ON m.parent_id=root.id WHERE root.conversation_id=k.id AND root.parent_id IS NULL AND root.derived_from_id IS NOT NULL))`, id).Scan(&seen) == nil && seen
		}, f.d.stderr)
		up.expectRequest(t, 2)
		ck.StrContains(up.body(2), "independent later turn by suspect S")
		cutEventually(t, ctx, "later S turn persisted before crash", func() bool {
			var seen bool
			return f.pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM conversations.conversation_turn t JOIN conversations.conversation_message m ON m.id=t.request_head_id JOIN conversations.conversation k ON t.conversation_id=k.id WHERE k.external_ref=$1 AND t.status='complete' AND m.content::text LIKE '%independent later turn by suspect S%')`, id).Scan(&seen) == nil && seen
		}, f.d.stderr)
		freshIndex++
		f.awaitPhase(id, "delivering")
	}
	if restart {
		ck.NoError(f.d.proc.Process.Kill())
		_ = f.d.proc.Wait()
		unlock()
	}
	release()
	f.stopExecutor()
	if !restart {
		cutEventually(t, ctx, "replacement wrapper disappeared before the done CAS", func() bool {
			var status string
			return f.pool.QueryRow(ctx, `SELECT status FROM conversations.child WHERE child_id=$1`, id).Scan(&status) == nil && status == "exited"
		}, f.d.stderr)
	}
	// The scratch state belongs exclusively to this fixture. Removing an exact
	// receipt does not stop, fake or otherwise modify a runtime process.
	record := (launchevidence.Key{ChildID: id, LaunchID: launch}).Path(filepath.Join(f.home, "data", "rafiki", "claude-launches"))
	if err := os.Remove(record); err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	if restart {
		f.d = restartDaemon(t, f.d, f.daemonID)
		f.client = f.d.control(t)
	}
	f.startExecutor()
	unlock()

	f.awaitPhase(id, "failed")
	if restart {
		f.d.stopDaemonNoRemove()
		f.d = restartDaemon(t, f.d, f.daemonID)
		f.client = f.d.control(t)
		f.awaitPhase(id, "failed")
	}
	fenceProbe := func(key string) {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, f.d.proxyURL+"/v1/messages", strings.NewReader(`{"model":"claude-haiku-4-5","max_tokens":8,"messages":[{"role":"user","content":"S must not replay"}]}`))
		ck.NoError(err)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+key)
		req.Header.Set("X-Rafiki-Session", id)
		req.Header.Set("X-Claude-Code-Session-Id", suspect)
		resp, err := http.DefaultClient.Do(req)
		ck.NoError(err)
		defer resp.Body.Close()
		ck.Eq(http.StatusServiceUnavailable, resp.StatusCode)
	}
	fenceProbe(f.token)
	cutEventually(t, ctx, "executor reconnected", func() bool {
		rows, err := f.client.ListExecutors(ctx, authorize(f.token, connect.NewRequest(&pb.ListExecutorsRequest{Kind: "claude"})))
		return err == nil && slices.ContainsFunc(rows.Msg.GetRows(), func(row *pb.ExecutorRow) bool { return row.GetId() == f.executor && row.GetConnected() })
	}, f.d.stderr)
	cutEventually(t, ctx, "explicit Resume after lifecycle claim releases", func() bool {
		_, err := f.client.Resume(ctx, authorize(f.token, connect.NewRequest(&pb.ResumeRequest{ChildId: id})))
		if err != nil && strings.Contains(err.Error(), "lifecycle operation already in progress") {
			return false
		}
		ck.NoError(err, "%s", f.d.stderr.tail(6000))
		return true
	}, f.d.stderr)
	ck.False(strings.Contains(f.d.stderr.tail(16000), "relaunching claude child after its daraja was lost"), "generic loss recovery must not own the cut's wrapper")
	fresh := waitFakeEvent(t, f.events, "explicit fresh replacement", func(e fakeEvent) bool { return e.Event == "launch" && e.Pid != first.Pid && e.Pid != lost.Pid })
	ck.False(slices.Contains(fresh.Argv, "--resume"))
	appendix, err := os.ReadFile(argvValue(fresh.Argv, "--append-system-prompt-file"))
	ck.NoError(err)
	ck.StrContains(string(appendix), pin)
	up.expectRequest(t, freshIndex)
	ck.StrContains(up.body(freshIndex), "compaction "+op+" from text")
	ck.StrContains(up.body(freshIndex), "carry only this hand-over")
	ck.NotStrContains(up.body(freshIndex), "the original context")
	ck.NotStrContains(up.body(freshIndex), "independent later turn by suspect S")
	f.awaitPhase(id, "done")
	var adopted string
	ck.NoError(f.pool.QueryRow(ctx, `SELECT session_id FROM conversations.child WHERE child_id=$1`, id).Scan(&adopted))
	ck.NotEq(suspect, adopted)
	fenceProbe(f.token)
	f.d.stopDaemonNoRemove()
	// A second executor incarnation no longer has memory of the settled
	// launch. Ordinary done boot must not depend on past compaction proof.
	f.stopExecutor()
	f.d = restartDaemon(t, f.d, f.daemonID)
	f.client = f.d.control(t)
	f.startExecutor()
	fenceProbe(f.token)
	f.awaitIdle(id)
	f.send(id, "fresh UUID still works after restart")
	up.expectRequest(t, freshIndex+1)
	ck.StrContains(up.body(freshIndex+1), "fresh UUID still works after restart")
}

func (f *managedCutFixture) committedCut(up *captureUpstream) (id string, next fakeEvent) {
	up.compactReply(0, "handover before clear")
	f.t.Helper()
	id = f.spawn("managed cut with real exact stop")
	first := waitFakeEvent(f.t, f.events, "first launch", func(e fakeEvent) bool { return e.Event == "launch" })
	f.send(id, "session before the cut")
	up.expectRequest(f.t, 0)
	f.awaitCapturedPrompt(id, "session before the cut")
	f.awaitIdle(id)
	f.compact(first.Pid, "handover before clear")
	next = waitFakeEvent(f.t, f.events, "committed replacement launch", func(e fakeEvent) bool { return e.Event == "launch" && e.Pid != first.Pid })
	up.expectRequest(f.t, 1)
	f.awaitPhase(id, "done")
	f.awaitIdle(id)
	return id, next
}

func TestCompactionClaudeManagedClearNoReset(t *testing.T) {
	for _, mode := range []string{"no-reset", "exit"} {
		t.Run(mode, func(t *testing.T) {
			ck := assert.NewAborting(t)
			ctx, cancel := context.WithTimeout(t.Context(), 95*time.Second)
			defer cancel()
			up := newCaptureUpstream(t)
			f := newManagedCutFixture(t, ctx, up)
			f.stopExecutor()
			f.executorEnv = append(f.executorEnv, "FAKE_CLAUDE_CLEAR_MODE="+mode)
			f.startExecutor()
			id, _ := f.committedCut(up)
			f.send(id, "/clear")
			waitFakeEvent(t, f.events, "/clear delivered without reset", func(e fakeEvent) bool { return e.Event == "clear_without_reset" })
			// Observe marker removal instead of inferring a cleanup from process exit.
			cutEventually(t, ctx, "clear_pending cleared", func() bool {
				var pending bool
				return f.pool.QueryRow(ctx, `SELECT clear_pending FROM conversations.conversation WHERE external_ref=$1`, id).Scan(&pending) == nil && !pending
			}, f.d.stderr)
			if mode == "exit" {
				cutEventually(t, ctx, "exited wrapper", func() bool {
					row, err := f.client.GetChild(ctx, authorize(f.token, connect.NewRequest(&pb.GetChildRequest{ChildId: id})))
					return err == nil && row.Msg.GetChild().GetStatus() == "exited"
				}, f.d.stderr)
				f.resumeAfterClaim(id)
				f.awaitIdle(id)
			}
			f.send(id, "delivery works without a reset")
			up.expectRequest(t, 2)
			ck.StrContains(up.body(2), "delivery works without a reset")
		})
	}
}

func TestCompactionClaudeManagedKillAfterAdoptionRestoresRetired(t *testing.T) {
	ck := assert.NewAborting(t)
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Second)
	defer cancel()
	up := newCaptureUpstream(t)
	up.compactReply(0, "must not persist on cancellation")
	gate := up.gate(1)
	release := sync.OnceFunc(func() { close(gate) })
	defer release()
	f := newManagedCutFixture(t, ctx, up)
	id := f.spawn("pins on both launches")
	first := waitFakeEvent(t, f.events, "first launch", func(e fakeEvent) bool { return e.Event == "launch" })
	f.send(id, "old history")
	up.expectRequest(t, 0)
	f.awaitIdle(id)
	f.awaitCapturedPrompt(id, "old history")
	var old, adopted string
	ck.NoError(f.pool.QueryRow(ctx, `SELECT session_id FROM conversations.child WHERE child_id=$1`, id).Scan(&old))
	f.compact(first.Pid, "must not persist on cancellation")
	replacement := waitFakeEvent(t, f.events, "second launch", func(e fakeEvent) bool { return e.Event == "launch" && e.Pid != first.Pid })
	up.expectRequest(t, 1)
	ck.NoError(f.pool.QueryRow(ctx, `SELECT session_id FROM conversations.child WHERE child_id=$1`, id).Scan(&adopted))
	ck.NotEq(old, adopted)
	var opID string
	ck.NoError(f.pool.QueryRow(ctx, `SELECT id FROM conversations.child_compaction WHERE child_id=$1`, id).Scan(&opID))
	deny := pgx.Identifier{"cut_reject_" + uniqueSuffix()}.Sanitize()
	_, err := f.pool.Exec(ctx, fmt.Sprintf(`ALTER TABLE conversations.agent_inbox ADD CONSTRAINT %s CHECK (id <> '%s' OR drop_reason IS DISTINCT FROM 'compaction cancelled by Kill') NOT VALID`, deny, opID))
	ck.NoError(err)
	t.Cleanup(func() {
		_, _ = f.pool.Exec(context.Background(), "ALTER TABLE conversations.agent_inbox DROP CONSTRAINT "+deny)
	})
	_, err = f.client.Kill(ctx, authorize(f.token, connect.NewRequest(&pb.KillRequest{ChildId: id})))
	ck.NoError(err, "%s", f.d.stderr.tail(6000))
	release()
	f.awaitPhase(id, "cancelled")
	var resumed string
	var pending bool
	ck.NoError(f.pool.QueryRow(ctx, `SELECT c.session_id,k.clear_pending FROM conversations.child c JOIN conversations.conversation k ON k.external_ref=c.child_id WHERE c.child_id=$1`, id).Scan(&resumed, &pending))
	ck.Eq(old, resumed)
	ck.False(pending)
	var rowState string
	ck.NoError(f.pool.QueryRow(ctx, `SELECT state FROM conversations.agent_inbox WHERE id=$1`, opID).Scan(&rowState))
	ck.Eq("pending", rowState, "best-effort Reject must actually have failed")
	_, err = f.client.Resume(ctx, authorize(f.token, connect.NewRequest(&pb.ResumeRequest{ChildId: id})))
	ck.NoError(err, "%s", f.d.stderr.tail(6000))
	third := waitFakeEvent(t, f.events, "ordinary Resume of retired session", func(e fakeEvent) bool { return e.Event == "launch" && e.Pid != first.Pid && e.Pid != replacement.Pid })
	ck.Eq(old, argvValue(third.Argv, "--resume"))
	f.awaitIdle(id)
	f.send(id, "resume original conversation")
	up.expectRequest(t, 2)
	ck.NotStrContains(up.body(2), "must not persist")
}

func TestCompactionClaudeManagedRetiringExitOnLaunchRefusal(t *testing.T) {
	for _, mode := range []string{"live-token", "reopened-rollback", "reopen-refused"} {
		t.Run(mode, func(t *testing.T) { managedRetiringExitOnLaunchRefusal(t, mode) })
	}
}

func managedRetiringExitOnLaunchRefusal(t *testing.T, mode string) {
	ck := assert.NewAborting(t)
	ctx, cancel := context.WithTimeout(t.Context(), 95*time.Second)
	defer cancel()
	up := newCaptureUpstream(t)
	up.compactReply(0, "terminates because the intent is refused")
	var revokes atomic.Int64
	vaultStub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/auth/token/revoke-self" && r.Header.Get("X-Vault-Token") == "fixture-token" {
			revokes.Add(1)
			w.WriteHeader(http.StatusNoContent)
			return
		}
		http.NotFound(w, r)
	}))
	defer vaultStub.Close()
	seed, err := vault.GenerateSeed()
	ck.NoError(err)
	key, err := secretbox.GenerateKey()
	ck.NoError(err)
	bytes, err := base64.StdEncoding.DecodeString(key)
	ck.NoError(err)
	box, err := secretbox.New(bytes)
	ck.NoError(err)
	ownerFault := ""
	if mode == "live-token" && claudeCompactionFaultsEnabled() {
		ownerFault = filepath.Join(t.TempDir(), "ownership-read")
	}
	f := newManagedCutFixture(t, ctx, up, "RAFIKI_VAULT_ADDR="+vaultStub.URL, "RAFIKI_VAULT_JWT_KEY="+seed, "RAFIKI_VAULT_ROLE=fixture", "RAFIKI_SECRETS_KEY="+key, "C31_TEST_EXIT_OWNER_FAULT="+ownerFault)
	parent := f.spawn("parent observes final settle")
	parentLaunch := waitFakeEvent(t, f.events, "parent launch", func(e fakeEvent) bool { return e.Event == "launch" })
	child, err := f.client.Spawn(ctx, authorize(f.token, connect.NewRequest(&pb.SpawnRequest{Kind: "claude", Cwd: f.root, Model: "anthropic/sonnet-latest", ExecutorSelector: "machine=" + f.daemonID, ParentChildId: parent, Notify: "result"})))
	ck.NoError(err, "%s", f.d.stderr.tail(4000))
	id := child.Msg.GetChildId()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, _ = f.client.Kill(ctx, authorize(f.token, connect.NewRequest(&pb.KillRequest{ChildId: id})))
	})
	var owner string
	ck.NoError(f.pool.QueryRow(ctx, `SELECT owner_user_id::text FROM conversations.child WHERE child_id=$1`, id).Scan(&owner))
	ledger := tasks.ChildLedger(owner, parent)
	ts := tasksdb.NewPostgresStore(f.pool)
	added, err := ts.Add(ctx, ledger, "", []tasks.NewTask{{Content: "child owns this work", ActiveForm: "running"}})
	ck.NoError(err)
	_, err = ts.Claim(ctx, ledger, added[0].Handle, id)
	ck.NoError(err)
	vs := vaultdb.New(f.pool, box)
	expiry := time.Now().UTC().Add(time.Hour).Truncate(time.Microsecond)
	ck.NoError(vs.PutToken(ctx, owner, id, "fixture-accessor", "fixture-token", expiry))
	if mode != "live-token" {
		ck.NoError(vs.MarkTokenRevoked(ctx, id))
	}
	if mode == "reopen-refused" {
		deny := pgx.Identifier{"cut_reopen_" + uniqueSuffix()}.Sanitize()
		_, err = f.pool.Exec(ctx, fmt.Sprintf(`ALTER TABLE conversations.vault_token ADD CONSTRAINT %s CHECK (child_id <> '%s' OR revoked_at IS NOT NULL) NOT VALID`, deny, id))
		ck.NoError(err)
		t.Cleanup(func() {
			_, _ = f.pool.Exec(context.Background(), "ALTER TABLE conversations.vault_token DROP CONSTRAINT "+deny)
		})
	}
	const initialPrompt = "the child sounds out the original history"
	f.send(id, initialPrompt)
	up.expectRequest(t, 0)
	f.awaitCapturedPrompt(id, initialPrompt)
	f.awaitIdle(id)
	launched := waitFakeEvent(t, f.events, "worker launch", func(e fakeEvent) bool { return e.Event == "launch" && e.Pid != parentLaunch.Pid })
	// This row-scoped scratch constraint only refuses the candidate's intent.
	// The old managed process has to stop and its exact receipt retire first.
	if mode != "reopen-refused" {
		constraint := pgx.Identifier{"cut_fault_" + uniqueSuffix()}.Sanitize()
		_, err = f.pool.Exec(ctx, fmt.Sprintf(`ALTER TABLE conversations.child ADD CONSTRAINT %s CHECK (child_id <> '%s' OR NOT (labels ? 'rafiki/compaction-op')) NOT VALID`, constraint, id))
		ck.NoError(err)
		t.Cleanup(func() {
			_, _ = f.pool.Exec(context.Background(), "ALTER TABLE conversations.child DROP CONSTRAINT "+constraint)
		})
	}
	f.compact(launched.Pid, "terminates because the intent is refused")
	f.awaitPhase(id, "failed")
	cutEventually(t, ctx, "parent received the terminal settlement", func() bool {
		up.mu.Lock()
		defer up.mu.Unlock()
		return slices.ContainsFunc(up.bodies, func(body []byte) bool { return strings.Contains(string(body), "agent "+id) })
	}, f.d.stderr)
	wantRevokes := int64(0)
	if mode == "live-token" {
		wantRevokes = 1
	}
	cutEventually(t, ctx, "orphaned task and ended Vault use", func() bool {
		rows, err := ts.List(ctx, tasks.ListFilter{Ledger: &ledger})
		var ended bool
		return err == nil && len(rows) == 1 && rows[0].Status == tasks.StatusOrphaned && revokes.Load() == wantRevokes &&
			f.pool.QueryRow(ctx, `SELECT revoked_at IS NOT NULL FROM conversations.vault_token WHERE child_id=$1`, id).Scan(&ended) == nil && ended
	}, f.d.stderr)
	if ownerFault != "" {
		_, err := os.Stat(ownerFault)
		ck.NoError(err, "deferred tail must have encountered a failed ownership read")
	}
	var finalExpiry time.Time
	ck.NoError(f.pool.QueryRow(ctx, `SELECT expires_at FROM conversations.vault_token WHERE child_id=$1`, id).Scan(&finalExpiry))
	if mode == "reopened-rollback" {
		// Only reopening expires the old empty ciphertext; a tombstone with
		// this newer expiry proves both reopen and subsequent restoration.
		ck.True(finalExpiry.Before(expiry))
	} else {
		ck.True(expiry.Equal(finalExpiry))
	}
	cutEventually(t, ctx, "no unexpected active replacement", func() bool {
		row, e := f.client.GetChild(ctx, authorize(f.token, connect.NewRequest(&pb.GetChildRequest{ChildId: id})))
		return e == nil && row.Msg.GetChild().GetStatus() == "exited"
	}, f.d.stderr)
	for _, e := range fakeEvents(t, f.events) {
		ck.False(e.Event == "launch" && e.Pid != launched.Pid && e.Pid != parentLaunch.Pid, "failed Vault/intent transition spawned a successor")
	}
}

// Hold the conversation's update lock after its first complete request.
// Reads and the child intent CAS still proceed; the clear-marker UPDATE
// before Admin.Launch cannot. Crash exactly at that durable boundary.
func TestCompactionClaudeManagedCrashAfterIntentBeforeLaunch(t *testing.T) {
	ck := assert.NewAborting(t)
	ctx, cancel := context.WithTimeout(t.Context(), 95*time.Second)
	defer cancel()
	up := newCaptureUpstream(t)
	up.compactReply(0, "hand-over read after exact intent crash")
	cache := t.TempDir()
	dir := filepath.Join(cache, "rafiki")
	ck.NoError(os.MkdirAll(dir, 0700))
	// The generic test catalog intentionally has no prices. Use real
	// catalog-shaped prices for the exact captured provider-local model.
	ck.NoError(os.WriteFile(filepath.Join(dir, "openrouter_catalog.json"), fmt.Appendf(nil, `{"fetched":%q,"models":[{"id":"anthropic/claude-sonnet-4.6","context_length":200000,"supported_parameters":["tools"]},{"id":"anthropic/claude-haiku-4-5","context_length":200000,"pricing":{"prompt":"0.001","completion":"0.001"}}]}`, time.Now().UTC().Format(time.RFC3339Nano)), 0600))
	f := newManagedCutFixture(t, ctx, up, "XDG_CACHE_HOME="+cache)
	id := f.spawn("pin stays on the explicit retry")
	first := waitFakeEvent(t, f.events, "first launch", func(e fakeEvent) bool { return e.Event == "launch" })
	const initialPrompt = "old history before intent crash"
	f.send(id, initialPrompt)
	up.expectRequest(t, 0)
	f.awaitCapturedPrompt(id, initialPrompt)
	f.awaitIdle(id)
	tx, err := f.pool.Begin(ctx)
	ck.NoError(err)
	unlock := sync.OnceFunc(func() { _ = tx.Rollback(context.Background()) })
	defer unlock()
	var head string
	ck.NoError(tx.QueryRow(ctx, `SELECT head_id::text FROM conversations.conversation WHERE external_ref=$1 FOR NO KEY UPDATE`, id).Scan(&head))
	var old string
	ck.NoError(f.pool.QueryRow(ctx, `SELECT labels->>'rafiki/daraja-notice-launch' FROM conversations.child WHERE child_id=$1`, id).Scan(&old))
	f.compact(first.Pid, "hand-over read after exact intent crash")
	cutEventually(t, ctx, "operation/head stamped with new unwrapped intent", func() bool {
		var ready bool
		return f.pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM conversations.child c JOIN conversations.child_compaction o USING(child_id)
   WHERE c.child_id=$1 AND o.phase='relaunching' AND c.labels->>'rafiki/compaction-op'=o.id AND c.labels->>'rafiki/compaction-head'=$2
   AND c.labels->>'rafiki/daraja-launch-intent'='true' AND c.labels->>'rafiki/daraja-notice-launch'<>$3)`, id, head, old).Scan(&ready) == nil && ready
	}, f.d.stderr)
	ck.NoError(f.d.proc.Process.Kill())
	_ = f.d.proc.Wait()
	unlock()
	_, err = f.pool.Exec(ctx, `UPDATE conversations.child SET max_cost=0.0001 WHERE child_id=$1`, id)
	ck.NoError(err)
	f.d = restartDaemon(t, f.d, f.daemonID)
	f.client = f.d.control(t)
	f.awaitPhase(id, "failed")
	for _, ev := range fakeEvents(t, f.events) {
		ck.False(ev.Event == "launch" && ev.Pid != first.Pid, "no automatic launch from an UNKNOWN committed intent")
	}
	_, err = f.client.Resume(ctx, authorize(f.token, connect.NewRequest(&pb.ResumeRequest{ChildId: id})))
	ck.NoError(err, "%s", f.d.stderr.tail(6000))
	f.awaitPhase(id, "delivering")

	select {
	case got := <-up.arrived:
		t.Fatalf("request %d reached the model while the cut was budget-held", got)
	case <-time.After(2200 * time.Millisecond): // two delivery-driver ticks
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	unlimited := 0.0
	_, err = f.client.SetBudget(ctx, authorize(f.token, connect.NewRequest(&pb.SetBudgetRequest{ChildId: id, MaxCost: &unlimited})))
	ck.NoError(err)
	up.expectRequest(t, 1)
	ck.StrContains(up.body(1), "hand-over read after exact intent crash")
	ck.NotStrContains(up.body(1), "old history before intent crash")
	f.awaitPhase(id, "done")
}

// Simulate a durable phase advance failure while letting the actual managed
// stdout init through exactly once (before any first user prompt exists).
func TestCompactionClaudeManagedAdoptsEarlyInit(t *testing.T) {
	ck := assert.NewAborting(t)
	ctx, cancel := context.WithTimeout(t.Context(), 85*time.Second)
	defer cancel()
	up := newCaptureUpstream(t)
	up.compactReply(0, "deliver once after adopting early init")
	f := newManagedCutFixture(t, ctx, up)
	f.stopExecutor()
	f.executorEnv = append(f.executorEnv, "FAKE_CLAUDE_EARLY_INIT=1")
	f.startExecutor()
	id := f.spawn("early init uses normal pins")
	first := waitFakeEvent(t, f.events, "first launch", func(e fakeEvent) bool { return e.Event == "launch" })
	f.send(id, "old context")
	up.expectRequest(t, 0)
	f.awaitCapturedPrompt(id, "old context")
	f.awaitIdle(id)
	constraint := pgx.Identifier{"cut_phase_" + uniqueSuffix()}.Sanitize()
	_, err := f.pool.Exec(ctx, fmt.Sprintf(`ALTER TABLE conversations.child_compaction ADD CONSTRAINT %s CHECK (child_id <> '%s' OR phase <> 'delivering') NOT VALID`, constraint, id))
	ck.NoError(err)
	release := sync.OnceFunc(func() {
		_, _ = f.pool.Exec(context.Background(), "ALTER TABLE conversations.child_compaction DROP CONSTRAINT "+constraint)
	})
	defer release()
	f.compact(first.Pid, "deliver once after adopting early init")
	next := waitFakeEvent(t, f.events, "early-init replacement", func(e fakeEvent) bool { return e.Event == "launch" && e.Pid != first.Pid })
	announced := waitFakeEvent(t, f.events, "replacement's only early init", func(e fakeEvent) bool { return e.Event == "init" && e.Pid == next.Pid })
	cutEventually(t, ctx, "adopt init in relaunching", func() bool {
		var ready bool
		return f.pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM conversations.child_compaction o JOIN conversations.child c USING(child_id)
    WHERE o.child_id=$1 AND o.phase='relaunching' AND o.new_session_id=$2 AND c.session_id=$2)`, id, announced.Text).Scan(&ready) == nil && ready
	}, f.d.stderr)
	release()
	up.expectRequest(t, 1)
	ck.StrContains(up.body(1), "deliver once after adopting early init")
	f.awaitPhase(id, "done")
}

// The test-only overlay flips this marker when its other hunks apply.
const claudeCompactionFaultOverlay = false

func claudeCompactionFaultsEnabled() bool {
	return claudeCompactionFaultOverlay && os.Getenv("RAFIKI_C31_LAUNCH_TEST") == "1"
}

// This optional fault run delays the daemon's return from a successful real
// managed Launch RPC. The overlay creates the named marker after the executor
// has accepted the launch and waits for cancellation rather than returning
// the reply to the phase driver. The ordinary candidate suite uses no hook.
func requireCutFaults(t *testing.T) {
	t.Helper()
	if !claudeCompactionFaultsEnabled() {
		t.Skip("requires the Claude compaction fault overlay")
	}
}

func TestCompactionClaudeFaultKillCrossesLaunch(t *testing.T) {
	if !claudeCompactionFaultsEnabled() {
		t.Skip("requires the managed Launch return barrier overlay")
	}
	ck := assert.NewAborting(t)
	ctx, cancel := context.WithTimeout(t.Context(), 95*time.Second)
	defer cancel()
	up := newCaptureUpstream(t)
	up.compactReply(0, "must not reach the model")
	mark := filepath.Join(t.TempDir(), "launch-reply-held")
	f := newManagedCutFixture(t, ctx, up, "C31_TEST_LAUNCH_BARRIER="+mark)
	id := f.spawn("candidate is cancelled before its first call")
	first := waitFakeEvent(t, f.events, "first launch", func(e fakeEvent) bool { return e.Event == "launch" })
	f.send(id, "retiring context")
	up.expectRequest(t, 0)
	f.awaitCapturedPrompt(id, "retiring context")
	f.awaitIdle(id)
	f.compact(first.Pid, "must not reach the model")
	var exact []byte
	cutEventually(t, ctx, "successful managed launch reply held", func() bool { var err error; exact, err = os.ReadFile(mark); return err == nil }, f.d.stderr)
	successor := waitFakeEvent(t, f.events, "actual successor process", func(e fakeEvent) bool { return e.Event == "launch" && e.Pid != first.Pid })
	var saved string
	ck.NoError(f.pool.QueryRow(ctx, `SELECT labels->>'rafiki/daraja-notice-launch' FROM conversations.child WHERE child_id=$1`, id).Scan(&saved))
	ck.Eq(string(exact), saved)
	_, err := f.client.Kill(ctx, authorize(f.token, connect.NewRequest(&pb.KillRequest{ChildId: id})))
	if err != nil {
		ck.Eq("child_exited", rpcreason.Reason(err), "only exact already-stopped is acceptable: %v", err)
	}
	f.awaitPhase(id, "cancelled")
	cutEventually(t, ctx, "raced successor process no longer exists", func() bool { return errors.Is(syscall.Kill(successor.Pid, 0), syscall.ESRCH) }, f.d.stderr)
	_, err = f.client.Close(ctx, authorize(f.token, connect.NewRequest(&pb.CloseRequest{ChildId: id})))
	ck.NoError(err)
	up.mu.Lock()
	defer up.mu.Unlock()
	ck.Eq(1, len(up.bodies), "no cancelled successor request was forwarded")
}

func TestCompactionClaudeFaultLostLaunchReply(t *testing.T) {
	if !claudeCompactionFaultsEnabled() {
		t.Skip("requires the managed Launch return barrier overlay")
	}
	ck := assert.NewAborting(t)
	ctx, cancel := context.WithTimeout(t.Context(), 95*time.Second)
	defer cancel()
	up := newCaptureUpstream(t)
	up.compactReply(0, "handover after lost launch reply")
	mark := filepath.Join(t.TempDir(), "launch-reply-held")
	f := newManagedCutFixture(t, ctx, up, "C31_TEST_LAUNCH_BARRIER="+mark)
	id := f.spawn("same pins across lost launch")
	first := waitFakeEvent(t, f.events, "first launch", func(e fakeEvent) bool { return e.Event == "launch" })
	f.send(id, "retiring history")
	up.expectRequest(t, 0)
	f.awaitIdle(id)
	f.awaitCapturedPrompt(id, "retiring history")
	ordinary := f.spawn("ordinary child must recover alongside the cut")
	siblingLaunch := waitFakeEvent(t, f.events, "ordinary managed sibling", func(e fakeEvent) bool { return e.Event == "launch" && e.Pid != first.Pid })
	f.awaitIdle(ordinary)
	f.compact(first.Pid, "handover after lost launch reply")
	var exact []byte
	cutEventually(t, ctx, "successful managed launch reply held", func() bool { var err error; exact, err = os.ReadFile(mark); return err == nil }, f.d.stderr)
	candidate := waitFakeEvent(t, f.events, "candidate process launched before reply", func(e fakeEvent) bool { return e.Event == "launch" && e.Pid != first.Pid && e.Pid != siblingLaunch.Pid })
	record := (launchevidence.Key{ChildID: id, LaunchID: string(exact)}).Path(filepath.Join(f.home, "data", "rafiki", "claude-launches"))
	cutEventually(t, ctx, "exact executor-side launch record", func() bool { e, err := launchevidence.Read(record); return err == nil && e.PID == candidate.Pid }, f.d.stderr)
	ck.NoError(f.d.proc.Process.Kill())
	_ = f.d.proc.Wait()
	ck.NoError(f.executorProc.Kill())
	f.stopExecutor()
	// The executor's startup sweep must verify the surviving exact receipt.
	// No synthetic result is returned by the overlay and no label is changed.
	bootFault := filepath.Join(t.TempDir(), "open-fault")
	bindingFault := filepath.Join(t.TempDir(), "binding-fault")
	f.d = restartDaemon(t, f.d, f.daemonID, "C31_TEST_LAUNCH_BARRIER=", "C31_TEST_OPEN_CHILD="+id, "C31_TEST_OPEN_MARK="+bootFault, "C31_TEST_BINDING_MARK="+bindingFault)
	f.client = f.d.control(t)
	f.startExecutor()
	fresh := waitFakeEvent(t, f.events, "new launch following the exact recovery stop", func(e fakeEvent) bool {
		if e.Event != "launch" || e.Pid == first.Pid || e.Pid == candidate.Pid || e.Pid == siblingLaunch.Pid {
			return false
		}
		appendix, err := os.ReadFile(argvValue(e.Argv, "--append-system-prompt-file"))
		return err == nil && strings.Contains(string(appendix), "same pins across lost launch")
	})
	ck.False(slices.Contains(fresh.Argv, "--resume"))
	appendix, err := os.ReadFile(argvValue(fresh.Argv, "--append-system-prompt-file"))
	ck.NoError(err)
	ck.StrContains(string(appendix), "same pins across lost launch")
	up.expectRequest(t, 1)
	ck.StrContains(up.body(1), "handover after lost launch reply")
	f.awaitPhase(id, "done")
	_, err = os.Stat(bootFault)
	ck.NoError(err, "the affected child's first boot Open must fail")
	_, err = os.Stat(bindingFault)
	ck.NoError(err, "the affected child's first verification read must fail")
	f.awaitIdle(ordinary)
	f.send(ordinary, "ordinary sibling survives the scoped boot fault")
	up.expectRequest(t, 2)
	ck.StrContains(up.body(2), "ordinary sibling survives the scoped boot fault")
}

func TestCompactionClaudeFaultLostStopReply(t *testing.T) {
	if !claudeCompactionFaultsEnabled() {
		t.Skip("requires the exact Shutdown return fault overlay")
	}
	ck := assert.NewAborting(t)
	ctx, cancel := context.WithTimeout(t.Context(), 75*time.Second)
	defer cancel()
	up := newCaptureUpstream(t)
	mark := filepath.Join(t.TempDir(), "shutdown-reply-dropped")
	f := newManagedCutFixture(t, ctx, up, "C31_TEST_STOP_BARRIER="+mark)
	id, fresh := f.committedCut(up)
	proof, err := os.ReadFile(mark)
	ck.NoError(err, "a real successful Shutdown reply must have been dropped")
	ck.NotEq("", string(proof))
	var binding string
	ck.NoError(f.pool.QueryRow(ctx, `SELECT labels->>'rafiki/daraja-notice-launch' FROM conversations.child WHERE child_id=$1`, id).Scan(&binding))
	ck.NotEq(string(proof), binding)
	ck.False(slices.Contains(fresh.Argv, "--resume"))
	ck.StrContains(up.body(1), "handover before clear")
}

func TestCompactionClaudeManagedOwnerLostDuringDrain(t *testing.T) {
	ck := assert.NewAborting(t)
	ctx, cancel := context.WithTimeout(t.Context(), 70*time.Second)
	defer cancel()
	up := newCaptureUpstream(t)
	up.compactReply(0, "must not be handed over by the old owner")
	gate := up.gate(1)
	release := sync.OnceFunc(func() { close(gate) })
	defer release()
	f := newManagedCutFixture(t, ctx, up)
	id := f.spawn("pins retained on owner change")
	first := waitFakeEvent(t, f.events, "retiring launch", func(e fakeEvent) bool { return e.Event == "launch" })
	f.send(id, "initial owned conversation")
	up.expectRequest(t, 0)
	f.awaitIdle(id)
	f.awaitCapturedPrompt(id, "initial owned conversation")
	f.send(id, "owned request in progress")
	up.expectRequest(t, 1)
	f.compact(first.Pid, "must not be handed over by the old owner")
	f.awaitPhase(id, "draining")
	var launch string
	ck.NoError(f.pool.QueryRow(ctx, `SELECT labels->>'rafiki/daraja-notice-launch' FROM conversations.child WHERE child_id=$1`, id).Scan(&launch))
	foreign := f.daemonID + "-successor"
	tag, err := f.pool.Exec(ctx, `UPDATE conversations.child SET daemon_id=$2,labels=labels||jsonb_build_object('rafiki/daemon',$2::text) WHERE child_id=$1 AND daemon_id=$3`, id, foreign, f.daemonID)
	ck.NoError(err)
	ck.Eq(int64(1), tag.RowsAffected())
	defer func() {
		_, _ = f.pool.Exec(context.Background(), `UPDATE conversations.child SET daemon_id=$2,labels=labels||jsonb_build_object('rafiki/daemon',$2::text) WHERE child_id=$1 AND daemon_id=$3`, id, f.daemonID, foreign)
	}()
	release()
	cutEventually(t, ctx, "old driver observes ownership loss", func() bool {
		return strings.Contains(f.d.stderr.tail(10000), "Claude compaction ownership lost; leaving launch to current owner")
	}, f.d.stderr)
	var owner, after, phase string
	ck.NoError(f.pool.QueryRow(ctx, `SELECT c.daemon_id,c.labels->>'rafiki/daraja-notice-launch',o.phase FROM conversations.child c JOIN conversations.child_compaction o USING(child_id) WHERE c.child_id=$1`, id).Scan(&owner, &after, &phase))
	ck.Eq(foreign, owner)
	ck.Eq(launch, after)
	ck.Eq("draining", phase)
	ck.NoError(syscall.Kill(first.Pid, 0), "stale daemon must not kill the now-foreign exact process")
	for _, ev := range fakeEvents(t, f.events) {
		ck.False(ev.Event == "launch" && ev.Pid != first.Pid, "stale owner started a replacement")
	}
}

func TestCompactionClaudeManagedKillAfterWitnessKeepsReplacement(t *testing.T) {
	ck := assert.NewAborting(t)
	ctx, cancel := context.WithTimeout(t.Context(), 95*time.Second)
	defer cancel()
	up := newCaptureUpstream(t)
	up.compactReply(0, "witness wins over rollback")
	gate := up.gate(1)
	release := sync.OnceFunc(func() { close(gate) })
	defer release()
	block := filepath.Join(t.TempDir(), "done")
	ck.NoError(os.WriteFile(block, nil, 0600))
	f := newManagedCutFixture(t, ctx, up, "C31_TEST_DONE_BLOCK="+block)
	id := f.spawn("pin for witnessed Kill")
	first := waitFakeEvent(t, f.events, "retiring launch", func(e fakeEvent) bool { return e.Event == "launch" })
	f.send(id, "original session")
	up.expectRequest(t, 0)
	f.awaitCapturedPrompt(id, "original session")
	f.awaitIdle(id)
	var old string
	ck.NoError(f.pool.QueryRow(ctx, `SELECT session_id FROM conversations.child WHERE child_id=$1`, id).Scan(&old))
	f.compact(first.Pid, "witness wins over rollback")
	replacement := waitFakeEvent(t, f.events, "replacement launch", func(e fakeEvent) bool { return e.Event == "launch" && e.Pid != first.Pid })
	up.expectRequest(t, 1)
	var op, adopted string
	ck.NoError(f.pool.QueryRow(ctx, `SELECT id,new_session_id FROM conversations.child_compaction WHERE child_id=$1 AND phase='delivering'`, id).Scan(&op, &adopted))
	ck.NotEq(old, adopted)
	tx, err := f.pool.Begin(ctx)
	ck.NoError(err)
	unlock := sync.OnceFunc(func() { _ = tx.Rollback(context.Background()) })
	defer unlock()
	_, err = tx.Exec(ctx, `SELECT id FROM conversations.child_compaction WHERE id=$1 FOR UPDATE`, op)
	ck.NoError(err)
	release()
	cutEventually(t, ctx, "completed hand-over before done commit", func() bool {
		var seen bool
		return f.pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM conversations.conversation_turn t JOIN conversations.conversation_message m ON m.id=t.request_head_id JOIN conversations.conversation k ON t.conversation_id=k.id WHERE k.external_ref=$1 AND t.status='complete' AND m.content::text LIKE '%witness wins over rollback%')`, id).Scan(&seen) == nil && seen
	}, f.d.stderr)
	f.awaitPhase(id, "delivering")
	killed := make(chan error, 1)
	go func() {
		_, err := f.client.Kill(ctx, authorize(f.token, connect.NewRequest(&pb.KillRequest{ChildId: id})))
		killed <- err
	}()
	// Wait for the intent's own lock, not a driver phase CAS. No executor
	// stop is allowed while the durable intent is unable to commit.
	blocker := tx.Conn().PgConn().PID()
	cutEventually(t, ctx, "Kill waiting to persist exact intent", func() bool {
		var blocked bool
		return f.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_stat_activity
		 WHERE datname=current_database() AND query LIKE '%jsonb_build_object(''rafiki/compaction-kill-op''%'
		 AND $1::int=ANY(pg_blocking_pids(pid)))`, int32(blocker)).Scan(&blocked) == nil && blocked
	}, f.d.stderr)
	ck.NoError(syscall.Kill(replacement.Pid, 0), "Kill must not stop a launch before committing intent")
	unlock()
	cutEventually(t, ctx, "Kill reached the exact replacement", func() bool {
		return errors.Is(syscall.Kill(replacement.Pid, 0), syscall.ESRCH)
	}, f.d.stderr)
	ck.NoError(<-killed, "%s", f.d.stderr.tail(6000))
	f.awaitPhase(id, "done")
	var sid, boundary string
	var pending, associated bool
	ck.NoError(f.pool.QueryRow(ctx, `SELECT c.session_id,o.boundary_node_id,k.clear_pending,c.labels ? 'rafiki/compaction-op' FROM conversations.child c JOIN conversations.child_compaction o USING(child_id) JOIN conversations.conversation k ON k.external_ref=c.child_id WHERE c.child_id=$1`, id).Scan(&sid, &boundary, &pending, &associated))
	ck.Eq(adopted, sid)
	ck.NotEq("", boundary)
	ck.False(pending)
	ck.False(associated)
	_, err = f.client.Resume(ctx, authorize(f.token, connect.NewRequest(&pb.ResumeRequest{ChildId: id})))
	ck.NoError(err, "%s", f.d.stderr.tail(6000))
	resumed := waitFakeEvent(t, f.events, "Resume of witnessed session", func(e fakeEvent) bool { return e.Event == "launch" && e.Pid != first.Pid && e.Pid != replacement.Pid })
	ck.Eq(adopted, argvValue(resumed.Argv, "--resume"))
	f.awaitIdle(id)
	f.send(id, "operator after witnessed Kill")
	up.expectRequest(t, 2)
	ck.StrContains(up.body(2), "operator after witnessed Kill")
}

func TestCompactionClaudeFaultLostAdoptionAckDoesNotBlockSibling(t *testing.T) {
	requireCutFaults(t)
	ck := assert.NewAborting(t)
	ctx, cancel := context.WithTimeout(t.Context(), 75*time.Second)
	defer cancel()
	up := newCaptureUpstream(t)
	up.compactReply(0, "hand-over survives lost adoption acknowledgment")
	mark := filepath.Join(t.TempDir(), "adoption")
	f := newManagedCutFixture(t, ctx, up, "C31_TEST_ADOPTION="+mark)
	f.stopExecutor()
	f.executorEnv = append(f.executorEnv, "FAKE_CLAUDE_EARLY_INIT=1")
	f.startExecutor()
	id := f.spawn("cut pins")
	first := waitFakeEvent(t, f.events, "first launch", func(e fakeEvent) bool { return e.Event == "launch" })
	other := f.spawn("sibling pins")
	f.send(id, "old turn")
	up.expectRequest(t, 0)
	f.awaitIdle(id)
	f.awaitCapturedPrompt(id, "old turn")
	// Fault the phase commit as well so a late init or a just-expired HTTP
	// metadata wait cannot obscure which adoption delivered the first prompt.
	deny := pgx.Identifier{"cut_adoption_" + uniqueSuffix()}.Sanitize()
	_, err := f.pool.Exec(ctx, fmt.Sprintf(`ALTER TABLE conversations.child_compaction ADD CONSTRAINT %s CHECK (child_id <> '%s' OR phase <> 'delivering') NOT VALID`, deny, id))
	ck.NoError(err)
	allowDelivery := sync.OnceFunc(func() {
		_, _ = f.pool.Exec(context.Background(), "ALTER TABLE conversations.child_compaction DROP CONSTRAINT "+deny)
	})
	defer allowDelivery()
	f.compact(first.Pid, "hand-over survives lost adoption acknowledgment")
	cutEventually(t, ctx, "adoption DB call reached", func() bool { _, err := os.Stat(mark); return err == nil }, f.d.stderr)
	// Delivering to another child calls compactionHeld, so its real model
	// request must arrive before allowing the paused adoption to proceed.
	siblingCtx, stop := context.WithTimeout(ctx, 950*time.Millisecond)
	defer stop()
	_, err = f.client.Send(siblingCtx, authorize(f.token, connect.NewRequest(&pb.SendRequest{ChildId: other, Mode: pb.SendMode_SEND_MODE_PROMPT,
		Blocks: []*pb.ContentBlock{{Block: &pb.ContentBlock_Text{Text: &pb.TextBlock{Text: "sibling is not blocked by adoption"}}}}})))
	ck.NoError(err)
	for !strings.Contains(up.body(1), "sibling is not blocked by adoption") {
		select {
		case <-siblingCtx.Done():
			t.Fatal("sibling request blocked behind adoption")
		case <-time.After(15 * time.Millisecond):
		}
	}
	up.expectRequest(t, 1)
	ck.NoError(os.WriteFile(mark+".release", nil, 0600))
	cutEventually(t, ctx, "local binding after durable adoption ACK was lost", func() bool { _, err := os.Stat(mark + ".bound"); return err == nil }, f.d.stderr)
	allowDelivery()
	up.expectRequest(t, 2)
	ck.StrContains(up.body(2), "hand-over survives lost adoption acknowledgment")
	_, err = os.Stat(mark + ".lost")
	ck.NoError(err, "real adoption must have committed before masking its acknowledgment")
	f.awaitPhase(id, "done")
}

func TestCompactionClaudeFaultBootConsumedDoneGetFailsThenResume(t *testing.T) {
	requireCutFaults(t)
	ck := assert.NewAborting(t)
	ctx, cancel := context.WithTimeout(t.Context(), 80*time.Second)
	defer cancel()
	up := newCaptureUpstream(t)
	f := newManagedCutFixture(t, ctx, up)
	id, ch := f.committedCut(up)
	_, err := f.client.Kill(ctx, authorize(f.token, connect.NewRequest(&pb.KillRequest{ChildId: id})))
	ck.NoError(err)
	var op, sid string
	ck.NoError(f.pool.QueryRow(ctx, `SELECT o.id,c.session_id FROM conversations.child c JOIN conversations.child_compaction o USING(child_id) WHERE c.child_id=$1`, id).Scan(&op, &sid))
	// Seed the shape left by older candidates. Today's clean consumption must
	// remove these labels; recovery must still handle the older shape safely.
	_, err = f.pool.Exec(ctx, `UPDATE conversations.child SET labels=labels||jsonb_build_object('rafiki/compaction-op',$2::text),status='idle' WHERE child_id=$1`, id, op)
	ck.NoError(err)
	mark := filepath.Join(t.TempDir(), "get")
	f.stopExecutor()
	f.d.stopDaemonNoRemove()
	f.d = restartDaemon(t, f.d, f.daemonID, "C31_TEST_BOOT_GET_OP="+op, "C31_TEST_BOOT_GET_MARK="+mark)
	f.client = f.d.control(t)
	f.startExecutor()
	for _, suffix := range []string{".0", ".1", ".2"} {
		_, err := os.Stat(mark + suffix)
		ck.NoError(err)
	}
	_, err = f.client.Resume(ctx, authorize(f.token, connect.NewRequest(&pb.ResumeRequest{ChildId: id})))
	ck.NoError(err, "%s", f.d.stderr.tail(7000))
	next := waitFakeEvent(t, f.events, "Resume of consumed cut", func(e fakeEvent) bool {
		return e.Event == "launch" && e.Pid != ch.Pid && argvValue(e.Argv, "--resume") == sid
	})
	ck.Eq(sid, argvValue(next.Argv, "--resume"))
	f.awaitIdle(id)
	f.send(id, "ordinary Resume reaches the model after boot read errors")
	up.expectRequest(t, 2)
	ck.StrContains(up.body(2), "ordinary Resume reaches the model")
}

func TestCompactionClaudeFaultWitnessedResumeWarnsOnLaunchFailure(t *testing.T) {
	requireCutFaults(t)
	ck := assert.NewAborting(t)
	ctx, cancel := context.WithTimeout(t.Context(), 75*time.Second)
	defer cancel()
	up := newCaptureUpstream(t)
	up.compactReply(0, "durably witness before stopping exact replacement")
	refuse := filepath.Join(t.TempDir(), "refuse-witness-resume")
	f := newManagedCutFixture(t, ctx, up, "C31_TEST_REFUSE_WITNESS_RESUME="+refuse)
	id := f.spawn("ordinary Resume pins")
	first := waitFakeEvent(t, f.events, "first launch", func(e fakeEvent) bool { return e.Event == "launch" })
	f.send(id, "old session")
	up.expectRequest(t, 0)
	f.awaitIdle(id)
	f.awaitCapturedPrompt(id, "old session")
	f.compact(first.Pid, "durably witness before stopping exact replacement")
	replacement := waitFakeEvent(t, f.events, "fresh candidate", func(e fakeEvent) bool { return e.Event == "launch" && e.Pid != first.Pid })
	up.expectRequest(t, 1)
	cutEventually(t, ctx, "warning naming failed post-proof Resume", func() bool {
		return strings.Contains(f.d.stderr.tail(16000), "Claude cut committed but relaunch failed; use Resume: fixture post-witness launch refusal")
	}, f.d.stderr)
	f.awaitPhase(id, "done")
	_, err := os.Stat(refuse)
	ck.NoError(err)
	ck.True(errors.Is(syscall.Kill(replacement.Pid, 0), syscall.ESRCH))
	var witnessed string
	ck.NoError(f.pool.QueryRow(ctx, `SELECT new_session_id FROM conversations.child_compaction WHERE child_id=$1 AND phase='done'`, id).Scan(&witnessed))
	cutEventually(t, ctx, "ordinary Resume after witnessed relaunch failure", func() bool {
		_, err := f.client.Resume(ctx, authorize(f.token, connect.NewRequest(&pb.ResumeRequest{ChildId: id})))
		if err != nil && strings.Contains(err.Error(), "lifecycle operation already in progress") {
			return false
		}
		ck.NoError(err)
		return true
	}, f.d.stderr)
	next := waitFakeEvent(t, f.events, "Resume with witnessed UUID", func(e fakeEvent) bool { return e.Event == "launch" && e.Pid != first.Pid && e.Pid != replacement.Pid })
	ck.Eq(witnessed, argvValue(next.Argv, "--resume"))
}

func TestCompactionClaudeManagedRefusesTaskSubagent(t *testing.T) {
	ck := assert.NewAborting(t)
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	up := newCaptureUpstream(t)
	const handover = "subagent handover must not replace parent's context"
	up.compactReply(0, handover) // the matching main-thread request must not override Task evidence
	up.compactReply(1, handover)
	const retry = "main thread retries after refused compaction"
	up.compactReply(2, retry)
	f := newManagedCutFixture(t, ctx, up)
	id := f.spawn("parent pin")
	initial := waitFakeEvent(t, f.events, "parent launch", func(e fakeEvent) bool { return e.Event == "launch" })
	f.send(id, "main thread seed")
	up.expectRequest(t, 0)
	f.awaitCapturedPrompt(id, "main thread seed")
	init := waitFakeEvent(t, f.events, "parent init", func(e fakeEvent) bool { return e.Event == "init" })
	key, err := os.ReadFile(filepath.Join(f.events, fmt.Sprintf("mcp-%d", initial.Pid)))
	ck.NoError(err)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, f.d.proxyURL+"/v1/messages", strings.NewReader(`{"model":"claude-haiku-4-5","max_tokens":64,"stream":true,"system":[{"type":"text","text":"x-anthropic-billing-header: cc_version=2.1.316; cc_is_subagent=true;"}],"messages":[{"role":"user","content":"Task branch"}],"tools":[{"name":"mcp__rafiki__compact","input_schema":{"type":"object"}}]}`))
	ck.NoError(err)
	req.Header.Set("Authorization", "Bearer "+string(key))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Rafiki-Session", id)
	req.Header.Set("X-Claude-Code-Session-Id", init.Text)
	resp, err := http.DefaultClient.Do(req)
	ck.NoError(err)
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	ck.NoError(err)
	ck.Eq(http.StatusOK, resp.StatusCode, "%s", body)
	ck.StrContains(string(body), "mcp__rafiki__compact")
	up.expectRequest(t, 1)
	cutEventually(t, ctx, "Task branch tool response committed", func() bool {
		var committed bool
		return f.pool.QueryRow(ctx, `SELECT EXISTS (
			SELECT 1 FROM conversations.conversation c JOIN conversations.conversation_turn t ON t.conversation_id=c.id
			JOIN conversations.conversation_message m ON m.conversation_id=c.id AND m.ordinal=t.response_ordinal
			WHERE starts_with(c.external_ref, $1 || ':') AND t.status='complete' AND t.thread_id IS NOT NULL
			AND strpos(m.content::text,'mcp__rafiki__compact')>0)`, id).Scan(&committed) == nil && committed
	}, f.d.stderr)
	f.compact(initial.Pid, handover)
	var phase, reason string
	cutEventually(t, ctx, "compaction reaches a terminal phase", func() bool {
		return f.pool.QueryRow(ctx, `SELECT phase,coalesce(error,'') FROM conversations.child_compaction WHERE child_id=$1`, id).Scan(&phase, &reason) == nil && (phase == "cancelled" || phase == "failed" || phase == "done" || phase == "relaunching")
	}, f.d.stderr)
	ck.Eq("cancelled", phase)
	ck.Eq("compact acts on the main conversation; a Task subagent cannot call it", reason)
	ck.NoError(syscall.Kill(initial.Pid, 0), "the exact original runner is still live")
	for _, event := range fakeEvents(t, f.events) {
		ck.False(event.Event == "launch" && event.Pid != initial.Pid)
	}
	f.send(id, "/clear")
	waitFakeEvent(t, f.events, "clear after refusal", func(e fakeEvent) bool { return e.Event == "init" && e.Text != init.Text })
	f.send(id, "same runner continues after refusal")
	up.expectRequest(t, 2)
	f.awaitCapturedPrompt(id, "same runner continues after refusal")
	f.compact(initial.Pid, retry)
	up.expectRequest(t, 3)
	f.awaitPhase(id, "done")
	ck.StrContains(up.body(3), retry)
}

// A tool call can queue while its originating capture is still draining. A
// drain timeout must preserve that witness and must not make the row open.
func TestCompactionClaudeManagedRetriesAfterDrainTimeout(t *testing.T) {
	ck := assert.NewAborting(t)
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Second)
	defer cancel()
	up := newCaptureUpstream(t)
	const handover = "retry the exact same handover"
	up.compactReply(1, handover)
	up.compactReply(2, handover)
	gate := up.holdCompletion(1)
	release := sync.OnceFunc(func() { close(gate) })
	defer release()
	f := newManagedCutFixture(t, ctx, up)
	id := f.spawn("parent pin")
	initial := waitFakeEvent(t, f.events, "parent launch", func(e fakeEvent) bool { return e.Event == "launch" })
	f.send(id, "main thread seed")
	up.expectRequest(t, 0)
	f.awaitCapturedPrompt(id, "main thread seed")
	f.send(id, "first tool attempt")
	up.expectRequest(t, 1)
	f.compact(initial.Pid, handover)
	f.awaitPhase(id, "cancelled")
	var reason string
	ck.NoError(f.pool.QueryRow(ctx, `SELECT error FROM conversations.child_compaction WHERE child_id=$1`, id).Scan(&reason))
	ck.StrContains(reason, "capture did not drain")
	ck.NoError(syscall.Kill(initial.Pid, 0), "the original runner survives the timeout")
	release()
	f.awaitCapturedPrompt(id, "first tool attempt")
	f.awaitIdle(id)
	f.send(id, "second tool attempt")
	up.expectRequest(t, 2)
	f.awaitCapturedPrompt(id, "second tool attempt")
	f.compact(initial.Pid, handover)
	up.expectRequest(t, 3)
	f.awaitPhase(id, "done")
	ck.StrContains(up.body(3), handover)
	next := waitFakeEvent(t, f.events, "replacement", func(e fakeEvent) bool { return e.Event == "launch" && e.Pid != initial.Pid })
	init := waitFakeEvent(t, f.events, "replacement init", func(e fakeEvent) bool { return e.Event == "init" && e.Pid == next.Pid })
	f.send(id, "/clear")
	waitFakeEvent(t, f.events, "clear after retry", func(e fakeEvent) bool { return e.Event == "init" && e.Pid == next.Pid && e.Text != init.Text })
}
