// SPDX-License-Identifier: Apache-2.0

package integration_test

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/internal/launchevidence"
	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/executors"
	"go.graveland.dev/rafiki/pkg/executorsdb"
	pb "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/rpcreason"
)

// Real daemon, executor, Daraja, and OS-owned Claude stand-in. Restarting the
// executor after a normal reap loses its memory of a removed record: absence
// must not become proof even though the old model is still the recorded one.
func TestDarajaModelUnknownAfterRestartThenFreshResume(t *testing.T) {
	ck := assert.NewAborting(t)
	ctx, cancel := context.WithTimeout(t.Context(), 110*time.Second)
	defer cancel()
	dsn := requireExecutorDB(t)
	daemonID := nextDaemonID()
	env := append(noRealProviderEnv(), "RAFIKI_EXECUTORS_ENABLED=1", "RAFIKI_CONTROL_LISTEN=")
	first := bootDaemonDB(t, daemonID, append(env, "RAFIKI_PROXY_KINDS=none")...)
	t.Cleanup(func() { first.stopDaemonNoRemove(); _ = os.RemoveAll(first.homeDir) })
	pool := openPool(t, dsn)
	t.Cleanup(pool.Close)
	owner, token := createRecallUser(t, pool, "exact-model-"+uniqueSuffix(), false)
	execStore := executorsdb.NewPostgresStore(pool)
	root, home, events := t.TempDir(), t.TempDir(), t.TempDir()
	bin := t.TempDir()
	ck.NoError(os.Symlink(buildFakeClaude(t), filepath.Join(bin, "claude")))
	executor, credential, err := execStore.Create(ctx, executors.NewToken{
		Labels:      map[string]string{"machine": daemonID},
		OwnerUserID: owner, WorkspaceMode: "pinned", Isolation: "none",
	})
	ck.NoError(err)
	t.Cleanup(func() { _ = execStore.Delete(context.Background(), executor.ID) })
	execLogs := &stderrBuf{}
	startExecutor := func(d *daemon) func() {
		execCmd := exec.Command(cliBinary(), "executor", "serve", "--root", root, "--launch", "claude", "--connect-socket", filepath.Join(d.homeDir, "rafiki", "executor.sock"))
		execCmd.Env = subprocessEnv(
			"HOME="+home, "XDG_RUNTIME_DIR="+home, "XDG_STATE_HOME="+home, "XDG_DATA_HOME="+home, "XDG_CONFIG_HOME="+home,
			"PATH="+bin+string(os.PathListSeparator)+os.Getenv("PATH"), "FAKE_CLAUDE_DIR="+events,
			"FAKE_CLAUDE_TURNS=0", "FAKE_CLAUDE_REJECT_REPLAY=0", "RAFIKI_EXECUTOR_CREDENTIAL="+credential,
		)
		// The test must never reach a real model, even if the shell has provider credentials.
		execCmd.Env = append(execCmd.Env, noRealProviderEnv()...)
		execCmd.Stderr = execLogs
		ck.NoError(execCmd.Start())
		stop := sync.OnceFunc(func() { _ = execCmd.Process.Kill(); _ = execCmd.Wait() })
		t.Cleanup(stop)
		return stop
	}
	stopExecutor := startExecutor(first)

	waitExecutor := func(d *daemon) {
		t.Helper()
		deadline := time.Now().Add(15 * time.Second)
		for time.Now().Before(deadline) {
			resp, err := d.control(t).ListExecutors(ctx, authorize(token, connect.NewRequest(&pb.ListExecutorsRequest{Kind: "claude"})))
			if err == nil {
				for _, row := range resp.Msg.GetRows() {
					if row.GetId() == executor.ID && row.GetConnected() && slices.Contains(row.GetLaunchKinds(), "claude") {
						return
					}
				}
			}
			time.Sleep(50 * time.Millisecond)
		}
		t.Fatalf("executor never became live:\n%s\ndaemon:\n%s", execLogs.tail(4000), d.stderr.tail(4000))
	}
	waitExecutor(first)

	client := first.control(t)
	spawn, err := client.Spawn(ctx, authorize(token, connect.NewRequest(&pb.SpawnRequest{
		Kind: "claude", Cwd: root, Model: "anthropic/claude-opus-4-6", ExecutorSelector: "machine=" + daemonID,
	})))
	ck.NoError(err, "spawn: %s", first.stderr.tail(4000))
	id := spawn.Msg.GetChildId()
	firstLaunch := waitFakeEvent(t, events, "first hosted launch", func(ev fakeEvent) bool { return ev.Event == "launch" })
	send := func(ctx context.Context, text string) error {
		_, err := client.Send(ctx, authorize(token, connect.NewRequest(&pb.SendRequest{ChildId: id, Mode: pb.SendMode_SEND_MODE_PROMPT, Blocks: []*pb.ContentBlock{{Block: &pb.ContentBlock_Text{Text: &pb.TextBlock{Text: text}}}}})))
		return err
	}
	err = send(ctx, "establish exact session")
	ck.NoError(err)
	session := "fake-session-" + strconv.Itoa(firstLaunch.Pid)
	waitForChildSessionID(t, client, id, session, 15*time.Second)
	state := func() (launch, model string) {
		t.Helper()
		row, err := client.GetChild(ctx, authorize(token, connect.NewRequest(&pb.GetChildRequest{ChildId: id})))
		ck.NoError(err)
		return row.Msg.GetChild().GetLabels()[childstore.DarajaLaunchLabel], row.Msg.GetChild().GetModel()
	}
	old, _ := state()
	ck.NotEq("", old)
	kill := func() error {
		_, err := client.Kill(ctx, authorize(token, connect.NewRequest(&pb.KillRequest{ChildId: id})))
		return err
	}
	ck.NoError(kill())
	first.stopDaemonNoRemove()
	model := func(callCtx context.Context) error { return send(callCtx, "/model claude-sonnet-4-6") }
	const proxyOff = "RAFIKI_PROXY_KINDS=none"
	second := restartDaemon(t, first, daemonID, append(env, proxyOff)...)
	waitExecutor(second)
	client = second.control(t)
	ck.NoError(model(ctx), "current proof survives daemon-only restart (no wrapper)")
	recovered := waitFakeEvent(t, events, "guarded relaunch after daemon restart", func(ev fakeEvent) bool { return ev.Event == "launch" && ev.Pid != firstLaunch.Pid })
	ck.Eq(session, argvValue(recovered.Argv, "--resume"))
	known, oldModel := state()
	ck.NotEq(old, known)
	record := (launchevidence.Key{ChildID: id, LaunchID: known}).Path(filepath.Join(home, "rafiki", "claude-launches"))
	evidence, err := launchevidence.Read(record)
	ck.NoError(err, "replacement must have recorded its actual process before Kill")
	ck.Eq(recovered.Pid, evidence.PID)
	ck.NoError(kill())
	// Wrapper Kill can return before Admin collects the terminal byte and
	// removes the file. If we crash the supervisor in that gap, its successor
	// can legitimately recover the surviving evidence instead of saying UNKNOWN.
	retireCtx, cancelRetire := context.WithTimeout(ctx, 10*time.Second)
	defer cancelRetire()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		_, err := os.Stat(record)
		if errors.Is(err, fs.ErrNotExist) {
			break
		}
		ck.NoError(err)
		select {
		case <-retireCtx.Done():
			t.Fatalf("executor did not retire launch %s before restart:\n%s", known, execLogs.tail(4000))
		case <-ticker.C:
		}
	}
	second.stopDaemonNoRemove()
	stopExecutor()
	third := restartDaemon(t, second, daemonID, append(env, proxyOff)...)
	startExecutor(third)
	waitExecutor(third)
	client = third.control(t)
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		_, _ = client.Kill(cleanup, authorize(token, connect.NewRequest(&pb.KillRequest{ChildId: id})))
	})
	deadline, stop := context.WithTimeout(ctx, 25*time.Second)
	err = model(deadline)
	stop()
	ck.Require().True(err != nil, "missing proof allowed model replacement")
	ck.StrContains(err.Error(), "UNKNOWN")
	launch, stored := state()
	ck.Eq(known, launch)
	ck.Eq(oldModel, stored)
	err = kill()
	ck.Require().True(err != nil, "unwrapped Kill succeeded without a confirmed stop")
	ck.StrContains(err.Error(), "stop was not confirmed")
	ck.Eq("exited_stop_unconfirmed", rpcreason.Reason(err))
	_, err = client.Resume(ctx, authorize(token, connect.NewRequest(&pb.ResumeRequest{ChildId: id})))
	ck.NoError(err)
	fresh := waitFakeEvent(t, events, "ordinary resume", func(ev fakeEvent) bool {
		return ev.Event == "launch" && ev.Pid != firstLaunch.Pid && ev.Pid != recovered.Pid
	})
	ck.Eq(session, argvValue(fresh.Argv, "--resume"))
	launch, _ = state()
	ck.NotEq(known, launch)
	ck.NotEq("", launch)
	ck.NoError(model(ctx), "exact stop and immediate relaunch")
	changed := waitFakeEvent(t, events, "guarded model switch", func(ev fakeEvent) bool {
		return ev.Event == "launch" && ev.Pid != firstLaunch.Pid && ev.Pid != recovered.Pid && ev.Pid != fresh.Pid
	})
	ck.Eq(session, argvValue(changed.Argv, "--resume"))
	ck.Eq("claude-sonnet-4-6", argvValue(changed.Argv, "--model"))
	final, _ := state()
	ck.NotEq(launch, final)
	ck.NoError(kill())
}
