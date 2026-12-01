// SPDX-License-Identifier: Apache-2.0

package integration_test

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/multigres/testkit/assert"
	"google.golang.org/protobuf/encoding/protojson"

	"go.graveland.dev/rafiki/pkg/eventlogdb"
	"go.graveland.dev/rafiki/pkg/executors"
	"go.graveland.dev/rafiki/pkg/executorsdb"
	pb "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/recall"
	"go.graveland.dev/rafiki/pkg/recalldb"
)

func TestMemoryBlockCLIUsesGitConfig(t *testing.T) {
	ck := assert.NewAborting(t)
	ctx := t.Context()
	d := bootDaemonDB(t, "memory-block-"+uniqueSuffix())
	t.Cleanup(func() { d.stopDaemonNoRemove(); _ = os.RemoveAll(d.homeDir) })
	pool, err := pgxpool.New(ctx, os.Getenv("RAFIKI_TEST_DSN"))
	ck.NoError(err)
	t.Cleanup(pool.Close)
	owner, token := createRecallUser(t, pool, "memory-block-"+uniqueSuffix(), false)
	putRecallMemory(t, d.control(t), ctx, token, "projects.demo", "about", "demo hook\nbody stays out of the index")
	cwd := t.TempDir()
	for _, args := range [][]string{{"init", "-q"}, {"config", "rafiki.project", "demo"}} {
		git := exec.CommandContext(ctx, "git", args...)
		git.Dir = cwd
		out, err := git.CombinedOutput()
		ck.NoError(err, "%s", out)
	}
	cmd := cliCmd(t, d, "create", "memory-block", "--cwd", cwd, "--kind", "fundi", "-d", "--no-local-executor", "--model", "anthropic/claude-sonnet-4-5", "-J")
	for _, entry := range cmd.Env {
		const key = "XDG_CONFIG_HOME="
		if dir, ok := strings.CutPrefix(entry, key); ok {
			writeProfileToken(t, dir, token)
		}
	}
	out, err := cmd.Output()
	if exit, ok := err.(*exec.ExitError); ok {
		t.Fatalf("create: %v\n%s", err, exit.Stderr)
	}
	ck.NoError(err)
	var res pb.SpawnResponse
	ck.NoError(protojson.Unmarshal(out, &res), "%s", out)
	ck.NotEq("", res.GetChildId())
	block, found, err := recalldb.New(pool).MemoryBlock(ctx, res.GetChildId())
	ck.NoError(err)
	ck.True(found)
	ck.True(block.Eligible)
	ck.Eq(owner, block.OwnerUserID)
	ck.Eq("demo", block.Project)
	ck.Eq(recall.RuleGitConfig, block.Rule)
	ck.StrContains(block.Body, "projects.demo/about: demo hook")
	ck.NotStrContains(block.Body, "body stays out of the index")
}

func TestIntegration_CLIResumeShowsWarning(t *testing.T) {
	ck := assert.NewAborting(t)
	ctx := t.Context()
	daemonID := nextDaemonID()
	env := append(noRealProviderEnv(), "RAFIKI_EXECUTORS_ENABLED=0", "CLAUDE_BINARY="+buildFakeClaude(t), "FAKE_CLAUDE_DIR="+t.TempDir())
	first := bootDaemonDB(t, daemonID, append(env, "RAFIKI_PROXY_KINDS=claude")...)
	t.Cleanup(func() { first.stopDaemonNoRemove(); _ = os.RemoveAll(first.homeDir) })
	pool, err := pgxpool.New(ctx, os.Getenv("RAFIKI_TEST_DSN"))
	ck.NoError(err)
	t.Cleanup(pool.Close)
	_, token := createRecallUser(t, pool, "memory-resume-"+uniqueSuffix(), false)
	client := first.control(t)
	res, err := client.Spawn(ctx, authorize(token, connect.NewRequest(&pb.SpawnRequest{
		Kind: "claude", Cwd: t.TempDir(), Model: "anthropic/sonnet-latest", NoSession: true,
	})))
	ck.NoError(err)
	id := res.Msg.GetChildId()
	blockStore := recalldb.New(pool)
	block, found, err := blockStore.MemoryBlock(ctx, id)
	ck.NoError(err)
	ck.True(found && block.Eligible && block.Body != "")
	waitForStatus(t, first, id, "idle", 10*time.Second)
	_, err = client.Kill(ctx, authorize(token, connect.NewRequest(&pb.KillRequest{ChildId: id})))
	ck.NoError(err)
	first.stopDaemonNoRemove()
	d := restartDaemon(t, first, daemonID, append(env, "RAFIKI_PROXY_KINDS=none")...)
	client = d.control(t)
	kill := func() {
		_, err := client.Kill(ctx, authorize(token, connect.NewRequest(&pb.KillRequest{ChildId: id})))
		ck.NoError(err)
	}
	runCLI := func(args ...string) (string, string) {
		t.Helper()
		dir := t.TempDir()
		cmd := cliCmdIn(t, d, dir, args...)
		writeProfileToken(t, dir, token)
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		out, err := cmd.Output()
		ck.NoError(err, "%s", stderr.String())
		return string(out), stderr.String()
	}
	const warning = "memory block omitted on relaunch: memory tools are not available in the launch configuration"
	out, stderr := runCLI("resume", id)
	ck.StrContains(out, "resumed "+id)
	ck.NotStrContains(out, warning)
	ck.StrContains(stderr, "warning: resume "+id+": "+warning)
	out, stderr = runCLI("logs", id, "--types", "warning")
	ck.StrContains(out, "warning "+id)
	ck.StrContains(out, warning)
	ck.Eq("", stderr)
	ck.StrContains(d.stderr.tail(8000), warning)
	kill()
	for _, mode := range []string{"-j", "-J"} {
		out, stderr = runCLI("resume", id, mode)
		ck.NotStrContains(stderr, warning)
		var result pb.ResumeResponse
		ck.NoError(protojson.Unmarshal([]byte(out), &result))
		ck.Eq(id, result.GetChildId())
		ck.EqDeep([]string{warning}, result.GetWarnings())
		kill()
	}
	saved, found, err := blockStore.MemoryBlock(ctx, id)
	ck.NoError(err)
	ck.True(found)
	ck.EqDeep(block, saved)
}

func TestIntegration_CLIResumeWithoutMemoryWarning(t *testing.T) {
	ck := assert.NewAborting(t)
	d := bootDaemon(t)
	client := d.control(t)
	id := d.spawnChild(t)
	_, err := client.Kill(t.Context(), connect.NewRequest(&pb.KillRequest{ChildId: id}))
	ck.NoError(err)
	cmd := cliCmd(t, d, "resume", id)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	ck.NoError(err, "%s", stderr.String())
	ck.StrContains(string(out), "resumed "+id)
	ck.NotStrContains(stderr.String(), "memory block omitted on relaunch")
	out, err = cliCmd(t, d, "logs", id, "--types", "warning", "-r").Output()
	ck.NoError(err)
	ck.Eq("", string(out))
}

// Exercise a fresh hosted launch through the executor, not Restart on a live
// daraja. The same executor reconnects after the daemon changes its MCP policy.
func TestMemoryBlockDarajaResumeKeepsStoredEmptyArtifact(t *testing.T) {
	ck := assert.NewAborting(t)
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	dsn := requireExecutorDB(t)
	daemonID := nextDaemonID()
	env := append(noRealProviderEnv(), "RAFIKI_EXECUTORS_ENABLED=1", "RAFIKI_CONTROL_LISTEN=")
	first := bootDaemonDB(t, daemonID, append(env, "RAFIKI_PROXY_KINDS=none")...)
	t.Cleanup(func() { first.stopDaemonNoRemove(); _ = os.RemoveAll(first.homeDir) })
	pool := openPool(t, dsn)
	t.Cleanup(pool.Close)
	owner, token := createRecallUser(t, pool, "memory-daraja-"+uniqueSuffix(), false)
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
	execCmd := exec.Command(cliBinary(), "executor", "serve", "--root", root, "--launch", "claude", "--connect-socket", filepath.Join(first.homeDir, "rafiki", "executor.sock"))
	execCmd.Env = subprocessEnv(
		"HOME="+home, "XDG_RUNTIME_DIR="+home, "XDG_STATE_HOME="+home, "XDG_DATA_HOME="+home, "XDG_CONFIG_HOME="+home,
		"PATH="+bin+string(os.PathListSeparator)+os.Getenv("PATH"), "FAKE_CLAUDE_DIR="+events,
		"FAKE_CLAUDE_TURNS=0", "FAKE_CLAUDE_REJECT_REPLAY=0", "RAFIKI_EXECUTOR_CREDENTIAL="+credential,
	)
	// The test must never reach a real model, even if the shell has provider credentials.
	execCmd.Env = append(execCmd.Env, noRealProviderEnv()...)
	execLogs := &stderrBuf{}
	execCmd.Stderr = execLogs
	ck.NoError(execCmd.Start())
	t.Cleanup(func() { _ = execCmd.Process.Kill(); _ = execCmd.Wait() })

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
	const appendix = "operator appendix for hosted resume"
	client := first.control(t)
	spawned, err := client.Spawn(ctx, authorize(token, connect.NewRequest(&pb.SpawnRequest{
		Kind: "claude", Cwd: root, Model: "anthropic/sonnet-latest", ExecutorSelector: "machine=" + daemonID,
		AppendSystemPrompt: appendix,
	})))
	ck.NoError(err, "%s", first.stderr.tail(4000))
	id := spawned.Msg.GetChildId()
	ck.NotEq("", id)
	spawnClient := client
	firstLive := true
	t.Cleanup(func() {
		if firstLive {
			killChildren(t, spawnClient, id)
		}
	})
	before := waitFakeEvent(t, events, "launch on the executor", func(ev fakeEvent) bool { return ev.Event == "launch" })
	hasMCP := func(ev fakeEvent) bool {
		return slices.ContainsFunc(ev.Argv, func(arg string) bool { return strings.HasPrefix(arg, "--mcp-config=") })
	}
	ck.False(hasMCP(before))
	store := recalldb.New(pool)
	block, found, err := store.MemoryBlock(ctx, id)
	ck.NoError(err)
	ck.True(found)
	ck.False(block.Eligible)
	ck.Eq("", block.Body)
	const laterMemory = "new hook must not reach the hosted resume"
	putRecallMemory(t, client, ctx, token, "user", "resume-check", laterMemory)
	_, err = client.Kill(ctx, authorize(token, connect.NewRequest(&pb.KillRequest{ChildId: id})))
	ck.NoError(err)
	waitForChildStatus(t, client, id, "exited", 10*time.Second)
	firstLive = false
	first.stopDaemonNoRemove()

	second := restartDaemon(t, first, daemonID, append(env, "RAFIKI_PROXY_KINDS=claude")...)
	waitExecutor(second)
	client = second.control(t)
	resumed, err := client.Resume(ctx, authorize(token, connect.NewRequest(&pb.ResumeRequest{ChildId: id})))
	ck.NoError(err, "%s", second.stderr.tail(4000))
	t.Cleanup(func() { killChildren(t, client, id) })
	ck.Eq(id, resumed.Msg.GetChildId())
	ck.Eq(0, len(resumed.Msg.GetWarnings()))
	after := waitFakeEvent(t, events, "relaunch on the executor", func(ev fakeEvent) bool { return ev.Event == "launch" && ev.Pid != before.Pid })
	ck.True(hasMCP(after), "the second host must supply MCP tools")
	path := argvValue(after.Argv, "--append-system-prompt-file")
	ck.NotEq("", path)
	prompt, err := os.ReadFile(path)
	ck.NoError(err)
	ck.StrContains(string(prompt), appendix)
	ck.StrContains(string(prompt), "mcp__rafiki__agent_spawn")
	ck.NotStrContains(string(prompt), "# Memory")
	ck.NotStrContains(string(prompt), laterMemory)
	ck.NotStrContains(string(prompt), "If recall tools")
	saved, found, err := store.MemoryBlock(ctx, id)
	ck.NoError(err)
	ck.True(found)
	ck.EqDeep(block, saved)
	records, err := eventlogdb.New(pool).Read(ctx, id, -1, 1000)
	ck.NoError(err)
	for _, record := range records {
		ck.NotEq("warning", record.Type)
	}
	ck.NotStrContains(second.stderr.tail(8000), "memory block omitted on relaunch")
}
