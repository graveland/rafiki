// SPDX-License-Identifier: Apache-2.0

package integration_test

import (
	"bytes"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/multigres/testkit/assert"
	"google.golang.org/protobuf/encoding/protojson"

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
