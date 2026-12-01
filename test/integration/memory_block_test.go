// SPDX-License-Identifier: Apache-2.0

package integration_test

import (
	"os"
	"os/exec"
	"strings"

	"testing"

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
