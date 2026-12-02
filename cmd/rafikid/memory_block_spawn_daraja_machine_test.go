// SPDX-License-Identifier: Apache-2.0

package main

import (
	"testing"

	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/darajapool"
	"go.graveland.dev/rafiki/pkg/execpool"
	"go.graveland.dev/rafiki/pkg/executorpb"
	"go.graveland.dev/rafiki/pkg/executors"
	"go.graveland.dev/rafiki/pkg/projectctx"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/recall"
)

func TestMemoryBlockDarajaMapsAdmittedMachineAndResolvedWorkdir(t *testing.T) {
	f := memoryBlockFixture(t)
	ck := assert.NewAborting(t)
	t.Setenv("RAFIKI_URL", "")
	t.Setenv("RAFIKI_PROXY_KINDS", "claude")
	f.ctrl.proxyURL = "http://127.0.0.1:1"
	f.ctrl.execPoolConn = execpool.New(nil)
	f.ctrl.darajaPool = darajapool.New(nil) // stop at the launch seam, after the artifact is saved
	const launchID = "launch-executor"
	const machine = "bound-machine"
	const requested = "/remote/alias"
	const resolved = "/native/workdir/sub"
	_, err := f.pool.Exec(t.Context(), `INSERT INTO conversations.memory(owner_user_id,path,name,body,meta) VALUES
 ($1,'projects.admitted','identity','anchor','{"dirs":["bound-machine:/native/workdir"]}'),
 ($1,'projects.wildcard','identity','anchor','{"dirs":["*:/native/workdir"]}'),
 ($1,'projects.peer','identity','anchor','{"dirs":["untrusted-peer:/native/workdir/sub"]}'),
 ($1,'projects.id','identity','anchor','{"dirs":["launch-executor:/native/workdir/sub"]}'),
 ($1,'projects.requested','identity','anchor','{"dirs":["*:/remote/alias"]}')`, f.owner)
	ck.NoError(err)
	for _, tc := range []struct{ name, label, want string }{{"label", machine, "admitted"}, {"no label", "", "wildcard"}} {
		t.Run(tc.name, func(t *testing.T) {
			ck := assert.NewAborting(t)
			client := &darajaFactsClient{facts: projectctx.Facts{Cwd: resolved, MachineName: "untrusted-peer"}}
			pool := &darajaFactsPool{fakePool: &fakePool{live: []execpool.LiveExecutor{
				{Executor: executors.Executor{ID: "unrelated", Enabled: true, OwnerUserID: f.owner, Labels: map[string]string{"machine": "untrusted-peer"}}},
				{Executor: executors.Executor{ID: launchID, Enabled: true, OwnerUserID: f.owner, Labels: map[string]string{"machine": tc.label}}, Describe: &executorpb.DescribeResponse{LaunchKinds: []string{"claude"}}},
			}}, client: client}
			f.ctrl.execPool = pool
			id := uniqueForkName("daraja-machine")
			_, err := f.ctrl.claudeRunnerWithContext(t.Context(), protocol.SpawnRequest{Kind: protocol.KindClaude, Cwd: requested, Executors: []string{"all"}}, id, "", f.owner, nil, nil)
			ck.ErrorContains(err, "Launch requires ExecPool, Pool and Registry")
			ck.EqDeep([]string{launchID}, pool.requested)
			ck.EqDeep([]string{requested}, client.requested)
			ck.Empty(pool.provisionCalls())
			rendered := readSpawnMemoryBlock(t, f, id)
			ck.Eq(tc.want, rendered.Project)
			ck.Eq(recall.RuleDirMapping, rendered.Rule)
		})
	}
}
