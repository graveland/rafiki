// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"testing"

	"connectrpc.com/connect"
	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/darajapool"
	"go.graveland.dev/rafiki/pkg/execpool"
	"go.graveland.dev/rafiki/pkg/executorpb"
	"go.graveland.dev/rafiki/pkg/executors"
	"go.graveland.dev/rafiki/pkg/fundi/tools"
	"go.graveland.dev/rafiki/pkg/projectctx"
	"go.graveland.dev/rafiki/pkg/protocol"
)

type darajaFactsPool struct {
	*fakePool
	client    tools.ExecutorClient
	requested []string
}

func (p *darajaFactsPool) ClientFor(executorID string) (tools.ExecutorClient, error) {
	p.requested = append(p.requested, executorID)
	return p.client, nil
}

type darajaFactsClient struct {
	*stubExecutorClient
	facts     projectctx.Facts
	err       error
	requested []string
}

func (c *darajaFactsClient) ProjectFactsForWorkdir(_ context.Context, dir string) (projectctx.Facts, error) {
	c.requested = append(c.requested, dir)
	return c.facts, c.err
}

func TestMemoryBlockDarajaLaunchProjectFacts(t *testing.T) {
	f := memoryBlockFixture(t)
	f.ctrl.proxyURL = "http://127.0.0.1:1"
	t.Setenv("RAFIKI_URL", "")
	t.Setenv("RAFIKI_PROXY_KINDS", "claude")
	// Drive the real runner path up to launch. Omit the launch registry so
	// the final launch fails without ever starting a process.
	f.ctrl.execPoolConn = execpool.New(nil)
	f.ctrl.darajaPool = darajapool.New(nil)
	f.ctrl.darajaReg = nil
	putSpawnMemory(t, f, "user", "user hook")
	putSpawnMemory(t, f, "projects.demo", "project hook")
	const cwd = "/remote/child/workdir"
	const diagnostic = "project lookup failed: no executor could read the working directory"
	for _, tc := range []struct {
		name, responseCwd string
		rpcErr            error
		wantProject       bool
	}{
		{name: "valid workdir", responseCwd: cwd, wantProject: true},
		{name: "old executor ignores workdir"},
		{name: "old executor rejects workdir", rpcErr: connect.NewError(connect.CodeNotFound, errors.New("unknown workspace: private detail"))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ck := assert.NewAborting(t)
			const launchID = "launch-executor"
			client := &darajaFactsClient{facts: projectctx.Facts{Cwd: tc.responseCwd, GitConfigProject: "demo"}, err: tc.rpcErr}
			pool := &darajaFactsPool{fakePool: &fakePool{live: []execpool.LiveExecutor{
				{Executor: executors.Executor{ID: "other-executor", Enabled: true, OwnerUserID: f.owner}},
				{Executor: executors.Executor{ID: launchID, Enabled: true, OwnerUserID: f.owner}, Describe: &executorpb.DescribeResponse{LaunchKinds: []string{"claude"}}},
			}}, client: client}
			f.ctrl.execPool = pool
			childID := uniqueForkName("daraja-facts")
			var attempt spawnMemoryAttempt
			// Inspect the artifact before compensating for the refused launch.
			defer func() { attempt.discard(t.Context()) }()
			_, err := f.ctrl.claudeRunnerWithContext(t.Context(), protocol.SpawnRequest{
				Kind: protocol.KindClaude, Cwd: cwd, Executors: []string{"all"},
			}, childID, "", f.owner, nil, &attempt)
			ck.NotNil(err)
			ck.StrContains(err.Error(), "Launch requires ExecPool, Pool and Registry")
			ck.Eq(childID, attempt.childID)
			ck.NotEq("", attempt.insertion)
			ck.Eq(0, len(pool.provisionCalls()))
			ck.EqDeep([]string{launchID}, pool.requested)
			ck.EqDeep([]string{cwd}, client.requested)
			block := readSpawnMemoryBlock(t, f, childID)
			ck.StrContains(block.Body, "user hook")
			if tc.wantProject {
				ck.Eq("demo", block.Project)
				ck.StrContains(block.Body, "project hook")
				ck.NotStrContains(block.Body, "project lookup failed")
			} else {
				ck.Eq("", block.Project)
				ck.StrContains(block.Body, "Project: none (user memories only).\n"+diagnostic)
				ck.NotStrContains(block.Body, "project hook")
				ck.NotStrContains(block.Body, "private detail")
			}
		})
	}
}
