// SPDX-License-Identifier: Apache-2.0

package main

import (
	"errors"
	"strings"
	"testing"

	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/execpool"
	pb "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/projectctx"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/providers"
	"go.graveland.dev/rafiki/pkg/recall"
	"go.graveland.dev/rafiki/pkg/sandbox"
	"go.graveland.dev/rafiki/pkg/users"
)

func TestMemoryBlockForkFitIncludesDestinationInstructions(t *testing.T) {
	f := memoryBlockFixture(t)
	ck := assert.NewAborting(t)
	ctx := t.Context()
	source := uniqueForkName("fork-fit")
	f.forkableChild(t, source, "", source, f.owner, 1)
	var err error
	f.ctrl.providers, err = providers.Parse([]byte(`default_provider = "anthropic"
[providers.anthropic]
kind = "anthropic"
api_key_env = "ANTHROPIC_API_KEY"
[providers.anthropic.models.claude-sonnet-4-5]
id = "claude-sonnet-4-5"
context_window = 4096
`))
	ck.NoError(err)
	input := int64(3000)
	_, err = eventLogStore(f.pool).Append(ctx, source, &pb.Event{Payload: &pb.Event_TurnEnd{TurnEnd: &pb.TurnEnd{Usage: &pb.Usage{InputTokens: &input}}}})
	ck.NoError(err)
	_, err = f.pool.Exec(ctx, `INSERT INTO conversations.memory(owner_user_id,path,name,body) VALUES($1,'projects.demo.auto-load','dest',$2)`, f.owner, strings.Repeat("destination instructions\n", 260))
	ck.NoError(err)
	req := protocol.SpawnRequest{Kind: protocol.KindFundi, Model: forkTestModel, Cwd: memoryBlockRepo(t), ForkFrom: &protocol.ForkFrom{ChildID: source}}
	_, err = f.ctrl.Spawn(ctx, req, users.Identity{UserID: f.owner})
	ck.ErrorContains(err, "source ~3000 tokens after replacing its memory block + destination memory")
	ck.ErrorContains(err, "> 4096 tokens")
	assertMemoryArtifactCount(t, f, 0)
	ck.Eq(0, len(f.ctrl.cm.LiveIDs()))
	ck.Eq(0, len(f.ctrl.st.List()))
	// Source alone and the directions fit; the gate must not over-refuse when
	// instructions are disabled for a new launch.
	f.ctrl.disableMemoryAutoload = true
	child, err := f.ctrl.Spawn(ctx, req, users.Identity{UserID: f.owner})
	ck.NoError(err)
	ck.NotStrContains(readSpawnMemoryBlock(t, f, child.ChildID).Body, "destination instructions")
}

func TestMemoryBlockForkFitBeforeProvision(t *testing.T) {
	for _, tc := range []struct {
		name                                     string
		haveUsage, disable, noTools, projectOnly bool
		remote                                   bool
		rejectEarly                              bool
	}{
		{name: "sandbox published user proves overflow", haveUsage: true, rejectEarly: true},
		{name: "remote published user proves overflow", haveUsage: true, rejectEarly: true, remote: true},
		{name: "missing usage fails open"},
		{name: "disabled autoload", haveUsage: true, disable: true},
		{name: "last flag removes tools", haveUsage: true, noTools: true},
		{name: "project needs facts", haveUsage: true, projectOnly: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ck := assert.NewAborting(t)
			f := memoryBlockFixture(t)
			ctx := t.Context()
			source := uniqueForkName("sandbox-source")
			f.forkableChild(t, source, "", source, f.owner, 1)
			var err error
			f.ctrl.providers, err = providers.Parse([]byte(`default_provider = "anthropic"
[providers.anthropic]
kind = "anthropic"
api_key_env = "ANTHROPIC_API_KEY"
[providers.anthropic.models.claude-sonnet-4-5]
id = "claude-sonnet-4-5"
context_window = 4096
`))
			ck.NoError(err)
			if tc.haveUsage {
				input := int64(3000)
				_, err = eventLogStore(f.pool).Append(ctx, source, &pb.Event{Payload: &pb.Event_TurnEnd{TurnEnd: &pb.TurnEnd{Usage: &pb.Usage{InputTokens: &input}}}})
				ck.NoError(err)
			}
			path := "user.auto-load"
			if tc.projectOnly {
				path = "projects.demo.auto-load"
			}
			_, err = f.pool.Exec(ctx, `INSERT INTO conversations.memory(owner_user_id,path,name,body) VALUES($1,$2,'dest',$3)`, f.owner, path, strings.Repeat("instruction token bytes\n", 260))
			ck.NoError(err)
			env := newSandboxEnv(t)
			env.pool.live = []execpool.LiveExecutor{sandboxLauncher("launcher", "box", f.owner), spawnedExecutor("exec-created", f.owner)}
			f.ctrl.execPool = env.pool
			f.ctrl.execStore = env.exec
			f.ctrl.sandboxStore = env.store
			f.ctrl.sandboxCfg = env.ctrl.sandboxCfg
			f.ctrl.disableMemoryAutoload = tc.disable
			provisionCalls := 0
			f.ctrl.sandboxEngine = func(id string) *sandbox.Engine {
				provisionCalls++
				// Record entry into sandbox creation without a real container.
				// Only the project-dependent case needs a successful fake create.
				return env.ctrl.sandboxEngine(id)
			}
			env.docker.createFail = !tc.projectOnly
			var sandboxFacts *countingMemoryFactsClient
			if tc.projectOnly {
				exec := &fakeExec{id: "exec-created"}
				binder := newFakeBinder(exec)
				sandboxFacts = &countingMemoryFactsClient{fakeExec: exec, facts: projectctx.Facts{Cwd: "/actual-sandbox", GitConfigProject: "demo"}}
				binder.clientOverride = sandboxFacts
				f.ctrl.binderForOverride = func(protocol.SpawnRequest, executorOwner) executorBinder { return binder }
			}
			req := protocol.SpawnRequest{Kind: protocol.KindFundi, Model: forkTestModel, Cwd: memoryBlockRepo(t), ForkFrom: &protocol.ForkFrom{ChildID: source}, Sandbox: spawnBlockSpec()}
			var remoteBinder *fakeBinder
			binderCalls := 0
			if tc.remote {
				req.Sandbox = nil
				req.Cwd = "/workspace/only-on-executor"
				const remoteID = "exec-created"
				req.ExecutorRef = remoteID
				remoteBinder = newFakeBinder(&fakeExec{id: remoteID})
				f.ctrl.binderForOverride = func(protocol.SpawnRequest, executorOwner) executorBinder {
					binderCalls++
					return remoteBinder
				}
			}
			if tc.noTools {
				req.ExtraArgs = []string{"--tools=task_list"}
			}
			_, err = f.ctrl.Spawn(ctx, req, users.Identity{UserID: f.owner})
			ck.Error(err)
			if tc.rejectEarly {
				ck.ErrorIs(err, errMemoryForkOverflow)
				ck.ErrorContains(err, "at least destination memory")
				ck.Eq(0, provisionCalls, "never reach the container engine")
				if tc.remote {
					ck.Eq(0, binderCalls, "never build a remote workspace binder")
					ck.Eq(0, remoteBinder.provisions, "never provision a remote workspace")
				}
			} else if tc.projectOnly {
				ck.ErrorIs(err, errMemoryForkOverflow)
				ck.NotStrContains(err.Error(), "at least")
				ck.Eq(1, sandboxFacts.reads, "only after workspace provisioning")
				ck.True(provisionCalls > 0, "project-dependent overflow reaches sandbox creation")
				live, e := env.store.ListAllLive(ctx)
				ck.NoError(e)
				ck.Empty(live, "late refusal rolls back the sandbox")
			} else {
				ck.False(errors.Is(err, errMemoryForkOverflow), "no provable early overflow: %v", err)
				ck.True(provisionCalls > 0, "should reach sandbox creation: %v", err)
			}
			assertMemoryArtifactCount(t, f, 0)
			ck.Empty(f.ctrl.st.List())
			ck.Empty(f.ctrl.cm.LiveIDs())
			var durable int
			ck.NoError(f.pool.QueryRow(ctx, `SELECT count(*) FROM conversations.child WHERE child_id<>$1`, source).Scan(&durable))
			ck.Eq(0, durable, "no destination child row persisted")
		})
	}
}

func TestMemoryBlockForkFitComparableWitness(t *testing.T) {
	for _, tc := range []struct {
		name, boundary                     string
		history                            int64
		artifact, disable, noTools, claude bool
	}{
		{name: "source artifact replaced", history: 3900, artifact: true},
		{name: "clear invalidates usage", history: 3900, boundary: "clear"},
		{name: "compaction invalidates usage", history: 3900, boundary: "manual"},
		{name: "cross kind unavailable", history: 3900, claude: true},
		{name: "history alone oversized", history: 5000},
		{name: "disabled memory", history: 4050, disable: true},
		{name: "no memory tools", history: 4050, noTools: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := memoryBlockFixture(t)
			ck := assert.NewAborting(t)
			ctx := t.Context()
			src := uniqueForkName("fork-fit-replace")
			f.forkableChild(t, src, "", src, f.owner, 1)
			var err error
			f.ctrl.providers, err = providers.Parse([]byte(`default_provider="anthropic"
[providers.anthropic]
kind="anthropic"
api_key_env="ANTHROPIC_API_KEY"
[providers.anthropic.models.claude-sonnet-4-5]
id="claude-sonnet-4-5"
context_window=4096
`))
			ck.NoError(err)
			if tc.claude {
				_, err = f.pool.Exec(ctx, `UPDATE conversations.child SET kind='claude' WHERE child_id=$1`, src)
				ck.NoError(err)
			}
			_, err = f.pool.Exec(ctx, `INSERT INTO conversations.memory(owner_user_id,path,name,body) VALUES($1,'user.auto-load','dest',$2)`, f.owner, strings.Repeat("instruction token bytes\n", 260))
			ck.NoError(err)
			req := protocol.SpawnRequest{Kind: protocol.KindFundi, Model: forkTestModel, Cwd: memoryBlockRepo(t), ForkFrom: &protocol.ForkFrom{ChildID: src}}
			if tc.artifact {
				body, err := f.ctrl.spawnMemoryBlock(ctx, req, src, f.owner, true, true, false, localProjectFacts(req.Cwd))
				ck.NoError(err)
				ck.True(tc.history+int64(len(body)/4) > 4096, "fixture needs enough memory to expose double counting")
			}
			log := eventLogStore(f.pool)
			_, err = log.Append(ctx, src, &pb.Event{Payload: &pb.Event_TurnEnd{TurnEnd: &pb.TurnEnd{Usage: &pb.Usage{InputTokens: &tc.history}}}})
			ck.NoError(err)
			if tc.boundary != "" {
				_, err = log.Append(ctx, src, &pb.Event{Payload: &pb.Event_CompactionBoundary{CompactionBoundary: &pb.CompactionBoundary{Trigger: tc.boundary}}})
				ck.NoError(err)
			}
			f.ctrl.disableMemoryAutoload = tc.disable
			if tc.noTools {
				req.NoBuiltinTools = true
			}
			if tc.claude {
				// The fork's Claude history borrowing uses a separate capture fixture;
				// test the real durable kind/event lookup after source authorization.
				row, err := f.ctrl.forkSource(ctx, src)
				ck.NoError(err)
				ck.Eq(protocol.KindClaude, row.Kind)
				witness := f.ctrl.forkMemoryFitContext(ctx, req, src, f.owner)
				ck.Nil(witness.Value(memoryForkFitKey{}))
				return
			}
			launched, err := f.ctrl.Spawn(ctx, req, users.Identity{UserID: f.owner})
			ck.NoError(err)
			b := readSpawnMemoryBlock(t, f, launched.ChildID)
			if tc.disable || tc.noTools {
				ck.NotStrContains(b.Body, "instruction token bytes")
			} else {
				ck.StrContains(b.Body, "instruction token bytes")
			}
			if tc.artifact {
				ck.Eq(recall.RuleGitConfig, b.Rule)
			}
		})
	}
}
