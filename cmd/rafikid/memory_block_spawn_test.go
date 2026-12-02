// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/eventlog"
	"go.graveland.dev/rafiki/pkg/execpool"
	"go.graveland.dev/rafiki/pkg/executorpb"
	"go.graveland.dev/rafiki/pkg/executorpb/executorpbconnect"
	"go.graveland.dev/rafiki/pkg/executors"
	"go.graveland.dev/rafiki/pkg/fundi"
	"go.graveland.dev/rafiki/pkg/projectctx"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/providers"
	"go.graveland.dev/rafiki/pkg/recall"
	"go.graveland.dev/rafiki/pkg/users"
)

func memoryBlockRepo(t *testing.T) string {
	t.Helper()
	cwd := t.TempDir()
	for _, args := range [][]string{{"init", "-q"}, {"config", "rafiki.project", "demo"}} {
		cmd := exec.CommandContext(t.Context(), "git", args...)
		cmd.Dir = cwd
		out, err := cmd.CombinedOutput()
		assert.NewAborting(t).NoError(err, "%s", out)
	}
	return cwd
}

func memoryBlockFixture(t *testing.T) *forkFixture {
	t.Helper()
	f := newForkFixture(t)
	f.ctrl.recall = buildRecallRuntime(f.pool, nil, nil, nil, recallCaps{})
	return f
}

func putSpawnMemory(t *testing.T, f *forkFixture, path, body string) {
	t.Helper()
	actor := recall.Actor{Kind: recall.ActorHuman, OwnerUserID: f.owner}
	_, err := f.ctrl.recall.st.PutMemory(recall.WithActor(t.Context(), actor), f.owner, recall.Memory{Path: path, Name: "about", Body: body}, recall.PutOpts{})
	assert.NewAborting(t).NoError(err)
}

func readSpawnMemoryBlock(t *testing.T, f *forkFixture, id string) recall.MemoryBlock {
	t.Helper()
	ck := assert.NewAborting(t)
	block, found, err := f.ctrl.recall.render.MemoryBlock(t.Context(), id)
	ck.NoError(err)
	ck.True(found)
	digest := sha256.Sum256([]byte(block.Body))
	ck.EqDeep(digest[:], block.Digest)
	return block
}

func TestMemoryBlockSpawnEligibilityAndResume(t *testing.T) {
	f := memoryBlockFixture(t)
	f.ctrl.evlog = eventlog.NewMemory()
	ck := assert.NewAborting(t)
	ctx := t.Context()
	owner := users.Identity{UserID: f.owner}
	putSpawnMemory(t, f, "projects.demo", "old demo hook")

	requests := make(chan string, 8)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct{ System []struct{ Text string } }
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		var system strings.Builder
		for _, section := range req.System {
			system.WriteString(section.Text)
		}
		select {
		case requests <- system.String():
		case <-r.Context().Done():
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_memory\",\"type\":\"message\",\"role\":\"assistant\",\"model\":\"claude-sonnet-4-5\",\"content\":[],\"usage\":{\"input_tokens\":1,\"output_tokens\":1}}}\n\nevent: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":1}}\n\nevent: message_stop\ndata: {\"type\":\"message_stop\"}\n\n")
	}))
	t.Cleanup(srv.Close)
	f.ctrl.providers = providers.Default()
	p := f.ctrl.providers.Providers["anthropic"]
	p.BaseURL, p.APIKeyEnv, p.Fallback = srv.URL, "", nil
	f.ctrl.providers.Providers["anthropic"] = p

	checkPrompt := func(t *testing.T, id, want string, legacyRecall bool) {
		t.Helper()
		ck := assert.NewAborting(t)
		ck.NoError(f.ctrl.Send(id, json.RawMessage(`{"type":"prompt","message":"test prompt"}`)))
		select {
		case system := <-requests:
			if want != "" {
				ck.StrContains(system, "caller appendix\n\n"+want)
				ck.Eq(1, strings.Count(system, "# Memory\n"))
				ck.NotStrContains(system, "## Recall\n")
			} else {
				ck.NotStrContains(system, "# Memory\n")
				ck.StrContains(system, "caller appendix")
				ck.Eq(legacyRecall, strings.Contains(system, "## Recall\n"))
			}
		case <-time.After(5 * time.Second):
			t.Fatal("no model request")
		}
	}
	kill := func(t *testing.T, id string) {
		t.Helper()
		ck := assert.NewAborting(t)
		_, err := f.ctrl.Kill(ctx, id, 2*time.Second, time.Second)
		ck.NoError(err)
	}
	req := protocol.SpawnRequest{Kind: protocol.KindFundi, Model: forkTestModel, Cwd: memoryBlockRepo(t), AppendSystemPrompt: "caller appendix"}
	res, err := f.ctrl.Spawn(ctx, req, owner)
	ck.NoError(err)
	block := readSpawnMemoryBlock(t, f, res.ChildID)
	ck.True(block.Eligible)
	ck.Eq("demo", block.Project)
	ck.Eq(recall.RuleGitConfig, block.Rule)
	ck.StrContains(block.Body, "old demo hook")
	ck.StrContains(block.Body, "child."+res.ChildID)
	checkPrompt(t, res.ChildID, block.Body, false)
	kill(t, res.ChildID)
	putSpawnMemory(t, f, "projects.demo", "new demo hook")
	ck.NoError(f.ctrl.st.Update(res.ChildID, func(s *childstore.Session) {
		s.Tools = []string{"memory_get", "recall", "recall_context"}
	}))
	skipped, err := f.ctrl.Resume(ctx, res.ChildID, "")
	ck.NoError(err)
	ck.Eq(1, len(skipped.Warnings))
	ck.StrContains(skipped.Warnings[0], "memory tools are not available")
	checkPrompt(t, res.ChildID, "", false)
	kill(t, res.ChildID)
	ck.NoError(f.ctrl.st.Update(res.ChildID, func(s *childstore.Session) { s.Tools = nil }))

	_, err = f.ctrl.Resume(ctx, res.ChildID, "")
	ck.NoError(err)
	checkPrompt(t, res.ChildID, block.Body, false)
	ck.Eq(block.Body, readSpawnMemoryBlock(t, f, res.ChildID).Body)
	kill(t, res.ChildID)

	for _, tc := range []struct {
		name, tools string
		owner       users.Identity
	}{
		{"without memory_put", "memory_get,recall,recall_context,task_list", owner},
		{"without memory_get", "memory_put,recall,recall_context,task_list", owner},
		{"ownerless", "", users.Identity{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ck := assert.NewAborting(t)
			r := req
			r.Tools = tc.tools
			result, err := f.ctrl.Spawn(ctx, r, tc.owner)
			ck.NoError(err)
			b := readSpawnMemoryBlock(t, f, result.ChildID)
			ck.False(b.Eligible)
			ck.Eq("", b.Body)
			checkPrompt(t, result.ChildID, "", false)
			kill(t, result.ChildID)
			resumed, err := f.ctrl.Resume(ctx, result.ChildID, "")
			ck.NoError(err)
			ck.Eq(0, len(resumed.Warnings))
			checkPrompt(t, result.ChildID, "", false)
			kill(t, result.ChildID)
			ck.NoError(f.ctrl.st.Update(result.ChildID, func(s *childstore.Session) { s.Tools = nil }))
			resumed, err = f.ctrl.RespawnChild(ctx, result.ChildID, "")
			ck.NoError(err)
			ck.Eq(0, len(resumed.Warnings))
			checkPrompt(t, result.ChildID, "", false)
			assertNoRelaunchWarning(t, f.ctrl, result.ChildID)
			ck.EqDeep(b, readSpawnMemoryBlock(t, f, result.ChildID))
			kill(t, result.ChildID)
		})
	}
	// Spawn while unwired, then wire memory before resuming the legacy child.
	runtime := f.ctrl.recall
	f.ctrl.recall = nil
	legacy, err := f.ctrl.Spawn(ctx, req, owner)
	ck.NoError(err)
	checkPrompt(t, legacy.ChildID, "", false)
	kill(t, legacy.ChildID)
	resumed, err := f.ctrl.Resume(ctx, legacy.ChildID, "")
	ck.NoError(err)
	ck.Eq(0, len(resumed.Warnings))
	checkPrompt(t, legacy.ChildID, "", false)
	kill(t, legacy.ChildID)
	f.ctrl.recall = runtime
	_, found, err := runtime.render.MemoryBlock(ctx, legacy.ChildID)
	ck.NoError(err)
	ck.False(found)
	_, err = f.ctrl.Resume(ctx, legacy.ChildID, "")
	ck.NoError(err)
	checkPrompt(t, legacy.ChildID, "", true)
	assertNoRelaunchWarning(t, f.ctrl, legacy.ChildID)
	kill(t, legacy.ChildID)
}

func TestMemoryBlockForkReevaluatesMemory(t *testing.T) {
	f := memoryBlockFixture(t)
	ck := assert.NewAborting(t)
	ctx := t.Context()
	owner := users.Identity{UserID: f.owner}
	source := uniqueForkName("memory-source")
	f.forkableChild(t, source, "", source, f.owner, 1)
	req := protocol.SpawnRequest{Kind: protocol.KindFundi, Cwd: memoryBlockRepo(t), Model: forkTestModel}
	putSpawnMemory(t, f, "projects.demo", "first demo hook")
	_, err := f.ctrl.spawnMemoryBlock(ctx, req, source, f.owner, true, false, false, localProjectFacts(req.Cwd))
	ck.NoError(err)
	putSpawnMemory(t, f, "projects.demo", "new demo hook")
	req.ForkFrom = &protocol.ForkFrom{ChildID: source}
	fork, err := f.ctrl.Spawn(ctx, req, owner)
	ck.NoError(err)
	b := readSpawnMemoryBlock(t, f, fork.ChildID)
	ck.StrContains(b.Body, "new demo hook")
	ck.NotStrContains(b.Body, "first demo hook")
	ck.NotEq(readSpawnMemoryBlock(t, f, source).Body, b.Body)
}

func TestMemoryBlockReadFailureRefusesSpawn(t *testing.T) {
	f := memoryBlockFixture(t)
	ck := assert.NewAborting(t)
	exec := &fakeExec{id: "memory-read-failure"}
	binder := newFakeBinder(exec)
	f.ctrl.binderForOverride = func(protocol.SpawnRequest, executorOwner) executorBinder { return binder }
	f.ctrl.execPool = &fakePool{live: []execpool.LiveExecutor{{Executor: executors.Executor{ID: exec.id, Enabled: true, OwnerUserID: f.owner}}}}
	_, err := f.pool.Exec(t.Context(), `ALTER TABLE conversations.memory RENAME TO unavailable_memory`)
	ck.NoError(err)
	_, err = f.ctrl.Spawn(t.Context(), protocol.SpawnRequest{Kind: protocol.KindFundi, Cwd: memoryBlockRepo(t), Model: forkTestModel}, users.Identity{UserID: f.owner})
	ce, ok := err.(*connectapi.ControllerError)
	ck.True(ok, "expected controller error, got %v", err)
	ck.Eq(protocol.ErrSpawnFailed, ce.Code)
	ck.Eq("memory block: could not render", ce.Message)
	ck.Eq(1, len(binder.releasedWorkspaces()), "the provisioned workspace was actually released")
	assertMemoryArtifactCount(t, f, 0)
	ck.Eq(0, len(f.ctrl.cm.LiveIDs()))
	ck.Eq(0, len(f.ctrl.st.List()))
}

// hungMemoryFacts never answers before the client cuts the RPC off. Its
// stop channel is only a test backstop so deleting the timeout fails promptly.
type hungMemoryFacts struct {
	executorpbconnect.UnimplementedExecutorServiceHandler
	stop <-chan struct{}
}

func (h hungMemoryFacts) ProjectFacts(ctx context.Context, _ *connect.Request[executorpb.ProjectFactsRequest]) (*connect.Response[executorpb.ProjectFactsResponse], error) {
	select {
	case <-ctx.Done():
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return nil, connect.NewError(connect.CodeDeadlineExceeded, ctx.Err())
		}
		return nil, connect.NewError(connect.CodeCanceled, ctx.Err())
	case <-h.stop:
		return nil, connect.NewError(connect.CodeUnavailable, errors.New("fixture stopped"))
	}
}

func TestMemoryBlockSandboxSkipsLookup(t *testing.T) {
	f := memoryBlockFixture(t)
	ck := assert.NewAborting(t)
	ctx := t.Context()
	putSpawnMemory(t, f, "user", "user hook")
	putSpawnMemory(t, f, "projects.demo", "project hook")
	req := protocol.SpawnRequest{Kind: protocol.KindFundi, Cwd: memoryBlockRepo(t)}
	parent := uniqueForkName("sandbox-parent")
	_, err := f.ctrl.spawnMemoryBlock(ctx, req, parent, f.owner, true, false, false, localProjectFacts(req.Cwd))
	ck.NoError(err)
	req.ParentChildID = parent
	sandbox := uniqueForkName("sandbox")
	b, err := f.ctrl.spawnMemoryBlock(ctx, req, sandbox, f.owner, true, false, true, func(context.Context) (projectctx.Facts, error) {
		t.Error("sandbox inherited a project but called ProjectFacts")
		return projectctx.Facts{}, nil
	})
	ck.NoError(err)
	ck.StrContains(b, "project hook")
	ck.Eq(recall.RuleInherited, readSpawnMemoryBlock(t, f, sandbox).Rule)

}

type countingMemoryFactsClient struct {
	*fakeExec
	facts projectctx.Facts
	reads int
}

func (c *countingMemoryFactsClient) ProjectFacts(context.Context) (projectctx.Facts, error) {
	c.reads++
	return c.facts, nil
}

func TestMemoryBlockProjectSourceWithoutIsolationRow(t *testing.T) {
	f := memoryBlockFixture(t)
	ck := assert.NewAborting(t)
	f.ctrl.execPool = &fakePool{}
	f.ctrl.execStore = &fakeExecStore{}
	putSpawnMemory(t, f, "user", "user hook")
	putSpawnMemory(t, f, "projects.demo", "project hook")

	const source, workspace = "unlisted-source", "verified-workspace"
	req := protocol.SpawnRequest{Kind: protocol.KindFundi, Cwd: memoryBlockRepo(t)}
	// The captured source still has a usable verified binding. Only its row
	// is missing, so a lookup that guesses native would resolve demo.
	client := &countingMemoryFactsClient{
		fakeExec: &fakeExec{id: source},
		facts:    projectctx.Facts{Cwd: req.Cwd, GitConfigProject: "demo"},
	}
	be := &boundExecutor{bindings: map[string]*binding{source: {wsID: workspace, cl: client}}}
	be.preferProjectSource(source, workspace)
	childID := uniqueForkName("missing-isolation-row")
	_, err := f.ctrl.fundiSpawnMemoryBlock(t.Context(), req, childID, f.owner, fundi.RuntimeOptions{
		Executor: be,
		Recall:   newRecallBinding(f.ctrl, users.Identity{UserID: f.owner}, childID),
	})
	ck.Require().NoError(err)
	block := readSpawnMemoryBlock(t, f, childID)
	ck.Eq(0, client.reads, "must not read facts without an isolation row")
	ck.Eq(recall.RuleNone, block.Rule)
	ck.Eq("", block.Project)
	ck.StrContains(block.Body, "Project: none (user memories only).")
	ck.StrContains(block.Body, "no executor could read the working directory")
	ck.StrContains(block.Body, "user hook")
	ck.NotStrContains(block.Body, "project hook")
}

type memoryFactsRPCClient struct {
	*fakeExec
	rpc executorpbconnect.ExecutorServiceClient
}

func (f memoryFactsRPCClient) ProjectFacts(ctx context.Context) (projectctx.Facts, error) {
	_, err := f.rpc.ProjectFacts(ctx, connect.NewRequest(&executorpb.ProjectFactsRequest{WorkspaceId: "ws"}))
	return projectctx.Facts{}, err
}

// A typed remote deadline can arrive before the daemon's timer fires.
// Exercise that ordering without a race, including a misleading non-timeout
// message that must not be classified by its text or leaked into a prompt.
func TestMemoryBlockProjectFactsErrorClassification(t *testing.T) {
	for _, tc := range []struct {
		name string
		code connect.Code
		want error
	}{
		{"remote timeout", connect.CodeDeadlineExceeded, context.DeadlineExceeded},
		{"unavailable with timeout text", connect.CodeUnavailable, errNoProjectExecutor},
		{"saturated", connect.CodeResourceExhausted, errNoProjectExecutor},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ck := assert.NewAborting(t)
			_, err := spawnProjectFacts(t.Context(), func(ctx context.Context) (projectctx.Facts, error) {
				ck.NoError(ctx.Err()) // The daemon's own deadline has not expired.
				return projectctx.Facts{}, fmt.Errorf("executor project facts: %w", connect.NewError(tc.code, errors.New("context deadline exceeded: private executor detail")))
			})
			ck.Eq(tc.want.Error(), err.Error()) // No wrapped peer text may reach rendering.
		})
	}
}

func oversizedExecutorFacts() projectctx.Facts {
	facts := projectctx.Facts{Cwd: "/private-peer/demo", GitConfigProject: "demo"}
	for i := range 10_000 {
		facts.Markers = append(facts.Markers, projectctx.Marker{Dir: fmt.Sprintf("/private-peer/%d", i), File: "CLAUDE.md", Slug: "invalid slug"})
	}
	return facts
}

func TestMemoryBlockDiscardsOversizedFactsBeforeSnapshot(t *testing.T) {
	for _, tc := range []struct {
		name  string
		facts projectctx.Facts
	}{
		{"markers", oversizedExecutorFacts()},
		{"remotes", projectctx.Facts{Cwd: "/private-peer", Remotes: make([]projectctx.Remote, 1025)}},
		{"bytes", projectctx.Facts{Cwd: "/private-peer", GitConfigProject: strings.Repeat("x", 512<<10)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ck := assert.NewCollecting(t)
			got, err := spawnProjectFacts(t.Context(), func(context.Context) (projectctx.Facts, error) { return tc.facts, nil })
			ck.Eq("executor project facts exceed render limits", fmt.Sprint(err))
			ck.Eq(projectctx.Facts{}.Cwd, got.Cwd)
			ck.Len(got.Markers, 0)
			ck.Len(got.Remotes, 0)
			ck.Eq("", got.GitConfigProject)
		})
	}
}

func TestMemoryBlockDiscardsInvalidUTF8FactsBeforeSnapshot(t *testing.T) {
	ck := assert.NewCollecting(t)
	got, err := spawnProjectFacts(t.Context(), func(context.Context) (projectctx.Facts, error) {
		return projectctx.Facts{Cwd: "/private-\xff", GitConfigProject: "demo"}, nil
	})
	ck.Eq("executor project facts contain invalid UTF-8", fmt.Sprint(err))
	ck.EqDeep(projectctx.Facts{}, got)
}

type oversizedMemoryFactsClient struct{ *fakeExec }

func (oversizedMemoryFactsClient) ProjectFacts(context.Context) (projectctx.Facts, error) {
	return oversizedExecutorFacts(), nil
}

func TestMemoryBlockOversizedExecutorFallsBack(t *testing.T) {
	f := memoryBlockFixture(t)
	ck := assert.NewAborting(t)
	putSpawnMemory(t, f, "user", "user hook")
	putSpawnMemory(t, f, "projects.demo", "project hook")
	other := insertOwnerUser(t, f.pool, "oversized-facts-other", false)
	actor := recall.Actor{Kind: recall.ActorHuman, OwnerUserID: other}
	_, err := f.ctrl.recall.st.PutMemory(recall.WithActor(t.Context(), actor), other, recall.Memory{Path: "user", Name: "about", Body: "foreign hook"}, recall.PutOpts{})
	ck.NoError(err)
	exec := &fakeExec{id: "oversized"}
	binder := newFakeBinder(exec)
	binder.clientOverride = oversizedMemoryFactsClient{exec}
	f.ctrl.binderForOverride = func(protocol.SpawnRequest, executorOwner) executorBinder { return binder }
	row := executors.Executor{ID: exec.id, Enabled: true, OwnerUserID: f.owner}
	f.ctrl.execPool = &fakePool{live: []execpool.LiveExecutor{{Executor: row}}}
	res, err := f.ctrl.Spawn(t.Context(), protocol.SpawnRequest{Kind: protocol.KindFundi, Model: forkTestModel, Cwd: memoryBlockRepo(t)}, users.Identity{UserID: f.owner})
	ck.NoError(err)
	block := readSpawnMemoryBlock(t, f, res.ChildID)
	ck.Eq(f.owner, block.OwnerUserID)
	ck.Eq(recall.RuleNone, block.Rule)
	ck.StrContains(block.Body, "Project: none (user memories only).")
	ck.StrContains(block.Body, "executor project facts exceed render limits")
	ck.StrContains(block.Body, "user hook")
	for _, forbidden := range []string{"project hook", "foreign hook", "private-peer"} {
		ck.NotStrContains(block.Body, forbidden)
	}
}

func TestMemoryBlockHungExecutorFallsBack(t *testing.T) {
	f := memoryBlockFixture(t)
	ck := assert.NewAborting(t)
	putSpawnMemory(t, f, "user", "user hook")
	putSpawnMemory(t, f, "projects.demo", "project hook")
	cwd := memoryBlockRepo(t)

	stop := make(chan struct{})
	timer := time.AfterFunc(6*time.Second, func() { close(stop) })
	defer timer.Stop()
	_, handler := executorpbconnect.NewExecutorServiceHandler(hungMemoryFacts{stop: stop})
	srv := httptest.NewServer(handler)
	defer srv.Close()
	client := executorpbconnect.NewExecutorServiceClient(srv.Client(), srv.URL)
	exec := &fakeExec{id: "hung"}
	binder := newFakeBinder(exec)
	binder.clientOverride = memoryFactsRPCClient{fakeExec: exec, rpc: client}
	f.ctrl.binderForOverride = func(protocol.SpawnRequest, executorOwner) executorBinder { return binder }
	row := executors.Executor{ID: exec.id, Enabled: true, OwnerUserID: f.owner}
	f.ctrl.execPool = &fakePool{live: []execpool.LiveExecutor{{Executor: row}}}
	start := time.Now()
	res, err := f.ctrl.Spawn(t.Context(), protocol.SpawnRequest{Kind: protocol.KindFundi, Model: forkTestModel, Cwd: cwd}, users.Identity{UserID: f.owner})
	ck.NoError(err)
	fallback := readSpawnMemoryBlock(t, f, res.ChildID).Body
	ck.True(time.Since(start) < 5*time.Second, "hung facts call exceeded timeout: %v", time.Since(start))
	ck.StrContains(fallback, "Project: none (user memories only).")
	ck.StrContains(fallback, "context deadline exceeded")
	ck.StrContains(fallback, "user hook")
	ck.NotStrContains(fallback, "project hook")
}

func TestMemoryBlockClaudeLaunchRecallEligibility(t *testing.T) {
	f := memoryBlockFixture(t)
	ck := assert.NewAborting(t)
	f.ctrl.proxyURL = "http://127.0.0.1:1"
	t.Setenv("RAFIKI_URL", "")
	t.Setenv("RAFIKI_PROXY_KINDS", "claude")
	cwd := memoryBlockRepo(t)
	binary := filepath.Join(cwd, "claude")
	ck.NoError(os.WriteFile(binary, []byte(`#!/bin/sh
while [ "$#" -gt 1 ]; do
  if [ "$1" = --append-system-prompt-file ]; then
    cat "$2" > "$PROMPT_DUMP"
    break
  fi
  shift
done
printf '{}\n'
cat >/dev/null
`), 0700))
	wired := f.ctrl.recall
	for _, tc := range []struct {
		name, owner             string
		proxy, recall, eligible bool
	}{
		{"eligible", f.owner, true, true, true}, {"ownerless", "", true, true, false},
		{"no memory tools", f.owner, false, true, false}, {"unwired", f.owner, true, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ck := assert.NewAborting(t)
			f.ctrl.recall = nil
			if tc.recall {
				f.ctrl.recall = wired
			}
			if !tc.proxy {
				t.Setenv("RAFIKI_PROXY_KINDS", "none")
			}
			dump := filepath.Join(t.TempDir(), "prompt")
			res, err := f.ctrl.Spawn(t.Context(), protocol.SpawnRequest{Kind: protocol.KindClaude, Cwd: cwd, PiBinary: binary, NoSession: true, AppendSystemPrompt: "caller appendix", Env: map[string]string{"PROMPT_DUMP": dump}}, users.Identity{UserID: tc.owner})
			ck.NoError(err)
			deadline := time.Now().Add(3 * time.Second)
			for time.Now().Before(deadline) {
				body, err := os.ReadFile(dump)
				if err == nil && strings.Contains(string(body), "caller appendix") {
					prompt := string(body)
					ck.Eq(tc.proxy, strings.Contains(prompt, "mcp__rafiki__agent_spawn"))
					ck.NotStrContains(prompt, "If recall tools")
					ck.Eq(tc.eligible, strings.Contains(prompt, "# Memory\n"))
					ck.Eq(1, strings.Count(prompt, "caller appendix"))
					_, err = f.ctrl.Kill(t.Context(), res.ChildID, 2*time.Second, time.Second)
					ck.NoError(err)
					return
				}
				time.Sleep(10 * time.Millisecond)
			}
			t.Fatal("Claude did not capture the launch appendix")
		})
	}
}
