// SPDX-License-Identifier: Apache-2.0

package main

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/darajapool"
	"go.graveland.dev/rafiki/pkg/executors"
	"go.graveland.dev/rafiki/pkg/fundi/tools"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/pymodules"
	"go.graveland.dev/rafiki/pkg/server"

	"github.com/multigres/testkit/assert"
)

// alwaysLoadMetaKey is the _meta key a client with deferred tool loading reads
// on each listed tool. It is the key pkg/mcpserver's bridge writes.
const alwaysLoadMetaKey = "anthropic/alwaysLoad"

// mcpCoreToolsRequest is the rafiki-mode child request the core-tool tests read:
// the same harness as mcpWorkspaceChildRequest, with the child's parent label
// and MaxDepth left to the caller so a test can place the child as a worker, a
// coordinator or a top-level child.
func mcpCoreToolsRequest(t *testing.T, face *mcpFace, parent string, maxDepth int) *http.Request {
	t.Helper()
	ctrl := face.controller()
	ctrl.pymoduleStore = &fakePymoduleStore{rows: map[string][]pymodules.Record{}}
	ctrl.execPoolConn = joinLiveRelayExecutor(t, executors.Executor{ID: "e-1"}, nil)
	ctrl.darajaPool = &darajapool.Pool{}
	labels := map[string]string{"rafiki/executor": "e-1"}
	if parent != "" {
		labels[childstore.LabelParent] = parent
	}
	ctrl.st.Insert(&childstore.Session{
		ChildID:        "c-child",
		Cwd:            "/work",
		WorkspaceTools: protocol.WorkspaceToolsRafiki,
		MaxDepth:       maxDepth,
		Labels:         labels,
	})
	ctrl.noteBoundExecutor("c-child", newBoundExecutor("c-child", newFakeBinder(&fakeExec{id: "e-1"})))

	r := httptest.NewRequest(http.MethodPost, mcpFacePath, nil)
	ctx := server.WithIdentity(r.Context(), &server.Identity{
		UserID: "u-owner", ChildID: "c-child", Via: server.ProvenanceChildToken,
	})
	return r.WithContext(ctx)
}

// alwaysLoadValue reads a listed tool's anthropic/alwaysLoad mark. ok is false
// when the tool carries no _meta key at all, which is what a surface that never
// sets AlwaysLoad sends.
func alwaysLoadValue(t *testing.T, tl *mcp.Tool) (value bool, ok bool) {
	t.Helper()
	ck := assert.NewAborting(t)
	raw, present := tl.Meta[alwaysLoadMetaKey]
	if !present {
		return false, false
	}
	v, isBool := raw.(bool)
	ck.True(isBool, "tool %q _meta[%q] = %#v, want a boolean", tl.Name, alwaysLoadMetaKey, raw)
	return v, true
}

// TestCoreToolsMarkedForAWorker pins a parented child with MaxDepth 0: every
// listed tool is marked, and the mark is true exactly for the core set, so a
// worker always has its workspace verbs and settlement channels and defers
// everything else. agent_spawn, if the harness lists it at all, stays deferred.
func TestCoreToolsMarkedForAWorker(t *testing.T) {
	ck := assert.NewAborting(t)
	face, _ := mcpFaceFixture(t)
	byName := mcpToolsByName(t, mcpConnect(t, face.getServer(mcpCoreToolsRequest(t, face, "c-parent", 0))))
	ck.Require().NotEmpty(byName, "the worker's tool list is empty")

	for name, tl := range byName {
		got, marked := alwaysLoadValue(t, tl)
		ck.True(marked, "worker tool %q carries no %q mark, want true", name, alwaysLoadMetaKey)
		ck.Eq(mcpCoreTools[name], got, "worker tool %q alwaysLoad = %v, want %v", name, got, mcpCoreTools[name])
	}
	if tl, ok := byName["agent_spawn"]; ok {
		got, marked := alwaysLoadValue(t, tl)
		ck.True(marked, "agent_spawn is listed and must be marked")
		ck.False(got, "a worker's agent_spawn must stay deferred")
	}
}

// TestCoreToolsMarkedForACoordinator pins a child allowed to spawn descendants
// (MaxDepth 1): the agent-driving verbs and the ledger are always sent, while a
// tool outside both core sets stays deferred.
func TestCoreToolsMarkedForACoordinator(t *testing.T) {
	ck := assert.NewAborting(t)
	face, _ := mcpFaceFixture(t)
	face.controller().sandboxStore = newFakeSandboxStore()
	byName := mcpToolsByName(t, mcpConnect(t, face.getServer(mcpCoreToolsRequest(t, face, "c-parent", 1))))

	for _, name := range []string{"agent_spawn", "task_add"} {
		tl, ok := byName[name]
		ck.Require().True(ok, "coordinator is missing %q (has %v)", name, sortedToolNames(byName))
		got, marked := alwaysLoadValue(t, tl)
		ck.True(marked, "coordinator tool %q carries no %q mark", name, alwaysLoadMetaKey)
		ck.True(got, "coordinator tool %q alwaysLoad = false, want true", name)
	}

	checked := false
	for _, name := range []string{"sandbox_create", "preset_put"} {
		tl, ok := byName[name]
		if !ok {
			continue
		}
		checked = true
		got, marked := alwaysLoadValue(t, tl)
		ck.True(marked, "coordinator tool %q carries no %q mark", name, alwaysLoadMetaKey)
		ck.False(got, "coordinator tool %q alwaysLoad = true, but it is in neither core set and must be deferred", name)
	}
	ck.True(checked, "the harness listed neither sandbox_create nor preset_put, so no deferred tool was checked")
}

// TestCoreToolsMarkedForATopLevelChild pins the other arm of the coordinator
// rule: a top-level child with MaxDepth 0 is a coordinator, so agent_spawn is
// always sent without depending on the depth cap.
func TestCoreToolsMarkedForATopLevelChild(t *testing.T) {
	ck := assert.NewAborting(t)
	face, _ := mcpFaceFixture(t)
	byName := mcpToolsByName(t, mcpConnect(t, face.getServer(mcpCoreToolsRequest(t, face, "", 0))))

	tl, ok := byName["agent_spawn"]
	ck.Require().True(ok, "top-level child is missing agent_spawn (has %v)", sortedToolNames(byName))
	got, marked := alwaysLoadValue(t, tl)
	ck.True(marked, "top-level child's agent_spawn carries no %q mark", alwaysLoadMetaKey)
	ck.True(got, "top-level child's agent_spawn alwaysLoad = false, want true")
}

// TestCoreToolsUnmarkedForNativeAndUser pins the unchanged surfaces: a
// native-mode child and a user credential get no _meta on any tool, because
// their clients do not defer tool loading and their lists must not change.
func TestCoreToolsUnmarkedForNativeAndUser(t *testing.T) {
	for _, tc := range []struct {
		name string
		req  func(t *testing.T, f *mcpFace) *http.Request
	}{
		{
			name: "native child",
			req: func(t *testing.T, f *mcpFace) *http.Request {
				return mcpWorkspaceChildRequest(t, f, protocol.WorkspaceToolsNative, newFakeBinder(&fakeExec{id: "e-1"}))
			},
		},
		{
			name: "user credential",
			req: func(t *testing.T, f *mcpFace) *http.Request {
				return mcpRequestFor("u-owner")
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ck := assert.NewAborting(t)
			face, _ := mcpFaceFixture(t)
			byName := mcpToolsByName(t, mcpConnect(t, face.getServer(tc.req(t, face))))
			ck.Require().NotEmpty(byName, "the tool list is empty")
			for name, tl := range byName {
				_, marked := tl.Meta[alwaysLoadMetaKey]
				ck.False(marked, "tool %q of a %s carries _meta[%q]; its tool list must not change", name, tc.name, alwaysLoadMetaKey)
			}
		})
	}
}

// TestCoreToolsNamesExist pins the two sets against the served blueprints: a
// renamed tool left in the maps would be a name nothing matches, and one
// removed from the maps would silently become deferred.
func TestCoreToolsNamesExist(t *testing.T) {
	ck := assert.NewAborting(t)
	served := make(map[string]bool)
	for _, blueprints := range [][]tools.Tool{mcpBlueprints, mcpWorkspaceBlueprints} {
		for _, bp := range blueprints {
			served[bp.Name()] = true
		}
	}
	for _, set := range []struct {
		label string
		names map[string]bool
	}{
		{"mcpCoreTools", mcpCoreTools},
		{"mcpCoordinatorTools", mcpCoordinatorTools},
	} {
		for name := range set.names {
			ck.True(served[name], "%s names %q, which no blueprint on the face serves", set.label, name)
		}
	}
}

// TestCoreToolsThatCannotWaitForASearch pins the verbs a child is told to call
// at a moment when a search first is a bad trade: compact when its context is
// nearly full, and the operator's side of a question it asked. The names are
// checked against the registry, because a misspelled entry defers the tool
// silently.
func TestCoreToolsThatCannotWaitForASearch(t *testing.T) {
	ck := assert.NewAborting(t)
	worker, coordinator := mcpAlwaysLoad(false), mcpAlwaysLoad(true)
	ck.True(worker("compact"), "a worker must always have compact")
	ck.True(coordinator("compact"), "a coordinator must always have compact")
	for _, name := range []string{"preset_list", "question_create", "question_get", "question_reply"} {
		ck.False(worker(name), "a worker's %s must stay deferred", name)
		ck.True(coordinator(name), "a coordinator must always have %s", name)
	}

	shaped := map[string]bool{"Bash": true, "Read": true, "Write": true, "Edit": true, "Grep": true, "Glob": true}
	for _, set := range []map[string]bool{mcpCoreTools, mcpCoordinatorTools} {
		for name := range set {
			if shaped[name] {
				continue
			}
			canonical, ok := tools.DefaultBlueprint.CanonicalName(name)
			ck.True(ok && canonical == name, "%q is not the name of a registered tool", name)
		}
	}
}
