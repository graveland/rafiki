// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.graveland.dev/rafiki/pkg/adminpb"
	"go.graveland.dev/rafiki/pkg/adminpb/adminpbconnect"
	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/claudetools"
	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/daraja"
	"go.graveland.dev/rafiki/pkg/darajapb"
	"go.graveland.dev/rafiki/pkg/darajapb/darajapbconnect"
	"go.graveland.dev/rafiki/pkg/darajapool"
	"go.graveland.dev/rafiki/pkg/execpool"
	"go.graveland.dev/rafiki/pkg/executor"
	"go.graveland.dev/rafiki/pkg/executorpb"
	"go.graveland.dev/rafiki/pkg/executorpb/executorpbconnect"
	"go.graveland.dev/rafiki/pkg/executors"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/modelalias"
	"go.graveland.dev/rafiki/pkg/presets"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/proxyenv"
	"go.graveland.dev/rafiki/pkg/server"
	"go.graveland.dev/rafiki/pkg/upgradeconn"
	"go.graveland.dev/rafiki/pkg/users"

	"connectrpc.com/connect"
	"github.com/multigres/testkit/assert"
)

// claudeListingInventory is the listing the unit tests answer with: the two
// servers the integration fixture declares, plus one unselected server.
func claudeListingInventory() *claudetools.Inventory {
	return &claudetools.Inventory{
		Servers: []claudetools.Server{
			{Name: "claude_ai_Claude_Docs", Status: "connected", Tools: []claudetools.Tool{
				{Name: "search_docs", Bytes: 11},
				{Name: "create_artifact", Bytes: 13},
			}},
			{Name: "claude_ai_Linear", Status: "connected", Tools: []claudetools.Tool{
				{Name: "list_issues", Bytes: 10},
				{Name: "get_issue", Bytes: 9},
				{Name: "create_issue", Bytes: 12},
			}},
			{Name: "claude_ai_Notion", Status: "connected", Tools: []claudetools.Tool{
				{Name: "search", Bytes: 7},
			}},
		},
		Builtins: []claudetools.Tool{{Name: "Skill", Bytes: 5}},
	}
}

// stubClaudeListing makes every tool listing answer with inv and returns the
// call counter.
func stubClaudeListing(ctrl *Controller, inv *claudetools.Inventory) *atomic.Int32 {
	var calls atomic.Int32
	ctrl.claudeToolListingFetch = func(context.Context, claudeListingTarget) (*claudetools.Inventory, error) {
		calls.Add(1)
		return inv, nil
	}
	return &calls
}

// spawnLocalClaude spawns one top-level local claude child on the fake pi
// binary, which reaches idle on process-up.
func spawnLocalClaude(t *testing.T, ctrl *Controller, mutate func(*protocol.SpawnRequest)) (string, []string, error) {
	t.Helper()
	req := protocol.SpawnRequest{
		Kind:      protocol.KindClaude,
		Cwd:       t.TempDir(),
		PiBinary:  fakePiBin(t),
		NoSession: true,
	}
	if mutate != nil {
		mutate(&req)
	}
	res, err := ctrl.Spawn(t.Context(), req, users.Identity{UserID: "owner-1"})
	if err != nil {
		return "", nil, err
	}
	return res.ChildID, res.Warnings, nil
}

// TestChooseClaudeToolsTable pins the spawn-time choice directly, before any
// launch: the refusal for another kind, the defaults for top-level and
// subagent and rafiki and native workspace mode, a request's own list winning,
// validation, and ExtraArgs owning the flags.
func TestChooseClaudeToolsTable(t *testing.T) {
	ck := assert.NewAborting(t)
	linear := []string{"linear"}
	bash := []string{"Bash"}
	none := []string{}

	for _, tc := range []struct {
		name      string
		kind      string
		parent    string
		workspace string
		servers   *[]string
		tools     *[]string
		extra     []string
		wantErr   string
		wantSrv   *[]string
		wantTools *[]string
	}{
		{
			name: "fundi refuses claude_mcp_servers", kind: protocol.KindFundi, servers: &linear,
			wantErr: "claude_mcp_servers applies only to claude children",
		},
		{
			name: "fundi refuses claude_tools", kind: protocol.KindFundi, tools: &bash,
			wantErr: "claude_tools applies only to claude children",
		},
		{
			name: "script keeps its own refusal table", kind: protocol.KindScript, servers: &linear, tools: &bash,
			wantSrv: &linear, wantTools: &bash,
		},
		{
			name: "top-level defaults to claude_docs and the built-ins", kind: protocol.KindClaude,
			wantSrv: &[]string{"claude_docs"},
			wantTools: &[]string{
				"Skill", "WebSearch", "WebFetch", "TaskStop",
				"Bash", "Read", "Write", "Edit", "NotebookEdit", "LSP",
				"EnterWorktree", "ExitWorktree", "Grep", "Glob",
			},
		},
		{
			name: "subagent defaults to no claude servers and the built-ins", kind: protocol.KindClaude, parent: "c_parent",
			wantSrv: &[]string{},
			wantTools: &[]string{
				"Skill", "WebSearch", "WebFetch", "TaskStop",
				"Bash", "Read", "Write", "Edit", "NotebookEdit", "LSP",
				"EnterWorktree", "ExitWorktree", "Grep", "Glob",
			},
		},
		{
			name: "rafiki workspace mode defaults to its replacements too", kind: protocol.KindClaude, workspace: protocol.WorkspaceToolsRafiki,
			wantSrv:   &[]string{"claude_docs"},
			wantTools: &[]string{"Skill", "WebSearch", "WebFetch", "TaskStop"},
		},
		{
			name: "request servers win", kind: protocol.KindClaude, servers: &linear, tools: &bash,
			wantSrv: &linear, wantTools: &bash,
		},
		{
			name: "request empty list means none", kind: protocol.KindClaude, servers: &none, tools: &none,
			wantSrv: &none, wantTools: &none,
		},
		{
			name: "extra_args --tools controls the flags", kind: protocol.KindClaude, extra: []string{"--tools=Skill"},
			servers: &linear, tools: &bash,
		},
		{
			name: "extra_args --strict-mcp-config controls the flags", kind: protocol.KindClaude, extra: []string{"--strict-mcp-config"},
		},
		{
			name: "extra_args --mcp-config controls the flags", kind: protocol.KindClaude, extra: []string{"--mcp-config", "/tmp/x.json"},
		},
		{
			name: "an invalid server entry is refused", kind: protocol.KindClaude, servers: &[]string{"bad server name"},
			wantErr: `claude_mcp_servers entry "bad server name" is not a server or server/tool name`,
		},
		{
			name: "an invalid tool entry is refused", kind: protocol.KindClaude, tools: &[]string{"no/slashes"},
			wantErr: `claude_tools entry "no/slashes" is not a tool name`,
		},
		{
			name: "all cannot be combined", kind: protocol.KindClaude, servers: &[]string{"all", "linear"},
			wantErr: `"all" cannot be combined with other names`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			servers, tools, err := chooseClaudeTools(tc.kind, tc.parent, tc.workspace, tc.servers, tc.tools, tc.extra)
			if tc.wantErr != "" {
				ck.Require().Error(err, "expected a refusal")
				cerr := ck.Require().ErrorAs[*connectapi.ControllerError](err)
				ck.Eq(protocol.ErrInvalidArgs, cerr.Code, "code")
				ck.Eq(tc.wantErr, cerr.Message, "message")
				return
			}
			ck.Require().NoError(err, "chooseClaudeTools")
			if tc.wantSrv == nil {
				ck.Nil(servers, "servers must be left nil")
			} else {
				ck.Require().NotNil(servers, "servers must be present")
				ck.EqDeep(*tc.wantSrv, *servers, "servers")
			}
			if tc.wantTools == nil {
				ck.Nil(tools, "tools must be left nil")
			} else {
				ck.Require().NotNil(tools, "tools must be present")
				ck.EqDeep(*tc.wantTools, *tools, "tools")
			}
		})
	}
}

// TestClaudeToolsSpawnStoresDefaultsAndRequest pins the spawn's persistence:
// the defaults are resolved once and stored on the row, a request's own list
// is stored verbatim (empty included), and ExtraArgs leaves both nil so that
// caller's flags are the only ones.
func TestClaudeToolsSpawnStoresDefaultsAndRequest(t *testing.T) {
	ck := assert.NewAborting(t)

	t.Run("top-level defaults", func(t *testing.T) {
		ctrl := newTestController(t)
		stubClaudeListing(ctrl, claudeListingInventory())
		id, _, err := spawnLocalClaude(t, ctrl, nil)
		ck.Require().NoError(err, "spawn")
		snap := mustSnapshot(t, ctrl, id)
		ck.EqDeep([]string{"claude_docs"}, snap.ClaudeMCPServers, "stored claude_mcp_servers")
		ck.EqDeep(claudetools.DefaultTools(false), snap.ClaudeTools, "stored claude_tools")
		sel := ctrl.launchedClaudeToolSelection(id)
		ck.Require().NotNil(sel, "the launch resolved a selection")
		ck.EqDiff([]string{"mcp__claude_ai_Linear", "mcp__claude_ai_Notion"}, sel.Deny,
			"the unselected servers are denied, claude_docs kept")
		ck.Require().NotNil(sel.Tools, "the tools allowlist is present")
		ck.EqDiff(claudetools.DefaultTools(false), *sel.Tools, "tools")
	})

	t.Run("request wins", func(t *testing.T) {
		ctrl := newTestController(t)
		stubClaudeListing(ctrl, claudeListingInventory())
		id, _, err := spawnLocalClaude(t, ctrl, func(req *protocol.SpawnRequest) {
			servers := []string{"linear/get_issue"}
			tools := []string{}
			req.ClaudeMCPServers = &servers
			req.ClaudeTools = &tools
		})
		ck.Require().NoError(err, "spawn")
		snap := mustSnapshot(t, ctrl, id)
		ck.EqDeep([]string{"linear/get_issue"}, snap.ClaudeMCPServers, "stored claude_mcp_servers")
		ck.Require().NotNil(snap.ClaudeTools, "an explicit empty claude_tools stays present")
		ck.Len(snap.ClaudeTools, 0, "claude_tools")
	})

	t.Run("extra_args owns the flags", func(t *testing.T) {
		ctrl := newTestController(t)
		calls := stubClaudeListing(ctrl, claudeListingInventory())
		id, _, err := spawnLocalClaude(t, ctrl, func(req *protocol.SpawnRequest) {
			req.ExtraArgs = []string{"--strict-mcp-config"}
		})
		ck.Require().NoError(err, "spawn")
		snap := mustSnapshot(t, ctrl, id)
		ck.Nil(snap.ClaudeMCPServers, "a caller-controlled flag leaves claude_mcp_servers nil")
		ck.Nil(snap.ClaudeTools, "a caller-controlled flag leaves claude_tools nil")
		ck.Nil(ctrl.launchedClaudeToolSelection(id), "no selection is resolved")
		ck.Eq(int32(0), calls.Load(), "no listing runs when the caller controls the flags")
	})
}

// TestClaudeToolsSpawnRefusesOtherKinds pins both refusal surfaces: a fundi
// kind is refused at the spawn choice with the field's own sentence, and a
// script kind is refused by the script table.
func TestClaudeToolsSpawnRefusesOtherKinds(t *testing.T) {
	ck := assert.NewAborting(t)
	ctrl := newTestController(t)
	servers := []string{"linear"}
	tools := []string{"Bash"}

	before := len(ctrl.st.List())
	for _, tc := range []struct {
		name string
		req  protocol.SpawnRequest
		want string
	}{
		{
			name: "fundi with claude_mcp_servers",
			req:  protocol.SpawnRequest{Cwd: t.TempDir(), Kind: protocol.KindFundi, Model: "anthropic/sonnet-latest", ClaudeMCPServers: &servers},
			want: "claude_mcp_servers applies only to claude children",
		},
		{
			name: "fundi with claude_tools",
			req:  protocol.SpawnRequest{Cwd: t.TempDir(), Kind: protocol.KindFundi, Model: "anthropic/sonnet-latest", ClaudeTools: &tools},
			want: "claude_tools applies only to claude children",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ctrl.Spawn(t.Context(), tc.req, users.Identity{})
			wantClaudeToolsRefusal(t, err, tc.want)
		})
	}
	ck.Eq(before, len(ctrl.st.List()), "a refused spawn registers no child")

	for _, tc := range []struct {
		name string
		req  protocol.SpawnRequest
		want string
	}{
		{"claude_mcp_servers", protocol.SpawnRequest{Kind: protocol.KindScript, ClaudeMCPServers: &servers}, `field "claude_mcp_servers" does not apply to kind "script"`},
		{"claude_tools", protocol.SpawnRequest{Kind: protocol.KindScript, ClaudeTools: &tools}, `field "claude_tools" does not apply to kind "script"`},
	} {
		t.Run("script "+tc.name, func(t *testing.T) {
			wantClaudeToolsRefusal(t, validateScriptSpawn(tc.req), tc.want)
		})
	}
}

func wantClaudeToolsRefusal(t *testing.T, err error, want string) {
	t.Helper()
	ck := assert.NewAborting(t)
	ck.Require().Error(err, "expected a refusal, got nil")
	cerr := ck.Require().ErrorAs[*connectapi.ControllerError](err)
	ck.Eq(protocol.ErrInvalidArgs, cerr.Code, "code")
	ck.Eq(want, cerr.Message, "message")
}

// TestClaudeToolsPresetResolvesOnce pins the preset rules: the preset fills a
// field only when the request left it nil, a kind override applies it only to
// a claude target, and an edit made after the spawn never reaches a resume,
// which reads the row.
func TestClaudeToolsPresetResolvesOnce(t *testing.T) {
	ck := assert.NewAborting(t)
	servers := []string{"linear"}
	tools := []string{}
	store := newFakePresetStore("owner-1", presets.Record{
		Name:             "seat",
		Kind:             presets.KindClaude,
		Model:            "anthropic/sonnet-latest",
		ClaudeMCPServers: servers,
		ClaudeTools:      tools,
	})
	ctrl := presetController(store)
	ctx := context.Background()

	// Absent request fields take the preset's, as copies.
	got, _, err := ctrl.applyPreset(ctx, protocol.SpawnRequest{Preset: "seat"}, "owner-1")
	ck.Require().NoError(err, "applyPreset")
	ck.Require().NotNil(got.ClaudeMCPServers, "preset filled claude_mcp_servers")
	ck.EqDeep([]string{"linear"}, *got.ClaudeMCPServers, "claude_mcp_servers")
	ck.Require().NotNil(got.ClaudeTools, "preset filled claude_tools")
	ck.Len(*got.ClaudeTools, 0, "preset's explicit empty stays present")
	(*got.ClaudeMCPServers)[0] = "MUTATED"
	rec, err := store.Get(ctx, "owner-1", "seat")
	ck.Require().NoError(err, "store get")
	ck.EqDeep([]string{"linear"}, rec.ClaudeMCPServers, "the request must not alias the record")

	// A request's own list wins, empty included.
	gotEmpty := []string{}
	gotTools := []string{"Skill"}
	got, _, err = ctrl.applyPreset(ctx, protocol.SpawnRequest{
		Preset: "seat", ClaudeMCPServers: &gotEmpty, ClaudeTools: &gotTools,
	}, "owner-1")
	ck.Require().NoError(err, "applyPreset")
	ck.Require().NotNil(got.ClaudeMCPServers, "request's empty list")
	ck.Len(*got.ClaudeMCPServers, 0, "request's claude_mcp_servers wins")
	ck.Require().NotNil(got.ClaudeTools, "request's list")
	ck.EqDeep([]string{"Skill"}, *got.ClaudeTools, "request's claude_tools wins")

	// A kind override applies the preset's claude lists only to a claude target.
	got, _, err = ctrl.applyPreset(ctx, protocol.SpawnRequest{
		Preset: "seat", Kind: protocol.KindFundi, PresetKindOverride: true,
	}, "owner-1")
	ck.Require().NoError(err, "applyPreset override")
	ck.Nil(got.ClaudeMCPServers, "a fundi target never takes the preset's claude lists")
	ck.Nil(got.ClaudeTools, "a fundi target never takes the preset's claude lists")

	// End to end: spawn resolves the preset once; a later edit is not read on
	// resume, which rebuilds from the row.
	spawnCtrl := newTestController(t)
	spawnCtrl.presetStore = store
	stubClaudeListing(spawnCtrl, claudeListingInventory())
	var childID string
	spawnCtrl.claudeToolListingFetch = func(ctx context.Context, target claudeListingTarget) (*claudetools.Inventory, error) {
		return claudeListingInventory(), nil
	}
	id, _, err := spawnLocalClaude(t, spawnCtrl, func(req *protocol.SpawnRequest) { req.Preset = "seat" })
	ck.Require().NoError(err, "spawn with preset")
	childID = id
	snap := mustSnapshot(t, spawnCtrl, childID)
	ck.EqDeep([]string{"linear"}, snap.ClaudeMCPServers, "the row holds the preset's claude_mcp_servers")
	ck.Require().NotNil(snap.ClaudeTools, "the row holds the preset's claude_tools")
	ck.Len(snap.ClaudeTools, 0, "claude_tools")

	// The operator edits the preset after the spawn.
	edited := []string{"notion"}
	editedTools := []string{"Bash"}
	_, err = store.Put(ctx, "owner-1", presets.Record{
		Name:             "seat",
		Kind:             presets.KindClaude,
		Model:            "anthropic/sonnet-latest",
		ClaudeMCPServers: edited,
		ClaudeTools:      editedTools,
	})
	ck.Require().NoError(err, "edit the preset")
	resumed := resumeRequestFromSnapshot(snap, "")
	ck.Require().NotNil(resumed.ClaudeMCPServers, "resume carries the row's selection")
	ck.EqDeep([]string{"linear"}, *resumed.ClaudeMCPServers, "resume must not see the edited preset")
	ck.Require().NotNil(resumed.ClaudeTools, "resume carries the row's tools")
	ck.Len(*resumed.ClaudeTools, 0, "resume must not see the edited preset")
}

// TestClaudeToolsNullRowResumesUnchanged pins the legacy row: a nil selection
// stays nil through resume and the launch carries no tool flags at all.
func TestClaudeToolsNullRowResumesUnchanged(t *testing.T) {
	ck := assert.NewAborting(t)
	snap := childstore.Snapshot{Kind: protocol.KindClaude, Cwd: t.TempDir(), Model: "anthropic/sonnet-latest"}
	req := resumeRequestFromSnapshot(snap, "")
	ck.Nil(req.ClaudeMCPServers, "a NULL claude_mcp_servers stays nil")
	ck.Nil(req.ClaudeTools, "a NULL claude_tools stays nil")

	ctrl := newTestController(t)
	calls := stubClaudeListing(ctrl, claudeListingInventory())
	var warnings []string
	ctrl.resolveClaudeLaunch(context.Background(), &req, "c_legacy", "", nil, &warnings)
	ck.Nil(req.ClaudeLaunch, "no lists means no selection")
	ck.Len(warnings, 0, "no warning for a row from before the feature")
	ck.Eq(int32(0), calls.Load(), "no listing for a legacy row")

	argv := buildClaudeArgv(req, proxyenv.Values{})
	joined := strings.Join(argv, "\x00")
	ck.NotStrContains(joined, "--tools", "a legacy row carries no --tools")
	ck.NotStrContains(joined, "--strict-mcp-config", "a legacy row carries no --strict-mcp-config")
	ck.Eq("AskUserQuestion", argvValueOf(t, argv, "--disallowedTools"), "only AskUserQuestion is disallowed")

	// A row with a stored selection resolves the same way it was stored.
	stored := childstore.Snapshot{
		Kind: protocol.KindClaude, Cwd: t.TempDir(), Model: "anthropic/sonnet-latest",
		ClaudeMCPServers: []string{}, ClaudeTools: []string{"Skill"},
	}
	resumed := resumeRequestFromSnapshot(stored, "")
	ck.Require().NotNil(resumed.ClaudeMCPServers, "a stored empty list stays present")
	ck.Len(*resumed.ClaudeMCPServers, 0, "claude_mcp_servers")
	ck.Require().NotNil(resumed.ClaudeTools, "a stored list stays present")
	ck.EqDeep([]string{"Skill"}, *resumed.ClaudeTools, "claude_tools")
	ctrl.resolveClaudeLaunch(context.Background(), &resumed, "c_stored", "", nil)
	ck.Require().NotNil(resumed.ClaudeLaunch, "the stored selection resolves")
	ck.True(resumed.ClaudeLaunch.StrictMCP, "an empty server list is strict")
	ck.Eq(int32(0), calls.Load(), "an empty server list needs no listing")
}

// argvValueOf returns the element following flag in argv, or "".
func argvValueOf(t *testing.T, argv []string, flag string) string {
	t.Helper()
	for i, a := range argv {
		if a == flag && i+1 < len(argv) {
			return argv[i+1]
		}
	}
	return ""
}

// TestClaudeToolsOldExecutorWarns pins the capability gate: an executor too
// old to honour a tool selection never receives one, warns with the exact
// sentence, and runs no listing.
func TestClaudeToolsOldExecutorWarns(t *testing.T) {
	ck := assert.NewAborting(t)
	ctrl := newTestController(t)
	calls := stubClaudeListing(ctrl, claudeListingInventory())
	ctrl.execPoolConn = &execpool.Pool{}
	exec := executors.Executor{ID: "exec-old", Labels: map[string]string{"machine": "greyshift"}}
	servers := []string{"claude_docs"}
	tools := []string{"Skill"}

	req := protocol.SpawnRequest{Kind: protocol.KindClaude, Cwd: t.TempDir(), ClaudeMCPServers: &servers, ClaudeTools: &tools}
	var warnings []string
	ctrl.resolveClaudeLaunch(context.Background(), &req, "c_old", "", &exec, &warnings)
	ck.Nil(req.ClaudeLaunch, "an old executor gets no selection")
	ck.EqDiff([]string{"executor greyshift is too old to limit a claude agent's own tools; upgrade it"}, warnings, "warning")
	ck.Eq(int32(0), calls.Load(), "no listing runs for an old executor")

	// A child that chose nothing is not warned about an old executor.
	var silentWarnings []string
	empty := protocol.SpawnRequest{Kind: protocol.KindClaude, Cwd: t.TempDir()}
	ctrl.resolveClaudeLaunch(context.Background(), &empty, "c_old_none", "", &exec, &silentWarnings)
	ck.Nil(empty.ClaudeLaunch, "no lists means no selection")
	ck.Len(silentWarnings, 0, "no warning without a selection")
}

// TestClaudeToolsListingFailureGivesStrict pins the fail-closed half: a
// listing that fails logs its error, Resolves strict with its own warning, and
// the spawn still starts with a running child.
func TestClaudeToolsListingFailureGivesStrict(t *testing.T) {
	ck := assert.NewAborting(t)
	ctrl := newTestController(t)
	ctrl.claudeToolListingFetch = func(context.Context, claudeListingTarget) (*claudetools.Inventory, error) {
		return nil, errors.New("listing exploded: exit status 1")
	}
	id, warnings, err := spawnLocalClaude(t, ctrl, nil)
	ck.Require().NoError(err, "a listing failure must not fail the spawn")
	ck.Require().NotNil(mustSnapshot(t, ctrl, id), "the child was registered")
	_, live := ctrl.cm.Get(id)
	ck.True(live, "the spawn still runs a child")

	ck.True(containsString(warnings, "could not list Claude Code's MCP servers; this agent starts without them"),
		"warnings = %v, want the strict warning", warnings)
	sel := ctrl.launchedClaudeToolSelection(id)
	ck.Require().NotNil(sel, "the launch still carries a selection")
	ck.True(sel.StrictMCP, "a failed listing is strict, never every server")
	ck.Len(sel.Deny, 0, "no server names are denied without an inventory")
	ck.Require().NotNil(sel.Tools, "the built-in tool list is still present")
}

// TestClaudeToolsConcurrentSpawnsShareOneListing pins the singleflight the
// cache exists for: twenty concurrent spawns in one directory cause one
// listing and every child gets the same resolved selection.
func TestClaudeToolsConcurrentSpawnsShareOneListing(t *testing.T) {
	ck := assert.NewAborting(t)
	ctrl := newTestController(t)
	var calls atomic.Int32
	ctrl.claudeToolListingFetch = func(ctx context.Context, target claudeListingTarget) (*claudetools.Inventory, error) {
		calls.Add(1)
		select {
		case <-time.After(50 * time.Millisecond):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		return claudeListingInventory(), nil
	}
	cwd := t.TempDir()
	const n = 20
	var wg sync.WaitGroup
	errs := make(chan error, n)
	ids := make(chan string, n)
	for range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			id, _, err := spawnLocalClaude(t, ctrl, func(req *protocol.SpawnRequest) { req.Cwd = cwd })
			if err != nil {
				errs <- err
				return
			}
			ids <- id
		}()
	}
	wg.Wait()
	close(errs)
	close(ids)
	for err := range errs {
		ck.NoError(err, "spawn")
	}
	ck.Eq(int32(1), calls.Load(), "twenty concurrent spawns must cause one listing")
	count := 0
	for id := range ids {
		count++
		sel := ctrl.launchedClaudeToolSelection(id)
		ck.Require().NotNil(sel, "child %s resolved no selection", id)
		ck.EqDiff([]string{"mcp__claude_ai_Linear", "mcp__claude_ai_Notion"}, sel.Deny, "child %s deny", id)
	}
	ck.Eq(n, count, "every spawn returned a child")
}

// TestClaudeToolsListingCache pins the cache: an entry answers until it is ten
// minutes old, refresh replaces it, a failure is never cached, a caller that
// gives up leaves the shared listing running, and an executor that disconnects
// loses its entries.
func TestClaudeToolsListingCache(t *testing.T) {
	ck := assert.NewAborting(t)
	ctrl := newTestController(t)
	now := time.Date(2026, 12, 28, 10, 0, 0, 0, time.UTC)
	ctrl.claudeListings.now = func() time.Time { return now }
	var calls atomic.Int32
	failing := false
	ctrl.claudeToolListingFetch = func(ctx context.Context, target claudeListingTarget) (*claudetools.Inventory, error) {
		calls.Add(1)
		if failing {
			return nil, errors.New("boom")
		}
		return claudeListingInventory(), nil
	}
	target := claudeListingTarget{key: claudeToolListingKey{cwd: "/tmp/project"}, model: "anthropic/sonnet-latest"}
	ctx := context.Background()

	inv, at, err := ctrl.claudeToolInventory(ctx, target, false)
	ck.Require().NoError(err, "first listing")
	ck.Require().NotNil(inv, "inventory")
	ck.Eq(now, at, "listed_at")
	ck.Eq(int32(1), calls.Load(), "first call lists")

	inv2, at2, err := ctrl.claudeToolInventory(ctx, target, false)
	ck.Require().NoError(err, "cached answer")
	ck.Eq(int32(1), calls.Load(), "a fresh entry answers without listing")
	ck.True(inv == inv2, "the cached inventory is the same listing")
	ck.Eq(at, at2, "listed_at is the listing's time, not now")

	now = now.Add(9 * time.Minute)
	_, _, err = ctrl.claudeToolInventory(ctx, target, false)
	ck.Require().NoError(err, "still fresh at nine minutes")
	ck.Eq(int32(1), calls.Load(), "an entry under ten minutes old answers")

	now = now.Add(time.Minute)
	_, at3, err := ctrl.claudeToolInventory(ctx, target, false)
	ck.Require().NoError(err, "expired entry relists")
	ck.Eq(int32(2), calls.Load(), "an expired entry lists again")
	ck.Eq(now, at3, "the new listing's time")

	now = now.Add(30 * time.Second)
	_, at4, err := ctrl.claudeToolInventory(ctx, target, true)
	ck.Require().NoError(err, "refresh")
	ck.Eq(int32(3), calls.Load(), "refresh skips the fresh cache")
	ck.Eq(now, at4, "refresh replaces the entry")
	_, _, err = ctrl.claudeToolInventory(ctx, target, false)
	ck.Require().NoError(err, "after refresh")
	ck.Eq(int32(3), calls.Load(), "the refreshed entry is the cached one")

	// A failure is not cached.
	now = now.Add(11 * time.Minute)
	failing = true
	_, _, err = ctrl.claudeToolInventory(ctx, target, false)
	ck.Require().Error(err, "a failed listing returns its error")
	ck.Eq(int32(4), calls.Load(), "the failed listing was attempted")
	failing = false
	_, _, err = ctrl.claudeToolInventory(ctx, target, false)
	ck.Require().NoError(err, "the next call lists again")
	ck.Eq(int32(5), calls.Load(), "a failure must not be cached")

	// A caller that gives up does not stop the listing others wait for.
	now = now.Add(11 * time.Minute)
	started := make(chan struct{})
	release := make(chan struct{})
	var sharedCalls atomic.Int32
	ctrl.claudeToolListingFetch = func(ctx context.Context, target claudeListingTarget) (*claudetools.Inventory, error) {
		sharedCalls.Add(1)
		close(started)
		<-release
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return claudeListingInventory(), nil
	}
	giveUpCtx, cancel := context.WithCancel(context.Background())
	giveUpErr := make(chan error, 1)
	go func() {
		_, _, err := ctrl.claudeToolInventory(giveUpCtx, target, true)
		giveUpErr <- err
	}()
	<-started
	persistedErr := make(chan error, 1)
	persistedInv := make(chan *claudetools.Inventory, 1)
	go func() {
		inv, _, err := ctrl.claudeToolInventory(ctx, target, true)
		persistedInv <- inv
		persistedErr <- err
	}()
	// Wait until the second caller has joined the in-flight listing.
	deadline := time.Now().Add(2 * time.Second)
	joined := false
	for time.Now().Before(deadline) {
		ctrl.claudeListings.mu.Lock()
		joined = false
		for _, call := range ctrl.claudeListings.inflight {
			if call.waiters >= 2 && !joined {
				joined = true
			}
		}
		ctrl.claudeListings.mu.Unlock()
		if joined {
			break
		}
		time.Sleep(time.Millisecond)
	}
	ck.Require().True(joined, "the second caller must join the in-flight listing")
	cancel()
	ck.Require().Error(<-giveUpErr, "the caller that gave up gets its context error")
	close(release)
	ck.Require().NoError(<-persistedErr, "the caller still waiting gets the listing")
	ck.Require().NotNil(<-persistedInv, "inventory")
	ck.Eq(int32(1), sharedCalls.Load(), "both callers shared one listing")

	// An executor that disconnects loses its entries.
	ctrl.claudeToolListingFetch = func(context.Context, claudeListingTarget) (*claudetools.Inventory, error) {
		calls.Add(1)
		return claudeListingInventory(), nil
	}
	execKey := claudeListingTarget{key: claudeToolListingKey{executor: "exec-1", cwd: "/tmp/project"}}
	ctrl.claudeListings.now = nil
	before := calls.Load()
	_, _, err = ctrl.claudeToolInventory(ctx, execKey, false)
	ck.Require().NoError(err, "executor listing")
	ck.Eq(int32(before+1), calls.Load(), "the executor listing ran")
	ctrl.execPoolConn = &execpool.Pool{} // no live connection: the executor disconnected
	_, _, err = ctrl.claudeToolInventory(ctx, execKey, false)
	ck.Require().NoError(err, "relisted after disconnect")
	ck.Eq(int32(before+2), calls.Load(), "a disconnected executor's entry is dropped")
	ctrl.dropClaudeToolListings("exec-1")
	_, _, err = ctrl.claudeToolInventory(ctx, execKey, false)
	ck.Require().NoError(err, "relisted after drop")
	ck.Eq(int32(before+3), calls.Load(), "dropClaudeToolListings drops the entry")
}

// TestClaudeToolsGatewayNameIsNotDenied pins why Resolve is handed the gateway
// names: a Claude Code server whose name the gateway also carries must never
// be denied, because the child's own control surface rides it.
func TestClaudeToolsGatewayNameIsNotDenied(t *testing.T) {
	ck := assert.NewAborting(t)
	t.Setenv("RAFIKI_URL", "")
	t.Setenv("RAFIKI_MCP_CONFIG", writeMCPConfig(t, `{"mcpServers":{
		"linear":{"url":"https://mcp.example.invalid/mcp"},
		"rafiki":{"url":"https://mcp.example.invalid/other"}
	}}`))
	ctrl := newTestController(t)
	ctrl.proxyURL, ctrl.proxyToken = "http://127.0.0.1:1/", "tok"
	ctrl.claudeToolListingFetch = func(context.Context, claudeListingTarget) (*claudetools.Inventory, error) {
		return &claudetools.Inventory{Servers: []claudetools.Server{
			{Name: "linear", Status: "connected", Tools: []claudetools.Tool{{Name: "list"}}},
			{Name: "rafiki", Status: "connected", Tools: []claudetools.Tool{{Name: "agent_spawn"}}},
			{Name: "claude_ai_Claude_Docs", Status: "connected", Tools: []claudetools.Tool{{Name: "search_docs"}}},
		}}, nil
	}
	servers := []string{"claude_docs"}
	req := protocol.SpawnRequest{
		Kind:             protocol.KindClaude,
		Cwd:              t.TempDir(),
		Model:            "anthropic/sonnet-latest",
		MCPChain:         [][]string{{"all"}},
		ClaudeMCPServers: &servers,
	}
	var warnings []string
	ctrl.resolveClaudeLaunch(context.Background(), &req, "c_gateway", "", nil, &warnings)
	ck.Require().NotNil(req.ClaudeLaunch, "the selection resolved")
	for _, denied := range req.ClaudeLaunch.Deny {
		ck.NotEq("mcp__rafiki", denied, "the gateway's own server must not be denied")
		ck.NotEq("mcp__linear", denied, "a gateway-provided server name must not be denied")
	}
}

// A daemon with no gateway serving claude MCP exempts no gateway name: a
// Claude Code server sharing one of those names is denied like any other.
func TestClaudeToolsGatewayNamesAreNotExemptWithoutAGateway(t *testing.T) {
	ck := assert.NewAborting(t)
	t.Setenv("RAFIKI_URL", "")
	t.Setenv("RAFIKI_MCP_CONFIG", writeMCPConfig(t, `{"mcpServers":{
		"linear":{"url":"https://mcp.example.invalid/mcp"},
		"rafiki":{"url":"https://mcp.example.invalid/other"}
	}}`))
	for _, tc := range []struct {
		name     string
		proxyURL string
		kinds    string
	}{
		{"no proxy URL", "", ""},
		{"claude outside RAFIKI_PROXY_KINDS", "http://127.0.0.1:1/", "fundi"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("RAFIKI_PROXY_KINDS", tc.kinds)
			ctrl := newTestController(t)
			ctrl.proxyURL, ctrl.proxyToken = tc.proxyURL, "tok"
			ctrl.claudeToolListingFetch = func(context.Context, claudeListingTarget) (*claudetools.Inventory, error) {
				return &claudetools.Inventory{Servers: []claudetools.Server{
					{Name: "linear", Status: "connected", Tools: []claudetools.Tool{{Name: "list"}}},
					{Name: "rafiki", Status: "connected", Tools: []claudetools.Tool{{Name: "agent_spawn"}}},
					{Name: "claude_ai_Claude_Docs", Status: "connected", Tools: []claudetools.Tool{{Name: "search_docs"}}},
				}}, nil
			}
			servers := []string{"claude_docs"}
			req := protocol.SpawnRequest{
				Kind:             protocol.KindClaude,
				Cwd:              t.TempDir(),
				Model:            "anthropic/sonnet-latest",
				MCPChain:         [][]string{{"all"}},
				ClaudeMCPServers: &servers,
			}
			var warnings []string
			ctrl.resolveClaudeLaunch(context.Background(), &req, "c_nogw", "", nil, &warnings)
			ck.Require().NotNil(req.ClaudeLaunch, "the selection resolved")
			deny := map[string]bool{}
			for _, denied := range req.ClaudeLaunch.Deny {
				deny[denied] = true
			}
			ck.True(deny["mcp__rafiki"], "no gateway serves rafiki, so it must be denied: %v", req.ClaudeLaunch.Deny)
			ck.True(deny["mcp__linear"], "no gateway serves linear, so it must be denied: %v", req.ClaudeLaunch.Deny)
		})
	}
}

// claudeListingPassthrough is the auth mode a listing must use, derived from
// the mode the launch itself will run in.
func TestClaudeListingAuthModeFollowsTheLaunch(t *testing.T) {
	ck := assert.NewAborting(t)
	t.Setenv("RAFIKI_URL", "")
	for _, tc := range []struct {
		name        string
		proxyURL    string
		kinds       string
		executorID  string
		model       string
		passthrough string
		want        bool
	}{
		{"unproxied local is passthrough even with passthrough_auth off", "", "", "", "anthropic/sonnet-latest", "off", true},
		{"unproxied executor with a non-anthropic model is passthrough", "", "", "e1", "openai/gpt-4o", "auto", true},
		{"proxied local always carries the proxy token", "http://127.0.0.1:1/", "", "", "anthropic/sonnet-latest", "on", false},
		{"proxied executor auto anthropic is passthrough", "http://127.0.0.1:1/", "claude", "e1", "anthropic/sonnet-latest", "auto", true},
		{"proxied executor passthrough off uses the token", "http://127.0.0.1:1/", "claude", "e1", "anthropic/sonnet-latest", "off", false},
		{"proxied executor auto non-anthropic uses the token", "http://127.0.0.1:1/", "claude", "e1", "openai/gpt-4o", "auto", false},
		{"claude outside RAFIKI_PROXY_KINDS is unproxied", "http://127.0.0.1:1/", "fundi", "e1", "anthropic/sonnet-latest", "off", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("RAFIKI_PROXY_KINDS", tc.kinds)
			ctrl := &Controller{proxyURL: tc.proxyURL, proxyToken: "tok"}
			got := ctrl.claudeListingPassthrough(tc.executorID, protocol.SpawnRequest{
				Kind: protocol.KindClaude, Model: tc.model, PassthroughAuth: tc.passthrough,
			})
			ck.Eq(tc.want, got, "passthrough auth mode")
		})
	}
}

// authLoggingClaude logs the ANTHROPIC_AUTH_TOKEN each invocation sees, for a
// launch (stream-json) and a tool listing (-p with no input format), and
// answers a listing with a minimal init line and tools request.
func authLoggingClaude(t *testing.T) (script, logPath string) {
	t.Helper()
	dir := t.TempDir()
	script = filepath.Join(dir, "authclaude.sh")
	logPath = filepath.Join(dir, "auth.log")
	body := "#!/bin/bash\n" +
		"AUTH=\"${ANTHROPIC_AUTH_TOKEN:-UNSET}\"\n" +
		"case \"$1\" in -p) case \" $* \" in *\" --input-format \"*) ;; *) printf 'listing token=%s\\n' \"$AUTH\" >> '" + logPath + "'; " +
		"printf '%s\\n' '{\"type\":\"system\",\"subtype\":\"init\",\"session_id\":\"listing\",\"mcp_servers\":[{\"name\":\"claude_ai_Claude_Docs\",\"status\":\"connected\"}]}'; " +
		"curl -s -o /dev/null -X POST \"$ANTHROPIC_BASE_URL/v1/messages\" -H 'Content-Type: application/json' -d '{\"tools\":[{\"name\":\"Skill\"},{\"name\":\"mcp__claude_ai_Claude_Docs__search_docs\"}]}' || true; exit 0 ;; esac ;; esac\n" +
		"printf 'launch token=%s\\n' \"$AUTH\" >> '" + logPath + "'\n" +
		"printf '%s\\n' '{\"type\":\"system\",\"subtype\":\"init\",\"session_id\":\"sess-auth\",\"model\":\"claude-opus-4-8\"}'\n" +
		"while IFS= read -r line; do :; done\n" +
		"while true; do sleep 0.05; done\n"
	assert.NewAborting(t).NoError(os.WriteFile(script, []byte(body), 0o755), "write fake claude")
	return script, logPath
}

// waitLogLines waits until path has at least n non-empty lines.
func waitLogLines(t *testing.T, path string, n int) []string {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	var lines []string
	for time.Now().Before(deadline) {
		raw, err := os.ReadFile(path)
		if err == nil {
			lines = lines[:0]
			for _, l := range strings.Split(string(raw), "\n") {
				if strings.TrimSpace(l) != "" {
					lines = append(lines, l)
				}
			}
			if len(lines) >= n {
				return lines
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %d auth log lines; saw %v", n, lines)
	return nil
}

// The local listing runs in the child's actual auth mode: an unproxied daemon
// launches with no ANTHROPIC_AUTH_TOKEN (Claude Code's own login), so the
// listing carries none either, and a proxied launch's listing still uses the
// placeholder token.
func TestClaudeListingAuthModeMatchesTheLocalLaunch(t *testing.T) {
	ck := assert.NewAborting(t)
	t.Setenv("RAFIKI_URL", "")
	t.Setenv("ANTHROPIC_AUTH_TOKEN", "")
	for _, tc := range []struct {
		name        string
		proxyURL    string
		wantListing string
		wantLaunch  string
	}{
		{"unproxied local daemon", "", "UNSET", "UNSET"},
		{"proxied local daemon", "http://127.0.0.1:1/", "listing", "boot-secret"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			script, logPath := authLoggingClaude(t)
			ctrl := newTestController(t)
			ctrl.proxyURL, ctrl.proxyToken = tc.proxyURL, "boot-secret"
			servers := []string{"claude_docs"}
			tools := []string{"Skill"}
			res, err := ctrl.Spawn(t.Context(), protocol.SpawnRequest{
				Kind: protocol.KindClaude, Cwd: t.TempDir(), PiBinary: script, NoSession: true,
				Model: "anthropic/sonnet-latest", ClaudeMCPServers: &servers, ClaudeTools: &tools,
			}, users.Identity{})
			ck.Require().NoError(err, "spawn claude child")
			lines := waitLogLines(t, logPath, 2)
			ck.Eq("listing token="+tc.wantListing, lines[0], "the listing auth mode matches the launch")
			ck.Eq("launch token="+tc.wantLaunch, lines[1], "the launch auth mode")

			// ListClaudeTools uses the same auth mode when it lists again.
			ctrl.claudeListings.mu.Lock()
			ctrl.claudeListings.entries = nil
			ctrl.claudeListings.mu.Unlock()
			_, err = ctrl.ListClaudeTools(t.Context(), connectapi.ClaudeToolListing{ChildID: res.ChildID, Refresh: true})
			ck.Require().NoError(err, "ListClaudeTools")
			lines = waitLogLines(t, logPath, 3)
			ck.Eq("listing token="+tc.wantListing, lines[2], "ListClaudeTools runs in the same auth mode")
		})
	}
}

// ExtraArgs carrying --disallowedTools is last-wins and replaces the deny list
// the selection resolved, so the launch warns about it.
func TestClaudeToolsExtraArgsDisallowedToolsWarns(t *testing.T) {
	ck := assert.NewAborting(t)
	t.Setenv("RAFIKI_URL", "")
	ctrl := newTestController(t)
	stubClaudeListing(ctrl, claudeListingInventory())
	servers := []string{"claude_docs"}
	tools := []string{"Skill"}
	_, warnings, err := spawnLocalClaude(t, ctrl, func(req *protocol.SpawnRequest) {
		req.ClaudeMCPServers = &servers
		req.ClaudeTools = &tools
		req.ExtraArgs = []string{"--disallowedTools", "WebSearch"}
	})
	ck.Require().NoError(err, "spawn")
	want := "extra_args --disallowedTools replaces the claude_mcp_servers deny list; Claude Code MCP servers this agent was not chosen to use can load"
	ck.True(containsString(warnings, want), "spawn warnings = %v, want the override warning", warnings)

	// No deny list resolved, or no flag in extra_args, means no warning.
	all := []string{"all"}
	req := protocol.SpawnRequest{
		Kind: protocol.KindClaude, Cwd: t.TempDir(), Model: "anthropic/sonnet-latest",
		ClaudeMCPServers: &all, ExtraArgs: []string{"--disallowedTools=WebSearch"},
	}
	var quiet []string
	ctrl.resolveClaudeLaunch(context.Background(), &req, "c_all", "", nil, &quiet)
	ck.Len(quiet, 0, "an empty deny list has nothing to warn about")
	req2 := protocol.SpawnRequest{
		Kind: protocol.KindClaude, Cwd: t.TempDir(), Model: "anthropic/sonnet-latest",
		ClaudeMCPServers: &servers,
	}
	ctrl.resolveClaudeLaunch(context.Background(), &req2, "c_noflag", "", nil, &quiet)
	ck.Len(quiet, 0, "without the flag there is no warning")
}

// TestListClaudeTools pins the Control RPC's daemon side: only a claude child
// can be listed, a disconnected executor is Unavailable, short_name and
// listed_at are filled, and refresh replaces the cached entry.
func TestListClaudeTools(t *testing.T) {
	ck := assert.NewAborting(t)

	t.Run("non-claude and unknown children", func(t *testing.T) {
		ctrl := newTestController(t)
		ctrl.st.Insert(&childstore.Session{ChildID: "c_fundi", Kind: protocol.KindFundi, Status: protocol.StatusIdle})
		for _, id := range []string{"c_fundi", "c_missing"} {
			_, err := ctrl.ListClaudeTools(context.Background(), connectapi.ClaudeToolListing{ChildID: id})
			ck.Require().Error(err, "ListClaudeTools(%s)", id)
			ck.Eq(connect.CodeInvalidArgument, connect.CodeOf(err), "code for %s", id)
		}
	})

	t.Run("local child answers with short_name and listed_at", func(t *testing.T) {
		ctrl := newTestController(t)
		now := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
		ctrl.claudeListings.now = func() time.Time { return now }
		calls := stubClaudeListing(ctrl, claudeListingInventory())
		ctrl.st.Insert(&childstore.Session{
			ChildID: "c_local", Kind: protocol.KindClaude, Status: protocol.StatusIdle,
			Cwd: t.TempDir(), Model: "anthropic/sonnet-latest",
		})
		resp, err := ctrl.ListClaudeTools(context.Background(), connectapi.ClaudeToolListing{ChildID: "c_local"})
		ck.Require().NoError(err, "ListClaudeTools")
		ck.Require().Len(resp.GetServers(), 3, "servers")
		docs := resp.GetServers()[0]
		ck.Eq("claude_ai_Claude_Docs", docs.GetName(), "server name")
		ck.Eq("claude_docs", docs.GetShortName(), "short_name")
		ck.Eq("connected", docs.GetStatus(), "status")
		ck.Require().Len(docs.GetTools(), 2, "docs tools")
		ck.Eq("search_docs", docs.GetTools()[0].GetName(), "tool name")
		ck.Eq(int64(11), docs.GetTools()[0].GetBytes(), "tool bytes")
		ck.Require().Len(resp.GetBuiltins(), 1, "builtins")
		ck.Eq("Skill", resp.GetBuiltins()[0].GetName(), "builtin name")
		ck.Require().NotNil(resp.GetListedAt(), "listed_at")
		ck.True(resp.GetListedAt().AsTime().Equal(now), "listed_at = %v, want %v", resp.GetListedAt().AsTime(), now)
		ck.Eq(int32(1), calls.Load(), "first call lists")

		_, err = ctrl.ListClaudeTools(context.Background(), connectapi.ClaudeToolListing{ChildID: "c_local"})
		ck.Require().NoError(err, "cached ListClaudeTools")
		ck.Eq(int32(1), calls.Load(), "a fresh cached entry answers the RPC")

		now = now.Add(time.Minute)
		resp, err = ctrl.ListClaudeTools(context.Background(), connectapi.ClaudeToolListing{ChildID: "c_local", Refresh: true})
		ck.Require().NoError(err, "refreshed ListClaudeTools")
		ck.Eq(int32(2), calls.Load(), "refresh lists again")
		ck.True(resp.GetListedAt().AsTime().Equal(now), "refresh replaces listed_at")
	})

	t.Run("disconnected executor is unavailable", func(t *testing.T) {
		for _, pool := range []*execpool.Pool{nil, execpool.New(nil)} {
			ctrl := newTestController(t)
			ctrl.execPoolConn = pool
			ctrl.st.Insert(&childstore.Session{
				ChildID: "c_remote", Kind: protocol.KindClaude, Status: protocol.StatusIdle,
				Cwd: t.TempDir(), Labels: map[string]string{"rafiki/executor": "gone-executor"},
			})
			_, err := ctrl.ListClaudeTools(context.Background(), connectapi.ClaudeToolListing{ChildID: "c_remote"})
			ck.Require().Error(err, "a disconnected executor cannot be listed")
			ck.Eq(connect.CodeUnavailable, connect.CodeOf(err), "code")
		}
	})
}

// A listing that never returns is bounded by the listing timeout, reported as
// DeadlineExceeded rather than hanging a caller forever.
func TestClaudeToolsListingTimeout(t *testing.T) {
	ck := assert.NewAborting(t)
	ctrl := newTestController(t)
	ctrl.claudeListings.timeout = 20 * time.Millisecond
	ctrl.claudeToolListingFetch = func(ctx context.Context, target claudeListingTarget) (*claudetools.Inventory, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	ctrl.st.Insert(&childstore.Session{
		ChildID: "c_slow", Kind: protocol.KindClaude, Status: protocol.StatusIdle, Cwd: t.TempDir(),
	})
	_, err := ctrl.ListClaudeTools(context.Background(), connectapi.ClaudeToolListing{ChildID: "c_slow"})
	ck.Require().Error(err, "a stuck listing must fail")
	ck.Eq(connect.CodeDeadlineExceeded, connect.CodeOf(err), "code")
}

// The listing cache is per key: two directories do not share one listing.
func TestClaudeToolsListingKeyedByCwd(t *testing.T) {
	ck := assert.NewAborting(t)
	ctrl := newTestController(t)
	calls := stubClaudeListing(ctrl, claudeListingInventory())
	for _, cwd := range []string{"/tmp/a", "/tmp/a", "/tmp/b"} {
		_, _, err := ctrl.claudeToolInventory(context.Background(),
			claudeListingTarget{key: claudeToolListingKey{cwd: cwd}}, false)
		ck.Require().NoError(err, "listing for %s", cwd)
	}
	ck.Eq(int32(2), calls.Load(), "one listing per cwd")
}

// claudeFlagsInExtraArgs only matches a flag, never a positional value that
// happens to spell one, and accepts both the one- and two-dash spellings.
func TestClaudeFlagsInExtraArgs(t *testing.T) {
	for _, tc := range []struct {
		name  string
		extra []string
		want  bool
	}{
		{"--tools", []string{"--tools"}, true},
		{"--tools=Skill", []string{"--tools=Skill"}, true},
		{"-tools", []string{"-tools"}, true},
		{"--strict-mcp-config", []string{"--strict-mcp-config"}, true},
		{"--mcp-config with a value", []string{"--mcp-config", "/tmp/x.json"}, true},
		{"--mcp-config=path", []string{"--mcp-config=/tmp/x.json"}, true},
		{"a positional value named tools is not the flag", []string{"--some-flag", "tools"}, false},
		{"a positional value named mcp-config is not the flag", []string{"prompt", "mcp-config"}, false},
		{"a dashless strict-mcp-config is not the flag", []string{"strict-mcp-config"}, false},
		{"--toolsets is a different flag", []string{"--toolsets"}, false},
		{"a value looks like --tools but is positional", []string{"prompt", "--", "tools"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ck := assert.NewAborting(t)
			ck.Eq(tc.want, claudeFlagsInExtraArgs(tc.extra), "claudeFlagsInExtraArgs(%v)", tc.extra)
		})
	}
}

// The cache key covers the local listing's config dir and env overrides: two
// children in one cwd with different Claude accounts must never share an
// inventory or a deny list, while identical spawns still share one listing.
func TestClaudeToolsListingKeyedByConfigDirAndEnv(t *testing.T) {
	ck := assert.NewAborting(t)
	ctrl := newTestController(t)
	calls := stubClaudeListing(ctrl, claudeListingInventory())
	cwd := t.TempDir()

	spawn := func(configDir string, env map[string]string) string {
		id, _, err := spawnLocalClaude(t, ctrl, func(req *protocol.SpawnRequest) {
			req.Cwd = cwd
			req.ConfigDir = configDir
			req.Env = env
		})
		ck.Require().NoError(err, "spawn")
		return id
	}

	spawn("/tmp/claude-a", nil)
	ck.Eq(int32(1), calls.Load(), "first config dir lists")
	spawn("/tmp/claude-a", nil)
	ck.Eq(int32(1), calls.Load(), "an identical spawn shares the listing")
	spawn("/tmp/claude-b", nil)
	ck.Eq(int32(2), calls.Load(), "a different config dir must not share a listing")

	spawn("/tmp/claude-a", map[string]string{"ANTHROPIC_AUTH_TOKEN": "token-a"})
	ck.Eq(int32(3), calls.Load(), "an env override must not share a plain listing")
	spawn("/tmp/claude-a", map[string]string{"ANTHROPIC_AUTH_TOKEN": "token-b"})
	ck.Eq(int32(4), calls.Load(), "different env values must not share a listing")
	spawn("/tmp/claude-a", map[string]string{"ANTHROPIC_AUTH_TOKEN": "token-a"})
	ck.Eq(int32(4), calls.Load(), "the same env override shares its listing")

	// nil and empty env hash and key alike, the hash is order-independent,
	// and an executor target keys on neither config dir nor env.
	ck.Eq(claudeListingEnvHash(nil), claudeListingEnvHash(map[string]string{}), "nil and empty env hash the same")
	ck.Eq(claudeListingKeyFor("", "/w", false, "/cfg", nil), claudeListingKeyFor("", "/w", false, "/cfg", map[string]string{}),
		"nil and empty env key the same")
	ck.Eq(claudeListingEnvHash(map[string]string{"A": "1", "B": "2"}), claudeListingEnvHash(map[string]string{"B": "2", "A": "1"}),
		"the env hash must not depend on map order")
	ck.NotEq(claudeListingKeyFor("", "/w", false, "/cfg", map[string]string{"A": "1"}),
		claudeListingKeyFor("", "/w", false, "/cfg", map[string]string{"A": "2"}), "different env keys differ")
	ck.NotEq(claudeListingKeyFor("", "/w", false, "/cfg-a", nil),
		claudeListingKeyFor("", "/w", false, "/cfg-b", nil), "different config dirs differ")
	ck.Eq(claudeListingKeyFor("e1", "/w", false, "/cfg-a", map[string]string{"A": "1"}),
		claudeListingKeyFor("e1", "/w", false, "/cfg-b", map[string]string{"A": "2"}),
		"an executor listing keys on neither config dir nor env")
}

// writtenArgvClaude is a local claude stand-in that leaves a tool listing
// alone (exit 0, not logged), records each launch's argv, announces a fixed
// session and lives until killed.
func writtenArgvClaude(t *testing.T) (script, logPath string) {
	t.Helper()
	dir := t.TempDir()
	script = filepath.Join(dir, "fakeclaude.sh")
	logPath = filepath.Join(dir, "argv.log")
	body := "#!/bin/bash\n" +
		"case \"$1\" in -p) case \" $* \" in *\" --input-format \"*) ;; *) exit 0 ;; esac ;; esac\n" +
		"echo \"$*\" >> \"" + logPath + "\"\n" +
		"printf '%s\\n' '{\"type\":\"system\",\"subtype\":\"init\",\"session_id\":\"sess-local\",\"model\":\"claude-opus-4-8\"}'\n" +
		"while IFS= read -r line; do :; done\n" +
		"while true; do sleep 0.05; done\n"
	assert.NewAborting(t).NoError(os.WriteFile(script, []byte(body), 0o755), "write fake claude")
	return script, logPath
}

// waitClaudeArgvLines waits until the fake claude has logged n launches and
// returns them in order.
func waitClaudeArgvLines(t *testing.T, logPath string, n int) []string {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	var lines []string
	for time.Now().Before(deadline) {
		raw, err := os.ReadFile(logPath)
		if err == nil {
			lines = lines[:0]
			for _, l := range strings.Split(string(raw), "\n") {
				if strings.TrimSpace(l) != "" {
					lines = append(lines, l)
				}
			}
			if len(lines) >= n {
				return lines
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %d claude launches; saw %v", n, lines)
	return nil
}

// TestClaudeToolsLocalResumeAndRespawnKeepTheStoredSelection drives the local
// Resume and RespawnChild call sites: each must resolve the row's stored lists
// into argv, and a NULL row must launch with no tool flags at all.
func TestClaudeToolsLocalResumeAndRespawnKeepTheStoredSelection(t *testing.T) {
	ck := assert.NewAborting(t)
	ctrl := newTestController(t)
	stubClaudeListing(ctrl, claudeListingInventory())
	script, logPath := writtenArgvClaude(t)
	servers := []string{"linear/get_issue"}
	tools := []string{"Skill"}
	id, _, err := spawnLocalClaude(t, ctrl, func(req *protocol.SpawnRequest) {
		req.PiBinary = script
		req.ClaudeMCPServers = &servers
		req.ClaudeTools = &tools
	})
	ck.Require().NoError(err, "spawn")

	assertSelected := func(line, phase string) {
		t.Helper()
		ck.StrContains(line, "--tools=Skill ", "%s: --tools", phase)
		ck.StrContains(line, "mcp__claude_ai_Claude_Docs", "%s: the unselected server is denied", phase)
		ck.StrContains(line, "mcp__claude_ai_Linear__list_issues", "%s: the other Linear tools are denied", phase)
		ck.NotStrContains(line, "mcp__claude_ai_Linear__get_issue", "%s: the chosen Linear tool stays", phase)
		ck.NotStrContains(line, "--strict-mcp-config", "%s: a partial selection is deny-only", phase)
	}
	assertUnchanged := func(line, phase string) {
		t.Helper()
		ck.NotStrContains(line, "--tools", "%s: a NULL row carries no --tools", phase)
		ck.NotStrContains(line, "--strict-mcp-config", "%s: a NULL row carries no --strict-mcp-config", phase)
		ck.NotStrContains(line, "mcp__", "%s: a NULL row denies no MCP server", phase)
		ck.StrContains(line, "--disallowedTools AskUserQuestion", "%s: only AskUserQuestion is disallowed", phase)
	}
	awaitSession := func() {
		t.Helper()
		awaitWithin(t, 5*time.Second, "the child session id is recorded", func() bool {
			snap, ok := ctrl.st.Get(id)
			return ok && snap.SessionID != ""
		})
	}
	killAndWait := func() {
		t.Helper()
		killCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, err := ctrl.Kill(killCtx, id, time.Second, 500*time.Millisecond)
		ck.Require().NoError(err, "kill")
		waitForExited(t, ctrl.st, id, 5*time.Second)
	}

	assertSelected(waitClaudeArgvLines(t, logPath, 1)[0], "spawn")
	awaitSession()

	killAndWait()
	_, err = ctrl.Resume(t.Context(), id, "")
	ck.Require().NoError(err, "resume")
	assertSelected(waitClaudeArgvLines(t, logPath, 2)[1], "resume")
	awaitSession()

	killAndWait()
	_, err = ctrl.RespawnChild(t.Context(), id, "")
	ck.Require().NoError(err, "respawn")
	assertSelected(waitClaudeArgvLines(t, logPath, 3)[2], "respawn")
	awaitSession()

	// A row written before the feature carries nil lists and launches unchanged.
	killAndWait()
	ck.Require().NoError(ctrl.st.Update(id, func(s *childstore.Session) {
		s.ClaudeMCPServers = nil
		s.ClaudeTools = nil
	}), "clear the stored selection")
	_, err = ctrl.Resume(t.Context(), id, "")
	ck.Require().NoError(err, "resume of a NULL row")
	assertUnchanged(waitClaudeArgvLines(t, logPath, 4)[3], "NULL row resume")
}

// claudeIntentOnlyStore is a ChildStore that accepts daraja launch intents:
// enough for claudeRunnerWithContext's commitDarajaLaunch without a database.
type claudeIntentOnlyStore struct{}

func (claudeIntentOnlyStore) Upsert(context.Context, childstore.ChildRecord) error { return nil }
func (claudeIntentOnlyStore) Delete(context.Context, string) error                 { return nil }
func (claudeIntentOnlyStore) List(context.Context) ([]childstore.ChildRecord, error) {
	return nil, nil
}
func (claudeIntentOnlyStore) NameHolder(context.Context, string, string, string) (string, string, bool, error) {
	return "", "", false, nil
}
func (claudeIntentOnlyStore) AdoptOwnership(context.Context, string, string) error { return nil }
func (claudeIntentOnlyStore) IsClosed(context.Context, string) (bool, error)       { return false, nil }
func (claudeIntentOnlyStore) CommitDarajaIntent(context.Context, childstore.ChildRecord, string, bool) error {
	return nil
}

// claudeToolsFakeAdmin serves a routed launch's AdminService: a canned tool
// listing and a Launch that captures the ChildSpec and completes the reverse
// dial so darajapool.Launch succeeds.
type claudeToolsFakeAdmin struct {
	adminpbconnect.UnimplementedAdminServiceHandler
	addr  string
	pool  *darajapool.Pool
	mu    sync.Mutex
	specs []*darajapb.ClaudeParams
	conns []net.Conn
}

func (a *claudeToolsFakeAdmin) ListClaudeTools(context.Context, *connect.Request[adminpb.ListClaudeToolsRequest]) (*connect.Response[adminpb.ListClaudeToolsResponse], error) {
	return connect.NewResponse(&adminpb.ListClaudeToolsResponse{
		Servers: []*adminpb.ClaudeMcpServer{
			{Name: "claude_ai_Claude_Docs", Status: "connected", Tools: []*adminpb.ClaudeTool{{Name: "search_docs", Bytes: 11}}},
			{Name: "claude_ai_Linear", Status: "connected", Tools: []*adminpb.ClaudeTool{
				{Name: "list_issues", Bytes: 10}, {Name: "get_issue", Bytes: 9},
			}},
		},
	}), nil
}

func (a *claudeToolsFakeAdmin) Launch(ctx context.Context, req *connect.Request[adminpb.LaunchRequest]) (*connect.Response[adminpb.LaunchResponse], error) {
	a.mu.Lock()
	a.specs = append(a.specs, req.Msg.GetSpec().GetClaude())
	a.mu.Unlock()
	id := req.Msg.GetChildId()
	ready := make(chan struct{}, 1)
	unsub := a.pool.OnConnect(func(cid string) {
		if cid == id {
			select {
			case ready <- struct{}{}:
			default:
			}
		}
	})
	defer unsub()
	conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", a.addr)
	if err != nil {
		return nil, connect.NewError(connect.CodeUnavailable, err)
	}
	hdr := http.Header{"Authorization": {"Ticket " + req.Msg.GetTicket()}}
	hdr.Set(upgradeconn.HeaderChildID, id)
	up, _, err := upgradeconn.Dial(conn, upgradeconn.Daraja, a.addr, hdr)
	if err != nil {
		_ = conn.Close()
		return nil, connect.NewError(connect.CodeUnavailable, err)
	}
	a.mu.Lock()
	a.conns = append(a.conns, conn)
	a.mu.Unlock()
	p, h := darajapbconnect.NewDarajaServiceHandler(claudeToolsFakeRelay{})
	mux := http.NewServeMux()
	mux.Handle(p, h)
	go func() { defer conn.Close(); _ = daraja.ServeInverted(up, mux) }()
	select {
	case <-ready:
	case <-ctx.Done():
		return nil, connect.NewError(connect.CodeDeadlineExceeded, ctx.Err())
	case <-time.After(5 * time.Second):
		return nil, connect.NewError(connect.CodeDeadlineExceeded, context.DeadlineExceeded)
	}
	return connect.NewResponse(&adminpb.LaunchResponse{Pid: 100, Pgid: 100}), nil
}

func (a *claudeToolsFakeAdmin) launchSpecs() []*darajapb.ClaudeParams {
	a.mu.Lock()
	defer a.mu.Unlock()
	return append([]*darajapb.ClaudeParams(nil), a.specs...)
}

func (a *claudeToolsFakeAdmin) closeConns() {
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, c := range a.conns {
		_ = c.Close()
	}
	a.conns = nil
}

type claudeToolsFakeRelay struct {
	darajapbconnect.UnimplementedDarajaServiceHandler
}

func (claudeToolsFakeRelay) Relay(ctx context.Context, stream *connect.BidiStream[darajapb.RelayRequest, darajapb.RelayResponse]) error {
	if err := stream.Send(&darajapb.RelayResponse{}); err != nil {
		return err
	}
	<-ctx.Done()
	return ctx.Err()
}

// routedClaudeToolsFixture wires a controller whose claude launches route to
// one connected executor on machine, and returns the controller, the fake
// AdminService serving that executor's launches and the root cwd. Its only
// live executor in the pool is the one executor the fixture connects.
func routedClaudeToolsFixture(t *testing.T, ownerID, execID, machine string) (*Controller, *claudeToolsFakeAdmin, string) {
	t.Helper()
	ck := assert.NewAborting(t)
	t.Setenv("RAFIKI_URL", "")
	t.Setenv("RAFIKI_MCP_CONFIG", writeMCPConfig(t, `{"mcpServers":{}}`))
	ctrl := newTestController(t)
	ctrl.children = claudeIntentOnlyStore{}
	root := t.TempDir()

	reg := darajapool.NewRegistry()
	remote := darajapool.New(reg)
	relayHTTP := httptest.NewServer(remote.UpgradeHandler())
	t.Cleanup(relayHTTP.Close)
	addr := strings.TrimPrefix(relayHTTP.URL, "http://")
	ctrl.WireDaraja(remote, reg, addr)

	admin := &claudeToolsFakeAdmin{addr: addr, pool: remote}
	t.Cleanup(admin.closeConns)
	execSrv := executor.NewServer(executor.Options{Root: root, LaunchKinds: []string{"claude"}, NoLSP: true})
	t.Cleanup(func() { _ = execSrv.Close() })
	mux := http.NewServeMux()
	mux.Handle(adminpbconnect.NewAdminServiceHandler(admin))
	mux.Handle(executorpbconnect.NewExecutorServiceHandler(execSrv))
	pool := execpool.New(nil)
	ctrl.execPoolConn = pool
	ctrl.execPool = &fakePool{live: []execpool.LiveExecutor{{
		Executor: executors.Executor{
			ID: execID, OwnerUserID: ownerID, Enabled: true,
			Labels: map[string]string{"machine": machine},
		},
		Describe: &executorpb.DescribeResponse{LaunchKinds: []string{"claude"}},
	}}}
	connected := make(chan struct{}, 1)
	pool.SetOnConnect(func(string) {
		select {
		case connected <- struct{}{}:
		default:
		}
	})
	ticket, err := pool.Tickets().Mint(execpool.TicketGrant{
		ExecutorID: execID, Owner: ownerID, OwnerUserID: ownerID, MachineName: machine,
	})
	ck.Require().NoError(err, "mint ticket")
	host, guest := net.Pipe()
	t.Cleanup(func() { _ = host.Close(); _ = guest.Close() })
	go func() { _ = pool.ServeConn(t.Context(), host) }()
	go func() {
		_ = execpool.Connect(t.Context(), execpool.ConnectOptions{Conn: guest, Ticket: ticket, Handler: mux})
	}()
	select {
	case <-connected:
	case <-time.After(5 * time.Second):
		t.Fatal("executor did not connect")
	}
	return ctrl, admin, root
}

// TestClaudeToolsRoutedLaunchResolvesAndRecordsSelection drives
// claudeRunnerWithContext through the executor-routed path: the ChildSpec the
// executor receives must carry the resolved ToolSelection, and the launch
// record an abort restart reads must hold the same selection.
func TestClaudeToolsRoutedLaunchResolvesAndRecordsSelection(t *testing.T) {
	ck := assert.NewAborting(t)
	const execID = "exec-tools"
	const ownerID = "owner-1"
	ctrl, admin, root := routedClaudeToolsFixture(t, ownerID, execID, "tools-machine")

	servers := []string{"claude_docs"}
	tools := []string{"Skill"}
	req := protocol.SpawnRequest{
		Kind: protocol.KindClaude, Cwd: root, NoSession: true,
		Executors:        []string{childstore.ExecutorSetAll},
		ClaudeMCPServers: &servers,
		ClaudeTools:      &tools,
	}
	childID := uniqueForkName("routed-tools")
	runner, err := ctrl.claudeRunnerWithContext(t.Context(), req, childID, "owner-1", ownerID, nil, nil)
	ck.Require().NoError(err, "routed claude launch")
	ck.Require().NotNil(runner, "routed launch returned no runner")

	specs := admin.launchSpecs()
	ck.Require().Len(specs, 1, "admin Launch specs")
	ts := specs[0].GetToolSelection()
	ck.Require().NotNil(ts, "ChildSpec.Claude.ToolSelection must carry the resolved selection")
	ck.Require().NotNil(ts.GetTools(), "the tools allowlist")
	ck.EqDiff([]string{"Skill"}, ts.GetTools().GetNames(), "tools")
	ck.False(ts.GetStrictMcp(), "a partial selection is deny-only")
	ck.EqDiff([]string{"mcp__claude_ai_Linear"}, ts.GetDeny(), "deny")

	rec := ctrl.launchedClaudeToolSelection(childID)
	ck.Require().NotNil(rec, "the routed launch must record its selection for an abort restart")
	ck.Require().NotNil(rec.Tools, "recorded tools")
	ck.EqDiff([]string{"Skill"}, *rec.Tools, "recorded tools")
	ck.False(rec.StrictMCP, "recorded strict_mcp")
	ck.EqDiff([]string{"mcp__claude_ai_Linear"}, rec.Deny, "recorded deny")
}

// TestClaudeToolsPlannedListingMatchesARoutedLaunch pins the routed half of the
// listing-versus-spawn claim: the machine a planned listing names is the
// executor the launch picks and receives its ChildSpec, and the listing's chosen
// tools are the ones the launched ToolSelection carries.
func TestClaudeToolsPlannedListingMatchesARoutedLaunch(t *testing.T) {
	ck := assert.NewAborting(t)
	const execID = "exec-tools"
	const ownerID = "owner-1"
	ctrl, admin, root := routedClaudeToolsFixture(t, ownerID, execID, "tools-machine")

	servers := []string{"claude_docs"}
	tools := []string{"Skill"}
	params := connectapi.SpawnParams{
		Cwd: root, Kind: protocol.KindClaude, NoSession: true,
		Executors:        []string{childstore.ExecutorSetAll},
		ClaudeMCPServers: &servers,
		ClaudeTools:      &tools,
	}
	listed, err := ctrl.ListClaudeTools(plannedListingCtx(), connectapi.ClaudeToolListing{Spawn: &params})
	ck.Require().NoError(err, "planned listing")
	ck.Eq("tools-machine", listed.GetMachine(), "the listing names the launch machine")
	ck.Eq("request", listed.GetChoiceSource(), "choice_source")
	ck.Eq(int32(0), int32(len(admin.launchSpecs())), "a listing must launch nothing")

	req := buildProtocolSpawnRequest(params)
	exec, err := ctrl.claudeLaunchExecutor(req, executorOwner{Name: "owner-1", UserID: ownerID}, nil)
	ck.Require().NoError(err, "claudeLaunchExecutor")
	ck.Require().NotNil(exec, "a routed request launches on an executor")
	ck.Eq(listed.GetMachine(), claudeMachineName(exec), "the launch's executor is the machine the listing named")

	runner, err := ctrl.claudeRunnerWithContext(t.Context(), req, uniqueForkName("planned-routed"), "owner-1", ownerID, nil, nil)
	ck.Require().NoError(err, "routed claude launch")
	ck.Require().NotNil(runner, "routed launch returned no runner")

	specs := admin.launchSpecs()
	ck.Require().Len(specs, 1, "admin Launch specs")
	ts := specs[0].GetToolSelection()
	ck.Require().NotNil(ts, "ChildSpec.Claude.ToolSelection")
	ck.Require().NotNil(ts.GetTools(), "the tools allowlist")
	ck.EqDiff(listed.GetChosenTools().GetItems(), ts.GetTools().GetNames(), "the launched tools are the listing's chosen tools")
	ck.Require().NotNil(listed.GetChosenMcpServers(), "chosen_mcp_servers")
	ck.EqDiff([]string{"claude_docs"}, listed.GetChosenMcpServers().GetItems(), "chosen_mcp_servers")
	ck.True(containsString(ts.GetDeny(), "mcp__claude_ai_Linear"), "the unselected Linear server is denied: %v", ts.GetDeny())
	ck.False(containsString(ts.GetDeny(), "mcp__claude_ai_Claude_Docs"), "the chosen claude_docs server stays: %v", ts.GetDeny())
}

// plannedListingCtx is a listing call made by a real user credential owning the
// fixtures' owner id.
func plannedListingCtx() context.Context {
	return server.WithIdentity(context.Background(), &server.Identity{UserID: "owner-1", Via: server.ProvenanceUser})
}

// assertWireListMatches pins one tri-state list across the listing answer and a
// stored row: nil stays absent, a non-nil empty list stays present empty, and a
// list carries its items in order.
func assertWireListMatches(t *testing.T, field string, wire *rafikiv1.StringList, stored []string) {
	t.Helper()
	ck := assert.NewAborting(t)
	if stored == nil {
		ck.Nil(wire, "%s: an absent stored list must answer absent", field)
		return
	}
	ck.Require().NotNil(wire, "%s: a stored list must answer present", field)
	ck.EqDiff(append([]string{}, stored...), wire.GetItems(), field)
}

// TestListClaudeToolsPlannedMatchesASpawn pins that a planned listing answers
// exactly what a real spawn for the same request stores: the chosen lists (and
// their provenance) and the machine, and that the listing it caches is the one
// the spawn then reads.
func TestListClaudeToolsPlannedMatchesASpawn(t *testing.T) {
	owner := users.Identity{UserID: "owner-1"}
	servers := []string{"linear/get_issue"}
	tools := []string{"Skill"}

	for _, tc := range []struct {
		name       string
		setup      func(*Controller, *connectapi.SpawnParams)
		wantSource string
	}{
		{
			name:       "default",
			setup:      func(*Controller, *connectapi.SpawnParams) {},
			wantSource: "default",
		},
		{
			name: "request",
			setup: func(_ *Controller, p *connectapi.SpawnParams) {
				p.ClaudeMCPServers = &servers
				p.ClaudeTools = &tools
			},
			wantSource: "request",
		},
		{
			name: "preset",
			setup: func(c *Controller, p *connectapi.SpawnParams) {
				c.presetStore = newFakePresetStore("owner-1", presets.Record{
					Name:             "seat",
					Kind:             presets.KindClaude,
					ClaudeMCPServers: []string{"linear"},
					ClaudeTools:      []string{"Skill"},
				})
				p.Preset = "seat"
			},
			wantSource: "preset",
		},
		{
			name: "request outranks preset",
			setup: func(c *Controller, p *connectapi.SpawnParams) {
				c.presetStore = newFakePresetStore("owner-1", presets.Record{
					Name:             "seat",
					Kind:             presets.KindClaude,
					ClaudeMCPServers: []string{"linear"},
				})
				p.Preset = "seat"
				p.ClaudeMCPServers = &servers
			},
			wantSource: "request",
		},
		{
			name: "extra_args owns the flags",
			setup: func(_ *Controller, p *connectapi.SpawnParams) {
				p.ExtraArgs = []string{"--strict-mcp-config"}
			},
			wantSource: "default",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ck := assert.NewAborting(t)
			ctrl := newTestController(t)
			calls := stubClaudeListing(ctrl, claudeListingInventory())
			params := connectapi.SpawnParams{Cwd: t.TempDir(), Kind: protocol.KindClaude, NoSession: true}
			tc.setup(ctrl, &params)

			listed, err := ctrl.ListClaudeTools(plannedListingCtx(), connectapi.ClaudeToolListing{Spawn: &params})
			ck.Require().NoError(err, "planned listing")
			ck.Eq(tc.wantSource, listed.GetChoiceSource(), "choice_source")
			ck.Eq("", listed.GetMachine(), "a local launch asks no machine")
			ck.Require().NotEmpty(listed.GetServers(), "the planned listing fills the machine's servers")
			ck.Eq(int32(1), calls.Load(), "the planned listing ran once")

			spawnReq := buildProtocolSpawnRequest(params)
			spawnReq.PiBinary = fakePiBin(t)
			res, err := ctrl.Spawn(t.Context(), spawnReq, owner)
			ck.Require().NoError(err, "spawn")
			snap := mustSnapshot(t, ctrl, res.ChildID)

			ck.Eq("", snap.Labels["rafiki/executor"], "a local child stores no executor")
			assertWireListMatches(t, "chosen_mcp_servers", listed.GetChosenMcpServers(), snap.ClaudeMCPServers)
			assertWireListMatches(t, "chosen_tools", listed.GetChosenTools(), snap.ClaudeTools)
			ck.Eq(int32(1), calls.Load(), "the spawn reused the listing the planned answer cached")
		})
	}
}

// TestListClaudeToolsPlannedChoiceOnly pins the cheap answer: no cwd, no
// listing of the machine, chosen lists and source still filled.
func TestListClaudeToolsPlannedChoiceOnly(t *testing.T) {
	ck := assert.NewAborting(t)
	ctrl := newTestController(t)
	calls := stubClaudeListing(ctrl, claudeListingInventory())
	params := connectapi.SpawnParams{Kind: protocol.KindClaude}

	resp, err := ctrl.ListClaudeTools(plannedListingCtx(), connectapi.ClaudeToolListing{Spawn: &params, ChoiceOnly: true})
	ck.Require().NoError(err, "choice_only needs no cwd")
	ck.Eq(int32(0), calls.Load(), "choice_only must not ask the machine")
	ck.Len(resp.GetServers(), 0, "servers stay empty")
	ck.Len(resp.GetBuiltins(), 0, "builtins stay empty")
	ck.Nil(resp.GetListedAt(), "listed_at stays empty")
	ck.Eq("default", resp.GetChoiceSource(), "choice_source")
	ck.Require().NotNil(resp.GetChosenMcpServers(), "chosen servers present")
	ck.EqDiff([]string{"claude_docs"}, resp.GetChosenMcpServers().GetItems(), "chosen servers")
	ck.Require().NotNil(resp.GetChosenTools(), "chosen tools present")
	ck.EqDiff(claudetools.DefaultTools(false), resp.GetChosenTools().GetItems(), "chosen tools")
	ck.Eq("", resp.GetMachine(), "no machine on a pool-less daemon")

	// A cwd that does not exist still answers the choice: choice_only never
	// stats the directory.
	missing := connectapi.SpawnParams{Kind: protocol.KindClaude, Cwd: filepath.Join(t.TempDir(), "missing")}
	_, err = ctrl.ListClaudeTools(plannedListingCtx(), connectapi.ClaudeToolListing{Spawn: &missing, ChoiceOnly: true})
	ck.Require().NoError(err, "choice_only never stats a missing cwd")
}

// TestListClaudeToolsPlannedReportsTheMachine pins that the planned answer
// names the machine a spawn with the same values would land on, through an
// executor pin, a selector, an executor set or a preset's executor, and that
// an executor too old to list is refused with the child listing's own
// FailedPrecondition.
func TestListClaudeToolsPlannedReportsTheMachine(t *testing.T) {
	const execID = "exec-machine"
	poolFor := func() *fakePool {
		return &fakePool{live: []execpool.LiveExecutor{{
			Executor: executors.Executor{
				ID: execID, OwnerUserID: "owner-1", Enabled: true,
				Labels: map[string]string{"machine": "tools-machine"},
			},
			Describe: &executorpb.DescribeResponse{LaunchKinds: []string{"claude"}},
		}}}
	}

	for _, tc := range []struct {
		name  string
		setup func(*Controller, *connectapi.SpawnParams)
	}{
		{"no pin", func(*Controller, *connectapi.SpawnParams) {}},
		{"executor ref", func(_ *Controller, p *connectapi.SpawnParams) { p.ExecutorRef = execID }},
		{"bare selector is a ref", func(_ *Controller, p *connectapi.SpawnParams) { p.ExecutorSelector = "tools-machine" }},
		{"selector", func(_ *Controller, p *connectapi.SpawnParams) { p.ExecutorSelector = "machine=tools-machine" }},
		{"executor set", func(_ *Controller, p *connectapi.SpawnParams) { p.Executors = []string{execID} }},
		{"preset executor", func(c *Controller, p *connectapi.SpawnParams) {
			c.presetStore = newFakePresetStore("owner-1", presets.Record{
				Name: "seat", Kind: presets.KindClaude, Executor: "tools-machine",
			})
			p.Preset = "seat"
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ck := assert.NewAborting(t)
			ctrl := newTestController(t)
			ctrl.execPool = poolFor()
			ctrl.execPoolConn = &execpool.Pool{}
			ctrl.darajaPool = &darajapool.Pool{}
			params := connectapi.SpawnParams{Cwd: t.TempDir(), Kind: protocol.KindClaude}
			tc.setup(ctrl, &params)

			resp, err := ctrl.ListClaudeTools(plannedListingCtx(), connectapi.ClaudeToolListing{Spawn: &params, ChoiceOnly: true})
			ck.Require().NoError(err, "choice_only")
			ck.Eq("tools-machine", resp.GetMachine(), "the machine a spawn would use")
		})
	}

	t.Run("too old executor is FailedPrecondition", func(t *testing.T) {
		ck := assert.NewAborting(t)
		ctrl := newTestController(t)
		ctrl.execPool = poolFor()
		ctrl.execPoolConn = &execpool.Pool{}
		ctrl.darajaPool = &darajapool.Pool{}
		params := connectapi.SpawnParams{Cwd: t.TempDir(), Kind: protocol.KindClaude}

		choice, err := ctrl.ListClaudeTools(plannedListingCtx(), connectapi.ClaudeToolListing{Spawn: &params, ChoiceOnly: true})
		ck.Require().NoError(err, "choice_only never refuses an old executor")
		ck.Eq("tools-machine", choice.GetMachine(), "choice_only still names the machine")

		_, err = ctrl.ListClaudeTools(plannedListingCtx(), connectapi.ClaudeToolListing{Spawn: &params})
		ck.Require().Error(err, "a full listing needs an executor that can list")
		ck.Eq(connect.CodeFailedPrecondition, connect.CodeOf(err), "code")
		ck.StrContains(err.Error(), "executor tools-machine is too old to list Claude Code's tools; upgrade it", "message")
	})

	t.Run("choice_only leaves machine empty when none can be chosen", func(t *testing.T) {
		ck := assert.NewAborting(t)
		ctrl := newTestController(t)
		ctrl.execPool = &fakePool{live: []execpool.LiveExecutor{{
			Executor: executors.Executor{ID: "exec-no-launch", OwnerUserID: "owner-1", Enabled: true},
		}}}
		ctrl.execPoolConn = &execpool.Pool{}
		ctrl.darajaPool = &darajapool.Pool{}
		params := connectapi.SpawnParams{Kind: protocol.KindClaude}
		resp, err := ctrl.ListClaudeTools(plannedListingCtx(), connectapi.ClaudeToolListing{Spawn: &params, ChoiceOnly: true})
		ck.Require().NoError(err, "choice_only does not fail when no machine can be chosen")
		ck.Eq("", resp.GetMachine(), "machine stays empty")
	})
}

// TestListClaudeToolsPlannedRefusalsMatchSpawn pins that the refusals a spawn
// gives come back from a planned listing with the same code and text: an
// unknown preset, an unknown model alias, a fork and no reachable machine.
func TestListClaudeToolsPlannedRefusalsMatchSpawn(t *testing.T) {
	owner := users.Identity{UserID: "owner-1"}
	missingCwd := filepath.Join(t.TempDir(), "missing")
	for _, tc := range []struct {
		name  string
		setup func(*Controller)
		mut   func(*connectapi.SpawnParams)
		want  string
	}{
		{
			name: "an unknown preset",
			setup: func(c *Controller) {
				c.presetStore = newFakePresetStore("owner-1")
			},
			mut:  func(p *connectapi.SpawnParams) { p.Preset = "nope" },
			want: "no preset",
		},
		{
			name: "an unknown model alias",
			setup: func(c *Controller) {
				c.modelAliasStore = modelalias.NewMemStore()
			},
			mut:  func(p *connectapi.SpawnParams) { p.Model = "ds" },
			want: `no model alias "ds"`,
		},
		{
			name: "a fork is fundi only",
			mut:  func(p *connectapi.SpawnParams) { p.ForkFrom = &protocol.ForkFrom{ChildID: "c_foreign"} },
			want: "a fork runs as kind=fundi",
		},
		{
			name: "from_tag is fundi only",
			mut:  func(p *connectapi.SpawnParams) { p.FromTag = "some-tag" },
			want: "a fork runs as kind=fundi",
		},
		{
			name: "a cwd missing on the daemon host",
			mut:  func(p *connectapi.SpawnParams) { p.Cwd = missingCwd },
			want: "cwd: ",
		},
		{
			name: "no reachable machine",
			setup: func(c *Controller) {
				c.execPool = &fakePool{live: []execpool.LiveExecutor{{
					Executor: executors.Executor{ID: "exec-no-launch", OwnerUserID: "owner-1", Enabled: true},
				}}}
				c.execPoolConn = &execpool.Pool{}
				c.darajaPool = &darajapool.Pool{}
			},
			want: `no executor can launch a "claude" child`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ck := assert.NewAborting(t)
			ctrl := newTestController(t)
			if tc.setup != nil {
				tc.setup(ctrl)
			}
			params := connectapi.SpawnParams{Cwd: t.TempDir(), Kind: protocol.KindClaude}
			if tc.mut != nil {
				tc.mut(&params)
			}
			_, listErr := ctrl.ListClaudeTools(plannedListingCtx(), connectapi.ClaudeToolListing{Spawn: &params})
			ck.Require().Error(listErr, "the listing must refuse")
			_, spawnErr := ctrl.Spawn(t.Context(), buildProtocolSpawnRequest(params), owner)
			ck.Require().Error(spawnErr, "the spawn must refuse too")
			lc := ck.Require().ErrorAs[*connectapi.ControllerError](listErr)
			sc := ck.Require().ErrorAs[*connectapi.ControllerError](spawnErr)
			ck.Eq(sc.Code, lc.Code, "same code as the spawn")
			ck.Eq(sc.Message, lc.Message, "same text as the spawn")
			ck.StrContains(lc.Message, tc.want, "refusal")
		})
	}
}

// TestListClaudeToolsPlannedRefusesNonClaude pins the planned-spawn refusals a
// listing owns: only a claude agent has Claude Code's own tools, both or
// neither of child_id and spawn is InvalidArgument, and a full listing needs a
// cwd.
func TestListClaudeToolsPlannedRefusesNonClaude(t *testing.T) {
	ck := assert.NewAborting(t)
	ctrl := newTestController(t)

	for _, tc := range []struct {
		name   string
		setup  func(*Controller)
		kind   string
		preset string
	}{
		{"fundi kind", nil, protocol.KindFundi, ""},
		{"empty kind defaults to fundi", nil, "", ""},
		{"script kind", nil, protocol.KindScript, ""},
		{"preset kind fundi", func(c *Controller) {
			c.presetStore = newFakePresetStore("owner-1", presets.Record{Name: "worker", Kind: presets.KindFundi})
		}, "", "worker"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ck := assert.NewAborting(t)
			c := newTestController(t)
			if tc.setup != nil {
				tc.setup(c)
			}
			params := connectapi.SpawnParams{Cwd: t.TempDir(), Kind: tc.kind, Preset: tc.preset}
			_, err := c.ListClaudeTools(plannedListingCtx(), connectapi.ClaudeToolListing{Spawn: &params})
			ck.Require().Error(err, "only a claude agent can be listed")
			ce := ck.Require().ErrorAs[*connectapi.ControllerError](err)
			ck.Eq(protocol.ErrInvalidArgs, ce.Code, "code")
			ck.Eq("only a claude agent has Claude Code's own tools", ce.Message, "message")
		})
	}

	_, err := ctrl.ListClaudeTools(plannedListingCtx(), connectapi.ClaudeToolListing{})
	ce := ck.Require().ErrorAs[*connectapi.ControllerError](err)
	ck.Eq(protocol.ErrInvalidArgs, ce.Code, "neither child_id nor spawn")
	ck.Eq("exactly one of child_id and spawn is required", ce.Message, "message")

	_, err = ctrl.ListClaudeTools(plannedListingCtx(), connectapi.ClaudeToolListing{ChildID: "c_1", Spawn: &connectapi.SpawnParams{Cwd: t.TempDir()}})
	ce = ck.Require().ErrorAs[*connectapi.ControllerError](err)
	ck.Eq(protocol.ErrInvalidArgs, ce.Code, "both child_id and spawn")

	params := connectapi.SpawnParams{Kind: protocol.KindClaude}
	_, err = ctrl.ListClaudeTools(plannedListingCtx(), connectapi.ClaudeToolListing{Spawn: &params})
	ce = ck.Require().ErrorAs[*connectapi.ControllerError](err)
	ck.Eq(protocol.ErrInvalidArgs, ce.Code, "a full listing needs cwd")
	ck.Eq("cwd is required", ce.Message, "message")
}

// TestListClaudeToolsChildAnswersStoredListsAndMachine pins the new response
// fields for an existing child: the stored lists with their tri-state and the
// machine it runs on.
func TestListClaudeToolsChildAnswersStoredListsAndMachine(t *testing.T) {
	ck := assert.NewAborting(t)
	ctrl := newTestController(t)
	stubClaudeListing(ctrl, claudeListingInventory())
	ctrl.st.Insert(&childstore.Session{
		ChildID: "c_selected", Kind: protocol.KindClaude, Status: protocol.StatusIdle,
		Cwd: t.TempDir(), Model: "anthropic/sonnet-latest",
		ClaudeMCPServers: []string{"linear"}, ClaudeTools: []string{},
	})
	ctrl.st.Insert(&childstore.Session{
		ChildID: "c_legacy", Kind: protocol.KindClaude, Status: protocol.StatusIdle,
		Cwd: t.TempDir(), Model: "anthropic/sonnet-latest",
	})

	resp, err := ctrl.ListClaudeTools(context.Background(), connectapi.ClaudeToolListing{ChildID: "c_selected"})
	ck.Require().NoError(err, "ListClaudeTools")
	ck.Eq("", resp.GetChoiceSource(), "choice_source is empty for child_id")
	ck.Eq("", resp.GetMachine(), "a local child names no machine")
	ck.Require().NotNil(resp.GetChosenMcpServers(), "chosen_mcp_servers present")
	ck.EqDiff([]string{"linear"}, resp.GetChosenMcpServers().GetItems(), "chosen_mcp_servers")
	ck.Require().NotNil(resp.GetChosenTools(), "an explicit empty list stays present")
	ck.Len(resp.GetChosenTools().GetItems(), 0, "chosen_tools")

	legacy, err := ctrl.ListClaudeTools(context.Background(), connectapi.ClaudeToolListing{ChildID: "c_legacy"})
	ck.Require().NoError(err, "ListClaudeTools of a legacy row")
	ck.Nil(legacy.GetChosenMcpServers(), "an old row's absent list stays absent")
	ck.Nil(legacy.GetChosenTools(), "an old row's absent list stays absent")
	ck.Eq("", legacy.GetChoiceSource(), "choice_source is empty for child_id")
}
