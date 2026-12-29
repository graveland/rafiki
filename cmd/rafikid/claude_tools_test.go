// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/claudetools"
	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/execpool"
	"go.graveland.dev/rafiki/pkg/executors"
	"go.graveland.dev/rafiki/pkg/presets"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/proxyenv"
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

// TestListClaudeTools pins the Control RPC's daemon side: only a claude child
// can be listed, a disconnected executor is Unavailable, short_name and
// listed_at are filled, and refresh replaces the cached entry.
func TestListClaudeTools(t *testing.T) {
	ck := assert.NewAborting(t)

	t.Run("non-claude and unknown children", func(t *testing.T) {
		ctrl := newTestController(t)
		ctrl.st.Insert(&childstore.Session{ChildID: "c_fundi", Kind: protocol.KindFundi, Status: protocol.StatusIdle})
		for _, id := range []string{"c_fundi", "c_missing"} {
			_, err := ctrl.ListClaudeTools(context.Background(), id, false)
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
		resp, err := ctrl.ListClaudeTools(context.Background(), "c_local", false)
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

		_, err = ctrl.ListClaudeTools(context.Background(), "c_local", false)
		ck.Require().NoError(err, "cached ListClaudeTools")
		ck.Eq(int32(1), calls.Load(), "a fresh cached entry answers the RPC")

		now = now.Add(time.Minute)
		resp, err = ctrl.ListClaudeTools(context.Background(), "c_local", true)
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
			_, err := ctrl.ListClaudeTools(context.Background(), "c_remote", false)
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
	_, err := ctrl.ListClaudeTools(context.Background(), "c_slow", false)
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
