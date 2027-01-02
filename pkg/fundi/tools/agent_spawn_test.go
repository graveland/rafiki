// SPDX-License-Identifier: Apache-2.0

package tools

import (
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"go.graveland.dev/rafiki/pkg/protocol"

	"github.com/multigres/testkit/assert"
)

// agent_spawn's new preset/narrowing fields must arrive at the spawner
// verbatim, with the tri-state intact: "tools": [] is a non-nil empty slice
// (a request for none), an absent field is nil (no request).
func TestAgentSpawnCopiesPresetFields(t *testing.T) {
	c := assert.NewCollecting(t)
	sp := &fakeSpawner{}
	reg, ctx := newAgentTools(t, sp)
	in := `{"prompt":"do it","preset":"default:implementer","thinking":"high",` +
		`"append_system_prompt":"be terse","tools":[],"skills":["x"],"context_files":false}`
	if _, err := reg.Execute(ctx, "agent_spawn", json.RawMessage(in)); err != nil {
		t.Fatalf("agent_spawn: %v", err)
	}
	c.Require().Len(sp.spawned, 1, "want 1 spawn, got %d", len(sp.spawned))
	spec := sp.spawned[0]
	c.Eq("default:implementer", spec.Preset, "Preset =")
	c.Eq("high", spec.Thinking, "Thinking =")
	c.Eq("be terse", spec.AppendSystemPrompt, "AppendSystemPrompt =")
	c.False(spec.Tools == nil || len(*spec.Tools) != 0, `"tools":[] arrived as %#v, want a non-nil pointer to an empty slice`, spec.Tools)
	c.False(spec.Skills == nil || len(*spec.Skills) != 1 || (*spec.Skills)[0] != "x", "Skills arrived as %#v, want [x]", spec.Skills)
	c.Nil(spec.MCPServers, "absent mcp_servers arrived as")
	c.False(spec.ContextFiles == nil || *spec.ContextFiles != false, `"context_files":false arrived as %#v, want a pointer to false`, spec.ContextFiles)

	// A spawn without any of the fields must arrive with none of them set:
	// absent means no request, not a default.
	sp2 := &fakeSpawner{}
	reg2, ctx2 := newAgentTools(t, sp2)
	_, err := reg2.Execute(ctx2, "agent_spawn", json.RawMessage(`{"prompt":"x"}`))
	c.Require().NoError(err, "agent_spawn")
	got := sp2.spawned[0]
	c.False(got.Preset != "" || got.Thinking != "" || got.AppendSystemPrompt != "", "absent string fields arrived as %q/%q/%q, want all empty", got.Preset, got.Thinking, got.AppendSystemPrompt)
	c.False(got.Tools != nil || got.Skills != nil || got.MCPServers != nil || got.ContextFiles != nil, "absent pointer fields arrived as %#v/%#v/%#v/%#v, want all nil", got.Tools, got.Skills, got.MCPServers, got.ContextFiles)
}

// The MCP face excises the span between "You will be notified" and "Keep
// doing your own work" from this description. If either marker moves or
// vanishes, that excision silently slices different text — so their presence
// and order are pinned.
func TestAgentSpawnDescriptionKeepsExcisionMarkers(t *testing.T) {
	c := assert.NewCollecting(t)
	d := agentSpawnDescription
	notif := strings.Index(d, "You will be notified")
	keep := strings.Index(d, "Keep doing your own work")
	c.Require().False(notif < 0 || keep < 0, "agent_spawn description lost an excision marker: \"You will be notified\" at %d, \"Keep doing your own work\" at %d", notif, keep)
	c.LessOrEqual(keep, notif, "excision markers out of order: \"You will be notified\" at %d, \"Keep doing your own work\" at", notif)
}

// TestAgentSpawnSandboxRequiresScope pins the brief's rule that `scope` is
// required inside the sandbox block: an omitted scope is an error, never a
// default, exactly as an omitted mount kind is.
func TestAgentSpawnSandboxRequiresScope(t *testing.T) {
	c := assert.NewCollecting(t)
	sp := &fakeSpawner{}
	reg, ctx := newAgentTools(t, sp)

	for _, in := range []string{
		`{"prompt":"x","sandbox":{"image":"img:1"}}`,
		`{"prompt":"x","sandbox":{"scope":""}}`,
	} {
		_, err := reg.Execute(ctx, "agent_spawn", json.RawMessage(in))
		if err == nil {
			t.Errorf("%s: want an error for a missing scope, got nil", in)
			continue
		}
		c.StrContains(err.Error(), "sandbox.scope is required", "missing scope")
	}

	_, err := reg.Execute(ctx, "agent_spawn", json.RawMessage(`{"prompt":"x","sandbox":{"scope":"all"}}`))
	if err == nil {
		t.Fatal("want an error for an unknown scope")
	}
	c.StrContains(err.Error(), "sandbox.scope must be", "unknown scope")
	c.Empty(sp.spawned, "a refused sandbox block must not spawn, got %d", len(sp.spawned))
}

// TestAgentSpawnSandboxReachesSpawner pins that a valid sandbox block is parsed
// at the tool and reaches SpawnSpec.Sandbox verbatim (the field the daemon maps
// onto SpawnRequest.sandbox), with the same flat typed fields sandbox_create
// takes minus name/ttl.
func TestAgentSpawnSandboxReachesSpawner(t *testing.T) {
	c := assert.NewAborting(t)
	sp := &fakeSpawner{}
	reg, ctx := newAgentTools(t, sp)

	in := `{"prompt":"do it","sandbox":{"scope":"subtree","image":"rafiki/sandbox:1",` +
		`"launcher":"greyshift","workdir":"/work","network":"none","memory_bytes":1024,` +
		`"cpus":1.5,"pids_limit":64,` +
		`"mounts":[{"target":"/work","kind":"ro","host_path":"/srv/repos/a"},` +
		`{"target":"/scratch","kind":"rw"}]}}`
	if _, err := reg.Execute(ctx, "agent_spawn", json.RawMessage(in)); err != nil {
		t.Fatalf("agent_spawn: %v", err)
	}
	c.Require().Len(sp.spawned, 1, "want 1 spawn, got %d", len(sp.spawned))
	sb := sp.spawned[0].Sandbox
	c.Require().NotNil(sb, "SpawnSpec.Sandbox is nil")
	c.Eq(protocol.ScopeSubtree, sb.Scope, "Scope")
	c.Eq("rafiki/sandbox:1", sb.Image, "Image")
	c.Eq("greyshift", sb.Launcher, "Launcher")
	c.Eq("/work", sb.Workdir, "Workdir")
	c.Eq(protocol.NetworkNone, sb.Network, "Network")
	c.Eq(int64(1024), sb.MemoryBytes, "MemoryBytes")
	c.Eq(1.5, sb.CPUs, "CPUs")
	c.Eq(int64(64), sb.PidsLimit, "PidsLimit")
	c.Eq("", sb.Name, "a spawn-block sandbox carries no Name")
	c.Eq(time.Duration(0), sb.TTL, "a spawn-block sandbox carries no TTL")
	c.Len(sb.Mounts, 2, "Mounts")
	c.EqDeep(protocol.SandboxMount{Target: "/work", Kind: protocol.MountRO, HostPath: "/srv/repos/a"}, sb.Mounts[0], "mount 0")
	c.EqDeep(protocol.SandboxMount{Target: "/scratch", Kind: protocol.MountRW}, sb.Mounts[1], "mount 1")

	// An absent block leaves SpawnSpec.Sandbox nil — no sandbox, not an empty one.
	sp2 := &fakeSpawner{}
	reg2, ctx2 := newAgentTools(t, sp2)
	if _, err := reg2.Execute(ctx2, "agent_spawn", json.RawMessage(`{"prompt":"x"}`)); err != nil {
		t.Fatalf("agent_spawn: %v", err)
	}
	c.Nil(sp2.spawned[0].Sandbox, "absent sandbox block arrived as %#v, want nil", sp2.spawned[0].Sandbox)
}

// TestAgentSpawnSandboxSchemaRequiresScope pins the schema half: the sandbox
// property requires scope, and its mounts items require target and kind with the
// same kind enum sandbox_create uses.
func TestAgentSpawnSandboxSchemaRequiresScope(t *testing.T) {
	c := assert.NewCollecting(t)
	schema := sandboxSchemaJSON(t, &AgentSpawnBlueprint{})
	props := schema["properties"].(map[string]any)
	sandbox, ok := props["sandbox"].(map[string]any)
	c.Require().True(ok, "agent_spawn has no sandbox property")
	c.EqDiff([]string{"scope"}, toStrings(sandbox["required"].([]any)), "sandbox required")

	sbProps := sandbox["properties"].(map[string]any)
	scope := sbProps["scope"].(map[string]any)
	c.EqDiff([]string{"self", "subtree"}, toStrings(scope["enum"].([]any)), "scope enum")
	items := sbProps["mounts"].(map[string]any)["items"].(map[string]any)
	c.EqDiff([]string{"target", "kind"}, toStrings(items["required"].([]any)), "sandbox mounts items required")
	kind := items["properties"].(map[string]any)["kind"].(map[string]any)
	c.EqDiff([]string{"ro", "rw", "ephemeral"}, toStrings(kind["enum"].([]any)), "sandbox mount kind enum")
	network := sbProps["network"].(map[string]any)
	c.EqDiff([]string{"egress", "none"}, toStrings(network["enum"].([]any)), "sandbox network enum")
}

// TestAgentSpawnPrefillParsed pins that agent_spawn parses its prefill list
// at the tool (a malformed entry fails the call instead of failing inside
// the child) and that the parsed entries reach SpawnSpec.Prefill verbatim.
func TestAgentSpawnPrefillParsed(t *testing.T) {
	t.Run("entries reach SpawnSpec", func(t *testing.T) {
		c := assert.NewAborting(t)
		sp := &fakeSpawner{}
		reg, ctx := newAgentTools(t, sp)
		in := `{"prompt":"do it","prefill":["CLAUDE.md","pkg/prefill/prefill.go:10-40","src/**/*.rs"]}`
		_, err := reg.Execute(ctx, "agent_spawn", json.RawMessage(in))
		c.NoError(err, "agent_spawn")
		c.Len(sp.spawned, 1, "want 1 spawn, got %d", len(sp.spawned))
		spec := sp.spawned[0]
		want := []struct {
			path       string
			start, end int
		}{
			{"CLAUDE.md", 0, 0},
			{"pkg/prefill/prefill.go", 10, 40},
			{"src/**/*.rs", 0, 0},
		}
		c.Len(spec.Prefill, len(want), "Prefill")
		for i, w := range want {
			if spec.Prefill[i].Path != w.path || spec.Prefill[i].Start != w.start || spec.Prefill[i].End != w.end {
				t.Errorf("Prefill[%d] = %+v, want %s:%d-%d", i, spec.Prefill[i], w.path, w.start, w.end)
			}
		}
	})

	t.Run("bad range errors without spawning", func(t *testing.T) {
		c := assert.NewCollecting(t)
		sp := &fakeSpawner{}
		reg, ctx := newAgentTools(t, sp)
		_, err := reg.Execute(ctx, "agent_spawn", json.RawMessage(`{"prompt":"x","prefill":["f.go:40-10"]}`))
		c.Require().Error(err, "want an error for a bad range, got nil")
		if !strings.HasPrefix(err.Error(), "agent_spawn: prefill: ") {
			t.Errorf("error = %q, want it wrapped as agent_spawn: prefill: …", err)
		}
		c.Empty(sp.spawned, "a failed parse must not spawn, got %d spawns", len(sp.spawned))
	})
}

// A child can only discover that the model string carries routing brackets from
// these two descriptions: agent_spawn names the suffix and where it is
// described, and agent_models carries every key the parser accepts, the :batch
// refusal, and the post-spawn verb.
func TestAgentModelsDescribesTheRoutingBrackets(t *testing.T) {
	c := assert.NewCollecting(t)
	var desc string
	for _, p := range (AgentSpawnBlueprint{}).InputSchema().Properties {
		if p.Name == "model" {
			desc = p.Description
		}
	}
	c.StrContains(desc, "agent_models", "agent_spawn's model does not say where the routing suffix is described")
	c.StrContains(desc, "[routing] suffix", "agent_spawn's model does not name the routing suffix")
	for _, want := range []string{
		"[", "sort=", "price|throughput|latency|balanced", "quant=", "prefer=", "only=", "exclude=", "nodata", "zdr",
		":batch", "agent_route",
	} {
		c.StrContains(agentModelsDescription, want, "agent_models description missing %q", want)
	}
}

// Every agent that can spawn pays for this text on every request, so its size
// is bounded, and the detail it leaves out is reachable: each skill it names
// must exist in the corpus the daemon ships.
func TestAgentSpawnTextIsShortAndNamesRealSkills(t *testing.T) {
	c := assert.NewCollecting(t)
	schema := (AgentSpawnBlueprint{}).InputSchema().JSON()
	c.LessOrEqual(9_500, len(agentSpawnDescription)+len(schema), "agent_spawn's description and schema, in bytes")

	names := regexp.MustCompile(`rafiki:([a-z-]+)`).FindAllStringSubmatch(agentSpawnDescription, -1)
	c.Len(names, 3, "skills named by agent_spawn")
	for _, m := range names {
		_, err := os.Stat(filepath.Join("..", "..", "..", "skills", m[1], "SKILL.md"))
		c.NoError(err, "agent_spawn names a skill that does not exist")
	}

	// A model that never loads a skill must still learn these from the tool.
	all := agentSpawnDescription + string(schema)
	for _, want := range []string{"end your turn", "must stand alone", "Prefer a `preset`", "git worktree", "a claude agent cannot run in one", "are lost with the container", "Each sets exactly one of text and memory", "without calling agent_result you are NOT told"} {
		c.StrContains(all, want, "agent_spawn text")
	}
}

func TestAgentSpawnNotifyRejectsUnknownValue(t *testing.T) {
	c := assert.NewCollecting(t)
	sp := &fakeSpawner{}
	reg, ctx := newAgentTools(t, sp)

	_, err := reg.Execute(ctx, "agent_spawn", json.RawMessage(`{"prompt":"x","notify":"none"}`))
	c.Require().Error(err, "notify=none accepted")
	c.StrContains(err.Error(), `notify must be "all" or "result"`, "error text")
	c.Empty(sp.spawned, "a refused notify must not spawn")
}

func TestAgentSpawnNotifyForwardedToSpec(t *testing.T) {
	for _, v := range []string{"", "all", "result"} {
		c := assert.NewAborting(t)
		sp := &fakeSpawner{}
		reg, ctx := newAgentTools(t, sp)
		in := `{"prompt":"x"}`
		if v != "" {
			in = `{"prompt":"x","notify":"` + v + `"}`
		}
		_, err := reg.Execute(ctx, "agent_spawn", json.RawMessage(in))
		c.Require().NoError(err, "agent_spawn notify=%q", v)
		c.Require().Len(sp.spawned, 1, "spawns")
		c.Eq(v, sp.spawned[0].Notify, "SpawnSpec.Notify for %q", v)
	}
}

func TestAgentSpawnSchemaHasNotifyEnum(t *testing.T) {
	c := assert.NewCollecting(t)
	var found bool
	for _, p := range (AgentSpawnBlueprint{}).InputSchema().Properties {
		if p.Name == "notify" {
			found = true
			c.EqDiff([]string{"all", "result"}, p.Enum, "notify enum")
		}
	}
	c.True(found, "agent_spawn has no notify property")
	c.StrContains(agentSpawnDescription, `unless you set notify to "result"`, "description qualifies the periodic ping")
}

func TestAgentResultDescriptionMentionsSilentTurnEnd(t *testing.T) {
	assert.NewCollecting(t).StrContains(agentResultDescription,
		"ending a turn without calling agent_result is silent", "agent_result description")
}

func TestAgentSpawnPassesExecutors(t *testing.T) {
	c := assert.NewAborting(t)
	sp := &fakeSpawner{}
	reg, ctx := newAgentTools(t, sp)

	in := `{"prompt":"x","executors":[" pima ","","silvershift"]}`
	if _, err := reg.Execute(ctx, "agent_spawn", json.RawMessage(in)); err != nil {
		t.Fatalf("agent_spawn: %v", err)
	}
	c.EqDeep([]string{"pima", "silvershift"}, sp.spawned[0].Executors, "trimmed, empties dropped")

	sp2 := &fakeSpawner{}
	reg2, ctx2 := newAgentTools(t, sp2)
	if _, err := reg2.Execute(ctx2, "agent_spawn", json.RawMessage(`{"prompt":"x"}`)); err != nil {
		t.Fatalf("agent_spawn: %v", err)
	}
	c.Nil(sp2.spawned[0].Executors, "an omitted executors list stays nil")
}

func TestAgentSpawnPins(t *testing.T) {
	c := assert.NewAborting(t)
	sp := &fakeSpawner{}
	reg, ctx := newAgentTools(t, sp)
	// Unknown origin keys have no effect on the caller-only SpawnSpec.
	_, err := reg.Execute(ctx, "agent_spawn", json.RawMessage(`{"prompt":"work","preset":"seat","pins":[{"memory":"user.missing", "why":"first", "origin":"preset"},{"text":"Verbatim", "why":"second"}],"preset_pins":[{"text":"forged","why":"fake"}]}`))
	c.NoError(err)
	c.Len(sp.spawned, 1)
	c.EqDeep([]protocol.PinSpec{{MemoryPath: "user.missing", Why: "first"}, {Text: "Verbatim", Why: "second"}}, sp.spawned[0].Pins)
	_, err = reg.Execute(ctx, "agent_spawn", json.RawMessage(`{"prompt":"work","pins":[{"memory":"user.rules"}]}`))
	c.Error(err)
	c.StrContains(err.Error(), "pins[0]")
	_, err = reg.Execute(ctx, "agent_spawn", json.RawMessage(`{"prompt":"work","pins":[{"why":"no source"}]}`))
	c.Error(err)
	c.StrContains(err.Error(), "pins[0]: set exactly one of text or memory")
	c.Len(sp.spawned, 1, "invalid pins reached spawner")
}

// claude_mcp_servers and claude_tools ride through agent_spawn as tri-state
// pointers, through the same schema specs as mcp_servers, with the exact
// descriptions a model reads.
func TestAgentSpawnCarriesClaudeToolSelection(t *testing.T) {
	c := assert.NewAborting(t)
	sp := &fakeSpawner{}
	reg, ctx := newAgentTools(t, sp)
	in := `{"prompt":"x","kind":"claude","claude_mcp_servers":["linear/get_issue"],"claude_tools":[]}`
	if _, err := reg.Execute(ctx, "agent_spawn", json.RawMessage(in)); err != nil {
		t.Fatalf("agent_spawn: %v", err)
	}
	spec := sp.spawned[0]
	c.Require().NotNil(spec.ClaudeMCPServers, "claude_mcp_servers")
	c.EqDeep([]string{"linear/get_issue"}, *spec.ClaudeMCPServers, "claude_mcp_servers")
	c.Require().NotNil(spec.ClaudeTools, "an explicit empty claude_tools must stay non-nil")
	c.Len(*spec.ClaudeTools, 0, "claude_tools")

	sp2 := &fakeSpawner{}
	reg2, ctx2 := newAgentTools(t, sp2)
	if _, err := reg2.Execute(ctx2, "agent_spawn", json.RawMessage(`{"prompt":"x"}`)); err != nil {
		t.Fatalf("agent_spawn: %v", err)
	}
	c.Nil(sp2.spawned[0].ClaudeMCPServers, "absent claude_mcp_servers")
	c.Nil(sp2.spawned[0].ClaudeTools, "absent claude_tools")

	props := map[string]SchemaProperty{}
	for _, p := range (AgentSpawnBlueprint{}).InputSchema().Properties {
		props[p.Name] = p
	}
	c.Eq("Claude Code's own MCP servers a claude agent gets, by name (linear, slack, notion, claude_docs) or server/tool for single tools. Omit for none. Name only what the task needs: some are very large. Creating a Claude artifact needs claude_docs. Servers that rafiki provides are mcp_servers.",
		props["claude_mcp_servers"].Description, "claude_mcp_servers description")
	c.Eq("Claude Code's built-in tools a claude agent gets. Omit for Skill, WebSearch, WebFetch and TaskStop.",
		props["claude_tools"].Description, "claude_tools description")
	for _, name := range []string{"claude_mcp_servers", "claude_tools"} {
		p, ok := props[name]
		c.Require().True(ok, "agent_spawn schema is missing %s", name)
		c.Eq("array", p.Type, "%s type", name)
		c.Require().NotNil(p.Items, "%s items", name)
		c.Eq("string", p.Items.Type, "%s item type", name)
	}
}
