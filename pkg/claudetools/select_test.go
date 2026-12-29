// SPDX-License-Identifier: Apache-2.0

package claudetools_test

import (
	"testing"

	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/claudetools"
)

func TestShortName(t *testing.T) {
	c := assert.NewAborting(t)
	for _, tc := range []struct{ in, want string }{
		{"claude_ai_Linear", "linear"},
		{"claude_ai_Claude_Docs", "claude_docs"},
		{"plugin_linear_linear", "linear"},
		{"plugin_pg_pg-aiguide", "pg-aiguide"},
		{"claude_docs", "claude_docs"},
		{"rafiki", "rafiki"},
		{"plugin_noscore", "plugin_noscore"},
	} {
		c.Eq(tc.want, claudetools.ShortName(tc.in), "ShortName(%q)", tc.in)
	}
}

func TestValidateServers(t *testing.T) {
	c := assert.NewAborting(t)
	for _, ok := range [][]string{
		nil,
		{},
		{"all"},
		{"linear"},
		{"claude_ai_Linear"},
		{"plugin_pg_pg-aiguide"},
		{"linear/list_issues"},
		{"linear/list_issues.v2"},
		{"a-b/c_d.e"},
		{"linear", "notion/search"},
	} {
		c.NoError(claudetools.ValidateServers(ok), "validate %v", ok)
	}
	for _, tc := range []struct {
		entries []string
		want    string
	}{
		{[]string{""}, `claude_mcp_servers entry "" is not a server or server/tool name`},
		{[]string{"has space"}, `claude_mcp_servers entry "has space" is not a server or server/tool name`},
		{[]string{"bad/tool/name"}, `claude_mcp_servers entry "bad/tool/name" is not a server or server/tool name`},
		{[]string{"linear/"}, `claude_mcp_servers entry "linear/" is not a server or server/tool name`},
		{[]string{"/tool"}, `claude_mcp_servers entry "/tool" is not a server or server/tool name`},
		{[]string{"linear/tool with space"}, `claude_mcp_servers entry "linear/tool with space" is not a server or server/tool name`},
		{[]string{"linear", "all"}, `"all" cannot be combined with other names`},
		{[]string{"all", "linear"}, `"all" cannot be combined with other names`},
	} {
		err := claudetools.ValidateServers(tc.entries)
		c.Error(err, "validate %v", tc.entries)
		c.EqualError(err, tc.want, "validate %v", tc.entries)
	}
}

func TestValidateTools(t *testing.T) {
	c := assert.NewAborting(t)
	for _, ok := range [][]string{
		nil,
		{},
		{"all"},
		{"Skill"},
		{"TaskStop"},
		{"a-b_c"},
		{"Skill", "Bash"},
	} {
		c.NoError(claudetools.ValidateTools(ok), "validate %v", ok)
	}
	for _, tc := range []struct {
		names []string
		want  string
	}{
		{[]string{""}, `claude_tools entry "" is not a tool name`},
		{[]string{"has space"}, `claude_tools entry "has space" is not a tool name`},
		{[]string{"a/b"}, `claude_tools entry "a/b" is not a tool name`},
		{[]string{"Skill", "all"}, `"all" cannot be combined with other names`},
		{[]string{"all", "Skill"}, `"all" cannot be combined with other names`},
	} {
		err := claudetools.ValidateTools(tc.names)
		c.Error(err, "validate %v", tc.names)
		c.EqualError(err, tc.want, "validate %v", tc.names)
	}
}

func TestDefaults(t *testing.T) {
	c := assert.NewAborting(t)
	c.EqDiff([]string{"claude_docs"}, claudetools.DefaultServers(true), "top-level servers")
	sub := claudetools.DefaultServers(false)
	c.True(sub != nil, "a subagent gets none, not every server")
	c.Len(sub, 0, "subagent servers")

	c.EqDiff([]string{"Skill", "WebSearch", "WebFetch", "TaskStop"}, claudetools.DefaultTools(true), "rafiki workspace tools")
	c.EqDiff([]string{
		"Skill", "WebSearch", "WebFetch", "TaskStop",
		"Bash", "Read", "Write", "Edit", "NotebookEdit", "LSP",
		"EnterWorktree", "ExitWorktree", "Grep", "Glob",
	}, claudetools.DefaultTools(false), "native workspace tools")
}

func TestResolveTable(t *testing.T) {
	linearConnector := claudetools.Server{
		Name:   "claude_ai_Linear",
		Status: "connected",
		Tools: []claudetools.Tool{
			{Name: "list_issues", Bytes: 100},
			{Name: "create_issue", Bytes: 200},
		},
	}
	linearPlugin := claudetools.Server{
		Name:   "plugin_linear_linear",
		Status: "connected",
		Tools: []claudetools.Tool{
			{Name: "search", Bytes: 50},
		},
	}
	needsAuth := claudetools.Server{Name: "claude_ai_Slack", Status: "needs-auth", Tools: []claudetools.Tool{}}
	gatewayServer := claudetools.Server{
		Name:   "rafiki",
		Status: "connected",
		Tools:  []claudetools.Tool{{Name: "agent_spawn", Bytes: 400}},
	}
	notion := claudetools.Server{
		Name:   "claude_ai_Notion",
		Status: "connected",
		Tools:  []claudetools.Tool{{Name: "search", Bytes: 60}},
	}

	inv := &claudetools.Inventory{
		Servers: []claudetools.Server{linearConnector, linearPlugin, needsAuth, gatewayServer, notion},
		Builtins: []claudetools.Tool{
			{Name: "Skill", Bytes: 10},
		},
	}
	// A claude config server literally named like the connector's short name.
	linearConfig := claudetools.Server{
		Name:   "linear",
		Status: "connected",
		Tools: []claudetools.Tool{
			{Name: "list_issues", Bytes: 70},
			{Name: "own_tool", Bytes: 80},
		},
	}
	clashInv := &claudetools.Inventory{
		Servers:  []claudetools.Server{linearConnector, linearPlugin, linearConfig, needsAuth, gatewayServer, notion},
		Builtins: inv.Builtins,
	}

	for _, tc := range []struct {
		name     string
		sel      claudetools.Selection
		inv      *claudetools.Inventory
		gateway  []string
		want     claudetools.Launch
		wantWarn []string
	}{
		{
			name: "nil lists mean everything",
			sel:  claudetools.Selection{},
			want: claudetools.Launch{},
		},
		{
			name: "all lists mean everything",
			sel:  claudetools.Selection{Servers: []string{"all"}, Tools: []string{"all"}},
			want: claudetools.Launch{},
		},
		{
			name: "empty servers mean none",
			sel:  claudetools.Selection{Servers: []string{}},
			want: claudetools.Launch{StrictMCP: true},
		},
		{
			name: "empty tools mean no built-in tools",
			sel:  claudetools.Selection{Tools: []string{}},
			want: claudetools.Launch{Tools: []string{}},
		},
		{
			name: "a tool list passes through",
			sel:  claudetools.Selection{Tools: []string{"Skill", "WebSearch"}},
			want: claudetools.Launch{Tools: []string{"Skill", "WebSearch"}},
		},
		{
			name: "a short name selects every server it names",
			sel:  claudetools.Selection{Servers: []string{"linear"}},
			inv:  inv,
			want: claudetools.Launch{
				Deny: []string{
					"mcp__claude_ai_Notion",
					"mcp__claude_ai_Slack",
					"mcp__rafiki",
				},
			},
		},
		{
			name: "an exact name selects only that server",
			sel:  claudetools.Selection{Servers: []string{"claude_ai_Linear"}},
			inv:  inv,
			want: claudetools.Launch{
				Deny: []string{
					"mcp__claude_ai_Notion",
					"mcp__claude_ai_Slack",
					"mcp__plugin_linear_linear",
					"mcp__rafiki",
				},
			},
		},
		{
			name: "a tool entry denies the other tools of that server",
			sel:  claudetools.Selection{Servers: []string{"linear/list_issues"}},
			inv:  inv,
			want: claudetools.Launch{
				Deny: []string{
					"mcp__claude_ai_Linear__create_issue",
					"mcp__claude_ai_Notion",
					"mcp__claude_ai_Slack",
					"mcp__plugin_linear_linear",
					"mcp__rafiki",
				},
			},
			wantWarn: []string{
				`MCP server "plugin_linear_linear" has no tool "list_issues"`,
			},
		},
		{
			name: "a full-name tool entry selects only that server and denies its twin",
			sel:  claudetools.Selection{Servers: []string{"claude_ai_Linear/list_issues"}},
			inv:  inv,
			want: claudetools.Launch{
				Deny: []string{
					"mcp__claude_ai_Linear__create_issue",
					"mcp__claude_ai_Notion",
					"mcp__claude_ai_Slack",
					"mcp__plugin_linear_linear",
					"mcp__rafiki",
				},
			},
		},
		{
			name: "an exact server name wins over a short name that names a twin",
			sel:  claudetools.Selection{Servers: []string{"linear"}},
			inv:  clashInv,
			want: claudetools.Launch{
				Deny: []string{
					"mcp__claude_ai_Linear",
					"mcp__claude_ai_Notion",
					"mcp__claude_ai_Slack",
					"mcp__plugin_linear_linear",
					"mcp__rafiki",
				},
			},
		},
		{
			name: "a full name that collides with the short name selects only that connector",
			sel:  claudetools.Selection{Servers: []string{"claude_ai_Linear"}},
			inv:  clashInv,
			want: claudetools.Launch{
				Deny: []string{
					"mcp__claude_ai_Notion",
					"mcp__claude_ai_Slack",
					"mcp__linear",
					"mcp__plugin_linear_linear",
					"mcp__rafiki",
				},
			},
		},
		{
			name: "a short tool entry with an exact-name server selects only the exact server",
			sel:  claudetools.Selection{Servers: []string{"linear/list_issues"}},
			inv:  clashInv,
			want: claudetools.Launch{
				Deny: []string{
					"mcp__claude_ai_Linear",
					"mcp__claude_ai_Notion",
					"mcp__claude_ai_Slack",
					"mcp__linear__own_tool",
					"mcp__plugin_linear_linear",
					"mcp__rafiki",
				},
			},
		},
		{
			name: "a full-name tool entry in the clash selects only that connector's tool",
			sel:  claudetools.Selection{Servers: []string{"claude_ai_Linear/list_issues"}},
			inv:  clashInv,
			want: claudetools.Launch{
				Deny: []string{
					"mcp__claude_ai_Linear__create_issue",
					"mcp__claude_ai_Notion",
					"mcp__claude_ai_Slack",
					"mcp__linear",
					"mcp__plugin_linear_linear",
					"mcp__rafiki",
				},
			},
		},
		{
			name: "both full names in the clash select both twins and not the exact-named server",
			sel:  claudetools.Selection{Servers: []string{"claude_ai_Linear", "plugin_linear_linear"}},
			inv:  clashInv,
			want: claudetools.Launch{
				Deny: []string{
					"mcp__claude_ai_Notion",
					"mcp__claude_ai_Slack",
					"mcp__linear",
					"mcp__rafiki",
				},
			},
		},
		{
			name: "a gateway name that is also a Claude server is never denied",
			sel:  claudetools.Selection{Servers: []string{"linear"}},
			inv:  inv,
			gateway: []string{
				"rafiki",
			},
			want: claudetools.Launch{
				Deny: []string{
					"mcp__claude_ai_Notion",
					"mcp__claude_ai_Slack",
				},
			},
		},
		{
			name: "a gateway name is never denied in part either",
			sel:  claudetools.Selection{Servers: []string{"linear", "rafiki/agent_spawn"}},
			inv:  inv,
			gateway: []string{
				"rafiki",
			},
			want: claudetools.Launch{
				Deny: []string{
					"mcp__claude_ai_Notion",
					"mcp__claude_ai_Slack",
				},
			},
		},
		{
			name:    "a gateway short name does not exempt a Claude server",
			sel:     claudetools.Selection{Servers: []string{"notion"}},
			inv:     inv,
			gateway: []string{"linear"},
			want: claudetools.Launch{
				Deny: []string{
					"mcp__claude_ai_Linear",
					"mcp__claude_ai_Slack",
					"mcp__plugin_linear_linear",
					"mcp__rafiki",
				},
			},
		},
		{
			name: "an unknown server warns and every other server is denied",
			sel:  claudetools.Selection{Servers: []string{"linear", "mystery"}},
			inv:  &claudetools.Inventory{Servers: []claudetools.Server{linearConnector}},
			want: claudetools.Launch{},
			wantWarn: []string{
				`Claude Code has no MCP server "mystery" here`,
			},
		},
		{
			name: "an unknown tool warns and leaves the rest selected",
			sel:  claudetools.Selection{Servers: []string{"linear/list_issues", "linear/delete_issue"}},
			inv:  &claudetools.Inventory{Servers: []claudetools.Server{linearConnector}},
			want: claudetools.Launch{
				Deny: []string{"mcp__claude_ai_Linear__create_issue"},
			},
			wantWarn: []string{
				`MCP server "claude_ai_Linear" has no tool "delete_issue"`,
			},
		},
		{
			name:     "when no selected tool exists the whole server is denied",
			sel:      claudetools.Selection{Servers: []string{"linear/delete_issue"}},
			inv:      &claudetools.Inventory{Servers: []claudetools.Server{linearConnector}},
			want:     claudetools.Launch{Deny: []string{"mcp__claude_ai_Linear"}},
			wantWarn: []string{`MCP server "claude_ai_Linear" has no tool "delete_issue"`},
		},
		{
			name: "a needs-auth server warns once and denies nothing of itself",
			sel:  claudetools.Selection{Servers: []string{"slack"}},
			inv:  &claudetools.Inventory{Servers: []claudetools.Server{needsAuth, linearConnector}},
			want: claudetools.Launch{Deny: []string{"mcp__claude_ai_Linear"}},
			wantWarn: []string{
				`MCP server "claude_ai_Slack" is not connected (needs-auth)`,
			},
		},
		{
			name: "a tool entry on a needs-auth server denies it whole",
			sel:  claudetools.Selection{Servers: []string{"slack/post_message"}},
			inv:  &claudetools.Inventory{Servers: []claudetools.Server{needsAuth}},
			want: claudetools.Launch{Deny: []string{"mcp__claude_ai_Slack"}},
			wantWarn: []string{
				`MCP server "claude_ai_Slack" is not connected (needs-auth)`,
				`MCP server "claude_ai_Slack" has no tool "post_message"`,
			},
		},
		{
			name: "a connected server with no tools is not called disconnected",
			sel:  claudetools.Selection{Servers: []string{"plugin_empty"}},
			inv: &claudetools.Inventory{Servers: []claudetools.Server{
				{Name: "plugin_empty", Status: "connected", Tools: []claudetools.Tool{}},
			}},
			want: claudetools.Launch{},
			wantWarn: []string{
				`MCP server "plugin_empty" returned no tools`,
			},
		},
		{
			name: "a repeated entry raises one warning and one deny",
			sel: claudetools.Selection{Servers: []string{
				"linear/list_issues", "linear/list_issues", "linear/list_issues",
			}},
			inv: &claudetools.Inventory{Servers: []claudetools.Server{linearConnector}},
			want: claudetools.Launch{
				Deny: []string{"mcp__claude_ai_Linear__create_issue"},
			},
		},
		{
			name: "two unknown servers warn in entry order",
			sel:  claudetools.Selection{Servers: []string{"zeta", "alpha"}},
			inv:  &claudetools.Inventory{Servers: []claudetools.Server{}},
			want: claudetools.Launch{},
			wantWarn: []string{
				`Claude Code has no MCP server "zeta" here`,
				`Claude Code has no MCP server "alpha" here`,
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewAborting(t)
			got, warnings := claudetools.Resolve(tc.sel, tc.inv, tc.gateway)
			c.EqDiff(tc.want, got, "launch")
			c.EqDiff(tc.wantWarn, warnings, "warnings")
		})
	}
}

func TestResolveNilInventoryIsStrict(t *testing.T) {
	c := assert.NewAborting(t)
	sel := claudetools.Selection{
		Servers: []string{"linear"},
		Tools:   []string{"Skill"},
	}
	c.True(claudetools.NeedsInventory(sel), "a server list needs a listing")
	c.True(claudetools.NeedsInventory(claudetools.Selection{Servers: []string{"linear/list_issues"}}), "a tool entry needs a listing")
	c.False(claudetools.NeedsInventory(claudetools.Selection{}), "nil needs no listing")
	c.False(claudetools.NeedsInventory(claudetools.Selection{Servers: []string{}}), "empty needs no listing")
	c.False(claudetools.NeedsInventory(claudetools.Selection{Servers: []string{"all"}}), "all needs no listing")

	got, warnings := claudetools.Resolve(sel, nil, nil)
	c.EqDiff(claudetools.Launch{StrictMCP: true, Tools: []string{"Skill"}}, got, "launch")
	c.EqDiff([]string{"could not list Claude Code's MCP servers; this agent starts without them"}, warnings, "warnings")
}
