// SPDX-License-Identifier: Apache-2.0

package integration_test

// Proves the seam the claude MCP injection wires together: proxyenv.ClaudeEnv's
// Values.MCPConfig (rendered into --mcp-config= by the argv producer, exactly
// as the real spawn paths do), dialed for real against a live daemon with the
// RAFIKI_MCP_TOKEN placeholder substituted, must reach the exact agent-control
// tool surface a real user token gets. Nothing else in this package
// touches the argv/env-injection path — mcp_test.go's own tests build their
// MCP client directly against the daemon's real /mcp mount.

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"go.graveland.dev/rafiki/pkg/proxyenv"

	"github.com/multigres/testkit/assert"
)

func TestMCPInjectedConfigReachesTheAgentControlSurface(t *testing.T) {
	t.Parallel()
	c := assert.NewCollecting(t)
	d := bootMCPDaemon(t)
	token := d.createMCPUser(t)

	env, vals := proxyenv.ClaudeEnv(nil, proxyenv.ClaudeOptions{
		URL:   d.proxyURL,
		Token: token,
	})

	// RAFIKI_MCP_TOKEN must be in env, and the JSON's Authorization header
	// must be the placeholder that expands to it — this is the same
	// substitution Claude Code performs at connect time; do it by hand here
	// since the test drives an MCP client directly, not a real claude binary.
	var mcpToken string
	for _, e := range env {
		if k, v, ok := strings.Cut(e, "="); ok && k == "RAFIKI_MCP_TOKEN" {
			mcpToken = v
		}
	}
	c.Require().Eq(token, mcpToken, "RAFIKI_MCP_TOKEN")

	var mcpConfigJSON string
	c.Require().NotEq("", vals.MCPConfig, "values = %+v, missing MCPConfig", vals)
	mcpConfigJSON = vals.MCPConfig

	var doc struct {
		MCPServers map[string]struct {
			Type    string            `json:"type"`
			URL     string            `json:"url"`
			Headers map[string]string `json:"headers"`
		} `json:"mcpServers"`
	}
	if err := json.Unmarshal([]byte(mcpConfigJSON), &doc); err != nil {
		t.Fatalf("--mcp-config is not valid JSON: %v (%s)", err, mcpConfigJSON)
	}
	rafiki, ok := doc.MCPServers["rafiki"]
	c.Require().True(ok, "mcpServers = %v, missing \"rafiki\"", doc.MCPServers)
	c.Eq("http", rafiki.Type, "type = %q, want \"http\"", rafiki.Type)
	c.Require().Eq(d.proxyURL+"/mcp", rafiki.URL, "url")
	gotHeader := rafiki.Headers["Authorization"]
	wantPlaceholder := "Bearer ${RAFIKI_MCP_TOKEN}"
	c.Require().Eq(wantPlaceholder, gotHeader, "Authorization header")
	// The token must never be inlined into the JSON — argv is world-readable
	// via ps; only the placeholder may travel there.
	c.NotStrContains(mcpConfigJSON, mcpToken, "--mcp-config inlines the user token; only the ${RAFIKI_MCP_TOKEN} placeholder may travel in argv (")
	// Perform the substitution Claude Code would do, then actually connect.
	resolvedHeader := strings.ReplaceAll(gotHeader, "${RAFIKI_MCP_TOKEN}", mcpToken)
	resolvedToken := strings.TrimPrefix(resolvedHeader, "Bearer ")

	// mcpConnect appends /mcp itself, so pass the base URL.
	sess := mcpConnect(t, rafiki.URL[:len(rafiki.URL)-len("/mcp")], resolvedToken)
	tools, err := sess.ListTools(context.Background(), nil)
	c.Require().NoError(err, "ListTools")
	var got []string
	for _, tool := range tools.Tools {
		got = append(got, tool.Name)
	}
	mcpAssertExactToolNames(t, "injected user token", mcpToolNames, got)
}

// The injected config lists one /mcp/s/<name> entry per normalized server name,
// all authenticated with the same RAFIKI_MCP_TOKEN placeholder. Invalid names
// and the reserved "rafiki" key are skipped.
func TestMCPInjectedConfigListsPerServerEntries(t *testing.T) {
	c := assert.NewAborting(t)
	env, vals := proxyenv.ClaudeEnv(nil, proxyenv.ClaudeOptions{
		URL:        "http://127.0.0.1:8035",
		Token:      "boot-token",
		MCPToken:   "child-token",
		MCPServers: []string{"linear_acme", "rafiki", "bad/name"},
	})
	var doc struct {
		MCPServers map[string]struct {
			Type    string            `json:"type"`
			URL     string            `json:"url"`
			Headers map[string]string `json:"headers"`
		} `json:"mcpServers"`
	}
	c.Require().NoError(json.Unmarshal([]byte(vals.MCPConfig), &doc), "injected config JSON")
	c.Eq(2, len(doc.MCPServers), "rafiki plus the one valid server")
	entry, ok := doc.MCPServers["linear_acme"]
	c.Require().True(ok, "normalized server entry")
	c.Eq("http", entry.Type, "type")
	c.Eq("http://127.0.0.1:8035/mcp/s/linear_acme", entry.URL, "gateway URL")
	c.Eq("Bearer ${RAFIKI_MCP_TOKEN}", entry.Headers["Authorization"], "placeholder header")
	c.NotStrContains(vals.MCPConfig, "child-token", "the child secret must never be inline in argv")
	found := false
	for _, e := range env {
		if e == "RAFIKI_MCP_TOKEN=child-token" {
			found = true
		}
	}
	c.True(found, "RAFIKI_MCP_TOKEN carries the per-child secret")
}

// A child whose tool search is deferred marks the rafiki entry alwaysLoad, so
// the agent-control tools load eagerly however the server marks them, while
// another server's entry keeps its own marking.
func TestMCPInjectedConfigAlwaysLoadsRafikiOnly(t *testing.T) {
	t.Parallel()
	c := assert.NewCollecting(t)
	_, vals := proxyenv.ClaudeEnv(nil, proxyenv.ClaudeOptions{
		URL:        "http://127.0.0.1:8035",
		Token:      "boot-token",
		MCPToken:   "child-token",
		Model:      "anthropic/claude-sonnet-4.6",
		DeferTools: true,
		MCPServers: []string{"linear_acme"},
	})
	var doc struct {
		MCPServers map[string]struct {
			AlwaysLoad *bool `json:"alwaysLoad"`
		} `json:"mcpServers"`
	}
	c.Require().NoError(json.Unmarshal([]byte(vals.MCPConfig), &doc), "injected config JSON")
	rafiki, ok := doc.MCPServers["rafiki"]
	c.Require().True(ok, "mcpServers = %v, missing \"rafiki\"", doc.MCPServers)
	c.Require().NotNil(rafiki.AlwaysLoad, "the rafiki entry must carry alwaysLoad: %s", vals.MCPConfig)
	c.True(*rafiki.AlwaysLoad, "the rafiki entry alwaysLoad")
	other, ok := doc.MCPServers["linear_acme"]
	c.Require().True(ok, "mcpServers = %v, missing \"linear_acme\"", doc.MCPServers)
	c.Nil(other.AlwaysLoad, "alwaysLoad belongs to the rafiki entry alone: %s", vals.MCPConfig)
}
