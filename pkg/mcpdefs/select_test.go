// SPDX-License-Identifier: Apache-2.0

package mcpdefs

import (
	"testing"

	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/secrets"
)

func TestSplitPattern(t *testing.T) {
	c := assert.NewCollecting(t)
	cases := []struct {
		in     string
		server string
		tool   string
	}{
		{in: "linear", server: "linear", tool: ""},
		{in: "*", server: "*", tool: ""},
		{in: "linear/get_issue", server: "linear", tool: "get_issue"},
		{in: "lin*/get_*", server: "lin*", tool: "get_*"},
		{in: "acme/mcp/list", server: "acme", tool: "mcp/list"},
		{in: "linear/", server: "linear", tool: ""},
		{in: "/get_issue", server: "", tool: "get_issue"},
		{in: "", server: "", tool: ""},
	}
	for _, tc := range cases {
		server, tool := SplitPattern(tc.in)
		c.Eq(tc.server, server, "SplitPattern(%q) server", tc.in)
		c.Eq(tc.tool, tool, "SplitPattern(%q) tool", tc.in)
	}
}

func TestChainAllowsServer(t *testing.T) {
	c := assert.NewCollecting(t)
	cases := []struct {
		label  string
		chain  [][]string
		server string
		want   bool
	}{
		{label: "whole entry", chain: [][]string{{"linear"}}, server: "linear", want: true},
		{label: "another server", chain: [][]string{{"linear"}}, server: "github", want: false},
		{label: "star glob", chain: [][]string{{"lin*"}}, server: "linear", want: true},
		{label: "question mark", chain: [][]string{{"linea?"}}, server: "linear", want: true},
		{label: "question mark does not match two", chain: [][]string{{"linea?"}}, server: "linearx", want: false},
		{label: "all", chain: [][]string{{"all"}}, server: "anything", want: true},
		{label: "all beside a name", chain: [][]string{{"all", "linear"}}, server: "github", want: true},
		{label: "tool entry allows its server", chain: [][]string{{"linear/get_issue"}}, server: "linear", want: true},
		{label: "tool entry allows another server", chain: [][]string{{"linear/get_issue"}}, server: "github", want: false},
		{label: "globs in both halves", chain: [][]string{{"lin*/get_*"}}, server: "linear", want: true},
		{label: "server half does not match", chain: [][]string{{"lin*/get_*"}}, server: "github", want: false},
		{label: "every set must allow it", chain: [][]string{{"linear"}, {"linear/get_issue"}}, server: "linear", want: true},
		{label: "a later set narrows a server out", chain: [][]string{{"all"}, {"linear"}}, server: "github", want: false},
		{label: "empty set allows nothing", chain: [][]string{{}}, server: "linear", want: false},
		{label: "empty set among others allows nothing", chain: [][]string{{"all"}, {}}, server: "linear", want: false},
		{label: "empty chain allows nothing", chain: [][]string{}, server: "linear", want: false},
		{label: "whole entry with a slash", chain: [][]string{{"acme/mcp"}}, server: "acme/mcp", want: true},
		{label: "split entry does not match a server name with a slash", chain: [][]string{{"acme/get_issue"}}, server: "acme/mcp", want: false},
		{label: "star matches a server name with a slash", chain: [][]string{{"acme/*"}}, server: "acme/mcp", want: true},
	}
	for _, tc := range cases {
		c.Eq(tc.want, ChainAllowsServer(tc.chain, tc.server), "%s: ChainAllowsServer(%v, %q)", tc.label, tc.chain, tc.server)
	}
}

// TestChainWithoutSlashMatchesSecretsChainAllows pins that the chain of whole
// server entries answers exactly as the secret-set chain rule does: the same
// server is allowed, and every tool of it is kept.
func TestChainWithoutSlashMatchesSecretsChainAllows(t *testing.T) {
	c := assert.NewCollecting(t)
	chains := [][][]string{
		{},
		{{}},
		{{}, {"all"}},
		{{"all"}},
		{{"all", "linear"}},
		{{"linear"}},
		{{"lin*"}},
		{{"lin?ear"}},
		{{"LINEAR"}},
		{{"linear"}, {"*"}},
		{{"linear"}, {"github"}},
		{{"linear"}, {"linear"}},
		{{"*"}, {"linear"}},
		{{"linear", "github"}},
	}
	names := []string{"linear", "github", "linearapp", "lin", "linXar", "LINEAR", "a/b"}
	for _, chain := range chains {
		for _, name := range names {
			want := secrets.ChainAllows(chain, name)
			c.Eq(want, ChainAllowsServer(chain, name), "ChainAllowsServer(%v, %q)", chain, name)
			filter := ChainToolFilter(chain, name)
			if want {
				c.True(filter == nil, "ChainToolFilter(%v, %q) must keep every tool", chain, name)
			} else {
				c.Require().True(filter != nil, "ChainToolFilter(%v, %q) must keep no tool", chain, name)
				for _, tool := range []string{"get_issue", "", "anything"} {
					c.False(filter(tool), "ChainToolFilter(%v, %q)(%q) must be false", chain, name, tool)
				}
			}
		}
	}
}

func TestChainToolFilter(t *testing.T) {

	t.Run("whole server keeps all", func(t *testing.T) {
		c := assert.NewCollecting(t)
		c.True(ChainToolFilter([][]string{{"linear"}}, "linear") == nil, "a whole-server entry keeps every tool")
		c.True(ChainToolFilter([][]string{{"all"}}, "linear") == nil, "all keeps every tool")
		c.True(ChainToolFilter([][]string{{"linear"}, {"all"}}, "linear") == nil, "whole entries in every set keep every tool")
	})

	t.Run("one tool entry", func(t *testing.T) {
		c := assert.NewCollecting(t)
		filter := ChainToolFilter([][]string{{"linear/get_issue"}}, "linear")
		c.Require().True(filter != nil, "a tool entry narrows the tools")
		c.True(filter("get_issue"), "the named tool is kept")
		c.False(filter("list_issues"), "another tool is not")
		c.False(filter(""), "an empty name is not")
	})

	t.Run("two sets naming different tools keep none", func(t *testing.T) {
		c := assert.NewCollecting(t)
		chain := [][]string{{"linear/get_issue"}, {"linear/list_issues"}}
		c.True(ChainAllowsServer(chain, "linear"), "each set allows the server")
		filter := ChainToolFilter(chain, "linear")
		c.Require().True(filter != nil, "the server is allowed in part, so the filter is not nil")
		c.False(filter("get_issue"), "get_issue is refused by the second set")
		c.False(filter("list_issues"), "list_issues is refused by the first set")
		c.False(filter("anything"), "no tool survives")
	})

	t.Run("globs in both halves", func(t *testing.T) {
		c := assert.NewCollecting(t)
		filter := ChainToolFilter([][]string{{"lin*/get_*"}}, "linear")
		c.Require().True(filter != nil, "a partial entry narrows the tools")
		c.True(filter("get_issue"), "get_issue matches")
		c.True(filter("get_x"), "get_x matches")
		c.False(filter("list_issues"), "list_issues does not match")
	})

	t.Run("a set keeps the union of its own entries", func(t *testing.T) {
		c := assert.NewCollecting(t)
		filter := ChainToolFilter([][]string{{"linear/get_issue", "linear/list_issues"}}, "linear")
		c.Require().True(filter != nil, "the set names the server in part")
		c.True(filter("get_issue"), "get_issue is kept")
		c.True(filter("list_issues"), "list_issues is kept")
		c.False(filter("delete_issue"), "an unnamed tool is not kept")
	})

	t.Run("a whole entry in one set plus a tool entry in another", func(t *testing.T) {
		c := assert.NewCollecting(t)
		filter := ChainToolFilter([][]string{{"linear"}, {"linear/get_*"}}, "linear")
		c.Require().True(filter != nil, "the second set narrows")
		c.True(filter("get_issue"), "get_issue is kept by both")
		c.False(filter("list_issues"), "list_issues is refused by the second set")
	})

	t.Run("every set must name the tool", func(t *testing.T) {
		c := assert.NewCollecting(t)
		filter := ChainToolFilter([][]string{{"linear/get_issue", "linear/list_issues"}, {"linear/list_*"}}, "linear")
		c.Require().True(filter != nil, "the sets are partial")
		c.True(filter("list_issues"), "both sets allow list_issues")
		c.False(filter("get_issue"), "the second set does not allow get_issue")
	})

	t.Run("empty set and empty chain keep none", func(t *testing.T) {
		c := assert.NewCollecting(t)
		for _, chain := range [][][]string{{}, {{}}} {
			filter := ChainToolFilter(chain, "linear")
			c.Require().True(filter != nil, "ChainToolFilter(%v) must not keep all tools", chain)
			c.False(filter("get_issue"), "ChainToolFilter(%v) keeps nothing", chain)
		}
	})

	t.Run("a refused server keeps none", func(t *testing.T) {
		c := assert.NewCollecting(t)
		filter := ChainToolFilter([][]string{{"linear"}, {"github"}}, "linear")
		c.Require().True(filter != nil, "the server is refused, never all tools")
		c.False(filter("get_issue"), "no tool of a refused server is kept")
	})

	t.Run("whole entry with a slash keeps all", func(t *testing.T) {
		c := assert.NewCollecting(t)
		c.True(ChainToolFilter([][]string{{"acme/mcp"}}, "acme/mcp") == nil, "an entry matching the server name whole keeps every tool")
	})
}

func TestValidPatternToolEntries(t *testing.T) {
	c := assert.NewCollecting(t)

	for _, p := range []string{"linear/get_issue", "lin*/get_*", "a?c/d?e", "acme/mcp", "a/b/c", "linear/*"} {
		c.NoError(ValidPattern(p), "pattern %q is accepted", p)
	}
	for _, p := range []string{"linear/", "/get_issue", "/"} {
		err := ValidPattern(p)
		c.Error(err, "pattern %q is refused", p)
		c.Eq(`invalid MCP server pattern "`+p+`": name a server and a tool`, err.Error(), "pattern %q refusal text", p)
	}
}
