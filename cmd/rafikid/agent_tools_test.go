// SPDX-License-Identifier: Apache-2.0

package main

// ListAgentTools: what a fundi or claude agent's tools, MCP servers and skills
// could be. The fixtures build real rows in the child store and, where a saved
// tool list matters, real rows in the owner's MCP tool cache.

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"connectrpc.com/connect"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"go.graveland.dev/rafiki/pkg/mcpoauth"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/fundi/tools"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/gen/rafiki/v1/rafikiv1connect"
	"go.graveland.dev/rafiki/pkg/mcpdefs"
	"go.graveland.dev/rafiki/pkg/mcpdefsdb"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/providers"
	"go.graveland.dev/rafiki/pkg/secrets"
	"go.graveland.dev/rafiki/pkg/server"
	"go.graveland.dev/rafiki/pkg/users"

	"github.com/multigres/testkit/assert"
)

// agentToolProbeSkill is the on-disk skill every agent-tool fixture plants in
// the child's cwd, so the skills section has a source that needs no database.
const agentToolProbeSkill = "probe"

// agentToolFixture is an MCP daemon fixture with the central config and the cwd
// the listing reads: two central servers (alpha, beta) and one skill directory.
type agentToolFixture struct {
	*mcpFixture
	central string
	cwd     string
}

func newAgentToolFixture(t *testing.T) *agentToolFixture {
	t.Helper()
	f := newMCPFixture(t)
	central := writeMCPConfig(t, `{"mcpServers":{
		"alpha":{"command":"echo","args":["alpha"]},
		"beta":{"command":"echo","args":["beta"]}
	}}`)
	t.Setenv("RAFIKI_MCP_CONFIG", central)
	cwd := t.TempDir()
	writeAgentToolSkill(t, filepath.Join(cwd, ".rafiki", "skills"), agentToolProbeSkill, "a skill the fixture planted")
	return &agentToolFixture{mcpFixture: f, central: central, cwd: cwd}
}

func writeAgentToolSkill(t *testing.T, dir, name, description string) {
	t.Helper()
	skillDir := filepath.Join(dir, name)
	assert.NewAborting(t).NoError(os.MkdirAll(skillDir, 0o755), "mkdir %s", skillDir)
	body := "---\nname: " + name + "\ndescription: " + description + "\n---\nbody\n"
	assert.NewAborting(t).NoError(os.WriteFile(filepath.Join(skillDir, "SKILL.md"), []byte(body), 0o644), "write SKILL.md")
}

// addChild inserts one child row the listing reads. Every field a test does not
// set is filled from the fixture: the fixture owner, its cwd and the idle
// status.
func (f *agentToolFixture) addChild(t *testing.T, sess *childstore.Session) string {
	t.Helper()
	if sess.OwnerUserID == "" {
		sess.OwnerUserID = f.owner
	}
	if sess.Cwd == "" {
		sess.Cwd = f.cwd
	}
	if sess.Status == "" {
		sess.Status = protocol.StatusIdle
	}
	f.c.st.Insert(sess)
	return sess.ChildID
}

// digests is the configuration digest each resolved server carries, which is
// the digest a saved tool list has to match to describe it.
func (f *agentToolFixture) digests(t *testing.T) map[string]string {
	t.Helper()
	scope := mcpScope{
		Identity:   secrets.ChildIdentity{Owner: f.owner},
		Chain:      [][]string{{selectionAll}},
		ConfigPath: f.central,
	}
	servers, _ := f.c.mcpServersFor(context.Background(), scope, nil)
	out := make(map[string]string, len(servers))
	for _, srv := range servers {
		out[srv.Name] = srv.Digest
	}
	return out
}

// saveTools writes one server's saved tool list for the fixture owner.
func (f *agentToolFixture) saveTools(t *testing.T, server, digest string, list []tools.MCPTool) {
	t.Helper()
	raw, err := json.Marshal(list)
	assert.NewAborting(t).NoError(err, "marshal saved tools")
	assert.NewAborting(t).NoError(f.defs.store.SaveTools(context.Background(), f.owner, server, digest, raw),
		"SaveTools(%s)", server)
}

// allowLoopbackOAuth lets the MCP OAuth guard reach a loopback test server, the
// same policy the definition tests use.
func (f *agentToolFixture) allowLoopbackOAuth(t *testing.T) {
	t.Helper()
	policy, err := mcpoauth.Config{
		AllowHosts:     []string{"127.0.0.1"},
		AllowCIDRs:     []string{"127.0.0.1/32"},
		AllowHTTPHosts: []string{"127.0.0.1"},
	}.Policy()
	assert.NewAborting(t).NoError(err, "policy")
	f.c.mcpOAuth = &mcpOAuth{policy: policy}
}

func (f *agentToolFixture) list(t *testing.T, childID string, refresh bool) *rafikiv1.ListAgentToolsResponse {
	t.Helper()
	resp, err := f.c.ListAgentTools(context.Background(), childID, refresh)
	assert.NewAborting(t).NoError(err, "ListAgentTools(%s)", childID)
	return resp
}

// declareModel registers one model declaration on the fixture's provider
// registry, the place a launch resolves a declaration's skills and mcp_servers
// defaults from.
func (f *agentToolFixture) declareModel(name string, decl providers.ModelDecl) {
	if f.c.providers == nil {
		f.c.providers = &providers.Set{DefaultProvider: "prov"}
	}
	if f.c.providers.Providers == nil {
		f.c.providers.Providers = map[string]providers.Provider{}
	}
	p := f.c.providers.Providers["prov"]
	p.Name = "prov"
	if p.Models == nil {
		p.Models = map[string]providers.ModelDecl{}
	}
	p.Models[name] = decl
	f.c.providers.Providers["prov"] = p
}

// agentToolStringPtr is a declaration default's pointer form.
func agentToolStringPtr(s string) *string { return &s }

// startAgentToolMCPServer runs a loopback MCP server offering the named tools.
func startAgentToolMCPServer(t *testing.T, names ...string) *httptest.Server {
	t.Helper()
	srv := mcp.NewServer(&mcp.Implementation{Name: "agent-tools", Version: "1"}, nil)
	for _, name := range names {
		mcp.AddTool(srv, &mcp.Tool{Name: name, Description: "does " + name},
			func(context.Context, *mcp.CallToolRequest, any) (*mcp.CallToolResult, any, error) {
				return &mcp.CallToolResult{}, nil, nil
			})
	}
	httpSrv := httptest.NewServer(mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return srv }, nil))
	t.Cleanup(httpSrv.Close)
	return httpSrv
}

// agentToolServer finds one server in a listing.
func agentToolServer(t *testing.T, resp *rafikiv1.ListAgentToolsResponse, name string) *rafikiv1.AgentMcpServer {
	t.Helper()
	for _, srv := range resp.GetServers() {
		if srv.GetName() == name {
			return srv
		}
	}
	t.Fatalf("server %q is not in the listing: %v", name, agentToolServerNames(resp))
	return nil
}

func agentToolServerNames(resp *rafikiv1.ListAgentToolsResponse) []string {
	out := make([]string, 0, len(resp.GetServers()))
	for _, srv := range resp.GetServers() {
		out = append(out, srv.GetName())
	}
	return out
}

func agentToolNames(list []*rafikiv1.AgentTool) map[string]*rafikiv1.AgentTool {
	out := make(map[string]*rafikiv1.AgentTool, len(list))
	for _, item := range list {
		out[item.GetName()] = item
	}
	return out
}

func agentToolActiveNames(list []*rafikiv1.AgentTool) []string {
	out := make([]string, 0, len(list))
	for _, item := range list {
		if item.GetActive() {
			out = append(out, item.GetName())
		}
	}
	slices.Sort(out)
	return out
}

func agentToolSkillList(list []*rafikiv1.AgentSkill) []string {
	out := make([]string, 0, len(list))
	for _, item := range list {
		out = append(out, item.GetName())
	}
	return out
}

func agentToolSkillNames(list []*rafikiv1.AgentSkill) map[string]*rafikiv1.AgentSkill {
	out := make(map[string]*rafikiv1.AgentSkill, len(list))
	for _, item := range list {
		out[item.GetName()] = item
	}
	return out
}

// TestListAgentToolsEachKind pins which sections each kind is answered with: a
// fundi agent gets all three, a claude agent its rafiki MCP servers alone, a
// script or native agent is refused, and an exited agent is answered.
func TestListAgentToolsEachKind(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newAgentToolFixture(t)
	fundiID := f.addChild(t, &childstore.Session{ChildID: "c_fundi", Kind: protocol.KindFundi})
	claudeID := f.addChild(t, &childstore.Session{ChildID: "c_claude", Kind: protocol.KindClaude})
	scriptID := f.addChild(t, &childstore.Session{ChildID: "c_script", Kind: protocol.KindScript})
	nativeID := f.addChild(t, &childstore.Session{ChildID: "c_native", Kind: protocol.KindClaude, Native: true})
	exitedID := f.addChild(t, &childstore.Session{ChildID: "c_exited", Kind: protocol.KindFundi, Status: protocol.StatusExited})

	fundi := f.list(t, fundiID, false)
	ck.Eq(len(builtinToolEntries(tools.DefaultBlueprint.All(), nil)), len(fundi.GetTools()),
		"a fundi agent is offered every built-in tool")
	ck.EqDiff([]string{"alpha", "beta"}, agentToolServerNames(fundi), "every central server is listed")
	ck.EqDiff([]string{agentToolProbeSkill}, agentToolSkillList(fundi.GetSkills()), "the cwd's skill is listed")
	ck.EqDiff([]string{selectionAll}, fundi.GetChosenTools().GetItems(), "an unedited agent chooses all tools")
	ck.EqDiff([]string{selectionAll}, fundi.GetChosenMcpServers().GetItems(), "an unedited agent chooses all servers")
	ck.EqDiff([]string{selectionAll}, fundi.GetChosenSkills().GetItems(), "an unedited agent chooses all skills")

	// The whole description and a built definition's size, not the checklist's
	// one-line summary.
	bash := agentToolNames(fundi.GetTools())["bash"]
	ck.Require().NotNil(bash, "bash is not among the built-in tools")
	bp, ok := tools.DefaultBlueprint.CanonicalName("bash")
	ck.Require().True(ok, "no bash blueprint")
	var bashBlueprint tools.Tool
	for _, cand := range tools.DefaultBlueprint.All() {
		if cand.Name() == bp {
			bashBlueprint = cand
		}
	}
	ck.Require().NotNil(bashBlueprint, "no bash blueprint")
	ck.Eq(bashBlueprint.Description(), bash.GetDescription(), "the listing carries the whole description")
	ck.True(bash.GetBytes() > int64(maxToolSummary), "a definition is bigger than a one-line summary; got %d", bash.GetBytes())

	claude := f.list(t, claudeID, false)
	ck.EqDiff([]string{"alpha", "beta"}, agentToolServerNames(claude), "a claude agent's rafiki servers are listed")
	ck.EqDiff([]string{selectionAll}, claude.GetChosenMcpServers().GetItems(), "a claude agent chooses its rafiki servers")
	ck.Empty(claude.GetTools(), "a claude agent's own tools are not rafiki's built-ins")
	ck.Empty(claude.GetSkills(), "a claude agent's skills are not rafiki's")
	ck.True(claude.GetChosenTools() == nil, "a claude agent has no built-in tools list to choose")
	ck.True(claude.GetChosenSkills() == nil, "a claude agent has no skills list to choose")

	for _, tc := range []struct {
		name, childID, kind string
	}{
		{"script", scriptID, protocol.KindScript},
		{"native", nativeID, "native"},
	} {
		_, err := f.c.ListAgentTools(context.Background(), tc.childID, false)
		ck.Eq(protocol.ErrInvalidArgs, agentToolRefusalCode(t, err), "%s agent = %v, want InvalidArgument", tc.name, err)
		ck.StrContains(err.Error(), tc.kind, "the refusal names the kind")
	}

	exited := f.list(t, exitedID, false)
	ck.EqDiff(agentToolActiveNames(fundi.GetTools()), agentToolActiveNames(exited.GetTools()),
		"an exited agent is answered with what it has")

	_, err := f.c.ListAgentTools(context.Background(), "c_unknown", false)
	ck.Eq(connect.CodeNotFound, connect.CodeOf(err), "an unknown child = %v, want NotFound", err)
}

// agentToolRefusalCode is the protocol reason a Controller refusal carries: the
// Connect code the handler maps it to is the handler's, not the Controller's.
func agentToolRefusalCode(t *testing.T, err error) string {
	t.Helper()
	var ce *connectapi.ControllerError
	assert.NewAborting(t).Require().True(errors.As(err, &ce), "expected a *connectapi.ControllerError, got %T: %v", err, err)
	return ce.Code
}

// TestListAgentToolsEditedAndNoneForEverySection pins the tri-state for each of
// the three sections: unedited is ["all"] with everything active, an edit is
// returned as stored and marks exactly its names active, and an edit to none is
// a present empty list with nothing active.
func TestListAgentToolsEditedAndNoneForEverySection(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newAgentToolFixture(t)
	digest := f.digests(t)["alpha"]
	f.allowLoopbackOAuth(t)
	f.saveTools(t, "alpha", digest, []tools.MCPTool{
		{Name: "t1", Description: "tool one", InputSchema: json.RawMessage(`{"type":"object"}`)},
		{Name: "t2", Description: "tool two", InputSchema: json.RawMessage(`{"type":"object"}`)},
	})

	toolsUneditedID := f.addChild(t, &childstore.Session{ChildID: "c_tools_all", Kind: protocol.KindFundi})
	toolsEditedID := f.addChild(t, &childstore.Session{ChildID: "c_tools_edit", Kind: protocol.KindFundi, ToolSet: []string{"read"}})
	toolsNoneID := f.addChild(t, &childstore.Session{ChildID: "c_tools_none", Kind: protocol.KindFundi, ToolSet: []string{}})
	skillsEditedID := f.addChild(t, &childstore.Session{ChildID: "c_skills_edit", Kind: protocol.KindFundi, SkillSet: []string{agentToolProbeSkill}})
	skillsNoneID := f.addChild(t, &childstore.Session{ChildID: "c_skills_none", Kind: protocol.KindFundi, SkillSet: []string{}})
	mcpEditedID := f.addChild(t, &childstore.Session{ChildID: "c_mcp_edit", Kind: protocol.KindFundi, MCPServerSet: []string{"alpha"}})
	mcpNoneID := f.addChild(t, &childstore.Session{ChildID: "c_mcp_none", Kind: protocol.KindFundi, MCPServerSet: []string{}})

	// Tools.
	unedited := f.list(t, toolsUneditedID, false)
	ck.EqDiff([]string{selectionAll}, unedited.GetChosenTools().GetItems(), "unedited tools list")
	ck.True(agentToolNames(unedited.GetTools())["read"].GetActive(), "an unedited agent has read")
	ck.True(agentToolNames(unedited.GetTools())["bash"].GetActive(), "an unedited agent has bash")

	edited := f.list(t, toolsEditedID, false)
	ck.EqDiff([]string{"read"}, edited.GetChosenTools().GetItems(), "an edited tools list is returned as stored")
	ck.EqDiff([]string{"read"}, agentToolActiveNames(edited.GetTools()), "only the edited tool is active")
	ck.True(agentToolNames(edited.GetTools())["bash"] != nil, "an inactive tool is still listed")
	ck.False(agentToolNames(edited.GetTools())["bash"].GetActive(), "a tool outside the edit is inactive")

	none := f.list(t, toolsNoneID, false)
	ck.Require().NotNil(none.GetChosenTools(), "the chosen lists are always present, even for none")
	ck.Empty(none.GetChosenTools().GetItems(), "an edit to none returns an empty list")
	ck.Empty(agentToolActiveNames(none.GetTools()), "no tool is active after an edit to none")

	// Skills.
	unedited = f.list(t, toolsUneditedID, false)
	ck.EqDiff([]string{selectionAll}, unedited.GetChosenSkills().GetItems(), "unedited skills list")
	ck.True(agentToolSkillNames(unedited.GetSkills())[agentToolProbeSkill].GetActive(), "an unedited agent has the planted skill")

	edited = f.list(t, skillsEditedID, false)
	ck.EqDiff([]string{agentToolProbeSkill}, edited.GetChosenSkills().GetItems(), "an edited skills list is returned as stored")
	ck.True(agentToolSkillNames(edited.GetSkills())[agentToolProbeSkill].GetActive(), "the edited skill is active")
	ck.Eq("a skill the fixture planted", agentToolSkillNames(edited.GetSkills())[agentToolProbeSkill].GetDescription(),
		"a skill carries its description")

	none = f.list(t, skillsNoneID, false)
	ck.Require().NotNil(none.GetChosenSkills(), "chosen_skills stays present for none")
	ck.Empty(none.GetChosenSkills().GetItems(), "an edit to no skills returns an empty list")
	ck.False(agentToolSkillNames(none.GetSkills())[agentToolProbeSkill].GetActive(), "no skill is active after an edit to none")

	// MCP servers, up to the whole server.
	unedited = f.list(t, toolsUneditedID, false)
	ck.EqDiff([]string{selectionAll}, unedited.GetChosenMcpServers().GetItems(), "unedited servers list")
	ck.True(agentToolServer(t, unedited, "alpha").GetActive(), "an unedited agent reaches alpha")
	ck.True(agentToolServer(t, unedited, "beta").GetActive(), "an unedited agent reaches beta")

	edited = f.list(t, mcpEditedID, false)
	ck.EqDiff([]string{"alpha"}, edited.GetChosenMcpServers().GetItems(), "an edited servers list is returned as stored")
	ck.True(agentToolServer(t, edited, "alpha").GetActive(), "the edited server is active")
	ck.False(agentToolServer(t, edited, "beta").GetActive(), "a server outside the edit is inactive")
	ck.True(agentToolNames(agentToolServer(t, edited, "alpha").GetTools())["t1"].GetActive(),
		"a whole server keeps every tool it has")

	none = f.list(t, mcpNoneID, false)
	ck.Require().NotNil(none.GetChosenMcpServers(), "chosen_mcp_servers stays present for none")
	ck.Empty(none.GetChosenMcpServers().GetItems(), "an edit to no servers returns an empty list")
	ck.False(agentToolServer(t, none, "alpha").GetActive(), "no server is active after an edit to none")
	ck.False(agentToolNames(agentToolServer(t, none, "alpha").GetTools())["t1"].GetActive(),
		"no tool of a server outside the edit is active")
}

// TestListAgentToolsPartialServer pins a chain that keeps one tool of a server:
// the server is active with only that tool active, the chosen list names the one
// tool, and a chain of several sets is collapsed to what they allow together.
func TestListAgentToolsPartialServer(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newAgentToolFixture(t)
	digest := f.digests(t)["alpha"]
	f.saveTools(t, "alpha", digest, []tools.MCPTool{
		{Name: "t1", Description: "tool one", InputSchema: json.RawMessage(`{"type":"object"}`)},
		{Name: "t2", Description: "tool two", InputSchema: json.RawMessage(`{"type":"object"}`)},
	})
	f.putDefinition(t, mcpdefs.Definition{Name: "extra", Method: mcpdefs.MethodHTTP, URL: "https://mcp.example/extra"})

	partialID := f.addChild(t, &childstore.Session{
		ChildID: "c_partial", Kind: protocol.KindFundi,
		MCPServerSet: []string{"alpha/t1"},
	})
	partial := f.list(t, partialID, false)
	ck.EqDiff([]string{"alpha/t1"}, partial.GetChosenMcpServers().GetItems(),
		"a chain of one set is returned as it is")
	alpha := agentToolServer(t, partial, "alpha")
	ck.True(alpha.GetActive(), "a server the chain keeps one tool of is active")
	ck.True(agentToolNames(alpha.GetTools())["t1"].GetActive(), "the kept tool is active")
	ck.False(agentToolNames(alpha.GetTools())["t2"].GetActive(), "the other tool is inactive")
	ck.False(agentToolServer(t, partial, "beta").GetActive(), "a server the chain does not name is inactive")
	// A definition outside the chain is still listed, so an operator can add
	// it: only its active flag follows the chain.
	ck.False(agentToolServer(t, partial, "extra").GetActive(), "a definition the chain does not name is listed and inactive")

	// Several sets: the parent's whole server and the child's one tool, which
	// together keep that one tool.
	severalID := f.addChild(t, &childstore.Session{
		ChildID: "c_several", Kind: protocol.KindFundi,
		MCPChain: [][]string{{"alpha"}, {"alpha/t1"}},
	})
	several := f.list(t, severalID, false)
	ck.EqDiff([]string{"alpha/t1"}, several.GetChosenMcpServers().GetItems(),
		"several sets are collapsed to the one tool they allow together")
	ck.True(agentToolNames(agentToolServer(t, several, "alpha").GetTools())["t1"].GetActive(), "t1 is kept by both sets")
	ck.False(agentToolNames(agentToolServer(t, several, "alpha").GetTools())["t2"].GetActive(), "t2 is kept by one set only")

	// Several sets naming whole servers: whole servers by name.
	wholeID := f.addChild(t, &childstore.Session{
		ChildID: "c_whole", Kind: protocol.KindFundi,
		MCPChain: [][]string{{"alpha", "beta"}, {"all"}},
	})
	whole := f.list(t, wholeID, false)
	ck.EqDiff([]string{"alpha", "beta"}, whole.GetChosenMcpServers().GetItems(),
		"several sets that allow a whole server name it whole")

	// Several sets that keep no tool in common: nothing is chosen, and the
	// server has no active tool.
	disjointID := f.addChild(t, &childstore.Session{
		ChildID: "c_disjoint", Kind: protocol.KindFundi,
		MCPChain: [][]string{{"alpha/t1"}, {"alpha/t2"}},
	})
	disjoint := f.list(t, disjointID, false)
	ck.Require().NotNil(disjoint.GetChosenMcpServers(), "the chosen list is present even when nothing is kept")
	ck.Empty(disjoint.GetChosenMcpServers().GetItems(), "two sets that keep different tools keep none")
	ck.False(agentToolServer(t, disjoint, "alpha").GetActive(), "a server with no kept tool is inactive")

	// Several sets that limit nothing are the same as one: ["all"].
	unlimitedID := f.addChild(t, &childstore.Session{
		ChildID: "c_unlimited", Kind: protocol.KindFundi,
		MCPChain: [][]string{{"all"}, {"all"}},
	})
	unlimited := f.list(t, unlimitedID, false)
	ck.EqDiff([]string{selectionAll}, unlimited.GetChosenMcpServers().GetItems(),
		"several sets that allow everything are [\"all\"]")
}

// TestListAgentToolsChainPartialUnlistedServerRoundTrip pins that a chain of
// several partial sets cannot widen an agent through chosen_mcp_servers. A
// server whose tools are not known has no listed tools to intersect, so the
// listing keeps only the chain's own <server>/<tool> patterns that every set
// allows and omits the rest: sending the chosen list back grants no tool the
// agent did not have.
func TestListAgentToolsChainPartialUnlistedServerRoundTrip(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newAgentToolFixture(t)
	f.putDefinition(t, mcpdefs.Definition{Name: "linear", Method: mcpdefs.MethodHTTP, URL: "https://mcp.example/linear"})
	childID := f.addChild(t, &childstore.Session{
		ChildID: "c_chain_partial", Kind: protocol.KindFundi,
		MCPChain: [][]string{{"linear/a"}, {"linear/b"}},
	})

	before := f.list(t, childID, false)
	ck.False(agentToolServer(t, before, "linear").GetListed(), "the server's tools are not known")
	ck.Require().NotNil(before.GetChosenMcpServers(), "chosen_mcp_servers stays present")
	ck.Empty(before.GetChosenMcpServers().GetItems(),
		"two partial sets keeping different tools have no pattern every set allows, so nothing is chosen")

	// Sending the chosen list back is what the cockpit, the app and a +name
	// edit do with another server's edit: it must grant no tool of linear.
	chosen := append([]string{}, before.GetChosenMcpServers().GetItems()...)
	_, err := f.c.SetChildSettings(context.Background(), childID, protocol.SettingsChange{MCPServerSet: &chosen})
	ck.NoError(err, "sending the chosen list back")
	snap, ok := f.c.st.Get(childID)
	ck.Require().True(ok, "the child row is stored")
	chain := snap.EffectiveMCPChain()
	allowed := mcpdefs.ChainAllowsServer(chain, "linear")
	filter := mcpdefs.ChainToolFilter(chain, "linear")
	for _, tool := range []string{"a", "b"} {
		ck.False(allowed && (filter == nil || filter(tool)),
			"sending the chosen list back must not grant linear/%s", tool)
	}
	ck.False(secrets.ChainAllows(chain, "linear/a"), "the round trip must not allow linear/a")
	ck.False(secrets.ChainAllows(chain, "linear/b"), "the round trip must not allow linear/b")

	after := f.list(t, childID, false)
	ck.False(agentToolServer(t, after, "linear").GetActive(), "the server stays unreachable after the round trip")
	ck.EqDiff(before.GetChosenMcpServers().GetItems(), after.GetChosenMcpServers().GetItems(), "chosen servers")

	// A pattern every set covers is named, and the wider pattern of one set is
	// not: the intersection, never the union.
	sharedID := f.addChild(t, &childstore.Session{
		ChildID: "c_chain_shared", Kind: protocol.KindFundi,
		MCPChain: [][]string{{"linear/a*"}, {"linear/*"}},
	})
	shared := f.list(t, sharedID, false)
	ck.EqDiff([]string{"linear/a*"}, shared.GetChosenMcpServers().GetItems(),
		"a pattern every set covers is named, and the wider pattern of one set is not")

	// A literal one set names is covered by another set's glob that matches it;
	// the glob itself is not covered by the literal, so it is omitted.
	literalID := f.addChild(t, &childstore.Session{
		ChildID: "c_chain_literal", Kind: protocol.KindFundi,
		MCPChain: [][]string{{"linear/a"}, {"linear/a*", "linear/b"}},
	})
	literal := f.list(t, literalID, false)
	ck.EqDiff([]string{"linear/a"}, literal.GetChosenMcpServers().GetItems(),
		"a literal the other set's glob covers is kept, and what cannot be expressed is omitted")

	// Two sets carrying the same pattern keep it.
	sameID := f.addChild(t, &childstore.Session{
		ChildID: "c_chain_same", Kind: protocol.KindFundi,
		MCPChain: [][]string{{"linear/a*"}, {"linear/a*"}},
	})
	same := f.list(t, sameID, false)
	ck.EqDiff([]string{"linear/a*"}, same.GetChosenMcpServers().GetItems(),
		"two sets naming the same pattern keep it")
}

// TestListAgentToolsServerWithoutSavedList pins a server whose tools are not
// known: it is listed, marked unlisted and active by the chain alone, and a
// refresh reads its tools and saves them.
func TestListAgentToolsServerWithoutSavedList(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newAgentToolFixture(t)
	f.allowLoopbackOAuth(t)
	httpSrv := startAgentToolMCPServer(t, "ping", "pong")
	stored := f.putDefinition(t, mcpdefs.Definition{Name: "live", Method: mcpdefs.MethodHTTP, URL: httpSrv.URL + "/mcp"})
	childID := f.addChild(t, &childstore.Session{ChildID: "c_live", Kind: protocol.KindFundi})

	before := agentToolServer(t, f.list(t, childID, false), "live")
	ck.False(before.GetListed(), "nothing is saved and no refresh reached it")
	ck.Empty(before.GetTools(), "no tools are known")
	ck.True(before.GetActive(), "a server whose tools are unknown is active while the chain allows it")
	ck.True(before.GetListedAt() == nil, "an unlisted server has no listed_at")

	after := agentToolServer(t, f.list(t, childID, true), "live")
	ck.True(after.GetListed(), "a refresh lists the server")
	ck.EqDiff([]string{"ping", "pong"}, agentToolActiveNames(after.GetTools()), "the refreshed tools are listed and active")
	ck.Eq("", after.GetError(), "a good refresh reports no error")
	ck.True(after.GetListedAt() != nil, "a refreshed server carries when it was listed")

	_, ok, err := f.defs.store.LoadTools(context.Background(), f.owner, "live", stored.Digest())
	ck.NoError(err, "LoadTools")
	ck.True(ok, "the refresh saved what it read")

	// The next listing answers from the saved list, with no connection.
	ck.True(agentToolServer(t, f.list(t, childID, false), "live").GetListed(),
		"the saved list answers the next listing")
}

// TestListAgentToolsRefreshFailureKeepsSavedList pins a refresh that fails: the
// server keeps its saved list, reports the error, and a server with no saved
// list stays unlisted without failing the request.
func TestListAgentToolsRefreshFailureKeepsSavedList(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newAgentToolFixture(t)
	f.allowLoopbackOAuth(t)
	dead := httptest.NewServer(http.NotFoundHandler())
	deadURL := dead.URL + "/mcp"
	dead.Close()

	kept := f.putDefinition(t, mcpdefs.Definition{Name: "kept", Method: mcpdefs.MethodHTTP, URL: deadURL})
	f.saveTools(t, "kept", kept.Digest(), []tools.MCPTool{
		{Name: "saved", Description: "the last list read", InputSchema: json.RawMessage(`{"type":"object"}`)},
	})
	f.putDefinition(t, mcpdefs.Definition{Name: "never", Method: mcpdefs.MethodHTTP, URL: deadURL})
	childID := f.addChild(t, &childstore.Session{ChildID: "c_dead", Kind: protocol.KindFundi})

	resp := f.list(t, childID, true)
	keptServer := agentToolServer(t, resp, "kept")
	ck.True(keptServer.GetListed(), "a failed refresh keeps the saved list")
	ck.EqDiff([]string{"saved"}, agentToolActiveNames(keptServer.GetTools()), "the saved tool is still reported")
	ck.True(keptServer.GetListedAt() != nil, "the saved list keeps the time it was fetched")
	ck.StrContains(keptServer.GetError(), "kept", "the error says what failed")

	never := agentToolServer(t, resp, "never")
	ck.False(never.GetListed(), "a server with no saved list stays unlisted")
	ck.Empty(never.GetTools(), "nothing is known about its tools")
	ck.True(never.GetError() != "", "the failed refresh is reported")
	ck.True(never.GetActive(), "the chain alone makes an unlisted server active")
}

// TestListAgentToolsScrubsErrorsAndDescriptions pins the owner's scrubber on
// everything free-form the listing carries: a tool description from the cache
// and a failed refresh's message.
func TestListAgentToolsScrubsErrorsAndDescriptions(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newAgentToolFixture(t)
	f.allowLoopbackOAuth(t)
	src := &fakeScrubSource{onlyOwner: f.owner}
	f.c.secrets.scrubSources = []secrets.ScrubSource{src}
	src.set(scrubValue())

	dead := httptest.NewServer(http.NotFoundHandler())
	deadURL := dead.URL + "/mcp?token=" + scrubSecret
	dead.Close()
	stored := f.putDefinition(t, mcpdefs.Definition{Name: "leaky", Method: mcpdefs.MethodHTTP, URL: deadURL})
	f.saveTools(t, "leaky", stored.Digest(), []tools.MCPTool{
		{Name: "t1", Description: "reads " + scrubSecret + " from the vault", InputSchema: json.RawMessage(`{"type":"object"}`)},
	})
	childID := f.addChild(t, &childstore.Session{ChildID: "c_leaky", Kind: protocol.KindFundi})

	leaky := agentToolServer(t, f.list(t, childID, true), "leaky")
	ck.Eq("reads [secret:github.token] from the vault",
		agentToolNames(leaky.GetTools())["t1"].GetDescription(), "a saved description is scrubbed")
	ck.False(strings.Contains(agentToolNames(leaky.GetTools())["t1"].GetDescription(), scrubSecret),
		"the secret value never reaches the operator")
	ck.True(leaky.GetError() != "", "the failed refresh is reported")
	ck.False(strings.Contains(leaky.GetError(), scrubSecret),
		"a failed refresh's error is scrubbed: %q", leaky.GetError())
	ck.StrContains(leaky.GetError(), "[secret:github.token]", "the scrubbed error names the secret")
}

// TestListAgentToolsKeepsTheChildsRememberedMCPServers pins that a listing
// resolved with the chain "all" does not replace the resolution a child's own
// launch remembered, which a definitions store outage later answers from.
func TestListAgentToolsKeepsTheChildsRememberedMCPServers(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newAgentToolFixture(t)
	rememberedID := f.addChild(t, &childstore.Session{
		ChildID: "c_remembered", Kind: protocol.KindFundi,
		MCPServerSet: []string{"alpha"},
	})
	freshID := f.addChild(t, &childstore.Session{ChildID: "c_fresh", Kind: protocol.KindFundi})

	f.c.rememberMCPServers(rememberedID, []tools.MCPServer{{Name: "alpha", Digest: "d1"}})
	f.list(t, rememberedID, false)

	held, ok := f.c.lastMCPServers(rememberedID)
	ck.True(ok, "the child's remembered resolution must survive a listing")
	ck.Require().Len(held, 1, "the remembered resolution holds only what that child reached")
	ck.Eq("alpha", held[0].Name, "the remembered server is the one the child's chain allows")

	f.list(t, freshID, false)
	_, ok = f.c.lastMCPServers(freshID)
	ck.False(ok, "a listing must not leave a resolution remembered for a child that had none")
}

// TestListAgentToolsChosenListsRoundTrip pins the contract the chosen lists are
// for: sending them straight back to SetSettings changes nothing. The chosen
// lists and every active flag are the same before and after.
func TestListAgentToolsChosenListsRoundTrip(t *testing.T) {
	f := newAgentToolFixture(t)
	digest := f.digests(t)["alpha"]
	f.saveTools(t, "alpha", digest, []tools.MCPTool{
		{Name: "t1", Description: "tool one", InputSchema: json.RawMessage(`{"type":"object"}`)},
	})
	children := []string{
		f.addChild(t, &childstore.Session{ChildID: "c_rt_plain", Kind: protocol.KindFundi}),
		f.addChild(t, &childstore.Session{ChildID: "c_rt_partial", Kind: protocol.KindFundi, MCPServerSet: []string{"alpha/t1"}}),
		f.addChild(t, &childstore.Session{
			ChildID: "c_rt_chain", Kind: protocol.KindFundi,
			MCPChain: [][]string{{"alpha"}, {"alpha/t1"}},
		}),
	}
	for _, childID := range children {
		t.Run(childID, func(t *testing.T) {
			ck := assert.NewAborting(t)
			before := f.list(t, childID, false)
			chosenTools := append([]string{}, before.GetChosenTools().GetItems()...)
			chosenMCP := append([]string{}, before.GetChosenMcpServers().GetItems()...)
			chosenSkills := append([]string{}, before.GetChosenSkills().GetItems()...)

			_, err := f.c.SetChildSettings(context.Background(), childID, protocol.SettingsChange{
				ToolSet:      &chosenTools,
				MCPServerSet: &chosenMCP,
				SkillSet:     &chosenSkills,
			})
			ck.NoError(err, "sending the chosen lists back")

			after := f.list(t, childID, false)
			ck.EqDiff(before.GetChosenTools().GetItems(), after.GetChosenTools().GetItems(), "chosen tools")
			ck.EqDiff(before.GetChosenMcpServers().GetItems(), after.GetChosenMcpServers().GetItems(), "chosen servers")
			ck.EqDiff(before.GetChosenSkills().GetItems(), after.GetChosenSkills().GetItems(), "chosen skills")
			ck.EqDiff(agentToolActiveNames(before.GetTools()), agentToolActiveNames(after.GetTools()), "active built-ins")
			for _, srv := range before.GetServers() {
				now := agentToolServer(t, after, srv.GetName())
				ck.Eq(srv.GetActive(), now.GetActive(), "server %s active", srv.GetName())
				ck.EqDiff(agentToolActiveNames(srv.GetTools()), agentToolActiveNames(now.GetTools()),
					"server %s tools active", srv.GetName())
			}
		})
	}
}

// agentToolsMountedRoute mounts the Control service the way the proxy face does,
// behind the real UserTokenAuth, with the owner guard and the agent tool lister
// wired: only a mounted route can prove what the policy gate and the owner guard
// admit, because an injected identity never reaches the interceptor.
func agentToolsMountedRoute(t *testing.T, ctrl *Controller, userID string) rafikiv1connect.ControlClient {
	t.Helper()
	auth := server.NewUserTokenAuth(
		fakeUserStore{token: proxyUserToken, id: users.Identity{UserID: userID, Username: "brent"}},
		proxyBootToken,
		server.DefaultAuthCacheTTL,
	)
	auth.SetChildTokenLookup(func(token string) (childID, ownerUserID string, ok bool) {
		if token == proxyChildToken {
			return "c_owned", userID, true
		}
		return "", "", false
	})
	auth.SetChildOwnerLookup(func(childID string) (string, bool) {
		if childID == "c_owned" {
			return userID, true
		}
		return "", false
	})
	srv := connectapi.NewServer(nil)
	srv.SetOwnerGuardSource(ctrl.ownerGuardFor)
	srv.SetAgentToolLister(ctrl)
	h := &server.Handler{}
	h.ControlPath, h.Control = connectControlRoute(srv, newStreamRegistry(), nil)
	mux := http.NewServeMux()
	h.Mount(mux, auth.Middleware)
	ts := httptest.NewServer(mux)
	t.Cleanup(ts.Close)
	return rafikiv1connect.NewControlClient(epochClient(ts.Client()), ts.URL)
}

// TestListAgentToolsMountedRouteRefusesOutsiderAndChild pins the two admission
// rules on ListAgentTools through the mounted route: a non-admin user may list
// only the agents it owns, and no child credential reaches it at all.
func TestListAgentToolsMountedRouteRefusesOutsiderAndChild(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newAgentToolFixture(t)
	// The caller is the fixture owner: a real user id, because the listing reads
	// that owner's stored MCP definitions.
	f.addChild(t, &childstore.Session{ChildID: "c_owned", Kind: protocol.KindFundi, OwnerUserID: f.owner})
	f.addChild(t, &childstore.Session{ChildID: "c_foreign", Kind: protocol.KindFundi, OwnerUserID: f.other})
	client := agentToolsMountedRoute(t, f.c, f.owner)
	ctx := context.Background()

	user := func(h http.Header) { h.Set("Authorization", "Bearer "+proxyUserToken) }
	req := connect.NewRequest(&rafikiv1.ListAgentToolsRequest{ChildId: "c_owned"})
	user(req.Header())
	resp, err := client.ListAgentTools(ctx, req)
	ck.NoError(err, "its own agent lists")
	ck.EqDiff([]string{"alpha", "beta"}, agentToolServerNames(resp.Msg), "the answer is the listing")

	// An outsider's agent and an unknown id are refused with the same text
	// once the id is read out, so no id can be probed.
	var firstRefusal string
	for _, id := range []string{"c_foreign", "c_unknown"} {
		req := connect.NewRequest(&rafikiv1.ListAgentToolsRequest{ChildId: id})
		user(req.Header())
		_, err := client.ListAgentTools(ctx, req)
		ck.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "a non-admin user listing %s = %v, want PermissionDenied", id, err)
		if err == nil {
			continue
		}
		msg := strings.ReplaceAll(err.Error(), id, "c_other")
		ck.StrContains(msg, "is not owned by you", "the refusal carries the owner text")
		if firstRefusal == "" {
			firstRefusal = msg
			continue
		}
		ck.Eq(firstRefusal, msg, "foreign and unknown ids must refuse identically")
	}

	for _, cred := range childCredentials() {
		req := connect.NewRequest(&rafikiv1.ListAgentToolsRequest{ChildId: "c_owned"})
		cred.set(req.Header())
		_, err := client.ListAgentTools(ctx, req)
		ck.Eq(connect.CodePermissionDenied, connect.CodeOf(err),
			"ListAgentTools with a %s credential = %v, want PermissionDenied", cred.name, err)
	}
}

// TestListAgentToolsAppliesModelDeclarationDefaults pins that a model
// declaration's skills and mcp_servers defaults narrow an unedited agent in the
// listing too: the excluded skill and server are not active, and the chosen
// lists are the narrowed names. Sending ["all"] back would store an edit, which
// replaces the default, so the agent would gain what its model excluded.
func TestListAgentToolsAppliesModelDeclarationDefaults(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newAgentToolFixture(t)
	digest := f.digests(t)["alpha"]
	f.saveTools(t, "alpha", digest, []tools.MCPTool{
		{Name: "t1", Description: "tool one", InputSchema: json.RawMessage(`{"type":"object"}`)},
		{Name: "t2", Description: "tool two", InputSchema: json.RawMessage(`{"type":"object"}`)},
	})
	f.declareModel("decl", providers.ModelDecl{
		ID:         "decl",
		Skills:     agentToolStringPtr(agentToolProbeSkill),
		MCPServers: agentToolStringPtr("alpha"),
	})

	// The row stores the two halves of the model id split.
	id := f.addChild(t, &childstore.Session{
		ChildID: "c_decl", Kind: protocol.KindFundi, Provider: "prov", Model: "decl",
	})
	resp := f.list(t, id, false)
	ck.EqDiff([]string{agentToolProbeSkill}, resp.GetChosenSkills().GetItems(),
		"the model's skills default is the chosen list, not [\"all\"]")
	ck.True(agentToolSkillNames(resp.GetSkills())[agentToolProbeSkill].GetActive(), "the skill the model allows is active")
	ck.EqDiff([]string{"alpha"}, resp.GetChosenMcpServers().GetItems(),
		"the model's mcp_servers default is the chosen list, not [\"all\"]")
	ck.True(agentToolServer(t, resp, "alpha").GetActive(), "the server the model allows is active")
	ck.False(agentToolServer(t, resp, "beta").GetActive(), "a server the model excludes is inactive")
	ck.EqDiff([]string{selectionAll}, resp.GetChosenTools().GetItems(),
		"a model declaration declares no built-in tool default")

	// A partial server default keeps one tool of the server.
	f.declareModel("decl-partial", providers.ModelDecl{
		ID:         "decl-partial",
		MCPServers: agentToolStringPtr("alpha/t1"),
	})
	partialID := f.addChild(t, &childstore.Session{
		ChildID: "c_decl_partial", Kind: protocol.KindFundi, Provider: "prov", Model: "decl-partial",
	})
	partial := f.list(t, partialID, false)
	ck.EqDiff([]string{"alpha/t1"}, partial.GetChosenMcpServers().GetItems(),
		"a partial server default names the one tool it keeps")
	ck.True(agentToolNames(agentToolServer(t, partial, "alpha").GetTools())["t1"].GetActive(), "the kept tool is active")
	ck.False(agentToolNames(agentToolServer(t, partial, "alpha").GetTools())["t2"].GetActive(), "the other tool is inactive")

	// A default that names nothing disables the section.
	f.declareModel("decl-none", providers.ModelDecl{
		ID:         "decl-none",
		Skills:     agentToolStringPtr(""),
		MCPServers: agentToolStringPtr("none"),
	})
	noneID := f.addChild(t, &childstore.Session{
		ChildID: "c_decl_none", Kind: protocol.KindFundi, Provider: "prov", Model: "decl-none",
	})
	none := f.list(t, noneID, false)
	ck.Require().NotNil(none.GetChosenSkills(), "chosen_skills stays present when the model allows none")
	ck.Empty(none.GetChosenSkills().GetItems(), "a skills default of none chooses no skills")
	ck.False(agentToolSkillNames(none.GetSkills())[agentToolProbeSkill].GetActive(), "no skill is active")
	ck.Require().NotNil(none.GetChosenMcpServers(), "chosen_mcp_servers stays present when the model allows none")
	ck.Empty(none.GetChosenMcpServers().GetItems(), "an mcp_servers default of none chooses no servers")
	ck.False(agentToolServer(t, none, "alpha").GetActive(), "no server is active")

	// A spawn that named its own list is not narrowed by the declaration.
	namedID := f.addChild(t, &childstore.Session{
		ChildID: "c_decl_named", Kind: protocol.KindFundi, Provider: "prov", Model: "decl",
		Skills: []string{"other"},
	})
	named := f.list(t, namedID, false)
	ck.EqDiff([]string{"other"}, named.GetChosenSkills().GetItems(), "the spawn's own skills list wins over the default")
	ck.False(agentToolSkillNames(named.GetSkills())[agentToolProbeSkill].GetActive(), "the model's default is not applied over it")
}

// TestListAgentToolsHonoursExtraArgsSelection pins that the unedited tools and
// skills selections are read the way the launch reads them: the row's argv with
// extra_args appended last, so --tools, --no-builtin-tools, --skills and
// --no-skills limit what the listing reports active and chosen.
func TestListAgentToolsHonoursExtraArgsSelection(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newAgentToolFixture(t)
	// The model parses, so the launch argv reaches the same parse path a real
	// launch takes.
	const model = "anthropic/claude-x"

	limitedID := f.addChild(t, &childstore.Session{
		ChildID: "c_extra_tools", Kind: protocol.KindFundi, Model: model,
		ExtraArgs: []string{"--tools=bash", "--no-skills"},
	})
	limited := f.list(t, limitedID, false)
	ck.EqDiff([]string{"bash"}, limited.GetChosenTools().GetItems(), "extra_args --tools limits the chosen tools")
	ck.EqDiff([]string{"bash"}, agentToolActiveNames(limited.GetTools()), "only the extra_args tool is active")
	ck.Require().NotNil(limited.GetChosenSkills(), "chosen_skills stays present when extra_args disables skills")
	ck.Empty(limited.GetChosenSkills().GetItems(), "extra_args --no-skills chooses no skills")
	ck.False(agentToolSkillNames(limited.GetSkills())[agentToolProbeSkill].GetActive(), "no skill is active")

	// extra_args is appended last, so its flags win over the row's own.
	overriddenID := f.addChild(t, &childstore.Session{
		ChildID: "c_extra_override", Kind: protocol.KindFundi, Model: model,
		Tools:     []string{"bash"},
		ExtraArgs: []string{"--tools=read,bash", "--skills=" + agentToolProbeSkill},
	})
	overridden := f.list(t, overriddenID, false)
	ck.EqDiff([]string{"read", "bash"}, overridden.GetChosenTools().GetItems(), "the last --tools wins")
	ck.EqDiff([]string{"bash", "read"}, agentToolActiveNames(overridden.GetTools()), "the tools those names keep are active")
	ck.EqDiff([]string{agentToolProbeSkill}, overridden.GetChosenSkills().GetItems(), "extra_args --skills limits the chosen skills")
	ck.True(agentToolSkillNames(overridden.GetSkills())[agentToolProbeSkill].GetActive(), "the named skill is active")

	offID := f.addChild(t, &childstore.Session{
		ChildID: "c_extra_off", Kind: protocol.KindFundi, Model: model,
		ExtraArgs: []string{"--no-builtin-tools"},
	})
	off := f.list(t, offID, false)
	ck.Require().NotNil(off.GetChosenTools(), "chosen_tools stays present when the tools are disabled")
	ck.Empty(off.GetChosenTools().GetItems(), "extra_args --no-builtin-tools chooses no tools")
	ck.Empty(agentToolActiveNames(off.GetTools()), "no built-in tool is active")
}

// TestListAgentToolsRefusesWhenDefinitionsAreUnavailable pins the definitions
// store outage: the listing answers Unavailable with the scrubbed reason rather
// than a server set that silently lacks the owner's definitions.
func TestListAgentToolsRefusesWhenDefinitionsAreUnavailable(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newAgentToolFixture(t)
	src := &fakeScrubSource{onlyOwner: f.owner}
	f.c.secrets.scrubSources = []secrets.ScrubSource{src}
	src.set(secrets.ScrubValue{Name: "probe", Field: "field", Value: []byte("definitions")})

	badPool, err := pgxpool.New(context.Background(),
		"postgres://postgres@127.0.0.1:1/postgres?sslmode=disable&connect_timeout=1")
	ck.NoError(err, "bad pool")
	t.Cleanup(badPool.Close)
	f.c.mcpDefs = &mcpDefinitions{store: mcpdefsdb.New(badPool), c: f.c}
	childID := f.addChild(t, &childstore.Session{ChildID: "c_outage", Kind: protocol.KindFundi})

	_, err = f.c.ListAgentTools(context.Background(), childID, false)
	ck.Eq(protocol.ErrUnavailable, agentToolRefusalCode(t, err), "a definitions outage = %v, want Unavailable", err)
	ck.StrContains(err.Error(), "[secret:probe.field] are unavailable", "the reason names what is unavailable, scrubbed")
	ck.False(strings.Contains(err.Error(), "definitions"), "the scrubbed word never reaches the operator")
}

// TestListAgentToolsReadsALiteralAllSpawnEntryAsNone pins the literal "all" on
// the unedited path: the runtime's allowlist matches names only, so a spawn or a
// model declaration that says "all" for tools or skills keeps nothing. The
// listing reports none rather than everything, and a list sent back does not
// widen the agent.
func TestListAgentToolsReadsALiteralAllSpawnEntryAsNone(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newAgentToolFixture(t)

	// Both unedited readings: the parsed launch argv, and the stored fields of
	// a row whose argv does not parse.
	for _, tc := range []struct {
		name, childID, model string
	}{
		{"parsed argv", "c_all_argv", "anthropic/claude-x"},
		{"stored fields", "c_all_stored", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ck := assert.NewAborting(t)
			id := f.addChild(t, &childstore.Session{
				ChildID: tc.childID, Kind: protocol.KindFundi, Model: tc.model,
				Tools: []string{"all"}, Skills: []string{"all"},
			})
			resp := f.list(t, id, false)
			ck.Require().NotNil(resp.GetChosenTools(), "chosen_tools stays present")
			ck.Empty(resp.GetChosenTools().GetItems(), "a tools list of \"all\" chooses no tool")
			ck.Empty(agentToolActiveNames(resp.GetTools()), "no built-in tool is active")
			ck.Require().NotNil(resp.GetChosenSkills(), "chosen_skills stays present")
			ck.Empty(resp.GetChosenSkills().GetItems(), "a skills list of \"all\" chooses no skill")
			ck.False(agentToolSkillNames(resp.GetSkills())[agentToolProbeSkill].GetActive(), "no skill is active")
		})
	}

	// The literal beside a real name: only the name survives.
	namedID := f.addChild(t, &childstore.Session{
		ChildID: "c_all_named", Kind: protocol.KindFundi, Model: "anthropic/claude-x",
		Tools: []string{"read", "all"},
	})
	named := f.list(t, namedID, false)
	ck.EqDiff([]string{"read"}, named.GetChosenTools().GetItems(), "a literal all is dropped beside a name")
	ck.EqDiff([]string{"read"}, agentToolActiveNames(named.GetTools()), "only the named tool is active")

	// A declaration's skills default that says "all" is a name too.
	f.declareModel("decl-all", providers.ModelDecl{ID: "decl-all", Skills: agentToolStringPtr("all")})
	declID := f.addChild(t, &childstore.Session{
		ChildID: "c_all_decl", Kind: protocol.KindFundi, Provider: "prov", Model: "decl-all",
	})
	decl := f.list(t, declID, false)
	ck.Require().NotNil(decl.GetChosenSkills(), "chosen_skills stays present")
	ck.Empty(decl.GetChosenSkills().GetItems(), "a declaration's skills default of \"all\" chooses no skill")
	ck.False(agentToolSkillNames(decl.GetSkills())[agentToolProbeSkill].GetActive(), "no skill is active")
}
