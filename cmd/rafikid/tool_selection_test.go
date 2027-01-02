// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/skills"

	"github.com/multigres/testkit/assert"
)

// selectionSnapshot is a fundi child's snapshot for the validation tests: a
// temporary workspace with one discoverable skill and one central MCP server.
func selectionFixture(t *testing.T) (*Controller, childstore.Snapshot) {
	t.Helper()
	ck := assert.NewAborting(t)
	dir := t.TempDir()
	skillDir := filepath.Join(dir, ".claude", "skills", "demo")
	ck.Require().NoError(os.MkdirAll(skillDir, 0o700), "skill dir")
	ck.Require().NoError(os.WriteFile(filepath.Join(skillDir, "SKILL.md"),
		[]byte("---\nname: demo\ndescription: A demo skill\n---\nbody\n"), 0o600), "SKILL.md")
	mcpPath := writeMCPConfig(t, `{"mcpServers":{"linear":{"command":"echo"}}}`)
	snap := childstore.Snapshot{
		ChildID:     "c_kid",
		Kind:        protocol.KindFundi,
		Cwd:         dir,
		OwnerUserID: "",
		MCPConfig:   mcpPath,
	}
	return newTestController(t), snap
}

func wantSelectionRefusal(t *testing.T, err error, message string) {
	t.Helper()
	ck := assert.NewAborting(t)
	ck.Require().Error(err, "expected a refusal")
	var ce *connectapi.ControllerError
	ck.Require().True(errors.As(err, &ce), "want *connectapi.ControllerError, got %T: %v", err, err)
	ck.Eq(protocol.ErrInvalidArgs, ce.Code, "code")
	ck.Eq(message, ce.Message, "message")
}

func stringsP(items ...string) *[]string { return &items }

func TestValidateToolSelectionKindRefusals(t *testing.T) {
	c, base := selectionFixture(t)
	ctx := context.Background()
	for _, tc := range []struct {
		name   string
		kind   string
		change protocol.SettingsChange
		want   string
	}{
		{"claude tools", protocol.KindClaude, protocol.SettingsChange{ToolSet: stringsP("bash")}, "tools applies only to fundi agents"},
		{"claude skills", protocol.KindClaude, protocol.SettingsChange{SkillSet: stringsP("demo")}, "skills applies only to fundi agents"},
		{"script tools", protocol.KindScript, protocol.SettingsChange{ToolSet: stringsP("bash")}, "tools applies only to fundi agents"},
		{"script mcp_servers", protocol.KindScript, protocol.SettingsChange{MCPServerSet: stringsP("linear")}, "mcp_servers applies only to fundi and claude agents"},
		{"script skills", protocol.KindScript, protocol.SettingsChange{SkillSet: stringsP("demo")}, "skills applies only to fundi agents"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			snap := base
			snap.Kind = tc.kind
			_, err := c.validateToolSelection(ctx, snap, tc.change)
			wantSelectionRefusal(t, err, tc.want)
		})
	}
}

// TestValidateToolSelectionExtraArgFlags pins that an edit is refused when
// extra_args carries a flag for the same choice, in every spelling the flag
// parser accepts.
func TestValidateToolSelectionExtraArgFlags(t *testing.T) {
	c, base := selectionFixture(t)
	ctx := context.Background()
	for _, tc := range []struct {
		name   string
		change protocol.SettingsChange
		extra  []string
		want   string
	}{
		{"--tools", protocol.SettingsChange{ToolSet: stringsP("bash")}, []string{"--tools", "bash"}, "tools cannot be changed while extra_args carries --tools"},
		{"-tools", protocol.SettingsChange{ToolSet: stringsP("bash")}, []string{"-tools", "bash"}, "tools cannot be changed while extra_args carries --tools"},
		{"--tools=x", protocol.SettingsChange{ToolSet: stringsP("bash")}, []string{"--tools=bash"}, "tools cannot be changed while extra_args carries --tools"},
		{"-no-builtin-tools", protocol.SettingsChange{ToolSet: stringsP("bash")}, []string{"-no-builtin-tools=true"}, "tools cannot be changed while extra_args carries --no-builtin-tools"},
		{"--mcp-servers", protocol.SettingsChange{MCPServerSet: stringsP("linear")}, []string{"--mcp-servers", "linear"}, "mcp_servers cannot be changed while extra_args carries --mcp-servers"},
		{"--mcp-servers=x", protocol.SettingsChange{MCPServerSet: stringsP("linear")}, []string{"-mcp-servers=linear"}, "mcp_servers cannot be changed while extra_args carries --mcp-servers"},
		{"--no-mcp", protocol.SettingsChange{MCPServerSet: stringsP("linear")}, []string{"--no-mcp"}, "mcp_servers cannot be changed while extra_args carries --no-mcp"},
		{"--mcp-config", protocol.SettingsChange{MCPServerSet: stringsP("linear")}, []string{"--mcp-config=/tmp/x"}, "mcp_servers cannot be changed while extra_args carries --mcp-config"},
		{"--skills", protocol.SettingsChange{SkillSet: stringsP("demo")}, []string{"--skills", "demo"}, "skills cannot be changed while extra_args carries --skills"},
		{"-no-skills", protocol.SettingsChange{SkillSet: stringsP("demo")}, []string{"-no-skills"}, "skills cannot be changed while extra_args carries --no-skills"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			snap := base
			snap.ExtraArgs = tc.extra
			_, err := c.validateToolSelection(ctx, snap, tc.change)
			wantSelectionRefusal(t, err, tc.want)
		})
	}
}

// A claude child's mcp_servers is the gateway server list its launch lists, so
// the edit is accepted and the flags that fight it are Claude Code's own: a
// --mcp-servers or --no-mcp flag shapes a fundi child's chain and never refuses
// a claude edit.
func TestValidateToolSelectionClaudeMCPServers(t *testing.T) {
	c, base := selectionFixture(t)
	claude := base
	claude.Kind = protocol.KindClaude
	ctx := context.Background()
	get := func(snap childstore.Snapshot, list *[]string) (validatedToolSelection, error) {
		return c.validateToolSelection(ctx, snap, protocol.SettingsChange{MCPServerSet: list})
	}

	out, err := get(claude, stringsP("linear", "linear/get_issue"))
	assert.NewAborting(t).Require().NoError(err, "a claude gateway list accepted")
	assert.NewAborting(t).EqDeep([]string{"linear", "linear/get_issue"}, *out.MCPServers, "entries kept in order")

	out, err = get(claude, stringsP())
	assert.NewAborting(t).Require().NoError(err, "none accepted")
	assert.NewAborting(t).Eq(0, len(*out.MCPServers), "empty means none")

	out, err = get(claude, stringsP("all"))
	assert.NewAborting(t).Require().NoError(err, "all accepted")
	assert.NewAborting(t).EqDeep([]string{"all"}, *out.MCPServers, "all alone")

	_, err = get(claude, stringsP("nope"))
	wantSelectionRefusal(t, err, `no MCP server is named "nope"; run: rafiki mcp ls`)

	_, err = get(claude, stringsP("all", "linear"))
	wantSelectionRefusal(t, err, `mcp_servers: "all" cannot be combined with other names`)

	for _, tc := range []struct {
		name  string
		extra []string
		want  string
	}{
		{"--strict-mcp-config", []string{"--strict-mcp-config"}, "mcp_servers cannot be changed while extra_args carries --strict-mcp-config"},
		{"-strict-mcp-config", []string{"-strict-mcp-config=true"}, "mcp_servers cannot be changed while extra_args carries --strict-mcp-config"},
		{"--mcp-config", []string{"--mcp-config", "/tmp/x.json"}, "mcp_servers cannot be changed while extra_args carries --mcp-config"},
		{"--mcp-config=x", []string{"-mcp-config=/tmp/x.json"}, "mcp_servers cannot be changed while extra_args carries --mcp-config"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			snap := claude
			snap.ExtraArgs = tc.extra
			_, err := get(snap, stringsP("linear"))
			wantSelectionRefusal(t, err, tc.want)
		})
	}

	// rafiki's own agent flags do not shape a claude child's gateway list.
	for _, extra := range [][]string{{"--mcp-servers", "linear"}, {"--no-mcp"}} {
		snap := claude
		snap.ExtraArgs = extra
		_, err := get(snap, stringsP("linear"))
		assert.NewAborting(t).NoError(err, "a fundi flag leaves a claude gateway edit alone: %v", extra)
	}
}

func TestValidateToolSelectionTools(t *testing.T) {
	c, base := selectionFixture(t)
	ctx := context.Background()
	get := func(list *[]string) (validatedToolSelection, error) {
		return c.validateToolSelection(ctx, base, protocol.SettingsChange{ToolSet: list})
	}

	out, err := get(stringsP("  bash ", "", "bash", "read"))
	assert.NewAborting(t).Require().NoError(err, "trimmed list accepted")
	assert.NewAborting(t).EqDeep([]string{"bash", "read"}, *out.Tools, "trimmed, emptied and deduplicated")

	out, err = get(stringsP("glob"))
	assert.NewAborting(t).Require().NoError(err, "canonicalised accepted")
	assert.NewAborting(t).EqDeep([]string{"Glob"}, *out.Tools, "canonical spelling")

	out, err = get(stringsP())
	assert.NewAborting(t).Require().NoError(err, "none accepted")
	assert.NewAborting(t).Eq(0, len(*out.Tools), "empty means none")

	out, err = get(stringsP("all"))
	assert.NewAborting(t).Require().NoError(err, "all accepted")
	assert.NewAborting(t).EqDeep([]string{"all"}, *out.Tools, "all alone")

	_, err = get(stringsP("all", "bash"))
	wantSelectionRefusal(t, err, `tools: "all" cannot be combined with other names`)

	_, err = get(stringsP("bsah"))
	wantSelectionRefusal(t, err, `no tool is named "bsah"`)

	_, err = get(stringsP("call_tool"))
	wantSelectionRefusal(t, err, `no tool is named "call_tool"`)
}

func TestValidateToolSelectionMCPServers(t *testing.T) {
	c, base := selectionFixture(t)
	ctx := context.Background()
	get := func(list *[]string) (validatedToolSelection, error) {
		return c.validateToolSelection(ctx, base, protocol.SettingsChange{MCPServerSet: list})
	}

	out, err := get(stringsP("linear", "linear/get_issue", "lin*"))
	assert.NewAborting(t).Require().NoError(err, "known servers and globs accepted")
	assert.NewAborting(t).EqDeep([]string{"linear", "linear/get_issue", "lin*"}, *out.MCPServers, "entries kept in order")

	out, err = get(stringsP("all"))
	assert.NewAborting(t).Require().NoError(err, "all accepted")
	assert.NewAborting(t).EqDeep([]string{"all"}, *out.MCPServers, "all alone")

	_, err = get(stringsP("all", "linear"))
	wantSelectionRefusal(t, err, `mcp_servers: "all" cannot be combined with other names`)

	_, err = get(stringsP("a,b"))
	wantSelectionRefusal(t, err, `invalid MCP server pattern "a,b": a comma separates patterns`)

	_, err = get(stringsP("nope"))
	wantSelectionRefusal(t, err, `no MCP server is named "nope"; run: rafiki mcp ls`)

	_, err = get(stringsP("nope/get_issue"))
	wantSelectionRefusal(t, err, `no MCP server is named "nope"; run: rafiki mcp ls`)
}

func TestValidateToolSelectionSkills(t *testing.T) {
	c, base := selectionFixture(t)
	ctx := context.Background()
	get := func(snap childstore.Snapshot, list *[]string) (validatedToolSelection, error) {
		return c.validateToolSelection(ctx, snap, protocol.SettingsChange{SkillSet: list})
	}

	out, err := get(base, stringsP("demo"))
	assert.NewAborting(t).Require().NoError(err, "a discoverable skill accepted")
	assert.NewAborting(t).EqDeep([]string{"demo"}, *out.Skills, "qualified name kept")

	out, err = get(base, stringsP("all"))
	assert.NewAborting(t).Require().NoError(err, "all accepted")
	assert.NewAborting(t).EqDeep([]string{"all"}, *out.Skills, "all alone")

	_, err = get(base, stringsP("nope"))
	wantSelectionRefusal(t, err, `no skill is named "nope"`)

	// A workspace whose skill directory cannot be read skips the name check
	// rather than refusing a name the agent could have.
	unreadable := base
	unreadable.Cwd = t.TempDir()
	assert.NewAborting(t).Require().NoError(os.MkdirAll(filepath.Join(unreadable.Cwd, ".claude"), 0o700), "mkdir")
	assert.NewAborting(t).Require().NoError(os.WriteFile(filepath.Join(unreadable.Cwd, ".claude", "skills"), []byte("not a dir"), 0o600), "file")
	_, err = get(unreadable, stringsP("nope"))
	assert.NewAborting(t).NoError(err, "an unreadable skills dir must skip the check")
}

func TestCurrentSelectionReadsRowThenRequest(t *testing.T) {
	ck := assert.NewAborting(t)
	c := newTestController(t)
	req := protocol.SpawnRequest{
		ToolSet:      []string{"bash"},
		MCPServerSet: []string{},
		SkillSet:     []string{"all"},
	}
	sel := c.currentSelection("c_absent", &req)
	ck.Require().NotNil(sel.Tools, "request tools")
	ck.EqDeep([]string{"bash"}, *sel.Tools, "request tools")
	ck.Require().NotNil(sel.MCPServers, "request mcp servers present empty")
	ck.Len(*sel.MCPServers, 0, "present empty means none")
	ck.Require().NotNil(sel.Skills, "request skills")
	ck.EqDeep([]string{"all"}, *sel.Skills, "request skills")

	c.st.Insert(&childstore.Session{
		ChildID:      "c_row",
		Kind:         protocol.KindFundi,
		OwnerUserID:  "u_1",
		ToolSet:      []string{"read"},
		MCPServerSet: []string{"linear"},
		SkillSet:     []string{},
	})
	sel = c.currentSelection("c_row", &req)
	ck.Require().NotNil(sel.Tools, "row tools")
	ck.EqDeep([]string{"read"}, *sel.Tools, "the row's selection wins over the request")
	ck.Require().NotNil(sel.MCPServers, "row mcp servers")
	ck.EqDeep([]string{"linear"}, *sel.MCPServers, "row mcp servers")
	ck.Require().NotNil(sel.Skills, "row skills present empty")
	ck.Len(*sel.Skills, 0, "row empty means none")
	// The selection is a copy: mutating it must not edit the stored row.
	(*sel.Tools)[0] = "MUTATED"
	row, _ := c.st.Get("c_row")
	ck.Eq("read", row.ToolSet[0], "the selection must not alias the stored row")

	// An unedited row keeps all three nil.
	c.st.Insert(&childstore.Session{ChildID: "c_plain", Kind: protocol.KindFundi, OwnerUserID: "u_1"})
	sel = c.currentSelection("c_plain", &req)
	ck.Nil(sel.Tools, "an unedited row keeps tools absent")
	ck.Nil(sel.MCPServers, "an unedited row keeps mcp servers absent")
	ck.Nil(sel.Skills, "an unedited row keeps skills absent")
}

// TestValidateToolSelectionSkillsHonoursExtraArgSkillDirs pins that a
// --skills-dir carried in extra_args contributes its skills to the check, the
// same way the launch parses it.
func TestValidateToolSelectionSkillsHonoursExtraArgSkillDirs(t *testing.T) {
	ck := assert.NewAborting(t)
	c, base := selectionFixture(t)
	extra := t.TempDir()
	skillDir := filepath.Join(extra, "extrademo")
	ck.Require().NoError(os.MkdirAll(skillDir, 0o700), "extra skill dir")
	ck.Require().NoError(os.WriteFile(filepath.Join(skillDir, "SKILL.md"),
		[]byte("---\nname: extrademo\ndescription: From an extra dir\n---\nbody\n"), 0o600), "SKILL.md")
	base.Model = "anthropic/claude-sonnet-4-5"
	base.ExtraArgs = []string{"--skills-dir", extra}

	out, err := c.validateToolSelection(context.Background(), base, protocol.SettingsChange{SkillSet: stringsP("extrademo")})
	ck.Require().NoError(err, "a skill from --skills-dir in extra_args is accepted")
	ck.EqDeep([]string{"extrademo"}, *out.Skills, "qualified name kept")
}

// TestValidateToolSelectionSkillsReadsCachedRemoteSkills pins that the bound
// executor's cached project skills are accepted without asking the executor:
// the validation never refreshes the project snapshot, so it cannot publish or
// suppress the child's project instructions. A not-yet-loaded snapshot skips
// the check instead.
func TestValidateToolSelectionSkillsReadsCachedRemoteSkills(t *testing.T) {
	ck := assert.NewAborting(t)
	c, base := selectionFixture(t)
	c.execPool = &fakePool{}
	published := 0
	be := &boundExecutor{
		childID:       base.ChildID,
		projectLoaded: true,
		projectReady:  true,
		projectSkills: []skills.SkillMeta{{Name: "projskill", Namespace: "rafiki", Description: "remote"}},
		onProjectContext: func(*childstore.WorkspaceProjectContext, bool) {
			published++
		},
	}
	c.noteBoundExecutor(base.ChildID, be)

	out, err := c.validateToolSelection(context.Background(), base, protocol.SettingsChange{SkillSet: stringsP("rafiki:projskill")})
	ck.Require().NoError(err, "a cached remote project skill is accepted")
	ck.EqDeep([]string{"rafiki:projskill"}, *out.Skills, "qualified name kept")
	ck.Eq(0, published, "validation must not publish project instructions")

	_, err = c.validateToolSelection(context.Background(), base, protocol.SettingsChange{SkillSet: stringsP("rafiki:nosuch")})
	wantSelectionRefusal(t, err, `no skill is named "rafiki:nosuch"`)

	unloaded := &boundExecutor{childID: base.ChildID}
	c.noteBoundExecutor(base.ChildID, unloaded)
	_, err = c.validateToolSelection(context.Background(), base, protocol.SettingsChange{SkillSet: stringsP("rafiki:anything")})
	ck.NoError(err, "a project snapshot that is not loaded skips the check")

	// A binding restored from the stored project snapshot (after a resume or a
	// restart) is loaded but carries no skill list: the workspace's skills are
	// unknown, so the check is skipped rather than refusing a valid skill.
	restored := &boundExecutor{childID: base.ChildID, projectLoaded: true, projectRestored: true}
	c.noteBoundExecutor(base.ChildID, restored)
	_, err = c.validateToolSelection(context.Background(), base, protocol.SettingsChange{SkillSet: stringsP("rafiki:projskill")})
	ck.NoError(err, "a restored executor with no cached project skills skips the check")

	// A fresh loaded binding with genuinely no project skills still checks
	// against its empty cached list.
	fresh := &boundExecutor{childID: base.ChildID, projectLoaded: true}
	c.noteBoundExecutor(base.ChildID, fresh)
	_, err = c.validateToolSelection(context.Background(), base, protocol.SettingsChange{SkillSet: stringsP("rafiki:nosuch")})
	wantSelectionRefusal(t, err, `no skill is named "rafiki:nosuch"`)
}
