package main

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"

	"go.graveland.dev/rafiki/pkg/claudetools"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/gen/rafiki/v1/rafikiv1connect"
	"go.graveland.dev/rafiki/pkg/presets"
	"go.graveland.dev/rafiki/pkg/profile"
	"go.graveland.dev/rafiki/pkg/protocol"

	"github.com/multigres/testkit/assert"
)

// TestPresetPutRequiresFileWithPins runs the production CLI through Connect
// against a test-owned socket. A successful put seeds an existing preset so
// the fileless case proves it cannot submit a replacement for that preset.
func TestPresetPutRequiresFileWithPins(t *testing.T) {
	c := assert.NewAborting(t)
	isolateProfiles(t)
	resetProfileCache()
	t.Cleanup(resetProfileCache)

	dir, err := os.MkdirTemp("", "pp") // keep the socket under the Unix path limit
	c.NoError(err)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	sock := filepath.Join(dir, "control.sock")
	stub := &presetPutRecorder{}
	route, handler := rafikiv1connect.NewControlHandler(stub)
	serveConnectOnUnixSocket(t, sock, route, handler)
	c.NoError(profile.Save(profile.Set{Profiles: map[string]profile.Profile{
		"scratch": {Name: "scratch", Socket: sock},
	}}))
	c.NoError(profile.SavePointer("scratch"))

	runPut := func(name string, args ...string) error {
		cmd := newRootCmd()
		cmd.SetArgs(append([]string{"preset", "put", name}, args...))
		return cmd.ExecuteContext(t.Context())
	}

	file := filepath.Join(t.TempDir(), "seat.json")
	c.NoError(os.WriteFile(file, []byte(`{
		"model":"example/model", "tools":["memory_get"], "max_cost":2.5,
		"pins":[{"text":"from file","why":"first"}]
	}`), 0600))
	c.NoError(runPut("existing", "-f", file, "--pin-memory", "second=user.rules", "--pin", "third=x=y"))
	stub.mu.Lock()
	saved := stub.latest
	stub.mu.Unlock()
	c.NotNil(saved)
	c.Eq("existing", saved.GetName())
	c.Eq("example/model", saved.GetModel())
	c.EqDeep([]string{"memory_get"}, saved.GetTools().GetItems())
	c.Eq(2.5, saved.GetMaxCost())
	c.EqDeep([]protocol.PinSpec{
		{Text: "from file", Why: "first"},
		{MemoryPath: "user.rules", Why: "second"},
		{Text: "x=y", Why: "third"},
	}, presets.FromProto(saved).Pins)

	for _, name := range []string{"existing", "new-seat"} {
		t.Run(name, func(t *testing.T) {
			c := assert.NewCollecting(t)
			err := runPut(name, "--pin", "why=text")
			if err == nil {
				t.Error("put without -f succeeded")
			} else {
				c.StrContains(err.Error(), "-f is required")
			}
			stub.mu.Lock()
			defer stub.mu.Unlock()
			c.Eq(int64(1), stub.latest.GetVersion(), "fileless put must not send a write")
			c.True(stub.latest == saved, "the saved preset must not be replaced")
		})
	}
}

type presetPutRecorder struct {
	rafikiv1connect.UnimplementedControlHandler
	mu     sync.Mutex
	latest *rafikiv1.PresetRow
}

func (s *presetPutRecorder) PutPreset(_ context.Context, req *connect.Request[rafikiv1.PutPresetRequest]) (*connect.Response[rafikiv1.PutPresetResponse], error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	row := req.Msg.GetPreset()
	row.Version = s.latest.GetVersion() + 1
	s.latest = row
	return connect.NewResponse(&rafikiv1.PutPresetResponse{Preset: row}), nil
}

// TestPresetPutNameMismatch pins put's guard: a spec that names itself must
// be saved under the same name, or the file and the argument disagree about
// what is being written.
func TestPresetPutNameMismatch(t *testing.T) {
	c := assert.NewCollecting(t)
	_, err := presetPutRequest("argname", []byte(`{"name":"filename"}`), nil, nil, nil, nil)
	c.Require().Error(err, "presetPutRequest with a mismatched name = nil error, want a failure")
	c.StrContains(err.Error(), `name in file "filename" does not match "argname"`, "error = %v, want the mismatch named with both names", err)
}

// TestPresetPutParsesTriState pins the tri-state allowlist handling in put's
// file-to-request step: `[]` must survive as a NON-nil empty Tools ("none"),
// absent must stay nil ("the kind's default"). Collapsing the two would turn
// "all tools" into "no tools" on a plain save.
func TestPresetPutParsesTriState(t *testing.T) {
	c := assert.NewCollecting(t)
	req, err := presetPutRequest("strict", []byte(`{"tools":[]}`), nil, nil, nil, nil)
	c.Require().NoError(err, "presetPutRequest(tools:[])")
	c.Require().NotNil(req.Preset.Tools, "Tools = nil for {\"tools\":[]}, want a non-nil empty StringList (none)")
	c.Empty(req.Preset.Tools.Items, "Tools.Items")

	req, err = presetPutRequest("bare", []byte(`{}`), nil, nil, nil, nil)
	c.Require().NoError(err, "presetPutRequest({})")
	c.Nil(req.Preset.Tools, "Tools")
}

// TestPresetPutWorkspaceTools pins --workspace-tools on `preset put`: the flag
// overrides the file's value, and leaving it off keeps the file's — including
// "native", which on a PRESET is a real pin (the built-ins stay) and not a
// synonym for unset. Folding it into "" would turn a pin into "the spawn's
// choice", the opposite of what the caller wrote.
func TestPresetPutWorkspaceTools(t *testing.T) {
	c := assert.NewCollecting(t)

	// The flag overrides the file, whichever way the file points.
	rafiki := "rafiki"
	native := "native"
	for _, tc := range []struct {
		doc  string
		flag *string
		want *string
	}{
		{`{"kind":"claude"}`, &rafiki, &rafiki},
		{`{"kind":"claude","workspace_tools":"native"}`, &rafiki, &rafiki},
		{`{"kind":"claude","workspace_tools":"rafiki"}`, &native, &native},
		{`{"kind":"claude","workspace_tools":"native"}`, nil, &native},
		{`{"kind":"claude"}`, nil, nil},
	} {
		req, err := presetPutRequest("claude-seat", []byte(tc.doc), tc.flag, nil, nil, nil)
		c.Require().NoError(err, "presetPutRequest(%s, flag=%v)", tc.doc, tc.flag)
		if tc.want == nil {
			c.Eq("", req.Preset.GetWorkspaceTools(), "unset stays unset for %s", tc.doc)
			continue
		}
		c.Eq(*tc.want, req.Preset.GetWorkspaceTools(), "workspace_tools for %s, flag=%v", tc.doc, tc.flag)
	}
}

// TestPresetPutWorkspaceToolsFlag pins the flag's own parsing: only the two
// real modes are accepted, judged by exact match rather than through
// protocol.NormalizeWorkspaceTools — that helper folds "native" into the empty
// string, which for a preset is a different value.
func TestPresetPutWorkspaceToolsFlag(t *testing.T) {
	c := assert.NewCollecting(t)

	cmd := newPresetPutCmd()
	got, err := presetPutWorkspaceToolsFlag(cmd)
	c.Require().NoError(err, "no flag")
	c.Nil(got, "an unset flag must not override the file")

	for _, mode := range []string{"native", "rafiki"} {
		cmd = newPresetPutCmd()
		c.Require().NoError(cmd.Flags().Set("workspace-tools", mode), "--workspace-tools %s", mode)
		got, err = presetPutWorkspaceToolsFlag(cmd)
		c.Require().NoError(err, "--workspace-tools %s", mode)
		c.Require().NotNil(got, "--workspace-tools %s", mode)
		c.Eq(mode, *got, "--workspace-tools %s", mode)
	}

	cmd = newPresetPutCmd()
	c.Require().NoError(cmd.Flags().Set("workspace-tools", "none"))
	_, err = presetPutWorkspaceToolsFlag(cmd)
	c.Require().Error(err, "--workspace-tools none = nil error")
	c.StrContains(err.Error(), `"native"`, "the refusal names the accepted values: %v", err)
}

// TestPresetGetShowsWorkspaceTools pins that `preset get` renders the field:
// the table row appears only for a SET value, and "native" prints as itself.
func TestPresetGetShowsWorkspaceTools(t *testing.T) {
	c := assert.NewCollecting(t)
	native := "native"
	set := presets.Record{Name: "claude-seat", Kind: presets.KindClaude, WorkspaceTools: &native}
	cells := presetSpecCells(presetViewOf(presets.ToProto(set)))
	found := false
	for _, cell := range cells {
		if cell[0] == "workspace_tools" {
			found = true
			c.Eq("native", cell[1], "workspace_tools cell")
		}
	}
	c.True(found, "preset get does not show a set workspace_tools: %v", cells)

	unset := presets.Record{Name: "claude-seat", Kind: presets.KindClaude}
	for _, cell := range presetSpecCells(presetViewOf(presets.ToProto(unset))) {
		c.NotEq("workspace_tools", cell[0], "an unset workspace_tools must not print a row")
	}
}

// TestPresetViewJSONShape pins the JSON shape a get/list prints: the spec's
// fields flatten to the TOP LEVEL next to the version metadata — "model" as
// a sibling of "version", not nested under a "spec" key.
func TestPresetViewJSONShape(t *testing.T) {
	c := assert.NewCollecting(t)
	rec := presets.Record{Name: "reviewer", Kind: presets.KindFundi, Model: "anthropic/claude-sonnet-4-5"}
	rec.CreatedAt = time.Date(2026, 9, 22, 12, 0, 0, 0, time.UTC)
	view := presetView{
		Version:   3,
		CreatedAt: rec.CreatedAt,
		Spec:      presets.SpecOf(rec),
	}
	b, err := json.Marshal(view)
	c.Require().NoError(err, "marshal presetView")
	var m map[string]any
	c.Require().NoError(json.Unmarshal(b, &m), "decode")
	c.Eq(3, m["version"].(float64), "version = %v, want 3", m["version"])
	if m["model"] != "anthropic/claude-sonnet-4-5" {
		t.Errorf("model = %v, want the spec's model flattened to the top level", m["model"])
	}
	if m["name"] != "reviewer" {
		t.Errorf("name = %v, want the spec's name flattened to the top level", m["name"])
	}
	if m["kind"] != presets.KindFundi {
		t.Errorf("kind = %v, want fundi", m["kind"])
	}
}

// TestPresetViewDeletedAt pins the omitempty on deleted_at: a live preset
// must not print a deleted_at key at all.
func TestPresetViewDeletedAt(t *testing.T) {
	c := assert.NewCollecting(t)
	rec := presets.Record{Name: "x", Kind: presets.KindFundi}
	b, err := json.Marshal(presetView{Spec: presets.SpecOf(rec)})
	c.Require().NoError(err)
	c.NotStrContains(string(b), "deleted_at", "live preset view carries deleted_at: %s", b)
}

// TestPresetPutMCPServersFlag pins --mcp-servers' parsing on preset put. The
// override is tri-state: not given is a nil pointer (the file decides), "all"
// is a non-nil pointer to a nil slice (clear the file's list to unset), "none"
// is a non-nil empty set, and a list is those patterns.
func TestPresetPutMCPServersFlag(t *testing.T) {
	c := assert.NewCollecting(t)

	cmd := newPresetPutCmd()
	c.Require().NotNil(cmd.Flags().Lookup("mcp-servers"), "preset put has no --mcp-servers flag")
	got, err := presetPutMCPServersFlag(cmd)
	c.Require().NoError(err, "unset flag")
	c.Nil(got, "an unset flag must not override the file")

	cmd = newPresetPutCmd()
	c.Require().NoError(cmd.Flags().Set("mcp-servers", "linear-*,github"))
	got, err = presetPutMCPServersFlag(cmd)
	c.Require().NoError(err, "list")
	c.Require().NotNil(got, "list")
	c.EqDeep([]string{"linear-*", "github"}, *got, "list")

	cmd = newPresetPutCmd()
	c.Require().NoError(cmd.Flags().Set("mcp-servers", "none"))
	got, err = presetPutMCPServersFlag(cmd)
	c.Require().NoError(err, "none")
	c.Require().NotNil(got, "none")
	c.NotNil(*got, "none is a non-nil empty slice")
	c.Empty(*got, "none")

	cmd = newPresetPutCmd()
	c.Require().NoError(cmd.Flags().Set("mcp-servers", "all"))
	got, err = presetPutMCPServersFlag(cmd)
	c.Require().NoError(err, "all")
	c.Require().NotNil(got, "all still overrides the file")
	c.Nil(*got, "all clears the value to unset")

	for _, bad := range []string{"", "a**b", "none,all"} {
		cmd = newPresetPutCmd()
		c.Require().NoError(cmd.Flags().Set("mcp-servers", bad))
		_, err = presetPutMCPServersFlag(cmd)
		c.Require().Error(err, "--mcp-servers %q must be refused", bad)
		c.StrContains(err.Error(), "--mcp-servers", "error names the flag: %v", err)
	}
}

// TestPresetPutMCPServersOverride pins --mcp-servers' effect on the request:
// the flag overrides the file's mcp_servers whichever way the file points, and
// leaving it off keeps the file's value.
func TestPresetPutMCPServersOverride(t *testing.T) {
	c := assert.NewCollecting(t)

	req, err := presetPutRequest("seat", []byte(`{"mcp_servers":["from-file"]}`), nil, nil, nil, nil)
	c.Require().NoError(err, "file only")
	c.EqDeep([]string{"from-file"}, req.Preset.GetMcpServers().GetItems(), "the file's list is kept")

	override := []string{"linear-*", "github"}
	req, err = presetPutRequest("seat", []byte(`{"mcp_servers":["from-file"]}`), nil, &override, nil, nil)
	c.Require().NoError(err, "flag list")
	c.EqDeep(override, req.Preset.GetMcpServers().GetItems(), "the flag overrides the file")

	none := []string{}
	req, err = presetPutRequest("seat", []byte(`{"mcp_servers":["from-file"]}`), nil, &none, nil, nil)
	c.Require().NoError(err, "flag none")
	c.Require().NotNil(req.Preset.GetMcpServers(), "none must be a present empty StringList")
	c.Empty(req.Preset.GetMcpServers().GetItems(), "none")

	var unset []string
	req, err = presetPutRequest("seat", []byte(`{"mcp_servers":["from-file"]}`), nil, &unset, nil, nil)
	c.Require().NoError(err, "flag all")
	c.Nil(req.Preset.GetMcpServers(), "all clears the file's list to unset")

	req, err = presetPutRequest("seat", []byte(`{}`), nil, &unset, nil, nil)
	c.Require().NoError(err, "flag all on a bare file")
	c.Nil(req.Preset.GetMcpServers(), "all leaves an unset list unset")
}

// TestPresetPutClaudeToolFlags pins --claude-mcp-servers and --claude-tools on
// preset put. Unlike --mcp-servers, "all" is a stored entry of its own rather
// than a clearing of the list, so a non-nil pointer to ["all"] means keep
// everything; nil is "the flag was not given" and a non-nil empty slice is
// none.
func TestPresetPutClaudeToolFlags(t *testing.T) {
	c := assert.NewCollecting(t)

	cmd := newPresetPutCmd()
	c.Require().NotNil(cmd.Flags().Lookup("claude-mcp-servers"), "preset put has no --claude-mcp-servers flag")
	c.Require().NotNil(cmd.Flags().Lookup("claude-tools"), "preset put has no --claude-tools flag")
	got, err := parseClaudeListFlag(cmd, "claude-mcp-servers", claudetools.ValidateServers)
	c.Require().NoError(err, "unset flag")
	c.Nil(got, "an unset --claude-mcp-servers must not override the file")
	got, err = parseClaudeListFlag(cmd, "claude-tools", claudetools.ValidateTools)
	c.Require().NoError(err, "unset flag")
	c.Nil(got, "an unset --claude-tools must not override the file")

	for _, tc := range []struct {
		flag, value string
		want        []string
	}{
		{"claude-mcp-servers", "none", []string{}},
		{"claude-mcp-servers", "all", []string{"all"}},
		{"claude-mcp-servers", " claude_docs , linear/docs ", []string{"claude_docs", "linear/docs"}},
		{"claude-tools", "none", []string{}},
		{"claude-tools", "all", []string{"all"}},
		{"claude-tools", " Read , Bash ", []string{"Read", "Bash"}},
	} {
		cmd = newPresetPutCmd()
		c.Require().NoError(cmd.Flags().Set(tc.flag, tc.value), "--%s %s", tc.flag, tc.value)
		validate := claudetools.ValidateServers
		if tc.flag == "claude-tools" {
			validate = claudetools.ValidateTools
		}
		got, err = parseClaudeListFlag(cmd, tc.flag, validate)
		c.Require().NoError(err, "--%s %q", tc.flag, tc.value)
		c.Require().NotNil(got, "--%s %q must override the file", tc.flag, tc.value)
		c.NotNil(*got, "--%s %q is a non-nil slice", tc.flag, tc.value)
		c.EqDeep(tc.want, *got, "--%s %q", tc.flag, tc.value)
	}

	for _, bad := range []string{"", "   ", "all,github", "bad name"} {
		cmd = newPresetPutCmd()
		c.Require().NoError(cmd.Flags().Set("claude-mcp-servers", bad))
		_, err = parseClaudeListFlag(cmd, "claude-mcp-servers", claudetools.ValidateServers)
		c.Require().Error(err, "--claude-mcp-servers %q must be refused", bad)
		c.StrContains(err.Error(), "--claude-mcp-servers", "error names the flag: %v", err)
	}
}

// TestPresetPutClaudeToolsOverride pins the override's effect on the request:
// the flag replaces the file's claude_mcp_servers and claude_tools whichever
// way the file points, and leaving it off keeps the file's value. "all" stores
// the sentinel entry rather than clearing the list to unset.
func TestPresetPutClaudeToolsOverride(t *testing.T) {
	c := assert.NewCollecting(t)

	req, err := presetPutRequest("seat", []byte(`{"kind":"claude","claude_mcp_servers":["from-file"],"claude_tools":["Read"]}`), nil, nil, nil, nil)
	c.Require().NoError(err, "file only")
	c.EqDeep([]string{"from-file"}, req.Preset.GetClaudeMcpServers().GetItems(), "the file's claude_mcp_servers is kept")
	c.EqDeep([]string{"Read"}, req.Preset.GetClaudeTools().GetItems(), "the file's claude_tools is kept")

	servers, tools := []string{"all"}, []string{"Bash"}
	req, err = presetPutRequest("seat", []byte(`{"kind":"claude","claude_mcp_servers":["from-file"],"claude_tools":["Read"]}`), nil, nil, &servers, &tools)
	c.Require().NoError(err, "flag all and list")
	c.Require().NotNil(req.Preset.GetClaudeMcpServers(), "claude_mcp_servers")
	c.EqDeep([]string{"all"}, req.Preset.GetClaudeMcpServers().GetItems(), "all is stored as the sentinel entry")
	c.EqDeep([]string{"Bash"}, req.Preset.GetClaudeTools().GetItems(), "the flag overrides the file's claude_tools")

	none := []string{}
	req, err = presetPutRequest("seat", []byte(`{"kind":"claude"}`), nil, nil, &none, &none)
	c.Require().NoError(err, "flag none on a bare file")
	c.Require().NotNil(req.Preset.GetClaudeMcpServers(), "none must be a present empty StringList")
	c.Empty(req.Preset.GetClaudeMcpServers().GetItems(), "none")
	c.Require().NotNil(req.Preset.GetClaudeTools(), "none must be a present empty StringList")
	c.Empty(req.Preset.GetClaudeTools().GetItems(), "none")

	req, err = presetPutRequest("seat", []byte(`{}`), nil, nil, nil, nil)
	c.Require().NoError(err, "absent flags on a bare file")
	c.Nil(req.Preset.GetClaudeMcpServers(), "an unset claude_mcp_servers stays unset")
	c.Nil(req.Preset.GetClaudeTools(), "an unset claude_tools stays unset")
}

// TestPresetGetShowsClaudeToolLists pins that `preset get` renders both claude
// tool selections, telling absent from none the way it does for mcp_servers:
// an unset list prints no row, an explicit none prints "(none)", and a list is
// joined with commas.
func TestPresetGetShowsClaudeToolLists(t *testing.T) {
	c := assert.NewCollecting(t)

	set := presets.Record{Name: "claude-seat", Kind: presets.KindClaude,
		ClaudeMCPServers: []string{"claude_docs", "linear/docs"}, ClaudeTools: []string{"Read", "Bash"}}
	cells := presetSpecCells(presetViewOf(presets.ToProto(set)))
	got := map[string]string{}
	for _, cell := range cells {
		got[cell[0]] = cell[1]
	}
	c.Eq("claude_docs,linear/docs", got["claude_mcp_servers"], "claude_mcp_servers cell")
	c.Eq("Read,Bash", got["claude_tools"], "claude_tools cell")

	none := presets.Record{Name: "claude-seat", Kind: presets.KindClaude, ClaudeMCPServers: []string{}, ClaudeTools: []string{}}
	cells = presetSpecCells(presetViewOf(presets.ToProto(none)))
	got = map[string]string{}
	for _, cell := range cells {
		got[cell[0]] = cell[1]
	}
	c.Eq("(none)", got["claude_mcp_servers"], "an explicit none must print as (none)")
	c.Eq("(none)", got["claude_tools"], "an explicit none must print as (none)")

	unset := presets.Record{Name: "claude-seat", Kind: presets.KindClaude}
	for _, cell := range presetSpecCells(presetViewOf(presets.ToProto(unset))) {
		c.NotEq("claude_mcp_servers", cell[0], "an unset claude_mcp_servers must not print a row")
		c.NotEq("claude_tools", cell[0], "an unset claude_tools must not print a row")
	}
}
