// SPDX-License-Identifier: Apache-2.0

package presets

import (
	"encoding/json"
	"strings"
	"testing"

	"go.graveland.dev/rafiki/pkg/protocol"

	"github.com/multigres/testkit/assert"
)

func TestPresetValidName(t *testing.T) {
	c := assert.NewCollecting(t)
	tests := []struct {
		name  string
		valid bool
	}{
		{"default:reviewer", true},
		{"r1", true},
		{"a:b:c", false},
		{":x", false},
		{"x:", false},
		{"", false},
		{strings.Repeat("a", 65), false},
		{"has space", false},
	}
	for _, tt := range tests {
		err := ValidName(tt.name)
		c.False(tt.valid && err != nil, "ValidName(%q) = %v, want nil", tt.name, err)
		c.False(!tt.valid && err == nil, "ValidName(%q) = nil, want an error", tt.name)
	}
	// 64 chars is the inclusive upper bound the 65-char case implies.
	c.NoError(ValidName(strings.Repeat("a", 64)), "ValidName(64 chars)")
}

func TestPresetGroup(t *testing.T) {
	c := assert.NewCollecting(t)
	c.Eq("local:", Group("local:reviewer"), "Group(local:reviewer)")
	c.Eq("", Group("plain"), "Group(plain)")
}

func TestPresetValidate(t *testing.T) {
	c := assert.NewCollecting(t)
	fundi := func() Record {
		return Record{Name: "ok", Kind: KindFundi}
	}
	claude := func() Record {
		return Record{Name: "ok", Kind: KindClaude}
	}
	boolPtr := func(b bool) *bool { return &b }
	floatPtr := func(f float64) *float64 { return &f }
	intPtr := func(i int) *int { return &i }

	tests := []struct {
		subtest string
		r       Record
		field   string // the error must mention this name
	}{
		{"valid fundi record", fundi(), ""},
		{"empty name", func() Record { r := fundi(); r.Name = ""; return r }(), "name"},
		{"65 char name", func() Record { r := fundi(); r.Name = strings.Repeat("a", 65); return r }(), "name"},
		{"name with space", func() Record { r := fundi(); r.Name = "has space"; return r }(), "name"},
		{"unknown kind", func() Record { r := fundi(); r.Kind = "agent"; return r }(), "kind"},
		{"empty kind", func() Record { r := fundi(); r.Kind = ""; return r }(), "kind"},
		{"unknown thinking", func() Record { r := fundi(); r.Thinking = "maximum"; return r }(), "thinking"},
		{"claude kind with thinking", func() Record { r := claude(); r.Thinking = "low"; return r }(), "thinking"},
		// An EMPTY non-nil slice must still be rejected for claude -- this
		// fails if Validate checks len(r.Tools) > 0 instead of r.Tools != nil.
		{"claude kind with tools=[]", func() Record { r := claude(); r.Tools = []string{}; return r }(), "tools"},
		{"claude kind with tools list", func() Record { r := claude(); r.Tools = []string{"bash"}; return r }(), "tools"},
		{"claude kind with skills", func() Record { r := claude(); r.Skills = []string{}; return r }(), "skills"},
		{"claude kind with context_files", func() Record { r := claude(); r.ContextFiles = boolPtr(true); return r }(), "context_files"},
		{"claude kind with system_prompt", func() Record { r := claude(); r.SystemPrompt = "be terse"; return r }(), "system_prompt"},
		{"negative max_cost", func() Record { r := fundi(); r.MaxCost = floatPtr(-0.01); return r }(), "max_cost"},
		{"negative max_depth", func() Record { r := fundi(); r.MaxDepth = intPtr(-1); return r }(), "max_depth"},
		{"negative max_children", func() Record { r := fundi(); r.MaxChildren = intPtr(-1); return r }(), "max_children"},
		{"empty labels key", func() Record { r := fundi(); r.Labels = map[string]string{"": "v"}; return r }(), "labels"},
		{"labels key in reserved rafiki/ namespace", func() Record { r := fundi(); r.Labels = map[string]string{"rafiki/x": "v"}; return r }(), "labels"},
		// The spawn path reserves these too (validateUserLabelKeys,
		// cmd/rafikid/labels.go); a preset saved with one would be unspawnable.
		{"labels key reserved: owner", func() Record { r := fundi(); r.Labels = map[string]string{"owner": "x"}; return r }(), "labels"},
		{"labels key in reserved fundi/ namespace", func() Record { r := fundi(); r.Labels = map[string]string{"fundi/x": "v"}; return r }(), "labels"},
		{"labels key with a space", func() Record { r := fundi(); r.Labels = map[string]string{"has space": "v"}; return r }(), "labels"},
		// thinking must be one of the levels pkg/fundi's thinkingBudgets can
		// actually honour; "minimal" is not one of them.
		{"minimal thinking", func() Record { r := fundi(); r.Thinking = "minimal"; return r }(), "thinking"},
		// A secret pattern is stored as written and checked at use, so a bad one
		// must be refused at write rather than stored and failing at spawn.
		{"secrets: a**b glob", func() Record { r := fundi(); r.Secrets = []string{"a**b"}; return r }(), "secrets"},
		{"secrets: empty pattern", func() Record { r := fundi(); r.Secrets = []string{""}; return r }(), "secrets"},
		{"secrets: valid patterns", func() Record {
			r := fundi()
			r.Secrets = []string{"all", "github", "aws-*", "prod.db", "db-?"}
			return r
		}(), ""},
	}
	for _, tt := range tests {
		t.Run(tt.subtest, func(t *testing.T) {
			c := assert.NewAborting(t)
			err := Validate(tt.r)
			if tt.field == "" {
				c.NoError(err, "Validate(%+v) = %v, want nil", tt.r, err)
				return
			}
			c.Error(err, "Validate(%+v) = nil, want an error mentioning %q", tt.r, tt.field)
			c.StrContains(err.Error(), tt.field, "Validate(%+v) = %v, want the error to mention", tt.r, err)
		})
	}

	// A script preset honours only executor, labels, budgets, description
	// and append_system_prompt; every LLM-shaping knob is refused, and the
	// empty-[]string tri-state must be rejected too (nil-check, not len).
	script := func() Record {
		return Record{Name: "ok", Kind: KindScript}
	}
	for _, bad := range []struct {
		subtest string
		r       Record
		field   string
	}{
		{"script kind with thinking", func() Record { r := script(); r.Thinking = "low"; return r }(), "thinking"},
		{"script kind with model", func() Record { r := script(); r.Model = "anthropic/x"; return r }(), "model"},
		{"script kind with provider", func() Record { r := script(); r.Provider = "anthropic"; return r }(), "provider"},
		{"script kind with tools=[]", func() Record { r := script(); r.Tools = []string{}; return r }(), "tools"},
		{"script kind with skills", func() Record { r := script(); r.Skills = []string{}; return r }(), "skills"},
		{"script kind with mcp_servers", func() Record { r := script(); r.MCPServers = []string{}; return r }(), "mcp_servers"},
		{"script kind with context_files", func() Record { r := script(); r.ContextFiles = boolPtr(true); return r }(), "context_files"},
		{"script kind with system_prompt", func() Record { r := script(); r.SystemPrompt = "be terse"; return r }(), "system_prompt"},
	} {
		t.Run(bad.subtest, func(t *testing.T) {
			err := Validate(bad.r)
			assert.NewAborting(t).False(err == nil || !strings.Contains(err.Error(), bad.field), "Validate(%+v) = %v, want an error mentioning %q", bad.r, err, bad.field)
		})
	}
	// A clean script preset — executor/labels/budgets only — validates.
	okScript := script()
	okScript.Executor = "home-lab"
	okScript.MaxCost = floatPtr(0)
	okScript.MaxDepth = intPtr(1)
	okScript.AppendSystemPrompt = "extra"
	c.NoError(Validate(okScript), "Validate(clean script preset)")

	// A claude preset may carry the knobs claude actually honours, including
	// mcp_servers (the tri-state empty list means none).
	ok := claude()
	ok.Model = "claude-x"
	ok.AppendSystemPrompt = "extra"
	ok.MaxCost = floatPtr(0)
	ok.MCPServers = []string{"linear-acme", "github"}
	c.NoError(Validate(ok), "Validate(claude with model/append_system_prompt/max_cost/mcp_servers)")
	none := claude()
	none.MCPServers = []string{}
	c.NoError(Validate(none), "Validate(claude with mcp_servers=[])")

	// The five thinking levels Validate accepts are exactly the runtime's
	// (pkg/fundi's thinkingBudgets); a label key may use the full allowed
	// charset. Both are the saveable-but-unspawnable guards.
	for _, level := range []string{"off", "low", "medium", "high", "xhigh"} {
		r := fundi()
		r.Thinking = level
		err := Validate(r)
		c.NoError(err, "Validate(thinking=%q) = %v, want nil", level, err)
	}
	good := fundi()
	good.Labels = map[string]string{"env.prod/x_1-y": "v"}
	c.NoError(Validate(good), "Validate(labels with full allowed charset)")
}

// TestPresetValidateWorkspaceTools pins the preset vocabulary and its
// "empty = unset" conversion: nil passes (unset), "native" and "rafiki" pass,
// anything else is refused by name, and a Spec pointer to "" normalizes to nil
// so a put document cannot write a value the column's CHECK would refuse.
func TestPresetValidateWorkspaceTools(t *testing.T) {
	c := assert.NewAborting(t)
	strPtr := func(s string) *string { return &s }

	for _, ok := range []*string{nil, strPtr("native"), strPtr("rafiki")} {
		c.NoError(Validate(Record{Name: "seat", Kind: KindClaude, WorkspaceTools: ok}))
	}
	err := Validate(Record{Name: "seat", Kind: KindClaude, WorkspaceTools: strPtr("none")})
	c.Error(err, `Validate admitted workspace_tools "none"`)
	c.StrContains(err.Error(), "workspace_tools", "the refusal names the field")

	rec := (Spec{Name: "seat", Kind: KindClaude, WorkspaceTools: strPtr("")}).Record()
	c.Nil(rec.WorkspaceTools, "an empty Spec.WorkspaceTools must become nil (unset)")
	c.NoError(Validate(rec), "Validate(record normalized from an empty workspace_tools)")
}

// TestPresetValidateWorkspaceToolsKinds pins workspace_tools' KIND rule: it
// applies to a claude child alone. fundi always uses rafiki's own workspace
// tools and a script child has none, so a preset that pinned a mode for either
// would be stored-but-unusable — the daemon refuses every spawn from it. Every
// kind accepts nil (unset, "the spawn decides").
func TestPresetValidateWorkspaceToolsKinds(t *testing.T) {
	c := assert.NewAborting(t)
	strPtr := func(s string) *string { return &s }

	for _, kind := range []string{KindFundi, KindClaude, KindScript} {
		c.NoError(Validate(Record{Name: "seat", Kind: kind}), "Validate(%s, unset workspace_tools)", kind)
	}
	for _, kind := range []string{KindFundi, KindScript} {
		for _, mode := range []string{protocol.WorkspaceToolsNative, protocol.WorkspaceToolsRafiki} {
			err := Validate(Record{Name: "seat", Kind: kind, WorkspaceTools: strPtr(mode)})
			c.Error(err, "Validate(%s, workspace_tools=%q) = nil, want a refusal", kind, mode)
			c.StrContains(err.Error(), "workspace_tools", "the refusal names the field")
			c.StrContains(err.Error(), kind, "the refusal names the kind")
		}
	}
}

func TestPresetSpecRoundTrip(t *testing.T) {
	tests := []struct {
		subtest  string
		json     string
		wantNil  bool // Record().Tools == nil
		wantJSON string
	}{
		{"empty array means none", `{"name":"a","tools":[]}`, false, `"tools":[]`},
		{"absent means unset", `{"name":"a"}`, true, ""},
		{"null means unset", `{"name":"a","tools":null}`, true, ""},
	}
	for _, tt := range tests {
		t.Run(tt.subtest, func(t *testing.T) {
			c := assert.NewAborting(t)
			spec, err := ParseSpec([]byte(tt.json))
			c.NoError(err, "ParseSpec(%s)", tt.json)
			r := spec.Record()
			c.False(tt.wantNil && r.Tools != nil, "Tools = %#v, want nil (the kind default)", r.Tools)
			if !tt.wantNil {
				c.NotNil(r.Tools, "Tools = nil, want non-nil")
				c.Empty(r.Tools, "Tools")
			}
			out, err := json.Marshal(SpecOf(r))
			c.NoError(err, "marshal SpecOf")
			if tt.wantJSON == "" {
				c.NotStrContains(string(out), `"tools"`, "SpecOf re-marshal = %s, want no tools key at all", out)
				return
			}
			c.StrContains(string(out), tt.wantJSON, "SpecOf re-marshal = %s, want it to contain", out)
		})
	}
}

func TestPresetParseSpecRejectsUnknownField(t *testing.T) {
	_, err := ParseSpec([]byte(`{"name":"a","tool":["x"]}`))
	assert.NewAborting(t).Error(err, "ParseSpec with unknown field \"tool\" = nil error, want DisallowUnknownFields rejection")
}

func TestPresetJSONPinsRoundTripAndValidation(t *testing.T) {
	c := assert.NewAborting(t)
	spec, err := ParseSpec([]byte(`{"name":"seat","pins":[{"text":"word","why":"first"},{"memory_path":"user.rules","why":"second"}]}`))
	c.NoError(err)
	want := []protocol.PinSpec{{Text: "word", Why: "first"}, {MemoryPath: "user.rules", Why: "second"}}
	row := spec.Record()
	c.NoError(Validate(row))
	c.EqDeep(want, row.Pins)
	c.EqDeep(want, SpecOf(row).Pins)
	row.Pins[1].Why = ""
	c.StrContains(Validate(row).Error(), "pins[1]")
	c.EqDeep(want, spec.Pins, "Record pins must be detached")
	_, err = ParseSpec([]byte(`{"pins":[{"memory_path":"user.rules","why":"reason","origin":"preset"}]}`))
	c.Error(err, "origin is not part of the preset document")
}

// TestPresetProviderKeysRoundTripKeepsNilAndEmptyDistinct pins the preset's
// provider key selection through Spec <-> Record and its defensive copies:
// nil (the preset does not choose keys), {} and a populated map stay distinct.
func TestPresetProviderKeysRoundTripKeepsNilAndEmptyDistinct(t *testing.T) {
	c := assert.NewAborting(t)
	cases := []struct {
		name string
		keys map[string]string
	}{
		{"nil", nil},
		{"empty", map[string]string{}},
		{"populated", map[string]string{"openrouter": "acme"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ck := assert.NewAborting(t)
			spec := Spec{Name: "seat", ProviderKeys: tc.keys}
			row := spec.Record()
			if tc.keys == nil {
				ck.Nil(row.ProviderKeys, "Spec.Record must keep nil nil")
				ck.Nil(SpecOf(row).ProviderKeys, "SpecOf must keep nil nil")
				return
			}
			ck.Require().NotNil(row.ProviderKeys, "Spec.Record must keep a non-nil map")
			ck.EqDeep(tc.keys, row.ProviderKeys, "Spec.Record")
			got := SpecOf(row)
			ck.Require().NotNil(got.ProviderKeys, "SpecOf must keep a non-nil map")
			ck.EqDeep(tc.keys, got.ProviderKeys, "SpecOf")
		})
	}

	spec := Spec{Name: "seat", ProviderKeys: map[string]string{"openrouter": "acme"}}
	row := spec.Record()
	spec.ProviderKeys["openrouter"] = "mutated"
	c.Eq("acme", row.ProviderKeys["openrouter"], "Spec.Record must copy the map")

	specOf := SpecOf(row)
	row.ProviderKeys["openrouter"] = "mutated"
	c.Eq("acme", specOf.ProviderKeys["openrouter"], "SpecOf must copy the map")
}

// TestPresetSpecParsesProviderKeys pins the `provider_keys` JSON field of the
// preset write shape.
func TestPresetSpecParsesProviderKeys(t *testing.T) {
	c := assert.NewAborting(t)
	spec, err := ParseSpec([]byte(`{"name":"seat","provider_keys":{"openrouter":"acme","anthropic":"work"}}`))
	c.NoError(err, "ParseSpec")
	c.EqDeep(map[string]string{"openrouter": "acme", "anthropic": "work"}, spec.ProviderKeys, "provider_keys")
	c.EqDeep(map[string]string{"openrouter": "acme", "anthropic": "work"}, spec.Record().ProviderKeys, "Record")
}

// TestPresetSpecProviderKeysJSONKeepsEmpty pins the tri-state through JSON:
// an explicit empty selection marshals as provider_keys: {} and survives a
// round trip through ParseSpec, while nil omits the field.
func TestPresetSpecProviderKeysJSONKeepsEmpty(t *testing.T) {
	c := assert.NewAborting(t)
	data, err := json.Marshal(Spec{Name: "seat", ProviderKeys: map[string]string{}})
	c.NoError(err, "Marshal")
	c.StrContains(string(data), `"provider_keys":{}`, "an explicit empty selection must marshal")
	spec, err := ParseSpec(data)
	c.NoError(err, "ParseSpec")
	c.Require().NotNil(spec.ProviderKeys, "an explicit empty selection must survive the round trip")
	c.Len(spec.ProviderKeys, 0, "ProviderKeys")

	data, err = json.Marshal(Spec{Name: "seat"})
	c.NoError(err, "Marshal nil")
	c.NotStrContains(string(data), "provider_keys", "a nil selection must be omitted")
}

// TestPresetClaudeToolsRefusedForOtherKinds pins the kind rule for the two
// claude selections: a fundi or script preset carries neither, an empty list
// included, in the same wording the neighbouring kind checks use, and every
// kind accepts both unset.
func TestPresetClaudeToolsRefusedForOtherKinds(t *testing.T) {
	c := assert.NewAborting(t)
	for _, kind := range []string{KindFundi, KindClaude, KindScript} {
		c.NoError(Validate(Record{Name: "seat", Kind: kind}), "Validate(%s, both unset)", kind)
	}
	for _, kind := range []string{KindFundi, KindScript} {
		for _, tc := range []struct {
			sub   string
			field string
			rec   Record
		}{
			{"servers set", "claude_mcp_servers", Record{Name: "seat", Kind: kind, ClaudeMCPServers: []string{"github"}}},
			{"servers empty", "claude_mcp_servers", Record{Name: "seat", Kind: kind, ClaudeMCPServers: []string{}}},
			{"tools set", "claude_tools", Record{Name: "seat", Kind: kind, ClaudeTools: []string{"Bash"}}},
			{"tools empty", "claude_tools", Record{Name: "seat", Kind: kind, ClaudeTools: []string{}}},
		} {
			err := Validate(tc.rec)
			c.Error(err, "Validate(%s, %s) = nil, want a refusal", kind, tc.sub)
			if err == nil {
				continue
			}
			c.StrContains(err.Error(), tc.field, "the refusal names the field")
			c.StrContains(err.Error(), kind, "the refusal names the kind")
		}
	}
	claude := Record{Name: "seat", Kind: KindClaude,
		ClaudeMCPServers: []string{"github", "linear/acme"},
		ClaudeTools:      []string{"Bash", "Read"}}
	c.NoError(Validate(claude), "a claude preset may select its servers and tools")
	none := Record{Name: "seat", Kind: KindClaude, ClaudeMCPServers: []string{}, ClaudeTools: []string{}}
	c.NoError(Validate(none), "an explicit empty selection means none and validates")
}

// TestPresetClaudeToolSelectionValidation pins the two name grammars: an entry
// Claude Code could never carry is refused at write, naming the field.
func TestPresetClaudeToolSelectionValidation(t *testing.T) {
	c := assert.NewAborting(t)
	for _, server := range []string{"github", "linear-acme", "linear/acme.db-1", strings.Repeat("a", 64)} {
		c.NoError(Validate(Record{Name: "seat", Kind: KindClaude, ClaudeMCPServers: []string{server}}), "server %q", server)
	}
	for _, server := range []string{"", "has space", "a/b/c", "/x", "x/", strings.Repeat("a", 65), "a/" + strings.Repeat("b", 129)} {
		err := Validate(Record{Name: "seat", Kind: KindClaude, ClaudeMCPServers: []string{server}})
		c.Error(err, "server %q was accepted", server)
		if err != nil {
			c.StrContains(err.Error(), "claude_mcp_servers", "the refusal of %q names the field", server)
		}
	}
	for _, tool := range []string{"Bash", "Read_1-x", strings.Repeat("a", 64)} {
		c.NoError(Validate(Record{Name: "seat", Kind: KindClaude, ClaudeTools: []string{tool}}), "tool %q", tool)
	}
	for _, tool := range []string{"", "has space", "mcp/github", "a.b", strings.Repeat("a", 65)} {
		err := Validate(Record{Name: "seat", Kind: KindClaude, ClaudeTools: []string{tool}})
		c.Error(err, "tool %q was accepted", tool)
		if err != nil {
			c.StrContains(err.Error(), "claude_tools", "the refusal of %q names the field", tool)
		}
	}
}

// TestPresetClaudeToolSelectionJSONRoundTrip pins the tri-state through the
// preset JSON shape: absent stays nil and is omitted on re-marshal, [] means
// none and survives, and a set list round-trips.
func TestPresetClaudeToolSelectionJSONRoundTrip(t *testing.T) {
	c := assert.NewAborting(t)
	spec, err := ParseSpec([]byte(`{"name":"seat","kind":"claude","claude_mcp_servers":[],"claude_tools":["Bash"]}`))
	c.NoError(err, "ParseSpec")
	row := spec.Record()
	c.Require().NotNil(row.ClaudeMCPServers, "an explicit empty claude_mcp_servers must stay non-nil")
	c.Len(row.ClaudeMCPServers, 0, "claude_mcp_servers")
	c.EqDiff([]string{"Bash"}, row.ClaudeTools, "claude_tools")
	out, err := json.Marshal(SpecOf(row))
	c.NoError(err, "marshal SpecOf")
	c.StrContains(string(out), `"claude_mcp_servers":[]`, "an explicit empty selection must marshal")
	c.StrContains(string(out), `"claude_tools":["Bash"]`, "a set selection must marshal")

	unset, err := ParseSpec([]byte(`{"name":"seat","kind":"claude"}`))
	c.NoError(err, "ParseSpec unset")
	unsetRow := unset.Record()
	c.Nil(unsetRow.ClaudeMCPServers, "absent claude_mcp_servers must stay nil")
	c.Nil(unsetRow.ClaudeTools, "absent claude_tools must stay nil")
	out, err = json.Marshal(SpecOf(unsetRow))
	c.NoError(err, "marshal unset")
	c.NotStrContains(string(out), "claude_mcp_servers", "a nil selection must be omitted")
	c.NotStrContains(string(out), "claude_tools", "a nil selection must be omitted")
}

// TestPresetClaudeToolAllCannotBeCombined pins the refusal of a list mixing
// "all" with other names, in both selections, with the shared wording; "all"
// alone is still how a preset asks for everything.
func TestPresetClaudeToolAllCannotBeCombined(t *testing.T) {
	c := assert.NewAborting(t)
	for _, tc := range []struct {
		field string
		rec   Record
	}{
		{"claude_mcp_servers", Record{Name: "seat", Kind: KindClaude, ClaudeMCPServers: []string{"all", "github"}}},
		{"claude_tools", Record{Name: "seat", Kind: KindClaude, ClaudeTools: []string{"all", "Bash"}}},
	} {
		err := Validate(tc.rec)
		c.Error(err, "%s with all plus a name = nil, want a refusal", tc.field)
		if err == nil {
			continue
		}
		c.StrContains(err.Error(), tc.field, "the refusal names the field")
		c.StrContains(err.Error(), `"all" cannot be combined with other names`, "the refusal uses the shared wording")
	}
	c.NoError(Validate(Record{
		Name: "seat", Kind: KindClaude,
		ClaudeMCPServers: []string{"all"}, ClaudeTools: []string{"all"},
	}), "all alone keeps everything and validates")
}
