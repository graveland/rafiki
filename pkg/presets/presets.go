// SPDX-License-Identifier: Apache-2.0

// Package presets is the domain type and store interface for agent presets.
// The Postgres implementation is pkg/presetsdb; this package stays pgx-free
// (cmd/rafiki imports it).
package presets

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"
	"slices"
	"strings"
	"time"

	// protocol is stdlib-only, so importing it keeps this package pgx-free
	// while giving workspace_tools exactly one vocabulary. pkg/secrets is
	// stdlib-only for the same reason, and gives secret patterns one grammar.
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/secrets"
)

// ErrNotFound means the preset does not exist for the given owner.
var ErrNotFound = errors.New("preset not found")

const (
	KindFundi  = "fundi"
	KindClaude = "claude"
	KindScript = "script"
)

// Record is one row of conversations.presets.
type Record struct {
	ID          int64
	OwnerUserID string // "" = the unattributed bucket, never "global"
	Name        string
	Description string
	Kind        string            // KindFundi | KindClaude | KindScript
	Provider    string            // "" = unset (NULL)
	Model       string            // "" = unset (NULL)
	Thinking    string            // "" = unset (NULL)
	Executor    string            // "" = unset (NULL); a label selector
	Labels      map[string]string // never nil after a read
	Tools       []string          // TRI-STATE: nil = kind default (all), non-nil empty = none
	Skills      []string          // TRI-STATE, same rule
	MCPServers  []string          // TRI-STATE, same rule
	// ClaudeMCPServers and ClaudeTools are the claude child's selection of
	// Claude Code's own MCP servers and built-in tools. TRI-STATE, same rule as
	// the allowlists above: nil = no choice stored (the child keeps everything
	// Claude Code loads), non-nil empty = none, non-empty = those names.
	ClaudeMCPServers []string // TRI-STATE, same rule
	ClaudeTools      []string // TRI-STATE, same rule
	// Pins are unresolved and additive at spawn; nil and empty are equivalent.
	Pins []protocol.PinSpec
	// Secrets is the preset's secret set as patterns ("all", names, globs).
	// TRI-STATE, same rule as the allowlists: nil = the preset does not set
	// it, so a spawn inherits its spawner's set; non-nil empty = none;
	// non-empty = those patterns. Resolved once at spawn, never on resume.
	Secrets []string // TRI-STATE, same rule
	// ProviderKeys is the preset's selection of user provider keys: provider
	// name to key name. nil means the preset does not choose keys; a non-nil
	// empty map is an explicit empty selection, distinct from nil.
	ProviderKeys       map[string]string
	ContextFiles       *bool  // nil = default (on)
	SystemPrompt       string // "" = unset (NULL)
	AppendSystemPrompt string // "" = unset (NULL)
	MaxCost            *float64
	MaxDepth           *int
	MaxChildren        *int
	// WorkspaceTools, for a claude child: nil = unset (the spawn's own choice
	// stands, which for an undeclared spawn is the daemon's default), "native" =
	// a pin on Claude Code's built-in file and shell tools, "rafiki" = those
	// disallowed and rafiki's executor-routed tools served over MCP instead.
	// Resolved once at spawn, never on resume.
	WorkspaceTools *string
	WrittenByChild string     // "" = written by the operator
	DeletedAt      *time.Time // non-nil only on rows returned by History
	CreatedAt      time.Time
}

// Spec is the JSON shape a preset is written in: the CLI's `rafiki preset
// put -f` file and the preset_put tool's input. Pointer-to-slice keeps the
// tri-state: absent/null = unset, [] = none.
type Spec struct {
	Name               string             `json:"name,omitempty"`
	Description        string             `json:"description,omitempty"`
	Kind               string             `json:"kind,omitempty"`
	Provider           string             `json:"provider,omitempty"`
	Model              string             `json:"model,omitempty"`
	Thinking           string             `json:"thinking,omitempty"`
	Executor           string             `json:"executor,omitempty"`
	Labels             map[string]string  `json:"labels,omitempty"`
	Tools              *[]string          `json:"tools,omitempty"`
	Skills             *[]string          `json:"skills,omitempty"`
	MCPServers         *[]string          `json:"mcp_servers,omitempty"`
	ClaudeMCPServers   *[]string          `json:"claude_mcp_servers,omitempty"`
	ClaudeTools        *[]string          `json:"claude_tools,omitempty"`
	Pins               []protocol.PinSpec `json:"pins,omitempty"`
	Secrets            *[]string          `json:"secrets,omitempty"`
	ProviderKeys       map[string]string  `json:"provider_keys,omitzero"`
	ContextFiles       *bool              `json:"context_files,omitempty"`
	SystemPrompt       string             `json:"system_prompt,omitempty"`
	AppendSystemPrompt string             `json:"append_system_prompt,omitempty"`
	MaxCost            *float64           `json:"max_cost,omitempty"`
	MaxDepth           *int               `json:"max_depth,omitempty"`
	MaxChildren        *int               `json:"max_children,omitempty"`
	WorkspaceTools     *string            `json:"workspace_tools,omitempty"`
}

// ParseSpec decodes one JSON object with DisallowUnknownFields and rejects
// trailing data after it.
func ParseSpec(data []byte) (Spec, error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	var s Spec
	if err := dec.Decode(&s); err != nil {
		return Spec{}, err
	}
	// Anything after the one object -- another value, trailing garbage --
	// must fail; only whitespace may remain.
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		if err != nil {
			return Spec{}, err
		}
		return Spec{}, fmt.Errorf("unexpected data after JSON object")
	}
	return s, nil
}

// Record converts a Spec. Empty Kind becomes KindFundi. A non-nil
// *[]string becomes a NON-NIL copy (so `[]` stays "none"); a nil pointer
// stays nil. nil Labels become an empty map.
func (s Spec) Record() Record {
	r := Record{
		Name:               s.Name,
		Description:        s.Description,
		Kind:               s.Kind,
		Provider:           s.Provider,
		Model:              s.Model,
		Thinking:           s.Thinking,
		Executor:           s.Executor,
		Labels:             s.Labels,
		ContextFiles:       s.ContextFiles,
		SystemPrompt:       s.SystemPrompt,
		AppendSystemPrompt: s.AppendSystemPrompt,
		MaxCost:            s.MaxCost,
		MaxDepth:           s.MaxDepth,
		MaxChildren:        s.MaxChildren,
		WorkspaceTools:     s.WorkspaceTools,
		Tools:              specSlice(s.Tools),
		Skills:             specSlice(s.Skills),
		MCPServers:         specSlice(s.MCPServers),
		ClaudeMCPServers:   specSlice(s.ClaudeMCPServers),
		ClaudeTools:        specSlice(s.ClaudeTools),
		Pins:               slices.Clone(s.Pins),
		Secrets:            specSlice(s.Secrets),
		ProviderKeys:       copyProviderKeys(s.ProviderKeys),
	}
	if r.Kind == "" {
		r.Kind = KindFundi
	}
	// An empty workspace_tools is the wire's own encoding of unset, so a
	// `rafiki preset put -f` document carrying "" stores NULL, not a value the
	// column's CHECK would refuse.
	if s.WorkspaceTools != nil && *s.WorkspaceTools == "" {
		r.WorkspaceTools = nil
	}
	if r.Labels == nil {
		r.Labels = map[string]string{}
	}
	return r
}

// specSlice dereferences an optional slice into a tri-state plain slice: a
// nil pointer stays nil (the kind's default), a non-nil pointer becomes a
// NON-NIL copy, so an empty `[]` keeps meaning "none" after conversion.
func specSlice(p *[]string) []string {
	if p == nil {
		return nil
	}
	out := make([]string, len(*p))
	copy(out, *p)
	return out
}

// SpecOf is the inverse of Spec.Record: nil slice -> nil pointer, non-nil
// (even empty) slice -> pointer to a copy. Empty Labels -> nil.
func SpecOf(r Record) Spec {
	s := Spec{
		Name:               r.Name,
		Description:        r.Description,
		Kind:               r.Kind,
		Provider:           r.Provider,
		Model:              r.Model,
		Thinking:           r.Thinking,
		Executor:           r.Executor,
		ContextFiles:       r.ContextFiles,
		SystemPrompt:       r.SystemPrompt,
		AppendSystemPrompt: r.AppendSystemPrompt,
		MaxCost:            r.MaxCost,
		MaxDepth:           r.MaxDepth,
		MaxChildren:        r.MaxChildren,
		WorkspaceTools:     r.WorkspaceTools,
		Tools:              recordSlice(r.Tools),
		Skills:             recordSlice(r.Skills),
		MCPServers:         recordSlice(r.MCPServers),
		ClaudeMCPServers:   recordSlice(r.ClaudeMCPServers),
		ClaudeTools:        recordSlice(r.ClaudeTools),
		Pins:               slices.Clone(r.Pins),
		Secrets:            recordSlice(r.Secrets),
		ProviderKeys:       copyProviderKeys(r.ProviderKeys),
	}
	if len(r.Labels) > 0 {
		s.Labels = r.Labels
	}
	return s
}

// recordSlice wraps a tri-state plain slice back into an optional pointer:
// nil (the kind's default) stays a nil pointer; a non-nil slice, even an
// empty one ("none"), becomes a pointer to a copy.
func recordSlice(xs []string) *[]string {
	if xs == nil {
		return nil
	}
	out := make([]string, len(xs))
	copy(out, xs)
	return &out
}

// copyProviderKeys returns a defensive copy of a provider key selection and
// keeps nil and empty distinct in the struct. Resolution treats an empty
// preset map exactly like nil: the preset does not say, so the default key
// applies.
func copyProviderKeys(in map[string]string) map[string]string {
	if in == nil {
		return nil
	}
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

// validNameRe accepts 1-64 characters of the preset name grammar: a bare
// name or `<group>:<role>` -- each side starts alphanumerically and
// continues with alphanumerics, dots, underscores or dashes, and there is
// at most one colon.
var validNameRe = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]*(:[A-Za-z0-9][A-Za-z0-9._-]*)?$`)

// ValidName checks the preset name grammar so a name can never be confused
// with another selector on the resolve path.
func ValidName(name string) error {
	if len(name) == 0 || len(name) > 64 {
		return fmt.Errorf("preset name must be 1-64 characters, got %d", len(name))
	}
	if !validNameRe.MatchString(name) {
		return fmt.Errorf("preset name %q must be <name> or <group>:<role> (letters, digits, dot, underscore, dash, at most one colon)", name)
	}
	return nil
}

// Group returns the `<group>:` prefix of name including the colon, or ""
// when name has no colon. Group("local:reviewer") == "local:".
func Group(name string) string {
	if i := strings.Index(name, ":"); i >= 0 {
		return name[:i+1]
	}
	return ""
}

// thinkingLevels are the values conversations.presets' CHECK accepts and
// the routing layer understands, in ascending intensity. They are exactly
// pkg/fundi's thinkingBudgets keys: a level the runtime cannot honour must
// not be saveable.
var thinkingLevels = map[string]bool{
	"off": true, "low": true, "medium": true, "high": true, "xhigh": true,
}

// Validate checks everything the database's CHECKs check, plus what they
// cannot, so a bad preset fails with a readable message before the INSERT:
//   - ValidName(r.Name)
//   - r.Kind is KindFundi, KindClaude or KindScript
//   - r.Thinking is "" or one of off|low|medium|high|xhigh
//   - when r.Kind == KindClaude: Thinking == "", Tools == nil, Skills == nil,
//     ContextFiles == nil, SystemPrompt == "" -- the error
//     names the first offending field: `field "tools" does not apply to kind "claude"`
//   - when r.Kind == KindFundi: WorkspaceTools, ClaudeMCPServers and
//     ClaudeTools are nil. fundi ALWAYS uses rafiki's own workspace tools, so a
//     selection pinned here describes a spawn the daemon refuses outright; the
//     write fails rather than storing such a row.
//   - when r.Kind == KindScript: the same LLM-shaping fields as claude, plus
//     Model and Provider — a script child has no engine to shape and no model
//     to think with, and no tools to route. Budgets, labels and executor remain
//     meaningful: a script spawns, spends against a grant and may be pinned to a
//     machine.
//   - every entry in ClaudeMCPServers passes claudeMCPServerRe and every entry
//     in ClaudeTools passes claudeToolRe, so a name Claude Code could never
//     carry is refused at write
//   - neither ClaudeMCPServers nor ClaudeTools mixes "all" with other names,
//     because "all" already means everything
//   - MaxCost/MaxDepth/MaxChildren, when non-nil, are >= 0
//   - every entry in Secrets passes secrets.ValidPattern, so a typo or a `**`
//     is refused at write rather than stored and failing at spawn
//   - every Labels key mirrors validateUserLabelKeys (cmd/rafikid/labels.go,
//     the source of truth): non-empty, [A-Za-z0-9_./-] only, not "owner",
//     and no "rafiki/" or "fundi/" prefix
func Validate(r Record) error {
	if err := ValidName(r.Name); err != nil {
		return err
	}
	if r.Kind != KindFundi && r.Kind != KindClaude && r.Kind != KindScript {
		return fmt.Errorf("field %q must be %q, %q or %q, got %q", "kind", KindFundi, KindClaude, KindScript, r.Kind)
	}
	if r.Thinking != "" && !thinkingLevels[r.Thinking] {
		return fmt.Errorf("field %q must be one of off|low|medium|high|xhigh, got %q", "thinking", r.Thinking)
	}
	// workspace_tools is the same vocabulary the spawn field carries; the
	// column's CHECK is the backstop, but a preset write should name the rule
	// rather than surface a raw constraint violation. nil is unset.
	if r.WorkspaceTools != nil && *r.WorkspaceTools != protocol.WorkspaceToolsNative && *r.WorkspaceTools != protocol.WorkspaceToolsRafiki {
		return fmt.Errorf("field %q must be %q or %q, got %q", "workspace_tools", protocol.WorkspaceToolsNative, protocol.WorkspaceToolsRafiki, *r.WorkspaceTools)
	}
	if r.Kind == KindClaude {
		for _, bad := range []struct {
			field string
			set   bool
		}{
			{"thinking", r.Thinking != ""},
			{"tools", r.Tools != nil},
			{"skills", r.Skills != nil},
			{"context_files", r.ContextFiles != nil},
			{"system_prompt", r.SystemPrompt != ""},
		} {
			if bad.set {
				return fmt.Errorf("field %q does not apply to kind %q", bad.field, KindClaude)
			}
		}
	}
	if r.Kind == KindFundi {
		// workspace_tools, claude_mcp_servers and claude_tools apply to a claude
		// child alone: fundi always uses rafiki's own tools and a script child
		// has none. A preset that pins them for either kind would be
		// stored-but-unusable (the daemon refuses every spawn from it), so the
		// write is refused instead, in the same wording the per-kind tables
		// below use.
		for _, bad := range []struct {
			field string
			set   bool
		}{
			{"workspace_tools", r.WorkspaceTools != nil},
			{"claude_mcp_servers", r.ClaudeMCPServers != nil},
			{"claude_tools", r.ClaudeTools != nil},
		} {
			if bad.set {
				return fmt.Errorf("field %q does not apply to kind %q", bad.field, KindFundi)
			}
		}
	}
	if r.Kind == KindScript {
		for _, bad := range []struct {
			field string
			set   bool
		}{
			{"thinking", r.Thinking != ""},
			{"model", r.Model != ""},
			{"provider", r.Provider != ""},
			{"tools", r.Tools != nil},
			{"skills", r.Skills != nil},
			{"mcp_servers", r.MCPServers != nil},
			{"claude_mcp_servers", r.ClaudeMCPServers != nil},
			{"claude_tools", r.ClaudeTools != nil},
			{"context_files", r.ContextFiles != nil},
			{"system_prompt", r.SystemPrompt != ""},
			{"workspace_tools", r.WorkspaceTools != nil},
		} {
			if bad.set {
				return fmt.Errorf("field %q does not apply to kind %q", bad.field, KindScript)
			}
		}
	}
	for _, server := range r.ClaudeMCPServers {
		if !claudeMCPServerRe.MatchString(server) {
			return fmt.Errorf("field %q entry %q must be a server name (1-64 letters, digits, underscore or dash, optionally followed by / and 1-128 name characters)", "claude_mcp_servers", server)
		}
	}
	for _, tool := range r.ClaudeTools {
		if !claudeToolRe.MatchString(tool) {
			return fmt.Errorf("field %q entry %q must be 1-64 letters, digits, underscores or dashes", "claude_tools", tool)
		}
	}
	for _, list := range []struct {
		field string
		names []string
	}{
		{"claude_mcp_servers", r.ClaudeMCPServers},
		{"claude_tools", r.ClaudeTools},
	} {
		if len(list.names) > 1 && slices.Contains(list.names, "all") {
			return fmt.Errorf("field %q: \"all\" cannot be combined with other names", list.field)
		}
	}
	if r.MaxCost != nil && *r.MaxCost < 0 {
		return fmt.Errorf("field %q must be >= 0, got %v", "max_cost", *r.MaxCost)
	}
	if r.MaxDepth != nil && *r.MaxDepth < 0 {
		return fmt.Errorf("field %q must be >= 0, got %d", "max_depth", *r.MaxDepth)
	}
	if r.MaxChildren != nil && *r.MaxChildren < 0 {
		return fmt.Errorf("field %q must be >= 0, got %d", "max_children", *r.MaxChildren)
	}
	if err := ValidatePinSpecs(r.Pins); err != nil {
		return err
	}
	for _, pattern := range r.Secrets {
		if err := secrets.ValidPattern(pattern); err != nil {
			return fmt.Errorf("field %q: %w", "secrets", err)
		}
	}
	for key := range r.Labels {
		if key == "" {
			return fmt.Errorf("field %q keys must be non-empty", "labels")
		}
		if !labelKeyRe.MatchString(key) {
			return fmt.Errorf("field %q key %q contains characters outside [A-Za-z0-9_./-]; such keys are reserved for the spawn path", "labels", key)
		}
		if strings.HasPrefix(key, "rafiki/") || strings.HasPrefix(key, "fundi/") {
			return fmt.Errorf("field %q key %q uses a reserved prefix (rafiki/ and fundi/ are written by the daemon)", "labels", key)
		}
		if key == "owner" {
			return fmt.Errorf("field %q key %q is reserved and written by the daemon", "labels", key)
		}
	}
	return nil
}

// labelKeyRe mirrors labelKeyRE in cmd/rafikid/labels.go: the only characters
// a label key the spawn path accepts may contain (letters, digits, underscore,
// dot, forward-slash, hyphen). pkg/presets cannot import cmd/rafikid, so the
// rules are hardcoded here; labels.go's validateUserLabelKeys is the source of
// truth (reservedLabelKeys, reservedLabelPrefixes, labelKeyRE) and the two
// must be kept in sync -- applyPreset merges a preset's labels into the
// caller's, which validateUserLabelKeys then rejects, so a preset saved with
// a key Validate admits would be unspawnable.
var labelKeyRe = regexp.MustCompile(`^[A-Za-z0-9_./-]+$`)

// claudeMCPServerRe and claudeToolRe are the grammars a claude child's two
// selections must match: a server name is an optional source prefix plus a
// server name, and a built-in tool name is a bare identifier. They are
// duplicated here rather than imported from the claude-tools package so a
// preset write can be refused without loading that package's vocabulary.
var (
	claudeMCPServerRe = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}(/[A-Za-z0-9_.-]{1,128})?$`)
	claudeToolRe      = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)
)

// Store: owner-scoped, append-only. No method takes a caller-supplied
// identity other than ownerUserID, which the daemon supplies.
type Store interface {
	// Put inserts a new row and never modifies an existing one. It ignores
	// r.ID, r.OwnerUserID, r.CreatedAt and r.DeletedAt.
	Put(ctx context.Context, ownerUserID string, r Record) (Record, error)
	// Get returns the latest live row for name, or ErrNotFound.
	Get(ctx context.Context, ownerUserID, name string) (Record, error)
	// List returns the latest live row per name whose name starts with
	// prefix ("" = all), ordered by name.
	List(ctx context.Context, ownerUserID, prefix string) ([]Record, error)
	// History returns every row for name, live or deleted, newest first,
	// or ErrNotFound when there are none.
	History(ctx context.Context, ownerUserID, name string) ([]Record, error)
	// Delete stamps deleted_at on every live row for name (an UPDATE, the
	// only mutation a preset row undergoes), or ErrNotFound when none is live.
	Delete(ctx context.Context, ownerUserID, name string) error
}
