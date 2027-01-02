// SPDX-License-Identifier: Apache-2.0

package tools

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"

	"github.com/google/jsonschema-go/jsonschema"

	"go.graveland.dev/rafiki/pkg/calltool"
	"go.graveland.dev/rafiki/pkg/msg"
	"go.graveland.dev/rafiki/pkg/toolmeta"
)

// callToolDescription is what the model reads about call_tool. The name,
// description and parameters of an added tool are announced in a message, so
// the tool itself only has to explain how to reach one.
const callToolDescription = "Call a tool that was added to this conversation after it started. " +
	"Added tools are announced in a message with their name, description and parameters. " +
	"Pass the exact name, and its parameters as the arguments object."

// callToolSchema is call_tool's input: the exact tool name and that tool's
// arguments object. The arguments object is free-form because the chosen tool's
// own schema decides its fields; the check runs after the name is resolved.
const callToolSchema = `{"type":"object","properties":{"name":{"type":"string","description":"The exact name of the tool to call."},"arguments":{"type":"object","additionalProperties":true,"description":"The chosen tool's arguments object."}},"required":["name","arguments"]}`

// callToolDef is call_tool's definition. It is added to the listed tools by
// Relist and is never registered in DefaultBlueprint: it cannot be chosen in an
// allowlist or removed by an operator.
func callToolDef() msg.ToolDef {
	return msg.ToolDef{
		Name:        calltool.Name,
		Description: callToolDescription,
		InputSchema: json.RawMessage(callToolSchema),
	}
}

// Toolbox is an engine's view of one agent's tools, kept in two sets.
//
// The listed tools are the definitions in the request's tool list. They change
// only at a rebuild (Relist), which is what keeps the prompt cache intact when
// an operator edits the agent's tools. The active tools are what a call may run
// now: the registry holds exactly those, so an edit between rebuilds changes
// what runs without changing what the model was offered.
//
// A tool added between rebuilds is announced in a message and reached through
// call_tool, which Relist adds to the listed set whenever the agent has any
// tool at all.
//
// The engine's worker is the only writer to both sets: the registry holds the
// active tools and Relist takes the listed snapshot. Every method is safe for
// the loop's concurrent tool goroutines to call.
type Toolbox struct {
	r *Registry

	mu      sync.RWMutex
	listed  []msg.ToolDef
	known   map[string]bool
	schemas map[string]schemaCacheEntry
}

// schemaCacheEntry is one definition's resolved schema. A definition whose
// schema the library cannot load is remembered as failed so the check is
// skipped without trying again on every call.
type schemaCacheEntry struct {
	raw      string
	resolved *jsonschema.Resolved
	failed   bool
}

// NewToolbox wraps r as the active tool registry of one agent.
func NewToolbox(r *Registry) *Toolbox {
	return &Toolbox{
		r:     r,
		known: make(map[string]bool),
	}
}

// Relist copies the active registry's definitions as the listed ones. An agent
// with any tool also gets call_tool, so a tool added between rebuilds can be
// called; an agent with no tools gets none and its first edit changes the tool
// list.
//
// A rebuild also resets the known set to the tools listed and active now: a
// tool removed before the last rebuild is no longer something the model knows
// about, so a call to it answers unknown rather than removed by the operator.
// An edit between rebuilds records what it adds through NoteActive.
func (t *Toolbox) Relist() {
	defs := t.r.Definitions()
	active := make([]string, 0, len(defs))
	for _, d := range defs {
		active = append(active, d.Name)
	}
	if len(defs) > 0 {
		defs = append(defs, callToolDef())
		sort.Slice(defs, func(i, j int) bool { return defs[i].Name < defs[j].Name })
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.listed = defs
	known := make(map[string]bool, len(defs)+len(active))
	for _, d := range defs {
		known[d.Name] = true
	}
	for _, name := range active {
		known[name] = true
	}
	t.known = known
}

// Definitions returns the listed definitions, sorted by name. They stay the
// same slice content until the next Relist.
func (t *Toolbox) Definitions() []msg.ToolDef {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return slices.Clone(t.listed)
}

// Registry returns the active registry the toolbox wraps. The engine's tool
// editor is its only production writer; a test reaches a tool it registered
// for a panic boundary or asks what is active through it.
func (t *Toolbox) Registry() *Registry { return t.r }

// NoteActive records tools that are active now, so a later call to one that has
// since been removed answers that the operator removed it rather than that the
// tool is unknown.
func (t *Toolbox) NoteActive(names ...string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, n := range names {
		t.known[n] = true
	}
}

// ResolveCall turns a call_tool call into the call it names and returns every
// other call unchanged. It refuses call_tool naming itself, naming a tool that
// is not active, or carrying arguments that do not match the tool's schema.
func (t *Toolbox) ResolveCall(name string, input json.RawMessage) (string, json.RawMessage, error) {
	if name != calltool.Name {
		return name, input, nil
	}
	target, args, ok := calltool.Unwrap(name, input)
	if !ok {
		return "", nil, errors.New(`call_tool: name the tool to call, and pass its arguments as an object`)
	}
	if target == calltool.Name {
		return "", nil, errors.New("call_tool cannot call itself")
	}
	if !t.r.Retains(target) {
		return "", nil, t.inactiveError(target)
	}
	if err := t.validateArguments(target, args); err != nil {
		return "", nil, err
	}
	return target, args, nil
}

// Execute runs an active tool. A tool the model knows about but that is no
// longer active answers that the operator removed it; anything else is unknown.
func (t *Toolbox) Execute(ctx context.Context, name string, input json.RawMessage) (toolmeta.Result, error) {
	if !t.r.Retains(name) {
		return toolmeta.Result{}, t.inactiveError(name)
	}
	return t.r.Execute(ctx, name, input)
}

// PrepareToolNotice forwards the registry's notice reservation so the engine's
// tool entry keeps implementing toolmeta.NoticePreparer, as the bare registry
// does.
func (t *Toolbox) PrepareToolNotice(ctx context.Context, text string) (string, func(bool)) {
	return t.r.PrepareToolNotice(ctx, text)
}

// inactiveError is the refusal for a tool that was listed or active and is no
// longer active, and the ordinary unknown-tool error for one this agent never
// had.
func (t *Toolbox) inactiveError(name string) error {
	t.mu.RLock()
	known := t.known[name]
	t.mu.RUnlock()
	if known {
		return fmt.Errorf("%q was removed by the operator", name)
	}
	return fmt.Errorf("unknown tool %q", name)
}

// definition returns the active definition of name.
func (t *Toolbox) definition(name string) (msg.ToolDef, bool) {
	t.r.mu.RLock()
	defer t.r.mu.RUnlock()
	def, ok := t.r.defs[name]
	return def, ok
}

// validateArguments checks args against the named tool's input schema. A
// schema the library cannot load skips the check and lets the tool itself
// answer.
func (t *Toolbox) validateArguments(name string, args json.RawMessage) error {
	def, ok := t.definition(name)
	if !ok {
		return nil
	}
	resolved, ok := t.resolvedSchema(name, def.InputSchema)
	if !ok {
		return nil
	}
	var instance any
	if err := json.Unmarshal(args, &instance); err != nil {
		return fmt.Errorf("%s: arguments: %v", name, err)
	}
	if err := resolved.Validate(instance); err != nil {
		return fmt.Errorf("%s: %s", name, describeArgumentError(err))
	}
	return nil
}

// resolvedSchema resolves and caches one definition's schema.
func (t *Toolbox) resolvedSchema(name string, raw json.RawMessage) (*jsonschema.Resolved, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.schemas == nil {
		t.schemas = make(map[string]schemaCacheEntry)
	}
	if entry, ok := t.schemas[name]; ok && entry.raw == string(raw) {
		return entry.resolved, !entry.failed
	}
	entry := schemaCacheEntry{raw: string(raw)}
	var s jsonschema.Schema
	if err := json.Unmarshal(raw, &s); err != nil {
		entry.failed = true
	} else if !supportedSchemaVersion(s.Schema) {
		// The library resolves any $schema but refuses to validate one it does
		// not know, which would turn a server's schema dialect into a refusal
		// of every call. Leave the check to the tool, as an unloadable schema.
		entry.failed = true
	} else if resolved, err := s.Resolve(nil); err != nil {
		entry.failed = true
	} else {
		entry.resolved = resolved
	}
	t.schemas[name] = entry
	return entry.resolved, !entry.failed
}

// supportedSchemaVersion reports the $schema values the validation library
// accepts. Its set is fixed in validate.go; a schema naming another dialect is
// treated as unloadable so the check is skipped rather than every call refused.
func supportedSchemaVersion(version string) bool {
	switch version {
	case "", "http://json-schema.org/draft-07/schema#", "https://json-schema.org/draft-07/schema#",
		"https://json-schema.org/draft/2020-12/schema":
		return true
	}
	return false
}

// describeArgumentError names the field and the problem, in the shape the
// agent reads: "arguments: missing required \"id\"".
func describeArgumentError(err error) string {
	path, problem := parseValidationError(err.Error())
	if len(path) == 0 {
		return "arguments: " + simplifyProblem(problem)
	}
	return "arguments." + strings.Join(path, ".") + ": " + simplifyProblem(problem)
}

// parseValidationError splits the library's wrapped error into the field path
// it walked and the problem it reached. Its errors are a chain of
// "validating <path>: " prefixes over the innermost failure.
func parseValidationError(msg string) (path []string, problem string) {
	rest := msg
	for strings.HasPrefix(rest, "validating ") {
		trimmed := strings.TrimPrefix(rest, "validating ")
		i := strings.Index(trimmed, ": ")
		if i < 0 {
			break
		}
		if field := pointerField(trimmed[:i]); field != "" {
			path = append(path, field)
		}
		rest = trimmed[i+2:]
	}
	return path, rest
}

// pointerField turns a schema pointer such as /properties/arr/items/properties/x
// into a field expression: arr[].x. The root has no field.
func pointerField(pointer string) string {
	if pointer == "" || pointer == "root" {
		return ""
	}
	parts := strings.Split(strings.TrimPrefix(pointer, "/"), "/")
	var b strings.Builder
	for i := 0; i < len(parts); i++ {
		switch parts[i] {
		case "properties", "patternProperties", "$defs", "definitions":
			if i+1 < len(parts) {
				if b.Len() > 0 {
					b.WriteString(".")
				}
				b.WriteString(parts[i+1])
				i++
			}
		case "items":
			b.WriteString("[]")
		}
	}
	return b.String()
}

var (
	typeErrRe      = regexp.MustCompile(`^type: .* has type "([^"]*)", want "([^"]*)"$`)
	typeOneOfErrRe = regexp.MustCompile(`^type: .* has type "([^"]*)", want one of "(.*)"$`)
	quotedRe       = regexp.MustCompile(`"([^"]*)"`)
)

// simplifyProblem rewrites the library's problem text into the short form the
// model acts on. Anything it does not know is passed through unchanged, so a
// refused call always names a reason.
func simplifyProblem(problem string) string {
	switch {
	case strings.HasPrefix(problem, "required: missing properties: "):
		matches := quotedRe.FindAllStringSubmatch(problem, -1)
		names := make([]string, 0, len(matches))
		for _, m := range matches {
			names = append(names, strconv.Quote(m[1]))
		}
		if len(names) > 0 {
			return "missing required " + strings.Join(names, ", ")
		}
	case strings.HasPrefix(problem, "type: "):
		if m := typeErrRe.FindStringSubmatch(problem); m != nil {
			return fmt.Sprintf("want %s, got %s", m[2], m[1])
		}
		if m := typeOneOfErrRe.FindStringSubmatch(problem); m != nil {
			return fmt.Sprintf("want one of %s, got %s", m[2], m[1])
		}
	case strings.HasPrefix(problem, "unexpected additional properties "):
		return "unexpected property " + strings.TrimPrefix(problem, "unexpected additional properties ")
	case strings.HasPrefix(problem, "enum: "):
		if _, rest, ok := strings.Cut(problem, "does not equal any of: "); ok {
			return "must be one of " + rest
		}
	case strings.HasPrefix(problem, "const: "):
		if _, rest, ok := strings.Cut(problem, "does not equal "); ok {
			return "must equal " + rest
		}
	}
	return problem
}

// CloneEmpty returns an empty registry carrying r's scrub and notice settings,
// for an engine that keeps one full materialized set and one active copy.
func (r *Registry) CloneEmpty() *Registry {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return &Registry{
		scrub:   r.scrub,
		notices: r.notices,
		defs:    make(map[string]msg.ToolDef),
		fns:     make(map[string]func(context.Context, json.RawMessage) (toolmeta.Result, error)),
	}
}

// CopyEntry copies the named tool's definition and executor from src into r,
// replacing any entry of that name. A name src does not hold is ignored.
func (r *Registry) CopyEntry(src *Registry, name string) {
	src.mu.RLock()
	def, ok := src.defs[name]
	fn := src.fns[name]
	src.mu.RUnlock()
	if !ok {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.defs[name] = def
	r.fns[name] = fn
}
