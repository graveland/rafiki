package tools

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"

	"go.graveland.dev/rafiki/pkg/msg"
	"go.graveland.dev/rafiki/pkg/toolmeta"
)

// BlueprintRegistry holds every static Tool blueprint registered at init()
// time. It is the discovery layer: tools self-register here and are later
// materialized into per-agent Registries.
type BlueprintRegistry struct {
	mu   sync.RWMutex
	defs []Tool
}

// DefaultBlueprint is populated by init() in each tool file.
var DefaultBlueprint = &BlueprintRegistry{}

// Register adds a blueprint to the registry. It panics if a tool with the
// same Name() is already registered — duplicate names are a programmer error.
func (br *BlueprintRegistry) Register(t Tool) {
	br.mu.Lock()
	defer br.mu.Unlock()
	for _, existing := range br.defs {
		if existing.Name() == t.Name() {
			panic(fmt.Sprintf("tools: blueprint %q already registered", t.Name()))
		}
	}
	br.defs = append(br.defs, t)
}

// All returns a snapshot of every registered blueprint, in registration order.
func (br *BlueprintRegistry) All() []Tool {
	br.mu.RLock()
	defer br.mu.RUnlock()
	out := make([]Tool, len(br.defs))
	copy(out, br.defs)
	return out
}

// CanonicalName returns the registered spelling of the blueprint whose Name
// matches name case-insensitively, and whether one matched. Allowlists match
// built-in tool names through it, so "glob" and "GLOB" reach the "Glob"
// tool rather than silently matching nothing. An exact spelling always wins; a
// fold matching two registered tools (read and Read) prefers the lowercase one.
func (br *BlueprintRegistry) CanonicalName(name string) (string, bool) {
	br.mu.RLock()
	defer br.mu.RUnlock()
	for _, t := range br.defs {
		if t.Name() == name {
			return name, true
		}
	}
	folded := ""
	for _, t := range br.defs {
		n := t.Name()
		if !strings.EqualFold(n, name) {
			continue
		}
		if folded == "" || (n == strings.ToLower(n) && folded != strings.ToLower(folded)) {
			folded = n
		}
	}
	if folded != "" {
		return folded, true
	}
	return name, false
}

// CanonicalNames maps each name onto its registered blueprint spelling through
// CanonicalName, keeping a name that matches no blueprint verbatim so callers
// can still report it. A nil slice stays nil (the tri-state "unset").
func CanonicalNames(names []string) []string {
	if names == nil {
		return nil
	}
	out := make([]string, len(names))
	for i, name := range names {
		out[i], _ = DefaultBlueprint.CanonicalName(name)
	}
	return out
}

// BuildDef converts a Tool to the native tool definition. It panics if the
// tool's InputSchema().JSON() produces invalid JSON — a programmer error caught
// at registration time.
func BuildDef(t Tool) msg.ToolDef {
	schemaJSON := t.InputSchema().JSON()
	if !json.Valid(schemaJSON) {
		panic(fmt.Sprintf("tools: BuildDef: invalid schema for %q", t.Name()))
	}
	return msg.ToolDef{
		Name:        t.Name(),
		Description: t.Description(),
		InputSchema: schemaJSON,
	}
}

// MaterializeAll iterates every registered blueprint and builds a per-agent
// Registry. Blueprints that implement Materializer are materialized with opts;
// blueprints that don't are registered directly as their own concrete tools.
//
// A Materializer may decline to produce a tool for a given opts by returning a
// nil Tool and a nil error; the blueprint is then simply absent from the
// returned Registry. That is how a tool whose whole purpose depends on data
// opts does not carry (SkillBlueprint with zero skills) keeps itself out of
// the model's tools[] instead of advertising an operation that can only fail.
func (br *BlueprintRegistry) MaterializeAll(opts ToolOpts) *Registry {
	r := newRegistry(opts)
	for _, bp := range br.All() {
		var t Tool
		if m, ok := bp.(Materializer); ok {
			var err error
			t, err = m.Materialize(opts)
			if err != nil {
				panic(fmt.Sprintf("tools: MaterializeAll: %q: %v", bp.Name(), err))
			}
			if t == nil {
				continue
			}
		} else {
			t = bp
		}

		bound, keep := BindToExecutor(t, opts)
		if !keep {
			continue
		}
		r.Register(bound)
	}
	return r
}

// BindToExecutor applies the executor rules to one already-materialized tool:
// whether it may be served at all, whether its call is proxied to the executor,
// and whether it gains the per-call `executor` argument. keep is false when the
// tool must not be served — it is a workspace tool and there is no executor.
//
// MaterializeAll uses it, and so does any surface that builds its tool list by
// hand (the MCP face): the two must serve an identically shaped workspace tier,
// because a tool the face served without the `executor` argument would fail on
// the first call that had a machine to name.
func BindToExecutor(t Tool, opts ToolOpts) (Tool, bool) {
	tier, known := TierOf(t.Name())
	// A tool with no tier is NOT a workspace tool. Test registries build their
	// own blueprints, which are absent from tierByTool by construction, and
	// they must keep working.
	if !known || tier != TierWorkspace {
		return t, true
	}

	// No executor means no workspace, so a tool that touches one is not served
	// at all. It used to fall back to running in this process, which for a
	// daemon serving somebody else's child means their agent's bash on our
	// filesystem — the outcome the executor architecture exists to prevent.
	if opts.Executor == nil {
		return nil, false
	}

	// Route machine-local tools to the executor. The proxy keeps the original
	// name, description, and input schema — the model sees an identical surface
	// — but Execute forwards to the executor process instead of running
	// in-process.
	if routedToolSet()[t.Name()] {
		// The daemon knows the chosen executor's served set (Describe.tools).
		// A routed tool that set does not contain would be proxied to a
		// registry that answers "unknown tool", so omit it from the child's
		// envelope instead. nil means unknown (the socket path) and leaves
		// routing unfiltered, preserving the pre-Describe behaviour.
		if opts.ExecutorTools != nil && !opts.ExecutorTools[t.Name()] {
			return nil, false
		}
		t = &executorProxy{tool: t, client: opts.Executor, secrets: opts.Secrets}
	}

	// Every workspace call may name the executor it runs on. The wrap is
	// outermost so it covers the proxied tools AND the RPC-backed
	// background-job verbs, which reach opts.Executor through the ctx they are
	// given. A daemon-tier tool never gains the argument, and neither does an
	// untiered one: those run on no executor, so an argument naming one could
	// only be refused.
	return &executorTargeted{tool: t}, true
}

// MaterializeOnly builds a Registry containing only the named blueprints.
//
// It exists for the executor, which must serve a strict subset: a registry
// built from the full blueprint carries web_fetch, web_search and skill (all
// of which belong above the credential boundary) and the task_* tools (whose
// store is nil in an executor's ToolOpts, so calling one panics).
//
// A blueprint that declines by returning (nil, nil) is omitted, exactly as
// in MaterializeAll. A name with no matching blueprint is ignored.
func (br *BlueprintRegistry) MaterializeOnly(opts ToolOpts, names []string) *Registry {
	want := make(map[string]bool, len(names))
	for _, n := range names {
		want[n] = true
	}
	r := newRegistry(opts)
	for _, bp := range br.All() {
		if !want[bp.Name()] {
			continue
		}
		var t Tool
		if m, ok := bp.(Materializer); ok {
			var err error
			t, err = m.Materialize(opts)
			if err != nil {
				panic(fmt.Sprintf("tools: MaterializeOnly: %q: %v", bp.Name(), err))
			}
			if t == nil {
				continue // declined
			}
		} else {
			t = bp
		}
		r.Register(t)
	}
	return r
}

// routedSet returns the set of tool names forwarded to an executor.
//
// ExecutorLocalTools, NOT RoutedToExecutor: bash_start/bash_output/bash_kill
// are already RPC-backed tools. Proxying them would dispatch bash_start to
// the executor's own registry, which does not contain it.
func routedSet() map[string]bool {
	s := make(map[string]bool, 6)
	for _, name := range ExecutorLocalTools() {
		s[name] = true
	}
	return s
}

// routedToolSet is routedSet computed once. The routed set is a static property
// of the tier table (tierByTool plus notRoutedYet), so rebuilding it for every
// tool of every registry was pure waste.
var routedToolSet = sync.OnceValue(routedSet)

// executorProxy wraps a Tool so its Execute call is forwarded to an
// ExecutorClient while the model sees the same definition.
type executorProxy struct {
	tool    Tool
	client  ExecutorClient
	secrets SecretResolver
}

func (p *executorProxy) Name() string        { return p.tool.Name() }
func (p *executorProxy) Description() string { return p.tool.Description() }
func (p *executorProxy) InputSchema() Schema { return p.tool.InputSchema() }
func (p *executorProxy) Execute(ctx context.Context, input ToolInput) (ToolResult, error) {
	// bash is the one routed tool that takes `secrets`. The names are resolved
	// HERE, before anything runs: the executor's own bash has no such argument,
	// and the values must reach it as the call's environment rather than as
	// text the model could be told about.
	if p.tool.Name() == "bash" {
		var header string
		var err error
		ctx, input, header, err = resolveCallSecrets(ctx, p.secrets, input)
		if err != nil {
			return ToolResult{}, err
		}
		result, err := p.forward(ctx, input)
		if err != nil {
			return ToolResult{}, err
		}
		return prependCallEnvHeader(result, header), nil
	}
	return p.forward(ctx, input)
}

func (p *executorProxy) forward(ctx context.Context, input ToolInput) (ToolResult, error) {
	result, err := p.client.Execute(ctx, p.tool.Name(), json.RawMessage(input))
	if err != nil {
		// Return the ERROR, not the error's text as a successful result.
		//
		// This used to be `NewErrorResult(err), nil`, which made agentloop
		// compute is_error as `err != nil` = false: every executor-routed tool
		// failure — read, write, edit, glob, grep, ls, bash and all seven
		// lsp_* — was reported as a SUCCESS carrying the failure message as
		// its output. The TUI drew a ✓ on it, and, worse, the model was told
		// the same thing and had to infer from the prose that its call had
		// failed. An unbindable executor is the common way to hit it: nothing
		// ran at all, and the model heard that it had.
		//
		// Nothing is lost by returning it: agentloop substitutes
		// "Error executing tool: %v" when a failing tool yields no text, so
		// the diagnostic still reaches the model — now marked as a failure.
		return ToolResult{}, err
	}
	return toolResultFromMeta(result), nil
}

// toolResultFromMeta rebuilds a ToolResult from a toolmeta.Result so an
// executor-routed tool's images survive the proxy hop: image blocks are placed
// on Blocks (which take precedence), with any text alongside.
func toolResultFromMeta(r toolmeta.Result) ToolResult {
	if len(r.Images) == 0 {
		return ToolResult{Text: r.Text}
	}
	blocks := make([]ContentBlock, 0, len(r.Images)+1)
	for _, img := range r.Images {
		blocks = append(blocks, ImageBlock{MediaType: img.MediaType, Data: img.Data})
	}
	if r.Text != "" {
		blocks = append(blocks, TextBlock{Text: r.Text})
	}
	return ToolResult{Blocks: blocks}
}
