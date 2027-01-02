package tools

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"go.graveland.dev/rafiki/pkg/prefill"
	"go.graveland.dev/rafiki/pkg/presets"
	"go.graveland.dev/rafiki/pkg/protocol"
)

func init() {
	DefaultBlueprint.Register(&AgentSpawnBlueprint{})
}

const agentSpawnDescription = "Start a subagent that works in parallel with you. " +
	"Returns its id at once and does not wait for the work. You will be notified when it " +
	"settles (done, over its cost budget, or failed) and pinged periodically while it works " +
	"(unless you set notify to \"result\"). Do not sleep, poll or loop on " +
	"agent_list/agent_view to check on it: if waiting is all that is left, end your turn " +
	"and the notification starts a new one. Keep doing your own work if you have any.\n\n" +
	"The subagent sees none of your context and cannot ask you a question mid-turn, so " +
	"`prompt` must stand alone. Give it files through `prefill` instead of pasting them. To " +
	"give it command output (a diff, a test log), follow the spawn with agent_send and a " +
	"bash step.\n\n" +
	"Spawn for separable work: a review, an independent implementation, an investigation " +
	"you do not want in your own context. Do not spawn for a step you could just do.\n\n" +
	"Prefer a `preset` (see preset_list) to choosing a model; your other fields narrow what " +
	"it grants. Nothing here creates a checkout: two agents that write in one directory " +
	"overwrite each other, so create a git worktree for each, pass it as `cwd`, and " +
	"tell the agent in `prompt` to cd there first.\n\n" +
	"Load a skill first for the less common cases: rafiki:spawning-agents for fork_from, " +
	"from_tag, pins, workspace, several executors or a worktree; rafiki:sandboxed-execution " +
	"for sandbox; rafiki:coordinating-agents to run several agents."

type AgentSpawnBlueprint struct{}

func (AgentSpawnBlueprint) Name() string        { return "agent_spawn" }
func (AgentSpawnBlueprint) Description() string { return agentSpawnDescription }
func (AgentSpawnBlueprint) InputSchema() Schema {
	return Schema{
		Type: "object",
		Properties: []SchemaProperty{
			{Name: "prompt", Type: "string",
				Description: "What the subagent should do. Must stand alone: it inherits none of your context."},
			{Name: "name", Type: "string",
				Description: "Short human-readable name (\"reviewer\", \"impl-auth\"), shown in agent_list."},
			{Name: "model", Type: "string",
				Description: "Model id (provider/id) or alias. Overrides the preset's; set it only when the human named a model. Omit for the preset's or the daemon's default. agent_models lists the choices and the optional [routing] suffix."},
			{Name: "cwd", Type: "string",
				Description: "Absolute working directory on the agent's executor; the spawn is refused if that machine cannot see it. Omit to use your own."},
			{Name: "task", Type: "string",
				Description: "Handle of a task in YOUR list (e.g. \"2.1\") to assign to this agent. An unknown handle refuses the spawn."},
			{Name: "kind", Type: "string",
				Description: "Agent runtime: \"fundi\" (default) or \"claude\"."},
			{Name: "max_depth", Type: "integer",
				Description: "How many further levels of agents this one may spawn. 0 = it cannot spawn. Default 1."},
			{Name: "max_cost", Type: "number",
				Description: "USD budget for this agent and everything it spawns. Omit for no limit of its own; always set one when you coordinate."},
			{Name: "max_children", Type: "integer",
				Description: "How many agents may be alive beneath it at once. Default 10."},
			{Name: "executor", Type: "string",
				Description: "Machine to place it on: a name or id from your own set, or a label selector (\"os=linux\") that grants every match. Omit for your home executor (a top-level caller's default is all)."},
			{Name: "executors", Type: "array", Items: &Schema{Type: "string"},
				Description: "Several machines it may address, by name or id from your own set (see executor_list); each of its workspace tool calls must then name one. [\"all\"] only when your own set is all."},
			{Name: "workspace", Type: "string",
				Description: "Which executors may serve it: \"pinned\" (operator-declared permanent machines) or \"ephemeral\" (disposable ones). Neither creates a separate checkout. Omit to inherit yours."},
			{Name: "preset", Type: "string",
				Description: "Preset name (`<group>:<role>`, e.g. default:implementer) fixing kind, model, tools, system prompt and budget. See preset_list."},
			{Name: "thinking", Type: "string",
				Description: "off|low|medium|high|xhigh; overrides the preset's."},
			{Name: "append_system_prompt", Type: "string",
				Description: "Text appended to the system prompt after the preset's. Keep it identical across a wave of workers so they share the prompt cache; per-worker instructions go in `prompt`."},
			{Name: "tools", Type: "array", Items: &Schema{Type: "string"},
				Description: "Narrow the preset: a subset of what it allows, or [] for none. Cannot widen it."},
			{Name: "skills", Type: "array", Items: &Schema{Type: "string"},
				Description: "Like tools, for skills."},
			{Name: "mcp_servers", Type: "array", Items: &Schema{Type: "string"},
				Description: "Like tools, for MCP servers: a server name, or server/tool for single tools."},
			{Name: "claude_mcp_servers", Type: "array", Items: &Schema{Type: "string"},
				Description: "Claude Code's own MCP servers a claude agent gets, by name (linear, slack, notion, claude_docs) or server/tool for single tools. Omit for none. Name only what the task needs: some are very large. Creating a Claude artifact needs claude_docs. Servers that rafiki provides are mcp_servers."},
			{Name: "claude_tools", Type: "array", Items: &Schema{Type: "string"},
				Description: "Claude Code's built-in tools a claude agent gets. Omit for Skill, WebSearch, WebFetch and TaskStop."},
			{Name: "context_files", Type: "boolean",
				Description: "false to skip CLAUDE.md/AGENTS.md. Cannot re-enable them if the preset disables them."},
			{Name: "pins", Type: "array",
				Description: "Standing rules kept in the worker's system prompt, so they survive its compactions. Each sets exactly one of text and memory.",
				Items: &Schema{Type: "object", Properties: []SchemaProperty{
					{Name: "text", Type: "string", Description: "Verbatim text."},
					{Name: "memory", Type: "string", Description: "Path of a memory the worker can read."},
					{Name: "why", Type: "string", Description: "Why this pin should persist."},
				}, Required: []string{"why"}}},
			{Name: "prefill", Type: "array", Items: &Schema{Type: "string"},
				Description: "Files it starts having already read: one path per entry, relative to ITS cwd or absolute, with an optional 1-based inclusive line range (path:10-40, path:200-, path:-80), or a glob (src/**/*.rs, no range). Read on its own machine before its first turn, so they cost you almost nothing; use this for CLAUDE.md and skill files too. Works for an agent without the read tool."},
			{Name: "fork_from", Type: "object",
				Description: "Start from another agent's history instead of from nothing: yours or that of an agent beneath you, up to a completed turn. Runs as kind=fundi.",
				Properties: []SchemaProperty{
					{Name: "child_id", Type: "string",
						Description: "The agent whose history to borrow."},
					{Name: "cursor", Type: "string",
						Description: "Completed turn to start after, as agent_view prints it (m:<ordinal>). Omit for the last one."},
				},
				Required: []string{"child_id"}},
			{Name: "from_tag", Type: "string",
				Description: "Start from the turn a tag names (see agent_tags). Exclusive with fork_from."},
			{Name: "sandbox", Type: "object",
				Description: "Run its workspace tools in a fresh container, removed when the agent closes. fundi only: a claude agent cannot run in one. Files written outside a rw mount are lost with the container unless copied out. If the container cannot be created the spawn is refused.",
				Properties: []SchemaProperty{
					{Name: "scope", Type: "string", Enum: []string{"self", "subtree"},
						Description: "Who may use the container: \"self\" (the new agent) or \"subtree\" (also its descendants). Required."},
					{Name: "image", Type: "string",
						Description: "Omit for the daemon's default; any other must run `rafiki executor serve`."},
					{Name: "launcher", Type: "string",
						Description: "Docker launcher, by machine label or executor id. Omit when only one is in scope."},
					{Name: "workdir", Type: "string",
						Description: "Absolute path in the container where its tools start, in place of cwd. Omit for /."},
					{Name: "mounts", Type: "array", Items: sandboxMountSchema(),
						Description: "Directories visible in the container."},
					{Name: "network", Type: "string", Enum: []string{"egress", "none"},
						Description: "\"egress\" (default) or \"none\". Applies to the container only: the agent's model calls and web tools run in the daemon."},
					{Name: "read_only_rootfs", Type: "boolean",
						Description: "Only the mounts are writable."},
					{Name: "env", Type: "object",
						Description: "Environment variables, name to value. RAFIKI_ names are reserved."},
					{Name: "user", Type: "string",
						Description: "uid or uid:gid."},
					{Name: "labels", Type: "object",
						Description: "Labels, name to value. rafiki/ and fundi/ names are reserved."},
					{Name: "memory_bytes", Type: "integer",
						Description: "Memory limit in bytes."},
					{Name: "cpus", Type: "number",
						Description: "CPU limit in cores (2, 0.5)."},
					{Name: "pids_limit", Type: "integer",
						Description: "Process limit."},
				},
				Required: []string{"scope"}},
			{Name: "notify", Type: "string", Enum: []string{"all", "result"},
				Description: "When it wakes you. Omit it for a worker whose answer you want: \"all\" (default) wakes you each time it finishes a turn, plus a periodic ping. \"result\" is for a coordinator or a long-running agent: if it finishes without calling agent_result you are NOT told, so its prompt must say to end with agent_result. Otherwise only a question, an error, its own budget cap or its exit wakes you."},
		},
		Required: []string{"prompt"},
	}
}

func (AgentSpawnBlueprint) Execute(context.Context, ToolInput) (ToolResult, error) {
	panic("blueprint: call Materialize first")
}

func (AgentSpawnBlueprint) Materialize(opts ToolOpts) (Tool, error) {
	if opts.Agents == nil {
		return nil, nil
	}
	return &agentSpawnTool{agents: opts.Agents, cwd: opts.Cwd}, nil
}

type agentSpawnTool struct {
	AgentSpawnBlueprint
	agents AgentSpawner
	cwd    string
}

func (t *agentSpawnTool) Execute(ctx context.Context, input ToolInput) (ToolResult, error) {
	var params struct {
		Prompt             string    `json:"prompt"`
		Name               string    `json:"name,omitempty"`
		Model              string    `json:"model,omitempty"`
		Cwd                string    `json:"cwd,omitempty"`
		Task               string    `json:"task,omitempty"`
		Kind               string    `json:"kind,omitempty"`
		MaxDepth           *int      `json:"max_depth,omitempty"`
		MaxCost            *float64  `json:"max_cost,omitempty"`
		MaxChildren        *int      `json:"max_children,omitempty"`
		Executor           string    `json:"executor,omitempty"`
		Workspace          string    `json:"workspace,omitempty"`
		Preset             string    `json:"preset,omitempty"`
		Thinking           string    `json:"thinking,omitempty"`
		AppendSystemPrompt string    `json:"append_system_prompt,omitempty"`
		Tools              *[]string `json:"tools,omitempty"`
		Skills             *[]string `json:"skills,omitempty"`
		MCPServers         *[]string `json:"mcp_servers,omitempty"`
		ClaudeMCPServers   *[]string `json:"claude_mcp_servers,omitempty"`
		ClaudeTools        *[]string `json:"claude_tools,omitempty"`
		ContextFiles       *bool     `json:"context_files,omitempty"`
		Pins               []struct {
			Text   string `json:"text"`
			Memory string `json:"memory"`
			Why    string `json:"why"`
		} `json:"pins,omitempty"`
		Prefill   []string           `json:"prefill,omitempty"`
		ForkFrom  *forkFromParam     `json:"fork_from,omitempty"`
		FromTag   string             `json:"from_tag,omitempty"`
		Sandbox   *spawnSandboxParam `json:"sandbox,omitempty"`
		Notify    string             `json:"notify,omitempty"`
		Executors []string           `json:"executors,omitempty"`
	}
	if err := input.Unmarshal(&params); err != nil {
		return ToolResult{}, fmt.Errorf("agent_spawn: invalid input: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return ToolResult{}, err
	}
	if params.Prompt == "" {
		return ToolResult{}, errors.New("agent_spawn: prompt is required: a subagent with nothing to do costs a process and a model context for no work")
	}
	cwd := params.Cwd
	if cwd == "" {
		cwd = t.cwd
	}

	if _, ok := protocol.NormalizeNotify(params.Notify); !ok {
		return ToolResult{}, fmt.Errorf("agent_spawn: notify must be %q or %q", protocol.NotifyAll, protocol.NotifyResult)
	}

	// An unknown workspace mode is refused at the tool, not silently defaulted.
	// "ephemeral" and "pinned" mean genuinely different things about whether
	// the worker's uncommitted work can survive a machine going away.
	if params.Workspace != "" && params.Workspace != "ephemeral" && params.Workspace != "pinned" {
		return ToolResult{}, fmt.Errorf("agent_spawn: unknown workspace mode %q: must be \"ephemeral\" or \"pinned\"", params.Workspace)
	}

	// A pre-fill list is parsed at the tool, so a malformed entry fails the
	// call instead of failing inside the child's engine worker; an absent
	// field (nil) means no pre-fill, while an explicit empty list is a parse
	// error like any other.
	var prefillReads []protocol.PrefillRead
	if params.Prefill != nil {
		parsed, err := prefill.ParseEntries(params.Prefill)
		if err != nil {
			return ToolResult{}, fmt.Errorf("agent_spawn: %w", err)
		}
		prefillReads = parsed
	}

	// The spawn-block sandbox is parsed at the tool, so a malformed block fails
	// the call rather than failing inside the daemon's admission; an absent
	// field (nil) means the child runs on the ordinary executor set.
	sandbox, err := buildSpawnSandbox(params.Sandbox)
	if err != nil {
		return ToolResult{}, fmt.Errorf("agent_spawn: %w", err)
	}

	// A fork_from block with no child_id would reach the daemon as a fork from
	// "", which it answers as not-visible; refuse it here, where the message
	// can say what is missing. The daemon refuses fork_from and from_tag
	// together, and is the authority for both.
	forkFrom, err := buildForkFrom(params.ForkFrom)
	if err != nil {
		return ToolResult{}, fmt.Errorf("agent_spawn: %w", err)
	}

	var pins []protocol.PinSpec
	for i, p := range params.Pins {
		if (p.Text == "") == (p.Memory == "") {
			return ToolResult{}, fmt.Errorf("agent_spawn: pins[%d]: set exactly one of text or memory", i)
		}
		pins = append(pins, protocol.PinSpec{Text: p.Text, MemoryPath: p.Memory, Why: p.Why})
	}
	if err := presets.ValidatePinSpecs(pins); err != nil {
		return ToolResult{}, fmt.Errorf("agent_spawn: %w", err)
	}

	// SpawnSpec carries no parent. The implementation supplies the caller's
	// own id, which it closed over at construction.
	info, err := t.agents.Spawn(ctx, SpawnSpec{
		Name:               params.Name,
		Model:              params.Model,
		Cwd:                cwd,
		Prompt:             params.Prompt,
		Task:               params.Task,
		Kind:               params.Kind,
		MaxDepth:           params.MaxDepth,
		MaxCost:            params.MaxCost,
		MaxChildren:        params.MaxChildren,
		ExecutorSelector:   params.Executor,
		Executors:          trimNonEmpty(params.Executors),
		Notify:             params.Notify,
		WorkspaceMode:      params.Workspace,
		Preset:             params.Preset,
		Thinking:           params.Thinking,
		AppendSystemPrompt: params.AppendSystemPrompt,
		Tools:              params.Tools,
		Skills:             params.Skills,
		MCPServers:         params.MCPServers,
		ClaudeMCPServers:   params.ClaudeMCPServers,
		ClaudeTools:        params.ClaudeTools,
		ContextFiles:       params.ContextFiles,
		Prefill:            prefillReads,
		Pins:               pins,
		ForkFrom:           forkFrom,
		FromTag:            params.FromTag,
		Sandbox:            sandbox,
	})
	if err != nil {
		return ToolResult{}, fmt.Errorf("agent_spawn: %w", err)
	}
	return NewTextResult(RenderAgents([]AgentInfo{info})), nil
}

// forkFromParam is agent_spawn's fork_from block: the source agent and,
// optionally, the node to start after.
type forkFromParam struct {
	ChildID string `json:"child_id"`
	Cursor  string `json:"cursor,omitempty"`
}

// buildForkFrom validates the block at the tool, so a missing child_id fails
// the call with a message the model can act on rather than reaching the daemon
// as a fork from nobody.
func buildForkFrom(p *forkFromParam) (*ForkFromSpec, error) {
	if p == nil {
		return nil, nil
	}
	if p.ChildID == "" {
		return nil, errors.New("fork_from requires child_id: name the agent whose history to borrow")
	}
	return &ForkFromSpec{ChildID: p.ChildID, Cursor: p.Cursor}, nil
}

// trimNonEmpty trims each entry and drops the empty ones, returning nil when
// nothing is left so an omitted or blank list reads as "no set requested".
func trimNonEmpty(in []string) []string {
	var out []string
	for _, e := range in {
		if e = strings.TrimSpace(e); e != "" {
			out = append(out, e)
		}
	}
	return out
}
