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

const agentSpawnDescription = "Spawn a subagent to do a piece of work in parallel " +
	"with you. Returns immediately with the new agent's id — it does NOT wait for " +
	"the work to finish. You will be notified when it settles (told why: done, hit " +
	"a cost budget, or failed), and pinged periodically while it is still working on " +
	"something long (unless you set notify to \"result\", which wakes you only for a result, question, error or exit). Do not sleep, poll, or repeatedly call agent_list/agent_view to " +
	"check whether it is done — that costs you a turn each time and tells you nothing " +
	"sooner than the notification will. If waiting is all that is left, end your turn: " +
	"the notification starts a new one. Keep doing your own work if you have any; use " +
	"agent_list/agent_view only when you actually need to look something up (which " +
	"agent is which, or what one has said so far), not as a waiting loop.\n\n" +
	"Give it a `prompt` that stands on its own: the subagent starts with none of " +
	"your context and cannot ask you a follow-up question mid-turn. Pass `task` " +
	"(a handle from your own task list, like \"2.1\") to hand it a specific unit of " +
	"work — the task is assigned to it atomically, so agent_list and task_list agree.\n\n" +
	"Pass `prefill` for files it should start having already read, instead of " +
	"pasting their contents into `prompt`: file reads only, run on its own machine " +
	"before its first turn. To hand it command output (a diff, a test log), follow " +
	"the spawn with agent_send and a bash step. `cwd` sets where its tools start; " +
	"`max_cost`, `max_depth` and `max_children` bound what it and its own " +
	"subagents may spend and spawn.\n\n" +
	"Use a subagent when the work is genuinely separable — a review, an independent " +
	"implementation, an investigation you do not want in your own context. Do not " +
	"spawn one for a step you could just do.\n\n" +
	"Prefer `preset` to choosing a model yourself: a preset (see preset_list) " +
	"fixes the operator's seat policy for a role, and your other fields narrow " +
	"what it grants.\n\n" +
	"Pass `sandbox` to give the worker a fresh, isolated container instead of " +
	"running it on your own machine: the new agent's executor is provisioned into " +
	"a sandbox described by the block, with its own mounts, network and resource " +
	"limits (see sandbox_create for the field meanings — `ro` mounts cannot be " +
	"written even by root, and a host_path must sit under a directory the " +
	"launcher's operator allowed). `sandbox.scope` is required: \"self\" offers " +
	"the container only to the new agent, \"subtree\" also to its own descendants. " +
	"If the sandbox cannot be created the spawn is refused — the agent never starts " +
	"toolless or on your own machine instead.\n\n" +
	"What the sandbox confines, and what it does not: the agent itself runs in the " +
	"DAEMON — only its workspace tools (bash, file edits, background jobs) are " +
	"routed into the container. `network` is a DOCKER setting on the container: " +
	"\"none\" severs the container's own processes from the network, but it does " +
	"NOT cut the agent's own egress — its model calls, recall, agent_spawn and the " +
	"daemon-tier webfetch/websearch tools still run in the daemon. Suppressing " +
	"those per-child is a v1 gap. Likewise a mount root is a read grant of " +
	"everything under it, to every child of the owner: a root containing a socket " +
	"or a credential file is refused, but choose roots deliberately."

type AgentSpawnBlueprint struct{}

func (AgentSpawnBlueprint) Name() string        { return "agent_spawn" }
func (AgentSpawnBlueprint) Description() string { return agentSpawnDescription }
func (AgentSpawnBlueprint) InputSchema() Schema {
	return Schema{
		Type: "object",
		Properties: []SchemaProperty{
			{Name: "prompt", Type: "string",
				Description: "What the subagent should do. Must stand alone — it inherits none of your context."},
			{Name: "name", Type: "string",
				Description: "Short human-readable name (\"reviewer\", \"impl-auth\"). Optional but makes agent_list readable."},
			{Name: "model", Type: "string",
				Description: "Overrides the preset's model; only set this when the human named a model. " +
					"Model id to run it on. Either provider/id or one of your owner's model aliases " +
					"(slash-free names; agent_models lists them). Omit to inherit the daemon default. " +
					"Use agent_models to see the options. " +
					"An id may end in a routing spec in brackets that decides where its requests are served, " +
					"e.g. \"openrouter/z-ai/glm-5.3[sort=throughput,nodata]\": comma-separated items " +
					"sort=price|throughput|latency|balanced, quant=<floor like fp8+ or a list a|b>, " +
					"prefer=<provider slugs a|b> (soft preference), only=<provider slugs a|b> (hard pin), " +
					"exclude=<provider slugs a|b> (never serve these for this child; it holds at every level), " +
					"nodata, zdr. Your spec wins per key over the preset's, and the operator's routing " +
					"policy fills the rest. A \":batch\" model accepts only only=. A malformed spec " +
					"refuses the spawn. agent_route changes a running agent's spec afterwards."},
			{Name: "cwd", Type: "string",
				Description: "Absolute working directory for the agent: where its tools start and " +
					"relative paths resolve. For an executor-bound agent the executor must be " +
					"able to see this path in its own filesystem — provisioning is refused if " +
					"it cannot. Omit to use your own. This is how you point a worker at a git " +
					"worktree you created."},
			{Name: "task", Type: "string",
				Description: "Handle of a task in YOUR list (e.g. \"2.1\") to assign to this agent. A handle your list does not hold refuses the spawn."},
			{Name: "kind", Type: "string",
				Description: "Agent runtime: \"fundi\" (default) or \"claude\"."},
			{Name: "max_depth", Type: "integer",
				Description: "How many further levels of agents this one may spawn. 0 = it cannot spawn. Default 1."},
			{Name: "max_cost", Type: "number",
				Description: "USD budget for this agent and everything it spawns. Omit to inherit no limit — but if you are coordinating, set one."},
			{Name: "max_children", Type: "integer",
				Description: "How many agents may be alive beneath it at once. Default 10."},
			{Name: "executor", Type: "string",
				Description: "Where to place this agent: a machine name or id from your own executor set, or a label selector over your set (e.g. \"os=linux\"), which gives the agent every matching executor. Use executors to name several. Omit to give it your home executor (or a copy of your set when that executor cannot launch it); a top-level caller's default is all."},
			{Name: "executors", Type: "array", Items: &Schema{Type: "string"},
				Description: "Executors this agent may address, by machine name or id, chosen from your own set (see executor_list). With one, its tools need no executor argument; with more than one, every workspace tool call must name one. [\"all\"] is available only when your own set is all. Omit to give it your home executor (a top-level caller's default is all)."},
			{Name: "workspace", Type: "string",
				Description: "Which executors may serve this agent, by the workspace_mode their " +
					"operator declared, and what happens if that executor is lost. " +
					"\"ephemeral\": only executors marked ephemeral (operator-declared " +
					"reconstructible, e.g. disposable containers each carrying their own " +
					"checkout); if its executor is lost the agent keeps running, and its home " +
					"moves to the surviving member of its set that a later call names (the daemon never picks one). \"pinned\": only executors marked pinned (the default); if " +
					"its executor is lost the agent KEEPS RUNNING — calls to that machine fail " +
					"until it reconnects, and the workspace there is re-provisioned when it " +
					"does, so anything uncommitted on that machine may be gone. Neither mode " +
					"creates a fresh or isolated checkout — every workspace on an executor " +
					"serves that executor's single root. For an isolated tree, create a git " +
					"worktree yourself and pass it as cwd. Omit to inherit yours."},
			{Name: "preset", Type: "string",
				Description: "Name of a preset (`<group>:<role>`, e.g. default:implementer) fixing this agent's kind, model, tools, system prompt and budget. Prefer this to choosing a model. See preset_list."},
			{Name: "thinking", Type: "string",
				Description: "off|low|medium|high|xhigh; overrides the preset's."},
			{Name: "append_system_prompt", Type: "string",
				Description: "Extra system-prompt text appended after the preset's. Keep it identical across a wave of workers so they share the prompt cache; put per-worker instructions in `prompt`."},
			{Name: "tools", Type: "array", Items: &Schema{Type: "string"},
				Description: "Narrow the preset: a subset of what it allows, or [] for none. Cannot widen it."},
			{Name: "skills", Type: "array", Items: &Schema{Type: "string"},
				Description: "Narrow the preset: a subset of what it allows, or [] for none. Cannot widen it."},
			{Name: "mcp_servers", Type: "array", Items: &Schema{Type: "string"},
				Description: "Narrow the preset: a subset of what it allows, or [] for none. Cannot widen it. A server name, or server/tool for single tools."},
			{Name: "claude_mcp_servers", Type: "array", Items: &Schema{Type: "string"},
				Description: "Claude Code's own MCP servers a claude agent gets, by name (linear, slack, notion, claude_docs) or server/tool for single tools. Omit for none. Name only what the task needs: some are very large. Creating a Claude artifact needs claude_docs. Servers that rafiki provides are mcp_servers."},
			{Name: "claude_tools", Type: "array", Items: &Schema{Type: "string"},
				Description: "Claude Code's built-in tools a claude agent gets. Omit for Skill, WebSearch, WebFetch and TaskStop."},
			{Name: "context_files", Type: "boolean",
				Description: "false to skip CLAUDE.md/AGENTS.md context files. Cannot re-enable them if the preset disables them."},
			{Name: "pins", Type: "array",
				Description: "Standing rules for the worker, rendered into its system prompt at every launch so they survive its compactions; text or a memory path the worker can read.",
				Items: &Schema{Type: "object", Properties: []SchemaProperty{
					{Name: "text", Type: "string", Description: "Verbatim text; exclusive with memory."},
					{Name: "memory", Type: "string", Description: "Memory path; exclusive with text."},
					{Name: "why", Type: "string", Description: "Why this pin should persist."},
				}, Required: []string{"why"}}},
			{Name: "prefill", Type: "array", Items: &Schema{Type: "string"},
				Description: "Files the agent starts having already read, one entry each: a path resolved against " +
					"the SPAWNED agent's cwd (not yours; use an absolute path for files outside that cwd), " +
					"optionally with a 1-based inclusive line range (path:10-40, path:200-, path:-80), or a glob " +
					"(src/**/*.rs, no range). The reads run on the agent's own machine before its first turn and " +
					"cost you almost nothing to send; use this instead of pasting file contents into prompt. " +
					"Put CLAUDE.md or skill files here too, with ranges. The agent does not need the read tool " +
					"for this: a tool-less agent gets the files as text under `=== <path> ===` headers. " +
					"A claude agent is instead told in its system prompt to Read them first."},
			{Name: "fork_from", Type: "object",
				Description: "Start the agent from a point in another agent's history instead of from nothing: " +
					"it inherits that conversation up to the cursor (default: the agent's last completed turn), " +
					"by reference. You may fork yourself or agents beneath you. The new agent runs as kind=fundi.",
				Properties: []SchemaProperty{
					{Name: "child_id", Type: "string",
						Description: "The agent whose history is borrowed: your own id, or one beneath you."},
					{Name: "cursor", Type: "string",
						Description: "The node to start after, as agent_view prints it (m:<ordinal>). Omit for that agent's last completed turn."},
				},
				Required: []string{"child_id"}},
			{Name: "from_tag", Type: "string",
				Description: "Start from the node a tag names (see agent_tags); resolved nearest scope first, once. Exclusive with fork_from."},
			{Name: "sandbox", Type: "object",
				Description: "Run the new agent's workspace inside a fresh, isolated container: its executor is provisioned into a sandbox with the mounts, network and limits below. `scope` is required: \"self\" offers the container only to the new agent, \"subtree\" also to its descendants. A `ro` mount cannot be written even by root in the container; `network` confines the CONTAINER's own processes (the agent itself still runs in the daemon — see the tool description); a host_path must sit under a directory the launcher's operator allowed. If the sandbox cannot be created the spawn is refused.",
				Properties: []SchemaProperty{
					{Name: "scope", Type: "string", Enum: []string{"self", "subtree"},
						Description: "How far the sandbox's executor is offered: \"self\" (the new agent only) or \"subtree\" (the new agent and its descendants). Required."},
					{Name: "image", Type: "string",
						Description: "Container image to run; it must run `rafiki executor serve`. Omit for the daemon's configured default."},
					{Name: "launcher", Type: "string",
						Description: "Which docker launcher to create it on, by machine label or executor id. Omit when only one is in scope."},
					{Name: "workdir", Type: "string",
						Description: "Absolute working directory inside the container. Omit for the image's default."},
					{Name: "mounts", Type: "array", Items: sandboxMountSchema(),
						Description: "Directories to make visible inside the container. Each is {target, kind, host_path, volume}; kind (ro/rw/ephemeral) is required."},
					{Name: "network", Type: "string", Enum: []string{"egress", "none"},
						Description: "\"egress\" reaches the network (the default); \"none\" severs the CONTAINER's network — the agent itself still runs in the daemon, so this does not cut its own egress."},
					{Name: "read_only_rootfs", Type: "boolean",
						Description: "true to mount the container's root filesystem read-only, so only the mounts are writable."},
					{Name: "env", Type: "object",
						Description: "Environment variables for the container, as a JSON object of name to value. RAFIKI_ keys are reserved."},
					{Name: "user", Type: "string",
						Description: "uid or uid:gid the container runs as. Omit for the image's default."},
					{Name: "labels", Type: "object",
						Description: "Labels to attach, as a JSON object of name to value. rafiki/ and fundi/ keys are reserved."},
					{Name: "memory_bytes", Type: "integer",
						Description: "Memory limit in bytes (e.g. 2147483648 for 2 GiB). Omit for no explicit limit."},
					{Name: "cpus", Type: "number",
						Description: "CPU limit as a count of cores (e.g. 2 or 0.5). Omit for no explicit limit."},
					{Name: "pids_limit", Type: "integer",
						Description: "Maximum number of processes in the container. Omit for no explicit limit."},
				},
				Required: []string{"scope"}},
			{Name: "notify", Type: "string", Enum: []string{"all", "result"},
				Description: "When this agent's progress wakes you. \"all\" (default): every time it finishes a turn, plus a periodic heartbeat while it works, except a turn that ends while the agent waits on a background job it started or on an agent of its own that still has work — that wakes you only for the reasons listed under \"result\". \"result\": only when a turn ends with a result recorded (agent_result), a question the agent asked or revised in that turn, or an error, when its own budget cap is hit, or when it exits or fails; a question that stays open wakes you once, not on every later turn. Use \"result\" for a coordinator or any long-running agent you will not babysit, and tell it in its prompt to end with agent_result."},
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
		return ToolResult{}, errors.New("agent_spawn: prompt is required — a subagent with nothing to do costs a process and a model context for no work")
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
	for _, p := range params.Pins {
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
		return nil, errors.New("fork_from requires child_id — name the agent whose history to borrow")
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
