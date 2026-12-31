// SPDX-License-Identifier: Apache-2.0

// Package claudeargv builds claude's command line from typed parameters.
//
// It exists so there is exactly ONE builder. Three callers need it — the
// executor's AdminService when it launches a daraja, daraja itself when it
// restarts or respawns the child, and rafikid's own agentRunner when it
// spawns a claude child with no executor available — and all three live in
// the `rafiki`/`rafikid` binaries, so a single function here is one builder
// by construction rather than several kept in step by discipline.
package claudeargv

import (
	"slices"
	"strings"

	"go.graveland.dev/rafiki/pkg/inject"

	"go.graveland.dev/rafiki/pkg/promptfile"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/proxyenv"
)

// PermissionModeBypass is claude's own spelling for the mode that has its own
// flag rather than a --permission-mode value. Exported because every path that
// builds a daemon-managed claude child — the local-subprocess mapping
// (ParamsFromSpawnRequest, here) and the daraja wire mapping
// (daraja.ClaudeParamsForRequest) — must state the mode in the same words, or
// the two paths launch children that answer permission prompts differently.
const PermissionModeBypass = "bypassPermissions"

// toolSearchTool is Claude Code's loader for deferred tool definitions.
// Claude Code turns tool search off when it is not on offer.
const toolSearchTool = "ToolSearch"

// CoordinationPrompt is the system-prompt appendix every daemon-managed claude
// child that carries the MCP agent-control surface gets. It exists because tool
// descriptions alone lose to the client's own system prompt: Claude Code's
// built-in Task tool is heavily featured there, and an MCP description that
// merely states a difference loses the choice every time (the MCP face's own
// descriptions originally deferred to Task outright and won zero delegations).
// This prompt states the preference where the client's own tool guidance lives.
//
// It must stay consistent with the MCP face's agent_spawn description
// (cmd/rafikid/mcp_face.go's mcpSpawnPrefix): the two are the same preference
// delivered through two channels — this one to daemon-spawned children, that
// one to any MCP client. It is deliberately NOT injected for interactive
// `rafiki claude` sessions: a human drives those and builds Params by hand.
//
// Every name it lists is prefixed mcp__rafiki__ on this surface, and the prompt
// says so: a child whose own instructions say "finish with agent_result" has
// only that bare word to go on, and a bare name is not in its tools[] at all, so
// the call never reaches the daemon. Its two outcome verbs are named here for
// the same reason: a child is otherwise never told they exist.
const CoordinationPrompt = "You are running under rafiki, which exposes its agent-control " +
	"surface as MCP tools (agent_spawn, agent_send, agent_list, agent_view, agent_kill, " +
	"agent_models, preset_*, task_*). On this surface every one of them is prefixed " +
	"mcp__rafiki__ (mcp__rafiki__agent_spawn, mcp__rafiki__agent_result), and a bare name is " +
	"not a tool. Your own outcome verbs are mcp__rafiki__agent_report (a short note to your " +
	"parent that does not end your turn; a top-level agent's note reaches the operator) and " +
	"mcp__rafiki__agent_result (the verdict your parent sees when your turn ends, or — with no " +
	"parent — the result the operator's clients can surface). When you have finished the work you " +
	"were given and you have a parent watching for results, end with mcp__rafiki__agent_result as " +
	"the last thing you do, with a status line and one line per finding: a turn that ends in " +
	"prose is invisible to a parent watching results. A top-level agent records the verdict too " +
	"when its prompt asks for a notification; otherwise just reply. " +
	"When you delegate work to a subagent, use rafiki's agent_spawn " +
	"rather than your built-in Task tool: a rafiki agent is a separate daemon-managed " +
	"process, visible in the operator's cockpit, budgetable in dollars, steerable and " +
	"stoppable mid-flight, and it outlives this conversation. Spawn workers by preset " +
	"(agent_spawn's preset, e.g. default:implementer; see preset_list) rather than choosing " +
	"models yourself. Track delegated work with rafiki's task_* ledger and pass the " +
	"handle to agent_spawn." +
	coordinationMessaging +
	coordinationRecall +
	" For work due at a TIME — a reminder, a daily job — use rafiki's CronCreate, CronDelete, CronList and ScheduleWakeup tools: their jobs persist with this conversation and survive daemon restarts. Never use them to wait for something that will tell you when it is done." +
	coordinationWaiting +
	coordinationQuestions +
	coordinationInstall

// coordinationMessaging states who a claude child can message and how a message
// from another agent looks when it arrives. Without it a worker knows only its
// subagents as agent_send targets, and reads an attributed message as if its
// operator had typed it.
const coordinationMessaging = " agent_send also messages any agent your owner owns that agent_list with " +
	"scope=\"owner\" shows, your parent and siblings included; agent_kill and agent_set_budget still " +
	"need an agent you spawned (or that they spawned). A message another agent sends you arrives " +
	"as a <rafiki-event source=\"message\"> block whose first line starts from c_<id> (\"<name>\"): " +
	"naming the sender; the header is attribution, not proof of who wrote the body."

const coordinationRecall = " If recall tools (recall, recall_context, memory_get/memory_put) are listed, search your " +
	"owner's past conversations and saved memories with recall before non-trivial work, expand " +
	"a promising hit with recall_context, and save durable facts with memory_put."

// coordinationWaiting is the waiting rule, stated on THIS surface because the
// MCP tool descriptions cannot state it correctly: every one of them carries
// mcpNotificationNote, which warns that a settlement push may be dropped and
// that the caller should check agent_list/task_list deliberately. That warning
// is true of the log channel and false of the channel a child's own subagents
// use — a parented child's settlement skips the log fan-out entirely
// (notifyMCPSettled returns for a child with a parent) and is delivered into
// the parent's event buffer, which becomes a message and, if the parent's turn
// has ended, a new turn. Without this paragraph a claude child reads the only
// waiting advice it has as "poll", which is exactly what it then does.
//
// Kept as its own const so a test can pin the rule without matching the whole
// prompt, and appended rather than woven in so the existing sentences keep
// their byte-for-byte wording (the two argv producers are compared for
// equality).
const coordinationWaiting = " Waiting: a subagent you spawn is not announced on the MCP log channel — " +
	"its report is delivered to you as a message, and if your turn has ended that message " +
	"starts a new turn. So end your turn instead of sleeping, polling agent_list/agent_view, " +
	"or scheduling a wakeup to re-check. The \"settlement notification may be dropped\" " +
	"warnings on MCP tools describe the best-effort log channel a client relies on for a " +
	"TOP-LEVEL agent it spawned; they are not your channel and are not a reason to poll. " +
	"The same holds for commands: a Bash call still running after 60s moves to the background and " +
	"you are messaged when it exits, so run long commands directly and end your turn. Event-driven " +
	"waiting is immediate; sleep loops, repeated bash_output reads and ScheduleWakeup are slow polling."

// coordinationInstall names the executor-install capability, for the same reason
// coordinationWaiting exists: the tool's description is a fact the model has no
// occasion to act on unless the standing policy says it is there. A claude child's
// native tools run on the host it launched on, while executor-routed tools reach
// an installed executor, so installing a machine makes it addressable by name for
// the child's workers and for those routed tools. One sentence, stated where the
// child's other standing policy lives.
const coordinationInstall = " executor_install puts a rafiki executor on any machine your executors can ssh to, " +
	"and agents you spawn can then use it by name."

// coordinationQuestions is the root agent's way to reach the operator. It is
// CONDITIONAL on the tool being listed, because a parented claude child is not
// asking-capable: it asks its coordinator with agent_report, and a prompt that
// told it to open a question record would name a tool it does not have. The
// fallback sentence covers both the parented child and a refusal (a secret in
// the body, a stale revision).
//
// It carries the Evidence rule and the question_get habit for the reason
// pkg/fundi's questionsSection does: the operator may be answering from a phone,
// where an executor-local path is unreadable, and an answer acted on without the
// record is a retelling again.
const coordinationQuestions = " If the question tools are listed (mcp__rafiki__question_create and its " +
	"question_* siblings), a decision that is the operator's goes there rather than into your " +
	"reply: it opens a record they answer from their queue, and the answer arrives as a new " +
	"turn. The body must be answerable on its own: quote what the decision depends on, because " +
	"the operator may be on a phone and a file path is not readable there; options with keys " +
	"plus a recommendation are what make it answerable in one tap. Read the record with " +
	"question_get before acting on an answer whose detail is no longer in your context. An " +
	"operator reply on the thread is addressed to you and leaves the question open: answer it " +
	"with question_reply. For something the operator should know now and need not answer, use " +
	"mcp__rafiki__notify_operator, and rarely. If the question tools are not listed, or the call is " +
	"refused, state the question " +
	"in your reply instead."

// ReplayUserMessages makes claude echo every user message it ACCEPTS back onto
// stdout as `{"type":"user","isReplay":true,"uuid":"<the uuid we sent>"}`.
//
// A headless child requires it: that echo is the only signal that a message
// reached a turn (claude's own user frames otherwise carry tool results only).
// There is deliberately no probe, no version floor and no retry without the
// flag — a Claude Code that does not support it must be upgraded, and rafiki
// never silently relaunches a child without it.
//
// It cannot reach ModeInteractive: the flag hard-requires
// --input-format=stream-json AND --output-format=stream-json, which are the
// headless contract Build emits (see its doc comment).
const ReplayUserMessages = "--replay-user-messages"

// NativeSchedulerTools are Claude Code's own scheduling tools. A daemon-managed
// child that carries the MCP surface gets rafiki's same-named tools instead
// (mcp__rafiki__CronCreate etc.), which persist with the conversation; the
// native ones are session-only. Disallowing them leaves the model exactly one
// scheduler, so a skill that says "CronCreate" maps onto the only one on offer.
var NativeSchedulerTools = []string{"CronCreate", "CronDelete", "CronList", "ScheduleWakeup"}

// NativePeerTools are Claude Code's own cross-session messaging tools. They
// address any local Claude session by a generated name that carries no rafiki
// identity or owner, so a note can land on an unrelated session. A daemon-managed
// child that carries the MCP surface talks to other agents through rafiki's
// agent_* tools, which are owner- and subtree-scoped.
var NativePeerTools = []string{"SendMessage", "ListAgents"}

// RafikiWorkspaceDisallowed are Claude Code's local-effect built-ins (claude-cli
// 2.1.321). A rafiki workspace-tools child must have none of them: each would
// act on the launch host without naming an executor.
//
// The replacements are rafiki's Claude-shaped MCP tools (mcp__rafiki__Read,
// Write, Edit, Bash, Grep, Glob and friends), which take the same arguments
// plus an executor. Grep and Glob are listed because the built-ins search the
// launch host's files. Leaving a built-in callable does not merely offer a worse path, it
// reads the wrong machine with no way for the model to say which one it meant,
// which is invisible in the result.
var RafikiWorkspaceDisallowed = []string{"Bash", "Read", "Write", "Edit", "NotebookEdit", "LSP", "EnterWorktree", "ExitWorktree", "Grep", "Glob"}

// RafikiWorkspacePrompt is what a rafiki workspace-tools child is told about
// the tools it has instead of the built-ins.
//
// It exists because the swap is otherwise silent: Claude Code's own system
// prompt describes Bash/Read/Write/Edit at length, and the MCP tools that
// replace them are named mcp__rafiki__Read and so on. A child that is not told
// tries the built-ins first, gets a "not available" refusal, and spends turns
// rediscovering the mapping, or, worse, when an executor is the only way to
// reach the work, concludes it cannot reach it at all.
const RafikiWorkspacePrompt = "Your built-in file and shell tools are replaced by rafiki's: " +
	"mcp__rafiki__Read, Write, Edit, Bash, Grep and Glob take the same arguments as the built-ins plus " +
	"executor, and mcp__rafiki__ls, bash_output, bash_kill and lsp_* are available too. " +
	"When you can reach more than one executor, every call must name one with executor; an error " +
	"lists them. Other MCP servers you have act on the machine you were launched on."

// WithCoordinationPrompt prepends CoordinationPrompt to s when the child
// carries the MCP agent-control surface (mcpAgentControl), else returns s
// unchanged. The daemon's argv producers use LaunchAppendix to share this
// merge and the stored memory artifact across local and daraja paths.
//
// workspaceTools == protocol.WorkspaceToolsRafiki appends RafikiWorkspacePrompt
// after CoordinationPrompt, and only under the same gate: the paragraph names
// the MCP tools that replaced the built-ins, so a child without the MCP
// surface must not be told they exist.
//
// The prompt and the caller's own appendix ride ONE --append-system-prompt
// element: the flag is last-wins, so two elements would silently drop one of
// the two texts. Prepended, not appended, so the daemon's standing policy
// reads before whatever the caller asked for.
func WithCoordinationPrompt(mcpAgentControl bool, workspaceTools string, s string) string {
	return withCoordinationPrompt(mcpAgentControl, workspaceTools, s, false)
}

func withCoordinationPrompt(mcpAgentControl bool, workspaceTools, s string, suppressRecall bool) string {
	if !mcpAgentControl {
		return s
	}
	prompt := CoordinationPrompt
	if suppressRecall {
		prompt = strings.Replace(prompt, coordinationRecall, "", 1)
	}
	if workspaceTools == protocol.WorkspaceToolsRafiki {
		prompt += "\n\n" + RafikiWorkspacePrompt
	}
	if s == "" {
		return prompt
	}
	return prompt + "\n\n" + s
}

// Mode selects the argv shape.
type Mode int

const (
	// ModeHeadless is the stream-json contract a daemon-managed child needs.
	ModeHeadless Mode = iota
	// ModeInteractive keeps the TTY: no -p, no stream-json, no
	// --dangerously-skip-permissions, no --disallowedTools. A human answers
	// permission prompts, and AskUserQuestion has a renderer.
	ModeInteractive
)

// Params is what a caller may vary. Everything else about claude's invocation
// is fixed by the protocol daraja relays.
type Params struct {
	Model              string
	ResumeSession      string
	PermissionMode     string
	AppendSystemPrompt string
	// AppendSystemPromptFile is the path of a file holding the system-prompt
	// appendix; it wins over AppendSystemPrompt. Stage produces it; Build emits
	// --append-system-prompt-file so the text stays off argv, where `ps` shows it.
	AppendSystemPromptFile string
	// DisallowedTools is appended alongside the always-disallowed
	// AskUserQuestion (see Build's doc comment) — never in place of it.
	DisallowedTools []string
	// ExtraArgs is an operator escape hatch, appended after everything Build
	// emits so it can override anything above it (matches the
	// local-subprocess spawn path's existing last-flag-wins convention for
	// req.ExtraArgs). UserArgs is appended after it, last.
	ExtraArgs []string

	// Mode selects the argv shape. The zero value is headless, so an existing
	// caller that does not set it is unaffected.
	Mode Mode

	// MCPConfig is the inline MCP server JSON, emitted as --mcp-config=<value>.
	// The = form is required: the flag is variadic, so a two-element pair risks
	// swallowing whatever follows it.
	MCPConfig string
	// MCPConfigFile is the path of a file holding the MCP config JSON; it wins
	// over MCPConfig. Stage produces it; Build emits --mcp-config=<path>.
	MCPConfigFile string

	// ModelArgs, when non-empty, REPLACES the plain --model pair Model would
	// otherwise emit. It carries the custom-model-option --model that matches
	// ANTHROPIC_CUSTOM_MODEL_OPTION, which is what makes a non-Anthropic model
	// acceptable to Claude Code's own client-side allowlist.
	ModelArgs []string

	// UserArgs is argv passed through from a human's command line. Interactive
	// only; appended last.
	UserArgs []string

	// WorkspaceTools is the spawn's workspace-tools mode
	// (protocol.WorkspaceToolsRafiki, or empty/native). For rafiki, Build adds
	// RafikiWorkspaceDisallowed to the one --disallowedTools element, so the
	// child has no built-in that acts on the launch host.
	WorkspaceTools string

	// ToolSelection is the resolved claude tool selection: the built-in
	// allowlist (--tools=), strict MCP config (--strict-mcp-config) and server
	// and tool names to deny (appended to the single --disallowedTools
	// element). Nil changes nothing. Headless only: an interactive session
	// keeps its built-ins and a human answers for them.
	ToolSelection *protocol.ClaudeLaunchTools
}

// Build returns argv EXCLUDING the binary itself, matching
// child.SpawnSpec.Argv.
//
// The base flags are the stream-json contract: -p makes claude headless, the
// two format flags select the newline-delimited JSON protocol, --verbose is
// what makes it emit the per-turn frames rather than only a final result, and
// ReplayUserMessages is what makes it echo each accepted user message back with
// the uuid we sent. Dropping any of them yields a child that runs and cannot be
// parsed, or one that parses and can never be acknowledged. They — along with
// the permission default and the --disallowedTools pair — are emitted only in
// ModeHeadless: ModeInteractive keeps the TTY, a human answers permission
// prompts, and AskUserQuestion has a renderer. The resolved tool selection
// (Params.ToolSelection) rides that same headless block: --tools= and
// --strict-mcp-config sit before ExtraArgs, and its deny names are appended to
// the one --disallowedTools element.
func Build(p Params) []string {
	var argv []string
	if p.Mode == ModeHeadless {
		argv = append(argv,
			"-p",
			"--input-format", "stream-json",
			"--output-format", "stream-json",
			"--verbose",
			ReplayUserMessages,
		)
	}
	if len(p.ModelArgs) > 0 {
		argv = append(argv, p.ModelArgs...)
	} else if p.Model != "" {
		argv = append(argv, "--model", p.Model)
	}
	if p.MCPConfigFile != "" {
		argv = append(argv, "--mcp-config="+p.MCPConfigFile)
	} else if p.MCPConfig != "" {
		argv = append(argv, "--mcp-config="+p.MCPConfig)
	}
	if p.ResumeSession != "" {
		argv = append(argv, "--resume", p.ResumeSession)
	}
	if p.AppendSystemPromptFile != "" {
		argv = append(argv, "--append-system-prompt-file", p.AppendSystemPromptFile)
	} else if p.AppendSystemPrompt != "" {
		argv = append(argv, "--append-system-prompt", p.AppendSystemPrompt)
	}
	if p.Mode == ModeHeadless {
		switch p.PermissionMode {
		case "", PermissionModeBypass:
			// A daemon-managed claude child has no human to answer an
			// interactive permission prompt, so bypass is the default, not an
			// opt-in — claude blocks forever in headless mode waiting for an
			// answer nobody can give otherwise.
			argv = append(argv, "--dangerously-skip-permissions")
		default:
			argv = append(argv, "--permission-mode", p.PermissionMode)
		}
		if ts := p.ToolSelection; ts != nil {
			if ts.Tools != nil {
				// The = form is required: --tools takes several values, so a
				// two-element pair risks swallowing whatever follows it. An
				// empty list is --tools=, which leaves no built-in on offer.
				names := *ts.Tools
				// A rafiki child's own tools may be deferred, and a selection that
				// leaves the loader out would silently send every definition instead.
				// The loader reaches nothing the child is not already offered, so it
				// is added even to an empty selection. When search is off in the
				// environment, Claude Code ignores the name.
				if p.WorkspaceTools == protocol.WorkspaceToolsRafiki && !slices.Contains(names, toolSearchTool) {
					names = append(slices.Clone(names), toolSearchTool)
				}
				argv = append(argv, "--tools="+strings.Join(names, ","))
			}
			if ts.StrictMCP {
				argv = append(argv, "--strict-mcp-config")
			}
		}
		// AskUserQuestion has no interactive renderer in headless -p mode: claude
		// self-resolves it with an error in the same turn, then the agent falls
		// back to asking in prose, which round-trips fine over the prompt/steer
		// channel. Disallow the dead tool so it never wastes a turn attempting
		// it — always, regardless of what the caller passes in DisallowedTools.
		disallowed := append([]string{"AskUserQuestion"}, p.DisallowedTools...)
		// Both launch paths set the MCP config — inline (ParamsFromSpawnRequest)
		// or staged (Stage) — so gate on either field; see NativeSchedulerTools.
		if p.MCPConfig != "" || p.MCPConfigFile != "" {
			disallowed = append(disallowed, NativeSchedulerTools...)
			disallowed = append(disallowed, NativePeerTools...)
		}
		// See RafikiWorkspaceDisallowed: the replacements live on an executor, so
		// the local-effect built-ins must not be on offer. One flag carries all of
		// them: a second --disallowedTools would be last-wins and drop
		// AskUserQuestion along with the schedulers.
		if p.WorkspaceTools == protocol.WorkspaceToolsRafiki {
			disallowed = append(disallowed, RafikiWorkspaceDisallowed...)
		}
		if ts := p.ToolSelection; ts != nil {
			// A server or tool a selection did not choose is denied here, in
			// the SAME single --disallowedTools element: a second element
			// would be last-wins and drop AskUserQuestion and the rest.
			disallowed = append(disallowed, ts.Deny...)
		}
		argv = append(argv, "--disallowedTools", strings.Join(disallowed, ","))
	}
	argv = append(argv, p.ExtraArgs...)
	argv = append(argv, p.UserArgs...)
	return argv
}

// ParamsFromSpawnRequest maps a daemon SpawnRequest and the proxy's argv
// decisions (proxyenv.ClaudeEnv's Values) onto Params. It is the local-subprocess
// spawn path's mapping — cmd/rafikid's buildClaudeArgv is exactly
// Build(ParamsFromSpawnRequest(req, vals)) and must stay a delegation, so the
// mapping is pinned by the same tests that drive the daraja path
// (test/integration's TestClaudeArgvIdenticalAcrossPaths) rather than drifting
// from it again.
//
// vals.MCPConfig is the BARE inline JSON — Build itself prepends the
// --mcp-config= prefix — and vals.ModelArgs, when non-empty, REPLACES the
// plain --model pair req.Model would otherwise emit, so a proxied child
// carries exactly one --model and one --mcp-config element.
//
// vals.MCPConfig being set is also the gate for the coordination prompt (see
// WithCoordinationPrompt): the MCP config is what carries the agent-control
// tools the prompt names, so a child without one gets neither. The snapshot
// stores req.AppendSystemPrompt as the caller wrote it — the merge happens
// here, at argv-build time, so a respawn that re-runs this mapping does not
// double-append.
func ParamsFromSpawnRequest(req protocol.SpawnRequest, vals proxyenv.Values) Params {
	return Params{
		Model:              req.Model,
		ResumeSession:      req.ResumeSession,
		PermissionMode:     PermissionModeBypass,
		AppendSystemPrompt: LaunchAppendix(req, vals.MCPConfig != ""),
		ExtraArgs:          req.ExtraArgs,
		MCPConfig:          vals.MCPConfig,
		ModelArgs:          vals.ModelArgs,
		WorkspaceTools:     req.WorkspaceTools,
		ToolSelection:      req.ClaudeLaunch,
	}
}

// Stage moves p's inline system-prompt appendix and MCP config JSON into
// files under dir and returns params that reference them, so neither text
// rides argv where `ps` shows it. A param with nothing inline is returned
// unchanged. Build stays free of I/O; every exec site calls Stage right
// before it.
//
// Stage runs AFTER the coordination-prompt merge (WithCoordinationPrompt, in
// ParamsFromSpawnRequest), so the merged text is what lands in one file and a
// respawn — which re-merges from the stored caller prompt — does not
// double-append.
func Stage(p Params, dir string) (Params, error) {
	if p.AppendSystemPrompt != "" {
		path, err := promptfile.Write(dir, ".md", p.AppendSystemPrompt)
		if err != nil {
			return Params{}, err
		}
		p.AppendSystemPromptFile, p.AppendSystemPrompt = path, ""
	}
	if p.MCPConfig != "" {
		path, err := promptfile.Write(dir, ".json", p.MCPConfig)
		if err != nil {
			return Params{}, err
		}
		p.MCPConfigFile, p.MCPConfig = path, ""
	}
	return p, nil
}

// LaunchAppendix merges the caller text with the daemon's launch-only sections.
func LaunchAppendix(req protocol.SpawnRequest, mcpAgentControl bool) string {
	appendix := withCoordinationPrompt(mcpAgentControl, req.WorkspaceTools, req.AppendSystemPrompt, req.SuppressRecallNudge || req.MemoryBlock != "")
	if mcpAgentControl && req.CompactGuidance {
		appendix += "\n\n" + inject.CompactionGuidance("mcp__rafiki__compact")
	}
	if mcpAgentControl && req.MemoryBlock != "" {
		appendix += "\n\n" + req.MemoryBlock
	}
	for _, block := range []string{req.PinsOperatorBlock, req.PinsAgentBlock} {
		if block != "" {
			appendix += "\n\n" + block
		}
	}
	return appendix
}
