# Agents and subagents

The control plane is Connect (`proto/rafiki/v1/control.proto`): one unix
socket (`<RuntimeDir>/controller.sock`) locally, one optional TLS listener
remotely — the same RPC surface either way, and the one plane the CLI, the
cockpit, the Python SDK and spawned children all speak. A profile with a
token presents it as the bearer credential; owner-scoped state (presets
above all) resolves against the connection's owner. A token-less profile
stays anonymous on the local socket (local trust), and a token that no
longer resolves is refused (`unauthenticated`) with the same recovery:
delete the profile's token file, run `rafiki login` ([authentication](authentication.md), when the daemon
has SSO configured), or mint a replacement for the existing user with
`rafikid user token mint <name>` on the daemon host — it opens the database
directly, so it works when nothing can authenticate. What the daemon adds
beyond hosting a process is a
**native agent runtime**: the `fundi` child kind drives the Anthropic API
through `pkg/llm`/`pkg/agentloop` directly.

| Child kind | Backend |
|---|---|
| `fundi` (default) | native loop over `pkg/agentloop` — in-band abort, per-turn token and cost accounting |
| `claude` | Claude Code |
| `script` | a saved pymodule run as the child's process (script children, below) |

The kinds have **different model universes**, and `--model` completion is
scoped to the one you picked: `fundi` takes concrete Anthropic ids,
`anthropic/<tier>-latest` names (`anthropic/opus-latest`), OpenRouter slash
ids, and a Responses-kind operator provider's `<provider>/gpt-<tier>-latest`
(`gpt/gpt-terra-latest`); a script child takes no model at all. Your own model
aliases (`rafiki models alias`, see
[the proxy guide](proxy.md#model-aliases)) are offered wherever their target
is eligible — an Anthropic-target alias in either kind, an OpenRouter-target
one in `fundi` — and a slash-free `--model` that names no alias is refused.
`fundi` needs
`ANTHROPIC_API_KEY` in the **daemon-visible** environment (unconditionally),
plus `OPENROUTER_API_KEY` for any non-`anthropic/` model — both reach a
spawned child from the caller's shell via `rafiki create --forward-env`, on
by default.

## Script children

A `script` child is a child whose brain is a saved pymodule process instead
of an LLM — a workflow driver, not a worker. It gets everything a child
already has: an id, lineage (its spawns are its children), labels, a
budget/depth/`max_children` grant that bounds its whole subtree, an inbox,
`agent_list`/cockpit presence, `agent_kill`, and `logs`/`tail` over
its stdout and stderr.

Spawn it with kind `script` and a spec naming the pymodule — `rafiki
create -d --kind script --pymodule <repo>:<script> [-- args]`, Connect
`Spawn` with `script{repo, script, modules, args}`, or (from an agent) the
`pymodule_start` tool. `repo: "local"` runs one of the spawning owner's own
saved modules. The fundi/claude-only fields (model, tools, skills, MCP,
prompts, sessions) are refused on the spawn, and a script child cannot be
resumed: its exit IS its result.

The child's name defaults to the script's name on both entry points.
`pymodule_start` is gated on the MCP face exactly like `pymodule_run` (a
child with a live executor binding; the human uses `rafiki create`), and a
fundi child gets it from its registry whenever it has a spawner. The CLI
never sends a profile default or remembered model to a script spawn — a
script child has no model — and on a daemon with no executor pool its
executor pre-flight is tolerated rather than fatal, since the local fallback
hosts the child.

Its only channel to the daemon is a per-child unix socket, reached through
the `RAFIKI_CHILD_CONNECT` environment variable. The socket is the
credential — the process never holds a token, and whatever it sends arrives
at the daemon as itself, bounded on Connect like any other per-child
credential — its subtree for acts, its owner for reads. The socket proxies the daemon's WHOLE proxy face, request path
preserved — not just the Connect route — so the injected child credential
authorizes Connect verbs AND LLM-face calls, every request attributed to the
child and its owner; any inbound `Authorization`/`X-Rafiki-*` header is
stripped first, so a caller cannot smuggle a stronger identity past the
injection. The process environment is the daemon's full environment minus
every `RAFIKI_*`/`ANTHROPIC_*`/`OPENROUTER_*` variable, so no daemon
credential leaks into a process the operator did not give them to.

Exit 0 settles the child `done`, anything else `failed`; the parent's settle
notification carries the child's `SetResult` payload (or the last 4 KiB of
its stderr when it never set one). A locally hosted script dies with its
daemon; recovery settles it `failed` with the reason "daemon restarted"
rather than leaving it running-with-no-process. Progress reports from a
script into its parent's event buffer coalesce like any subagent fragment,
and the buffer does not busy-defer them for a RUNNING script child — a
script has no turns to corrupt, so a coordinating script waiting on its
`Receive` stream hears its workers' settles after the debounce, not after
the 60s `RAFIKI_EVENTBUF_MAX_WAIT_MS` ceiling.

Killing a script child signals its process group: the script's own
subprocesses die with it. Its daemon-managed descendants (children it
spawned through its socket) are NOT swept — the same boundary every kind
has — so they keep running, keep their budget fence, and can be killed by
name.

A script child's output is published to its durable event log as coalesced
`script_output` events (4 KiB/250 ms, whole lines — see
`docs/reference/control-protocol.md` for the coalescing contract), which is
what `rafiki logs`/`rafiki tail` and the cockpit replay — the record lives on
the daemon, so watching works against a remote daemon, not just a local one.
From spawn to exit the child's status is `running` (the rail's ▶ glyph;
output never moves it — a script has no turns, so the idle/streaming
machinery never applies), and its `cost_usd` is its SUBTREE's spend: the
script drives no LLM turns of its own, but the children it spawned do, and
client-side totals (`rafiki list`'s TOTAL, the cockpit rail) stop descending
at a script node so the subtree is never counted twice.

**Where scripts run.** When an executor pool is configured and one of its
executors was started with `--launch script`, the child is hosted ON that
executor under daraja: the executor resolves the pymodule from its own synced
cache (so repo checkouts and requirements venvs work, exactly like
`pymodule_run` there), serves the child's per-child socket against the
daemon's face over the same TLS the executor itself dials with, and never
respawns a script — its exit is its result. `--launch script` implies the
owner's pymodule corpus sync and repo refreshes on that executor
(`--pymodules-sync=false` / `--repo-sync=false` refuse them
explicitly). With no script-capable executor, the daemon hosts the child
locally (the owner's own saved modules only; no git repos, no venvs).

## The agent inbox

The daemon fans out events to subscribers and lets them replay retained
rows of `conversations.event_log` from a cursor. For conversational children,
old events expire. Close prunes at most one page, and the sweep, scheduled at
startup and every 24 hours thereafter, reduces
the closed log to the highest ordinal, latest `turn_end` or
`compaction_boundary`, and latest `child_closed` when present. A sweep that
runs out of time resumes at its saved position, even after restart. The conversation
transcript is separate. Scripts keep their full event log because it records
their output, but CLI history and logs cannot open a closed script by child ID.

`conversations.agent_inbox` is
**consume-once-into-a-turn** for exactly one consumer, the agent itself:
every message destined for it — a prompt, an abort, a coalesced subagent
digest — is persisted before it's acknowledged, and retired only once the
agent confirms it entered a turn. A daemon restart between accepting and
delivering a message replays it rather than losing it, unless the child has
been closed. Startup and periodic inbox cleanup terminalize undelivered
messages for this daemon's closed children so their bodies can age out.

## Close protection

Closing an agent is final: it cannot be resumed afterwards. An agent that you
stop and resume as a matter of course can be protected from it, with `l` in the
cockpit's rail or Shift-Command-P in the Mac app. The protection is the label
`rafiki/close-protection`, and only an operator can set or clear it.

A protected agent can still be stopped and resumed. `rafiki close` and the
cockpit's `x` refuse it, and stop nothing first. `rafiki close --all-exited`, the
cockpit's `X` and a close that takes subagents along leave it alone and say so.
Clear the protection to close it. Switching an agent's model keeps the
protection on the agent that continues the conversation. A fork an agent makes
itself is not protected.

## Subagents

An agent can spawn and steer its own descendants, regardless of its own
kind — `fundi` and `--kind claude` both get this surface (a `claude` agent
reaches it through the injected MCP agent-control tools described under
[Running locally](development.md#running-locally) below), and `kind` on a spawn picks the
child's runtime independently of the parent's, so the two mix freely in one
tree:

| Tool | Purpose |
|---|---|
| `agent_spawn` | start a subagent (`kind: fundi\|claude`); returns a handle immediately, does not block. `fork_from` or `from_tag` starts it from a point in another agent's history, by reference |
| `agent_list` | your subtree: id, name, model, status, assigned task; `scope="owner"` also lists every other agent your owner owns, marked outside your subtree (readable and messageable, not manageable). One page is at most 50 agents (`status=` narrows it): a longer list keeps the first 50 and appends an exact "N more agents not shown" trailer, for every caller including an admin's whole-daemon list (a non-admin user lists only its own agents) |
| `agent_view` | a readable agent's transcript — your subtree's, or another agent your owner owns: the newest entries, or a page (`before=`/`after=`), one entry in full (`entry=`), or a search (`find=`) by the cursors its markers print. Reads LIVE agents only; a closed agent's conversation is read with `conversation_export` instead |
| `agent_send` | message any agent you can read except yourself: give a worker more work or a correction, or coordinate with a peer (see Agent messages) |
| `agent_route` | steer a descendant's provider routing — `prefer`/`sort`/`quant`; `only` is operator-only |
| `agent_kill` | stop a descendant and everything below it |
| `agent_models` | the models you may spawn on |
| `agent_tag` | create a named, scoped handle others in its scope may fork from, or move one by `tag_id` + `expect_node_id` |
| `agent_untag` | tombstone a tag you created, or one of your descendants created |
| `agent_tags` | the tags you can see, in resolution order (your own lineage, then your ancestors', then tree, then owner, then tags rooted at your descendants) |

Reads and agent messages widen to your owner while acts stay on your tree:
`agent_list`, `agent_view` and a fundi or claude agent's `agent_send` admit any
agent your owner owns (your own subtree, or a sibling tree's; `agent_send`
excludes yourself), while `agent_spawn`, `agent_kill`, `agent_route` and
`agent_set_budget` reach only your own descendants; either ceiling can be
changed after spawn (see Limits). The checks read stored
state from `childstore`, never a tool argument, since arguments come
from a model that can be prompt-injected; a foreign owner, an unknown id and an
agent with no owner all get the one identical refusal. A non-admin user on
the MCP face is scoped the same way to its own agents: `agent_list` shows only
them, and `agent_view`, `agent_send`, `agent_kill`, `agent_set_budget` and
`agent_route` refuse a foreign, unknown or unowned id identically; an admin
addresses the whole daemon. Completion is a
**signal**: `agent_spawn` returns as soon as
the child is registered, and settlement lands as one coalesced digest per
parent turn regardless of how many descendants finished together. Background
jobs (`bash_start`, and a `bash` command moved to a job after 60s)
settle the same way. That is why both runtimes' prompts tell a coordinator to
end its turn instead of polling — fundi's `## Waiting` section and
`claudeargv.CoordinationPrompt`'s waiting paragraph: a turn held open by
`sleep` cannot receive the settlement until it ends. The MCP log channel is a
different channel and no substitute: it carries a *top-level* child's
settlement to its owner's sessions, is dropped unless the client negotiated
`logging/setLevel`, and never carries a worker's own children.

### Agent messages

`agent_send` from a `fundi` or `claude` agent messages any agent you can read
other than yourself: a descendant, your parent, a sibling, or an agent in
another tree with the same non-empty owner. `agent_list` with
`scope="owner"` shows what you can read. An unreadable target gets the same
refusal whether it is unknown, foreign or ownerless, so a sender cannot probe
for an agent it may not read. A send never resumes an exited agent, and
messaging an agent grants no authority to kill, route or budget it.

Use `agent_report` for non-blocking status or a question to your own
spawner, and `agent_result` for the verdict it reads when your turn ends. A
TOP-LEVEL agent has no parent: it still has `agent_result`, but there the
verdict is optional — published to its own event log for operator clients (the
TUI shows it as a `✓ result` block, API consumers may use it as a
notification) — and ending the turn with a normal reply already ends the turn;
it is not a wake-up for anyone. A
question for the OPERATOR is different: a top-level agent asks it with
`question_create`, and `agent_report kind=question` from a top-level agent is
refused (there is no parent to carry it). Use `agent_send` to give a worker
more context or a correction, or to coordinate directly with another readable
agent, for example two coordinators working in one checkout warning each
other.

The message arrives as a `STEER` whose text is an injected `message` block:
`from c_<id> ("<name>"): <text>`, or `from c_<id>: <text>` for an unnamed
sender, with the daemon putting your stored id first and quoting and escaping
your display name. Continuation lines of the body are indented two spaces;
the body is otherwise unescaped. The header is advisory attribution, not
authentication: a body can contain text that looks like another sender's
line, so neither a model nor a program may treat it as proof of origin. A
running fundi turn receives the message inside the turn, an idle fundi agent
starts a new turn, and a claude agent handles the timing itself.

Agents cannot send `ABORT` (an agent stops a worker with `agent_kill`, within
its subtree), cannot run slash commands through a message (the wrapped text
is never a command), and cannot run `where=child` steps, even against their
own descendants: steps run in your own workspace, `where=sender`, which is
also the default for an agent. An agent may send steps alone; the rendered
step output becomes the message. A Claude Code Task subagent's row cannot be
messaged; address its parent. On Connect, `PROMPT` and `STEER` from an agent
credential both become `STEER`, and `SendResponse.effective_mode` reports it.
User and UDS sends stay plain and keep their mode, as do a script child's
sends, which reach its descendants only. Any other sender is refused ("sender
is not a registered agent or script").

**Script receivers.** An agent's message to a script child arrives through
`Receive` wrapped and as `STEER`, one message per row and immediately, even
when the sender asked for `PROMPT`. Any readable same-owner agent can send it,
not only the script's parent. `Receive` carries no authenticated sender, so a
script must not act on the header or the mode as authority.

**Wake limit.** A message from an agent that is not a live ancestor of a fundi
or claude target is a durable inbox row the moment `agent_send` returns, then
debounced: a 2 s quiet window with a 10 s ceiling, after which the batch is
delivered in acceptance order, nothing replaced or truncated (a batch too
large for one frame goes in several). It is delivered only while the target
is idle or mid-turn; compaction and other non-turn statuses hold it. Each (sender, target) pair has a token bucket with a burst of 3,
refilled one per minute; a batch delivered while the target is mid-turn is
free, one delivered to an idle target costs each sender in it one token, and
a sender with none is held until a token refills or the target starts a turn
for another reason. Held messages survive a daemon restart; timers and
tokens do not. User and UDS sends, scripts (as sender or target) and an
ancestor messaging its own live descendant are exempt. A target live on
another daemon, or one closed or moved to another daemon while the message is
being accepted, is refused `Unavailable`. The rule is approximate, because it
reads the target's recorded status rather than proving which input started a
turn. See [Agent messages](../reference/control-protocol.md#agent-messages).

**Spend.** A message can wake an idle agent in another tree of the same
owner. The turn it buys counts against the recipient's lineage, not the
sender's budget, and the target's budget is checked when the message is
sent: an over-budget target refuses it. A `claude` agent has no other peer
channel, since Claude Code's own `SendMessage`/`ListAgents` are disallowed for
MCP-carrying children (`claudeargv.NativePeerTools`).

### Scheduling

Four tools let an agent run a prompt later — once or on a recurring schedule —
bound to the calling child, on the same agent-control surface as the verbs
above: native tools for a `fundi` child, and `mcp__rafiki__CronCreate` etc. for
a `claude` child over the injected MCP face.

| Tool | Purpose |
|---|---|
| `CronCreate` | schedule a prompt on a 5-field cron expression, evaluated in the owner's zone; `recurring: false` for a one-shot; returns a job id |
| `CronDelete` | cancel a job by id |
| `CronList` | your own pending jobs |
| `ScheduleWakeup` | wake yourself later (delay clamped to 5–60 min); `stop: true` cancels it |

A job survives daemon restarts, fires into the child's inbox queue whether or
not the child is busy, never expires, and is held while the agent tree is over
budget. See `docs/reference/agent-schedules.md` for the full contract.

### Quiet coordinators

By default a child's spawner is woken by every settle and by periodic
heartbeats while the child works. A coordinator that runs for hours and is
not being watched pays a turn for each one. Spawn it with `notify: "result"`
(`rafiki create --notify result`, `SpawnRequest.notify`) and the spawner is
woken only when something needs it:

- the turn ended with a result recorded (`agent_result`);
- the agent asked or revised a question since its last settle. This clause is
  about a TOP-LEVEL agent, whose spawner is an MCP session: it asks with
  `question_create`, and a question that stays open wakes that session once, not
  on every later turn. A child with a parent is never asking-capable and has no
  question tools; it asks its coordinator with `agent_report kind=question`,
  which reaches the coordinator as a message whatever its `notify` policy;
- the turn failed;
- the child's own budget cap is breached;
- the child exited or failed, including after a daemon restart.

A plain turn-end settle and the heartbeats are dropped. Under EITHER policy, a
turn that ends while the child is waiting on a background job it started, or on
a child of its own that still has work, wakes the spawner only on the same
conditions as `result`: it is waiting, not settled, and the job's exit message
or the child's settle starts its next turn. A child of its own counts, under
either policy, while it is working or itself waiting this way, unless it is
budget-halted. If the last such child stops without waking it, the notice that
was held back is sent then. The
coordinator must therefore end its work with `agent_result` (or ask the
operator with `question_create`; a top-level `agent_report kind=question` is
refused): an ending with neither wakes nobody, and a quiet agent that went idle
without a result looks stalled, so check `agent_list` and `agent_view` before
assuming it hung. The policy is set at spawn and not
inherited (changed afterwards only by the operator's `rafiki settings` /
`SetSettings`): workers under a quiet coordinator stay on the default `all` so
their settles still wake that coordinator. Budget, executor and job
notifications go to the agents they concern whatever the policy, and the
displayed state is unchanged: a launcher of a quiet child still shows
`waiting` on `children`.

`rafiki settings --context-warning` sets a child's own context warning level:
`default` restores the adaptive default, or a fraction of the model window from
0.3 to 0.9 warns the child at that fill level, and again after each further 10%
of the window until it compacts. Like the other operator edits,
an omitted flag leaves the level unchanged, a change sends no notice, and it
takes effect on resume for an exited child.

### Claude Code's own subagents

A `--kind claude` agent still has its native `Task` tool available, and
rafiki's tool descriptions and injected coordination prompt steer it toward
`agent_spawn` instead — but when it uses `Task` anyway (or when a plain
`rafiki claude` session does), rafiki still makes the result observable: each
native subagent thread is detected from the underlying Claude Code protocol
traffic and captured as its own conversation, with its own rail row in the
cockpit and its own cost attribution, rather than disappearing into one
opaque parent turn. The thread is also a real `conversations.child` row (marked
`rafiki/native-subagent`, with a NULL pid), so it survives a daemon restart and
keeps its place in its parent's lineage; it exits when its parent's process
exits (including after a crash, when the next daemon ends it as it recovers the
parent) and is closed with its parent, and `kill`/`send`/`resume` address the
parent, not the thread (`invalid_argument`, reason `native_subagent`). A closed
thread stays closed: its id is deterministic, so the same thread speaking again
under a still-running parent is refused rather than rematerialized. A helper
Claude Code spawns internally for a single tool call (its WebFetch/WebSearch
summarizers) is captured too but not shown as an agent row — its cost still
rolls up into its parent's total.

### Where a subagent runs

`agent_spawn` takes `executor` (a machine name or id from your own executor
set, or a label selector over it, e.g. `os=linux`), `executors` and `workspace`
(`ephemeral`/`pinned`, see [workspace lifecycle](executors.md#workspace-lifecycle)).
Neither creates an isolated checkout; every workspace on an executor shares its
root, and isolation is `cwd`: a coordinator wanting an isolated worker creates
a git worktree and passes it.

`executors` is the child's executor set, in the tool's own words:

> Executors this agent may address, by machine name or id, chosen from your own set (see executor_list). With one, its tools need no executor argument; with more than one, every workspace tool call must name one. ["all"] is available only when your own set is all. Omit to give it your home executor.

A selector in `executor` is placement: it is matched once against your set and
the matching executors are frozen into the child's set, and one that matches
nothing in your set refuses the spawn. `pymodule_start` takes the same
`executors` parameter, and `rafiki create --executors` and the Python SDK's
`spawn(executors=[...])` set it from outside. A preset's `executor` is a
placement input, not a limit on descendants. The full model, including how the
set changes when executors are installed, removed or enrolled, is in
[what an agent can address](executors.md#what-an-agent-can-address). The worker
is told where it landed (machine, isolation, workspace mode, roots) in its own
system prompt.

The executor set prevents mistakes, not access. **MCP bypasses it entirely**
(any agent may use any MCP tool, regardless of its executor set), and **a native
executor grants everything its user can reach**, including your other machines
over ssh. The only isolation is a sandbox that carries none of your
credentials.

### Limits

Three independent ceilings, enforced by the daemon against stored state —
never against a value in the request asking for them.

| Limit | Set with | Default | Bounded by |
|---|---|---|---|
| **depth** | `--max-depth`, `agent_spawn(max_depth=…)` | `1` | `RAFIKI_MAX_DEPTH` (default `3`) |
| **cost** | `--max-cost`, `agent_spawn(max_cost=…)` | unlimited | the parent's remaining budget |
| **concurrency** | `--max-children`, `agent_spawn(max_children=…)`, changed later with `agent_set_budget(max_children=…)` or `rafiki budget set <id> --max-children N` | `10` | not bounded |

Depth is granted locally per hop (a coordinator granting `1` means its
workers grant `0`) but bounded absolutely by `RAFIKI_MAX_DEPTH` regardless of
what any parent granted. Cost decrements across the whole subtree; a child
may be granted at most its parent's remainder, and unset means unlimited —
fine for a top-level interactive agent, wrong for a coordinator. A budget hit
mid-flight is not a kill: unfinished tasks go `blocked`, live agents are
steered once, and raising the budget resumes the work. Budget checks fail
closed — if a budgeted agent's spend can't be read, the spawn is refused.

Both ceilings can be changed after spawn: `agent_set_budget(max_cost=…,
max_children=…)` from an agent, or `rafiki budget set <id> <amount>` and
`rafiki budget set <id> --max-children N` from a shell. The TUI budget modal
edits both. Each field is optional and an omitted one is left unchanged;
`max_cost` 0 means unlimited and `max_children` 0 means the agent may not
spawn. Lowering `max_children` below the live count kills nothing: the next
spawn under it is refused `at_capacity`.

### Presets

A preset is a named seat — model, tools, system prompt and budget — that an
agent spawn starts from. By convention a preset is named `<group>:<role>`
(`default:implementer`, `default:reviewer`); every preset in one group is a
seat in the same fleet. `rafiki preset list|get|put|delete` manages them;
`rafiki preset put NAME -f spec.json` saves the spec (append-only — each save
is a new version, a delete stamps every live version, `get NAME --history`
reads them back). The JSON fields: `description, kind, provider, model,
thinking, executor, labels, tools, skills, mcp_servers, claude_mcp_servers,
claude_tools, context_files, system_prompt, append_system_prompt, max_cost,
max_depth, max_children, workspace_tools`.
`tools`/`skills`/`mcp_servers` are tri-state: omitted = the kind's default
(everything), `[]` = none, a list = exactly those. `claude_mcp_servers` and
`claude_tools` are tri-state too, but omitted means not stated rather than
everything: the spawn resolves the default, which is no claude MCP servers for
a subagent and `claude_docs` for a top-level child, and the built-ins `Skill`,
`WebSearch`, `WebFetch` and `TaskStop` (the built-in file and shell tools join
them in native workspace mode); `[]` = none, a list = exactly those.

Agents spawn by `agent_spawn`'s `preset` argument. Spawn-time fields may
override `model`/`thinking`/budgets, append to the system prompt, and only
narrow `tools`/`skills`/`mcp_servers`/`context_files` — a preset's allowlist
never widens, and its system prompt is never replaced. A claude-kind preset
accepts only `model`, `provider`, `append_system_prompt`, `executor`,
`labels`, `mcp_servers`, `claude_mcp_servers`, `claude_tools`, `workspace_tools`
and budgets; `workspace_tools` pins
whether the child uses Claude Code's built-in file and shell tools or rafiki's
executor-routed ones (`--workspace-tools` on `rafiki create` and `rafiki preset
put`, see [agent-cli.md](../agent-cli.md)).

A claude child that names no `workspace_tools` gets rafiki's executor-routed
tools wherever the daemon can serve them — an executor pool to route to and an
MCP face for the child — and Claude Code's own built-ins only where it cannot.
So a developer's laptop, which hosts claude children itself, is unchanged,
while a daemon with executors stops asking a worker's `Read`/`Bash` to act on
whatever machine happened to launch it. Pinning `native` in a preset keeps the
built-ins on every daemon; the resolved mode is on the child
(`workspace_tools` in `rafiki list -J`), so it is never a guess afterwards.

### Claude Code's own tools

A claude child also loads Claude Code's own MCP servers and built-in tools,
and rafiki narrows them per child. `claude_mcp_servers` names Claude Code's
own servers, each entry a server (`linear`) or one of its tools
(`linear/get_issue`); `claude_tools` names Claude Code's built-in tools
(`Read`, `Bash`, `WebSearch`). Both are tri-state: unset resolves the default
below, `[]` means none, and `all` keeps everything Claude Code would load.

What loads by default: a top-level child gets the `claude_docs` server and the
built-in tools `Skill`, `WebSearch`, `WebFetch` and `TaskStop` (Claude Code's
built-in file and shell tools join them in native workspace mode); a subagent
gets no Claude Code MCP server and the same built-in tools. An agent that
makes artifacts needs `claude_docs` in `claude_mcp_servers`: Claude Docs
connector calls are how a claude child creates them.

Add a server for one agent with `rafiki create --claude-mcp-servers` (or
`rafiki settings <id>` for a live one), and for a preset's seats in the preset
file's `claude_mcp_servers`/`claude_tools` or with `rafiki preset put
--claude-mcp-servers`/`--claude-tools`:

```
rafiki create --kind claude --claude-mcp-servers claude_docs,linear
rafiki settings <id> --claude-tools none
rafiki preset put claude:implementer -f seat.json --claude-mcp-servers all
```

In the cockpit, the spawn form's **Claude's own tools** row shows what an agent
with the form's values would get (`Default: claude_docs, 4 built-in`,
`Preset: linear, all built-in`, or a choice of your own with no prefix) and
opens the checklist to change it; only a list that differs from what the
daemon would choose without it rides the spawn, so an untouched row, or a list
returned to that choice, lets the preset or the default decide. `rafiki create -i` with
`--claude-mcp-servers` or `--claude-tools` prefills that row with what the
flags named, and without `-i` those flags spawn directly (see
[Cockpit](cockpit.md)).

`mcp_servers` is a different setting: it selects the MCP servers rafiki
provides to the child (your definitions and the daemon's central entries,
reached through the `/mcp/s/<name>` gateway, see [MCP servers and
OAuth](#mcp-servers-and-oauth)), never the ones Claude Code loads itself.

`extra_args` is appended after the selection's flags: `--tools` or
`--strict-mcp-config` there wins, so editing `claude_mcp_servers` or
`claude_tools` on that child is refused naming the flag, and `--disallowedTools`
there replaces the resolved server deny list (the launch warns about it). See
[Claude Code's own tools](claude-code.md#claude-codes-own-tools).

### Changing an agent's tools

A fundi agent's built-in tools, MCP servers and skills can be changed after it
started, without restarting it. The operator-only `rafiki settings <id>` flags
`--tools`, `--mcp-servers` and `--skills` each take a comma list, `all` or
`none`; when every entry starts with `+` or `-`, the value edits the current
list instead of replacing it:

```
rafiki settings worker --mcp-servers +linear
rafiki settings worker --mcp-servers +linear/get_issue,+linear/list_issues
rafiki settings worker --mcp-servers -linear
rafiki settings worker --list-tools --refresh
```

With additive entries, `+x` adds an entry the current list does not cover yet,
`-x` removes one (from `all`, the list first becomes every available name), and
a whole server or tool name reaches its `server/tool` entries: `-linear` also
removes `linear/...`, while `-linear/get_issue` from a whole `linear` leaves one
entry per other tool and needs that server's tool list (the error says to run
`--list-tools --refresh`). A glob in the current list that covers a removed
name is replaced by the available names it matches, and removing a name that is
not in the list is an error. A change that leaves the list as it was sends
nothing for it and prints `unchanged`. `--list-tools` shows every built-in tool,
MCP server (with its tools) and skill the agent could have, whether each is on,
and the estimated token size of its definition (`?` for a skill, and for a
server whose tools are not known yet). `tools` and `skills` are refused
for claude and script agents; `mcp_servers` also applies to a claude agent, which
reaches rafiki's servers through the daemon's gateway and restarts on the same
session once idle to apply the change (one uncached read, see [MCP
servers](mcp.md#claude-agents)). An edit is refused while `extra_args` carries a
flag for the same choice (`--tools`/`--no-builtin-tools`,
`--mcp-servers`/`--no-mcp`/`--mcp-config`, `--skills`/`--no-skills`).

An edit applies when the agent's current turn ends, or at once if it is idle.
It never wakes the agent, and it never changes the tool list a request is sent
with: the added tools reach the model as one message (`TOOLS CHANGED by the
operator.`, a rafiki event of kind `tools`), so the prompt cache survives. Every
fundi agent that has any tool also has one small tool, `call_tool`: added tools
are called through it by their exact name with their schema checked, and the
call is turned into the real tool call before the agent loop sees it. A listed
tool that was removed and added back is announced as available again, without
its definition, and is called normally. An agent spawned with no tools at all
gets no `call_tool`; its first edit changes the request's tool list, which costs
one uncached read.

A removed tool stops being callable at once: its definition stays listed, and a
call answers that the operator removed it. Its definition keeps using context
until the next rebuild, which builds the listed tools from the selection last
applied: `/clear`, compaction or a resume. A tool call or background job that is
already running is not stopped. Several edits during one turn become one
message, and an edit put back before the turn ends does nothing. An added MCP
server that cannot be reached and has no saved tool list is left out with a
warning and tried again at the next rebuild.

An operator's `mcp_servers` edit replaces the agent's whole set, including
limits that came from its preset or parent. Agents it spawns later inherit the
new set and can only narrow it; agents already spawned keep what they have. A
person's fork, model switch or compacting fork copies the edited lists to the
new agent; a fork or spawn an agent makes does not, because an agent may not
widen its own tools: it gets MCP servers from its parent chain and tools and
skills from its preset.

## Context breakdown

`rafiki context <id|name>` prints what the agent's last completed request
carried: the overhead sent before any conversation (tool schemas grouped by
MCP server or `built-in`, the system prompt, the skills listing, instruction
files) and the conversation itself (messages, thinking, tool calls and
results, images, the last compaction's summary). Each group shows its count,
estimated tokens and share of the prompt; `--items` lists each group's tools,
skills or files as indented rows, and `-j`/`-J` print the response as JSON.
Below the table, a `Largest items` section lists the conversation's largest
single blocks by their transcript ordinal (`#392`), label, bytes and estimated
tokens; it is omitted when the daemon reports none. Above the table it prints
the prompt's size and share of the window
(`Context: 310k of 1000k tokens (31%)`), the free space left when both are
known (`Free  ~690k`), and the prompt size at which the daemon's context
warning fires (`Warning at 500k (50%)`); the last two are omitted when the
window or the warning is unknown. Token counts are estimates, as of the last
request, shared out from the provider's reported prompt size.

In the cockpit, pressing `c` opens the same breakdown for the selected agent,
including the largest single items by transcript ordinal.

Two warnings can appear in the breakdown (the line `rafiki context` prints
below its table, and the top of the cockpit view) and as a marker on the
agent's row in the cockpit rail:

- **Large**, when the overhead is over a fraction of the model's context
  window: `overhead is 27% of the context window (270k tokens)`.
- **Grew**, when an overhead group grew by at least 25% and at least 20,000
  bytes from its baseline in the same conversation (or, for a claude agent,
  the previous launch with the same owner, machine and tool settings):
  `linear grew from 40k to 145k tokens (+120 tools)`.

When both apply they are joined with `; `. `agents.context_overhead_warning`
(`RAFIKI_CONTEXT_OVERHEAD_WARNING`) sets the Large fraction from 0 to 1
(default 0.15); `0` turns both warnings off, and an invalid value falls back to
the default. A warning is for the operator and is not sent to the agent.

## MCP servers and OAuth

A child's MCP servers come from your per-user **definitions** (`rafiki mcp add`,
see [MCP servers](mcp.md)) and the daemon host's central `.mcp.json`
(`--mcp-config`, else `./.mcp.json`, else `$RAFIKI_MCP_CONFIG`, else the config
directory's `mcp.json`); a definition replaces a central entry with the same
normalized name. An entry is a local process (`command`), a direct `url`, or a
`via_executor` declaration. An agent gets all servers by default and is
narrowed by `--mcp-servers`, then a preset, then the profile; a child inherits
its ancestors' sets and can only narrow. A literal name matching no server is
refused at spawn; an unreachable server is not. `mcp_config` and
`<cwd>/.mcp.json` are daemon-host files and are refused or skipped for a
non-admin user.

A direct-URL server that requires OAuth is logged in **explicitly**, by the
user, with `rafiki mcp login` (a central entry name or one of your definition
names):

```
rafiki mcp login linear
rafiki mcp login linear --scope tools:read --scope tools:write
rafiki mcp login linear --no-browser          # browser on another machine
rafiki mcp logout linear
rafiki mcp logout --resource https://mcp.example.net/mcp
```

The daemon runs the whole flow — SDK discovery, dynamic client registration,
the code exchange, and an authenticated `initialize` + tool listing to prove
the grant works — and stores the result encrypted against **your** user id. The
CLI only ferries the consent URL to a browser and the redirect query back, so
the access token, the refresh token and the client secret never leave the
daemon and never enter a child process.

Two things the CLI does print, which are worth knowing before you run it: the
authorization URL (so you can open it, or paste it when the browser is on
another machine) and, on success, the server, resource and tool names. The
authorization URL carries the configured endpoint **verbatim** as its RFC 8707
`resource` parameter — that is the protocol's own requirement, not an extra
field — so an endpoint whose own query holds something you would not paste into
a browser is visible to whoever reads that output. Nothing else about the
credential is.

What a login is **not**:

- **Not interactive during a spawn.** Nothing prompts while a child starts.
  A child whose server answers 401 gets a skipped server with the hint
  ``server X needs a login: run `rafiki mcp login X` `` — that child keeps its
  other tools, and the fix is a login you run.
- **Not automatic from a project file.** An entry has no `oauth: true` switch,
  and `MCPServerConfig` gained no field: the credential is out of band.
- **Not available for a stdio server** (a local process needs no OAuth) or for
  a `via_executor` server (its argv, environment and credentials live on the
  executor machine; the daemon cannot log in on its behalf). Not for an entry
  that sets its own `Authorization` header either — that header deliberately
  disables stored OAuth, and the login is refused with a message telling you to
  remove it. Unrelated headers coexist with a stored grant.
- **Not usable across users.** A grant belongs to the user who made it. An
  admin gets only their own grants, and a child credential cannot start,
  finish or delete one.
- **Not usable through an executor.** A definition with an executor sends its
  configured headers over the relay; OAuth is for direct-URL connections the
  daemon makes itself.

The config path is the **daemon's**: the daemon reads the absolute path the CLI
resolves, so with a remote profile that file must exist on the daemon host.
Nothing uploads a project file and the CLI never reads or parses one; it only
stat's `./.mcp.json` to decide whether the working directory's copy is the path
to name — which is why running from a project directory points the daemon at
that directory, whether or not it has one.

A login may take more than one consent round (a server can ask for a wider
scope once it has seen your tool list). Each round opens a new URL on the same
login, and the grant is stored only when the last round succeeds — a
continuation is never reported as a successful login. The callback is served on
port 1456 at `/mcp/oauth/callback` on 127.0.0.1, the redirect URI rafiki
registers: a busy port is an error naming the port (free it and retry, or use
`--no-browser` and paste the redirect URL), never a silent substitution.

Once a grant exists, the child spends it **passively**: the daemon resolves the
exact configured endpoint's binding (no rediscovery, no guessing a resource from
the URL's origin), asks the database for the credential on every request, and
refreshes under a row lock. A logout invalidates locally first, so a revocation
that fails upstream does not bring the grant back; a running child then fails
its next authenticated MCP request with the re-login hint.

OAuth's reach is bounded by the daemon operator's `[mcp_oauth]` section in
`rafikid.toml` (`allow_hosts`, `allow_cidrs`, `allow_http_hosts`): public HTTPS
only unless the operator says otherwise. A project entry, a login flag or a
discovery response cannot widen it.

Two boundaries worth stating plainly: **a claude child reaches your definitions
and central entries through the daemon's `/mcp/s/<name>` gateway**, so a stored
grant is spent by the daemon on its behalf and no token, target URL or argv
reaches the child's config or environment. A server a claude child reads
from a project's own `.mcp.json` is Claude Code's own client, outside rafiki,
and never gets a stored grant. And **an executor never performs an OAuth
login**, so a `via_executor` server or a definition reached through an executor
gets its credentials from the executor's operator or from the definition's
static headers, not from rafiki.
