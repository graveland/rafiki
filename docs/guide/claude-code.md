# Claude Code and subscription billing

`--passthrough-auth` (or `RAFIKI_CLAUDE_PASSTHROUGH`) is a three-way switch —
`auto` (default), `on`, `off` — for who gets billed. `on` bills **your**
Claude subscription instead of the daemon's `ANTHROPIC_API_KEY` (by omitting
`ANTHROPIC_AUTH_TOKEN`, the only thing that makes Claude Code prefer
API-key auth over OAuth); `off` always bills the daemon's key; `auto` picks
`on` whenever `--model` resolves to an Anthropic id (`auto` classifies the
model STRING, not an alias's target — `proxyenv.AnthropicModel` — so a
slash-free [model alias](proxy.md#model-aliases) reads as non-Anthropic unless
its name itself looks Anthropic). It's Anthropic-only
(rejected outright against a non-Anthropic model, with OpenRouter failover
disabled for these requests too) and fails closed on every ambiguous case —
no rafiki token, no forwardable credential, a typoed flag value — never
silently falling back to the daemon's key. Daemon-spawned `--kind claude`
children take the same switch (`passthrough_auth` on Spawn, resolved by
`proxyenv.PassthroughAuthFor` in `cmd/rafikid/agent_runtime.go`), so on a
laptop with no API key they run on the operator's own Claude login. A
passthrough request never fails over to OpenRouter, but a transport error
before any response byte (a pooled HTTP/2 connection that died) is replayed
against Anthropic on `routing.RetryBackoffs`; a status Anthropic returned is
passed back verbatim, not retried.

**Trust the configured upstream.** Subscription passthrough forwards your
Claude bearer credential to the operator’s configured native Anthropic
endpoint, including a third-party gateway. It does not follow or relay
redirects and never falls back to a different provider. Only enable
passthrough if you trust that final endpoint; see the
[OAuth trust boundary](configuration.md#anthropic-compatible-providers).

Every passthrough response carries Anthropic's `anthropic-ratelimit-unified-*`
headers (your subscription's 5h/7d utilization), captured best-effort into a
latest-only per-user snapshot. `rafiki claude --limits` prints it; the
cockpit's status line shows a live-polled summary; a `quota_status` tool lets
a coordinator check its own headroom before deciding to fail over.

`rafiki claude --turn "..."` (repeatable) or `--turn-file turns.txt` runs a
scripted headless session instead of an interactive one: the same binary, in
the stream-json mode a daemon-managed claude child uses, with each prompt
awaited on its own result frame. It is how a capture run gets several turns
(text, tool call, follow-up) in one conversation, and it works against any
Anthropic-protocol endpoint — including `rafikid proxy record`, which sets
`ANTHROPIC_BASE_URL` for it. `--turn-timeout` bounds a single turn so a wedged
session fails rather than hanging. A scripted run resolves no profile at all —
endpoint from `--url` or `ANTHROPIC_BASE_URL`, credential from `--token`,
`ANTHROPIC_AUTH_TOKEN` or `ANTHROPIC_API_KEY` — so it works on a host with no
rafiki config.

`--script script.toml` runs several claude processes in one invocation, for
behaviour that only exists across processes. It is exclusive with `--turn` and
`--turn-file`, which stay a one-run script. A script is a list of `[[run]]`
tables, each with `turns`, an optional `name`, and:

- `resume = "<earlier run's name>"` launches the run with `--resume` on that
  run's session; both runs carry the same `X-Rafiki-Session`, so they land on
  one conversation. A run takes part in a resume only if it is named by one or
  names one, and only those runs drop `--no-session-persistence`.
- `interrupt = "tool_use"` kills the run (SIGKILL) the moment the last turn's
  response carries a `tool_use` block, before the tool result goes back. The
  kill is the run's success; a last turn that ends without a tool call is an
  error. Claude Code then drops that unanswered `tool_use` from the history a
  resumed run replays.
- `model`, `system_prompt`, `tools` and `turn_timeout` override the same keys at
  the top of the file, which override the flags. `args` at the top applies to
  every run and a run's own `args` are appended after; flags the driver owns
  (`-p`, the format flags, `--resume`, `--session-id`, `--model`, ...) are
  refused. Unknown keys are an error. Each run ends by closing the process's
  stdin once its last turn's result frame arrives.

`testdata/claude-capture.toml` is the worked example and the default for
`make capture-claude`.

Daemon-managed headless children are launched with `--replay-user-messages`, so
Claude Code echoes each user message it accepts into a turn back on stdout
carrying the `uuid` the daemon wrote on it. That echo is the child's only
acceptance signal, and it is what `message_delivered` reports (see
`docs/reference/control-protocol.md`, "`message_delivered`: a UI acceptance
receipt"):

```
{"type":"user","message":{"role":"user","content":"<the text we sent>"},
 "session_id":"…","parent_tool_use_id":null,"uuid":"<the uuid we sent>",
 "timestamp":"…","isReplay":true}
```

Three details of the real frame are load-bearing, and all three were measured
rather than assumed (Claude Code 2.1.290; the recording is
`pkg/child/testdata/claude/delivery_echo.jsonl`, with provenance beside it):

- `message.content` is a plain **string** for a text-only message — the binary
  echoes the message it was handed, so it is not the block array an assistant
  frame carries. A parser that only accepts arrays drops the frame silently.
- the echoed `uuid` is the one the daemon wrote on the outbound frame, and it is
  the message's whole identity: two deliberate sends of the SAME text come back
  with two different uuids.
- `parent_tool_use_id` is `null` (not absent) on a main-thread echo; a subagent
  frame carries the spawning tool call's id instead and acknowledges nothing.

The echo is emitted when the message is ACCEPTED into a turn, not when the
model answers — and a message that arrives mid-turn is accepted immediately
(and echoed) while the running turn keeps going, which is why the receipt can
arrive a whole turn before the transcript row does. That row is the capture's
claim, and a mid-turn message's captured text is Claude Code's own wrapper
("The user sent a new message while you were working: …"), not what the user
typed — the reason the acknowledgement names a row id instead of matching text.

Headless Claude **requires** this capability. The flag hard-requires `--input-format=stream-json` **and**
`--output-format=stream-json`, so it never reaches an interactive `rafiki claude`
session, and rafiki never silently relaunches a child without it: a Claude Code
that does not support it must be upgraded.

One client-side gotcha when pointing Claude Code at any proxy by hand: its
SSE-ping stream-idle watchdog only activates when the base URL host is
exactly `api.anthropic.com`, so a thinking phase with >300s between content
events on a custom host dies with "Response stalled mid-stream" even though
bytes flowed the whole time. Set `_CLAUDE_CODE_ASSUME_FIRST_PARTY_BASE_URL=1`
to restore direct-connection behavior (`rafiki claude` and fundi-spawned
claude children get it automatically) — but that variable also re-enables
deferred tool search, which 400s on non-Anthropic models, so the launcher
also sets `ENABLE_TOOL_SEARCH=false` whenever `--model` isn't an Anthropic id.

A rafiki-mode claude child on an Anthropic model runs with Claude Code's tool
search on. What loads up front: the core rafiki tools a child uses on most
turns (`Bash`, `bash_output`, `bash_kill`, `Read`, `Write`, `Edit`, `Grep`,
`Glob`, `agent_result`, `agent_report`, `compact`), plus, for a top-level child
or one with `max_depth > 0`, the agent, task and question verbs (`agent_spawn`,
`agent_send`, `agent_list`, `agent_view`, `agent_kill`, `preset_list`,
`task_add`, `task_update`, `task_list`, `question_create`, `question_get`,
`question_reply`). The rafiki MCP server entry is marked
`alwaysLoad`, so Claude Code waits for it before the first turn, and the daemon
marks each tool in `tools/list` (`mcpAlwaysLoad`,
`cmd/rafikid/mcp_core_tools.go`); every other rafiki tool is listed by name and
loaded when the model asks for it. A non-Anthropic model keeps every tool
loaded (`ENABLE_TOOL_SEARCH=false`), and setting `ENABLE_TOOL_SEARCH=false` in
an executor's `executor-overrides.env` turns the feature off for every child on that
machine (`0`, `no` and `off` do the same; relaunch a running child to pick it
up). `rafiki executor service install` does not copy it from
the installing shell, because an enclosing Claude Code session may have set it.

## Claude Code's own tools

A daemon-managed claude child also loads Claude Code's own MCP servers and
built-in tools, and rafiki narrows them per child. `claude_mcp_servers` names
Claude Code's own servers, each entry a server (`linear`) or one of its tools
(`linear/get_issue`); `claude_tools` names Claude Code's built-in tools
(`Read`, `Bash`, `WebSearch`). Both are tri-state: unset means the default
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
--claude-mcp-servers`/`--claude-tools`. See [Claude Code's own
tools](agents.md#claude-codes-own-tools) for the precedence and the examples.
`mcp_servers` is a different setting: it selects the MCP servers rafiki
provides to the child, never Claude Code's own.

Editing a live child's selection restarts claude on the same session between
turns. rafiki never kills claude's running work for a settings edit: while a
Task subagent or a background command of Claude Code's own Bash is running, the
edit is stored and applied when the last one ends. A background job of rafiki's
workspace tools does not delay the restart: it keeps running, and the restarted
agent gets its exit notice and can read its output. The same is true for
`/model`. `rafiki settings` prints a warning on stderr when that happens (the cockpit shows it in
the settings notice), and the agent can be killed and resumed to apply the
stored selection at once.

The selection becomes argv flags before `extra_args`. `extra_args` carrying
`--tools` or `--strict-mcp-config` therefore wins over the selection, so a
spawn with either flag gets no selection flags and a later `rafiki settings`
edit of `claude_mcp_servers` or `claude_tools` is refused with an error naming
the flag; change the agent through its extra args instead. `--mcp-config` does
not block an edit. `extra_args` carrying `--disallowedTools` is last-wins and
replaces the deny list the selection resolved, so a spawn or resume warns that
unselected Claude Code MCP servers can load. The listing rafiki takes to
resolve a selection runs in the child's own auth mode (Claude Code's login on
an unproxied daemon, the proxy token when proxied), so account connectors are
classified the same way for the listing and the launch. A relaunch takes the
listing it needs before stopping the old process, so a cold listing does not
hold the agent down; a daemon crash between the stop and the resume leaves the
agent exited and resumable.

## Rafiki's MCP servers for a claude agent

`mcp_servers` selects the MCP servers rafiki itself serves to a claude child:
your definitions and the daemon host's central entries, reached through the
daemon's `/mcp/s/<name>` gateway, never Claude Code's own servers (those are
`claude_mcp_servers` above). `rafiki settings <id> --mcp-servers ...` edits it
with the same list syntax a fundi agent uses: `all`, `none`, a comma list, or
`+name`/`-name` over the current list, including `<server>/<tool>` entries.

An edit applies by restarting Claude Code on the same session, once the agent
is idle and nothing of its own is running: a Task subagent or a background
command holds the relaunch, as for a `claude_tools` edit, and `rafiki settings`
prints the same warning on stderr. The restarted process is configured from the
new server list, so the relaunch costs one uncached read of the conversation.
The gateway is pinned to the server list the launch resolved: a server the edit
added is available after the relaunch, and one it removed answers the one
identical `404 mcp server not found`. A request already in flight keeps the
old set; nothing is cut off mid-call. `extra_args` carrying `--strict-mcp-config`
or `--mcp-config` refuses the edit, because that flag would win at the next
resume; `--mcp-servers`, `--no-mcp` and `--mcp-config` refuse a fundi agent's
edit instead.

## Messages between agents

A daemon-managed claude child messages other agents with the MCP `agent_send`
tool: any agent its owner owns that `agent_list` with `scope="owner"` shows,
its parent and siblings included, except itself. Its coordination prompt
(`claudeargv.CoordinationPrompt`) says so, and says that `agent_kill` and
`agent_set_budget` still need an agent it spawned. A message another agent
sends it arrives as a `<rafiki-event source="message">` block whose first line
starts `from c_<id> ("<name>"): `; the header is attribution, not proof of who
wrote the body. Claude Code encodes a prompt and a steer as the same stdin
message, so an agent message, which the daemon applies as `STEER`, reaches a
busy claude child mid-turn and an idle one as a new turn, with Claude Code
deciding the timing. Messages from an agent that is not the child's ancestor
are debounced and wake-limited per sender; see [Agent
messages](../reference/control-protocol.md#agent-messages). A claude `/clear`
reports no `maintenance` status (a fundi `/clear` does).

## Memory in standalone sessions

The [SessionStart memory hook](recall.md#the-memory-block) asks the daemon to
render only user memories if local project discovery fails for any reason,
including a three-second timeout, a Git command emitting more than 64 KiB
on either stdout or stderr, or gathered project facts exceeding the render
limits (for example, more than 1,024 remotes). The hook adds only the
rendered text to the prompt, not Git output or CLI diagnostics.

## Proxy startup after a restart

The Rafiki proxy returns `503 capture recovery is not ready` to every
`/v1/messages` caller until the daemon finishes its boot child inventory walk.
If the inventory read keeps failing, the proxy continues to refuse those
requests while the daemon retries. Claude Code retries 5xx responses, so a
normal restart may briefly delay a turn.

## Agent-written compaction

Claude and fundi agents use the `compact` tool the same way. In Claude Code,
only the main conversation can compact, not a nested Task subagent. Rafiki
serves this tool to managed Claude children; successful admission requires an
established capture session. Rafiki drains capture, confirms that the retiring
launch stopped, and starts a fresh session in the same conversation. The new
session starts with its pins and the hand-over, without the old prompt cache.
This is distinct from Claude Code's `/compact` command and is not available to
local Claude processes. A Task subagent’s call can be accepted into the queue,
but fails after capture drains without stopping the parent. At least one
unused main-thread tool request must match the arguments, and there must be
no matching Task subagent request. All matches are consumed together, even
on refusal, so a later main-thread call with the same arguments can proceed
with its own new captured request.

Managed Claude children use the same context warning level and post-compaction
floor hysteresis as fundi children. The `compact` admission guard applies to
them too: it refuses with the numbers when no complete call has finished since
the latest `done` operation, or when the prompt has grown less than 10% of the
window above the floor while it is still below 0.9 of the window. A pending
post-boundary call admits, low growth is admitted once the prompt is at or
above 0.9 of the window, and the guard admits on a database fault, unknown
usage or an unknown window.
