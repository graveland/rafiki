# Rust SDK

`sdk/rust` is the Rust client for rafiki's Connect control plane — the same
plane the Go CLI, the cockpit, the Python SDK and the Swift SDK reach
(`docs/reference/control-protocol.md` §2–2.3), over the **protobuf** codec
rather than JSON (Python uses JSON; nothing here needs protojson).

It exists so a Rust program can drive a daemon without shelling out to
`rafiki` and without parsing CLI output: list and spawn children, read a
child's transcript, send it a message, follow the event feed.

```rust
use futures_util::StreamExt;
use rafiki::{pb, Client, FollowPolicy, Followed};

let client = Client::new("unix:///run/user/1000/rafiki/controller.sock", None)?;
let children = client.list_children(&pb::ListChildrenRequest::default()).await?;

let request = pb::StreamEventsRequest {
    subject: Some(pb::EventSubject { scope: Some(pb::event_subject::Scope::All(true)), ..Default::default() }),
    tier: pb::EventTier::All as i32,
    ..Default::default()
};
// Re-opens itself across idle windows, dropped connections and daemon restarts.
let mut events = client.follow_events(request, FollowPolicy::default());
while let Some(item) = events.next().await {
    match item? {
        Followed::Event(event) => println!("{} {:?}", event.child_id, event.ordinal),
        // Only retained durable events can be replayed.
        Followed::Interrupted { cause, retry_in, .. } => eprintln!("{cause}; retrying in {retry_in:?}"),
    }
}
```

An `AgentStatus` event's `state` is one of eleven strings: `spawning`, `idle`,
`streaming`, `running`, `tool_running`, `compacting`, `maintenance`,
`batch_wait`, `blocked_ui`, `shutting_down`, `exited`. `maintenance` brackets a
queued fundi `/clear`, or a `/compact` with nothing to summarise: the child
publishes `maintenance` then `idle` and no model-turn events, and a failure is
an `Error` event before that `idle`. Treat an unrecognised state as not idle.

`Close` gives the exit handler time to finish before trying to finalize the
child. A live child, an unfinished exit, or a competing lifecycle operation
returns `not_exited`. Resume is refused while finalization or another relaunch
holds the lifecycle claim, and a tombstoned child cannot be resumed.

## Endpoints

`Client::new(endpoint, token)` accepts exactly these forms:

| endpoint | transport |
| --- | --- |
| `https://host[:port][/prefix]` | TLS over hyper + rustls, **ring** provider, native roots, HTTP/1.1 only |
| `http://host[:port][/prefix]` | plain TCP (a loopback listener) |
| `unix:///abs/path` | unix socket |
| `/abs/path` | unix socket |

Anything else is `Code::InvalidArgument`. A unix-socket endpoint addresses the
reserved base `http://connect.rafiki.invalid` and a `tower_service::Service`
connector dials the socket, ignoring the URI — a misconfigured dial fails
loudly instead of reaching a real host.

`Client::new_with_dial(endpoint, token, addr)` is `Client::new` with the TCP
layer pinned to `addr`: it never resolves or dials the URL's host or port. For
`https://` the TLS layer still takes SNI and certificate verification from the
URL's host, and `Host` still comes from the URL, so a caller can reach one
specific backend address while the certificate is checked against the name in
the URL. For `http://` it is plain TCP to `addr`. A unix-socket endpoint is
`Code::InvalidArgument`.

## The token is attached in the transport

Every request — unary and streaming alike — carries `Connect-Protocol-Version:
1`, `Rafiki-Protocol: 8`, `Rafiki-Api-Level: 10` and, when a token was given, `Authorization: Bearer
<token>`. That happens in ONE place, the request builder both codecs go
through, and never at an individual call site: a token attached per call is a
token some call forgets, and the stream the cockpit holds would be the one
that fails, after the alt screen is up. The token is never printed: `Debug`
for `Client` shows `<redacted>`.

A unix socket is the credential (0600 in a 0700 directory), so `None` is the
normal token for a local daemon.

## Verbs

`resume` returns the existing child ID plus `ResumeResponse.warnings` for
non-fatal relaunch diagnostics. A follow stream can also receive `Warning`
events for resumes, internal restarts and aborts. A memory omission warning
means that relaunch withheld a saved, eligible, nonempty block, not that the
child started without one.

Typed wrappers over `Client::unary` and `Client::server_stream`, taking and
returning the generated `pb::` types: `get_history`, `list_conversations`, `stream_events(req,
idle)`, `follow_events(req, policy)` (see below), `send` (see below), `spawn`, `get_child`, `get_context_breakdown`, `list_children`, `kill`, `close`,
`resume`, `rename`, `set_budget`, `set_settings`, `list_presets`, `list_models`,
`list_claude_tools`, `list_builtin_tools`, `list_agent_tools`,
`list_model_aliases`, `put_model_alias`, `delete_model_alias`, `tag`, `untag`, `list_tags`, `list_executors`, `install_executor`, `uninstall_executor`, `begin_provider_login`, `complete_provider_login`,
`delete_provider_credential`, `begin_mcp_login`, `complete_mcp_login`,
`delete_mcp_credential`, `list_secret_definitions`, `put_secret_definition`,
`delete_secret_definition`, `put_secret_value`, `import_secret_definitions`,
`put_mcp_definition`, `list_mcp_definitions`, `delete_mcp_definition`,
`test_mcp_definition`,
`put_provider_key`, `list_provider_keys`, `set_default_provider_key`,
`delete_provider_key`, `set_background_spend`,
`get_push_setup`, `put_push_device`, `list_push_devices`, `delete_push_device`,
`test_push`, `report_activity`, `watch_notices`, `see_notice`,
`list_questions`, `get_question`, `watch_questions(req, idle)`,
`create_question`, `update_question`, `withdraw_question`, `reply_question`,
`answer_question`, `answer_group`.
`unary` and `server_stream` are public, so an
RPC added to `control.proto` is callable immediately (regenerate first). `pb`
holds the `rafiki.v1` messages and `daraja_pb` the `rafiki.daraja.v1` ones the
`Daraja*` RPCs carry.

`install_executor` puts an executor on an ssh `target` through a launcher
executor (`via`) and answers the new row once it connects. `mode` picks the
transport: empty or `"auto"` probes the target and self-dials when it can,
`"direct"` requires that form, `"tunnel"` relays through the launcher — the
value is sent verbatim and the daemon's refusal is the error a bad one returns.
The row carries `install_mode` and, once this daemon has launched it,
`last_launch`. `grant_child_id` names an agent whose executor set gains the
executor once it connects (a child credential always grants itself; a user
credential may name only a running child it owns).
`uninstall_executor(executor)` removes one by machine name or id.

`send` returns the generated `pb::SendResponse` with `effective_mode` set to
the mode the daemon applied. From a fundi or claude agent's credential a send
is an attributed agent message delivered as a steer, whether the request asks
for `PROMPT` or `STEER` (`ABORT` is refused), so a caller deciding whether a
new turn was queued reads `effective_mode`, not the requested mode; script and
user callers get the mode they requested. When the daemon leaves the field
unset (`SEND_MODE_UNSPECIFIED`) or reports a value this crate does not know,
`send` fills in the requested mode rather than failing an accepted Send. An
empty `message_id` means nothing was queued, as for a handled `/exit` or
`/model` command.

`list_model_aliases` / `put_model_alias` / `delete_model_alias` manage the
calling connection OWNER's model aliases: a slash-free `name` the owner
resolves through, and a `target` whose base names a provider (so an alias never
chains to another alias). `put` creates or replaces and answers
`invalid_argument` for a bad name or target; `delete` answers `not_found` when
the owner has no such alias. A child credential may read them and never write.

```rust
client.put_model_alias(&pb::PutModelAliasRequest {
    name: "ds".into(),
    target: "openrouter/~deepseek/deepseek-flash-latest".into(),
}).await?;
let rows = client.list_model_aliases(&pb::ListModelAliasesRequest::default()).await?.rows;
client.delete_model_alias(&pb::DeleteModelAliasRequest { name: "ds".into() }).await?;
```

`SpawnRequest.notify` is the child's wake policy for its spawner: empty or
`"all"` wakes it on every settle and heartbeat, `"result"` only for a recorded
result, a question the child asked or revised since its last settle, a turn
error, the child's own budget cap, or exit/failure. Under either policy a turn
that ends while the child waits on a background job or on a child of its own
that still has work uses the `"result"` list (the child is waiting, not
settled). Anything else is refused
`invalid_argument`. Set `notify` on the
generated `SpawnRequest` (`notify: "result".into()`); no wrapper is added.

`SpawnRequest.workspace_tools` picks where a claude child's file and shell work
happens: `"rafiki"` disallows Claude Code's built-in
`Read`/`Write`/`Edit`/`Bash` and serves rafiki's executor-routed tools over MCP
instead, `"native"` pins the built-ins. Empty is the daemon's DEFAULT — rafiki
wherever it can serve that mode, the built-ins where it cannot — so a client
that leaves the field alone gets whichever this daemon supports, and
`ChildSummary.workspace_tools` reports what it resolved to. It is fixed at
spawn (launch argv), an explicit `"rafiki"` is refused for other kinds and
without an executor pool, and it is set the same way —
`workspace_tools: "rafiki".into()` on the generated `SpawnRequest`, no wrapper.

`SpawnRequest.preset_kind_override` lets `preset` apply to a spawn of a different
`kind`: the request's kind wins and the preset contributes only what that kind
honours (its model, provider and, off a claude child, `workspace_tools` are
skipped). Set `preset_kind_override: true` on the generated `SpawnRequest`; no
wrapper is added.

`SpawnRequest.executors` names the executors the child may address (machine
labels or ids), chosen from the spawner's own set: set it on the generated
`SpawnRequest` (`executors: vec!["greyshift".into()]`), no wrapper. A one-member
set needs no `executor` argument on workspace tools; a larger set makes every
call name one. `vec!["all".into()]` gives the child every executor of its owner
and is accepted only from an `all` spawner. Empty leaves the daemon default: the
spawner's home executor, or `all` for a top-level spawn.

`SpawnRequest.home_executor` names (machine label or id) the executor where
project context and skills are preferably read. Other executors also request
`cwd`, with root fallback. A fundi spawn with no probe answers starts unbound;
answered misses with no hit refuse. The home is not a default for tool calls,
and it must be in the child's
reachable set or the spawn is refused; empty lets the daemon resolve a home
itself. `SpawnResponse.warnings` carries the non-fatal spawn diagnostics (a
selector matching no live executor yet, no home executor resolved, a home
executor not connected): the child still started, so surface them rather than
treating them as a failure.

`SpawnRequest.secrets` is the child's secret set as patterns (`all`, a
definition name, or a glob where `*` matches any run of name characters and
`?` exactly one), set on the generated request as a `StringList`:
`secrets: Some(pb::StringList { items: vec!["github".into(), "aws-*".into()] })`.
TRI-STATE, the same rule the preset allowlists follow: `None` leaves the field
absent, so the child inherits its spawner's set (none for a top-level spawn);
an empty `items` list means none; a non-empty one is that set. Stored as
patterns and never expanded at spawn, and checked at use against the child's
set AND every ancestor's, so a child can narrow what it was given but never
widen it.

`SpawnRequest.mcp_servers` is the child's MCP server set as patterns (`all`, a
definition or central entry name, or a glob), TRI-STATE through the same
`StringList` wrapper: `None` leaves the field unset (the preset, profile and
inheritance apply), an empty `items` list means none, and a non-empty one is
that set. Child-allowed: a child can only narrow what it inherited.

`SpawnRequest.claude_mcp_servers` (45) names which of Claude Code's own MCP
servers a claude child gets: server names, or `server/tool`. TRI-STATE through
the same `StringList` wrapper: `None` takes the preset's, then the daemon's
default (`claude_docs` for a top-level child, none for a subagent); an empty
`items` list means none; a list is that selection; and `["all"]` keeps
everything. `claude_tools` (46) makes the same choice for Claude Code's
built-in tools; its default is `Skill`, `WebSearch`, `WebFetch` and `TaskStop`,
plus Claude Code's file and shell tools in native workspace mode. Both are
refused for other kinds. `PresetRow.claude_mcp_servers` (28) and `claude_tools` (29) hold
the preset's selection, `SetSettingsRequest.claude_mcp_servers` (7) and
`claude_tools` (8) change a child's, and `ChildSummary.claude_mcp_servers`
(40) and `claude_tools` (41) report the stored selection with the same
tri-state.

`SetSettingsRequest.tools` (9), `mcp_servers` (10) and `skills` (11) carry
the same tri-state: `None` leaves the field unchanged, an empty `items` list
means none, a list is that selection, and `["all"]` is everything.
`mcp_servers` selects which of rafiki's OWN MCP servers the agent reaches (a
pattern, or `<server>/<tool>`) and is accepted for a fundi and a claude agent:
a fundi agent runs them itself, a claude agent reaches them through the
daemon's gateway. `tools` (built-in tools) and `skills` apply to a fundi agent
alone. A fundi agent's edit applies when the current turn ends, or at once
when the agent is idle, and never wakes it; the request's tool list does not
change, so the prompt cache survives. A claude agent's `mcp_servers` edit joins
the relaunch its own tool selection already takes: the process is stopped and
resumed on the same session once it is idle and its own tasks have ended, so
the change costs one uncached read, and an exited claude child only stores it.
An edit is refused while `extra_args` carries a flag that decides the same list:
`--tools` or `--no-builtin-tools` for `tools`, `--skills` or `--no-skills` for
`skills`, and for `mcp_servers` `--mcp-servers`, `--no-mcp` or `--mcp-config`
for a fundi agent and `--strict-mcp-config` or `--mcp-config` for a claude one.

`list_builtin_tools` lists the built-in tools of the fundi runtime, sorted by
name with a one-line `summary` each: the names a preset's tools list may hold.

`list_claude_tools` answers what Claude Code would load for a claude child on
the machine it runs on: `servers` (each with `name`, `short_name`, `status`
and `tools` of `name` and `bytes`), `builtins` and `listed_at`. No model is
called; `refresh` asks the machine again instead of answering from the last
listing.

`list_agent_tools` answers what an agent's tools could be, for a fundi or a
claude agent. A fundi agent gets all three sections: `tools` (every built-in
tool of the runtime, each with `name`, `description`, `bytes` and whether it is
`active`), `servers` (each MCP server the owner has with its `tools`, `listed`,
`listed_at`, `error` and `active`) and `skills` (each with `name`,
`description` and `active`). A built-in tool the agent cannot use is listed
too, so choosing it gives a warning. A claude agent gets `servers` and
`chosen_mcp_servers` alone: its own tools and skills are Claude Code's, which
`list_claude_tools` answers, so `tools`, `skills`, `chosen_tools` and
`chosen_skills` stay empty. A script or native agent is refused
`invalid_argument`, and an exited agent is answered from the row it exited
with. No model is called. `child_id` is required (an empty one is
`invalid_argument`). A server's tools come from its saved tool list; one with
no saved list is shown with its size unknown unless `refresh` is set, which
connects to each server instead. `chosen_tools`, `chosen_mcp_servers` and
`chosen_skills` are what the agent has now, usable as they are back in
`set_settings`; an edit stored but not yet applied counts as chosen.
Operator-only: a child credential is refused, and a non-admin user credential
sees only the agents it owns.

`ListClaudeToolsRequest.spawn` asks for a claude agent that does not exist
yet (exactly one of `child_id` and `spawn` is set): the answer is for the
machine, directory and preset that spawn would use, and nothing is started or
stored. `chosen_mcp_servers` and `chosen_tools` are what the agent has or
would get, with their tri-state (absent means Claude Code's own flags or an
old row decide); `choice_source` is `request`, `preset` or `default`, empty
for `child_id`; and `machine` names the machine asked (empty when the
daemon's own host runs it). `choice_only` answers the choice without asking
the machine: `servers`, `builtins` and `listed_at` stay empty and no cwd is
needed.

Operator-only: a child credential is refused, and a non-admin user credential
sees only the agents it owns; a planned spawn's `parent_child_id`,
`carry_schedules_from` and `adopt_children_from` are owner-checked as `Spawn`
checks them.

`SpawnRequest.provider_keys` selects which stored key each provider uses as a
`pb::ProviderKeys { keys: HashMap<String, String> }` mapping provider name to key
name (or `"central"` for the daemon's own key). TRI-STATE: `None` leaves the
field absent so the parent, source, preset, default and central keys still
apply; a present message with an empty map is an explicit empty selection. The
field is operator-only, so a child credential may not set it; the child's own
selection is inherited from its parent. `provider_keys` is omitted from
summaries read with a child credential; user credentials and the unix socket
see it.

Set `SpawnRequest.pins` to supply pinned instructions rendered into the
child's system prompt at each launch. Each `pb::PinSpec` sets exactly one of
`text` or `memory_path` and a nonempty `why`. The new child must be allowed
to read the named memory, and explicit paths must resolve. `PresetRow.pins`
takes the same list.

```rust
let child = client.spawn(&pb::SpawnRequest {
    cwd: std::env::current_dir()?.display().to_string(),
    pins: vec![
        pb::PinSpec {
            text: "Run the focused tests.".into(),
            why: "Regression coverage".into(),
            ..Default::default()
        },
        pb::PinSpec {
            memory_path: "projects.example.rules".into(),
            why: "Team rules".into(),
            ..Default::default()
        },
    ],
    ..Default::default()
}).await?;
```

`tag` / `untag` / `list_tags` manage the calling connection OWNER's tags. A tag
is a named, scoped handle to a node: naming it is the grant to fork from it,
and `scope` says who holds it — lineage (the default), tree or owner. Anyone
who can read a node may tag it; only the tag's creator, that creator's
ancestors or a user credential may move or untag it. `tag` creates when
`tag_id` is empty and moves when it is set (compare-and-swap on
`expect_node_id`; a stale expectation is `failed_precondition`), and a move
appends a row, so a tag's history is never overwritten. `list_tags` answers the
visible tags nearest scope first, or one tag's whole history when `tag_id` is
set. An unknown tag id and another owner's look the same: `not_found`.

`SpawnRequest.fork_from` starts a child from a point in another child's history
and `from_tag` names a tag instead, resolved once at spawn, nearest scope first
(a tag rooted at one of your descendants ranks last). They are mutually
exclusive, and only `kind = "fundi"` can be forked to. A child may fork only
what it could already read, and a foreign or unknown tag answers the same
`permission_denied` as one it cannot see.

```rust
// Start from a point in another child's history: `cursor` is "m:<ordinal>",
// empty = the source's last completed turn.
let forked = client.spawn(&pb::SpawnRequest {
    cwd: "/work/repo".into(),
    fork_from: Some(pb::spawn_request::ForkFrom {
        child_id: child.clone(),
        cursor: "m:12".into(),
    }),
    ..Default::default()
}).await?.child_id;

// Or from whatever a tag names today, resolved once here.
let tagged = client.spawn(&pb::SpawnRequest {
    cwd: "/work/repo".into(),
    from_tag: "review-checkpoint".into(),
    ..Default::default()
}).await?.child_id;

let tag = client.tag(&pb::TagRequest {
    name: "checkpoint".into(),
    child_id: child.clone(),
    cursor: "m:12".into(),
    scope: pb::TagScope::Tree as i32,
    note: "before the rewrite".into(),
    ..Default::default()
}).await?.tag.unwrap();

// Move: compare-and-swap on the node the tag points at; name, scope and
// replace must be unset. A stale expect_node_id is failed_precondition.
client.tag(&pb::TagRequest {
    tag_id: tag.tag_id.clone(),
    expect_node_id: tag.node_id.clone(),
    child_id: child.clone(),
    cursor: "m:20".into(),
    ..Default::default()
}).await?;

let rows = client.list_tags(&pb::ListTagsRequest {
    name_prefix: "check".into(),
    ..Default::default()
}).await?.rows; // nearest scope first; limit 0 = 50 (max 500)
let history = client.list_tags(&pb::ListTagsRequest {
    tag_id: tag.tag_id.clone(),
    ..Default::default()
}).await?.rows; // one tag's whole history, oldest first
client.untag(&pb::UntagRequest { tag_id: tag.tag_id }).await?; // tombstone
```

`get_child` and `list_children` return `ChildSummary`; its `parent_child_id` names the
child that spawned it and is empty for a top-level child.

`get_context_breakdown` describes an agent's last completed request:
`prompt_tokens`, `overhead_tokens`, `context_window`, `context_warning_tokens`
(the prompt size at which the existing context warning fires; 0 when it is off
or the window is unknown), the groups it splits into, the largest single blocks
of the conversation, and the current overhead warning.

`list_children` takes the raw `ListChildrenRequest`, so `scope` is whatever the
caller sets on it: `ListScope::Subtree` (a child credential's own subtree, the
default for `Unspecified`), or `ListScope::Owner` (every agent its owner owns —
siblings and its owner's other trees included). Both are no-ops for a user,
admin or unix-socket caller, who has no position in the tree. `ChildSummary.in_subtree`
is `Some` only on a child credential's `Owner` list, where it says whether the
row is inside the caller's own subtree.

A child credential READS any agent its owner owns — its subtree, its siblings
and its owner's other trees alike — so `get_child`, `get_history` and the
conversation reads answer for them, while acting (`send`, `kill`, `close`,
`set_budget`) stays on the tree: a target outside the caller's own subtree is
refused even when it may read it. A foreign owner, an unknown id and an agent
whose lineage has no owner all answer the one identical `permission_denied`; a
caller with no owner of its own keeps subtree-only reads.

`set_budget` takes `child_id` plus optional `max_cost` and optional
`max_children`; at least one of the two is required, and an omitted field is
left unchanged. `max_cost` 0 is unlimited, `max_children` 0 means the child may
not spawn, and a negative value of either is refused. Lowering `max_children`
below the live count kills nothing: the next spawn under it is refused
`at_capacity`. `ChildSummary.max_children` (31) reports the stored cap.

`set_settings` takes a `SetSettingsRequest` naming the child and any of
`executors`, `secrets`, `claude_mcp_servers`, `claude_tools`, `tools`,
`mcp_servers`, `skills`,
`provider_keys`, `notify` and `context_warning`; an
omitted field is left unchanged, a present-empty `secrets` list means none,
and `claude_mcp_servers` and `claude_tools` carry the same tri-state for a
claude child's own MCP servers and built-in tools (`["all"]` keeps everything).
`mcp_servers` is the rafiki-provided servers the agent reaches, accepted for a
fundi and a claude agent, while `tools` and `skills` are a fundi agent's alone:
a fundi agent's edit applies when the current turn ends, or at once when it is
idle, and never wakes it, while a claude agent's `mcp_servers` edit restarts
the process on the same session (one uncached read).
A present `provider_keys` map replaces the listed providers and keeps the
others.
`context_warning` is `"default"` to clear the setting, or a decimal fraction
of the model window from 0.3 to 0.9, the level at which the daemon warns the
child to compact; an empty or zero value is refused `invalid_argument`. At
least one field is required, the write is atomic across the present fields,
and it needs operator authority (a user credential or the local socket; a
child credential is refused `permission_denied`). The response echoes only the
fields carried, holding the values now stored, with `context_warning` echoed
as `"default"` or the stored fraction.

`get_history` pages backwards: ask with `limit` for the newest N, then again
with `before` set to the oldest `ts` you hold. A page never splits events that
share a `ts`, so it can hold more than `limit`; an empty page is the start of
the conversation. The request names the conversation by child id or directly by
`conversation_id`: exactly one of the two must be set. A conversation-keyed
read is authorized by the same server-derived scope every conversation verb
uses, never by a child relationship, so a conversation outside it is
indistinguishable from an unknown one. A stored `system`-role row comes back as
`SystemMessage`, not
`UserMessage`. A `UserMessage` splits the text its child's harness injected
(Claude Code's `<system-reminder>` context) out of `content` into `injected`,
with the wrapper removed; a client that ignores the field shows the user's own
text.

`list_conversations` answers one tree level of the caller's visible
conversations as `ConversationListing` rows (the conversation, the agent linked
to it when one exists, `turns`, `cost_usd`, `child_count`) plus `next_cursor`,
empty on the last page. An empty `parent_conversation_id` is the TOP LEVEL, so
there is no "everything" answer: walk the tree level by level through
`child_count` and each row's id, keeping `sort` and `parent_conversation_id`
identical across the walk (the cursor is refused for a request that changed
either). `sort` `Unspecified` is most-recently-active-first; `Relevance`
orders by best match for `query` and is refused without one.

```rust
let mut cursor = String::new();
let mut row_id = String::new();
loop {
    let page = client.list_conversations(&pb::ListConversationsRequest {
        parent_conversation_id: String::new(), // empty = the tree's top level
        states: vec![pb::ConversationState::Open as i32],
        limit: 50,
        cursor: cursor.clone(),
        ..Default::default()
    }).await?;
    for row in &page.rows {
        row_id = row.id.clone();
        println!("{} ({} children)", row.name, row.child_count);
    }
    if page.next_cursor.is_empty() {
        break;
    }
    cursor = page.next_cursor;
}

// Read a listing row's transcript directly, by conversation id.
let history = client.get_history(&pb::GetHistoryRequest {
    conversation_id: row_id,
    ..Default::default()
}).await?;
```

`begin_provider_login` / `complete_provider_login` / `delete_provider_credential`
manage the CALLING USER's own provider credentials. `provider` is the NAME of a
`providers.toml` entry whose KIND authenticates by login (e.g.
`openai-responses-chatgpt`): begin returns the `login_id`, the `authorize_url`
to open, and the loopback port, callback path and hosts to listen on (the
provider's registered redirect URI is fixed), complete hands back the raw
callback query and answers the `provider` and `account_id`. Tokens never cross
the wire: the daemon stores them, and a child resolves its owner's credential
at spawn. Each needs a user credential on the client (`failed_precondition`
otherwise, and `permission_denied` for a child's credential). `begin` and
`complete` answer `invalid_argument` for a provider that is unknown or does not
login-authenticate; `delete` never resolves the provider entry, so it answers
`not_found` for a provider with no stored credential whether or not it is
configured (a login stored under a name since removed from `providers.toml`
can still be cleared). A login id that is unknown, expired or was begun by
another user is `not_found` too (one identical answer, so no caller can probe
which logins exist).

`begin_mcp_login` / `complete_mcp_login` / `delete_mcp_credential` are the same
shape for a remote MCP server that authenticates with OAuth. They are explicit
and interactive — nothing prompts during a spawn — and the grant belongs to the
CALLING USER: an admin gets only their own grants, and a child credential cannot
start, finish or delete one (`permission_denied`; `failed_precondition` for a
connection with no user identity at all). `config_path` is an ABSOLUTE path ON
THE DAEMON HOST: the daemon reads that exact file and that exact `mcpServers`
entry, so a client on another machine cannot upload its project config here, and
the SDK reads nothing client-side. An empty `config_path` with a `server` names
the caller's own MCP definition instead. A path the daemon cannot read, an entry it
does not declare, and an entry that cannot log in here (a stdio server, a
`via_executor` server, an entry with its own `Authorization` header) are
`invalid_argument`.

`complete_mcp_login` has EXACTLY ONE outcome: when `continuation` is set the
login is not finished — nothing is stored, the same `login_id` carries on, and
the continuation is another Begin-shaped descriptor to drive another round (a
server may ask for a wider scope once it has seen the tool list). Only a
continuation-free answer is success, and then `server`, `resource`,
`account_id` (empty unless a validated source names one) and the sorted tool
NAMES it serves are set. A callback code is single use; a replayed one, a
refused consent round and a mismatched `state`/`iss` are all `invalid_argument`
("start again"). A login id that is unknown, expired or was begun by another
user is `not_found`.

`delete_mcp_credential` takes three exclusive forms: `config_path` + `server`
resolves the configured entry and invalidates its endpoint (fencing a first
login still in flight); `server` alone (empty `config_path`) names the
caller's own MCP definition; or `resource` names the canonical resource and
touches no config at all, which is how a grant is removed after its project
file is gone. Combining forms, or giving none, is `invalid_argument`; a grant
the caller does not have is
`not_found`. It returns the generated `pb::DeleteMcpCredentialResponse` (an
empty message), matching `delete_provider_credential` rather than `()`. No token,
client secret or callback code ever appears in a response — the daemon holds
every credential.

`put_mcp_definition` / `list_mcp_definitions` / `delete_mcp_definition` /
`test_mcp_definition` manage the CALLING USER's own MCP server definitions.
They need a user credential (`permission_denied` for the unix socket's local
trust and for every child credential). A definition is an upsert by `name`:
`method` is `http` or `stdio`, `executor` is a machine name or id when writing
and the resolved machine name when reading, and header and env values may hold
`{secret:<name>.<field>}` references, never a secret. `list_mcp_definitions`
answers the caller's rows plus the daemon host's central mcp.json entries
(name, method and whether the caller's definition replaces it), with
`tool_count`, `tools_at` and `executor_connected` set only when known.
`test_mcp_definition` treats a failed connection as an answer, not an RPC
error: `ok` is false and `error` explains why without quoting a header or env
value. A missing definition is `not_found`.

`list_secret_definitions` / `put_secret_definition` / `delete_secret_definition`
/ `put_secret_value` manage the CALLING USER's own secret definitions: the
owner is resolved from the connection, never from a request field, so an admin
gets no cross-owner read or write. They need a user credential (`permission_denied`
for the unix socket's local trust and for every child credential). A definition
is an upsert by `name`: `source` is `rafiki` (sealed in Postgres) or `vault`,
`fields` maps source keys to env names, and `no_scrub` marks a non-secret value
such as a username (false, the default, means the value IS scrubbed from tool
output). The daemon assigns `version`, so the request's `version`, `has_value`
and `updated_at` are ignored. Values are WRITE-ONLY: `put_secret_value` seals
one field and answers the definition's new version, and no verb ever returns a
value, and `has_value` names only the field KEYS that have one. A value shorter
than 8 bytes is `invalid_argument` unless the field is `no_scrub`, a `vault`
definition refuses every value write, a daemon without RAFIKI_SECRETS_KEY
answers `unavailable` naming the variable, and an unknown name is `not_found`.

`import_secret_definitions` creates one `vault` definition per key one level
under a Vault KV v2 READ path (`<mount>/data/<path>`, anything else is
`invalid_argument`), so a Vault tree becomes agent-visible secrets without
typing each one. Each created definition takes its description from the entry's
`custom_metadata.description` and its field mapping from `custom_metadata.rafiki`
(a JSON string `{"fields":{"<key>":"<ENV>"},"no_scrub":["<key>"]}`; an entry
without it exposes every field); a key that names a folder is skipped (the import
is one level deep), and a name the caller already has is reported in `existing`
and left untouched, so a second run is safe. An empty `prefix` searches the
daemon's roots, `<mount>/data/<you>/` and `<mount>/data/shared/`. Set `update`
to rewrite existing definitions from their entry's metadata (reported in
`updated`); with an empty `prefix` it also re-reads every vault definition the
caller has, and an entry that is gone or unreadable is listed in `missing` and
never deleted. The answer's lists account for every key the import looked at. A
daemon with no Vault configured answers `unavailable`.

`put_provider_key` / `list_provider_keys` / `set_default_provider_key` /
`delete_provider_key` / `set_background_spend` manage the CALLING USER's own
per-provider API keys. The owner is resolved from the connection, never from a
request field, so an admin gets no cross-owner read or write; all five are
`namedUser` and refuse the unix socket's local trust and every child
credential (`permission_denied`). No response ever carries a key value:
`ProviderKeyRow` has the provider, name, last four characters as `hint` (empty
for a value shorter than 16 characters), the default flag and a version.
`list_provider_keys` also answers whether background work may spend the user's
keys (`background_spend`) and the providers the daemon holds its own central
key for (`central_providers`). `delete_provider_key` without `force` does not
remove a key a live agent is using and returns those agents in `in_use_by`;
with `force` it deletes anyway. `set_background_spend` turns conversation
summaries, reviews and embeddings spending the user's keys on or off.

### Operator questions

A question is a record an agent opens and a person decides, never a retelling:
every client shows the record as it now stands, and an answer binds to the
revision it was selected on. The verbs take and answer the generated
`pb::` messages, so a caller builds the request it needs:

```rust,ignore
// An agent asks. Only a top-level fundi or claude agent with an owner may:
// a named user has no asker to attribute a question to.
let created = client
    .create_question(&pb::CreateQuestionRequest {
        title: "ship the template removal?".into(),
        body: "the template is gone from the ask set; nothing else changes".into(),
        options: vec![pb::QuestionOption {
            key: "yes".into(),
            label: "ship it".into(),
            detail: String::new(),
        }],
        recommended: "yes".into(),
        reason: "the ask set is already clean".into(),
        ledger: "ops".into(), // empty defaults to the asker's own ledger
        ..Default::default()
    })
    .await?;
let q = created.question.expect("the stored record");
// A revision-carrying write names the revision the caller saw.
client
    .update_question(&pb::UpdateQuestionRequest {
        id: q.id.clone(),
        expect_rev: q.rev,
        title: "ship it today?".into(),
        body: "revised".into(),
        ..Default::default()
    })
    .await?;

// A person reads, replies and decides, with a named user credential.
let queue = client
    .list_questions(&pb::ListQuestionsRequest {
        state: "open".into(),
        turn: "operator".into(),
        ..Default::default()
    })
    .await?;
let q = queue.questions[0].clone();
client
    .reply_question(&pb::ReplyQuestionRequest {
        id: q.id.clone(),
        rev: q.rev,
        text: "which environment?".into(),
    })
    .await?;
client
    .answer_question(&pb::AnswerQuestionRequest {
        id: q.id.clone(),
        rev: q.rev,
        key: "yes".into(),
        text: String::new(),
    })
    .await?;

// The watch: a snapshot, its end marker, then live changes (a named user only).
let mut watch = client
    .watch_questions(&pb::WatchQuestionsRequest::default(), Duration::from_secs(30))
    .await?;
while let Some(change) = watch.next().await {
    match change?.change {
        Some(pb::question_change::Change::SnapshotEnd(_)) => {} // the view is complete
        Some(pb::question_change::Change::RemovedId(_id)) => {} // drop it from the view
        Some(pb::question_change::Change::Upsert(_q)) => {}     // apply only if seq is higher
        Some(pb::question_change::Change::Heartbeat(_)) => {}    // liveness only: ignore
        None => {}
    }
}
```

Caller rules. `answer_question`, `answer_group` and `watch_questions` need a
named user token: a child credential can never answer or watch. The other six
(`list_questions`, `get_question`, `create_question`, `update_question`,
`withdraw_question`, `reply_question`) also accept a top-level agent's child
token, which reads and writes its own owner's questions and nobody else's.
`create_question` and `update_question` are that agent's alone, so a named user
is `permission_denied`; `withdraw_question` and `reply_question` take either
credential. An admin token gets no cross-owner widening, and a foreign question
id answers the same `not_found` an unknown one does.

Revisions. `answer_question`, `reply_question`, `update_question` and
`withdraw_question` each name the revision the caller saw, and a mismatch is
`Code::FailedPrecondition` with nothing written: re-read the question and decide
again, never retry blind. A question that is no longer open answers the same
code, so `err.code == Code::FailedPrecondition` is the test for "the question
changed". An ASKER's edit or reply bumps `rev`; an operator reply does not, so it
cannot invalidate an answer being given. Replies remain allowed on a final
question (they are stored and shown) but change neither the decision nor the
turn.

`open` is the only non-final state; `answered` and `withdrawn` are final, and
only an open question can be edited, answered or withdrawn. `answer_group`
answers exactly the questions listed, in one transaction: every id must be
distinct, in the group, open, waiting on the operator, at the listed revision
and carrying a recommendation, or the whole call is `failed_precondition` and
nothing is answered. It never adds a question the caller did not list.
`asker_closed` says the asking child is gone, so nothing delivered will reach
it: the record can still be answered or withdrawn, and a reply commits but
reaches nobody, so clients do not offer a reply box.

The watch. Every change carries the question's `seq`, and a change is applied
only when that `seq` is HIGHER than the one held for the question (a change
committed between the subscribe and the snapshot is delivered twice).
`Change::SnapshotEnd` (with `seq` 0) marks the end of the initial snapshot and is
sent even when the snapshot was empty. Every re-open starts a fresh snapshot and
replaces the view: clear what is held, apply the snapshot's upserts, and treat
the set as complete at the marker, which is also how a question removed while
the caller was away disappears. The watch is daemon-local, so a question written
through another daemon appears on the next re-open, and final questions are
paged with `list_questions`, never streamed. The daemon sends a heartbeat every
15 seconds while the stream is open, so an `idle` window of 45 seconds or more
ends the stream only when the daemon or the path to it has stopped; ignore
`Change::Heartbeat`. A client that fell behind ends with `resource_exhausted`,
and `watch_questions` re-opens neither: the caller re-opens for a fresh
snapshot.

Caps are refused with `invalid_argument` and never truncated: a title of one
line and 1 to 200 characters, a body of 1 to 16384 bytes, at most 10 options
whose keys match `^[a-z0-9]{1,8}$` and are unique, a label of 1 to 200
characters, `detail` and `reason` up to 4096 bytes, and reply and answer text up
to 8192 bytes. A string matching one of the owner's known secret values is
refused before anything is stored or delivered.

## Errors: nothing is retried

The `compact-` tag prefix is reserved for pre-compaction anchors. Callers cannot
create, replace, move, or untag those tags (`invalid_argument`); normal read and
fork visibility still applies.

Every failure is an `Error` carrying a Connect `Code` (snake_case on the wire,
`Code::as_str()`), the peer's message, and — when the peer attached a
`google.rpc.ErrorInfo` — its `reason`. Nothing in this crate retries.
`is_unavailable()` is the daemon-restarting signal a caller MAY retry on;
`is_unauthenticated()`, `is_not_found()`, `is_protocol_mismatch()` and
`permission_denied` are terminal. A question refusal's code is
`failed_precondition` for three different situations, so match the reason:
`is_question_stale()` (the caller named a revision the question has moved past),
`is_question_not_open()` (the question is final) and `is_question_group()` (an
`answer_group` precondition failed and nothing was answered). `kill()`,
`send()` and `resume()` on a Claude Code subagent's child id are
`invalid_argument` with reason `"native_subagent"` (a thread inside its parent's
process — the message names the parent to address instead); nothing in this
crate special-cases that per verb, so match the reason.

For a managed Daraja spawn, an error stating that the reservation status is
uncertain includes the allocated child ID and means no launch RPC was sent.
The reservation may still hold the name until daemon recovery. Inspect and
close it if it becomes visible before retrying with the same name.

A daemon authenticating several users isolates agents per owner: a non-admin
token gets `permission_denied` naming the child for any id it does not own
(foreign and unknown ids answer identically, so ids cannot be probed), and
`list_children`/`status`/`search`/`close_all_exited` answer for the caller's
own agents only. Admin tokens and the local unix socket are unrestricted. A unary call is bounded by
`Client::with_timeout` (30s default) and its expiry is `deadline_exceeded` —
but NOT `is_idle()`: the call's outcome is unknown, so never resend a `send` on
it (`Send` has no idempotency key; a resend can queue the message twice).

A daemon speaking another wire epoch is refused on EVERY response, unary or
stream (the stream's response headers included): a different
`Rafiki-Protocol` is `failed_precondition` with reason `protocol_mismatch`:
"daemon speaks rafiki protocol N; this client speaks 8, upgrade the daemon",
or "upgrade this client" when N is the newer one. A daemon whose API level
(`Rafiki-Api-Level`) is below `MIN_DAEMON_LEVEL` (8) is refused the same way:
"daemon speaks rafiki API level N; this client requires at least 8; upgrade the
daemon". An absent level header is `BASE_API_LEVEL` (8) and is never malformed,
and a higher level is never refused. `Client::daemon_api_level()` returns the
daemon's level from the latest response (`None` before the first one). The
constants `API_LEVEL`, `API_LEVEL_HEADER`, `MIN_DAEMON_LEVEL` and
`BASE_API_LEVEL` are pinned against `pkg/protocol/epoch.go` by
`epoch_matches_go`; see "The protocol epoch and the client API level" in
`docs/reference/control-protocol.md`. A MISSING epoch header is a
mismatch only when a Connect server answered (a 200, or an error body naming a
Connect code: a daemon from before the epoch). A non-200 that is neither came
from something in front of the daemon — a reverse proxy's 502 while rafikid
restarts — and is that status's error (`unavailable` for 502–504), so an outage
stays retryable instead of looking terminal. The daemon's own
`protocol_mismatch` refusal is passed through unchanged, since its message
("upgrade your rafiki client") is the more specific one. This client pins
epoch 8 for the private managed-Claude launch proof changes. Epoch 7 removed `Control.Note`. Epoch 6 made
`SetBudgetRequest.max_cost` `optional`: an omitted field is left unchanged and
an explicit 0 is still unlimited, so an old client's explicit 0 cannot be told
from "leave the cap alone".

A response body, or one stream envelope, over 64 MiB is `resource_exhausted`;
a length field is never trusted past that.

## Following the event feed

`follow_events(req, policy)` is the event feed a long-running consumer wants:
a `Following` stream of `Followed::Event(..)` and `Followed::Interrupted {
attempt, cause, retry_in }` that re-opens itself.

- **Cursor.** It records the highest ordinal yielded per child, and on every
  re-open sends them as `ordinals` with a `floor` at the newest server time it
  has seen (the `Date` of its last open, or a later event's `ts`). The daemon
  can replay retained events for children born during the gap that have not
  closed. `req.cursor` seeds the first open; unset means live. A live `child`
  subject reads `GetChild.latest_ordinal` first and opens from it, because an
  unnamed child subject replays from its oldest retained event.
- **Retention.** Replay returns only retained durable events. The daemon
  sweeps old rows (`RAFIKI_EVENT_RETENTION`, default 24h), so ordinals can
  have gaps. Close prunes one bounded page for non-script children. The
  sweep trims the remaining closed log to the highest ordinal, latest
  `turn_end` or `compaction_boundary`, and latest `child_closed` when present.
  Scripts keep their full event log even after close. Use `get_history` to
  refresh a conversation transcript, not the event cursor.
- **Idle** (`policy.idle`, default 30s) re-opens at once and silently.
- **Interruptions** (`unavailable`, a truncated stream, or a clean end) yield
  `Interrupted`, then re-open after a jittered exponential backoff
  (`initial_backoff` 500ms doubling to `max_backoff` 30s). Ephemeral events
  (`content_block_delta`) are not replayable. Drop partial text on
  `Interrupted`; a received `AssistantMessage` carries the full text.
  `max_retries` (default unlimited) bounds consecutive failures; an event
  resets the count.
- **Anything else is terminal**: `unauthenticated`, a protocol mismatch,
  `not_found`, `permission_denied`. It is yielded once and the stream ends.

`Client` is cheap to clone (it shares its connection pool), and the follower
owns a clone, so a `Following` is `'static` and `Send`.

## Raw streams: idle and resume

`stream_events(req, idle)` is one open, and nothing re-opens it. `idle` bounds
two waits — the response headers, and each next body frame. On expiry the
stream yields `deadline_exceeded` / "stream idle" (`is_idle()`) and ends. A
current daemon flushes `StreamEvents` headers at open, but an older one sends
them with the first message, so handle `is_idle()` at the open as well as on
each item. Other server streams still send headers with their first message.

A dropped connection, and any end without the Connect end-of-stream envelope
("stream closed without an end-of-stream envelope"), is `unavailable`: a
truncation, never a clean close. Only `None` from the stream, after a
flags-`0x02` end-of-stream envelope, is a clean end.

A durable `AssistantMessage`, `UserMessage` or `SystemMessage` event carries
in `Event.ts` the `created_at` of the `conversation_message` row that message
was persisted as, the same value `get_history` reports for it, so a message is
identified across a live stream and a history read by its `ts`. A `system`-role
row — a notice the child's harness injected (a heartbeat nudge, an environment
update), not something the user typed — arrives as `SystemMessage`, from the
stream and from `get_history` alike: it is history, and hiding it is a display
choice. Fundi children meet this today;
a claude child's live `ts` is still the claude stream's time, not the row's.
Rows written in one transaction share a `ts`, so match on `ts` plus position
and role. A fundi tool result is its own `UserMessage` (a `tool_result` block),
published in tool_use order; steers drained together are one merged event. A
`tool_result` block carries `started_at` and `ended_at` when the daemon recorded
when the call ran (both unset when unknown), so a history read still knows each
call's timing after a reload.

`message_delivered` (`pb::event::Payload::MessageDelivered`) is a durable
ACCEPTANCE RECEIPT, and it is not a message: `message_id` is the inbox row id
the send was given (`SendResponse.message_id`), and the event says the child's
harness took that message into a turn. It is not proof the model read it, not a
durability guarantee for the message itself, and it changes no inbox state.
A cursor can replay the receipt while the event is retained. If the same
receipt arrives twice, key any effect on `message_id`; treat an unknown id
or payload arm as a no-op rather than an error or a turn boundary. It is an ordinary `Followed::Event`, never an
interruption; a daemon that predates the event publishes nothing.

`get_history` returns the transcript along the conversation head's history, not
every stored row: a prompt retracted before it was answered, and the superseded
sibling reply a retry left behind, are omitted. A live `stream_events` feed
still shows such a branch as it happens, and a refetch drops it. Ordinals stay
strictly increasing along the returned page. A conversation id the daemon does
not hold is an error (`not_found`), never an empty page.

For live Claude Code messages and replay reconstructed from the transcript,
read `user_message.injected` for harness reminders and `user_message.content`
for user text, including messages sent mid-turn that Claude relays with a tool
result. This is the same split as `get_history`. Older inline replay events
retain the payload originally written.

Resuming by hand means calling `stream_events` again with `EventCursor` set
from the events already seen (`ordinals` for children you have seen, `floor`
for a child you have not). Never invent a cursor of 0 — 0 is a real ordinal.

Every TCP connection the client dials has keepalive on (30s, probing every
10s), so the OS notices a dead peer without protocol traffic. There is no
keepalive frame on the wire: Connect defines none, and every rafikid face is
HTTP/1.1.

`is_idle()` is a flag only the stream's own idle window sets: an
`Error::new(Code::DeadlineExceeded, …)` is a unary timeout and is never idle.
A consumer whose tests fake `stream_events` builds the real one with
`Error::stream_idle_for_tests()`, under the `test-util` feature, enabled from
`[dev-dependencies]` only:

```toml
[dev-dependencies]
rafiki = { git = "https://github.com/graveland/rafiki.git", tag = "…", features = ["test-util"] }
```

Two ordinal spaces exist and must never be mixed: `GetHistory` events are
`conversation_message` ordinals, the event feed's `Event.ordinal` is the
event-log ordinal.

### Quiet-worker advisories

`StreamEvents` and `GetHistory` preserve `worker-silence` as the injected
block's kind, separate from user-authored content. Injected kind names are
strings, not a closed decoder enum.

The advisory reports an interval without observed progress, not a death or
stop determination. It does not reassign work. It is a durable, non-steering
prompt; a budget-held parent receives no wake until the hold clears.

## Generated types: `make proto`

`sdk/rust/rafiki/src/gen/` is generated by the `rafiki-gen` binary (this
workspace) from `proto/rafiki/v1/{control,event}.proto` and
`proto/rafiki/daraja/v1/daraja.proto`, and is **committed**. `make proto`
regenerates it together with the Go code and the Python types, so no SDK can
lag the wire. Use `..Default::default()` in generated request and response
struct literals so additive Control fields do not break compilation. Never
hand-edit a generated file: `make proto` followed by
`git diff --exit-code -- sdk/rust/rafiki/src/gen` is the check that they match
the protos.

## Checking

```bash
make check-sdk-rust       # cargo fmt --check, then test + clippy -D warnings (--locked --all-features)
make check-sdk-rust-live  # one command: a scratch daemon plus the loopback MCP OAuth fixture
```

`make check-sdk-rust` is offline: the transport tests run against an
in-process hyper server on `127.0.0.1:0`, and the live-daemon tests in
`tests/daemon.rs` report as ignored. Neither it nor `make check` needs anything
below.

### The live run: `make check-sdk-rust-live`

One command reproduces the live-daemon tests from a clean checkout. It builds
`rafikid`, `rafiki` and `test/livefixture` **from this tree** (never a `$PATH`
binary), isolates `HOME` and every XDG base under a temp dir, migrates the
database named by `RAFIKI_TEST_DSN` (override with `RAFIKI_SDK_LIVE_DSN`),
mints a user token with `rafikid user create --token`, writes a scratch
`rafikid.toml` carrying the operator `[mcp_oauth]` allowance loopback and
cleartext need, starts the daemon and the fixture, waits for the control
socket by making one authenticated Connect call, enrolls one executor for the
run's own machine (the executor pool is on, and a spawn needs a live member),
then runs `cargo test --locked --all-features --test daemon -- --ignored`.
Everything it started is torn down on every exit path; `RAFIKI_SDK_LIVE_KEEP=1`
keeps the scratch tree (with the daemon and fixture logs) for debugging.

It needs cargo, Go and the disposable database. Each missing piece is a loud
failure naming the fix, never a skip: a live run that silently passes nothing
is the defect this command exists to prevent.

`test/livefixture/main.go` is a loopback origin that is both a protected MCP
resource and its own authorization server: RFC 9728 protected-resource
metadata, RFC 8414 authorization-server metadata, RFC 7591 dynamic client
registration, a scripted `authorize` that answers with the 302 a consenting
browser would follow (so no browser or person is involved), a code exchange
with a rotating refresh token, RFC 7009 revocation, and a real MCP SDK server
with one tool. **No real vendor account is involved and no request leaves the
loopback interface.** It is checked in as a command (not a throwaway file) so
this run is reproducible from a clean checkout.

It also answers a small test control surface on the same origin, because two of
the claims the run makes are only observable from the authorization server's
side: `GET /_state` reports the token exchanges it served (which refresh token
was presented and what replaced it), the revocations it received with their
`token_type_hint`, every MCP request with the bearer it carried, and which
access tokens are still valid; `POST /_expire` invalidates every access token it
has issued. A login's access token is issued with a ONE-SECOND lifetime — the
only lever a fixture has on the daemon's refresh decision, since a 401 is
answered with the login hint rather than a refresh — so the next MCP-backed call
must refresh, and the run asserts the rotation and the refreshed bearer.

The follower and history tests are the reason the driver also provisions state:
four of them follow, page and replay CHILD HISTORY, which needs a child that is
not working and has at least two durable events. The driver spawns a fundi child
detached, drives two SCRIPTED turns through it (`--fake-turns` swaps the sender,
so no provider is called and no key is needed), waits for both to land, and kills
it — the child then sits `exited` with an ordinal. If that cannot be done the run
FAILS; it does not run those tests against a daemon that cannot satisfy them and
call the result an outcome.

So every ignored test passes in this run, and the driver requires exactly that:

- the four MCP OAuth tests: `a_live_daemon_starts_and_completes_an_mcp_login`,
  `a_live_daemon_logs_out_an_mcp_grant` (which also asserts the upstream
  revocation arrived, naming the token type),
  `a_live_daemon_refreshes_an_expired_mcp_grant` (a fundi spawn materializes the
  server's tools through the stored grant after the token was forced to expire,
  and the refreshed bearer is the one the fixture saw), and
  `a_live_daemon_refuses_an_mcp_login_for_an_undeclared_server`;
- `a_live_daemon_answers_a_unary_call` and
  `a_live_daemon_refuses_a_stale_client_on_both_codecs`;
- the four history tests, against the provisioned child:
  `a_live_stream_idles_and_resumes_from_its_cursor`,
  `a_live_follower_reopens_across_idle_windows_without_repeats`,
  `a_live_child_follower_never_replays_history`, and
  `a_live_history_pages_backwards_without_gaps_or_repeats`.

There is no allowlist and nothing is expected to fail. The driver requires the
passed set to equal the expected ten EXACTLY, the harness summary to agree with
the per-test lines, no test to fail, and cargo's exit status to be 0 — so an
extra or missing test, a harness that ran nothing, a build error and a
regression all fail the run. `test/livefixture/run.sh --check-outcome
<cargo-log> [exit-status]` runs that classification alone — no database, no
daemon, no cargo — so the rule itself is testable.

For a daemon of your own, or to run one test alone, use the plain `cargo`
invocation the driver makes:

```bash
cd sdk/rust
RAFIKI_SDK_TEST_URL=unix:///…/controller.sock RAFIKI_SDK_TEST_TOKEN=… \
  cargo test --locked --all-features --test daemon -- --ignored
```

The tests otherwise only read: a unary call, a stream that replays a child's
recent events, idles and resumes from its cursor without a repeat, a follower
that does the same across several silent idle re-opens, a live child follower
that never replays history, backward `GetHistory` paging checked against one
unbounded read, and the daemon's own epoch refusal on both codecs (sent through
`Client::with_wire_epoch`, which exists only under the `test-hooks` feature —
never enable it in a consumer). The MCP OAuth tests are the exception: they log
in and out explicitly, and one of them spawns a fundi child with the fixture's
MCP config and kills it again — with no prompt, a spawn does no model call, and
the tools it materializes are what prove the refresh. A daemon NEWER than the
client cannot be provoked live; the stub tests cover it.

`cargo tree -i aws-lc-rs` must keep reporting nothing: the crate builds TLS
with rustls + ring only, so it can be a dependency of a consumer that forbids
aws-lc-rs and native-tls.

## Control memory requests

A memory key is a full dot-separated path, such as `infra.notes`. Set
`GetMemoryRequest.path` or `PutMemoryRequest.path` to that full key. For
moves and copies, set `from_path` and `to_path` to full keys, for example
`infra.notes` and `infra.archive.notes`.

The daemon returns `invalid_argument` for explicit memory keys, watch prefixes,
and recall `under` filters rooted at the exact label `shared`.

A put with a body over 16,384 bytes returns `InvalidArgument`; use `meta.ref`
to point to a larger document. A put returns `invalid_argument` for a
single-label key, `projects.<slug>`, `child.<id>`, any key ending in the
label `auto-load`, or any key starting with the label `shared`. Puts under
`child` require `child.c_<id>.<leaf>` or a deeper key. A put updates the live row in place,
sets expiry, and refreshes verification. An identical put leaves the update
timestamp unchanged.
For `Client::put_memory_guarded` (`PutMemoryGuarded`), set
`expect_memory_id: Some(row.id)` and `expect_version: Some(row.version)` in the
`PutMemoryRequest`. A missing or replaced row returns `failed_precondition`
even if the version matches. For create-only writes on the same method, pass
`expect_version: Some(0)` and no ID. A positive version with no ID is also
accepted, but it cannot detect a replacement at the same version. Older
daemons return `unimplemented` without writing. Never fall back to `PutMemory`, whose
optional guard fields may be ignored by older daemons.
`GetMemory`, operator `RecallContext`, tree listings and searches do not
refresh `read_at`. Child credentials can refresh it with `RecallContext`.
`MemoryTreeRequest` supports `expired_only`, `unverified_since` and
`unread_since` filters across the subtree, plus a `meta_json` JSON object
containment filter (empty string means no metadata filter). Set `limit: 200` (the maximum) or a
smaller positive value to request pages. Zero without a filter or page token
preserves the unpaged listing. Large rows can shorten pages; an oversized
row marked `truncated` retains its full byte `size` and carries a
`truncation_hint` pointing to `GetMemory`. Pass `next_page_token` as `page_token`
on the same query until the response token is empty. Pages are live, not a
snapshot. For filtered pruning, require `MemoryTreeResponse.filters_applied`
on every page before using its rows to select memories for deletion. Older
daemons can omit the acknowledgment even on a successful filtered request.
Use `MoveMemoryRequest.expect_source_id: Some(id)` to refuse a
missing or replaced source with `failed_precondition`.

`Client::memory_paths_page` sends one `MemoryPathsRequest`. Set `children`
to list immediate child nodes. Each row in `paths` reports counts at and
below the node. `memory: true` marks a live memory key at the node itself,
even when that node has descendants. An unpublished instruction entry
awaiting review also has `memory: true`, but `GetMemory` returns `not_found`
for its path until the entry is approved. Repeat the query with `page_token`
from `next_page_token`;
an empty token ends the walk. For subtree deletion, use the target node's
`memories` count, not the number of loaded rows. A mismatch requires fresh
user confirmation.
A timed-out page returns Connect `deadline_exceeded` with message
`memory path page timed out`. An unpaged timeout has the same code without
the page timeout message. An unpaged request exceeding 200 nodes or the
16 MiB page budget returns `invalid_argument` and no partial rows. Narrow
the prefix, lower depth, or set a positive `limit`.

The hand-written Control client calls the memory edit, append, verify, path
listing, move, copy, and bulk or subtree tombstone RPCs. The generated request
and response types include conditional puts (`expect_version: Option<i64>`),
expiry, tree previews, and memory-only recall filters. `DeleteMemoryTreeRequest`
requires `expect_count: Some(n)` with a nonnegative count from a prior listing
(`Some(0)` is explicit; `None` is refused). On mismatch the response has
`actual_count: Some(live_count)` and deletes nothing. On success `actual_count`
is `None` and `deleted` reports the number tombstoned.

The generated Control types include `WatchTreeRequest` and `TreeChange` for
the live owner-scoped `WatchTree` stream. Pass a path prefix or omit it to
watch the entire tree. Subtree deletions also reach prefixes below the deleted
root. Refresh the tree after reconnecting; changes are not replayed. At the
HTTP layer, `Rafiki-Watch-Ready: 1` is an optional response header sent after
subscription, even when no change has arrived. It does not change the SDK
event stream.

### Task ledgers

The daemon rejects explicit ledger scopes and prefixes rooted at `shared`.
`AddTasks` also rejects an exact `auto-load` label anywhere in the scope.
These refusals return `invalid_argument`.

`ListTasks` accepts `ledger` for an exact scope or `scope_under` for a subtree
in the caller's own task namespace. A per-child secret without a user owner
cannot authenticate; the local socket without a token keeps operator access.
These selectors and the legacy
`owner_child_id` and `conversation_id` selectors are mutually exclusive.
The legacy selectors resolve the whole child ledger; a native Claude thread
has no ledger of its own. `TaskRow.conversation_id` remains optional creation
provenance. An operator may omit all selectors for the cross-ledger view.

For one page, send a `ListTasksRequest` with `ledger` or `scope_under` and
`limit`. Pass the response's `next_page_token` back as `page_token` to
continue. Tokens stay bound to the same owner, selector and filters.
An empty token ends the listing; legacy selectors do not continue.

The generated Rust types cover `AddTasks`, `UpdateTasks`, `DropTask`,
`ClaimTask`, `ReleaseTask`, `SetTaskBlockedBy`, `SetTaskName`, `TaskFrontier`,
`SetTaskContent`, and `ListLedgers`. These RPCs require a user token or the
local Unix socket. To replace only an existing task's content in the caller's
ledger, call `Client::unary` with `SetTaskContent` and a
`pb::SetTaskContentRequest { ledger, r#ref, content }`.

### Preview the memory block

Use `render_memory` with locally gathered `MemoryProjectFacts` to preview the
caller's top-level memory block with a user credential. Pass `facts_error` when
fact gathering fails to render only `user.*` with a diagnostic. Use `section`
`index` for index text only; `stats` still describe the full block. The daemon
returns `invalid_argument` for more than four markers, 1,024 remotes, 512 KiB of
aggregate fact string data. `facts_error` is truncated to 1 KiB of valid
UTF-8, not rejected; use a non-sensitive diagnostic because the bounded text
is returned in the response. On updated daemons, malformed network remotes
are skipped while valid facts still match. The response reports one sanitized
problem for the rejected remotes. File URLs, local paths, and Git remote-helper
URLs (`<transport>::<address>`) are ignored quietly.
Never put credential-bearing URLs in SDK requests.

On a guarded daemon, `section = "auto-load"` selects just the instruction
text. Set `facts.machine_name` to the executor's machine name (not its ID)
for machine-specific directory matching. `include_pending` is a hypothetical
preview for a named human, not an approval. Leave `preview_profile = None`
for the interactive defaults. For a child with no tools, for example:

```rust,no_run
# use rafiki::{pb, Client};
# async fn preview(client: &Client) -> Result<(), rafiki::Error> {
let result = client.render_memory(&pb::RenderMemoryRequest {
    section: "auto-load".into(),
    preview_profile: Some(pb::MemoryPreviewProfile {
        kind: pb::MemoryPreviewKind::Child as i32,
        tool_subset: Some(pb::MemoryPreviewToolSubset::default()), // None uses defaults
    }),
    ..Default::default()
}).await?;
# Ok(()) }
```

The response exposes stats, matching candidates, sizes and omissions per
entry, and pending proposals if requested. Keep pending text in human review,
not in injected prompts or logs.

### Review, identity, trash, and subtree moves

All these `Client` methods accept a generated `&pb::*Request` and return a
typed `Result<pb::*Response, Error>`:

| Method | Contract |
|---|---|
| `list_pending_memories` | Named-human review page; continue with `next_page_token` on the same query. |
| `approve_memory`, `reject_memory` | Pass the reviewed row's ID, exact `i64` review generation, and both SHA-256 strings verbatim. The response's live row may be `None`. |
| `put_project_identity` | Replace both sets of project directory/remote mappings; empty sets clear them. |
| `list_memory_trash` | Page through owner trash, optionally filtered by batch. Timestamps remain protobuf timestamps. |
| `restore_memory` | Set `restore_memory_request::Target::Id` or `Target::BatchId`. Selection applies to a batch; set `restore_as_path` to a full destination key when restoring one row under a different key. Inspect `conflicts`: a conflicting batch restores nothing. Legacy unstamped deletions are absent from trash and return not found on restore. |
| `move_memory_tree` | Send source and destination, or only an inverse batch ID for undo. Inspect conflicts, count mismatch, batch ID, counts and warnings. |
| `delete_memory_tree`, `delete_memories` | Full deletion receipts; inspect conflicts and any mismatch rather than treating a zero deletion count as success. |

`None` omits optional scalar fields, unlike `Some(0)` for a confirmed count
or `Some(false)` for `lift_caps`. Only named humans can lift caps. Stale
review, pending lock, and lifecycle conflict all use `Code::FailedPrecondition`.
When supplied, match `Error::reason` on `memory_stale_review`,
`memory_pending_locked`, or `memory_lifecycle_conflict`. Older daemons can
return `None`; do not parse the message or assume which refusal occurred.
On a stale review, re-read and make a fresh decision. The client does not
retry or fall back to an older write RPC on any error.

For a pending, profile, or machine-specific preview, the SDK first calls
`RenderMemory` with only `section = "auto-load"`. Older daemons reject the
section (`InvalidArgument`), and not-yet-enabled daemons refuse it
(`Unavailable`), rather than leaving the SDK to assume they honor the
additive fields. A plain `auto-load` request provides the same check. The
actual request still authorizes pending data separately from the probe.

`RenderMemory` remains a user-only RPC. A child preview profile simulates a
child's render for an authorized interactive caller; it does not grant
access to child credentials, which still receive `PermissionDenied`. The
probe does not add a named-human review check; `include_pending` on the
actual preview still requires a named human.

Before `lift_caps = Some(true)` on either existing delete route, the SDK calls
`ListPendingMemories` with limit 1. Both requests use the same transport and
credentials. The review probe requires a named human and an installed review
backend; it is not an attestation of the destructive backend. An empty page
passes, but errors stop the operation before delete. Both probes add one
read, discard results, never cache success, and preserve errors without retry
or fallback. Default preview and unlifted deletes do not probe.

This detects a consistently old daemon, not routing to a different backend
between the probe and the requested RPC or the presence of older writers.
Use a stable upgraded endpoint, never a mixed-version pool. Drain all old
writers and renderers before enabling the new behavior; the stopped-writer
fence is mandatory. Unprobed legacy deletes cannot prove cap enforcement or
restorability.

A target-only unconfirmed executor-hosted Claude stop returns an RPC error.
Sweeps continue past exited rows with unconfirmed stops and return their IDs
in `stop_unconfirmed_ids`, separate from the children the sweep stopped.
This includes exited hosted rows owned by another daemon, whose Hosts are
not contacted. A wrapper exit alone does not confirm the stop.


`Close` finalizes an exited child; it does not stop a live process. For an
exited managed Claude compaction recovery, Close can succeed without a remote
stop receipt. The daemon retains the unconfirmed-stop diagnostic; there is no
new field in the Close response. A caller composing Kill then Close should
continue only on `child_exited` or `exited_stop_unconfirmed`, not on unrelated
Kill failures. Do not interpret either Close or the latter error as proof of
remote stop.

A standalone Kill that returns `exited_stop_unconfirmed` does not confirm
process exit. If managed Claude compaction recovery still holds the child when
Kill takes the lifecycle claim, Kill intent survives daemon restart and never
authorizes an automatic successor. If recovery finishes while Kill waits, Kill
still checks and stops the current launch. For a tracked recovery runner,
success requires exact executor reaping and settlement releases the hold.
Explicit Resume can attempt a fresh session on the pinned executor without
waiting for remote stop proof; the old session stays fenced and the stored
hand-over goes first. The fresh attempt gets a new hand-over delivery window.
If recovery Close already committed but local cleanup is pending, Kill returns
`child_exited` without contacting the executor.

For operator-driven model switches, `SpawnRequest::carry_schedules_from` moves open schedules from the
original child to the new child. It is independent of the history fork; omit
it for ordinary forks so schedules stay with the source.

`SpawnRequest::adopt_children_from` is also operator-only and re-parents open
workers independently of schedule carry and history forking. The live stream
reports the direct workers in `ChildSpawned::adopted_child_ids`.
