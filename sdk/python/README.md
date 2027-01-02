# rafiki-py — rafiki's Python SDK

A Connect client for the [rafiki](../../README.md) control plane: enough to
drive rafiki from Python — spawn children, wait for them to settle, read
their transcripts — and, inside a script child, everything a script needs to
talk back: `report`, `receive`, `result`.

Two dependencies: `httpx` and the standard library. No grpc, no protobuf
runtime. The message types in `rafiki/_gen/` are dataclasses generated from
`proto/rafiki/v1/*.proto` by `make proto` (the generator lives in
`cmd/protoc-gen-rafikipy`), so the SDK cannot lag the wire: the same `make
proto` run that regenerates the Go code regenerates these.

```bash
pip install ./sdk/python      # from a repo checkout; or: PYTHONPATH=<repo>/sdk/python
```


`Close` gives the exit handler time to finish before trying to finalize the
child. A live child, an unfinished exit, or a competing lifecycle operation
returns `not_exited`. Resume is refused while finalization or another relaunch
holds the lifecycle claim, and a tombstoned child cannot be resumed.

## Building a client

```python
from rafiki import Client, ConnectError

# Inside a script child: the per-child unix socket in RAFIKI_CHILD_CONNECT.
# The socket is the credential — no token is ever sent.
c = Client.inside()

# Standalone: resolve a profile exactly the way the CLI does (pkg/profile is
# the only resolver; the SDK shells out to `rafiki profile show -o json`
# rather than parsing profile files).
c = Client.from_profile()            # the current profile
c = Client.from_profile("work")      # a named one

# Explicit: a unix socket path, unix://, http+unix://, or an http(s):// URL.
c = Client("/run/user/1000/rafiki/controller.sock", token=...)   # local
c = Client("https://rafiki.example.net", token="rfk_...")     # remote
```

`from_profile` needs a `rafiki` binary on PATH built recently enough to
honor `-o json` on `profile show`; the error says so when it isn't.

## The verbs

`client.resume(child_id, api_key=None)` returns the resumed child ID and
emits `RafikiResumeWarning` for non-fatal relaunch diagnostics. Clients
following `StreamEvents` can also receive child-scoped `warning` events. A
memory omission warning means that relaunch withheld a saved, eligible,
nonempty block, not that the child started without one.

`client.set_settings(child_id, executors=..., secrets=..., claude_mcp_servers=...,
claude_tools=..., tools=..., mcp_servers=..., skills=..., provider_keys=...,
notify=..., context_warning=...)` is
operator-credential-only (a child credential
is refused). It replaces only the fields you pass: `None` leaves a field
unchanged, `executors`, `secrets`, `claude_mcp_servers`, `claude_tools`,
`tools`, `mcp_servers` and `skills`
are lists (`[]` is a present
empty set meaning none); `claude_mcp_servers` names Claude Code's own MCP
servers a claude child gets (server names or `server/tool`, or `["all"]`),
and `claude_tools` its built-in tools; both are refused for another kind.
`mcp_servers` selects which of rafiki's own MCP servers the agent reaches (a
pattern, or `server/tool`) and is accepted for a fundi and a claude agent: a
fundi agent runs them itself, a claude agent reaches them through the daemon's
gateway. `tools` (built-in tools) and `skills` apply to a fundi agent alone.
All three take the same tri-state, with `["all"]` for everything. A fundi
agent's edit applies when the current turn ends, or at once when the agent is
idle, and never wakes it; the request's tool list does not change, so the
prompt cache survives. A claude agent's `mcp_servers` edit joins the relaunch
its own tool selection already takes: the process stops and resumes on the
same session once it is idle and its own tasks have ended, which costs one
uncached read, and an exited claude child only stores it. `provider_keys` is a
dict mapping provider name to key
name (or `"central"`) and a present map replaces the listed providers while
keeping the others, `notify` is `"all"` or `"result"`, and
`context_warning` is `"default"` to clear the setting, or a decimal fraction
of the model window from 0.3 to 0.9 (the level at which the daemon warns the
child to compact). Anything else raises `ValueError` before any request. At
least one field is required, or `ValueError` is raised before any request.
The response echoes only the fields carried, holding the values now stored,
with `context_warning` echoed as `"default"` or the stored fraction.

Every method maps to one Connect RPC of `rafiki.v1.Control` — see
`docs/reference/control-protocol.md` for the wire contract each one rides.

`client.get_context_breakdown(child_id)` describes an agent's last completed
request: `prompt_tokens` (what the provider reported; 0 means it reported
nothing), `overhead_tokens` (what the request carried before any
conversation), `context_window`, `context_warning_tokens` (the prompt size at
which the existing context warning fires, 0 when it is off or the window is
unknown), the `groups` it splits into, the `largest` single blocks of the
conversation, and the current overhead `warning`. An
agent that has not completed a request yet raises `ConnectError` with code
`failed_precondition`, and an older daemon that does not serve the verb raises
`unimplemented`. A child credential reads what `AuthorizeRead` admits and a
non-admin user reads only its own agents, exactly as `get` does.

```python
child = c.spawn("one turn, please", kind="fundi", labels={"team": "infra"})
#                 └ prompt: spawn alone starts no work; this is sent
#                   as the child's first message (an inbox row)
# `skip_derived_index=True` makes the recall indexer skip embedding and
# summarising this child's conversations — and every descendant's; keyword
# (BM25) search and window extraction still work. It is inherited down the
# subtree and never clearable beneath a parent that set it.
quiet = c.spawn("audit this", kind="fundi", skip_derived_index=True)

# `notify="result"` wakes the spawner only for a recorded result, a question
# the child asked or revised since its last settle, a turn error, the child's
# own budget cap, or exit/failure; the default (unset, i.e. "all") wakes it on
# every settle and heartbeat, except a turn that ends while the child waits on a
# background job or on a child of its own that still has work, which uses
# the "result" list under either policy (the child is waiting, not settled). Set at spawn and not inherited;
# only an operator's set_settings changes it later. Anything else raises
# ValueError.
coordinator = c.spawn("run the plan", kind="fundi", notify="result")

# Operator-only child settings: pass only the fields you are changing. None
# leaves a field unchanged, secrets=[] means none, and at least one is required.
c.set_settings(child, executors=["greyshift"], secrets=[], notify="result",
               context_warning="0.6")

# `executors` names the executors the child may address (machine labels or
# ids), chosen from the spawner's own set; a one-member set needs no `executor`
# argument on workspace tools, a larger set makes every call name one. A bare
# string raises TypeError. `["all"]` gives the child every executor of its owner
# and is accepted only from an `all` spawner. Omitted, the child gets its
# spawner's home executor (a top-level spawn defaults to `all`).
pinned = c.spawn("check the build", kind="fundi", executors=["greyshift", "fedora"])

# An executor that lacks the requested `cwd` can use its root until it exists.
# A fundi spawn with no probe answers starts unbound; only answered misses refuse.
# `home_executor` names (machine label or id) the preferred project executor
# and is not a default for tool calls. It must be in the child's reachable set or the
# spawn is refused. Unset lets the daemon resolve a home itself.
# Non-fatal spawn diagnostics (a selector matching no live executor yet, no
# home executor resolved, a home executor not connected) come back as
# `RafikiSpawnWarning` warnings, never as an exception.
on_workstation = c.spawn("check the build", kind="fundi", home_executor="greyshift")

# `workspace_tools="rafiki"`, for a claude child, disallows Claude Code's
# built-in Read/Write/Edit/Bash and serves rafiki's executor-routed tools over
# MCP instead; "native" pins the built-ins. Left unset is the daemon's DEFAULT:
# rafiki wherever it can serve that, the built-ins where it cannot. Fixed at
# spawn (launch argv); an explicit "rafiki" is refused for other kinds and
# without an executor pool rather than downgraded.
remote = c.spawn(preset="impl", kind="claude", workspace_tools="rafiki")
# `preset_kind_override=True` applies a preset to a spawn of another `kind`
# (the kind wins; the preset's model/provider are skipped).

# With a user or script credential: "prompt" (queues, the default), "steer",
# "abort". Returns the inbox row id, or "" when nothing was queued (a
# handled /exit or /model command).
c.send(child, "and a second turn")
kids = c.list(labels={"team": "infra"})   # status-filtered server-side,
                                          # label-filtered client-side
# `scope` changes only a CHILD credential's list: "subtree" (the default when
# unset) is its own subtree, "owner" every agent its owner owns — siblings and
# its owner's other trees included. For a user, admin or unix-socket caller
# both are no-ops. Each summary carries `in_subtree`, set only on a child's
# "owner" list; any other scope name raises ValueError.
everyone = c.list(scope="owner")
one  = c.get(child)                       # status, cost, latest_ordinal, result, parent_child_id ("" if top-level)

for settle in c.settled([child]):         # yields Settle(child_id, state)
    print(settle)                         #   as each child reaches idle/exited
                                          #   ("closed" if it was finalized)
states = c.wait([child], timeout=120)     # {"c_...": "idle"} once all settle

transcript = c.export(child)              # the child's decomposed transcript (fundi or claude; last assistant turn = the answer)
page = c.get_history(child, limit=50)     # the newest 50 transcript events, oldest first, each with ts;
                                          #   (system rows come back as SystemMessage, not UserMessage, and
                                          #   a UserMessage splits harness-injected text into `injected`)
older = c.get_history(child, limit=50, before=page[0].ts)
                                          #   page backwards with the oldest ts held (an empty page is
                                          #   the start; a page never splits events sharing a ts)
models = c.list_models()                 # catalog rows: context_window etc., before you spawn
names = c.list_builtin_tools()           # fundi's built-in tools: name, summary
tools = c.list_claude_tools(child)       # what Claude Code would load for a claude
                                          # child on its machine: servers (name,
                                          # short_name, status, tools), builtins,
                                          # listed_at; refresh=True asks again.
                                          # No model is called. Pass spawn={...}
                                          # instead of a child_id for a claude
                                          # agent that does not exist yet: the
                                          # answer is for the machine, directory
                                          # and preset that spawn would use, with
                                          # chosen_mcp_servers, chosen_tools,
                                          # choice_source (request, preset or
                                          # default) and machine filled. Nothing
                                          # is started or stored; choice_only=True
                                          # answers the choice without asking the
                                          # machine (no servers, builtins,
                                          # listed_at and no cwd needed).
agent_tools = c.list_agent_tools(child)  # what an agent's tools could be, for
                                          # a fundi or a claude agent: every
                                          # built-in tool, the owner's MCP
                                          # servers with their tools, and the
                                          # skills, each with its bytes and
                                          # whether it is active, plus
                                          # chosen_tools, chosen_mcp_servers,
                                          # chosen_skills. A claude agent gets
                                          # servers and chosen_mcp_servers
                                          # alone (its own tools are Claude
                                          # Code's; list_claude_tools answers
                                          # those). No model is called;
                                          # refresh=True connects to each server
                                          # instead of using its saved list.
transcript = c.export_conversation(conv)  # any readable conversation, by its id
rows = c.conversation_search(text="x", source="claude", limit=50)
                                          # conversations (id, name, turns, cost,
                                          # first_message, created_at, closed_at);
                                          # a user credential reads all of its
                                          # owner's, and a child credential reads
                                          # its owner's whole corpus — its own,
                                          # its subtree's and other agents' alike
rows = c.conversation_search(since=dt, until=dt)  # datetime bounds on turn
                                                  # activity; None means unbounded
page = c.list_conversations(limit=50)     # one tree level of ConversationListing rows
                                          #   (id, name, model, owner, created_at,
                                          #   last_activity, closed_at, turns,
                                          #   cost_usd, child_count, and the linked
                                          #   agent's child_id/child_name/kind/state)
                                          #   plus next_cursor; parent_conversation_id=""
                                          #   is the TOP LEVEL, so walk the tree level by
                                          #   level through each row's id and child_count
rows = list(c.iter_conversations(states=["open"], name_contains="review"))
                                          # the same filters, paged for you: a
                                          #   GENERATOR of rows, following
                                          #   next_cursor to the level's end, so
                                          #   materialise it before indexing
                                          #   (or `for row in ...:` it)
hist = c.get_history(conversation_id=rows[0].id)  # read a transcript directly
                                              #   by its conversation id (exactly
                                              #   one of that and the child id,
                                              #   ValueError otherwise)
ver  = c.status().version                 # daemon version (user credential only)
c.stop(child)                             # graceful, then the kill ladder;
                                          # carries a per-call read timeout of
                                          # shutdown+kill windows + 30s slack

# Presets (owner-scoped; a child credential may read, only a user may put).
# put_preset takes a PresetRow or `rafiki preset get -j`'s dict shape:
# tools/skills/mcp_servers absent = the kind's default, [] = none.
# claude_mcp_servers/claude_tools/secrets absent = the preset does not set it
# (the spawn default applies), [] = none.
# provider_keys absent = the preset does not set it, {} = an explicit empty
# selection; a child credential never sees a preset's key names.
seats = c.list_presets("review:")         # latest live row per name
seat  = c.get_preset("review:reviewer")   # not_found raises ConnectError
c.put_preset({"name": "review:reviewer", "kind": "fundi", "model": "...", "skills": []})

# Secret definitions (user credentials only; the owner is always the caller).
# A definition names fields and their env vars; a value is write-only: no verb
# ever returns one, and has_value names only the KEYS that have a sealed value.
c.put_secret_definition({
    "name": "github",
    "description": "PAT for brentg/* repos",
    "source": "rafiki",
    "fields": [{"key": "token", "env": "GH_TOKEN"}],
})
c.put_secret_value("github", "token", b"ghp_...")   # bytes or str; returns the version
rows = c.list_secret_definitions()                  # rows[0].has_value == ["token"]
c.delete_secret_definition("github")                # tombstone; values are deleted

# Import a Vault tree: one vault definition per key one level under a KV v2
# read path (<mount>/data/<path>). The description and field mapping come from
# the entry's custom_metadata (`description`, and `rafiki`: JSON
# {"fields": {key: ENV}, "no_scrub": [key]}); an entry without a mapping exposes
# every field. A name you already have is reported in existing and left alone.
out = c.import_secret_definitions("secret/data/team/creds")
print(out.created, out.existing, [(s.key, s.reason) for s in out.skipped])
# No prefix searches <mount>/data/<you>/ and <mount>/data/shared/. update=True
# rewrites existing definitions from their entry's metadata and, with no prefix,
# re-reads every vault definition you have (an entry that is gone is in
# out.missing, never deleted).
out = c.import_secret_definitions(update=True)
print(out.updated, [(m.key, m.reason) for m in out.missing])

# `secrets` on a spawn is the child's secret set as patterns ("all", a name, or
# a glob). None leaves it unset so the child inherits its spawner's set (none
# for a top-level spawn), [] means none, and a list is that set. A child can
# narrow what it was given but never widen it.
remote = c.spawn(preset="impl", secrets=["github", "aws-*"])

# `mcp_servers` on a spawn is the child's MCP server set as patterns ("all", a
# definition or central entry name, or a glob). None leaves it unset (the
# preset, profile and inheritance apply), [] means none, and a list is that
# set. A child can only narrow what it inherited.
mcp_child = c.spawn(preset="impl", mcp_servers=["all", "linear-*"])

# `claude_mcp_servers` names which of Claude Code's own MCP servers a claude
# child gets: server names, or server/tool. None takes the preset's, then the
# daemon's default (claude_docs for a top-level child, none for a subagent),
# [] means none, and ["all"] keeps everything. `claude_tools` does the same for
# its built-in tools (default Skill, WebSearch, WebFetch and TaskStop, plus
# Claude Code's file and shell tools in native workspace mode).
claude_child = c.spawn(preset="impl", kind="claude", claude_mcp_servers=["linear", "docs/tool"],
                       claude_tools=["all"])

# MCP definitions (user credentials only; the owner is always the caller).
# Header and env values may hold {secret:name.field} references, never a
# secret. A failed connection is an answer, not an error.
row = c.put_mcp_definition({
    "name": "linear-acme",
    "method": "http",
    "url": "https://mcp.linear.app/mcp",
    "headers": {"Authorization": "Bearer {secret:linear-acme.token}"},
})
listing = c.list_mcp_definitions()          # listing.rows and listing.central
outcome = c.test_mcp_definition("linear-acme")  # outcome.ok, .error, .tools, .took
c.delete_mcp_definition("linear-acme")

# Provider keys (per-user API keys; the owner is always the caller, and no RPC
# returns a value: a row carries only its last four characters as `hint`).
row = c.put_provider_key("openrouter", "acme", "sk-...", make_default=True)
keys = c.list_provider_keys()               # rows, background_spend, central_providers
c.set_default_provider_key("openrouter", "acme")
out = c.delete_provider_key("openrouter", "acme")  # not deleted while in use;
                                           # out.in_use_by lists the live agents
c.delete_provider_key("openrouter", "acme", force=True)
c.set_background_spend(False)              # never spend these keys on summaries/embeddings

# Push notifications to the caller's own phones. An app does this; a script can
# list and remove phones and test them.
setup = c.push_setup()                     # setup.off says why the daemon does not push
for phone in c.list_push_devices():        # phone.state: PUSH_DEVICE_STATE_ACTIVE, _GONE or _SIGNED_OUT
    c.test_push(phone.id)
c.delete_push_device(phone.id)
c.report_activity()                        # at a computer: notifications wait 45 seconds
for event in c.watch_notices():            # what agents tell you; kinds=["trouble", "result"] for more
    if event.notice.id:
        print(event.notice.agent_name, event.notice.title)
        c.see_notice(event.notice.id)      # seen here: the phone stays silent

# `provider_keys` on a spawn maps provider name to key name (or "central"):
# None leaves it absent (parent, source, preset, default and central still
# apply) and {} is an explicit empty selection. A child credential may not
# set it; its own selection is inherited from its parent, and provider_keys is
# omitted from summaries read with a child credential while user credentials
# and the unix socket see it in ChildSummary.provider_keys.
scoped = c.spawn("audit this", kind="fundi",
                 provider_keys={"openrouter": "acme"})

# Pinned instructions render at each launch. Each entry has exactly one of text
# or memory_path and a nonempty why. The new child must be allowed to read
# any named memory, and explicit paths must resolve. Presets can also supply
# pins in the same form.
child = c.spawn(pins=[
    {"text": "Run the focused tests.", "why": "Regression coverage"},
    {"memory_path": "projects.example.rules", "why": "Team rules"},
])

# Memory keys are full dot-separated paths, such as "infra.notes".
# Recall and memories (owner-scoped: reads and writes act as the caller's
# owner, and a child credential is bound to its owner's rows, never an admin's).
hits = c.recall("what did we decide", sources=["memory", "summary"])  # owner's memories + conversations
hits = c.recall("when did we ship", since=dt, until=dt)  # datetime bounds; None = unbounded
text = c.recall_context(hits[0].id)       # expand a "m:"/"s:"/"w:" hit id
mem  = c.memory_get("infra.notes")     # not_found raises ConnectError
rows = c.memory_tree("infra", depth=2, omit_body=True)  # collects all pages
page = c.memory_tree_page("infra", limit=200, expired_only=True)
if page.next_page_token:
    page = c.memory_tree_page("infra", limit=200, expired_only=True, page_token=page.next_page_token)
paths = c.memory_paths("infra", depth=2)  # subtree counts; node.memory marks a live key at that node

# Watch live changes in the caller's owner tree. Omit the prefix to watch all paths.
# Subtree deletions also reach prefixes below the deleted root.
from contextlib import closing

with closing(c.watch_tree("infra")) as changes:
    for change in changes:
        print(change.op, change.path)
        break  # closing the generator cancels the stream
# Refresh the tree after reconnecting; changes are not replayed.
row = c.memory_put("infra.notes", "body", meta={"tag": "x"}, expect_version=0, valid_until=dt)
row = c.memory_edit("infra.notes", "body", "new text")  # exact, unique match
row = c.memory_append("infra.notes", "a second line")
row = c.memory_verify("infra.notes")  # refresh verification only
copy = c.memory_copy("infra.notes", "infra.archive.copy")
row = c.memory_move("infra.notes", "infra.archive.notes", expect_source_id=row.id)
count = c.memory_delete_ids([copy.id])
outcome = c.memory_delete_tree("infra.archive", expect_count=1)  # list first
# actual_count is None on success, otherwise it is the live count (even 0).
# A mismatch leaves all rows untouched. On success, use outcome.deleted.
hits = c.recall("retry", sources=["memory"], meta={"tag": "x"}, verified_since=dt, exclude_expired=True)

# Routing-policy rows (any caller may read; a user or the local socket may
# write). A row's line is a "-" prefix family: it matches model ids equal to
# it or extending it with "-", so "z-ai/glm-5.3" also governs
# "z-ai/glm-5.3-flash" and stamped releases.
c.set_route("z-ai/glm-5.3", "sort=price,quant=fp8+")   # daemon-validates the spec
rows = c.list_routes()                                 # one RouteRow per live line
c.delete_route("z-ai/glm-5.3")                         # not_found when there is none

# Model aliases (strictly per the connection OWNER; a child credential may
# read them but never write). A name is slash-free and an alias target names a
# provider, so an alias never chains to another alias. A bad name or target is
# invalid_argument; delete is not_found when the owner has no such alias.
c.put_model_alias("ds", "openrouter/~deepseek/deepseek-flash-latest")  # create or replace
rows = c.list_model_aliases()                          # one ModelAliasRow per alias
c.delete_model_alias("ds")                             # not_found when there is none

# Executors installed over ssh: install_executor puts a rafiki executor on a
# target through a launcher executor and returns the new row as a dict once it
# connects; uninstall_executor removes one (by machine name or id). `mode` picks
# the transport: "" or "auto" probes the target and self-dials when it can,
# "direct" requires that form, "tunnel" relays through the launcher. The row
# carries `install_mode` and, once this daemon has launched it, `last_launch`.
# grant_child_id names an agent whose executor set gains the new executor (a
# child credential always grants itself; a user one may name a child it owns).
row = c.install_executor("ublk-s2", via="greyshift", labels={"rack": "r1"}, mode="direct")
c.uninstall_executor("ublk-s2")

# Forks and tags. A fork starts a child from a point in another child's
# history: fork_from names the child and a cursor ("m:<ordinal>"; empty = the
# source's last completed turn), while from_tag names a tag instead, resolved
# once at spawn, nearest scope first (a tag rooted at one of your descendants
# ranks last). They are mutually exclusive, and only
# kind="fundi" can be forked to. A child may fork only what it could already
# read, and a foreign or unknown tag is the same permission_denied.
forked = c.spawn("continue from here", fork_from={"child_id": child, "cursor": "m:12"})
tagged = c.spawn("take it from the tag", from_tag="review-checkpoint")

# A tag is a named, scoped handle to a node: naming it is the grant, and the
# scope says who holds it — "lineage" (default: the source's subtree and its
# ancestors), "tree" (everything under the tagger's top-level ancestor), or
# "owner" (every agent of the owner). Anyone who can read a node may tag it;
# only its creator, that creator's ancestors or a user credential may move or
# untag it. Tags are per owner, and an unknown tag id and another owner's are
# both not_found: a tag you cannot see looks the same as one that is gone.
tag = c.tag("checkpoint", child_id=child, cursor="m:12", scope="tree",
            note="before the rewrite")   # already_exists if the name is live
                                         # in that scope; replace=True (user
                                         # credential only) tombstones the
                                         # holder first
tag_rows = c.list_tags("check")           # visible tags, nearest scope first;
                                         # limit 0 = 50 (max 500)
tag_history = c.list_tags(tag_id=tag.tag_id)  # one tag's whole history, oldest first
moved = c.tag(tag_id=tag.tag_id, expect_node_id=tag.node_id, child_id=child, cursor="m:20")
                                         # a move is compare-and-swap on the
                                         # node it points at: a stale
                                         # expect_node_id is failed_precondition
c.untag(tag.tag_id)                      # tombstone; the node itself survives

# Provider login (per-user provider credentials). The credential belongs to
# the CALLING USER and is never returned: the daemon holds the tokens, and a
# child resolves its owner's credential at spawn. Needs a user credential on
# the client: a child's credential gets permission_denied, and a connection
# with no user identity at all gets failed_precondition.
begin = c.begin_provider_login("chatgpt")  # provider = the NAME of a
                                           # providers.toml entry whose KIND is
                                           # openai-responses-chatgpt; an entry
                                           # that does not login-authenticate is
                                           # invalid_argument
print(begin.authorize_url)                 # open it in a browser; then listen on
                                           # begin.redirect_port at
                                           # begin.callback_path on every host in
                                           # begin.redirect_hosts (the redirect
                                           # URI is fixed by the provider's
                                           # registration) or accept a pasted
                                           # redirect URL
done = c.complete_provider_login(begin.login_id, "code=...&state=...")
                                           # -> provider, account_id (never tokens);
                                           # not_found for an unknown or expired
                                           # login id, or one another user began
c.delete_provider_credential("chatgpt")    # not_found when there is none

# MCP OAuth (per-user credentials for remote MCP servers). An explicit login for
# one direct-url entry of an MCP config file (or the caller's own definition: an
# empty config_path with a server); the grant belongs to the CALLING
# USER and is spendable only by that user's children. `config_path` is an
# ABSOLUTE path ON THE DAEMON HOST (the daemon reads that exact file and entry;
# nothing is uploaded and no project file is read client-side), and `scopes`
# overrides what discovery would request. Needs a user credential:
# failed_precondition with none, permission_denied for a child's.
begin = c.begin_mcp_login("/srv/app/.mcp.json", "linear", scopes=["tools:read"])
print(begin.authorize_url)                 # open it in a browser, or listen on
                                           # begin.redirect_port (1456) at
                                           # begin.callback_path on every host in
                                           # begin.redirect_hosts — the redirect
                                           # URI rafiki registers — and accept a
                                           # pasted redirect URL
round = c.complete_mcp_login(begin.login_id, "code=...&state=...")
# EXACTLY ONE OUTCOME. A continuation is NOT success: nothing is stored yet, the
# same login_id carries on, and the descriptor above drives another round (a
# server may ask for a wider scope once it has seen your tool list).
while round.continuation is not None:
    print(round.continuation.authorize_url)
    round = c.complete_mcp_login(round.continuation.login_id, "code=...&state=...")
print(round.server, round.resource, round.tools)   # sorted tool NAMES
# delete answers a grant the caller does not have with not_found; the forms
# are exclusive (config_path+server, server alone for an own definition, or
# resource) and the resource form needs no config file at all.
c.delete_mcp_credential(config_path="/srv/app/.mcp.json", server="linear")
c.delete_mcp_credential(server="linear-acme")     # the caller's own definition
c.delete_mcp_credential(resource="https://mcp.example.net/mcp")

# Script-child verbs (identity = the child; from a user credential they
# are refused — a user has no position in the tree to report from):
c.report("progress", {"stage": "halfway"})     # → the parent's event buffer
c.result({"answer": 42})                       # the settle fragment carries it
for msg in c.receive():                        # the inbox, streamed
    if msg.stop:                               # work first, stop last: a Stop
        break                                  # ends the stream (and the run)
    print(msg.text.text, msg.text.message_ids)
```

From a fundi or claude agent's credential, `send()` delivers an attributed
agent message as a steer, whether `mode` asks for `"prompt"` or `"steer"`
(`"abort"` is refused), so a `wait()` after it gives a weaker guarantee: it
observes the target's status, not the message's pickup. Script and user
callers keep the mode they request.

The optional `Rafiki-Watch-Ready: 1` HTTP response header signals a successful
watch subscription, even when no change has arrived. `watch_tree` yields only
change events.

A put with a body over 16,384 bytes returns `InvalidArgument`; use `meta.ref`
to point to a larger document. A put returns `invalid_argument` for a
single-label key, `projects.<slug>`, `child.<id>`, any key ending in the
label `auto-load`, or any key starting with the label `shared`. Put,
move/copy destinations, and append creation under `child` require
`child.c_<id>.<leaf>` or a deeper key.
Omitting both preconditions is unconditional. `expect_version=0` requires an
unused key, and a positive version must match. Pass `expect_memory_id=row.id`
with `expect_version=row.version` when saving a fetched row. A missing or
recreated row returns `failed_precondition` even if the version could match.
Supplying either guard uses `PutMemoryGuarded`, which requires a version.
Older daemons return `unimplemented` before writing; the SDK never falls back
to legacy `PutMemory`. A positive version alone cannot detect a replacement
at the same version. `valid_until` takes an aware `datetime`; omitting
it clears expiration on a put. A put refreshes verification. An identical
put leaves the update timestamp and version unchanged.
`memory_get`, operator `recall_context`, tree listings and searches do not
refresh `read_at`. Child credentials can refresh it with `recall_context`.
The tree defaults to 200 rows per page, also the maximum, and large rows can
shorten pages. `memory_tree` collects the pages; `memory_tree_page` returns
one response and its continuation. A row marked `truncated` retains its
full byte `size` and includes `truncation_hint`; open it using `memory_get`. Pass the same query with the returned
`next_page_token` until empty. The optional `expired_only`, `unverified_since`,
`unread_since` and `meta` filters combine across the requested subtree. `meta`
is a JSON object containment predicate, for example `meta={"tag": "prune"}`.
For filtered pruning, use `memory_tree_page` and require `filters_applied`
on every page before using its rows to select memories for deletion. Older
daemons can omit the acknowledgment even on a successful filtered request. Pages are
live, not a snapshot. A move with `expect_source_id` fails with
`failed_precondition` rather than moving a replacement row.

Use `memory_paths_page(prefix, children=True)` to list immediate child nodes.
Each row in `page.paths` reports counts at and below the node. A row with
`memory=True` marks a live memory key, even if it has descendants. An
unpublished instruction entry awaiting review also has `memory=True`, but
`memory_get(row.path)` returns `not_found` until the entry is approved.
Repeat the query with `page.next_page_token` until the token is empty. For subtree deletion, use the target node's
`memories` count, not the number of loaded rows. A mismatch requires fresh
user confirmation.
A timed-out page raises `ConnectError` with code `deadline_exceeded` and
message `memory path page timed out`. A timeout on unpaged `memory_paths`
has the same code without the page timeout message. Unpaged `memory_paths`
raises `ConnectError` with `invalid_argument` and returns no rows if the
complete result exceeds 200 nodes or the 16 MiB page budget. Narrow the
prefix, lower depth, or use `memory_paths_page`.

### Operator questions

An operator question is a record an agent opens and a person decides, never a
retelling: every client shows the record as it now stands, and an answer binds
to the revision it was selected on.

```python
# An agent asks. Only a top-level fundi or claude agent with an owner may:
# a named user has no asker to attribute a question to.
q = c.create_question(
    "ship the template removal?",
    "the template is gone from the ask set; nothing else changes",
    options=[{"key": "yes", "label": "ship it"}, {"key": "no", "label": "hold"}],
    recommended="yes",
    reason="the ask set is already clean",
    ledger="ops",                     # empty defaults to the asker's own ledger
)
q = c.update_question(q.id, q.rev, title="ship it today?", body="...")
q = c.withdraw_question(q.id, q.rev)  # close it without an answer

# A person reads, replies and decides, with a named user credential.
rows = c.list_questions(state="open", turn="operator")   # the queue
q = c.get_question(rows[0].id)                            # record + whole thread
c.reply_question(q.id, q.rev, "which environment?")       # operator reply
c.answer_question(q.id, q.rev, key="yes")                 # or text=..., or both
c.answer_group("g_1", [(q.id, q.rev)])                    # accept the recommendation

# Watch the open queue (a named user only).
for change in c.watch_questions():
    if change.snapshot_end:        # the snapshot so far is complete
        ...
    elif change.heartbeat:         # liveness only (every 15s): ignore it
        ...
    elif change.removed_id:        # reached a final state: drop it from the view
        ...
    else:                          # apply only when change.seq is higher than held
        ...
```

Caller rules. `answer_question`, `answer_group` and `watch_questions` need a
named user token: a child credential can never answer or watch. The other six
(`list_questions`, `get_question`, `create_question`, `update_question`,
`withdraw_question`, `reply_question`) also accept a top-level agent's child
token, which reads and writes its own owner's questions and nobody else's.
`create_question` and `update_question` are that agent's alone, so a named user
is refused `permission_denied`; `withdraw_question` and `reply_question` take
either credential. An admin token gets no cross-owner widening, and a foreign
question id answers the same `not_found` an unknown one does.

Revisions. `answer_question`, `reply_question`, `update_question` and
`withdraw_question` each name the revision you saw, and a mismatch is
`failed_precondition` with nothing written: re-read the question with
`get_question` and decide again, never retry blind. A question that is no longer
open answers the same code, so the reason is what tells them apart:
`exc.question_stale` and `exc.question_not_open` (and `exc.question_group` for a
refused `answer_group`) read the daemon's `ErrorInfo` reason, and nothing was
written in any of them. An ASKER's edit or reply bumps `rev`; an operator
reply does not, so it cannot invalidate an answer being given. Replies remain
allowed on a final question (they are stored and shown) but change neither the
decision nor the turn.

`open` is the only non-final state; `answered` and `withdrawn` are final, and
only an open question can be edited, answered or withdrawn. `answer_group`
answers exactly the questions you list, in one transaction: every id must be
distinct, in the group, open, waiting on the operator, at the listed revision
and carrying a recommendation, or the whole call is refused
`failed_precondition` and nothing is answered. It never adds a question you did
not list. `asker_closed` says the asking child is gone, so nothing delivered
will reach it: the record can still be answered or withdrawn, and a reply
commits but reaches nobody, so clients do not offer a reply box.

The watch. Every change carries the question's `seq`, and a change is applied
only when that `seq` is HIGHER than the one you hold for the question (a change
committed between the subscribe and the snapshot is delivered twice).
`snapshot_end` (with `seq` 0) marks the end of the initial snapshot and is sent
even when the snapshot was empty. Every reconnect starts a fresh snapshot and
replaces your view: clear what you hold, apply the snapshot's upserts, and treat
the set as complete at `snapshot_end`, which is also how a question removed
while you were away disappears. The watch is daemon-local, so a question written
through another daemon appears on the next reconnect, and final questions are
paged with `list_questions`, never streamed. Once the snapshot has ended the
daemon sends a heartbeat every 15 seconds (`change.heartbeat`, `seq` 0); it
carries nothing, so ignore it. A client that falls behind is ended with
`resource_exhausted`; re-open the generator to resnapshot. Closing it cancels
the stream.

Caps are refused with `invalid_argument` and never truncated: a title of one
line and 1 to 200 characters, a body of 1 to 16384 bytes, at most 10 options
whose keys match `^[a-z0-9]{1,8}$` and are unique, a label of 1 to 200
characters, `detail` and `reason` up to 4096 bytes, and reply and answer text up
to 8192 bytes. A string matching one of the owner's known secret values is
refused before anything is stored or delivered.

## Time and the protocol epoch

Every time field on the wire is a `google.protobuf.Timestamp` (a point) or a
`google.protobuf.Duration` (a span) — never a unit-suffixed int or an RFC3339
string. The generated dataclasses surface them as tz-aware UTC `datetime`s
(Timestamp, nanoseconds truncated to microseconds) and `timedelta`s (Duration);
an unset field is `None`, which is the sentinel callers pass to mean
"unbounded" (`since=None`, `until=None`). Timestamps cross the boundary as
stored protos, so no epoch-int arithmetic is needed on either side.

The client also carries the **protocol epoch** (8, for private managed-Claude
launch evidence) and the **client API level** (`Rafiki-Api-Level: 10`): every
request sends both headers and every response is checked for both, so a stale
daemon or a stale client fails with a clear "upgrade" message instead of
silently exchanging fields the two sides no longer agree on. The epoch is the
last resort and is not raised for an ordinary client API change; the API level
is. A daemon that sends no level header speaks the base level (8), never a
malformed one, and a higher level is never refused. The client refuses a daemon
below `MIN_DAEMON_LEVEL` (8) with `failed_precondition`, and
`Client.daemon_api_level` exposes the daemon's level from the latest response
(`None` before the first one). The constants are pinned against
`pkg/protocol/epoch.go` by `tests/test_api_level.py`; see "The protocol epoch
and the client API level" in `docs/reference/control-protocol.md`. Epoch 7
removes the `Control.Note` RPC. Epoch 6 made `SetBudgetRequest.max_cost`
`optional`: an omitted field is left unchanged, and an explicit 0 still means
unlimited, so an old client's explicit 0 cannot be told from "leave the cap
alone". The same request carries an optional `max_children` (0 means the child
may not spawn).

### Quiet-worker advisories

`StreamEvents` and `GetHistory` preserve `worker-silence` as the injected
block's kind, separate from user-authored content. It reports a factual
interval without observed progress, not a death or stop determination, and
does not reassign work. It is a durable, non-steering prompt; a budget-held
parent receives no wake until the hold clears. Older and newer kind names
are strings, not a closed decoder enum.

## Errors and the retry rule

The `compact-` tag prefix is reserved for pre-compaction anchors. Callers cannot
create, replace, move, or untag those tags (`invalid_argument`); normal read and
fork visibility still applies.

Every failure raises `ConnectError(code, message, status, reason)` — the code is
one of Connect's (`"unavailable"`, `"permission_denied"`, ...), never a
subclass hierarchy. `reason` is the daemon's machine-readable reason when the
error carries one (e.g. a spawn past the live-children cap is
`resource_exhausted` with `reason == "at_capacity"`); match it, not the message
text. For calls that retry, exactly one code is retried, with bounded exponential
backoff (6 attempts, 0.1 s base, 2 s cap — constructor-overridable via
`max_attempts`): `unavailable`. That is the daemon-restarting signal the
per-child socket's proxy answers with (HTTP 503 and a Connect body naming
the code), and a failed dial means the same thing and joins the same
budget. `permission_denied` and `invalid_argument` are authority and
caller mistakes — they raise through immediately. A question refusal's code is
`failed_precondition` for three different situations, so match the reason
through the `question_stale`, `question_not_open` and `question_group`
properties rather than the code alone. `kill()`, `send()` and
`resume()` on a Claude Code subagent's child id are `invalid_argument` with
`reason == "native_subagent"` (it is a thread inside its parent's process, so
the message names the parent to address); the SDK adds no verb-level mapping of
its own for it — the reason is what to match on.

For a managed Daraja spawn, an error stating that the reservation status is
uncertain includes the allocated child ID and means no launch RPC was sent.
The reservation may still hold the name until daemon recovery. Inspect and
close it if it becomes visible before retrying with the same name.

A daemon authenticating several users isolates agents per owner: a non-admin
token gets `permission_denied` naming the child for any id it does not own
(foreign and unknown ids answer identically, so ids cannot be probed), and
`list_children`/`status`/`search`/`close_all_exited` answer for the caller's
own agents only. Admin tokens and the local unix socket are unrestricted.

An agent's credential READS any agent its owner owns: `get()`,
`get_history()`, `export()`/`export_conversation()`,
`conversation_search()` and `list_conversations()` answer for its own
subtree, its siblings and its
owner's other trees alike, and `list(scope="owner")` enumerates them
(`in_subtree` is `False` for one outside the caller's subtree). Acting stays
on the tree — `send()`, `stop()` and every other verb that changes an agent
are still refused for anything the caller did not spawn. A foreign owner, an
unknown id and an agent whose lineage has no owner (an admin's or the unix
socket's children) answer the one identical `permission_denied`, and an agent
with no owner of its own keeps subtree-only reads.

Streaming calls retry too, with their delivery contracts spelled out:

- After a Send the daemon applied as a queued prompt (`send()` with a user or
  script credential, or `spawn()` with a prompt), `settled()`/`wait()` settle
  it on the turn that prompt started: a busy status after the send, then idle,
  never the idle it reports before picking the prompt up. The SDK reads the
  applied mode from `SendResponse.effective_mode`, accepting the enum's name
  or number; when the daemon leaves it unset or sends a value the SDK does not
  know, the requested mode decides. An applied steer (including an agent
  credential's send requested as a prompt) and a handled slash command, which
  returns an empty row id, do not arm this check: a wait after them observes
  child status and may return idle before the steer is picked up. Exited
  always settles. A queued fundi `/clear`, or a
  `/compact` with nothing to summarise, runs no model turn: its busy status is
  `maintenance`, then idle. A command's idle is not proof it succeeded; a
  failure arrives as an `error` event before that idle.
- A close observed during the watch settles as `"closed"`. On reconnect,
  stream end or a quiet read deadline, the SDK rechecks `GetChild` and treats
  `not_found` as close after a successful initial lookup. An initial
  `not_found` or any authorization error still raises.
- `settled()`/`wait()` resume from the highest event ordinal seen, including
  on a mid-stream reconnect. A settle that landed during the gap can be
  replayed only if its event is still retained. The daemon sweeps old rows
  (`RAFIKI_EVENT_RETENTION`, default 24h), so replay can skip ordinals.
  Close prunes one bounded page for non-script children. The sweep trims the
  remaining closed log to the highest ordinal, latest `turn_end` or
  `compaction_boundary`, and latest `child_closed`, when present. Scripts
  keep their full event logs, including after close. Use a wait
  timeout if the busy-to-idle transition establishing prompt settlement
  might no longer be available. A child with no events yet watches from
  ordinal -1, never 0, because 0 is its first real event.
- `receive()` re-opens from the start of the inbox. Delivery is
  at-most-once — rows are consumed at the pull — so a stream that dies
  between pull and wire loses what it had not yet yielded. That is the
  daemon's contract, not a choice the SDK makes.

Message identity: a durable `AssistantMessage`, `UserMessage` or
`SystemMessage` event carries in `Event.ts` the `created_at` of the
`conversation_message` row that message was persisted as, the same value
`get_history` reports for it, so a message is identified across a live stream
and a history read by its `ts`. A `system`-role row — a notice the child's
harness injected (a heartbeat nudge, an environment update), not something the
user typed — arrives as `SystemMessage`, from the stream and from
`get_history` alike: it is history, and hiding it is a display choice. Fundi children
meet this today; a claude child's live `ts` is still the claude stream's time,
not the row's. Rows written in one transaction share a `ts`, so match on `ts`
plus position and role. A fundi tool result is its own `UserMessage` (a
`tool_result` block), published in tool_use order; steers drained together are
one merged event. A `tool_result` block carries `started_at` and `ended_at` when
the daemon recorded when the call ran (both unset when unknown), so a history
read still knows each call's timing after a reload.

`message_delivered` is a durable ACCEPTANCE RECEIPT, and it is not a message:
`message_id` is the inbox row id the send was given (`SendResponse.message_id`),
and the event says the child's harness took that message into a turn. It is not
proof the model read it, not a durability guarantee for the message itself, and
it changes no inbox state — `settled()`/`wait()` do not treat it as anything.
A cursor can replay this receipt while the event is retained. If it arrives
more than once, key any effect on `message_id`. Treat an unknown id or payload
as a no-op rather than an error or a turn boundary. The generated `Event` decodes it (`event.message_delivered`); a
daemon that predates the event publishes nothing.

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

## Tests

`make check` runs the Python SDK unit suite through `TestPythonSDKUnitTests`
(`test/integration`). Its `make test` step runs `make test-sdk-python` with
Go result caching disabled for that focused invocation, then runs the normal
cacheable Go suite even if the SDK gate failed. Failure in either fails `make
test`. Go cannot track changes to venv files outside the checkout.
The focused test runs `pytest` on `sdk/python/tests` in isolation, without a
running daemon or database. Other `TestPythonSDK*` tests cover the transport
and drive a scratch daemon.

The Go harness uses `uv` and an installed Python to sync runtime and test
requirements from `uv.lock` into a user-cache venv. The cache key includes the
lock, `pyproject.toml`, and the selected base interpreter. Completed venvs are
reused without syncing again, so a gate cannot change another gate's running
interpreter. Set `RAFIKI_TEST_SDK_PYTHON` to use an interpreter with
`httpx` and `pytest` instead. If neither `uv` nor an override is available, the
Go test skips and `make test` prints a warning. An explicit override that
cannot run the suite fails the test. A published `ready` link without an
executable `bin/python` also fails the test instead of skipping. The harness
leaves the link and its environment untouched. With no SDK tests running,
remove the invalid `ready` link named in the error so `uv` can build a new
environment, or use `RAFIKI_TEST_SDK_PYTHON`. To check the current environment
without reusing a cached Go test result, run `go test ./test/integration
-count=1 -v -run '^TestPythonSDKUnitTests$'` from the repo root.

For an opt-in end-to-end cache check, run `make check-sdk-python-cache` from
the repo root with `uv` and a supported system Python on PATH. It invokes
`test/integration/check-python-sdk-venv-cache.sh` via Bash. The script requires
fresh pytest output, then an unchanged Go cache hit, then a fresh gate failure
after removing the interpreter link in a scratch venv. It does not alter your
normal SDK venv or uv cache.

Run only the Python tests without building the Go harness: `cd sdk/python &&
uv run --frozen pytest`.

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

Use `client.list_tasks_page(ledger="project.release", limit=200)` to get the
response and `next_page_token`. Pass that token as `page_token` for the next
page. `client.list_tasks(...)` still returns just the first page's task rows. Tokens stay bound to the same owner, selector and filters.
An empty token ends the listing; legacy selectors do not continue.

The Python client exposes `list_tasks`, `add_tasks`, `update_tasks`,
`drop_task`, `claim_task`, `release_task`, `set_task_blocked_by`,
`set_task_name`, `set_task_content`, `task_frontier`, and `list_ledgers`.
All except `list_tasks` require a user token or the local Unix socket.
`set_task_content` replaces only the content of the referenced task in the
caller's ledger.

```python
from rafiki._gen.control_pb import NewTaskItem

client.add_tasks("project.release", [NewTaskItem(name="docs", content="Write release notes")])
rows = client.task_frontier("project.release")
client.claim_task("project.release", "docs")
client.set_task_content("project.release", "docs", "Write and publish release notes")
```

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

On a guarded daemon, use `section="auto-load"` for instruction text only,
`facts.machine_name` for executor-specific identity matching (machine name,
not ID), and `include_pending=True` with a named human credential for a
hypothetical preview of pending proposals. That preview never writes. Omit
`preview_profile` for the interactive defaults. For example, to preview a
child with no tools:

```python
from rafiki import control_pb as pb

preview = client.render_memory(
    pb.MemoryProjectFacts(cwd="/checkout", machine_name="buildbox"),
    section="auto-load",
    preview_profile=pb.MemoryPreviewProfile(
        kind="MEMORY_PREVIEW_KIND_CHILD",
        tool_subset=pb.MemoryPreviewToolSubset(),  # omitted would use profile defaults
    ),
)
```

The response carries `stats`, matching `candidates`, per-entry sizes and
omissions in `entries`, and `pending` when requested. Pending text is for
human review, not prompt injection or logging.

### Review, identity, trash, and subtree moves

With a named human credential, page through `list_pending_memories(limit=…,
page_token=…)`. Pass the exact values from the row you reviewed to
`approve_memory` or `reject_memory`:

```python
receipt = client.approve_memory(
    reviewed.id,
    expect_review_generation=reviewed.review_generation,
    expect_pending_sha256=reviewed.pending_sha256,
    expect_live_sha256=reviewed.live_sha256,
)
```

The generation is a Python integer; the digests are carried verbatim.
Stale review, pending lock, and lifecycle conflict all use `failed_precondition`.
When available, distinguish them by `ConnectError.reason`:
`memory_stale_review`, `memory_pending_locked`, or `memory_lifecycle_conflict`.
Older daemons can return the same code with an empty reason; do not parse the
message or assume which refusal occurred. On a stale review, fetch the
proposal and make a new decision, not a blind retry. A review receipt can have `memory=None` after a tombstone or
placeholder removal. `put_project_identity(slug, dirs=…, remotes=…)` replaces
both mapping lists; pass empty lists to clear them.

`list_memory_trash(limit=…, page_token=…, batch_id=…)` optionally filters by
batch. Continue each listing with the returned `next_page_token` on the same
query. Trash `deleted_at` and proposal `pending_at` use `datetime` as elsewhere
in the SDK. `restore_memory(id=…)` targets one row; `restore_memory(batch_id=…,
selected_ids=…)` targets an entire batch or a subset. Set `restore_as_path`
to a full destination key, such as `infra.archive.notes`, to restore a single
row under that key. A nonempty
`conflicts` receipt means nothing was restored; there is no automatic retry.
Legacy unstamped deletions are absent from trash and return not found on
restore, including restore-as or a selection in a stamped batch.

`move_memory_tree(source, destination, expect_count=…, lift_caps=…)` returns
memory and task counts, a batch ID, conflicts, any `actual_count` mismatch,
and warnings. Use `move_memory_tree(inverse_batch_id=…)` to request an undo.
The legacy `memory_delete_ids(ids)` returns only an integer and loses
conflicts: zero can mean a guarded refusal, not just that no IDs matched.
`memory_delete_ids_result(ids, lift_caps=…)` and `memory_delete_tree(path,
expect_count=…, lift_caps=…)` return full receipts. For cap and count fields,
`None` omits the field; an explicit `False` or `0` is sent. Only named humans
can lift caps. Check `conflicts` and count mismatch fields before reporting
success.

All memory mutations (including put, guarded put, edit, append, delete, move,
copy, and verify) are single-attempt. They do not retry even on `unavailable`:
a lost reply can leave the outcome unknown, so inspect current state before
choosing what to do next. Direct `list_pending_memories` and `list_memory_trash`
also surface `unavailable` once if the backend is not wired. New RPC errors
surface directly, without attempting older write RPCs.

Before a pending, profile, or machine-specific preview, the SDK probes
`RenderMemory(section="auto-load")` without sending pending, profile, or
project facts. Older daemons reject the section (`invalid_argument`), and
not-yet-enabled daemons refuse it (`unavailable`), rather than leaving the
SDK to assume they honor the additive fields. An unwired renderer does not
become ready by retrying. A plain `auto-load` request makes the same check.
The probe uses the same credentials as the preview; the actual request still
checks named-human authorization for pending text.

`RenderMemory` remains a user-only RPC. A child preview profile simulates a
child's render for an authorized interactive caller; it does not grant
access to child credentials, which still receive `PermissionDenied`. The
probe does not add a named-human review check; `include_pending` on the
actual preview still requires a named human.

Before `lift_caps=True` on either existing delete route, the SDK calls
`ListPendingMemories(limit=1)` with the same credentials. This checks
named-human access and support for the review protocol. An empty page passes;
old, unauthorized, and unwired daemons stop the operation on the probe error.
The destructive backend and actual delete authorization are checked by the
server on the delete itself. Both probes add one read, discard their result,
never cache success, and pass errors through without retry or fallback. Default
preview and omitted/false lift flags do not probe.

These checks detect a consistently old daemon, not a backend switch between
requests, and say nothing about older writers elsewhere. Use a stable upgraded
endpoint, never a mixed-version pool. Drain all old writers and renderers
before enabling the new behavior; the stopped-writer fence is mandatory. A successful legacy delete is not proof of cap
enforcement or a restorable batch.

### Single-memory mutation receipts

Prefer `memory_put_result`, `memory_edit_result`, `memory_append_result`,
`memory_delete_result`, `memory_move_result`, and `memory_copy_result` when you
need to report what happened. Each takes the same arguments as its legacy
method (`memory_put_result` also selects `PutMemoryGuarded` when a guard is
supplied). Call it **instead of** the legacy method, not after it. It makes one
mutation and returns the generated response without emitting a review warning.
Check `review_disposition` separately from any `memory` row or `batch_id`.
`None` means the field was absent, as on older daemons and ordinary live writes;
it is not proof that the daemon supports review. A pending receipt does not
contain the proposed text; any memory row it returns is not the proposal.

```python
from rafiki import control_pb

receipt = c.memory_append_result("user.auto-load.instructions", "new instruction")
if receipt.review_disposition == control_pb.MemoryReviewDisposition.MEMORY_REVIEW_DISPOSITION_PENDING:
    print("Saved. This entry takes effect only after the user approves it; tell the user.")
```

Legacy put, edit, append, move, and copy still return only the response's
`memory`; `memory_delete` still returns `None`. On an explicit `PENDING`
response they emit a best-effort `rafiki.RafikiMemoryReviewWarning` with the
fixed reminder above. Python's default warning filter shows it only once per
legacy verb per process, even if later proposals concern different entries.
Scripts that relay every pending save to the user should use the `*_result`
methods instead. Other warning filters can suppress it entirely or turn it
into an exception (`-W error` or an `error` filter). That exception is raised
**after** the daemon saved the proposal;
it does not roll back the side effect. Do not retry the write or call the
receipt method to recover the discarded receipt. Use the full receipt on the
first call when handling pending review must not depend on warning filters.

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

For operator-driven model switches, `carry_schedules_from` moves open schedules from the
original child to the new child. It is independent of the history fork; omit
it for ordinary forks so schedules stay with the source.

Use operator-only `adopt_children_from` to re-parent open workers onto the new
coordinator in the same spawn. It is independent of schedule carry and history
forking. `ChildSpawned.adopted_child_ids` signals a changed live hierarchy.
