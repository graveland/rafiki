# MCP servers

An agent's MCP tools come from two layers:

- **your definitions**, stored by the daemon for your user (`rafiki mcp add`);
- the daemon host's **central** `mcp.json`, shared by every user.

A definition replaces a central entry whose normalized name matches (every
character outside `[a-zA-Z0-9_]` becomes `_`). A definition's URL, command and
argv, and any literal header or environment value are stored as given. Put
tokens only in header or environment values as `{secret:<name>.<field>}`
references; the daemon resolves those when it connects.

## Adding a definition

There are three shapes. All of them take a name, then a URL or a command after
`--`:

```sh
# 1. Direct http: the daemon connects to the server itself.
rafiki mcp add linear-acme --url https://mcp.linear.app/mcp \
    --header 'Authorization=Bearer {secret:linear-acme.token}'

# 2. stdio on your own executor: the executor starts the command.
rafiki mcp add hesabu --executor greyshift \
    --env 'TOKEN={secret:hesabu.token}' -- hesabu mcp --stdio

# 3. http through your own executor: the daemon relays to it.
rafiki mcp add wiki --executor greyshift --url http://localhost:9000/mcp
```

- A **stdio** definition requires an executor and never runs on the daemon
  host. The executor is a machine name or id, must belong to you, and may be
  offline when you save the definition.
- An **http** definition with no executor connects directly. It is held to the
  daemon's destination policy (public HTTPS only, unless the operator's
  `[mcp_oauth]` allowlist says otherwise), so a user cannot use the daemon to
  reach its internal network. An http definition **with** an executor reaches
  localhost and VPN addresses on that machine, through the relay.
- **Tokens are references, never values.** Write
  `{secret:<name>.<field>}` in a header or environment value; the secret and
  field must already exist. A literal `Authorization` value is refused with
  advice to use a secret. Secrets are not allowed in the command or URL, which
  appear in process listings and logs.
- A definition's secrets are resolved for that definition only. They do not
  need to be in the agent's own secret set, `secret_list` does not show them,
  and `bash` cannot request them. Their values join your scrub set before use.
  A changed secret applies on the next connection; a stdio process already
  running keeps its old environment.
- `--header` and `--env` repeat and split at the first `=`. After saving, `add`
  connects once and prints the tool count; a failed connection is a warning
  and the definition is kept. `--no-test` skips the connection test.

`rafiki mcp ls` lists your definitions with their method, where they are
reached, cached tool count and connection state (`ok`, `never connected`,
`executor offline`), then the central entries by name and method only.
`rafiki mcp test <name>` connects once, prints the tool names and the time it
took, and saves the list for the next spawn; it exits non-zero on failure.
`rafiki mcp rm <name>` deletes the definition.

An http definition with no stored OAuth credential can be logged in explicitly
(`rafiki mcp login <definition-name>`); see [MCP OAuth](#mcp-oauth) and the
[configuration guide](configuration.md#mcp-oauth). OAuth is not available
through an executor.

### Who may write

All four definition RPCs (`PutMcpDefinition`, `ListMcpDefinitions`,
`DeleteMcpDefinition`, `TestMcpDefinition`) need a named user credential. An
agent's per-child or per-boot credential is refused: an agent that could write
a definition could run argv with its owner's secrets. The CLI verbs run against
your profile's token like every other client command.

## Choosing servers

An agent gets **all** servers by default. Narrow it with `--mcp-servers` on
`rafiki create` or a preset, or the profile's `mcp_servers` key: a
comma-separated list of names or globs (`*` matches any run of name
characters, `?` exactly one), `all` for the whole set, or `none` for the empty
set. The precedence is `--mcp-servers`, then preset, then profile, then all.
In the cockpit, a create form prefilled from `--preset` keeps that preset, and
every form opened afterwards (`n`, fork, switch, or any form opened from
`rafiki attach`) carries the profile's set.

An entry naming a whole server allows every tool of it. An entry
`<server>/<tool>` allows one tool, so `linear/get_issue` gives an agent only
that tool of `linear`; the tool half may be a glob too (`linear/get_*`). The
tool half is the server's own tool name: a fundi agent sees tool names
normalized (`get-issue` appears as `get_issue`), and the entry must use the
server's spelling, which the normalized one does not match. A server name that
itself holds a slash cannot take a `<server>/<tool>` entry, because the entry
splits at its first slash; name it whole.

The set is stored on the child as patterns. A child's servers are those matched
by its own set **and** every ancestor's, and a tool is available only when its
server is allowed and every set allows that tool, so a child can only narrow
what it inherited. Definitions are read at spawn and resume; a new or changed
definition does not appear in a running agent until a prompt rebuild
(compaction, `/clear`, or a resume). An operator's edit of an agent's own
`mcp_servers` selection does reach a running agent without a rebuild; see [When
an edit reaches a running agent](#when-an-edit-reaches-a-running-agent).

A **literal** name (not a glob) that matches no definition and no central entry
is refused at spawn; for a `<server>/<tool>` entry the server half is checked.
That is a typo, not an outage. Nothing else about MCP refuses a spawn.

## When a server is offline

An unreachable server never blocks a spawn. At spawn the daemon gives all of an
agent's servers a short deadline (5 seconds, in parallel); a server that does
not answer in time has its tool list taken from the last successful connection
(`conversations.mcp_tool_cache`, keyed by owner, server name and a digest of
the definition's configuration). Editing a definition changes the digest, so
tools from the old configuration are never offered.

- Calling a tool from a server that cannot be reached returns an ordinary tool
  error naming the server and the reason, such as
  `linear-acme is unavailable: ... executor greyshift is offline`.
- A server with no saved list is left out, with a warning on the agent. It is
  tried again when the prompt is rebuilt: compaction, `/clear` or resume.
- If a live tool list differs from the one registered, the registered list
  stays until the next rebuild, and the cache is updated for the one after it.
- A definition removed while an agent is running is refused at its next
  connection: your permission to use its secrets is gone.

## Limits

- A JSON-RPC message from a server is capped at 16 MiB, and an SSE event on a
  streamable HTTP server too; a server that sends more fails that connection.
- One server's complete tool list is capped at 1 MiB (as saved JSON). A server
  past the limit is dropped with a warning; this applies to central entries
  as well.
- A paginated `tools/list` reads at most 100 pages; exceeding it fails that
  server's listing.
- At most 8 MCP connection attempts run at once in the daemon, and one owner
  may hold at most 4 of them, so one owner's hanging servers cannot occupy the
  whole pool. Further attempts wait for a free slot on their own 60-second
  attempt timeout, while a spawn (5 seconds) or a tool call (30 seconds) stops
  waiting at its own deadline. A timed-out attempt enters the same redial
  cooldown as a failed one, so the next call does not dial again at once.

## When an edit reaches a running agent

Definitions are read at spawn and resume. A new or changed definition does not
reach a running agent until a prompt rebuild (compaction, `/clear`, or a
resume). A changed secret applies on the next connection.

An operator's edit of an agent's `mcp_servers` selection (`rafiki settings <id>
--mcp-servers ...`) reaches a running fundi agent without a rebuild. The daemon
tells the engine when the current turn ends, or at once when the agent is idle;
it never wakes the agent. The engine connects the servers the edit adds within
a short deadline and announces them to the model in a message, so the
request's tool list (and its prompt cache) does not change: added tools are
called through `call_tool` by their exact name until the next rebuild. A tool
the edit removes stays listed and a call to it is refused, and its definition
keeps using context until the next rebuild (compaction, `/clear` or resume),
which builds the list from the selection last applied. A server that cannot be
reached and has no saved tool list is left out with a warning and tried again at
the next rebuild. The edit is refused while `extra_args` carries
`--mcp-servers`, `--no-mcp` or `--mcp-config`. See [Changing an agent's
tools](agents.md#changing-an-agents-tools).

A claude agent reaches your servers through the daemon's gateway, so editing its
`mcp_servers` restarts Claude Code on the same session once the agent is idle
and nothing of its own is running, costing one uncached read of the
conversation. The relaunch resolves the new server set: a server the edit added
is available then, and one it removed answers the gateway's `404 mcp server not
found`. `extra_args` carrying `--strict-mcp-config` or `--mcp-config` refuses the
edit.

## Claude agents

Claude children reach your servers through the daemon: the daemon connects to
each server itself and serves its tools to the child at `/mcp/s/<name>`,
authenticated with the per-child token the child already holds. The MCP config
given to Claude Code lists one entry per server, all pointing at the daemon.

- Tool names are `mcp__linear_acme__create_issue`, the same as for fundi
  children; the config key is the normalized server name.
- No token, target URL or argv reaches Claude Code's config or environment.
- Central entries are served the same way, so a central `mcp.json` entry now
  reaches claude agents too. Claude Code still reads a project's own
  `.mcp.json` itself, on the machine it runs on; rafikid neither sees nor
  changes that.
- The endpoint serves only names in that child's own set (and its ancestors'),
  pinned to the server list its launch resolved, and answers one identical
  `404 mcp server not found` for anything else; an operator's `mcp_servers`
  edit relaunches the agent to change that list. A
  `<server>/<tool>` restriction narrows the tools listed, and a call to a tool
  outside it answers like an unknown tool without reaching the server.
- Scrubbing, output limits and the budget check apply as on `/mcp`.

## The executor side

A definition's stdio command runs on the executor it names. The executor
accepts the argv, environment and a per-definition budget key; it executes the
argv directly (never through a shell), starts one process per connection, and
stops the process group when the stream ends. Crash-loop and concurrent-stream
budgets are counted per definition, so one bad token cannot block another
definition or another user of the same server.

`rafiki executor serve --mcp-declared-only` turns the argv and complete-URL
forms off for a machine, leaving only what its command line declares with
`--mcp-command` and `--proxy`. The daemon refuses to send a definition to such
an executor with
`executor <name> does not accept MCP definitions: upgrade it, or remove --mcp-declared-only`.
Claude children can still reach the daemon's `/mcp/s/<name>` gateway on a
declared-only executor, because the daemon, not the executor, connects to the
server.

## Central files and `mcp_config`

The daemon host's global `mcp.json` (`$RAFIKI_MCP_CONFIG`, else
`<config dir>/mcp.json`) is shared by every user and every kind of child.

A **malformed global `mcp.json`, or one bad entry in it, is a warning, not a
refused spawn**; the rest of the file is used. A `via_executor` entry whose
selector matches no live executor, or whose executor does not declare the named
command or proxy, is also a warning: the spawn starts with the server left out
and its tools appear after a rebuild once it is reachable.

`SpawnRequest.mcp_config` names a file on the daemon host, and `<cwd>/.mcp.json`
is looked up there too. Either can declare a stdio server that runs as the
daemon's user, so on a shared daemon:

- `mcp_config` (the field or `--mcp-config` in `extra_args`, in either
  spelling) is refused for a non-admin user, with a pointer to `rafiki mcp add`;
- the `<cwd>/.mcp.json` lookup is skipped for a non-admin user's agents;
- admins and local socket callers keep both, and the global file applies to
  all.

A file named explicitly with `mcp_config` must still exist and parse.

## The limit to know

Tokens stay out of the model's context, not away from a determined agent. A
stdio server and the agent's `bash` can run as the same OS user on the same
executor, and that user can read the process's environment. Use direct http,
or a different executor from the agent's, when that matters.

## MCP OAuth

An http definition with no `Authorization` header of its own can authenticate
with OAuth 2.1. Run `rafiki mcp login <definition-name>` (or
`rafiki mcp logout <definition-name>`) as yourself; the daemon runs the flow
and seals the grant against your user id, so no token is written into a
definition or reaches a child process. A server that answers 401 during a spawn
is skipped with a hint naming that login, never a prompt mid-spawn. Claude
children benefit from a stored grant because the daemon is the one connecting.
OAuth does not apply to stdio servers or to servers reached through an
executor. Operator configuration (the `[mcp_oauth]` destination policy) and
the runtime contract are in the [configuration guide](configuration.md#mcp-oauth)
and the [MCP OAuth reference](../reference/mcp-oauth.md).

## Removing a user

Removing a user tombstones their definitions, deletes their cached tool lists
and closes their open MCP sessions.
