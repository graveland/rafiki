<img src="docs/images/icon.png" width="128" alt="">

# rafiki

An LLM proxy and conversation-capture store, an agent library built on it, and
a daemon (`rafikid`) that hosts coding-agent children — driven from a CLI/TUI
client (`rafiki`).

## Quick start

```sh
brew install graveland/tap/rafiki   # macOS; Debian/Ubuntu: see docs/guide/install.md
rafiki setup                        # database, providers, daemon, your user, a local executor
rafiki doctor                       # daemon + executor + one agent, end to end
rafiki create                       # start an agent
rafiki                              # the cockpit
```

`rafiki setup` runs its own PostgreSQL 18 by default (`RAFIKI_DB=embedded`) —
downloaded and verified on first use, no Docker needed. `--db-mode managed` uses
a Docker (or OrbStack) container instead, and `--dsn` points at a database you
provide. Setup also needs a Claude login and `ripgrep`; API keys are optional.
[Installing rafiki](docs/guide/install.md) has the details, including upgrades.
Running a shared daemon on a server instead of a laptop is [Deploying rafiki
for real](docs/guide/deployment.md).

## What it is

- **Native agent runtime (`fundi`)** alongside Claude Code (`--kind claude`) and
  script children (`--kind script`). All three get the same agent-control
  surface, so kinds and models mix freely in one budgeted tree: plan with an
  expensive model, fan out to a fleet of cheap ones, review with a third.
- **Capture everything.** Every request, reply and tool call lands in
  Postgres, searchable through recall, replayable from any ordinal, and
  watchable or drivable from the cockpit, the web UI, the CLI, another agent or
  the Python SDK at once.
- **An executor plane.** An agent's file, shell and LSP tools run on the
  executor it is bound to (your laptop, a VM, a container, or another machine
  you `rafiki executor install` over ssh), never on the daemon. Isolation is
  whatever you compose around the executor.
- **A routing proxy** (Anthropic and OpenAI faces) with breaker-gated
  failover, declarative OpenRouter routing, a provider cache guard, model
  declarations and per-user model aliases, and per-model cost accounting.
- **Bring your own subscription.** A provider of kind
  `openai-responses-chatgpt` bills each user's own ChatGPT plan, not an API
  key: `rafiki providers login chatgpt` runs the OAuth flow for that user and
  the daemon seals the tokens at rest. `rafiki claude` can bill a Claude
  subscription the same way.
- **Bring your own provider keys.** Each user can store named API keys per
  provider and choose which one an agent spends; a selected key never falls
  back to the daemon's central key, and agents cannot read or choose keys.
- **Multi-user and multi-daemon.** Per-user tokens or OIDC single sign-on;
  one client reaches many daemons through named profiles.

The long version is [Features](docs/guide/features.md).

## Remote MCP servers

Per-user MCP servers are defined with `rafiki mcp add`: a direct URL, a
command on your own executor, or an HTTP endpoint through that executor. The
daemon's central `mcp.json` still serves every user. See
[MCP servers](docs/guide/mcp.md).

A remote MCP server that requires OAuth is a direct `url` entry — the config
names the server and nothing about its authentication:

```json
{ "mcpServers": { "linear": { "url": "https://mcp.linear.app/mcp" } } }
```

Log the daemon in once, as yourself:

```sh
rafiki mcp login linear
```

The daemon runs the whole flow and seals the grant against your user id, so no
token is written into the file and no child process ever holds one. There is no
`"oauth": true` switch. Your `fundi` children then spend the grant passively: a
server they cannot authenticate is skipped with a hint naming that login, never
a prompt mid-spawn. `rafiki mcp logout linear` forgets it — and logging in
re-routes nothing else: a server you have not logged into keeps its own
transport and reach.

Only direct-`url` entries (of a daemon-side `mcp.json` or your own direct http
definition) are in scope; executor entries keep their own static headers, and a
server Claude Code reads from a project's own `.mcp.json` is its own client.
Claude agents reach your definitions and central entries through the daemon,
so a stored grant works for them too. The user-facing picture is [Agents and subagents](docs/guide/agents.md#mcp-servers-and-oauth);
the runtime seam and its scope are [MCP OAuth](docs/reference/mcp-oauth.md).

## Naming

Three Swahili words, three roles:

- **rafiki** ("friend") — the project as a whole: the client/TUI binary
  (`rafiki`), the daemon (`rafikid`), and the library underneath both.
- **fundi** ("craftsman") — the native agent runtime, one of three child
  kinds (`--kind fundi`, the default). It does the work in-process, through
  this repo's own `pkg/llm`/`pkg/agentloop` rather than shelling out to another
  agent binary.
- **daraja** ("bridge") — the mechanism that lets a `claude`-kind child run on
  a remote executor while still looking, to the daemon, like a normal managed
  child. See [Executors](docs/guide/executors.md#daraja).

## Binaries

| Binary | Role |
|---|---|
| `rafikid` | the daemon. Runs `fundi` children as goroutines inside itself; `claude` children route through daraja on an executor when one is configured for it, else run as local subprocesses |
| `rafiki` | the CLI client, the cockpit, the web UI (`rafiki web`), and the executor (`rafiki executor serve`). Links no Postgres driver |
| `rafiki-hooks` | the webhook gateway, the one process meant to face the internet. Holds no database credential. See [Webhook gateway](docs/guide/webhooks.md) |
| `rafiki-demo` | a scripted model provider and sample agents for a demonstration server. Not in the ordinary download. See [its README](cmd/rafiki-demo/README.md) |

## Documentation

**Using rafiki**

| | |
|---|---|
| [Installing rafiki](docs/guide/install.md) | `rafiki setup`, upgrades, what it configures |
| [The cockpit and web UI](docs/guide/cockpit.md) | watching and driving agents; keys |
| [Agents and subagents](docs/guide/agents.md) | child kinds, script children, subagent trees, limits, presets |
| [Agent secrets](docs/guide/secrets.md) | named credentials for agents: definitions, the `secrets` set, the Vault source and metadata import, scrubbing, the threat model |
| [Per-user provider API keys](docs/guide/provider-keys.md) | named keys per user and provider, selection, the child-token proof, background spend |
| [Push notifications](docs/guide/push.md) | what a phone is told, the relay, phones and logins |
| [MCP servers](docs/guide/mcp.md) | per-user definitions, selection, offline servers, the claude gateway |
| [Executors, daraja and sandboxes](docs/guide/executors.md) | where agents run and what they can touch |
| [Repos, skills and the Python SDK](docs/guide/repos-and-skills.md) | shared code and skills; scripting rafiki |
| [Recall and memory](docs/guide/recall.md) | searching past conversations, `rafiki memory render`, and the SessionStart hook |
| [The proxy and library](docs/guide/proxy.md) | model selection, routing, the cache guard, model declarations and aliases, per-user subscription logins |
| [Claude Code and subscription billing](docs/guide/claude-code.md) | `rafiki claude` |
| [Features](docs/guide/features.md) | the full list |

**Running rafiki**

| | |
|---|---|
| [Deploying rafiki for real](docs/guide/deployment.md) | a shared daemon on a server or Kubernetes |
| [Authentication](docs/guide/authentication.md) | first user, SSO, service tokens |
| [Configuration](docs/guide/configuration.md) | paths, profiles, environment variables |
| [Webhook gateway](docs/guide/webhooks.md) | third-party events waking agents |
| [Telemetry](docs/reference/telemetry.md) | OpenTelemetry and metrics |

**Reference and development**

| | |
|---|---|
| [Development](docs/guide/development.md) | building from source, running locally, tests |
| [`rafikid agent` CLI](docs/agent-cli.md) | every verb and flag |
| [Control protocol](docs/reference/control-protocol.md) | the Connect API |
| [Conversation tree](docs/reference/conversation-tree.md) | content-addressed conversation storage: nodes, hashes, the cutover |
| [Executor protocol](docs/reference/executor-protocol.md) | the daemon-executor wire format |
| [Vision and architecture](docs/rafiki.md) | where this is going |
| [Migrating](docs/MIGRATING.md) | changes that need you to do something |

## License

See [LICENSE](LICENSE) and [NOTICE](NOTICE).
