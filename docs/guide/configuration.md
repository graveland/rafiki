# Configuration

Where rafiki keeps its files, how a client picks a daemon, and the environment variables the daemon reads. [`.env.example`](../../.env.example) documents every variable in full.

## Paths

rafiki follows the XDG base directories:

| | Default | Override |
|---|---|---|
| socket | `~/.local/state/rafiki/controller.sock` | `$XDG_RUNTIME_DIR` |
| records | `~/.local/share/rafiki/state` | `$XDG_DATA_HOME` |
| logs | `~/.local/state/rafiki/logs` | `$XDG_STATE_HOME` |
| config | `~/.config/rafiki` (instructions, skills, `mcp.json`, `lsp.json`, `profiles.toml`, `rafikid.toml`) | `$XDG_CONFIG_HOME` |
| embedded postgres binaries | `~/.cache/rafiki/embedpg/18.7-1-<os>-<arch>` | `$XDG_CACHE_HOME` |
| embedded postgres data | `~/.local/share/rafiki/pg` (mode 0700; also its unix socket directory) | `$XDG_DATA_HOME` |
| embedded postgres log | `~/.local/state/rafiki/pg.log` | `$XDG_STATE_HOME` |

The last three belong to the `embedded` database mode (`RAFIKI_DB=embedded`):
`rafikid` runs its own PostgreSQL 18 there, downloading and verifying the
binaries on first use. `rafikid db psql` opens `psql` on whatever `RAFIKI_DB`
names (for the embedded database, the one in its own tree); `rafikid db backup` and `rafikid db
restore` write and put back a backup of the same database. See [Installing
rafiki](install.md#the-embedded-database) for operating it.

This is where the **daemon** binds and reads from — a client reaches a
different daemon by naming it in a profile, not by overriding these paths
(see [Profiles](#profiles)).

Project instructions (`CLAUDE.md`/`AGENTS.md`) belong to the *workspace*, so
when the workspace lives on an executor the daemon fetches them over the
`ProjectContext` RPC rather than reading a local path. The user-global
instructions file (`$RAFIKI_INSTRUCTIONS`) belongs to whoever runs the agent
loop, so the daemon always reads that from its own disk.

launchd/systemd service identity: `dev.graveland.rafiki` / `rafiki`.

## Profiles

The `rafiki` client resolves exactly one **profile** per invocation — a name
bound to the daemon it should talk to and the credential that daemon needs.
There is no client-side `--socket`/`RAFIKI_URL` any more; only profiles name
a daemon.

```toml
# ~/.config/rafiki/profiles.toml
[profile.work]
socket = "/run/user/1000/rafiki/controller.sock"  # a local daemon...
# url    = "https://rafiki.example.net"           # ...or a remote one (needs a token)
proxy  = "http://localhost:8035"                  # rafiki claude's proxy face
kind   = "fundi"                                   # rafiki create's defaults
model  = "anthropic/claude-sonnet-4-5"
preset = "quick"
secrets = "github,aws-*"                          # named secrets this profile's spawns may use
labels = { team = "infra" }
```

Exactly one of `socket`/`url` is required. Each profile owns its own token
file (`~/.config/rafiki/profiles/<name>/token`, 0600), and each daemon its own
presets, so two daemons' model universes and credentials need not overlap. A
profile's `preset` names one of that daemon's presets (`rafiki preset list`).
On a local profile the token is optional but not decorative: it resolves the
connection's identity (the daemon's optional-credential rule on the local
socket), so owner-scoped state — a preset saved with `rafiki preset put` —
lands in the right bucket and is visible to `rafiki create --preset` on the
same profile.

**Resolution order:** `-P`/`--profile` for one command → `$RAFIKI_PROFILE`
for one shell → the `current-profile` pointer (`rafiki profile use <name>`)
→ bootstrap (a machine with no `profiles.toml` gets a `default` profile
pointing at the local XDG socket, written automatically on first use).

```bash
rafiki profile add work --socket ~/.local/state/rafiki/controller.sock --proxy http://localhost:8035
rafiki profile add prod --url https://rafiki.example.net --token "$TOKEN"
rafiki profile use work
rafiki -P prod status              # override for one command
```

`rafiki profile show -o json` (or `-j`) prints the resolved profile as one
machine-readable record — name, socket, url, connect_socket, token, kind,
model, preset, secrets, labels. Its `token` field carries the RESOLVED token
value (the human rendering deliberately shows only whether a token exists),
which is what machine consumers like [the Python SDK's](../../sdk/python/README.md)
`Client.from_profile` build their connection from. `connect_socket` equals
`socket` — the one control socket — and the key is kept because rafiki-py
reads it.

### Named secrets

`secrets` is the default secret set `rafiki create` sends: a comma list of
definition names and globs (`aws-*`), the literal `all` for every definition
the owner has (including ones created later), or `none` for the empty set.
Patterns are stored, never expanded at spawn, and a definition is usable by a
child only if it matches the child's own set AND every ancestor's.

The full precedence for a spawn, strongest first: `rafiki create --secrets` →
the named preset's `secrets` → this profile's `secrets` → the set last spawned
from this profile (remembered in client state, so `--secrets all` once keeps
being sent) → unset, where the daemon applies its default (a copy of the
spawner's set; none at top level). An explicit `none` is remembered like any
other set, so a cleared set stays cleared.

Definitions are managed with `rafiki secret` (a user credential is required,
and no verb ever reads a value back):

```bash
rafiki secret put github --field token=GH_TOKEN --description "PAT for brentg/* repos"
printf %s "$GH_TOKEN" | rafiki secret set github token   # value from stdin only
rafiki secret ls
rafiki secret rm github
```

`rafiki secret set` reads the value from stdin so it never lands in shell
history or `ps`, and prompts without echo on a terminal. Names and
descriptions are shown to agents and are not secret. The daemon-side contract
(the use-time ancestor check, the native-mode claude refusal, the sealed and
Vault sources) is in [the control protocol
reference](../reference/control-protocol.md#secret-definitions-putsecretdefinition-deletesecretdefinition-listsecretdefinitions-putsecretvalue).

`RAFIKI_URL`, `RAFIKI_TOKEN`, `RAFIKI_SOCKET`, `RAFIKI_DEFAULT_MODEL`,
`RAFIKI_DEFAULT_PRESET`, `RAFIKI_DEFAULT_LABELS` are hard client-side errors
now (naming the offending variable) rather than silently-ignored or
silently-outranking globals. They keep their old meaning for `rafikid`
itself, and for the two headless, profile-exempt commands `rafiki executor
serve` / `rafiki executor service install`.

## MCP servers

MCP servers come from two layers: your **definitions** (stored by the daemon
per user, written with `rafiki mcp add`, see [MCP servers](mcp.md)) and the
daemon host's central `mcp.json` (the standard `.mcp.json` shape, read from
`$RAFIKI_MCP_CONFIG`, then `<cwd>/.mcp.json`, then `<config dir>/mcp.json`),
shared by every user. A definition replaces a central entry whose normalized
name matches.

A central entry is either local to the daemon:

```json
{ "mcpServers": { "local": { "command": "hesabu", "args": ["mcp"], "env": {"TOKEN": "..."} } } }
```

…or it lives on an **executor**, for a server only that machine can reach (see
[executors](executors.md#mcp-servers-on-an-executor)):

```json
{
  "mcpServers": {
    "hesabu":   { "via_executor": { "selector": "name=greyshift", "command": "hesabu" } },
    "codescan": { "via_executor": { "selector": "name=greyshift", "proxy":   "codescan" } }
  }
}
```

A `via_executor` entry is validated when the file is LOADED; a malformed entry
is skipped by name with a warning, and a malformed global file is likewise a
warning, not a refused spawn:

- it cannot also carry its own top-level `command`/`args`/`env`/`url`: the
  argv and the environment live on the executor, which is the machine holding
  the credentials;
- it sets exactly one of `command` and `proxy`;
- it has a non-empty `selector`.

Each server is resolved when it dials, against the live executors at that
moment. A selector that matches nothing, or a machine that does not declare the
name, leaves the server out with a spawn warning; its tools appear after a
rebuild (compaction, `/clear`, resume) once it is reachable. A malformed
`via_executor` entry in an admin's explicit `mcp_config` file is still refused
when that file is loaded.

`mcp_config` and `<cwd>/.mcp.json` name files on the daemon host, which could
declare a stdio server running as the daemon's user. For a non-admin user
`mcp_config` (the field or `--mcp-config` in `extra_args`, in either spelling)
is refused with a pointer to `rafiki mcp add`, and the `<cwd>/.mcp.json` lookup
is skipped. Admins and local socket callers keep both; the global file applies
to all.

Which servers an agent gets is the child's MCP server set: `--mcp-servers` on
`rafiki create` or a preset, or the profile's `mcp_servers` key, as names or
globs (`all`, `none`, a comma-separated list), default all. Children inherit
their ancestors' sets and can only narrow. See [MCP servers](mcp.md).

## MCP OAuth

A remote MCP server that authenticates with OAuth 2.1 is logged into explicitly
(`rafiki mcp login <server>`, naming a central entry or one of your own
definitions), and the daemon holds the resulting credential. A user's direct
http definition uses the same destination policy and the same login; a
definition reached through an executor does not (the executor connects).
Nothing about it lives in `.mcp.json`: there is no `"oauth": true` switch, and
no token is ever written into a project file. How the credential is bound,
refreshed and revoked is [the MCP OAuth reference](../reference/mcp-oauth.md)'s
subject; this section is the part an operator configures.

Every outbound leg of that flow — protected-resource metadata, authorization
server metadata, dynamic client registration, the code exchange, refresh and
revocation — goes through one dedicated HTTP client, as do the authenticated
requests sent to the MCP endpoint itself:

- **Public HTTPS is the default.** A destination must resolve to a public
  unicast address. Loopback, RFC 1918, IPv6 unique-local, link-local (which is
  where cloud instance metadata lives), carrier-grade NAT, documentation and
  benchmarking ranges, multicast, unspecified and reserved space are refused,
  and so is an IPv4-mapped spelling of any of them.
- **Every resolved address is checked, on every connection and every redirect
  hop.** A name that answers both a public and a private address is refused
  outright, and the daemon connects to the numeric address it checked, so a
  later DNS answer cannot move the connection after the check. There is no
  proxy either: `HTTP_PROXY`/`HTTPS_PROXY` in the daemon's environment are
  ignored, because a proxy resolves the name itself and the daemon never sees
  the address it reached.
- **Redirects are refused** when they change origin or downgrade HTTPS to HTTP,
  and only 5 are followed. A refused hop is not retried somewhere else, which is
  what keeps a bearer token or client secret from following a `Location` to
  another host.
- **Bounds**: one operation 30s including reading the body, connect and TLS
  handshake 10s each, a JSON response body 1 MiB (reading past it is an error,
  never a truncated success), and at most 5 redirects. A streaming MCP response
  is bounded only for its initial response: an SSE session lives as long as it
  is meant to, not 30s after it starts.

An operator opts in to anything less than public HTTPS in `rafikid.toml`. All
three lists default to empty, and every entry is an exact match: no wildcards,
no scheme, no port, no path.

```toml
[mcp_oauth]
# Hostnames or IP literals the daemon may reach even when they are not public.
allow_hosts = ["127.0.0.1", "internal.example"]

# CIDRs (net/netip) covering addresses the daemon may reach.
allow_cidrs = ["10.0.0.0/8", "fd00::/8"]

# Hostnames or IP literals that may also be reached over cleartext HTTP.
allow_http_hosts = ["127.0.0.1"]
```

The two gates are independent. A non-public address needs an `allow_hosts` or
`allow_cidrs` entry; an `http://` URL needs, in addition, its exact host in
`allow_http_hosts` — and that entry alone does not make a private address
reachable. The two allowances differ in strictness: `allow_cidrs` matches
resolved ADDRESSES, so a hostname that later answers from an unlisted address is
still refused, while `allow_hosts` trusts that hostname's DNS for every answer it
gives (including for a URL derived from remote metadata) — use a CIDR when you
mean an address range and a hostname only when you mean the name itself. `https://` never needs an entry in `allow_http_hosts`. A malformed
entry (a wildcard, a URL where a host belongs, a broken CIDR) fails daemon
startup rather than becoming a permission that matches nothing.

This is daemon configuration and only daemon configuration: a project
`.mcp.json`, a user's MCP definition, a flag passed to `rafiki mcp login` by an
ordinary user, or an origin named by a server's own metadata cannot widen it.
Every direct http definition the daemon connects to is held to it. All of them are data,
and the policy comes from `rafikid.toml` on the daemon host. A URL derived from
remote metadata — an authorization endpoint, a token endpoint, a revocation
endpoint — is checked against the same policy, DNS included, before it is used
or handed back for a browser to open.

Two things the policy deliberately does not relax. The MCP SDK applies its own
scheme restriction and may refuse a cleartext discovery URL that is not
loopback no matter what this file says — operator policy cannot make an SDK
check more permissive. And the `rafiki mcp login` callback listener on
`127.0.0.1:1456` is an INBOUND listener, not an exemption: it is not a
destination the daemon contacts, and it does not let any outbound request reach
loopback.

## Provider registry path

Set `RAFIKI_PROVIDERS` to make a particular `providers.toml` mandatory. If the
path is missing, cannot be read as a regular file, or contains invalid provider
configuration, `rafikid` exits before opening listeners or starting work. It
does not fall back to public defaults. Any provider `base_url` supplied in an
explicit registry must be an absolute HTTP(S) URL with a host, and `kind =
"openai"` requires `base_url`. `rafiki setup` applies the same checks when
keeping or writing the explicit registry. If setup would leave the explicit
path without a registry, configure at least one provider or unset the override.

When `RAFIKI_PROVIDERS` is unset or empty, the daemon instead checks
`$XDG_CONFIG_HOME/rafiki/providers.toml` (normally
`~/.config/rafiki/providers.toml`). A missing file uses the built-in Anthropic
and OpenRouter registry. An invalid or unreadable file at this implicit path
refuses startup exactly as an explicit registry does: the daemon logs the
error and exits before opening listeners, never falling back to the built-ins
while a configured file exists. The implicit path does not apply the
additional `base_url` checks above. In both modes, registry load errors omit
TOML keys and values supplied by the file because they can contain credentials.

## Anthropic-compatible providers

**OAuth trust boundary:** if you enable Claude subscription passthrough, the
daemon sends the caller’s Claude `Authorization` credential to the native
entry’s exact `base_url` (scheme, host, port and path prefix), plus
`/v1/messages` or `/v1/messages/count_tokens`. A custom endpoint, including
a third-party gateway, can read or retain that token. Use a trusted final
HTTPS URL (plain HTTP is unencrypted; reserve it for local testing with
synthetic credentials). For passthrough the daemon neither follows nor
relays redirects and never falls back to public Anthropic or OpenRouter.
Set the final base URL directly, without a query string or fragment, if the
endpoint redirects. Only use an outbound proxy you trust to carry this
traffic; one that terminates TLS can also read the credential. Without an
explicit `base_url`, a native entry uses `https://api.anthropic.com`. Other
raw-provider and library sender requests allow redirects only to the original
scheme, host and effective port; see [redirect handling](proxy.md#model-selection).

A `[providers.anthropic]` entry may declare a `base_url` pointing at any
Anthropic Messages API-compatible endpoint. It governs the **proxy face**
(`/v1/messages`, and therefore every daemon-managed `claude` child, which talks
to that face) as well as the in-process senders; a trailing slash is trimmed, as
the senders trim it, and with no `base_url` declared the face forwards to
`https://api.anthropic.com` exactly as before.

The native Messages route (unless using caller auth passthrough), the face's
internal client, and direct `rafikid agent analyze` take their credentials from
the provider's `api_key_env`. Internal senders also honor `session_header`.
The built-in native provider names `ANTHROPIC_API_KEY`. To use a third-party
gateway, name its credential variable explicitly; the ambient Anthropic key
is not substituted for it. A registry with no native `anthropic` entry (or one
that names a different kind there) falls back to the built-in native provider,
so the raw Messages face keeps its public route for native models, including
caller-auth passthrough. Internal generation follows its registry address.

**Upgrading a custom registry:** if you use Claude Code or subscription
passthrough against a third-party gateway, declare `[providers.anthropic]` with
`kind = "anthropic"` and the gateway's `base_url` before restarting. Setup can
generate a keyless native entry for subscription use. To update an existing
registry manually for first-party subscription use, add that entry without a
`base_url` or `api_key_env`; keep your existing `default_provider`. Leaving the
entry out keeps the built-in public route, which is right for a subscription
but wrong for a gateway. The startup warning about a public native endpoint
with no `api_key_env` is expected for subscription-only use. OAuth can use this
route; a fundi or other daemon-authenticated send may get a 401 without API
credentials. A custom endpoint that intentionally accepts keyless requests
needs no key.

If `RAFIKI_PROVIDERS` names an explicit file, setup still refuses a selection
with zero providers. For a subscription-only explicit registry, create the
minimal file yourself:

```toml
default_provider = "anthropic"

[providers.anthropic]
kind = "anthropic"
```

**Upgrading an Anthropic gateway:** set `api_key_env` to the variable that
actually holds the gateway key and populate it in the daemon service
environment. If the gateway used to take its key from `ANTHROPIC_API_KEY`
regardless of `api_key_env`, migrate the key to the named variable before
restarting. An explicitly keyless gateway uses `base_url` and omits
`api_key_env`; an unset named variable produces a startup warning.

The daemon's OpenRouter slash-model, failover and chat routes use the
`[providers.openrouter]` entry only if its kind is `anthropic-openrouter`.
They use its `base_url` (default: `https://openrouter.ai/api`). Its
`api_key_env` supplies the central key; with no central key the routes still
work for a caller whose selected or default user key resolves. A missing or
differently typed entry does not enable these routes, even with
`OPENROUTER_API_KEY` set. The built-in registry still uses
`OPENROUTER_API_KEY`. The internal client also uses the registry, not a
face-specific override.

**Per-user keys.** A provider takes an API key when its entry sets
`api_key_env` and its kind is not `openai-responses-chatgpt`. Users can store
named keys for it (`rafiki key add`, or the `PutProviderKey` Control RPC) and
choose one per agent. Keeping `api_key_env` and leaving that variable unset in
the daemon's environment makes the provider require each user's own key;
removing the line makes the provider keyless. A spawn is refused only when the
model's own provider takes a key and none resolves, and a selected key never
falls back to the central key. See
[Per-user provider API keys](provider-keys.md).

## OpenAI Responses providers

Besides `anthropic`, `anthropic-openrouter` and the generic `openai` kind (Chat
Completions), `providers.toml` takes two OpenAI **Responses API** kinds:

```toml
# The Responses API with an API key. base_url defaults to
# https://api.openai.com/v1 and may point at any Responses-compatible server.
[providers.openai]
kind        = "openai-responses"
base_url    = "https://api.openai.com/v1"
api_key_env = "OPENAI_API_KEY"

# A ChatGPT subscription. No credential, no base_url, no via_executor: the
# endpoint is fixed and the credential is each owner's own stored login.
[providers.chatgpt]
kind = "openai-responses-chatgpt"
```

The names are yours; these two are what `rafiki setup` writes when its
providers step offers them. Model ids stay provider-qualified, so the pair above
serves `openai/gpt-5-codex` and `chatgpt/gpt-5-codex`. `openai` and `chatgpt` are
only PREFERRED names: if the file already holds one of them under another kind
(a custom OpenAI-compatible endpoint the operator called `openai`), setup leaves
that entry alone and writes the new provider as `openai-responses` (or
`chatgpt-subscription`) instead, saying so.

**What a request carries.** Both kinds follow the same translation; they differ
where the dialect does:

- `reasoning.summary` is `auto` whenever a reasoning block is sent on a plain
  `openai-responses` provider, unconditionally. On an
  `openai-responses-chatgpt` provider both `reasoning.summary` and
  `text.verbosity` are sent only for a model whose `/models` entry says it
  supports them.
- `temperature` is sent on `openai-responses` when the turn sets one, and NEVER
  on `openai-responses-chatgpt`: the ChatGPT dialect rejects it as an unsupported
  parameter.
- ChatGPT mode is stream-only and never asks the endpoint to store the response.

**Adding one with `rafiki setup`.** The `openai-responses` provider is offered on
a first run: setup asks for its base URL and for the NAME of the variable its key
lives in (`OPENAI_API_KEY` by default), and stores the key in `service.env` under
that name, never in `providers.toml`. The `openai-responses-chatgpt` provider is
added by an INTERACTIVE run only: it has a fixed endpoint and no credential of
its own, so nothing in the environment can select it under `--non-interactive` on
a first run (the same restriction custom OpenAI-compatible endpoints already
have). A scripted install adds the `[providers.chatgpt]` block to
`providers.toml` by hand; a `--non-interactive` re-run of a file setup already
wrote keeps it.

**Billing is per owner, and there is no fallback.** A turn on an
`openai-responses-chatgpt` provider bills the OWNER's ChatGPT subscription,
which is why the credential is a per-user login
(`rafiki providers login <name>`, see
[proxy.md](proxy.md#provider-subscription-logins-rafiki-providers-login)) and
never a key in `providers.toml`. The rule: such a provider is refused for a child
with NO owner wherever it appears in that child's fallback chain, because a
subscription turn always bills a person and there is no daemon-level credential.
Daemon-internal LLM jobs (recall summaries, `rafiki conversations review`,
`rafikid agent analyze`) are ownerless for this purpose, so point their model at
a provider with a key. Two more consequences:

- another user's login is never usable by you;
- a user with no login for that provider is refused at spawn too, with
  `no ChatGPT login for <name>; run: rafiki providers login <name>`.

**Models, context windows and reasoning come from the owner's `/models`.** For a
ChatGPT-kind provider the list is fetched per owner (cached with its etag), so
`rafiki models` shows a user their own subscription's models: only entries whose
`visibility` is `list` (the field also takes `hide` and `none`; `supported_in_api`
describes API-key access and is never the filter). The same cache carries each
model's context window and whether it accepts `reasoning.summary` and
`text.verbosity`, and those are applied per turn rather than guessed. The client
version rafiki sends is `RAFIKI_CHATGPT_CLIENT_VERSION` (see
[`.env.example`](../../.env.example)).

**Price comes from the OpenRouter catalog**, under `openai/<model>` (so
`chatgpt/gpt-5-codex` prices as `openai/gpt-5-codex`), because the ChatGPT model
list carries no prices. A model the catalog does not price records cost 0, and
the miss is WARNed once per model per child (each child prices its own turns),
so a budget cannot stop such a child on cost.

**The ChatGPT endpoint is undocumented.** `https://chatgpt.com/backend-api/codex`
is not a published API: rafiki speaks the dialect codex 0.165.0 does, and the
provider can change it without notice. `openai-responses` against
`https://api.openai.com/v1` is the kind with a contract. The stored logins are
sealed with the key in
[authentication.md](authentication.md#provider-logins-at-rest-rafiki_secrets_key).

## Environment

rafiki's variables are `RAFIKI_`-prefixed; `pkg/paths.Get` reads exactly the
current name (older `FUNDI_*`/`PIC_*` spellings are retired and silently
ignored). `.env.example` documents each one in full.

| | |
|---|---|
| `RAFIKI_PROFILE` | client-side: selects a profile for one shell (see [Profiles](#profiles)) |
| `RAFIKI_INSTRUCTIONS` | user-global instruction file (default `~/.config/rafiki/instructions.md`) |
| `RAFIKI_SKILLS_DIRS` | on-disk skill directories, path-list separated (opt-in — default is the daemon's database store). May be symlinks |
| `RAFIKI_MCP_CONFIG` | global `.mcp.json` (default `~/.config/rafiki/mcp.json`) |
| `RAFIKI_LSP_CONFIG` | global `lsp.json` for language server config (default `~/.config/rafiki/lsp.json`) |
| `RAFIKI_CONFIG` | daemon-side: path to `rafikid.toml` (default `~/.config/rafiki/rafikid.toml`). Its `[telemetry]` section configures OTLP export; `OTEL_EXPORTER_OTLP_*` env vars override it, and its `[mcp_oauth]` section sets the outbound destination policy for MCP OAuth (see [MCP OAuth](#mcp-oauth)) |
| `RAFIKI_PROXY_LISTEN` | bind address for the proxy face (default `:8035`) |
| `RAFIKI_PPROF_LISTEN` | daemon-side: loopback address for `net/http/pprof` (default `127.0.0.1:6060`, always on; `off` disables). Must be a loopback IP, the listener is unauthenticated. If the default address is taken the daemon logs a warning and starts without it; an explicitly set address that cannot bind refuses startup |
| `RAFIKI_DB` | the conversation-store database; **required** — a DB-less daemon has no history, cost accounting, task ledger, user identity, executor plane or conversation leases, and `rafikid` refuses to start without it. A postgres URL for a database you provide, or the word `embedded` for rafikid's own PostgreSQL 18 (see [Paths](#paths) and [Installing rafiki](install.md#the-embedded-database)); `rafikid db psql` opens `psql` on either |
| `RAFIKI_CONV_CACHE_BYTES` | daemon-side: the per-daemon conversation node cache, in bytes (default `268435456` = 256 MiB), charged by stored content bytes (decoded messages are extra; see `rafiki_conv_cache_bytes`). One cache per daemon serves the proxy face, the review worker and every in-process child, so history captured by one is already cached for the others. Unset means `268435456`; anything that is not a positive integer (`<= 0` included) refuses startup |
| `RAFIKI_DAEMON_ID` | stable identity for this daemon — what a conversation lease records as its holder. Optional on a laptop (generated on first run); **required in Kubernetes**, where the pod filesystem is ephemeral |
| `RAFIKI_HEARTBEAT_INTERVAL` | how long a continuously-working child runs before its parent gets a coalesced check-in (Go duration, default 4m; `0` disables). A deadline on the scheduler, not a tick — the first check-in lands exactly one interval into a working spell |
| `RAFIKI_CONTROL_LISTEN` | TCP address for the remote control plane. Unset = UDS only. Requires `RAFIKI_DB` |
| `RAFIKI_CONTROL_TLS_CERT` / `RAFIKI_CONTROL_TLS_KEY` | PEM cert/key for the control plane TCP listener; mandatory when `RAFIKI_CONTROL_LISTEN` is set |
| `RAFIKI_URL` / `RAFIKI_TOKEN` | **daemon-side only.** Points a `rafikid`-spawned `claude` child at an external rafiki instance instead of the embedded proxy face, plus its bearer token. Client-side both names are hard errors (a profile names the daemon instead) except for `rafiki executor serve`/`service install`, which still derive `--connect` from `RAFIKI_URL` |
| `RAFIKI_DEFAULT_MODEL` | **daemon-side only** — the model the proxy face falls back to when a request names none |
| `RAFIKI_TOOLS_WEB` | `1` enables the fundi `webfetch`/`websearch` tools (default off) |
| `RAFIKI_BRAVE_API_KEY` | optional: use the Brave Search API for `websearch` instead of scraping DuckDuckGo Lite |
| `RAFIKI_BASH_RTK` | route fundi's `bash` output through [rtk](https://github.com/rtk-ai/rtk): `auto` (default), `on`, `off` |
| `RAFIKI_LOG_LEVEL` | daemon log verbosity: `debug`, `info` (default), `warn`, `error`. The daemon's `--log-level` flag overrides it. `debug` exposes per-request housekeeping lines |
| `RAFIKI_EXECUTOR_SELECTOR` | client-side default label selector for `rafiki create --executor-selector` |
| `RAFIKI_EXECUTORS_ENABLED` | daemon-side: `0`/`false` refuses executors outright. Defaults ON when `RAFIKI_CONTROL_LISTEN` is unset (UDS-only trust boundary), OFF once it's set |

**OpenTelemetry export** is configured in `rafikid.toml` (or the standard
`OTEL_EXPORTER_OTLP_*` env vars, which win over the file):

```toml
[telemetry]
endpoint = "http://127.0.0.1:4318"   # an OTLP collector
protocol = "http/protobuf"           # or "grpc"
content  = "off"                     # "all"/"rules" export prompt & reply text
```

Tracing turns on as soon as an endpoint is configured; unset means a no-op
provider. Postgres query spans start only inside an existing span, so the
indexer and background sweeps never produce root traces, and query parameters
are never recorded. `content` gates prompt, reply and tool-argument text;
errors are always exported.

**Web access (webfetch/websearch)** is opt-in (`RAFIKI_TOOLS_WEB=1`, daemon
side) since a fundi child may run unattended without egress. When disabled
the tools never appear in `tools[]`. `webfetch` resolves and checks the
**resolved IP** (blocking loopback, link-local/metadata, RFC 1918, IPv6 ULA —
a DNS name pointing at a private address is blocked too) and caps body reads
at 100 KB while reading, not after. `websearch` uses DuckDuckGo Lite by
default (no key) or Brave if `RAFIKI_BRAVE_API_KEY` is set.

Once `RAFIKI_DB` is set, `rafiki conversations stats|search|export|query`
queries persisted history through the daemon socket (no separate DB
credentials needed on the client machine) — the same queries as `rafikid
agent stats|search|export|query`, sibling renderers, transport-only
difference. Output is table on a TTY and a pipe alike by default; `-o
json`/`-j` for pretty JSON, `-J`/`-o jsonl` for one record per line. See
`docs/agent-cli.md` and `docs/reference/control-protocol.md` §2.3.

`rafiki conversations review <id|name>...` asks the daemon to run the same
LLM-driven skill-gap detector `rafikid agent analyze` uses, but over Connect
— no DSN needed on the client, and it works against a remote daemon.
`--stage rank` also persists findings; `rafiki conversations findings` lists
them. `rafiki close --review` runs it automatically on every conversation a
close touches (best-effort — a failed review is reported but never fails the
close itself).

## Telemetry

`rafikid` reads its own configuration (the `[telemetry]` section and the `[mcp_oauth]` destination policy above, more sections over time) from `rafikid.toml`, at `$RAFIKI_CONFIG` else `<ConfigDir>/rafikid.toml` (a missing file means defaults, and an unknown key fails startup). Setting an OTLP endpoint there, or in the standard `OTEL_EXPORTER_OTLP_*` environment variables that override it, exports OpenTelemetry traces: one trace per agent turn, `execute_tool` and `chat` spans nested under it, cross-agent causality as span links (armed only once the send or spawn that causes a turn is accepted), and postgres spans only under an active parent. Prompt, reply and tool-argument text is opt-in via content rules; errors are always exported. Metrics are independent of tracing and served at `/metrics`. See [`docs/reference/telemetry.md`](../reference/telemetry.md) for the configuration, span and attribute vocabulary, content policy, and a TraceQL query for one agent tree.
