# rafikid.toml

`rafikid.toml` configures the daemon. Its default location is
`<config dir>/rafikid.toml` (normally `~/.config/rafiki/rafikid.toml`); set
`RAFIKI_CONFIG` to use a different path. The file is optional. Unknown keys,
wrong TOML types, and an invalid database mode/DSN combination are errors.

Keep the file owned by the daemon user and not writable by group or others.
Keep the parent directory protected as well. At startup the daemon warns if the
file, its configured parent, or the resolved symlink target's parent is owned by
another user or writable by group or others. This check is advisory. These settings select executables and the proxy
endpoint that daemon-managed children are sent to.

For the env-backed settings below, precedence is:

1. The process environment, including variables explicitly set to empty.
2. `service.env` (fills gaps in the process environment; first assignment wins).
3. `rafikid.toml` (fills remaining gaps for settings present in the file).
4. Each reader's own default.

Separate flags and per-request settings still work as documented by their readers.
Use TOML booleans for switches and an array of strings for `proxy.kinds`.
Durations must be TOML strings such as `"4m"` accepted by `time.ParseDuration`;
integers and floats are rejected. The boolean settings whose reader only tests
for `1` do not set an env variable when configured as `false`.

Invalid TOML stops daemon startup. The `fundi` subprocess instead warns and
uses its existing environment and defaults so an edit does not interrupt new
launches from a running daemon. `rafikid proxy record` skips daemon TOML and
does not resolve or rewrite database settings. Normal startup still loads
`service.env` into the process environment, which the recorder’s `--exec`
command inherits.

`rafikid config show` reports values and sources for **this invocation**. It does
not query a running daemon or read launchd/systemd unit values. An explicitly
empty `RAFIKI_DB` appears as `(empty)` for both database mode and DSN in text
and JSON, with its original source. It masks lower-precedence settings and
leaves the daemon without a configured database.

## Migrating existing settings

Run `rafikid config migrate` to move registered settings from `service.env`
to `rafikid.toml`. If the files disagree, resolve the reported conflicts and
rerun the command. Setup, migration and service install put a password
extracted from a DSN into `service.env`. They refuse an explicit empty
password and warn before replacing a different saved `PGPASSWORD`, without
printing either value. If the process already inherits a different `PGPASSWORD`
(including an explicitly empty value), they refuse before writing and ask you
to unset the override so the effective password cannot change by accident.
Managed setup checks the password and configuration edits before it creates
a container or volume or writes its setup state.
Before publishing, migration checks that the complete candidate TOML can be
rendered for startup and that `service.env` can be rewritten. A validation
refusal leaves both files unchanged. Migration compares TOML literals textually:
even `'warn'` and `"warn"` conflict.

The daemon logs names of registered settings from its process environment at
startup; these can include values baked into its unit. `config migrate` only
sees the environment of the process invoking it and separately provides hints
for that environment. `rafiki service install` imports only the nonempty
`RAFIKI_DB`, `RAFIKI_PROXY_LISTEN`, `RAFIKI_PROXY_KINDS`, `RAFIKI_URL`, and
`RAFIKI_DEFAULT_MODEL` variables exported by the installing shell. It refuses
before changing configuration or the unit if any captured assignment conflicts
with an active value in `service.env`, or if the shell DSN's password differs
from a saved `PGPASSWORD`. Reconcile the file with the shell or unset the
conflicting shell variable before retrying. Rewrites of `service.env` publish a
private (0600) file, including when only commenting out migrated settings.
The installer does not read values from the old unit. Save any settings present only in the unit into
TOML (or `service.env` for credentials) before reinstalling. Move other settings
manually and remove the original environment overrides when ready.

Use an HTTP(S) URL without userinfo for `proxy.external_url` (`RAFIKI_URL`). Put
the proxy credential in `RAFIKI_TOKEN` rather than in the URL. `config show`
withholds credential-bearing or invalid proxy URLs; migration and service
install refuse them without printing the URL.

Service units preserve non-empty `XDG_CONFIG_HOME`, `RAFIKI_CONFIG` and
`RAFIKI_ENV_FILE` from the installing shell even when other shell capture is
disabled, so the daemon reads the same files the installer wrote. Install
refuses carriage returns or newlines in any of these path overrides. Setup and
service install honor `RAFIKI_CONFIG` and `XDG_CONFIG_HOME` from the already
selected `service.env` when the process does not set those names.

## `[database]`

Use `mode = "embedded"` without a `dsn`, or `mode = "external"` with a DSN.
Setting `dsn` without `mode` is an error. A DSN must not contain a password,
including a URL password parameter or a `password=` keyword. Put the password
in `PGPASSWORD` in the environment or the private `service.env` instead.
After loading `service.env` and `rafikid.toml`, `rafikid` removes `PGPASSWORD`
and `PGSSLPASSWORD` from its environment. It applies them only to the selected
external connection: `--db`, `RAFIKI_DB` (including from TOML), or
`RAFIKI_TEST_DSN` for subcommands that support that fallback. For pgx, an
explicit DSN setting (even empty) wins over the selected PostgreSQL service
file, and both take precedence over the environment fallback. The embedded
server does not use these fallbacks. Database credentials do not go into
service units or agent-child environments. `proxy record --exec` is a
diagnostic exception: it skips database configuration and inherits the
environment, so do not supply database secrets to that invocation.

Put an encrypted TLS private key's passphrase in `PGSSLPASSWORD` in the private
`service.env`, not `sslpassword` in TOML. `psql`, `pg_dump`, and `pg_restore`
receive the connection settings without adding secrets to their command lines.
Because libpq does not read `PGSSLPASSWORD` directly, on Linux rafikid passes it
through an anonymous in-memory service descriptor. There is no named file or
disk fallback, even if the process is killed. Linux requires `memfd_create`
and `/proc/self/fd`; the passphrase must fit on a single libpq service line
without line breaks or trailing whitespace. On macOS these three rafikid
commands refuse before launching a client only if the resolved DSN contains a
nonempty `sslpassword`. Use an unencrypted client key without `sslpassword`
or `PGSSLPASSWORD`, or run the command on Linux. A `PGSSLPASSWORD` fallback is
only added when the selected external connection can use TLS and has a client
key configured or discovered by default. Merely setting it does not affect
embedded or password-only connections. The macOS restriction does not affect
pgx connections made by rafikid. The wrappers do not inherit ambient `PG*`
settings, `RAFIKI_DB`, or `RAFIKI_TEST_DSN`; only a connecting client receives
its selected settings. The non-connecting `pg_dump --version` probe receives
none of them. The daemon's own pgx connections still honor PostgreSQL service
precedence. For DSNs that select an existing service by name, use libpq
clients directly with that service.

The memory-based embedded defaults fall back to `128MB` shared buffers and `4GB` effective cache
size when the RAM probe fails.

| Key | Environment | Default | Description |
| --- | --- | --- | --- |
| `database.mode` | `RAFIKI_DB` | none: the daemon refuses to start | Select embedded or external PostgreSQL. |
| `database.dsn` | `RAFIKI_DB` | none | Connection string for external PostgreSQL, without a password. |
| `database.shared_buffers` | `RAFIKI_PG_SHARED_BUFFERS` | 15% of RAM, at most 2GB | Shared buffer memory for embedded PostgreSQL. |
| `database.effective_cache_size` | `RAFIKI_PG_EFFECTIVE_CACHE_SIZE` | 50% of RAM | Planner estimate of cached data for embedded PostgreSQL. |
| `database.work_mem` | `RAFIKI_PG_WORK_MEM` | 16MB | Working memory per sort or hash operation. |
| `database.maintenance_work_mem` | `RAFIKI_PG_MAINTENANCE_WORK_MEM` | 256MB | Working memory for maintenance operations. |
| `database.random_page_cost` | `RAFIKI_PG_RANDOM_PAGE_COST` | 1.1 | Planner cost of a random page read. |

## `[log]`

| Key | Environment | Default | Description |
| --- | --- | --- | --- |
| `log.level` | `RAFIKI_LOG_LEVEL` | info | Daemon log level: debug, info, warn, or error. |

## `[proxy]`

| Key | Environment | Default | Description |
| --- | --- | --- | --- |
| `proxy.listen` | `RAFIKI_PROXY_LISTEN` | :8035 | HTTP proxy bind address. |
| `proxy.broadcast_listen` | `RAFIKI_BROADCAST_LISTEN` | disabled | OpenRouter broadcast webhook bind address; this listener does not authenticate callers. |
| `proxy.provider_guard` | `RAFIKI_PROVIDER_GUARD` | on | Enable automated provider cache protection. |
| `proxy.default_model` | `RAFIKI_DEFAULT_MODEL` | none | Fallback model for requests that do not name one. |
| `proxy.kinds` | `RAFIKI_PROXY_KINDS` | claude | Agent kinds routed through the proxy. |
| `proxy.external_url` | `RAFIKI_URL` | the daemon's own proxy face | External proxy URL for daemon-managed children. |
| `proxy.record_requests` | `RAFIKI_RECORD_REQUESTS` | off | Capture raw request and response bodies for all sessions. |

## `[control]`

| Key | Environment | Default | Description |
| --- | --- | --- | --- |
| `control.listen` | `RAFIKI_CONTROL_LISTEN` | unix socket only | Optional TCP control bind address. |
| `control.tls_cert` | `RAFIKI_CONTROL_TLS_CERT` | none (required with control.listen) | Path to the control listener's TLS certificate. |
| `control.tls_key` | `RAFIKI_CONTROL_TLS_KEY` | none (required with control.listen) | Path to the control listener's TLS private key file. |

## `[executors]`

| Key | Environment | Default | Description |
| --- | --- | --- | --- |
| `executors.enabled` | `RAFIKI_EXECUTORS_ENABLED` | on unless control.listen is set | Enable the executor plane when a database is configured. |
| `executors.startup_wait` | `RAFIKI_EXECUTOR_STARTUP_WAIT` | 40s (0 disables) | Longest time a starting daemon holds control calls for its executors to reconnect. |
| `executors.binaries_dir` | `RAFIKI_EXECUTOR_BINARIES` | release download cache | Directory supplying executor binaries. |

## `[debug]`

| Key | Environment | Default | Description |
| --- | --- | --- | --- |
| `debug.pprof_listen` | `RAFIKI_PPROF_LISTEN` | 127.0.0.1:6060 (`off` disables) | Loopback pprof bind address, or off. |

## `[agents]`

| Key | Environment | Default | Description |
| --- | --- | --- | --- |
| `agents.heartbeat_interval` | `RAFIKI_HEARTBEAT_INTERVAL` | 4m (0 disables) | Time before an agent heartbeat; zero disables it. |
| `agents.max_depth` | `RAFIKI_MAX_DEPTH` | 3 | Absolute spawn depth ceiling. |
| `agents.disable_memory_autoload` | `RAFIKI_DISABLE_MEMORY_AUTOLOAD` | off | Disable memory autoload for agent sessions. |
| `agents.context_warning` | `RAFIKI_CONTEXT_WARNING` | adaptive (0 disables) | Override the adaptive context warning with a fixed fraction of the model window. |
| `agents.context_warning_min_tokens` | `RAFIKI_CONTEXT_WARNING_MIN_TOKENS` | 400000 | Minimum prompt tokens for the adaptive warning, subject to the 80% backstop. |
| `agents.context_overhead_warning` | `RAFIKI_CONTEXT_OVERHEAD_WARNING` | 0.15 (0 disables) | Fraction of the model window above which request overhead raises a warning; 0 turns both overhead warnings off. |

When `agents.context_warning` is omitted, the warning threshold is
`min(0.8 × window, max(0.5 × window, context_warning_min_tokens))`.
An explicit fraction (including `0.8`) bypasses the adaptive calculation; `0`
disables warnings. `agents.context_warning` is the daemon-wide level: a child's
own level (`rafiki settings --context-warning`) overrides it for that child,
and `0` disables warnings for every child. An unknown window produces no
warning. The notice tells
agents to compact at the first safe checkpoint: finish any step already in
progress, then compact before starting another step. Don't wait for a higher
threshold or for pending workers, jobs, or questions; record them in the
handover. Agents about to finish the assignment can finish instead. Long-lived
coordinators assume work remains.

An agent that keeps working is warned again each time its prompt has grown by a
further 10% of the window since the last warning, until its context root changes.

The warning does not initiate compaction. Built-in prompts for fundi and
managed Claude agents with the `compact` tool give the same guidance without
requiring context usage polling or an auto-loaded memory.

A recorded context warning is offered on the next successful tool result.
A context-root change (Fundi `/clear`, Claude `/clear` once the new session ID
is adopted, or a successful compaction) discards warnings still pending for the
previous root without discarding pin notices.

Daemon-managed top-level fundi agents configured with a direct Anthropic model
request one-hour cache breakpoints for the system prompt and message history.
Parented fundi agents keep the five-minute policy. The daemon does not change
Claude Code's caching. Rafiki's spend estimates and budget checks price provider-reported one-hour
writes separately. Older records without the breakdown keep their original
five-minute estimate.

The overhead warning fires in two cases: `Large` when the request overhead is over
the `agents.context_overhead_warning` fraction of the model window, and `Grew`
when an overhead group has grown at least 25% and 20,000 bytes over the same
conversation's earlier settled rows or the previous launch with the same
settings. The fraction takes 0 to 1; `0` turns both overhead warnings off and an
invalid value falls back to 0.15.

## `[tools]`

| Key | Environment | Default | Description |
| --- | --- | --- | --- |
| `tools.bash_rtk` | `RAFIKI_BASH_RTK` | auto | Shell output compression: auto, on, or off. |
| `tools.web` | `RAFIKI_TOOLS_WEB` | off | Enable web search and fetch tools. |
| `tools.lsp_disable` | `RAFIKI_LSP_DISABLE` | off | Disable language-server tools. |

## `[sandbox]`

| Key | Environment | Default | Description |
| --- | --- | --- | --- |
| `sandbox.image` | `RAFIKI_SANDBOX_IMAGE` | ghcr.io/graveland/rafiki-sandbox:latest | Default sandbox container image. |
| `sandbox.network` | `RAFIKI_SANDBOX_NETWORK` | egress | Default sandbox network mode: egress or none. |
| `sandbox.ttl` | `RAFIKI_SANDBOX_TTL` | 168h | Default sandbox lifetime. |
| `sandbox.max_ttl` | `RAFIKI_SANDBOX_MAX_TTL` | 720h | Maximum sandbox lifetime. |
| `sandbox.max_per_owner` | `RAFIKI_SANDBOX_MAX_PER_OWNER` | 8 | Limit on sandboxes per owner. |
| `sandbox.sweep_interval` | `RAFIKI_SANDBOX_SWEEP_INTERVAL` | 60s | Interval between sandbox expiry sweeps. |
| `sandbox.child_max_memory_bytes` | `RAFIKI_SANDBOX_CHILD_MAX_MEMORY_BYTES` | 0 (no clamp) | Upper bound on child sandbox memory in bytes. |
| `sandbox.child_max_cpus` | `RAFIKI_SANDBOX_CHILD_MAX_CPUS` | 0 (no clamp) | Upper bound on child sandbox CPU cores. |
| `sandbox.child_max_pids` | `RAFIKI_SANDBOX_CHILD_MAX_PIDS` | 0 (no clamp) | Upper bound on child sandbox process count. |

## `[eventbuf]`

| Key | Environment | Default | Description |
| --- | --- | --- | --- |
| `eventbuf.debounce` | `RAFIKI_EVENTBUF_DEBOUNCE_MS` | 5s | Quiet interval before flushing a fragment; whole milliseconds only. |
| `eventbuf.max_wait` | `RAFIKI_EVENTBUF_MAX_WAIT_MS` | 60s | Maximum delay before flushing a fragment; whole milliseconds only. |
| `eventbuf.max_bytes_per_fragment` | `RAFIKI_EVENTBUF_MAX_BYTES_PER_FRAGMENT` | 8192 | Maximum bytes in an event fragment. |
| `eventbuf.max_fragments` | `RAFIKI_EVENTBUF_MAX_FRAGMENTS` | 30 | Maximum fragments in a delivered batch. |
| `eventbuf.max_bytes_per_flush` | `RAFIKI_EVENTBUF_MAX_BYTES_PER_FLUSH` | 65536 | Maximum bytes in a delivered batch. |

## `[events]`

| Key | Environment | Default | Description |
| --- | --- | --- | --- |
| `events.retention` | `RAFIKI_EVENT_RETENTION` | 24h (0 keeps events until close) | Age after which live non-script events are swept, keeping the ordinal head, latest fork-fit witness, and latest close event. Script history does not expire. |

## `[review]`

| Key | Environment | Default | Description |
| --- | --- | --- | --- |
| `review.model` | `RAFIKI_REVIEW_MODEL` | none | Default model for conversation review. |
| `review.profile` | `RAFIKI_REVIEW_PROFILE` | none | Default analyzer profile for review. |
| `review.budget_usd` | `RAFIKI_REVIEW_BUDGET_USD` | 0 (no cap) | Default review budget in USD. |
| `review.max_budget_usd` | `RAFIKI_REVIEW_MAX_BUDGET_USD` | no clamp | Operator ceiling on review budgets in USD. |
| `review.min_turns` | `RAFIKI_REVIEW_MIN_TURNS` | 0 | Minimum conversation length in turns for review. |
| `review.analyzer_dir` | `RAFIKI_ANALYZER_DIR` | none | Directory searched for analyzer profiles. |

## `[pymodule]`

| Key | Environment | Default | Description |
| --- | --- | --- | --- |
| `pymodule.sync_timeout` | `RAFIKI_PYMODULE_SYNC_TIMEOUT` | 5m | Timeout for a pymodule sync to one executor. |
| `pymodule.uv` | `RAFIKI_PYMODULE_UV` | uv | Command for running uv. |
| `pymodule.python` | `RAFIKI_PYMODULE_PYTHON` | python3 | Command for running Python. |

## `[conversations]`

| Key | Environment | Default | Description |
| --- | --- | --- | --- |
| `conversations.cache_bytes` | `RAFIKI_CONV_CACHE_BYTES` | 268435456 | Conversation node cache budget in bytes. |

## `[providers]`

| Key | Environment | Default | Description |
| --- | --- | --- | --- |
| `providers.chatgpt_client_version` | `RAFIKI_CHATGPT_CLIENT_VERSION` | 0.165.0 | Client version sent when fetching ChatGPT model entitlements. |

## `[push]`

A phone brings its own relay, and the daemon posts to it only when it is in this
list. An address is `https://` without a path; plain `http://` is accepted for a
loopback address only, for testing a relay. Push also needs `RAFIKI_SECRETS_KEY`.
See [Push notifications](../guide/push.md).

| Key | Environment | Default | Description |
| --- | --- | --- | --- |
| `push.relays` | `RAFIKI_PUSH_RELAYS` | https://rafiki-relay.graveland.dev | Relays that phones may use for push notifications; an empty list turns push off. |

## `[vault]`

Unset `addr` disables the Vault secret source: a `vault` definition is then
listed and refused rather than resolved. The daemon never contacts Vault at
startup. The JWTs it signs for `vault.role` use `issuer` and `audience`, and
`ca_cert` adds a PEM CA bundle when the server certificate is not in the system
roots. `RAFIKI_VAULT_JWT_KEY` is the Ed25519 signing seed (base64 of 32 bytes)
and belongs in the environment or `service.env`, never this file; `rafiki setup`
generates it.

| Key | Environment | Default | Description |
| --- | --- | --- | --- |
| `vault.addr` | `RAFIKI_VAULT_ADDR` | none: Vault disabled | Vault server URL; unset disables the Vault secret source. |
| `vault.auth_mount` | `RAFIKI_VAULT_AUTH_MOUNT` | jwt | Mount path of Vault's JWT auth method. |
| `vault.role` | `RAFIKI_VAULT_ROLE` | rafiki | JWT auth role rafikid logs in with. |
| `vault.audience` | `RAFIKI_VAULT_AUDIENCE` | rafiki | aud claim of the JWTs rafikid signs. |
| `vault.issuer` | `RAFIKI_VAULT_ISSUER` | rafiki | iss claim of the JWTs rafikid signs. |
| `vault.kv_mount` | `RAFIKI_VAULT_KV_MOUNT` | rafiki | KV v2 mount a bare `rafiki secret import vault` searches, under <mount>/data/<owner>/ and <mount>/data/shared/. |
| `vault.ca_cert` | `RAFIKI_VAULT_CACERT` | system roots | Path to a PEM CA bundle for the Vault server. |

## Native TOML sections

- `[telemetry]` configures tracing and content export. See [Telemetry](telemetry.md).
- `[mcp_oauth]` configures MCP OAuth network allowlists. See [MCP OAuth](mcp-oauth.md).

## Environment only

Keep `RAFIKI_SECRETS_KEY`, `RAFIKI_VAULT_JWT_KEY`, `RAFIKI_TOKEN`,
`RAFIKI_BRAVE_API_KEY`, `PGPASSWORD`, `PGSSLPASSWORD`, and provider API keys out
of `rafikid.toml`. Use the environment or `service.env`.

These variables are not TOML settings:

| Variable | Why it stays outside this file |
| --- | --- |
| `RAFIKI_CONFIG` | Locates `rafikid.toml` before it can be read. |
| `RAFIKI_ENV_FILE` | Locates the service environment file loaded before the daemon config. |
| `RAFIKI_PROVIDERS` | Selects the separate provider definitions file. |
| `RAFIKI_INSTRUCTIONS` | Selects the separate instructions file. |
| `RAFIKI_MCP_CONFIG` | Selects the separate MCP server configuration file. |
| `RAFIKI_LSP_CONFIG` | Selects the separate language-server configuration file. |
| `RAFIKI_SKILLS_DIRS` | Selects separate skill roots. |
| `RAFIKI_DAEMON_ID` | Selects the daemon instance and its instance-specific paths. |
