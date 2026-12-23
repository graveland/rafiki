# Agent secrets

An agent that needs a credential (gh, a cloud API, a database) normally gets it
from whatever sits in its executor's environment or home directory, which hands
every agent on that machine every credential it has. A **secret definition**
replaces that with a named grant: the agent asks for a name, the daemon resolves
it, and the value reaches the tool as environment for one call. The value never
enters the model's context, the conversation tree, recall or telemetry in the
ordinary case, and it is never returned by any RPC.

## Definitions

A definition is a per-owner record with no value in it:

```
name:        github
description: PAT for brentg/* repos, read+write
source:      rafiki
fields:
  token: GH_TOKEN
```

```
name:        staging-db
description: read-only role on staging postgres, fresh per agent
source:      rafiki
fields:
  username: { env: PGUSER, scrub: false }
  password: PGPASSWORD
```

- **name** is what an agent passes to a tool (`secret_list` shows it).
- **description** is what `secret_list` shows the model.
- **source** says where the values come from. `rafiki` seals them in Postgres:
  one blob per field in `conversations.secret_value`, AES-256-GCM under
  `RAFIKI_SECRETS_KEY`, bound by associated data to
  `owner|secret|<definition id>|<field>`.
- **fields** maps the source's key to the environment variable the value is
  exposed as. A field can be marked as not secret (a trailing `!` in the TUI,
  `--no-scrub` on the CLI): it is then left out of the scrub set and exempt from
  the minimum-length rule, which is what a username or a host name needs. In the
  TUI's value prompt (`v`) each field shows `scrubbed`/`not scrubbed` and
  `ctrl+t` flips the selected field; in the add/edit form Enter moves to the next
  row (saving on the last) and `ctrl+s` saves from any row. Flipping a field to
  scrubbed is refused while its stored value is under 8 bytes.

A definition whose source is `vault` resolves from HashiCorp Vault instead of
from Postgres; see [Vault](#vault) below. A daemon with no Vault configuration
still creates and lists one, and refuses every call that names it with
`secret "<name>" uses Vault, which is not configured on this daemon`.

The daemon needs `RAFIKI_SECRETS_KEY` (base64 of exactly 32 bytes) to seal and
open values. `rafiki setup` writes one into `service.env`, adopting a key you
already exported rather than generating a second one, and never rotates it:
rotating orphans every sealed value and every stored provider login. A daemon
with no key still serves the definition verbs, answers `Unavailable` for a value
write, and refuses every resolve. The daemon removes the variable from its own
environment once the box is in memory, so nothing it starts inherits it.

### Names, env names and descriptions

- A name matches `^[a-z0-9][a-z0-9._-]{0,63}$`. `all` and `none` are refused as
  names: both are settings literals, so a definition called either could never
  be selected (the globs `al?` and `non?` do select them).
- An env name matches `^[A-Z_][A-Z0-9_]*$` and must be unique within a
  definition. These are refused because they change how a command executes or
  collide with rafiki's own: `PATH`, `IFS`, `BASH_ENV`, `ENV`, `AI_AGENT`, and
  any name with the prefix `LD_`, `DYLD_`, `RAFIKI_` or `ANTHROPIC_`.
- A description is capped at 200 characters with control characters stripped.
  **Names and descriptions reach the model**, through `secret_list` and through
  error messages, so neither is secret: a description is a prompt-injection
  channel for whoever can write one, and the CLI says so where you type it.

A value for a field that is scrubbed must be at least 8 bytes. A shorter value
is refused at write, because scrubbing it would redact ordinary output.

A definition's `(owner, name)` is unique among live rows, so a deleted name can
be re-created; the tombstoned row is kept while something may still reference
its id.

## The `rafiki secret` verbs

```
rafiki secret ls
rafiki secret put github --field token=GH_TOKEN --description "PAT for brentg/* repos"
rafiki secret put staging-db --field username=PGUSER --field password=PGPASSWORD \
    --no-scrub username
printf %s "$TOKEN" | rafiki secret set github token
rafiki secret rm github
```

- **`rafiki secret ls`** (alias `list`) prints one row per definition: `NAME`,
  `SOURCE`, `FIELDS` (as `key=ENV`, with `(!scrub)` on a field that is not
  secret), `VALUES SET` (the field KEYS that hold a sealed value) and
  `DESCRIPTION`. There is no verb that reads a value back, because no RPC
  returns one.
- **`rafiki secret put <name>`** creates or updates a definition. It MERGES over
  the stored one: a flag you omit keeps its stored value, and an explicit
  `--field` list replaces the whole mapping. It prints `saved secret "<name>"
  as version <n>`.
- **`rafiki secret set <name> <field>`** seals one field's value. The value is
  read from stdin and is deliberately not a flag or an argument, so it never
  lands in shell history or in `ps`; on a terminal you are prompted without
  echo. One trailing newline is stripped, so `printf %s` is how you pass a value
  with none. It prints `set <field> on "<name>" (version <n>)`.
- **`rafiki secret rm <name>`** (aliases `remove`, `delete`) tombstones the
  definition and deletes its sealed values in the same transaction, then prints
  `deleted secret "<name>"`.

These verbs need a user credential. They are `namedUser` on the control plane,
so a child's own credential cannot read or write its owner's definitions, and a
local profile with no token lists and edits nothing. There is no agent tool for
them: an agent sees definitions through `secret_list` and uses them through
`bash`.

## The `secrets` setting

A child may use a name only if the name is in its own **secret set** and in
every ancestor's. The set is a list of patterns, never a resolved list of names:

- `all` means every definition the owner has, including ones created later.
- a definition name, such as `github`.
- a glob over names, where `*` matches any run of name characters and `?`
  exactly one. `**` is refused, because names are flat. A `.` in a name gives a
  soft namespace, so `prod.*` selects `prod.db` and `prod.aws`.

On the CLI and in the TUI the set is a comma-separated list, with the extra
literals `all` and `none` (`none` is the empty set, and it cannot be combined
with other entries). The set is stored as the patterns you gave, never expanded
at spawn, so `aws-*` covers an `aws-prod` definition created tomorrow.

The set is not fixed for a child's lifetime: the operator can also replace it
on a running agent with `rafiki settings <agent> --secrets ...` or `e` in the
cockpit (the cockpit's blank secrets row means unchanged and `none` clears; a
present-empty set means none, not inherit). Only the operator may edit it: a
child credential is refused. A live child is steered with one
`SECRET SET CHANGED` notice naming the new patterns, never a value, and a
secret already delivered to a running background job stays in that job's
environment. The edit changes the one child only: descendants are not
rewritten, and the ancestor chain still narrows them at use time. An exited
child's edit applies on resume without a notice.

The field is tri-state, on a spawn and on a preset alike:

| Value | Means |
|---|---|
| absent | the child inherits its spawner's set; a top-level spawn gets none |
| present and empty (`none`) | no secret at all |
| present with patterns | exactly those patterns |

### Where the client gets the set

`rafiki create` resolves the set once, strongest first:

```
--secrets (a comma list of names and globs, "all", or "none" for none)
the named preset's secrets (the daemon applies it; the field stays absent)
the resolved profile's "secrets" key
the set last spawned from this profile (remembered per profile)
unset: the daemon's default, which is a copy of the spawner's set
```

`rafiki profile set --secrets <list>` writes the profile's default. The
remembered value is what the last successful create from this profile actually
sent, recorded per profile and never per kind; an explicit `none` IS recorded,
because clearing a set is a decision, while a field left absent for a preset to
decide is not recorded at all.

The interactive spawn form has a `secrets` row beside the executor row, and it
shows what it will send: `sends: github, aws-*` for a list and `sends: none` for
the empty set. A blank row means `(daemon default)`, so the daemon's rule
applies. Under a preset the row is left blank and says `(preset decides)`,
because the daemon applies the preset's own set and sending a copy back would be
a second answer to one question. The row completes definition names, plus `all`
and `none`.

### A preset carries a set too

A preset may carry `secrets` in its JSON, for any kind, with the same tri-state
as its `tools`/`skills`/`mcp_servers` allowlists. A researcher seat that should
touch no credential sets `[]`. The daemon fills a preset's set into a spawn only
when the spawn's own field is absent; a resume never re-resolves it, and the
operator's `SetSettings` is the only later writer: the set lives on the child's
row.

### What a child can actually use

Narrow only, checked at use: a name is usable if it matches the child's own set
and every ancestor's, closed ancestors included. A child can therefore pass a
set to its own children and narrow them further, and can never widen what it was
given. A script child may carry a set like any other kind, so a script
coordinator can hand its workers a smaller set than its own.

At spawn and on an operator edit the set is refused for a typo: a LITERAL
name (one with no `*` or `?`) that matches no definition the parent's chain
currently allows is refused, which is how `gihtub` is caught before a paid
turn. A glob is accepted because it may match a definition created later. Two
more refusals exist: a non-empty set on a lineage with no owner (`secrets
require an owned agent`), and a non-empty set on a claude child in native
workspace mode, which is refused at spawn, on an operator edit and on resume
with `secrets need rafiki workspace tools; this claude child runs Claude
Code's native tools`, because that child's `Bash` and `Read` act on the launch
host and never pass through the daemon's scrubbing.

The set is a filter on names and nothing else: `all` resolves nothing at spawn
and costs nothing until a call uses a secret.

## Using a secret

### `bash(secrets: [...])`

Both spellings of the shell tool take a `secrets` argument: `bash` for a fundi
child, and the Claude-shaped `Bash` on the MCP face. `pymodule_run` and
`agent_send` steps take none.

```json
{"command": "gh pr list --repo brentg/rafiki", "secrets": ["github"]}
```

The daemon checks every name against the child's set and every ancestor's, then
checks the executor the call will run on, then resolves each definition (or
reuses this child's cached resolution for that definition version) and sends the
values to the executor as **that call's environment only**. Values never appear in argv
and are never written to disk by rafiki. The command's own output may be: a
background job's output spills to executor-local files and is released with the
workspace.

The result starts with a header naming what was set, names only:

```
env: GH_TOKEN (github), PGUSER PGPASSWORD (staging-db)
```

Every refusal happens before the command runs:

- an unknown name and a name this child may not use answer with ONE text,
  `unknown secret "<name>"; available: <names this child may use>`, so the error
  is not an oracle for other names. A child whose namespace cannot be read at
  all (unknown, ownerless, no live root row, no secret store) gets
  `secrets are not available to this agent`.
- a budget-halted child resolves nothing: `this agent is over its budget on
  <root>: no secret is resolved while it is halted; a raised budget lifts this`.
- the executor must be connected, must serve the child's own owner, and must
  have reported `call_env` in `Describe`. An executor that does not support it
  is refused with `executor <name> does not support secrets; upgrade it` rather
  than handed values it would silently drop, and one owned by someone else gets
  `executor <name> is not owned by this agent's owner, so it cannot receive its
  secrets`. The connection that actually sends the values repeats the ownership
  check, because the binding can choose a different executor between the resolve
  and the dispatch.
- a Vault definition is refused on this daemon (`secret "<name>" uses Vault,
  which is not configured on this daemon`), and two definitions that map the
  same env name cannot be used in one call.

The `secrets` argument is validated strictly: it must be an array of names, and
a `null` is refused rather than read as "no secrets".

### `secret_list`

`secret_list` returns the child's effective set, one line per definition:

```
github: PAT for brentg/* repos, read+write [GH_TOKEN]
staging-db: read-only role on staging postgres [PGUSER, PGPASSWORD]
```

It is always current (a definition added after spawn appears as soon as the set
covers it), it marks a Vault definition `vault (not configured)`, and it never
returns a value. With nothing granted it says so: `no secrets are available to
this agent; the operator grants them with a preset or a spawn`. The tool is
absent for a child with no secret resolver (no executor), because there is no
call that could use a name.

## MCP server definitions and secrets

An MCP server definition (see [MCP servers](mcp.md)) holds no value either:
its header and environment values are `{secret:<name>.<field>}` references,
resolved by the daemon when it connects to that server, for that definition
alone. The agent's own `secrets` set does not need to name them, `secret_list`
does not show them, and `bash` cannot request them: writing the definition is
the user's authorisation to use those fields. The value reaches the executor of
that definition's owner as `MCPStdioStart.env` (stdio) or `ProxyStart.headers`
(http through an executor), or the daemon sends it as a header on its own
direct HTTPS request to the definition's URL. The executor scrubs those env
values from the server's stderr, and the resolved values join the owner's scrub
set before use. A changed secret applies on the next connection; a running
stdio process keeps its old environment. A definition input that already
carries a stored value is refused, like any other side-effecting write.

An agent cannot write a definition: the four definition RPCs are `namedUser`,
and a child credential is refused. The stdio limit is the same as everywhere
else: a stdio server and the agent's `bash` can run as the same OS user on the
same executor, who can read the process's environment, so use direct http or a
different executor when that matters.

## Vault

A `vault` definition names a path in HashiCorp Vault instead of sealed Postgres
values. Every CHILD gets its own Vault token, obtained by logging in with a JWT
the daemon signs under `RAFIKI_VAULT_JWT_KEY`; the token is sealed in
`conversations.vault_token` under `RAFIKI_SECRETS_KEY`, and it is what gives the
child exactly the policies the operator configured. Nothing in the daemon
asserts an owner into that login: `owner` comes from the child's STORED row, so
a model cannot name somebody else's Vault paths. A login whose answer carries no
accessor is refused: the accessor is the token's GENERATION, which the stored
row and every deferred tombstone bind to, so the freshly minted token is revoked
and the resolve fails rather than storing a row that cannot say which token it
holds.

Vault is contacted only by `rafikid`. Building the source makes no network
request and Vault is never a boot dependency, but the asynchronous lifecycle
starts with the daemon and may renew persisted tokens and leases during
startup. An unreachable Vault leaves the source CONFIGURED and fails only the
operation that needs it (a resolve or a renewal); `disabled` means the
configuration is absent or locally invalid (no address, no sealing key, a bad
seed or CA file), which logs one ERROR line naming the reason while the daemon
serves everything else. Turning the source on is setting `vault.addr` (or
`RAFIKI_VAULT_ADDR`).

### Configuration keys

| Key | Environment | Default | Meaning |
|---|---|---|---|
| `vault.addr` | `RAFIKI_VAULT_ADDR` | none: Vault disabled | Vault server URL |
| `vault.auth_mount` | `RAFIKI_VAULT_AUTH_MOUNT` | `jwt` | mount path of the JWT auth method |
| `vault.role` | `RAFIKI_VAULT_ROLE` | `rafiki` | JWT auth role rafikid logs in with |
| `vault.audience` | `RAFIKI_VAULT_AUDIENCE` | `rafiki` | `aud` claim of the signed JWT |
| `vault.issuer` | `RAFIKI_VAULT_ISSUER` | `rafiki` | `iss` claim of the signed JWT |
| `vault.kv_mount` | `RAFIKI_VAULT_KV_MOUNT` | `rafiki` | KV v2 mount a bare `rafiki secret import vault` searches |
| `vault.ca_cert` | `RAFIKI_VAULT_CACERT` | system roots | PEM CA bundle for the Vault server |

These live in `rafikid.toml`'s `[vault]` section as well; the values above are
also in `.env.example` and [Daemon configuration](../reference/rafikid-config.md).
`RAFIKI_VAULT_JWT_KEY` is deliberately NOT a `[vault]` key: it is the signing
seed (base64, standard, padded, of exactly 32 bytes), it belongs in
`service.env`, and the daemon removes it from its own environment once the
signer is built, so nothing it execs inherits it. `rafiki setup` generates one on
a machine that has none and adopts one you already exported rather than
generating a second; `rafikid vault pubkey` prints the matching Ed25519 public
key in the PKIX PEM form Vault's `jwt_validation_pubkeys` accepts.

### The Vault side

```
vault auth enable jwt
rafikid vault pubkey > rafiki.pem     # from the daemon host, with service.env loaded
vault write auth/jwt/config \
    jwt_validation_pubkeys=@rafiki.pem \
    bound_issuer=rafiki

vault write auth/jwt/role/rafiki \
    role_type=jwt \
    user_claim=owner \
    bound_audiences=rafiki \
    claim_mappings=child_id=child_id \
    claim_mappings=root_id=root_id \
    claim_mappings=preset=preset \
    token_period=1m \
    token_policies=rafiki-owner

vault policy write rafiki-owner - <<'HCL'
path "secret/data/{{identity.entity.aliases.auth_jwt_XXXX.name}}/*" {
  capabilities = ["read"]
}
path "secret/metadata/{{identity.entity.aliases.auth_jwt_XXXX.name}}" {
  capabilities = ["list", "read"]
}
path "secret/metadata/{{identity.entity.aliases.auth_jwt_XXXX.name}}/*" {
  capabilities = ["list", "read"]
}
path "database/creds/readonly" {
  capabilities = ["read"]
}
path "sys/leases/renew" {
  capabilities = ["update"]
}
path "sys/leases/revoke" {
  capabilities = ["update"]
}
HCL
```

`auth_jwt_XXXX` is the jwt mount's ACCESSOR (from `vault read sys/auth`), not the
mount path. The policy is keyed by the alias NAME, which is the value of the
`owner` claim (a user id), so one policy serves every owner and each owner can
reach only its own path prefix.

The daemon needs both `sys/leases/renew` and `sys/leases/revoke`: it renews a
dynamic lease at two thirds of its lifetime and revokes a superseded lease when
a definition's version moves. A role that lacks them still resolves, but the
daemon logs one warning per child and definition that it cannot revoke, and the
credential lives out its lease.

The templated policy is the only policy the example installs, so it relies on
Vault's own `default` policy for `auth/token/renew-self` and
`auth/token/revoke-self`. A role that also omits `default` (or a Vault
configured without it) must grant both, or the token can be neither renewed nor
revoked when its use ends.

**Never put `child_id`, `root_id` or `preset` in `bound_claims`.** Those claims
change with every child (and `preset` is empty for a child spawned without one),
so binding them refuses the second child that logs in. They exist for
`claim_mappings` and for an audit trail; ownership is enforced by `user_claim`
and the templated policy.

`token_period` makes the login token periodic and renewable. Keep it at a minute
or more in production: the daemon renews at two thirds of the period and wakes
as soon as a new token is stored, so a short period works, but a period shorter
than one Vault round trip leaves no margin for a failed renewal, and a token
whose renewal is REFUSED is revoked (its leases die with it).

A login JWT's claims are `iss`, `aud`, `sub` and `owner` (the owner's user id),
`child_id`, `root_id`, `preset`, `iat`, `nbf`, `exp` (one minute after `iat`)
and `jti`; the header carries `alg: EdDSA`, `typ: JWT` and a `kid` that is the
first 16 hex characters of the signing key's sha256.

### Static and dynamic values

- **KV v2 (static)**: a read path whose second segment is `data`, for example
  `secret/data/<owner>/github`. It is read on EVERY call, so a rotation at the
  path reaches the next call; the sealed copy exists only so the scrubber can
  hide the value. A static resolution ends 30 days after its last read.

  The daemon also reads every static definition itself, so its value is in the
  scrub set BEFORE any call attaches it: when the definition is written (a
  `secret put` or an import, off the verb's path), when the daemon starts, and
  every 10 minutes after that. Without this a value would be unknown to the
  scrubber until its first use, and a file or command that printed it (a `.env`,
  a config file) would come back in the clear. The read is the owner's own login
  with no child, so the owner's Vault policy decides what it may read, and its
  token is revoked when the read ends. A path that is not a KV v2 read path is
  never read, because reading a leased engine would mint a credential nothing
  tracks. Each read counts as a read, so a defined definition's row does not age
  out while the definition exists; a rotation at the path is learned within the
  interval, and the previous value stays hidden until its row ages out.
- **A lease (dynamic)**, for example `database/creds/readonly`: one credential
  per `(child, definition version)`, reused by every call of that child until
  the lease ends, so a leased credential is minted once and not once per call.
  It is renewed at two thirds of its lease, and moving the definition's version
  ends and best-effort revokes the superseded lease.

A declared field must be present, non-null and a JSON string. A `scrub: true`
field shorter than 8 bytes is refused with the same minimum-length rule as a
sealed value, and the message says to mark it `scrub: false` if it is not
secret. With `all_fields`, every string key a read returns is exposed as
`SECRET_<NAME>_<KEY>` and scrubbed. The values are scrubbed like every other
secret, under `[secret:<name>.<ENV>]`, and the order is fixed: the sealed
resolution row is committed and the owner's scrubber invalidated BEFORE the
environment is handed to the call, so no output carrying a value can arrive
before the scrubber knows it.

### When a child's use ends

A child's Vault token is renewed while the child may still use it and revoked
once its use has ended: the child has EXITED and no job it started is known to
be running.

- **Kill** is resumable. If a background job the child started is still running,
  the token keeps renewing until that job's exit; the credential is the job's,
  not the child process's. A relaunch (resume, respawn, auto-resume) reopens a
  revoked token row and logs in fresh. That reopen is one committed transition
  shared by Resume and RespawnChild: every refusal runs first, it is gated on
  `ownsChildRow` under the child's lifecycle claim, a failed reopen fails the
  relaunch, and a launch that fails before the child is live restores the
  revoked tombstone. Only a row the transition actually reopened arms that
  restore: a child that is exited but still holds a LIVE token (the kill above)
  has no tombstone to put back, so a failed launch leaves its job's credential,
  its resolutions and its scrub membership alone. A token minted in the reopen
  window is live, so the rollback revokes it in Vault before the tombstone
  shreds its row. The rollback holds the child's per-child login lock across
  its read, revoke and tombstone (the lock a login holds across its own token
  write), so a login in flight is waited for and its token is the one cleaned
  up. A failed restore is queued for a later lifecycle pass rather than only
  logged, and that pass re-checks ownership before writing.
- **A job torn down with the workspace** publishes no exit (the executor acks
  its own teardown), so the daemon drops the workspace's jobs itself once the
  release succeeds, and the token is revoked then. A release the executor did
  not confirm keeps the jobs tracked, and the next replay decides.
- **Close** requires an exited child, so it revokes like an exit.
- **Budget halt** ends nothing: a halted child's running jobs keep their
  credentials, and a breach you clear a minute later must not break a long job.
- **An executor disconnect** ends nothing by itself; on reconnect its job replay
  decides, and a running job from this child keeps the token.
- **Daemon restart** keeps every token (children stay resumable) and gives a
  10-minute grace before revoking the tokens of children it did not resume, so
  an executor can reconnect and replay its running jobs first. The renewer keeps
  every token alive during the grace.

A failed STORE call (reading the token, marking the row revoked) is logged with
the child's id and the error, and its work stays in the lifecycle's pending-end
set, which every pass retries (`keepVaultEndPending`/`retryPendingEnds`,
`cmd/rafikid/vault_lifecycle.go`). A RENEWAL that fails is different: the
tombstone (or resolution end) runs on its own detached short context, because
the renewal most often failed BY its context deadline; if that store write fails
too, the row enters the lifecycle's renewal-cleanup retry set and a later pass
re-runs exactly that write (`endToken`/`endLease`, `retryRevokeCleanups`). The
same retry set carries a failed relaunch rollback's tombstone. Every retried
write re-checks `ownsChildRow` before it runs: an item whose child another daemon
owns by then is dropped (INFO, local ids only), never written. A retried token
tombstone also names the token accessor it was queued for and writes only while
the row still holds that token, so a retry that runs after the child logged in
again cannot revoke the new one; a relaunch drops a queued token cleanup it
supersedes, and an item queued while the store could not name the generation
re-reads the row instead of guessing. A
failed Vault `revoke-self` is different again: a 403 or 404 means Vault no
longer knows the token and is the outcome a revoke wants, any other failure is
logged (child id and status class, never the token, a lease id or Vault's own
error text), and the row is tombstoned anyway, so it stops renewing and no late
resolve can reuse it; a token that cannot be revoked expires at its period.

### Importing KV entries

```
rafiki secret import vault rafiki/data/shared/       # one path
rafiki secret import vault                            # your own and the shared roots
rafiki secret import vault --update                   # also re-sync what you already have
```

The import is ONE level deep and needs a KV v2 path (`<mount>/data/<path>`). With
no path it searches `<mount>/data/<your user id>/` and `<mount>/data/shared/`,
where the mount is `vault.kv_mount` (default `rafiki`); a root that does not
exist is skipped quietly, and one your token cannot list is reported as
`missing`. Each key becomes a definition named after the entry.

**What an entry's metadata says.** The definition's shape is read from the
entry's `custom_metadata`, so an entry can carry everything a teammate needs:

| Key | Becomes |
| --- | --- |
| `description` | the description (cleaned, truncated to 200 characters) |
| `rafiki` | the field mapping, a JSON string `{"fields":{"<key>":"<ENV>"},"no_scrub":["<key>"]}` |

```
vault kv put rafiki/shared/omada username=viewer password=... url=https://omada:8043
vault kv metadata put \
  -custom-metadata=description='Omada, read-only Viewer' \
  -custom-metadata=rafiki='{"fields":{"username":"OMADA_USER","password":"OMADA_PASSWORD","url":"OMADA_URL"},"no_scrub":["username","url"]}' \
  rafiki/shared/omada
```

`fields` maps an entry key to the environment variable it is exposed as, and
`no_scrub` lists keys whose value is not secret (every other key is scrubbed). An
entry with no `rafiki` value exposes every field as `SECRET_<NAME>_<KEY>`, all
scrubbed. Metadata that does not parse, is over 4096 bytes, names a `no_scrub`
key that is not in `fields`, or does not make a valid definition (a bad or
duplicate env name) skips that one entry with the reason: the import never falls
back to exposing every field, because that would scrub differently from what the
entry's author wrote. A policy that allows list and read but not metadata leaves
a new definition with no description and every field exposed rather than failing.
Vault stores `custom_metadata` as strings, so the JSON is one string value.

**Re-running.** Without `--update` an existing definition is reported, never
overwritten, because your edits (narrowed field mapping, pinned version) outrank
whatever Vault's metadata says today. A secret's VALUE needs no import to change:
it is read from Vault on every call.

After you rotate a value at its path, run `rafiki secret import vault --update`:
besides re-syncing definitions, any update import asks the daemon to re-read
every static Vault value you have into the scrub set within seconds, even when
no definition changed. Without it a rotated value is unknown to the scrubber
until the next 10-minute sweep, a definition edit, or a call that uses it.

`--update` says the metadata is the source of truth. A definition you already
have for that entry (source `vault`, same path) is rewritten for the parts the
metadata states, reported as `updated`:

- a `description` key replaces the description;
- a `rafiki` key replaces the field mapping and turns `all_fields` off;
- a part the metadata does not state keeps its stored value, so an entry with no
  metadata never wipes a mapping you wrote by hand;
- a definition the metadata leaves unchanged is not written and stays
  `existing`. This matters: every write bumps the version, and a version move
  ends a leased (dynamic) credential.

With `--update` and no path, every other vault definition you have is also
re-read from its own path, wherever it points. An entry that is gone, or that
your token cannot read, is reported as `missing` and the definition is never
deleted; a path that is not a KV v2 read path (a dynamic credential such as
`database/creds/readonly`) is `skipped`. A name you hold for a sealed source, or
for a different path, is not that entry's definition and is left as it is.

A key that names a folder is skipped (the import is one level, and a definition
name has no `/`); a key that is not a valid definition name is skipped with the
validation error; a per-key store failure is reported with a reason and the
remaining keys still import.

### Shared secrets

`rafiki/data/shared/*` is readable by every owner's children through the
`rafiki-owner` policy, so one entry can serve a whole team: each user runs
`rafiki secret import vault` once and gets a definition of their own for it.
Definitions stay per owner, so nobody sees a shared secret until they import it,
and the policy is the only boundary: anything under `shared/` is readable by
every rafiki user on the daemon. Writes are the operator's own Vault login.

## Scrubbing

A credential that reaches a tool result reaches everything rafiki feeds: the LLM
request, the captured conversation tree, recall windows and summaries, logs and
telemetry. Scrubbing removes the values rafiki knows from text before it leaves
the daemon.

### Where it happens

At the executor boundary, not the tool layer. Every executor-supplied string
whose text can reach a prompt, a tool result, a stored row or a log is scrubbed
with the executor owner's set, whoever asked:
`Execute` results, a job's output (`bash_output` reads included), a `Failure`
message, the workspace's project instructions (`ProjectContext`, which becomes
the fundi project prompt and is re-read on `/clear`), a project skill's
metadata and body (`ProjectSkills`, `SkillBody`), and the project facts
(`ProjectFacts`) whose derived match is rendered into the spawn-time memory
block. A stream holds back a tail long enough that a value split across two
chunks still matches. An MCP server's tool descriptions are scrubbed when the
tool is registered, because a description is part of the model's tool schema.
Selection-only metadata (a `Describe` capability field, a served tool name) is
never rendered as text, so it is not scrubbed.

The raw `ConnectClientFor` callers that read executor text themselves scrub it
by hand, because the pool's scrubbing client is not in their path:

- the `pymodule_put`/`pymodule_delete` advisory notice: a venv build's pip/uv
  output (`pymodulesync.go`);
- a repo refresh (`reposync.go`): script and package descriptions rendered by
  `pymodule_list` and the python-modules skill body, a discovered skill's name,
  description and body (stored through `skills.Store.PutSet` and served to every
  child of the owner), the venv error, and every error string (checkout, resolve
  and per-skill);
- send steps and `pymodule_run`'s output (`send_steps.go`,
  `mcp_pymodule_run.go`).

A stored skill body is scrubbed rather than kept verbatim. A value in a skill
body is an accident, not content, and a corpus entry that reads
`[secret:<name>.<field>]` is the lesser harm next to serving the value to every
child of the owner. A repo's skill FILES are not scrubbed: they are user-authored
source copied byte-for-byte to an executor, and rewriting them would corrupt the
materialized tree.

Executor-to-executor file transfers are NOT scrubbed: `path_sync` and
`skillsync` move a tree or a skill corpus from one executor to another of the
same owner, and scrubbing them would corrupt the copies (a file whose content
matched a value would arrive with the marker in it). Their payloads are never
shown to a model and never stored by the daemon, which is why they are exempt
(`executorClientTable`, `cmd/rafikid/scrub_callers_test.go`).

The daemon-side sources that do not come from an executor response are scrubbed
where they are produced:

- an MCP server's tool result AND its protocol (JSON-RPC) error text, whether
  the daemon ran the server or relayed it;
- a tool panic's text, scrubbed once and used for both its log line and the
  failed result the model sees;
- a bash command's run-error logs and the note appended to its failed output;
- the job command a `JobExited` event carries into an inbox row.

The set is per OWNER, not per child: children of one user share executors and
files, so a parent that writes `~/.netrc` is read by a descendant that never
resolved the definition. It holds every value of that owner's live definitions
that is not marked as non-secret. An executor with no owner is not scrubbed,
because there is no user whose secrets it could be leaking. A write through the
API invalidates that owner's scrubber at once, and a write made by another
daemon sharing the database shows up within 30 seconds.

Each value is hidden in every rendering output could carry: the raw bytes, base64
(standard and URL-safe, padded and unpadded, at each of the three byte
alignments, including GNU base64's 76-column wrapping), percent-encoding for a
query and for a path (with both hex cases), and lower- and upper-case hex. The
replacement is `[secret:<name>.<field>]`.

### Side-effecting tools refuse a value

A value the model has seen cannot be scrubbed out of the assistant message that
already stored it, so the tools that write durable text refuse it instead: a
child's memory writes, agent messages, agent reports and results, and a task
resolution. The refusal names the label and tells the model to refer to the
environment variable. A silent rewrite would deliver `[secret:github.token]` to
a recipient, and a memory row is source data that is never deleted. Only a
child's write is checked; a user's own write is not, because the value is
theirs and memory is where they are allowed to keep it.

### Known gaps

Scrubbing is accident prevention, and this list is what it does not do:

- a Vault value is in the set only once the daemon has read it: at definition
  write, at start and every 10 minutes, or at a call. A value rotated at its path
  is unknown for up to one interval, a definition whose path the owner's policy
  denies is never learned, a Vault outage leaves the set as it was, and a
  dynamic (leased) credential is learned only when a call mints it;
- a value the model has seen and then writes into its own prose or into a tool
  argument is stored as written;
- an MCP server on a claude child's launch host that rafiki neither runs nor
  relays is outside every path above;
- children of the same owner sharing an executor uid can read each other's
  process environments and files (an MCP stdio server's environment included),
  so the set is a mistake-prevention filter within an owner, never an isolation
  boundary between its children;
- a rotated or deleted value leaves the scrub set at once, while a running job's
  output ring may still hold the old one until that job is read or released;
- `encodeURIComponent` and JSON-escaped renderings of a value are not scrubbed;
- a child's `agent_spawn` prompt, name and labels are not input-refused: only
  memory writes, agent messages, reports and results, and task resolutions are
  checked.

## Deployment rule

Multi-user isolation (for this feature and for rafiki generally) requires that
no agent-controlled process runs as the daemon's OS user on the daemon host, or
otherwise has access to the daemon's files, environment or the cluster objects
that hold them. An agent that can read `service.env` already has
`RAFIKI_SECRETS_KEY` and the DSN, which is every owner's data; adding
`RAFIKI_VAULT_JWT_KEY` to that file changes what is worth stealing, not whether
it can be stolen. The remedy is executor placement (a sandbox, VM, separate uid
or separate host), not code in rafikid, and this design adds no partial
enforcement for it. In particular:

- a claude child launched through daraja on an executor does not run on the
  daemon host. A claude child launched locally, and a central stdio MCP server
  without `via_executor`, do. A user's stdio MCP definition always names an
  executor and never runs on the daemon host.

`RAFIKI_VAULT_JWT_KEY` is a second key in that file: a copy of `service.env`
that can forge a login for any owner is every owner's Vault paths, so it is
exactly as sensitive as `RAFIKI_SECRETS_KEY`, and the same placement rule
applies to both.

## Threat model

| Threat | Covered by |
|---|---|
| Accidental print into a tool result, any path | scrubbing at the executor client |
| Value pasted into memory or a message to another agent | input refusal on side-effecting tools |
| DB dump, backup, or database-only compromise | secretbox (sealed values) |
| Owner A reading or editing owner B's definitions via rafiki | `namedUser` RPCs, owner from the caller, no value-returning RPC |
| Owner A's child reading owner B's Vault paths | the JWT `owner` claim comes from the child's stored owner, and the Vault policy is templated on it |
| A leased credential outliving the agent that held it | the child's Vault token is revoked when its use ends (child exited, no running job) |
| Values sent to another owner's executor | `OwnerUserID` check at send time |
| Prompt-injected agent exfiltrating a value it holds | not covered (egress injection, out of scope) |
| Agent with access to the daemon's files, environment or cluster (reads keys) | not covered; deployment rule |
| Agent calling `rafiki secret put` with a user profile token found on its executor | not covered by RPC classification; deployment rule |
| Root on daemon or executor host | not covered |

An agent that wants to leak a value it holds can encode it and send it. What is
covered here is the accident: an `env`, a `set -x`, an error that echoes a
header, a `cat ~/.netrc`, and the model reading it afterwards.
