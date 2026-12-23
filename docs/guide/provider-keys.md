# Per-user provider API keys

A daemon normally holds one API key per provider in its own environment
(`api_key_env` in `providers.toml`). On a shared daemon that key bills every
user's work to one account. Per-user provider keys let each user store named
keys for a provider and choose which one an agent spends.

The rules in one place:

- A key is named per user and provider: `openrouter/acme`,
  `openrouter/personal`. One may be marked the default for its provider.
- A key is chosen at spawn, by name. Children copy their parent's selection; a
  preset outranks only the owner's default and the central key.
- **A selected key never falls back to the central key.** If it is deleted,
  revoked or out of credit, the turn fails and names the key.
- **Having no keys is a normal state.** A Claude subscription, a ChatGPT login
  and a local model never require one.
- **No RPC, response, child process or metric label carries a key value.**
  Errors and logs may name the key, never its value.
- An agent cannot choose, change, list or read keys.

## Adding, choosing and rotating keys

The CLI reads the value from stdin or a no-echo prompt, never from a flag:

```sh
printf %s "$KEY" | rafiki key add openrouter/acme [--default]
rafiki key ls                       # provider, name, default, last four characters
rafiki key default openrouter/acme
rafiki key rm openrouter/acme       # lists live agents using it and asks first
rafiki key background on|off
```

`rafiki key ls` shows the last four characters of a value of at least 16
characters and nothing for a shorter one. `rafiki key rm` lists the caller's
live agents that still select the key and refuses without confirmation or
`--force`. Removing the default does not promote another key; choose the next
default explicitly with `rafiki key default`.

On the wire the same operations are the Control RPCs `PutProviderKey`,
`ListProviderKeys`, `SetDefaultProviderKey`, `DeleteProviderKey` and
`SetBackgroundSpend`. All five require a real user credential and act on the
caller's own user id; there is no request field naming an owner, and an admin
gets no access to another user's keys. A child credential, and the token-less
unix socket, are refused. See
[Control protocol](../reference/control-protocol.md) for the exact messages.

Values are sealed with AES-256-GCM under `RAFIKI_SECRETS_KEY` in
`conversations.provider_key`, with the associated data bound to
`owner|provider-key|provider|name`. A value must be at least 8 bytes and carry
no whitespace or control characters. `central` is reserved for the daemon's own
key. A daemon without `RAFIKI_SECRETS_KEY` answers a key put with `Unavailable`
(listing, choosing a default, deleting and the background switch still work on
metadata); central keys keep working. Rotating the secrets key makes stored
user keys unopenable, and the error says to add them again.

Key names follow the secret-name rules. The first key stored for a provider
becomes its default automatically.

### Precedence at spawn

A spawn resolves its selection once, and the child keeps it. Later edits to the
owner's default or a preset do not reach a running or resumed child. For each
provider, the order is:

1. an explicit `provider_keys` on the spawn (operator only);
2. the source child's selection, for a fork, `from_tag`, `carry_schedules_from`
   or `adopt_children_from` spawn with no parent, and only when source and new
   child have the same owner;
3. the preset's `provider_keys`;
4. the owner's default key for that provider;
5. the daemon's central key for that provider, when it has one.

A child spawned under a parent copies its parent's selection, which beats a
preset's. An explicit `provider_keys` on a spawn that names a parent is refused
with `InvalidArgument` rather than ignored, because the inherited map would
otherwise bill a key the caller did not choose. A provider with no entry in the
resolved map means nothing was available at spawn, and it is sent no
credential. Native Claude Code Task subagents spend through their
parent's session, so their rows copy the parent's selection at creation and a
settings change on the parent updates its live native rows.

A running agent's selection can be changed with `rafiki settings <agent> --key
provider/name` (`SetSettings`), by the agent's own owner only. Descendants are
not rewritten. `rafiki create --key` sets it for that spawn and `rafiki profile
set --key` for new spawns from the profile. The fork and tag spawns send only
an explicit `--key`, never the profile's keys.

A spawn is never refused for having no key. A provider with no entry is sent
no credential, which is what a local model or a subscription login wants. If the
endpoint needed one, its 401 comes back with:

```
no API key for openrouter; add one with: rafiki key add openrouter/<name>; a running agent also needs: rafiki settings <agent> --key openrouter/<name>
```

A running agent keeps the selection it spawned with, hence the second command.
`--key <provider>/central` puts it back to the central key, or to none where the
daemon holds no central key.

A failover target is different: it is only tried when a key resolves for it, so
a request is never sent unauthenticated to a provider nobody asked for.

A name that no longer exists is:

```
provider key "acme" for openrouter does not exist; add it or change this agent's key
```

Every provider accepts user keys except one of kind `openai-responses-chatgpt`,
which uses its owner's ChatGPT login. `api_key_env` only says where the central
key is: omit it, or leave the variable unset, and there is no central key.

### Rotation

Every request resolves its key value again, so a rotated value reaches a
running agent on its next request. Values are cached in memory by `(owner,
provider, name)` for 30 seconds and dropped immediately on a write made through
this daemon; the TTL covers a write made through another daemon sharing the
database. Key values join the owner's secret scrub set, so a key printed by a
tool is redacted.

A value that is missing or refused is marked per `(owner, provider, key name)`
for one hour for background work, and the mark is removed when that owner's
keys change. A background embedding request that fails for another reason
(rate limit, server error, transport) defers that same `(owner, provider, key
name)` for five minutes so other owners' work continues; that deferral shares
the block row, so the owner's summaries and reviews for the same key pause for
those five minutes too, and a longer live mark is never shortened by it.

## Proving which child is calling

A Claude Code child authenticates to the proxy with the daemon's per-boot token
and names itself in `X-Rafiki-Session`, which it can set to anything. Billing a
user's key on that alone would let one user's child name another user's child.

Every Claude child also receives its own per-child secret (the same secret
behind `RAFIKI_MCP_TOKEN`) in the `X-Rafiki-Child-Token` header. The proxy
resolves that header to the child and its owner:

- only that proof, or a real user token, can select a **user** key;
- a request with only the per-boot token uses the central key and nothing
  else, whatever session it names; with no central key it is sent no credential;
- a valid child token that does not match the `X-Rafiki-Session` it accompanies
  is refused with 403.

Passthrough auth is unchanged: a request carrying the caller's own Anthropic
credential forwards that credential and attaches no daemon key.

A user token (for example a `rafiki claude` session with no child) selects its
own key with the `X-Rafiki-Provider-Key` header (`provider/name,...`), or else
that owner's default, or else the central key. The header is removed before
forwarding.

The `/v1/chat/completions` face is always mounted and resolves its upstream's
key the same way; with no key anywhere the upstream's 401 comes back with the
`rafiki key add` hint.

## Background work

Conversation summaries, conversation reviews, embeddings of conversations and
embeddings of search queries are billed to the conversation's owner:

| Work | Key |
|---|---|
| Conversation summary | the conversation's child's key for the summary model's provider, else the owner's default, else central |
| Embedding a conversation | the same rule, for the embeddings endpoint |
| Embedding a search query | the searching user's default, else central |
| Conversation review | the same rule as a summary |

`[embeddings]` is a URL, not a provider name. Give it `provider = "openrouter"`
to say whose user keys apply to embeddings; without `provider`, embeddings use
only the central key. The operator still chooses the models, because vectors
are only comparable when every user's come from one model.

A named key that fails is never replaced by another: that job is skipped, so
one user's content is not sent through another account. Work that cannot run
now (a blocked key, no login) is left out of the pending queries so it cannot
hold up other users. Background failover is only between central keys; a named
key never moves to another provider.

Each user can turn background spending on or off with `rafiki key background
on|off` (`SetBackgroundSpend`). Turning it off applies to every background job,
whether or not `[embeddings]` names a provider. The spend queries report
summaries and reviews separately from agent turns; embeddings have no recorded
token usage and are not in the spend query.

## Failover, breakers and batches

- Failover to a provider the child has no key for is skipped and the original
  error is returned.
- The circuit breaker is per `(provider, key)`, so one user's rejected account
  does not push another user's traffic onto a fallback provider. Breakers for
  keys unused for an hour are dropped. The metric keeps its `upstream` label
  and reports whether any breaker for that upstream is open; key names never
  become metric labels.
- The provider cache guard (`ProviderGuard`) stays shared: it judges hosts, not
  accounts, so a 401, 402 or 403 does not count as evidence against a host.
- A `:batch` call records its owner and key name on the batch row and resolves
  them on submit, poll and fetch. Requests with different keys never share a
  batch.

## When something fails

| Situation | Result |
|---|---|
| No `RAFIKI_SECRETS_KEY` | key writes answer `Unavailable`; central keys keep working |
| Database unavailable | a cached key keeps working until its TTL; then the turn fails as retryable |
| Key deleted while an agent runs | its next request fails and names the key |
| Upstream 401 or 402 on a user key | the turn error names the provider and key |
| User removed | that user's keys are deleted with the user |
| `RAFIKI_SECRETS_KEY` changed | stored keys cannot be opened; the error says to add them again |

## Compatibility and rolling back

With no user keys stored, every path resolves to the central key exactly as
before. The migration adds two tables and some columns.

An **older daemon ignores `child.provider_keys`** and spends its own central
key for that child's requests. Roll back only if that billing is acceptable.
The migration only adds tables and columns, so a previous-release
daemon keeps running against the migrated schema.

Agents cannot see or choose keys: `SpawnRequest.provider_keys` is operator
only, and preset reads and child summaries omit `provider_keys` for a child
credential on every face (fundi tools, MCP and Connect). An error may still
name the key that agent's own request selected.

See [Authentication](authentication.md) for the secrets key and
[Configuration](configuration.md) for the provider registry entries.
