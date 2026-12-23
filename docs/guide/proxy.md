# The proxy and library

Routing core (per-upstream breaker, OpenRouter catalog, model resolution,
`prefix_hash`, SSE capture parsing); a typed builder API and DB-backed
`Conversation` (trim policy, cache breakpoints, write-ahead persistence);
agent-loop primitives (`agentloop.Run`/`Resume` with crash recovery); both
proxy faces — Anthropic `/v1/messages` and OpenAI `/v1/chat/completions` —
behind an `Authenticator` seam; static bearer-token auth; Prometheus metrics;
OTLP tracing. `rafikid` serves the proxy face itself and applies the schema
(`rafikid migrate`) — there is no separate `rafiki serve` binary.

## Model selection

Requests on the `/v1/messages` face take:

- a concrete Anthropic id (`claude-opus-4-8`) — sent to the Anthropic
  primary, with breaker-gated OpenRouter failover when configured;
- a `<tier>-latest` name — `anthropic/<tier>-latest` (`anthropic/opus-latest`)
  or OpenRouter's `~anthropic/claude-<tier>-latest` — resolved live from the
  OpenRouter catalog to that tier's newest Anthropic model;
- any OpenRouter slash id (`moonshotai/kimi-k3`) — routed directly to
  OpenRouter with no failover;
- one of your **model aliases** (`ds`) — a slash-free name you saved with
  `rafiki models alias set` (below), resolved to its full model string for the
  request's owner. A miss falls through to the rules above, because Claude
  Code's own background calls and its `/model` menu send bare Anthropic ids.

Nothing else is resolved: a slash-free name that is neither a `<tier>-latest`
name nor one of your model aliases is passed through as written — and a bare
`<tier>-latest` (`opus-latest`) is refused rather than passed through, because
a slash-free name is a model alias or an error (the refusal names the
provider-qualified spelling). The daemon ships no built-in per-line provider
pin.

The raw face uses the registry's native `[providers.anthropic]` entry when it
is declared with `kind = "anthropic"`. A registry that declares no native
entry (or declares another kind under that name) falls back to the built-in
native provider, so a custom registry that only names other providers keeps
the public route, caller-auth passthrough, token counting and the native
connectivity probe working. Passthrough trusts the effective native entry’s
final URL with the caller’s OAuth credential. For OAuth passthrough, the
native Messages and Count Tokens handlers reject redirects without following
them or relaying `Location`. See the
[OAuth trust boundary](configuration.md#anthropic-compatible-providers).

Other requests from the raw proxy faces and `llm.Client` provider senders
follow redirects only at the original scheme, hostname and effective port.
A blocked redirect is an error, not a reason to resend the prompt via failover.
Same-origin `301`/`302`/`303` retain Go’s normal POST-to-GET behavior;
`307`/`308` may resend the body to the same origin. Configure the final URL
directly if your gateway redirects to another host, scheme or port. Batch,
embedding, ChatGPT issuer requests, and ChatGPT model directory fetches use
the same rule. ChatGPT issuer failure diagnostics omit raw URLs and response
bodies. Model directory request and body-read failures leave the cached
directory in place and are logged without raw HTTP errors or URLs.
For `via_executor` providers, upgrade the executor along with the daemon: the daemon refuses
to send a provider request to executors that do not advertise this protection.
Generic MCP proxy redirect behavior does not change. A missing executor
capability does not retry or switch to a fallback provider. A blocked batch
submit redirect leaves its outcome unknown: correct the configured endpoint
so reconciliation can run, rather than resubmitting manually. The batcher
only requeues after a successful listing provides evidence that no matching
batch landed (an empty candidate window is sufficient only after the grace
period). If the POST endpoint keeps redirecting, those evidence-backed
retries may repeat against the configured original origin and the caller
may stay parked until the endpoint is corrected. The redirect target never
receives the prompt or credentials. Daemon warnings report blocked submission
or reconciliation at most once per minute per operation and omit the URL.

Unlike the raw face, `llm.Client` uses registry addresses: `anthropic/claude-x`
and `anthropic/opus-latest` select the named `anthropic` provider even when
`default_provider` differs. A missing named provider is an error. The legacy
`~anthropic/claude-<tier>-latest` catalog alias is not a registry address: when
resolved to a bare Anthropic id, it still uses `default_provider`. Spell the
explicit `anthropic/<tier>-latest` address to select the Anthropic provider.

A **child's** model (`llm.Conversation`, which every `fundi` child and the
daemon's own jobs run on) takes the same names plus one more: a
`<provider>/gpt-<tier>-latest` for a provider of kind `openai-responses` /
`openai-responses-chatgpt` (`gpt/gpt-terra-latest`), pinned to a concrete id at
conversation start by that provider's KIND (`llm.ResolveProviderLatest`). That
spelling is NOT a `/v1/messages` one: the proxy face calls only
`routing.ResolveModel`, has no provider registry, and resolves the `anthropic/`
arms above.

### Routing specs

Any OpenRouter model string may carry a **routing spec** — a bracketed tail
after the id, e.g. `openrouter/z-ai/glm-5.3-flash[sort=price,quant=fp8+]` —
that controls the OpenRouter `provider` routing object sent with the request
(`routing.ParseModel`/`ParseSpec`, `pkg/routing/spec.go`). The same grammar is
the stored form of a routing-policy row (below) and a preset's model. Six
keys, comma-separated; a malformed or unknown item is a parse error, never
silently ignored (a misread spec silently changes where requests are served):

- `sort=price|throughput|latency|balanced` — provider sort preference;
  `balanced` means send no sort (a decision, unlike leaving `sort` out,
  which inherits from the next level of the resolution chain);
- `quant=fp8+` (a floor) or `quant=fp8|bf16` (a list) — quantizations of
  the serving host. Tiers, lowest first: `int4 fp4 mxfp4 nvfp4` < `fp6` <
  `int8 fp8 mxfp8` < `fp16 bf16` < `fp32`. A floor admits its whole tier
  and everything above; `unknown` (a host OpenRouter hasn't labelled) is on
  no tier, so no floor admits it and `unknown+` is a parse error — a list
  may name it explicitly;
- `prefer=slug|slug` — provider slugs to try FIRST, with fallback: sets the
  OpenRouter `provider.order`. Unlike `only`, it is a preference, not a
  restriction — the request may still be served by any other eligible host,
  and it RESPECTS operator bans and the guard's ejections (`only`
  bypasses them);
- `only=slug|slug` — OpenRouter provider slugs the request may be served by;
- `exclude=slug|slug` — provider slugs NEVER served for this spec. It lands in
  the same `provider.ignore` list as an operator ban, so it is the per-line
  ban (`rafiki providers route set 'z-ai/glm-5.3' 'exclude=openinference'`),
  it unions with the daemon's bans, and it is **monotone**: set at any level
  it holds, and no spawn, preset or child steer can clear it. There is no
  cleared form — `exclude=` with no value is a parse error;
- `nodata` — sets `data_collection: "deny"`;
- `zdr` — sets `zdr: true` (zero data retention).

**Resolution** merges one spec per level, most specific first: the spawn's
spec > the preset's spec > the routing-policy row for the model line > the
global `*` row. Per key the more specific level wins when set; `nodata`, `zdr`
and `exclude` are **monotone** — set at any level they hold, nothing clears
them.
The spawn and preset specs are the child's **declared** spec: merged ONCE in
`Controller.Spawn`, stored on the child's session, reported by `rafiki get
<child>` (`routing`), and never re-resolved on resume. Everything downstream
sees the base id plus the declared spec — brackets are never re-parsed.

The routing-policy rows are deliberately NOT part of that stored value. They
are resolved on every request — the proxy face and every in-process fundi
child merge the CURRENT rows under the declared spec (declared wins per key;
`nodata`/`zdr`/`exclude` are monotone) — so `rafiki providers route set` is a
live fix: a row written, or a key changed, after a spawn reaches a running
child's next request. See "Routing policy" below.

A spec is inspectable and steerable without a respawn:

```
rafiki models route 'deepseek/deepseek-v4.1-flash[sort=price,quant=fp8+]'
rafiki route set <child> 'prefer=fireworks|deepinfra'
```

`rafiki models route '<model>[spec]'` lists every endpoint OpenRouter could
serve a model from, marked eligible or excluded by the spec (each with price,
quantization, measured throughput/latency and uptime); the server parses the
bracket, `--all` includes excluded rows and `--sort` orders the table
client-side, with a missing measurement sorting last. `rafiki route set
<child> <spec>` merges a bracket-free delta over a running child's stored
spec — per key, over what the child already carries — and the child obeys it
on its next request. From an agent, the same steering is the `agent_route`
tool (agent id + spec), bounded to the caller's own subtree. A child may
set `prefer`, `sort` and `quant` and add `exclude`, but cannot set or clear
`only`. An `only` key in the stored spec (even an explicit clear) blocks all
child steering of that target. A pin supplied only by live policy still
applies on every request but does not block child steering of other fields.

Below every spec level sits a **pin** (a providers.toml model declaration's
`only`): used only when no spec level set `only`. A pin and an operator
**ban** are defaults, not authority — any caller that can spawn can route
around them with `only=[...]`. A spec's `exclude=` is the per-line form of a
ban: it unions with the daemon's ban list into `provider.ignore`, it is
monotone (no spawn, preset or child steer can clear it), and like every ban
it is dropped by an explicit `only=`. **Data policy cannot be bypassed**:
`nodata`/`zdr` ride along even under a spec `only`, and the guard's
ejections ride in `provider.ignore`, which an explicit `only` drops. Authority
splits the other way: a spec is caller-settable by anyone who can spawn (it
rides the model string's brackets), while policy rows are operator-only
(set/delete need a user credential or the local socket).

**Batch transport interplay:** a parked `:batch` call's envelope carries
`provider.only` ONLY (the spec's `only`, else the pin) — the Batch API
rejects every other provider key at submit. A `:batch` model whose merged
spec carries any other key (sort, quant, prefer, exclude, nodata, zdr) is
therefore refused at spawn rather than silently parked unrouted.

### Routing policy (`rafiki providers route`)

```
rafiki providers route set 'z-ai/glm-5.3' 'sort=price,quant=fp8+'
rafiki providers route set '*' 'nodata'
rafiki providers route set 'z-ai/glm-5.3' 'exclude=openinference'
rafiki providers route list
rafiki providers route delete 'z-ai/glm-5.3'
```

Per-model-line routing defaults stored in the daemon
(`openrouter.route_policy`, `pkg/routepolicy`). Resolution is per key: a row
fills the keys a spawn/preset spec leaves unset (a spawn's `[...]` beats a
preset's, which beats these rows), and `nodata`/`zdr`/`exclude` ALWAYS hold —
they OR into whatever the spec says. The rows are resolved on EVERY request,
never captured at spawn: the proxy face and a running fundi child both merge
the current rows under the child's declared spec, so a row set — or a key
changed, including `sort=` — after a spawn governs later requests where the
child has not declared that key (and monotone additions still merge in). A
steer is stored on the child and also wins per key. The live read applies to
in-process fundi children, the ones the daemon hosts; a manually run
`rafikid fundi` carries only its declared `--routing` spec.

A child spawned before this live behaviour existed may carry policy keys in
its stored declared spec (they were merged at spawn then). Those baked keys
still win per key, so a later `sort=`/`quant=`/`prefer=` row change cannot
replace those values. `rafiki route set <child> <spec>` can override a baked
value where the merge rules allow, but it cannot remove the stored key to
hand it back to live policy. Start a fresh child without declaring that key
in the spawn or preset to use the live value again; resuming the old child
keeps the stored spec. `exclude`/`nodata`/`zdr` additions still merge in.
Reading the rows is open to any caller; writing (set, delete) requires a user
credential or the local socket. A `set` appends and takes effect immediately
— no restart; a `delete` appends a tombstone.

A policy line is a **glob over the model line**: the id is first reduced to
its line (a leading `<provider>/` is stripped from a three-segment id, and a
`:batch` suffix with it), then a line matches when it equals that line or — if
it carries `*`, `?` or `[` — when `filepath.Match` accepts it. So `z-ai/*`
governs every model under `z-ai/` (including `openrouter/z-ai/glm-5.3-flash`,
which reduces to `z-ai/glm-5.3-flash`), `z-ai/glm-5.3*` governs the whole
`glm-5.3` family, and a line with no metacharacters matches only exactly. A
`*` in a line never crosses `/`, so `z-ai/*` matches one model segment, not a
deeper id. This is a different vocabulary from the cache guard's stamp-exact
model lines, which answer a different question (who is locked out vs what
defaults apply). A line names at most `<model>/<id>` — the provider segment is
not part of a policy line, and the store refuses longer shapes. Among matching
line rows the LONGEST line wins, and only that row participates: shorter rows
do not fill its gaps.

The catalog's **`~` auto-latest marker is not part of the family a line
names**. `openrouter/~openai/gpt-latest` is a real id people spawn, and its
line carries the marker, so one leading `~` is dropped from BOTH sides before
matching: a row `openai/*` governs `~openai/gpt-latest` exactly as it governs
`openai/gpt-5`, and a row written `~openai/*` governs the plain ids too. The
vendor boundary still holds — the marker never makes `openai/*` match
`~anthropic/...`.

A row's spec is a **default, not authority**: any caller who can spawn can
route around it with a bracket spec, and a `prefer=` row still respects the
operator's bans (a banned provider is skipped and the fallback continues) —
while a spec `only=` that names providers is an explicit pin that drops the
ban list. A CLEARED `only=` (`only=` with no value) is neither: it suppresses
an inherited pin but never the bans, because clearing a pin is not authority to
serve a banned host. Data policy is the exception in the other direction:
`nodata`/`zdr` ride along even under a spec `only=`.

No concrete model ids are hardcoded: `<tier>-latest` names name tiers and the
catalog is the source of truth, so an unresolvable name errors instead of
falling back to a stale id. Slash ids on the daemon face require an `openrouter` registry entry of kind
`anthropic-openrouter`. A request spends the caller's selected or default user
key, else the central `OPENROUTER_API_KEY`, else carries no credential
(see [Per-user provider API keys](#per-user-provider-api-keys)).

OpenAI tiers come from the catalog's own `~openai/gpt-<tier>-latest` entries;
the concrete model is the newest `openai/gpt-<version>-<tier>` by created
stamp, never a `-pro` or `:batch` variant. A provider of any other kind passes
`…-latest` through as its own id.

The `/v1/chat/completions` face does no resolution —
it takes raw ids and routes by configured prefix.

### Provider pinning and the provider guard

OpenRouter picks which provider serves an unpinned model, and that choice can
change without warning — silently, at up to 15× the input-token cost, because
the new provider doesn't cache the way the old one did. `routing.ProviderGuard`
watches completed OpenRouter turns for the tell (same conversation, same
`prefix_hash` and provider as the previous turn, a prompt over 4096 tokens,
and a cache miss). Five consecutive misses eject the provider for 24 hours.
That rule needs capture enabled — it judges a miss using `prefix_hash` and
conversation id, both capture-only — so with capture off it never fires; the
ban classes below are judged from the turn itself, not the captured prefix.
The guard applies **even when the caller supplied its own `provider` object**.
Set `RAFIKI_PROVIDER_GUARD=off` to disable automatic ejection; operator bans
(below) still apply.

**Pinning.** For fundi children and the daemon's own LLM jobs the guard also
holds a conversation still: each conversation is pinned with
`provider.only=[slug]` to the provider that served its previous turn, unless a
spec `only=`, a model-declaration `only`, an `exclude=` naming that slug, a
zero routing spec, or an empty conversation id says otherwise
(`routing.ProviderGuard.PinFor`, `Spec.AllowsPin`, `Spec.PinPrefs` in
`pkg/routing`; pinned by `TestPinSkippedForOperatorOnlyAndExclude`,
`TestPinSkippedForZeroSpec`, `TestPinSkippedWithoutConversationID` and
`TestPinnedRequestSendsOnlyThePin` in `pkg/llm`). The pin IS the provider that
last served the conversation, so it moves when that provider is banned, when
another provider serves the line, or when the spec starts excluding it. The
proxy face (Claude Code children) does not pin: it honours every ban through
`IgnoredFor` and lets OpenRouter choose. It also has no exhaustion path — only a
fundi child or a daemon job that comes back no-eligible lifts a line
(`llm.resendAfterNoEligible`) — so on a line served only by Claude Code traffic,
a set of automatic bans holds until its TTL expires.

**Bans.** A provider is judged per conversation and banned per
`(model line, provider)` for the whole process — every user's children and the
daemon's own jobs — by `ProviderGuard.Observe`. Failures are attributed only
through `Observation.Pinned`: an unpinned attempt says nothing about which
provider would have been at fault. The proxy face feeds this only the
cache-miss evidence (a completed turn's usage); `unavailable`, `output_cap`,
tool corruption and degeneracy are judged from fundi children and the daemon's
own jobs, which is where the attempt outcome and the turn's text are visible.

| reason | what it takes | how long |
| --- | --- | --- |
| `unavailable` | 4 consecutive failed pinned attempts in one conversation, or one pinned attempt answered "no eligible provider" | 4h, memory-only: a restart re-admits the provider |
| `output_cap` | a `max_tokens` stop at no more than half the `max_tokens` the request asked for | 24h |
| `tool_corrupt` | 2 turns in one conversation with tool calls that miss a schema-required argument | 24h |
| `degenerate` | 2 turns in one conversation that are repetition loops — a distinct-word ratio under 0.2 over at least 8 KB of text | 24h |
| `no_cache` | 5 consecutive cache misses on one model line (above) | 24h |
| `operator` | `rafiki providers ban` (below) | until lifted |

The rules and their constants live in `pkg/routing/providerhealth.go`
(`pinnedFailuresToBan`, `unavailableTTL`, `structuralTTL`,
`structuralRepeatsToBan`, `repetitionDegenerate`, `RepetitionMinBytes`),
pinned by `TestPinnedTransientFailuresBanAtK`,
`TestPinnedNoEligibleBansAtOnce`, `TestOutputCapNeedsTheMargin`,
`TestToolCorruptionBansOnSecond` and `TestDegenerateBansOnSecond`; the
`llm` side that feeds them is `pkg/llm/provider_health.go`
(`failureKind`, `repetition`, `invalidToolArgs`).

**Exhaustion.** A line can run out of providers. When a request comes back
"no eligible provider" because of the guard's own automatic bans, the daemon
lifts that line's automatic bans — one `lift` row per key in
`openrouter.provider_ejection` — and resends once; a no-eligible caused only by
operator bans or by the request's own spec is returned as an error, because
lifting it would mean serving a host the caller or the operator ruled out
(`ProviderGuard.LiftLine`, `llm.resendAfterNoEligible`; pinned by
`TestLiftLineRemovesOnlyAutomaticOnThatLine`,
`TestNoEligibleResendLiftsAutomaticExclusions`,
`TestNoEligibleResendAfterPinnedRefusal`,
`TestNoEligibleOperatorOnlyDoesNotResend` and `TestNoEligibleResendsOnlyOnce`).
A resend is one more attempt, never a loop.

Ejections are logged append-only and reseed the in-memory list at startup —
except `unavailable`, which is memory-only:

```sql
SELECT created_at, provider, model_line, reason, expires_at, note, evidence
  FROM openrouter.provider_ejection
 ORDER BY created_at DESC LIMIT 20;
```

Each attempt also records the provider it was forced onto, on the turn row:

```sql
SELECT pinned_provider, status, count(*)
  FROM conversations.conversation_turn
 WHERE pinned_provider IS NOT NULL
 GROUP BY 1, 2;
```

OpenRouter's catalog can't answer the caching question for you — its
`supports_implicit_caching` flag doesn't correlate with actual cache behavior —
which is why the guard is observational rather than a lookup.

### Operator provider bans

The guard judges only what it can measure on a completed turn. For anything
else (a provider that is slow, or you simply don't trust), ban it by hand at
runtime:

```
rafiki providers ban open-inference --note "spinning"   # every model, until lifted
rafiki providers ban some-host --for 6h
rafiki providers bans                                    # operator bans + guard ejections
rafiki providers unban open-inference
```

A ban applies to every model line on the next OpenRouter request, including
for children already running, and is written to the ejection log above
(reason `operator`; a lift is a superseding `lift` row, never a delete), so it
survives restarts. The daemon checks the provider against OpenRouter's provider directory, so a typo'd or display-name-guessed slug is refused rather than silently matching nothing. Banning and
unbanning require an admin user credential or the local socket. The provider
is OpenRouter's slug; a display name is lowercased with spaces turned into
dashes. See `docs/reference/control-protocol.md` §"Provider bans".

### Provider subscription logins (`rafiki providers login`)

A provider whose kind is `openai-responses-chatgpt` bills the user's own
ChatGPT subscription instead of an API key, so it cannot carry a secret in
`providers.toml`: it authenticates by a browser login, once per user.

```
rafiki providers login chatgpt              # opens a browser, then stores the tokens
rafiki providers login chatgpt --no-browser # print the URL, paste the redirect back
rafiki providers logout chatgpt
```

The daemon runs the OAuth exchange and keeps the refresh and access tokens: the
credential is stored encrypted (AES-256-GCM under `RAFIKI_SECRETS_KEY`, base64
of exactly 32 bytes) against the CALLER's user id, is never returned by any
RPC, and never reaches this CLI or any child process. There is no daemon-wide
fallback credential: a child of a user with no login for that provider is
refused at spawn, and another user's login is not usable by you. A daemon
started without `RAFIKI_SECRETS_KEY` reports these providers as unavailable
rather than storing anything in plaintext. A second `login` replaces the stored
tokens, and `logout` deletes them (a provider with nothing stored is
`not_found`).

The callback is the ISSUER's, not rafiki's: port 1455 at `/auth/callback`, which
is what the redirect URI registered with the provider says. A `codex login`
running on the same machine holds that exact port, so a second login fails here
instead of quietly listening somewhere else:

```
cannot listen on callback port 1455 (fixed by the provider's OAuth registration): …
free the port, then retry
```

`--no-browser` is for a headless box, or for logging in with a browser on
another machine: rafiki prints the authorize URL, opens nothing, and accepts the
URL the browser was redirected to when it is pasted back. The callback port is
still bound either way (the redirect URI is the issuer's), so it must be free;
the flow says so when it is not. Both verbs need a real user credential (a child
credential, and the local socket's identity-less trust, are refused), because
the credential belongs to the person, not to the daemon.

### Per-user provider API keys

Instead of one central key per provider, each user can store named API keys
(`rafiki key add openrouter/acme`) and choose one per agent. The full user view
is [Per-user provider API keys](provider-keys.md); what the proxy faces do:

- Every request resolves its key per provider, so a rotated value reaches a
  running child's next request. A selected key never falls back to the central
  key: if it is deleted, revoked or out of credit, the request fails and names
  the key (JSON error bodies keep their shape with the note appended to
  `error.message`).
- A Claude Code child proves which child is calling with `X-Rafiki-Child-Token`
  (its per-child secret). Only that proof, or a real user token, can select a
  **user** key. A request with only the per-boot token uses the central key and
  nothing else, whatever `X-Rafiki-Session` names; with no central key it is
  sent no credential. A valid child token whose `X-Rafiki-Session` names a different
  child is refused with 403.
- A user token (for example a `rafiki claude` session with no child) selects a
  key with `X-Rafiki-Provider-Key` (`provider/name,...`), else the owner's
  default, else the central key. The header is stripped before forwarding.
- Passthrough auth is untouched: a request carrying the caller's own Anthropic
  credential forwards it and attaches no daemon key.
- `/v1/chat/completions` is always mounted and resolves its upstream's key the
  same way; with no key anywhere the upstream's 401 comes back with the
  `rafiki key add` hint.
- Failover to a provider the caller has no key for is skipped and the original
  error is returned. The circuit breaker is per `(provider, key)`, so one
  user's rejected account does not push another user onto the fallback; the
  `upstream` metric reports whether any breaker for the upstream is open and
  never carries a key name. `ProviderGuard` stays shared and judges hosts, not
  accounts.
- A `:batch` call records the owner and key name on its batch row and resolves
  them on submit, poll and fetch; requests with different keys never share a
  batch.

Key values never leave the daemon: no RPC returns one, and no log line, error,
metric label or span carries a value. Key names may appear in errors and logs.

### Batch transport (`:batch` model ids)

A fundi child on an OpenRouter model id ending `:batch` (e.g.
`openrouter/z-ai/glm-5.3:batch`) sends its **first call** through the
OpenRouter Batch API: the call parks, rafikid coalesces parked calls per
model every 30 s into one batch, polls every 60 s, and delivers the result.
Every later call of that child (once an assistant turn exists) goes live on
the base model id. There is no batch flag, id, or verb anywhere — batch is a
property of the model id.

While parked the child's status is `batch_wait` (cockpit glyph `⧖`, static; a
parked child counts as working and stays attachable). The wait can last
hours — OpenRouter's completion window is 24 h, and measured turnaround
(2026-09-25) was 38 min to 3+ h. Batch seats should be tool-less
(`tools: []`, `mcp_servers: []`): a child whose first request already
contains an assistant message (a tool-shaped pre-fill) is never parked.
Discounts are per model, not a rule — check `rafiki models` pricing for the
`:batch` id against the base id before choosing one (e.g.
`glm-5.3-flash:batch` costs MORE than live). A spawn carrying its own API
key on a `:batch` model is refused; each parked call is billed to the key the
child's selection names at park time (or the central key), and the batch row
records that owner and key name.

## Model effort adaptation

Some OpenRouter models reject an `output_config.effort` value Claude Code sends
(e.g. `gpt-5-codex` accepts only `medium`). The proxy learns each model's
allowed set at runtime: on a rejection that enumerates supported values, it
records the constraint in an in-memory (per-process, never persisted) cache,
clamps the effort, and retries once. Subsequent requests to that model clamp
proactively. See `pkg/routing/effortmap.go` (`EffortCache`) and
`pkg/server/proxy.go` (`effortRetry`).

## Model aliases

A **model alias** is one of your own slash-free names for a full model string,
stored by the daemon and strictly per user (`conversations.model_alias`,
`rafiki models alias`):

```
rafiki models alias set ds 'openrouter/~deepseek/deepseek-flash-latest[sort=price]'
rafiki models alias list
rafiki models alias delete ds
```

The naming rule is the whole grammar: **a model string with a `/` is a model
id; a slash-free one is your alias.** That holds wherever the control surface
accepts a model — `rafiki create --model ds`, a preset's model, `agent_spawn`'s
`model` — and an unknown slash-free name there is refused (`no model alias
"x"`), never guessed at. A name matches `^[a-z0-9][a-z0-9._-]*$`, and a target
must be `provider/id`, so an alias can never chain to another alias. The target
is stored as written: it is not checked against the catalog or your configured
providers at put time, so an alias for a model you have not configured yet
still stores.

A target may carry its own routing spec, and the caller's bracket merges over
it key by key — the caller's keys win, `nodata`/`zdr` stay monotone:

```
rafiki create --model 'ds[sort=latency]'    # the target's spec, sort replaced
```

On the `/v1/messages` face the alias is tried FIRST and a miss falls back to
the plain rules above, because Claude Code's background calls and `/model` menu
send bare Anthropic ids that are not aliases and must keep resolving exactly as
they always have. A target naming a provider other than `anthropic/` or
`openrouter/` is refused with a 400 — this face has no route to it. `rafiki
claude --model ds` works because the launcher passes the model verbatim and the
request reaches this face with `ds` as its model; note that
`--passthrough-auth=on` classifies the NAME, not the target, so it refuses a
slash-free alias it cannot recognise as Anthropic — leave passthrough on `auto`
with aliases.

A spawn resolves its alias ONCE and the child keeps that model — the stored
session is never rewritten. On this face each request resolves its own. Either
way, repointing or deleting an alias reaches future spawns and future requests,
never a running or resumed child.

## Model declarations

A local model's real id is often long, and its context window is never in
the OpenRouter catalog, so Claude Code falls back to assuming 200K — which
overflows a small local model with an opaque `prompt_too_long` from the
inference server itself, outside rafiki's view. A provider can declare a short
key for a real id, each declaration optionally carrying its context window:

```toml
[providers.vmlx.models.qwen]
id                   = "models/Qwen3.8-27B-Abliterated-MLX-4bit"
context_window       = 16384
context_files_tokens = 12288      # optional; default 20% of context_window, clamped [1024, 30000]
skills               = ""         # "" = none; "*"/omitted = all; "a,b,c" = only those
mcp_servers          = "codescan" # same tri-state convention

[providers.openrouter.models."glm-flash@together"]
id   = "z-ai/glm-5.3-flash"
only = ["together"]              # openrouter only: provider slugs allowed to serve this declaration
```

`rafiki claude --model vmlx/qwen` sends the real id upstream and pins
`CLAUDE_CODE_AUTO_COMPACT_WINDOW` accordingly; the declaration shows up in
`rafiki models` and `--model` completion (`source: declared`) once a reachable
daemon knows about it. `context_files_tokens`/`skills`/`mcp_servers` bound
what gets built into a **fundi** child's system prompt and tool inventory for
that model — a `rafiki claude` child assembles those itself and only
`context_window` reaches it. An explicit `--skills`/`--mcp-servers` flag on
the spawn always overrides the model's declared default.

`only` is an OpenRouter-only pin on an `anthropic-openrouter` provider's
model declaration: requests made through the declared key are sent with
`"provider": {"only": [...]}` so only those OpenRouter provider slugs may
serve them, unless a routing spec sets its own `only` (the guard's
ignore list still merges in). Because the pin lives on the declaration, two
declarations can route the SAME model id to different providers — an eval
compares `openrouter/glm-flash@together` against
`openrouter/glm-flash@fireworks`, both sending `z-ai/glm-5.3-flash` with
different `only` lists. On any other provider kind, `only` is a config error.
