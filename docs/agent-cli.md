# `rafikid agent` CLI

`rafikid agent <verb>` is a DSN-backed CLI over the same `conversations`
schema the proxy captures into: read-only insights (`stats`/`search`/
`export`), the LLM-driven skill-gap detector (`analyze`), and finding
triage (`findings`). It talks to Postgres directly — no gRPC, no auth layer
— via `pkg/agentcli.Backend`, implemented today by `pkg/agentcli/local.Backend`.
See `cmd/rafikid/agent_cli.go` for the flag/dispatch code this doc describes.

Every subcommand accepts `-j` (indented JSON) or `-J` (compact JSON) instead
of the human-readable table/markdown render.

`stats`, `search`, and `export` have a socket-side twin in `rafiki
conversations <verb>`, which needs no DB credentials of its own. The two are
the same query — both reach `pkg/insights` through `local.Backend`, with no
`Pricer` on either side, so `cost_usd` is 0 for both — and every table on
both sides draws through the shared `pkg/table` renderer (lipgloss v2): one
style everywhere, single-line borders, dimmed headers when color is on, and
no width cap on a pipe, so no column is ever dropped. `rafikid agent` renders
through `pkg/agentcli` (`agentcli.Render` into `RenderStats`/`RenderSearch`/
`RenderTranscriptMD`); the socket twin renders through its pgx-free sibling
`pkg/conversationview`, extracted from `agentcli` so `rafiki` links no pgx.

The two differ in transport and in how the output mode is selected. Here it
is `-j` (indented JSON) / `-J` (compact single-line JSON, envelope included);
there it is the global `--output auto|json|jsonl` flag with `-j`/`-J`
shorthands — **a different contract**: table on a TTY and a pipe alike (no
TTY probe, no pipe→JSON rule), `-o json`/`-j` pretty JSON, and `-J`/`-o
jsonl` one compact record per line with any `{"rows": …}` envelope unwrapped
(`-j -J` together errors). The JSON *payload* still matches —
`ConversationSearch` puts its rows in a `{"rows": [...]}` envelope on the
wire (control-protocol.md §2.3), and the client unwraps it before
printing, so `rafiki conversations search -o json | jq '.[]'` and `rafikid
agent search -J | jq '.[]'` iterate the same thing, as does `rafiki
conversations search -J`. `analyze` stays
`rafikid`-only — there is no wire verb for it, it needs an LLM client and
writes to the DB, and `rafiki` never holds a DSN. `findings` has a socket
twin now: `rafiki conversations findings` (the Connect plane's
`ConversationFindings`) serves the read half, while the `dismiss`/`action`
triage subcommands stay `rafikid`-only. Review submission runs the other way
— `rafiki conversations review` (its own section below) asks the daemon's
review worker to run this pipeline, and has no `rafikid agent` counterpart.

One thing the shared renderer cannot equalize: the two commands read whatever
DSN each was handed. `rafikid agent --db` defaults to your shell's `RAFIKI_DB`
then `RAFIKI_TEST_DSN`; `rafiki conversations` uses the daemon's, baked into
the service unit at install time. Differing *numbers* between them is a DSN
mismatch, not a rendering bug.

## `rafiki user`

The one non-`rafikid agent` command documented here, because `stats`/`search`'s
`--owner` filter takes a name straight out of `rafiki user list` and readers
need the source before the consumer. It talks to the daemon over the Connect
plane (`CreateUser`/`ListUsers`/`RemoveUser` — see
`docs/reference/control-protocol.md` §2.3), not Postgres directly, so it works
wherever `rafiki` itself works, DSN or none.

```
rafiki user create <name>   # mint a NON-admin user; prints its token once
rafiki user list            # active users; --all also lists tombstoned ones
rafiki user rm <name>       # tombstone a user; its token stops working at once
```

Every verb here is an admin surface: it needs an admin user credential (or
the anonymous local socket, which is the credential on the daemon's own
host), and `create` NEVER mints an admin — admins come only from
`rafikid user create <name> --admin` on the daemon host, which opens the
database directly and is also how a fresh daemon gets its first identity (see
[Authentication](guide/authentication.md)'s "First user" section; the daemon logs that exact instruction once at
startup while zero users exist).

- **`--no-write`** (create only): print the token but skip writing it to the
  current profile's token file (`~/.config/rafiki/profiles/<name>/token`,
  mode 0600). Without it, `rafiki user create` both mints the user AND logs
  this machine in as them — the plaintext token is shown exactly once either
  way, since the daemon stores only its digest and cannot show it again.
- **`--all`** (list only): include tombstoned (removed) users. Without it,
  `list` shows only active users — the ones a token could still authenticate
  as. A tombstoned user still resolves in historical conversation/turn
  attribution (`user rm` never deletes the row), so `--all` is what makes that
  history's names explicable.

Token storage moved to per-profile files with client profiles (2026-09): the
old global `~/.config/rafiki/token` (and the even older, already-unread
`~/.config/rafiki/control.token`) are no longer read at all — see [Configuration](guide/configuration.md#profiles)
for the schema and resolution order.

`rafiki profile show` honours the root `--output` contract: `-o json` (or
`-j`) prints the resolved profile as ONE machine-readable record —
`name`, `socket`, `url`, `connect_socket`, `token`, `kind`, `model`,
`preset`, `labels` — whose `token` carries the resolved credential value (the
human rendering shows only whether a token exists). This is what
[rafiki's Python SDK](../sdk/python/README.md) shells out to in
`Client.from_profile`; a rafiki binary that predates `-o json` on this verb
makes the SDK fail with a rebuild hint rather than parse the text form.
`connect_socket` equals `socket` (one control plane, one socket); the key is
kept because rafiki-py reads it.

The stale-token failure mode is a REFUSED request, not a wrong daemon: a
profile with a `url` presents its token file over TLS, and a token the daemon
cannot resolve fails `unauthenticated`. `newConnectEndpoint`
(`cmd/rafiki/connectclient.go`) resolves the client's one profile (`pkg/profile`)
and fails before the round trip when a remote profile has no token at all. If
`rafiki user create` refuses against a remote daemon, check that profile's
token file before suspecting the daemon — and mint the replacement with
`rafikid user token mint <name>` on the daemon host (for an existing user,
`rafikid user create` answers "already exists"); the host CLI never
authenticates at all.

## `rafikid user`

The direct-DSN identity verbs — the recovery path for identity work when no
daemon is reachable (`cmd/rafikid/user_cli.go`). Each opens the DSN itself
(`--db`, else `RAFIKI_DB`, then `RAFIKI_TEST_DSN`) and talks to Postgres
directly, so none contacts a running daemon or needs a credential. Alongside
`create`, `update`, `token mint`/`ls`/`revoke`:

```
rafikid user set-timezone <name> <iana-zone>   # set the zone the user's agents evaluate cron schedules in
rafikid user set-timezone <name> --clear       # unset it; the daemon's own zone applies again
```

It sets `users.timezone`, which is the zone `CronCreate` resolves for that
user's agents before falling back to the daemon's own zone. Existing jobs keep
the zone they were created in, so recreate one to move it. The zone is
validated as an IANA name before the store is touched. See
`docs/reference/agent-schedules.md`.

`rafikid user token mint <user> --capability notify` mints a NARROWED token:
it may call `Control.Notify` and nothing else. Without `--capability` the
token carries full user authority (`capabilities` stays NULL); with it, the
token carries exactly the names given, and an unknown or repeated name is
refused before the DSN is opened. An explicit EMPTY set (`--capability ""`) is
refused too, before the DSN is opened: it would store `'{}'`, which
authenticates as an INVALID token — a credential that 401s on every call —
so v1 has no use for it; omit the flag for a full-authority token. A token
whose stored set is anything other than NULL or exactly `{notify}`
authenticates as an INVALID token (`401` / `unauthenticated`), never as a full
user, so a hand-written SQL row with an unexpected set fails closed. The
confinement itself is described under "The gate distinguishes four credential
shapes" in `docs/reference/control-protocol.md`.

**Order the deploy, and the rollback.** A `{notify}` row is narrow only for a
binary that reads `user_token.capabilities` (migration `0055`). A daemon older
than that selects NULL instead, so it authenticates a notify token as a FULL
user. Therefore: mint notify tokens only AFTER every daemon sharing the
database runs this version, and revoke them BEFORE rolling any daemon back.

Two consequences of the set not being on the wire (neither `MintTokenRequest`
nor `TokenRow` carries a field for it): this host CLI is the ONLY way to mint
a narrowed token, and `rafikid user token ls` is the only listing that shows
one.

- `rafikid user token ls` renders a `CAPABILITIES` column beside `ID`, `USER`,
  `NAME`, `ORIGIN`, `CREATED`, `EXPIRES`, `REVOKED`: `all` for NULL (full user
  authority, which is what every token minted without `--capability` reads),
  `none (invalid)` for a stored empty set (nothing mint could produce — it
  came from direct SQL, and it authenticates as nothing), and otherwise the
  comma-joined names.
- `rafikid user token mint` prints one informational line under the plaintext
  when `--capability` was given — `capabilities: notify (this token can call
  Notify and nothing else)` — so the narrowing is visible while the secret is
  still on screen. A full-authority token prints no such line.

## `stats`

Global stats, or stats for one conversation if given a positional id.

```
rafikid agent stats
rafikid agent stats <conv-id>
rafikid agent stats --since 24h --owner alice --model claude-sonnet-5
```

Verified: `RAFIKI_DB=postgres://... rafikid agent stats` against a live DB
prints the real stats table.

Filter flags (global stats only, ignored when a conv-id is given):
`--since`, `--until` (RFC3339 or a duration like `24h`), `--owner` (a user
name from `rafiki user list`), `--persona`, `--source`, `--model`, `--path`.

## `search`

```
rafikid agent search --since 24h --status failed --min-tokens 5000 --limit 20
rafikid agent search --text "skill gap"
```

All the `stats` filter flags, plus `--status`, `--min-tokens`, `--text`
(full-text search over first messages), `--limit` (0 = backend default).

The socket twin `rafiki conversations search` runs the same query. Its table
gains a `CLOSED` column — the conversation's `closed_at` finish time, `-`
while open — and the JSON arm carries `closed_at` only for a finished row
(never a zero time). `rafikid agent search` has no such column, but its
`-j` JSON rows carry `closed_at` when set.

**`rafiki conversations ls` and `list` no longer mean search.** Both used to be
aliases of `rafiki conversations search`; they now run the listing below, with
different rows, different columns and different JSON. The move is deliberate
(the listing owns the tree-shaped name and `search` keeps none), but a script
that spelled `ls` to get search rows changes meaning silently. Spell
`rafiki conversations search` when you mean search.

## `rafiki conversations list` (alias `ls`)

```
rafiki conversations list
rafiki conversations list --parent <conv-id> --sort created
rafiki conversations list --state open --kind fundi --label team=infra --all
rafiki conversations list --query "flaky test" --sort relevance -J
```

One level of the conversation tree over the Connect plane (`ListConversations`
in `docs/reference/control-protocol.md`), metadata only and never content: the
rows whose `parent_conversation_id` is `--parent` (empty means the TOP LEVEL),
open, exited and closed conversations alike, ordered by `--sort`. There is no
"everything" answer: walk the tree level by level through each row's `KIDS`
column (how many visible rows hang under it) and its id, passing the id back as
`--parent`. `rafikid agent` has no counterpart: `stats`/`search`/`export`/
`query` are the DSN-backed reads.

Flags:

- `--limit N`: rows per page. Default 50; `0` asks for the daemon's default
  (also 50); the daemon clamps anything above 500; a negative value is refused
  before the call.
- `--cursor C`: continue after the previous page's last row. Take `C` from
  the `next_cursor` the previous page reported (every mode except `--all`
  prints it to stderr as `more: --cursor …`, so stdout stays clean for a pipe
  and `-J`'s one-row-per-line records carry no cursor of their own). A cursor
  is valid only for a request whose `--sort` and `--parent` match the page that
  produced it.
- `--all`: follow `next_cursor` until the level is exhausted and print every
  row, so no stderr hint is printed. With `--sort recent` the key is the
  conversation's last activity, which moves while the walk runs, so a
  conversation that becomes active mid-walk sorts above the cursor and is
  missed by that pass; `--sort created` keys on the creation time and has no
  such gap.
- `--sort recent|created|relevance`: last activity (the default), creation
  time, or best match for `--query`; `relevance` without `--query` is refused.
- `--parent <conv-id>`: list that conversation's members instead of the top
  level. A canonical uuid is accepted in either case.
- `--query S` (`-q`): narrow to conversations whose extracted content matches
  `S` (BM25 over the conversation windows); requires a database that carries
  the index, else the daemon answers `failed_precondition`.
- `--state open|exited|closed|no-agent`: the linked agent's lifecycle state.
  Repeatable, or comma-separated in one flag.
- `--kind K`: the linked agent's child kind (e.g. `fundi`, `claude`).
  Repeatable.
- `--name S`, `--cwd S`: case-insensitive substring match against the
  conversation's name or working directory AND its linked agent's.
- `--label k=v`: a child label the row's agent must carry; repeatable, and a
  row must carry ALL of them.
- `--since T`, `--until T`: bounds on last activity, RFC3339 or a duration
  like `24h`; `--since` is inclusive and `--until` exclusive.

Output modes are the client's usual three-way contract, identical to the other
`rafiki conversations` verbs and with no pipe switch: the table on a TTY and in
a pipe alike, `-o json`/`-j` for the pretty protojson of the whole
`ListConversationsResponse` (the rows AND the `next_cursor`, so a piped consumer
can page without the stderr hint), and `-o jsonl`/`-J` for one compact row per
line. The table's columns are `ID`, `NAME`, `AGENT` (the linked agent's name,
else its id, else `-`), `KIND`, `STATE`, `KIDS`, `TURNS`, `COST` and `LAST
ACTIVITY`.

## `export`

```
rafikid agent export <conv-id>
rafikid agent export <conv-id> -j
```

Requires exactly one positional conversation id. Renders the transcript as
markdown by default, or JSON with `-j`/`-J`.

## `query`

```
rafikid agent query tools --since 24h
rafikid agent query classes -j
```

Requires exactly one positional query name, one of: `tools` (tool_use counts
by tool with ok/error/unmatched splits, case-insensitively merged under the
most common spelling and sorted by calls descending), `skills` (skill
invocations, namespace-normalized),
`classes` (behavioral breakdown: coordinator/brainstorming/planning/worker),
`models` (served-model distribution), `sizes` (turn-count histogram per
class), `coverage` (child-row instrumentation coverage by week, agent-kind
conversations only). Query names complete on `<TAB>`.

All the `stats` filter flags: `--since`, `--until`, `--owner`, `--persona`,
`--source`, `--model`, `--path`. Time filters are per query: tools and skills
filter message time, models filters turn time, classes and sizes filter turn
activity, coverage filters conversation creation week.

Renders a table by default; `-j`/`-J` emit JSON with real typed values (ints
and floats decode as numbers, never strings).

## `analyze`

Runs the pipeline: resolve a population → skip already-analyzed
conversations (unless `--force`) → per-conversation Export/Compact/Detect →
cross-batch Rank → Draft skill edits for the top candidates. Streams
progress to stdout (or stderr, if `-j`/`-J` is set, keeping stdout pure
JSON), then prints a summary.

**Population** (choose exactly one):

```
rafikid agent analyze <conv-id> [<conv-id> ...]     # named conversations from the DB
rafikid agent analyze --corpus DIR                  # exported *.json transcripts, no DSN needed
```

A `--corpus` run never persists analyses or findings, even without
`--no-store`: a corpus transcript has no `conversations.conversation` row for
an `analysis_finding` to foreign-key against, so it's forced no-store
regardless of the flag.

**Stage control** (mutually exclusive; default is the full pipeline through
draft):

- `--compact` — stop after the local Compact transform. No LLM call, no
  credentials, no proxy needed at all.
- `--detect` — stop after per-conversation Detect (skill-gap findings).
- `--rank` — stop after cross-batch Rank.
- `--draft` — explicit spelling of the default (full pipeline).

**Model / profile:**

- `--model` overrides the detector/rank/draft model directly, regardless of
  what `--analyzer-dir`/`--profile` resolved. This CLI runs no model-alias
  resolution (it is DSN-backed, not a Connect client), so a slash-free name
  here is a bare model id, never one of your `rafiki models alias` entries.
- `--analyzer-dir DIR` (or `RAFIKI_ANALYZER_DIR`) points at a directory
  containing `profiles.yaml` (required) plus optional `detector.md`/
  `draft.md` base prompts.
- `--profile NAME` selects a named profile from `--analyzer-dir`; an
  unknown name errors listing what's available. With `--analyzer-dir` set
  and no `--profile`, the profile named `default` is used if present.
- With neither `--analyzer-dir` nor `--model`, `analyze` fails with
  `no detector model: pass --model, --profile, or --analyzer-dir` (except
  when `--compact` is set — the compact stage needs no model at all).
- `--analyzer-dir` with no `--profile` and no profile named `default` in
  `profiles.yaml` fails fast, listing the available profile names — even
  when `--model` is also given, since `--model` only overrides the
  detector/rank/draft model fields and silently dropping the rest of the
  resolved config (filters, compact policy, prompt bases) would be a worse
  surprise than an actionable error.

**Upstream:** a rafiki proxy (`--proxy-url`/`--proxy-token`, or
`RAFIKI_URL`/`RAFIKI_TOKEN`) wins if set and uses only the proxy bearer token
for requests routed through the proxy. Otherwise the direct client uses the
registry provider's endpoint, dialect and `api_key_env` (the built-in native
Anthropic entry uses `ANTHROPIC_API_KEY`). Use `name/model` for a configured
provider, or a bare model ID for `default_provider`. An OpenRouter ID such as
`vendor/model` must be prefixed with its registry name (`openrouter/vendor/model`)
in direct mode, or sent via the proxy.

**A proxy URL is not a network boundary.** Only the `anthropic` and
`openrouter` registry senders are replaced by the bearer proxy sender. Other
providers, including a different `default_provider` or a fallback to another
provider, can contact their configured endpoints directly using their own
credentials. Use a registry containing only the two proxy-routed names if
Analyze must not send directly to a configured provider.

Both paths refuse an unusable explicit `RAFIKI_PROVIDERS` file; `--compact`
needs no registry or upstream.

`rafikid agent` is a daemon-side CLI — it reads `RAFIKI_URL`/`RAFIKI_TOKEN`
straight from `os.Getenv` (`cmd/rafikid/agent_cli.go`) and is unaffected by
client profiles; the two variables are retired only for the `rafiki`
**client** binary (see [Configuration](guide/configuration.md#profiles)).

**Other flags:** `--force` (re-analyze even if already analyzed under this
exact configuration), `--limit N` (cap conversations analyzed; 0 = profile
default), `--out DIR` (write per-conversation JSON+markdown artifacts, plus
a prompts sidecar), `--repo DIR` (resolve current skill files for draft
matching, from `.claude/skills/*/SKILL.md` or `skills/*/SKILL.md`),
`--no-store` (rank/draft in-memory without persisting analysis rows).

Verified corpus run, no DSN or credentials at all (compact is a pure local
transform):

```
rafikid agent analyze --corpus DIR --compact --out DIR
```

Verified full pipeline through a rafiki proxy:

```
rafikid agent analyze --corpus DIR --model claude-haiku-4-5 \
  --proxy-url https://rafiki.example.com --proxy-token $TOKEN --out DIR
```

### `--compare`: model sweep over a corpus

```
rafikid agent analyze --corpus DIR \
  --compare claude-haiku-4-5,claude-sonnet-5,deepseek/deepseek-v4-flash \
  --proxy-url https://rafiki.example.com --proxy-token $TOKEN --out DIR
```

Runs the same corpus once per model in the comma-separated list, overriding
only `DetectorModel` per run. Requires `--corpus`: a comparison sweep writes
one evaluation analysis per model into `conversation_analysis`, the
operational table the pipeline reads to decide what still needs analyzing —
corpus mode keeps throwaway comparison runs out of that state. Each model's
artifacts land in `<out>/<model-slug>/` (`/` and `~` become `-`); a failed
model is recorded and does not stop the rest of the sweep. Prints one row
per model: findings count broken down by axis
(skill-gap/knowledge-to-persist/grind), tokens, cost, and status (`ok` or
`ERROR: ...`).

## `findings`

```
rafikid agent findings                        # open findings (default status)
rafikid agent findings --axis skill-gap --skill td-go
rafikid agent findings dismiss <finding-id>
rafikid agent findings action <finding-id>
```

`--axis`, `--skill`, `--status` (default: open) filter the list. The
`dismiss`/`action` subcommands take exactly one finding id and set its
status to `dismissed`/`actioned`.

The read half has a socket twin: `rafiki conversations findings` (the
Connect plane's `ConversationFindings`) lists the same findings — same
filters, same open default, and the same limit convention except that the
CLIENT rejects a negative `--limit` outright while the daemon maps a
negative (or 0) to its default of 50 — plus a recent-analyses
table (model, status, cost, tokens) where a review run's outcome becomes
visible. It honors the shared `--output auto|json|jsonl` contract. Triage
stays here: it is a direct-DB write, and the client never holds a DSN.

## Conversation review (`rafiki conversations review`)

A client command documented here for the same reason `rafiki user` is: it is
the remote entry to the same analyze pipeline `analyze` above runs directly.
It asks the DAEMON's review worker to run the pipeline, over the Connect
plane's `ConversationReview` — `rafiki` never holds a DSN and never makes an
LLM call (the verb returns before anything runs). There is no `rafikid
agent` counterpart: submission is Connect-only.

```
rafiki conversations review <id|name>...                    # detect (default stage)
rafiki conversations review <id>... --stage rank            # rank persists findings
rafiki conversations review <id> --model openrouter/z-ai/glm-5.3-flash --budget-usd 0.05
```

The request carries no scope — the daemon derives it from the credential.
Each `<id|name>` argument resolves client-side to a child id (`c_…`, the id
`rafiki status` shows), and the daemon admits it through its
`conversations.child` mapping; a conversation UUID is accepted too. An id
matching neither spelling — one that names no conversation, or one out of
scope — is dropped silently with no error. A batch is N independent
per-conversation calls: the response carries one accept status per id
(`enqueued`, `already running`, `queue full`), never an analysis id — read
outcomes back through `rafiki conversations findings`, whose analyses rows
are inserted at completion only, so an in-flight review reads as empty.

Every optional field resolves flag > `~/.config/rafiki/review.json`
(`RAFIKI_REVIEW_CONFIG` overrides the path) > the daemon's `RAFIKI_REVIEW_*`
env > the analyzer profile's own defaults; a missing file is a working
configuration. `--model` must be provider-qualified — `openrouter/<id>` for
OpenRouter (a bare OpenRouter id reads as an unknown provider), a
providers.toml model declaration as `<provider>/<key>`, or an Anthropic id —
or it may be one of YOUR model aliases, a slash-free name (`rafiki models
alias`): a slash-free string here is resolved for your user and an unknown one
is refused, exactly as `rafiki create --model` refuses it. A model that
resolves nowhere fails the whole request before anything is enqueued.
The analyzer-profile flag is `--analyzer-profile`, not `--profile`: the
global `-P/--profile` selects the DAEMON profile and keeps that meaning
here. `min_turns` gates when a job DEQUEUES, not at accept, so a
below-threshold job is skipped silently (no analysis row); `--force`
re-analyzes conversations that already carry analysis.

`rafiki close --review` is the same submission keyed off a close: after each
close succeeds, that conversation is handed to the review worker with the
stage left unspecified (the wire default, detect). It is best-effort by
design — a review failure prints a stderr note and never fails the close,
and only a non-`enqueued` status prints anything. `--no-review` is the
explicit no-op spelling of the default, for scripts that pass a fixed flag
set.

## Environment variables

| Variable | Read by | Effect |
|---|---|---|
| `RAFIKI_DB` | every subcommand's `--db` default | Postgres DSN; checked before `RAFIKI_TEST_DSN` |
| `RAFIKI_TEST_DSN` | every subcommand's `--db` default | fallback DSN if `RAFIKI_DB` is unset |
| `RAFIKI_ANALYZER_DIR` | `analyze --analyzer-dir` default | analyzer directory (`profiles.yaml` + `detector.md`/`draft.md`) |
| `RAFIKI_URL` | `analyze --proxy-url` default | rafiki proxy base URL for LLM calls |
| `RAFIKI_TOKEN` | `analyze --proxy-token` default | bearer token for `RAFIKI_URL` |
| `ANTHROPIC_API_KEY` | `analyze` upstream resolution | used direct-to-Anthropic when no proxy URL is configured |

None of these are required for `analyze --corpus DIR --compact` — that path
needs no DSN, no proxy, and no API key.

`RAFIKI_URL` and `RAFIKI_TOKEN` here are read directly by this daemon-side
process from its own environment and are unaffected by client profiles —
they are retired only for the `rafiki` client, not for `rafikid agent`.

## The dev loop

Iterating on a detector prompt without touching Postgres or burning real
model calls:

1. Edit `detector.md` (and/or `profiles.yaml`) in a team-platform-style
   analyzer-dir checkout.
2. Point `--analyzer-dir` at it (or export `RAFIKI_ANALYZER_DIR`) and run
   against `--corpus DIR` — a directory of exported `*.json` transcripts,
   no DSN needed.
3. Start cheap: `--compact` renders the local transform with zero
   credentials, to sanity-check what the detector will actually see.
4. Move to a real run: drop `--compact`, add `--model` or `--profile` plus
   `--proxy-url`/`--proxy-token` (or `ANTHROPIC_API_KEY`), and inspect
   `--out DIR`'s per-conversation artifacts.
5. Once a prompt change looks promising, `--compare model-a,model-b,...`
   sweeps it across several models on the same corpus in one run, so the
   findings/cost/token table is directly comparable.

## Relationship to `sc agent`

`rafikid agent` and `sc agent` cover the same domain — conversation
insights and skill-gap analysis over the same `conversations` schema — but
differ in transport. `rafikid agent` talks straight to Postgres via
`pkg/agentcli/local.Backend`, useful for local/dev work against a DSN you hold
directly. `sc agent` is expected to mount the same `pkg/agentcli.Backend`
interface over a gRPC backend, adding what a multi-tenant
deployment needs on top: auth, per-environment config
resolution, and tailnet-routed connectivity. The CLI surface
(`agentcli` package: filters, renderers, `agentcli.Render`, the
`AnalyzeRequest`/`AnalyzeEvent` contract) is the seam meant to be reused as-is
— only the `Backend` implementation changes. `rafiki conversations` is the
first proof that the seam holds: a different transport reusing every renderer
unchanged.

## `rafiki create` and executor targeting

`rafiki create` spawns a child and attaches to it. Its model/kind/preset
precedence is documented in the command's own `--help`; what concerns this
section is WHERE the child runs — the executor targeting flags, which answer
the question for every kind in one vocabulary:

| Flag | Env default | Meaning |
|------|-------------|---------|
| `--executor <ref>` | `$RAFIKI_EXECUTOR` | Target ONE specific executor by its machine name (e.g. `greyshift`) or raw id. Sent as `SpawnRequest.ExecutorRef`; resolved by the daemon against the spawner's executor set, so a name outside it is refused. **Mutually exclusive with `--executor-selector`**, passing both is a usage error, not a silent precedence rule |
| `--executor-selector <sel>` | `$RAFIKI_EXECUTOR_SELECTOR` | A label selector choosing from the daemon's pool (e.g. `owner=brent,env=home`). A selector matching several executors lets the agent reach all of them; its workspace tools then take an executor argument |
| `--executors <list>` | none | The executors this child may address, by machine name or id, or `all`; comma-separated or repeated. Sent as `SpawnRequest.executors` (field 37). Omitted: the daemon's default set. With one executor the child's workspace tools need no executor argument; with several, every call names one. **Mutually exclusive with `--executor-selector` and with `-i`** (the form has no executors row): the set is the whole answer, so the client sends no selector (including a `$RAFIKI_EXECUTOR_SELECTOR` default) and starts no local session executor. `--executor` may combine with it; the daemon refuses the spawn unless that executor is in the set |
| `--home <executor>` | — | The executor where `--cwd` applies and where `CLAUDE.md`/`AGENTS.md` and project skills are read from, by machine name or id. It is NOT a default for tool calls: with 2+ reachable, a call still names an executor. It must be in the child's reachable set, or the daemon refuses the spawn. Empty (the default): the client fills in this machine when the spawn's selector matches it, and otherwise the daemon resolves a home itself — `--executor`, the spawner's home, a single reachable executor, or the one executor where `--cwd` exists — or the child has none. Mutually exclusive with `-i`, whose form has no home row |
| `--no-local-executor` | — | Do not offer this machine as a workspace at all |
| `--notify <all\|result>` | — | Spawn with `SpawnRequest.notify` (field 34, child-allowed): `all` (the default) wakes the spawner on every settle and heartbeat; `result` wakes it only for a recorded result, a question the child asked or revised since its last settle, a turn error, the child's own budget cap, or exit/failure. Under either policy a turn that ends while the child waits on a background job it started, or on a child of its own that still has work (working or waiting, under either policy, and not budget-halted), wakes the spawner only on that `result` list (the child is waiting, not settled). Any other value is `InvalidArgument`. Fixed at spawn, not inherited, not a preset field |
| `--skip-derived-index` | — | Spawn with `SpawnRequest.skip_derived_index` (field 30, child-allowed) true: the recall indexer then does not embed or summarise this child's conversations or any descendant's, while windows and keyword (BM25) search still work. OR-inherited down the subtree at spawn and never clearable beneath a parent that set it; a resumed child keeps its stored value |
| `--pin WHY=TEXT` | n/a | Add a verbatim standing instruction (repeatable) |
| `--pin-memory WHY=PATH` | n/a | Add a memory-backed standing instruction (repeatable) |
| `--workspace-tools <rafiki\|native>` | — | claude only: `SpawnRequest.workspace_tools` (field 36, child-allowed). `rafiki` disallows Claude Code's built-in file and shell tools and has the MCP face serve rafiki's executor-routed ones in their place; `native` keeps the built-ins. **Left off is the daemon's default: rafiki mode wherever that daemon can serve it (executor pool plus a proxied claude), the built-ins where it cannot** — so the same command can land either way on two machines, and `-J`/`GetChild` reports what was resolved. Both names are pins and are never re-made; an explicit `rafiki` this daemon cannot honour is refused rather than downgraded. Resolved once at spawn and refused for any other kind — see "Workspace tools mode" below |
| `--claude-mcp-servers <list>` | n/a | claude only: `SpawnRequest.claude_mcp_servers` (field 45, child-allowed). Claude Code's own MCP servers this child loads: a comma list of server names (`linear`) or server/tool (`linear/get_issue`), `all`, or `none` for an empty list. Absent sends nothing, so a preset's value or the daemon's default applies; refused for any other kind (`applies only to claude agents`). With `-i` it prefills the spawn form's Claude's-own-tools row; without it the flag spawns directly. `mcp_servers` is a different setting, for the servers rafiki provides |
| `--claude-tools <list>` | n/a | claude only: `SpawnRequest.claude_tools` (field 46, child-allowed): Claude Code's built-in tools this child loads, a comma list, `all`, or `none`; same tri-state, refusal and `-i` rule as `--claude-mcp-servers` |

Tab-completion: `--executor` and `--executors` (per list element, plus `all`) complete machine names (ids for unlabeled
executors) from the daemon's `ListExecutors` RPC, scoped to the resolved
`--kind` and to the caller's own executors (executor ownership scoping — a
non-admin user credential is offered only rows it owns). Answers are cached
briefly, like `--model` completion's cache.

The default depends on the kind:

- **`fundi`** keeps its zero-config default: with nothing set, the client
  starts a throwaway local *session executor* and points the spawn at it, so
  the workspace tools run where your files are.
- **A launch-required kind (anything but `fundi`)** can never be served by
  that throwaway executor — it never advertises launch support — so it is
  never pinned to it. With neither flag given, the client resolves via the
  daemon's live executor catalog before spawning: the executor last used for
  this kind is reused when it is still live and eligible, exactly one eligible
  executor is picked, and an ambiguous answer (several candidates) is an error
  listing them — pass `--executor` to pick one. The resolved choice is
  remembered per (profile, kind), so this costs a decision once per machine.

Passing any of these (or any other shaping flag) spawns directly; `-i` opens
the interactive form anyway, prefilled — where the executor field, `^O`'s
picker, and the same kind-aware default apply.

A spawn that cannot bind an executor is never refused: the child starts
**unbound** and its workspace tools bind on first use once a machine it may use
connects. The daemon reports that, and every other non-fatal spawn diagnostic,
on `SpawnResponse.warnings`, which `rafiki create` (and `rafiki models switch`)
print to stderr one per line as `warning: <text>` — an unbound selector, no home
resolved, or a home that is not connected. The child exists and is usable; the
warnings name what it is missing.

### Workspace tools mode (`--workspace-tools`)

A claude child runs its file and shell work wherever the Claude Code binary
sits, which is its launch host — with no way for the model to name another
machine. A claude spawn that leaves `--workspace-tools` off gets the daemon's
DEFAULT, which is the executor-routed mode below wherever that daemon can serve
it (an executor pool plus a proxied claude) and the built-ins only where it
cannot, so a lone laptop is unchanged and a server stops reading the launch
host. `--workspace-tools native` pins the built-ins on either. The mode that was
resolved is what `rafiki list -J` reports as `workspace_tools`.

`--workspace-tools rafiki` moves that work onto an executor instead: Claude
Code's built-in `Bash`/`Read`/`Write`/`Edit`/`Grep`/`Glob` (and `NotebookEdit`, `LSP`,
`EnterWorktree`, `ExitWorktree`) are disallowed, and the MCP face serves
Claude-shaped `Read`/`Write`/`Edit`/`Bash`/`Grep`/`Glob`, the list and job verbs, and
the eight `lsp_*` replacements for the disallowed `LSP` tool — a call names an
executor when the child reaches more than one, and a tool the child's executor
does not serve (the `lsp_*` eight on a machine with no language server) is never
offered. `native` leaves the built-ins alone. The daemon refuses an explicit
`rafiki` for any other kind (a fundi child already runs rafiki's tools), on a
daemon with no executor pool, and on a daemon that serves the child no MCP face
at all — a refusal, never a silent downgrade, because a caller that asked for
executor-routed tools must not get a child reading the launch host. The CLI
applies the same kind rule before sending, judged against the FINAL kind so a
claude preset still works. The mode is resolved once at spawn and persisted, so
a resume keeps it whatever a preset says afterwards — and a resume the daemon
can no longer honour (the executor pool or the proxy face went away since the
spawn) is refused with the reason rather than relaunched with every built-in
disabled and nothing serving their place: restore what is missing, or spawn a
replacement with `--workspace-tools native`. The wire field, its
refusals and the values are in
[control-protocol.md](reference/control-protocol.md#child-workspace-tools).

On an Anthropic model this mode runs with Claude Code's tool search on: the
rafiki MCP server entry is marked `alwaysLoad`, and the daemon marks the core
tools (the workspace file and shell verbs, `agent_result`, `agent_report`,
`compact`, and for a top-level or depth-capable child the agent, task and
question verbs) to stay in
every request, while every other rafiki tool is listed by name and loaded on
demand. A non-Anthropic model keeps every tool loaded
(`ENABLE_TOOL_SEARCH=false`), and setting `ENABLE_TOOL_SEARCH=false` in the
executor's `executor-overrides.env` turns search off for every child on that machine
(`0`, `no` and `off` do the same). `rafiki executor service install` does not
copy it from the installing shell.

A claude preset can pin the mode, so a seat means the same thing every time it
is dispatched:

```
rafiki preset put default:implementer -f seat.json --workspace-tools rafiki
rafiki preset get default:implementer      # shows a workspace_tools row when set
```

`rafiki create` and `rafiki preset put` both accept repeatable pin flags:

```sh
rafiki create --pin 'Regression coverage=Run the focused tests.' \
  --pin-memory 'Team rules=projects.example.rules'
rafiki preset put default:implementer -f seat.json \
  --pin 'Regression coverage=Run the focused tests.'
```

Each value splits at the first `=`; both parts are required. Pin flags keep
command-line order, including when the two flags are interleaved. With
`preset put`, flags append to any JSON `pins` array (entries use `text` or
`memory_path`, plus `why`) in the required `-f` input.
Spawn pins precede preset pins, which precede fork-source pins; at admission,
the first exact text or memory path wins. The worker needs memory-read access
for any memory pin, and a path explicitly passed to `create` must resolve.

`--workspace-tools` on `preset put` overrides the file's own `workspace_tools`
key without rewriting the file, and on a preset `native` is a real pin (the
built-ins stay) rather than "unset" — an omitted key is the only way to leave
the choice to the spawn. `rafiki preset put` accepts nothing else, and a fundi
or script preset is refused outright. A spawn's own `--workspace-tools` still
outranks the preset's, exactly as `--model` does.

`--claude-mcp-servers` and `--claude-tools` choose which of Claude Code's own
MCP servers and built-in tools a claude child loads. They take the same values
on `rafiki create`, `rafiki preset put` (stored as `claude_mcp_servers` and
`claude_tools`; `preset get` prints a row for each, `(none)` for an explicit
none and nothing for unset) and `rafiki settings` (the same names, fields 7
and 8 of `SetSettings`). Omitted means the daemon default (`claude_docs` for
a top-level child and none for a subagent; `Skill`, `WebSearch`, `WebFetch`
and `TaskStop`, plus the built-in file and shell tools in native workspace
mode), `none` is an empty list, and `all` is the entry `all`. An agent that
makes artifacts needs `claude_docs`. `mcp_servers` is a different setting,
for the servers rafiki provides.

### Remembered spawn values

The form reopens on what you last spawned from this profile — the **kind**, the
model, the executor and the max-cost — so a person who always creates the same
shape of child presses ⏎ twice. Each one is a fallback, never an override: a
`--kind`/`--model`/`--executor`/`--max-cost` flag, a preset, or a profile
default all outrank it (which is why `create -i --max-cost 5` shows 5 rather
than dropping the flag). The kind is remembered per profile; the other three
per (profile, kind), because a fundi budget is not a claude budget. A blank
max-cost is remembered as unlimited, so a cap you clear stays cleared; an empty
model and a `script` kind are never recorded — "the daemon's default" is not a
choice worth replaying, and a script child needs a `--pymodule` this memory
cannot carry.

### Batch models (`:batch`)

A fundi child spawned on an OpenRouter model id ending `:batch` (e.g.
`openrouter/z-ai/glm-5.3:batch`) parks its first call on the OpenRouter
Batch API and shows status `batch_wait` until the batched result is
delivered — hours is normal (OpenRouter's completion window is 24 h), and
the child stays working and attachable throughout. Batch is a property of
the model id: no batch flag, id, or verb exists anywhere in the CLI. See the
[The proxy and library](guide/proxy.md#batch-transport-batch-model-ids) for the full mechanics.

### Script children from the CLI

`rafiki create -d --kind script --pymodule <repo>:<script> [-- args]` spawns
a script child — a saved pymodule run as the child's process, no model
attached (see [Agents](guide/agents.md#script-children) for the runtime):

```
rafiki create -d --kind script --pymodule local:driver -- --fast 5
rafiki create -d --kind script --pymodule ops_tools:rotate
```

- `--pymodule` is **required** for a script kind and shaped `<repo>:<script>`
  — `repo` is `local` (the spawning owner's saved modules, what `rafiki python
  put` writes) or a registered repo's name (`rafiki repo add`).
  The script name is checked client-side (a bare Python identifier), the repo
  name by the daemon, whose registered sources are the authority. On any other
  resolved kind `--pymodule` is refused rather than silently dropped — the
  refusal points at `--kind script` — so a forgotten `--kind` cannot spend a
  default model on a fundi child where a script was meant.
- Everything after `--` is the **script's argv**, passed through verbatim —
  a flag-shaped argument cannot be eaten by flag parsing. Without `--`, the
  single positional is still the child's name; with `--`, a positional BEFORE
  it names the child. Unnamed children default to the script's name.
- Model, tools, prompts and session flags do not apply and the daemon refuses
  them by field name. The profile's default and the remembered per-kind model
  are NOT sent either — they are inferences about LLM children — while an
  explicitly typed `--model` still travels, so the refusal names the caller's
  own choice.
- On a daemon with **no executor pool** the executor pre-flight is tolerated:
  a script child does not need an executor (the local fallback hosts it), so
  a `ListExecutors` failure leaves the field blank for the daemon's own
  routing. Several eligible executors still refuse — pass `--executor` —
  because the daemon would otherwise silently pick one. The create form
  cannot carry a script spec, so a bare `create` on a profile with
  `kind = "script"` is refused with a pointer to `--pymodule`; `-i` is
  mutually exclusive with `--pymodule` at parse time (same treatment as
  `--prefill-files`), so the refusal never asks for a flag already passed.

From an agent, the same spawn is the `pymodule_start` tool (fundi children
with a spawner; MCP-face children with a live executor binding — the same
gate `pymodule_run` has). The coordinating-agents skill has the
run-vs-start choice.

### Pre-filled spawns

`--prefill-files <list>` makes the child read files **before its first
turn**: the engine reads them through the child's own Read tool and persists
the tool_use/tool_result pairs as real conversation history, so the model
starts its task already holding the files. The daemon carries the same
pre-fill on `agent_spawn`'s `prefill` param and on the SpawnRequest `prefill`
field (`docs/reference/control-protocol.md` §2.3).

The list is a file, one entry per line:

- `#` starts a comment (to end of line); blank lines are ignored;
  leading/trailing whitespace is trimmed.
- Paths are relative to the **child's** cwd, not the spawner's (absolute also
  accepted — use one for files outside the child's cwd, e.g. a plan brief
  living in the main checkout while the child works in a worktree).
- An optional range suffix is recognised only when the entry ends in `:` +
  optional digits + `-` + optional digits, so a path containing `:` still
  works. Ranges are **1-based and inclusive**, matching Read's printed line
  numbers: `:N-M`, `:N-` (to EOF), `:-M` (from the start). `:-` alone (both
  sides empty), `N > M`, and `0` in either position are errors.
- A **glob** is an entry whose path contains any of `*?[{`. A glob may not
  carry a range.
- An empty list (after comments/blank lines) is an error.

Example (`plan-files.txt`):

```
# context every worker needs
CLAUDE.md
docs/plans/2026-09-24-prefilled-spawn-plan/task-2.1-brief.md:1-80
pkg/**/*.go
```

`--prefill-files -` reads the list from stdin and is only allowed with
`--detached` (stdin is not available once create attaches). It is mutually
exclusive with `-i`: the interactive form cannot carry a pre-fill, so the
combination is refused at parse time rather than silently dropping the list.

Pre-fills are accepted for **fundi and claude** children; any other kind is
refused. A claude child cannot be handed synthetic tool results, so the daemon
instead appends the entries (in the list syntax above) and a one-paragraph
legend of the `:N-M` suffix to its system prompt, telling it to Read them
before anything else — the files are read when the child gets to them, not
snapshotted at spawn, and the model may skip the instruction. The rest of this
section describes the fundi behaviour. The reads run through an internal `read`/`Glob` reader wired to the same
executor as the child's own tools, so the child's tool set does not need
`read`: a tool-less child (a preset with `tools: []`, or an allowlist without
`read`) gets its files persisted as one text row — each under an
`=== <path> ===` header (`=== <path> (lines a-b) ===` for a bounded range or
a paged read), the read output verbatim in its `cat -n` numbering — while a
child that keeps `read` gets ordinary recorded tool calls. The total read
volume is estimated and capped at **60% of the model's context window**
(128k assumed when the catalog doesn't know the model); over the cap,
nothing is persisted and the child ends with an error naming the estimate,
the cap, and the five largest reads.

### Forking another conversation (`--fork-from`, `--from-tag`, `--compact`)

`rafiki create --fork-from <child|child@m:N>` starts a new fundi child from a
point in another child's conversation history — the new conversation **borrows**
that history through an immutable fork edge (`docs/reference/control-protocol.md`
§"Forks and tags"), so nothing is copied and nothing can drift. `--from-tag
<name>` names the point through a tag instead (`rafiki tag add`); the two are
mutually exclusive, and both force the kind to fundi — only fundi can be forked
to — refusing an explicitly typed other `--kind` rather than overriding it.
An empty cursor means the source's last completed turn; `child@m:42` pins an
ordinal as `agent_view` prints it (a `.n` message suffix is accepted and
ignored). The claude session-file flags `--session`/`--fork` are a different
mechanism and refuse the combination. A fork does NOT carry the source's
preset: the new child spawns with the default tool seat unless you pass
`-p <preset>` yourself.

```bash
rafiki create --fork-from scout                     # continue scout's history as a new agent
rafiki create --fork-from scout@m:42 -m openrouter/z-ai/glm-5.3
rafiki create --fork-from scout --from-tag release-candidate   # error: pick one
rafiki tag add scout release-candidate              # then: --from-tag release-candidate
```

A fork keeps BOTH conversations: the source continues untouched, and the new
child's first turn replays the borrowed rows to its provider. The fork names
its source: the daemon stamps `rafiki/forked-from` at spawn, and `rafiki get`
/ `rafiki list` show it in the FORKED FROM column (the conversation's fork
edge holds the precise node). Forking a claude
conversation into a fundi child works — the borrowed tool calls are renamed or
rendered as text for the new model — which is the cross-provider path
`rafiki models switch` automates.

**`--compact`.** A fork whose borrowed history does not fit the destination
model's window is refused unless `--compact` is passed. With the flag the fork
is not made from the source directly: rafiki spawns a temporary helper child
forked from the source on the SOURCE's own model — the only model that can
ingest the history — sends it `/compact` with handoff-oriented instructions
(task state, decisions, paths and open threads rather than narrative), waits for
the compaction boundary, forks the real child from the helper with an empty
cursor (the end of the compacted result), and stops and closes the helper (a live
child cannot be closed — `Close` finalizes an exited one). **The source is
never touched**: it is named as the fork edge and read for its model, and
nothing in this path mutates it. Only `rafiki models switch` closes a source,
and only after the new child exists. The helper is deliberately visible while it
works (`rafiki list` and the rail, named `<source>-compact`, with
`skip_derived_index`) so an operator watching spend can see the call being paid
for.

It costs **one full-context summary call on the source's model**, the same order
as a manual `/compact`, and the CLI prints the estimate before spending it. It
is always explicit — nothing auto-compacts — so an over-window fork without the
flag names both numbers and the flag:

```
borrowed history is ~120000 tokens but openrouter/qwen/qwen3-8b's window is 32768; pass --compact to compact it on openrouter/z-ai/glm-5.3 first, or pick a larger model
```

The check is the source's last completed turn's usage
(`input + cache_read + cache_write` of its FINAL call, for both child kinds —
never a turn or session total) against the destination's catalog window,
and **unknown never refuses**: no completed turn yet, or a model the catalog
does not price, skips it. A model ALIAS resolves daemon-side at spawn, so the
alias NAME itself matches no catalog row and is not checked; note the one way a
bare name can still match — the lookup falls back to a row whose id ENDS in
`/<name>`, so a destination that happens to be the suffix of a listed model is
measured against THAT row's window, not the alias's target. The measurement is
of a `--fork-from` source, so `--compact` is
refused in the two cases where it could not measure anything and would otherwise
be silently inert: with `--from-tag` (a tag fork names no source child id — the
daemon resolves the tag at spawn — so neither the source's model nor the
borrowed history can be read; fork from the child id instead) and on a spawn
that borrows nothing (`--compact` without `--fork-from`). The flag is a
permission, not an instruction: a history that already fits forks normally, and
the command says so once on stderr. If the
compacted result STILL exceeds the window, the fork fails with `compacted
history still exceeds <window> tokens (estimated <n>): pick a larger model` — an
error, never a silent fall-through to the reactive overflow net.

### Switching a conversation's model (`rafiki models switch`)

A child's model resolves once at spawn and no RPC changes it in place, so a
switch composes the fork path in one command:

```
rafiki models switch <child> <model> [--max-cost N] [--descendants] [--kill-timeout 2.5s] [--compact]
```

1. spawns a fundi child forked from `<child>`'s last completed turn, on
   `<model>` (any model the daemon offers — this is how a claude conversation
   moves to an OpenRouter model, or a fundi one to another provider),
   carrying the source's cwd, parent (a subagent's switch stays under the
   same coordinator), user labels, PRESET (re-resolved: its tool, skill and
   MCP allowlists and its prompt are part of the seat, and its own model
   loses to the switch's model — a preset deleted since the source spawned
   refuses the switch), and spend cap (`--max-cost` overrides; the cap is
   PER CONVERSATION — the new child starts with the source's full cap, the
   source's spend is not deducted; `--max-cost` can raise or lower it but
   cannot REMOVE it, since a blank row carries the source's cap, and 0 means
   "spend nothing" on the wire, so it is refused), and moving open schedules
   from the original source even with `--compact`; ordinary forks do not move jobs;
2. stops the source and closes it (`--descendants` also closes its subagents;
   the default adopts non-closed direct subagents onto the continuation,
   preserving their subtrees and leaving closed rows in history). New reports
   and results use the new parent; pending messages addressed to the old ID
   are not forwarded;
3. renames the new child into the source's name — that order is forced by the
   live-sibling name rule — and replays the source's routing spec
   (`rafiki route set`) so operator pins survive. That spec was written for
   the old model's provider lines and may misroute or be refused on the new
   one; a failed replay names itself and does not undo the switch.

`--compact` passes through to that fork. An over-window switch is refused
exactly as an over-window `create --fork-from` is; with the flag, step 1 forks
from a compacted helper on the source's model rather than from the source
itself. **Only this verb closes the source** — `create --fork-from` leaves it
running — and the close is step 2, after the new child exists. The provenance
chain is therefore three links deep: the new child's `rafiki/forked-from` is the
helper, and the helper's is the source (`rafiki/forked-from` names the child;
the conversation's fork edge holds the node). The helper is closed, never
deleted: its conversation is the audit record of the summary.

From the rail it reads as "the conversation changed models"; in the database
the old conversation remains queryable at its old model, one fork edge behind,
with the survivor naming it in `rafiki/forked-from`. A source that is
mid-turn when the switch lands loses that in-flight turn and any tool side
effects it caused — the fork starts from the last completed turn.

It DOES carry the source's `rafiki/home-executor` label, verbatim: the
continuation keeps the machine where its cwd and `CLAUDE.md` came from, and the
daemon refuses a carried home the fork cannot reach (naming the executor)
rather than silently dropping it. What the switch does NOT carry, because
`GetChild` does not expose it: the source's executor set, selector or sandbox block
(a SANDBOXED source refuses the switch outright rather than continue
unconfined — fork it by hand with an explicit `--sandbox` block), and the
fan-out grants (`max-depth`/`max-children` reset to their defaults — a
switched coordinator's subtree shrinks, it does not widen). A
top-level child's `--skip-derived-index` opt-out is lost and its history is
indexed again; a SUBAGENT's re-inherits from the copied parent at spawn. A
step failing after the spawn says which: both conversations exist, and the
printed `rafiki close`/`rafiki rename`/`rafiki route set` line finishes the
switch by hand (re-running the whole switch would spawn a SECOND fork).

## `rafiki executor install` / `uninstall`

Put a rafiki executor on a machine reachable over ssh, or take one away:

```sh
rafiki executor install <target> [--via <machine|id>] [--name <name>]
                               [--root <dir>] [--label k=v]… [--admits <sel>]
                               [--mode auto|direct|tunnel] [--grant-to <child id>]
rafiki executor uninstall <name|id>
```

`<target>` is an ssh destination (`host` or `user@host`). The ssh is run by one
of YOUR executors — `--via`, defaulting to this machine's executor name (read
from the same declared executor instance the rest of your verbs use; omit it
and, with no name here, the daemon uses the single native launcher you own —
several candidates make that an error listing them, so pass `--via`).
`ProxyJump`, `User`, keys and host-key policy come from that machine's ssh
config; there is no host-key flag and no `--force`. ssh's own refusal is
returned verbatim.

`--name` defaults to the destination's host part. Reinstalling the same name
REUSES that executor — same row, same id, so a pinned `executor: <name>` keeps
working — and ignores the new `--label`/`--root`/`--admits`; change those with
`rafiki executor label`. An install proceeds only onto a target that is empty
for its namespace or that carries this executor's own install.

`--grant-to` names an agent whose executor set gains the new executor once it
connects. It defaults to `$RAFIKI_CHILD_ID`, which every agent's tool shell
carries, so a script an agent runs (authenticating as you) installs a machine
that agent can use. The child must be a running agent you own, else the install
is refused before any ssh; `--grant-to ""` grants no one.

`--mode` picks how the installed executor reaches the daemon, and is stored on
the recipe once: `direct` starts a detached executor on the target that dials
the daemon itself (so a launcher that sleeps no longer takes it down), `tunnel`
relays its stdio through the launcher's ssh session (the fallback for a target
with no route to the daemon), and `auto` — the default — probes the target and
picks, choosing `direct` only on a clean answer. The flag's value is validated by
the DAEMON, not the shell: an unknown spelling is refused before any ssh runs,
and `--mode direct` onto a target that fails the probe is refused with the
probe's own words, naming `--mode tunnel`. Completion offers the three values
without enforcing them. A launcher whose rafiki predates the direct transport
falls back to `tunnel` under `auto` and is refused by name under `direct`.

`uninstall` refuses an executor that was enrolled or created rather than
installed over ssh — `rafiki executor delete` is the same end state without a
target to clean up. The target keeps the shared binary cache, so installing
there again pushes nothing.

`rafiki executor list` gains a `VIA` column naming the launcher each installed
executor came from. `-j`/`-J` emit the row's canonical protojson, the same
message `rafiki executor list` emits per row, and an installed row's carries
`install_mode` (`direct`/`tunnel`) and `last_launch` — the daemon's outcome for
the most recent launch, which is kept in memory only, so it is absent after a
daemon restart until that executor launches again.

`-P/--profile` names an executor INSTANCE (data/cache under `profiles/<name>`,
its own env files, log and service unit), not a daemon — see
[Executors](guide/executors.md). An installed executor's instance on the TARGET
is the launcher's: a reinstall keeps the one its recipe recorded.

Agents reach the same pair as the `executor_install` / `executor_uninstall`
tools on both the fundi and the MCP face; a child may install only through a
launcher in its own reachable set and may uninstall only what it or an ancestor
installed.

## `rafiki tag`

Tags are named handles to a node in a child's history; creating or moving one
is the grant that makes the point forkable (`--from-tag`). They are not
labels (`rafiki label` describes a child; a tag pins a node and survives it).

```
rafiki tag list [--prefix p] [--history <name-or-id>] [--limit N]
rafiki tag add <child> <name> [--at m:N] [--scope lineage|tree|owner] [--note text] [--replace]
rafiki tag move <name> <child> [--at m:N]
rafiki tag rm <name-or-id>
```

- `add` tags the child's last completed turn unless `--at` names one; scope
  defaults to lineage (the tagging child's ancestors and descendants may fork
  from it); `--replace` tombstones the live holder of the name first (user
  credentials only).
- `move` reads the tag's current node first and sends it as the CAS
  expectation, so two concurrent moves cannot interleave silently — a loser
  answers `failed_precondition`; every move appends a version and the history
  survives (`list --history <name>`).
- `rm` tombstones by name (your nearest visible one) or tag id; forks already
  made are unaffected.
- `-j`/`-J` emit the protojson `TagRow`s, matching every other Connect-backed
  verb.

## `rafikid fundi` flags

`rafikid fundi` runs a single agent child on stdio. Its flags configure the
agent runtime (model, thinking, tools, persistence). Every flag has a
corresponding `RAFIKI_*` env var default; an explicit flag always wins.

| Flag | Env var / default | Description |
|------|-------------------|-------------|
| `--model` | *(required)* | provider-qualified model id |
| `--thinking` | `off` | extended-thinking level: `off`, `low`, `medium`, `high`, `xhigh` |
| `--bash-rtk` | `$RAFIKI_BASH_RTK` / `auto` | route bash through rtk: `auto`, `on`, `off` |
| `--tools-web` | `$RAFIKI_TOOLS_WEB` / off | enable the webfetch/websearch tools; boolean, so disable with `--tools-web=false` to override `$RAFIKI_TOOLS_WEB=1` |
| `--record-requests` | `$RAFIKI_RECORD_REQUESTS` | capture raw LLM API requests/responses |
| `--db` | `$RAFIKI_DB` | postgres DSN for conversation persistence |
| `--ref` | `$RAFIKI_CHILD_ID` | conversation ref for reattachment |
| `--no-context-files` | — | skip CLAUDE.md/AGENTS.md context |
| `--no-skills` | — | disable skill discovery |
| `--skills-dir` | *(repeatable)* | additional skills directories |
| `--skills` | — | comma-separated skill allowlist |
| `--tools` | — | comma-separated allowlist of built-in tools (empty = all); MCP tools are governed by `--mcp-servers`/`--no-mcp` |
| `--no-builtin-tools` | — | disable every built-in tool; wins over `--tools` |
| `--mcp-config` | `$RAFIKI_MCP_CONFIG` | path to .mcp.json |
| `--mcp-servers` | — | comma-separated allowlist of .mcp.json server names to connect |
| `--no-mcp` | — | disable MCP entirely, even when --mcp-config is set |
| `--lsp-config` | `$RAFIKI_LSP_CONFIG` | path to lsp.json (language server config). When absent, scans PATH for well-known LSP servers (gopls, rust-analyzer, …) automatically. |
| `--no-lsp` | `$RAFIKI_LSP_DISABLE` | disable LSP entirely, including auto-detection |
| `--spill-dir` | *(derived)* | directory for clipped tool output |
| `--max-output-tokens` | `0` (the model's maximum completion from the catalog, at most half its context window; 16384 when the catalog does not know the model) | per-turn output token cap; after a response is cut off the agent loop doubles it for the next call, up to that catalog maximum |
| `--system-prompt` | — | override the base system prompt |
| `--append-system-prompt` | — | append to the system prompt |
| `--prefill` | — | JSON list of files/globs the engine reads before turn 1 (`[{"path":…,"start":…,"end":…}]`); normally set from the client's `--prefill-files` list (see "Pre-filled spawns" under `rafiki create`) |
| `--fake-turns` | — | replay a recorded turn file for testing |

## `rafiki daraja`

Per-child process host for remote executor-launched children. Subcommands:
`serve` (run the daraja binary on an executor) and `launch` (from the operator's
machine, request a child launch through the daemon).

`daraja launch` below is the manual, operator-facing entry point — useful for
debugging the launch path directly. It is not the only caller: an ordinary
`rafiki create --kind claude` (or `rafiki send` on an existing one) routes
through the same `AdminService.Launch`/relay machinery automatically whenever
the daemon has an executor pool configured and one of its executors declares
`claude` in `--launch`. With no executor pool at all, `--kind claude` falls
back to spawning claude as a local subprocess of the daemon, unchanged from
before this existed.

`rafiki executor serve --launch script` hosts script children the same way:
the executor resolves the spawn's pymodule from its own synced cache (blob
corpus with per-module venvs, git checkouts with their one shared venv —
`pymodule_run`'s resolution), serves the child's per-child Connect socket
against the daemon's face (TLS with the executor's own `--pin-cert`; the
child secret arrives in the launch payload's environment, never argv), runs
the interpreter on the resolved argv, and does NOT respawn a script — a
script's exit is its result. `--launch script` implies `--pymodules-sync` and
`--repo-sync` unless each is refused explicitly. A script spawn on a
daemon whose executors declare no `script` launch kind falls back to the
daemon's own host (the owner's saved modules only), and under a
parent whose executor set is not `all` that fallback is refused instead, the set
would be bypassed by a fork on the daemon's host.

A daraja-routed `--kind claude` child is proxied through the daemon (capture,
cost accounting, routing visibility) while still billing the user's own
Claude subscription by default. `rafiki create --passthrough-auth
auto|on|off` (default `auto`, or `$RAFIKI_CLAUDE_PASSTHROUGH`) controls who
gets billed — `auto` bills the subscription when `--model` resolves to an
Anthropic id and the daemon's key otherwise, mirroring `rafiki claude
--passthrough-auth` exactly. Only meaningful for a daraja-routed child; the
local-subprocess fallback has no passthrough support at all (its env
construction can only ever append to the daemon's own inherited environment,
never unset a variable it already carries).

### `rafiki daraja launch`

```
rafiki daraja launch --cwd /path/to/workspace --model claude-sonnet-5 \
  [--executor "env=prod"] [--resume session-id]
```

Launches a claude child via daraja on a matching executor:

1. Resolves an executor whose labels satisfy the `--executor` selector AND that
   declares "claude" in its `LaunchKinds`. A zero-match returns a per-candidate
   refusal reason.
2. Calls `AdminService.Launch` on the selected executor with a one-shot ticket.
3. Waits for the daraja process to reverse-dial back into the daemon's pool
   (up to 30 seconds).
4. Prints `child_id`, `pid`, `pgid`, and `connected_at` (Unix ms epoch).

Through `newConnectEndpoint` — honours the resolved profile for remote
daemons (a profile with a `url`; see [Configuration](guide/configuration.md#profiles)). Requires
a TCP control address on the target daemon (`RAFIKI_CONTROL_LISTEN` must be set);
UDS-only daemons refuse with a clear diagnostic.

**Flags:**

| Flag | Required | Description |
|------|----------|-------------|
| `--cwd` | yes | Working directory for the hosted child |
| `--model` | yes | Provider-qualified model id for the claude child |
| `--executor` | no | Label selector; defaults to the first available executor |
| `--resume` | no | Claude session id to continue from |

Output format: `child_id=<id> pid=<n> pgid=<n> connected_at=<RFC3339>`
on stdout; errors go to stderr.

### Closing Daraja children and recovering held assignments

Closing a Daraja child does not prove its remote execution stopped. A direct
`rafiki stop` fails if the stop is unconfirmed. A cascade, recursive close,
or model-fork switch can continue past exited rows, but names them as
`stop unconfirmed` rather than reporting them as stopped. The daemon does not
contact another daemon’s Host to verify or stop it. Ordinary
exit/result settlement reports the observed wrapper outcome. Separately, a
DB-backed daemon can queue a nonterminal uncertainty notice for the same-owner
direct parent (including ownerless direct lineage), even with `notify=result`.
No such notice is queued for a top-level child or across owners, or if the
direct parent is missing or closed. A committed notice stays pending while the
parent is busy or budget-held; for an exited but resumable parent it waits until
that parent resumes and can receive it. Queueing is best-effort (at most three
attempts per observation); recovery can surface uncertainty it sees again, but
may miss a transient disconnect. Neither wrapper settlement nor the absence
of a notice is evidence that the remote launch stopped.

If a fresh managed remote launch may have started, the error names the retained
child. Inspect it before retrying. The daemon will not automatically relaunch an
unresolved intent. Closing it frees the name, not the remote execution boundary.
If the error instead says the reservation status is uncertain, it names the
allocated child ID and confirms that no launch RPC was sent. The reservation
may hold the name without appearing until daemon recovery. Inspect and close
it if present before retrying. A definite pre-RPC refusal can be retried if
there is no unresolved reservation or earlier launch attempt.

A missed five-second startup readiness probe can produce a separate status
notice. After startup, a DB-backed daemon can queue a timestamped
`worker-silence` advisory for an eligible working Fundi or Claude child using
`notify=result` after ten minutes without observed model output or a tool
milestone. Only an open same-owner direct parent is eligible; delivery follows
normal inbox idle, lease, and budget gates. There is at most one advisory per
active turn. Before the first advisory, observed progress restarts the clock;
known UI, batch, and compaction waits pause it, and returning to work starts a
fresh interval. Neither progress nor a wait resets the turn's advisory cap.
Disconnected relays do not count. Enqueue retries are bounded; failed writes
do not trigger an out-of-band wake. The advisory does not track script, native
thread, or detached work. A silent tool or provider may still be working:
inspect status, logs, and the ledger rather than inferring a stall or stop.

The parent coordinator manages its child and tasks using normal authority.
Without an eligible parent, whoever is coordinating the work should check
`rafiki list` and the task ledger directly; the ledger shows which assignments
are still held even if the child no longer appears in the list. Unfinished
assignments are not automatically released on uncertainty. Do not release or
reassign work until the prior launch is verified stopped and unable to resume
and its side effects are reconciled. Escalate only a necessary action beyond
that authority. See [assignments on remote exit and close](reference/memory-lifecycle.md#assignments-on-remote-exit-and-close).

## `rafiki skills`

Manage the daemon's database-backed skill corpus (`conversations.skills`) —
the tier a fundi child's skill tool serves after the file-based tiers: its
inventory is read once at child spawn, and invoking a skill fetches the body
from the store at call time. It talks to the daemon over the Connect plane
(`ListSkills`/`GetSkill`/`DeleteSkill`/`SetSkillEnabled` — see
`docs/reference/control-protocol.md` §"Skill management verbs"), so it needs
a reachable profile, never a DSN, and works against a remote daemon exactly
as against a local one.

Every skill lives in a **namespace** and is referenced as
`<namespace>:<name>`; a bare `<name>` means the default namespace `rafiki`.
There is deliberately no `add` or `import`: skills come from the daemon's
embedded core corpus, from repos (`rafiki repo add`), and from rows written
by earlier rafiki versions — a skill's source owns it, so this command
manages what is there rather than creating more.

```
rafiki skills list [--all]              # NAME, LAYER, SOURCE, ENABLED, SHADOWED, DESCRIPTION
rafiki skills show <namespace:name>     # one skill's body, frontmatter stripped, plus its files
rafiki skills rm <namespace:name>       # delete the highest-layer row
rafiki skills enable <namespace:name>
rafiki skills disable <namespace:name>
```

- **`list`** omits bodies and files: an inventory is a handful of lines, a
  body is a document and a file set is a directory. `--all` adds disabled
  rows. `LAYER` is `core`, `global` or `user`, `SOURCE` is the owner marker
  (`rafiki-core`, `repo:<name>`, `manual`, …), and `SHADOWED` marks an
  enabled row a higher layer overrides — listed so you can see what is being
  overridden, and why disabling the override changes nothing.
- **`show`** fetches one body, then — for a skill with supporting files — a
  `files:` section with one `<mode> <size> <path>` line per file. The file
  CONTENT stays on the daemon; the agent surfaces fetch it when the skill is
  invoked.
- **`enable`/`disable`** flips the highest-layer row's flag. Disabling is
  how a core skill is switched off; it cannot be deleted. Because a row's
  presence (not its content) decides what shadows what, a disabled
  higher-layer row still hides the layer beneath it rather than revealing
  it.
- **`rm`** deletes the highest-layer row a name resolves to. A core row is
  refused (disable it) and a `repo:<name>` row is refused (remove the repo —
  a refresh would resurrect it); a hand-authored or legacy-imported row is
  yours to delete. An unknown name is `not found`, an answer rather than a
  failure.
- **Shared rows need authority.** A core or global row may be changed only
  by an admin credential or over the local unix socket; your own user rows
  are yours.

The corpus an executor receives is resolved for THAT executor's owner, not
sent daemon-wide: the push folds core → global → user with `skills.Resolve`,
so one owner's overrides never land on another owner's machine (an unowned
executor gets the shared core and global layers only).

## `rafiki python` (alias `py`)

Manage your saved pymodules — reusable, owner-scoped Python snippets
(`conversations.pymodules`). What you save here is exactly what children you
spawn see: the store is scoped to the owner the daemon resolves from the
connection itself (unattributed on the local unix socket), so there is no
owner flag to pass and no way to see anyone else's corpus. It talks to the
daemon over the Connect plane (`ListPymodules`/`GetPymodule`/`PutPymodule`/
`DeletePymodule`), so it needs a reachable profile, never a DSN, and works
against a remote daemon exactly as against a local one.

```
rafiki python list [--repo <name>]          # the inventory; code is never printed here
rafiki python get <name>                    # one module's code, raw
rafiki python put <name> --file <path>      # save a new version (--file - reads stdin)
rafiki python put <name> --file - --description "one line"
rafiki python delete <name>                 # soft-delete every live version
```

- **`list`** shows `NAME`, `REPO`, `VERSION`, `SAVED`, `DESCRIPTION` and
  never the code — an inventory is a handful of lines and a body is a
  document. `--repo` narrows the inventory to one scope: `local` (the saved
  blob store), a registered repo's name, or unset for everything —
  the one place an empty value means "no filter", because it is a filter
  flag, not an address. Repo-sourced rows show the source's name in REPO and
  `-` for VERSION and SAVED: they have neither, the repo's own history
  being their versioning. `-o json`/`-o jsonl` work on `list` too, and the
  rows stay codeless in every mode (json wraps them in the shared
  `{"rows": …}` envelope, jsonl prints one bare row per line). `get` prints
  only the code by default, so it can feed a file or an editor unchanged;
  `-o json` (on `get` or `put`) emits the full row including code, with no
  envelope around it. get/put/delete operate on the `local` scope only, so
  their name completion narrows to it too.
- **`put`** always inserts a NEW version — saving again under an existing
  name never modifies what is saved there, and the printed version id tells
  the two apart. The name must be a bare Python identifier (it becomes both
  `<name>.py` on every executor and the argument to `import <name>`), checked
  locally before the code is sent and re-checked by the daemon.
- **`delete`** removes every live version of the name at once — there is no
  per-version delete. A later `put` under the same name restores it.
- On a daemon with no agent database (a profile-scoped dev instance without
  `RAFIKI_DB`), every verb reports `pymodules backend not yet wired` rather
  than an empty answer.
- Agents have the same corpus: the `pymodule_get`/`pymodule_put` tools a
  child carries read and write exactly what this command does, so a module
  saved here is importable by a child and vice versa. A saved script can also
  be run as a whole script CHILD — `rafiki create --kind script --pymodule
  <repo>:<script>` (the human's verb) or an agent's `pymodule_start` tool;
  the materializer reads the spawning OWNER's rows, so what you save here is
  what your children start.

### `rafiki repo` (repos)

Manage repos: owner-scoped `(name, url, ref)`
registrations whose discovered scripts and packages children address as
`repo=<name>` on the pymodule tools. The blob store above is itself one such
scope under the reserved name `local`, which is why `repo add` refuses it.
A name is 1-64 letters, digits, `_` and `-`, not starting with `-` — it names
a checkout directory and is never imported, so `review-swarm` is fine. These
are rare, setup-shaped operations, so they live here and on no agent tool
surface — registration goes over Connect (`AddRepo`/`ListRepos`/
`RefreshRepo`/`SetRepo`/`RemoveRepo`) and works against a remote daemon
exactly as against a local one.

```
rafiki repo add <name> <url> [--ref <ref>] [--refresh <duration>|off]
rafiki repo set <name> [--ref <ref>] [--refresh <duration>|off]
rafiki repo list                             # NAME, URL, REF, COMMIT, REFRESH, SKILLS, SCRIPTS
rafiki repo refresh [name...]                # re-pull on every eligible executor (all sources)
rafiki repo remove <name>
```

- **`add`** registers the source and the daemon fires the FIRST refresh
  synchronously, so a bad clone (bad URL, unreachable host, failed auth)
  fails the add outright — and leaves the registration as it was before the
  call: a brand-new name is rolled back (nothing registered), a re-added
  name keeps its previous url/ref. A namespace collision between the repo's
  skills and another source's rolls the registration back too; any other
  skill error is printed (`skill error: …` on stderr) and the command exits
  non-zero while the registration and its scripts stay. The skills half stored
  nothing in that case, so any previously stored set for the source stays live
  while the resolved commit is still recorded and the next refresh of that
  commit retries. The printed summary is the discovered inventory: the resolved
  commit, script/package/skill counts and the venv state. Note the
  script/package counts come from a SECOND refresh call the CLI makes after
  registering; if that call fails, the source is still registered — rerun
  `repo refresh`.
- **`set`** changes `--ref` and/or `--refresh` in place and does NOT refresh:
  a repoint takes effect on the next `repo refresh` or the schedule's next
  fire, and the stored commit keeps describing the old ref until then.
  Naming neither flag is an error.
- **`refresh`** re-pulls each named source on every live executor of yours
  whose `Describe` reports `repo_sync`, in parallel, and prints the
  same summary per source. With no name it refreshes EVERY source you have
  registered, in list order; `<TAB>` completes source names. Each source is
  its own call, so one that fails is reported on stderr (`error: refresh
  <name>: …`) without stopping the others, and the command exits non-zero if
  any failed. `-j`/`-J` emit the responses as canonical protojson — each
  carries its own `name`, so a multi-source run's rows are self-describing. A
  failed venv build is printed as `venv build failed: …` and does NOT fail the
  command — the refresh itself succeeded, and a broken build only fails the
  runs that actually need the venv. A skill error is printed (`skill error: …`
  on stderr) and exits non-zero; it stores no skill rows, so the source's
  previously stored set stays live while the resolved commit is still recorded
  and the next refresh of that commit retries the skills half.
- **`list`** reports `COMMIT` (the last resolved commit, 12 characters),
  `REFRESH` (`-` when on demand), `SKILLS` (rows the source owns for you) and
  `SCRIPTS` (its cached discovery count — zero until this daemon has
  refreshed it).
- **`remove`** deletes the registration and the `repo:<name>` skills it
  owned; executors are never told, and the discovered inventory simply stops
  being reported.
- **`--refresh` is opt-in and the floor is one minute.** It arms a per-repo
  timer at `resolved_at + interval` (immediately when never resolved),
  re-armed from when a fire finishes; `off` clears the schedule. Never on by
  default, for any repo.


## `rafiki recall` and `rafiki memory`

Search the recall index and manage your saved memories. Recall is what a
fundi child's `recall` tool serves, exposed to the operator: conversation
summaries (`s:` ids), verbatim conversation windows (`w:` ids) and memories
saved with `memory put` (`m:` ids), ranked by keyword AND meaning. It talks to
the daemon over the Connect plane (`Recall`/`RecallContext`/`GetMemory`/
`MemoryTree`/`PutMemory`/`DeleteMemory`/`RecallBackfill`/`RecallStatus`), so
it needs a reachable profile, never a DSN. Conversation results cover what
your credential can see — an admin reads the whole daemon, a user only their
own rows; memories are ALWAYS your own, admin included. On a daemon with no
agent database every verb reports `recall backend not yet wired`.

```
rafiki recall <query...> [--source memory|summary|window]... [--under PATH]
                         [--repo NAME] [--since 7d|36h|RFC3339] [--limit N]
rafiki recall context <hit-id> [--before N] [--after N] [--max-chars N]
rafiki memory tree <path> [--depth N] [--omit-body] [--page-size N]
                          [--expired-only] [--unverified-since RFC3339] [--unread-since RFC3339]
rafiki memory paths [prefix] [--depth N] [--children] [--page-size N] [--page-token TOKEN]
rafiki memory mv <from-path> <to-path> [--expect-source-id UUID]
rafiki memory cp <from-path> <to-path>
rafiki memory get <path>
rafiki memory put <path> [--body TEXT | --file PATH | stdin] [--meta JSON_OBJECT]
                               [--expect-version N] [--expect-memory-id UUID] [--valid-until RFC3339]
rafiki memory edit <path> --old TEXT --new TEXT
rafiki memory append <path> <text>
rafiki memory verify <path>
rafiki memory delete <path>
rafiki memory rm -r <path> --expect-count N [--lift-caps]
rafiki memory render [--cwd DIR] [--section auto-load|index|all] [--stats] [--include-pending]
                     [--preview-child] [--preview-tool TOOL]... [--format text|prompt]
rafiki memory pending [--page-size N] [--page-token TOKEN]
rafiki memory approve ID [--yes]
rafiki memory reject ID [--yes]
rafiki memory approve ID --generation N --pending-sha256 SHA --live-sha256 SHA
rafiki memory reject ID --generation N --pending-sha256 SHA --live-sha256 SHA
rafiki memory identity put SLUG [--dir ENTRY]... [--remote REMOTE]...
rafiki memory trash [--batch ID] [--page-size N] [--page-token TOKEN]
rafiki memory restore ID [--as <path>]
rafiki memory restore --batch ID [--select ID]...
rafiki memory move-tree FROM TO [--expect-count N] [--lift-caps]
rafiki memory move-tree --undo BATCH [--lift-caps]
rafiki memory backfill --since DURATION|RFC3339 --max-cost USD   # admin credential
rafiki memory status
```

- **`recall`** prints `ID`, `SOURCE`, `WHEN`, `WHERE`, `SNIPPET` — one line
  per hit, never full text. WHERE is a memory's full `path`, else a
  conversation's `repo·name`. `-o json` prints the hit array as-is and
  `-o jsonl` one hit per line. `--source` is repeatable and accepts
  `memory`, `summary` and `window`; anything else the daemon refuses.
- **`recall context <id>`** expands a hit into its full text — a window into
  its surrounding messages (`--before`/`--after` ordinals, `--max-chars`
  cap), a summary into its title and full text, a memory into its body. It
  prints plain text in every output mode; cobra resolves the literal word
  `context` as the subcommand, so it is never read as a query.
- **`memory put`** resolves the body from `--body`, else `--file` (`-` reads
  stdin), else piped stdin; `--meta` must be a JSON object. Pass the full
  dot-separated key, including the display name as the last label. See
  [Recall and memory](guide/recall.md) for key validation and reservations.
  The daemon rejects bodies larger than 16,384 bytes
  with `InvalidArgument`; store a short description and point to the full
  document with `--meta '{"ref":"..."}'`. `--valid-until` sets the expiry;
  omitting it clears any existing expiry. `--expect-version 0` is create-only.
  To update a fetched row, pass `--expect-memory-id UUID` and its positive
  `--expect-version N`. Both forms use `PutMemoryGuarded`, which
  fails without writing on older daemons. A positive version alone also uses
  `PutMemoryGuarded`, but cannot detect a replacement at the same version.
  Omitting both guards uses unconditional `PutMemory`.
- **`memory edit`** replaces one exact, unique match; **`memory append`** adds
  text to the body; **`memory verify`** refreshes the verification timestamp
  without rewriting the body.
- **`memory paths`** follows all pages by default, each with up to 200 nodes
  and a 16 MiB budget. `--children`, a positive `--page-size`, or
  `--page-token` requests a single page. Follow the token with the same
  selection to continue.
- **`memory delete`** tombstones one ordinary memory. An agent change to an
  instruction key can instead yield a pending receipt. **`memory rm -r`**
  tombstones live memories only if `--expect-count` matches. List the target's
  parent with `memory paths --children` and take the matching row's memory
  count, not its task count or the number of listed rows. It does not remove
  task rows. If a selected row is removed concurrently, a named human
  gets a count mismatch and the command deletes nothing. List the subtree again
  and confirm a fresh count before retrying; the CLI never retries for you.
  Inserts outside the original selection are not deleted. `--lift-caps`
  explicitly requests a named-human override.
- **`memory render`** previews the interactive profile by default;
  `--preview-child` simulates a child. Repeat `--preview-tool` in either
  profile to set an explicit subset (`--preview-tool=` alone means no tools).
  `--include-pending` is a named-human preview and labels the text as
  hypothetical before printing it. Diagnostic output escapes terminal controls
  and invisible formatting in the block, and prefixes each rendered line
  with `|` to distinguish text from the diagnostics that follow. Byte counts
  still refer to the original text. The SessionStart form `--format prompt`
  accepts none of `--stats`, `--include-pending`, `--preview-child` or
  `--preview-tool` and is suppressed for managed children. An explicit
  simulation, pending preview, or known local machine name needs the advanced
  daemon renderer, verified by one extra read inside the same deadline before
  the CLI emits anything to stdout. Thus a hook with a known executor adds no
  text against an older Phase 1a daemon; use a stable upgraded endpoint.
- **`memory pending`** lists one page of proposals and their review proofs.
  With only an ID, **`memory approve`** and **`memory reject`** page the pending
  list until that ID is found, verify both digests against the text just read,
  print the proposal, and ask for a `y/N` confirmation; `--yes` skips the
  prompt and is required when stdin is not a terminal. An ID that is not
  pending, or a proof that no longer matches its text, is refused before
  anything is sent. Supplying all three proof flags from a previous
  `memory pending` binds that review instead and never prompts; a partial proof
  is an error. Refresh and review again if the proof is stale; the CLI will not
  retry it. **`memory identity put`** replaces both association lists without
  compare-and-swap (last successful write wins); omit both flags to clear them.
- **`memory trash`** lists recorded tombstones. A named human can **`memory
  restore`** a row or batch; no selection on a batch means the whole batch.
  **`memory move-tree`** renames a subtree; use the rename receipt's batch ID
  for `--undo`. An inverse of more than 25 memories and tasks combined needs
  its own `--lift-caps`; it never inherits the forward lift. Use `--as <path>`
  only with `restore ID`, not with `--batch` even if only one row is selected.
  Restoring to a different key creates a new live ID and consumes the old
  tombstone; restoring in place keeps the ID but clears old deletion, move,
  approval and writer attribution. Task notes must remain on the same task;
  restore cannot revive a note whose task was moved or replaced. Rename
  endpoints cannot be `child` or its descendants, an exact `<ledger>.tasks`
  path, or a numeric task-note path. Ordinary nonnumeric paths such as
  `notes.tasks.ideas` are not reserved by this rule. Move the whole ledger
  to carry its task notes. After a successful nonempty move, the daemon may
  warn about same-owner live agents using the old slug only if the effective
  source is exactly `projects.<slug>` (the forward destination when undoing).
  Bulk and tree delete, restore, and forward and inverse moves have a 30-second
  transaction budget through the commit attempt; rollback cleanup can add
  up to five seconds. Count and structured conflict refusals exit nonzero, with
  diagnostics on stderr and the original protobuf JSON receipt on stdout in
  `-j`/`-J` modes.
  The CLI does not replay ambiguous mutations, including single-key writes.
  After a connection failure, cancellation, timeout, or an `Internal`,
  `Unknown`, or `Unavailable` response, inspect current state before retrying.
  For single-key writes use `memory get`; for `mv` and `cp` check both the
  source and destination keys. A plain HTTP 401 or 403 from ingress is a
  credential refusal before the mutation handler, not an uncertain write.
  See the [recall guide](guide/recall.md#review-and-lifecycle) for the credential
  and lifecycle rules.
- **`memory status`** reads the index: conversation/window/summary/memory
  counts, unembedded windows, pending summaries, the running total of
  summary spend, and the embedding and summarizer models (empty when
  keyword-only search or summaries are off).

### The zero asymmetry (`--since` on recall vs backfill)

An unset time means different things on the two verbs, deliberately:

- **`Recall`'s `since`/`until` are `Timestamp`s, and unset = unbounded.** A
  search without `--since` covers all time; the CLI leaves the field unset only
  when you did not pass the flag.
- **`RecallBackfill`'s `since` is a `Timestamp` and unset = "from the
  beginning", and `max_cost_usd <= 0` is REFUSED (`CodeInvalidArgument`).** A
  wire `RecallBackfillRequest{}` — no `since`, zero budget — can never start an
  all-history, budgetless backfill: the summarizer would otherwise read a
  missing budget as unlimited spend. The CLI makes both flags required, so
  "all history" only ever happens because an operator typed a timestamp
  (e.g. `--since 1970-01-01T00:00:00Z`), never because a field defaulted.

`backfill` is admin-credential only — the daemon refuses anyone else with
`PermissionDenied` — and arms three state keys (`backfill_since` as RFC3339,
`backfill_budget_usd`, `backfill_spent_usd` reset to `"0"`), then nudges the
indexer. A backfill that has spent its budget disables itself
(`backfill_since` cleared; visible as an empty `backfill_since` in `memory
status`).

## Slash commands

A prompt whose trimmed text begins with a registered `/command` (`/clear`,
`/compact`, `/exit`, `/model`) is a slash command, interpreted by the daemon before the
message is queued (`handleSlashCommand`, `cmd/rafikid/slash_commands.go`) — no
client-side parsing, on every path that reaches `Send` (the cockpit, `rafiki
send`'s prompt frame, `agent_send`, and a spawn's initial prompt). An
unregistered `/foo` is an ordinary prompt; a registered command a child kind
does not support is `InvalidArgument`. `/exit` kills the child (resumable,
`Kill`'s `childScoped` rule) and queues nothing; `claude` and `fundi` support
the first three, `script` only `/exit`; `/model <id>` (claude only, operator
only) restarts the child on another Anthropic model only after it can
confirm the old process stopped. On `UNKNOWN`, no replacement starts; check
the pinned executor and stop any surviving process before ordinary `resume`. See
`docs/reference/control-protocol.md`. On a `fundi` child `/compact [text]` and
`/clear` are queued like any prompt and run by the engine in queue order, after
any turn in flight, producing no turn of their own (`/compact`'s text is extra
summary instructions); see `docs/reference/fundi-compaction.md`.
