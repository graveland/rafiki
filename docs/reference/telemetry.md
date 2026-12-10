# Telemetry

What `rafikid` exports, how to configure it, and what leaves the daemon.

`rafikid` exports **traces** over OTLP (HTTP/protobuf or gRPC) and serves
**metrics** over Prometheus. It does not export metrics or logs over OTLP:
metrics stay on the `/metrics` pull endpoint and logs stay on stdout.

Tracing is opt-in: with no OTLP endpoint configured the daemon runs a no-op
tracer provider, so nothing is produced on the wire. Metrics do not depend on
spans being exported: the five turn/tool/cost families below are recorded in
every tracing state — off (no-op provider), on, and setup failure (the daemon
falls back to a no-op provider so the observer and its Recorder stay live).

## Configuration

The daemon reads **one** config file, `rafikid.toml`, from `$RAFIKI_CONFIG` if
set, else `<ConfigDir>/rafikid.toml` (`~/.config/rafiki/rafikid.toml` by
default). A missing file is not an error — the defaults apply. Decoding is
strict: an **unknown key or section fails startup**, so a typo cannot silently
do nothing. `[telemetry]` is currently the only section.

```toml
[telemetry]
endpoint = "http://tempo.tempo.svc:4318"   # set ⇒ tracing on
protocol = "http/protobuf"                 # "http/protobuf" (default) | "grpc"
content  = "rules"                         # "off" (default) | "all" | "rules"

[[telemetry.content_rule]]                 # fields AND within a rule
user = "brent"

[[telemetry.content_rule]]                 # rules OR with each other
provider = "ollama"                        # providers.toml entry name
model    = "deepseek/*"                    # path.Match glob
```

| Key | Meaning |
|---|---|
| `endpoint` | OTLP collector URL. Setting it turns tracing on. |
| `protocol` | `http/protobuf` (default) or `grpc`. |
| `content` | `off` (default), `all`, or `rules`. See [Content policy](#content-policy). |
| `[[telemetry.content_rule]]` | One selection rule: `user` (the child owner's username), `provider` (a `providers.toml` entry name), `model` (`path.Match` glob). Every non-empty field must match; rules are OR-ed. |

The following are fatal at startup: an unknown `protocol` or `content` value;
`content = "rules"` with zero rules; a rule that sets no field (it would
otherwise match everything); an invalid model glob; a rule naming a provider
that is absent from `providers.toml`.

**Standard `OTEL_*` environment variables override the file**, which keeps
Kubernetes-injected configuration working:

- **Tracing on:** an endpoint set by either `OTEL_EXPORTER_OTLP_ENDPOINT` or
  `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` enables tracing and overrides
  `[telemetry] endpoint`. Tracing is on iff an endpoint is set by the env or
  the file.
- **Protocol precedence**, first non-empty wins:
  `OTEL_EXPORTER_OTLP_TRACES_PROTOCOL` > `OTEL_EXPORTER_OTLP_PROTOCOL` >
  `[telemetry] protocol` > `http/protobuf`.
- **Auth headers** are supplied only through `OTEL_EXPORTER_OTLP_HEADERS`
  (and the traces-specific form). They are deliberately **not** a
  `rafikid.toml` key — secrets do not live in that file.
- **Endpoint paths:** `[telemetry] endpoint` and
  `OTEL_EXPORTER_OTLP_ENDPOINT` are base URLs — the exporter appends
  `/v1/traces` (so `http://tempo:4318` is enough). The per-signal
  `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` is used **verbatim**, per the OTel
  spec: with no path it means `/`, so give it the full
  `http://tempo:4318/v1/traces`.
- The SDK's own knobs (`OTEL_BSP_SCHEDULE_DELAY`, `OTEL_BSP_MAX_QUEUE_SIZE`,
  `OTEL_TRACES_SAMPLER`, `OTEL_RESOURCE_ATTRIBUTES`, …) are honored as usual.

The exported resource carries `service.name = "rafikid"`,
`service.version`, and `service.instance.id` = the daemon id
(`RAFIKI_DAEMON_ID` or the generated one). The default sampler is
parent-based always-on.

See [`docs/examples/rafikid.toml`](../examples/rafikid.toml) for a commented
sample.

## Spans

One trace per turn. A turn is a root span; that turn's tool calls, LLM calls
and postgres queries nest under it. Both child kinds produce the same shape:
fundi emits `TurnStart` from its engine's `AgentStart`, and claude emits it at
prompt delivery (the prompt echo, before its first model request reaches the
proxy); both flow through the daemon's single event-publish path, which feeds
the span builder.

| Span | When | Parent |
|---|---|---|
| `invoke_agent <child name>` | one per turn, `TurnStart` → `TurnEnd` | **root** (no parent); causality is a link, see below |
| `execute_tool <tool name>` | `ToolExecutionStart` → `ToolExecutionEnd` (and the tool result, either order) | the turn, or the spawning `Task` tool span for a Claude sub-agent thread |
| `chat <model>` | one per LLM call: fundi through `pkg/llm`, claude through the proxy face | the enclosing span, else the child's open turn, else a root (daemon-own jobs) |
| `llm.conversation.send` | the conversation wrapper around history load, compaction and send | the caller's span, else the child's open turn |
| `llm.conversation.compact` | a compaction pass | as above |
| Connect server span | every **unary** Control RPC, on both the unix socket and the TLS mount | the request's inbound W3C `traceparent`, else root |
| PostgreSQL query span | a query issued while a span is already active | that span |

Connect **streaming** RPCs are deliberately not instrumented: their lifetime is
owned by a handler (a parked `StreamEvents` can last a session), so a span
wrapped around one would end when the client goes away rather than when the
work does. What those streams carry is traced from the event pipeline instead.

PostgreSQL spans are started only **inside another span**, so background work
(indexer, budget sweeps) never produces root traces. Query parameters are
never recorded — prompt and tool-argument text must not leave the daemon on a
database span.

### Turn attributes (always)

`gen_ai.operation.name=invoke_agent`, `gen_ai.agent.id` (child id),
`gen_ai.agent.name`, `gen_ai.request.model`, `enduser.id` (the child owner's
username), `rafiki.kind` (`fundi` | `claude` | `script`),
`rafiki.root_id`, `rafiki.parent_id`, `rafiki.turn.trigger`, and on turn end
`rafiki.stop_reason`, `rafiki.tool_calls`, `rafiki.reply.bytes`, and
`rafiki.cost_usd` when priced. A turn interrupted by an overlapping turn, a
child exit or shutdown gets `rafiki.turn.interrupted=true` and status Error.

### Tool span attributes

`gen_ai.operation.name=execute_tool`, `gen_ai.tool.name`,
`gen_ai.tool.call.id`, `rafiki.thread` (`main` | `subagent`), and for a
sub-agent thread `rafiki.thread.parent_tool_use_id`. Always-on sizes:
`rafiki.tool.args.bytes`, `rafiki.tool.result.bytes`, `rafiki.error.bytes` on
a failed result. A failed result sets status Error.

### `chat` span attributes

Every `chat` span carries `gen_ai.operation.name=chat`,
`gen_ai.request.model`, `gen_ai.provider.name`,
`gen_ai.usage.input_tokens`, `gen_ai.usage.output_tokens`,
`gen_ai.usage.cache_read.input_tokens` and
`gen_ai.usage.cache_creation.input_tokens`. The two paths diverge beyond that:

- **fundi (in-process `pkg/llm`)** — `rafiki.model`, `rafiki.primary`,
  `rafiki.routing`, `rafiki.breaker.open`, `rafiki.entrypoint`,
  `rafiki.upstream`, `gen_ai.response.model`, `gen_ai.response.finish_reasons`.
  Its retries and failovers are span events (`retry` on the turn span,
  `failover` on the `chat` span).
- **proxy face (claude)** — `gen_ai.agent.id`, `rafiki.thread`,
  `rafiki.protocol`. It does NOT set `rafiki.upstream`,
  `gen_ai.response.model`, `gen_ai.response.finish_reasons`, `rafiki.model`,
  `rafiki.routing` or `rafiki.entrypoint`, and it adds no retry/failover span
  events; a failed request records the capped error (see below). Neither path
  records tool arguments, prompts or replies on a `chat` span.

Token counts live **on `chat` spans only**: a turn's final usage is not a turn
total, so summing cache reads onto the turn would overstate it. The turn carries
`rafiki.cost_usd`, which is a real total.

## Links and the agent tree

Cross-child causality is a **span link**, never a parent: a child's
`invoke_agent` links to the turn that caused it, and the link carries
`rafiki.link.reason`:

- `spawn` — the child was spawned by a parent agent (a link to the parent's
  open turn);
- `send` — a parent agent sent the child a prompt (a link to the sender's open
  turn);
- `operator` — the request came from outside the agent tree: a Connect `Spawn`
  or `Send` whose context carries the operator's span (the Connect unary
  server span, itself a child of the inbound W3C `traceparent` when one was
  sent, or a CLI/scheduler caller's span).

Links are attached only at the target's next `TurnStart`, and the first
pending link's reason becomes `rafiki.turn.trigger` (`spawn` | `send` |
`operator` | `unknown`; `unknown` when nothing recorded a cause). A prompt
sent mid-turn therefore links the target's **next** turn.

A link is armed only after the action that causes the turn is accepted, so a
refused send or a failed spawn never leaves one behind for a later, unrelated
turn. A send arms its link once the target's inbox has accepted the message
(`armSendLink`, `cmd/rafikid/turntrace_wiring.go`), so a send refused for
budget or frame size arms nothing; on the queue-less path, where the write is
the acceptance, the link is armed before the write and withdrawn if the write
fails. A peer agent message (one the peer inbox debounces) keeps its cause
with the target's peer state from acceptance and arms it when the batch
carrying it is delivered (`flushPeers`, `cmd/rafikid/peer_inbox.go`), one link
per accepted send in the batch, withdrawn again if the hand-off fails: a turn
that opens and ends while the message waits out its debounce window carries
no link for it. The cause lives in memory only, so a peer row delivered after
a daemon restart links nothing. At most eight causes are retained per target
(`turntrace.MaxPendingLinks`, the observer's own per-target bound), so memory
stays bounded while delivery is held: a row accepted while eight causes are
already retained keeps no cause and is delivered without a link, even when
the observer has room by the time its batch is delivered. The message itself
is delivered either way.

A spawn arms its link once the child is admitted and registered, after
every check that can refuse it; when the agent or user MCP spawner then
delivers an initial prompt that is refused, it withdraws the link
`Controller.spawnLinked` returned, the one the spawn armed. `Observer.LinkNext`
(`pkg/turntrace/observer.go`) returns a `Link` handle naming that one
insertion, and `Link.Withdraw` removes exactly it and keeps every other link
for the same target, even one with the same span and reason; a link declined
because the target already holds the maximum of pending links returns the
zero handle, which withdraws nothing.

Because links do not reparent, a whole agent tree is one query over the
root-child attribute rather than a trace walk. In Grafana/Tempo TraceQL:

```
{ span.rafiki.root_id = "<root child id>" }
```

## Content policy

Metadata — ids, `enduser.id`, model, provider, durations, sizes, tool names,
stop reason, cost, token counts on `chat` spans — is always exported.

Prompt, reply and tool-argument **text** is opt-in through
`[telemetry] content`:

- `off` (default) — no content attributes at all, only sizes;
- `all` — content for every child;
- `rules` — content only for a child matching at least one
  `[[telemetry.content_rule]]` (fields AND within a rule, rules OR).

The rule decision is made **once per turn**, at `TurnStart`, from the child's
owner and its resolved provider and model, and covers that turn's user
message, tool arguments and reply snippet. A fundi child's provider is the
first path segment of its model id (`anthropic/claude-x` → `anthropic`); a
claude child's is always `anthropic`. `chat` spans carry no opt-in content —
metadata and errors only.

When allowed, content is capped before it reaches a span:

| Content | Cap | Attribute |
|---|---|---|
| user message (for a child: the spawn/send prompt) | first 2 KiB, cut on a UTF-8 rune boundary | `rafiki.user_message` |
| tool arguments | each string leaf ≤ 256 B verbatim; longer → `{"sha256":"<12 hex>","bytes":N}`; whole JSON cut at 4 KiB with `rafiki.tool.args_truncated=true` | `gen_ai.tool.call.arguments` |
| reply | first 200 runes of the turn's final assistant text | `rafiki.reply_snippet` |
| tool result | size only, never content | `rafiki.tool.result.bytes` |

The 2 KiB / 256 B / 4 KiB / 200-rune caps are constants, not configuration: a
span attribute is a fixed-size carrier, and a cap an operator can raise is one
that eventually ships a megabyte to a collector. No regex secret redaction is
attempted — the opt-in is the control.

## Errors

**Errors are always exported, in full, regardless of `content`.** This is the
one path by which content leaves the daemon without opting in (for example, a
token in a failed command's argv), and it is deliberate.

An error is recorded as an OTel exception span event (`RecordError`) carrying
the whole text, with the span status set to Error. The only cap is size: 64
KiB, keeping the **first and last 32 KiB** with an elided-bytes marker between
them, because the decisive line of an error is usually last, and a single
multi-megabyte error would otherwise get the whole trace dropped by a
backend's per-trace byte limit. Invalid UTF-8 is replaced with U+FFFD before
the cap is measured. A **tool span** with a failed result also carries
`rafiki.error.bytes`, the true (uncapped) result size; an `Error` event on the
turn span and an LLM failure on a `chat` span carry no such attribute.

What is covered:

- a tool result with `is_error` (the tool span);
- an LLM call failure — provider status plus response body — on `chat`;
- an `Error` event during a turn (on the turn span);
- a `failover` reason as a span event on a fundi-path `chat` span (proxy-face
  `chat` spans add no such event); a `retry` reason as a span event on the turn
  span, from the daemon's rate-limit auto-resume;
- an interrupted turn — status Error and `rafiki.turn.interrupted=true`.

## Metrics

Prometheus pull, served at `/metrics` with OpenMetrics enabled. These five
families are recorded in every tracing state — tracing off (no-op provider),
tracing on, and tracing setup failure (the daemon installs a no-op provider so
the span observer and its Recorder still exist). They come from that Recorder,
not from spans reaching a collector, so an exporter outage does not stop them:

| Metric | Type | Labels |
|---|---|---|
| `rafiki_turns_total` | counter | `kind`, `model`, `provider`, `stop_reason` |
| `rafiki_turn_duration_seconds` | histogram | `kind`, `model`, `provider` |
| `rafiki_tool_calls_total` | counter | `kind`, `tool`, `error` |
| `rafiki_tool_duration_seconds` | histogram | `kind`, `tool` |
| `rafiki_cost_usd_total` | counter | `kind`, `model`, `provider` |

There is deliberately no `child_id`, `user` or `conversation` label — that is
unbounded cardinality in Prometheus; those dimensions live in traces. The
latency histograms (these and the pre-existing `rafiki_llm_turn_latency_seconds`)
attach the active `trace_id` as an exemplar so a spike can be opened directly
as a trace.

### Subsystem metrics

Six subsystems report their own state at scrape time. Each is read from the
subsystem's `Stats()` snapshot (`cmd/rafikid/metrics_collectors.go`), from memory
the subsystem already holds: a scrape never queries the database. The one
exception to "computed when asked" is the fleet lifecycle counters, which count
events no later snapshot can reconstruct.

**Conversation node cache** (`pkg/conv`). The budget charges stored JSON only;
each cached node also keeps its decoded message alive, so `charged + decoded` is
the closer figure for real heap use.

| Metric | Type | Labels |
|---|---|---|
| `rafiki_conv_cache_bytes` | gauge | `kind` (`charged`, `decoded`: an estimate from `msg.Message.ApproxBytes`) |
| `rafiki_conv_cache_budget_bytes`, `_nodes`, `_entries` | gauge | |
| `rafiki_conv_cache_lookups_total` | counter | `kind` (`node`, `path`: a whole-chain walk), `result` (`hit`, `miss`) |
| `rafiki_conv_cache_evictions_total`, `_entry_sweeps_total` | counter | |
| `rafiki_conv_cache_head_served_total`, `_head_installs_total`, `_head_install_retries_total`, `_head_not_installed_total`, `_head_invalidations_total` | counter | |

A low node hit ratio with steady evictions means the budget is too small for the
working set; a high one with `charged` far below the budget means it is larger
than needed.

**Postgres pool** (`pgxpool.Stat`): `rafiki_pgx_pool_conns{state}`
(`acquired`, `idle`, `constructing`), `rafiki_pgx_pool_max_conns`, and the
counters `rafiki_pgx_pool_acquires_total`, `_acquire_seconds_total`,
`_empty_acquires_total`, `_empty_acquire_wait_seconds_total`,
`_canceled_acquires_total`, `_new_conns_total`, `_max_lifetime_destroyed_total`,
`_max_idle_destroyed_total`. Starvation shows as a rising
`_empty_acquire_wait_seconds_total` rate with `acquired` at `max_conns`.

**Executors** (`pkg/execpool`): `rafiki_executors_live{kind}` (`enrolled`,
`transient`), `rafiki_executors_parked`, per-executor
`rafiki_executor_in_flight_calls`, `_connected_timestamp_seconds` and
`_draining` (label `executor`, the `machine` label or the id; enrolled executors
only, because a transient session executor's id is minted per session), and the
counters `rafiki_executor_connects_total`, `_displaced_total`,
`_health_failures_total`, `_parks_total`, `_park_expiries_total`,
`_job_events_total{kind}` (`running`, `exited`, `replay_complete`),
`_job_stream_ends_total`, `_job_acks_total`, `_job_ack_errors_total`.
`in_flight_calls` is measured against the HTTP/2 stream limit; the daemon warns
at 200.

**Fleet**: `rafiki_children{kind,state,waiting_on}` is the display state an
operator sees in `rafiki ls`, counted from the child store and the display
worker's last published tuple. `rafiki_child_launches_total{kind}` counts process
starts (a resume is a launch), `rafiki_child_exits_total{kind,outcome}` counts
ends (`clean` is exit code 0 with no signal), and `rafiki_inbox_held_total{reason}`
counts deliveries left pending (`budget`, `script`).

**Event bus** (`pkg/nativebus`): `rafiki_event_buses`, `rafiki_event_subscribers`,
`rafiki_event_subscriber_max_backlog` against `rafiki_event_subscriber_buffer`,
and the counters `rafiki_events_published_total` and `rafiki_event_drops_total`
(an event dropped for a full subscriber queue; the total survives a bus being
forgotten). A backlog near the buffer is the subscriber about to start dropping.

**Recall indexer** (`pkg/recall`; present only when the indexer runs):
`rafiki_recall_dirty_conversations`, `_dirty_overflow`,
`_last_full_pass_backlog` (the conversations with work the last full pass found,
capped at its cursor limit: the nearest pending count that costs no query), and
the counters `_marks_total`, `_mark_overflows_total`, `_passes_total{kind}`
(`full`, `marked`), `_lock_skips_total`, `_lock_errors_total`,
`_conversations_extracted_total`, `_extract_errors_total`, `_rows_embedded_total`,
plus per stage (`extract`, `embed`, `summarize`) `_stage_runs_total`,
`_stage_errors_total`, `_stage_seconds_total` and the gauge
`_stage_last_success_timestamp_seconds` (0 before the first success).

### Failure metrics

`rafiki_llm_errors_total{path,upstream,class}` counts failed upstream LLM calls,
and `rafiki_recall_embed_errors_total{class}` failed embedding calls. They exist
because `status="error"` on `rafiki_llm_turns_total` cannot tell an exhausted
account from a provider outage.

- `path="proxy"`: a Claude Code turn through the proxy face. A failure the
  failover hides (the primary is out of credit and OpenRouter answers) is
  counted at the failover, so it is visible even though the turn succeeded.
  `upstream` is the provider that failed.
- `path="agent"`: a call by a daemon-run agent or job (fundi children, the
  review worker, recall summaries). It is counted per attempt at the sender, so
  a failover that masks a failing primary is reported, and each retry of a
  failing call is its own count.

`class` is a fixed vocabulary (`pkg/errclass`), a read-only view that never
changes the retry or failover classification:

| Class | Meaning |
|---|---|
| `usage_limit` | the account is out of credit or quota (Anthropic's "credit balance is too low", OpenRouter's 402 Payment Required and "Insufficient credits", `insufficient_quota`, `usage_limit_reached`) |
| `auth` | the credential was refused (401, 403, `authentication_error`, `permission_error`) |
| `rate_limit` | the provider asked for backoff (429) |
| `overloaded` | the provider is saturated (529, `overloaded_error`) |
| `transient` | another 5xx |
| `timeout`, `network` | a deadline or a connection failure |
| `prompt_too_large` | the request outgrew the model's context |
| `no_eligible` | routing found no provider that can serve the request |
| `bad_request` | any other 4xx |
| `client_canceled` | the caller went away; the provider is not implicated |
| `stream_error` | the response broke after it started |
| `capture_parse` | the response arrived but could not be parsed for capture |
| `other` | none of the above |

`usage_limit` and `auth` mean the agents stop until someone tops up or rotates a
key; alert on any increase. `client_canceled` is routine (an operator abort) and
is excluded from error-rate alerts.

## Logs

Logs are not exported — they go to stdout/stderr and are shipped by whatever
collects those (e.g. Alloy → Loki). Every record logged inside a valid span
through a context-carrying `slog` call gains `trace_id` and `span_id` fields,
so a log line joins to the trace it belongs to. Records logged through a
context-less `slog.Info(...)` stay as they were.
