# rafiki control protocol — Connect

The contract between the `rafikid` daemon and its clients — the `rafiki` CLI,
the cockpit (`rafiki attach`), the Python SDK, script children, and any
headless driver — over the Connect control plane: protobuf/JSON RPCs defined
in `proto/rafiki/v1/control.proto`, served over one unix socket locally and an
optional TLS listener remotely.

## 1. Goals

- One always-running daemon. Agent children are subprocesses it owns (kind
  `fundi` in-process, `claude` and `script` as child processes).
- Many concurrent clients per daemon. Drivers, watchers, CLI commands all
  attach freely. No exclusive-control semantics.
- Forever decoupled from a child kind's own protocol. The controller never
  introspects or validates a child's native frames; they flow through
  transparently (via `SendFrame`, for debugging and scripting), and rafiki's
  own event model is what clients see.
- Coordinator-friendly. Subscriptions support filtering so a high-level agent
  can listen for "interesting moments" without eating the token-by-token
  firehose, and pull details on demand.
- Survives controller restarts. Children that died are listed and explicitly
  resumable; the persisted session record is the durable conversation state.
- Forensics by default during development. Each child's streams are buffered
  in memory and dumped compressed to disk on exit.

## 2. Transport

One control plane, Connect (`connectrpc.com/connect`), with schema
`proto/rafiki/v1/control.proto` and generated Go in `pkg/gen/rafiki/v1/`,
served on two listeners:

### 2.1 Unix domain socket (default)

- **Path:** the daemon always binds `<RuntimeDir>/controller.sock` —
  `$XDG_RUNTIME_DIR/rafiki/` if that's set to an absolute path, else
  `$XDG_STATE_HOME/rafiki/` (default `~/.local/state/rafiki/`); see
  `pkg/paths.SocketPath`. There is no client-side socket override:
  `RAFIKI_SOCKET` is a hard client-side error (`profile.CheckRetiredEnv`) — a
  profile's `socket` field names the daemon instead — while the daemon itself
  injects `RAFIKI_SOCKET=<socket path>` into some children's environments so a
  spawned process can find its own daemon.
- **Mode:** socket `0600`, parent directory `0700`. The daemon binds inside a
  fresh `0700` staging directory in the same parent and atomically publishes
  the socket only after it is listening and its mode is `0600`. Filesystem
  permissions are the trust boundary: a request that carries no credential
  proceeds anonymously. The identity resolution rule is under §2.3 below.
- **Transport:** h2c (HTTP/2 cleartext) AND HTTP/1.1 — a non-nil `Protocols`
  lists ONLY the supported protocols, so both are set explicitly (the same
  rule `pkg/childsock` serves the per-child socket under): the Go Connect
  client speaks prior-knowledge h2c, and a plain-httpx/curl client (the
  Python SDK's standalone face, a debugging `curl --unix-socket`) speaks
  HTTP/1.1; unary and server-streaming both work over either. Connect's
  server-streaming (`StreamEvents`) is what wants HTTP/2.
- Multiple concurrent client connections. There is exactly one control plane:
  every RPC in this document is reachable on this socket, and the mount is
  the same handler the TLS listener serves (`connectControlRoute`, both faces
  composed through `cmd/rafikid`'s `connectControlRoute` so there is exactly
  one place that decides what guards the plane).

**During startup** a call on any mount can wait. After a restart the daemon
holds every Control call and stream, on this socket, the proxy port and the TLS
listener alike, until the executors that were connected before it are back or
`RAFIKI_EXECUTOR_STARTUP_WAIT` passes (default 40 s). A held call then runs
normally. A client whose own deadline is shorter gets `deadline_exceeded` and
may retry; a daemon stopped during the wait answers `unavailable`. `Login` is
not held. See [Startup and readiness](../guide/deployment.md#startup-and-readiness).

### 2.2 Remote TCP/TLS (optional)

- Address: `RAFIKI_CONTROL_LISTEN` (e.g. `tcp:8036`). Unset → TCP disabled;
  the daemon listens on the UDS only.
- TLS is **mandatory** on TCP — the daemon refuses to start without
  `RAFIKI_CONTROL_TLS_CERT` and `RAFIKI_CONTROL_TLS_KEY`. No plaintext TCP
  control plane, ever. Certificates are re-read from disk per handshake via
  `tls.Config.GetCertificate`, so cert-manager rotation needs no pod restart.
  Minimum TLS version: 1.2. The listener advertises `http/1.1` only in ALPN
  (`execpool.ALPNProtocols`): net/http can hijack an HTTP/1.1 connection and
  not an HTTP/2 one, and every protocol on this listener is reached by
  upgrading out of a plain request.
- `RAFIKI_CONTROL_LISTEN` also **requires `RAFIKI_DB`**: control-plane
  identity is row-backed and there is nothing to degrade to. Without a
  database the daemon exits at startup rather than serving a listener it
  cannot authenticate.
- **What it serves:** the same Connect control plane (below), the executor
  link at `/executor/connect` (upgraded out of HTTP/1.1), the daraja link at
  `/daraja/connect`, and the proxy faces (`/v1/messages`,
  `/v1/chat/completions`, `/mcp`, `/rafiki.v1.Login/`, `/healthz`,
  `/metrics`) — one hostname on
  one port serves all of it. The face keeps its loopback listener too;
  children talk to their own daemon over 127.0.0.1 and need no certificate.
- **Daraja launch generations:** A terminal wrapper exit retires that launch's
  reconnect credential. The old host receives plain HTTP 401 before hijack on
  its next dial and stops any remaining subprocess. When the final Shutdown RPC
  returns, the daemon detaches the relay even on success; Resume need not wait
  for the host to close its socket. A live reconnect within the grace period
  and a live Restart keep the same generation. Resume launches a new generation
  with a fresh ticket. Daemon restart invalidates all daraja credentials.
- **Authentication:** per-user bearer tokens, mandatory —
  `Authorization: Bearer` (also `x-api-key` / `X-Rafiki-Token`), resolved
  against the users store by `server.UserTokenAuth` and stored as a digest in
  `conversations.users`. The resolved identity is attached to the request
  context. Failure modes are distinct and must stay distinct: an unknown or
  tombstoned token answers `unauthenticated` with a fixed message ("invalid
  auth token"); an identity store that cannot be reached answers
  `unavailable` with a fixed message ("identity store unavailable") and never
  the store's own error text — reporting an outage as an invalid credential
  makes clients discard working tokens, and a store's error text names the
  database host, user and database.
- **No bootstrap mode.** There is no user-create-by-first-connection window:
  a credential is always required, and the Connect plane has no RPC that
  mints an admin. With zero active users the daemon logs **once, at
  startup**: `no users exist: create one on this host with rafikid user
  create <name> --admin --token`. `rafikid user create` opens the database directly —
  no running daemon needed — and `--admin` is never inferred; it must be
  passed explicitly or the created user is an ordinary non-admin user. A
  plaintext token is printed exactly once when one is minted (`--token`, or
  later `rafikid user token mint`); with no `--token` the user has no
  credential and logs in through OIDC (`rafiki login`) when the daemon has it
  configured. The daemon stores only a digest either way.
- An unauthenticated peer never receives an underlying error's text: an
  infrastructure failure on this listener carries a fixed message and the
  real error goes to the daemon log — the same redaction rule every Connect
  handler applies (§4).

## 2.3 The Connect control plane

`proto/rafiki/v1/control.proto`, generated Go in `pkg/gen/rafiki/v1/`, served
by `pkg/connectapi` on both listeners. Reachable at whatever the resolved
client profile names — the local unix socket for a profile with a `socket`,
or a remote daemon's TLS listener (`https://...`) for one with a `url`.

**Which endpoint a client picks:** `newConnectEndpoint`
(`cmd/rafiki/connectclient.go`) is the one place the CLI and cockpit resolve
an endpoint, from the client's one profile (`pkg/profile`) and nothing else —
a profile with a `url` is a remote daemon, one with a `socket` is local.
There is no `RAFIKI_URL`/`--socket` fallback: both are hard errors
client-side (`profile.CheckRetiredEnv`), because the failure they used to
allow was silent — an exported `RAFIKI_URL` used to outrank a local socket
with no message, so `rafiki list` and the cockpit could resolve to two
different daemons in the same shell with nothing to say so. A completion
handler, the cockpit and every verb resolve through the same helper; a
completion handler swallows errors by design, so a wrong dial fails silently
as "no candidates" rather than visibly.

Remote calls carry `Authorization: Bearer <token>` — the resolved profile's
own token — attached by a `RoundTripper` on the client's transport rather
than per call site, because the cockpit's `*http.Client` is handed to
`pkg/tui` and never seen again: a per-call header would authenticate the
pre-flight and leave `StreamEvents` unauthenticated, failing only once the
alt screen is already up. A profile naming a remote daemon with no token
fails before the round trip: this plane has no bootstrap mode, so an absent
credential can only ever produce a 401.

**Transport, remote:** HTTP/1.1. The shared TLS listener advertises
`http/1.1` only in ALPN because net/http can hijack an HTTP/1.1 connection
and not an HTTP/2 one, and `/executor/connect` is an Upgrade. connect-go
refuses only **bidi** streaming below HTTP/2; `StreamEvents` is
server-streaming and rides HTTP/1.1 chunked encoding. Pinned by
`TestStreamEventsSurvivesHTTP11ALPN`, which also asserts the negotiation
really was HTTP/1.1 so the test cannot go vacuous.

**Transport, local:** h2c (HTTP/2 cleartext) AND HTTP/1.1 on the same unix
socket (§2.1) — the Go Connect client speaks prior-knowledge h2c, a
plain-httpx/curl client (the Python SDK's standalone face, a debugging
`curl --unix-socket`) speaks HTTP/1.1; unary and server-streaming both work
over either.

- **Mode:** socket `0600` in a `0700` directory. The socket IS the credential
  for admission — the trust mechanism is filesystem permission, matching
  what a 0600 socket in a 0700 directory means — and no token is required.
- **Auth:** an interceptor (`pkg/connectapi.NewAuthInterceptor`) performs a
  constant-time bearer comparison on every call when the mount configures a
  token; **an empty configured token disables the check** — that is the unix
  socket case. The TLS mount configures a real token via `server.UserTokenAuth`.
- **Identity (both mounts):** `UserTokenAuth` resolves a presented credential
  and `server.WithIdentity` puts it on the request context, where the
  handlers read it. On the local unix socket the credential is resolved by
  the `optionalIdentityInterceptor` (`cmd/rafikid/connect_uds.go`): no
  credential → anonymous (the zero identity; the socket decided admission);
  a credential that resolves → that user (which is what lets a per-user read
  like `GetRateLimitStatus` resolve "who is asking" locally); a credential
  that is PRESENT but does not resolve → `unauthenticated` ("invalid auth
  token"), never a silent downgrade to anonymous; a store that cannot be
  checked → `unavailable` ("identity store unavailable", never the store's
  error text).
- **Authorization:** the policy interceptor (`cmd/rafikid/connect_policy.go`)
  classifies every procedure through a `procedure → policy` table and refuses
  whatever the caller's credential may not reach — the same table on the
  local socket and the TLS face, since both mounts compose through
  `connectControlRoute`. See "Who may call what" below.
- **Path prefix:** `/rafiki.v1.Control/`
- **Encoding:** protobuf or JSON. A unary call is an ordinary HTTP POST:

```bash
curl -H 'Content-Type: application/json' \
     -H "Authorization: Bearer $RAFIKI_TOKEN" \
     -d '{"childId":"c_01HX..."}' \
     http://127.0.0.1:8035/rafiki.v1.Control/GetHistory
```

`StreamEvents` **flushes its response headers as soon as the stream opens**,
before any replay, so a quiet stream still answers at once. Other server
streams send their headers with their first message (connect-go's default),
so a stream with nothing yet to say sends no bytes at all. Either way a client
budgets an idle-read timeout: a quiet stream is the normal case, not a dead
connection, and the protocol has no keepalive frame (Connect defines none, and
every face is HTTP/1.1, so there are no HTTP/2 PINGs). The Python SDK turns
that quiet window into a `deadline_exceeded` error its callers re-open on
(cursor-replayed for `settled()`, at-most-once for `Receive`); the Rust SDK's
`follow_events` re-opens by itself, from a cursor built from what it yielded,
and the Swift SDK's `follow` re-opens by itself the same way.

The **per-child unix socket** (script children, and any child kind whose
tools are hosted) is described under "Script children" below: the socket is
the credential, and it reverse-proxies the daemon's whole proxy face.

### The protocol epoch and the client API level

The wire carries two version facts so a stale peer fails loudly instead of
silently exchanging incompatible fields.

**The client link.** `protocol.Epoch` is **8** (`pkg/protocol/epoch.go`), and a
peer that sends no `Rafiki-Protocol` header is an epoch-1 peer. It is the last
resort: an ordinary change to the client API is expressed as an API level and
does not raise it. Raising `Epoch` means the API-level scheme could not express
the change and every client has to be replaced.

**The executor and daraja links.** `protocol.LinkEpoch` is **8** and is raised
on every breaking change to those links; executors and daraja are upgraded with
the daemon. Those links compare `LinkEpoch` alone and ignore `Rafiki-Api-Level`.

**The client API level.** `protocol.APILevel` is **10**. `protocol.MinClientLevel`
is **8** (the oldest client the daemon serves) and `protocol.MinDaemonLevel` is
**8** (the oldest daemon clients work with). `protocol.BaseAPILevel` is **8**,
the level a peer that sends no `Rafiki-Api-Level` header speaks. A client sends
`Rafiki-Api-Level: 10` on every request and the daemon sends its own on every
response that carries `Rafiki-Protocol`, refusals included. Each side compares
the other's level with its own minimum and refuses only a lower one; a higher
level is never a reason to refuse, and no minimum is sent because the side that
has it is the side that checks it. A malformed level (empty, zero, negative,
non-decimal, out of range) is refused like one below the minimum. An absent
level header is `BaseAPILevel`, never malformed.

Level 10 adds close protection (`SetLabels` takes `rafiki/close-protection`) and
`ListBuiltinTools`. A client asks for it before it offers either.

The daemon refuses a client below `MinClientLevel` with the same
`failed_precondition` and `protocol_mismatch` reason it uses for a wrong epoch,
naming the client's level, the minimum and the side to upgrade: "this daemon
requires rafiki API level 8 or higher; your client speaks 7; upgrade your
rafiki client". A client refuses a daemon below `MinDaemonLevel` with the error
kind it uses for an epoch mismatch today and a message saying to upgrade the
daemon: "daemon speaks rafiki API level 7; this client requires at least 8;
upgrade the daemon".

There is no promise about how long an old level is served. A minimum is raised
when a break needs it, and not before.

**What may change without raising a minimum.** A new RPC, message, field or
enum value. An RPC or field that is no longer used stays in the proto, marked
deprecated, and keeps working while the minimum admits a client that uses it.
Not allowed while a peer at the minimum could notice: removing or renaming an
RPC, reusing a field number, changing a field's type, cardinality or presence,
or changing what a value means. Add a new field or RPC instead.

`APILevel` is raised in the change that adds something a client has to ask
about first. An older daemon ignores a field it does not know without saying
so, so a client must not offer a feature that depends on one. A field a client
only reads needs no raise: unset already says it is missing.

**Enforcement.** A Go test (`pkg/protocompat`) compares the current descriptors
of `control.proto` and `event.proto` with a committed descriptor set,
`proto/client-baseline.binpb`, taken from the last release. It fails, naming
the element, on a removed service, RPC, message, field, enum or enum value; on
a changed RPC request type, response type or streaming; and on a field's
changed number, type, message or enum type, cardinality, presence, oneof
membership, map-ness or JSON name. Additions pass, and so does a field newly
marked deprecated. Raising `MinClientLevel` is the only way to accept a
breaking change, and `make proto-baseline` rewrites the baseline at a release.
Both mounts are tested with no level header, the minimum, below it, far above
it and malformed values, and `Login` is covered with them; each SDK tests a
daemon with no level, below its minimum and above its own level. Before a
release, run the previous release's CLI against the new daemon (list, spawn
with a scripted model, send, history, stream).

**Clients can ask.** Every SDK exposes the daemon's level from the latest
response (nil/None before the first one), and the Swift SDK publishes it on
`RafikiClient.daemonAPILevel`. An app hides or explains a feature below its
level. An unknown RPC answers `unimplemented`, which costs that feature and
nothing else.

**History of the single epoch.** Before the API-level split every
wire-breaking change raised the one epoch. Epoch 8 is the client-link epoch
released clients still send; it adds private
`AdminService.QueryLaunch(child_id, launch_id)`, the launch ID on
`AdminService.Launch`, and exact `launch_id`/`reaped` evidence on Daraja
`Shutdown`. There is no new public Control RPC. A guarded hosted Claude
relaunch requires an exact `QueryLaunch` reply of `REAPED` from the pinned
executor for the current `(child_id, launch_id)`, after that launch's Host slot
retires. A matching reaped `Shutdown` ACK precedes slot retirement and is not
sufficient on its own. Missing, mismatched, or unavailable evidence is treated
as `UNKNOWN`; ordinary manual Resume uses a fresh launch ID and does not require
this proof. Recovery for Daraja-hosted Claude compaction uses one durable
hand-over row and at most one stdin attempt per exact replacement instance: a
transport error is not proof the stdin write was missed. A quiet replacement
may announce its UUID after stdin; the first request waits a bounded interval
for durable adoption of that exact UUID. Only the exact completed main-thread
request can witness the cut. Kill preserves a witnessed cut and retries stop
proof for that replacement, not the retiring session. An unconfirmed stop after
the reconciliation window leaves the capture fence closed and requires an
explicit fresh-session Resume.

Epoch 7 removed the separate peer-message RPC and its request and response
messages, and added `SendResponse.effective_mode`: agents message each other
through `Send` (see "Agent messages" below), and a client still calling the
removed verb is refused by the epoch gate rather than by `unimplemented` on
first use. Epoch 6 made `SetBudgetRequest.max_cost` `optional`: an old client's
explicit 0 (make the child unlimited) is not on the wire, so a new daemon cannot
tell it from "leave the cap alone". Refusing a stale peer is the only safe
answer, and a same-epoch peer always sends its intent.

**Connect (control plane).** Every client request carries `Rafiki-Protocol: 8`
and `Rafiki-Api-Level: 10`: the Go client transport sets both in
`bearerTransport` (`cmd/rafiki/connectclient.go`), unconditionally, token or
not, and the Python, Rust and Swift SDKs set both in their own transports. The
daemon gates every `/rafiki.v1.` request with `pkg/server.RequireEpoch`, applied
at the OUTERMOST layer of BOTH mounts (before authentication, so the
authentication-exempt `Login` service is gated too; the `Login` route carries
no interceptors but still speaks the current wire). The gate sets
`Rafiki-Protocol: 8` and `Rafiki-Api-Level: 10` on the response unconditionally
(refusals included, so a client can always read the daemon's versions) and
passes a request through only when its epoch is exactly the daemon's and its
API level is at least `MinClientLevel`. A missing or different epoch, or a
level below the minimum or malformed, is a Connect error: code
`failed_precondition` (HTTP 400), `ErrorInfo` reason `protocol_mismatch`,
message "this daemon speaks rafiki protocol 8; upgrade your rafiki client (peer
sent none)" for the epoch or "this daemon requires rafiki API level 8 or higher;
your client speaks 7; upgrade your rafiki client" for the level. A stream is
refused with the SAME code, message and reason, but in the form the caller's
protocol expects: a Connect streaming request (`Content-Type:
application/connect+`) gets the enveloped HTTP-200 end-of-stream error, so a
connect-go streaming client surfaces the `failed_precondition` and the message
instead of a bare `internal: HTTP status 400 Bad Request` (its streaming client
ignores the body of a non-200 response); a unary request keeps the HTTP-400
JSON form. Every refusal, stream or unary, still carries `Rafiki-Protocol: 8`
and `Rafiki-Api-Level: 10`.

**Executor provider relay capability.** `Rafiki-Provider-Relay: 1` is optional
Connect metadata on the executor’s existing `Describe` response and a marker
on provider-only `Proxy` requests. It does not change any protobuf message,
Control RPC, epoch or API level. A same-link-epoch executor without that capability
may still connect and provide generic tools/MCP, but receives no provider
credentials or prompts. Upgrade both ends when using `via_executor` providers.
See [the executor protocol](executor-protocol.md#describe).

**Connect (client side).** The Go transport (`checkDaemonEpoch` and
`checkDaemonAPILevel`) and the Python, Rust and Swift SDKs check the response's
`Rafiki-Protocol` and `Rafiki-Api-Level`: a response without the epoch header
(an old daemon) or with another value fails with a **terminal**
`failed_precondition` (reason `protocol_mismatch`): "daemon speaks rafiki
protocol N; this client speaks 8, upgrade the daemon". A daemon whose API level
is below `MinDaemonLevel` fails the same way: "daemon speaks rafiki API level
7; this client requires at least 8; upgrade the daemon". An absent level header
is `BaseAPILevel` and is never malformed; a higher level is never refused. It
is never surfaced as `unavailable`, which would read as "is rafikid running?"
and make an Unavailable-retrying caller (the cockpit's stream loop included)
retry an old daemon forever. The daemon's own `protocol_mismatch` refusal is
never masked: the client surfaces that more specific message as-is. Each SDK
exposes the daemon's level from the latest response (nil/None before the first
one; `RafikiClient.daemonAPILevel` in Swift). A response that did not come from
the daemon (a proxy's 502 with no headers) keeps that status's error where the
client's existing epoch rule does.

**Executor and daraja upgrade links.** These compare `protocol.LinkEpoch` and
ignore `Rafiki-Api-Level`. The dialing side sets `Rafiki-Protocol` on the HTTP
Upgrade request (`upgradeconn.Dial`); `upgradeconn.Handler` refuses a mismatch
with a **plain 400** and a body naming both link epochs ("rafiki protocol
mismatch: this side speaks 8, peer sent none"). It runs BEFORE `authorize`:
pure, no side effects, and a plain status that never hijacks, so a peer never
spends a one-shot ticket or enroll token on an exchange the far side cannot
finish. The 400 is terminal for the client (the existing 400/401/403-terminal
rule), so a stale executor fails at once rather than retrying forever. A 101
whose response carries no header (an old peer) or a different one is reported
by the dialer as a 400 `Refused`, terminal the same way.

### Deploy runbook (one deploy, at an idle time)

Stop every child (including daraja-hosted claude children, which survive a
daemon restart). Upgrade in this order: **daemons first**, then every executor
and daraja, then the CLIs. The daemons must lead because a new executor or
daraja dialing a NOT-yet-upgraded daemon has its one-shot `Enroll` token or
ticket SPENT — the old daemon runs `authorize` with no epoch gate, redeeming
the credential — before the new client refuses the header-less 101: the
credential is burnt for nothing (avoid enrolling a new executor during the
window). Rebuild and restart BOTH daemons (work, home) and EVERY executor and
CLI binary from the same commit; re-pin `rafiki-py` in the
workflow/eval/review-swarm repos; restart agents (sessions resume from the
database; script children cannot resume). Run `rafikid migrate` on each daemon
before starting it — rafikid applies migrations on startup only with `--dev`,
so a production deploy needs the explicit command — and confirm prod migration
max is ≤ 44 first. The protocol epoch and API level make a forgotten binary
fail with a clear message instead of misbehaving.

### Two event tiers

| Tier | Contents | Cursor | Resumable |
|---|---|---|---|
| Durable | Persisted messages, lifecycle events (`child_spawned`, `child_exited`), turns, tool executions, UI acceptance receipts (`message_delivered`) | Per-child `ordinal` | Yes, for retained events |
| Ephemeral | Live content deltas (`content_block_delta`) | None | No, by design |

`StreamEvents` uses `EventSubject` predicates, `EventTier`, and `EventCursor` (per-child ordinals).

#### Replay and the hand-off to live

A stream that carries a cursor replays from the durable log, then follows the
live bus. Retained events are delivered in ordinal order without repeats:

- **Subscribe first.** The live subscription opens before replay reads the log,
  so an event published mid-replay waits in it rather than being lost.
- **One high-water mark per child.** The stream tracks the highest durable
  ordinal it has *examined* for each child (delivered, or read and filtered
  out), starting at the cursor. A live durable event at or below it is a copy
  replay already delivered and is dropped.
- **Gaps are backfilled from retained rows.** Ordinals are allocated gap-free,
  and retention keeps the highest ordinal of every known child with an event row.
  An event beyond the mark plus one triggers a read of any retained events in
  the gap. Counting filtered-out events as examined keeps a filtered stream
  from reading the log on every event.
- **What replays.** A child named in `ordinals` replays after its ordinal; a
  `child` subject the cursor does not name replays from its first retained
  event. With a `floor`, every other child the subject admits replays from its
  first retained event at or after the floor if the live lineage still knows
  it (`eventlog.Store.ChildrenSince`). An exited child qualifies; a closed
  child is not discovered this way. Explicit child or cursor ids can replay
  retained events for a closed child, subject to admission and filtering.

#### The one event that describes a child the lineage has forgotten

A subject predicate answers "is this child in my scope?" from the live child
store (`eventlog.Subject` → `Lineage`), and a **close empties that store**, so
`ChildClosed` — the event that reports a close — would be undeliverable to
exactly the subscriber still drawing the row: one scoped to an ancestor. It
therefore carries its own lineage (`ancestors`, parent-first up to the root, and
`labels`) and is matched against that when the store cannot answer
(`eventlog.eventLineage`). The fallback is scoped to that one payload: every
other event is about a child still in the store, so an id the lineage does not
know stays excluded. A close can cascade (one event per child), and replay may not deliver every
close to every subscriber. Clients treat `ChildClosed` as a signal to re-list
with `ListChildren` rather than patching one row. The TUI and web UI also
re-list on a slow timer.

#### `SendResponse.effective_mode`: the mode the daemon applied

`SendResponse.effective_mode` (field 3, a `SendMode`) is the mode the daemon
applied to the send (`pkg/connectapi/verbs.go`). User, UDS and script sends
keep the mode they requested; an agent message's `PROMPT` and `STEER` both
come back as `STEER` (see "Agent messages" below), and an agent's `ABORT` is
refused, so it never gets a response. A client that receives
`SEND_MODE_UNSPECIFIED` (the field absent, as from an older daemon) uses the
mode it requested. Clients that wait for a send to settle use the effective
mode, not the requested one: a queued `PROMPT` starts a new turn after the
recorded ordinal, while a `STEER` can join a running turn. Both SDKs settle
`send()`/`wait()` this way.

`message_id` is empty when nothing was queued: a handled `/exit` or `/model`
slash command, or an abort to a `claude` child (see "`Send` and the durable
inbox" and "Slash commands in a prompt" below).

#### `message_delivered`: a UI acceptance receipt

`message_delivered` is a durable event with one field: `message_id`, the INBOX
ROW id the client sent — the same id `SendResponse.message_id` returned when
the prompt was accepted. It says the child's harness took that message into a
turn. It is a receipt, not a result:

- **Not proof the model read it**, and **not a durability guarantee for the
  message**. A crash between the receipt and the turn it announced loses that
  turn exactly as it would without the event.
- **No inbox-state transition.** The row is consumed, retracted or redelivered
  exactly as it would have been: nothing about delivery, retries, or the
  capture message gate consults this event, and it is never fed through the
  gate.
- **Additive.** No new RPC, no `SendResponse` field, no API-level or epoch change: a
  daemon that predates it publishes nothing, and a client that predates it
  drops the payload it does not know.

It rides the ordinary durable path — appended to the child's event log with the
next ordinal, then published live — so `StreamEvents` replays it like any other
durable event and `types: ["message_delivered"]` filters down to it. Replay is
at-least-once here as everywhere, so a client may see the same receipt twice:
the effect must key on `message_id` and be idempotent, and an id the client does
not know — or a payload it does not recognise — is a no-op, never an error and
never a turn boundary. Pinned by `TestMessageDeliveredReplay`
(`pkg/connectapi`) and `TestMessageDeliveredIsDurableAndNamed`
(`pkg/eventlog`).

**Who produces it.** One producer, and it is a `claude` child's own stdout. The
daemon launches every headless claude child with `--replay-user-messages`
(`claudeargv.ReplayUserMessages`), which makes the binary re-emit each user
message it accepts into a turn as
`{"type":"user","message":{…},"uuid":"<the uuid it was handed>","isReplay":true,…}`.
The daemon mints a fresh UUIDv7 for the message, writes it on the outbound
frame, and remembers `uuid → inbox row id` in memory
(`cmd/rafikid/claude_delivery.go`); the echo resolves that entry and publishes
the receipt naming the row.

- **The echo bypasses the capture message gate on purpose.** A claude child's
  `AssistantMessage`/`UserMessage` events are held behind the response row the
  capture has not persisted yet (`pkg/child/message_gate.go`). The echo arrives
  *before* that capture — it is the acceptance, not the result — so the receipt
  is published straight from the child's stdout parse
  (`SpawnSpec.OnUserReplay` → `Controller.publishEvent`), never through the
  gate. Held events stay held; this one is not content and needs no ordering
  behind a row.
- **The registry is scoped to the LAUNCH that minted the uuid**, not to the
  child. A resume or respawn starts a new process whose `--resume` replays old
  frames, and a replayed uuid from a retired launch publishes nothing. Entries
  are retired on the launch's exit, on a new launch beginning, and on a failed
  write.
- **The echo's `message.content` is a plain STRING** for a text-only message
  (measured on 2.1.290): the binary echoes the message it was handed. A parser
  that only accepts a block array drops the whole frame and acknowledges
  nothing — `pkg/child/testdata/claude/delivery_echo.jsonl` is a real recording
  of the shape, and `TestClaudeDeliveryParsesTheRecordedEchoShape` pins it.

**Scope — what does NOT get a receipt.** A receipt is minted only for a
**direct** (no `Source`), **single-row** claude **prompt or steer** batch
(`tracksClaudeDelivery`). Everything else publishes none:

- a coalesced multi-row batch (the echo names one message, and a batch would
  have to guess which);
- a notification the daemon injected (a job exit, a subagent report, a
  schedule), which carries a `Source`;
- an abort, which is a signal — claude has no abort frame;
- every `fundi` and `script` child, which have no echo at all;
- a slash command that was handled without an inbox row, which has no row id
  to name.

One deliberate exception, documented rather than special-cased: the daemon's own
restart and rate-limit nudges are injected with a `Source` but persisted with it
EMPTY, so they arrive as direct messages and do get a receipt. That is harmless
— no client is waiting on that row id, and an unknown id is a no-op — and it is
why the predicate stays the plain one. A client must therefore treat an
unmatched `message_id` as ordinary, not as an error.

**An abort resends what it threw away.** Interrupting a `claude` child kills
its process, and a message it was handed but never carried into an API request
(written and not yet echoed, or echoed with no assistant frame printed since) is
not in the session the resumed process loads, while its inbox row was already
consumed on the write. The abort carries those messages across the restart and
sends them to the resumed child as ONE prompt, oldest first, each under its own
`[message i of n]` marker with its attachments appended in order, wrapped as
`undelivered` (`inject.KindUndelivered`). That prompt is a new inbox row, so it
gets its own receipt and a captured `UserMessage` whose `injected_kind` is
`undelivered`; the original sends are not linked to it, and the "delivered"
mark a client drew for them ends with the aborted turn. A carried send the
child never echoed has no receipt of its own, so the abort publishes one naming
the original row once the resend is queued; otherwise the client's pending line
for it would never resolve. A message that lands
while the process is dying is carried too. A message whose request had already
gone out is not resent. If the resume fails the prompt is left pending and the
next delivery to the child sends it; a daraja-hosted child takes the same path
through its restart. An abort with nothing outstanding sends nothing.

The narrowness is real and client-visible: a client that sends a coalesced batch,
or talks to a non-claude child, gets no receipt and must keep its own fallback.
Pinned end to end by `TestClaudeDeliveryReceiptNamesTheInboxRow`,
`TestClaudeDeliveryReceiptPrecedesAFailedCapture`,
`TestClaudeDeliveryCapturePublishesOnlyAfterTheReceipt`,
`TestClaudeDeliveryDuplicateEchoPublishesOneReceipt`,
`TestClaudeDeliveryStaleReplayOnResumePublishesNothing`,
`TestClaudeDeliveryReceiptReplaysAfterResubscribe` and
`TestClaudeDeliveryKeepsFundiUntouched` (`test/integration`), which drive a real
daemon, a real child process and the real stdout parse; by
`TestClaudeDeliveryParsesTheRecordedEchoShape` and
`TestClaudeDeliveryReplaysTheRecordedEchoFixture` (`pkg/child`) against the
recorded frames; and, for what the capture stores, by
`TestDeliveryCorpusKeepsTheMidTurnWrapperAndBothIdenticalSends`
(`pkg/capture`, corpus `testdata/claude-capture-delivery`).

#### `UserMessage.message_id`: the captured half of the same link

`UserMessage.message_id` (field 3) is the INBOX ROW id the message delivered —
the value `SendResponse.message_id` returned for the send. It is set only when
the daemon linked a claude child's MAIN-THREAD capture to the send it carried:
`Controller.linkCapturedUserMessages` (`cmd/rafikid/claude_link.go`) runs on the
events a capture report is about to publish, before the publish loop, and sets
the id on those events. Nothing is written to the stored row.

- **Empty everywhere else.** A `GetHistory` read never carries one, a fundi
  child never carries one (its acknowledgement is its persisted row's text, and
  it has no echo to link against), a subagent thread never carries one, and a
  capture the link cannot place carries none: a unit that does not match is
  left unlinked rather than named by a guess.
- **Identifies, never decorates.** The field names the row; nothing about how
  the message is drawn depends on it, and a client that ignores it shows the
  same message. A client uses it to recognise the canonical row as the one that
  replaced its own optimistic copy of that send (`docs/guide/cockpit.md`
  "Unacknowledged sends").
- **Eligibility is the response id, decided by stdout order.** Claude Code
  prints a message's acceptance echo before the first main-thread assistant
  frame of the response to the request that carried it — whether the message
  arrived while the child was idle (the echo then follows the request, printed
  at the response's first `content_block_stop`) or mid-turn (the echo precedes
  the request carrying the relay). So when the child's stdout shows a NEW
  main-thread assistant id (`SpawnSpec.OnAssistantMessage`, the provider's
  `GatedMessageID`: subagent frames and the `<synthetic>` API-error reply never
  count), every delivery echoed since is bound to it
  (`claudeDeliveryRegistry.bind`); a repeat of the latest id binds nothing.
  The capture whose `ResponseMessageID` is that id links exactly those
  deliveries. No clock is compared anywhere.
- **Pairing is order, then text.** When the capture's units and the bound
  deliveries agree in count the pairing is POSITIONAL, and a pair whose text
  differs is linked anyway with a WARN ("claude delivery linked by order; text
  differs"), because a prompt Claude Code rewrote must not cost its row its
  name. When they differ, units are matched greedily in order against the
  first bound delivery each loosely matches (whitespace collapsed, containment
  in either direction, image count alone for an image-only send); a unit that
  matches nothing stays unlinked and logs its text. Injected blocks are never
  part of a unit.
- **A delivery has one capture.** Every delivery bound to a response leaves
  the queue when that response's capture reports, linked or not ("claude
  delivery never linked", reason `not in its response's capture`). A capture
  that reports BEFORE the child's stdout reaches its response publishes
  unlinked, and a delivery bound to that id afterwards is dropped (reason
  `capture published first`) — a missing id, never a wrong one. This can
  happen on an ordinary idle send: the echo and assistant frame follow the
  first response block, while the proxy can finish capture before the daemon
  processes that frame. Only the live link is missing; the receipt, captured
  transcript, and usage accounting do not depend on it. Clients must tolerate
  an empty `message_id`: in the cockpit, the provisional delivered prompt
  can look duplicated alongside the captured prompt until turn end (or child
  exit). The queue is per child, capped at 64 (the OLDEST dropped and logged,
  because an overflow means captures are not being reported) and retired with
  the LAUNCH that accepted it.

Pinned by `TestClaudeLinkEachTurnNamesItsOwnRow`,
`TestClaudeLinkRepeatedFrameBindsNothing`,
`TestClaudeLinkCaptureFirstDropsTheLateBinding`,
`TestClaudeLinkByOrderWhenTextDiffers`,
`TestClaudeLinkGreedyByTextWhenCountsDiffer`, `TestClaudeLinkImageOnlySend`,
`TestClaudeLinkInjectedNeverAUnit`, `TestClaudeLinkQueueCap`,
`TestClaudeLinkRetiredWithTheLaunch` and
`TestCaptureReportedLinksOnlyTheMainThread` (`cmd/rafikid`),
`TestClaudeAssistantMessageHookFollowsStdoutOrder` (`pkg/child`), and end to
end by `TestClaudeDeliveryCaptureCarriesTheMessageID` and
`TestClaudeDeliveryCaptureLinksWhenTheEchoFollowsTheRequest`
(`test/integration`); the first reads the same message back through
`GetHistory` and finds `message_id` empty there.

#### Who produces the deltas

`content_block_delta` is the only ephemeral type, and it reaches subscribers at
`EventTier.ALL` only. Today's producer is the `fundi` runtime: its streaming
handler publishes one delta per coalesced flush (`streamFlushInterval`, 250 ms)
carrying **only the fragment that is new** since the previous flush, with
`index` naming the content block in the assistant message the deltas belong to.
A client therefore APPENDS the text/thinking fragment; it never has to diff.

The deltas are a prefix of a durable `assistant_message` that follows them, so a
client must REPLACE the block it built from them when that message arrives
(rather than appending a second one). The cockpit and the web UI both do this
(`pkg/tui/session.applyDelta`/`applyAssistantMessage`,
`web/src/lib/transcript.svelte.ts`). A `claude` child publishes no deltas — its
`stream-json` carries complete messages — so a client sees its reply when the
captured row is published, all at once.

Ephemeral events and a durable event whose log append failed carry no ordinal
and are delivered as they arrive. Pinned by the `TestStreamEvents*` hand-off
tests (`pkg/connectapi/stream_handoff_test.go`).
Note that the durable event ordinal is **not** `conversation_message.ordinal`: it is a separate per-child sequence starting at 0 stored in `conversations.event_log`.

### Message events: `ts` is the row's `created_at`

A durable `AssistantMessage`, `UserMessage` or `SystemMessage` event on `StreamEvents` carries in `Event.ts` the `created_at` of the `conversation_message` row that message was persisted as, the same value `GetHistory` reports for that message. A client can therefore identify one message across a live stream and a history read by its `ts`.

A stored `system`-role row — a message the child's harness injected (a heartbeat
nudge, an environment update, a file-changed notice), not something the user
typed — renders as `SystemMessage`, never as a `UserMessage`. It is real
history: `GetHistory` returns it and `StreamEvents` streams it. A client that
renders it distinctly, or hides it by default, is making a display choice; it
must not omit the row.

Because several rows can share a `ts` (a transaction's rows share one), `ts`
identifies a message together with its position and role, not alone.

A `tool_result` block carries `started_at` and `ended_at` when the daemon knows
when the call ran: both unset when unknown, one unset when only that half was
seen. They are copied from the row's `tool_times` column (`conv.Node.ToolTimes`)
in the one node conversion, so `GetHistory`, the live fundi `UserMessage` and a
replayed event reference agree.

An MCP call's times are exact: Claude Code sends each `tools/call` with the
issuing tool_use id in `params._meta["claudecode/toolUseId"]` and the next call
of a batch only after the previous one returned, so the daemon's MCP endpoint
measures every call's own start and end (on both the MCP face and the
per-server gateway). Claude Code's built-in tools carry the times of its stream
events, where an agent marks every call of one message as started together
although it runs its MCP calls one after the other, so a built-in tool's
`started_at` is not an execution order.

A client must not mix a live time with a block time. When the result block has
BOTH times, they are the call's own and replace the live `startedAt`/`endedAt`;
the duration is a live `ToolExecutionEnd` event's own non-zero duration when
there was one, otherwise the block's end minus its start. When the block does
not have both, derive nothing from it.

**Fundi children.** A fundi child publishes a message event
only after the row it describes has been inserted, and takes `ts` from that
insert's `RETURNING created_at` (`conv.Handle.Append`; a node
the conversation already holds keeps its stored row, and with it its original
`ts`). Event content for user and assistant rows uses the same conversion as
`GetHistory` (`eventconv.BlocksFromMsg`,
the same conversion live and on the read: both index blocks by source position,
and a block only the decoded node can name still renders).
Every other event (`TurnStart`, `TurnEnd`,
deltas, tool events, errors) keeps its emit-time `ts`. Behaviour this implies:

- **One `UserMessage` per persisted user row**: the prompt, each drained steer
  batch, and each tool result. Steers drained together are persisted as ONE
  merged row (their texts joined with `"\n"` in arrival order, attachments
  carried alongside), so they publish as ONE event with that merged content. The
  pi frames keep one `message_start`/`message_end` pair per steer.
- **Tool results publish in tool_use order**, each after its own insert, so a
  result waits only for earlier tools of the same batch. `ToolExecutionEnd` is
  still published the moment its tool finishes.
- **Native order for a prompt is `TurnStart`, then `UserMessage`**: the user
  event waits for its row, which agentloop inserts after the turn opens. The pi
  frame order is unchanged: the user echo still precedes `agent_start`.
- **A store-less (in-memory) conversation has no committed row**: its events
  carry the wall-clock time of the append and there is no `GetHistory` to
  compare against. Every real deployment has a database.
- Rows the loop fabricates (wrap-up notices, truncated-call errors) are not
  published live; they appear in `GetHistory` only.

**Injected text is split out, not merged in, and it says WHAT it is.** A
`UserMessage` carries `repeated ContentBlock injected` beside `content`: the
text blocks nobody typed — Claude Code's `<system-reminder>` context and its
compaction summary, the text of a skill it loads, and the messages rafiki's own daemon injects. They are
split out of `content` with the wrapper removed, and each carries
`injected_kind` (pkg/inject's vocabulary: `jobs`, `daemon-restart`,
`subagents`, `budget`, `memory`, `message`, `question`, `worker-silence`,
`claude-reminder`, `compaction-summary`, `skill`, `pins`, `handover`, `context-usage`,
`clock`, `notify:<source>`, ...; `message` is
an agent message, `question` is the operator's reply, answer or withdrawal on
a question the agent asked, and the legacy `note` kind still appears in stored
transcripts though nothing writes it), which
is what lets a client draw a restart differently from a job exit. The split is
additive — new fields, no API-level or epoch change — so a client that ignores them
shows the user's own text without the reminders. Every block in both lists keeps
its `index` in the stored message, so a client can put them back in order.

**The wake clock line.** The daemon prepends one line OUTSIDE any
`<rafiki-event>` to a frame made entirely of daemon events (job exit, agent
message, wake, cron, question reply, heartbeat): `[now 2026-12-17T21:44:07-06:00]`,
RFC 3339 with a numeric offset in the owner's local zone and never `Z`. A
frame carrying a direct user prompt gets none, one line covers however many
events it coalesced, and the line is skipped when the previous stamped frame
for that child was under 2 minutes ago. It gains
`, +Nm since last message` only when the gap since the previous message to
that child is 10 minutes or more. The line is rendered once at delivery and
stored in the node, so replay and fork reproduce the stored bytes rather than
recomputing them. For display it is split into its own `injected` block with
kind `clock`, carrying the stored block's `index`; the envelope keeps its own
kind and index. A compaction hand-over always starts with its own line,
`[now 2026-12-17T21:44:07-06:00, America/Edmonton]`, which adds the zone name;
it is stored on the hand-over row and reproduced by verification. Times
stated inside wake and schedule event text are RFC 3339 with a numeric offset
in the owner's local zone; no second stamp is written inside the event.

`pins` re-delivers pins after a harness compaction; `handover` carries the
agent-written hand-over which starts its new context; and `context-usage`
warns the agent that its context window is nearly full. For a `claude` child,
the first of a stdout compaction status exit or a newly captured main-thread
compaction summary queues the pin notice. If the first captured main-thread
request arrives before any stdout compacting start, a summary on that request
is recorded as the launch's history baseline, without queuing pins or warning.
This also applies after the daemon re-adopts a live child. Replays of the same
summary do not queue another notice within the launch. Daemon-initiated
compaction has its own pin delivery and does not use these triggers. Claude
stream shape and signal mismatches warn once per Claude Code version and
problem (bounded per daemon). An unknown system subtype is also identified and
deduplicated by its name, limited to 64 ASCII letters, digits, underscores,
periods or hyphens (`invalid` otherwise). The warnings do not include frame
or request text.

**One envelope, two writers.** `pkg/inject` owns the shape rafiki's daemon uses
— `<rafiki-event source="KIND">body</rafiki-event>` — and it is recognised for
EVERY origin, because rafiki wrote it whatever captured the node
(`pkg/harness/rafiki`). A harness's own package recognises only its own wrapper
on top of that (`pkg/harness/claudecode`'s `<system-reminder>`). The split runs
through ONE function, `eventconv.UserMessageFrom` (`pkg/eventconv/messages.go`),
so a claude child's live `UserMessage` (`cmd/rafikid/capture_sink.go`), the
`GetHistory` read (`pkg/connectapi/server.go`) and a fundi child's live event
(`Emitter.publishUserRow`, `pkg/fundi/native.go`) use the same split. Live
Claude capture uses the stored origin, just as history and reference replay
do. Already stored inline events replay as written.

**A mid-turn relay is the user's own text, split out of the block that carried
it.** Claude Code appends a message the user sent while a turn was running to
the next content it returns — as the last text of a tool result's content, or as
a top-level text block of its own — wrapped in `<system-reminder>` around a
fixed opening ("The user sent a new message while you were working:") and a
fixed trailer. Some versions send the top-level block with no `<system-reminder>`
around it; that form is recognised only when the whole block runs from the
opening to the trailer. That is a message a human typed, so
`claudecode.Harness.SplitRelays` (`pkg/harness/claudecode/relay.go`) strips the
wrapper: a top-level block becomes the user's own text, and a relay found inside
a tool result is taken out of that result and `eventconv.UserMessageFrom` adds
it to the `UserMessage`'s `content` as a text block carrying the TOOL RESULT's
`index` (a result that held nothing but the relay loses its last content entry).
It is DISPLAY only — the stored node and every request path keep the relay
verbatim, in the block Claude Code put it in — and it is the one exception to
"never moved, never role-promoted" (`CLAUDE.md`): `eventconv.UserMessageFrom`
is its only caller. A near miss (prose ahead of the relay in a top-level text, a
relay that is not the last content entry of its tool result, a nested reminder) is left untouched rather
than guessed at. Pinned by `TestSplitRelaysRecordedToolResult`,
`TestSplitRelaysTopLevelBlock`, `TestSplitRelaysBareBlocks`,
`TestSplitRelaysNearMissesUntouched` and `TestSplitRelaysBareNearMissesUntouched`
(`pkg/harness/claudecode`) and
`TestUserMessageFromSplitsARelayedMidTurnMessage` (`pkg/eventconv`), and the
seam itself — the recorded relay split into the unit the linker names — by
`TestClaudeLinkWorksOnTheRecordedMidTurnRelay` (`cmd/rafikid`).

**Claude children meet it too.** Their `AssistantMessage`/`UserMessage` events
are published from the stored rows, not from the claude stream: the proxy
reports each capture of a client-tool-declaring session request once, after its
last write, and the daemon reads the request's rows back and publishes them with
`ts` = the row's `created_at` (`CaptureSink`, `Controller.CaptureReported`). A
prompt therefore appears once its first response completes. Each row publishes at
most once, in ordinal order. A Task subagent's messages are published on its thread
child (`<child_id>:<thread>`), not on the parent. Native `TurnStart`, `TurnEnd`
and tool events keep their emit-time `ts`, held behind the assistant message
they follow until its row is reported.

**Capture failures.** If capture fails after the stream, the rows that were
stored publish first, then an `Error` event with code `capture_not_persisted`
and message `turn not persisted: <reason>`. A turn that failed upstream or
mid-stream (a transport error, a provider rejection, a client hang-up, or an
in-band `error` event such as `overloaded_error` after the stream began) while
capture itself worked publishes `turn_failed` with message
`turn failed: <reason>` instead. If capture cannot begin for a
request carrying `X-Rafiki-Session`, the Anthropic proxy answers `503` with body
`rafiki capture unavailable: <reason>`.

**A claude turn's failure.** `turn_failed` is per request: Claude Code retries a
429 or 5xx inside one turn, so a failed request is not yet a failed turn. For a
main-thread, non-helper request the daemon also records the failure on the
child (`last_turn_error`, and the outcome the turn-end settle reads), and a
later successful main-thread request clears it, so only a turn that ends with
no success after its last failure counts as failed
(`Controller.noteClaudeTurnFailure` / `clearClaudeTurnFailure`,
`cmd/rafikid/claude_turn_failure.go`, driven by `CaptureReported`). A failure
reported after the result frame already idled the child still wakes a quiet
(`notify=result`) spawner, because its plain turn-end settle was dropped. Titler
and per-tool helper requests (release-only reports) and subagent threads never
record or clear it. An in-band stream error stores the content that arrived,
reports the turn as failed, and does not count as the clean completion that
clears the rate-limit watch.

### `GetHistory`: ts, `limit` and `before`

`GetHistory` reads the conversation's transcript — the message tree along the
head's history — and the ordinal it returns is `conversation_message.ordinal`,
never the event-log ordinal. Every event it returns carries `ts`: its node's
`created_at`. That is **transaction-start time**, so every row one transaction
wrote shares one `ts`. Ordinary messages are appended one statement each and get
their own; the multi-row transaction today is a compaction or `/clear` boundary
written together with the tail copied after it (`appendBoundary`, `pkg/store`),
and those copies render no event. Clients must still treat `ts` as non-unique;
the widening below is what makes that safe. For a fundi or claude child this
`ts` is the same value the live `AssistantMessage`/`UserMessage`/`SystemMessage`
event carried — see "Message events: `ts` is the row's `created_at`" above. A
`system`-role row is history like any other: it comes back from `GetHistory` as
a `SystemMessage`, and hiding it is the client's display choice, not the read's.

The request's two optional fields page that history BACKWARDS:

| Field | Meaning |
|---|---|
| `before` | Keep only events whose `ts` is **strictly** earlier. Unset = no bound. |
| `limit` | Keep only the newest N events left after the other filters. Unset = no limit; `<= 0` is `InvalidArgument`, checked before the conversation resolves. |

The cut is **group-aligned**: when it would fall between two events sharing a
`ts`, it widens backwards to the start of that group, so a page can return
more than `limit` events. This is what keeps a page from breaking a
transaction apart: a client pages with the oldest `ts` it received, and if the
cut had split a same-`ts` group, the rows on the near side of the split would
share that `ts` and be skipped for good by the next `before`. The bounds are
applied by the conversation store (`conv.Store.Page`); `compaction_tail` nodes
render no event and never count toward `limit`. A warm page costs only the
nodes it returns: the daemon's one `conv.Store` keeps decoded nodes cached
(`RAFIKI_CONV_CACHE_BYTES`), so paging a conversation it has recently read does
not walk it again. A cold page — the first read of a conversation since the
cache last dropped it — walks the whole head→root chain once, and the page is
then bounded in memory rather than in SQL.

Both fields are additive optional proto fields, so `protocol.Epoch` and the API
level are unchanged.

**History is the transcript along the conversation head's history, not every
stored row.** A page is the head→root walk across compaction and `/clear`
boundaries, minus the `compaction_tail` copies, so a row the head no longer
reaches is omitted: a prompt retracted before it was answered — `RetractHead`
moves `head_id` back and deletes nothing, so the retracted row survives as an
unreachable leaf — and the superseded sibling reply a retry or a fork left
behind. A live `StreamEvents` feed is not filtered this way: a row is published
when it is written, so a branch that is later abandoned still shows up as it
happens, and a refetch through `GetHistory` drops it. Ordinals stay strictly
increasing along the returned page, so a client can still page and resume by
ordinal. `agent_view` renders the same transcript (`conv.Store.Transcript`), so
a dead branch is absent from it too, and `rafiki logs`/`tail` backfill through
`GetHistory`. `GetHistory` also reads a conversation the caller never spawned a child for: the request names either `child_id` or `conversation_id`, and exactly one of them must be set (both or neither is `CodeInvalidArgument`, checked before anything resolves). The `conversation_id` form skips the child scope, the owner guard and the child-to-conversation resolution; it asks `Visible` instead, under the same scope every conversation read derives (a non-admin user's own rows, a child credential's OWNER's whole corpus, everything for an admin or the unix socket). A conversation outside that scope and one that does not exist both answer `CodeNotFound` with the message `conversation not found`, and a malformed id answers the same way. The events are the same shape the child path returns with an empty child id.

### Browsing conversations (`ListConversations`)

`ListConversations` is what a browser reads, and it is deliberately not
`ConversationSearch`: no content, no turn aggregates as filters, and it lists
open, exited and closed conversations alike, kind-agnostically. Rows nest by
`conversation.parent_conversation_id` (see `docs/reference/conversation-tree.md`).

| Request field | Meaning |
|---|---|
| `limit` | Page size. 0 means 50; anything above 500 is clamped to 500, negative is `InvalidArgument`. |
| `cursor` | Opaque keyset cursor from a previous page of the SAME sort and parent. |
| `sort` | `RECENT` (`updated_at`, the default), `CREATED`, or `RELEVANCE` (needs `query`). |
| `parent_conversation_id` | List this conversation's children instead of the top level. Empty means top level (`parent IS NULL`). |
| `query` | Content filter: the conversation has a window matching the BM25 query. |
| `states` | `OPEN`, `EXITED`, `CLOSED`, `NO_AGENT`. Empty means all; `UNSPECIFIED` inside the list is `InvalidArgument`. |
| `kinds` | Child kinds. Empty means all; a non-empty list drops rows with no linked child. |
| `name_contains`, `cwd_contains` | Case-insensitive substring over the conversation's name or cwd, and the linked child's name or cwd. `%`, `_` and `\` are literal. |
| `labels` | Child labels the row's child must carry (containment). |
| `since`, `until` | Bounds on `updated_at`, the conversation's last activity (a stored message, or a bookkeeping write such as a status change, a resume attempt or a rename); unset or the epoch means unbounded. |

What a page contains, in order of the rules that decide it:

1. **Eligible conversations.** The caller's scope (never a request field, exactly
   as `ConversationSearch` derives it), minus `recall.ExcludedEntrypoints`
   unconditionally (a filter cannot re-admit them), and minus conversations with
   no messages and no `fork_from` (a ledger row is not a browsable
   conversation). The runtime stamp and the `0073_conversation_parent` backfill
   never parent to an ineligible conversation, so a script coordinator's
   message-less ledger row never becomes a parent and its workers stay at the
   top level instead of disappearing under it.
2. **The linked child**, resolved by two equality arms: `child.conversation_id`
   first, else `child.child_id` matched against the first `:`-segment of
   `external_ref` (which is how a claude root thread and its `<child>:<thread>`
   conversations link). Two children sharing one conversation cannot duplicate a
   row: the first arm takes one child, deterministically.
3. **State**, derived from that child: `NO_AGENT` when there is none, `CLOSED`
   when `closed_at` is set, `EXITED` when only `exited_at` is set, else `OPEN`.
4. **The matched set** is what satisfies every filter. **The visible set** is the
   matched set plus every ancestor of a match (each ancestor must itself be
   eligible), so a match three levels down keeps its path to the top level. With
   no filters the visible set is the eligible set.
5. **The page** is the visible set's members whose parent equals the requested
   parent, after the cursor, `limit + 1` rows read so that a non-empty
   `next_cursor` is known without a second query. Only the page's own rows carry
   `turns` and `cost_usd`. `turns` counts the conversation's turn rows. The
   daemon's catalog pricer computes `cost_usd` from input, output, cache-read,
   and cache-write tokens, using the same pricing as subtree spend and budgets.
   In the default recent order, an unfiltered level reads from the parent
   index, so page selection scales with page size rather than the total
   conversation count for a level with no restrictive scope predicate. Pricing
   looks up live membership by the returned page IDs even on a usage-cache
   hit, and sums turn tokens only for cache misses.
6. **`child_count`** is how many visible rows have this row as their parent, so
   it always equals what expanding the row with the same filters returns.
   On an unfiltered page, counts are restricted to the returned IDs but still
   depend on their child and turn counts, not just page length.

**Cursors are opaque and bound.** The cursor carries the sort, the parent id and
the last row's keyset values (`updated_at` or `created_at`, plus the id; the BM25
score for relevance). It is base64url JSON, its decoded values reach SQL only as
bind parameters, and a cursor minted for a different sort or a different parent
is `InvalidArgument` rather than a wrong page. The parent id is compared in its
canonical lower-case spelling (Postgres renders every uuid that way, and so does
`parent_conversation_id` on a row), so two spellings of one canonical uuid count
as one parent for the cursor, as they do for the page clause. Relevance pages are
best effort: the score is the best (lowest) match over the row's windows, and an
ancestor that only appears because a descendant matched sorts by that
descendant's score.

**RECENT pages are best effort too, because their key is mutable.** `CREATED`
keys on `created_at`, which never changes, so a page walk sees every row exactly
once. `RECENT` keys on `updated_at`, the conversation's last activity: every
stored message and every bookkeeping write (a status change, a resume attempt, a
rename) moves it, and the migration that added `parent_conversation_id` moved it
forward to each conversation's newest stored message and never backward, so a
conversation whose bookkeeping write is newer than its last message keeps that
later time. A conversation that gains activity after a page was served therefore
sorts above that page's cursor, and the continuation does not return it. Because
the key only moves forward, a row already returned stays above the cursor and is
not repeated; what a pass can lose is an unseen row that moves. Such a
conversation is simply not in that pass, and a restart from the top level returns
it first. A client that needs a complete set in one pass should restart from the
top rather than assume a cursor covers it. Pinned by
`TestListConversationsRecentPagingSkipsARowThatMoves` (`pkg/convlist`).

`RELEVANCE` without a `query` is `InvalidArgument`. A database without the
`conversation_window_bm25` index (an embedded build, or one whose migrations
predate the extension) answers `FailedPrecondition` for a `query` rather than an
empty page that looks like "no matches". Unwired insights answers `Unavailable`.

The row's `owner` is the conversation's `owner_user_id`, and `model` is the model
the conversation ran on. A child credential reading this RPC sees exactly what
`ConversationSearch` shows it: its OWNER's whole corpus, never an admin's. A
child whose lineage has NO owner (an admin's or the unix socket's children) has
no owner corpus to read, so it falls back to its own SUBTREE: the conversations
of itself and its descendants.

#### `EventSubject`

| Field | Meaning |
|---|---|
| `child` | One child, itself. |
| `subtree` | Descendants of this child, bounded by `max_depth`. **Never includes the root itself** unless `include_self` is set. |
| `all` | Everything the caller is entitled to. |
| `max_depth` | Hops below `subtree`. Unset or 0 means **unlimited**; 1 means direct children only. Ignored for `child` and `all`. |
| `label_selector` | Narrows only, never widens. Not the authority — authority is evaluated server-side and intersected. A malformed selector **excludes**. |
| `include_self` | Admits the `subtree` root itself. Ignored for `child` and `all`. |

`include_self` is the one subject field that **widens**. It is safe because it widens by exactly
one child — the one the subscriber already named — and authority is still intersected
server-side, so naming a child you are not entitled to admits nothing. It does not bypass
`label_selector`. The default is false so `subtree` keeps the meaning the agent-facing path
relies on: `max_depth=1` is "my direct children", never "me and my children".

#### Worked example: the cockpit's two subscriptions

The TUI runs two concurrent `StreamEvents` over one connection.

```
Rail    subject: {subtree: <id>, include_self: true}   -- or {all: true} for a bare attach
        tier:    DURABLE
        types:   [turn_end, agent_status, error, retry, child_spawned, child_exited]
        cursor:  {ordinals: {<child>: <highest received>}, floor: "<RFC3339>"}

Focus   subject: {child: <focused>}
        tier:    ALL
        cursor:  {ordinals: {<focused>: <highest rendered>}}
```

They are split rather than being one stream with a widened filter so that hopping never
interrupts rail coverage and a slow focus consumer cannot degrade the rail. The rail's type
filter deliberately excludes `assistant_message` and `user_message`: it needs to know a turn
*happened*, not what it said, and carrying them would ship every child's full content — tool
results included — to a pane a few glyphs wide. `content_block_delta` needs no exclusion
there because it is ephemeral and the rail subscribes at `DURABLE`.

`include_self` exists for the rail's first line. Attached to a child, a plain `subtree`
subscription hears about every descendant and never about the child itself — and because the
focus stream is `child`-scoped, the transcript looks correct right up until you hop away and
watch that row freeze.

### Browser clients (`rafiki web`)

The web UI (`web/`, built by `make web` and embedded into `pkg/webui/dist`) is a
Connect client too, but a browser is a narrower transport than the Go or Python
client. `@connectrpc/connect-web` speaks **unary and server-streaming only** —
`fetch`/`XMLHttpRequest` cannot do bidi or client streaming — and the API has
none: every RPC here is unary or server-streaming, so the web client reaches all
of it. Do not add a bidi RPC expecting a browser to call it.

**The connection budget.** A browser allows about six concurrent HTTP/1.1
connections per origin, and a server stream holds one for its lifetime. The UI
spends them deliberately: **1 rail stream + at most 3 live conversation streams
per tab** (`router.transcriptPanes`/`MAX_TRANSCRIPT_PANES`; ids beyond the cap
stay in the route and a banner says so). A hidden pane (`document.visibilityState`,
`TranscriptPane`) closes its stream and KEEPS its cursor, resuming by replay from
it. A second tab draws on the same origin's budget, so the shell warns when it
sees one (`session.startSessionResponder`'s `otherTabs` snapshot).

**`Send` is not idempotent, and the browser must not paper over that.**
`SendRequest` carries no idempotency key, so a retry after a timeout can queue
the prompt twice. The web client therefore never auto-retries a `Send` — a failed
send stays visible and only a user-triggered resend re-issues it
(`sendQueue.svelte.ts`). Kill/close/set-budget/set-labels may retry; `Send` may
not.

**`UserMessage` carries no message id**, so a client cannot match a streamed user
message to the send that produced it (its `ts` identifies the stored row, not the
send). The web client reconciles its pending sends
by TEXT — the oldest queued entry whose text matches the delivered user block is
marked delivered, FIFO (`SendQueue.markDelivered`).

**The `rafiki web` proxy stamps the epoch and the bearer itself.** The browser
never holds a daemon credential: it presents only its per-tab `X-Rafiki-Web`
session secret, which the proxy strips along with `Authorization` and `Cookie`
before forwarding, and the outbound `Authorization`, `Rafiki-Protocol` epoch and
`Rafiki-Api-Level` come from the proxy's own `*http.Client` (`cmd/rafiki`'s
`bearerTransport`, held on `pkg/webui.Upstream.Client`). So the epoch and API-level
gates (§"The protocol epoch and the client API level") are satisfied on the
browser's behalf — the browser neither sets nor reads `Rafiki-Protocol` or
`Rafiki-Api-Level`.

### Verbs

Policy classes (`userOnly`/`anyCaller`/`childScoped`/`ownerScoped`) are
defined under "Who may call what" below; each row names its own. The **owner
isolation** column is the second, handler-layer classification — what a
non-admin USER credential may reach, as opposed to what credential shape may
call at all — and is described under "Owner isolation between users" below.

| RPC | Kind | Owner isolation | Purpose |
|---|---|---|---|
| `GetHistory` | unary · childScoped | ownerGuarded | Durable events for one child: the conversation transcript (the head's history, so a row the head no longer reaches is omitted) converted to events, each carrying `ts` (its row's `created_at` — transaction time; unset only when the row's `created_at` is unknown, which the loader never produces), filterable by `after_ordinal`, and pageable BACKWARDS by `before` (a `Timestamp`, strictly earlier) with an optional `limit` of the newest N events. The cut never splits events that share a timestamp — see "`GetHistory`: ts, `limit` and `before`" below. These are additive OPTIONAL fields, so no API-level or epoch change. A per-child credential reads a target `ChildScope.AuthorizeRead` admits — its own subtree OR another agent of the same non-empty owner — never the act verbs' strict subtree; foreign, unknown and unowned ids answer one identical `CodePermissionDenied` |
| `StreamEvents` | server-streaming · childScoped | ownerGuarded | Follows events matching an `EventSubject` predicate (child; subtree with `max_depth` and optional `include_self`; or all) and `EventTier` (`DURABLE` or `ALL`), with optional replay from `EventCursor` |
| `Send` | unary · childScoped | ownerGuarded | Submit a prompt, steer, or abort to a child via the inbox seam. The behaviour is chosen by the CALLER: a user credential or UDS local trust sends a plain row with the mode as sent (the owner guard bounds a non-admin user); a `script` child (`pkg/childsock`) sends a plain `PROMPT`, `STEER` or `ABORT` to its descendants only; a child whose stored kind is `fundi` or `claude` sends an attributed agent message to any agent it can read except itself, `PROMPT` and `STEER` both applied as `STEER` and `ABORT` refused (see "Agent messages" below). Any other sender (no stored row, a native subagent row, another kind) is refused `PermissionDenied`, "sender is not a registered agent or script". `message_id` is the durable row id, and is **empty** for an abort to a `claude` child or a handled `/exit` or `/model` slash command; `effective_mode` is the mode applied (see "`SendResponse.effective_mode`", "`Send` and the durable inbox" and "Slash commands in a prompt"). Optional `steps` run at send time and their rendered output is appended to the text; refused with `ABORT` (see "`Send` steps" below). An image block is resized on ingest to at most 1568px on either edge and 1.15MP (PNG stays PNG, JPEG stays JPEG, EXIF orientation applied; GIF/WebP pass through); a PNG/JPEG source above 50 megapixels (`imagefit.MaxSourcePixels`) is refused `InvalidArgument` before decoding; what is stored, echoed and sent to the model is the resized image. An image block whose bytes claim PNG/JPEG but do not decode is refused `InvalidArgument`. A Claude Code Task subagent's own child row is refused `invalid_argument` (reason `native_subagent`): it has no stdin of its own, so address its parent |
| `ListChildren` | unary · childScoped | ownerFiltered | List children, optionally filtered by status (reports `started_at`/`last_activity` as `Timestamp`s, `latest_ordinal`, `cost_usd`, `max_cost` and `max_children` per child (`max_children` is always set; 0 means may not spawn), plus the server-derived display fields `display_state`/`waiting_on`/`display_msg`; see "Operator display state"). `scope` (`ListScope`) picks a child credential's view: `LIST_SCOPE_UNSPECIFIED` (0, the unset sentinel) resolves to today's answer (the caller's own subtree), and `LIST_SCOPE_SUBTREE` asks for the same; `LIST_SCOPE_OWNER` adds every other live agent of the caller's owner, the subtree rows first. On an `OWNER` list made by a child credential each row carries `ChildSummary.in_subtree` (`true` for the caller's own subtree, `false` for its owner's other agents, which fundi and claude callers can read and message but not manage); it is `optional` and absent on every other list, because `false` would be a claim about a caller with no position in the tree. Every value is a no-op for the unix socket, admin and user credentials: they have no position in the tree, so their root is already everything they may see; and an unrecognised enum value is `CodeInvalidArgument` |
| `GetChild` | unary · childScoped | ownerGuarded | Get one child's summary by id (reports `started_at`/`last_activity` as `Timestamp`s, `latest_ordinal`, `cost_usd`, `max_cost` and `max_children` (`max_children` is always set; 0 means may not spawn), plus the server-derived display fields `display_state`/`waiting_on`/`display_msg`; see "Operator display state"). Post-spawn state is observable here: `Spawn` is unary and returns as soon as the child is registered, so state is read back through `GetChild`, not through the spawn call. With `include_closed` a closed child is answered too, as `exited` with `closed_at` set and everything it was spawned with (`cwd`, `model`, `executor_set`, labels, budget); without it a closed child is refused like an unknown one, which clients rely on to see that a child is gone. A per-child credential reads a target `ChildScope.AuthorizeRead` admits (subtree OR same non-empty owner), not `Authorize`'s strict subtree; foreign, unknown and unowned ids answer one identical `CodePermissionDenied` |
| `GetContextBreakdown` | unary · childScoped | ownerGuarded | Describe an agent's last completed request. The response carries `prompt_tokens` (what the provider reported; 0 means it reported nothing), `overhead_tokens` (what the request carried before any conversation), `context_window` (0 when the model's window is not known), `context_warning_tokens` (the prompt size at which the existing context warning fires for this agent: `agents.context_warning`, the child's own `ContextWarning` or the adaptive default, raised by a compaction floor; 0 when that warning is off or the model's window is unknown), `groups` (one `ContextGroup` per section, kind and name: `section` `overhead` for content sent before any conversation or `conversation`, `kind` such as tools, system, skills, instructions, user, agent, thinking or tool-results, and `name` the MCP server of a tools group or `built-in` (empty for the other kinds), so tools groups are one per MCP server plus `built-in`; `count`, `bytes`, an estimated `tokens` sharing the reported total out by size, and its `items` with `name`/`count`/`bytes`/`tokens`), `largest` (the largest single blocks of the conversation, each with its message `ordinal` as `GetHistory` numbers it, `label`, `bytes` and estimated `tokens`) and `warning` (the current overhead warning, empty when there is none). Every token figure is an estimate. An empty `child_id` is `CodeInvalidArgument`; an unwired source is `CodeUnavailable`; an agent that has not completed a request yet is `CodeFailedPrecondition` ("this agent has not completed a request yet"). A per-child credential reads a target `ChildScope.AuthorizeRead` admits (subtree OR same non-empty owner), not `Authorize`'s strict subtree; foreign, unknown and unowned ids answer one identical `CodePermissionDenied`. Additive: no API-level or epoch change, and an older daemon answers the RPC `unimplemented` |
| `ListClaudeTools` | unary · userOnly | ownerGuarded | List what Claude Code would load for a claude child on the machine it runs on: `servers` (each with `name`, `short_name`, `status` and `tools` of `name` and `bytes`), `builtins` and `listed_at`. No model is called; `refresh` asks the machine again instead of answering from the last listing. The child must be a claude child: an unknown or non-claude `child_id` is `CodeInvalidArgument`. An executor-bound child whose executor is disconnected is `CodeUnavailable`, and one whose executor is too old to report `claude_tool_selection` is `CodeFailedPrecondition`. A listing on the daemon's own machine runs when the child has no executor label, with the environment the local launch uses and in the child's actual auth mode (passthrough when the daemon has no proxy URL or claude is outside `RAFIKI_PROXY_KINDS`, the placeholder token when proxied), and `short_name` is filled from `claudetools.ShortName`. A listing is cached per executor, cwd and auth mode (and, for a local listing, the child's config dir and env hash) for 10 minutes, so a repeat answers with the cached entry's `listed_at`; `refresh` skips the cache and replaces the entry, a failure is never cached, and an executor's entries drop when it disconnects or reconnects. An empty `child_id` is `CodeInvalidArgument`; an unwired source is `CodeUnavailable` ("claude tool listing not yet wired"); a non-admin user credential is owner-guarded, so foreign, unknown and unowned ids answer one identical `CodePermissionDenied` before the source is consulted. A child credential is refused by the policy gate. `spawn` asks the same question for a claude agent that does not exist yet: exactly one of `child_id` and `spawn` is set (both or neither is `CodeInvalidArgument`), `choice_only` applies only to `spawn` and skips the machine listing, and the daemon resolves the request through the same functions a real `Spawn` runs, in the same order (preset, model alias, routing, kind, workspace mode, claude tool choice, the agent-naming authority checks, the launch machine). The response then carries `chosen_mcp_servers` and `chosen_tools` (what the spawn would store, tri-state, absent when `extra_args` owns the flags), `choice_source` (`request` when either list came from the request, else `preset` when either came from the preset, else `default`; empty for `child_id`) and `machine` (the chosen executor's machine label or id, empty when the daemon's own host runs it), and for `child_id` those answer the child's stored lists and its executor. Nothing is started, stored, minted or notified, though a cached listing may be filled; a `cwd` is `CodeInvalidArgument` ("cwd is required") unless `choice_only`, which leaves `servers`, `builtins` and `listed_at` empty and `machine` empty when no machine can be chosen (an executor too old to list is the same `CodeFailedPrecondition`, not for `choice_only`). A non-claude agent after the preset is `CodeInvalidArgument` ("only a claude agent has Claude Code's own tools"), the spawn's own refusals (unknown preset, unknown model alias, no reachable machine) come back with the same code and text, a non-admin user credential's planned spawn guards `parent_child_id`, `carry_schedules_from` and `adopt_children_from` exactly as `Spawn` does (a fork source is checked on the stored row as for a spawn), and the listing fills the very cache key the later spawn computes. Additive: no API-level or epoch change |
| `Spawn` | unary · childScoped | ownerGuarded | Create a child with budget, executor, and label options. `kind` selects the child: `fundi` (default), `claude`, or `script`: a saved pymodule run as the child's process (§"Script children" below). For `kind: script` the request carries `script` (`ScriptSpec{repo, script, modules, args}`); every fundi/claude-only field is refused on a script spawn, and `prefill` with them. `prefill` is honoured for `fundi` (pre-read into history) and `claude` (rendered into the system-prompt appendix as files to Read first). Fields 15–29 and `carry_schedules_from` (41), `adopt_children_from` (42) and `provider_keys` (43) are operator-only (§"Spawn's operator-only fields" below); `carry_schedules_from` moves open schedules from the named child without copying them; `notify` (34), `workspace_tools` (36), `secrets` (38), `preset_kind_override` (39) and `pins` (40) are child-allowed. `secrets` is the child's secret set as patterns (`all`, a definition name, or a glob where `*` matches any run of name characters and `?` exactly one), TRI-STATE through the `StringList` wrapper: ABSENT means the child inherits its spawner's set (none for a top-level spawn), PRESENT-AND-EMPTY means none, and a list is that set. Stored as patterns and never expanded at spawn, and checked at USE against the child's own set AND every ancestor's (closed ancestors included), so a child can narrow what it was given but never widen it. A child may set it: the use-time ancestor check, not the field classification, is the bound. A LITERAL name (no `*`/`?`) matching no definition the parent chain currently allows is refused at spawn (a typo) when the set is DECLARED (the request's own, or a preset's); a set inherited from the parent is not re-checked, so a definition deleted after the parent spawned does not stop that parent spawning workers, and the use-time chain refuses the name instead. A glob is accepted because it may match a definition created later. A claude child in native workspace mode is refused a non-empty set, at spawn and on resume, because Claude Code's own Bash/Read never passes through rafiki's scrubbing. See §"Secret definitions". `workspace_tools` applies to `claude` children only: `"rafiki"` disallows Claude Code's built-in file and shell tools and serves rafiki's executor-routed ones over MCP instead, resolved ONCE at spawn and persisted on the child (a resume reads the row, so editing a preset never reaches a running child). An EMPTY value is the daemon's default for a claude child (rafiki mode wherever this daemon can serve it, the built-ins only where it cannot: no executor pool, or no MCP surface for this child), while `"native"` and `"rafiki"` are PINS that are never re-made; `"native"` and empty both store as `""`, so the row records the resolved mode with no memory of which it was. A pin the daemon cannot honour is refused `CodeInvalidArgument` with the reason: a value outside that vocabulary, `"rafiki"` for any other kind, `"rafiki"` with no executor pool, and `"rafiki"` when this daemon would serve that child no MCP surface at all (no proxy URL, or claude outside `RAFIKI_PROXY_KINDS`). A preset may pin the mode (§"Presets"), and a pin outranks the default. A resume of a row carrying a mode this daemon can no longer serve is refused `CodeFailedPrecondition` rather than launched toolless (§"Child workspace tools"). `fork_from`/`from_tag` start the new child from a node of another child's history (§"Forks and tags" below). `preset_kind_override` lets `preset` apply to a spawn whose `kind` differs from the preset's: the request's `kind` wins instead of conflicting, and `applyPreset` (`cmd/rafikid/presets.go`) applies only what the target kind honours. `model`, `provider` and (off a claude child) `workspace_tools` are skipped, and the returned record's model and provider are cleared so they never reach routing; `thinking`, the tool, skill and MCP allowlists, `system_prompt` and `context_files` apply to a fundi target only; prompts-to-append, budgets, executor, labels and secrets always apply. A script preset or a script spawn is refused, and the flag does nothing when `kind` is empty or equal to the preset's. A model switch sets it so a claude source's preset reaches the fundi fork (`TestApplyPresetKindOverrideCarriesOnlyWhatTheTargetHonours`, `cmd/rafikid`). A `name` a live sibling already holds is refused `CodeAlreadyExists` naming the holder, before anything is started; only a tool spawn suffixes instead, and the `child_sibling_name_live` index refuses a lost race through the same code (§"Child names are unique among live siblings") |
| `Kill` | unary · childScoped | ownerGuarded | Stop a child gracefully, escalating to SIGKILL if necessary. `shutdown_timeout`/`kill_timeout` (Durations) bound the graceful window and the SIGTERM→SIGKILL escalation; each unset or zero selects the daemon default (2 s / 2.5 s — a kill interrupts, it does not wait out a turn). `include_descendants` first stops every live descendant, all at once (the sweep costs the slowest child, not the sum; reported in `descendant_ids`), then the target; a descendant that cannot be stopped leaves the target alone. Off, the subtree is left running. `scope` (`DescendantScope`) supersedes the flag: `TARGET_ONLY`, `TARGET_AND_DESCENDANTS`, `DESCENDANTS_ONLY` (stops the descendants and leaves the target running, so the response's `exit_code`/`signal`/`duration`/`escalated` are unset) — `EXITED_DESCENDANTS_ONLY` is `InvalidArgument` here. `UNSPECIFIED` defers to `include_descendants`; an explicit `scope` the flag contradicts (`TARGET_ONLY` with `include_descendants=true`) is `InvalidArgument`. A daemon that predates `scope` ignores it, so a client that needs `DESCENDANTS_ONLY` against a possibly older daemon cannot be sure it was honoured. A Claude Code Task subagent's own child row is refused `invalid_argument` (reason `native_subagent`): it is a thread inside its parent's process, so kill the parent instead — which ends it. An exited, untracked remote Claude child without stop proof returns the `exited_stop_unconfirmed` reason, not a successful stop. If Claude compaction recovery still holds the child when Kill takes the lifecycle claim, Kill records the intent across daemon restart, keeps retrying exact stop reconciliation, and preserves a durably witnessed cut. If recovery finishes while Kill waits for that claim, Kill still checks and stops the current launch. For a tracked managed recovery runner, Kill waits a bounded time for exact executor reaping and slot retirement after Shutdown; a Shutdown reply alone cannot confirm success. Once settled, Kill releases the recovery hold. It does not automatically launch a successor. An explicit Resume need not wait for stop proof: while the old session is suspect it stays fenced, and the daemon attempts a fresh session on the pinned executor with pins and the stored hand-over first, not a replay of the old session. A busy or unavailable pinned executor can still refuse the launch. An explicit Close can finalize the exited child without stop proof; bulk Close skips a held recovery. If that recovery Close already committed but its local cleanup is pending, Kill returns `child_exited` without contacting the executor |
| `ListBuiltinTools` | unary · userOnly | exempt | Every built-in tool of the fundi runtime, sorted by name: `name` is the spelling a preset's `tools` list holds, `summary` the first sentence of its description. It lists what this build has; a child gets the ones its spawn allows and its daemon and executors can serve |
| `ListAgentTools` | unary · userOnly | ownerGuarded | List what one agent's tools, MCP servers and skills could be and what it has chosen (§"A fundi agent's tools, MCP servers and skills"). `child_id` is required (`CodeInvalidArgument` when empty), the policy gate refuses every child credential and a non-admin user credential is owner-guarded, so foreign, unknown and unowned ids answer one identical `CodePermissionDenied`. A fundi agent (including a legacy empty kind) is answered with all three sections; a claude agent is answered with `servers` and `chosen_mcp_servers` only, because its own tools are Claude Code's (`ListClaudeTools`); a script or native agent is `CodeInvalidArgument` (`child <id> is a <kind> agent; only a fundi or claude agent has tools to list`). `tools` are every built-in tool with `name`, `description`, `bytes` (the compact definition JSON) and `active`, in the order `ListBuiltinTools` uses; `servers` are every MCP server the OWNER has, whatever the agent's chain allows: `name`, `listed` (false when its tools are unknown: no saved list and no refresh reached it), `error` (why a refresh could not list it, scrubbed), `listed_at`, `tools` (server spelling, sorted, each with `name`, `description`, `bytes` and `active`) and `active` (at least one of its tools is kept, or the whole server while its tools are unknown); `skills` are every skill the agent could have, with `name`, `description` and `active`. `chosen_tools`, `chosen_mcp_servers` and `chosen_skills` are ALWAYS present and reproduce what the agent has now, so sending them back to `SetSettings` leaves it as it is: an edit stored but not yet applied counts as chosen, an unedited agent reflects its model declaration's defaults and its `extra_args` flags, and a chain of several sets collapses to what they allow together (for a server whose tools are not known, a `<server>/<tool>` pattern is named only when every other set allows it, and what cannot be expressed is omitted, so sending the list back never widens the agent). No model is called and nothing is started or stored, apart from a `refresh` saving the tool lists it reads; `refresh` connects to each server in parallel inside a 10-second deadline and a failed refresh keeps the saved list and reports `error`. An unread owner MCP-definitions store is `CodeUnavailable` with the store's warning text: answering without the definitions would report a server set the agent does not have. An unwired lister is `CodeUnavailable` (`agent tool listing not yet wired`). An older daemon answers `CodeUnimplemented`; `rafiki settings --list-tools` reports `this daemon cannot list an agent's tools; upgrade it`. Additive: no API-level or epoch change |
| `Close` | unary · childScoped | ownerGuarded | Finalize an exited child: it leaves the live store and its `conversations.child` row is tombstoned. A live child, one still finishing exit, or one with a lifecycle operation in progress returns `not_exited`; closing is never an implicit kill. Close gives a tracked child up to two seconds to finish its exit before trying the daemon-local lifecycle claim. It does not interrupt the exit handler’s task sweep or lost-Daraja recovery handoff. When managed Claude compaction is available, direct Close can cancel an untracked, exited compaction recovery placeholder: it cancels any in-flight recovery attempt and waits, bounded, for its lifecycle claim, then rechecks that the child has not gone live. Direct Close does not request executor stop or proof; an unconfirmed remote stop is recorded in the operation, logged, and reported as an `exited_stop_unconfirmed` event, not a stop receipt or a field in the Close response. If the commit reply is lost, retry Close to finish local cleanup. First-party composed closers proceed after a Kill error with reason `exited_stop_unconfirmed` (warning, not a successful Kill); unrelated Kill failures abort. `include_descendants` closes every descendant first, deepest first, each of which must already be exited (reported in `descendant_ids`). A descendant that cannot be ended aborts before the parent is touched, so no child is orphaned; one already exited or gone is skipped. Native Task subagents are never listed as descendants: they end and close WITH their parent, which happens first and carries the same persist-before-tombstone failure rule (`invalid_argument` with reason `native_subagent` refuses Kill/Send/Resume on one; Close of a native child that is already exited is allowed). The daemon never refuses a parent for having descendants; the CLI and cockpit ask first. `scope` supersedes `include_descendants` as for `Kill`: `DESCENDANTS_ONLY` closes the descendants (each must already be exited) and leaves the target open; `EXITED_DESCENDANTS_ONLY` closes only the descendants that are exited AND have no live descendant beneath them (closing one above a live child would strand it), skips any row that went live since the daemon listed them, and never touches the target or a live row. `descendant_ids` reports what was closed. A child that carries `rafiki/close-protection` is refused with `close_protected`, whatever its status and whoever asks, before any descendant is touched when the scope covers both; clearing the label is the only way to close it. A protected DESCENDANT is skipped, not an error, and reported in `kept_descendant_ids`. A composed close that stops first must check the label before it stops anything. A native subagent still closes with its parent |
| `SetBudget` | unary · childScoped | ownerGuarded | Change one child's `max_cost` and/or `max_children`. The request is `{child_id, optional double max_cost, optional int32 max_children}`: at least one of the two is required (neither is `CodeInvalidArgument`, "set at least one of max_cost, max_children"); an absent field is left unchanged (an absent `max_cost` is not unlimited; send an explicit 0 for that); `max_cost` 0 means unlimited and `max_children` 0 means the child may not spawn; a negative value of either is `CodeInvalidArgument`. `SetBudgetResponse` echoes only the fields the request carried, each holding the value now stored. A user credential acts with operator authority on any child, with no lineage or remaining-grant check; a per-child credential gets `agent_set_budget`'s rule, a DIRECT child only, and a `max_cost` raise bounded by the caller's own remaining grant. `max_children` needs no capacity check: a cap bounds the agent's OWN spawns, so a raise is never clamped against the caller's room (a spawn applies no ancestor-room clamp either), and a raised child may grow its parent's subtree past the parent's cap. Authority is checked per call, not held as a lock: a parent agent can raise its DIRECT child's `max_children` back (for example 0 to any value) after an operator lowered it, with no bound. A `max_children` above 2147483647 is `CodeInvalidArgument`, because the stored column is a 32-bit int. Lowering `max_children` below the child's live count terminates nothing; the next spawn under it is refused `at_capacity` |
| `SetSettings` | unary · userOnly | ownerGuarded | Replace one child's executor set, secret set, provider key selection, notify policy, context warning level and/or tool selections with OPERATOR authority only: a per-child credential at any depth is refused by the policy gate, and a non-admin user credential is owner-guarded like every other `ownerGuarded` verb, so foreign, unknown and unowned ids answer one identical refusal. The request is `{child_id, optional StringList executors, optional StringList secrets, optional ProviderKeys provider_keys, optional string notify, optional string context_warning, StringList claude_mcp_servers, StringList claude_tools, StringList tools, StringList mcp_servers, StringList skills}`: at least one field is required (none is `CodeInvalidArgument`, "set at least one of executors, secrets, notify, context_warning, provider_keys, claude_mcp_servers, claude_tools, tools, mcp_servers, skills"); an absent field is left unchanged; a present-empty `secrets` list means none, not inherit. A present `provider_keys` map replaces the listed providers of the child's selection and keeps the others; it is presence-typed by the message, so an absent message leaves the selection unchanged. `executors` names machine labels or ids, or the single entry `all` (which may not be combined with other names); an empty list is refused; each entry is resolved against the owner's rows that admit this child, so a foreign, unknown, disabled, non-admitting or otherwise unreachable executor is refused; the set may not drop the child's stored home executor (the refusal names the home and says to include it); a legacy selector child (no stored set, a stored selector) is converted to an explicit set and its selector cleared. `secrets` is a pattern list (`all`, a definition name, or a glob as in `Spawn`): each entry is validated, a literal name is checked against the owner's live definitions and ancestor chain so a typo is refused at the edit, and a non-empty set is refused for an ownerless child (`CodeInvalidArgument`, "secrets require an owned agent") and for a claude child in native workspace mode (the same refusal as spawn and resume). `notify` is `""`/`all` or `result`; anything else is `CodeInvalidArgument`. `context_warning` is `"default"` to clear the setting, or a fraction of the window from 0.3 to 0.9; an empty, zero, NaN or unparsable value is `CodeInvalidArgument` and writes nothing; the response echoes `"default"` or the stored fraction; operator authority only, like the other settings. `claude_mcp_servers` and `claude_tools` are the claude child's stored selection of Claude Code's own servers and built-in tools (§"Claude's own tools"), tri-state like `secrets`: claude children only (`claude_mcp_servers applies only to claude children` / `claude_tools applies only to claude children`), validated with the spawn validation, stored in the session and through the targeted column write, and echoed. An edit of either list is refused `CodeInvalidArgument` while the child's `extra_args` carries `--tools` or `--strict-mcp-config`, naming the field and the flag (`claude_mcp_servers cannot be changed while extra_args carries --tools`), because `extra_args` is appended last and wins over the selection flags; `--mcp-config` does not refuse an edit. `tools`, `mcp_servers` and `skills` are the fundi child's stored selection of built-in tools, rafiki MCP servers and skills (§"A fundi agent's tools, MCP servers and skills"), TRI-STATE through `StringList`: absent leaves the selection unchanged, present-and-empty means none, a list is those entries, and the single entry `all` means everything (`all` may not share a list). `tools` and `skills` are refused for a kind other than fundi (`tools applies only to fundi agents` / `skills applies only to fundi agents`); `mcp_servers` is accepted for fundi and claude agents and refused for a script agent (`mcp_servers applies only to fundi and claude agents`). An edit is refused `CodeInvalidArgument` while `extra_args` carries a flag that would win at the next resume, naming the field and the flag (`tools cannot be changed while extra_args carries --tools`): `--tools` or `--no-builtin-tools` for tools, `--skills` or `--no-skills` for skills, `--mcp-servers`, `--no-mcp` or `--mcp-config` for a fundi child's mcp_servers, and `--strict-mcp-config` or `--mcp-config` for a claude child's. Entries are trimmed, deduplicated and refused when `all` shares the list; tools are canonicalized and must be built-in tool names (`no tool is named "x"`); MCP entries must pass `mcpdefs.ValidPattern` and a literal server must match a definition or central entry (`checkMCPLiterals`); skills must be qualified names the agent could have, skipped when a skill source cannot be read (`no skill is named "x"`). The selection is stored on `conversations.child` (`tool_set`, `mcp_server_set`, `skill_set`, migration 0116, NULL = never edited) through the targeted `SetChildSettings` column writer, never the full-row upsert, and echoed. On a live fundi child a change is sent to the engine as the frame `{"type":"tools"}` after the lock is released, never a steer: the engine writes the `tools` event message itself and starts no turn, and the listed tools do not change. A failed frame send returns the warning `the change is stored and applies when the agent is next resumed`. A claude child's `mcp_servers` edit rides the claude relaunch check below. An exited child only stores the edit. A relaunch warms the listing it will need BEFORE stopping the old process, so a cold listing does not hold the child down between the stop and the resume. An edit that changes nothing starts nothing. A changed claude selection on a live claude child (`claude_mcp_servers`, `claude_tools`, or its `mcp_servers` gateway list) starts a relaunch check: the stored selection is compared with the one the running process was launched with, and when they differ the child is restarted through the `/model` path (stop, exact-stop confirmation, resume) only while it is idle, with no accepted message waiting for an answer, no compaction running and no task open (a Task subagent or a background Bash command, from claude's own `system/task_started` and `system/task_notification` frames: they hold the relaunch until the last one ends, and the relaunch then waits for the follow-up turn's end (the idle transition or its `TurnEnd`), with a delayed fallback for a task that ends without one; a user frame just written whose turn has produced no assistant frame yet, or a capture in flight, also holds it); otherwise the attempt ends and the next check tries again. A message accepted during the relaunch stays in the durable inbox and is delivered once after the resume. A failed resume leaves the selection stored and the child exited and resumable, and publishes an `Error` event with code `claude_relaunch_failed` and the text `could not restart with the new tools: <reason>`; nothing retries by itself. A daemon crash between the stop and the resume is an accepted residual: the child stays exited after the restart, its session, stored selection and queued messages survive so an operator can resume it, and the parent is not told. An exited child only stores the edit. A native Task subagent has no settings of its own and is refused `CodeInvalidArgument` (change its parent). Every present field is validated first, all are stored in one write (atomic across the present fields), then the edited settings columns are persisted through targeted column writes and the child is told; a persist failure still announces the live change, then is returned as `CodeInternal` naming that the in-memory change will be lost on a daemon restart. `SetSettingsResponse` echoes only the fields the request carried, each holding the value now stored: executors as ids (or `["all"]`), secrets as patterns, `provider_keys` as the selection after the change, notify as `all` or `result`, context_warning as `"default"` or the stored fraction, `claude_mcp_servers`, `claude_tools`, `tools`, `mcp_servers` and `skills` as the stored selection. Scope is the one child: descendants keep their own executor sets, while the secret chain still narrows them at use time. Removing an executor stops no running job (the child simply cannot address it afterwards). A live child is steered with one notice per changed set, only when the stored set actually changed: one `EXECUTOR SET CHANGED` naming the added, removed and resulting executors for an executor edit, and one `SECRET SET CHANGED` naming the new patterns, never a value, for a secret edit; a notify or context warning edit sends no steer, and a tools, mcp_servers or skills edit sends no steer either (the engine writes its own `tools` event message); when the tools frame cannot reach the live fundi engine, `warnings` carries `the change is stored and applies when the agent is next resumed`. An exited child's edit is allowed and takes effect on resume without a notice. `SetSettingsResponse.warnings` (9) carries notices about the stored change: an edit stored while claude's own tasks are running (a Task subagent or a background Bash command, from claude's `system/task_started`/`task_notification` frames) returns one, `the new tools apply when claude's background tasks end (<N> running: <a> command(s), <b> subagent(s)); to apply them now, kill the agent and resume it` with only the kinds that are running; with no open task there is no warning. A running rafiki workspace job holds the relaunch too (rafiki never kills claude's running work for an edit). A successful relaunch sends the parent no exited settle and keeps a pending rate-limit auto-resume; a failed resume still reports the exit and publishes `claude_relaunch_failed`. A message sent during the relaunch stays in the durable inbox and is delivered once after the resume. There is no agent tool counterpart; `rafiki settings` and the cockpit's `e` modal are the clients |
| `Rename` | unary · userOnly | ownerGuarded | Set one live child's name and the name of every conversation linked to it (the child's own conversation, `external_ref = child_id` for a claude root thread, `child_id:<thread>` for subagent threads). `name` is trimmed and must be non-empty; an empty `child_id` or `name` is `CodeInvalidArgument`. A child that is not registered — unknown or already closed — is `CodeNotFound`. A child credential is refused by the policy gate; there is no MCP counterpart. A `name` a DIFFERENT live sibling holds is refused `CodeAlreadyExists` naming the holder (§"Child names are unique among live siblings"). Returns the stored name |
| `Notify` | unary · userOnly | exempt — the owner is resolved from the connection identity; a user targets only its own top-level agents | Deliver a third-party notification to ONE of the caller owner's live top-level agents, named by `target`; no live top-level agent by that name is `CodeNotFound`. The owner comes from the connection — never a request field — and a nil identity (the unix socket) addresses the ownerless (`owner_user_id IS NULL`) children. An identity that is NOT nil (so not the unix socket) but carries an empty user id is refused `CodeInvalidArgument` before anything is looked up — it never resolves as the ownerless namespace. An empty or whitespace-only `target` is `CodeInvalidArgument`; every other rule — `source` matching `^[a-z0-9][a-z0-9._-]{0,63}$`, `key` empty or `^[A-Za-z0-9][A-Za-z0-9._:/-]{0,127}$`, field names `^[a-zA-Z0-9_.-]{1,64}$`, values valid UTF-8 with no NUL byte and at most 4096 bytes, at most 32 fields, encoded JSON at most 16384 bytes — is the Controller's (`pkg/notify`) and is refused `CodeInvalidArgument`, never truncated. Those rules are not the whole ceiling: the RENDERED fragment (`<notification …>` element, fields JSON and closing tag) must also fit the event buffer's per-fragment cap, `RAFIKI_EVENTBUF_MAX_BYTES_PER_FRAGMENT` (default 8192). An oversize notification is `CodeInvalidArgument` naming both sizes — not a truncated frame (a notification cut before its closing tag is not one), and not `CodeUnavailable`, since a retry cannot shrink a fixed payload. The fragment is persisted (`eventbuf` source `notify:<source>`, prompt mode) BEFORE the call returns; a store failure is `CodeUnavailable` with nothing queued, so the gateway's sender retries instead of losing the event. A KILLED target still receives: Kill leaves the child's row live and its name held, so the notification is stored and stays pending until the child resumes; only closing a child drops its rows. Returns the delivered child's id. **The one procedure a `{notify}` token — `ProvenanceNotify` — may call**: it is admitted here by a branch ahead of the policy table, and every other procedure refuses it `CodePermissionDenied` at the gate. On the proxy face the answer a remote client actually sees is an HTTP `403` (`notify-scoped token may only call /rafiki.v1.Control/Notify`), because `UserTokenAuth.Middleware` runs before the gate; the gate's `CodePermissionDenied` is defence in depth behind it (see "The gate distinguishes four credential shapes") |
| `SetRouting` | unary · childScoped | ownerGuarded | Merge a routing-spec delta over one child's stored spec, effective on its next OpenRouter request (§"Route policy"). `delta` is the bracket-free spec string (`prefer=fireworks`, `sort=throughput,quant=fp8+`); the merge is delta-over-stored per key (`routing.Spec.Merge`), so a key the delta names wins and every other stored key stays. An empty `child_id` or `delta` is `CodeInvalidArgument`, as is a parse failure or a provider slug the directory does not know. Authority: a user credential may set any key and target any child; a per-child credential is bounded to its own subtree and may set only `prefer`, `sort`, `quant` and `exclude` (excluding only tightens) — it may not set or change `only=`, and may not clear an operator's `only`/`exclude`/`nodata`/`zdr` (`CodePermissionDenied`). Returns the stored canonical spec after the merge |
| `ListModels` | unary · anyCaller | exempt — read-only, non-scoped facts; no owner dimension (anyCaller) | The daemon's model rows: one per id the daemon can resolve for a kind, with source and — when the catalog knows the id — optional context window, per-token USD prices and input modalities. `kind` scopes the sources (`claude` resolves only Anthropic ids; empty means the fundi default), `provider` filters by provider. Each row also carries `created` (a `Timestamp`; unset = no catalog entry) and `expires_at` (a `Timestamp`; unset = none). For an `openai-responses-chatgpt` provider the rows are the caller's OWN login's `/models` directory (only `visibility == "list"` entries, priced through `openai/<slug>`); a caller with no owner, or an owner with no stored login, simply gets no rows for that provider and no error. A per-child credential carries its owner's user id, so it sees its owner's subscription rows: read-only facts about the same credential the child already spends at spawn, which is why this row stays `anyCaller`. This is what `rafiki models` and `--model` completion read |
| `ModelInfo` | unary · anyCaller | exempt — read-only, non-scoped facts; no owner dimension (anyCaller) | The daemon's own catalog answer for ONE model, so a client never reads the OpenRouter catalog itself. `model` is required (`CodeInvalidArgument` otherwise). Never an error for an unknown model: `known=false` is an ordinary answer, and every caller degrades by leaving the model's own defaults alone — an unconfigured catalog answers the same way |
| `ModelRoutes` | unary · anyCaller | exempt — read-only, non-scoped facts; no owner dimension (anyCaller) | Where a request for one model WOULD go under a routing spec. `model` (required) is an OpenRouter id with an optional routing bracket (`deepseek/deepseek-v4.1-flash[sort=price,quant=fp8+]`); a leading `openrouter/` is stripped. Returns the base `model`, the canonical `routing` spec string (empty when none), one `RouteEndpoint` per hosting endpoint, `stale` when the endpoint list was served from an expired cache entry, and `stats_note` when measured stats are unavailable (e.g. the scrape failed) — stats are advisory, so a scrape failure is a note, never an error. Each endpoint carries the provider display name, `slug`, `tag`, `quantization`, optional `prompt_usd_per_mtok`/`completion_usd_per_mtok` (USD per MILLION tokens; absent when the catalog reports no price — a free price is `0`), `context_length`, optional `uptime_30m`, `tools`, `eligible` with `excluded_reason` (`""`, `quant`, `not-in-only`, `exclude`, `banned`), the 1-based `rank` among eligible rows and `preferred` (a slug in the spec's `prefer`), plus the matched stats (`p50_tokens_per_sec`, `p90_tokens_per_sec`, `p50_latency` (a `Duration`, unset when no stats matched), `stats_requests`; each absent when no stats row matched). Eligible rows come first, in predicted try-order — that order is a PREDICTION of OpenRouter's fallback, not a guarantee: OpenRouter's live health-based fallback is not reproducible here. A model line whose bracket does not parse is `CodeInvalidArgument`; an unavailable endpoint catalog, or a daemon that does not route via OpenRouter (no explainer wired), is `CodeUnavailable`. Open to any caller |
| `ListExecutors` | unary · userOnly | exempt — executorAuthority scopes to the caller's rows; enroll/create stamp the owner from the connection | The executors in the daemon's pool **right now**, scoped to the caller. `kind` scopes eligibility the way ListModels' `kind` scopes sources: each row carries `id`, `machine` (the `machine` trust label), `labels`, `isolation`, `workspace_mode`, `roots`, `admits`, `enabled`, `connected`, `connected_at` and `last_seen` (Timestamps of the current connection's join time and of the row's last pool sighting — unset means not connected / never seen; the empty-kind management listing populates both, the kind-scoped rows leave both unset), `launch_kinds` and — when `kind` was given — `eligible` plus the `reason` it is not, computed by the SAME per-row reasoning a spawn attempt would produce (a hypothetical top-level spawn, which is what a human picking an executor is actually asking). The kind-scoped preview deliberately enumerates the WHOLE live pool — a foreign-owned row appears with its refusal `reason` rather than disappearing: the explanation names facts (labels, machine, admits) the row itself already displays, so hiding it buys nothing, while `eligible` never over-reports (eligible ⟺ an empty reason). Deliberately **live-only**: an offline durable executor cannot serve a fresh spawn either, so this answers exactly what `Spawn` would see, and is what `--executor` completion and the cockpit's executor picker read. The **empty-kind** branch is the full management listing (offline rows included, eligibility unevaluated), itself ownership-scoped: the anonymous unix socket and an admin user credential see every row, any other user credential sees only rows whose `owner_user_id` equals its own — durable rows and live transient session executors alike The plain listing (empty `kind`) takes `selector` and `limit` (`0` or less = 50, capped at 500), applies the limit after the owner and selector filters, and returns `total`, the match count before the limit: `total > len(rows)` means the listing was cut off. With a `kind` nothing is cut and `total` is the row count. |
| `ListTasks` | unary · childScoped | ownerGuarded (legacy selectors); explicit scopes use the caller's owner | Choose at most one selector: `ledger` (exact scope), `scope_under` (that path and its descendants), `owner_child_id`, or `conversation_id`. With no selector, only administrators and the Unix socket may list across ledgers. `child_id` filters by assignee; `status`, `include_dropped` (or `all`) and `limit` narrow the result, capped at 2000 rows. Daemons without ledger support ignore `ledger` and `scope_under`; for an admin or the Unix socket that can yield an unfiltered listing, so use a daemon that supports them before relying on these selectors. |
| `AddTasks` | unary · userOnly | ownerExempt: ledger key is the caller's own owner | Append `items` (`content`, `active_form`, `name`, `metadata`) at the root or under `parent`; returns `tasks`. |
| `UpdateTasks` | unary · userOnly | ownerExempt: ledger key is the caller's own owner | Apply `changes` (`ref`, `status`); returns changed `tasks`. |
| `DropTask` | unary · userOnly | ownerExempt: ledger key is the caller's own owner | Drop a task and its unfinished descendants with `reason`; returns dropped `tasks`. |
| `ClaimTask` | unary · userOnly | ownerExempt: ledger key is the caller's own owner | Claim a pending task as `user:<username>` (`user:local` on the Unix socket); returns `task`. |
| `ReleaseTask` | unary · userOnly | ownerExempt: ledger key is the caller's own owner | Release a task back to pending; returns `task`. |
| `SetTaskBlockedBy` | unary · userOnly | ownerExempt: ledger key is the caller's own owner | Replace the task's blockers with `blockers`; an empty list clears them. Returns `task`. |
| `SetTaskContent` | unary · userOnly | ownerExempt: ledger key is the caller's own owner | Replace only the content of an existing task by handle, name or UUID. Empty content is allowed. Returns `task` and publishes an update after commit. |
| `SetTaskName` | unary · userOnly | ownerExempt: ledger key is the caller's own owner | Set the task's name; an empty name clears it. Returns `task`. |
| `TaskFrontier` | unary · userOnly | ownerExempt: ledger key is the caller's own owner | List pending, unclaimed tasks whose blockers are complete or dropped. Optional `metadata` match and `limit` (default 100, max 2000); returns `tasks`. |
| `ListLedgers` | unary · userOnly | ownerExempt: ledger key is the caller's own owner | List the owner's ledgers, optionally `under` a path (inclusive); each `LedgerRow` carries `scope` and `counts` by status. |
| `GetRateLimitStatus` | unary · anyCaller | exempt — read-only, non-scoped facts; no owner dimension (anyCaller) | The CALLER's own latest captured Anthropic subscription rate-limit snapshot (`anthropic-ratelimit-unified-*` response headers, captured by the proxy off genuine OAuth-passthrough traffic to `api.anthropic.com` — never OpenRouter-routed traffic, and never API-token usage, which has its own separate usage endpoint). Takes no request fields; the daemon resolves identity from the authenticated connection, the same as `Spawn`'s owner attribution — there is no way to ask for another user's usage. Returns `CodeNotFound` (not an empty message) when this user has never made a passthrough call, which is the expected state for anyone who has not used `rafiki claude --passthrough-auth`. `rafiki claude --limits` and the cockpit's status-line quota readout both poll this |
| `ListSkills` | unary · userOnly | exempt — owner-layered skill store | The daemon's database-backed skill corpus (§"Skill management verbs"). Rows are the core and global layers plus the caller's OWN user rows; another owner's rows are neither listed nor addressable |
| `GetSkill` | unary · userOnly | exempt — owner-layered skill store | One skill's full row, body and supporting-file inventory included. A name that is not in effect (shadowed, or disabled) still resolves to the highest-layer row the caller can act on, with `shadowed` set, rather than pretending it does not exist |
| `DeleteSkill` | unary · userOnly | exempt — owner-layered skill store | Delete the highest-layer row a `(namespace, name)` resolves to. A core row is refused `CodeFailedPrecondition` (disable it instead) and a `repo:<name>` row is refused the same way (remove the repo — a refresh would resurrect it); `manual` and legacy `import:` rows are deletable. A successful delete pushes the corpus |
| `SetSkillEnabled` | unary · userOnly | exempt — owner-layered skill store | Flip the highest-layer row's enabled flag. A shared row (core or global) may be changed only by an admin credential or the local unix socket (`CodePermissionDenied` otherwise); a user row is its owner's. A successful write pushes the corpus |
| `ListPymodules` | unary · childScoped | exempt — the caller's owner's pymodule corpus | The caller's own saved pymodules — latest live version per name (name, repo, version, description, `created_at` (a `Timestamp`); **no code**: an inventory is not a document) plus each registered repo's cached discovery (its scripts and packages as rows: repo = the source's name, zero version/created-at, no code). The request's optional `repo` is a scope FILTER — the one place an empty value means "everything" rather than the `local` sentinel: `local` lists the blob-store rows only, a repo's name only that source's rows, an unrefreshed name an empty list. The owner is resolved server-side from the authenticated context, never a request field — a user credential reaches its own bucket, and the anonymous unix-socket caller shares the daemon's single unattributed bucket, the same owner its own children resolve to. Unwired (DB-less daemon) → `CodeUnavailable` |
| `GetPymodule` | unary · childScoped | exempt — the caller's owner's pymodule corpus | One saved pymodule's full row including source code, by name; an unknown or deleted name answers `CodeNotFound` |
| `PutPymodule` | unary · childScoped | exempt — the caller's owner's pymodule corpus | Save a pymodule (name, code, optional description) — insert-only, so an existing name gains a new version, never an overwrite. The name must be a bare Python identifier (`CodeInvalidArgument` otherwise) and a successful write pushes the owner's corpus to its executors |
| `DeletePymodule` | unary · childScoped | exempt — the caller's owner's pymodule corpus | Soft-delete every live version of one pymodule by name (`CodeNotFound` when none is live); a later Put under the same name restores it |
| `AddRepo` | unary · userOnly | exempt — per-owner repos | Register (or repoint) one of the caller's repos at `(owner, name, url, ref)` — the human `name` becomes the `repo` argument across the pymodule tool surface, so `"local"` (the blob store's reserved sentinel) and anything but 1-64 letters, digits, `_` and `-` (not starting with `-`) are refused with `CodeInvalidArgument`. The daemon writes `conversations.repos` (an upsert: an existing `(owner, name)` repoints url/ref in place — a registration is a pointer to repoint, not append-only history), writes the opt-in `refresh_interval` when one is given, then fires the FIRST refresh synchronously. A failed first refresh — or a skills namespace collision with another source — rolls the registration back to exactly what it was before the call; any OTHER skill error is reported in `skill_errors` and the registration is kept. A skill error writes NO skill rows: the source's previously stored set (if it had one) stays live, while the resolved `commit` is still recorded, so the next refresh of the same commit tries the skills half again |
| `ListRepos` | unary · userOnly | exempt — per-owner repos | The caller's own registered repos, owner-scoped exactly as `ListPymodules`. Each `RepoRow` carries `name`, `url`, `ref`, `commit` (the commit the last successful refresh resolved `ref` to; empty = never resolved), `refresh_interval` (absent/zero = on demand), `resolved_at` (a `Timestamp`; unset = never), `skills` (rows the source currently owns for the caller's owner) and `scripts` (the source's cached discovery count — a cache read, so zero until this daemon has refreshed it) |
| `RefreshRepo` | unary · userOnly | exempt — per-owner repos | Fan a re-pull of ONE named source out to every LIVE executor the caller owns whose `Describe` reports `repo_sync`, in parallel. The ref is resolved to a commit SHA ONCE, through one eligible executor (`ResolveRepoRef`), and that SHA is fanned out; each executor fetches it, checks it out as its own per-commit worktree, re-runs discovery and completes that commit's shared venv, and only then moves `current` onto it. The daemon caches the LAST response as the source's inventory snapshot (an executor that fails contributes nothing and leaves any prior snapshot in place; only when every responder fails — or none is eligible — does the call error). Executors disagreeing on the discovered names are logged, not reconciled. The response carries `name` echoing the refreshed source, `commit`, `unchanged` (the commit equalled the stored one), the discovered `scripts`/`packages` (name + description), the venv's `venv_ready`/`venv_error`, `skills` (how many were stored) and `skill_errors` (the skills half's failure, never the refresh's). **Any skill error stores nothing**: `skills` is 0, the source's previously stored skill set stays live rather than being replaced by a partial or broken discovery, and the resolved commit and `resolved_at` still advance — so the next refresh of that same commit retries the skills half. A failed venv build is reported, not an error — the refresh itself succeeded. The resolved commit and timestamp are recorded even when unchanged, because `resolved_at` anchors the schedule's next fire |
| `SetRepo` | unary · userOnly | exempt — per-owner repos | Change a registration's `ref` and/or `refresh_interval` in place. Both are optional and independent: an absent field leaves that half exactly as it was, while a PRESENT zero interval means on demand (which is why the field is `optional`). Naming neither half is refused by the CLI; the verb itself applies whichever fields are present. It does NOT refresh: a repoint takes effect on the next refresh, and the stored commit keeps describing the previous ref until then. A positive interval below one minute is `CodeInvalidArgument`. Re-arms (or disarms) the source's timer and returns the updated `RepoRow` |
| `RemoveRepo` | unary · userOnly | exempt — per-owner repos | Delete one of the caller's repo registrations outright (`CodeNotFound` when none is registered). Its `repo:<name>` skill rows go FIRST (the source marker is the only handle on them), then the registration, then the cached inventory, and the source's timer is disarmed; the corpus is pushed only when rows were actually dropped. Executors are never told — there is no prune model for repos; a source's own history is its versioning, and its cached checkouts age out on their own |
| `ListPresets` | unary · anyCaller | exempt — read-only, non-scoped facts; no owner dimension (anyCaller) | The caller's own agent presets — the latest live row per name, names optionally narrowed to a `prefix` (e.g. `"default:"` for one group). Owner-scoped like `ListPymodules` (§2.3 Presets) |
| `GetPreset` | unary · anyCaller | exempt — read-only, non-scoped facts; no owner dimension (anyCaller) | One preset: the latest live version's row by default, every version live and deleted with `history`; `CodeNotFound` when no version exists |
| `PutPreset` | unary · childScoped | exempt — presets resolve against the connection's owner | Save a new version of a preset — insert-only, never an overwrite. The name must be `<name>` or `<group>:<role>` and the spec must validate (kind, thinking level off|low|medium|high|xhigh, budgets >= 0, known tool names, label keys mirroring the spawn path's rules — `[A-Za-z0-9_./-]` only, never `owner` or a `rafiki/`/`fundi/` key); a user credential, or the per-child secret of a TOP-LEVEL child (stamped as the writer); a parented child is refused `CodePermissionDenied` (`connectPresets.authoringChild`) and every other child shape by the provenance gate ("Who may call what") |
| `DeletePreset` | unary · childScoped | exempt — presets resolve against the connection's owner | Stamp `deleted_at` on every live version of one preset's name — the only mutation a preset row ever undergoes; the history keeps the rows. Admitted like `PutPreset` |
| `Recall` | unary · ownerScoped | exempt: recallOwner binds the caller's owner's non-admin identity | Hybrid search (BM25 + vector, RRF-fused) over memories, conversation summaries and windows. `meta_json` accepts a JSON object for memory metadata containment; empty or JSON null means no metadata filter, arrays and scalars are `CodeInvalidArgument`. `query` is required (`CodeInvalidArgument` otherwise); `sources` filters to some of `memory`/`summary`/`window` (empty = all three, an unknown name `CodeInvalidArgument`); `under` is an ltree path prefix for memories, `repo` a basename filter for conversation sources; `since`/`until` are `Timestamp`s bounding hit activity (**unset or the epoch = unbounded**); `limit` 0 means the default (10), clamped to 50. Hits carry `id` (`m:`/`s:`/`w:`-prefixed: the key `RecallContext` expands), `source`, `snippet`, `when` (a `Timestamp`), conversation identity/repo/kind, ordinal span, full memory path, summary title and the fused `score`. **A database without `pg_textsearch` cannot search**: it answers `CodeUnavailable` (`recall.ErrSearchUnavailable`, "recall search needs the pg_textsearch extension, which this database does not have") before the store is reached, the same way the in-process `recall` tool does |
| `RecallContext` | unary · ownerScoped | exempt: recallOwner binds the caller's owner's non-admin identity | Expand one hit id: a window (`w:`) renders its message span plus `before`/`after` neighbouring messages (the wire takes 0 as "the window's own span"; the 3-each default is the fundi `recall_context` tool's substitution, not this verb's); a summary (`s:`) renders title + summary with its conversation header; a memory (`m:`) renders its live body, not proposed text. An exact project identity anchor (`projects.<slug>.identity`) appears by ID only to its named human owner; foreign and hidden IDs look absent. Only a child credential refreshes its read timestamp when the row has no pending proposal and the timestamp is unset or older than an hour. `max_chars` caps the text with **0 = uncapped** (the 8000 default is likewise the tool's substitution). An empty `id` is `CodeInvalidArgument`; a well-formed but unknown id is `CodeNotFound`; a malformed one (no `m:`/`s:`/`w:` prefix) falls through to `CodeInternal`. Not gated on the recall extension, unlike `Recall`: it expands an id the caller already holds, so it answers normally where search is off |
| `GetMemory` | unary · ownerScoped | exempt: recallOwner binds the caller's owner's non-admin identity | One of the CALLER'S own memories by its full `path`, body and meta included. For an agent reading an instruction key, staged text replaces the live body in this view, and a staged deletion looks absent. Named humans see the live view; agent access to an identity anchor by key is `PermissionDenied`. Does not refresh the stored read timestamp. Memories are always owner-scoped to the caller's own user id; an admin gets no one else's |
| `MemoryTree` | unary · ownerScoped | exempt: recallOwner binds the caller's owner's non-admin identity | Owner-scoped memories under `path`, to `depth` (0 = unlimited). Opt in to bounded paging with `limit`; requests without paging or filters retain the full listing. Does not refresh read timestamps. See [Memory tree pages](#memory-tree-pages). `omit_body` returns at most the first 120 characters of the first line, with `size` still reporting full body bytes. Bare `child` and legacy child paths are accepted as prefixes; the agent tool always uses previews and caps its outline at 20,000 characters, retaining whole lines and reporting the exact omitted count |
| `RenderMemory` | unary · userOnly | exempt: snapshot uses the caller's own user ID | Render a top-level memory block from caller-supplied project facts without accessing the caller's filesystem. See [Memory block rendering](#memory-block-rendering). |
| `WatchTree` | server stream · ownerScoped | exempt: streams only the caller's owner's own tree | Live `TreeChange` messages for `prefix` and its descendants, or the whole owner tree if empty. Requires an owner; accepts syntactically valid legacy prefixes including bare `child`. The daemon admits a complete matching visible lifecycle batch into the subscriber's 256-event buffer or disconnects with `ResourceExhausted`; resnapshot before relying on the view. A change with `op` `proposal` says that the pending proposal of the memory at `path` was made, replaced or decided; it carries no text, only the owner's own streams get it (never a child credential's), and the client reads `ListPendingMemories`. The stream is live and daemon-local, with no replay. After successful subscription the server flushes `Rafiki-Watch-Ready: 1` even if there are no changes. A refused subscription lacks this header; HTTP 200 and a streaming content type alone do not establish readiness. The header is optional for compatibility with older daemons. |
| `PutMemory` | unary · ownerScoped | exempt: recallOwner binds the caller's owner's non-admin identity | Save or replace a memory at its full `path` under the caller's own user id, even for an admin. An invalid key or empty owner returns `CodeInvalidArgument`. The body is capped at 16 KiB (16,384 bytes); use `meta.ref` to point to a larger document. `meta_json` must be a JSON object; empty input or JSON null is treated as `{}`. A put replaces the live row in place, sets `valid_until` (omission clears it), and refreshes verification. Omit both preconditions for an unconditional put. `expect_version: 0` requires absence (`CodeAlreadyExists` if live); a positive version must match (`CodeFailedPrecondition` otherwise). An optional `expect_memory_id` must be a UUID from the fetched row (`CodeInvalidArgument` if empty or malformed). The ID and version are checked under the same row lock. A missing or different ID returns `CodeFailedPrecondition`, even if the version would match. An identical put does not change the version or update timestamp. Instruction puts with empty text or expiry, or an agent metadata change, return `InvalidArgument`; agent writes to identity anchors return `PermissionDenied`. |
| `PutMemoryGuarded` | unary · ownerScoped | exempt: same owner binding as `PutMemory` | Reuses `PutMemoryRequest` and `PutMemoryResponse`. Requires `expect_version`. Explicit zero with no `expect_memory_id` creates atomically or returns `AlreadyExists`. A positive version must match, as must the row UUID if supplied, under the same row lock; otherwise the write returns `FailedPrecondition`. Version-only CAS cannot detect a replacement at the same version. A missing version or invalid guard returns `InvalidArgument`. |
| `DeleteMemory` | unary · ownerScoped | exempt: recallOwner binds the caller's owner's non-admin identity | Tombstone (`deleted_at`) one of the caller's memories at its full `path`; an agent deleting a published instruction stages the deletion instead. An existing proposal locks the key. An absent key returns `CodeNotFound`. Never a hard delete |
| `EditMemory` | unary · ownerScoped | exempt: recallOwner binds the caller's owner's non-admin identity | Atomically replace one non-empty, unique exact substring at an existing key (`CodeNotFound` if absent). Empty match, missing match, ambiguous match, no-op and oversized results answer `CodeInvalidArgument`. |
| `AppendMemory` | unary · ownerScoped | exempt: recallOwner binds the caller's owner's non-admin identity | Append text, separating it with a newline when the existing body does not end in one, or create the entry if absent. Write-path validation applies when creating an absent key. |
| `VerifyMemory` | unary · ownerScoped | exempt: recallOwner binds the caller's owner's non-admin identity | Refresh `verified_at` only, without changing body, version, update time or writer (`CodeNotFound` if absent). Verifying an instruction is not a proposal; an existing proposal blocks verification atomically with `memory_pending_locked`. |
| `MemoryPaths` | unary · ownerScoped | exempt: recallOwner binds the caller's owner's non-admin identity | List nodes strictly below `prefix` (empty = owner root), with subtree aggregates. Use `depth` to limit levels (0 = unlimited), or opt into immediate child nodes and paging. See [Memory path pages](#memory-path-pages). |
| `MoveMemory` | unary · ownerScoped | exempt: recallOwner binds the caller's owner's non-admin identity | Atomically copy the source to an unused destination and tombstone it. Optional `expect_source_id` is a UUID checked against the locked live source; a different or missing source returns `CodeFailedPrecondition` without moving anything. A malformed or empty supplied ID and invalid destinations return `CodeInvalidArgument`. Without the guard, a missing source returns `CodeNotFound`. An occupied destination returns `CodeAlreadyExists`. |
| `CopyMemory` | unary · ownerScoped | exempt: recallOwner binds the caller's owner's non-admin identity | Copy the source to an unused destination, leaving the source intact. A missing source is `CodeNotFound`, an invalid destination is `CodeInvalidArgument`, and an occupied destination is `CodeAlreadyExists`. |
| `DeleteMemoryTree` | unary · ownerScoped | exempt: recallOwner binds the caller's owner's non-admin identity | Child credentials receive `PermissionDenied`; the coarse owner-scoped policy is not a grant to delete a tree. Requires a non-empty valid `path` and explicit nonnegative `expect_count` (zero allowed); otherwise `CodeInvalidArgument`. In one transaction, select and lock the caller's live (not tombstoned) rows at or below the path. On a count match, tombstone exactly those rows by ID and return `deleted`. Concurrent inserts outside the selection are not counted or removed. If count comparison finds a mismatch, or a selected row is removed during lock acquisition for a named-human request, `deleted` is zero and `actual_count` is present, even when zero; this is a normal RPC response and does not alter any rows. A non-human request whose locked selection shrinks is refused without a rechecked count. An over-cap non-human caller is refused before count comparison and receives no `actual_count`. Successful zero deletion has no `actual_count`. The mismatch count is `int64` to represent live counts above the `int32` confirmation range. Guarded same-owner writes serialize on the owner namespace lock. See [Bulk delete admission](#bulk-delete-admission). The count is not a revision token: it cannot detect a same-count change committed before the operation. |
| `DeleteMemories` | unary · ownerScoped | exempt: recallOwner binds the caller's owner's non-admin identity | Tombstone the caller's live entries among the supplied IDs and return the number removed. With the lifecycle adapter, missing (including already deleted), malformed, or foreign IDs refuse the entire batch even for a named human. Agents receive the same refusal for protected IDs. See [Bulk delete admission](#bulk-delete-admission) for caps and lift. |
| `ListPendingMemories` | unary · namedUser | exempt: strict named owner in handler | Page that owner's pending proposals, with both exact bodies and the proof needed to decide. |
| `ApproveMemory` / `RejectMemory` | unary · namedUser | exempt: strict named owner in handler | Approve or reject one exact proposal. A stale proof must be refreshed and confirmed again, not retried. |
| `PutProjectIdentity` | unary · namedUser | exempt: strict named owner in handler | Replace both mapping lists for a project, including clearing either list. |
| `ListMemoryTrash` / `RestoreMemory` | unary · namedUser | exempt: strict named owner in handler | Page stamped tombstones; restore one or an atomic selection without overwriting. |
| `MoveMemoryTree` | unary · ownerScoped | exempt: handler requires the named human on Control; top-level agent operations use the daemon's MCP ingress | Rename a subtree or undo a recorded batch. |
| `RecallBackfill` | unary · userOnly | exempt — recall owner binding | Arm summarization of conversations whose last activity predates `summaries_enabled_at`: `since` (a `Timestamp`) sets the cut-over (**unset = from the beginning**, unlike `Recall`'s unset = unbounded), `max_cost_usd` is the spend ceiling after which backfill auto-disarms. An out-of-range `since` is `CodeInvalidArgument`. A non-admin caller is refused with `CodePermissionDenied`; a non-positive `max_cost_usd` is refused with `CodeInvalidArgument` (`connectapi.ErrNoBackfillBudget` — a zero-value request can never arm an all-history, budgetless backfill). A database without `pg_textsearch` has no indexer to consume an armed backfill, so it answers `CodeUnavailable` (`recall.ErrSearchUnavailable`) rather than reporting success for an arming nothing will run — AFTER the authority and budget checks, so a non-admin still reads `CodePermissionDenied` and a zero budget `CodeInvalidArgument` on every database |
| `RecallStatus` | unary · userOnly | exempt — recall owner binding | The recall index's state: conversation/window/summary/memory counts, unembedded windows and pending summaries, cumulative summary cost, `backfill_since` (a `Timestamp`; unset when backfill is off), its budget and spend, and the configured embedding and summary models |
| `ConversationSearch` | unary · childScoped | exempt — conversation verbs are owner-scoped by scopeFor to insights.ScopeOwner for a non-admin user | Query the conversation corpus. The request carries caller-chosen FILTERS (since/until `Timestamp`s bounding turn activity — unset or the epoch means unbounded, owner, persona, source, model, status, path, min_tokens, text, limit) — never a scope: the daemon derives scope server-side from the authenticated credential (`IsUserCredential` → the user's own rows, `IsAdmin` → all, a per-child credential → its OWNER's whole conversation corpus when its lineage has an owner — its own conversations, its subtree's and other agents' alike, and a child of an admin reads that admin's own conversations, never the daemon's — else its own subtree, anything else `CodePermissionDenied`) and ANDs it on top, so an `owner` filter can only ever narrow, never widen. An out-of-range `since`/`until` is `CodeInvalidArgument`. `limit` 0 means the default (50) and is clamped to 500. Each row carries id/name/owner/persona/source/model/status/driven_by, `created_at`, turn and token aggregates, cache-hit ratio, total USD and the first user message snippet, plus `closed_at` (a `Timestamp`; unset = the conversation is not closed, never a zero Timestamp). A child credential's conversation reads cover that whole corpus; its SPEND still covers ALL its descendants including closed ones |
| `ListConversations` | unary · childScoped | exempt: conversation verbs are owner-scoped by scopeFor to insights.ScopeOwner for a non-admin user | Browse conversations by tree level: metadata only, never content, and open, exited and closed alike (§"Browsing conversations" below). Rows are the members of the visible set whose `parent_conversation_id` equals the request's `parent_conversation_id` (empty means top level), ordered by the sort and paged by an opaque keyset cursor |
| `ConversationExport` | unary · childScoped | exempt — conversation verbs are owner-scoped by scopeFor to insights.ScopeOwner for a non-admin user | One conversation's decomposed transcript: header identity plus ordered turns (role, verbatim content-block JSON, skills invoked, per-turn tokens/`latency` (a `Duration`, unset when not reported)/model/prefix hash) and the recovered available-skills catalog. Scope is derived exactly as `ConversationSearch`. `conversation_id` may also be a child id (`c_…`): the daemon resolves it to the child's main-thread conversation by `external_ref` (the proxy keys a child's captured turns on its id — claude children have no `conversation_id` link and their session id is claude's own, never a conversation uuid). A child id with no captured conversation yet, or outside the caller's scope, returns `CodeNotFound` with a message saying to retry once the child's first model request is captured. A conversation that does not exist OR is outside the caller's scope returns `CodeNotFound` — the two are deliberately indistinguishable, because "you may not read X" would confirm X exists |
| `ConversationQuery` | unary · childScoped | exempt — conversation verbs are owner-scoped by scopeFor to insights.ScopeOwner for a non-admin user | Run one named catalogue query (`tools`, `skills`, `classes`, `models`, `sizes`, `coverage`, `spend`) over the conversation corpus. The request carries caller-chosen FILTERS (since/until `Timestamp`s — unset or the epoch means unbounded, owner, persona, source, model, path) — never a scope: the daemon derives scope server-side from the authenticated credential exactly as `ConversationSearch`, so an `owner` filter can only ever narrow, never widen. Time filters are per query: tools and skills filter message time, models filters turn time, classes and sizes filter turn activity, coverage filters conversation creation week, spend filters turn time. The `tools` rows group tool names CASE-INSENSITIVELY — each row is displayed under the spelling that carried the most calls (ties: the sort-first spelling) — sort by calls descending, and count `conversations` as DISTINCT conversations over the whole merged group, never a sum of per-spelling counts. The response carries the query's declared schema — typed `QueryColumn`s (name/kind/format, where `format` is a display-only hint) and rows of oneof-typed `QueryValue` cells (`str_value`/`int_value`/`float_value`), so ints and floats decode as numbers, never strings. An unknown query name OR a query whose admission class refuses the caller's derived scope returns `CodeNotFound` — the same fold as `ConversationExport` |
| `ConversationReview` | unary · userOnly | exempt — conversation verbs are owner-scoped by scopeFor to insights.ScopeOwner for a non-admin user | Enqueue a detector/rank pass over one or more conversations. Every config field (stage, model, profile, budget_usd, min_turns, force) is OPTIONAL and resolves request field > `RAFIKI_REVIEW_*` daemon env > the named analyzer profile's own defaults — the request and env tiers are resolved at accept time, the profile tier (detector model, population filters, compact policy) lazily inside the worker. The response carries one status per in-scope requested conversation_id — `ENQUEUED`, `ALREADY_RUNNING`, or `QUEUE_FULL` — never an analysis id or run state; read the outcome back through `ConversationFindings`' `analyses` rows, which are inserted at completion only, so an in-flight review reads as absent. Never blocks on an LLM call: accepted jobs enter a bounded in-memory queue (capacity 8) drained by a single worker goroutine, and a full queue answers `QUEUE_FULL` without leaving the id marked in-flight. Scope is derived exactly as `ConversationSearch`. A requested id may be spelled as a conversation UUID or as a child id (`c_…` — the client's own `Resolve` produces child ids, so that is what `rafiki` sends); a child id is matched through the authoritative `conversations.child` mapping and canonicalized to its conversation UUID — the value the job and the single-flight guard key on, so two spellings of one conversation collide rather than run twice — and an id matching neither spelling is dropped from the response silently with no error, the same fold as `ConversationExport`. A batch is N independent per-conversation calls — no shared budget, no shared queue slot — and exactly one job per conversation runs at a time, enforced by an in-memory, per-daemon guard taken at accept and released when the job completes: a duplicate request for a conversation already queued or running gets `ALREADY_RUNNING` rather than a second job. `min_turns` gates at DEQUEUE, not at accept, so a below-threshold job is skipped silently |
| `ConversationFindings` | unary · userOnly | exempt — conversation verbs are owner-scoped by scopeFor to insights.ScopeOwner for a non-admin user | The review read: detected findings (axis/skill/status filters, status defaults to `open`) plus recent analysis run rows (model, profile, status `ok|failed`, error, tokens, cost_usd, created_at), both scoped exactly as `ConversationSearch`. The analysis rows are where an enqueued review's outcome becomes visible over the wire. Filter ids may be a conversation UUID or a child id (`c_…`, matched through `conversations.child`); an id matching neither spelling contributes no row and no error, the same not-found-shaped scope miss as `ConversationExport`. `limit` 0 or negative means 50 and anything above 500 clamps to 500 (server-side, the same convention as `ConversationSearch`). Findings sort most-impactful first (`expected_savings_tokens` DESC), analyses most recent first. Finding triage (`dismiss`/`action`) is deliberately NOT on this plane — it stays a direct-DB write |
| `DarajaLaunch` | unary · userOnly | exempt — daraja children carry no childstore row or owner; cross-user daraja isolation is a documented gap (out of scope) | Launches a claude child via daraja on a matching executor. Selects an executor that admits the request's label selector AND declares "claude" in its `LaunchKinds`, calls `AdminService.Launch` on that executor with a one-shot ticket, then waits for the daraja's reverse dial into the pool. A match yielding zero candidates returns `explanation` with per-candidate refusal reasons. Response carries `child_id`, `pid`, `pgid`, and `connected_at` (a `Timestamp`). Requires a configured executor pool and daraja connect address (**`RAFIKI_CONTROL_LISTEN` must be set**; Unix socket paths are refused because remote executors cannot reach daemon-local sockets). |
| `DarajaSend` | unary · userOnly | exempt — daraja children carry no childstore row or owner; cross-user daraja isolation is a documented gap (out of scope) | Writes bytes to a live child's stdin via the connected daraja. Unary rather than bidi because the HTTP/1.1 remote plane cannot carry the bidirectional Relay stream. Returns `acknowledged=true` on success; the child id must name a currently-connected daraja. |
| `DarajaWatch` | server-streaming · userOnly | exempt — daraja children carry no childstore row or owner; cross-user daraja isolation is a documented gap (out of scope) | Streams stdout and lifecycle markers (ProcessRestarted, ProcessExited) from a connected daraja. Server-streaming only — client sends no messages during the watch. The stream follows the child until disconnect or context cancellation. Lifecycle events let callers distinguish process-boundary resets from ordinary output. LIVE-ONLY: this admin surface never consumes the replay belt — belt consumption is pump-only (the child's own runner via `Pool.Watch`); an admin watch attaching while the belt holds events, even inside the pump's re-Watch backoff, sees none of them and leaves the belt for the pump, so it cannot re-strand a finished script. What the admin misses while unsubscribed is dropped for it. With no live connection the watch fails rather than serving the belt. |
| `ListProviderBans` | unary · anyCaller | exempt — read-only, non-scoped facts; no owner dimension (anyCaller) | Every live exclusion of an OpenRouter provider from routing: operator bans (`reason` `operator`, `model_line` `*` = every model line) and the provider guard's own ejections (`reason` `no_cache`, `unavailable`, `output_cap`, `tool_corrupt` or `degenerate`, one model line). `expires_at` (a `Timestamp`) is ABSENT for a ban that lasts until lifted; `persistent` is false when the daemon has no ejection log, meaning bans are lost on restart. Open to any caller (§"Provider bans") |
| `BanProvider` | unary · userOnly | exempt — daemon-wide operator settings; admin-gating management verbs is out of scope | Ban one provider from every model line, effective on the next OpenRouter request on both the proxy face and fundi children. `provider` may be a slug or a display name; the daemon resolves it through OpenRouter's provider directory (`/api/v1/providers`) and refuses a name the directory does not list (`CodeInvalidArgument`) — OpenRouter silently ignores an unknown slug. With the directory unreachable the slug is guessed (lowercased, spaces to dashes) and the ban accepted. `duration` (a `Duration`) is optional: absent = until lifted, present must be > 0 (`CodeInvalidArgument` otherwise). Re-banning replaces expiry and note. Admin user credential or the anonymous unix socket only; anything else `CodePermissionDenied` |
| `UnbanProvider` | unary · userOnly | exempt — daemon-wide operator settings; admin-gating management verbs is out of scope | Lift an operator ban (`CodeNotFound` when none is live). `provider` matches the stored ban exactly first, then as its resolved slug, so a ban stored under a slug OpenRouter never had can still be lifted by that name. Does not clear the cache guard's own ejections of that provider. Same authority rule as `BanProvider` |
| `ListRoutes` | unary · anyCaller | exempt — read-only, non-scoped facts; no owner dimension (anyCaller) | Every live routing-policy row (§"Route policy"): the model line, its routing spec (`routing.ParseSpec`'s grammar, e.g. `sort=price,quant=fp8+`) and `created_at` (a `Timestamp`). Open to any caller — routing defaults name providers, not users |
| `SetRoute` | unary · userOnly | exempt — daemon-wide operator settings; admin-gating management verbs is out of scope | Write (or replace) the routing spec for `model_line` (`"*"` is the global line): the row is appended to `openrouter.route_policy` and the daemon's in-memory resolver reloads from `Active` immediately, so the next request routes by it — no restart. `model_line` is required and `spec` must parse with `routing.ParseSpec` (the empty string is the zero spec) — otherwise `CodeInvalidArgument`, carrying the parser's message. Returns the row as stored |
| `DeleteRoute` | unary · userOnly | exempt — daemon-wide operator settings; admin-gating management verbs is out of scope | Tombstone the live routing-policy row for `model_line` (`CodeNotFound` when none is live — a tombstone is itself the newest row, so a second delete is also `CodeNotFound`). The resolver reloads immediately |
| `ListModelAliases` | unary · anyCaller | exempt — model aliases resolve against the connection's owner | The connection owner's model aliases: slash-free `name` → `target` (`provider/id`, optionally with a `[routing spec]`), ordered by name, each with `created_at`/`updated_at` (`Timestamp`s). Open to any caller, a child included — the child reads its OWNER's aliases, resolved from the credential, never from a request field (§"Model aliases") |
| `PutModelAlias` | unary · userOnly | exempt — model aliases resolve against the connection's owner | Create or replace one alias of the connection's owner: `name` must match `^[a-z0-9][a-z0-9._-]*$` (no `/`, no `[`, ≤64 bytes) and `target` must parse with `routing.ParseModel` with a `/` in its base — so a target can never chain to another alias. A replace keeps `created_at` and moves `updated_at`. Empty `name`/`target` is `CodeInvalidArgument`; a user credential (or the anonymous unix socket) only — every child credential is refused `CodePermissionDenied` by the policy table AND again by the adapter (`connectapi.ErrModelAliasAuthoring`) |
| `DeleteModelAlias` | unary · userOnly | exempt — model aliases resolve against the connection's owner | Remove one of the connection owner's aliases by `name` (`CodeNotFound` when it has none). Same authority rule as `PutModelAlias` |
| `Report` | unary · childScoped | exempt — identity-position verbs: a user credential names no child and the handler refuses by construction | Publishes one progress report from the CALLER to the CALLER'S OWN PARENT's event buffer, where it coalesces and defers exactly like a subagent settle (`scriptEventSource` — five reports between the parent's turns cost one injected frame, not five). Any child credential may call it, not only a script: an LLM child reaches it through its `agent_report` tool. A `progress` report is keyed on the caller's own id, so it REPLACES the caller's previous undelivered progress note (last write wins), while every other kind accumulates. A top-level child has no parent to push to, so its report is appended to its OWN durable event log instead as a `script_report` event. A top-level NON-SCRIPT child's `question` is REFUSED `CodeInvalidArgument` before that event is published, naming `question_create` when the child is asking-capable and "state the question in your reply" when it is not (an ownerless agent has no question tools): a question is a record now, not a stored note. A parented child's `question` still goes to its parent, and a top-level SCRIPT's keeps its event-only behaviour (a script has no turns and no question tools). `kind` is the caller's discriminator (required, ≤64 bytes, no control characters — it is rendered verbatim inside the injected frame) and `data_json` the payload, required to parse as a complete JSON value — after trimming surrounding whitespace; the trimmed value is what is stored — and capped at 4 KiB (`connectapi.MaxReportDataBytes`); oversized or malformed data is refused with `CodeInvalidArgument`, never truncated. The caller's position is resolved from its credential, never from a request field — the request carries no address to authorize against |
| `Receive` | server-streaming · childScoped | exempt — identity-position verbs: a user credential names no child and the handler refuses by construction | The calling script child's inbox, streamed: everything addressed to it from now on arrives as a `ScriptMessage.Text` (text, `PROMPT`/`STEER` mode, the durable inbox row id on `message_ids` (one row per message today; the field is repeated so a future batching change needs no wire change), attachments), and the lifecycle news a script must react to arrives as the `Stop` variant — an inbox abort row ("abort requested"), the child entering `shutting_down` ("stopping"), or its exit ("child exited"); each stop ENDS the stream, and the text rows ahead of an abort row in the same pulled batch are delivered before its stop (work first, stop last; rows behind it are discarded). Delivery is at-most-once, in the same family as the claude children's contract but slightly weaker: a claude child's failed frame write leaves its rows pending for the idle-drain retry, while a stream that dies between pull and wire has nothing left to retry, because the rows were consumed at the pull — the stream does retain and deliver every row of a batch it has pulled, and the per-child lock still means a row is never handed to two consumers. `child_id` in the request is a SELF-CHECK, not an address: empty means the caller's own inbox, and anything else must equal the caller's own id (`CodePermissionDenied` — this is the one childScoped verb whose check is identity, not subtree, so it cannot go through `ChildScope.Authorize`, which refuses the caller's own id) |
| `SetResult` | unary · childScoped | exempt — identity-position verbs: a user credential names no child and the handler refuses by construction | Stores the calling child's structured final result — any child credential, script or LLM (an LLM child reaches it through its `agent_result` tool): verbatim JSON, required to parse as a complete JSON value — after trimming surrounding whitespace; the trimmed value is what is stored — and capped at 4 KiB (`connectapi.MaxResultBytes`), refused with `CodeInvalidArgument` otherwise. Last write wins: every call replaces the stored value (`conversations.child.result`, migration 0039 — nullable TEXT so the bytes the caller wrote are the bytes every reader gets), and the value present when the child settles rides the settle fragment injected into the parent's event buffer and `GetChild`'s `ChildSummary.result`. A child with NO parent has nobody to settle to, so `SetResult` also publishes the same JSON to the child's own durable event log as a `script_report` event of kind `result` (`protocol.ResultKind`): clients (the TUI, API consumers) surface it as the agent's result — live and on a cursor replay — and `ChildSummary.result` is its stored copy. A parented child's result is not published there; the settle fragment is its one delivery. For a NON-SCRIPT child the stored result is per turn: when its next turn starts the turn transition clears it, so a result from an earlier turn never rides a later settle fragment; a script child's result is the work product of its whole run and is never cleared this way. Self-only: the caller's own row, resolved from the credential |
| `ListQuestions` | unary · namedUserOrChildToken | exempt: question rows are owner-scoped in the store, and the handler binds the caller's owner | The operator's question queue: questions ordered by `created_at` then `id`, paged by an opaque `next_page_token`. Filters are `state` (`open`/`answered`/`withdrawn`, empty = every state), `turn` (`operator` = waiting on the operator, `asker` = waiting on the agent), `ledger`, `group_id`, `asked_by` and `since` (a `Timestamp`); an unrecognised `state` or `turn` is `CodeInvalidArgument`. A named user reads its own corpus; an asking-capable child reads its owner's, with no `asked_by` filter unless it asks for one. See "Operator questions" |
| `GetQuestion` | unary · namedUserOrChildToken | exempt: question rows are owner-scoped in the store, and the handler binds the caller's owner | One question as it now stands, with its whole thread in `seq` order: the authoritative decision. An unknown, foreign or someone-else's-as-asker id all answer the same `CodeNotFound` |
| `CreateQuestion` | unary · namedUserOrChildToken | exempt: question rows are owner-scoped in the store, and the handler binds the caller's owner | Ask the operator a question: `ledger` (defaults to the asker's own agent ledger, the way `task_add` defaults), `title`, `body`, `options` (at most 10, keys unique and `^[a-z0-9]{1,8}$`, empty = free text), `recommended` + `reason`, and `group_id` (join a round) or `new_group` (mint one). `asked_by` is the calling child, resolved from the credential, never a field. A named user is refused `CodePermissionDenied` here: only an agent asks. A secret value in any stored field is refused before anything is written |
| `UpdateQuestion` | unary · namedUserOrChildToken | exempt: question rows are owner-scoped in the store, and the handler binds the caller's owner | Rewrite an open question the caller asked, whole rather than patched: `title`, `body`, `options`, `recommended`, `reason` are the question as it should now read, so an omitted option or recommendation is CLEARED. `expect_rev` is the revision the caller saw; a mismatch is `CodeFailedPrecondition` and nothing is written. An edit bumps `rev` and every edit is a thread event. A named user is refused here too |
| `WithdrawQuestion` | unary · namedUserOrChildToken | exempt: question rows are owner-scoped in the store, and the handler binds the caller's owner | Close an open question without an answer (`expect_rev` as for an update; `CodeFailedPrecondition` when it is final). The operator's withdrawal is delivered to the asker; the asker's own is not (it already knows). A closed asker's withdrawal commits with no delivery |
| `ReplyQuestion` | unary · namedUserOrChildToken | exempt: question rows are owner-scoped in the store, and the handler binds the caller's owner | Append to a question's thread at `rev`. An OPERATOR reply does not bump `rev`; an ASKER reply does, because a reply can correct the question and an answer begun on the old revision must be refused so the operator rereads. Replies stay allowed on a final question: they are delivered and shown, and change neither the decision nor any turn |
| `AnswerQuestion` | unary · namedUser | exempt: question rows are owner-scoped in the store, and the handler binds the caller's owner | The operator's final decision, at `rev`: `key` (an existing option) and/or `text`, at least one non-empty. A stale revision is `CodeFailedPrecondition`. One transaction writes the event, the question's new state and the asker's inbox row (`delivered_seq` advances with it), so a crash leaves neither half. A child credential can never answer |
| `AnswerGroup` | unary · namedUser | exempt: question rows are owner-scoped in the store, and the handler binds the caller's owner | Accept the recommended option for exactly the listed `{id, rev}` pairs of one `group_id`. It locks the rows in id order and refuses the WHOLE call `CodeFailedPrecondition` unless every id is distinct, in the group, open, operator-turn, at the listed `rev`, and carries a `recommended` key; it never answers a question the caller did not list. All answers and their deliveries commit in one transaction. A child credential can never answer |
| `WatchQuestions` | server-streaming · namedUser | exempt: question rows are owner-scoped in the store, and the handler binds the caller's owner | The operator's live question view, optionally narrowed to one `ledger`: a consistent snapshot of the open questions, a `snapshot_end` marker (sent even when empty), then every committed change with the question's `seq`. A client applies a change only when its `seq` is higher than the one it holds; a change to a final state arrives as a removal. Closing an asker advances the `seq` of its open questions and sends each again with `asker_closed` set; their `rev` does not change. Once the snapshot has ended, the stream also sends a `heartbeat` change every 15 seconds: it carries nothing and its `seq` is zero, it exists so a client's idle window measures the daemon and the path to it rather than quiet, and every client ignores it. Daemon-local, like `WatchTree`: a question written through another daemon is seen on the next reconnect, and every reconnect resnapshots. A slow subscriber's bounded buffer ends the stream with a reason instead of dropping changes. A child credential can never watch |
| `Resume` | unary · userOnly | ownerGuarded | Re-spawn an exited child from its persisted state record. `child_id` is required (`CodeInvalidArgument`); `api_key` is used at spawn time only and never persisted, so a child originally spawned with a per-call key must re-supply it here. Returns the same child id and any non-fatal relaunch `warnings` (§3). `not_resumable` when the child is not exited, has been tombstoned, or has a lifecycle operation in progress; a script child is never resumable ("spawn it again"); a Claude Code Task subagent's child row is refused `invalid_argument` (reason `native_subagent`) — it comes back when its parent does, and a parent re-entering the thread re-idles the same row |
| `CloseAllExited` | unary · userOnly | ownerFiltered | Finalize every exited child, optionally only those older than `older_than` (a `Duration`; unset or zero = all exited entries). Skips children that have resumed, are still finishing exit, have a lifecycle operation in progress, or are held for managed Claude compaction recovery. Returns the closed child ids in close order, so a consumer can record exactly what was closed. An eligible child protected from close is left alone and reported in `kept_child_ids` |
| `Tag` | unary · childScoped | ownerGuarded — the node a tag names lives in some child's conversation, so `child_id` is authorized before the node is resolved | Create a tag (a named, scoped handle to a node another child may fork from) or move one. `name` + `scope` + `child_id` + `cursor` create; `tag_id` + `expect_node_id` move, with `name`/`scope`/`replace` then unset. Answers the stored `TagRow`. Only a user credential may `replace` (tombstone the live holder of the name first), and a move whose `expect_node_id` is stale fails `CodeFailedPrecondition`. See §"Forks and tags" below |
| `Untag` | unary · childScoped | exempt — tags are keyed by the connection's owner in `pkg/tagsdb`; a foreign tag id is not found | Tombstone a tag's live row (`CodeNotFound` when it is already gone). Only the creator, its ancestors (closed included) or a user credential may untag. Rows are never deleted, so `ListTags{tag_id}` still reads the whole history |
| `ListTags` | unary · childScoped | exempt — tags are keyed by the connection's owner in `pkg/tagsdb`; a foreign tag id is not found | The live tags visible to the caller, in resolution order (the caller's own lineage, then its ancestors', then tree, then owner, then tags rooted at its descendants), optionally filtered by `name_prefix`; `limit` defaults to 50 and is capped at 500. With `tag_id` set it answers that one tag's whole history, oldest first, deleted versions included. See §"Forks and tags" below |
| `SetLabels` | unary · userOnly | ownerGuarded | Set entries apply first, then remove entries are deleted, and the full post-mutation map comes back. Keys using the `rafiki/` prefix are reserved and rejected, except `rafiki/close-protection`: set to `"1"` (any other value is `CodeInvalidArgument`) it protects the child from `Close` and `CloseAllExited`, and removing it clears that. `Kill` and `Resume` are unaffected. No spawn, preset or agent tool can write it; a fork carries its source's protection unless an agent asked for the fork. A protection that could not be stored answers `CodeInternal`. At least one of `set`/`remove` is required (`CodeInvalidArgument`), as is `child_id` |
| `Status` | unary · userOnly | ownerFiltered | The daemon's process vitals: `version`, `started_at` (a `Timestamp`), live/exited `children` counts, `memory_bytes`, the socket path and the logs dir |
| `Search` | unary · userOnly | ownerFiltered | In-memory content search across live children's session buffers. `query` is required (`CodeInvalidArgument`); `regex`, `limit`, `context` and an optional `session_filter` narrow the scan (`cwd_contains`, `name_contains`, `since` as a `Timestamp` with unset unbounded, AND-matched `labels`, key-presence `has_label`). Each hit carries the child id, entry id, `timestamp` (a `Timestamp`), role, snippet and match span, plus `total_hits`/`scanned`/`elapsed` (a `Duration`) |
| `ShutdownDaemon` | unary · userOnly | exempt — unimplemented stub; no child data | Trigger the daemon's own shutdown path as a remote operator: the same sequence a SIGTERM runs — a shutdown notice broadcast to connected clients, live children drained through the graceful ladder, listeners closed, process exit. It terminates the daemon process (a drain alone would poison the stopping latch and resurrect children on the next start); the refusal to do this from an RPC-shaped half-measure is why the verb landed only with the daemon shutdown path itself. `CodeUnavailable` until the daemon wires it |
| `ConversationStats` | unary · userOnly | exempt — conversation verbs are owner-scoped by scopeFor to insights.ScopeOwner for a non-admin user | Global (filtered) stats when `conversation_id` is empty, scoped to one conversation otherwise — in which case the filter fields are ignored. `since`/`until` are `Timestamp`s bounding turn activity (unset or the epoch means unbounded); an out-of-range value is `CodeInvalidArgument`. The stats ride as the daemon's own `insights.Stats` JSON in `stats_json`, opaque by design (precedent: `ToolUse.input_json`) — the caller asked for an aggregate, not a schema |
| `EnrollExecutor` | unary · userOnly | exempt — executorAuthority scopes to the caller's rows; enroll/create stamp the owner from the connection | Mint a one-time enrollment token for a remote executor. `ttl` (a `Duration`) is the token's lifetime and must be positive (`CodeInvalidArgument` otherwise); the daemon's 72 h default applies where no positive ttl is supplied. The executor it creates is OWNED by the caller: the token carries the connection identity's durable user id ("" for the anonymous unix socket — unowned), and the `owner` LABEL stays the display username (§"Executor administration") |
| `CreateExecutor` | unary · userOnly | exempt — executorAuthority scopes to the caller's rows; enroll/create stamp the owner from the connection | Mint an executor row and its durable credential in one step, with no enrollment handshake. Same ownership rule as `EnrollExecutor` (§"Executor administration") |
| `LabelExecutor` | unary · userOnly | exempt — executorAuthority scopes to the caller's rows; enroll/create stamp the owner from the connection | Set or remove labels on an executor's row; `executor_id` may be the full id or a unique trailing fragment. Ownership-scoped: a non-admin user credential is refused `CodePermissionDenied` (`permission_denied`) when the row belongs to another user (§"Executor administration") |
| `DisableExecutor` / `EnableExecutor` | unary · userOnly | exempt — executorAuthority scopes to the caller's rows; enroll/create stamp the owner from the connection | Disable (its credential stops authenticating) or re-enable an executor. Ownership-scoped like `LabelExecutor` |
| `DeleteExecutor` | unary · userOnly | exempt — executorAuthority scopes to the caller's rows; enroll/create stamp the owner from the connection | Permanently remove an executor row — no tombstone; a connected row is evicted from the live pool within one health interval. Ownership-scoped like `LabelExecutor` |
| `InstallExecutor` | unary · childScoped | exempt — the installer derives the owner from the connection and checks the executor's owner itself | Put an executor on a machine reachable over ssh, through a LAUNCHER executor — the daemon never runs ssh itself. `target` (required) is an ssh destination, `via` a launcher machine name or id, `name` the new executor's machine name (empty = the destination's host part), plus `root`, `labels`, `admits`, `mode` (the install transport: empty or `auto` = probe the target and pick, `direct`, or `tunnel`; an unknown spelling is refused before any ssh runs) and `grant_child_id` (the agent whose executor set gains the executor; a child caller is always its own grantee, a user caller may name a running child it owns; checked before any ssh). A child caller is bounded to a launcher in its own reachable set; a container-isolated or disabled launcher is refused for every caller, and the row is created OWNED by the connection's user with the daemon-written `rafiki/installed-via`/`rafiki/installed-target` labels. Answers once the executor has connected, with the mode that was actually used in `install_mode`; refuses a target that carries another install (§"Installing executors over ssh" below) |
| `UninstallExecutor` | unary · childScoped | exempt — the installer derives the owner from the connection and checks the executor's owner itself | Remove an executor installed over ssh, by machine name or id: the ssh session ends, the target's install marker is removed through the launcher when it holds this install's id, the recipe is tombstoned and the executor row deleted. A child credential may uninstall only an install made by itself or an ANCESTOR of it — authority flows down the tree, and a human's install is no child's to remove (§"Installing executors over ssh" below) |
| `ExecutorSession` | server-streaming · userOnly | exempt — executor surface; owner checks are the executor admin seam's concern (out of scope) | The session-executor stream: mint or find the caller's own executor for this machine (§"ExecutorSession" below) |
| `CreateUser` | unary · userOnly (admin-gated) | exempt — admin check in the handler | Mint a user row and, conditionally, a bearer token: `mint_token` ABSENT means the daemon mints iff OIDC login is NOT configured on it (so the user can authenticate at all); PRESENT is honoured as given. `email` stores a normalized, unique-among-active-users address. The response carries `created_at` (a `Timestamp`), `token` (empty when none), `token_reason` ("requested" / "oidc not configured" / "") and `login_configured`, so a client can word its hint without guessing. NEVER mints an admin — admins come only from `rafikid user create --admin` (§"User administration") |
| `ListUsers` | unary · userOnly (admin-gated) | exempt — admin check in the handler | Enumerate users. Tokens are never returned |
| `RemoveUser` | unary · userOnly (admin-gated) | exempt — admin check in the handler | Tombstone a user: its token stops authenticating, but history keeps resolving the username. Their provider logins go with them — every `provider_credential` row is deleted and its tokens revoked (best effort, WARN on failure), because a tombstoned user's row left behind would be refreshed by the idle sweep forever (§"Provider login") |
| `UpdateUser` | unary · userOnly (admin-gated) | exempt — admin check in the handler | Edit a user: `email` is the only editable field (`optional` — an unset request is refused "nothing to update"; empty clears the address). The admin bit is deliberately NOT editable here — it comes only from `rafikid user create --admin` (§"User administration") |
| `MintToken` | unary · userOnly | exempt — self-scoped: a user manages its own credentials | Mint a service token (`origin "service"`) for the target user — the caller by default, another user with admin authority; `ttl` (a `Duration`; unset or zero = never expires, negative refused). The plaintext rides the response exactly once (§"User administration") |
| `ListTokens` | unary · userOnly | exempt — self-scoped: a user manages its own credentials | The target's credential rows — metadata only, never secrets. `username` empty = the caller; `all_users` (every user) requires admin authority (§"User administration") |
| `RevokeToken` | unary · userOnly | exempt — self-scoped: a user manages its own credentials | Tombstone one credential by id (`revoked_at`); already-revoked answers the unchanged row. Owner or admin; on a live daemon the revocation also cuts that token's open streams (§"Token revocation and open streams") |
| `BeginProviderLogin` | unary · userOnly | exempt, self-scoped: a user manages its own provider logins | Start an OAuth login for one provider: `provider` names a `providers.toml` entry whose kind authenticates by login (`openai-responses-chatgpt`). Answers `login_id`, `authorize_url`, and where the provider sends the browser back (`redirect_port`, `callback_path`, `redirect_hosts`); see §"Provider login" below |
| `CompleteProviderLogin` | unary · userOnly | exempt, self-scoped: a user manages its own provider logins | Finish that login with the `login_id` and the raw `callback_query` the provider redirected to loopback with; answers the `provider` and the authenticated `account_id`, never a token (§"Provider login") |
| `DeleteProviderCredential` | unary · userOnly | exempt, self-scoped: a user manages its own provider logins | Delete the calling user's own stored credential for one provider, so that provider's login-authenticated kind stops resolving for its children; `CodeNotFound` when the user has none (§"Provider login") |
| `GetStreams` | unary · userOnly | ownerGuarded | A live child's raw, uncompressed stdin/stderr capture, for debugging (§"The raw child channel") |
| `SendFrame` | unary · userOnly | ownerGuarded | Forward a raw child-protocol frame to a live child's stdin, verbatim and uninspected, for debugging and scripting (§"The raw child channel"). userOnly — children use `Send` |
| `PutSecretDefinition` | unary · namedUser | exempt: owner is the caller's own user id; no request field names an owner | Create or update one of the CALLER's secret definitions (an upsert by `name`; the daemon assigns `version` and bumps it on every edit, so the request's `version` is ignored). `source` is `rafiki` (sealed in Postgres under `RAFIKI_SECRETS_KEY`) or `vault`; `fields` maps source keys to env names, with `no_scrub` marking a non-secret value such as a username (false, the default, means the value IS scrubbed from tool output); an omitted `fields` on a `vault` definition exposes every returned key under `SECRET_<NAME>_<KEY>` (`all_fields`). Names match `[a-z0-9][a-z0-9._-]{0,63}`, except the settings literals `all` and `none`, which are refused as names (a definition with either could never be selected; the globs `al?` and `non?` do select them), env names match `[A-Z_][A-Z0-9_]*` and are refused when reserved (`PATH`, `LD_*`, `DYLD_*`, `BASH_ENV`, `ENV`, `IFS`, `AI_AGENT`, `RAFIKI_*`, `ANTHROPIC_*`), and a description is capped at 200 characters with control characters STRIPPED (names and descriptions reach the model through `secret_list`, so a description is not secret). Invalid input is `CodeInvalidArgument` before the store is touched. See §"Secret definitions" |
| `DeleteSecretDefinition` | unary · namedUser | exempt: owner is the caller's own user id; no request field names an owner | Tombstone one of the caller's definitions and delete its sealed values in the same transaction; an unknown name is `CodeNotFound`. Every child still holding the name then fails at use with the same refusal an ungranted name gets |
| `ListSecretDefinitions` | unary · namedUser | exempt: owner is the caller's own user id; no request field names an owner | The caller's live definitions. Each row carries `name`, `description`, `source`, `path`, `kv_version`, `all_fields`, `fields`, `version`, `updated_at` and `has_value`, the field KEYS that carry a sealed value, never a value. There is no RPC on this plane that returns a value |
| `PutSecretValue` | unary · namedUser | exempt: owner is the caller's own user id; no request field names an owner | Seal one field value of a `rafiki`-source definition and answer the definition's version after the write. A value shorter than 8 bytes is `CodeInvalidArgument` unless the field is `no_scrub`; a `vault` definition refuses every value write; a daemon with no `RAFIKI_SECRETS_KEY` answers `CodeUnavailable` naming the variable; an unknown name is `CodeNotFound`. The value is never echoed in the response or in any error text, and never logged |
| `ImportSecretDefinitions` | unary · namedUser | exempt: owner is the caller's own user id; no request field names an owner | Create one `vault` definition for every key one level under a Vault KV v2 path. A non-empty `prefix` must be `<mount>/data/<path>`; anything else is `CodeInvalidArgument` with `import needs a KV v2 path of the form <mount>/data/<path>`. An empty `prefix` searches `<mount>/data/<owner>/` and `<mount>/data/shared/` (`vault.kv_mount`, default `rafiki`). Each created definition is named after the key, takes its description from the entry's `custom_metadata.description` (cleaned and truncated to 200 characters) and its field mapping from `custom_metadata.rafiki`, a JSON string `{"fields":{"<key>":"<ENV>"},"no_scrub":["<key>"]}`; an entry without that key exposes every field (`all_fields`). A folder key and an invalid name are reported in `skipped` with the reason (a folder says `folder (import is one level deep)`), never created, and so is an entry whose `rafiki` metadata does not parse or validate; a name the owner already has is reported in `existing` and, unless `update` is set, never overwritten. `update` rewrites an existing definition whose source is `vault` and whose path is this entry, for the parts its metadata states, into `updated`; an unchanged one stays in `existing`. `update` with an empty `prefix` also re-reads every other vault definition the owner has from its own path; one whose entry is gone or denied is listed in `missing{key, reason}` and never deleted, and a path that is not a KV v2 read path is `skipped`. The lists cover every key, so a re-run is safe. A daemon with no `[vault]` section answers `CodeUnavailable` with `no Vault is configured on this daemon`; a Vault refusal maps with token-free text: 403 `CodePermissionDenied` (`import request denied by Vault`), 404 `CodeNotFound` (`no such path in Vault`), 400 `CodeInvalidArgument` (`import request refused by Vault`), and a 5xx or transport failure `CodeUnavailable` (`cannot use Vault: it is unavailable` / `cannot reach Vault`). See §"Secret definitions" |
| `PutProviderKey` | unary · namedUser | exempt: owner is the caller's own user id; no request field names an owner | Store one of the caller's API keys for a provider under `name`: `{provider, name, value, make_default}`. The value is sealed by the daemon and never returned; the response row carries `provider`, `name`, `hint` (the last four characters, empty for a value shorter than 16 characters), `is_default`, `version` and timestamps. Errors never contain the submitted value. An invalid name or value is `CodeInvalidArgument`, a daemon with no `RAFIKI_SECRETS_KEY` is `CodeUnavailable`. See §"Provider keys" |
| `ListProviderKeys` | unary · namedUser | exempt: owner is the caller's own user id; no request field names an owner | The caller's stored keys' metadata (`rows`, never a value), whether background work may spend them (`background_spend`) and the providers the daemon holds its own key for (`central_providers`). No RPC on this plane returns a key value |
| `SetDefaultProviderKey` | unary · namedUser | exempt: owner is the caller's own user id; no request field names an owner | Make `name` the default key for `provider`; an unknown key is `CodeNotFound` |
| `DeleteProviderKey` | unary · namedUser | exempt: owner is the caller's own user id; no request field names an owner; in_use_by lists only that owner's agents | Delete one of the caller's keys. Without `force` a key a live agent is using is not deleted and `in_use_by` lists those agents; with `force` it is deleted anyway. An unknown key is `CodeNotFound` |
| `SetBackgroundSpend` | unary · namedUser | exempt: owner is the caller's own user id; no request field names an owner | Turn background work (summaries, reviews and embeddings) spending the caller's keys on or off via `enabled` |
| `GetPushSetup` | unary · namedUser | exempt: owner is the caller's own user id; no request field names an owner | Whether this daemon pushes to phones (`off` says why not) and what an app needs for a permit of the relay: the Ed25519 `server_key`, the `relays` the daemon posts to and the `kinds` a phone can choose. See §"Push notifications" |
| `PutPushDevice` | unary · namedUser | exempt: owner is the caller's own user id; no request field names an owner | Add one of the caller's phones, or replace the one with the same `install_id`. It belongs to the login token of the call. A relay that is not in `push.relays`, an unknown kind and a `message_key` that is not an X25519 public key are `CodeInvalidArgument`; a daemon that does not push is `CodeFailedPrecondition` |
| `ListPushDevices` | unary · namedUser | exempt: owner is the caller's own user id; no request field names an owner | The caller's phones with their `state` (`ACTIVE`, `GONE`, `SIGNED_OUT`), `last_success_at` and `last_error` |
| `DeletePushDevice` | unary · namedUser | exempt: owner is the caller's own user id; no request field names an owner; a device id is looked up under that owner | Remove one of the caller's phones; an unknown id is `CodeNotFound` |
| `TestPush` | unary · namedUser | exempt: owner is the caller's own user id; no request field names an owner; a device id is looked up under that owner | Send a test notification to one phone and answer when Apple took it. `CodeFailedPrecondition` when the phone gets no notifications or the relay refused, `CodeUnavailable` when the relay or Apple did not answer |
| `ReportActivity` | unary · namedUser | exempt: owner is the caller's own user id; no request field names an owner | The caller is at a computer with the app open (`active`), or has just left it. An app repeats it every minute, and one report counts for 90 seconds |
| `WatchNotices` | server-streaming · namedUser | exempt: owner is the caller's own user id; no request field names an owner | What the caller should know and need not answer, of the given `kinds` (default `notice`). With `after_id` the stream starts with the later notices that are open, at most 50, oldest first (`n_` for all); without it, with the next new one. With `kinds`, `closed` is the id of a notice that is no longer open. A `heartbeat` follows, with `start_id`, the `after_id` for a reconnect before the first notice, and then comes every 15 seconds. Daemon-local, like `WatchQuestions`: a notice stored through another daemon arrives on the next reconnect with `after_id`. A subscriber that falls behind gets `CodeResourceExhausted` |
| `SeeNotice` | unary · namedUser | exempt: owner is the caller's own user id; no request field names an owner; a notice id is looked up under that owner | The caller saw a notice. It leaves later `WatchNotices` backlogs, a phone that was not told of it yet is not told, and the others take it away; an unknown id is `CodeNotFound` |
| `PutMcpDefinition` | unary · namedUser | exempt: owner is the caller's own user id; no request field names an owner | Create or update one of the CALLER's MCP server definitions (an upsert by `name`; the daemon assigns `version` and bumps it on every edit). `method` is `http` or `stdio`; `url`, `argv`, `executor` (machine name or id when writing), `headers` and `env` carry the rest, with `{secret:<name>.<field>}` references allowed in header and env values only. Invalid input is `CodeInvalidArgument` before the store is touched, and no error quotes a header or env value. A child credential is refused. See §"Per-user MCP definitions" |
| `ListMcpDefinitions` | unary · namedUser | exempt: owner is the caller's own user id; no request field names an owner | The caller's live definitions plus the daemon host's central mcp.json entries. Each row carries its definition (the executor is the resolved machine name when reading), `version`, `updated_at` and cached connection state (`tool_count` unset until a connection succeeded, `tools_at`, `executor_connected` set only with an executor); a central entry carries `name`, `method` and `replaced` |
| `DeleteMcpDefinition` | unary · namedUser | exempt: owner is the caller's own user id; no request field names an owner | Tombstone one of the caller's definitions by `name`; an unknown name is `CodeNotFound`. A child credential is refused |
| `TestMcpDefinition` | unary · namedUser | exempt: owner is the caller's own user id; no request field names an owner | Connect once to one of the caller's definitions and answer the outcome. A failed connection is an ANSWER, not an RPC error: `ok` is false and `error` says why without quoting a header or env value; a success carries the sorted tool NAMES in `tools` and the attempt's `took` duration. An unknown name is `CodeNotFound` |
| `CreateSandbox` | unary · childScoped | exempt — sandboxCaller resolves the owner from the credential; the Controller enforces | Create a named sandbox — a container, created by a launcher executor's declared `docker` proxy, that runs `rafiki executor serve --launch script` and enrolls as an ordinary executor (it hosts fundi and script children, never claude). `spec` is a `SandboxSpec` (`name` required; `image` defaults to the daemon's `RAFIKI_SANDBOX_IMAGE`, else `ghcr.io/graveland/rafiki-sandbox:latest` and must be a plausible image reference; a `host_path` mount must sit under the launcher's `--sandbox-mount-root`; a child caller's memory/cpu/pids are bounded by `RAFIKI_SANDBOX_CHILD_MAX_*` — an omitted or 0 value takes the cap, an over-cap value is REFUSED). The owner is resolved from the credential — a per-child credential creates under its owner's NON-admin identity. Blocks until the sandbox's executor joins the pool (a 60 s budget) and returns the row; every failure rolls back. `CodeInvalidArgument` when no `docker` launcher is in scope, the owner's cap (`RAFIKI_SANDBOX_MAX_PER_OWNER`, which counts spawn blocks too) is reached, or the spec fails validation |
| `ListSandboxes` | unary · ownerScoped | exempt — ownerScoped: answers the caller's owner's rows | The CALLER'S OWNER's live sandboxes — never an admin's whole fleet. The list is keyed on the owner's user id, so a local (unix-socket) caller, whose identity is empty, sees only the sandboxes owned by that local identity. `state` is one of `creating`/`ready`/`lost`/`removing`; a `ready` row whose executor is gone is reported `lost` when its launcher is live and confirms the container is missing (and that downgrade is persisted) |
| `RemoveSandbox` | unary · childScoped | exempt — sandboxCaller resolves the owner from the credential; the Controller enforces | Remove one of the owner's live sandboxes by `ref` (name, then row id). An operator credential (`callerChild` empty) may remove any of the owner's rows; a per-child credential may remove only a row it created or one a descendant created (`CodePermissionDenied` otherwise, `childstore.IsDescendant`; once the creating descendant is gone from the in-memory store, only an operator or the TTL can remove it). Removal stops and removes the CONTAINER first (a deleted executor row would make the sandbox's `unless-stopped` policy restart it in a loop), then evicts and deletes the executor row, then tombstones the sandbox row; named volumes are never removed, and a launcher that is offline leaves the row `removing` until it returns — unless the launcher's executor ROW is gone too, in which case the row is tombstoned and the container is left to the orphan arm (see §Sandboxes) |
| `SyncPath` | unary · childScoped | exempt — sandboxCaller resolves the owner from the credential; the Controller enforces | Copy a tree (or a single file) between two executors: `src`/`dst` are `SyncEndpoint{executor, path}`, read with `ReadTree` and written with `WriteTree`, relayed through the daemon without buffering the tree. Both paths must be absolute and clean and both executors reachable and tree-sync capable. `overwrite` replaces the destination and is allowed ONLY when the DESTINATION executor's ROW says `isolation=container` (`pathSyncer.SyncPath`, `cmd/rafikid/path_sync.go`) — never the executor's self-report. `max_bytes` is the caller's cap on the tar STREAM (headers and padding included), while the returned `bytes` is regular-file content; the field is `optional` and a present value must be > 0. Returns `files`/`bytes`. Do NOT use this verb (or `rafiki sandbox sync`) to copy a repository DIRECTORY — its `.git` carries config, hooks and alternates the source planted, which would land at the destination; use `SyncRepo` (`rafiki sandbox sync-repo`) instead |
| `SyncRepo` | unary · childScoped | exempt — sandboxCaller resolves the owner from the credential; the Controller enforces | Move one git branch between two executors as a bundle: the destination's refs are the exclusions, the source writes a bundle into its scratch directory, the bundle is relayed with the same tree-sync path, and the destination fetches it — a bundle carries objects and refs only, and every git call the executor makes runs under `gitHardening` and a fixed environment, so the source's config and hooks are never read or run; a fetch never touches the working tree of an EXISTING repository (a repository that does not exist is created with the branch checked out). `src`/`dst` are `SyncEndpoint{executor, path}` where `path` is the repository directory; `branch` is required and must not start with `-`; `force` allows a non-fast-forward rewrite (a checked-out branch is still refused). There is no `overwrite` — re-seeding an existing repository is an incremental fetch. Returns `old_oid`/`new_oid`/`created_repo`/`up_to_date`; `up_to_date` is reported only when the destination's BRANCH is already at the source's tip (git refusing an empty bundle because the tip sits on a DIFFERENT branch does not count — the daemon retries with a full bundle to create the branch). Source and destination must differ |

### Memory keys

A memory's full ltree `path` is its only key; its final label is its display
name. See [Recall and memory](../guide/recall.md) for the label grammar,
reserved namespaces, and the distinction between existing keys and write
paths. The store validates existing keys, so a `child.<noncanonical>.x` can
be read, edited, appended to, verified, deleted, or used as a move/copy
source. Creation and destinations must satisfy `recall.ValidWritePath`.

For a guarded write, call `PutMemoryGuarded`. Do not fall back to
`PutMemory` on route refusal.

Epoch 5 reserves the following memory field numbers and their corresponding
protobuf names in `proto/rafiki/v1/control.proto`. Requests and returned memory
rows carry the full path, not a separate memory name.

| Message | Reserved numbers for the memory key change |
|---|---|
| `RecallHit` | 12 (name) |
| `MemoryRow`, `TreeChange`, `PendingMemory`, `MemoryTrashEntry` | 3 (name) |
| `MemoryRenderEntry`, `GetMemoryRequest`, `PutMemoryRequest`, `DeleteMemoryRequest`, `EditMemoryRequest`, `AppendMemoryRequest`, `VerifyMemoryRequest` | 2 (name) |
| `MemoryConflict` | 4 (name) |
| `MoveMemoryRequest`, `CopyMemoryRequest` | 2 and 4 (source and destination names); use `from_path` and `to_path` |
| `RestoreMemoryRequest` | 5 (restore destination name); use `restore_as_path` |
| `MemoryPathsRequest` | 6 (direct memory previews flag) |
| `MemoryPathsResponse` | 2 (direct memory previews list) |

### Task ledgers

Task rows carry a ledger `scope`, a stable dotted `handle`, an optional `name`,
`blocked_by` handles within the ledger, string `metadata`, and the task's
`content`, `active_form`, `status`, `assignee`, and `drop_reason`.
`conversation_id` is optional creation provenance, not ledger identity.
`ref` and `parent` accept a handle or name. The `ledger` field is required
for task writes and frontier queries. The local Unix socket uses the unowned
namespace for explicit scopes and `ListLedgers`; user tokens and children
with a user owner use their own owner even if that user is an administrator.
MCP and Control authentication reject a per-child secret whose lineage
has no user owner. A rejected secret does not inherit local socket trust.
An ownerless fundi agent can still use its in-process task tools, but only
for its exact `child.<child_id>` ledger. Use a user-owned project and spawn
with that user's credential for collaboration. `AddTasks` requires a child
ID as the second label for new scopes under `child`; legacy child paths remain
readable. The case-sensitive root `shared` is reserved for all explicit ledger
scopes and prefixes. `AddTasks` also refuses any scope with an exact `auto-load`
label, but that label alone does not block access to an existing ledger. These
refusals use `CodeInvalidArgument`.

With `owner_child_id`, `ListTasks` selects the child's own ledger even before
a conversation exists. With `conversation_id` it resolves the child's whole
ledger. A native Claude thread has no ledger of its own: its thread ID returns
no tasks, while its conversation resolves to the spawning child, subject to
authorization. Legacy selectors authorize a child for self and descendants,
and a non-admin user for their own children.

For `ledger` and `scope_under`, `ListTasks` returns `next_page_token` when
more rows match. Pass it as `page_token` with the same authenticated owner,
selector, assignee, status and effective include-dropped flag. The limit may
change between requests. The cursor is an exclusive live keyset: scope name
first, then numeric handle components (`2`, `2.1`, `10`), not a snapshot or
an offset. Empty means the end. Invalid, foreign or filter-mismatched tokens
return `InvalidArgument`. The legacy selector and unfiltered requests still
return their original capped rows, without a continuation. These optional
fields are additive in epoch 4.

Tasks return `NotFound` for a missing reference, including a foreign owner's
blocker ID. `FailedPrecondition` covers already claimed, not claimable, and
assigned tasks that cannot be dropped. `AlreadyExists` means a task name is
already used. `InvalidArgument` covers conflicting selectors, invalid scope,
status or name, missing drop reason, dependency cycles and same-owner
cross-ledger blockers.

CLI examples (table by default, `-j` for response JSON, `-J` for JSON Lines):

```sh
rafiki tasks --ledger project.release
rafiki tasks --scope-under project
rafiki tasks add --ledger project.release --name docs 'Write release notes'
rafiki tasks block --ledger project.release publish docs
rafiki tasks frontier --ledger project.release -J
rafiki tasks ledgers project
```

The other ledger subcommands are `status REF STATUS`, `drop REF REASON`,
`claim REF`, `release REF`, and `name REF NAME`; each takes `--ledger`.

`Close` does not prove a remote executor stopped. With no durable proof that
the old daraja launch stopped and cannot resume, its unfinished task assignments
remain intact, possibly indefinitely, including after restart or close. The
same-owner direct parent (including ownerless direct lineage) can receive a
queued uncertainty or transient-resume notice even when the worker uses
`notify=result`. Parentless, closed-parent, and cross-owner cases have no such
queue. Enqueue failures are retried twice; live delivery needs the serving
parent's idle/budget/lease gates, or a later resume or budget release for
pending replay. Delivery is not guaranteed. A quiet managed Fundi or Claude worker can also
produce at most one factual observation per turn after ten minutes without observed
output/tool milestones while working, not a stop determination. `worker-silence`
is a durable non-steering prompt held when the parent is over budget. The daemon
allows one retry for each failure class (enqueue error and durable status lag),
only while the observation is current. Ordinary exit/result settlement
is separate and describes the observed wrapper, not proof of remote stop. See
[the coordinator notice and individual task recovery procedure](memory-lifecycle.md#assignments-on-remote-exit-and-close)
before releasing or completing an uncertain assignment; the mutation does not
verify remote stop.
For `ledgers`, the positional argument or `--ledger` is a discovery prefix,
not an exact ledger selector.

### Memory paths and reserved prefixes

Memory RPCs, `WatchTree`, and recall's `under` filter refuse `shared` and its
descendants with `CodeInvalidArgument`. The first label must match exactly:
`Shared`, `sharedx`, and `a.shared` are not reserved.

### Memory block rendering

`RenderMemory` uses the caller-supplied `MemoryProjectFacts` as matching hints;
it does not inspect the working directory or validate that `cwd` is absolute
or remote URLs are free of credentials. `rafiki memory render` gathers facts
locally with a three-second timeout. It makes `cwd` absolute, gathers Git
checkout facts and ordered project markers, and strips credentials from remote
URLs before sending them. The CLI and executor omit file URLs, local paths,
and Git remote-helper URLs (`<transport>::<address>`). They represent any
malformed network remotes by one empty remote record (both name and URL absent).
The renderer also ignores file, local, and remote-helper URLs in supplied facts.
An absent URL or a malformed supported network remote is a content problem;
the renderer does not echo remote metadata. Older renderers simply ignore the
empty record. SDK callers
must avoid sending credentials in their facts. At most four markers, 1,024 remotes,
and 512 KiB of aggregate fact string data are accepted (counted in bytes,
not characters). Excess facts are refused with `InvalidArgument` before
opening the snapshot, without echoing the inputs. The CLI discards the entire
fact set if it exceeds these limits or contains a non-UTF-8 string, and sends
only a fixed lookup-error category, never raw paths or error text. SDK diagnostics in
`facts_error` are truncated to 1 KiB of valid UTF-8; do not send paths or
secrets in this field, as the bounded text is returned to the caller.

A non-empty `facts_error` or missing `cwd` selects user-only rendering and is
reported in `problems`. Otherwise the daemon resolves a project and reads its
identity mappings, published instruction bodies, index, and directory in one
read-only repeatable-read snapshot under the caller's user ID. An admin sees
only their own memories. A tokenless local call has no memory owner and is
refused with `InvalidArgument` on a wired daemon. Child credentials cannot
call this RPC; a child preview simulates a prompt, never a credential.

| Request field | Behavior |
| --- | --- |
| `section` | `all` (also the empty default) returns the whole block; `index` returns just the index and its truncation notice; `auto-load` returns the instruction section without prompt directions. An unknown section returns `InvalidArgument`. All three select from the same render. |
| `facts.machine_name` | The executor's stable machine name, not its ID. Empty means only wildcard directory mappings apply. |
| `preview_profile.kind` | Interactive by default (including unspecified), or child. Neither profile changes the owner or authority. |
| `preview_profile.tool_subset` | Absent uses the profile defaults. If present, both `memory_get` and `memory_put` are required for a memory block; `task_list` enables task directions. Empty `names` means no tools and no block. At most 512 names. |
| `include_pending` | Named-human-only hypothetical preview. It substitutes pending additions/edits and omits proposed deletions; it does not approve anything. Default previews and real prompts never use pending text. |

Daemons without advanced rendering preserve the original interactive preview;
requests for `auto-load`, `include_pending`, or an explicit profile return
`Unavailable` rather than a different preview. `text` is the selected section.
`project`, `rule` (the chosen rule), `problems`, and `candidates` (`rule`, `slug`,
safe `detail`) explain the project match. Response `entries` gives `id`, `path`,
`name`, `section`, `bytes`, and `omitted`; this is a bounded diagnostic list, not
an enumeration of every matching row. Auto-load entry bytes count the body;
index/directory entry bytes count the corresponding line. Instruction bodies
are included byte-for-byte or omitted whole, never cut mid-entry.

`stats` describe the whole render regardless of section: total and budget
bytes, index bytes/budget/entry and omission counts, directory bytes, auto-load
bytes/budget/omissions, overall omissions, and a rough token estimate (bytes/4).
Budgets are 49,152 bytes total, 32,768 for auto-load (including framing and the
omission notice), and 12,288 for index plus directory. The scan work is bounded
separately from the byte budgets: when a scan reaches its cap and cannot tell
the exact total, scan-cap omission counters are lower bounds and rendered
notices say “at least”; do not treat the numbers as an exact census. `pending`
appears only in an authorized prospective preview, covers the rendered roots,
and contains at most 50 review records. Use `ListPendingMemories` for the full
queue. Rendering does not refresh read timestamps.

Set `RAFIKI_DISABLE_MEMORY_AUTOLOAD=1` in the **daemon** environment before
startup to disable instruction bodies and identity mapping lookups in new
renders. Ordinary index and directory rendering remains available; the
`auto-load` section is empty and `include_pending` returns `Unavailable`. This
switch does not relax write guards or re-render an existing saved launch
artifact on resume.

#### Memory review, identity, and destructive lifecycle

Protected key operations require a verified owner-bound actor, even on the
local Unix socket: a tokenless caller receives `PermissionDenied` on protected
keys, and named-human-only operations are never granted by local trust. A
missing guarded-store capability returns `Unavailable` rather than running a
legacy operation against a protected key. `DeleteMemories` and `DeleteMemoryTree`
also require a guarded backend because their targets are selected by ID or
prefix, not a single known key. A refused credential or malformed request can
fail earlier. Authorized ordinary single-key operations retain legacy behavior.

Both lifecycle cursor RPCs take `limit` (1–50, zero selects 50) and an opaque
`page_token` from the same owner and query; empty `next_page_token` ends the list.
`ListPendingMemories.pending` entries include `id`, `path` (the full memory key), `live_body`,
`pending_body`, `pending_delete` (empty proposal means delete), `review_generation`,
`pending_sha256`, `live_sha256`, proposer kind, optional verified child/conversation
IDs and `pending_at` (`Timestamp`). `ApproveMemory` and `RejectMemory` both require
`id`, `expect_review_generation` (positive), `expect_pending_sha256`, and
`expect_live_sha256`: canonical lowercase 64-hex SHA-256 of exact stored bytes,
including the empty string. Memory refusals below share Connect `FailedPrecondition`
(HTTP 400). Clients distinguish them by `google.rpc.ErrorInfo.reason` in the
`rafiki` domain, not by parsing the message:

| Reason | Meaning |
| --- | --- |
| `memory_stale_review` | The review proof is stale; refresh before deciding again. |
| `memory_pending_locked` | An earlier proposal still needs approval or rejection. Applies to ordinary recall writes as well as review and lifecycle RPCs. |
| `memory_lifecycle_conflict` | A lifecycle operation was refused because its preconditions conflict with current state. |

The error message is canonical; the detail contains no key, owner, proposed
body, or backend text. Guarded memory writes bound each database lock wait to
5 seconds and each statement to 15 seconds, transaction-locally. The namespace
lock also has a 5-second bound, subject to an earlier caller deadline. Bulk and
tree delete, restore, and both directions of tree rename have an additional
30-second total transaction budget (see below). A database or
namespace-acquisition timeout returns `Unavailable` with
`guarded memory write timed out; retry explicitly`,
without SQL or host details. Caller cancellation or deadline expiry can
surface as `Canceled` or `DeadlineExceeded`. The lifecycle budget can also
expire during commit and surface as `DeadlineExceeded` even if the caller's
own deadline has not expired. Neither status proves rollback: if commit was
attempted, inspect current state before retrying. The CLI does not replay
mutations automatically. Ingress can refuse credentials with plain HTTP 401
or 403 before the handler runs; Connect maps these to non-wire
`Unauthenticated` and `PermissionDenied`, respectively.

Responses contain only a live `memory` if one remains (absent
on tombstoning); approval also returns `batch_id` when approving a deletion.
Single-write `review_disposition` is optional; `PENDING` indicates a held proposal,
never returns its text, and has no effect on the live body. Delete and move receipts
can include the tombstone's `batch_id`.

`PutProjectIdentity` takes `slug`, `dirs` (`machine:/absolute/path` or
`*:/absolute/path`) and `remotes`. Remotes can be full HTTP(S), SSH, Git URLs,
or SCP-style remotes, normalized by the server without retaining credentials,
host, port, or the trailing `.git`. A bare key must already be a lowercased,
slash-joined **host-free** repository path. A dotted first segment is preserved:
`org.example/repo` could be a real repository path, so the server never guesses
whether a bare segment is a host; send a full remote when including the host.
Local paths and `file:` URLs are not remotes. This is a complete replacement, not
a patch, including when lists are absent/empty. It has no compare-and-swap
input: the last successful replacement wins and can overwrite a concurrent
client's changes to either list. The response is the live `memory`.

`ListMemoryTrash` can filter by `batch_id`; entries contain key and row ID, delete
batch ID, `deleted_at` (`Timestamp`), deletion actor kind/user ID, and `move_tombstone`.
A move-source tombstone can conflict on restore while its destination is live;
false means no recorded move destination. Legacy unstamped tombstones are
excluded from trash and refused in every restore mode. Missing, foreign and
unstamped targets all return `NotFound`; a selection in a batch is atomic.
`RestoreMemory`
requires exactly one `id` or `batch_id`; `selected_ids` narrows a batch (empty
selects the whole batch). Supply `restore_as_path` as a full key
only for a single selected row. An in-place restore keeps its ID, clears
`deleted_at`, `delete_batch_id`, `deleted_by_kind`, `deleted_by_user`, the move
link (`moved_to_memory_id`), prior approval attribution (`approved_at`,
`approved_by_user`), and last-writer attribution (`updated_by_child_id`,
`updated_by_conversation_id`). It records no separate durable restore audit.
Restore-as to a different key creates a
new live ID and retains the consumed tombstone with
its original deletion audit and move link, if any. The consumed tombstone is
excluded from both global and batch trash listings and from restore, even if
the replacement moves or is deleted;
it can still establish divergence for an inverse rename. Restore returns
`restored`, `batch_id`, and structured `conflicts`, with zero restored on any
conflict; look up the destination key for the new ID. A task note is bound to
its original owner, ledger and full hierarchical numeric task handle, not an
alias or a parent handle. A task-note path has a canonical positive decimal
handle without leading zeros after `<ledger>.tasks.`; each consecutive
canonical numeric component contributes to the handle. A matching path is
conservatively treated as a note, even if it was intended as ordinary memory.
Nonnumeric paths such as `notes.tasks.ideas` remain ordinary under this rule.
Restore cannot attach an ordinary memory to a task or detach or reattach a note.
A missing or replaced task, or a task that moved after the note was deleted,
returns an `ineligible` conflict identifying the memory key.
See [Memory lifecycle](memory-lifecycle.md).

`MoveMemoryTree` takes `source` and `destination`, or `inverse_batch_id` as
its target. Optional `expect_count` compares the total memories
plus tasks (including explicit zero). It returns `moved_memories`, `moved_tasks`,
`batch_id`, `conflicts`, `actual_count` on mismatch, and post-commit `warnings`.
Both forward and inverse reject either endpoint at `child` or a descendant
(`PermissionDenied`, including offline children), an exact `<ledger>.tasks`
path, or a numeric task-note path (the latter two return `FailedPrecondition`
with `memory_lifecycle_conflict`). A whole-ledger move keeps each task note
attached to the same task by translating its ledger scope and preserving its
exact numeric handle. A move that cannot preserve the association returns an
`ineligible` conflict identifying the offending memory key. The live-agent
advisory is best-effort after a successful nonempty move, only when the
effective source is exactly `projects.<slug>` and a live same-owner agent uses
that slug. The effective source for undo is the forward destination, not the
forward source.
A `MemoryConflict` includes its kind (occupied, pending, diverged, ineligible, cap,
or unspecified) and, when relevant, `id` and `path` (the full memory key), never body text.

`MoveMemoryTree`, `DeleteMemories`, and `DeleteMemoryTree` accept optional
`lift_caps`: only a named human may set it true; false or absent does not lift caps.
A forward or inverse rename above 25 combined members requires its own explicit
`lift_caps: true`. An inverse never inherits the forward lift.
The bulk/tree delete responses add `batch_id` and `conflicts` to their previous
fields. Bulk and tree deletes keep their signed 32-bit `deleted` fields; tree
delete also keeps its optional signed 32-bit `expect_count`. The destructive
adapter checks the exact count fits before committing; an unrepresentable
success count returns `OutOfRange` rather than truncating. A tree count mismatch
is not a mutation and still returns its exact signed 64-bit `actual_count`,
including counts above the confirmation range. Move and restore counts remain
64-bit.

Bulk and tree delete, restore, and forward and inverse rename have a
30-second transaction budget covering checkout, statements and the commit
attempt, subject to the earlier caller deadline. The five-second checkout and
lock bounds and 15-second per-statement bound still apply. PostgreSQL 17 and later also
enforce `transaction_timeout` on the server. An internal budget expiration
before entering commit is a refusal mapped to bare `Unavailable` via
`ErrMemoryWriteTimeout` (`guarded memory write timed out; retry explicitly`).
Rollback cleanup can take up to five additional seconds on a separate context,
even if the caller canceled or the transaction budget expired. `Unavailable`
by itself does not prove rollback; cancellation, deadline expiry, or an I/O
failure during commit can leave the outcome unknown. Inspect state before
explicitly retrying; do not automatically replay mutations.

New endpoints fail `Unavailable` until their separate typed backends are
installed. A requested lift never falls back to a legacy delete handler. For
`DeleteMemories` and `DeleteMemoryTree`, Connect checks the lift flag but does
not mint an actor. The lifecycle adapter is the sole authority that derives and
overwrites the actor from verified identity and lineage on **every** delete call,
ordinary or lifted. The adapter must not trust a pre-existing actor marker.
The review/identity port instead receives the named human actor bound by its
handler. No new request accepts an actor or owner override.

##### Bulk delete admission

The mounted lifecycle adapter caps an unlifted `DeleteMemories` batch at 25
**distinct** IDs, a `DeleteMemoryTree` at 25 affected live rows, and a forward
or inverse `MoveMemoryTree` at 25 combined memories and tasks. Only a named
human can explicitly lift the applicable cap. There is no secondary member
cap for a lift; transaction limits and wire count ranges still apply. Restore
is already named-human-only and has no `lift_caps` field or 25-member cap.

A cap refusal from `DeleteMemories` or `DeleteMemoryTree` is a Connect
`FailedPrecondition` with `ErrorInfo.reason` set to `memory_lifecycle_conflict`.
A non-human tree delete checks the cap before comparing `expect_count`, so an
over-cap request never returns `actual_count`. A named-human tree delete
compares the count first and can get a count mismatch even above the unlifted
cap. If a selected row is tombstoned or moved out while the delete waits for
row locks, the delete writes nothing: a named human receives `actual_count`
from the locked selection, and a non-human caller receives
`FailedPrecondition` (`memory_lifecycle_conflict`) without that count. Inserts
outside the original selection are not deleted. Require fresh explicit
confirmation on mismatch; never replay the operation automatically.
An over-cap `MoveMemoryTree` returns a normal response with a typed
`MEMORY_CONFLICT_KIND_CAP` entry in `conflicts`, not a Connect error; nothing
moves.

A malformed, missing, foreign, or already deleted ID in `DeleteMemories`
refuses the entire lifecycle request with `PermissionDenied`, including for
a named human. For agents, an instruction or project identity anchor ID
receives the same refusal without revealing which ID or why. A lift does not
bypass ownership, reserved-key rules, or the pending lock. A pending member
refuses the whole write, even for a named human. Bulk delete never stages an
instruction deletion; use a single-key delete to propose one. Child agents
cannot delete or rename trees; top-level MCP agents are limited to ordinary
tree endpoints at depth three or deeper.

The guarded legacy by-ID store path instead caps **every** caller at 25
submitted entries (duplicates and malformed entries count) with no lift;
exceeding it returns `FailedPrecondition` with `memory_lifecycle_conflict`.
It skips invalid or missing IDs for named humans only, without mutating
foreign rows. Agent batches fail closed; the legacy path does not loosen the
protected-key or pending rules.

Before upgrade, stop all daemons and other memory/task writers and renderers. Keep
them stopped until migration and guarded startup are complete. Point the guarded
fleet at the same upgraded database endpoint. This is an operational fence: the
schema does not stop a pre-guard binary from overwriting live text, even on a key
with a pending proposal. Do not run a mixed-version fleet or run pre-guard writers
against a database whose auto-load is rendered.

Migration `0084` counts legacy instruction-class rows (at or beneath `user.auto-load`
and `projects.<slug>.auto-load`) and exact identity anchors (path `projects.<slug>` with leaf `identity`) across
all owners, including tombstones. If either count is nonzero, it refuses before
changing the schema; the diagnostic reports counts, not row contents. The specific
instruction-expiry diagnostic takes precedence if that check also fails. On refusal,
keep writers and renderers stopped and have an operator inspect and explicitly
resolve the incompatible rows before retrying. The migration does not adopt,
quarantine, alter or delete those rows.

For rollback, stop new writers and renderers first and disable full-body rendering
before any old writer is allowed to run. The down migration refuses live instruction
or identity anchor rows as well as recorded pending/review/delete/rename state.
Its lock, guard and DDL are one atomic statement, including in `psql` autocommit.
A successful down can leave historical protected tombstones intact; a later up
will refuse them. A refusal blocks the cutover or rollback; do not bypass it.

#### Managed child launch and resume

The daemon persists a new child's memory block before launch. A child inherits
its same-owner parent's saved project only if its project source is a container.
For fundi the project source is the one selected for project instructions, not
necessarily the home; for Daraja-hosted Claude it is the launch executor.
Without an inherited project the daemon resolves normally on that source.
On resume or restart it reuses that artifact byte for byte only if memory is wired, the
child has an owner, and the launch configuration supplies the memory tools.
Otherwise it omits memory guidance. Only withholding a stored artifact that was
eligible at spawn and has a nonempty body produces a memory warning: a daemon
WARN log, a durable `warning` event, and (on explicit resume) a string in
`ResumeResponse.warnings`. `rafiki resume` writes text warnings to stderr or
includes them in JSON/JSONL output. `rafiki logs <id> --types warning` renders
warning events on stdout, including those after an earlier exit of the same
child. Withholding the block does not consume queued work or change the saved
artifact. If eligibility returns, the same saved block is used. An artifact
read error on a wired daemon refuses the launch. Only an eligible legacy child
with no artifact row can receive the generic recall nudge. A stored empty
artifact suppresses the nudge even if tools later become available.

A refused spawn leaves any artifact it wrote; it does not delete it or lock
the child table. Child IDs are not reused. Housekeeping runs once on the
scheduler at startup without delaying daemon boot, then periodically. It
removes only artifacts older than 24 hours with no exact `child_id` in the
child table, including closed rows in that existence check. Owner is not
part of the check. Each pass deletes at most 250 rows with a two-second SQL
statement timeout.

If a managed Daraja spawn cannot confirm either its pre-launch reservation
commit or cleanup, the spawn error names the allocated child ID, says the
reservation status is uncertain, and confirms that no launch RPC was sent.
The possible reservation can hold the name without appearing in the current
child list until daemon recovery. This is distinct from a failure after the
launch RPC may have started work. See [remote assignment
recovery](memory-lifecycle.md#assignments-on-remote-exit-and-close).

A daraja abort restarts with the MCP configuration fixed when its host was
launched, not the daemon's current proxy settings. Claude's operator-only
`extra_args` can narrow or override tools outside the daemon's managed MCP
configuration; the eligibility check is prompt guidance, not an access-control
guarantee. Existing workspace hosting and workspace-tool requirements still
apply independently of memory eligibility.

### Memory tree pages

Set `MemoryTreeRequest.limit` to 1 through 200 to opt in to paging. Zero with a
filter or continuation token uses 200. Zero without filters or a token keeps
the original unpaged listing for clients that cannot continue a page. The CLI
and Python SDK send an explicit size (default 200). An empty `path` selects the
owner root in paged mode. Positive `depth` includes the requested path and
that many levels below it. Paged results sort by ltree path. The next
page starts strictly after the last emitted path.

A conservative 16 MiB wire budget can shorten a page. A row too large to fit
alone stays in the walk with `truncated: true`, the full `size` in bytes, a
bounded first-line preview, and a `truncation_hint` directing the caller to
`GetMemory`. Oversized metadata may also be omitted from that preview.
Continue with `next_page_token` as `page_token` until empty, even if the page
is shorter than requested. A token is opaque and bound to the owner, prefix,
depth, filters, body projection, and caller visibility class. A named Control
user can see project identity anchors; agents and children cannot. Tokens
cannot cross these two visibility classes, even for the same owner. Only the
page size can change. Invalid tokens, negative depth, invalid limits and
malformed timestamps return `CodeInvalidArgument`.

Filters combine with AND over the requested subtree before applying the page
limit. `expired_only` matches a non-null `valid_until` at or before the first
page's time. `unverified_since` matches `coalesce(verified_at, updated_at)`
strictly before its cutoff. `unread_since` matches a null `read_at` or one
strictly before its cutoff. `meta_json` applies JSONB object containment
(`memory.meta @> predicate`); malformed JSON or a non-object including `null`
returns `CodeInvalidArgument`. An empty string disables this predicate. Reuse
the same `meta_json` string for continuation. For these four predicates, a
successful response sets `filters_applied: true` on every filtered page,
including empty pages. Unfiltered pages and older daemons omit the marker.
Clients must require it on each page used to select memories for deletion;
the protocol epoch alone does not prove the daemon applied a filter. Equality is not stale; a present Unix epoch is a
cutoff, not an omitted filter. The expiry clock stays fixed across pages, but
rows are live, not from a transaction snapshot spanning requests. A mutation
can make a row after the cursor enter or leave the remaining results; inserts
or moves to a key at or before the cursor are not revisited. A tombstoned
cursor row still anchors the next page. Refresh from the beginning to see a
changed tree.

`MemoryTree` page lengths and filtered totals are not subtree counts. The
agent `memory_tree` outline takes its omitted count from the same SQL snapshot
as its previews, not from a Control page.

### Memory path pages

`MemoryPaths` lists path nodes strictly below `prefix` (empty selects the
owner root). A positive `depth` limits the levels returned; zero allows all
levels. Set `children=true` with `depth=0` for only the immediate child nodes.
For example, `prefix=work` in children mode returns `work.infra` even if
its only entry is a task at `work.infra.postgres`. Each node reports:

- `path`: its full dotted path, in ltree sort order.
- `memory` (field 5): whether a visible live memory has exactly this key.
  A node can also have children.
- `memories` and `tasks`: separate subtree counts, including the node itself.
- `updated_at`: the latest update across both sources at or below the node.

The response carries `paths` and `next_page_token`. Use `GetMemory` for a
specific node's body. With no paging options the listing is unpaged; for root
open or expansion, use `children=true`, `limit=200`, and no `page_token`.
The page has at most `limit` nodes and is subject to a 16 MiB wire budget.
A node too large to fit alone is refused rather than skipped. The unpaged
listing returns `CodeInvalidArgument` and no rows if the complete listing
exceeds 200 nodes or the same byte budget. Narrow the prefix, lower depth,
or send a positive `limit` and follow `next_page_token`.

For `DeleteMemoryTree.expect_count`, list the target's **parent** at depth 1
(or in children mode) and read the matching node's `memories`. The listing
never includes its prefix node. Do not sum overlapping subtrees or include
`tasks` in the confirmation count.

A paged read that exceeds its five-second deadline or PostgreSQL statement
timeout returns `CodeDeadlineExceeded` with `memory path page timed out`.
An unpaged read that exceeds the same deadline or statement timeout returns
`CodeDeadlineExceeded` with `context deadline exceeded`. Caller cancellation
returns `CodeCanceled`
in either mode. Children or a non-empty token defaults a zero limit to 200; limits
outside 0 through 200 and nonzero
`depth` in children mode are invalid.

A non-empty `next_page_token` is the only signal that more results are
available. The browser stores it per level. As in the conversation search
rail, cursor movement within `searchPrefetch` rows of that level's end can
send at most one next-page request, using the same options and the stored
token. While a request is in flight, movement cannot queue another. Append
the result without triggering another request on completion. This applies
to child paths and memory leaves, including paged `MemoryTree` views. There
is no pagination footer.

Pages after the first see current data; changes before the cursor are not
revisited. Tokens are opaque and bound to the owner, query (prefix, depth,
and mode), and caller visibility class. A named
Control user can see project identity anchors; agents and children cannot.
Tokens cannot cross these two visibility classes, even for the same owner.
Tokens are independent of page size and valid on the issuing daemon process.
On token refusal after restart or failover, refresh the node from the
beginning. No snapshot is kept between requests.

The path index is not filtered by staleness. Use paged `MemoryTree` for a
filtered listing of the entire selected subtree. For confirmation of a subtree
deletion, show the selected children-mode `MemoryPath.memories` and, once the
user confirms, send it as `DeleteMemoryTree.expect_count` with that row's
`path`. The aggregate covers the whole child subtree, even if it has no
memories directly at that path. No extra listing is needed. Loaded path or
memory preview row counts are not substitutes. The empty owner root is not a deletion
target. If the response contains `actual_count`, nothing was deleted. Show the
new count and require fresh explicit confirmation before retrying; do not retry
automatically. A same-count change is not detected.

`TreeChange` carries `kind` (`memory` or `task`), `path`, `op`,
`writer_child_id` (empty for a user), `first_line`, and `at` (a protobuf
timestamp). `first_line` is at most 120 runes; memory deletions leave it
empty. Memory operations include `put`, `edit`, `append`, `delete`, `move`,
`copy`, `restore`, and `delete_tree`. A move sends a source deletion and a
destination change; a restore sends a change at the restored key. A tree
rename emits `delete` at each old path and `move` (memory) or `updated` (task)
at each new path. A refused or rolled-back
transaction sends no changes.

An unlifted subtree deletion normally sends one `delete_tree` change at the
root; same-owner prefixes above, at, or below the root
match. Unlifted deletion rooted at exactly `projects` or `projects.<slug>`
instead sends one `delete` per committed key with no aggregate; it matches
prefixes at or above each key. Delete-by-ID batches and lifted tree deletions
also send exact key-only deletes on `WatchTree` (empty `first_line`, no batch
count). An exact `projects.<slug>.identity` change is visible only to the
named human owner, not child or top-level-agent subscribers. A named-user
Control bearer has the human view; the same bearer on MCP is a top-level
agent. Ownerless or unbound callers cannot subscribe. If a legacy backend
cannot supply committed keys for a project-root deletion, only the human
owner receives a root-only aggregate.

Any lifted delete or rename (including inverse) uses a fixed refresh prompt
for persistent child watches instead of per-key detail, regardless of size.
Restore uses that prompt only when it restores more than 25 memories.
The mutation enlists one durable inbox row in its own transaction per live,
same-owner child with an open watch matching an actual
visible affected path, including either endpoint of a rename. Overlapping
watches do not multiply rows; the writer and anchor-only matches produce no
row. The notice contains no changed keys, member text, count, or writer. It
bypasses the volatile per-key queue, and pending refreshes coalesce separately
from detail notices. Small unlifted operations retain ordinary child detail
and aggregate matching as above.

`WatchTree` still carries live details for these operations. Capacity is checked
per subscriber *after* scope and visibility filtering: admit the complete
matching visible operation batch or disconnect with `ResourceExhausted`,
without admitting a partial batch. On disconnect, resnapshot the tree and
resubscribe. The stream is daemon-local and has no replay; the durable child
inbox refresh is a separate delivery path.

Exact identity anchors are omitted before memory search results, tree and path
counts, and pagination for everyone except the named human owner on Control.
A keyed anchor read by an agent returns `PermissionDenied` regardless of whether
it exists; a by-ID read returns `NotFound`. The same user bearer on MCP is an
agent, not a human reader. The renderer may use owner-scoped anchors to
resolve or list project slugs but does not expose anchor keys, bodies or mapping
metadata. `RecallStatus.memories` counts all live memory rows across daemon owners,
including anchors, excluding tombstones. Named-user credentials and the local
credential-free Unix socket can read this diagnostic; child credentials cannot.
These row and notification rules do not guarantee privacy against aggregate
statistics, shared search ranking, or timing.

Committed task tool and Control mutations and child-exit sweeps
use `<ledger>.tasks.<handle>` as the path, the task name and first line of
its content as `name` and `first_line`, and the task notice kind as `op`.
Exit sweeps identify the exited child in `writer_child_id`. Reads, failed
mutations, verification-only writes, staged proposals and rejected proposals send
nothing. Refresh the authorized pending list to discover proposal changes.
The stream sees changes on the serving daemon only; refresh the tree on
reconnect. Like `StreamEvents`, an established child-token stream continues
when the child closes, still scoped to its owner's tree. Persistent child
subscriptions put changes into the debounced inbox as `memory` events,
excluding the writer. If the agent delivery queue fills (1024 changes), the
daemon logs a warning and drops new changes from that queue without affecting
writes or stream fan-out.

#### Owner isolation between users

Authentication answers *what credential shape is this*; it does not answer
*whose children are these*. A second, handler-layer classification does, and
every Control procedure is classed in it:

- **`ownerGuarded`** — the handler authorizes the named target through the
  caller's owner guard before any side effect: `Send`, `Kill`, `Close`,
  `GetChild`, `GetContextBreakdown`, `ListClaudeTools`, `ListAgentTools`, `GetHistory`, `SetBudget`, `SetSettings`, `SetRouting`, `Rename`, `Resume`,
  `SetLabels`, `SendFrame`, `GetStreams`, `ListTasks`, `Tag`, and `StreamEvents`
  for a child or subtree subject. `Spawn` guards `parent_child_id`,
  `carry_schedules_from`, and `adopt_children_from` when named, and so does
  `ListClaudeTools` for its planned `spawn` (the same three fields, and the
  daemon runs the same checks, including a fork source on the stored row). `fork_from.child_id` may name a closed
  child, which the guard does not know, so the daemon checks its owner on the stored row
  (`Controller.resolveFork`). The new child's owner stamp comes from the credential.
- **`ownerFiltered`** — the handler narrows its answer to children the caller
  owns: `ListChildren`, `Search`, `CloseAllExited`, `Status`, and
  `StreamEvents` with the `All` subject (a send-side wrapper drops every
  event whose `child_id` the caller does not own, and every event with an
  empty `child_id`). `CloseAllExited` travels as a predicate rather than a
  post-filter, because the loop that decides which children close — the age
  filter, the native cascade, persist-before-forget — is the Controller's.
- **exempt** — every other procedure, with the reason recorded per row above.
  `Untag` and `ListTags` are exempt rather than guarded because a tag row is
  keyed by the connection's OWNER (`pkg/tagsdb`), so there is no owner
  dimension left to authorize: a foreign tag id is not found, not forbidden.

The rules, in order:

1. A non-admin user credential sees and acts only on children it owns.
   Ownership resolves through `Controller.OwnerUserIDForChild`
   (`cmd/rafikid/controller.go`), the parent-chain attribution walk the proxy
   face already uses — never a raw row read, so a row's owner is its own
   `owner_user_id` stamp, or, for a row written before the stamp was
   inherited, the nearest owned ancestor's. The walk is what makes a
   descendant's owner the same as its tree's.
2. A lineage with **no owner anywhere** — every pre-column top-level row, and
   the anonymous unix-socket spawn shape — is **admin/UDS-only**: a non-admin
   user neither sees nor acts on it. Fails closed, and legacy rows are never
   backfilled.
3. Admin credentials and the anonymous unix socket keep full authority (no
   guard). Child credentials are unchanged here — `ChildScope` governs them
   (strict subtree for acts, widening to the owner for reads), and an owner
   guard is never resolved for one.
4. Foreign, unknown and unowned ids answer with ONE identical
   `PermissionDenied` text — `agent <id> is not owned by you; you may only
   view, steer or kill agents you own` — so ids cannot be probed. A refusal
   is always followed by "state unchanged": nothing is renamed, labelled,
   killed, queued or closed. An EMPTY `child_id` is the ordinary
   `InvalidArgument` every verb has always answered for a missing required
   field, and it is checked BEFORE the guard: it names no child, so it probes
   nothing, and answering it differently for a guarded caller would itself
   disclose which kind of credential is in use. `OwnerGuard.Authorize` refuses
   the empty id too, for a caller that reaches it.
5. `Spawn` guarded on `parent_child_id` is what keeps "descendants inherit
   the owner at spawn" true, which is what lets a cascade over an authorized
   target skip a per-descendant check.
6. `Search.scanned` stays a daemon-wide diagnostic counter (events examined,
   not hits returned); hit content and child ids are filtered.
7. Ownership is a LIVE-row property, because it resolves through the
   childstore. A CLOSED child has no row, so its former owner no longer
   reaches its history (`GetHistory`) or its task ledger (`ListTasks`) —
   the guard refuses it exactly as it refuses an unknown id, while the admin
   and the unix socket still can. This is the design's "an unresolvable
   conversation is not owned: refuse, never guess", and it is not a change
   from before owner isolation: `GetHistory` already answered
   `CodeNotFound` for a closed child, because `ConversationID` reads the
   same live store. A durable owner lookup is a follow-up, not part of this
   boundary.
8. Every procedure's class lives in `ownerIsolationTable`, and every
   exemption's reason in `ownerExemptReasons` (`cmd/rafikid/connect_ownerguard.go`),
   enforced by `TestControlOwnerIsolationCoversEveryProcedure`: a new RPC
   cannot land without an isolation decision, and an unjustified exemption
   fails the build.

The guard itself is `connectapi.OwnerGuard`. `main.go` wires it through
`Server.SetOwnerGuardSource(ctrl.ownerGuardFor)`, alongside the child-scope
source it complements, and handlers consult it after their `childScope` block
and before any side effect. It is deliberately separate from `ChildScope`:
`ChildScope` is a caller's POSITION in the tree (a child credential's subtree
authority for acts, widening to its owner for reads), and a user has no
position — handing one a `ChildScope` would
make `Spawn` force an empty parent and change the script verbs' behaviour.

#### Who may call what (the provenance gate)

Every Connect mount of the Control service — the proxy face's route and the
local socket — composes its interceptors through `connectControlRoute`
(`cmd/rafikid/connect_policy.go`), which appends ONE policy interceptor,
`connectPolicyInterceptor`, and then ONE stream-revocation interceptor,
`streamRevocationInterceptor` (`cmd/rafikid/stream_revoke.go`) — innermost,
behind the policy gate, so a call the gate refuses never registers. The
policy interceptor resolves each procedure's policy from a `procedure →
policy` table (`controlPolicyTable`) whose coverage over the generated
Control service descriptor is pinned by
`TestControlPolicyTableCoversEveryProcedure` (`cmd/rafikid`): a new RPC
cannot land unclassified, because the test fails until the table gains an
entry, and a name the table holds that the descriptor does not fails too.
The table's miss-default is `userOnly`, so a gap can only over-refuse, never
admit.

The stream-revocation interceptor is the cut side of the policy gate. Every
ADMITTED server-streaming handler whose caller presented a real user token
registers under that token's id in one per-daemon registry; a unary call
registers nothing (it is bounded and re-authenticates next time), and
neither a child credential nor an anonymous local-socket caller does — a
child's streams already die with its control connection. Revocation through
the daemon's own paths (`RevokeToken`, `RemoveUser`/`UserRm`) cancels the
matching streams immediately, and the client whose stream was cut sees
`canceled` rather than a bare EOF. It is immediate for NEW requests too: the
registry's revocation paths purge the daemon's auth cache
(`UserTokenAuth.ForgetToken`/`ForgetUser`) BEFORE the cut, so a stream
re-opened in the same instant re-authenticates against the store — where the
revocation is already committed — and is refused, instead of re-registering
under an identity still cached from the revoked credential. The residual is
a request whose store read predates the revoke's commit: it can re-insert a
warm entry for one TTL, but only for the span of that single in-flight read —
the same class of race a stream registration already has against the cut.
What the registry cannot see is revocation written to the database behind
the daemon's back — `rafikid user token revoke` on the host — so on such a
token open streams run on (a documented limitation, not a deliberate choice:
the host CLI has no channel to the running daemon) and new requests stop
within the auth cache's ≤5s window (`server.DefaultAuthCacheTTL`). Token
expiry does not cut an open stream, deliberately — expiry is a property of
time, not an act by anyone; the expired token's next request re-checks the
store and is refused.

| Policy | Meaning | Procedures |
|---|---|---|
| `userOnly` (the default) | Requires a real user credential; or no identity at all (the unix socket's local trust). One departure: `Notify` ALSO admits a `{notify}` token (`ProvenanceNotify`), by a branch ahead of this table; see "The gate distinguishes four credential shapes" | `Rename`, `Notify`, `SetSettings`, `ListClaudeTools`, `ListAgentTools`, `ListExecutors`, `ListSkills`, `GetSkill`, `DeleteSkill`, `SetSkillEnabled`, `AddRepo`, `ListRepos`, `RefreshRepo`, `SetRepo`, `RemoveRepo`, `RecallBackfill`, `RecallStatus`, `RenderMemory`, `ConversationReview`, `ConversationFindings`, `DarajaLaunch`, `DarajaSend`, `DarajaWatch`, `BanProvider`, `UnbanProvider`, `SetRoute`, `DeleteRoute`, `PutModelAlias`, `DeleteModelAlias`, `Resume`, `CloseAllExited`, `SetLabels`, `Status`, `Search`, `ShutdownDaemon`, `ModelInfo` (no; see `anyCaller`), `ConversationStats`, `EnrollExecutor`, `CreateExecutor`, `LabelExecutor`, `DisableExecutor`, `EnableExecutor`, `DeleteExecutor`, `ExecutorSession`, `CreateUser`, `ListUsers`, `RemoveUser`, `UpdateUser`, `MintToken`, `ListTokens`, `RevokeToken`, `BeginProviderLogin`, `CompleteProviderLogin`, `DeleteProviderCredential`, `GetStreams`, `SendFrame`, `AddTasks`, `UpdateTasks`, `DropTask`, `ClaimTask`, `ReleaseTask`, `SetTaskBlockedBy`, `SetTaskName`, `SetTaskContent`, `TaskFrontier`, `ListLedgers` |
| `namedUser` | Requires a real user credential with a durable user ID, even on UDS. Admin authority never widens the owner scope. | `ListPendingMemories`, `ApproveMemory`, `RejectMemory`, `PutProjectIdentity`, `ListMemoryTrash`, `RestoreMemory`, `PutSecretDefinition`, `DeleteSecretDefinition`, `ListSecretDefinitions`, `PutSecretValue`, `ImportSecretDefinitions`, `PutProviderKey`, `ListProviderKeys`, `SetDefaultProviderKey`, `DeleteProviderKey`, `SetBackgroundSpend`, `GetPushSetup`, `PutPushDevice`, `ListPushDevices`, `DeletePushDevice`, `TestPush`, `ReportActivity`, `WatchNotices`, `SeeNotice`, `PutMcpDefinition`, `ListMcpDefinitions`, `DeleteMcpDefinition`, `TestMcpDefinition`, `AnswerQuestion`, `AnswerGroup`, `WatchQuestions` |
| `namedUserOrChildToken` | A real user credential, OR a per-child credential the daemon's own asking-capable check admits: registered, non-native, kind `fundi` or `claude`, no `rafiki/parent` label, non-empty owner, all from ONE snapshot of the caller's child row per call (`askingCapable`, `cmd/rafikid/questions.go`). The anonymous socket, the per-boot secrets and a `{notify}` token are refused. The handler refuses a named user on the two asker-only verbs (only an agent asks), and the same check gates the MCP face's six question tools, so the two faces admit the same children | `ListQuestions`, `GetQuestion`, `CreateQuestion`, `UpdateQuestion`, `WithdrawQuestion`, `ReplyQuestion` |
| `anyCaller` | Read-only, non-scoped; child credentials included | `ListModels`, `ListPresets`, `GetPreset`, `GetRateLimitStatus`, `ListProviderBans`, `ListRoutes`, `ListModelAliases` (the caller's OWNER's rows), `ModelInfo`, `ModelRoutes` |
| `childScoped` | A per-child credential may call these on its own subtree (acts) or within its owner (reads): the gate admits `ProvenanceChildToken` only, and the handler bounds it; ACTS through `ChildScope.Authorize`'s strict stored parent chain via `childstore.IsDescendant` (`connectapi.Server.SetChildScopeSource`, implemented in `cmd/rafikid/connect_childscope.go`), the caller itself refused (a child is not a descendant of its own id), unknown ids refused with the same answer; READS through `AuthorizeRead` (`canReadChild`, `cmd/rafikid/owner_read.go`: the caller's subtree OR another agent of the same non-empty owner, one identical refusal for a foreign owner, an unknown id and an ownerless lineage, and an ownerless caller keeps subtree-only reads). `Send` goes through `ChildScope.AuthorizeSend`: a caller whose stored kind is `fundi` or `claude` follows the agent-message rules (any readable agent but itself, no `ABORT`, no `where=child` step; "Agent messages" below), a registered `script` child uses `Authorize`, and any other sender is refused. `Spawn` forces `ParentChildID` to the caller's own id; the child-spawn admission, whose depth/children/budget checks read the parent's grant through it; and a credential that names no child cannot spawn at all, since an empty forced parent would be the top-level spawn shape. `ListChildren` answers the subtree, or with `scope=OWNER` the caller's owner's readable agents too (`OwnedChildren`, each row's `in_subtree` set); `StreamEvents` refuses the `All` subject and any non-descendant subject; `ListTasks` admits `ledger` or `scope_under` in the caller's own owner namespace. A per-child secret without a user owner is refused by authentication. Legacy `conversation_id` and `owner_child_id` stay bounded to self or descendants; an unfiltered child request is refused. The source never resolves nil (the operator path) for a child-shaped credential; the empty-ChildID and vanished-row shapes resolve an always-refusing scope; and the daemon wiring is pinned end to end by `TestConnectChildScopedOnTheConnectPlane` (`test/integration`). The three script-hub verbs (`Report`/`Receive`/`SetResult`) resolve the caller's position from the credential rather than authorizing a target, and `Report`/`SetResult` admit ANY child credential; script or LLM, the LLM kinds reaching them through the `agent_report`/`agent_result` tools: `Report` acts outward on the caller's own parent (a top-level child appends to its own event log), `Receive` and `SetResult` are strictly self-only; `Receive`'s `child_id` is an identity self-check, not a subtree call, and both verbs refuse any caller that resolves to no child scope (a user credential has no position in the tree for a self-position verb to act on). `SetBudget` from a per-child credential is NOT operator authority: after the subtree check it applies `agent_set_budget`'s rule (`Controller.SetChildBudget`; direct parentage, bounded by the caller's own remaining grant). `SetRouting` from a per-child credential is bounded to `prefer`/`sort`/`quant`/`exclude`: `Controller.SetChildRouting` refuses `only=` from child provenance (it bypasses provider bans) and never clears an operator's `only`/`exclude`/`nodata`/`zdr`. The conversation reads `ConversationSearch`/`ConversationExport`/`ConversationQuery` answer a per-child credential from its OWNER's whole conversation corpus when its lineage has an owner (`insights.ScopeOwner`; a child of an admin reads that admin's own conversations, never the daemon's), and from its own subtree (`insights.ScopeSubtree`, the MCP face's `conversation_*` boundary) when it has no owner; a conversation outside it answers not-found. `ListPymodules`/`GetPymodule`/`PutPymodule`/`DeletePymodule` read and write the owner's corpus, exactly as the MCP face's pymodule tools do. `PutPreset`/`DeletePreset` admit only a TOP-LEVEL child (no parent; the operator's own session); a parented or unknown child is refused `CodePermissionDenied` by `connectPresets.authoringChild`. `CreateSandbox`/`RemoveSandbox` admit a per-child credential on its OWN containers: creates are clamped and bounded by the launcher's declared mount roots, and a remove is bounded to a row the caller or a descendant created (`childstore.IsDescendant`); the Controller enforces both, since the gate admits by credential kind alone and a sandbox ref carries no subtree to check. `SyncPath`/`SyncRepo` bound a per-child credential to the executors it can REACH: its effective executor set, plus the sandboxes it or a descendant created, one it owns, or a subtree-scoped one owned by an ancestor. A SANDBOX executor is reachable only through a permitted sandbox row; never by selection; and each named endpoint is resolved across every lookup pass (sandbox name/id, exact machine label, exact id, trailing id fragment), deduped by executor id and REFUSED as AMBIGUOUS when more than one distinct executor matches, so a sandbox named like a machine label makes that label ambiguous rather than letting it capture a request. `overwrite` is allowed only when the destination row says `isolation=container`. `InstallExecutor`/`UninstallExecutor` bound a per-child credential to what it can already reach: an install goes only through a LAUNCHER in the caller's effective executor set (the gate admits by credential kind; `Controller.resolveInstallLauncher` intersects the launcher with `binder.Reachable` and fails closed on an unreadable reach), and an uninstall only removes a recipe whose installer is the caller or an ANCESTOR of it (`installedByLineage`); a sibling's or a descendant's install is refused with the same text as a foreign row. `Tag`/`Untag`/`ListTags` bound a per-child credential through the Controller's tag authority, not the gate: it sees the tags `tags.InScope` admits (lineage tags whose scope root is the caller, one of its ancestors, or one of its descendants; its tree's tree-scope tags; its owner's owner-scope tags), may fork from those, and may move or untag only a tag it or an ancestor created; while the tag store is owner-keyed, so a foreign tag id is not found rather than forbidden | `GetHistory`, `StreamEvents`, `Send`, `ListChildren`, `GetChild`, `GetContextBreakdown`, `Spawn`, `Kill`, `Close`, `SetBudget`, `SetRouting`, `ListTasks`, `Report`, `Receive`, `SetResult`, `ConversationSearch`, `ConversationExport`, `ConversationQuery`, `ListPymodules`, `GetPymodule`, `PutPymodule`, `DeletePymodule`, `PutPreset`, `DeletePreset`, `CreateSandbox`, `RemoveSandbox`, `SyncPath`, `SyncRepo`, `InstallExecutor`, `UninstallExecutor`, `Tag`, `Untag`, `ListTags` |
| `ownerScoped` | A per-child credential may call these as its OWNER: the gate admits `ProvenanceChildToken` only (the per-boot shapes stay refused); the handler resolves the owner's NON-admin identity (`recallOwner`, `cmd/rafikid/recall.go`), so conversation-derived reads cover only the owner's rows, never `Scope{All: true}`, even for an admin's child, and memories are the owner's own. The surface a fundi child's `recall`/`memory_*` tools already have, and what the MCP face gives a claude child. `ListSandboxes` answers the caller's owner's live sandboxes the same way, keyed on the owner's user id, so a local (unix-socket) caller, whose identity is empty, sees only that local identity's sandboxes, never an admin's whole fleet. No subtree check | `Recall`, `RecallContext`, `GetMemory`, `MemoryTree`, `WatchTree`, `PutMemory`, `PutMemoryGuarded`, `DeleteMemory`, `EditMemory`, `AppendMemory`, `VerifyMemory`, `MemoryPaths`, `MoveMemory`, `CopyMemory`, `DeleteMemoryTree`, `DeleteMemories`, `MoveMemoryTree`, `ListSandboxes` |

#### Reads and agent messages widen to the owner; other acts stay on the tree

A per-child credential's target scope depends on the operation, and the split
is the same on Connect and on the MCP face:

- **Acts** (a script child's `Send`, `Kill`, `Close`, `SetBudget`,
  `SetRouting`, `Spawn` into a parent) stay on `ChildScope.Authorize`'s strict
  subtree: the stored parent chain, the caller itself and unknown ids refused.
  Acting on an agent is bounded by who spawned whom.
- **Reads of other agents** (`GetHistory`, `GetChild`, `GetContextBreakdown`, `ListChildren` with
  `scope=OWNER`, and the MCP `agent_view`/`agent_list`) go through
  `ChildScope.AuthorizeRead`, implemented by `canReadChild`
  (`cmd/rafikid/owner_read.go`): a target is readable when it is in the
  caller's subtree OR resolves to the caller's own NON-EMPTY owner. A child
  with no owner anywhere in its lineage — e.g. one spawned from the anonymous
  unix socket — keeps subtree-only reads. A foreign owner, an unknown id and a
  target with no owner anywhere in its lineage all answer the ONE identical
  `CodePermissionDenied` text, so ids cannot be probed, and a scope for a
  vanished child refuses every read and lists nothing.
- **Agent messages** (`Send` from a child whose stored kind is `fundi` or
  `claude`) use the same target predicate as reads of other agents, but refuse
  the caller itself; see "Agent messages" below.
- **Conversation reads** (`ConversationSearch`/`ConversationExport`/
  `ConversationQuery`) are wider still: a child whose lineage has an owner
  reads that owner's WHOLE conversation corpus (`insights.ScopeOwner`), which
  includes its own, its subtree's and other agents' conversations alike, and
  a child of an admin reads that admin's own corpus, never the daemon's. Only
  an ownerless lineage falls back to the subtree selector.

`ListChildrenRequest.scope` picks the agent-list view. `LIST_SCOPE_UNSPECIFIED`
(0) is the unset sentinel, not a meaningful default: it resolves to what the
caller got before the field existed (a child credential: its own subtree), and
`LIST_SCOPE_SUBTREE` asks for the same. `LIST_SCOPE_OWNER` adds the caller's
owner's other live agents. Every value is a no-op for the unix socket, admin
and user credentials, whose root is already everything they may see, and an
unrecognised value is `CodeInvalidArgument`. `ChildSummary.in_subtree` is
`optional` and set only on a child caller's `OWNER` list: `true` for the
caller's own subtree, `false` for its owner's other agents, which fundi and
claude callers can read and message but not manage. It describes ancestry,
not message permission, and is absent on every other list because `false`
would be a claim about callers it does not apply to.

Two read limits follow from the live childstore. `agent_view` reads LIVE rows
only, so a CLOSED agent is not viewable through it; its conversation is still
readable with `conversation_export`, which goes through the conversation
corpus rather than the childstore. The same is true of `GetHistory` and
`GetChild` for a closed child: closure removes it from the live childstore, so a
child caller's `AuthorizeRead` and a user's owner guard both refuse it exactly as
they refuse an unknown id. `GetChild` with `include_closed` reads the row that a
closed child leaves in the database instead (`Controller.GetClosedChild`): a user
gets its own closed children, a child caller those of its owner, and every other
id falls through to the live rules and their refusal.

The gate distinguishes four credential shapes:

- **No identity** (nil) — the unix socket's anonymous caller. The socket
  itself is the credential (admission happened by filesystem permission), so
  the gate passes it, as before the gate existed.
- **A user credential** (`ProvenanceUser`) — passes every procedure.
- **A notify-scoped credential** (`ProvenanceNotify`) — a user token whose
  capability set is exactly `{notify}`: admitted to `Notify` and to nothing
  else, every `anyCaller` read included. It is checked FIRST, before the
  anonymous/user early return and before any `anyCaller` admission
  (`authorizeControlProcedure`, `cmd/rafikid/connect_policy.go`), because it
  is neither a user nor a child credential and the table alone could hand it
  a read if a verb were ever reclassified. `IsUserCredential()` is false, so
  every operator and admin check refuses it unchanged; it still names its
  owner (`UserID`), which is what `Notify` resolves `target` against. The
  proxy face's `UserTokenAuth.Middleware` applies the same confinement one
  layer earlier and wider — any path but `/rafiki.v1.Control/Notify` is
  `403` with body `notify-scoped token may only call /rafiki.v1.Control/Notify`
  — which is what closes `/v1/messages`, `/v1/messages/count_tokens`,
  `/v1/chat/completions` and `/mcp` to such a token as well.
- **A child credential** — everything else an identity can resolve to:
  `ProvenanceChildToken` (a per-child secret), `ProvenanceChildAttributed`
  (the per-boot token plus `X-Rafiki-Session`), and the empty `Identity{}` a
  bare per-boot token resolves to. Refused with `CodePermissionDenied` on
  every `userOnly` procedure, and on `childScoped` or `ownerScoped`
  procedures for every shape EXCEPT `ProvenanceChildToken` — whose subtree
  reach (childScoped) or owner's data (ownerScoped) the handler layer then
  bounds, per the table above. The refusal names the procedure and the
  credential kind, never the secret; without bounds, only the `anyCaller`
  reads admit a child credential.

A token row's capability set becomes a provenance in ONE place,
`identityFromStoreRow` (`pkg/server/usertoken.go`), and only two shapes are
honoured: SQL `NULL` (nil slice) is `ProvenanceUser`, and exactly `{notify}`
is `ProvenanceNotify` with `IsAdmin` forced false whatever the row says. Any
other non-NULL set — `'{}'`, `{notify,notify}`, `{notify,admin}`, an unknown
name — is refused as an INVALID TOKEN (`users.ErrNotFound`, the unknown-token
path): `401` on the proxy face, `Unauthenticated` `invalid auth token` on the
Connect mounts. It is never collapsed into full authority, and "narrowed to
nothing" never silently becomes "narrowed to notify". A `{notify}` row that
names no user is refused the same way, so a notify identity is never read as
the ownerless caller. The resulting identity — provenance included — is what
the auth cache stores, so a cache hit is confined identically.

The set itself is the column `conversations.user_token.capabilities`
(`TEXT[]`, migration `0055_user_token_capabilities`), and it is tri-state:
SQL `NULL` = full user authority (every token minted before the column
existed), `'{}'` = nothing, `{notify}` = `Notify` only. `nil` and the empty
slice are DIFFERENT answers and neither is normalized into the other. There is
deliberately no `CHECK` constraint — `users.ValidCapabilities` validates at
mint time instead, so a later capability needs no migration — which is also
why a hand-written SQL row can hold a set the daemon will refuse.
Capabilities are populated from the token ROW only, inside
`Store.Authenticate` — never a request field, the same rule as the admin
bit — and an `origin "oidc"` token cannot carry one at all
(`usersdb.MintToken`), since a narrowed login credential would be a login
that cannot act. Enforcement is in two layers: `identityFromStoreRow` turns
the row into a provenance at authentication (so a set the code does not
understand fails at the door, and `IsAdmin` can never survive a narrowing),
and the resulting provenance is then confined at BOTH faces —
`authorizeControlProcedure`'s first branch on the Connect mounts, and
`UserTokenAuth.Middleware` on every non-Connect face. Nothing on the
Connect wire carries a capability: neither `MintTokenRequest` nor `TokenRow`
has a field for it, so a `{notify}` token is minted only by the host CLI
(`rafikid user token mint --capability notify`, `docs/agent-cli.md`) and
seen only by `rafikid user token ls`.

**Deploy order.** A binary that predates `0055` does not select the column, so
it reads every token as `NULL` — full user authority, including a `{notify}`
row. Mint notify tokens only AFTER every daemon sharing the database runs this
version, and revoke them BEFORE rolling any daemon back.

This gate exists because every claude child holds a child credential in its
environment (`ANTHROPIC_AUTH_TOKEN`, `RAFIKI_MCP_TOKEN`) — as does every bash
command the model runs — and before the gate only `Spawn`, `ListExecutors`
and the conversation verbs checked provenance: one curl from inside any
child could kill any sibling tree, lift any budget, or rewrite the presets,
skills and pymodules every future agent loads. `scopeFor` (the conversation
verbs' scope derivation) refuses a child credential itself. The MCP
agent-control surface (§2.4) has its own entitlement gate, and its per-child
bindings are scoped too: agent reads and conversation reads to the child's
OWNER (its own subtree, its owner's other agents, and its owner's whole
conversation corpus) while acts stay on its subtree, the recall/memory
surface owner-scoped to the child's owner, and preset authoring limited to
top-level children — see `mcp_face.go`'s `getServer`.

Admin gates ride ON TOP of the policy table, in the handler: `CreateUser`,
`UpdateUser`, `ListUsers`, `RemoveUser` and the provider-ban mutations
require an admin
user credential (or the anonymous local socket, where the socket itself is
the credential) — `requireUserAdmin` / `requireBanAuthority`
(`cmd/rafikid/connect_users.go`, `connect_providerbans.go`) refuse before any
store call, so the ordering is pinned (`TestUserRPCsRefuseNonAdmin`) and a
non-admin user, a child-attributed identity and a per-child token are all
refused `CodePermissionDenied`. The token RPCs (`MintToken`, `ListTokens`,
`RevokeToken`) are userOnly at the gate but deliberately NOT admin-gated in
the handler: a user manages its OWN credentials — another user's name on any
of them requires admin (`resolveTokenTarget`, `cmd/rafikid/connect_users.go`),
and on the anonymous local socket a target username is required, since there
is no caller to default to.

#### Third-party notifications (`Notify`)

`Notify` is how a third party wakes ONE agent, by name. `target` (trimmed; an
empty one is `CodeInvalidArgument`, `target is required`) is resolved with
`childstoredb.Store.NameHolder` — exactly the predicate
`child_sibling_name_live` indexes (§"Child names are unique among live
siblings") — among the CALLER OWNER's live, non-closed TOP-LEVEL children. No
such agent is `CodeNotFound` (`no live top-level agent named %q`).

The owner comes from the connection identity, never from a request field: a
nil identity (the unix socket's local trust) addresses the ownerless rows
(`owner_user_id IS NULL`), a user credential or a `{notify}` token addresses
that user's own agents (`ProvenanceNotify` still carries its `UserID`), and
any OTHER non-nil identity — one carrying no user id — is refused
`CodeInvalidArgument` (`notify requires an owner: the caller's identity
carries no user id`) before the store is touched. It is never resolved as the
ownerless namespace, which in practice means somebody else's agents; and it
is `invalid_argument` rather than a retryable code on purpose, so a gateway
does not re-post the same event forever against a defect no retry can fix.

The payload is validated by `pkg/notify` (shared by the daemon and the
gateway) BEFORE anything is looked up, and a violation is refused, never
truncated:

| Part | Rule |
|---|---|
| `source` | required, `^[a-z0-9][a-z0-9._-]{0,63}$` |
| `key` | empty, or `^[A-Za-z0-9][A-Za-z0-9._:/-]{0,127}$` |
| field name | `^[a-zA-Z0-9_.-]{1,64}$` |
| field value | valid UTF-8, no NUL byte, at most 4096 bytes |
| fields | at most 32, encoded as a JSON object of at most 16384 bytes |

Zero fields is valid and encodes as `{}`. The delivered fragment is the
agent's prompt, exactly (`received` in UTC as `time.RFC3339`; an empty `key`
renders as `""`):

```
<notification origin="third-party">
{"source":"SOURCE","key":"KEY","received":"RECEIVED","fields":FIELDS_JSON}
</notification>
```

The element carries only the constant `origin`; every variable value is in
the one JSON body, so `encoding/json` is the only escaper in play and the
charsets above are input hygiene, not what keeps the frame intact.
`FIELDS_JSON` is `json.Marshal(map[string]string)`: sorted keys, and `<`, `>`
and `&` escaped, which is why no value can close the element. That is the WHOLE
promise `pkg/notify` makes — the frame stays three well-formed pieces whatever
a caller supplies. Content that reads as an instruction to the model still
reaches it as text, and nothing in the daemon can prevent that.

The fragment must additionally fit the event buffer's per-fragment cap,
`RAFIKI_EVENTBUF_MAX_BYTES_PER_FRAGMENT` (default 8192, inclusive). An
oversize one is `CodeInvalidArgument` naming both sizes — not a truncated
frame (a notification cut before its closing tag is not one) and not a
retryable code, since a retry cannot shrink a fixed payload.

Delivery is `eventbuf.Buffer.PushDurable` (`pkg/eventbuf`): the fragment is
persisted to the durable inbox under source `notify:<source>` — one
integration's burst coalesces as its own group — with the caller's `key`, in
prompt mode, and only then does the call return. A failed accept is
`CodeUnavailable` with nothing queued, so a sender that retries cannot produce
a duplicate. The write bypasses the inbox QUEUE
(`notifyAccepter`, `cmd/rafikid/notify.go`): the queue's validate step asks a
command-plane question (can this child still be sent to) and refuses an exited
child, while a notification has no client to answer to — its sender retries.
A KILLED target therefore still receives: `Kill` leaves the row live and the
name held, so the notification stays pending and is delivered when the child
resumes. Only `Close` drops it.

Before the backend is attached (`Server.SetNotifier`, which refuses nil like
every other `Set*` setter) `Notify` answers `CodeUnavailable` (`notifier not
yet wired`); on a daemon with no durable child store or no event buffer it is
`CodeUnavailable` too (`notify requires the durable child store`), as is a
store failure. It returns the child id it delivered to.

**What the sender can rely on, and what it cannot.** A `2xx` means the
notification is a durable row: nothing is acknowledged before `Notify`
returns. Past that:

- **`key` is last-write-wins within the pending batch.** A later notification
  with the same `(child, source, key)` REPLACES an earlier one that has not
  been delivered yet (`pkg/inbox/coalesce.go`) — a sender that wants every
  event delivered one by one must vary the key or leave it empty.
- **An empty `key` never coalesces.** Every unkeyed notification is delivered,
  as its own prompt.
- **A burst can arrive as an omission marker.** One delivered batch is capped
  by `RAFIKI_EVENTBUF_MAX_FRAGMENTS` (default 30) and
  `RAFIKI_EVENTBUF_MAX_BYTES_PER_FLUSH` (default 65536); content the caps cut
  from a batch arrives as `[N fragment(s) omitted]` rather than silently
  vanishing. A `2xx` per notification is therefore not a promise that every
  fragment's text is still there after a burst — spread a burst out, or key it.
- **A target mid-turn receives it after the turn**, and a target over its
  budget (or with an over-budget ancestor) has the row HELD pending rather
  than refused: it is delivered when the budget is raised
  (`budgetHalted`, `releaseHeldInbox`).

A `{notify}` token is the credential this verb exists for — it may call
`Notify` and nothing else (§"The gate distinguishes four credential shapes").
The gateway that holds one is `cmd/rafiki-hooks` (`docs/guide/webhooks.md`).

A leaked `{notify}` token is bounded in authority but not in effect, and that
is accepted for v1 (the design defers a per-token address whitelist): it can
enumerate its owner's top-level agent names by probing `target` (an unknown
one is `CodeNotFound`, a hit returns the child id), and every unkeyed
notification is a durable inbox row that wakes that agent and spends its
owner's LLM budget. There is no per-token rate limit or pending-row cap on
this path; a budget breach holds the row rather than dropping it.

#### Child names are unique among live siblings

Among an owner's NON-CLOSED children, a non-empty `name` is unique among
SIBLINGS — children of one PARENT, with top-level agents siblings under the
owner. Cousins (children of different parents) may share a name. `Kill`
keeps a name, because a killed child is resumable and its name still resolves;
`Close` (the tombstone) frees it.

The authority is the database index, never a pre-read (migration
`0054_child_sibling_name`, rebuilt by `0076_child_lineage_columns` over the
generated `parent_id` column). Both admission paths below pre-read with the SAME
emptiness test the index uses — `name == ""`, not `TrimSpace(name) == ""`, so
a whitespace-only name is admitted to the pre-read rather than passing it and
failing at the initial write. The index:

```sql
CREATE UNIQUE INDEX child_sibling_name_live ON conversations.child (
    coalesce(owner_user_id::text, ''),
    coalesce(parent_id, ''),
    name)
  WHERE closed_at IS NULL AND coalesce(name, '') <> '';
```

Both coalesces are load-bearing: `''` is the anonymous owner, and `''` is a
top-level child. `parent_id` is `GENERATED ALWAYS AS (labels->>'rafiki/parent')
STORED`, so one parent has exactly one spelling — 0076 rewrote the pre-rename
`fundi/parent` key, and a row carrying only that key (a daemon older than the
migration) groups as top level. A violation reaches Go only as
`childstore.ErrNameTaken` from
`childstoredb.Store.Upsert`, which matches the SQLSTATE *and* the constraint
name — every other `23505` on that table stays an internal error rather than
becoming a retryable name conflict.

Both admission paths pre-read with
`childstoredb.Store.NameHolder` (the same predicate, so index and query cannot
disagree), which is what turns the ordinary refusal into an answer the caller
can act on:

- `Spawn` (`claimSiblingName`, `cmd/rafikid/controller.go`) admits the name
after preset and routing resolution and BEFORE anything is minted, forked or
sandboxed, so a refusal starts no process. A taken name is
`CodeAlreadyExists` with `name %q is held by %s (%s); close it to reuse the
name` — the name, the holder's child id, the holder's status. Only the
daemon's TOOL spawners (`agent_spawn`, and the MCP face's spawn tool) set
`protocol.SpawnRequest.SuffixNameOnConflict`, which takes `<name>-2` …
`<name>-32` instead and refuses once all are held; the field is `json:"-"`,
and every operator surface — the CLI, the cockpit, Connect `Spawn` — passes
`false` and refuses. A store ERROR during the pre-read refuses the spawn (an
unchecked name must not run) as a plain error, not a name conflict.
- `Rename` refuses a name a DIFFERENT live sibling holds, with the same
`CodeAlreadyExists` message. Re-stating the child's own name is PERMITTED but
not a no-op: it writes the record, renames the linked conversations to that
name and emits `ChildRenamed`, exactly as any other rename does — the self
case is simply exempt from the conflict pre-read. A
child's OWN self-reported rename (the session name sniffer,
`handleChildRenamed`) is gated the same way and SKIPS a held name instead of
applying it: an unchecked name would make every later `writeRecord` fail
against the index, silently stopping the child from persisting its session id.
- `Notify` resolves `target` with the same `NameHolder`.

The index is also the BACKSTOP for the race a pre-read cannot close. A name
taken between the check and the child's INITIAL ROW refuses the spawn through
`abortSpawn`: the already-launched process is shut down and the in-memory
session, executor/daraja binding, MCP secret, inbox rows and script-output
coalescer are released, so no child runs without a row. That case answers
`CodeAlreadyExists` (`name %q was taken concurrently; retry`) — the one spawn
failure a caller can fix by retrying. `Rename` rolls its in-memory rename back
and answers the same way. Pinned by `TestSiblingNameRaceBackstop`,
`TestSiblingNameOperatorSpawnRefused`, `TestSiblingNameToolSpawnSuffixed`,
`TestSiblingNameKilledHoldsClosedFrees` and `TestRenameRefusedWhenSiblingHoldsName`
(`cmd/rafikid`), and `TestSiblingNameIndex*` / `TestNameHolder*`
(`pkg/childstoredb`).

**Deploying `0054`.** The migration does two things, and both matter to an
operator:

1. It RENAMES existing live duplicates so the index can build: in each live,
   non-empty-name sibling group the earliest `spawned_at` row (ties by
   `child_id`) keeps the name and the n-th later row becomes `<name>-2`,
   `<name>-3`, …; the conversations linked to a renamed row are renamed with
   it (all three arms). Nothing is deleted, and nothing records the original
   names — the down migration drops only the index, so a renamed child stays
   renamed (rename it back by hand if you need to).
2. It creates `child_sibling_name_live`.

The renames and the index build share one transaction, so a failure leaves the
database exactly as it was. Apply it with the daemon **stopped** — the
migration runs at boot, and a daemon that was already running keeps the renamed
children under their old in-memory names, so its next record write hits the new
index. For the same reason, upgrade **every daemon sharing the database
together**: one old binary left running after a new one has migrated is in
exactly that state. The rename pass also fails LOUDLY (a
`23505` naming the index, and then a daemon that will not start) if a
pre-existing sibling is already named `<name>-2`; the migration cannot pick a
winner, so rename that row by hand and boot again. Pinned by
`TestMigrate0054RenamesLiveDuplicates` (`pkg/store`).

#### Spawn's operator-only fields (15–29, 41–43)

`SpawnRequest` fields 1-14, 30-40 and 44-46 are the child-ALLOWED set
(`childAllowedSpawnFields`, `pkg/connectapi/verbs.go`): a caller with child
provenance may set them, and `Spawn` forces `parent_child_id` to the caller's
own id. Fields 15–29 (`config_dir`, `append_system_prompt`, `thinking`,
`no_session`, `resume_session`, `fork_session`, `extensions`,
`no_extensions`, `verbose`, `extra_args`, `skills_dirs`, `mcp_config`,
`env`, `record_requests`, `passthrough_auth`) are **operator-only**: a caller
with child provenance naming any of them is refused with
`CodePermissionDenied`.

Field 41 (`carry_schedules_from`) is **operator-only**. The source is owner-guarded
like `fork_from`; a foreign and an unknown child get the same refusal. It moves
open jobs to the new fundi or claude child independently of the history fork.
No open jobs is a no-op. A rejected move leaves both sets of jobs unchanged.

Field 42 (`adopt_children_from`) is **operator-only**. It reparents the named
same-owner child's open direct workers (running or exited) and updates the root
of their open descendants. It is independent of the history fork and schedule
source. The continuation cannot be under the adoption source. A sibling name
collision refuses the entire spawn; when both fields are present, schedules
and children move in the same transaction. Closed rows are not rewritten.
Adoption refuses workers on another daemon, children attached directly to the
source's native Claude Code Task process, sandboxed sources, and open subtrees
that would require retaining a closed intermediate as a live authority link.
On success `ChildSpawned.adopted_child_ids` invalidates the live rail grouping.
Historical conversation parents and already-addressed inbox rows do not move.

Field 43 (`provider_keys`, `ProviderKeys{keys: map<string,string>}`) is
**operator-only**. It selects which stored key each provider uses: provider name
to key name, or `central` for the daemon's own key. The message's presence is
the tri-state: absent means no explicit choice (the parent, source, preset,
default and central keys still apply), and a present empty message is an
explicit empty selection. An agent cannot choose, change, list or read keys;
the daemon also withholds `provider_keys` from preset reads and child summaries
returned to a child credential.

Field 44 (`mcp_servers`, `StringList`) is child-ALLOWED: a child can only
narrow what it inherited. It is the child's MCP server set as patterns (`all`,
a definition or central entry name, a glob, or `<server>/<tool>` for single
tools of a server; where several sets apply, a tool must be allowed by each),
TRI-STATE through the wrapper:
absent means the field is not stated (the preset, profile and inheritance
apply), present-and-empty means none, and a non-empty list is that set. Every
pattern is validated on the wire (`mcpdefs.ValidPattern`) and refused with
`CodeInvalidArgument` before anything is stored. `buildProtocolSpawnRequest`
(`cmd/rafikid/connect_adapters.go`) maps it onto the protocol request's
`MCPServers` / `NoMCP` fields: absent leaves both unset, present-and-empty sets
`NoMCP`, and a list sets `MCPServers`.

Fields 45 (`claude_mcp_servers`, `StringList`) and 46 (`claude_tools`,
`StringList`) are child-ALLOWED because they grant nothing the launch account
does not already have. `claude_mcp_servers` names which of Claude Code's own
MCP servers a claude child gets: server names, or `server/tool`.
`claude_tools` names its built-in tools. Both are TRI-STATE through the
wrapper: absent takes the preset's selection, then the daemon's default
(`claude_docs` for a top-level child and none for a subagent for servers;
`Skill`, `WebSearch`, `WebFetch` and `TaskStop`, plus Claude Code's file and
shell tools in native workspace mode, for tools); present-and-empty means
none; a list is that selection; and the single entry `all` keeps everything.
Both are refused for a kind other than claude. `buildProtocolSpawnRequest`
(`cmd/rafikid/connect_adapters.go`) copies both pointers verbatim onto
`protocol.SpawnRequest`, and the snapshot-to-summary mapping copies the
stored selection back onto `ChildSummary` (§"Claude's own tools").

Field 30 (`skip_derived_index`) is child-ALLOWED despite sitting above that
operator-only range: it skips embedding and summarising this child's
conversations, and every descendant's — windows and BM25 search still work.
It is inherited down the subtree and never clearable beneath a parent that set
it, so it only reduces spend. `Spawn` ORs the request's value with the
parent's own (`inheritSkipDerivedIndex`, `cmd/rafikid/controller.go`); the
flag is stored on the child, so a resumed child keeps its stored value.

Field 31 (`sandbox`) is child-ALLOWED for the same deliberate reason:
`SandboxSpec` cannot express privilege. Host paths are bounded by the
launcher's declared `--sandbox-mount-root` (re-checked launcher-side, which
also refuses a source that is not a regular file or a directory — a socket
under a root would be a capability grant); volumes
are owner-prefixed, a child's memory/cpu/pids are bounded by the daemon's
`RAFIKI_SANDBOX_CHILD_MAX_*` caps (an omitted or 0 value takes the cap; an
OVER-cap value is REFUSED, never silently clamped), and the spec has no field
for a capability
(field 31 in `control.proto`'s comment, enforced by `pkg/sandbox.Validate`). A
child that may spawn may therefore also ask its own child to be provisioned
with a sandbox. See §"Sandboxes" on `CreateSandbox`.

Fields 32 (`fork_from`) and 33 (`from_tag`) are child-ALLOWED on the WIRE
only. The authority check is not the handler's — it holds no parent chain —
but `Controller.Spawn`'s: a child may fork just the children it could already
read, itself and its subtree, closed included. See §"Forks and tags" below.

Field 34 (`notify`) is child-ALLOWED because it only reduces notifications.
It is `"all"` or `"result"`; the empty string means `all` (today's
behaviour) and any other value is refused `CodeInvalidArgument` before
anything starts. The policy is stored on the child row
(`childstore.Session.NotifyPolicy`), set at spawn and changed afterwards only
by the operator's `SetSettings`; it is never inherited by a child's own
children, a resume never re-resolves it, and it is kept across resume and a
daemon restart. For a
`result` child the spawner is woken only when the turn ended with a recorded
`Result`, a question the child asked or revised since its last settle, or a
`LastTurnError`, when the child's own budget cap is breached, or when it exits
or fails (including "failed (daemon restarted)"); a plain turn-end settle and
the periodic heartbeats are dropped, and a question that was already open wakes
the spawner once rather than on every later settle.
A claude child's `LastTurnError` is the proxy's: a main-thread request that
failed upstream or mid-stream and was not followed by a successful one (see
"A claude turn's failure" below).
It never gates exit, failure or restart settles, budget breach steering,
executor-loss or job-exit fragments, or the child's own task-residue nudge,
and it does not change the display state: a launcher of a quiet child still
shows `waiting` on `children`.

Field 37 (`executors`) is the child's executor set: machine names or ids from
the spawner's own set, or the single entry `all` (only from a spawner whose own
set is `all`, never combined). Empty means the daemon chooses (the spawner's
home, else a copy of the spawner's set; a top-level spawn gets `all`). It is
child-ALLOWED, since a child can only hand on what it can already address, and
it decides the set when `executor_ref` or `executor_selector` are also sent.
`resolveSpawnExecutorSet` (`cmd/rafikid/executor_set.go`) fixes it on fresh
spawns only; a resumed child keeps the set on its row. The CLI flag is
`rafiki create --executors`. The model is in `docs/guide/executors.md`.

Field 35 (`home_executor`) is child-ALLOWED: it can only name an executor
already in the caller's reachable set, and the daemon refuses anything else.
`home_executor` is the preferred source for project context and skills. Every
workspace requests the child's `cwd`, with per-executor fallback. The home is not a default
for tool calls — with 2+ reachable, calls still name an executor, home included.
The daemon resolves a home at spawn, first match wins
(`resolveHomeExecutor`, `cmd/rafikid/home_executor.go`):

1. the request's `home_executor`. A miss REFUSES the spawn — naming the
   request's value and the reachable set — EXCEPT for a RESUMED child, whose
   `home_executor` is its own persisted label: that yields no home plus the
   not-connected warning instead, so a machine briefly offline never makes a
   child unresumable and never moves it to another machine silently.
2. `executor_ref`, when that executor is reachable.
3. the parent's `rafiki/home-executor` label, when that executor is reachable.
4. the single reachable executor.
5. the sole home-eligible executor where the child's `cwd` exists. Multiple
   matches leave home unset and produce a warning.

Before choosing a home for a fresh fundi spawn, the daemon probes the admitted
executors in parallel. If at least one answers and none can validate the
requested directory, the spawn is refused. If none answers, the child starts
unbound with a warning. A verified non-home executor can supply project
context when home cannot. `rafiki/home-executor` records the chosen home.

`SpawnResponse.warnings` carries the non-fatal diagnostics, one string each;
`Controller.Spawn` also logs every one at WARN, which is how a PARENTED spawn's
warning becomes visible at all (`agent_spawn`'s tool result carries none).
`ResumeResponse.warnings` carries diagnostics for explicit resumes. The daemon
also logs each diagnostic at WARN and publishes a child-scoped durable `warning`
event, including for internal respawns and abort restarts that have no Resume
response. This event does not acknowledge queued input or end a turn.

The texts, and what triggers each:

- `home executor <name> is not connected; project instructions were not
  loaded` — a named home (rule 1) that is no longer reachable (a resumed child's
  persisted home: no home is chosen and the child never moves to another
  machine), a home that resolved but could not be bound (the cause is appended
  as ` (bind error: …)`), or a bound home whose project tier could not be
  fetched.
- `no home executor: project instructions (CLAUDE.md) were not loaded; pass
  home_executor` — a multi-executor spawn with no `cwd` to probe, or a spawn
  with no reachable executor and no selection diagnostic to quote.
- `no executor available yet; the child starts unbound: <diagnostic>`: none of
  the executors in the child's own set is reachable right now (or the reachable
  set could not be read). A spawn selector that matches no member of the
  SPAWNER's set, live or an offline installed one, is refused at spawn instead
  (`executor set: spawn refused: …`), because the child's set is frozen from
  what the selector matches. The suffix is selection's `explainNoMatch` text, the same error the child's
  workspace tools report until one connects.
- `cwd <path> exists on <names>; pass home_executor to choose where project
  instructions come from` — more than one executor holds the `cwd`; none
  becomes home and the probe's workspaces are released.

These warnings do not fail the spawn. `home_executor` is read only for
`fundi` children: a `claude` or `script` child that carries it ignores it (a
Claude child's home is its launch executor's).

A model switch carries the source child's `rafiki/home-executor` label into the
fork (`switchSpawnRequest`, `cmd/rafiki/cmd_models_switch.go`; the cockpit's
switch does the same, and both also carry the source's preset with
`preset_kind_override`, since a switch forks as fundi whatever the source's kind), so the continuation keeps the machine its `cwd` and
`CLAUDE.md` came from. The value is sent VERBATIM: a carried home the fork
cannot reach is refused by the daemon, naming the executor, rather than dropped.

Field 39 (`pins`) is child-ALLOWED. It carries a repeated `PinSpec`: each
entry sets exactly one of `text` and `memory_path` and a nonempty `why`.
`agent_spawn` takes `pins: [{text | memory, why}]`, where `memory` is the
same path as `memory_path` on Connect. An explicit list accepts at most 32
entries; a malformed list is refused with the offending index.
Spawn pins have the same authority as the existing spawn prompt. They render
in the new child's system prompt at every launch under `## Pinned instructions`,
which does not identify who supplied them. The child's own notes render
separately under `## Your pinned notes (written by you; not instructions)`.
A fork also copies the source child's pins, including its own pinned notes.
All copied pins render under `## Pinned instructions` in the destination,
not under its own notes. Spawn must validate memory pins against the spawned
child's own memory access, not the caller's. An explicitly supplied memory
pin must resolve. A preset or fork memory pin that is unavailable may render
an unavailable marker, but still requires the destination child's memory-read
capability. Admission considers explicit spawn pins first, then the selected
preset's pins, then the fork source's pins. The first exact text or memory
path wins within its kind; deduplication and the total pin budget are applied
at admission, not when resolving the preset. Callers cannot set a pin's origin.
If retained launch snapshots fill the history cap, a relaunch, interrupt, or
fundi prompt refresh can still use the checked pin projection. It does not
record or claim a new active snapshot, so `pins()` reports active pins as
unknown. A refresh prepared at the cap can leave active pins unknown even if
the refreshed prompt is not installed.

The guard is enforced as the child-allowed SET, not a literal list of 15 —
so a NEW `SpawnRequest` field is operator-only by default. Adding one
requires an explicit decision: add its number to `childAllowedSpawnFields`
(and to the proto comment's child-allowed range) if a child should be able
to set it, or leave it unclassified and let
`TestSpawnRequestFieldsAreClassified` (`pkg/connectapi/verbs_test.go`) fail
until it is placed in one bucket or the other on purpose. The completeness
test is a reflection test over the generated descriptor: it fails the moment
a field number is in neither bucket. `thinking` (17) and
`append_system_prompt` (16) are labelled operator-only as a Connect-WIRE
policy, not a capability boundary — a child can already set both through the
tool plane (fundi/MCP `agent_spawn`, and any preset it can name, including
one it wrote itself) before this guard ever runs. The wire guard exists to
keep Connect at least as strict as the plane it replaced, not to claim these
two fields are otherwise unreachable.

#### Sandboxes

A **sandbox** is a container created by a launcher executor through its
declared `docker` proxy; it runs `rafiki executor serve` and enrolls as an
ordinary executor (see `docs/reference/executor-protocol.md` → "Sandbox
launchers"). There are two shapes. A **named** sandbox is created with
`CreateSandbox`, addressed afterwards by name or id, carries a TTL
(`RAFIKI_SANDBOX_TTL`, capped by `RAFIKI_SANDBOX_MAX_TTL`, both strictly
positive — a named sandbox ALWAYS expires), and is removed with
`RemoveSandbox`. A **spawn block** is `SpawnRequest.sandbox` (field 31): it is
unnamed, has NO TTL, carries a `scope` (`self` or `subtree`), and is tied to
the child it was spawned for (`owner_child`); its lifecycle follows the child.

- **A launcher is never chosen by default.** A create is refused
  `CodeInvalidArgument` when the creator's effective executor set contains no
  live executor advertising the `docker` proxy, when several do and no
  `launcher` names one, or when the chosen launcher declares no `--relay-dir`.
- **Binding is an ownership lookup, not selection.** A sandboxed child — and,
  for a `subtree` block, its descendants — binds to its sandbox through
  `controllerBinder.ChooseFor` and NEVER falls through to an ordinary
  executor, which would run it natively on a host the operator never offered.
  Child-owned sandboxes are dropped from ordinary selection candidates, so a
  `self` descendant (whose stored set names only the sandbox) resolves to
  nothing and fails closed. `subtree` admits descendants to the same container
  (concurrent workspaces separated by workdir only; no path scoping). A fresh
  `subtree` descendant binds on its FIRST (eager) bind — which runs before its
  own `conversations.child` row is inserted — because `ownedSandbox`
  (`cmd/rafikid/sandbox.go`) takes the spawning child's PARENT as an ancestry
  hint: `ChooseFor` passes the request's `ParentChildID` (daemon-written — a
  child-scoped caller's is forced to its own id), falling back to the child's
  stored parent label on a rebind/recovery. A `subtree` row is therefore
  eligible when its owner is the child, the parent, or an ancestor of either
  (`childstore.IsDescendant`). The hint is fail-closed: a wrong or empty one can
  only fail to find an owned sandbox, never admit an unrelated one. A
  descendant binds through this lookup, never through its stored executor set,
  which holds no other child's sandbox. Every `ChooseFor`, for every child, sandboxed or
  not, runs this lookup, so a bind now depends on the sandbox table; a store
  error fails the bind closed rather than reading as "not owned". The lookup is
  a single indexed read of the owner's live rows (`ListLive`, partial index
  `sandbox_owner_live`, migration 0048) with a 5 s budget.
- **A sandboxed child's cwd is a CONTAINER path.** `provisionWorkspace` sends
  the child's cwd as the Provision workdir, and the executor validates it
  exists in ITS filesystem view — for a sandbox, inside the container. A spawn
  block's cwd is therefore rewritten at `Spawn` to the sandbox's resolved
  `workdir` (the container root when the spec names none), overriding the
  inherited host cwd; a NAMED sandbox's workdir is resolved the same way in
  `provisionWorkspace` from the executor's sandbox row
  (`sandboxWorkdirForExecutor`, `cmd/rafikid/workspace_wiring.go`), because
  `Spawn` never sees a named sandbox's spec. Without this, an inherited host
  cwd does not exist inside the container and every workspace tool fails at
  Provision.
- **A sandbox's `owner` label follows its CREATOR, not the connection.** A
  sandbox created by a child is stamped with the creator child's attested
  `owner` label (the user's name), the way `attestOwner` stamps the child's
  own. Every child-provenance identity carries an empty `Username`, so
  deriving it from the connection would stamp the daemon's OS user on a
  child's sandbox — the same owner for two users' children, a cross-owner
  collision on the executor's `(owner, machine)` unique index.
- **Removal is keyed on the OWNING child.** `Close`/`CloseAllExited` remove
  the sandboxes the closing child OWNS — its own spawn block — and nothing
  else, so a block a live descendant owns itself is left alone. But a
  `subtree` block is SHARED: closing its OWNER tears its container down from
  under the owner's live descendants, which then fail closed (their next bind
  finds no connected sandbox). A half-created
  (`creating`) row is reaped once it is older than 30 minutes or, on the first
  sweep after a restart, when it predates that process; a childless spawn
  block is protected for the same 30 minutes (`Close` removes promptly; the
  reaper is a backstop). A container is removed before its executor row (a
  deleted executor row would make `unless-stopped` restart it in a loop), and
  a sandbox whose launcher is not live stays `removing` until it returns —
  UNLESS the launcher's executor ROW is also gone (a permanently dead
  launcher, or one removed from under the sandbox), in which case the row is
  tombstoned and the container is left to the orphan arm. That arm needs some
  OTHER live docker launcher on the same engine to remove it; with none, the
  container restart-loops (`unless-stopped`, its executor row gone so auth
  fails terminally) until one appears.
  `lost` is never silently recreated. The reaper is row-keyed by design —
  **two daemons must not share one Docker engine**, or they reap each other's
  sandboxes.
- **The credential is not a secret from its own sandbox.** The create body
  puts the sandbox's durable executor credential in the container's
  environment; the relay carries it untouched. The container is entitled to
  it — it is that executor's own credential.
- **Code is moved in and out with `rafiki sandbox sync` and
  `rafiki sandbox sync-repo`** (`cmd/rafiki/cmd_sandbox_sync.go`), the CLI
  faces of the `SyncPath`/`SyncRepo` verbs above. `sync
  <executor>:<path> <executor>:<path>` copies a tree or file, `sync-repo
  <executor>:<repo> <executor>:<repo> <branch>` moves one committed git branch
  as a bundle. The source's config and hooks are never read or run at the
  destination, and no credentials need enter the sandbox: the sandbox reaches
  the daemon through its own executor credential, and the client never dials a
  sandbox directly.
- **The fundi and MCP faces expose the sandbox verbs as tools** — here, next to
  each other, because neither face may drift from the other. `sandbox_create`,
  `sandbox_list` and `sandbox_remove` manage sandboxes; the two transfer tools
  mirror `SyncPath`/`SyncRepo`:
  - `sandbox_sync` (`src_executor`, `src_path`, `dst_executor`, `dst_path`;
    optional `overwrite`, `max_bytes`) copies a file or directory between two
    executors (`max_bytes` caps the tar STREAM, headers and padding included,
    while the reported `bytes` is regular-file content);
  - `sandbox_sync_repo` (`src_executor`, `src_repo`, `dst_executor`,
    `dst_repo`, `branch`; optional `force`) fetches one committed git branch
    between two repositories (fast-forward only unless `force`; a branch checked
    out at the destination is refused).

  The whole family materializes only when the daemon has a sandbox table (a nil
  `sandboxStore` declines it), and every call is bound to the caller's own
  child id and owner's NON-admin identity, so no tool argument can name another
  caller's executor. A child reaches only the executors and sandboxes `resolve`
  permits, and `overwrite` is allowed only when the destination executor's ROW
  says `isolation=container`. Tool definitions live in
  `pkg/fundi/tools/sandbox_sync.go`; the daemon bindings in
  `cmd/rafikid/sandbox_tools.go` and `cmd/rafikid/mcp_sandbox.go`.

#### `ExecutorSession`: the session-executor stream

`ExecutorSession` is a **server-streaming** RPC, and the stream's lifetime
IS the connection's — the property that replaced the framed session
executor's connection-scoped credential. The request carries only
non-gating fields (`name`, descriptive `roots`): owner, isolation,
workspace_mode and admits are all decided by the daemon from the
connection, because a client that could name them could grant itself
anything. The first streamed message is `ready`; after sending it the
handler blocks until the stream ends — from the client's side (disconnect
or cancellation, which is the eviction trigger) or from the daemon's
(`Server.Stop` during shutdown, which must not be held up by a live stream).
The daemon evicts a transient executor when the stream ends; `Open` is
called with the STREAM's context, not the request's, because that is what
the backend watches to know the session has ended.

Two answers, one selector. When a durable executor already covers this
machine and owner (matched on labels, never on self-report), the response
returns its `executor_id` with `run_local:false` and no ticket — the client
targets that executor and starts nothing of its own. That executor outlives
the client, which is what keeps an agent working after the operator
detaches. Otherwise the daemon mints a one-shot session ticket: the client
starts an executor, connects with the ticket, and the executor lives exactly
as long as the stream — no database row, no permanent credential. The
selector is `owner=<user>,machine=<name>` in both cases, so a child can move
between a durable executor and a transient one without its stored selector
ever changing.

`name` comes from the client's machine name (`$RAFIKI_EXECUTOR_NAME`, then
the name written by `rafiki executor name <name>`; a request with neither is
refused with `CodeInvalidArgument`) and is matched against the `machine`
trust label written at mint time — never against the executor's own account
of itself, which cannot gate anything. Like every other field on this
request, `name` does not gate access on its own: `owner` still comes from
the connection, so a client naming it can only ever narrow which of its OWN
executors it reaches. An executor enrolled before its profile carried a
token is labelled with the daemon's OS user and will not match spawns from
the authenticated profile — re-enroll from the authenticated profile, or
relabel `owner=`, so the two agree.

#### The raw child channel (`GetStreams`, `SendFrame`)

Deliberately raw — no event model, no parsing — because these are the faces
a human debugging a wedged child uses, not the ones an agent talks through
(children use `Send`). `GetStreams` reads a live child's raw stdin/stderr
capture: `which` is `in`, `err`, or `all` (empty means `all`; an unlisted
value is `CodeInvalidArgument`). `alive=false` means the child has already
exited — the caller falls back to the on-disk dump. `err` is never populated
for a live child by design: the stderr buffer is unguarded and racing the
reader goroutine, so live stderr is never served — it is available post-exit
via the on-disk dump. `SendFrame` forwards a raw child-protocol frame to a
live child's stdin verbatim; the daemon does not inspect it. Both are
userOnly: children speak the modeled verbs (`Send`, `Receive`, `SetResult`),
never the raw channel.

### Script children (kind `script`)

A script child is a child whose brain is a saved pymodule process instead of
an LLM. It gets everything a child already has — an id, lineage, labels, a
budget/depth/`max_children` grant, an inbox, `list`/`get`/`logs`/cockpit
presence, `kill` — and its control channel is real Connect over a per-child
unix socket.

**Spawning.** `Spawn` with `kind: "script"` and a `script` spec
(`repo`, `script`, `modules`, `args`). `repo` is `"local"` (the spawning
owner's own saved pymodules — the materializer reads the owner's rows, so a
module another user saved is not yours to run) or a registered repo's
name (executor-hosted; a locally hosted child refuses it). The three budget
pointers, labels, executor selector and a preset behave as for any other
kind; every fundi/claude-only field — model, provider, api_key, thinking,
tools, skills, MCP, prompts, sessions, `extra_args`, `prefill` — is refused
(`field "…" does not apply to kind "script"`), and a script-kind preset is
refused the same fields at save time (pkg/presets.Validate; the database's
own CHECK, migration 0040, backs it). A script child cannot be resumed: its
exit IS its result, so `Resume` refuses with "spawn it again".

**Entry points.** Two surfaces build this request, and neither adds a new
wire shape — they feed the same `Spawn` above. `pymodule_start` is the agent
tool: a fundi child materializes it from its registry whenever it has a
spawner (like `agent_spawn`), and on the MCP face it is gated exactly like
`pymodule_run` — only a per-child credential whose own row carries a live
executor binding gets it, so the delegate verbs of the pymodule family appear
exactly where the caller demonstrably operates in the executor world that
hosts scripts (the interactive human has the CLI and its `rafiki create`).
Its input is the spec itself (`repo`, `script`, `modules`, `args`) plus the
child furniture (`labels`, `max_cost`, `max_children`, `executor`, an
optional `cwd`); it returns the child id at once and takes no prompt. The
child's name defaults to the script's name, on both surfaces. The CLI verb is
`rafiki create -d --kind script --pymodule <repo>:<script> [-- args]` —
`--pymodule` is required, the after-`--` positionals are the script's argv,
a positional before `--` names the child, and the profile's default and the
remembered per-kind model are deliberately NOT sent (a script child has no
model; a typed `--model` still travels and the daemon's field refusal names
it). On a daemon with no executor pool the CLI's executor pre-flight is
TOLERATED rather than fatal: a script child does not need an executor (the
local fallback hosts it), so a lister that cannot answer leaves the field
blank for Spawn's routing to decide — ambiguity (several eligible executors)
still refuses, because the daemon would silently pick one.

**Hosting.** A script child is hosted where its pymodule cache is. The
daemon routes the spawn through `scriptExecutorRouted`: when an executor pool
is configured AND a live executor advertises `--launch script`, the child is
launched under daraja ON that executor; otherwise the local runner stays the
fallback — the daemon forks the pymodule on its own host. The routing
predicate is the SAME one `checkKindNarrowing` consults, so a child whose
set is not `all` is admitted exactly when it would launch on
the pool and refused when its fallback would fork on the daemon's host — the
two can never drift.

The executor-hosted path:

- The launch payload is a daraja `ChildSpec` with the `script` variant
  (`ScriptParams{repo, script, modules, args, env, child_secret}`). The
  EXECUTOR resolves it against its own synced pymodule cache at launch time —
  the same layout `SyncPyModules` (blob modules, with per-module venvs) and
  `SyncRepo` (checkouts) produce, and the same resolution
  `pymodule_run` performs: the script's venv python is the interpreter when
  one was built, the repo's single venv for a git checkout, `python3`
  (or `RAFIKI_PYMODULE_PYTHON` on the executor) otherwise. A name the cache
  does not hold is a `FailedPrecondition` refusal at launch, not a runtime
  surprise; a requirements block without a built venv is refused with
  `pymodule_run`'s readiness wording (including the build-in-progress case).
- `--launch script` implies the owner's pymodule corpus sync and repo
  refreshes on that executor (unless `--pymodules-sync=false` /
  `--repo-sync=false` is spelled explicitly) — a script host without
  the corpus hosts scripts that cannot resolve. The corpus is owner-scoped:
  the executor's `owner` label gates what it receives, and the spawn's owner
  must be the same user.
- Respawn is OFF for scripts. daraja's respawn loop exists for claude (a
  process whose value is its continuing conversation); a script's exit is its
  result, so an unexpected exit ends the daraja with it — the host emits the
  one `Exited` event, gives up, and the daraja process exits. The process
  does not die before the relay tail is out: on the host-gave-up path it
  waits (bounded by `darajaRelayTailGrace`) for the daemon to acknowledge the
  ended relay stream by closing the connection, so the final frames — the
  `Exited` a script's settle is computed from — cannot be lost to the process
  exit. A Restart of a script kind is refused semantically: the wire spec carries names, not the
  executor-resolved argv, and nothing that can call Restart ever calls it for
  a script.
- Every hosted child's stderr is RELAYED (the `stderr` arm on daraja's relay
  oneof) — a script's because the settle tail is computed from it, claude's
  because it is the only diagnosis a launch failure has (it feeds the
  `claude_launch_failed` error event, the daemon's exit log line and the
  per-child log dump). Both pipes are synchronous, and the daemon-side
  consumer drains stdout and stderr on their own goroutines (as `pkg/child`
  does) — a consumer that stops reading either pipe stalls the other.
- The per-child Connect socket moves to the executor: daraja serves
  `pkg/childsock` against the daemon's face — the address it already
  reverse-dials. A TLS executor dial verifies the same pinned certificate the
  executor itself dials with (`--pin-cert`/`--server-name` ride every
  launch); a socket-dialled executor proxies to the daemon's local Connect
  control socket. The child secret travels in the launch payload
  (`child_secret`) and then in the daraja process's environment
  (`RAFIKI_CHILD_SECRET`) — never argv, which `ps` renders world-readable —
  and is held in memory only, dying with the child. The script's environment
  is the executor's full environment minus every
  `RAFIKI_*`/`ANTHROPIC_*`/`OPENROUTER_*` variable (executor-set functional
  variables survive — the strip runs on the daemon, on the launch payload,
  and in daraja, all from the one list in
  `pkg/child.ScriptEnvStripPrefixes`), plus the forwarded `env`, the resolved
  `PYTHONPATH`, and the one channel: `RAFIKI_CHILD_CONNECT`.

A script spawn the local fallback cannot host — a non-`local` `repo`, or a
script/module declaring `# pymodule-requirements:` — is refused
`CodeFailedPrecondition` (reason `failed_precondition`) with a message naming the
fix: start an executor with `rafiki executor serve --launch script`.

The locally hosted fallback (no executor pool route, or no executor declares
the kind) forks on the daemon's own host, in its own process group, from the
daemon's state dir (`script-host/<childID>/`, 0700). Its environment is the
daemon's FULL environment minus every `RAFIKI_*`/`ANTHROPIC_*`/`OPENROUTER_*`
variable — no credential, no retired client socket, no child-id global — plus
a recomputed `PYTHONPATH` (script dir is `sys.path[0]`; each named module's
directory joins in call order) and exactly one control variable:

- `RAFIKI_CHILD_CONNECT` — the per-child socket path. NOT `RAFIKI_SOCKET` (a
  retired client variable and a hard CLI error).

The local runner resolves only the SPAWNING OWNER's own saved modules: a
a non-`local` `repo` is refused with a pointer to executor hosting, and so is a
requirements block without a venv (venvs live in an executor's synced cache,
not on the daemon host).

**The per-child socket.** The socket is the credential: the process never
sees a token, only a filesystem path it can reach and nobody else can. The
socket (`pkg/childsock`; on the daemon host
`<script-host>/<childID>/`, on an executor under rafiki's own
cache dir, dir 0700 / socket 0600, HTTP/1.1 AND h2c) reverse-proxies every
request to the daemon's WHOLE proxy face — the request path is preserved, so
the socket reaches the Connect route AND the LLM face — with the child's
per-child secret injected as `Authorization: Bearer …` — the same per-child
secret every other child credential resolves through (`ChildForMCPToken`) —
authorizing Connect verbs AND LLM-face calls attributed to the child and its
owner through the face's token middleware, after stripping any inbound
`Authorization`/`X-Rafiki-*` header, so a caller cannot smuggle a stronger
identity past the injection (and there is no upstream-relay path: the strip
removes what one would need). The socket is closed and unlinked when
the child exits, and the proxy's per-spawn bind deliberately does NOT touch
the process umask (it is process-global; the 0700 directory is the access
boundary). Any language with an HTTP client can speak to it: unary calls are
`application/json`, server-streaming (`Receive`) is enveloped
`application/connect+json`. When the daemon is unreachable (restarting), the
proxy answers HTTP 503 with a Connect error body naming code `unavailable` —
the typed signal a retrying client waits on.

**Messages.** A message to a script child lands in its inbox and the
`Receive` stream delivers it, one row per message. A send from a fundi or
claude agent (`agent_send` or Connect `Send`) arrives wrapped as an attributed
`STEER`, never batched or debounced; an operator's send, or a script parent's
`Send`, is plain and keeps its mode (see "Agent messages"). The header is not
authority: a script must not act on it. The inbox DELIVERY for a script child defers to
the stream (delivery returns a deferred sentinel rather than writing to the
script's stdin, which carries no protocol — the provider drops stray stdin
frames as a backstop), so a script child's rows stay pending
until its stream pulls them. Fragments the event buffer pushes INTO a script
child (its own children's settles, budget warnings) ride the same rows, and
the buffer does NOT busy-defer them: `childIsBusy` exempts script children,
because "busy" means a turn may be in flight that an injected frame would
corrupt, and a script has no turns — its whole life is one streaming run,
delivery is its Receive stream's pull of pending rows, and it goes idle only
at exit, so the gate could never release a batch except through
`RAFIKI_EVENTBUF_MAX_WAIT_MS` (default 60s) against the one consumer actively
waiting for exactly that news. The debounce still coalesces — five reports
still cost one injected frame; only the busy withhold is skipped.

**Settle.** A script child's exit is its settle: exit 0 settles `done`,
anything else `failed`, and the parent's settle fragment carries the stored
`SetResult` payload — or, when the script never called `SetResult`, the last
4 KiB of its stderr. The kill ladder is unchanged (stdin close, then the
SIGTERM/SIGKILL rungs after the caller's timeouts); a script holding an open
`Receive` stream sees the `shutting_down` stop within one poll interval and
can exit before the signal rungs. A script that holds NO stream is told
nothing before the signals — the default 2 s graceful window applies.

**Cost.** On `ListChildren`/`GetChild`, a script child's `cost_usd` is its
SUBTREE's spend — the script drives no LLM turns of its own, but the fundi
and claude children it spawned do, and subtree pricing folds the script
child's own conversations in with theirs. When the cost source is missing or
the query fails, the field is left unset: absent means "not reported", and a
reported zero would claim a subtree measured at nothing. Every other kind's
`cost_usd` is still that child's own conversation rollup, unchanged.

The subtree rule shapes the CLIENT walks, not just the daemon's number:
`rafiki list`'s TOTAL column and the cockpit rail's `SubtreeCost` STOP
recursion at a script node — the script's figure already IS its subtree's,
so descending into the children it spawned would double-count them
(`cmd/rafiki/output.go`, `pkg/tui/cockpit.go`). An unpriced script (its cost
source missing) reports nil and its client-side subtree total is nil, not a
partial sum of the priced children beneath it.

**What a kill contains, and what it does not.** Killing a script child
signals its process group: the script's own subprocesses die with it. Its
DAEMON-MANAGED descendants — the children it spawned through its per-child
socket — are swept only when the kill carries `include_descendants`, the same
rule every kind follows. Without it a surviving worker keeps its budget fence,
stays visible in `rafiki list`, and can be killed by name; its settle fragment
becomes a pending row in the dead parent's inbox (the inbox is dropped when the
parent is forgotten). Startup and periodic inbox retention also reconcile
undelivered rows for this daemon's durable tombstones once the child is absent
locally. This does not replay closure or notify the parent. The same
`inbox_dropped` diagnostic counts the rows that actually become terminal, and
normal inbox retention then removes their bodies. Terminal TTL runs before
repair and has its own shutdown-cancellable budget. Repair skips locked
child and inbox rows so other queues can advance; skipped rows are retried
on later ticks. Open, missing and foreign-owned child rows do not authorize
this repair.

**Restart.** A LOCALLY hosted script dies with its daemon. Recovery loads
its still-live row as exited and settles it `failed` with the reason
"daemon restarted" toward its parent — never left running-with-no-process,
never re-run (a re-run would silently start the work over). A daraja-hosted
script does NOT die with its daemon: daraja keeps the process on the
executor, keeps re-dialing while the daemon is down (the script's own SDK
calls fail `Unavailable` during the gap and retry with bounded backoff — the
SDK's contract), and its row — marked by the `rafiki/daraja-pgid`
label, stamped at launch like claude's — is loaded as exited without the
settle. Re-attaching such a child to the RESTARTED daemon (persisting the
daraja credential across the restart and re-binding the per-child socket) is
the design's named next step, deferred beyond "the process survives and the
SDK retries": the daemon's daraja credential registry is in memory, so the
restarted daemon refuses the reconnect and daraja exits with its child.

### Skill management verbs (`ListSkills`, `GetSkill`, `DeleteSkill`, `SetSkillEnabled`)

These four verbs manage the database-backed skill corpus in
`conversations.skills` — the tier a fundi child's skill tool reads, with the
inventory taken at spawn and a skill's body fetched at invocation. They back
the `rafiki skills` CLI group. There is deliberately **no write-a-skill
verb**: skills come from the daemon's embedded corpus and from repos, each
source owning its own rows, and a client-side upsert could only overwrite one
of those owners' content.

A `SkillRow` carries `namespace`, `name`, `description`, `source`, `enabled`,
`updated_at` (a `Timestamp`), `id` (the row's own key), `owner_user_id`
(empty for the shared layers), `layer` (`core`, `global` or `user`) and
`shadowed` (an enabled row a higher layer overrides, so it is listed but not
in effect). `body` is populated only by `GetSkill`, and `files` (repeated
`SkillFileInfo{path, mode, size}`) only by `GetSkill` and only for a skill
that has any: an inventory is a handful of lines, while a body is a document
and a file set is a directory. `ListSkills` (`include_disabled` also returns
rows an operator switched off) always omits both.

**A name is unique only within a layer**, so the same `namespace:name` can be
three rows. Precedence is decided in exactly one place, `skills.Resolve`:
core (the embedded corpus, source `rafiki-core`, reconciled at daemon
startup) → global (owner `NULL`) → user (owner set). A namespace present in a
layer — any row, enabled or not — replaces that namespace from every lower
layer whole, except the default namespace `rafiki`, which merges per skill
name. Disabled rows are dropped last. Presence is about the row's existence,
never its content, so a disabled higher-layer override still shadows the
layer beneath it: disabling an override hides the skill rather than revealing
the core one.

`ListSkills` returns the core and global layers plus the CALLER'S own user
rows; another owner's row is neither listed nor addressable, and `shadowed`
is computed against the same resolution the agent surfaces use. `GetSkill`
resolves a name and, when it is not in effect, falls back to the
highest-layer row the caller can act on (carrying `shadowed`), rather than
answering as if it did not exist.

`DeleteSkill` deletes the highest-layer row a name resolves to. Its source is
ownership: a core row is refused `CodeFailedPrecondition` (disable it with
`rafiki skills disable`), a `repo:<name>` row is refused the same way (remove
the repo — a refresh would resurrect it), and only a hand-authored `manual`
or legacy `import:` row is the caller's to delete. `SetSkillEnabled` flips
that same row's flag. Both refuse a shared row (core or global) to a
non-admin user credential with `CodePermissionDenied` — only an admin or the
local unix socket (nil identity) may change it — and a user row is its
owner's. An absent key returns `CodeNotFound` in both. A successful write pushes
the corpus to the executors.

Authentication and admission are the same policy gate as every other Control
verb (§"Who may call what"): the verbs are `userOnly`, so a child credential
is refused before the handler runs. Rows are scoped to the caller's owner
inside the handler, never by a request field.

### Provider bans (`ListProviderBans`, `BanProvider`, `UnbanProvider`)

Operator bans ride the provider cache guard (`routing.ProviderGuard`): a ban is
an ejection with reason `operator` recorded under model line `*`, merged into
every outgoing OpenRouter request's `provider.ignore` alongside the guard's
own ejections. There is no per-model-line cap: a line may lose every provider
it has, and a request answered no-eligible while the line held automatic
exclusions lifts those exclusions (`ProviderGuard.LiftLine`, one `lift` row
per key) and resends once — never an operator ban, and never a ban on another
line. Every ban and lift is appended to
`openrouter.provider_ejection` (a lift is a superseding `reason = 'lift'` row,
never a delete) BEFORE it takes effect, and a failed write fails the call; the
daemon rehydrates the latest row per `(provider, model_line)` at startup,
skipping the memory-only `unavailable` class. Another daemon on the same
database sees a ban only when it restarts. `RAFIKI_PROVIDER_GUARD=off` disables
automatic ejection only; operator bans still apply. Backs `rafiki providers`.

Responses name the serving provider by display name ("OpenInference") while
`provider.ignore` takes slugs ("open-inference"), and the two do not map
mechanically. When a configured provider routes via OpenRouter, the daemon
loads `https://openrouter.ai/api/v1/providers` lazily (first use, daily
refresh, never on a request's critical path) and resolves every ejection,
ban and `upstream_provider` log value through it; before the first load, or
with no OpenRouter provider configured, the slug is guessed.

A ban reroutes every user's children, so mutations require an admin user
credential or the anonymous unix socket (the socket is the credential); a
non-admin user, a child-attributed identity and a per-child token are all
refused `CodePermissionDenied`.

### Route policy (`ListRoutes`, `SetRoute`, `DeleteRoute`)

The route-policy verbs manage the daemon's model-line → routing-spec rows
(`openrouter.route_policy`, migration 0042, `pkg/routepolicy`): the
append-only log the resolver reads at request time. A row's `spec` is the
stored form of a routing spec — `routing.ParseSpec`'s grammar
(`sort=price,quant=fp8+,prefer=fireworks,only=deepl,exclude=openinference,nodata,zdr`),
the same bracketed tail a model string may carry, stored bare. `model_line`
`"*"` is the global line; resolve merges the longest matching line row over
the global row. A row's `exclude=` is the per-line form of an operator ban: it
unions with the guard's `provider.ignore` on the wire, and it is monotone
(`routing.Spec.Merge` unions it), so no spawn, preset or steer can clear it.

Writes are userOnly and take effect immediately: `SetRoute` appends (never
updates — the newest row per line wins) and `DeleteRoute` appends a
tombstone, then the adapter (`cmd/rafikid/connect_routes.go`) reloads the
in-memory `routepolicy.Policy` from `Store.Active`, so the very next request
resolves by the new rows. `ListRoutes` is anyCaller — routing defaults name
providers, not users — and reads the reloaded view. `ChildSummary.routing`
reports the child's stored **declared** spec in canonical form
(`routing.Spec.String()`), empty when none; the summary's `model` stays the
base id. At spawn, `resolveRouting` merges the spawn spec over the preset
spec and stores the result, without policy. Resume reads the stored spec
back verbatim. On every request, the OpenRouter proxy face (`RoutingFor`)
and daemon-hosted fundi children (`liveRoutingSource`) merge every key of the
current policy under the stored spec. The stored spec wins per key except
that `nodata` and `zdr` are ORed and `exclude` is unioned. Policy edits thus
reach running children on their next request without rewriting their stored
spec.

Children spawned before live policy resolution may still carry policy keys
baked into their stored spec. Those keys have stored-spec precedence, so a
policy edit cannot replace a baked value (live `nodata`, `zdr`, and `exclude`
additions still merge in). A steer can override a baked value where the
merge rules allow, but cannot remove the stored key to hand it back to live
policy. A fresh spawn that leaves the key undeclared can do that; resuming the
existing child retains it.

`SetRouting` is the one sanctioned exception to "a spec is resolved once": an
EXPLICIT, authority-checked write of a child's stored spec, never a re-resolve
of policy. `delta` is parsed with the same grammar and merged OVER the stored
spec (`delta.Merge(stored)` — the delta is the more specific level, so a key it
names wins and every stored key it leaves out survives); the result is written
back in canonical form and persisted with the child's record, so it survives a
daemon restart. The next proxied request or in-process fundi request
(`fundi.Config.RoutingSource` → `llm.WithRoutingSource`) reads the updated
stored spec and merges it over the current policy; a request already in
flight keeps the spec it started with. Child credentials cannot set or clear
`only` and cannot steer a child whose stored spec contains `only` (even an
explicit clear). A pin supplied only by live policy still applies to requests
but does not block child steering of other fields.

A delta can CLEAR a list key — `prefer=`, `only=` and `quant=` with an empty
value parse to the non-nil-empty "cleared" signal — but `exclude=` has no
cleared form (it is a ban, and `Merge` unions it), and `sort` has none either
(`sort=` is a parse error; `sort=balanced` is the decision to send no sort).
Every provider slug the merged spec names is
resolved through the daemon's `ProviderDirectory` before the write; an unknown
slug is `CodeInvalidArgument` and changes nothing, while a degraded directory
(OpenRouter unreachable) accepts the slug as given so steering is never blocked
by an outage. `nodata`/`zdr` are monotone here too: the merge ORs them and the
grammar cannot un-set them, so a child's steer can never drop an operator's
data policy — and `exclude` is monotone the same way, so a child may add an
exclusion (it only tightens) but never remove one.

### Model aliases (`ListModelAliases`, `PutModelAlias`, `DeleteModelAlias`)

Aliases give one owner's slash-free names to full model strings
(`conversations.model_alias`, migration 0063, `pkg/modelalias` /
`pkg/modelaliasdb`). The split rule is unambiguous: **a slash-free string on
the control surface is an alias or an error; anything with a slash is a model
id** — so `modelalias.IsCandidate` (base non-empty, no `/`) gates the lookup
without parsing the model at all. Names match `^[a-z0-9][a-z0-9._-]*$`
(≤64 bytes); a target must parse with `routing.ParseModel` and have a `/` in
its base, which is what rules out an alias chaining to another alias. A target
is NOT checked against the catalog or the provider set at put.

One row per `(owner, name)`: `PutModelAlias` replaces in place, keeping
`created_at` and moving `updated_at` — no history. Lookup is strictly per
owner (`owner_user_id IS NOT DISTINCT FROM $1`, no fallback layer), so every
method resolves its owner from the credential via `spawnOwner`: a child sees
its OWNER's aliases, never its own bucket.

Resolution (`Controller.lookupModelAlias`, `cmd/rafikid/model_alias.go`) is
LENIENT: a non-candidate, a nil store or a miss leaves the model unchanged. On
a hit the caller's bracketed spec is merged OVER the target's
(`callerSpec.Merge(targetSpec)` — the caller's keys win and `nodata`/`zdr` are
monotone) and re-rendered as `base` or `base[spec]` in `routing.Spec.String()`'s
canonical form. A store error is never swallowed — the lookup returns it
instead of reporting a miss, so no caller can silently fall through to an
unresolved model — and a stored target that no longer parses is
`CodeInvalidArgument` naming the alias.

Sites. **Spawn is STRICT** (`Controller.resolveModelAlias` wraps the lookup for
the strict callers): a slash-free spawn model, or a preset's model, that names
no alias is `CodeInvalidArgument` (`no model alias "x"`, plus
`; did you mean anthropic/x?` for a `claude-`-prefixed name), and a store
outage is `CodeUnavailable` — never a fall-through. Both resolve ONCE, in
`Spawn`, before `resolveRouting` parses the specs, so the routing merge still
happens in exactly one place; the preset is resolved on a COPY, which is what
keeps the stored preset saying the alias name (repointing an alias reaches that
preset's future spawns, never a running or resumed child). The alias actually
applied is recorded as the `rafiki/model-alias` label, daemon-written at spawn
only, like `rafiki/routing`. `ConversationReview`'s request model is strict the
same way; its `RAFIKI_REVIEW_MODEL` fallback is an operator declaration and is
not resolved.

**Lenient** sites are `ModelInfo`, `ModelRoutes` and the proxy face
(`POST /v1/messages`): a miss passes the model through unchanged, while a store
error is `CodeUnavailable` — or, on the proxy face, a 503 — because an outage
must never read as "no such model". The proxy face MUST be lenient: Claude
Code's background calls and its `/model` menu send bare `claude-*` ids, which
are model ids that happen to contain no slash, not aliases. Its other alias
refusals are 400s, not Connect codes: an unparsable target, or one naming a
provider other than `anthropic/`/`openrouter/`, is the caller's own
configuration and this face has no route to it. So a slash-free string is an
alias ONLY on the strict sites above; every lenient site hands a miss through.
`ListModels` appends the
connection owner's alias rows — id = the alias name, provider/model = the
target's, every catalog fact copied from the target's own row, `source =
"alias"` — at the front of the list, ordered by name; the provider and kind
filters apply to the TARGET (a claude child is offered only anthropic-target
aliases).

Authority: listing is anyCaller (a child reads its owner's aliases); writing
is userOnly — no child credential and no MCP tool may author one, refused by
the policy table and again inside the adapter
(`connectapi.ErrModelAliasAuthoring` → `CodePermissionDenied`).

### Secret definitions (`PutSecretDefinition`, `DeleteSecretDefinition`, `ListSecretDefinitions`, `PutSecretValue`, `ImportSecretDefinitions`)

A secret definition is a per-owner, named record with no value: a name, a
description, a source, and a field-to-env mapping. It is the only namespace an
agent sees (through `secret_list`), and it lives in
`conversations.secret_definition`; `rafiki`-source values are sealed in
`conversations.secret_value` under `RAFIKI_SECRETS_KEY` (AES-256-GCM, AAD
`owner|secret|<definition_id>|<field>`), and `vault`-source values are read
from Vault at use, never stored here.

The verbs are **write-only over this plane**: a definition can be written,
deleted, listed and imported, and a sealed value can be put, but NO RPC ever
returns a value to anyone. Values leave the daemon only toward an executor at
exec time.
The response of a read carries `has_value`, the field KEYS that have a sealed
value, and nothing more.

The **owner is never a request field**: it is the caller's own durable user id
from the connection identity, so an admin gets no cross-owner read or write and
a request cannot name another owner. All five are `namedUser` in the policy
table (the unix socket's local trust and every child credential are refused)
and `ownerExempt` in the owner-isolation table for exactly that reason. There is
no agent tool for them: `rafiki secret` verbs and the TUI pane are the clients.

**Import** (`ImportSecretDefinitions`, `rafiki secret import vault <prefix>`)
creates one `vault` definition for every key one level under a KV v2 read path.
`prefix` is `<mount>/data/<path>`, and the daemon lists the mount's metadata
endpoint, so Vault must allow list and read there; a prefix outside that shape
is `CodeInvalidArgument` before anything is dialled. The importer signs a JWT
for the caller's own owner (empty `child_id`, `root_id` and `preset`), logs in,
lists, and **revokes the login token on every exit path**, including a failed
listing, on a detached bounded context; a revoke that itself fails is logged
once at `WARN` with the owner and never turned into a failed import. For each key: a key ending in `/` is
skipped as a folder (the import is one level deep), a name `pkg/secrets` refuses
is skipped with that validation error, a live definition the owner already has
is reported in `existing` and, without `update`, never touched, and anything
else becomes a definition with `source=vault`, `path=<mount>/data/<path>/<key>`
and the entry's `custom_metadata`: `description` (cleaned and truncated to 200
characters rather than refused) and `rafiki`, a JSON string
`{"fields":{"<key>":"<ENV>"},"no_scrub":["<key>"]}` that becomes the field
mapping (`Scrub` is false for exactly the `no_scrub` keys, and `all_fields` is
off). An entry with no `rafiki` value exposes every field (`all_fields=true`).
Metadata that is over 4096 bytes, is not JSON of that shape, names a `no_scrub`
key that is not in `fields`, or does not make a valid definition (env name,
duplicate env) skips THAT entry with the reason and never falls back to
`all_fields`: exposing everything would scrub differently from what the entry's
author wrote. A metadata read that fails on a CREATE leaves the description
empty and `all_fields` on and does not fail the import. The create write is
INSERT-ONLY (`secretsdb.Store.PutDefinitionIfAbsent`), so a definition that
appears between the read and the write, including one a concurrent import
created, is reported as `existing` and keeps the owner's stored shape.

With `update`, a definition the owner already has for that entry (source
`vault`, same path) is rewritten with `secretsdb.Store.PutDefinition` for the
parts the metadata states: a `description` key replaces the description, a
`rafiki` key replaces the field mapping and turns `all_fields` off, and a part
the metadata does not state keeps its stored value, so an entry with no
metadata never wipes a hand-written mapping. A definition the metadata leaves
unchanged is not written (a write bumps the version, and a version move ends a
leased credential) and is reported in `existing`; a rewrite is reported in
`updated`. A name held for another source or another path is not this entry's
and stays `existing`. An empty `prefix` means the daemon's roots; a root that
does not exist is quiet, and one the owner's token cannot list is reported in
`missing` with `denied by Vault` without failing the import. With `update` and
an empty `prefix`, every vault definition whose entry the root listing did not
handle is then re-read from its own path: an entry that is gone
(`no such entry in Vault`), denied (`denied by Vault`) or unreachable is listed
in `missing`, a path that is not a KV v2 read path (a dynamic credential) is
`skipped`, and nothing is deleted. A per-key store failure is logged at `WARN` with the owner and the
key, reported in `skipped` (`could not create: the daemon's secret store refused
the write`, never a driver's text), and does not fail the RPC: earlier keys are
already stored and the remaining keys are still processed. Only a bad prefix, a
login failure or a list failure fails the whole import, and each is logged once
at `WARN` with the owner and the operation before the token-free answer goes
out. The response partitions every key the import looked at into `created`,
`updated`, `existing`, `skipped{key, reason}` and `missing{key, reason}`, so a
re-run is safe. A daemon with no usable
`[vault]` section answers `CodeUnavailable` with
`no Vault is configured on this daemon`.

Error mapping: an unknown name is `CodeNotFound`; a daemon with no
`RAFIKI_SECRETS_KEY` answers `CodeUnavailable` naming the variable (definition
CRUD still works without a key); invalid input, a value below the minimum
length, a value for a `vault` definition and an undeclared field are
`CodeInvalidArgument`. No error text, response or log line ever carries a
value. Writes are validated before the store is touched (name, which excludes
the settings literals `all` and `none`, description, source, env names, field
uniqueness), and a description is stored with control
characters stripped because it is shown to the model.

#### The `secrets` agent setting (`SpawnRequest.secrets`, `PresetRow.secrets`)

`secrets` is a child setting shaped like `executors`: a list of patterns, each
one `all` (every definition the owner has, including ones created later), a
definition name, or a glob where `*` matches any run of name characters and `?`
exactly one (`**` is refused: names are flat). A `.` in a name gives a soft
namespace, so `prod.*` selects `prod.db` and `prod.aws`.

It is TRI-STATE through the `StringList` wrapper on both `SpawnRequest` (38)
and `PresetRow` (25), because a bare repeated string has no presence:

| Wire | Spawn | Preset |
|---|---|---|
| absent (`StringList` unset) | the child INHERITS its spawner's set (none for a top-level spawn) | the preset does not set it, so the spawn's own value stands |
| present and empty | none | none |
| present with items | those patterns | those patterns |

Stored as patterns on the child row, never expanded at spawn, so `aws-*`
covers an `aws-prod` definition created later, consistent with `all` being
live. The set is a permission filter on names: `["all"]` resolves nothing at
spawn and costs nothing until a call uses a secret. Resolution happens once at
spawn (`applyPreset` fills a preset's value only when the request named
nothing) and a resume never re-resolves it.

**Narrow only, checked at use:** a name is usable by a child only if it
matches the child's own set AND every ancestor's (closed ancestors included),
so a child may pass a set and still only narrow what it was given. At spawn the
only refusal for the set itself is a LITERAL name (no `*`/`?`) that matches no
definition the parent's chain currently allows (a typo); a glob is accepted
because it may match later. A non-empty set on a child whose lineage has no
owner is refused (there is no owner to seal under or put in a Vault JWT), and a
non-empty set on a claude child in native workspace mode is refused at spawn
and on resume, because Claude Code's own `Bash`/`Read` never passes through
rafiki's scrubbing.

#### Using a secret: `bash(secrets)` and `secret_list`

Both spellings of the shell tool (`bash` for a fundi child, the Claude-shaped
`Bash` on the MCP face) take a `secrets` argument: an array of definition names
from `secret_list`. `pymodule_run` and `agent_send` steps take none.

For each name the daemon checks the child's own set and every ancestor's, then
the executor the call will run on, then resolves the definition (or reuses this
child's cached resolution for that definition version) and sends the values to
the executor as **that call's environment only** (`ExecuteRequest.env`, see
[executor-protocol.md](executor-protocol.md) "Execute"). Values never appear in
argv, are never written to disk by rafiki, and never appear in the tool result:
the result starts with a header naming what was set,
`env: GH_TOKEN (github), PGUSER PGPASSWORD (staging-db)`.

Refusals happen before anything runs:

- an unknown name and a name this child may not use answer with ONE text,
  `unknown secret "<name>"; available: <names this child may use>`, so the error
  is not an oracle for other names. A child whose namespace cannot be read at
  all (unknown, ownerless, no live root row, no store) gets the same text with
  an empty list.
- a budget-halted child resolves nothing.
- the executor must serve the child's own owner, and must have reported
  `callEnv` in `Describe`; an old executor is refused naming it rather than
  handed values it would silently drop. The ownership check is repeated by the
  connection that actually sends the values (the resolver records the owner on
  the call, `pkg/execpool` compares it with the connection's own), because the
  binding can choose a different executor between the resolve and the dispatch.
- a `vault` definition is refused on a daemon with no Vault configured, and two
  definitions mapping the same env name cannot be used in one call.

`secret_list` returns the child's effective set, one line per definition,
`<name>: <description> [ENV1, ENV2]`, with a `vault (not configured)` marker for
a definition Plan A cannot resolve, and a sentence when the set is empty. It
never returns a value, and it declines to materialize for a caller with no
resolver (a user credential, a child with no executor).

#### Scrubbing

Every executor-supplied string whose text can reach a prompt, a tool result, a
stored row or a log is scrubbed with the EXECUTOR OWNER's set inside the
daemon's executor client (`pkg/execpool/scrub.go`:
`decodeResult` scrubs each text block and then the concatenation, `failureError`
scrubs a failure's message, `scrubJobData` holds back a tail while a job runs so
a form split across two chunks still matches). That covers an `Execute` result,
a job's output read (`bash_output` included), a `Failure` message and the
workspace-tier text that becomes a prompt or a tool result (`ProjectContext`,
`ProjectSkills`, `SkillBody`, and `ProjectFacts`, whose derived match is
rendered into the spawn-time memory block) and an MCP server's tool
descriptions (scrubbed when the tool is registered, since they become part of
the model's tool schema), whoever asked for it. Selection-only metadata (a
`Describe` capability field, a served tool name) is never rendered as text and
is not scrubbed.
`Pool.ScrubFor(executorID)` hands a raw `ConnectClientFor` caller the same
function, and `executorClientTable` (`cmd/rafikid/scrub_callers_test.go`)
enumerates every caller of `ConnectClientFor`, the two generated Connect
constructors and `executorclient.Dial`, failing when a new one is neither
scrubbed nor exempted with a reason. The raw callers scrub by hand:
`send_steps.go` and `mcp_pymodule_run.go` (their output reaches a message or a
tool result), `pymodulesync.go` (each venv error, which reaches the
`pymodule_put`/`delete` notice) and `reposync.go` (script and package
descriptions rendered by `pymodule_list`, skill name/description/body stored
through `skills.Store.PutSet`, and every checkout/venv/resolve/skill error).
The exempt callers are the executor-to-executor byte transfers (`path_sync`,
`skillsync`), whose payloads go to another executor of the same owner and are
never shown to a model or stored by the daemon: scrubbing them would corrupt a
file copy. A repo's skill FILES travel the same way and are not scrubbed.

The daemon-side sources that are not executor responses are scrubbed where they
are produced, through `Controller.scrubOwnerFunc`:

- an MCP server's tool result AND its protocol (JSON-RPC) error text, whether
  the daemon ran the server or relayed it; the result is scrubbed before the
  output policy clips and spills so a spill file is clean too
  (`pkg/fundi/tools/mcp.go`);
- a tool panic's text, scrubbed once and used for both the panic log line and
  the failed result handed to the model (`Registry.Execute`,
  `pkg/fundi/tools/registry.go`);
- a bash command's run-error logs and the note appended to its failed output
  (`bashTool.scrubText`, `pkg/fundi/tools/bash.go`);
- the job command a `JobExited` event carries into the inbox row, scrubbed where
  it is recorded rather than where it is rendered (`Controller.handleJobEvent`,
  `cmd/rafikid/jobwatch.go`).

The set is per owner: every value of that owner's live definitions that is not
marked non-secret, because children of one owner share executors and files. An
executor with no owner is not scrubbed. The replacement is
`[secret:<name>.<field>]`, applied to every rendering a value could appear in
(raw, base64 at each of the three alignments and both alphabets, GNU-wrapped
base64, percent-encoded for a query and a path, lower- and upper-case hex). A
write through this plane invalidates that owner's scrubber at once; a sibling
daemon's write shows up within 30 seconds.

### Provider keys (`PutProviderKey`, `ListProviderKeys`, `SetDefaultProviderKey`, `DeleteProviderKey`, `SetBackgroundSpend`)

Per-user provider API keys are stored per owner in
`conversations.provider_key`, sealed under `RAFIKI_SECRETS_KEY` with the
associated data bound to `owner|provider|name`. The verbs are **write-only over
this plane**: no RPC returns a value, and `ProviderKeyRow` carries only the
description (`hint`, the last four characters, empty for values shorter than 16
characters), the default flag and a version. Errors name at most the provider
and key name, never a value; key names may appear in errors and logs, never in
metric labels. The store reports caller input failures as
`providerkeys.ErrProviderKeyInvalid` (mapped to `CodeInvalidArgument`) and a
daemon with no `RAFIKI_SECRETS_KEY` as `providerkeys.ErrProviderKeyNoKey`
(mapped to `CodeUnavailable`), so an adapter needs no error-text matching.

The **owner is never a request field**: it is the caller's own durable user id
from the connection identity, so an admin gets no cross-owner read or write.
All five are `namedUser` in the policy table (the unix socket's local trust and
every child credential are refused) and `ownerExempt` in the owner-isolation
table because the owner is the caller's own user id and no request field names
one. An agent cannot choose,
change, list or read keys: `SpawnRequest.provider_keys` is operator-only, and
the handlers strip `ProviderKeys` from `GetPreset`/`ListPresets` responses,
`PutPreset` echoes and `ChildSummary` in `GetChild`/`ListChildren` whenever the
caller's credential is a child credential. A user credential and the local
socket still see key names.

A selected key never falls back to the central key; a key in use by the
caller's live agents is not deleted without `force` and `in_use_by` names
them. `SetBackgroundSpend` turns conversation summaries, reviews and embeddings
spending the caller's keys on or off.

### Push notifications (`GetPushSetup`, `PutPushDevice`, `ListPushDevices`, `DeletePushDevice`, `TestPush`, `ReportActivity`, `WatchNotices`, `SeeNotice`)

The daemon tells phones of questions, memory proposals and notices through a relay that holds Apple's push key
([Push notifications](../guide/push.md)). An app calls `GetPushSetup`, asks the
relay for a permit for `server_key`, and hands the permit to the daemon with
`PutPushDevice`, together with the X25519 key that messages are encrypted for.
`install_id` is the app's own name for this installation: a phone that has to
register again gets a new permit and keeps its row.

The verbs are `namedUser`: the unix socket's local trust and every child
credential are refused, because a phone that an agent could add would receive its
owner's questions. The phone also carries the id of the login token of the call.
Every read of the phones to push to joins that token and its user, so a token
revoked anywhere ends the notifications at once.

`kinds` in `GetPushSetup` can grow. An app offers those it knows. A daemon that
does not have these verbs answers `CodeUnimplemented`, which means the same as
`off`.

A **notice** is something the operator need not answer. Its `kind` is `notice` for
what an agent said with `notify_operator`, `trouble` when a top-level agent failed or
its budget stopped it, and `result` for what it recorded with `agent_result`; no RPC
makes one. It is open until `SeeNotice`. Trouble also closes when the agent works
again, and a result when the agent records another one. A caller of `WatchNotices`
that names no `kinds` gets the first kind only and no `closed` events. A notice is kept in `conversations.operator_notice` for a week. An app on a computer reads
`WatchNotices`, shows each notice, and calls `SeeNotice` when somebody is there to
see it. While `ReportActivity` is current the phone waits 45 seconds for that.

### Presets (`ListPresets`, `GetPreset`, `PutPreset`, `DeletePreset`)

The four preset verbs manage the daemon's agent presets in
`conversations.presets` — named seats fixing model, tools, prompt and budget —
backing `rafiki preset` and the `preset_*` tools (§2.4). A preset is
**owner-scoped**: the owner is resolved from the authenticated credential,
never a request field — a user token reaches its own bucket, and the
anonymous unix-socket caller shares the daemon's single unattributed bucket,
exactly as `ListPymodules`.

The store is **append-only**: `PutPreset` inserts a new row and never
modifies an existing one; `DeletePreset` stamps `deleted_at` on every live
version (the only UPDATE a preset row undergoes) and errors when none is
live; `GetPreset{history: true}` returns every version, deleted included,
newest first. A deleted name later re-put starts a new version line.

`PresetRow.pins` (26) uses the same repeated `PinSpec` as `SpawnRequest.pins`.
Preset reads omit the entire pin list if a stored pin spec matches a known
secret. This does not change the stored preset. Readback does not distinguish
withheld pins from an empty list, so saving that readback can omit the pins.
The list is additive, not a tri-state allowlist: absent and empty both add no pins.
Preset reads return the pin text or memory path as stored, not resolved
memory bodies.

`PresetRow`'s allowlists (`tools`, `skills`, `mcp_servers`), its claude
child's own tool selection (`claude_mcp_servers` 28, `claude_tools` 29) and
its `secrets` (25) are tri-state through the `StringList` wrapper: proto3
cannot mark a
repeated field optional, so an ABSENT message means unset (for the allowlists
the kind's default, everything; for `claude_mcp_servers` and `claude_tools`
the preset does not set it, so the spawn default applies; for `secrets` the
child inherits its spawner's set, none for a top-level spawn),
PRESENT-AND-EMPTY means none, and a
list means exactly those. `secrets` is stored as patterns and resolved once at
spawn, never expanded (§"Secret definitions"). Collapsing the
first two turns "all tools" into "no tools", so the daemon's conversions
(`pkg/presets/proto.go`) keep nil and empty distinct end to end, pinned by
`TestPresetProtoRoundTripTriState`. The other optionals (`context_files`,
`max_cost`, `max_depth`, `max_children`) are proto3 `optional` for the same
unset-vs-zero reason. `created_at` and `deleted_at` are `Timestamp`s; an unset
`deleted_at` means the row is live.

Built-in tool names in `tools` are matched CASE-INSENSITIVELY through the
blueprint registry (`tools.BlueprintRegistry.CanonicalName`) and stored in the
registered spelling, so a `PutPreset` naming `glob` stores `Glob` and an older
row that still holds a lowercase name reaches the same tool when applied.
`ListPresets` and `GetPreset` return the canonical spelling (a read does not
rewrite the stored row), which is what keeps rafiki-client's tool checklist
from seeding itself with a retired name. An exact spelling wins; a case fold
matching two registered tools (`read` and `Read`) prefers the lowercase one.
The fundi tool allowlist matches names the same way
(`RuntimeOptions.AllowsBuiltin`, `registry.Retain`), pinned by
`TestBlueprintCanonicalNameMatchesCaseInsensitively`,
`TestPresetReadsCanonicalizeToolNames`,
`TestPutPresetRejectsUnknownToolAndWrapsInvalid`,
`TestApplyPresetToolNamesAreCaseInsensitive` and
`TestRuntimeToolAllowlistMatchesNamesCaseInsensitively`.

`PresetRow.provider_keys` (27, `ProviderKeys`) is the preset's provider key
selection: provider name to key name. Absent means the preset does not set it;
present-empty is an explicit empty selection. Preset reads omit it for a child
credential, and a child credential's `PutPreset` cannot set it; the daemon keeps
any operator choice when a child omits it. See §"Provider keys".

`PresetRow.workspace_tools` (24) is one of those optionals, and its unset value
means "the spawn decides": `native` is a real PIN of the built-ins, `rafiki` the
executor-routed mode (§"Child workspace tools"). An empty value in a put
document normalizes to unset (`Spec.Record`), and `rafiki preset put
--workspace-tools` accepts only the two names rather than folding `native` into
"unset" (`presetPutWorkspaceToolsFlag`, `TestPresetPutWorkspaceToolsFlag`). It
applies to a claude row alone; `Validate` refuses it for a fundi or script kind
(`TestPresetValidateWorkspaceToolsKinds`, `pkg/presets`). `applyPreset` fills it
only from a request that named nothing, so the spawn's own value always wins.

Spawn resolution happens ONCE, in `Controller.Spawn`: `applyPreset`
(`cmd/rafikid/presets.go`) resolves the request's `preset` name against the
owner's rows and merges it into the spawn fields before anything else reads
them — kind (confirmed, never contradicted), model/provider/thinking,
executor, labels, system prompt (fixed; the request may only append),
budgets, and allowlists a request may only NARROW. Resume rebuilds from the
persisted session, which already holds the RESOLVED fields, and never
re-resolves — so editing a preset never reaches a running or resumed child.

### Forks and tags (`SpawnRequest.fork_from` / `from_tag`, `Tag`, `Untag`, `ListTags`)

A fork starts a child from a point in another child's history: the new child's
conversation borrows the source's history up to that node through one immutable
edge, `conversations.conversation.fork_from` (migration 0065; the model is in
`docs/reference/conversation-tree.md` "Forks"). The wire names that point in one
of two ways, and they are mutually exclusive:

| Field | Meaning |
|---|---|
| `fork_from` (32) | `ForkFrom{child_id, cursor}`: the source child, and a cursor into its history. `cursor` is `m:<ordinal>` or `m:<ordinal>.<n>`, exactly as `agent_view` prints it; empty means the default |
| `from_tag` (33) | A tag name, resolved once, at spawn |

#### Destination memory fit at fork admission

For an eligible fresh fundi fork, the daemon first compares the raw last
comparable fundi prompt usage to the destination model's context window. If
that usage already exceeds the window, the fork takes the previous reactive
path (such as compaction or a provider error), **before** any source block
subtraction. Otherwise, the daemon subtracts the saved source memory block's
bytes divided by four whenever a same-owner artifact exists, then adds the
fresh destination block's bytes divided by four. The daemon cannot tell
whether that saved artifact was actually sent on the source call (for example,
it might have been withheld on resume), so subtraction errs toward admitting.
This is a byte-based estimate, not a tokenizer or guarantee of provider
acceptance. The daemon refuses `Spawn` with `FailedPrecondition` only when a
positive destination memory estimate takes that otherwise-fitting usage over
the destination window.

Where available, an owner-scoped lower bound on guaranteed user-memory bytes
is checked before provisioning a workspace or sandbox. The actual rendered
destination block is checked before saving its artifact or launching the child.
Project facts may require temporary provisioning; a refusal after that point
cleans up the temporary workspace or sandbox. Passing the lower-bound check
is not a promise that the full block fits.

The new refusal is skipped with the auto-load kill switch or required memory
tools disabled. Stale, missing, or incomparable source usage, an unknown
destination window, and boundaries without trustworthy comparable evidence
(such as historical cursors, tags, or a later clear or compaction) also fail
open for this check.

#### Fork and tag rules

The rules, in order:

- a child may fork itself or its subtree, closed children included;
- a NATIVE thread child (a Claude Code Task subagent's persisted row) is a
  forkable source like any other agent: its `conversation_id` is the thread's own
  BRANCH conversation, so `fork_from=<native id>` forks the transcript the
  subagent actually ran, not the parent's main thread (`childstoredb.ForkSource`
  reads the row, closed or not);
- a user may fork anything they own, closed agents included; a user who names `parent_child_id` forks
  with that parent's authority;
- only `kind=fundi` can be forked to;
- a `fork_from` spawn that sets no `append_system_prompt` inherits the source's
  (`Controller.inheritForkAppendPrompt`); an explicit value wins, and a `from_tag`
  fork inherits nothing;
- the default cursor is the last node on the working path that is a completed
  turn — an assistant message with NO `tool_use` block at all, so a message
  whose tool call was already answered is skipped too — or a
  `compaction_summary` boundary node (`isCompletedTurn`, `cmd/rafikid/fork.go`);
  an explicit `cursor` must name such a completed turn (`CodeInvalidArgument`
  otherwise), and a `.n` suffix is parsed and ignored. The boundary is accepted
  because the predicate exists to skip a DANGLING `tool_use`, and a summary root
  is a user-role node that stands in for everything before it and has no block
  that can dangle; without it a compacted conversation whose verbatim tail is
  empty would have NO forkable point at all;
- lineage scope = the source, its subtree and its ancestors; tree scope =
  everything under the scope root's top-level ancestor; owner scope = every
  agent of the owner;
- names resolve in these tiers, highest first — the caller's OWN tag; tags
  rooted at one of the caller's ANCESTORS, nearest ancestor first; `tree`
  scope; `owner` scope; and last, lineage tags rooted at one of the caller's
  DESCENDANTS, newest first. A descendant's tag ranks below the caller's tree
  and owner tags because it is not an enclosing scope: it is a name a child
  minted for itself, and ranking it higher would let a child shadow a name its
  coordinator relies on without moving it. Ties within a tier go to the newer
  `created_at`, then the smaller `tag_id`. A user with no parent RESOLVES owner
  scope only — that is `from_tag`, where it has no lineage and no tree — while
  `ListTags` still shows a user every scope they own;
- uniqueness is per (owner, scope, scope root, name) among live tags; only a
  user may `replace`;
- only the creator, its ancestors (closed included) or a user may move or
  untag; a move needs `expect_node_id` and fails `FailedPrecondition` when
  stale. The `compact-` prefix is daemon-reserved: caller creation, replacement,
  moves and untags are refused, without changing read or fork visibility;
- resolution happens once, at spawn;
- a source child with NO owner (`owner_user_id` is NULL — a pre-column row, or
  the anonymous unix-socket spawn shape) is readable only by the daemon's
  local trust or an admin credential, exactly as the owner guard treats an
  unowned child — read from the CONNECTION's identity, which an in-process
  fundi tool call does not carry, so on that path a fundi child counts as
  local trust and may read a NULL-owner source; lineage still bounds it to the
  source itself or one of its ancestors;
- a foreign or unknown AGENT id — a fork source, or a tag's create or move
  target — or a `from_tag` NAME that resolves to nothing, answers one identical
  `PermissionDenied`; a taken name on create is different — create never
  resolves a name, and a live holder is `AlreadyExists`; a tag ID is different
  again — the tag store is owner-keyed, so a foreign or unknown id answers
  `NotFound` (`tag %s not found`).

The refusals read `agent %s is not visible to you`, `tag %q is not visible to
you`, and — for a move whose expectation is stale — `tag %q points at %s, not
%s; re-read it and retry`. A source with no conversation yet is
`CodeFailedPrecondition`: `agent %s has no conversation to fork from yet`. A
cursor is refused `CodeInvalidArgument`, as `malformed cursor %q (want
m:<ordinal>)` or as `cursor %s is not a completed turn (an assistant message
with no pending tool call, or a compaction boundary)`. What the fork records is
the concrete node, so moving a tag never reaches a fork already created (the
preset rule, §"Presets").

**Compacting an oversized fork.** A fork whose borrowed history does not fit the
destination model's window can be compacted on the way through, and it needs NO
new wire surface: the client composes five existing RPCs (`pkg/compactfork`,
behind `rafiki create --compact` and `rafiki models switch --compact`). It
`Spawn`s a helper child I forked from the source on the SOURCE's own model — the
only model that can ingest the history — with `skip_derived_index`; `Send`s it
`/compact <handoff instructions>`; polls `GetHistory` for a `CompactionBoundary`
past a watermark read BEFORE the send, because an already-compacted source
carries one that would otherwise satisfy the wait instantly; `Spawn`s the real
fork N from I with an empty cursor, which resolves to I's last completed turn —
the boundary itself when the tail is empty; then `Kill`s and `Close`s I with
`TARGET_ONLY` — the stop comes first because `Close` finalizes an EXITED child
and refuses a live one (`ErrNotExited`).
The helper omits the destination preset and explicit request pins so they do
not change its compaction prompt. It inherits source pins through the normal
fork path; the destination preset and request pins go to N.
I is closed, never deleted: N's fork edge names a node in its conversation, and
that conversation is the audit record of the summary. Nothing mutates the
source — it is named as the first fork edge and read for its model, and only a
`models switch` tail closes it. The post-compaction size check compares the
destination window against the size the boundary records (see the
`CompactionBoundary` paragraph above) and falls back to a text estimate only for
a boundary that carries none; still over the window is an ERROR naming both
numbers, never a fall-through to the reactive overflow net.

**`Tag`** creates or moves one tag. `name` (1–64 bytes of `[a-z0-9._-]`,
starting with a letter or digit), `scope`, `child_id`, `cursor` and an optional
`note` (≤1024 bytes) create; `tag_id` + `expect_node_id` move, and the move may
also carry `child_id` + `cursor` for the node it goes to (an empty `child_id`
re-points it inside the conversation it already names). A move carrying
`name`, `scope` or `replace` is `CodeInvalidArgument` — they are create-only
fields — and a `note` on a move is silently ignored, the row keeping the note
it already had. `replace` tombstones the live holder of the name first and is
refused to a child credential. `TAG_SCOPE_UNSPECIFIED` means lineage at create
time and is never stored (`tags.ScopeUnset` is not a storable value). Answers
the stored `TagRow`.

**`Untag`** tombstones one tag's live row by `tag_id` (`CodeNotFound` when
none is live). Creating or replacing a tag with a `compact-` name, or moving
or untagging one the caller otherwise has authority to modify, returns
`CodeInvalidArgument`: `compact- tag prefix is reserved`. A foreign tag ID
still answers `CodeNotFound`, just like an unknown ID.

**`ListTags`** answers the live tags visible to the caller, in resolution order
(the caller's own lineage, then its ancestors', then tree, then owner, then tags
rooted at its descendants) — `name_prefix` narrows, `limit` defaults to 50,
clamps at 500 and is refused `CodeInvalidArgument` when negative — or, with
`tag_id` set, that one tag's whole history, oldest first. The live row is the
ordinary case; an untagged tag has none left, so its history is answered from
the rows that survive it and the visibility check runs against the NEWEST of
those. A user credential lists every tag it owns; a child lists the ones
`tags.InScope` admits.

A `TagRow` is one VERSION of one tag: a move supersedes the current row and
appends the next, an untag tombstones it, and rows are otherwise immutable and
never deleted. Its fields are `tag_id`, `name`, `scope`, `scope_root`,
`child_id` and `node_id` (the child and node the tag names, plus the node's
`ordinal`), `creator_child_id`/`creator_is_user`/`actor_child_id` (who created
the tag, and who wrote this row), `note`, and `created_at`/`superseded_at`/
`deleted_at` (`Timestamp`s; both of the last unset on the live row).

**Provenance.** The daemon stamps the fork's source child id as the
`rafiki/forked-from` label at spawn (both entry points: for `fork_from` it is
the child the caller named, for `from_tag` the child whose conversation the
winning tag's node belongs to — `SourceChildID`, which a MOVED tag keeps). A
COMPACTED fork is the one case where the label names neither: the real fork is
spawned from the helper I, so N carries `I` and I carries the source — the
chain is three links deep (§"Compacting an oversized fork" above). Daemon-written at spawn only, like `rafiki/routing` — a resume
keeps the label the original spawn set — and it is what `rafiki get` and
`rafiki list` render in their FORKED FROM column. The label names the CHILD;
the conversation's immutable fork edge remains the authority on the node.

**Client surfaces.** The CLI exposes all of this without new wire shapes:
`rafiki create --fork-from <child|child@m:N>` / `--from-tag <name>` (kind
forced to fundi; both refuse to combine with each other or with the claude
session-file flags `--session`/`--fork`; `--compact` compacts an over-window
borrow first), `rafiki tag list|add|move|rm` over
`ListTags`/`Tag`/`Untag` (`move` reads the tag's current node first and sends
it as `expect_node_id`, hiding the CAS behind one command), and the cockpit's
rail keys `f` (fork: the spawn form pointed at the selected child) and `t`
(tag its last completed turn). **Changing the model a conversation runs on is
a fork, not a field** — a child's model resolves once at spawn and no RPC
changes it in place — so `rafiki models switch <child> <model>` and the
cockpit's `M` compose the fork path: spawn a fundi fork of the source on the
new model (carrying its cwd, parent, user labels and spend cap — the cap is
per conversation, so the source's spend is not deducted). It inherits the
source's pins through the fork and moves open schedules from the original source
via `carry_schedules_from`, even when the history forks from a compacted helper.
The new coordinator adopts the source's open workers (`adopt_children_from`)
so later reports, subtree authority and budget checks use the new coordinator.
Ordinary forks leave both with their source. `--descendants` deliberately opts
out of adoption to stop and close the source's subtree. The switch then stops and closes the
source (Close refuses a live child), rename the new child into the source's
name (that order is forced by the live-sibling name rule, §"Child names are
unique among live siblings"), then replay the source's routing spec
(`SetRouting`) so operator pins survive — a spec written for the old model
may misroute on the new one, and a failed replay names itself without
undoing the switch. The source's preset re-resolves on the fork (allowlists
and prompt are part of the seat; the preset's model loses to the switch's
explicit model), and a SANDBOXED source refuses the switch — the sandbox
block is not exposed on `ChildSummary`, so continuing would land the child
unconfined. Not carried: the executor binding, `max_depth`/`max_children`
(reset to defaults) and a top-level `skip_derived_index` (a subagent
re-inherits through the copied parent). The old conversation stays queryable
at its old model, one fork edge behind; a mid-turn source loses the
in-flight turn, since the fork starts from the last completed turn.

### Recall and memories

The recall verbs serve the recall index: `conversations.memory` (the
saved memory tree), plus two DERIVED index tables over captured
conversations — `conversation_window` (extracted ~3200-char windows of
dialogue and compacted tool-call arguments) and `conversation_summary`
(rolling LLM summaries). Search fuses one BM25 list and one vector list per
source with RRF (`recall.Search`); tool results are never indexed (they
appear in context expansion as size markers only).

Scoping is asymmetric BY DESIGN, and the request carries no scope field —
the daemon resolves it from the authenticated credential exactly as
`ConversationSearch` does: conversation-derived sources (summaries, windows)
read under the credential's scope, so an **admin's hits cover the whole
daemon's users** and a named user's cover only their own rows (an identity
that is neither admits nothing, `CodePermissionDenied` via
`recall.ErrInvalidScope`). A per-child credential resolves to its OWNER's
NON-admin identity (`recallOwner`, `cmd/rafikid/recall.go`): a child of an
admin reads that admin's own rows, never the whole daemon, and a child's
memory reads AND writes are its owner's. That surface is WIDER than the
child's `conversation_*` tools, whose reads are subtree-only
(`insights.ScopeSubtree`): `recall` is scoped by OWNER, not by subtree, so a
child reaches its owner's whole conversation-derived corpus. **Memories are
always the caller's own** — every memory method takes the caller's user id, never a scope, admin
included: a saved memory is private to whoever saved it. An empty owner is
`CodeInvalidArgument` (`recall.ErrNoOwner`).

Error mapping (`recallError`, `pkg/connectapi/recall.go`) over the store's
sentinels: `recall.ErrNotFound` → `CodeNotFound` (an unknown hit id, memory
or tombstoned memory name); `recall.ErrInvalidPath` (a bad memory path
label) and `recall.ErrNoOwner` (no owner) → `CodeInvalidArgument`;
`recall.ErrInvalidScope` (a scope admitting nothing) → `CodePermissionDenied`;
`connectapi.ErrNoBackfillBudget` (a backfill armed without a positive spend
ceiling — refused before any state is written) → `CodeInvalidArgument`;
`recall.ErrSearchUnavailable` (this database has no `pg_textsearch`) →
`CodeUnavailable`; anything else, store failure or otherwise →
`CodeInternal`. A handler-level refusal —
an empty `query`, an empty `id`, an unknown source name, non-JSON
`meta_json` — is `CodeInvalidArgument` before the manager is ever called.
When the daemon has recall unwired (no database), all recall and memory RPCs answer
`CodeUnavailable`.

**A database without the `pg_textsearch` extension searches nothing** (the
`embedded` server ships it; an external PostgreSQL may not have it): `Recall` and `RecallBackfill` answer
`CodeUnavailable` with `recall.ErrSearchUnavailable` — "recall search needs the
pg_textsearch extension, which this database does not have" — and the recall
indexer and summarizer never start, so no window, embedding or summary is
ever derived. Those two are the ONLY verbs gated on the extension.
`RecallBackfill` reaches that answer only AFTER its authority and budget checks,
so the refusal order never tells a caller what the operator's Postgres has
before it tells them they may not call the verb. The other verbs are
unaffected, `RecallContext` most deliberately: it EXPANDS a hit id the caller
already holds (it reads one entry, it never searches), so it is not gated even
though `Recall` is — a memory's `m:` id still expands, while window and summary
ids cannot exist on such a database. `RecallStatus` reports the empty index and
the memory RPCs work normally; memories are plain SQL. Without `vector`
alone the embedding columns stay `bytea` placeholders and search is BM25-only
(`recallCaps`, `cmd/rafikid/recall.go`).

Zero asymmetry between the two time-bearing requests: `Recall`'s
`since`/`until` treat **unset or the epoch as unbounded** (a filter that is
simply absent), while `RecallBackfill`'s `since` treats **unset as "from the
beginning"** — a real cut-over instant. `Recall`'s `limit` 0 means the
default (10); `RecallBackfill` has no default instant.

`MemoryRow.created_at`/`updated_at` and `RecallHit.when` are `Timestamp`s;
`RecallStatus.backfill_since` is a `Timestamp`, unset when backfill is off.

`Recall` accepts memory-only `meta_json` (JSON containment), `verified_since`
(using `updated_at` for memories without verification), and `exclude_expired`.
Memory hits carry `updated_at`, `verified_at` and `valid_until` when known.
Memory rows add version, verification/expiry/read timestamps, writer child and
conversation IDs when known, and the full body size in bytes. Content writes
refresh verification; verify alone does not change content.

Read, search and list prefixes, existing keys for edit/append/verify/delete,
and move/copy sources accept syntactically valid legacy paths including bare
`child` and `child.<non-id>`. Put, move/copy destinations, and append creation
require a valid `child.c_<id>` destination under `child`. These checks do not
broaden ownership: all operations run under the caller's owner.

### `Send` and the durable inbox

`Send` writes a row in `conversations.agent_inbox` before it reaches the
child, and `message_id` names that row: a prompt, a steer or an abort is
persisted before it is delivered, and retired only once the agent confirms it
entered a turn. On a `claude` child that row id is also what a captured
`UserMessage.message_id` names once the send's capture is published (see
"`UserMessage.message_id`: the captured half of the same link"); everywhere
else the field is empty.

**`PROMPT` and `STEER` mean different things per child kind — and on a `claude`
child, nothing.** A `STEER` is what lets a client say "send" without knowing
whether a turn is running: the daemon resolves it. For a fundi child a `PROMPT`
is queued as the next turn, while a `STEER` is injected into the turn that is
running, or enqueued as the next turn when none is
(`fundi.HandleSteerWithAttachments`). A `claude` child's `PROMPT` and `STEER`
both encode to the same stdin user message (`ClaudeProvider.EncodeOutbound`), so
the mode makes no difference on that path — a claude turn cannot be steered with
text, and stopping one is an abort (a signal, below). A `script` child pulls
both from its `Receive` stream with the mode on the message, and decides for
itself what to do with it.

The one exception is an **abort aimed at a `claude` child**. `claude -p` has
no in-band abort frame — the only way to stop it is to signal the process and
resume the session — so that abort is a signal plus a lifecycle operation
rather than a message, and it is never persisted. It still aborts; the RPC
returns success with an **empty `message_id`**, because there is no row to
name and an invented id would resolve to nothing. Storing it would risk
replaying a cancellation into an unrelated later turn.

**One message is one frame, and a frame has a size ceiling.** The row's text
plus every attachment is rendered as a single NDJSON frame written to the
child's stdin, capped at `protocol.MaxFrameBytes` (16 MiB) in BOTH directions.
A prompt that would exceed it is refused before it is persisted, with
`payload_too_large` and nothing queued — a frame the child's reader would
discard can only deliver nothing, and (before that check) it killed the child
and came back to pending, so every resume replayed it and killed the next one
too. The same limit is enforced again at delivery, where the rows are dropped
with reason `inbox_too_large` on the child's event stream instead of written.
Images are the realistic way to hit it: each attachment is downscaled at
ingest (`imagefit`, 1568×1568 / 1.15 Mpx) but stays lossless PNG, and the cap
applies to the SUM of one prompt's attachments, base64-inflated by ~4/3.

### Agent messages

The behaviour of a `Send` is chosen by the CALLER's provenance and, for a
child, by the kind on the caller's own stored row, never by an argument. One
observation of that row selects the path (`classifySendSender`,
`cmd/rafikid/agent_send.go`) on every face that carries a child's send: the
fundi `agent_send` tool and the child MCP face (`controllerSpawner.Send`) and
Connect `Send` (`ChildScope.AuthorizeSend`, implemented in
`cmd/rafikid/connect_childscope.go`).

| Caller | Behaviour |
|---|---|
| User credential, UDS local trust | Plain row, mode as sent; the owner guard bounds a non-admin user. |
| `script` child (`pkg/childsock`) | Plain row to its descendants only (`Authorize`), `PROMPT`/`STEER`/`ABORT`, step site default `child`. |
| `fundi` or `claude` child | Agent message, below. |
| Anything else (no stored row, a native subagent row, another kind) | Refused `PermissionDenied`: "sender is not a registered agent or script". |

**Targets.** An agent may message any agent `canReadChild` admits (its
subtree, or any agent of the same non-empty owner), except itself. The checks
run in one order (`authorizeAgentSend`), so an unreadable target always
answers the one refusal whatever else the request carries: an empty id is
`InvalidArgument` ("agent id is required"); the caller's own id is
`InvalidArgument` ("an agent cannot send a message to itself"); a target it
cannot read, whether foreign, unknown or in an ownerless lineage, gets one
identical `PermissionDenied`:

> agent %s is not one you can read; you may read and message agents your owner owns, and steer, kill or budget only agents you spawned (or that they spawned). Use agent_list with scope="owner" to see what you can read

then `ABORT` is refused `PermissionDenied` ("an agent may not abort another
agent; send it a message instead"), and a `where=child` step is refused
`PermissionDenied` ("a where=child step runs in the target agent's workspace;
an agent may only use where=sender steps"). Connect parses the mode and the
step shapes before any of these checks, since they are argument validation and
reveal nothing about the target. Once authorized, a Claude Code Task
subagent's own row is refused `invalid_argument` (reason `native_subagent`)
before any step runs or anything is queued; address its parent instead.
`Kill`, `SetBudget`, `SetRouting` and `Spawn` keep `Authorize`'s strict
subtree: messaging an agent grants no other authority over it, and a send
never resumes an exited target.

**Content.** An agent may send steps alone: an agent send with no text, no
image and no step is refused `InvalidArgument` ("message is required"), while
an image-only or steps-only send is accepted, the rendered step output becoming
the whole body. The text the recipient reads is wrapped as an injected
`message` block (`inject.KindMessage`): `<rafiki-event source="message">`,
then a header `from c_<id> ("<name>"): ` and the body, or
`from c_<id>: ` for an unnamed sender. The sender's id comes first, taken from
the credential's own stored row, never from tool input; the display name is
quoted and escaped (`agentHeaderName`: quotes, backslashes, markup and
controls become literal `\u`/`\U` escapes). Every continuation line of the
body (after LF, CRLF or a lone CR) is indented two spaces, so a body cannot
write a column-0 line that reads as another sender's header. The body is
otherwise passed through unescaped. The header is advisory attribution, not
authentication: a body can still carry text that looks like another header or
a closing tag, and neither a model nor a program may treat the header as proof
of who sent it. History, the cockpit and the web UI show the block in
`injected` with `injected_kind` `message`.

**Mode.** Connect `PROMPT` and `STEER` from an agent are both applied as
`STEER`, and `SendResponse.effective_mode` says so. A `STEER` lands inside a
running fundi turn and starts a new turn when the target is idle; a `claude`
child encodes `PROMPT` and `STEER` identically and handles timing itself.
Slash commands are never interpreted in an agent message (only plain `PROMPT`
text is classified, and the wrapped text begins with `<rafiki-event`), so an
agent sending `/exit` delivers that text and kills nothing. The accept-time
checks of every send still apply: an over-budget target is refused
`budget_exhausted` and an oversized frame `payload_too_large`, both before
anything is persisted.

**Script receivers.** An agent message to a `script` child arrives through
`Receive` wrapped and as `STEER`, one message per row, even when the sender
asked for `PROMPT` and even when the sender is not the script's parent: any
readable same-owner agent, including one in another tree, may send to it.
Script targets are exempt from the debounce, batching and wake limit below;
each message is delivered individually and immediately, since a script runs no
LLM turn. `ScriptMessage.Text` carries no authenticated sender, and a script
MUST NOT treat the header (or the mode) as authority for anything: a plain
sender can write lookalike text. A script's own `Send` to a descendant stays
plain.

#### The peer wake limit

An agent message to a `fundi` or `claude` target from a sender that is NOT a
live ancestor of the target (a sibling, a child messaging its parent, an
agent in another tree of the same owner) goes through the peer inbox
(`cmd/rafikid/peer_inbox.go`):

- **Durable first.** Each message is a pending inbox row with
  `source = '!agent-message'` and the sender's id as its key
  (`coalesce_key`), written before `Send`
  returns. Debounce delays delivery, never persistence, and the rows never
  pass through the notification coalescer, so one sender's second message
  never replaces its first.
- **Debounce.** Rows for one target are held for a 2 s quiet window with a
  10 s ceiling, then delivered in acceptance order in one envelope, never
  replaced and never truncated. A pending set too large for one frame
  (`protocol.MaxFrameBytes`, trailing newline counted) is split at a row
  boundary and delivered as several injections; the rows that did not fit
  stay pending for the next batch.
- **Wake limit per (sender, target).** A token bucket with a burst of 3,
  refilled one token per minute. A batch the daemon observes as mid-turn (the
  target's recorded status says a turn is running) is delivered free. A batch
  delivered to an idle target debits one token from each distinct sender in
  it; a sender with no token is held, its rows left pending, and delivered
  when a token refills or when the target starts a turn for any other reason.
  Other senders in the same batch proceed without it.
- **When it delivers.** Only when the target's recorded status is idle (with
  its budget not halted) or mid-turn. `compacting` does not count as
  mid-turn, even inside a turn, because a standalone compaction runs with no
  turn; it holds delivery, as do booting and every other non-turn status.
- **Restart.** Timers and tokens are in memory and reset on a daemon restart;
  the rows are not, and stay pending under the usual inbox recovery.
- **Exempt.** User and UDS sends, script senders, script targets, and a
  sender that is a live strict-subtree ancestor of the target
  (`childstore.IsDescendant` over registered children, so closing an
  intermediate child ends the exemption even though the owner still admits
  the message). Exempt agent messages are direct `STEER` rows.
- **Cross-daemon.** A target live on another daemon is refused `Unavailable`:
  "peer messages must be sent through the target's daemon". A target that is
  closed or passes to another daemon between that check and the row insert is
  refused `Unavailable`: "peer target is no longer available here". Nothing
  is accepted in either case.

The rule is status-based and approximate. Claude's prompt and steer are the
same stdin write, and fundi can requeue a late steer into a new turn, so
nothing proves which input started a turn: a token spent on a batch that lands
mid-turn only shrinks the later burst, and a turn-end race can give one free
wake, which a sustained loop does not get because it keeps meeting idle
targets. The limit bounds wakes, not messages: there is no per-pair pending
count, and the spend a woken turn incurs counts against the recipient's
lineage, not the sender's budget.

#### Rolling back across the peer inbox change

A daemon without the peer inbox treats `!agent-message` rows as notifications:
it can replace one sender's rows with its latest and truncate a batch. Before
downgrading to such a daemon, stop agent senders on every daemon sharing the
database, let the recipients drain, stop the new daemons, and check that no
peer row is left:

```sql
SELECT count(*) AS undrained_peer_rows
FROM conversations.agent_inbox
WHERE source = '!agent-message' AND state IN ('pending', 'sent');
```

Downgrade only when it returns zero. Never mark rows consumed or delete them
to pass the check; keep the new daemon running until they drain.

### Slash commands in a prompt

A plain `PROMPT` whose trimmed text begins with a registered `/command` is a **slash
command**, interpreted by the daemon before the message is queued:
`handleSlashCommand` (`cmd/rafikid/slash_commands.go`) runs from both
`connectAccepter.Accept` (`cmd/rafikid/inbox_wiring.go`, the Connect `Send`
path) and `Controller.Send` (`cmd/rafikid/controller.go`, the framed path
`SendFrame` uses and the path the spawners deliver a spawn's initial `prompt`
through), before anything is persisted. Only `PROMPT` text is interpreted;
`STEER` and `ABORT` never are, and neither is an agent message (applied as
`STEER`, and wrapped). The name is matched exactly and case-sensitively
against the registered set — `clear`, `compact`, `exit`, `model` — so an unregistered
`/foo` is an ordinary prompt, and a registered command a child kind does not
support is `InvalidArgument` (`protocol.ErrInvalidArgs`). There is no escape: a
prompt beginning with a registered name is interpreted, never delivered as
inert literal text, and a `claude` child would interpret a leading `/` itself
regardless.

| command | claude | fundi | script |
|---|---|---|---|
| `/clear` | mark the conversation and arm the session-id guard, then forward the text as a user message | queue the text; the engine appends a `clear` root through `conv.Handle.Append` (fresh working set, no horizon), then rebuilds the system prompt from the workspace's current instruction files and skills | `InvalidArgument` |
| `/compact [text]` | forward the text as a user message | queue the text; the engine runs a manual compaction (`text` = extra summary instructions) | `InvalidArgument` |
| `/exit` | `Kill` | `Kill` | `Kill` |
| `/model <id>` | restart the process on `<id>` with `--resume` (same child id and session); queues nothing | `InvalidArgument` (the cockpit forks instead) | `InvalidArgument` |

`/exit` calls `Kill` synchronously (resumable — it never sets `closed_at`, the
same `childScoped` rule as the `Kill` verb) and queues nothing, so the
response's `message_id` is empty, exactly as for a claude abort. `/clear` and
`/compact` do their side effects and fall through to the ordinary
persist-and-deliver path, so their `message_id` names the queued row. On a
fundi child, `/clear` reports status `maintenance` while it executes, and a
`/compact` that returns before attempting a summary reports a brief
`maintenance` then `idle`; a `/compact` that attempts a summary reports its
usual `compacting` then `idle`. Neither is a model turn. A claude `/clear`
reports no `maintenance` status.

`/model` is an operator command: a child credential is refused
(`permission_denied`), so an agent cannot move a conversation to another model.
It stops and relaunches under one lifecycle claim. The replacement uses
`--resume` with the live session ID, else the recorded one; a child with
neither is refused. Local Claude must be reaped by its owning daemon. Hosted
Claude requires `QueryLaunch` to return `REAPED` for the current launch on the
pinned executor after the Host slot retires. A reaped `Shutdown` ACK alone,
wrapper exit, and a remembered process group are not proof. An `UNKNOWN`
stop leaves the prior model unchanged and starts no replacement. Inspect the pinned
executor, stop any surviving process, then use ordinary `Resume` to establish
a fresh launch ID if the prior launch cannot be proved dead. Ordinary `Kill`
still attempts to stop the tracked Host and reports an error if it cannot
confirm the remote stop; `Resume` does not require a prior proof record.
For an exited row with an unconfirmed remote stop, target-only `Kill` returns
`exited_stop_unconfirmed`. A `Kill` sweep continues past such rows and returns
their IDs in `stop_unconfirmed_ids`, separate from the `descendant_ids` it
actually stopped. The list can include the target of a target-and-descendants
sweep. This includes exited hosted rows owned by another daemon: the serving
daemon neither queries nor stops those Hosts. Recursive close and model-fork
switch surface these warnings and can still close exited rows. The `Close` RPC
itself only finalizes rows; it does not attempt or confirm a process stop.

A successful `/model` changes the model even when the child was already on
the requested ID (it still relaunches). Both models must be concrete
`claude-*` IDs accepted by Claude Code, with optional `anthropic/` prefix;
other models require `rafiki models switch`. The in-flight turn is lost and
the prompt cache starts cold. The cockpit sends `/model` for this concrete
Anthropic case and forks otherwise.

For a fundi child the daemon does no side effect: the queued prompt reaches
`Engine.runSlash` (`pkg/fundi/engine.go`), which runs it against the
conversation instead of starting a turn (`docs/reference/fundi-compaction.md`).
After `/clear` or a successful summary compaction, fundi rebuilds its system prompt.
The fresh root already breaks the cached prefix. `EngineConfig.RefreshSystemPrompt`
re-reads the workspace's project tier, skills and (when configured) live pins;
`Config.systemPromptConfig` preserves the other launch sections.
`Conversation.SetSystemText` installs the new text before the next request,
including an overflow retry. A failed or cancelled rebuild is bounded and
keeps the previous prompt without rolling back the committed root.

For agent-written compaction the fundi runtime accepts an internal daemon
frame (not a slash command or inbox entry):

```json
{"type":"compact","id":"frame-id","operation_id":"cop_...","message":"<rendered hand-over envelope>","handover_bytes":123,"handover_source":"text"}
```

The fundi `compact` tool must be the only tool call in its response. A live child
can hand over nonempty UTF-8 text (at most 32 KiB) as `handover`, or resolve it
with its own memory-read capability via `memory`. A Claude child (the MCP face's `compact` tool) always holds both arms: `memory` reads the owner's memory through the recall store (refused only for an ownerless child or a daemon without recall), and `file` reads its workspace directly or through its bound executor (`claudeCompactService`, `cmd/rafikid/compaction.go`). For a fundi child, with the `read` capability,
`file` reads one regular file on the child's bound executor using `ReadTree`;
relative paths are resolved against the child's workspace on its home executor,
not a workspace on another executor. The lexical workspace check is a usability
guard, not isolation: a symlinked ancestor can resolve
outside the workspace. `ReadTree` refuses a symlink at the final component.
`ReadTree` and child bash run as the same executor user; any confinement is
provided by the executor sandbox, container, or VM. Paths containing an owner
secret value are refused before any file access. Secret values in the hand-over
text are refused at admission and checked again before delivery.

Admission reserves a durable operation and saves the old head as a lineage tag
`compact-<operation-id>`. Callers cannot move or untag this anchor, but can
still fork from it where its lineage scope permits. While the op is unfinished,
the daemon publishes `compacting` and holds durable inbox and peer messages and
volatile orphan deliveries. `admitted` goes directly to
`done` for fundi: the clear root, its hand-over (first message), and the phase
advance commit together. `draining`, `relaunching`, and `delivering` are
reserved for Claude. Kill stops the local runner even when operation storage
is unavailable. If it cannot confirm cancellation, it reports that separately
and keeps any known hold for reconciliation without reattaching the stopped
runner. Close fails closed if it cannot tombstone the child and cancel the open
operation together. A refusal before any Claude stop is attempted is
`cancelled`; its reason is recorded and emitted as an Error event, but it
does not set failed display state or block a new operation, `/clear`,
`/model`, or ordinary recovery. On daemon restart, this hand-back preserves
changes made to the child while compaction was held (such as a rename), and
uses the pre-placeholder status to decide whether to resume. A `failed`
operation is visible as
`compaction failed: <error>` and does not hold input.
Operator Resume cancels a failed operation and reopens the recorded session.
Recovery dispatches admitted fundi work before replay, without running the old
context's automatic continuation.

The fundi commit makes no model call, so when a `done` fundi operation is
reconciled the daemon queues one durable wake prompt (inbox row
`wake_<operation-id>`, source `compacted`) before releasing the hold, and the
child's first turn on the new context runs from it. The insert is skipped when
the child already has a pending prompt or steer, which starts that turn itself,
and a retry after a crash cannot add a second row.

A child's context warning level is its `context_warning` when set, else the
daemon-wide level (`agents.context_warning`, adaptive by default). After a
compaction the daemon raises the level to
`max(level, min(baseline + 0.15w, 0.9w))`, where baseline is the prompt size of
the first complete call after the latest `done` operation, so a floor at or
above the level never re-warns on the first call. `RAFIKI_CONTEXT_WARNING=0`
disables every warning whatever a child's level says. `compact` is refused,
with the numbers, when no complete call has finished since the latest `done`
operation (a pending call admits) or when the prompt has grown less than 10% of
the window above that baseline while it is still below 0.9w; the guard admits
on a database fault, unknown usage or an unknown window and does not depend on
the warning switch. When the floor is at least half of the current prompt, the
notice names the floor and picks a variant from the hand-over's share of the
baseline: when the estimated hand-over tokens are at least half the baseline it
names the hand-over's size, and otherwise it reports the measured prompt growth
over the calls since the boundary and the hand-over's size. Otherwise the notice
is unchanged.

Before downgrading to a daemon without compaction support, wait until
`SELECT count(*) FROM conversations.child_compaction WHERE phase IN ('admitted','draining','relaunching','delivering')`
is zero.


`handover_source` is `text`, `file`, or `memory`. The frame runs after the
in-flight turn and ahead of already-queued prompts. The runtime first prepares
its new prompt with current pins, without calling the model. If preparation
fails, there is no append or operation CAS. Otherwise the clear root, verbatim
hand-over and CAS commit together; only then does the runtime install the
prepared prompt and publish the live `compact` boundary before `compaction_end`.
The status pair also brackets a failed attempt; it is not a commit receipt. A
phase conflict rolls back the append and emits neither an error nor a boundary.

A Daraja-hosted Claude child with an established capture session can use
`compact`. Local Claude processes cannot. The acceptance reply queues the
operation; it does not authorize a stop. After capture drains, the daemon
requires at least one unused tool request with matching arguments in the
current capture generation and session. Any matching Task subagent request
causes an asynchronous refusal, as does having no match. The check consumes
all matching requests, including main-thread and Task subagent matches on
refusal. A later call needs a newly captured request. The daemon keeps up to
64 argument keys for the child’s capture generation, evicting the oldest key
when full. The parent keeps running on refusal. After validating a main-thread request the daemon requests exact
stop proof, then starts
a fresh session with the pins and delivers the hand-over first. In recovery,
`done` records a durable hand-over witness, not the retirement of its inbox row.
A dropped reserved row is neither an acknowledgement nor stop evidence. The
associated row survives inbox delivery and retention until reconciliation or
closure. Recovery can settle a dropped row and reuse the witnessed session only
after exact stop proof for the replacement; it consumes the same row and clears
the association together. An unconfirmed stop cannot authorize an ordinary
resume of that session. When an explicit fresh Resume takes over recovery,
it starts a new hand-over delivery window even if it reuses the unwitnessed
operation. Background reconciliation does not renew the window except while
delivery is paused by a budget halt.

After live `compact` admission, fundi ends the turn but parks already-queued
input (including steers and slash commands) without acknowledging it. The daemon
can dispatch the frame at idle; only a successful local append followed by
prompt installation lets that worker drain its queue. An ordinary abort, frame error, or
phase conflict does not release it. Retry the same admitted operation; for
cancellation or terminal failure, stop the runner by cancelling its lifetime
context (`Runner.Kill` for an in-process child), not by sending an `abort` frame.
The six-minute worker deadline is a fail-closed backstop to the daemon's retry
window. If the daemon verifies a durable `done` but the worker never witnessed
a successful append (e.g. a lost commit reply), stop that runner before replay;
reopen from the verified root rather than unblocking the old worker.

`/clear` on a claude child marks the child's main conversation
(`conversation.clear_pending`, migration 0049) and arms the session-id guard for
one intentional change (`Controller.clearExpected`); the guard and capture's
boundary are in the daemon-state-and-recovery skill. Adoption resets the
context warning without dropping queued pins. A pre-clear turn end held
behind capture still publishes in order, but cannot warn or set the durable
warning bit for the adopted session.

Because the command layer sits inside `Controller.Send`, a spawn's initial
`prompt` is classified too: `agent_spawn` with `prompt: "/exit"` kills the child
it just spawned.

### `Send` steps

`SendRequest.steps` (a repeated `SendStep`) names tool calls the daemon runs
at send time, BEFORE the message is queued; each step's rendered output is
appended to the message text the child reads ("text\n\nrendered", or the
rendered output alone when the request carried no text blocks). Every step
carries `where` (`StepSite`: `CHILD` runs on the target child's executor and
workspace, `SENDER` on the caller's own) and exactly one of `read`, `bash`,
`pymodule_run`. A `bash` step carries an optional `timeout` (a `Duration`;
unset or zero selects the 30 s default, a value above 60 s is refused
`invalid_argument`). On Connect an unspecified site or an absent kind is
refused `invalid_argument` per step, never defaulted; steps with `ABORT` are
refused the same way, because an abort carries no content. The `agent_send`
tool defaults an omitted `where` per caller, not in the tool: `child` for an
operator and a script child, `sender` for a fundi or claude agent, whose
`CHILD` steps are refused for every target, its own descendants included ("a
where=child step runs in the target agent's workspace; an agent may only use
where=sender steps"). An agent's tool call may omit `message` when it carries
steps; operator and script tool calls still require text. The response carries one
`StepSummary` per step — index, tool, where, outcome, byte count, truncated
flag — and NEVER a step's output, except the `echo` prefix a step asked for.
The handler runs the steps through the wired `SendStepRunner`
(`pkg/connectapi/send_steps.go`); until the daemon attaches one, a send with
steps fails `unavailable` while a stepless send is unaffected. The daemon's
runner is `cmd/rafikid/send_steps.go`, shared by the Connect `Send`, the
child-bound `agent_send` tool (`controllerSpawner`, also what a child
credential gets on the MCP face) and the operator MCP path (`userSpawner`).

**Execution.** All steps are validated before the first one runs, so a
refused send has no side effects; then they run sequentially in request order
under one 120 s deadline. The target must be deliverable (known, not exited, not shutting down) or the send is refused before any step runs. A refusal during validation runs nothing. A failure
during execution (`CODE_DENIED`, a lost executor, the deadline, the rendered
cap) leaves the side effects of earlier steps in place; the send still
enqueues nothing.

**Whose authority.** `CHILD` steps run on the TARGET's snapshot: its
`rafiki/executor` (must be live), `rafiki/workspace` (may be empty) and cwd.
`SENDER` steps run on the CALLER's, and only the output reaches the target.
A caller with a position in the agent tree is also held to its own tool
allowlist for `CHILD` steps, so it cannot reach a tool through a descendant
that it could not run itself; the operator is ungated. A `SENDER` step is refused `failed_precondition` when the caller has no
position in the agent tree (the operator and MCP face have none), and
`permission_denied` when the caller's own tool allowlist does not include the
step's tool: a fundi child needs `read`/`bash`/`pymodule_run` admitted by its
`tools` (nil admits all, `no_tools`/`no_builtin_tools` admit none); a claude
child needs no `tools` restriction at all (restrictions carried in its launch args or permission mode are NOT consulted, so the gate is coarse for claude callers); a script never qualifies.

**Limits.**

| Limit | Value |
|---|---|
| steps per send | 16 |
| `bash` timeout | default 30 s, at most 60 s |
| per-step executor call | 60 s (`bash`: its `timeout` plus 5 s) |
| whole send | 120 s |
| per-step output | 32 KiB, kept from the front, marked `[truncated: showing N of M bytes]` |
| rendered block | 128 KiB, refused `invalid_argument` naming the five largest steps |
| `echo` | first 2 KiB of the (post-truncation) output |
| header subject | 200 bytes |

**Outcomes**, keyed on the executor's `Failure.Code` (never message text):

| Result | Outcome |
|---|---|
| normal result | `ok` |
| `CODE_TOOL_FAILED` | `error`; the message is rendered inline and the send continues |
| `CODE_TIMEOUT` | `timeout`; rendered inline and the send continues |
| `CODE_DENIED` | the whole send fails `permission_denied` |
| `CODE_EXECUTOR_LOST`, `CODE_UNSPECIFIED`, a transport error or the deadline | the whole send fails `unavailable` |

**Rendering.** The appended block opens with a line naming the snapshot
nature of the content and a per-send random nonce (16 hex characters from
`crypto/rand`); each result follows a header
`=== <nonce> <index> <tool> (<where>): <subject> ===`, so content that
imitates a header cannot be mistaken for one. A `SENDER` step is labelled as
having run in the sender's environment.

### Event vocabulary

Every event payload is classified into a tier:

| Event | Tier | Purpose |
|---|---|---|
| `UserMessage` | durable | User prompt message (`ts` is its row's `created_at` — see "Message events"); attached images ride as `ImageBlock` content ahead of the text, live and in `GetHistory`. A `tool_result` rides a `UserMessage` too, with the call's `started_at`/`ended_at` when known (see "Message events"), and a tool's own images (a `read` of a PNG) ride inside its `ToolResultBlock` the same way. Text nobody typed — the harness's reminders and the daemon's own injected messages — rides `injected` instead of `content`, split out with its wrapper removed and carrying `injected_kind` (see "Injected text is split out"); every block in both lists keeps its `index` in the stored message. `message_id` names the inbox row the message delivered, set only on a claude main-thread capture the daemon linked and empty on every history read (see "`UserMessage.message_id`") |
| `SystemMessage` | durable | A persisted `system`-role row: a message the child's harness injected (a heartbeat nudge, an environment update, a file-changed notice), not something the user typed. Same `ts` rule as the other message events. Clients may render it distinctly and hide it by default; it is real history and is never omitted from `GetHistory` |
| `AssistantMessage` | durable | Assistant response message |
| `TurnStart` | durable | Start of an agent turn, emitted once per turn by both model-backed kinds: a fundi turn opens at `Emitter.AgentStart` (`pkg/fundi/emit.go`) before its first request, so `model` is unset there; a claude turn opens at prompt delivery — its prompt echo (`OutboundEchoNative`, `pkg/child/provider_claude_state.go`), before the first model request reaches the proxy — so `model` is unset there too, and the first assistant frame (which names one) does not reopen it. A second prompt/steer inside the same turn publishes no second `TurnStart`. `turn_id` is unset on both, since no producer mints one and `TurnEnd` carries none either |
| `TurnEnd` | durable | End of an agent turn. A fundi turn publishes it from `Emitter.AgentEnd`, a claude turn from its `result` frame. Both carry `usage` as the **final call's** token counts — `input + cache_read + cache_write` is the prompt size the NEXT call carries, which is what a client plots against the model's window and what a fork measures against its destination. It is deliberately not a turn total: an agentic turn makes one call per tool round and each call re-reads the cached prefix, so a sum would count the context once per call. A claude child therefore builds it from the last main-thread assistant frame's `message.usage`, NOT from the result frame's own `usage`, which claude accumulates across the whole session (the same shape `total_cost_usd` has) and which reported millions of prompt tokens for a ~400k-token conversation. A turn that made no call of its own omits `usage` entirely. Cost rides `cost_usd` when the producer can price the turn (fundi always reports one, a claude child omits it when the result frame reports none) |
| `ToolExecutionStart` | durable | Tool began executing (name, tool_use_id, parent_tool_use_id — the spawning Task call for a Claude sub-agent's tool) |
| `ToolExecutionEnd` | durable | Tool completed (duration, is_error) |
| `Retry` | durable | Turn-level retry with attempt count and reason. Today's only producer is the daemon's rate-limit auto-resume (`cmd/rafikid/ratelimit_resume.go`): `will_retry: true` announces a scheduled resume of a claude child whose turn a 429 killed — `reason` is the cause ("rate limited (HTTP 429)"), `resume_at` (a `Timestamp`) the fire instant (unset on resolution events and pre-field rows), `max_attempts` the cap on DELIVERED resumes (a 429 that re-targets a pending resume re-announces the same `attempt`, it does not count up); `will_retry: false` resolves it (fired, cleared by a clean completion, or the attempt cap reached), with the human sentence in `reason`. The abandoned resolution is accompanied by an `Error` event (`code: "rate_limit_auto_resume_abandoned"`), because a resolution event appends no transcript block. Wall-clock times are never embedded in `reason`: the producing daemon's clock zone is arbitrary (a container runs UTC), so clients render `resume_at` in the viewer's local zone. The cockpit renders the scheduling half as a system block in the transcript and shows ⟳ on the rail row until the resolution half arrives |
| `ChildSpawned` | durable | A sub-agent was created (child_id, parent_id, name, kind). Published on the NEW child's own bus at its own ordinal 0, and re-announced on resume. `kind` rides this event because it is known when the child is created and is immutable for its life, so no later event can contradict it — and because this is the one event that introduces a rail row for every spawner alike (the cockpit's form, the CLI, a tool, another client, a native claude subagent). Without it a client that only learned the kind from `ListChildren` drew a Kind-less row until the next re-list, which stranded the acknowledgement of the first message to a new fundi agent (a fundi send is retired by its text echo, chosen from the kind; a claude send by its `MessageDelivered` receipt). Absent from a daemon that predates the field: read `""` as unknown and fall back to the re-list |
| `ChildExited` | durable | A sub-agent exited (optional exit_code, signal) |
| `ChildClosed` | durable | A child LEFT THE STORE: it was closed (`Control.Close`, `CloseAllExited`, or a cascade's native thread children) and can never be resumed. Not an exit — a killed child stays listed and reports through `ChildExited`. Fields: `ancestors` (the chain from the child's parent up to the root; empty for a top-level child) and `labels` (the child's label set). Both ride the event because the subject predicate resolves scope against the childstore, which a close has just emptied — without them the one subscriber still drawing the row, attached to an ANCESTOR, could never be told it is gone (see "The one event that describes a child the lineage has forgotten"). Published BEFORE the store delete, by every close site. Consumed as a SIGNAL: clients answer it with `ListChildren`, because a close cascades and membership has one authority. Durable because the rail stream subscribes at that tier |
| `AgentStatus` | durable | Status change from the daemon's closed vocabulary |
| `Error` | durable | Turn or engine level error event. Code `capture_not_persisted` marks a claude turn whose rows could not be stored, `turn_failed` one that failed upstream with capture intact (see "Message events"), `claude_launch_failed` a claude child that died at LAUNCH — before establishing a session (or, on resume, on a binary that rejected a flag) — carrying its own stderr tail, or `(the process printed nothing on stderr)` when it printed none. Code `claude_relaunch_failed` marks a claude child an operator's tool-selection edit could not restart: the stop was confirmed but the resume failed, so the selection stays stored and the child is exited and resumable; the message reads `could not restart with the new tools: <reason>`. A launch failure publishes this because `child_exited` carries only a code; the process's own words are the diagnosis, and they reach the daemon from an executor-hosted child too (`pkg/daraja/host.go` relays stderr for every hosted kind) |
| `CompactionBoundary` | durable | The harness or the agent compacted this child's context (trigger and any token counts, summary, or hand-over metadata) |
| `ScriptOutput` | durable | One coalesced chunk of a script child's stdout or stderr. Fields: `stream` (`"stdout"`/`"stderr"`) and `text` — the newline-terminated lines or split pieces carried verbatim. Produced by the daemon's per-child coalescer (`cmd/rafikid/script_output.go`); see "Script output" below |
| `OperatorState` | durable | The operator-facing display state of a child changed (see "Operator display state" below). Fields: `display_state` (working/waiting/failed/idle/exited), `waiting_on` (set only when `display_state` is `waiting`: operator/question/schedule/job/children/events) and `msg` (the human sentence). Server-derived and deduplicated: published only when the (state, waiting_on, msg) tuple differs from the last published one. `AgentStatus` remains the machine status and is unchanged |
| `ChildRenamed` | durable | A live child was renamed (`Control.Rename`). Field: `name`, the new trimmed name. Published after the child record and its conversations are updated; the rail stream carries it, so every open cockpit and web tab converges without a reseed |
| `TasksChanged` | durable | The task ledger OWNED by this event's `child_id` changed. `kind` is one of `added`, `updated`, `dropped`, `assigned`, `orphaned` (a string, like `AgentStatus.state`, so a new kind needs no wire change); `tasks` are the rows the change touched as they read after it: `handle`, `content`, `active_form`, `status`, `assignee`, `drop_reason`; a `dropped` notice carries only subtree rows reading `dropped`, so a completed or failed descendant the drop left alone is not reported. Published only after the store mutation commits (`tasks.Notifying` wraps the ledger, `pkg/tasks/notify.go`; the one publisher is `Controller.publishTasksChanged`, `cmd/rafikid/task_ledger.go`), and silent on an error or a no-op mutation, so a consumer can never replay a change the ledger does not have. `assigned` (a spawned child's `task` handle) publishes on the SPAWNER's ledger (`Controller.Spawn`'s post-admission `Assign`) and `orphaned` (a dead child's unfinished rows) on each affected child ledger's bus (`Controller.handleChildExit`'s sweep); in both the event names whichever child owns that ledger |
| `ContentBlockDelta` | ephemeral | Live token/text streaming delta |

Twenty payload types today: nineteen durable (the eighteen durable rows above
plus `ScriptReport`, the `Report` verb's stored payload and a top-level child's `SetResult` verdict (kind `result`) — it reaches a child's own event log only when the child has no parent to push to or settle to) and one
ephemeral (`ContentBlockDelta`). The count is prose, not enforcement; the
wire's `Event` oneof is. The tier column is enforced by `pkg/eventlog`'s
`durableTypes` through `TypeName`/`TierOf` — every payload in the oneof is
classified on purpose, proven by `TestEveryEventTypeHasATier`.

### Parent child id

`ChildSummary.parent_child_id` is the id of the child that spawned this one,
empty for a top-level child. It is read from the `rafiki/parent` label
(`childstore.ParentLabel`) — one spelling only: migration
`0076_child_lineage_columns` rewrote every stored pre-rename `fundi/parent` key
to `rafiki/parent`, so rows written before the rename report it too.

### Child max_children

`ChildSummary.max_children` (31) is the child's live-descendant cap: the most
agents that may exist live beneath it at once. It is always set, because 0 is a
real value (the child may not spawn) and the row has no unset state. The cap is
read from the child's stored row on every spawn (`checkConcurrency`,
`cmd/rafikid/limits.go`), so a change takes effect on the next spawn with no
cache to refresh. `SetBudget` changes it, and lowering it below the live count
terminates nothing: the next spawn under it is refused `at_capacity`.

### Child settings summary

`ChildSummary` carries the stored settings a client needs to prefill an edit
without a second child RPC, all read from the snapshot the list already holds
(`snapshotToSummary`, `cmd/rafikid/connect_adapters.go`):

- `executor_set` (32, optional `StringList`): the stored executor ids, or the
  literal `all`. ABSENT for a legacy selector row, whose reach is a selector
  rather than an id list; when present it is the stored set itself.
- `secret_set` (33, repeated string): the stored secret patterns. It has no
  presence wrapper, so a nil stored set reads as the empty list (none).
- `notify` (34, string): the stored wake policy, `""` (the default, `all`) or
  `result`.
- `context_warning` (35, string): the child's stored warning level, `""` for
  the adaptive default or the fraction as a string.
- `provider_keys` (36, `ProviderKeys`): the child's provider key selection.
  Absent for a nil stored row; present-empty is an explicit empty selection.
  Omitted from `ChildSummary` in `GetChild`/`ListChildren` whenever the caller's
  credential is a child credential.
- `claude_mcp_servers` (40, `StringList`) and `claude_tools` (41, `StringList`):
  the claude child's stored selection of Claude Code's own MCP servers and
  built-in tools, with the same tri-state as the spawn fields (§"Claude's own
  tools").

Ids rather than machine names, because `snapshotToSummary` is a free function
with no executor store; a client (the cockpit) resolves ids through the
`ListExecutors` call it already makes. These seven fields are additive and do
not raise `protocol.Epoch` or the API level.

### A fundi agent's tools, MCP servers and skills (tools, mcp_servers, skills)

A fundi child's built-in tools, MCP servers and skills are chosen at spawn (its
spawn request, preset and profile) and can be edited afterwards by the operator
through `SetSettingsRequest.tools` (9), `mcp_servers` (10) and `skills` (11),
with `SetSettingsResponse` echoing the same fields (10, 11, 12). Each is a
`StringList`, TRI-STATE: absent leaves the stored selection unchanged,
present-and-empty means none, a list is those entries, and the single entry
`all` means everything. A `PresetRow`'s `tools` (10), `skills` (11) and
`mcp_servers` (12) are the same three lists; `SpawnRequest.mcp_servers` (44)
and the spawn path's own tool and skill choices feed the spawn-time value.
`tools` and `skills` are fundi-only; `mcp_servers` also applies to a claude
child, where it is the rafiki gateway server list, and is refused for a script
agent.

Storage and inheritance: the three selections are three nullable columns on
`conversations.child` (`tool_set`, `mcp_server_set`, `skill_set`, migration
`0116_child_tool_selection`), NULL meaning never edited, so the spawn-time
values in `config` apply. They are written only by the targeted column writer
`SetChildSettings`, never by the full-row upsert's conflict branch, so a stale
snapshot write cannot revert an edit. An operator's `mcp_servers` edit replaces
the agent's WHOLE set, including limits from its preset or parent; children it
spawns later inherit that set and can only narrow it (the ordinary chain rule);
children already spawned keep what they had. A person's fork, model switch or
compacting fork copies the edited lists to the new agent; a fork or spawn an
agent makes does not copy them (MCP servers come from the parent chain, tools
and skills from the preset). For an unedited source the daemon intersects the
source's effective MCP chain onto the fork, so a fork never widens.

Listed and active tools (`pkg/fundi/tools/toolbox.go`): the **listed** tools are
the definitions in the request's tool list. They change only at a **rebuild**
(launch, resume, `/clear`, compaction). The **active** tools are what a call may
run now; an operator's edit changes these. A fundi agent with any tool also has
`call_tool`, added to the listed set at a rebuild. An edit reaches the engine
as the frame `{"type":"tools"}` (`cmd/rafikid/settings_mutation.go`); the
engine's worker applies it between turns, never during a model call or a
compaction, so the edit applies when the current turn ends, or at once when the
agent is idle, and never wakes it. An idle or mid-turn edit changes no request
tool list: the change is one appended user message, a rafiki event of kind
`tools` rendered through `inject.Render` (`TOOLS CHANGED by the operator.`),
whose added definitions the model calls through `call_tool` until the next
rebuild. A listed tool removed and added back is announced as available again
without its definition and is called directly. A removed tool stays listed and
a call answers `"<name>" was removed by the operator`, so its definition keeps
using context until the next rebuild; a running call or background job is not
stopped. An agent spawned with no tools has no `call_tool`, so its first edit
changes the request's tool list (one uncached read). An added MCP server that
cannot be reached and has no saved list is left out with a warning and retried
at the next rebuild. A failed notice append publishes an error event, leaves
the active tools as they were and is retried at the next turn's start.
Rebuilds read the selection last applied while still serving prompt sections
from the active registry. Pinned by `TestToolEditKeepsTheToolListUntilARebuild`,
`TestToolAddedRunsThroughCallToolAndRefusals`,
`TestToolRemovedAndAddedBackIsCalledDirectly`, `TestRestartAfterAToolEdit`
(`pkg/fundi`) and the `Toolbox` tests (`pkg/fundi/tools`).

`rafiki settings <agent> --tools|--mcp-servers|--skills` edits the three lists
(replacing the list, or `+name`/`-name` entries applied to `ListAgentTools`'
chosen lists) and `--list-tools [--refresh]` prints what the agent could have.
`docs/guide/agents.md` "Changing an agent's tools" is the operator view.

### Claude's own tools (claude_mcp_servers, claude_tools)

A claude child's choice of Claude Code's OWN MCP servers and built-in tools
is a separate setting from `mcp_servers`, which names servers rafiki provides.
It is carried as two `StringList` fields everywhere: `SpawnRequest` (45, 46),
`PresetRow` (28, 29), `SetSettingsRequest` and `SetSettingsResponse` (7, 8),
and `ChildSummary` (40, 41). `claude_mcp_servers` names Claude Code's own MCP
servers by server name, or by `server/tool`; `claude_tools` names its built-in
tools. Both are TRI-STATE through the wrapper: absent takes the preset's
selection, then the daemon's default (`claude_docs` for a top-level child and
none for a subagent for servers; `Skill`, `WebSearch`, `WebFetch` and
`TaskStop`, plus Claude Code's file and shell tools in native workspace mode,
for tools), and present-and-empty means none; a list is that selection, and
the single entry `all` keeps everything. Both are refused for a kind other
than claude.
`ListClaudeTools` lists what Claude Code would load for a claude child on the
machine it runs on, with `refresh` asking the machine again rather than
answering from the last listing; no model is called. `buildProtocolSpawnRequest`
and `snapshotToSummary` (`cmd/rafikid/connect_adapters.go`) copy both pointers
verbatim so the tri-state survives each hop.

Resolution and listing (`cmd/rafikid/claude_tools.go`): `Controller.Spawn`
chooses the selection ONCE, directly after the workspace mode, and stores the
resolved lists on the child row; a kind other than claude with either list
present is refused (`claude_mcp_servers applies only to claude children`,
etc.; a script child keeps its own refusal table). `all` is the sentinel that
keeps everything, and an entry that names no server or tool is refused at
spawn. When `ExtraArgs` already carries `--tools`, `--strict-mcp-config` or
`--mcp-config` the caller controls those flags, so both lists stay nil and no
default is filled; a later `SetSettings` edit of either list on such a child is
refused with `InvalidArgument` naming the overriding flag (see the
`SetSettings` row). `ExtraArgs` carrying `--disallowedTools` is appended after
the selection's one `--disallowedTools` element and last-wins, so it replaces
the resolved server deny list; a launch whose deny list is non-empty and whose
`extra_args` carries the flag adds a warning saying so (spawn warnings, or the
resume warning event). `resumeRequestFromSnapshot` and the `Session` rebuilt on a
relaunch copy the stored lists nil-preserving; a nil list is a row from before
this feature and launches unchanged.

`resolveClaudeLaunch` runs ONCE per launch (spawn, resume, respawn and model
switch), after the launch executor is known and before the request is mapped
onto `ClaudeParams` or argv. Both lists nil leaves `SpawnRequest.ClaudeLaunch`
nil. An executor whose `Describe` lacks `claude_tool_selection` gets no
selection and the warning `executor <name> is too old to limit a claude
agent's own tools; upgrade it`. A selection that names servers
(`claudetools.NeedsInventory`) lists the machine through the executor's
`AdminService.ListClaudeTools`, or in the daemon with `claudetools.List` and
the local launch's environment when there is no executor pool. The listing
runs in the auth mode the launch uses: an unproxied daemon (no proxy URL, or
claude outside `RAFIKI_PROXY_KINDS`) launches through Claude Code's own login
on both the local and executor paths, so the listing is passthrough (no
`ANTHROPIC_AUTH_TOKEN`); a proxied local launch always carries the proxy token,
so its listing carries the placeholder; a proxied executor launch follows the
billing choice (`passthrough_auth` and the model). The names exempted from
denial are `rafiki` and the names from `claudeMCPServerNames`, and only while a
live gateway actually serves claude MCP for the child (`claudeMCPEnabled`:
a proxy URL and claude in `RAFIKI_PROXY_KINDS`); on an unproxied daemon no
gateway names are exempted.
A listing failure is logged and passed as a nil inventory, which
`claudetools.Resolve` answers strict with its own warning: a child never gets
every server because a listing failed. Warnings ride the spawn's warnings,
and on a resume they are logged and published as warning events. The resolved
selection rides `ClaudeParams.tool_selection` and is recorded per live child
(`noteLaunchedClaudeTools`), so an abort restart rebuilds the same flags
(`Controller.darajaClaudeAbortSpec`) without running a new listing.

The same launch record carries the two tri-state lists the launch resolved from
(`noteClaudeLaunch`). An operator edit of `claude_mcp_servers` or `claude_tools`
stores the new selection first and compares it with that launched record:
when they differ the child is restarted while idle through the shared
`/model` relaunch path (`relaunchClaude` in `cmd/rafikid/claude_relaunch.go`),
re-checked after every `TurnEnd`, after each edit and after each relaunch, so an
edit made during a relaunch is applied next. Claude's own running tasks hold the
relaunch; a rafiki background job does not. The exit of a relaunch keeps each
workspace in which a job of the child runs (`keptWorkspaces`), a job that ends
between the stop and the resume is queued for the replacement, and the kept
workspaces are released when the child exits for good or the resume fails.
Before the stop, the relaunch
warms any listing the stored selection needs (`warmClaudeToolListing`), so a
cold listing never sits between the stop and the resume; a daemon crash in
that window is an accepted residual and leaves the child exited and resumable.
The overhead signature records the LAUNCHED selection (both lists, absent
distinct from empty), so a request sent between an edit and its relaunch keeps
the old signature and the operator's own edit raises no Grew warning.

The listing cache lives on the Controller: key is executor id, cwd and the
launch's auth mode (passthrough or token), plus, for a local listing (no
executor), the child's config dir and a sorted sha256 of its env overrides
(nil and empty hash alike), because two children in one cwd with different
Claude accounts can load different servers. An entry answers until it is 10
minutes old; concurrent requests for one key share one run; the run is bounded
by 45 seconds and is not attached
to any one caller's cancellation, so a caller that gives up leaves it running
for the others; a failure is never cached; an executor's entries drop when it
disconnects or reconnects. `ListClaudeTools` implements
`connectapi.ClaudeToolLister` (wired in `main.go`), refuses anything but a
claude child with `InvalidArgument`, answers a disconnected executor
`Unavailable`, and fills `short_name` from `claudetools.ShortName`.

The same RPC answers a PLANNED spawn (`ListClaudeToolsRequest.spawn`, exactly
one of `child_id` and `spawn` set; nothing is started, stored, minted, leased
or notified, though a cached listing may be filled). The daemon reuses the
functions `Controller.Spawn` runs, not a copy: `resolveSpawnBase`
(`cmd/rafikid/claude_tools.go`) resolves the preset, both model aliases,
routing and the default kind; `resolveSpawnClaudeTools` resolves the workspace
mode and the claude tool choice; `checkPlannedSpawnReferences` runs the
adoption, schedule-carry and fork authority checks `Spawn` runs;
`resolveSpawnMachineFacts` (inherited executor grant, owner name, executor set,
row labels) and `claudeLaunchExecutor` (nil for the daemon's own host, else
`darajaLaunchExecutor`) name the machine; and `claudeLaunchListingTarget` is
the one builder of a listing target both `resolveClaudeLaunch` and the listing
use, so the cache key a planned listing fills is the one the spawn reads.
`chosen_mcp_servers` and `chosen_tools` carry the tri-state the spawn would
store (absent when `extra_args` carries `--tools`, `--strict-mcp-config` or
`--mcp-config`, which leaves both nil), `choice_source` is `request` when the
request named a list, else `preset` when the preset supplied one, else
`default` (empty for `child_id`, which answers the stored lists), and `machine`
names the chosen executor (its `machine` label or id) or stays empty when the
daemon's own host launches the child. `choice_only` skips the machine question
(no cwd needed, `servers`/`builtins`/`listed_at` empty, `machine` empty when
none can be chosen, an old executor never refused); a full listing requires
`cwd` ("cwd is required"), runs the same `os.Stat` check Spawn runs when it
launches locally (a cwd missing on the daemon host is the same `InvalidArgument`
"cwd: ..."; a routed launch never stats it), and answers an executor lacking
`claude_tool_selection` the same `FailedPrecondition` a child listing answers.
A non-claude agent after the preset is `InvalidArgument` ("only a claude agent
has Claude Code's own tools"). The refusal set deliberately covers the choice
and machine chain plus the agent-naming authority checks: spawn admission that
starts nothing and changes neither (spawn limits, sibling names, secrets, the
MCP chain, prefill, wire-level validation) is `Spawn`'s alone, so a listing
may answer for a spawn that then refuses with its own error and never reports
a different selection or machine.

### Child context overhead

`ChildSummary` carries two fields about what the agent's requests carry before
any conversation:

- `context_overhead_tokens` (38, optional int64): the estimate of what every
  request carries before any conversation. ABSENT until it has been measured,
  so an unmeasured agent and a measured zero stay distinguishable.
- `context_overhead_warning` (39, string): why the overhead needs attention,
  empty when it does not.

Both are additive and do not raise `protocol.Epoch` or the API level. The full
breakdown is `GetContextBreakdown`, which also carries `context_warning_tokens`
(7, int64): the prompt size at which the existing context warning fires for the
agent, 0 when warnings are off or the window is unknown. That is the
`agents.context_warning` / per-child `ContextWarning` / adaptive level raised by
a compaction floor, never the overhead warning above; the repeat step
(`contextWarningRepeat`) is not part of it.

### Child workspace tools

`SpawnRequest.workspace_tools` (36) and `PresetRow.workspace_tools` (24) carry
the mode; `ChildSummary.workspace_tools` (30) reports it RESOLVED AT SPAWN for a
claude child: `""` for native (Claude Code's built-in file and shell tools on the
launch host), `rafiki` for those disallowed and rafiki's executor-routed tools
served over MCP instead.

A claude spawn that names no mode gets rafiki mode, which is the default: the
built-ins act on whatever host the child was launched on with no way for the
model to say which machine it meant. The default is a CAPABILITY question, so
the daemon resolves it against what it can actually serve — an executor pool to
route a workspace tool to, and an MCP face for this child — and falls back to
the built-ins where either is missing. Declaring `rafiki` there is a refusal,
never a downgrade: a caller that asked for executor-routed tools must not get a
child that quietly reads the launch host instead. `native` is a pin and always
means the built-ins, on every daemon.

The vocabulary, the `""`/`native` fold and the three refusals are the `Spawn`
row's; resolution happens ONCE, in `Controller.Spawn`
(`Controller.resolveWorkspaceTools`, `cmd/rafikid/workspace_tools.go`, beside
the kind it depends on), and is persisted on
`childstore.Session.WorkspaceTools`, which a resume reads back and never
re-resolves. Because the row keeps only the RESOLVED mode, a client composing a
continuation from a `ChildSummary` re-DECLARES it — the cockpit's model switch
sends `native` for a source that reports `""` — rather than leaving the field
empty for the daemon to default a second time. The launch half — the
`--disallowedTools` list, `ENABLE_TOOL_SEARCH`/`alwaysLoad` and the Claude-shaped
replacements — is `docs/reference/executor-protocol.md` under `workspace_tools`.
The default degrades QUIETLY on a daemon with no executor pool (the laptop
shape, where the built-ins are simply correct) and at WARN on a daemon that HAS
the pool — there the only missing piece is the MCP surface, a misconfiguration
whose sole other symptom is a tool surface quietly reverting.

A RESUME (and a respawn) relaunches from that row and never re-resolves it, so
it is the one place that can meet a mode this daemon can no longer serve. It is
refused `CodeFailedPrecondition` (`protocol.ErrNotResumable`) rather than
launched: the argv still disallows the ten built-ins while nothing replaces
them, so the child would come back toolless with its row still claiming a mode
nothing serves, and downgrading it to the built-ins would change its tools
mid-conversation and rewrite a decision nobody re-made. The message names what
to restore and the `workspace_tools "native"` pin a replacement can use.

Pinned by `TestWorkspaceToolsDefaultsToRafikiWhereServable`,
`TestWorkspaceToolsDefaultOnAnUnservableDaemonStoresTheBuiltins`,
`TestWorkspaceToolsResumeRefusedWhenTheDaemonCannotServe` and
`TestWorkspaceToolsResumeRefusalIgnoresServableAndNativeChildren`
(`cmd/rafikid`), and by
`TestWorkspaceToolsRafikiClaudeChildReportsTheModeItSpawnedWith`
(`test/integration`, which also resumes a served rafiki-mode child).

### Operator questions

A question is a RECORD the operator opens, never a retelling: it stays put
while the next settle arrives, the operator answers it from a queue on a phone
or in the TUI, and an answer binds to the revision they read. The design is
`docs/plans/2026-12-12-questions-design.md`; the storage is
`conversations.question` plus its `conversations.question_event` thread
(migration `0094`), owned by the asking child's owner.

**Who asks.** The asking-capable check is ONE snapshot of the caller's child
row, evaluated per call: registered, non-native, kind `fundi` or `claude`, no
`rafiki/parent` label, non-empty owner (`askingCapable`,
`cmd/rafikid/questions.go`). A parented child asks its coordinator with
`agent_report`; a script, a native Task subagent and an ownerless agent have no
question tools at all. The Connect verbs and the agent tools run the SAME
service (`questionService`), so a refusal is identical whatever face a call
arrives on. The six mixed verbs are `namedUserOrChildToken`; `AnswerQuestion`,
`AnswerGroup` and `WatchQuestions` are `namedUser`: a child credential can
never answer or watch.

**The heartbeat.** Once `snapshot_end` has been sent, `WatchQuestions` sends a
`heartbeat` change every 15 seconds (`questionHeartbeatInterval`,
`pkg/connectapi/questions.go`). It carries nothing and its `seq` is zero: it
exists so a client's idle window measures whether the daemon and the path to it
are alive, rather than measuring quiet. Clients ignore it, and it never ends a
snapshot in progress.

**Refusals.** The three `CodeFailedPrecondition` answers carry an
`ErrorInfo` reason (`pkg/rpcreason`, `protocol.ErrQuestion*`), because the code
alone cannot say which precondition failed and a client takes a different
recovery for each:

- `question_stale`: the caller named a revision the question has moved past
  ("question changed; reload it"). Nothing was written; re-read the question and
  act on its current revision.
- `question_not_open`: the question is final, so it cannot be edited, answered
  or withdrawn ("question is not open"). A reply is still allowed.
- `question_group`: an `AnswerGroup` precondition failed (an id outside the
  group, a question not awaiting the operator, a missing recommendation, or a
  repeated id). No question in the round was answered.

Both SDKs expose a predicate per reason: `Error::is_question_stale`,
`is_question_not_open` and `is_question_group` in Rust, and the
`ConnectError.question_stale` / `.question_not_open` / `.question_group`
properties in Python.

**The agent tools.** `question_create`, `question_update`,
`question_withdraw`, `question_reply`, `question_list`, `question_get` are
registered for an asking-capable child on the fundi tool set
(`tools.ToolOpts.Questions`, bound by `Controller.questionServiceForChild` /
`questionServiceForSpawn`) and on the MCP face, and they are exempt from the
budget gate exactly as `agent_report` is: a halted child is precisely the child
whose operator must decide whether to raise the cap. The binding carries the
resolved caller, so no tool argument can name another asker or owner.
`question_list` defaults to the open questions and treats an empty state, turn,
ledger, group or since as NO filter; `question_update` carries only the content
fields, so it never moves a question between ledgers or groups.

**`agent_report kind=question`.** From a parented child: unchanged, it goes to
the parent, which decides whether the operator needs to see it. From a
top-level non-script child: refused `CodeInvalidArgument` BEFORE the
`script_report` event is published, with "a top-level agent has no parent; ask
the operator with question_create" when the child is asking-capable and "...;
state the question in your reply" when it is not. A top-level script's
`question` keeps its event-only behaviour. The stored
`conversations.child.pending_question` column is gone (migration `0095`); the
display state derives `waiting_on=question` from the records instead (see
"Operator display state").

**Delivery to the asker.** The question record is the outbox: `delivered_seq`
says how much of it the asker has been given. An operator action writes the
event, the question's new state and the asker's inbox row in ONE transaction
(`inboxdb.AcceptQuestionTx`, fenced on the child row's daemon and tombstone),
advancing `delivered_seq` with the row. The row is an ordinary notification, not
a peer one: source `"question"` (`inject.KindQuestion`), mode `STEER`, coalesced
on the question id, never interpreted as a slash command. After the commit the
daemon kicks the asker's delivery when it is live; a killed or exited asker's
row waits for `replayInbox` on resume, and a boot-time catch-up
(`catchUpQuestions`) covers a question answered while another daemon owned the
asker. A CLOSED asker never gets a row: the record still commits with
`delivered_seq` behind.

**The frame.** Self-contained, built from the whole record so a delayed frame is
still complete, and bounded well below `protocol.MaxFrameBytes` by the field
caps:

```
<rafiki-event source="question">
q_01... "template removed mid-create" rev 3
answered by u_01...:
b: "drop the template condition from the ask set"
"yes, and send a found volume to its cluster's metadata"
Full record: question_get q_01...
</rafiki-event>
```

A reply frame carries the reply text and the question's current `rev`; a
withdrawal frame says so. Agents are told to read the record (`question_get`)
before acting on a delayed reply and to check its state.

**`WatchQuestions`.** A dedicated owner-filtered server stream, not
`WatchTree`: (1) subscribe to the owner's question changes, buffering; (2) send
a consistent snapshot of the open questions with their events, then a
`snapshot_end` marker, sent even when the snapshot is empty; (3) send buffered
and live changes, each carrying the question's `seq`, so a client applies a
change only when its `seq` is higher than the one it holds, so a write committed
between the subscribe and the snapshot is therefore not lost, and an older
`seq` never overwrites a newer state; a change to a final state arrives as a
removal from the open view; (4) a slow subscriber's bounded buffer ends the
stream with a reason, and every reconnect starts again at step 1, replacing the
client's view. Changes are daemon-local like `WatchTree`; history (final
questions) is paged with `ListQuestions`.

**Secrets.** Every string a question stores or delivers (title, body, option
fields, recommendation, reason, ledger, group id, reply and answer text) is
checked against the owner's known secret values before any write or
publication, on every face. A refusal writes no row, delivers nothing and does
not echo the value.

**Deploying migration `0095`.** The migration drops
`conversations.child.pending_question`, a column every older daemon reads and
writes on ordinary child persistence, so **stop every daemon before
migrating**. Rolling back to a daemon that predates the questions change is the
peer-inbox shape: the older daemon reads the `question`-source inbox rows as
ordinary notifications, so drain them first and downgrade only when none is
left:

```sql
SELECT count(*) AS undrained_question_rows
FROM conversations.agent_inbox
WHERE source = 'question' AND state IN ('pending', 'sent');
```

Never mark rows consumed or delete them to pass the check.

### Operator display state

`GetChild` and `ListChildren` report three SERVER-DERIVED display fields on
every `ChildSummary`, and a change in them is published as a durable
`OperatorState` event. They answer "what is this child doing, from an
operator's point of view" — a question the machine status (`Status`, the
recovery resume signal) deliberately does not answer. The machinery is
additive to the wire (three new fields, one new event payload) and needs no
API-level or epoch change.

| Field | Meaning |
|---|---|
| `display_state` | One of `working`, `waiting`, `failed`, `idle`, `exited`. A string, not an enum, so the set may grow without regenerating clients — the same rule `status` follows. Empty is never a value: a server that cannot derive a state omits it |
| `waiting_on` | The reason a child is `waiting`: `operator`, `question`, `schedule`, `job`, `children` or `events` (the set may grow). Set only when `display_state == "waiting"`; empty means "not waiting" |
| `display_msg` | The human sentence explaining the state, rendered verbatim. Empty when there is nothing to say |

The derivation is one function's answer, consumed by `list`, the rail and the
OSC emitter — no consumer re-derives it:

- `working` — the machine status is anything that is neither `idle` nor
  `exited` (streaming, tool_running, …, `spawning`, `shutting_down`, and any
  status the deriver does not recognise). It outranks every other state.
- `waiting` — the turn ended and the child expects to be woken; `waiting_on`
  says by what. A foreground `bash` or `pymodule_run` blocks the turn, so the
  child is `working`, never `waiting`.
- `failed` — an idle child whose last turn failed: a fundi turn error, or a
  claude child's main-thread request that failed upstream with no later
  success (see "A claude turn's failure"). A claude child's own `result`
  error frames (`is_error`, `error_max_turns`, ...) are not read, so a failure
  Claude Code produces without an upstream error is not derived.
- `idle` — the turn ended and nothing is expected.
- `exited` — dead.

`waiting_on` sources:

| `waiting_on` | Set when |
|---|---|
| `operator` | The child is budget-halted: raising the cap is the operator's call, and it outranks a question the child asked before the halt. Only a TOP-LEVEL child ever becomes `waiting_on: operator` |
| `question` | The child has at least one OPEN question waiting on the operator (`waiting_on: question`, design §7). Derived from the question records (`questions.Store.HasOpenOperatorTurn`), never from a stored string, so an edit changes the title the moment it commits and an answer clears it. Only a TOP-LEVEL child ever becomes `waiting_on: question`; a mid-tree child asks its coordinator with `agent_report` |
| `schedule` | A pending wakeup or cron job, or a claude child owed a rate-limit auto-resume (its row carries `rafiki/rate-limit-resume-at`). The rate-limit case outranks `failed` — the 429 that failed the turn is what the resume retries — and its `display_msg` is `rate limited (HTTP 429); auto-resume at <RFC3339 UTC>`. When the resume is delivered, cancelled by a success, or abandoned at its attempt cap, the label clears and a still-stored turn error reads `failed` again |
| `events` | News is queued in the event buffer and not yet delivered (a settle fragment held for its debounce) |
| `job` | A background job is running |
| `children` | A descendant (any depth, script children included) is not idle/exited. A descendant's own wait does not propagate upward |

Precedence when several hold: `operator` > `question` > rate-limit resume
(`schedule`) > `failed` > `children` > `events` > `job` > `schedule`. `working`
outranks all of them, and `waiting` only ever applies to a child whose machine
status is `idle`.

`failed` is carried by one per-child stored fact
(`conversations.child.last_turn_error`), per turn: when a new turn starts the
daemon clears it, and for a non-script child the stored `result`, so a
failure from an earlier turn never rides a later turn's display. An ordinary
status transition with nothing to clear costs no extra row write. A manual
`/compact` from idle is not a turn and keeps both; a script child's `result` is
the work product of its whole run and is never cleared this way.

`question` is NOT stored on the child: it is read from the question records on
every display computation (a bounded read, `displayStateScheduleTimeout`), so it
survives a daemon restart, a child restart, and a turn boundary, and it is
refreshed on every question commit (`questionService.committed`). A daemon with
no question store never shows it. The `display_msg` is the newest open
operator-turn question's title, first line only, truncated to 200 runes; a
budget halt shows its fixed sentence and no question title, because the halt is
why the child is not working.

`done` is NOT a daemon state: a finished child is `idle`, and "unseen" is a
viewer property (a front-end concern, not the wire).

`rafiki list` renders the mapping in its STATUS cell: an `idle` child shows
`waiting:<waiting_on>` or `failed` instead of `idle`, while every other machine
status (`streaming`, `tool_running`, …) is shown unchanged. The `--status`
filter stays on the machine status, not the display state.

**The event.** A change in the (display_state, waiting_on, msg) tuple is
published as a durable `operator_state` event (tier: `durable` — see the event
vocabulary above). It is durable so the rail, which subscribes durable-only,
receives it and replay dedupes it by ordinal. `agent_status` remains the
machine status and is unchanged.

### Script output

A script child's stdout and stderr are published as durable `ScriptOutput`
events, coalesced per child per stream: one event per line would flood the
event log at line rate. The contract (`cmd/rafikid/script_output.go`):

- **Coalescing** — lines buffer per stream and flush at 4 KiB or 250 ms
  after the stream's first unflushed line arrived, whichever first.
- **Seal-before-append** — buffered units are SEALED at the size trigger, so
  a size-triggered event is at most ~4097 bytes (a 4 KiB unit plus one line
  that arrives before the seal) and no line is ever split by coalescing.
- **Oversized lines split at exactly 4 KiB, at a rune boundary** — a lone
  line longer than the bound becomes sequential pieces, each capped at 4 KiB
  (the cap respects the UTF-8 rune, never cutting mid-rune), each carrying
  no newline; the pieces concatenate byte-faithfully. A newline-free run on
  stderr delivers unterminated 4 KiB FRAGMENTS past the bound, so a
  `\r`-only progress bar cannot grow daemon memory without bound.
- **UTF-8 fidelity, not byte fidelity** — every chunk is sanitized with
  `strings.ToValidUTF8` at ingestion, because a mid-rune cut would otherwise
  hand protobuf-go a string it refuses to marshal. The contract is
  line-faithful for valid UTF-8 input; arbitrary bytes are not guaranteed.
- **Concatenation reproduces the stream** — every `ScriptOutput` event for
  one stream, in ordinal order, concatenated, reproduces that stream's
  valid-UTF-8 output (each line carries its own `\n` terminator; split
  pieces carry none).
- **Flush-before-exit** — the final flush runs on child exit BEFORE
  `child_exited` publishes, so the last output event's ordinal is strictly
  below the exit's and a backfilling client sees the whole output before the
  exit.

Rendering: `rafiki logs`/`tail` render `ScriptOutput` text one-line-per-event
(stdout verbatim, stderr prefixed `stderr| ` at the EVENT's granularity, the
text flattened to that one-line form). The cockpit renders per rendered line
with a `stderr│ ` failure-colour prefix, joining adjacent same-stream
split-piece events so an oversized line stays whole on screen
(`pkg/tui/session.applyScriptOutput`).

`CompactionBoundary.pre_tokens`/`post_tokens` are both `optional`, and which
of them a boundary carries depends on who wrote it. The LIVE event (emitted
when Claude Code's own `system/compact_boundary` frame arrives, and by the
fundi emitter when its own compaction ends) carries both. A
REATTACH-synthesized instance of this event — built from a stored
`conversation_message` row tagged `kind='compaction_summary'`, not from the
live stream — carries `pre_tokens` (an approximation: the previous turn's
`input_tokens`, the size of the context the boundary replaced) and, for a
fundi compaction, `post_tokens` too: that compaction records the size of the
working set it leaves behind on the row's `output_tokens`, from the same
computation the live event reports, so a client continuing from the boundary
reads a recorded number rather than guessing. A claude-code boundary row (the
provider's own summary message) records no post size, and neither does one
compacted before the field was stored, so those carry `pre_tokens` alone. The
`pre_tokens` approximation appears only when a prior turn's `input_tokens` is
nonzero: with no prior turn, or one with 0, the stored `input_tokens` is NULL
and the reattach event carries NEITHER token — the bare one-sided format. A
client renders the two-sided and one-sided cases differently for exactly this
reason — see `pkg/tui/session`'s `formatCompactionBoundary`.

The `compact` trigger marks a clear-root boundary written by the agent's
`compact` tool, distinct from `/clear` (`clear`) and harness compaction. It
carries `operation_id` (5), optional `handover_bytes` (6), and `handover_source`
(7). An absent byte count means unknown, not zero. The hand-over itself
arrives separately as injected content of kind `handover`.

`CompactionBoundary.summary` is the text the conversation continues from,
built by one function, `eventconv.CompactionSummaryText`: the summary row's
text blocks without the ones its harness injected around the summary (Claude
Code's reminders), so a claude-code row yields Claude Code's summary block and
a fundi row its whole summary message. Every instance built from the stored
row carries it, and so does fundi's live event, which renders the message it
stored through the same function. It is empty for a `/clear` boundary and for
the live event built from Claude Code's `system/compact_boundary` frame, which
carries no text (the captured summary row's own boundary follows it). The
cockpit draws it under the divider as an injected block of kind
`compaction-summary`: collapsed, expanded at the ^O level that expands
injected messages. A Claude Code summary that capture stored as an ordinary
row instead arrives as a `UserMessage` whose only non-reminder block is in
`injected` with that kind (see "Injected text is split out").

`AgentStatus.state` is one of the eleven `protocol.Status` values: `spawning`, `idle`,
`streaming`, `running`, `tool_running`, `compacting`, `maintenance`, `batch_wait`, `blocked_ui`, `shutting_down`,
`exited`. It is a string rather than an enum so a new daemon status does not require
regenerating every client.

`running` is the script child's status, and it behaves differently from every
other state: a script child spawns DIRECTLY into it — the transition is
recorded once at spawn, before the child's stdout is read — and output never
moves it. A script has no turns, so the turn machinery
(`idle`/`streaming`/`tool_running`/…) never applies; only the process exit
replaces `running` (via `shutting_down` on a kill). It is a working status
for every consumer that asks "is it working": attach's busy wait, the rail's
live-set and animated glyph, and the CLI's status colour all include it.
(`pkg/child.StateMachine.ForScript` is the enforcement point; the machine
must be configured before the first event or the status is misreported.)

`AssistantMessage.cost_usd` and `TurnEnd.cost_usd` carry **different**
meanings despite sharing a name and a stream. `AssistantMessage.cost_usd` is
the RUNNING total for the CURRENT turn only, so far — every iteration of that
turn up to and including this reply, deliberately excluding every completed
prior turn. It fires once per LLM reply, before the turn ends, and is what
lets a live viewer (the TUI rail) show a cost figure moving during a
still-running turn. `TurnEnd.cost_usd` is that same turn's FINAL cost, fired
once when the turn actually ends. A client that wants a running
conversation-lifetime total sums settled `TurnEnd.cost_usd` values across
prior turns and adds the latest `AssistantMessage.cost_usd` — summing
`AssistantMessage.cost_usd` figures directly double-counts, since each one
already includes every earlier iteration of the same turn. Both fields are
`optional`: absence means "not yet priced" (no catalog entry for the model),
distinct from a reported zero (priced and genuinely free).

### Executor administration

The executor verbs above share one vocabulary. There are two kinds of
executor:

- **Durable** — minted by `EnrollExecutor` (a one-time enrollment token the
  executor redeems) or `CreateExecutor` (row and durable credential in one
  step, no handshake). Has a database row with operator-written labels,
  admission, isolation and workspace mode; lives until `DeleteExecutor`.
- **Transient** — started automatically by `rafiki create`/`rafiki attach`
  through the `ExecutorSession` stream. No database row, authenticated by a
  one-shot ticket over the already-authenticated control connection; dies
  when the stream ends.

**`owner` and `machine` are written by the DAEMON, and a request carrying
either as a label is REFUSED** with `CodeInvalidArgument` — not silently
overwritten, so a caller learns their selector will not mean what they wrote.
`owner` comes from the connection (`server.Identity`'s username; the
anonymous local caller owns nothing but shares the daemon's unattributed
bucket), and `machine` from `name`, validated daemon-side (letters, digits,
`-`, `_`, `.`, at most 63 characters — a comma or an equals sign would
silently reparse the `owner=…,machine=…` selector into a different one,
which for a value deciding where a child lands is a confinement bug, not a
formatting one). `name` names the machine the executor will RUN on, which is
not necessarily the one that minted the token: an enrollment token is
routinely carried elsewhere and handed to the executor as `--enroll-token`.
`(owner, machine)` is unique among rows carrying a `machine`; `EnrollExecutor`
does not detect a collision (the token lives in the enrollment-token table,
not in `executors`), so the index fires later, at REDEMPTION, as a terminal
401 on the executor's upgrade request — while `CreateExecutor`, which writes
the row immediately, answers the collision inline with `CodeInvalidArgument`.

**Ownership.** Every executor carries a durable `owner_user_id` beside its
labels, and selection requires `executor.owner_user_id = child.owner_user_id`
IN ADDITION to `Admits`, with NULL/empty on both sides counting as equal: an
unowned executor serves only unowned children — and never a user's child,
however permissive its `Admits` selector — while a user's executor serves
that user's children (their sub-agents inherit it) and nobody else's. There
is NO admin exception. `Admits` can only narrow, never widen; the `owner`
LABEL stays display-only, matched by an `Admits` selector and never compared
for identity. The id is set at mint time from the connection's identity
(`EnrollExecutor`, `CreateExecutor`; the anonymous unix socket owns nothing,
`""`), copied from the enrollment token at redemption, and stamped onto a
transient session executor's ticket from the session's identity; a resumed
child keeps the `owner_user_id` its stored session carries, and the binder's
TWO pinned-return arms are exempt from re-selection for the same reason: the
fundi re-provision-in-place arm (`boundExecutor.doRecover` on a still-live
executor) and the claude resume-snap arm (`darajaLaunchExecutor` returning
the executor pinned in the snapshot's `rafiki/executor` label from
`Live()`, with no owner check). In both, the pin was written by the daemon
under this rule at original launch, `owner_user_id` has no post-mint
setter, and the child's transcript lives on that machine's workspace. An
executor that already carried an `owner=<name>` label was backfilled to
that user's id by migration 0044, which is a behaviour change: such an
executor no longer serves token-less unix-socket children.

The management RPCs on this face are scoped the same way
(`executorAuthority` in `cmd/rafikid/connect_executoradmin.go`): the
anonymous unix socket and an admin user credential see and mutate
everything; any other user credential sees only rows it owns — the
`ListExecutors` empty-kind listing filters to them — and
`LabelExecutor`/`DisableExecutor`/`EnableExecutor`/`DeleteExecutor` resolve
the target first and refuse a foreign one with `CodePermissionDenied`
(reason `permission_denied`, "executor <short id> belongs to another user"),
which names the executor but never the other user. An unknown executor stays
a not-found answer from the Controller, not a permission refusal. A transient
session executor has no row at all, so the same check runs against its
in-memory owner. Pinned by the `TestSelect*`/`TestExecutor*` ownership tests
in `cmd/rafikid`.

`LabelExecutor` is how `owner` and `machine` are changed after the fact —
they cannot be set through the mint verbs, but they are ordinary labels on
the row once written. Setting `machine` to a name this owner already uses is
refused and the row left untouched. `executor_id` may be the full row id or
any unique trailing fragment of at least four characters: ids are UUIDv7s
whose leading bits are a timestamp, so rows minted in the same window share
their front and only the tail distinguishes them — this is what makes the
short form `rafiki executor list` displays usable verbatim. An exact id
always wins; a fragment matching several rows fails with
`CodeInvalidArgument` naming the rows it matched, one matching none with
`CodeNotFound`.

`DisableExecutor` turns a credential off (it fails authentication on its next
connection); `EnableExecutor` re-allows it; `DeleteExecutor` removes the row
outright — there is no tombstone, because nothing else keys off an executor
id for historical resolution — and evicts a currently-connected executor
from the live pool within one health interval, the same as disabling.

The trade between the two mint paths runs one way: `EnrollExecutor`'s token
is one-shot, so a theft announces itself by being consumed; `CreateExecutor`
hands the operator a long-lived secret whose theft is silent. Prefer
enrollment where the machine can keep a file.

#### Installing executors over ssh (`InstallExecutor`, `UninstallExecutor`)

A third way to get a row: `InstallExecutor` puts an executor on a machine that
has never enrolled, through an executor that already has. The daemon never runs
ssh — a LAUNCHER executor it already trusts does, over its own executor
connection — so the capability gained equals what `bash` on that launcher could
already do. Full wire detail is in
`docs/reference/executor-protocol.md` "Installing over ssh".

`InstallExecutorRequest` is `target` (the ssh destination; required), `via` (a
launcher machine name or id; empty = the caller's default), `name` (machine
name; empty = the destination's host part, validated by the same rule as
`EnrollExecutor`), `root` (defaults to the target's home directory), `labels`,
`admits`, `mode` (the install transport; see below) and `grant_child_id`.
`owner` and any
`rafiki/`/`fundi/` label are refused — the daemon writes those — and the row is
created with `isolation=none` and `workspace_mode=pinned`. The answer is the
`ExecutorRow`, once the executor has connected (or the failure carries ssh's own
message verbatim).

**`mode` is `""`/`auto`, `direct` or `tunnel`, and `auto` is REQUEST-ONLY** —
the recipe stores `direct` or `tunnel` and nothing else. It is resolved once, at
install, from the request or from the probe's `reach` answer (`reach=yes` is the
only thing that chooses `direct`), then written to the recipe; a relaunch reads
the stored mode and probes only for the daemon's binary, while a reinstall
resolves reachability and mode again. An
unknown spelling is refused `CodeInvalidArgument` before any ssh round trip, and
a requested `direct` onto a target that cannot reach the daemon is
`CodeFailedPrecondition` carrying the probe's own `reach_detail` and naming
`mode=tunnel`.

Two `ExecutorRow` fields report the result: `install_mode` is the stored transport
(`direct`/`tunnel`, empty on an executor that was not installed over ssh, where
`installed_via`/`installed_target` are empty too), and `last_launch` is the
daemon's outcome for the most recent launch — `ok: <mode> launch <state> in
<took>`, or `failed: <first line>`. **`last_launch` is IN-MEMORY:** it describes
what THIS daemon process did, so it is empty after a restart until the next
launch — a stored stale outcome would be a claim about a launch nobody watched.

**Whose executor set grows.** Once the executor connects, the GRANTEE's executor
set gains it (`addToExecutorSet`; a set that is `all` is unchanged and told by
the connect hook instead). A child credential is always its own grantee, and its
`grant_child_id` must be empty or its own id (`CodePermissionDenied` otherwise).
A user credential grants the child named in `grant_child_id`, which must be a
running, non-native child with the same owner; the unix socket's unattributed
caller may name any running child. An unknown, foreign or exited child is one
`CodePermissionDenied`, checked before any ssh. `rafiki executor install` fills
the field from `RAFIKI_CHILD_ID`, so a script an agent runs from its own shell
grants that agent; the SDKs never fill it.

The launcher must be a NATIVE, enabled executor; a
container-isolated one is never a launcher. A CHILD credential may install only
through a launcher in its own executor set (the same set
a spawn gets), so it reaches exactly the machines it could already call;
several candidates and no `via` is an error listing them.

The install writes a second row, `conversations.executor_install` (migration
0070), which is the launch RECIPE: launcher, destination, target instance,
root, remote platform, the transport (`mode`, migration 0072 — `direct` or
`tunnel`, with an older row reading as `tunnel`), and the child that asked (`""`
for a human). Executor rows hard-delete and the recipe is tombstoned instead, so
one live recipe per executor id is the unique index and history survives a
delete.

**Reinstalling the same name reuses the executor** — the same row and id, so
anything pinned to `executor: <name>` keeps meaning that machine — and it
IGNORES the request's labels, `root` and `admits` (change those with
`LabelExecutor`). An install proceeds only onto a target that is empty for its
namespace or that carries this executor's own install; there is no `--force`,
and clearing a foreign install is one command naming the file.
`UninstallExecutor` takes the same per-`(owner, machine)` lock the install does,
so the two serialise, and it refuses a row that was not installed over ssh (use
`DeleteExecutor` for an enrolled or created one).

Two `ExecutorRow` fields carry the provenance: `installed_via` is the
launcher's machine name (falling back to the machine name the install stamped
on the executor's own row when the launcher row is gone) and `installed_target`
is the ssh destination. Both are empty on an executor that was not installed
this way, and so are `install_mode` and `last_launch`.

### User administration

`CreateUser`, `ListUsers` and `RemoveUser` are the Connect faces of user
management, all `userOnly` with an admin gate in the adapter
(`cmd/rafikid/connect_users.go`): an admin user credential or the anonymous
local socket; a non-admin user, a child-attributed identity and a per-child
token are refused `CodePermissionDenied` BEFORE any store call, and the
ordering is pinned by `TestUserRPCsRefuseNonAdmin`.

- **`CreateUser`** mints a NON-admin user, whatever the caller: admin is
  never inferred from an empty user table, so Connect can never mint the
  first admin. **Admins come only from `rafikid user create <name> --admin`**
  — the direct-DSN path (`cmd/rafikid/user_cli.go`), which opens the
  database the way `rafikid migrate` does and needs no running daemon. This
  is the recovery path in both directions: a fresh daemon (no user exists to
  authenticate an RPC caller, so Connect's `CreateUser` is unreachable until
  one does), and a stale profile token (a credential that no longer resolves
  cannot refuse the verb that mints its replacement, because
  `rafikid user create` never contacts the daemon at all). The token mint is
  CONDITIONAL: `mint_token` ABSENT means the daemon mints iff OIDC login is
  NOT configured on it (a user on a daemon with no IdP would otherwise be
  unable to authenticate at all); PRESENT is honoured as given — absent and
  false mean different things, which is why the field is proto3 `optional`.
  When a token is minted its plaintext is printed exactly once; the daemon
  stores only its digest. `CreateUserResponse.created_at` and
  `UserRow.created_at`/`deleted_at` are `Timestamp`s; an unset `deleted_at`
  means the user is live.
- **`UpdateUser`** edits a user's email (`SetEmail`). `email` is the only
  editable field, and the admin bit is deliberately absent from the request
  type: it comes only from `rafikid user create --admin` — no Connect call,
  and no direct-DSN verb, can grant or revoke it after create.
  `users.User.email` rides `UserRow.email`: lowercased by
  `users.NormalizeEmail`, empty when none, unique among active users
  (`ErrEmailTaken`).
- **`MintToken` / `ListTokens` / `RevokeToken`** manage a user's credentials
  and are deliberately NOT admin-gated: a user manages its OWN. The target
  resolves through `resolveTokenTarget` — the caller by default; another
  username requires admin authority; on the anonymous local socket a username
  is REQUIRED (`--user is required on an unauthenticated socket`), since
  there is no caller to default to. `MintToken` mints an `origin "service"`
  token (`ttl`, a `Duration`; unset or zero = never expires, negative refused)
  whose plaintext rides the response
  exactly once; `ListTokens` returns metadata rows only, `include_revoked`
  adding tombstoned AND expired credentials (both are read filters, never deletions);
  `RevokeToken` stamps `revoked_at` — an unknown id answers `CodeNotFound`,
  an already-revoked id the unchanged row, and the ownership check needs the
  row (`GetToken` first), so a foreign id answers `CodePermissionDenied` and
  a missing one `CodeNotFound` — a token id is a random UUID and the two
  leak nothing. A `TokenRow` carries `created_at`, and `expires_at`/`revoked_at`
  as `Timestamp`s (unset = never expires / not revoked).
- **`ListUsers`** returns rows WITHOUT tokens, `include_deleted` adding
  tombstoned rows. `limit` collapses to 500 whenever it is zero, negative or
  above 500 — one clamp, no default-vs-ceiling distinction (unlike
  `ListExecutors`, which defaults `<= 0` to 50 and only clamps `> 500`, and
  reports the match count before the limit as `total`; two
  neighbouring `*_list` verbs, two different conventions — do not infer one
  from the other).
- **`RemoveUser`** tombstones the row: the token stops authenticating, but
  history keeps resolving the username. An unknown or already-tombstoned
  name is `CodeNotFound`. Deleting the last active user is what re-arms the
  zero-users state above. Their stored provider logins (the `provider_credential`
  rows) are deleted and revoked in the same call, best effort and logged at WARN
  on failure (`providerCreds.DeleteOwnerCredentials`): user rows are tombstoned,
  never deleted, so nothing else would stop the idle sweep refreshing a removed
  user's ChatGPT grant, and a resumed child of theirs would keep billing it.

All three answer `unavailable` (`no_agent_db` as the `ErrorInfo` reason) when
the daemon has no database pool — there is no in-memory fallback for
identity.

### Provider login (`BeginProviderLogin`, `CompleteProviderLogin`, `DeleteProviderCredential`)

The provider-login verbs manage a USER's own OAuth credential for one
provider: the per-user side of a `providers.toml` entry whose kind
authenticates by login rather than by a static API key
(`openai-responses-chatgpt`). All three are `userOnly` at the policy gate and
owner-exempt below it, because the credential is stored against the CALLER's
own user id (`pkg/connectapi/provider_login.go`, behind
`Server.SetProviderLoginBackend`), so there is no target to authorize and no
cross-user surface to filter.

The handler refuses two identity shapes itself, before the backend is reached,
so the boundary does not rest on the policy table alone: a caller with no
identity or no user id (the unix socket's local trust) is
`CodeFailedPrecondition`, since there is no user to store a grant for, and a
credential that names a user but is NOT a user credential is
`CodePermissionDenied` (`!Identity.IsUserCredential()`, so a child's per-child
secret, the per-boot+session shape and a `{notify}` token are all refused).
The second check exists because a child credential CARRIES its owner's user
id: a `UserID`-shaped test cannot tell a user from a child holding its owner's
identity.

The flow is a browser round trip the CLIENT drives, mirroring the Login
service. `BeginProviderLogin` returns a `login_id`, the `authorize_url` to
open, and where the provider sends the browser back (`redirect_port`,
`callback_path` and `redirect_hosts`). The redirect URI is FIXED by the
provider's own registration, so the client must listen on that port and path
on every listed host (or accept a redirect URL the operator pastes), and the
daemon never invents a different one. `CompleteProviderLogin` hands the raw
callback query string back to the daemon, which does the code exchange
itself; the response carries the `provider` and the authenticated
`account_id`.

The backend binds a login to the owner that BEGAN it, and the errors are
mapped so the answer leaks nothing. A `login_id` that is unknown, expired, or
was begun by a DIFFERENT owner answers `CodeNotFound`: one identical answer
for all three, so a caller cannot learn that another user's login exists. A
provider that is unknown, or whose `providers.toml` entry does not
authenticate by login, is a mistake about the request and answers
`CodeInvalidArgument` (never `CodeNotFound`, which would suggest a credential
exists somewhere). A missing credential is `CodeNotFound` as well, for
`DeleteProviderCredential` and for a completion that finds nothing stored. The
mapping is `providerLoginError` (`pkg/connectapi/provider_login.go`): an error
the daemon already coded keeps its code, and an uncoded one is redacted to
`CodeInternal`. For callback validation and code exchange failures, the daemon
logs only bounded categories. It does not include the raw callback query,
issuer-supplied error text or response body, or an exchange or redirect URL.

**Tokens never leave the daemon**: no response field on this plane carries an
access or refresh token, the credential is stored encrypted (AES-256-GCM,
AAD = owner + provider + field) and is resolvable only inside the daemon, so
a CLI client, a child process and the wire all see a login id and an account
id at most. `DeleteProviderCredential` removes the caller's own grant for one
provider (`CodeNotFound` when there is none), after which that provider's
login-authenticated kind no longer resolves for the user's children: a running
child fails its next TURN with the re-login error, and a new spawn is refused.
The verb never resolves the provider entry, so `not_found` is also the answer for
a provider name since removed from `providers.toml`, which lets a user clear a
login nothing else could. Both live refresh tokens are revoked best effort: the
row's, and one a rotation completed but never persisted is holding.

A dead row (the issuer refused the refresh token) stays dead, with one
sanctioned exception: if the daemon holds the rotation that replaces the very
token the row died on AND the tombstone already existed when that transaction
began, the tombstone was another holder's `refresh_token_reused` rather than a
refusal, so the rotation is written and `dead_at` cleared
(`providercreds.Store.Revive`; see `ErrDead`'s doc). A tombstone the daemon's
own refresh writes never resurrects the row: when the issuer refuses the
rotation it adopted, calls it already spent, or answers for a different account,
that rotation is dropped under the row lock before the tombstone commits, and
the row stays dead. Dropping it is what stops EVERY later reviver, because a
retrying save and a concurrent refresh are separate transactions that would
otherwise read that tombstone as one predating them; the owner is then asked to
log in again instead of every later turn failing on a dead token.

### MCP OAuth login (`BeginMcpLogin`, `CompleteMcpLogin`, `DeleteMcpCredential`)

These three verbs are the explicit, interactive half of OAuth for remote MCP
servers. A direct-`url` entry of an `.mcp.json` can authenticate with OAuth;
the login is started HERE and nowhere else — never during a spawn, never from a
project file, and never automatically. All three are `userOnly` at the policy
gate and owner-exempt below it, because the grant is bound to the CALLER's own
user id and the handler enforces that itself
(`pkg/connectapi/mcp_login.go`, behind `Server.SetMcpLoginBackend`).

The addition is backward-compatible: no existing message or field changed, so
the protocol epoch and API level are unchanged.

**Messages** (field numbers are part of the contract):

| message | fields |
|---|---|
| `BeginMcpLoginRequest` | `config_path = 1`, `server = 2`, `repeated scopes = 3` |
| `BeginMcpLoginResponse` | `login_id = 1`, `authorize_url = 2`, `redirect_port = 3`, `callback_path = 4`, `repeated redirect_hosts = 5` |
| `CompleteMcpLoginRequest` | `login_id = 1`, `callback_query = 2` |
| `CompleteMcpLoginResponse` | `server = 1`, `resource = 2`, `account_id = 3`, `repeated tools = 4`, `BeginMcpLoginResponse continuation = 5` |
| `DeleteMcpCredentialRequest` | `config_path = 1`, `server = 2`, `resource = 3` |
| `DeleteMcpCredentialResponse` | (empty) |

`scopes` empty means "what discovery would request": the challenged scopes,
else the resource's advertised ones. `tools` are NAMES, sorted — never
descriptions, never a response body. `account_id` is empty unless a validated
source names one; nothing decodes an unverified token to invent one.

**`config_path` is an absolute path ON THE DAEMON HOST.** The daemon reads that
exact file and that exact `mcpServers` entry; a relative path is refused
(`CodeInvalidArgument`) because the daemon's working directory is not the
caller's. An empty `config_path` with a `server` names the CALLER's own MCP
definition instead. A client on another machine cannot upload its project config through
this RPC — that file must already exist where the daemon runs. The CLI resolves
the path (`--mcp-config` > `./.mcp.json` > `$RAFIKI_MCP_CONFIG` >
`<config-dir>/mcp.json`) and neither reads nor parses the file; it stats
`./.mcp.json` only to decide whether the working directory's copy applies. A
path that exists only on the daemon host therefore works, and a run from a
project directory names that directory's path even when the daemon has no such
checkout.

**Exactly one outcome per `CompleteMcpLogin`.** When `continuation` is set the
login is NOT finished: nothing is stored, the same `login_id` carries on, and
the continuation is another `BeginMcpLoginResponse`-shaped descriptor (a
step-up scope challenge, or an issuer that redirected to another authorization
server). The handler clears every final field in that case, so a half-finished
round cannot be read as a success. A continuation-free answer carries `server`,
`resource` and the verified tool names, and only then does a grant exist. A
callback is single use: replaying one is refused.

**Entry shapes refused before any network work** (`mcpServerEndpoint`,
`cmd/rafikid/mcp_oauth.go`), all `CodeInvalidArgument`: a server the file does
not declare; a stdio entry (`command`); a `via_executor` entry (its transport
and credentials live on the executor machine); an entry with no `url`; and an
entry carrying an explicit `Authorization` header under ANY capitalization,
including an empty value — that header disables stored OAuth, so a login would
store a grant nothing ever spends, and the refusal names the header and says to
remove it. Unrelated headers coexist with OAuth and are not a reason to refuse.
No configured header value is ever read out, logged, or handed to discovery,
registration or token requests: the engine is given an endpoint and scopes only.
A URL's presence in the file also says nothing about reachability — the
operator's `[mcp_oauth]` policy decides, and it is checked by the engine.

**Errors:**

| condition | code |
|---|---|
| no identity, or an identity with no user id (unix socket local trust) | `CodeFailedPrecondition` |
| a non-user credential (per-child secret, per-boot+session, `{notify}` token) | `CodePermissionDenied` |
| unknown, expired or FOREIGN-owner `login_id` | `CodeNotFound` — one identical answer for all three |
| malformed request, bad selector, unreadable path, unsupported entry shape | `CodeInvalidArgument` |
| a malformed server/resource URL (`ErrInvalidURL`), a refused redirect or an oversize metadata document | `CodeInvalidArgument`, authored text only — the URL shape rules echo the raw URL, userinfo included, so it is never wrapped |
| a rejected consent round: `access_denied`, a bad `state`/`iss`, a replayed callback, an oversized callback | `CodeInvalidArgument`, always with "start again" — the login is over and the SDK must not mint a second consent URL for the rejected input |
| too many pending logins for the owner | `CodeResourceExhausted` (retryable) |
| the login was superseded by a logout or a newer login | `CodeFailedPrecondition` |
| the store is unavailable, or the daemon is shutting down | `CodeUnavailable` |
| absent grant on `DeleteMcpCredential` | `CodeNotFound` |
| a discovery, registration, token-exchange or transport failure nobody classified | `CodeInternal` with one AUTHORED sentence naming the operation; the cause is logged and never forwarded (`mcpAuthoredFailure`) |

**`DeleteMcpCredential` selectors** are exclusive, and the handler refuses more
than one form or none with `CodeInvalidArgument`:

- `config_path` + `server` resolves the same direct-`url` endpoint a login
  would and invalidates that ENDPOINT — which advances its fence, so a first
  login still in flight cannot complete afterwards. It needs no stored grant.
  An entry the daemon will not resolve (a stdio server, a `via_executor` entry,
  a header added after the login, a file that moved) is still
  `CodeInvalidArgument`, but its message names the `--resource` form, which
  needs no config file at all.
- `server` alone (empty `config_path`) names the caller's own MCP definition;
  it invalidates that definition's endpoint the same way and needs no config
  file. A `config_path` without a `server` is `CodeInvalidArgument`.
- `resource` names the canonical resource and touches NO config: that is how a
  grant is removed after its project file is gone.

Logout removes every endpoint binding to the deleted grant, keeps a
generation-tombstone so a late completion or an older pending login cannot
recreate it, and never resurrects anything by a client retry. Upstream
revocation is best effort: the local invalidation is what logout means.

Removing a USER takes the same two steps in the same order: the daemon cancels
that owner's pending logins, invalidates every grant, binding and endpoint fence
in one transaction (which works for an already-tombstoned user), and then
revokes what the store detached, each revocation bounded by the engine's own
5-second budget. A revocation that fails is logged and changes nothing: the
users-row tombstone is the fail-closed authority, and no later read or write can
resurrect a grant for a removed user.

**Callback code secrecy.** `callback_query` is an INPUT only. It is never
returned, never logged, and never quoted in an error — the daemon's refusals
name the condition ("a bad code, state or issuer"), not the value. No response
on this plane carries an access token, a refresh token, a client secret or a
code, and the CLI prints none of them either.

**Related surfaces**. No anonymous login and no token RPC exist for MCP
credentials: a grant is created only by an authenticated user's interactive
flow and is spent only by that user's children (see `docs/guide/agents.md`).
Rafiki's own MCP agent-control surface is NOT an OAuth protected resource: it
never serves `/.well-known/oauth-protected-resource` and never answers with a
`WWW-Authenticate` challenge naming one.

### Per-user MCP definitions (`PutMcpDefinition`, `ListMcpDefinitions`, `DeleteMcpDefinition`, `TestMcpDefinition`)

These four verbs manage one user's own MCP server definitions, stored by the
daemon in `conversations.mcp_definition`. All four are `namedUser` at the
policy gate and owner-exempt below it: the owner is the caller's own durable
user id, resolved from the connection, and no request field names an owner.
The unix socket's local trust and every child credential are refused — an
agent that could write a definition could run argv with its owner's secrets.
The handler repeats the identity check (`mcpDefinitionOwner`,
`pkg/connectapi/mcpdefinitions.go`), and an unwired backend answers
`CodeUnavailable`.

**Messages** (field numbers are part of the contract):

| message | fields |
|---|---|
| `McpDefinition` | `name = 1`, `method = 2`, `url = 3`, `repeated argv = 4`, `executor = 5`, `map headers = 6`, `map env = 7` |
| `McpDefinitionRow` | `definition = 1`, `version = 2`, `updated_at = 3`, `optional tool_count = 4`, `tools_at = 5`, `optional executor_connected = 6` |
| `McpCentralEntry` | `name = 1`, `method = 2`, `replaced = 3` |
| `PutMcpDefinitionRequest` / `Response` | `definition = 1` / `row = 1` |
| `ListMcpDefinitionsRequest` / `Response` | (empty) / `repeated rows = 1`, `repeated central = 2` |
| `DeleteMcpDefinitionRequest` / `Response` | `name = 1` / (empty) |
| `TestMcpDefinitionRequest` / `Response` | `name = 1` / `ok = 1`, `error = 2`, `repeated tools = 3`, `took = 4` |

`method` is `http` or `stdio`. `executor` is a machine name or id when
writing, and the resolved machine name when reading. Header and env values may
hold `{secret:<name>.<field>}` references, never a secret; a `Definition` is
validated before the store is touched (`mcpdefs.Definition.Validate`), and an
invalid definition is `CodeInvalidArgument`. **No error quotes a header or env
value**: the validation messages name the header or env at most, never its
value.

`McpDefinitionRow`'s optional fields carry presence: `tool_count` is unset
until a connection has succeeded with the current configuration, `tools_at` is
that connection's time, and `executor_connected` is set only for a definition
with an executor. A central entry is an entry of the daemon host's `mcp.json`,
reported by name and method only, with `replaced` saying whether the caller's
own definition of that normalised name replaces it.

`TestMcpDefinition` treats a failed connection as an ANSWER, not an RPC error:
`ok` is false, `error` explains why without quoting a header or env value, and
`tools` is empty. A success carries the sorted tool NAMES and the attempt's
`took` duration. A missing definition is `CodeNotFound`; an uncoded manager
failure is redacted to `CodeInternal`.


### The Login service (`rafiki.v1.Login`: `BeginLogin`, `CompleteLogin`)

A separate Connect service on the same proto file, served OUTSIDE
authentication on BOTH mounts: on the proxy face `server.Handler.Login`
(`pkg/server/handler.go`, registered by `Mount` WITHOUT the caller's auth
wrap — every other face is wrapped by middleware that 401s exactly the caller
Login exists to serve), and on the unix socket the login route
(`cmd/rafikid/connect_uds.go`) with NO interceptors at all — deliberately not
through `connectControlRoute`, whose policy gate fail-closes to `userOnly`
and would refuse exactly the credential-less caller. It is therefore not in
`connectPolicyTable`: that gate scopes `/rafiki.v1.Control/` only, and Login
is a different service whose whole job is minting a first or replacement
credential — an unknown bearer on `/rafiki.v1.Login/` reaches `BeginLogin`,
never `Unauthenticated` (pinned by
`TestServeConnectUDSLoginReachesBeginLoginWithUnknownBearer`, `cmd/rafikid`).
The handlers (`pkg/connectapi/login.go`) never read caller identity; the
engine is wired post-construction via `Server.SetLoginBackend` (a nil backend
is refused, the same rule as every `Set*` setter), and an unwired engine
answers `CodeFailedPrecondition` ("OIDC login is not configured on this
daemon") — the one state an unauthenticated caller can act on, so it must be
legible. `loginErr` passes an already-coded error through and redacts
everything else to `CodeInternal`: Login answers callers with NO valid
credential, so anything naming the IdP or database stays off the wire.

`BeginLogin` takes the loopback port the client bound and a `client_host` for
the token name, and returns `login_id` plus the `authorize_url`. The
response's `redirect_port` names the port the IdP redirects to — the client's
own unless the daemon PINS one (`oidc.toml`'s `redirect_port`), in which case
the client must rebind there. `CompleteLogin` takes the `login_id` and the
raw callback query string the IdP redirected with, and returns the minted
token (`origin "oidc"`, the config's `session_ttl` as its TTL, named
`"login <client_host> <date>"`), the username, and `expires_at` (a
`Timestamp`; unset = the token never expires). A login is
SINGLE-USE: the pending entry is removed first, success or failure.

The pending-login surface is bounded by the engine's own guards
(`pkg/oidclogin/service.go`): **1024 global pending slots** and a **10-minute
TTL** per pending login — a pending login is unauthenticated surface holding
a live PKCE verifier, so the TTL is short on purpose. The next `Begin`
after the TTL sweeps every expired entry; with all 1024 slots held, every
`Begin` answers resource-exhausted and ALL logins are deferred until slots
free — an accepted limitation, not a per-caller queue.

OIDC identity resolution: the verified login's claims resolve through
`usersdb.ResolveOIDC` — an identity binds once by email (the first login at
an issuer looks the active user up by the verified email and inserts the
binding; no active user for that email is `ErrOIDCNoUser`) and resolves by
`(issuer, subject)` afterward — the claim's email is never consulted once a
binding exists, so an email change at the IdP cannot re-point it. Lookups
are scoped to the configured issuer: an identity is only valid at the IdP
that issued it. `ErrOIDCConflict` (the email is bound to a different subject
at this issuer) is an answer, not an outage.

### Token revocation and open streams

Revocation through the daemon's own paths is a security act and CUTS:
`RevokeToken` (`cmd/rafikid/connect_users.go`) and `Controller.UserRm` end
every server stream the revoked token or user held open, through the
per-daemon stream registry (`cmd/rafikid/stream_revoke.go`), keyed by the
caller's `user_token` id and wired behind the policy gate on both Control
mounts — a refused call never registers. The same revocations purge the
auth cache (`UserTokenAuth.ForgetToken`/`ForgetUser`, called before the
cut), so the revoked credential's NEXT request is refused immediately
rather than within the cache TTL. Every Control server-streaming handler
returns on context cancellation, so a revoked stream ends as `Canceled`,
never a bare EOF. `UserRm` also disconnects every live executor whose
`owner_user_id` matches (`execpool.Pool.DisconnectOwner`; an empty id is a
no-op, so unowned executors are never mass-disconnected).

What is NOT cut: revocation from the HOST CLI (`rafikid user token revoke`,
pure database) cannot reach a running daemon's in-memory registry or its
auth cache — a documented limitation, not a deliberate choice (the host CLI
has no channel to the daemon) — so on such a token open streams run on and
new requests stop only within the ≤5s auth-cache window
(`server.DefaultAuthCacheTTL`); use `rafiki token revoke` against the daemon
for an immediate cut. Token EXPIRY never cuts a stream, deliberately —
expiry is a property of time, not an act; the expired token's next request
re-checks the store and is refused.

## 2.4 MCP agent-control surface (HTTP)

A third face on the proxy listener: MCP streamable-HTTP at **`/mcp`**
(`mcpFacePath`, `cmd/rafikid/mcp_face.go`) — POST for requests, plus GET for
the standalone SSE stream and DELETE to close the session — served by
`github.com/modelcontextprotocol/go-sdk` v1.7.0's `NewStreamableHTTPHandler`.
It exposes rafiki's
agent-control verbs as MCP tools, so a client whose runtime already speaks MCP
can spawn, steer and observe daemon agents without the CLI. The Connect plane
(§2.3) is the same daemon's control plane, and what `rafiki attach` and the
existing CLI speak.

**Transport.** The server→client leg is SSE, which is why the handler needs an
`http.Flusher` on its `ResponseWriter`: the SDK flushes keep-alive headers and
event boundaries through `http.NewResponseController` and treats a failed
flush as best-effort, so a writer that cannot flush loses the leg silently.
The shared TLS listener advertises `http/1.1` only in ALPN
(`execpool.ALPNProtocols`, §2.2), because net/http can hijack HTTP/1.1 and not
HTTP/2; streamable HTTP works over it, needing neither an Upgrade nor h2 —
only the flush.

**Tool-result notices.** When a child has a daemon notice source, the next
successful nonterminal tool result may carry a notice after a blank line.
A decorated result has `_meta["rafiki/notice-delivery"]: true`. The POST
acknowledges the claimed notice only after a full write and flush of that
SSE result, not when the tool handler returns. A failed send releases the
claim for another tool result; it never retries the tool. A flush is not an
end-to-end client receipt. The combined text is capped at 50 KiB; only the
tool body is clipped. An oversized notice is retained, not partially sent.

**Where it is mounted.** Inside the proxy face, via `pkg/server.Handler`'s
`MCPPath`/`MCP` and `h.Mount` — the same tree as `/v1/messages` and the Connect
routes, under the same `UserTokenAuth` wrap. It is deliberately NOT mounted in
`main.go`: a `mux.Handle` there would compile, look right, and shadow the
face's authentication, because ServeMux prefers the longer pattern — the trap
§2.3 records for `/rafiki.v1.Control/`. `main.go` serves the whole proxy-face
mux at `"/"` on the TLS listener and wires the Controller in afterwards
(`face.MCP.SetController`); until that lands, `getServer` answers nil and
`Routes` turns it into **503 with `Retry-After: 1`** — a genuinely transient
condition a client can back off and recover from, unlike a bare 400 from the
SDK, which tells an MCP client nothing it can recover from. Once the
Controller is bound, an unentitled identity gets **403** (below).

**Auth.** A rafiki user token as a bearer credential (`Authorization: Bearer`,
`x-api-key` or `X-Rafiki-Token`) — the same credential the Connect plane
takes, resolved by the same `UserTokenAuth.Middleware`; there is no second
credential path. An invalid credential is 401; an unreachable identity store
is 503, never 401, because a 401 tells clients their credential is bad and
they respond by discarding it — a database blip answered with 401 logs
everyone out at once. The identity reaches the face on the request context,
never by re-reading the `Authorization` header, which would be a second
credential path. The daemon's **per-boot child token** also authenticates, and
the credential's provenance (`server.Identity.Via`, stamped by
`UserTokenAuth.resolve`) decides what it may reach. On its own it resolves to
`ProvenanceUnknown` and gets **403**; with `X-Rafiki-Session` it
resolves through the proxy face's pre-existing child-owner attribution — the
path that makes its LLM turns bill to its owner — to
`ProvenanceChildAttributed`, an identity carrying the owner's user id but NOT
the owner's powers: every agent-control surface refuses it with 403. Two
provenances are entitled to the surface: `ProvenanceUser`, a real user token
(passing `server.Identity.IsUserCredential`), and `ProvenanceChildToken`, a
per-child secret minted at spawn by the Controller (`mintMCPToken`, delivered
as the child's `RAFIKI_MCP_TOKEN`) and resolved through `UserTokenAuth`'s
`ChildTokenLookup` to `Identity{UserID: owner, ChildID: child, Via:
ProvenanceChildToken}` — never cached, dying with the child. The owner is
the subtree's: every child is stamped at spawn with it (a user credential's
spawn carries the id; the controller spawner hands its own row's id down),
and `OwnerUserIDForChild` walks the parent chain only for rows written
before that inheritance landed — resume preserves a stored row without
backfilling it — while a lineage with no owner anywhere (an anonymous
local-socket spawn) refuses. Any other
provenance gets **403**: the credential authenticated and is not entitled to
agent control — a status an MCP client can read, never a server that would
render the refusal as an empty tool list. Every non-`anyCaller` Connect verb
refuses a child credential the same way through the policy interceptor's
table (see the Control plane's "Who may call what"), and on the `childScoped`
verbs a per-child credential is bounded to its subtree for acts and its owner
for reads instead of refused — never given the operator path. Attribution and
authority are separate:
`/v1/messages`
billing, raw-trace capture and quota attribution consume the UserID and are
deliberately unchanged, and a user token that also carries `X-Rafiki-Session`
stays `ProvenanceUser` — provenance is a property of the credential, not the
header — so hand-configured clients keep working. Each MCP session is bound
to the full principal that initialized it — user id AND child id, with an
empty child id denoting the interactive user — before the successful initialize
result is written. A later request presenting another caller's session id is
refused with 403 before dispatch, including DELETE; the owner can close it
and subsequent requests with that id return 404. An unknown id also gets 404.
Keying on the user id alone would
be a sibling-escalation path once children hold credentials: two children of
one owner share a user id, so child B presenting child A's session id would
execute against A's bound spawner. The face keeps this map itself
because the SDK's own session-hijack guard keys on the bearer middleware
rafiki does not run, so without it the session id alone would route one caller
onto another caller's bound tools.

**Scope.** Two caller shapes, keyed on the credential's provenance:

- **User credential** — every call acts as the authenticated user with no
  parent — the same shape as `rafiki create` from the CLI: a top-level child
  owned by that user. The tools are served by a user-bound
  `tools.AgentSpawner` (`newUserSpawner`, `cmd/rafikid/user_spawner.go`) that
  closes over the identity at construction; no method on it takes a user id, a
  username or an `*http.Request` — an identity in a method parameter is one
  refactor away from being a tool argument the model can be prompt-injected
  into naming, the same rule the fundi-side binding enforces. A non-admin
  user sees and acts only on its own agents: `agent_list` lists only the
  agents it owns, and `agent_view`, `agent_send`, `agent_kill`,
  `agent_set_budget` and `agent_route` apply the Control owner guard
  (`ownerGuard`, `cmd/rafikid/connect_ownerguard.go`, the guard Connect
  binds for a non-admin user credential) before
  any other check. A foreign, an unknown and an unowned id all answer the
  guard's one identical `PermissionDenied`, so the three cannot be told apart,
  and a user identity with an empty user id owns nothing. An admin user lists
  and addresses the daemon's whole fleet (the top-level-only `agent_set_budget`
  rule still applies). The user tool's `agent_send` is a plain prompt.
- **Child credential** (`ProvenanceChildToken`) — the caller is an agent IN the
  forest: its spawns are parented under it (`ParentChildID` = its own child id)
  by the same `controllerSpawner` fundi children use
  (`newControllerSpawner(ctrl, id.ChildID)`), so spawn budgets descend and
  every act authorizes against the caller's position in the tree via
  `controllerSpawner.authorize`: a child kills, budgets, routes and spawns only
  within its own subtree, never on a sibling and never on the whole daemon, no
  matter what its prompt is injected into asking for. Reads widen:
  `agent_list` with `scope="owner"` and `agent_view` admit any agent its owner
  owns (`controllerSpawner.authorizeRead` → `canReadChild`), marked outside
  the subtree when they are. A `fundi` or `claude` caller's `agent_send` uses
  that same reach for attributed agent messages, excluding itself (see "Agent
  messages"); a script child's sends stay plain and descendant-only. A message
  grants no lifecycle, routing or budget authority over its target. The task ledger defaults to the
  child's own, `child.<child_id>`, with explicit scopes for same-owner
  collaboration. MCP refuses tokens from an ownerless lineage.
  The rest of the child's tool set is narrowed to the same boundary (review-0's F1 finding): `conversation_*` read
  the OWNER's whole conversation corpus when the child's lineage has an owner —
  its own conversations, its subtree's and other agents' alike, and never the
  daemon's even when the owner is an admin — through `insights.ScopeOwner`,
  falling back to its own SUBTREE (`insights.ScopeSubtree`) only when it has
  no owner; the recall and memory
  tools are bound to the child's OWNER's non-admin identity (`recallOwner`,
  `cmd/rafikid/recall.go`); `agent_route` steers only the child's own subtree
  and only `prefer`/`sort`/`quant`/`exclude` — `only=` (which bypasses provider bans) is
  refused to a child by `Controller.SetChildRouting`; and preset
  authoring refuses at call time for a PARENTED child (`childPresetBinding`,
  chosen by `presetStoreForChild`) — a top-level child is the operator's own
  session and authors under its owner, stamped as the writer, while an
  agent-spawned child reads the presets it may spawn with but can never
  shadow what its owner's next spawn resolves. Pymodule authoring is open to
  every child: a child that can already write and run scripts in its
  workspace gains nothing dangerous from saving one.

`agent_set_budget` remains an exception for the user caller: **top-level
children only**. Any parented child is refused — a parented child's budget
belongs to the agent that spawned it, and reaching into another agent's
subtree to re-budget its worker is a different act from operating your own
fleet. The refusal names the fix: change the budget through that agent, or set
the budget of the top-level agent that owns the subtree. A child caller's own
spawns are already parented, so the same refusal reaches it from the other
side.

**Tools.** Materialized per caller, so the count is a property of the caller
and of what this daemon has wired, not a constant: the set comes from the same
registered blueprints the fundi registry serves (`DefaultBlueprint`, subject to
the same per-caller declines; `pymodule_start` is one of them, which a fundi
child with a spawner materializes from its own registry) plus three face-local
ones (`pymodule_list`, `pymodule_run`, and the face's own `pymodule_start`
wrapper over that registry blueprint) that fundi never sees, all assembled in
`mcpBlueprints`; descriptions are reworded on this surface for a caller that
is not a fundi child (`mcpToolDescriptions`). The exact inventory per caller
shape is an EXACT-SET assertion in `test/integration` (`mcpToolNames` for a user
credential, `mcpChildToolNames` for a top-level child,
`mcpParentedChildToolNames` for a parented one), so a tool added or newly
declined anywhere fails that test rather than silently drifting from this
paragraph. The four pymodule tools decline together when the daemon has no
executor pool (`claudeExecutorRouted`); `pymodule_run` and `pymodule_start`
decline further unless the caller is a child with a live executor binding (the
pymodule family's delegate verbs, which run one of the caller's modules or start
a saved script as a managed child, appear exactly where the caller demonstrably
operates in the executor world that hosts them; the interactive human has
`rafiki create` and `rafiki py`). The four preset tools decline together when
the daemon has no database: no preset store, so nothing to read or write. A
tool failure is `CallToolResult.IsError = true` carrying the diagnostic, never a
JSON-RPC transport error and never a successful result carrying the text.

| Tool | Purpose |
|---|---|
| `agent_spawn` | Start a top-level rafiki agent, daemon-managed, cross-process, budget- and depth-limited, with an explicit executor set; reworded to assert preference over a client's own native subagent tool (an earlier wording deferred to it for "lightweight" work, which Claude Code read as the whole rule and the surface was never used). `fork_from` (`child_id` + `cursor`) or `from_tag` starts it from a point in another agent's history, by reference |
| `agent_list` | Visible agents: id, name, model, current status, working directory, assigned task handle. A non-admin user sees only the agents it owns; an admin sees the whole daemon. A CHILD credential sees its subtree by default; `scope="owner"` adds every other agent its owner owns, marked outside the subtree (readable and messageable by a fundi or claude caller, not manageable), and an empty `scope` is the narrow `subtree` default. One page is at most 50 rows for EVERY caller (an admin's whole-daemon list included): the first 50 render and an exact "N more agents not shown; narrow with status=<state>" trailer names the rest, so a page is never mistaken for the whole set; `status=` narrows to one status. Exited agents are left out unless `status` is `exited` or `all` (no agent tool can resume one, and its outcome already reached its spawner), and a trailer counts how many were hidden; the cap applies after that filter |
| `agent_view` | Transcript of one agent — prompts, replies, tool calls with their results; newest entries by default, paged/searched/expanded by cursor (`before`, `after`, `entry`, `find`; only `find`+`after` combine) on a stored conversation, newest page only for a live/exited child without one; a deliberate check, not a polling loop. A cursor names a row of the transcript, so one minted before a retract (`m:<ordinal>` of a row the head no longer reaches) refuses rather than silently returning its neighbours. A child caller reads its subtree AND its owner's other agents; a CLOSED agent has no live row, so `agent_view` cannot see it — read its conversation with `conversation_export` instead |
| `agent_send` | As a fundi or claude caller, send an attributed agent message (applied as `STEER`) to any agent you can read except yourself. As a user, send a plain prompt to an agent you own (any agent, for an admin) |
| `agent_kill` | Shut an agent down and wait for the exit to be recorded |
| `agent_set_budget` | Change a TOP-LEVEL agent's `max_cost` and/or `max_children` (the exception above). Both are optional and at least one is required; an omitted field is left unchanged, so an omitted `max_cost` is not unlimited (send an explicit 0 for that). `max_cost` 0 means unlimited; `max_children` 0 means the agent may not spawn; a negative value of either is refused. A lowered `max_children` terminates nothing: the next spawn under it is refused `at_capacity` |
| `agent_route` | Change where a child's model requests are served, on its next request: a bracket-free spec delta (`prefer=`, `sort=`, `quant=`) merged over the child's stored routing. A child caller steers only its own subtree and may not set `only=`; a user caller may route the children it owns at any depth (an admin, any child) |
| `agent_models` | Query the daemon's model catalog with filter/sort; a bare call returns a summary, rows come from a narrowed query |
| `agent_tag` | Create a tag — a named, scoped handle others in its scope may fork from — or move one by `tag_id` + `expect_node_id` (a stale expected node is `FailedPrecondition`); `replace` is a user credential's alone |
| `agent_untag` | Tombstone a live tag by `tag_id`; only its creator, that child's ancestors (closed included) or a user credential may |
| `agent_tags` | Live tags visible to the caller, in resolution order (its own lineage, then its ancestors', then tree, then owner, then tags rooted at its descendants), filtered by `name_prefix` and `limit`; with `tag_id`, that tag's whole history |
| `executor_install` | Put a rafiki executor on a machine reachable over ssh from one of your executors: `target` (required), `via`, `name`, `root`, `labels`, `admits`, `mode` (`auto`/`direct`/`tunnel`, the closed set the schema advertises; the daemon decides which are accepted and what they mean for a given target). Returns once it has connected, and a down installed executor restarts on its next use. Declined when the daemon has no install recipe table (a DB-less daemon) — the same nil-means-decline rule as the sandbox family |
| `executor_uninstall` | Remove an executor you installed over ssh, by `executor` (machine name or id); the target keeps the shared binary cache. Only an install of the caller's own lineage can be removed |
| `task_add` | Add tasks with `content`, `active_form`, and optional `name`; nest under an optional `parent` handle; returns the added rows with their handles and the ledger's status counts, never the whole ledger |
| `task_update` | Change statuses or names, or write a `resolution` under `<ledger>.tasks.<handle>`; use stable handles when renaming within a batch; returns the named rows and the ledger's status counts |
| `task_drop` | Abandon a task with a required `reason`; drops its subtasks; returns the rows it dropped and the ledger's status counts |
| `task_list` | Read the ledger; filter by status, metadata or assignee; dropped rows hidden unless `include_dropped` |
| `task_frontier` | List ready unclaimed tasks, optionally filtered by metadata; `limit` defaults to 100 and caps at 2000 |
| `task_claim` | Claim a pending task by handle or name; assignee is the authenticated child ID or `user:<username>`, never a tool argument |
| `task_release` | Release a task claim and return it to pending |
| `task_block` | Replace a task's blocker set by handles or names in the same ledger |
| `task_ledgers` | Discover accessible scopes and status counts under optional prefix `under` |
| `quota_status` | The caller's own captured Anthropic subscription rate-limit snapshot; omitted when the daemon has no quota capture (a Materializer decline) |
| `conversation_search` | Search the CALLER's own past conversations by time, model, source, status or first-message substring; summaries with turn/token/cost figures. An admin caller reads the whole daemon's; a child caller reads its OWNER's whole conversation corpus when its lineage has an owner (its own, its subtree's and other agents' alike, and a child of an admin reads that admin's own conversations, never the daemon's) and its own subtree's only when it has none; otherwise scoped to the caller's owner. Errors (`ErrNoPool`) at call time rather than declining when the daemon has no database |
| `conversation_list` | List conversations by tree level: metadata only, never content, open, exited and closed alike, newest activity first. Rows nest by `parent_conversation_id`: an unfiltered call returns top-level conversations, each with a `child_count`, and passing `parent_conversation_id` returns that row's children (the count always equals what the expansion returns). Filters: `states`, `kinds`, `name_contains`, `cwd_contains`, `labels`, `since`/`until`, and a content `query` ranked by relevance. `sort` is `recent` (default), `created` or `relevance`; `next_cursor` pages, and it is bound to the sort and the parent it was minted for (`limit` 0 asks for the default 50, the daemon clamps at 500, and a negative value is a tool error naming the field, the same refusal the Connect RPC gives it). Scoped exactly like `conversation_search`, and it never lists a daemon-internal conversation (`recall-summary`, `analyze`) or a message-less ledger row. Content is `conversation_export`'s job |
| `conversation_export` | Read one conversation's full transcript (per-turn metrics, skills invoked), found by `conversation_search`; a conversation outside the caller's scope answers not-found, never a permission error. This is how a CLOSED agent's conversation is read: the conversation corpus outlives the child row, so `agent_view` cannot see a closed agent but `conversation_export` can |
| `conversation_query` | Run one named catalogue query (`tools`, `skills`, `classes`, `models`, `sizes`, `coverage`, `spend`) over the caller's conversation history: typed columns rendered as tab-separated text. `tools` groups tool names case-insensitively and sorts by calls descending. Scoped like `conversation_search`; errors (`ErrNoPool`) at call time rather than declining when the daemon has no database |
| `pymodule_put` | Save a reusable Python module (name, source, one-line description) to the caller's own pymodule store — the required `repo` argument must be `"local"` (the blob store's sentinel; repos are read-only through this tool, `CodeInvalidArgument` otherwise); saving again under an existing name is a new version, never an overwrite. A module that does not parse as Python is refused outright; advisory findings — `ruff` lint output, failed dependency-venv installs on the owner's executors — ride the result text as a notice and never block the save. A child caller writes its owner's bucket, like a fundi child's `pymodule_put` |
| `pymodule_get` | Fetch one of the caller's saved pymodules by name — full source plus description, version and creation time; the required `repo` argument must be `"local"` (repos are read-only through this tool); review before `pymodule_run`, or read-modify-write: fetch, edit, save as a new version with `pymodule_put` |
| `pymodule_delete` | Soft-delete every saved version of one of the caller's pymodules by name; the required `repo` argument must be `"local"` (repos are read-only through this tool); failed dependency-venv cleanups on the owner's executors ride the result text as a notice. |
| `pymodule_list` | List the caller's pymodules (name + one-line description) across all scopes — the blob store plus every registered repo's discovered scripts and packages, repo rows labeled `reponame/name`; an optional `repo` argument narrows to one scope (`"local"` or a repo's name — the one place an empty value legitimately means "everything"). MCP-face-only — fundi renders the same inventory as a dynamic skill instead |
| `pymodule_run` | Run one of the caller's pymodules by name — the required `repo` argument selects the source: `"local"` runs a saved module out of the executor's synced pymodule cache, a repo's name runs its discovered script out of that source's synced checkout (`scripts/<script>.py`, the checkout root on `PYTHONPATH` so intra-repo imports resolve, the repo's shared `.venv` interpreter when present) — never a workspace file, with the child's workspace as the process cwd (or the call's own `cwd`); a thin proxy to the executor's own `pymodule_run`. Present only for a child with a live executor binding, absent otherwise; the interactive human never gets it. MCP-face-only blueprint — fundi's own `pymodule_run` routes through its tiered tool-routing instead |
| `pymodule_start` | Start a saved Python script as a SCRIPT child, a daemon-managed process that runs to completion with no model, no API key and no turn loop; returns the child id at once. The spec (`repo`, `script`, `modules`, `args`) rides the ordinary `Spawn` path, kind `script`, every fundi/claude-only field refused by the daemon, plus the child furniture: `labels`, `max_cost`, `max_children`, `executor`, an optional `executors` list (machine names or ids, or `["all"]`; blank entries dropped), an optional `cwd` (omit it to inherit the calling child's own cwd, the controller spawner substitutes it). Gated exactly like `pymodule_run` (a child with a live executor binding; the interactive human uses `rafiki create --kind script`); the child's name defaults to the script's name, and the child materializes the SPAWNING OWNER's pymodule rows, so a module another user saved is not yours to start. Registry blueprint, this face tool is the wrapper; a fundi child materializes the same blueprint from its own registry whenever it has a spawner |
| `preset_list` | List the presets the caller can spawn agents with — one row per preset with name, kind, model and description; an optional `prefix` narrows to one group (e.g. `default:`). Declined, with the other three, when the daemon has no database |
| `preset_get` | Read one preset — version stamp and full spec (kind, model, tools, prompts, budget) as JSON; `history` returns every past version, deleted ones included. What a spawn with that preset will get |
| `preset_put` | Create a preset or save a new version of one — each save is a new version, nothing already saved is ever overwritten. The spec's fields fix what `agent_spawn`'s `preset` gives a spawned worker. Only the operator authors presets: a user credential or a TOP-LEVEL child (stamped as the writer); a parented child is refused, since it would shadow — latest-live-wins — what the operator's next spawn resolves |
| `preset_delete` | Delete one preset by name — every live version is stamped deleted and the history is kept; a later `preset_put` under the same name starts a new version line |
| `question_create` | Ask the operator a question they answer from their queue, by phone or TUI: `title`, `body`, `options` (key/label/detail), `recommended` + `reason`, `ledger`, and `new_group` or `group_id` for a round. The body must be answerable on its own (quote the design statement, the case, the cost; a path is a pointer). Offered only to an asking-capable child: a parented, native, script or ownerless caller has no question tool at all, and a user credential has none either. Exempt from the budget gate, like `agent_report` |
| `question_update` | Revise an open question the caller asked, whole rather than patched (`expect_rev` refuses a stale revision; an omitted option or recommendation is cleared). It cannot move the question between ledgers or groups, and every edit bumps `rev` |
| `question_withdraw` | Close an open question the caller asked without an answer (`expect_rev`) |
| `question_reply` | Add to the thread of a question the caller asked, e.g. answering the operator's request for detail (`rev` is the revision last seen; a reply bumps `rev`) |
| `question_list` | The caller's questions: default the open ones, filtered by `state` (`open`/`answered`/`withdrawn`/`all`), `turn` (`operator` = waiting on the operator, `asker` = waiting on you), `ledger`, `group_id`, `since` and `limit` |
| `question_get` | One question with its full thread and answer: the authoritative decision to read before acting on an answer whose detail is no longer in context, and the state to check before acting on a delayed reply |
| `notify_operator` | Tell the operator something they need not answer, on their phone and in the open Mac app: `title` (one line, 120 characters) and an optional `body` (markdown, 1500 bytes). Offered to the same callers as `question_create`, exempt from the budget gate, and limited to five in ten minutes for each agent, after which the refusal says when the next one is possible. The result says where the notice went. Text that carries a secret value is refused |
| `recall` | Search past conversations and saved memories by keyword and meaning. Returns one line per hit (`m:` memory, `s:` summary, `w:` window). `meta`, `verified_since` (RFC3339), and `exclude_expired` filter only memory hits. Conversation results cover what the credential can see; memories are always the caller's own. Child callers use the owner's non-admin identity for this tool group. The whole group declines when there is no recall store |
| `recall_context` | Expand one recall hit: a window returns the surrounding messages (tool results collapsed to size markers), a summary its full text and conversation id, a memory its full body |
| `memory_put` | Replace a memory at its full `path` and return its version. Omit `expect_version` for an unconditional put; `0` requires absence and a positive value must match the current version. Identical body, meta and `valid_until` only refresh verification. Omitting `valid_until` clears any expiry |
| `pin` | Save verbatim text or an owner memory path as a pending note for your own child, with a reason |
| `unpin` | Remove a pending pin by ID; does not rewrite the running prompt |
| `pins` | Inspect your confirmed historical and pending pins, with rendered budget and explicit unknown or withheld states |
| `context_usage` | Show the last recorded prompt token count, model window, and percentage when known |
| `memory_get` | Read one memory's full body, metadata, version, size, and timestamps; an absent key is a tool error |
| `memory_read` | Read numbered lines of one memory, starting at 1 and returning up to 200 lines by default. An empty body returns `(empty memory)` |
| `memory_edit` | Replace one unique, non-empty exact match under a row lock |
| `memory_append` | Append text, creating the memory if it is absent |
| `memory_verify` | Record that a memory is still true without changing its body or version |
| `memory_paths` | List nodes strictly below a prefix, including task-only branches, with subtree memory/task counts. An asterisk after a path marks an exact memory key. Use `depth` to limit levels |
| `memory_tree` | Outline a subtree with first lines, sizes and versions; never fetch full bodies; whole lines up to 20,000 characters including the exact omitted-count footer |
| `memory_move` | Move a memory to an unoccupied full path, tombstoning its source |
| `memory_copy` | Copy a memory to an unoccupied full path, keeping its source |
| `memory_delete` | Tombstone one memory and remove it from recall results |
| `memory_delete_tree` | Refused to child credentials. A top-level MCP session using a user credential needs an ordinary prefix at least three labels deep, with at most 25 live memories and no cap lift. Protected or pending entries are refused without deletion. List the target's parent with `memory_paths` at depth 1 and supply the matching node's `memories` as `expect_count`. An initial count mismatch reports the actual count and tombstones nothing; an over-cap agent request refuses before comparison. If the selection shrinks while locking, a non-human request is refused with `FailedPrecondition` (`memory_lifecycle_conflict`), no actual count, and no tombstones |
| `memory_move_tree` | Top-level MCP sessions authenticated with a user credential only. Supply `source`, `destination`, and optionally `expect_count` (a nonnegative integer; counts memories plus tasks). Both prefixes must be ordinary paths at depth three or deeper, and the destination must be empty and disjoint from the source. The same reserved `child`, exact `<ledger>.tasks`, and numeric task-note endpoints as `MoveMemoryTree` are refused. A protected memory or pending memory proposal anywhere in the source subtree refuses the entire move. Maximum 25 combined memories and tasks. No cap lift or inverse |

The time filters on `conversation_search`, `conversation_query` and `recall`
are **RFC3339 strings** (`since`/`until`) — the fundi agent tools bind the same
schema, and the handler parses the string into the `Timestamp` the Connect
verb carries (`rfc3339Time`, `pkg/fundi/tools`). A blank or absent value means
unbounded, and a time that will not parse is a tool error.

The `task_*` descriptions are likewise reworded: the ledger is shared, durable
and cross-agent — not the client's private per-session checklist (the native
checklist keeps that job), and the description now pairs the ledger with
delegation: add the task, pass its handle to `agent_spawn`.

This surface competes with a client's own native subagent machinery — Claude
Code's built-in `Task` tool especially — and tool descriptions alone lose that
fight, because the client's system prompt features its own tool far more
heavily than any description can. Two channels carry the preference therefore:
these descriptions (for any MCP client), and for daemon-spawned `--kind claude`
children a **coordination prompt** (`claudeargv.CoordinationPrompt`) merged
into the child's ONE `--append-system-prompt-file` — same preference, delivered
where the client's own tool guidance lives. It is injected only when the child
carries the MCP surface (the `--mcp-config=<path>` injection above; on the
daraja path, iff `ProxyUrl` is set), and it shares the one file with any caller
text (the flag is last-wins; two elements would drop one text). The
system-prompt appendix and the MCP config ride staged files on every claude
launch path, including the executor's `rafiki daraja serve` host
process (`pkg/executor/admin.go` stages the appendix and passes
`--append-system-prompt-file <path>`, and `cmd/rafiki/cmd_daraja.go` reads it
back into the child spec; the host restages the same content-addressed file for
the claude grandchild). Interactive `rafiki claude` sessions get neither the
prompt nor the gate (a human drives those).

**The task ledger.** Fundi and MCP bind the caller's owner. The single-ledger
`task_*` tools accept an explicit `ledger`; with none, a child uses
`child.<child_id>`, and a caller without a child must supply a scope. An
ownerless fundi child can address or discover only its exact child ledger
through in-process tools. Its per-child secret is not accepted by MCP or
Control.
The ledger does not require a captured conversation; `task_add` records
creation provenance only when one is in the tool context. The MCP face does
not look up or create a writer conversation. Downgrading to conversation-keyed
tasks discards tasks without provenance and removes names and blocker edges.
Task tool writes publish unscoped `tasks_changed` on the caller's bus only
for its own child ledger. A spawner names a task in its own ledger when
delegating work.

**Settlement notification (`notifications/message`).** On settlement, the
daemon fans out the same fragment a settling child's parent would receive
(`settleFragment`, `cmd/rafikid/subagent_events.go`) as an MCP logging message
— `notifications/message`, sent through `ServerSession.Log` with level `info`
and logger `rafiki` — to every live MCP session owned by the settling child's
user. The owner is read from stored state (`childstore.Snapshot.OwnerUserID`,
the `conversations.child.owner_user_id` column, stamped at spawn by the
user-bound spawner); an unattributed child fans out to nobody. The fan-out
runs before the parent gate in `notifySubagentSettled`, because every
MCP-spawned child is top-level and the gate would otherwise return before
anything reached the caller that spawned the agent.

**The caller's own kill excludes itself.** An `agent_kill` issued from an MCP
session marks the child with that caller's user (`userSpawner.Kill`,
`killMark{mcpUser}`), and `notifyMCPSettled` drops the fan-out when the
settling child's owner is that same user — the tool result already said the
agent stopped, and the fragment would say it again. The exclusion is per-USER
(the fan-out's own granularity, every session of the owner), applies only
when killer and owner match (killing another user's agent silences nothing),
and never touches the parent-facing half of the guard: an MCP caller can kill
somebody else's worker, and that worker's coordinator — which did not act —
still receives the fragment. The coordinator-facing half
(`controllerSpawner.Kill`, `killMark{parent}`) suppresses the parent's
event-buffer fragment instead, and only when the death was the kill's own
doing (`exitCausedByShutdown`): a daraja-hosted claude child that ignores
the host's stdin EOF (`daraja.eofGrace`) exits 143 from the SIGTERM the
shutdown ladder sent — that is the kill, recorded as a clean exit by
`recordedExit` — while a fundi
panic's exit code 2 or a foreign signal landing during the passive stdin
close wait is news even to the killer, and notifies.

The push is **best-effort by construction**: the SDK's `Log` returns nil
without writing anything when the client has never issued `logging/setLevel`
(`mcp/server.go` reads `ss.state.LogLevel`, empty until then), and rafiki's
face is stateful, so nothing presets a level — a delivered notification and a
dropped one are indistinguishable, and a session that fails to receive is
logged at debug and skipped. **`agent_list`'s status field is the reliable
answer** (an exited agent is listed only with `status=exited` or `all`); the notification is an enhancement for a client that has set a
level, never something to wait on. Sessions are in-memory and per-process:
none survive a daemon restart, a reconnecting client re-initializes, and the
registry (`mcpSessions`, `cmd/rafikid/mcp_notify.go`) holds each user's live
sessions, snapping them out under a lock released before any send so one
stalled client cannot wedge another user's fan-out. **A session registers on
its first tool call, and — for a legacy-handshake client — when it sends
`notifications/initialized`**: the face wires the SDK's `InitializedHandler`
through the bridge's `ServerOptions` escape hatch and the bridge's
`RegisterSession` hook through `mcpserver.Options` (both stay identity-free —
the owner rides the face's closure, never a bridge signature). The second
registration point exists because a go-sdk v1.7.0+ client negotiates through
the SEP-2575 `server/discover` probe and never sends
`notifications/initialized`, so the initialized hook alone no longer covers
every client; a tool call is the earliest hook both handshakes share, and a
session that never calls a tool can never produce a settlement to receive. A
client that does neither is never registered. Removal rides a per-session
`Wait` goroutine because the SDK has no session-closed hook. The face's
`Mcp-Session-Id` map and this pointer registry are two keyed worlds that
never meet; the cost is one-directional — a DELETE unbinds the sid
immediately while the pointer lingers until Wait returns, and a Log to a
closed session fails at debug and is skipped.

From listener startup, the proxy refuses `/v1/messages` for all callers with
HTTP `503 capture recovery is not ready` until the boot child inventory walk
completes. If the inventory read keeps failing, this route stays unavailable
while the daemon retries it. Claude Code retries 5xx responses.

On the proxy face (the `/v1/messages` capture path, not the MCP surface above),
a client-driven conversation's `external_ref` is the `X-Rafiki-Session` value,
optionally suffixed `:<threadID>`. Claude Code runs several conversational
threads in one process (the main thread, each Task subagent, the titler) under
one session header; each non-root thread gets its own conversation row so it
gets its own ordinal space. Which thread a request belongs to is decided from
`diagnostics.previous_message_id` and the request's `cc_is_subagent` billing
flag: a turn whose predecessor is the main thread keeps the bare session value
(that convention is `thread_id IS NULL` on the turn row), and a turn of a
subagent thread resolves to the branch named after the turn that founded the
thread. A turn with no resolvable predecessor is a thread root: when the
session's family of conversations does not exist yet it is the main thread's
founding turn (bare session value, `thread_id IS NULL`); when the family
exists AND the request carries `cc_is_subagent` it is an independent thread
(a Task subagent), and the proxy pre-mints that turn's id and routes the
request to the branch named after it from its first request, so a founding
request never shares the main thread's ordinal space. A predecessor-less
auxiliary request that does NOT carry the flag (the titler and the quota
probe in measured traffic) keeps the pre-routing behavior: it lands on the
root row and its response append fails loudly if it collides. The `:<threadID>` suffix namespace is daemon-reserved: a
caller that puts `:<id>` inside its own `X-Rafiki-Session` value collides with
branch refs of the session it names.

## 3. Identifiers

### `childId` — resource identity

Opaque ULID-shaped string assigned by the controller when a child is
spawned. Stable for the lifetime of the persistent record — it survives
`Resume`, so the same `childId` spans multiple underlying child processes.
Never reused.

**Always controller-assigned**. Clients cannot supply a desired `childId` on
spawn. The only RPCs that *take* a `childId` are those acting on an
existing resource: `Kill`, `Close`, `Send`, `GetHistory`, `StreamEvents`,
`Resume`, `SetLabels`, `GetStreams`, `SendFrame`. For these, the `childId`
references something the controller has already minted.

If clients want a stable user-visible identifier, that's what `name` is for.

## 4. Errors

Every failure is a Connect error: a Connect code plus, when the daemon
authored it, a precise **reason** riding as a `google.rpc.ErrorInfo` detail.

**Codes.** `connectapi.ConnectErr` maps every daemon error through
`errCodeTable` (`pkg/connectapi/errmap.go`): the code the daemon attached at
the source IS the classification, and Connect codes are coarser than
rafiki's reasons, so the precise reason also rides the error.

| Reason (`ErrorInfo`, Domain `rafiki`) | Connect code | Meaning |
|---|---|---|
| `child_not_found` | `not_found` | No child with the given `child_id` exists. |
| `child_exited` | `failed_precondition` | Child has exited; only reads, `Resume` and `Close` apply. |
| `child_in_grace` | `failed_precondition` | Equivalent state to `child_exited`; explicit for clarity in errors. |
| `child_shutting_down` | `failed_precondition` | Child is mid-graceful-shutdown; stdin is closed. Sends rejected. |
| `not_resumable` | `failed_precondition` | Child is not exited, has been closed, or has a lifecycle operation in progress. |
| `not_exited` | `failed_precondition` | `Close` against a live child, an unfinished exit, or a concurrent lifecycle operation. |
| `close_protected` | `failed_precondition` | `Close` against a child that carries `rafiki/close-protection`. Nothing was changed; remove the label with `SetLabels` to close it. |
| `native_subagent` | `invalid_argument` | `Kill`, `Send` or `Resume` addressed to a Claude Code Task subagent's child row. It is a thread inside its parent's `claude` process — no pid, no process, no stdin and no session to reopen — so the message names the parent to address instead. Nothing was changed. (Close is not refused: an exited native child closes like any other.) |
| `session_file_missing` | `not_found` | `Resume` cannot find the recorded session. |
| `backpressure` | `resource_exhausted` | The child's command channel is full; client should retry. |
| `at_capacity` | `resource_exhausted` | A spawn refused because the parent's subtree is at its live-children cap (default 10); transient — retry once a child settles. The permanent limit refusals (depth, a zero cap) stay `invalid_args`. |
| `budget_exhausted` | `failed_precondition` | A `Send` prompt or steer refused because the child, or an ancestor, is over its cost budget; nothing was queued. Raise the budget (`SetBudget`) and send again. Events the daemon itself pushes (job exits, subagent reports) are not refused: they stay queued and are delivered when the budget is raised. |
| `invalid_args` | `invalid_argument` | Request fields failed validation. |
| `spawn_failed` | `internal` | The child subprocess failed to start or exited immediately. |
| `auth_required` / `auth_invalid` | `unauthenticated` | The presented credential names no active user; identity failures are `unauthenticated`, never a silent downgrade. |
| `not_found` | `not_found` | Generic; e.g. `Resume` against an unknown id, or `Notify` naming no live top-level agent. |
| `already_exists` | `already_exists` | The request names something a distinct LIVE resource already holds — today a child NAME a live sibling holds (`child_sibling_name_live`; `Spawn`/`Rename`). The message names the holder and how to free the name (§"Child names are unique among live siblings"). A store FAILURE is never this code. |
| `permission_denied` | `permission_denied` | The authenticated caller addressed a resource that belongs to a different user — executor ownership scoping (`LabelExecutor`/`DisableExecutor`/`EnableExecutor`/`DeleteExecutor` against another user's executor). A MISSING row is `not_found`, never this; this code says "it exists and is not yours". |
| `internal` | `internal` | Unexpected daemon-side error. |
| `no_agent_db` | `unavailable` | The conversation/recall/pymodule backend is unwired (`RAFIKI_DB` unset). |
| `unavailable` | `unavailable` | The daemon cannot take the request RIGHT NOW, and the same request may succeed later: `Notify`'s unwired notifier, missing durable child store, name-resolve failure or failed durable accept; `ModelRoutes` with no endpoint catalog. Retryable — the webhook gateway's `503` rests on it (`docs/guide/webhooks.md`). |
| `payload_too_large` | `invalid_argument` | A transcript or report exceeds its size cap, or a `Send` prompt/steer whose frame would exceed the target child's per-message limit (`protocol.MaxFrameBytes`, 16 MiB, for a fundi child; any other claude or script send imposes none). A single peer agent message is checked against the same 16 MiB for every target kind, with its trailing newline counted; a peer batch is never refused, because delivery splits it at a row boundary into frames that fit. Refused BEFORE anything is persisted, exactly like `budget_exhausted`: the message names the size and the limit, and nothing was queued. A row that reaches delivery over the limit anyway (a coalesced batch, or one queued by a daemon predating the check) is dropped with reason `inbox_too_large` on the child's event stream rather than written: writing it is what used to kill the child, and leaving it pending replays it into the next resume. |
| `protocol_mismatch` | `failed_precondition` | A Connect request's `Rafiki-Protocol` header is missing or names a different epoch, or its `Rafiki-Api-Level` is below `MinClientLevel` or malformed (`pkg/server.RequireEpoch`). Attached by the epoch gate, not the domain error table — see "The protocol epoch and the client API level" above. |

**Reasons ride `google.rpc.ErrorInfo`** (`pkg/rpcreason`): `Attach` puts the
reason on a Connect error, `Reason` reads it back; the client reads the
reason, never parses message text. A `*connectapi.ControllerError` keeps its
authored message under its protocol code and carries the code as the detail.

**Redaction.** Any error this codebase did not author is `CodeInternal` with
the fixed text `internal error` — its raw text is never forwarded and no
detail is attached, because an unredacted dependency error names
infrastructure the caller has no business learning from a failed request (a
pgx failure names the database host, user and database). The handlers
practise **log-then-redact**: the cause is logged at the call site first, or
it is lost. `ConnectErr` itself does not log; `unmappedErr`
(`pkg/connectapi/errmap.go`) is log-then-`ConnectErr` in one call and is how
every per-manager error mapper and inline backend failure ends, so none of them
wraps a raw error as `CodeInternal`. Pinned by
`TestBackendErrorMappersRedactStoreFailuresAndKeepReasons` and
`TestInlineBackendErrorsAreRedactedAndKeepReasons` (`pkg/connectapi`).

**Refusals name the credential, never the secret**: the provenance gate's
`CodePermissionDenied` names the procedure and the credential kind; the user
admin gate's names the missing authority; an unknown bearer token on the TLS
listener is the fixed "invalid auth token".

**Startup window.** A seam whose backend is not yet wired (the Controller is
built after the Connect server) fails closed with `CodeUnavailable` naming
the seam ("… not yet wired") — never a panic, never a hang.

**`Unimplemented`** is a wire fact, not an infrastructure failure: a
deliberately unimplemented RPC answers `CodeUnimplemented` directly, unmapped.

## 5. Multi-client semantics

- **Sends.** Any authorized caller may `Send` to any child in its scope.
  Messages queue at the child's inbox in arrival order at the daemon. No
  exclusive-control mechanism.
- **Subscribes.** Any number of independent `StreamEvents` subscribers per
  child. Each receives events in publish order. A slow subscriber may drop
  events (per-subscriber bounded channel) but never backpressures the child
  or other subscribers; the cursor replay covers the gap.

## 6. State machine

Nine states. Transitions are driven by the child runtime's published events
and the daemon's lifecycle actions.

```
              ┌──────────┐
              │ spawning │
              └────┬─────┘
                   │ first event/status from the child runtime
                   ▼
              ┌──────────┐    agent_start           ┌────────────┐
              │   idle   │ ────────────────────────► │ streaming  │
              └──────────┘ ◄────────────────────────  └─────┬──────┘
                   ▲       agent_end                        │
                   │                                        │ tool_execution_start
                   │                                        │ (activeTools 0→1)
                   │                                        ▼
                   │                                  ┌──────────────┐
                   │                                  │ tool_running │
                   │                                  └─────┬────────┘
                   │                                        │ tool_execution_end
                   │                                        │ (activeTools 1→0)
                   │                                        │
  modal (stack):                                           ▼
    compacting ─── on compaction_start, push; on compaction_end, pop.
    batch_wait ─── on batch_wait_start, push; on batch_wait_end, pop.

              shutting_down ──── on Kill or daemon shutdown. Closes stdin,
                                 then waits, escalates SIGTERM/SIGKILL.
                                 → exited on reap.

              exited ──── terminal except for Resume → spawning.
```

### 6.1 Transition table

| From                  | Trigger                                                     | To              |
|-----------------------|-------------------------------------------------------------|-----------------|
| (none)                | `Spawn` or `Resume`                                          | `spawning`      |
| `spawning`            | First event/status received from the child runtime           | `idle`          |
| `spawning`            | The child process exits before any event                     | `exited`        |
| `spawning`            | 5s elapsed without a first event (warning only)              | `spawning`      |
| `idle`                | `agent_start`                                               | `streaming`     |
| `streaming`           | `tool_execution_start`, activeTools 0→1                      | `tool_running`  |
| `tool_running`        | `tool_execution_start` (parallel), activeTools++             | `tool_running`  |
| `tool_running`        | `tool_execution_end`, activeTools 1→0                        | `streaming`     |
| `streaming`           | `agent_end`                                                  | `idle`          |
| `streaming` or `tool_running` or `idle` | `compaction_start` (push)                 | `compacting`    |
| `compacting`          | `compaction_end` (pop)                                       | previous state  |
| `idle`                | fundi `maintenance_start` (a queued `/clear`, or a `/compact` that returns before attempting a summary) | `maintenance` |
| `maintenance`         | fundi `maintenance_end`                                      | `idle`          |
| `streaming` or `tool_running` or `idle` | `batch_wait_start` (push)                 | `batch_wait`    |
| `batch_wait`          | `batch_wait_end` (pop)                                       | previous state  |
| any except `exited` and `shutting_down` | `Kill` or daemon shutdown starts           | `shutting_down` |
| `shutting_down`       | the child process exits (reap)                               | `exited`        |
| `shutting_down`       | `Send` to the child                                          | rejected (`child_shutting_down`) |
| any non-exited        | the child process exits unexpectedly                         | `exited`        |
| `exited`              | `Resume`                                                     | `spawning`      |

Every transition is published as an `AgentStatus` event, carrying both the
new and previous state — that is what `GetChild`/`ListChildren` report and
what `StreamEvents` delivers.

**Script children bypass this table by design.** A `kind: script` child
enters `running` at spawn (skipping `spawning` — the table's first row is
the turn-based kinds' path), never passes through the turn states, and
leaves only at exit (`running → shutting_down → exited` on a kill, `running
→ exited` on its own exit). No output event is a transition trigger; the
state machine is configured for the kind before the child's stdout is read
(`pkg/child.StateMachine.ForScript`).

### Informational events (no transition)

`extension_error` (counts), `auto_retry_start`/`auto_retry_end` (retry
counters, last error), and `queue_update` (pending steer/follow-up counts)
update per-child counters without a status change; they are visible through
`GetChild`/`ListChildren` and the event stream.

### The modal stack

`compacting` and `batch_wait` are *modal* states implemented
with a small state stack: push on entry, pop on the matching exit event,
handling arbitrary nesting (e.g. a batch wait during compaction during tool
execution) without per-pair restoration logic. Defensive: if a
pop arrives with an empty stack (lost prior event, daemon restart mid-flight,
etc.), the current state is preserved and a warning is logged — the state
machine does not get stuck in a modal forever.

`batch_wait` is entered on `batch_wait_start` and left on
`batch_wait_end`. Emitted by a fundi child whose first call of a `:batch`
model is parked in the OpenRouter Batch API; can last hours.

Notes:

- **`tool_running` requires a counter** because children run tools in
  parallel. State enters `tool_running` on the *first* start and returns to
  `streaming` on the *last* end; `activeTools` resets on `agent_end` as a
  sanity guard.
- **`blocked_ui` is a legacy value**: the extension UI dialog machinery that
  produced it is removed and nothing emits it any more, but a stored row may
  carry it, so it remains a recognised working status for recovery.
- **Compaction is observed, never initiated** by the daemon: the child
  runtime compacts (manually or on threshold) and the daemon records the
  boundary.

## 7. Replay and persistence

### In-memory buffers per child

| Buffer | Default size | Source |
|--------|--------------|--------|
| `out` ring | 5000 events or 64 MB (LRU) | the child's published events |
| `in` buffer | 16 MB (drop-oldest on overflow) | daemon-to-child commands |
| `err` buffer | 4 MB (drop-oldest) | child stderr |

Each child owns a Bus that fans events out to its subscribers. Subscribers
each get a bounded channel (default 256 events). On a full channel, the
daemon drops the event for that subscriber and notes the gap — subscribers
resume through `StreamEvents`' `EventCursor` (per-child ordinals) rather than
polling. The child's producer publishes to the bus and appends to the ring in
a single critical section, so per-child event order is preserved across
subscribers and replay.

For a child row it owns, the daemon saves the snapshot before tombstoning
and only then announces close and cleans up. A retry can finish cleanup
if the tombstone already committed; for a managed Daraja child it must
match the daemon, owner, and launch. Other snapshot errors stop the close.

The durable store, `conversations.event_log`, is a bounded catch-up buffer
for conversational children. Close examines at most 1,000 event rows in the
same transaction as the tombstone. It keeps the page's highest ordinal, latest
`turn_end` or `compaction_boundary`, and latest `child_closed`, when present.
Keeping these page anchors protects the corresponding global anchors without
scanning the rest of the child's history during close. The daemon schedules
an event sweep in the background at startup and re-arms it every 24 hours.
The sweep removes leftover rows for closed children, including extra page
anchors, and expires orphan rows. Migration 0090 creates a singleton sweep
checkpoint; 0091 adds a per-child ordinal ceiling and two partial anchor
indexes. Each pass fixes its upper key and append-time fence. On entering a
child it freezes that child's visible highest ordinal (at most the pass's
upper key). Each raw primary-key page commits its deletes and last examined
key with that ceiling, including pages of retained script events and rows
newer than the fence. The fence limits deletion, not paging. Once a child's
slice is exhausted, the sweep seeks directly to a greater child ID, so
ongoing appends to the old child cannot extend its slice. This is not a
snapshot of all child IDs: new keys within the scan range may be encountered.
Interrupted work resumes from the committed checkpoint, including after
restart. At end of range the next pass wraps to pick up deferred rows,
including late commits or inserts behind the cursor. Rolling back either
migration cannot recover deleted events.
For unclosed conversational children, the sweep removes rows
older than `[events] retention` (`RAFIKI_EVENT_RETENTION`, default `24h`). The
sweep keeps the child's highest ordinal (append continuity), latest `turn_end`
or `compaction_boundary` (fork fit), and latest `child_closed` (close replay).
Setting retention to `0` disables age pruning for unclosed children; it does
not disable closed-child pruning or orphan expiry after `24h`. Replay returns
only retained rows, subject to the cursor, time floor and filters.

Eligible message events can be stored as references to committed conversation
nodes. Replay batches admitted references by owning conversation within each
log page and retrieves nodes by ID, even if they are off the current head. It uses the same `eventconv`
rendering as history, with the event log ordinal and the original event
timestamp, stored separately with nanosecond precision. Replay floors and
retention still use the log's append time (`created_at`). A missing node ends the stream
with an error identifying the child and ordinal. The live bus still sends
the full event. Events without a reproducible committed node, linked Claude
user events with an inbox `message_id`, and fundi assistant events with live
cost and rendering semantics stay inline. Existing inline events are unchanged.
Before enabling reference writes, stop or upgrade **every** older daemon
reader sharing the log. Apply the schema migration before starting the new
binary. There is no startup compatibility guard: an older daemon can start,
but replay fails when it reaches a reference row because there is no inline
payload. The down migration refuses while any reference rows remain. Do not
restart older readers while those rows are still present.

Scripts have no conversation transcript. Their event log is their output
record and is kept in full, even after close. Conversation transcripts and
turn records are stored separately and are not pruned by event retention.
`rafiki logs` reads that transcript for conversation history and uses the
event log for scripts and explicit event-only filters. `rafiki history` and
`rafiki logs` cannot open a closed script by child ID, and
`rafiki create --fork-from` cannot use a closed child as the source: these CLI
paths first require a live `GetChild` entry. Retained events can be read with an
explicit child subject in `StreamEvents` when the caller passes the usual
admission checks. An event-log snapshot stops at its watermark, before any
newer event, or on a live close signal without an ordinal. A retained close
below the watermark does not end the snapshot. A stalled snapshot reconciles
against `GetChild` and reports a timeout if the child still exists.

### Disk persistence

Modes (global config):

| Mode           | Behavior                                                              |
|----------------|------------------------------------------------------------------------|
| `on_exit`      | Always dump the buffers on child exit. **Default for dev.**           |
| `on_failure`   | Dump only on a nonzero exit, a signal, or a final status of `error`.  |
| `never`        | Discard on exit; in-memory only.                                      |

Layout per dumped child (under the daemon's logs dir):

```
<LogsDir>/<childId>/
  in.jsonl.gz    commands sent to the child's stdin
  out.jsonl.gz   events received from the child
  err.log.gz     stderr
  meta.json      spawn args, timing, exit code, signal
```

Format details: gzip level 6, plain `.gz` — `zcat`, `zless`, `zgrep`,
`rg -z` all work; all three streams compressed for consistency, even tiny
ones; written once at exit. Persistence is independent of `Close`: closing a
child removes its in-memory entry and store row but never deletes disk
artifacts.

### Exited children

Exited children stay in the store with status `exited` until they are
closed, so their history stays replayable via `StreamEvents`/`GetHistory`
and they can be `Resume`d explicitly. The daemon never closes one on its
own: `Close` and `CloseAllExited` are the only cleanup.

### State records (resume support)

For each known child the daemon maintains a persisted record (atomic-rename
writes, so a crash never leaves a half-written record): identity (`name`,
`cwd`), the resolved model/provider/thinking (an `apiKey` is NEVER persisted —
always null on disk), the session pointers, the full snapshot of spawn
options (tools, extensions, skills, prompts, pre-fill), and runtime metadata
(spawned-at, last-seen-alive, pid, last status).

- `apiKey` is always null on disk. A child originally spawned with a per-call
  key must re-supply it at `Resume`.
- `env` is **not** persisted: on `Resume` the daemon's current environment is
  re-inherited; per-spawn overrides do not survive. Callers that need stable
  env should set vars in the daemon's environment rather than via per-spawn
  `env`.

Lifecycle: written on spawn; `lastSeenAlive` bumped in batches; the session
pointer rewritten when the child's session changes; `lastStatus` rewritten on
every transition; deleted on `Close`/`CloseAllExited` and when the grace
window expires. On daemon startup every record is loaded with status
`exited`, an orphan's process is signalled (dead pipes cannot be reattached),
and the records that read ALIVE are auto-resumed: a fundi child's engine
re-issues an interrupted turn, a claude child re-attaches its session
(`--resume`) and gets a continuation prompt when the row says it was working,
and a daraja-hosted claude child whose pinned executor has not reconnected yet
waits for the executor-connection sweep instead of failing outright. A script
child is settled `failed (daemon restarted)` rather than resumed — its exit is
its result. Manual `Resume` stays explicit and interactive: it never
re-submits an interrupted turn.

### Recovering held remote assignments

The daemon only releases unfinished tasks automatically when it can reliably
prove that the assignee's old launch has stopped and cannot resume. For an
uncertain Daraja launch, restart and close do not clear the assignments; they
may remain held indefinitely. A disconnect, missing executor status, a
reusable PID/PGID, an attempted reap, or an exit notification that can precede
respawn is not proof. Do not infer a stop from the child disappearing from the
agent list or from a shutdown response that can race a restart.

Ordinary exit/result settlement describes the observed wrapper outcome, not
whether the remote execution stopped. Connected MCP sessions of the worker's
owner can receive ordinary settlement live, not a durable coordinator notice.
Separately, a DB-backed daemon can enqueue a nonterminal notice for an uncertain
launch, wrapper exit or close, or a transient local auto-resume failure. It
can do so even with `notify=result`, but only for the same-owner direct parent
(including ownerless direct lineage). No such notice is queued for a top-level
child, across owners, or if the direct parent is missing or closed.

Once committed to the inbox, the notice is durable. Normal prompt delivery
can wake an idle parent on its serving daemon, subject to budget and applicable
lease gates. A busy or budget-held parent keeps the notice pending; an exited
but resumable parent cannot receive it until it resumes and is eligible for
delivery.

Queueing a launch, exit, close or transient-resume notice is best-effort,
with one attempt and at most two retries per observation. A later uncertainty event, restart or ownership adoption can
surface launch uncertainty again, and the exited-assignment sweep can revisit
uncertain closes with held work. Recovery does not replay every event: a
transient disconnect lost before observation may never surface. A notice is
not a stop receipt and grants no additional authority; its absence is never
evidence that the remote launch stopped.

A managed Daraja host launch requires a UUID intent committed before the launch
RPC. It identifies an attempt, not a successful start or a stop. If a fresh
launch may have started, the spawn error identifies the retained child for
inspection, including when the RPC succeeds but wrapper installation fails.
Recovery does not automatically relaunch an unresolved intent. Closing releases
the child name, not the remote execution boundary. A definite pre-RPC refusal
can be retried only if there is no unresolved prior attempt.

An uncertain pre-launch reservation is different: the spawn error gives the
allocated child ID and confirms no launch RPC was sent. The reservation may
hold the name without appearing until daemon recovery. Inspect and close it
if present before retrying.

A missed five-second startup readiness probe can produce a separate notice.
After startup, a DB-backed daemon can queue a timestamped, non-steering
`worker-silence` prompt to the open same-owner direct parent of a managed Fundi
or Claude child using `notify=result`, after ten minutes of active work with
no observed model output or tool milestone. This is an injected kind in live
events and history. There is at most one advisory per active turn: before it,
observed progress restarts the interval. Known UI, batch, and compaction waits
pause measurement; returning to active work starts a fresh interval but does
not reset the turn's cap. Disconnected relays do not count; a sampled reconnect
or an observed worker budget hold resets measurement, not the cap. Recipient
ownership, idle, lease, and budget gates still apply.

The timer is in memory. A pending or unconfirmed advisory for the same worker
suppresses another enqueue. While the observation remains current, the daemon
allows one retry for an enqueue error and one for otherwise-eligible persisted
status lag, after one second and at most three attempts total. Attempts reuse a
stable inbox row ID to avoid duplicate delivery if a commit acknowledgment is
lost. New progress can cancel a pending retry. Exhausted retries are logged;
there is no out-of-band wake. This reports observed silence, not a stall, stop,
or death. It does not witness scripts, native threads, or detached work.
See [assignments on remote exit and close](memory-lifecycle.md#assignments-on-remote-exit-and-close).

The parent coordinator manages the child and its tasks using its existing
child, task and executor authority. Without an eligible parent, whoever is
coordinating the work should inspect `rafiki list` and the task ledger directly. The ledger
is authoritative for which assignments are still held, even after a child
leaves the list. Before releasing or reassigning work, establish that the
prior execution boundary has stopped and cannot resume, and reconcile any side
effects it already made. If that evidence is missing, keep the assignment held
rather than risk duplicate work. Escalate only a specific necessary action
that the coordinator cannot perform safely within its authority.
