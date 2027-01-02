# Swift SDK

`sdk/swift` is `RafikiSDK`, a Swift package for rafiki's Connect control
plane: unary Control calls, server streams, an event feed that re-opens
itself, and a transcript model that folds a child's history and live events
into drawable blocks. It speaks the protobuf Connect codec that
[control-protocol.md](../../docs/reference/control-protocol.md) defines, with
the generated message types and Connect stubs under
`Sources/RafikiSDK/Generated/`.

## Requirements

- Swift 6 (`swift-tools-version:6.0`), iOS 18 or macOS 15.
- Xcode for the iOS build that `make check-sdk-swift` runs.
- The two package dependencies pinned in the repository's `Package.resolved`: `connect-swift`
  1.2.3 and `swift-protobuf` 1.44.0.

## Depending on it

The manifest is `Package.swift` at the root of the repository, the only place
SwiftPM fetches a git dependency from. The SDK has rafiki's own version: take
the release of the `rafikid` you talk to, or any other with the same client
epoch and a daemon API level at least the SDK's minimum.

```swift
// Package.swift
let package = Package(
    name: "YourTarget",
    platforms: [.iOS(.v18), .macOS(.v15)],
    dependencies: [
        .package(url: "https://github.com/graveland/rafiki.git", exact: "0.10.4"),
    ],
    targets: [
        .target(
            name: "YourTarget",
            dependencies: [.product(name: "RafikiSDK", package: "rafiki")],
        ),
    ]
)
```

The product's `package:` is the repository's name, `rafiki`, not `RafikiSDK`.
A checkout works too, with `.package(path: "../rafiki")`. System versions below the package's own platforms
cannot depend on it.

## Addresses

`RafikiClient(baseURL:token:unaryTimeout:)` accepts:

- `https://host[:port][/prefix]`, to any host;
- `http://` only when the host is `127.0.0.1`, `::1` or `localhost`.

Cleartext to any other host would send the token in the open, so it is
refused. An address with a query, a fragment or user info is refused too, and
those are not supported at all. There is no unix socket transport: the
control plane is reached over HTTP only. A refused address throws
`RafikiError` with kind `.invalidURL`, and its message never includes the
credential, query or fragment. A nil or empty token sends no `Authorization`
header.

## Calls and streams

`call` makes one unary Control call and throws `RafikiError` on failure.
`callLogin` does the same against the Login service, which needs no
credential.

```swift
import RafikiSDK

let client = try RafikiClient(baseURL: URL(string: "https://rafiki.example.com")!, token: token)

let response = try await client.call {
    await $0.getChild(request: .with { $0.childID = childID })
}
let child = response.child
```

`getContextBreakdown` describes an agent's last completed request: what its
prompt carried before any conversation (`overheadTokens`), how the provider's
reported total splits into groups, the prompt size at which the existing
context warning fires (`contextWarningTokens`, 0 when it is off or the window
is unknown), and the largest single blocks of the conversation. An agent that
has not completed a request yet fails `failed_precondition`; an older daemon
that does not serve the verb fails `unimplemented`.

```swift
let breakdown = try await client.call {
    await $0.getContextBreakdown(request: .with { $0.childID = childID })
}
```

`listClaudeTools` lists what Claude Code would load for a claude child on the
machine it runs on: its own MCP servers (`name`, `shortName`, `status` and
`tools` with `name` and `bytes`), its `builtins`, and when the listing was made
(`listedAt`). No model is called; `refresh` asks the machine again instead of
answering from the last listing.

Set `spawn` instead of `childID` for a claude agent that does not exist yet
(exactly one of `childID` and `spawn` is set): the answer is for the machine,
directory and preset that spawn would use, and nothing is started or stored.
`chosenMcpServers` and `chosenTools` are what the agent has or would get,
absent meaning Claude Code's own flags or an old row decide;
`choiceSource` is `request`, `preset` or `default`, empty for `childID`; and
`machine` names the machine asked. `choiceOnly` answers the choice without
asking the machine: `servers`, `builtins` and `listedAt` stay empty and no
`cwd` is needed.

It needs a user credential (a child credential is refused), and a non-admin
user credential sees only the agents it owns; a planned spawn's
`parentChildID`, `carrySchedulesFrom` and `adoptChildrenFrom` are owner-checked
as `Spawn` checks them. A daemon that does not serve the verb fails
`unimplemented`.

```swift
let listing = try await client.call {
    await $0.listClaudeTools(request: .with {
        $0.childID = childID
        $0.refresh = true
    })
}
for server in listing.servers {
    print(server.shortName, server.status, server.tools.count)
}
```

A claude child's own tool selection is `claudeMcpServers` and `claudeTools` on
`Rafiki_V1_SpawnRequest` (45 and 46), `Rafiki_V1_PresetRow` (28 and 29) and
`Rafiki_V1_SetSettingsRequest` (7 and 8), and `Rafiki_V1_ChildSummary` reports
the stored selection (40 and 41). Each is a `StringList` message whose presence
is the tri-state: absent takes the preset's value and then the daemon's
default (`claude_docs` for a top-level child and none for a subagent for
servers; `Skill`, `WebSearch`, `WebFetch` and `TaskStop`, plus Claude Code's
file and shell tools in native workspace mode, for tools), an empty message
means none, and a list means exactly those servers or tools (`all` keeps
everything).

An agent's own tool selection on `Rafiki_V1_SetSettingsRequest` is `tools`
(9), `mcpServers` (10) and `skills` (11), each a `StringList` with the same
tri-state: absent leaves it unchanged, an empty message means none, and a list
means exactly those built-in tools, MCP servers (a pattern, or
`<server>/<tool>`) or skills, with `all` meaning everything. `mcpServers`
selects which of rafiki's own MCP servers the agent reaches and is accepted
for a fundi and a claude agent: a fundi agent runs them itself, a claude agent
reaches them through the daemon's gateway. `tools` and `skills` apply to a
fundi agent alone. A fundi agent's edit applies when the current turn ends, or
at once when the agent is idle, and never wakes it; the request's tool list
does not change, so the prompt cache survives. A claude agent's `mcpServers`
edit joins the relaunch its own tool selection already takes: the process is
stopped and resumed on the same session once it is idle and its own tasks have
ended, which costs one uncached read, and an exited claude child only stores
it.

`listAgentTools` lists what an agent's tools could be, for a fundi or a claude
agent. A fundi agent gets all three sections: `tools` (every built-in tool,
each with `name`, `description`, `bytes` and `active`), `servers` (each MCP
server the owner has, with its `tools`, `listed`, `listedAt`, `error` and
`active`) and `skills` (`name`, `description` and `active`); a built-in tool
the agent cannot use is listed too, so choosing it gives a warning. A claude
agent gets `servers` and `chosenMcpServers` alone, because its own tools and
skills are Claude Code's and `listClaudeTools` answers those, so `tools`,
`skills`, `chosenTools` and `chosenSkills` stay empty. A script or native
agent is refused `invalid_argument`, and an exited agent is answered from the
row it exited with. No model is called. `childID` is required; a server's
tools come from its saved tool list unless `refresh` is set, which connects to
each server instead. `chosenTools`, `chosenMcpServers` and `chosenSkills` are
what the agent has now, usable as they are back in
`Rafiki_V1_SetSettingsRequest`. It needs a
user credential (a child credential is refused), and a non-admin user
credential sees only the agents it owns. A daemon that does not serve the verb
fails `unimplemented`.

```swift
let agentTools = try await client.call {
    await $0.listAgentTools(request: .with { $0.childID = childID })
}
for tool in agentTools.tools {
    print(tool.name, tool.bytes, tool.active)
}
```

`stream` opens one server stream and yields `StreamItem`: `.opened` with the
`Date` header parsed when there is one, then `.message` for each message.
URLSession delivers response headers only with the first body byte, so
`.opened` arrives with the first message; a stream that stays quiet yields
nothing before its idle error. It ends by throwing `RafikiError`:
`.idle` after `idle` passed with nothing received, `.unavailable` when the
connection drops. A stream the daemon closes deliberately finishes without an
error. The idle clock is continuous, so a stream that died while the device
slept is reported when it wakes. Releasing the returned stream cancels the
request; keeping the stream value alive after breaking out of the loop keeps
the request open and buffers its events.

```swift
var request = Rafiki_V1_StreamEventsRequest()
request.subject.child = childID
request.tier = .durable

for try await item in client.stream(request, idle: .seconds(30), open: { $0.streamEvents() }) {
    switch item {
    case .opened(let serverTime):
        print("opened at \(serverTime ?? Date())")
    case .message(let event):
        print(event.ordinal)
    }
}
```

## Following the event feed

`follow` consumes a `StreamEvents` request and re-opens the stream across
idle windows, dropped connections and daemon restarts. It yields `Followed`:

- `.event` for one event, in the order the daemon sent it;
- `.interrupted(attempt:cause:retryIn:)` when the stream broke and will
  re-open after `retryIn`. Only retained durable events can be replayed.
  `attempt` counts consecutive interruptions since the last event.

```swift
var policy = FollowPolicy()
policy.maxRetries = 10

for try await item in client.follow(request, policy: policy) {
    switch item {
    case .event(let event):
        print(event.childID, event.ordinal)
    case .interrupted(let attempt, let cause, let retryIn):
        print("interrupted (\(attempt), \(cause.kind)); retrying in \(retryIn)")
    }
}
```

`FollowPolicy` defaults: `idle` 30 s, `initialBackoff` 500 ms, `maxBackoff`
30 s, `maxRetries` nil (retry forever). `idle`, `initialBackoff` and
`maxBackoff` must be greater than zero: a nonpositive value ends the stream
with `.other(.invalidArgument)`. Each consecutive interruption doubles
the wait up to `maxBackoff`, with +/- 20% jitter; receiving an event resets the
count. Only `.unavailable` is retried. A clean end from the daemon is treated
as `.unavailable` and re-opened, since the daemon may be restarting. Any other
`RafikiError` ends the stream with that error.

The cursor is the follower's after its first open has been sent. Before that
a caller-supplied `request.cursor` seeds the first open: its `ordinals` carry
forward and its `floor` still applies until a connection time is known. With
no cursor, a live `child` subject first reads the child's `latestOrdinal` from
`GetChild` (unset means -1, and 0 is a real ordinal) and opens from there,
because a child subject the cursor does not name replays from its oldest
retained event. An `all` or subtree subject with no cursor makes one
`ListRoutes` call before its first open to take a replay floor from the
response's `Date` header, and its first open carries no cursor. A `GetChild`
or `ListRoutes` failure is retried as an interruption; any other error ends
the stream.
Every re-open after the first open carries a cursor naming every child yielded
so far and a replay floor at the latest server time the follower was known to
be connected at: that open's `Date` header, the `ListRoutes` floor, or a
later event's `ts`. It carries that floor even when `.opened` never arrived.

A quiet stream re-opens immediately with no `.interrupted` item. The follower
and its stream live until the returned stream is released or the task
iterating it is cancelled; holding the stream value while breaking out of the
loop keeps the follower running and buffering events.

Nothing in this package retries a unary call. `Send` has no idempotency key,
so a caller never retries it on its own; only `follow` and `TranscriptSession`
re-open.

## TranscriptSession

`TranscriptSession` is the `@MainActor @Observable` model for one child's
transcript. It reads the child and its newest history page, follows the
child's events from the `latestOrdinal` it just read, and pages older history
on request. `Transcript` is the value it publishes: settled `TranscriptBlock`s
(user, assistant, system) with partial assistant text folded in, tool calls
with their results (and each call's `startedAt`, `endedAt` and `duration` when
the live events or the stored result block gave them), and `held`, the events
behind the blocks, which is what a cache stores and what `init(held:)` restores.

```swift
@MainActor
func openTranscript(_ client: RafikiClient, childID: String) {
    let session = TranscriptSession(client: client, childID: childID)
    session.start()
    // Draw session.phase and session.transcript.blocks.
    // session.phase: .stopped, .refreshing, .live, .reconnecting(attempt:) or
    // .failed(RafikiError).
    //
    // To prepend the next older page:
    //   try await session.loadOlder()
}
```

- `start()` opens the transcript, or brings it up to date. Safe to call at
  any time; it replaces whatever is running. Call it when the scene returns
  to the foreground and when the Mac wakes: a stream that slept re-opens by
  itself, but replay cannot return events the daemon has expired.
- `stop()` cancels the stream, drops the partial assistant block and moves
  `phase` to `.stopped`.
- `loadOlder()` loads one older page and does nothing when there is none or
  one is already loading. It returns without prepending if a refresh moved the
  oldest page bound while it loaded, and throws if the daemon returns an event
  not older than the bound.
- A compaction boundary re-reads history at once instead of folding the
  event. While `hasOlder` is true, a live or replayed event whose `ts` is
  strictly before the oldest held event is ignored: it belongs to an older
  page.
- Partial streamed text is dropped on any interruption, because deltas are
  not replayed. A reconnect that follows a stream which was live for 30 s or
  more resets the backoff.
- `.unavailable` and `.other(.deadlineExceeded)` are retried with the backoff
  from `FollowPolicy`; any other error moves `phase` to `.failed`. After a
  refresh has completed, `.other(.notFound)` and `.other(.permissionDenied)`
  are also retried, at most 5 consecutive times, and a successful refresh
  resets the count; a first open with either code fails at once.
  `.unauthenticated` stays terminal. A nonpositive `idle`, `initialBackoff` or
  `maxBackoff` moves `phase` to `.failed` with `.other(.invalidArgument)`.
- A child gets its conversation with its first message. Until then `GetHistory`
  answers `not_found` for a child that `GetChild` knows: the transcript is
  empty and `.live`, and follows every event the daemon has retained.
- `phase == .live` means the last open was not refused. A network path that
  silently drops packets looks the same as a quiet stream, so watch the
  network path and call `start()` when it changes.

## Errors

Every failure from `call`, `stream` and `follow` is a `RafikiError` with
`kind`, `message` and an optional `reason` (the daemon's machine-readable
`ErrorInfo` reason, such as `question_stale`). A unary call whose task was
cancelled throws `CancellationError` instead.

| `Kind` | Meaning | Retry? |
|---|---|---|
| `.epochMismatch(daemon:)` | The daemon speaks another protocol epoch. `daemon` is nil when it sent no header, which means it is older than the epoch header. | No. Upgrade the daemon or the client. |
| `.apiLevelTooOld(daemon:)` | The daemon speaks an API level below the SDK's minimum. `daemon` is its level, the base level when it sent no header. | No. Upgrade the daemon. |
| `.unauthenticated` | The token is missing, unknown or expired. | No. |
| `.unavailable` | The daemon cannot be reached or is restarting. | Yes; the only kind worth retrying. |
| `.idle` | A stream was quiet for its whole idle window. Not a failure. | Re-open it. |
| `.invalidURL` | The server address is not one this client will use. | No. |
| `.other(Code)` | Everything else, by Connect code. | Only when that code says so. |

`follow` retries `.unavailable` only and gives up (throwing the error) on
every other kind. Nothing retries a unary call.

## Why it has its own HTTP transport

The package ships `HTTPTransport` instead of using connect-swift's
`URLSessionHTTPClient`, for reasons that matter to this control plane:

- connect-swift's client delivers and decodes every response on the main
  queue.
- It leaves a server stream's request open when its reader goes away.
- It sends the request body through a bound stream pair, which a server
  stream does not need because its request is a single message.
- Redirects are refused here, so the token can never follow a `Location` to
  another host.
- A non-200 response is mapped from its status code without passing its
  headers on, so a proxy's HTML 502 reads as `.unavailable` rather than an
  unexpected content type.
- The idle window is applied with a continuous clock, and the URL session is
  configured with no cache, no cookies and 32 connections per host so open
  streams do not starve unary calls.

Only unary and server-streaming calls are supported; rafiki's control plane
has no client or bidirectional streaming. `RafikiClient.shutdown()` cancels
every open call and stream and releases the session; the client is unusable
afterwards.

## Generated types and checks

The generated sources are committed and never hand-edited. `RafikiProtocol`
holds the client epoch and header name (`epoch = 8`, `Rafiki-Protocol`), the
client API level and its header (`apiLevel = 10`, `Rafiki-Api-Level`), and the
minimum and base daemon levels (`minDaemonLevel = 8`, `baseAPILevel = 8`), all
compared against `pkg/protocol/epoch.go` by `epochMatchesTheDaemonSource`.
`RafikiClient.daemonAPILevel` is the daemon's level from the latest response,
nil before the first one.

- `make proto-swift` regenerates `Sources/RafikiSDK/Generated/` from
  `proto/rafiki/v1/control.proto`, `proto/rafiki/v1/event.proto` and
  `proto/rafiki/daraja/v1/daraja.proto`. It needs Swift and `protoc` on macOS,
  and is separate from `make proto` because that target also runs in Linux
  sandboxes with no Swift toolchain.
- `make check-sdk-swift` regenerates into a temporary directory and fails when
  the committed output differs, runs `swift format lint --strict`, runs
  `swift test --force-resolved-versions`, and builds
  the package for `generic/platform=iOS` with `xcodebuild`. It needs Xcode and
  `protoc`.
- `make check-sdk-swift-live` runs `test/livefixture/run.sh --swift`: it builds
  `rafikid`/`rafiki` from the tree, isolates HOME and XDG for a scratch daemon,
  provisions a child with history, and runs the four live tests in
  `Tests/RafikiSDKTests/LiveTests.swift`. It needs Go and `RAFIKI_TEST_DSN`.
  Without `RAFIKI_SDK_TEST_URL` set (which `make check-sdk-swift` leaves
  unset), the live suite is disabled and the unit suite needs no daemon.
