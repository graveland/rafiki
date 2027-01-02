# The conversation tree

A conversation's messages are a **tree of content-addressed nodes**, not a linear
ordinal sequence. Every write path — claude capture through the proxy, fundi's
own appends, a compaction, a `/clear` — goes through one primitive,
`conv.Handle.Append`, and identity is a hash of the node's position and content.

The code, in the order this doc reads it:

| File | What it owns |
|---|---|
| `pkg/convtree/convtree.go` | `Canon`, `RootSeed`, `NodeHash`, `Chain`, `HashVersion` — the identity |
| `pkg/conv/append.go` | `Append`, `RetractHead`, the chain and parent rules — the write path |
| `pkg/conv/store.go`, `pkg/conv/snapshot.go` | the node cache, the one walk, and the views |
| `pkg/store/convbackend.go` | `Commit` — the Postgres CAS write |
| `pkg/store/tree_backfill.go` | migration 0057's Go step, and `SameMessage` |
| `pkg/store/tree_check.go` | `CheckTree` — the invariant check |
| `pkg/capture/capture.go` | claude's attach decision |
| `pkg/llm/` | fundi's mapping onto the tree |
| `cmd/rafikid/tree_check.go` | the `rafikid tree check` verb |

## The model

A **node** is one `conversations.conversation_message` row.

- `parent_id` is the previous message in the history the node was sent after, NULL
  for a root. A compaction summary and a post-`/clear` first message are roots.
- `path_hash` is the node's identity, `hash_version` the algorithm that produced
  it. The two move together (a CHECK enforces it): a different canonicalization
  is a new version, never a redefinition.
- `depth` is the parent's depth + 1, 0 for a root. It is stored so the working
  path can be ordered and validated without a recursive count.
- `provider_message_id` is the provider's id for an assistant reply (`msg_…`) —
  the value a later request names in `diagnostics.previous_message_id`, copied
  onto the node from `conversation_turn.response_message_id` so the lookup does
  not touch the table.
- `origin` is the harness that wrote the node (`claude-code` for a captured
  proxy session, `fundi` for a `pkg/llm` turn), NULL when unclassified. It is
  NOT part of `path_hash`: an identical node at the same position is only
  re-written by a replay of that same history, so the first writer is the
  author and a matched node keeps the origin already stored.
- `derived_from_id` is a lineage edge that is NOT a parent: a compaction summary
  or a `/clear` root points at the node it replaced. It lets a history view
  follow "before the compaction" without making the summary a child of what it
  replaced.
- `(conversation_id, path_hash)` is unique. The write path reads which of a
  request's hashes already exist before inserting, so the index is a tripwire,
  not the matching mechanism.

`conversation.head_id` is the last node on the **working path**; the working path
is the chain from `head_id` up `parent_id` to a root.

**`ordinal` stays, and stays unique per conversation, but it means insertion
sequence now** — immutable, gap-free, allocated from `conversation.next_ordinal`
under the conversation row lock, never reused. It is no longer a position in the
history. That keeps every reader that walks `ORDER BY ordinal` (GetHistory
cursors `m:<ordinal>.<sub>`, recall windows, the insights export, `agent_view`)
working unchanged on the chronological view, which includes abandoned branches
in the order they happened. Because identity carries no timestamp, the same
message sent twice under the same parent (a prompt re-sent after an interrupt)
is ONE node, and the chronological view shows it once.

The active path is a different read (`conv.Handle.Working`), and the two must not
be confused: full history is every row in ordinal order, the working set is the
head's path.

## Conversation-level parentage: `parent_conversation_id`

The node tree above says what a message followed. `conversation.parent_conversation_id`
says who STARTED a conversation, and it is a property of the conversation row,
not of any node:

- A thread conversation (`external_ref = '<session>:<thread>'`) points at the
  root conversation of the same session (`external_ref = '<session>'`, same
  `driven_by`).
- A spawned child's root conversation points at its parent child's root
  conversation.
- NULL is a top-level conversation.

It is immutable once set, like `fork_from`, and has exactly **two writers**:

1. `capture.ResolveThreadConversation` sets a thread's parent at creation, from
   the root it resolves before rewriting the `external_ref`. The parent is
   resolved once, when the thread conversation is created, and is not repaired
   later. Capture permits a thread to be created before its session's root
   exists (`CaptureStore.threadRoot` answers "" then); such a thread is created
   with no parent and stays a top-level row, because resolving an existing thread
   is create-once and no other writer targets a thread. The `0073` backfill
   parented the threads that had a root at the time; it ran once.
2. `stampConversationParent` (`cmd/rafikid/conversation_parent.go`) sets a
   child's root conversation from the child row, on each child row write after
   the row upsert, only when a parent label is present and only into a NULL. A
   conversation row is created before the daemon learns which child it belongs
   to, so this cannot happen at insert; a parent whose conversation does not
   exist yet is retried on the child's next write, and a successful stamp is
   memoized per child so later writes cost nothing.

Both the stamp and the `0073_conversation_parent` backfill point only at a
**browsable** conversation (`node_count > 0` or `fork_from` set), the same
predicate `ListConversations` uses for eligibility: a browser walks down from an
eligible row, so a parent the listing cannot show would hide its whole subtree.
A script child's task-ledger conversation (no messages, no `fork_from`) is
exactly that shape, which is why a script coordinator's workers stay at the top
level instead of under its ledger row. The thread writer names the session root
without that check, and the backfill's thread arm refuses a root that is not
browsable. The stamp's parent-missing and parent-not-yet-browsable cases stay
unmemoized, so a parent conversation that stores its first message later still
gets stamped on the child's next write.

Nothing else writes it, and nothing reads child labels for nesting: the
`0073_conversation_parent` migration backfilled both forms once, and
`ListConversations` walks `parent_conversation_id` from then on.

`conversation.updated_at` is the conversation's **last activity**, which is
broader than its last message. Every `ConvBackend.Commit` that stores at least
one message bumps it (a commit that inserts nothing, including a head retract,
leaves it alone), and so does every daemon write that touches the row without
storing a message: a status change, a resume attempt, a rename. The
`0073_conversation_parent` backfill only moves it FORWARD, to each
conversation's newest stored message when that is later than the stored value,
so a conversation whose bookkeeping write happened after its last message keeps
that later timestamp. It is what `ListConversations` sorts by (`RECENT`) and
what its `since`/`until` filters bound.

## Identity: `Canon` and the path hash

`Canon(role, content)` is **generic JSON**, not the API's typed blocks:

```
decode content with json.Decoder + UseNumber   (trailing data after the value is an error)
a bare JSON string s becomes [{"type":"text","text":s}]
recursively: drop every "cache_control" key and every key whose value is null
json.Marshal([]any{role, v})                   (encoding/json sorts map keys)
```

`NodeHash(parentSlot, msg) = sha256(byte(HashVersion) ‖ parentSlot ‖ Canon(msg))`,
where `parentSlot` is the parent's `path_hash` or, for a root, a `RootSeed`.

**The hashed bytes are Go's `encoding/json` output, exactly.** `Canon` returns
`json.Marshal([]any{role, v})` verbatim and `NodeHash` hashes those bytes, so the
standard library's string escaping is part of the compatibility contract: `<`,
`>`, `&` are written `\u003c`, `\u003e`, `\u0026`, and U+2028/U+2029 are written
`\u2028`/`\u2029`. That is `json.Marshal`'s default HTML-safe escaping, not an
option this code turns off — a reimplementation in another language must
reproduce it (Go's `json.Encoder` only avoids it behind `SetEscapeHTML(false)`,
which would change every hash). Pinned by
`TestCanonEscapesHTMLAndLineSeparators` (`pkg/convtree`), which asserts the
escaped sequences are present and the raw characters are not.

```
RootSeed(kind, derivedFrom) = sha256("root" ‖ kind ‖ d)
    d = *derivedFrom   only when kind == "clear" and derivedFrom != nil
    d = 32 zero bytes  otherwise
```

Root kinds are `root` (a plain root: `kind` column NULL), `compaction_summary`
and `clear` (the row's `kind` column holds the root kind).

**Why generic JSON and not the SDK round trip.** The obvious canonicalizer is a
round trip through `anthropic.ContentBlockUnion`, and it is wrong: that is the
*response* union, so it silently drops `tool_result.content`,
`tool_result.is_error` and an image's `source`. A synthetic error result and the
real result for one tool call would hash as one node. Generic JSON also keeps the
hash independent of SDK upgrades. Pinned by `TestCanonKeepsToolResultContent`,
`TestCanonStripsCacheControl`, `TestCanonDropsNullKeys`, `TestCanonKeyOrderIrrelevant`
and `TestCanonPreservesNumbers` (`pkg/convtree`).

**Why only a clear is seeded by `derived_from`.** fundi's `/clear` boundary is the
constant `store.ClearBoundaryText`, so two clears are distinguishable only by the
node they were cut from — without the seed, the second `/clear` of a conversation
would find the first clear's node and graft the new history under it. A
compaction summary is unique model output, so an equal summary under an equal
history IS the same history; and seeding a compaction root by derived-from would
make the backfill disagree with live capture, where the summary names the reply
it summarised while the last stored row before it can be the summarization side
branch. Pinned by `TestRootSeedDistinguishesKindAndDerivedFrom`,
`TestTwoClearsAreDistinctRoots` (`pkg/conv`).

Hashes are taken over **the bytes that are stored** (after `jsonbSafe`), which is
why `Canon`'s input is the jsonb text and not the request body.

The native codec (`pkg/msg/anthropic`) sits downstream of that and cannot move a
hash. It decodes stored content into typed blocks, keeping every key the native
core does not model in that block's `msg.Ext` (tagged with the dialect that
produced it) rather than demoting the whole block; `msg.Opaque` is only for a
block type with no native core, or one whose core plus `Ext` would not re-encode
to the stored bytes (an image with extra keys nested inside `source`, say). Node
identity is the canonical form of the stored bytes, so a block that gains or
loses `Ext` on its way through the codec hashes exactly as it did before.

## `SameMessage`: one notion of identity across writer, backfill and checker

`store.SameMessage` (`pkg/store/tree_backfill.go`) is the *comparison* identity,
and it is deliberately looser than the hash:

- `convtree.Equal` (canon equality) first;
- otherwise, with the roles equal, both sides are decoded the way `Canon` decodes
  them and compared by **projection**: object keys pairwise, `cache_control`
  dropped exactly as `Canon` drops it, lists element for element, and a key only
  one side has is tolerated **only when its value cannot carry meaning** — null,
  `false`, `""`, zero, a list of such values, or an object whose every value
  other than its `type` tag is such a value.

A one-sided field whose value is NOT zero — a tool result's content, an
`is_error`, an image, a citation, a tag carrying a payload — is a difference,
never noise, so a rewritten message stays distinct.

**Canon equality alone is not enough on real data**, and that is the whole
reason the second pass exists: capture stored an assistant reply as the SDK's
marshalled message, so one side carries a field for every variant of the block
union (`"text":""`, `"id":""`, `"signature":""`, `"content":{"type":"web_search_tool_result_error","error_code":""}`, …)
while the other side is the provider's own JSON for the same reply and may carry
fields the raw form omits (such as `"caller":{"type":"direct"}`). Round-tripping
both through the SDK does not remove the asymmetry, so the comparison projects
instead.

Three callers, one implementation — two would drift:

- **capture** verifies that the message a `previous_message_id` names is the
  message the request replays at that node's depth (`pkg/capture/capture.go`);
- **the backfill** recognises a re-stored copy of a node already placed
  (`pkg/store/tree_backfill.go`);
- **the check** recognises a compaction summary that restates a root
  (`pkg/store/tree_check.go`).

Identity and hashing stay `Canon`: `SameMessage` decides "these two rows are the
same message", never "these two rows are the same node". Pinned by
`TestBackfillSameMessage` (`pkg/store`).

## Writing: `conv.Handle.Append`

`conv.Handle.Append(ctx, conv.Append)` (`pkg/conv/append.go`) appends a chain of
one or more nodes under one parent. Every write path — capture, fundi, a
compaction, a `/clear`, a seed — is this call. `conv.Append` names exactly one
parent mode — `ParentID`, `FromHead` (the head read under the lock), or `Root`
(with an optional `DerivedFromID`/`DerivedFromHead`) — plus `Fallback` and
`ConsumeClearPending`.

The core owns the chain logic: it resolves the parent slot (the parent's
`path_hash`, or `RootSeed(kind, derived-from)`), hashes the whole chain in Go
(`pkg/convtree`), reads which of those hashes the conversation already holds, and
inserts only the missing suffix. `store.ConvBackend.Commit` is the CAS write that
decision is handed to. One transaction:

```
SELECT head_id, next_ordinal FROM conversation WHERE id = $c FOR UPDATE
fence the lease (FOR SHARE on conversation_lease; ErrLeaseLost if it is gone)
compare head_id and next_ordinal to the values Append read (ErrConflict if they moved)
check every row's parent/derived-from is a node of this conversation
INSERT the missing suffix (ON CONFLICT (conversation_id, path_hash) DO NOTHING)
UPDATE conversation SET next_ordinal += inserted, head_id = <last node>,
       node_count += inserted, fork_count += forks, fallback_count += fallback,
       payload_bytes += sum(octet_length(content::text)) of the inserted rows,
       clear_pending = false (only when ConsumeClearPending)
```

`Append` retries a `conv.ErrConflict` up to five times, re-reading the head each
time; `conv.ErrLeaseLost` is returned as-is and never retried.

- The row lock is what allocates a gap-free ordinal range and what makes the head
  move atomic with the insert. Ordinals are assigned `next_ordinal + (i - m)`, so
  only inserted nodes consume one.
- **The head moves to the last node of the chain whether that node was inserted
  or already existed**, which is what makes a client that rewinds onto a branch
  and gets back a stored reply still end up on the right path. An empty `Nodes`
  with a `ParentID` just moves the head there, inserting nothing.
  `conv.Handle.RetractHead` makes the same move in its own transaction, with its
  own checks (the node must be the head and a user row).
- **Existing nodes must form a prefix of the chain.** A gap means the tree
  disagrees with what is being appended, and it is reported rather than repaired
  — silently rewriting history is the failure this scheme exists to prevent. The
  `ON CONFLICT … DO NOTHING` stays as a tripwire: if the insert returns no row,
  the prefix invariant was broken and the call errors.
- A held lease is re-checked inside the same transaction with `FOR SHARE` on the
  lease row, so a takeover's `UPDATE` blocks until this transaction ends and a
  stalled writer that wakes after takeover writes nothing. The fence is checked
  before the head comparison, so a taken-over writer hears `ErrLeaseLost`, not a
  retryable conflict.
- `fork_count` + 1 means "this append created a branch point" (the parent of the
  first inserted node already had a child); `fallback_count` + 1 means "this
  append attached without a usable `previous_message_id`".

Pinned by `convtest.RunBackendSuite` (`pkg/conv/convtest`) and
`TestAppend*`/`TestRetractHead*` (`pkg/conv`), plus `TestConvBackend*`
(`pkg/store`).

`conv.Append` may carry a `Finalize` hook: a function that runs inside the
commit's transaction, after the inserts and the conversation counters and
before the commit, given the chain's ids and ordinals (`CreatedAt` is still
zero on the nodes this commit inserts, while a node the conversation already
held keeps the `created_at` it was stored with) and a `TxExec` for plain SQL.
An error from it rolls the whole commit back and is never retried by
`Handle.Append`, even when it wraps `ErrConflict`. The hook is a field on
`conv.Commit`, and a backend that commits without running a non-nil hook is
reported as `conv.ErrFinalizeNotRun`. The hook may run again against nodes that
already exist: after an ambiguous commit the retry runs it a second time, and
so does a caller that re-issues an append whose nodes are already stored, so a
hook must be a pure function of its inputs: constants only, no increments, no
`now()`. A re-run after a commit that landed matches no row, which is how a
replayed completion stays a no-op; capture relies on that, and refuses a turn
whose row is already `complete`. Capture uses the hook to write a call's turn row
in the same transaction as its request and response nodes
(`CaptureStore.CompleteCapturedTurn`).

## Origin: which harness wrote a node

`conversation_message.origin`, decoded as `conv.Node.Origin`, names the writer:
`claude-code` for a node captured by the Anthropic proxy face, `fundi` for one
`pkg/llm` wrote, NULL (`conv.OriginUnclassified`) when nothing classified it. It
is outside `path_hash` (see "The model"), so identity is unaffected and a node a
replay matches keeps the origin already stored. Migration 0064 backfilled
`claude-code` for every conversation with `driven_by = 'client'`, and a
compaction tail copy keeps its source's origin.

Origin decides how a stored node is read. `pkg/harness` dispatches by origin
(`harness.For(origin)`), and each harness composes two kinds of recogniser:

- **Its own wrapper**, known only to that harness's package — today
  `pkg/harness/claudecode`: exactly `<system-reminder>\n` + body +
  `\n</system-reminder>`, optionally followed by one `\n`, with the body free of
  either tag (kind `claude-reminder`); the text of a skill it loads, a block
  opening with "Base directory for this skill: ", an absolute directory and an
  empty line (kind `skill`); and its compaction summary, a top-level
  text block opening with "This session is being continued from a previous
  conversation" (kind `compaction-summary`, nothing to unwrap). The summary is
  marked whether or not capture stored it as a `compaction_summary` root, so a
  summary capture did not recognise still renders as Claude Code's text, not the
  user's. Capture's boundary test (`looksLikeCompactionSummary`,
  `pkg/capture/capture.go`) uses the same opening, read from the message's first
  text block that is not a reminder, because Claude Code puts its reminders
  ahead of the summary in the same message.
- **rafiki's own envelope** (`pkg/inject`:
  `<rafiki-event source="KIND">\n` + body + `\n</rafiki-event>`), recognised for
  EVERY origin by `pkg/harness/rafiki`, because rafiki's daemon wrote it
  whatever captured the node. It is what carries a restart nudge, a job exit, a
  settled subagent, a schedule fire, a notification — and the kind it names is
  what lets a client draw one differently from another. `Classify` is anchored
  at both ends, so a body that quotes a closing tag cannot truncate a frame; a
  source outside the charset is folded by `inject.Coerce` rather than refused,
  because a frame that cannot be rendered cannot be delivered. A frame may also
  carry a leading clock line outside the envelope (`pkg/inject`
  `ClockLine`/`SplitClock`): `[now <RFC3339 numeric offset>]` for a wake frame,
  with an optional `, +Nm since last message`, or `[now <RFC3339 offset>,
  <zone>]` for a compaction hand-over. `Classify` tolerates that prefix so
  existing readers still get the envelope kind and body; `eventconv.UserMessageFrom`
  splits it into its own injected block of kind `clock`, keeping the stored
  block's index, and replay and fork reproduce the stored line byte for byte
  rather than recomputing it.

A harness with no package of its own (`fundi`, unclassified) recognises the
envelope and nothing else — it must not be assumed to recognise Claude Code's
reminder, and a fundi node carrying the envelope **is** marked, not sent as
stored.

`Mark` marks such a block `msg.Text.Injected` + `msg.Text.InjectedKind` —
annotations, never stored in the conversation — and `Unwrap` returns its body
for display, wrapper removed. Reading a node for a request, `pkg/llm` replays a
node whose origin names another harness through that harness's `ForeignReplay`,
which drops the blocks that are false under another harness (Claude Code's
model-identity reminder) before the merge; the envelope is true under every
harness and is never dropped. The remaining marked blocks are encoded as they
stand under Anthropic and prefixed with `msg.InjectedTextNote` under the OpenAI
dialects, and no block is ever moved or role-promoted.

A consumer that reads a user message's text must read BOTH lists: after the
split, daemon-injected text lives in `UserMessage.injected` and `content` is
empty, so a reader that looks only at `content` goes silently blind. The one
split is `eventconv.UserMessageFrom`.

A tool the model called through `call_tool` is stored verbatim: the assistant
node keeps `call_tool` and its `{"name": ..., "arguments": ...}` input exactly
as the model wrote it, because the request it answered carried no such tool.
The tool the call NAMES is decided in one place, `calltool.Unwrap`
(`pkg/calltool`), and every display path reads it from there: `eventconv.protoBlock`
for the durable event a history read and a live publish share,
`fundi.MapAssistantMessage` for the framed live message, `fundi.frameBlockOf` for
the stored history frames `agent_view`, `rafiki logs` and `rafiki tail` render
(`fundi.DBToPiFramesMessages`), `ctxbreakdown` for the call and its result, and
`agentloop.InterruptedToolResult` for a resumed turn.
An operator's change of an agent's tools is itself an injected message, of kind
`tools` (`pkg/inject`): its body carries the definitions of the tools added
through `call_tool`, and the breakdown counts those definitions in the tools
section under their server rather than as conversation text.

Claude Code's mid-turn relay is recognised for DISPLAY only and is not a
marking. A message the user sent while a tool was running, which Claude Code
appended to the last text of that tool's result (or returned as a top-level
text block of its own), gets its wrapper stripped by
`claudecode.Harness.SplitRelays` (`pkg/harness/claudecode/relay.go`): a
top-level block becomes the user's own text, and a relay found inside a tool
result is moved out of it into `content` as a text block carrying that result's
index. The stored node keeps it verbatim, in the block it arrived in, and so
does every request path: `pkg/llm` replays the
relayed message exactly as stored, which is why
`TestDeliveryCorpusKeepsTheMidTurnWrapperAndBothIdenticalSends` (`pkg/capture`)
still sees the wrapper. `eventconv.UserMessageFrom` is `SplitRelays`' only
caller. Recognition is deliberately LOOSE, since it only decides how the
cockpit draws the message: the relay is found by its fixed phrase inside a
`<system-reminder>`, and the trailer, the close tag, tag attributes and prose
around it are all optional (text before or after stays where it was). Only a
relay with no words of the user's in it, or a phrase outside any reminder, is
left untouched. Pinned by `TestSplitRelaysRecordedToolResult`,
`TestSplitRelaysTakesTheLastOccurrence`, `TestSplitRelaysToleratesVariantFraming`
and `TestSplitRelaysNearMissesUntouched` (`pkg/harness/claudecode`) and
`TestUserMessageFromSplitsARelayedMidTurnMessage` (`pkg/eventconv`).

## Tool-call times

`conversation_message.tool_times`, decoded as `conv.Node.ToolTimes`
(`map[string]conv.ToolTime`), records when each tool call ran: keyed by
`tool_use_id`, each entry a `started_at` and/or `ended_at` as RFC3339Nano UTC
string (`toolTimeJSON`, `pkg/store/convbackend.go`). A member that is not known
is left out, a call with neither time has no entry, and a message with no
entries stores NULL. It is set on the row holding the `tool_result` blocks and
is outside `path_hash`, exactly like `origin`: identity is unaffected, and a
node an append matches by hash keeps the times already stored.

Two writers fill it, each with the real start and end of the call:

- **fundi**: the agent loop (`pkg/agentloop`) records each tool's start and end
  where it emits `ToolExecutionStart`/`ToolExecutionEnd`, one slot per tool
  goroutine, and persists the result row through
  `llm.Conversation.AppendUserWithToolTimes` (`pkg/llm`). A compaction tail
  copy carries its source node's times.
- **Claude Code**: a row is written when the NEXT API call completes
  (`pkg/capture`'s `planRequest`), long after the call ran, so `cmd/rafikid`'s
  in-memory `toolTimes` registry holds the times until `CaptureStore.WithToolTimes`
  looks a conversation's `tool_result` ids up by its session (the conversation's
  `external_ref`: the child id for a root thread and `childID:threadID` for a
  native subagent branch). The registry is fed from two places:
  - the MCP endpoint (`mcpToolTimeMiddleware`, installed outermost on both the
    MCP face and the per-server gateway) measures a `tools/call`'s arrival to
    its return, keyed by the tool use id Claude Code sends in
    `params._meta["claudecode/toolUseId"]` (a non-empty string of at most 128
    bytes). These are an MCP call's exact times. A native subagent's MCP calls
    arrive with the parent's credential and are recorded under the parent; a
    `<childID>:<threadID>` lookup also searches `<childID>`, taking only
    endpoint-measured entries.
  - `Controller.publishEventWithSource` records `ToolExecutionStart`/`End`
    events. Those are Claude Code's stream times: every call of a message batch
    starts together although MCP calls run one after the other, so they are
    exact only for Claude Code's built-in tools.
  Endpoint-measured times are authoritative: they replace event times, and an
  event never overwrites them. An event end never pairs with an endpoint start
  (it is the batch end, not the call's own); among events the first start and
  first end win. Entries survive a retried commit, and a child's entries are
  dropped when it exits or closes.

`pkg/eventconv` copies the times onto `ToolResultBlock.started_at`/`ended_at`
in the one node conversion, so `GetHistory`, the live `UserMessage`, and a
replayed event reference all carry them. A client must not mix a live time with
a block time: when the result block has both times they replace the live
`startedAt`/`endedAt`, with the duration taken from a live non-zero event
duration when there was one and otherwise from the block's pair; a block
without both times derives nothing.

## claude: the request names its parent

A replaying client sends its whole history every turn. Within the conversation
the parent is **named**, by `diagnostics.previous_message_id` — the Anthropic id
of the response the request follows, which capture stores on the response node as
`provider_message_id`. It is the same field thread routing already uses.

**The earlier replayed history is never compared.** Only the one message at the
attach node's depth is verified, so a client changing how it replays old messages
— cache markers, thinking blocks, cleared tool results — cannot fork anything:
ancestry is our stored ancestry, named by id. No prefix hashing, no lenient
tier, no aliases.

`planAttach` (`pkg/capture/capture.go`) decides where the request hangs, first
match wins:

1. **No `previous_message_id`.** `conversation.clear_pending` set → a root of
   kind `clear` derived from the current head, the flag consumed in the same
   transaction as the root. Else a root of the conversation whose content equals
   `messages[0]` → attach the rest under it (this is how a retried first request,
   including the first request after a `/clear` whose flag the original consumed,
   lands on the root it already created). Else a plain root.
2. **The id resolves to a node of THIS conversation and `messages[depth]` is the
   assistant message that node holds** (`store.SameMessage`): append
   `messages[depth+1:]` under it. A message already stored hashes to the node it
   occupies and is not duplicated; one that differs (the synthetic
   `No response requested.` where a `tool_use` was stored) becomes a sibling.
3. **The id resolves, verification failed, and `messages[0]` reads as a
   compaction summary**: a `compaction_summary` root derived from that node,
   carrying the prior turn's `input_tokens` as the size of the context it
   replaced. Detected by id and shape, and not counted as a fallback.
4. **Otherwise** (unknown id, or a failed verification that is not a compaction):
   the request's whole hash chain is matched against this conversation's stored
   `path_hash` values in one query and the request attaches at the deepest match.
   `fallback_count` + 1, WARN with the reason.
5. **Nothing matches**: a plain root, derived from the named node when there is
   one. `fallback_count` + 1, WARN with the reason.

A parent is always in the same conversation: a hit in another is treated as
unknown, so a thread's founding request (which names nothing) cannot attach to a
sibling thread's tree.

The **response** is appended under the request's head with its `msg_…` id, and
`conversation_turn` records the request head (`request_head_id`) and the
response's ordinal. The same reply twice is the same node (no new row, head still
moves to it); a different reply to the same history is a sibling, not an error.

**Known limit of the fallback.** The hash-chain match hashes from
`RootSeed(RootKindRoot, nil)`, so it only finds histories under a plain root. A
request whose history begins at a compaction or clear root and names no usable id
attaches as a new root. If telemetry shows the fallback is taken often, the next
step is a named, tested lenient tier plus an alias table mapping a drifted hash
to its stored node — neither is part of this cut.

Pinned by `TestCapturedClaudeSessionReplays` (`pkg/capture`), which drives the
committed session in `testdata/claude-capture` (recorded by `make capture-claude`)
and asserts no request falls back and none re-stores history: the resume's
synthetic message is a sibling of the stored `tool_use`, the `/compact`
summarization request is a sibling of the message it extends, and the post-clear
request is a root derived from the head it cut.

## fundi: the parent is given

fundi holds its working history in memory and appends to its end, so it needs no
hash lookup to find the attach point. The mapping (`pkg/llm/conversation.go`,
`pkg/llm/conversation_compact.go`):

| Operation | Tree |
|---|---|
| `Conversation.appendMessage` | one `conv.Handle.Append` with `FromHead` — the ordinal comes from the counter, never `len(history)`; a message re-sent on resume is the same hash, so it is idempotent |
| `Conversation.compact` | ONE `Append`: the summary as a `compaction_summary` root (`DerivedFromHead`) followed by the tail copies under it, `Kind: conv.KindCompactionTail` so every reader that skips tails keeps working |
| a `/clear` | one node as a `clear` root, `DerivedFromHead`; the head moves onto it, so the working path restarts there |
| `Conversation.loadHistory` | `conv.Handle.Working` — walk `parent_id` from `head_id` to a root |
| `Conversation.RetractTailUser` | `conv.Handle.RetractHead`: move the head back to the parent, never a `DELETE`; the retracted prompt stays as an abandoned leaf and the smaller retry is its sibling |
| `Conversation.SeedHistory` | a chain from a plain root; an existing prefix is matched by hash so only the missing suffix is inserted |

The store-less mode used by tests and tools without a database (`llm.WithStore`
unset) runs the same core over `conv.NewMemBackend()`: it has the same tree and
the same views, just no Postgres.

See `docs/reference/fundi-compaction.md` for the policy, the tail rule and the
events.

## The turn descriptor: a pointer into the path, not the request body

`conversation_turn` does not store the request body. It stores a descriptor of
where in the tree that body's content already lives:

- `request_head_id` — the `conversation_message.id` of the last path row the
  request covered. The claude proxy sets it itself, from the head
  `DecomposeRequest` returned; an `llm.Client` turn sets it from its own working
  path. Empty records NULL (an in-memory conversation, whose row ids are
  synthetic).
- `request_trim_from` / `request_trim_to` — the half-open range of path
  positions the request dropped, as indexes into the working path. They are set
  together or not at all, and an inverted range is refused before the row is
  written (`InsertTurnIntent`); both NULL means no trim was recorded.
  `request_trim_from` is where the **anchor message ends**, not a constant 1: a
  merged run of consecutive user rows makes the first wire message cover several
  path rows, so the dropped run starts at the anchor message's end.

The rows a request covered are the working path from its root through
`request_head_id`, minus `[request_trim_from, request_trim_to)`. The exact wire
body is not reproducible from them — the descriptor is best-effort, not a
rebuild: consecutive user rows merge into one message, empty tool names are
rewritten, and cache markers are added.

### Stored request prefixes

`prefix_content` holds the request envelope (the request minus `messages`).
A keyed turn stores its envelope unless an earlier turn in the same conversation
already holds content for that key. A failed or pending intent without content
does not suppress the write. Concurrent calls can store duplicate envelopes.
`pkg/prefixpart.Key` ignores `diagnostics` (including `previous_message_id`)
and Claude Code's `x-anthropic-billing-header:` text block in `system` for
comparison. Both stay in the stored envelope. `prefix_hash` still uses the same
algorithm for continuity and the `ProviderGuard` cache-miss check.

Keyed envelopes are encoded by `prefixpart.Split`: large values and literal
objects bearing the reserved `$part` key become `{"$part":"<hex>"}` references.
The referenced values live in `conversations.prefix_part`, shared across turns
and conversations. Parts are never garbage-collected. Any future removal must
prove no keyed envelope in any conversation still references the part. One
transaction inserts the parts and writes the turn's prefix. To resolve a keyed
turn's envelope, readers select the latest stored content with the same key at
or before that turn, ordered by `(created_at, id)`.
If no match exists, the envelope is unavailable. Keyless turns keep the legacy
lookup of the latest stored envelope at or before the turn. Readers pass the
selected content row's `prefix_key IS NOT NULL` flag to `prefixpart.ExpandPrefix`,
so unkeyed envelopes (including JSON null) are not interpreted as references.

Part addresses hash canonical input to JSONB, not necessarily the JSONB value
read back. JSONB preserves numeric values but can rewrite their spelling, so a
stored value may not hash back to its address. Splitting legacy JSONB during a
backfill can produce duplicate parts under different addresses and can cause
extra envelope storage when keys indicate drift at the backfill boundary.

`rafikid db compact-prefixes` only rewrites complete turns. Keyless turns
without complete status (including pending, error, and unrecognized statuses)
keep their raw content after compaction and `VACUUM FULL`. The starting
inventory (`--dry-run` is read-only) and final inventory count those rows with
stored prefix content and estimate its size using `pg_column_size` without
fetching full TOAST values. SQL NULL means no stored content; JSON null is a
stored value and counts toward both rows and bytes. The byte estimate covers
the stored values, not table, index, or TOAST overhead, and is not a measure
of reclaimable disk space.

## Reading

One walk is the source of every view. `conv.Store` (`pkg/conv/store.go`) opens a
handle on a conversation and `Snapshot` walks `head_id → parent_id`, crossing a
root's `derived_from_id`, through the cache or one `Walk`+`Fetch` on the backend.
The four views over that walk:

- **Transcript** — `conv.Store.Transcript` (or `Snapshot().Transcript()`): the
  head's walk across compaction and clear boundaries, chronological and without
  the `compaction_tail` copies, so a row the head no longer reaches is absent.
  `Controller.dbRecent`/`agent_view`, `rafiki logs` and `rafiki tail` read this.
- **History** — `Snapshot().History()`: the same walk, compaction tails included.
  It is the full tree the head reaches, in chronological order.
- **Working path** — `conv.Handle.Working`: the chain from the head to the
  nearest root, stopping at a compaction or clear boundary. fundi's working set,
  and what anything that renders only the live history needs.
- **Page** — `conv.Store.Page` (or `Snapshot().Page`): one bounded, backward page
  of the transcript, widened so it never splits nodes that share a `created_at`.
  `GetHistory` pages with it.

Two readers stay SQL because they read ROWS, not the tree:

- **Chronological row read** — `store.Messages.LoadSince`, `ORDER BY ordinal`:
  the rows created at or after a timestamp, including branches the working path
  no longer reaches. A capture report reads its turn back with it.
- **Tree check and backfill** — `pkg/store/tree_check.go` and
  `pkg/store/tree_backfill.go` walk the raw rows directly; they are the invariant
  checker and the migration, not a read path.

A full-history reader must skip `kind='compaction_tail'` rows or it shows a
compaction's tail twice: `eventconv.EventsFromNodes`, `pkg/fundi.DBToPiFramesMessages`,
the `pkg/insights` readers, `pkg/recall` (which also skips `compaction_summary`).
`store.Messages.LoadSince` is deliberately NOT filtered by anything else — a
reader that wants the working set asks for it by name.

## Cache

`conv.Store` (`pkg/conv/store.go`) is the node cache in front of a
`conv.Backend`. One store serves the whole daemon: the proxy face, the review
worker and every in-process child share it, so a node one face appended is
cached for the next.

- **The head is cached, ordered by an in-process version, and only `Store.refresh`
  installs it.** `refresh` reads the backend's `State` once per iteration and
  installs it with one compare-and-swap against the entry state the iteration
  began from (the version lives in the same pointer as the position, so two
  installers that loaded the same state cannot both win, and there is no window
  between winning the version and storing the head); a lost swap or a dead entry
  restarts the loop with a fresh read. The identity check and the swap share
  `Store.mu` with the sweep, so a swept entry can never win. The loop is bounded
  (`maxRefreshAttempts`): installing is an optimisation for a non-owner read, so
  after that many lost swaps it answers with the state it last read, uncached.
  A write NEVER publishes its own commit result: after its commit is durable
  `Append`/`RetractHead` refresh (read the backend and install that), so "is my
  commit newer than yours" is never asked; if that refresh fails or loses its
  bound the write still succeeded and the cached head is invalidated instead. A
  read (`Working`, `Snapshot`, and through them `Page`/`Transcript`) on a
  `conv.AsOwner` handle uses the cached head when it is fresh and otherwise
  refreshes, so a warm owner read makes zero backend calls; a read on any other
  handle always refreshes (one `State` call), because the conversation's writer
  may be another process. `Handle.State` stays a backend read because it
  carries `clear_pending`.
- **A cached head lags a commit by at most one `IdleTTL`, measured from the
  install.** A head installed more than `IdleTTL` ago is refreshed on the next
  owner read however busy the entry is (age, not idleness). The stamp is taken
  when the head was installed — after the `State` read that produced it — not
  when the commit became durable, so the bound is one TTL from install. Between
  a commit becoming durable and its writer's refresh, an owner read can still
  serve the previous head; the writer's call has not returned, so that read is
  concurrent with it.
- **The version is in-process only.** It orders this process's observations; it
  is not persisted and not shared, so a restart starts with an empty cache and a
  second daemon's commits are invisible to an owner handle until the cached head
  ages out by the bound above. The deployment is one replica; this is not
  cross-process invalidation.
- **The cache holds nodes.** Decoded messages in a byte-charged LRU shared by the
  whole store; the walk is answered from memory when every node is cached (no
  `Walk`, no `Fetch`).
- **A swept entry is dead for good.** An entry carries the per-conversation
  write mutex, its cached head, its last access and a `dead` flag. The sweep sets
  `dead` and nothing clears it. A writer re-resolves the conversation's entry only
  when it takes the lock, so one holding a swept entry may coexist with a writer
  on its replacement; the commit's compare-and-swap is what refuses the second
  writer, and `refresh` never installs into the dead entry.
- **Provider lookups always ask the backend.** `provider_message_id` is not
  unique — `ConvBackend.ByProviderMessageID` answers the newest ordinal — and the
  cache cannot know which duplicates exist, so `NodeByProviderMessageID` never
  answers from memory, for an owner or a reader. Capture uses the answer as
  `previous_message_id`, so a cached duplicate that happened to be the newest the
  process had seen would be a wrong attachment.
- **Idle TTL.** An entry idle for `IdleTTL` (default five minutes) is swept on the
  next `Open` or `touch`; there are no timers and no goroutines.
- **Budget.** `RAFIKI_CONV_CACHE_BYTES` sets the cache budget in bytes (default
  `268435456` = 256 MiB), charged by stored content bytes; the coldest nodes are
  evicted, and an evicted node is re-fetched through `Walk` + `Fetch`. A value
  that is not a positive integer refuses daemon startup.
  The budget counts stored bytes only; each cached node also keeps its decoded
  message alive, so real heap use is larger. `rafiki_conv_cache_bytes{kind}`
  reports both, and `rafiki_conv_cache_lookups_total` / `_evictions_total` show
  whether the budget fits the working set (see `telemetry.md`, "Subsystem
  metrics").
- **`clear_pending` is never cached.** It is read from the conversation row when
  a request needs it, so a `/clear` a client just sent is visible to the next
  request on any face.

## Forks

While a forked conversation's working path still runs through its source node,
its requests send a routing id shared by every fork of that node on the same
model, wherever a session id reaches the wire: a provider's session header
(OpenRouter's `x-session-id`, `session_header`), the ChatGPT `session-id` header
and the turn state remembered under it, and the Responses `prompt_cache_key`.
Each of those exists for sticky routing to a prompt cache, and such requests
begin with the history the siblings borrow, so sharing the id is what lets them
read one cache (siblings with different system prompts or tools share the route
but not the cached prefix); the ChatGPT backend routes its cache on `session-id`
alone. The id is `fork-` plus the first 32 hex characters of SHA-256(source node
id + NUL + model id), so a failover model routes on its own. Whether the path
runs through the node is re-read with every working set
(`Conversation.loadHistory`), from the durable fork edge, so it survives a
resume, and a compaction or `/clear`, which restarts the path at a fresh root,
returns the fork to its own conversation id, as a non-fork always sends. Batch
requests carry no session id. The id changes what is sent, not whom it is
attributed to: raw request capture records the shared id as it went out, under
the conversation's own id, and the engine's session id is the conversation's
(`routeFork`, `pkg/llm/sender.go`).

A fork is a conversation that **borrows** another's history instead of copying
it. The link is `conversation.fork_from` (migration 0065): one node id, written
once when the conversation is created and never changed. It is the
conversation's **single immutable foreign edge** — the only place a `Backend`
call may leave its own conversation.

- **Legal foreign references are exactly two**: a boundary row's `parent_id`,
  and a root's `derived_from_id`. Each must name the conversation's
  `fork_from` node; any other id outside the conversation is `ErrNotFound` from
  `Walk` and from `Commit` (`checkCommitParents`). No backend walk follows
  `parent_id` anywhere — deliberately, because a backend following a foreign
  parent would make every read a cross-conversation query the cache and the
  lease model do not cover.
- **An empty head means the borrowed segment.** A fork starts with `head_id`
  NULL and reads its source up to `fork_from` until its own first append. No
  placeholder row is written: walking from an empty head IS the borrowed
  segment.
- **Every `Backend` method stays conversation-scoped; only the `pkg/conv` core
  crosses the edge**, segment by segment. `Handle.pathFrom` reads a
  conversation's edge, walks that conversation's segment, and on reaching the
  edge continues in the edge's conversation — looping for a fork of a fork. The
  loop is capped at `maxForkSegments` (64), a guard against an edge chain that
  loops rather than a limit anything legitimate approaches.
- **The edge is cached per entry.** `Store.edgeOf` caches the conversation's
  `State.ForkFromID`/`ForkFromConversationID` on its cache entry — once, since
  `cacheEdge`'s compare-and-swap installs only the first observation, and the
  column is immutable so every observation agrees. A conversation with no edge
  caches an empty one, so the `State` read happens once per entry rather than
  once per walk. A warm owner read of a fork therefore makes no backend call:
  it answers each segment from the cache. The borrowed segment is SHARED by
  every fork, because nodes are cached by `(conversation, node)` — N forks of
  one node hold one copy of the history before it.
- **Ordinals continue across the edge.** A fork's `next_ordinal` is its source
  node's ordinal + 1, so a chronological read (`ORDER BY ordinal`) puts the
  borrowed history before the fork's own rows and a cursor (`m:<ordinal>`) stays
  monotonic across the join.
- **The tree check covers the edge.** `rafikid tree check` reads a
  conversation's `fork_from` row in beside its own rows (`checkAddForkFromRow`),
  because that one declared edge is what a boundary node's slot and a root's
  derived-from seed are computed from; every other foreign parent still counts
  as a bad hash.

### Borrowed history under another harness

A fork may run under a harness other than the one that wrote the history it
borrows — a fundi child forking a claude child's session is the common case.
`pkg/harness` dispatches on `conv.Node.Origin`, and a foreign node is replayed
through that harness's `Replayer`, consulted from `forRequest`
(`pkg/llm/trimrange.go`) before the merge.

`claudecode`'s per-request `Replayer` is stateful: a call it renders as text
renders that call's result as text too.

- Tool names map `Read→read`, `Edit→edit`, `Write→write`, `Glob→Glob`,
  `Grep→Grep`, `Bash→bash`, `mcp__rafiki__<x>→<x>` (the MCP face's Claude-shaped
  `mcp__rafiki__Read|Write|Edit|Bash` take the same lower-case mapping), and only
  when the child has that tool.
- Everything else renders as text, call and result both, wrapped in
  self-describing `<borrowed_tool_call tool="…">` /
  `<borrowed_tool_result tool="…">` blocks that stay in their original roles:
  the call in the assistant message, its result in the user message. A user
  message's real `tool_result` blocks are moved ahead of any text, because the
  Anthropic API refuses a request whose tool_result follows other content; a
  parallel call with one texted and one kept result would otherwise put the
  text first (`resultsFirst`, `TestReplayKeepsToolResultsFirstInAParallelMessage`).

The pair travels together because a `tool_result` whose call became text is
silently dropped by OpenRouter — leaving one behind loses the output with no
error. Borrowed thinking blocks are stripped: a signature replays across Claude
models but is bound to the upstream that minted it, and a fork may route
elsewhere.

Raw-SQL readers stay conversation-local: `pkg/insights` Export/Query/Search and
recall read one conversation's rows and never cross the edge, so a fork's
export or recall window covers only the rows the fork itself wrote.

## Stats

Four denormalised counters on the `conversation` row, updated by the same
statement that reserves ordinals (migration 0059; `fillfactor 85` on the table so
the per-turn update stays HOT, since none of them is indexed):

| Column | Meaning |
|---|---|
| `node_count` | nodes this conversation's appends inserted |
| `fork_count` | appends that created a branch point (a parent that already had a child) |
| `fallback_count` | appends that attached by hash-chain match or as a new root without a usable `previous_message_id` |
| `payload_bytes` | stored content bytes of the inserted nodes |

0059 seeds `node_count`/`payload_bytes`/`fork_count` from the rows that exist
(`fork_count` there counts parents with more than one child, the same quantity by
another route — exact for a two-way fork, and an upper bound beyond it: a
3+-way fork is one seeded fork point against the live counter's one increment
per branch-creating insert, so the two diverge only in that case; all real forks
are two-way). Derived on read, not stored: active length (`head.depth + 1`),
abandoned nodes (`node_count − active length`), branch points. Token and cost
totals stay on `conversation_turn`.

## The backfill (migration 0057's Go step)

`pkg/store/migrate.go` embeds `*.up.sql` only, so the backfill is a version-keyed
Go step (`goSteps[57] = backfillAllConversations`) that runs in 0057's own
transaction, immediately after its SQL: SQL and backfill commit together or not
at all. On a fresh database it finds no rows and is a no-op.

Per conversation, rows in ordinal order, with a map from hash to node:

- ordinal 0, and every row of kind `compaction_summary` or `clear`, starts a
  **root**, seeded as above. A boundary root's `derived_from_id` is the node the
  walk's cursor stood on — the last node it placed, or the node a matched copy
  moved it onto — so for a claude compaction it can be the summarization side
  branch. Lineage, not identity.
- every other row chains under the cursor: `parent_id`, `depth`, `path_hash`,
  `hash_version`.
- **a run of `compaction_tail` rows directly after a summary is a real tail**
  (fundi's compaction): it chains under the summary like any other row.
- **a run of `compaction_tail` rows that does not follow a summary is an
  interim-fork copy** — the pre-tree capture re-stored a replayed request prefix
  and tagged only the copies. The run's j-th copy duplicates the j-th node of the
  path as it stood when the run began, and is matched to it by `store.SameMessage`
  (not by hash: the original may sit under a root whose seed a fresh chain would
  not reproduce). A matched copy keeps `path_hash`/`hash_version`/`parent_id`
  NULL — a recognised duplicate — and the cursor moves onto the node it matched,
  so the divergent row that follows becomes the sibling it always was.
- response rows get `provider_message_id` from the turn that produced them
  (`conversation_turn.response_message_id` joined on `response_ordinal`).
- `conversation.head_id` = the node the walk ended on (a conversation with no
  rows keeps a NULL head); `next_ordinal` = `max(ordinal)+1`, set for every
  conversation by one statement after the walk (see "Cutover procedure" for why
  that statement matters).

Nothing is deleted or renumbered, and re-running the walk over the same rows
assigns the same values (`TestBackfillIsIdempotent`).

**A copy that matches nothing is logged and becomes a node.** A rehearsal must
report zero `UnmatchedCopies`, or the rule is wrong. That count appears ONLY in
the migrate log line (`conversation tree backfill … unmatched_copies=`), so
capture the migrate output: `tree check` cannot reproduce it. Over the
committed fixture
(`pkg/capture/testdata/interim-capture-rows.json`, 100 rows) the report is 43
nodes, 57 interim copies, 0 unmatched, 0 other duplicates
(`TestBackfillSnapshotFixture`), and the tree it builds equals live capture of the
same session node for node (`TestBackfillMatchesTreeCapture`, `pkg/capture`).

**The fixture's row stream is historical, its content is current.** A node's
identity is the canon of its stored bytes, so a fixture whose content drifted
from the codec would compare two message identities and prove nothing: each row
carries the content the live capture path stores for that message today
(`TestWriteInterimCaptureSnapshot`, `-update-interim`). The stream itself —
ordinals, roles, kinds and the interim copies — cannot be regenerated: the
pre-tree writer is gone, and a tree capture re-stores no prefix, so its row
stream is not one a backfill can walk.

**Residual risk of the looser copy rule.** A copy wrongly recognised as a
duplicate is content-different from the node it claims to duplicate, and it keeps
no position of its own — so the tree would be missing a message. The counters
cannot see this: a tree missing a message is still a well-formed tree. The rule
is pinned only by the committed fixture (`TestBackfillSnapshotFixture`,
`pkg/store`), so a rehearsal must also capture the migrate log's
`unmatched_copies=0`.

## `rafikid tree check`

```
rafikid tree check [--db <dsn>]
```

`--db` defaults to `RAFIKI_DB`, then `RAFIKI_TEST_DSN`. It opens the database
directly — no daemon, no socket — and it is a structural health probe, valid at
any time. Output, one field per line:

| Field | Meaning |
|---|---|
| `conversations` | conversations examined |
| `missing_hash` | rows with no tree position that are neither an interim-fork copy nor a duplicate of a summary root |
| `duplicate_rows` | rows whose content already is a `compaction_summary` root of the conversation, so they hold no position (informational) |
| `bad_hash` | nodes whose stored hash is not the hash their position implies — recomputed from the parent's hash or the root seed — plus a root that is not at depth 0 and a parent that is not a row of this conversation |
| `bad_depth` | children whose depth is not their parent's + 1 |
| `missing_head` | conversations with messages but no `head_id` |
| `ordinal_counter_behind` | conversations whose `next_ordinal` is not ahead of their highest ordinal |
| `ordinal_not_increasing` | edges along which `ordinal` does not strictly increase: a child whose ordinal is not greater than its parent's, and a root whose ordinal is not greater than the node it is `derived_from`. Cursors (`after_ordinal`, the web join, `agent_view`'s `m:<ordinal>`) need ordinals to be monotonic along every linear history |
| `provider_id_missing` | **placed** assistant rows (`path_hash` set) whose turn recorded a `response_message_id` for their ordinal but that carry no `provider_message_id`. A row with no tree position is expected and NOT counted: the backfill deliberately leaves an interim-fork copy and a duplicate summary root positionless, and neither ever gets the id. Among placed rows a non-zero value is a real defect — a backfill or writer that lost the id its turn named — so it gates the cutover |

`missing_hash`, `bad_hash`, `bad_depth`, `missing_head`, `ordinal_counter_behind`,
`ordinal_not_increasing` and `provider_id_missing` fail the check;
`duplicate_rows` does not. It exits non-zero when the check fails, so it can gate
a cutover.

**Scope.** Two different conversation lists, and the difference matters.
`bad_hash`, `bad_depth`, `missing_head`, `ordinal_counter_behind`,
`ordinal_not_increasing`, `provider_id_missing`, `missing_hash` and
`duplicate_rows` cover **every conversation with messages**: `bad_hash` walks
every conversation with messages (`checkConversationsWithMessages`), `bad_depth`,
`missing_head`, `ordinal_counter_behind`, `ordinal_not_increasing` and
`provider_id_missing` are single queries over every conversation, and the two
legacy-row counters classify the unplaced rows of every conversation that holds
one (`checkConversationsWithLegacyRows`, `pkg/store/tree_check.go`), so a
conversation with no unplaced row contributes nothing. A tree's shape and its hashes are properties of the tree, however its
storage was written. Pinned by `TestCheckTreeDetectsEachClass`,
`TestCheckTreeDetectsABadHash`, `TestCheckTreeDetectsBadDepthWithoutALegacyHorizon`,
`TestCheckTreeHealthProbeStaysCleanAfterGoLiveWrites` and
`TestCheckTreeAcceptsABackfilledTree` (`pkg/store`).

**What the check cannot see.** Three blind spots to hold alongside a clean run.
The backfill's `unmatched_copies` appears only in the migrate log line
(`conversation tree backfill … unmatched_copies=`), never in this report, so the
migrate output is what a rehearsal has to capture. A `compaction_tail` row with a
NULL `path_hash` is invisible to every count — expected for a recognised
interim-fork copy, but a backfill misclassification leaves no trace. A non-root
row with a NULL `depth` escapes both `bad_depth` (`NULL <> x` is not TRUE) and
`bad_hash` (depth is checked only for roots). No defect here is
one the writers can produce: `conv.Handle.Append` always writes a position and a
depth,
and the only positionless rows the backfill leaves are the copies it recognised.
Each therefore means data edited by hand — which is also why none is repaired.

## Cutover procedure

The cutover is offline, and **rolling back is restoring the backup taken just
before it**. The migration runner applies `*.up.sql` only, so a down path was
never real; designing for a restore instead removes the lazy backfill, the
background sweep, partial-index exemptions for legacy rows, and any period in
which old and new daemons share the data. One daemon writes a database; the
cutover is a restart.

1. `TRUNCATE conversations.raw_http_request` (29 GB; a debugging aid). This is
   what makes the backup and the rehearsal copy cheap.
2. Stop the daemon. `pg_dump -Fc` the database.
3. **Rehearse:** restore the dump into a new database `rafiki_migrate`
   (`rafikid db restore --force --db <new database> <dump>`; a post-`0068` dump
   needs no extension hook, so a target database created from `template0`
   restores it the same way — provided the target has no TimescaleDB tables of
   its own, since `--clean` would have to drop and recreate those and fails on
   `ALTER TABLE ONLY`. If the dump's source still had `timescaledb` installed,
   the archive also carries `CREATE EXTENSION timescaledb`, which needs the
   extension files on that server and a role allowed to create it.)
   Restoring, rather than `CREATE DATABASE … TEMPLATE`, is the point: it proves
   the backup restores. Run `rafikid migrate` against it, then `rafikid tree
   check`, and record the time of each step. Repeat from the dump until clean.
   A dump taken before migration `0068` still holds hypertable definitions and
   the extension's catalog, so it restores only into a server with `timescaledb`
   installed at the same version, and only with the extension's hooks around
   `pg_restore`: `SELECT timescaledb_pre_restore();`, then
   `pg_restore -d <db> --clean --if-exists --single-transaction <dump>` (no
   `--no-owner`: this runs as a superuser, which is what keeps the archive's own
   owners), then `SELECT timescaledb_post_restore();`, with that post call in a
   shell `trap` so it runs even when `pg_restore` fails or is interrupted,
   or `timescaledb.restoring` stays set for every later session on that database.
   The verb does not run them; the full script is in [Deploying rafiki →
   Backups](../guide/deployment.md#backups). Pass `--db` to every `rafikid`
   command: `service.env` sets `RAFIKI_DB` to prod and every invocation loads it.
   Earlier iterations run against a data-only shadow copy instead (schema from our
   own migrations, so the version skew does not apply).
4. Migrate the real database, run `rafikid tree check`, `VACUUM FULL
   conversations.conversation` (repacks the pages `fillfactor 85` only applies to
   new writes), start the new daemon. Keep the dump until the new daemon has run
   for a while.

**The gate is `rafikid tree check` BEFORE the new daemon starts**, and the same
check is the post-go-live health probe: it reports structure only, so it must
exit 0 then too (pinned by
`TestCheckTreeHealthProbeStaysCleanAfterGoLiveWrites`, `pkg/store`, which forks
and compacts a conversation through the real writers).

The pre-start working-set comparison (`--cutover`) was removed with the legacy
`resume_from_ordinal` column (migration 0062). An installation upgrading from a
release before the conversation tree must first upgrade to the last release that
carries migrations 0057-0061 and run the gate there; the structural `rafikid tree
check` remains.

**Rollback** is: stop the daemon, restore the dump from step 2, start the previous
release. Anything captured after the cutover is lost, which is why the dump is
taken with the daemon stopped and the cutover is a short window.

**Measured on the real cutover** (3,583 conversations, 321,165 messages, a remote
database): `rafikid migrate` 1 m 07 s — the backfill line reads
`conversations=3583 nodes=321165 interim_copies=1500 unmatched_copies=0
other_duplicates=2` — then `rafikid tree check` 49 s, exit 0, with `bad_hash 0`,
`missing_hash 0`, `provider_id_missing 0` and `duplicate_rows 2`. Peak RSS of the migrating
process is 61-63 MB — the backfill is bounded per conversation, so its memory
does not track the size of the database. Expect roughly 2 minutes of downtime;
budget the rehearsal's number for the machine it will really run on, because the
same migration took 24 s against a local copy of the same data.

**Ordering: migrate, then start — never start, then migrate.**
`conversation.next_ordinal` is seeded by the backfill step (migration 0057), not
by 0059, and only a pre-tree daemon writing after the migration leaves it stale.
The next tree append then fails loudly on `UNIQUE (conversation_id, ordinal)`
rather than corrupting anything. The one-line repair for a database that broke the
rule is the statement the backfill itself runs:

```sql
UPDATE conversations.conversation SET next_ordinal = coalesce((
  SELECT max(ordinal)+1 FROM conversations.conversation_message
   WHERE conversation_id = conversation.id), 0);
```

**A conversation that predates the tree and was never backfilled fails loudly,
but incidentally.** There is no explicit refusal: `next_ordinal` is still 0
against existing ordinals, so the first append collides on the pre-existing
`UNIQUE (conversation_id, ordinal)` (SQLSTATE 23505) and the write errors. That is
loud and never silent, but it is a by-product of the unique index rather than a
designed check; it catches a conversation captured between the migration and the
backfill, which is possible only by skipping the stop-the-daemon rule. The repair
is the backfill, or the one-line `UPDATE` above, which is the same statement it
runs — never a retry.

## Tests

- `pkg/convtree` — the canon rules (including `TestCanonEscapesHTMLAndLineSeparators`,
  the escaped-bytes pin), the root seed, and `TestGoldenFixtureChains`
  / `TestParityStoredVersusReplayed` over `testdata/claude-capture`.
- `pkg/store` — `TestBackfill*`, `TestCheckTree*`, `TestConvBackend*`,
  `TestStoredResponsesSignatureSurvivesTheTreeRoundTrip`.
- `pkg/conv` — `convtest.RunBackendSuite`, `convtest.RunForkSuite`,
  `TestAppend*`, `TestRetractHead*`,
  `TestPage*`, `TestTranscript*`, `TestWorking*`, `TestTwoClearsAreDistinctRoots`.
- `pkg/capture` — `TestCapturedClaudeSessionReplays`, `TestReplayTwiceAddsNoRows`,
  `TestBackfillMatchesTreeCapture`, `TestARewindAttachesAtTheNamedNode`,
  `TestACompactionSummaryAfterAKnownReplyIsARoot`, `clear_boundary_test.go`.
- `pkg/llm` — `TestCompactionWorkingSetAfterCompaction`,
  `TestCompactionSecondCompactionComposes`, `TestClearRestartsWorkingSet`.
