---
name: web-ui
description: Use when touching web/, pkg/webui, or cmd/rafiki/cmd_web.go — the rafiki web UI, its localhost proxy and auth gate, the browser stream budget, and the transcript history/stream join.
---

# The rafiki web UI (`web/`, `pkg/webui`, `rafiki web`)

The browser client, its localhost proxy and gate, and the transcript join.
Same discipline as CLAUDE.md: rule + where it's enforced, no incident narration.

- **Stack.** Svelte 5 (runes) + Vite + TypeScript, Tailwind v4 + daisyUI,
  Connect-web (`@connectrpc/connect-web`) over the generated TS client
  (`web/src/gen/`, produced by `make web`'s `pnpm run gen` from
  `control.proto`/`event.proto`), Vitest + jsdom for tests, and Observable Plot
  on the Spend screen. Generated `web/src/gen/`, `web/node_modules/` and
  `pkg/webui/dist/*` (except `.gitkeep`) are never committed.
- **The pane snippet contract** (`SplitPanes.svelte`, `Transcript.svelte`).
  SplitPanes renders each pane as `{@render pane.snippet(id)}` — ONE stable
  snippet shared by every pane, never a fresh bound closure per id and never a
  raw value. The render tag wraps the argument as a getter (Svelte 5 snippet
  params are getters), so a per-id closure both changes the function — tearing
  the pane's each-block down on every route change — and passes a raw id where a
  getter is expected. Enforced by `SplitPanes.test.ts`.
- **The gate and the session model.** `rafiki web` binds `127.0.0.1` only
  (`cmd/rafiki/cmd_web.go`); rafikid never serves the UI. Every request —
  static assets included — must carry `Host: 127.0.0.1:<port>` or
  `localhost:<port>`, and every non-GET must carry an exactly matching `Origin`
  (a missing one is refused); a refusal carries `Rafiki-Web-Gate: refused`
  (`pkg/webui/gate.go`). The printed link carries a **single-use** launch code in
  the URL fragment (`#k=<code>`); the browser exchanges it at
  `POST /_rafiki/session` for a per-tab secret kept in `sessionStorage` and sent
  as `X-Rafiki-Web` on every Control and `/_rafiki/*` call. **No cookies**
  (host-scoped, not port-scoped), no `Access-Control-*` header on any response.
  The proxy forwards `/rafiki.v1.Control/*` with no allowlist and no message
  parsing; it strips `Authorization`/`Cookie`/`X-Rafiki-Web`/`Origin`, and the
  bearer + protocol epoch + client API level come from `Upstream.Client` (`bearerTransport`).
  `/rafiki.v1.Login/*` is never proxied.
- **One login trigger.** A Connect `Unauthenticated` on a call WITHOUT the gate
  header (`client.ts` `authInterceptor`) → `needs-login`; a `Rafiki-Web-Gate:
  refused` response → `gate-refused` (the session is gone). Check the Connect
  code, not HTTP 401. `LinkUsedError`/`GateRefusedError`/`NoSessionError` map to
  their own auth states.
- **The login flow.** `BeginLogin` opens a popup at the daemon's OIDC URL → the
  daemon redirects the popup to `#/login-done` at the PINNED callback port
  (`pkg/webui/login.go`, hard-coded `127.0.0.1`) → `LoginDone` signals completion
  over a BroadcastChannel (origin-scoped) → the opener swaps its upstream. A tab
  the user opened at `localhost:<port>` (the gate allows it) never hears
  login-complete — the channel is origin-scoped: the token is saved and the
  upstream swapped, so a reload recovers, but its banner sticks.
- **The connection budget.** Browsers allow ~6 HTTP/1.1 connections per origin.
  Spend it deliberately: **1 rail stream + ≤3 live conversation streams + 1
  questions watch per tab** (`router.transcriptPanes`,
  `MAX_TRANSCRIPT_PANES = 3`; the overflow ids stay in the route and a banner
  says so; `MAX_LIVE_STREAMS` is the total the shell accounts for). A hidden
  pane pauses: it closes its stream and KEEPS its cursor, resuming by replay
  (`TranscriptPane`'s visibility listener). The questions watch is started by
  `App`, not by the route, because the nav link carries the operator-turn
  count on every screen; it pauses while the document is hidden and resnapshots
  on return. A second tab shares the origin's budget; the shell warns
  (`otherTabs`).
- **The questions screen** (`questions.svelte.ts`, `routes/Questions.svelte`).
  `WatchQuestions` sends a snapshot then live changes; the client BUFFERS until
  `snapshot_end` and then REPLACES the view, because a question answered while
  the tab was disconnected is absent from the new snapshot and merging would
  keep its stale copy forever. Every change is applied only when its `seq` is
  higher than the copy held (equal is ignored: a buffered change can also be in
  the snapshot); a final-state change is a `removed_id`. A stream failure
  reconnects with the rail's jittered backoff and resnapshots. The store
  exports `watchState` (`live`/`reconnecting`/`stopped`) and the screen says so
  in a banner, because a queue that stopped updating must never look current.
  The view is the OPEN view: an RPC's final-state response removes the question at once rather
  than waiting for the watch.
- **The question view has no confirmation step** (`routes/Questions.svelte`,
  design §2/§5). The answer form numbers the agent's options `1..n` in its own
  order, shows every `detail` expanded and marks the recommended one with its
  `reason`; the last row is always `0. Other`, whose text IS the answer (sent as
  `AnswerQuestion{text}` with no key) and which is never sendable while blank.
  The agent's key goes on the wire and is never displayed: the draft holds the
  choice BY KEY (`AnswerChoice`, `chooseKey`/`chooseOther`) and the `1..n`
  number is derived from the current revision (`choiceNumber`), so a reordered
  option list moves the selection with its option. A comment belongs to the
  option it was typed for, so choosing another row drops it. The conversation is
  always beside (wide) or under (narrow) the question, built from `events` as
  chat rows (operator one side, asker the other) with edits, answers and
  withdrawals as centred system lines; an answer line names what was answered
  (`Answered: <answer text, else the option label>`, falling back to the key),
  its composer sends on Enter and inserts a newline on Shift+Enter, and a reply
  never closes the question. Dismiss is the operator's label for the
  `WithdrawQuestion` RPC and sits in a secondary menu, which closes when an
  action is taken. Digits `1`-`9` answer the selected question with that option
  and move to the next open operator-turn question in list order, `0` selects
  Other and focuses its textarea, and the walk ends on the list; digits are
  inert while a text field has focus or the secondary menu is open. The
  decisions are pure functions in `questions.svelte.ts`
  (`optionRows`/`initialChoice`/`choiceNumber` for numbering,
  `answerPayload`/`shortcutPayload` for the wire payload, `nextOperatorQuestion`
  for the walk, `threadRows`/`eventRow` for the conversation,
  `mergeStaleDraft`/`staleNotice` for a refusal, `digitShortcut` for the guard),
  pinned by `questions.test.ts` and `Questions.test.ts`.
- **A stale answer or reply is refused, not retried.** A `FailedPrecondition` is
  "the question changed": the current question is re-listed and swapped in, the
  chosen option, comment, Other text and reply draft are all kept
  (`mergeStaleDraft`), the notice names both revisions (`question changed (rev N
  → M)`), and exactly one call was made. Because the choice is held by key, a
  revision that reorders, inserts or removes options keeps the same option
  chosen at whatever number it now sits at; an option the revision DROPPED stays
  chosen and unavailable (`choiceUnavailable`) rather than silently becoming
  whichever option now occupies the old position: Answer is disabled and the
  operator is told to choose again. A reply is never offered for an
  asker-closed question; an answer still is. Answer and reply text are the
  operator's bytes VERBATIM (`answer_text` is stored as written, design §3), so
  `answerPayload` and `sendReply` never trim: `trim()` decides emptiness only,
  and a whitespace-only comment with a chosen key is still sent.
- **The transcript join rules** (`transcript.svelte.ts`, `Conversation`): read
  the child's latest event ordinal from `getChild` → fold `getHistory` →
  `StreamEvents {child, tier ALL}` from cursor `after = latest`. `latest` is
  **-1, never 0**, for a child with no events (0 is a real ordinal). On a
  `getHistory` error, replay from -1. History/stream overlap is trimmed by a
  `(role, content)` fingerprint (`messageKey`/`trimDuplicate`); a durable
  `assistant_message` supersedes the in-flight delta block; a `user_message`
  carrying only tool results routes into its `tool_use` instead of opening a
  turn. `resume()` never streams before the join succeeded (`opened`), and an
  in-flight `open()` (`opening`) blocks a duplicate join. A tool duration is
  `seconds*1000 + nanos/1e6`, and a zero/unset proto duration means "start never
  seen" and renders `-` (`toolDurationMs`).
- **Send-queue rules** (`sendQueue.svelte.ts`): `Send` is not idempotent, so it
  is never auto-retried — a failed entry persists and only a user-triggered
  `resend` re-issues it. Status changes must go through the `$state` entry (the
  reactive proxy), never the raw pushed object, or the UI never sees them. ABORT
  carries no content (an empty composer sends `[]`, not a blank text block).
- **The dev loop.** `pnpm dev` in `web/`, then `rafiki web --dev-assets
  http://localhost:5173` (static requests reverse-proxy to Vite; `--dev-assets`
  is the one way to run without `make web`). Verify with
  `make check check-web` — `make check` is Go-only and can stay green while the
  generated TS client breaks the web build.
- Svelte `bind:value` on `<input type="number">` writes `number | null` — validate that type, never call string methods on it (pinned by AgentsBudgetDialog.test.ts).
