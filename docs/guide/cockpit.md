# The cockpit and web UI

A bubbletea program built into the `rafiki` binary itself, speaking Connect —
no separate build step. It reaches the same daemon every other `rafiki` verb
does (the resolved profile):

```bash
rafiki profile add prod --url https://rafiki.example.net --token "$TOKEN"
rafiki -P prod attach
```

## Entry points

| Command | Opens | Rail subscribes to |
|---|---|---|
| `rafiki create …` | the new child, full width | its subtree, plus itself |
| `rafiki attach <id\|name>` | that child, full width | its subtree, plus itself |
| `rafiki attach`, or bare `rafiki` | the rail, nothing focused | everything you can see |

A session follows its own delegation — spawn implementers and they appear in
the rail because they're in the subtree. The rail is hidden until a second
agent exists; `^R`/`⇥` peek it, and `n` (a rail key) opens the spawn form.
With no children at all there is nothing to peek, so a bare attach, and `^R`
against an empty rail, open the spawn form directly instead. Attaching loads
the full conversation from the database first (`GetHistory`), then follows
the live event stream.

## Watching without the cockpit

`rafiki tail [id|name]` follows events as they happen — `rafiki tail [id]`
is `rafiki logs -f -n 20`. With a child it backfills the child's last 20
history events (`-n` tunes this; `-1` all, `0` none) and follows the live
stream, exiting when the child exits. With no child it streams from every
child you can see (lifecycle events only), starting now and running until
you stop it — a child spawned later appears with no reopening, exactly like
the rail. `--label k=v`/`--has-label k` narrow the fleet-wide stream to
children whose labels match; `--types` narrows to named event types,
`--all-types` widens to every type plus the ephemeral deltas, and `-r` emits
one protojson `Event` per line instead of rendering. A child's default
backfill is its conversation (messages only); a `--types`/`--all-types`
filter naming anything else (`retry`, `error`, `agent_status`, `turn_end`, …)
backfills from the child's durable event log instead, so an exited child's
429s and status changes are there to read:

```
14:32:01  spawn   c_01ABC  impl-auth  parent=c_root
14:32:02  status  c_01ABC  impl-auth  spawning → streaming
14:33:14  turn    c_01ABC  impl-auth  cost=$0.0142 stop=END_TURN (1m12s)
14:33:14  status  c_01ABC  impl-auth  streaming → idle (1m12s)
14:40:02  exit    c_01ABC  impl-auth  code=0 (lifetime 8m01s)
```

Not a TUI — live events plus the bounded backfill, from everything you can
see or one child when named. `rafiki logs <id> -f` is the same stream for
one child with the full history first; `-r` on either emits raw protojson
events.

A SCRIPT child has no conversation, so its backfill reads the durable event
log instead of GetHistory — which is why script output works against a
REMOTE daemon too: the record is in the log, not in any local process. Its
`script_output` events (stdout verbatim, stderr prefixed `stderr| `) and
`script_report` events replay from ordinal 0
and the live stream resumes from there — the same record the cockpit's pane
replays for a script row. A live script child's status is `running` from
spawn to exit — output never moves it — and its `cost_usd` is its subtree's
spend, the fundi and claude children it spawned priced into it.

A TOP-LEVEL agent's recorded `agent_result` arrives as a `script_report` event
of kind `result`: the pane renders it as a `✓ result` block — the verdict as
flush-left prose like an assistant reply, under its own tag row — and when
the client attached after the verdict was recorded, the block is backfilled
from `ChildSummary.result` (the stored copy, since the event is only live on
the log). A parented child's result instead rides its parent's settle
fragment.

## Keys

The agent rail indents the whole row two columns per tree level. Each row reserves
space for the `+` fold marker, so sibling status icons stay aligned.

Two focus targets — the input box and the agent rail — toggled with `⇥`.

**Global**

| Key | Does |
|---|---|
| `⇥` / `⇧⇥` | Toggle between input box and agent rail; reveals it if hidden |
| `^N` / `^PgDn` | Hop to the next agent that needs you |
| `^P` / `^PgUp` | Hop to the previous agent that needs you |
| `^↑` / `^↓` | Hop up/down the rail without changing pane |
| `esc` / `^X` | Abort the running turn |
| `^R` / `^B` | Collapse/restore the agent rail; with one agent, peek it |
| `^S` | Search conversations in place of the rail (see below); `^S` or `esc` returns |
| `^G` | Toggle the help page: every key with a sentence on what it does. `PgUp`/`PgDn`, `home`/`end` scroll it when it does not fit |
| `^O` | Cycle the level of detail: collapsed, then tool arguments in full, then the messages the daemon and the harness injected in full as well (see below) |
| `^Y` | Toggle image thumbnails (Kitty-graphics terminals only) |
| `^T` | Cycle the transcript's timing: periodic dividers and turn durations (default), a time on every message, none (see below) |
| `^Z` | Open the memory tree browser |
| `^Q` | Open the questions your agents have asked you: reply, answer, dismiss, or accept a round's recommendations (see below) |
| `^C`/`^D` | Quit — asks first; the question stays until you answer (the same key or `y` confirms, any other key cancels). Children keep running; reattach any time |

**Input pane**

| Key | Does |
|---|---|
| `⏎` | Send. Against an agent that is mid-turn the message joins the running turn; otherwise it starts one |
| `⌥⏎` | Queue: run this as the next turn once the current one ends, instead of joining it. Needs a terminal that sends Option as Meta (iTerm2: Profiles > Keys > "Left Option key: Esc+"; Terminal.app: "Use Option as Meta key") or speaks the Kitty keyboard protocol; otherwise it arrives as a bare `⏎` and sends. `⌃⏎` also queues, on a terminal that speaks that protocol (or xterm's `modifyOtherKeys`) |
| `⇧⏎` / `^J` | Insert a newline (`⇧⏎` needs a Kitty-keyboard-protocol terminal — Ghostty, Kitty, WezTerm, recent iTerm2/Alacritty; `^J` works everywhere) |
| paste | Over six lines or 800 characters folds to `[pasted #1: 40 lines]`; paste again to insert in full |
| `^U` | Kill the cursor's line; on an empty line, remove the line above, so repeating it unrolls the input |
| `^\` | Clear the whole input, folded pastes included |
| `PgUp`/`PgDn`, `home`/`end` | Scroll the transcript without leaving the input box |
| `↑` / `↓` | Move the cursor; with nowhere to move, scroll the transcript |

The transcript opens on the newest page (normally 128 stored events). At the
oldest line of a page, press `PgUp` again to load the previous page, including
history from before a compaction. At the bottom of an older page, press `PgDn`
again to move toward newer messages, or `End` to return to the newest view.
This also works when reading a conversation from search. Only the current
page is laid out; the client retains a few nearby pages and fetches evicted
pages again if you revisit them.

While you follow a growing live conversation, the client can release old
settled content once it finds where the live transcript overlaps the saved
one. This does not pause the stream or delete anything from history. Older
pages show the stored transcript, not transient live diagnostics. If the
client cannot confirm the overlap, it keeps the live content.

The key picks the mode; nothing is inferred from agent state. `⏎` sends a
`STEER`, and the daemon resolves it — inject into the turn that is running, or
run it as the next turn when none is (`fundi.HandleSteerWithAttachments`). That
is what makes `⏎` mean "send, or steer if busy" with no window in which a stale
status can turn it into a queued message instead. `⌥⏎` sends a `PROMPT`, which
is queueing and nothing else. Neither queue key is portable: `⌥⏎` queues where
the terminal sends Option as Meta or speaks the Kitty keyboard protocol
(otherwise it is a bare `⏎` and sends), and `⌃⏎` needs that protocol. That is
accepted because the distinction only exists for a fundi child mid-turn. `^Q`
is the questions overlay, which is why the queue key moved off it.

The distinction is real for a **fundi** child mid-turn, and only there. A
`claude` child's prompt and steer both encode to the same stdin user message
(`ClaudeProvider.EncodeOutbound`), so the mode makes no difference on that path
— a claude turn cannot be steered with text, and both keys queue. A **script**
child sees the `mode` on the message it pulls from its receive stream, and can
treat the two differently if it wants to.

A line that begins with a registered `/command` is not a message at all: it goes
as a `PROMPT` whichever key was pressed (`slashOverride`), because the daemon
only classifies a command in `PROMPT` mode. Otherwise `⏎` on `/exit` would
deliver the literal text to the model rather than killing the child. `esc` is
unaffected — it still stops the turn.

**Rail pane**

| Key | Does |
|---|---|
| `↑` / `↓` | Move the cursor — the conversation pane previews the highlighted agent, live: once the cursor rests, that agent's own event stream takes over (the previously open one resumes when you come back) |
| `⏎` | Open the selected agent and return to the input box |
| `n` | Open the spawn form for a new agent |
| `x` | Stop the selected agent; on an exited one, close it (its transcript is kept). With subagents it asks first — take them along, take only the subagents, or close only the exited ones — and the question stays until you answer. A second `x` always ends the selected agent alone |
| `X` | Close every exited agent in the daemon, whichever subtree it hangs under. It asks first; transcripts are kept. Protected agents are left alone, and the question and the result count them |
| `l` | Protect the agent from being closed, or clear that. A protected row shows a raised `ᴸ`; it can still be stopped and resumed, and `x` on an exited one says so instead of asking |
| `r` | Resume an exited agent (a live one is left alone) |
| `b` | Set the agent's cost budget and live-agent cap |
| `e` | Edit the agent's executor set, secret set, notify policy, context warning level and routing delta; choose a fundi agent's rafiki tools, MCP servers and skills, a claude agent's rafiki MCP servers, or a claude agent's own Claude Code servers and built-in tools |
| `c` | Show what fills the agent's context: free space, the warning threshold, overhead and conversation groups, an expanded group's items, and the largest blocks of the last request (estimates; `r` reloads, `⏎` expands a group, `t` opens the tool checklist at one of Claude Code's own tool groups) |
| `R` | Rename the agent |
| `f` | Fork the agent into a new conversation that borrows its history |
| `t` | Tag the agent's last completed turn, making that point forkable by name |
| `M` | Switch the agent's model, closing the old conversation and keeping the name |
| `a` | Mark the selected agent and every subagent under it as read, clearing their attention badges without opening them |
| `A` | Mark every agent as read |
| `s` | Open the secret definitions: add a definition, edit one, write a field's value (masked, and never shown again) or delete one. Values are never displayed |
| `p` | Open the presets: make, edit, duplicate or delete one (see below) |
| `esc` | Back to the input box, leaving focus where it was |

The **`e` settings modal** edits the child's settings: executors (a comma list
of machine names or ids, or `all`), secrets (a comma list of patterns, or
`none`), notify (`all` or `result`), context warning (`default` for the adaptive
default, or a fraction of the model window from 0.3 to 0.9), a routing delta
and the provider key selection (`provider/name` pairs; blank leaves it as
stored). Only rows
you changed are sent: a blank executors or secrets row means unchanged, while
`none` in secrets clears the set to present-empty; the routing row adds or
overrides a spec key and offers no clear (the stored spec is shown above it as
a hint). `⇥` completes the executor and secret rows, `↑`/`↓` moves between
rows, `⏎` saves and `esc` cancels. The edit is operator-only (a child
credential is refused), and the same command is `rafiki settings` from the
CLI (`--executors`, `--secrets`, `--notify`, `--context-warning`). A live
agent receives an `executor` notice when its executor or secret set actually
changed: `EXECUTOR SET CHANGED` names the added, removed and resulting
executors, and `SECRET SET CHANGED` names only the patterns, never a value.
Removing an executor stops no job already running there. A notify or context
warning change sends no notice, and an exited agent's edit applies when it
resumes. The modal sends `SetSettings` for the settings rows and `SetRouting` for the
routing delta as two RPCs: if routing fails while the settings landed, the
modal stays open, says what landed and what failed, and a retry sends only what
failed. On
success it closes and patches the rail row from the response's stored values;
the 15-second reseed heals any drift.

For a **claude** agent the settings modal also shows one **Claude's own tools**
row: a summary of both stored lists (`all`, `none`, or for example
`claude_docs, linear (4 tools); built-in: 4 tools`). An empty list while the
other is not empty is spelled out (`no Claude servers`, `no built-in tools`),
so `none` always means both are empty. `⏎` opens the **tool
checklist** at its top, a modal that lists what Claude Code has on the machine
the child runs on: each of its own MCP servers with `[x]`, `[ ]` or `[-]`, a
`4/181 tools` count and a size estimate, then `Built-in tools`. A server with
no tools shows its status and can still be chosen. `space` switches a row,
`⏎`/`→` opens a server, `←` closes it, `/` filters by name, `r` lists again,
`a`/`n` choose all or none of the current section, and `ctrl+s` saves after
confirming that Claude restarts when the turn ends and reads the conversation
again at full price; `esc` closes without saving. A selected name the listing
does not have stays as a `not here` row, so saving never drops it. The same
checklist opens from `t` on one of Claude Code's own tool groups in the context
view.

For a **fundi** agent the settings modal has a **Tools** row, and for a
**claude** agent a **Rafiki MCP servers** row beside its **Claude's own tools**
row. `⏎` on either opens the **agent tool checklist**, the same modal as the
Claude tool checklist with the same keys, three box states, sizes, filter,
refresh, section switch and total. It lists `MCP servers`, `Built-in tools` and
`Skills` for a fundi agent; a claude agent reaches rafiki's servers through the
gateway, so its checklist has the `MCP servers` section alone. A server with no
known tool list shows `size not known` and can be chosen whole; `r` lists again
and shows why a server could not be listed. `ctrl+s` sends only the sections
that changed, after a confirmation: a fundi edit reads `Applies when this turn
ends. Removed tools use context until the next compaction.`, while a claude
edit reads `Claude restarts when this turn ends and reads the conversation
again at full price.` A chosen name the listing does not have stays as a `not
here` row; a stored pattern such as `lin*` is shown by the servers and tools it
matches and is sent unchanged while its section is untouched. Warnings the
daemon returns are shown in the notice, as for the other settings.

The **spawn form** (`n`) has the same row for a claude agent, under the same
condition as **workspace tools**. It takes no text: it shows what an agent
with the form's current values would get, as the daemon answered it
(`Default: claude_docs, 4 built-in`, `Preset: linear, all built-in`, or the
operator's own choice with no prefix), and `⏎` or `space` opens the tool
checklist for the machine and directory a spawn would use, with what the agent
would get already ticked. The title names that machine (`this machine` when
the daemon hosts it). `ctrl+s` there keeps the choice in the form and returns
to it: no agent exists yet, so nothing is saved, nothing restarts and there is
no confirmation. The choice is compared with what the daemon would give for
the form's values without it: a list returned to that choice is dropped, so
the row reads `Default:` or `Preset:` again and the spawn sends nothing, and
only a list that differs rides the spawn's `claude_mcp_servers`/`claude_tools`
and outranks a preset. An unchanged checklist sends neither list. `d` goes
back to the daemon's choice; `esc` discards what was changed. A changed preset,
executor or cwd keeps a choice while the kind is claude and that still differs
from the new choice, and names the new machine's listing lacks show as
`not here`, as they do for an agent. A clone or switch form starts from the
source's stored lists (which its fork carries), so `d` there goes back to those
stored lists; a change kept on a claude-to-claude switch form is refused at
submit, because an in-place model restart keeps the child's stored selection
(change tools from the agent's settings instead). A failed answer is retried on
the next change, on `ctrl+s` and when the checklist opens; a checklist opened
before the answer arrives, or after it failed, starts from the listing's chosen
lists for any list the operator has not chosen rather than from everything. On
an older daemon the row reads `needs a newer daemon` and does not open.

Siblings under one parent are ordered by state, then by name: working agents
first, then one waiting on you, then one whose last turn failed, then one parked
on something rafiki handles (a job, a schedule, its children, queued events),
then idle ones — and exited/killed rows last. A busy coordinator's rail
therefore shows what is live at the top instead of scattering it alphabetically
among the dead. A child row moves the moment its state changes; the cursor
follows the agent, not the row number.

The **top level** is the exception: it is always sorted by name, so an agent
starting or finishing a turn never moves the row your cursor is resting on.

The rail mirrors `rafiki list`, so it also follows changes made elsewhere: a
child closed by another cockpit, by `rafiki forget`, or by the daemon's own
grace reaper disappears from it. The daemon publishes a `ChildClosed` event for
that, and the rail answers it by re-listing rather than patching the one row — a
close cascades, and `ListChildren` is what membership means. A fifteen-second
re-list runs as a backstop, so against a daemon older than that event a row can
linger up to that long. A row that merely *exited* stays until you close it —
`x` on that row, or `X` for every exited row in the daemon.

## Presets

`p` on the rail lists the presets: yours first, by name, then the worker seats
(a name with a colon) under their group. Each row shows the name, the kind,
the model and the description. `↑`/`↓` move, `/` filters by name or model (`esc`
clears the filter first and closes the pane second), `r` reloads, `⏎` or `e`
edits the highlighted preset, `n` makes a new one, `D` duplicates it (the form
opens as a new preset with an empty name and everything else copied), and `d`
deletes it after a `y/n` in the header. A seat's question says that agents which
dispatch workers to that seat will be refused.

The form edits one preset, one row per field: name (fixed while editing), a
description, the kind (`fundi`, `claude`, `script`), the model (`ctrl+f` picks
one from the catalog for the kind, and a new model clears the provider), the
provider, thinking (fundi), workspace tools (claude), Claude's own tools and
its "list tools in" directory (claude), instruction files (fundi), the
executor rule (a label selector such as `os=linux`), a USD budget (blank is
unset, `0` is no limit), the subagent level and live-subagent caps, the secret
set, the tools, skills and MCP servers allowlists, the provider key selection,
the system prompt (fundi), extra instructions (every kind), labels and pins.
Changing the kind hides the rows that kind does not take, and the save clears
them; changing it back before saving keeps them. `↑`/`↓` and `⇥` walk the rows,
`←`/`→` change a choice row, `ctrl+s` saves, `esc` closes and asks `discard the
changes? y/n` when something was edited.

A list row has three states: blank is unset (the kind's default decides), the
word `none` is an explicit empty list, and a comma list is exactly those names.
The footer names what blank means for the row you are on. The provider keys row
works the same way (`provider/name` pairs, `none` for none). A list an operator
did not touch is sent back as it came, even when a name in it is one this
machine does not know.

A claude preset's **Claude's own tools** row takes no text: it reads `default`
when neither list is set, and otherwise both parts with an unset part reading
`default servers` or `default built-in` (for example
`claude_docs, default built-in`). `⏎` or `space` opens the tool checklist for
a planned claude agent in the directory of the **list tools in** row below it
(prefilled with the cockpit's working directory; it is not part of the preset)
with the preset's executor rule and workspace tools rows, never the preset's
name. The checklist is titled `preset X` and names the machine from the
daemon's answer, with no restart line and no confirmation. It starts from the
preset's stored list and, for an unset list, from the daemon's default, ticked.
`ctrl+s` keeps a list only when that list changed in the pane, compared with
what the pane started from and not with the daemon's default: a changed list is
kept also when it equals the default, an untouched list stays what it was
(unset stays unset, and stored names stay byte for byte, also names this
machine lacks), `d` makes both lists unset, and an explicit none is a present
empty list. On an older daemon that cannot plan the list the row reads `needs a
newer daemon`, does not open, and the stored lists are kept.

The **system prompt** (fundi) and **extra instructions** (every kind) rows show
the text's first line and its number of lines, or `not set`. `⏎` opens
`$VISUAL`, `$EDITOR` or `vi` on the text in a private file.

The **labels** row shows how many labels are set; `⏎` opens the editor on one
`name=value` per line. A line without `=`, an empty name and a name that
appears twice are refused. A stored label whose name or value contains a
newline cannot be shown in this form: opening refuses and says to edit it with
`rafiki preset get` and `rafiki preset put`. The **pins** row shows how many
pins are set; `⏎` opens the editor on a plain text form: blocks separated by a
line `---`, each
block starting with `why: <reason>` and then either `memory: <path>` alone or
the text to pin, with `#` comment lines on top of the file ignored (a `#` line
inside a block is part of the pinned text). A pinned text that contains a line
`---`, a one-line text starting with `memory:`, or a `why` containing a
newline cannot be shown in this form: opening refuses and says to edit it with
`rafiki preset get` and `rafiki preset put`. An editor that ends with an error
changes nothing and says so, and a closed form drops the editor's answer; a
file closed without a change leaves the field exactly as it was. A refused
labels or pins text is kept in the row with its error, `⏎` opens it again, and
a save is refused until it parses.

A save applies to the NEXT agent, never to a running one: the daemon resolves a
preset once, when an agent is spawned, and the cockpit says so when it
confirms. Before writing, the cockpit reads the live preset and refuses three
cases: a new preset whose name is already taken (`There is already a preset
named X.`), an edit whose live version is not the one the form opened with
(`This preset was changed somewhere else. Close it and open it again.`), and an
edit of a preset that has been deleted since (`This preset was deleted.
Duplicate it to keep your changes.`, after which `D` turns the form into a new
preset under a name you choose). Nothing is written in any of those cases, and
any other failure leaves the form open with everything typed.

Two limits:

- Two saves of the same preset at the same moment can both succeed. `PutPreset`
  takes no expected version, so the read above narrows the window rather than
  closing it; the older row stays in the preset's history.
- When a stored pin contains a known secret value, the daemon omits the WHOLE
  pin list from a preset read and does not say so. A save from a client that
  never saw those pins therefore stores none of them. The app has the same
  limit.

## Searching conversations

`^S` swaps the rail column for a conversation search over every conversation you
may see — open, exited and closed alike, whatever kind of agent produced it. It
is a separate list with its own cursor: `^S`, `esc` or `^R` closes it and the
agent rail is back exactly as you left it.

- **Type** to filter by content (a BM25 match over the conversation's text);
  with no query it lists recent conversations. Typing is debounced, so one
  request goes out per pause rather than per keystroke. `backspace` edits.
  Search opens outside typing mode, so plain letters are row verbs; `/`
  starts typing, where every printable key is query text. `esc` stops typing
  (with nothing typed it leaves search instead).
- **`f`** (outside typing mode) forks the conversation under the cursor: the
  create form opens with that conversation's agent as the fork source and its
  model prefilled, and search closes, keeping its results for the next `^S`.
  Closed and exited agents fork the same as live ones. A conversation no agent
  links to cannot be forked and says so.
- **`⇥`** cycles the sort (recent, created, relevance); `⇧⇥` leaves for the input.
- **`↑`/`↓`, `PgUp`/`PgDn`, `home`/`end`** move the cursor; the transcript pane
  shows the conversation under it, read-only.
- **`→`/`←`** open or fold a row's child conversations (subagents nest under
  the conversation that spawned them); a row with children shows `(n)` and
  a `+`/`-` fold mark. Closed rows are dimmed and every row shows its age.
- **`⏎`** on a row with children expands it first and never commits from that
  press; on a childless row it switches to the conversation — an open agent is
  hopped to, an exited one is resumed and then hopped to. A second `⏎` on an
  expanded row commits it. Committing leaves search.

The attention-hop keys do nothing while search is up, since the pane is showing
a conversation rather than the agent under the agent rail's cursor. The wire
side is `ListConversations` in the [control protocol](../reference/control-protocol.md#browsing-conversations-listconversations).

## Browsing memories

Press `^Z` to open your profile's memory tree. The left column lists dotted
paths and their subtree counts. The right column shows path details or the
selected memory's metadata and outline. Open a memory to read its full body
without updating its last-read time. A truncated legacy preview is labeled
as such and shows the full byte size. The browser requires a user owner. With
a token-less local profile it refuses to open; use `rafiki tasks` for unowned
ledgers. Body edits, expiry edits, and new drafts use `PutMemoryGuarded`.
If the daemon lacks that route, the browser retains the
draft and asks you to upgrade, without trying the legacy write route.

| Key | Action |
|---|---|
| `↑` / `↓`, `k` / `j` | Move the tree cursor |
| `Enter`, `→`, `l` | Expand a path or open a memory |
| `←`, `h` | Fold a path or go to its parent |
| `PgUp` / `PgDn`, `Home` / `End` | Scroll the details |
| `e`, `n` | Reopen a retained draft or edit the selected memory; name a new memory under the selected path |
| `u` | Set a selected memory's expiry using an RFC3339 timestamp with a time zone; submit blank to clear |
| `w` | From opened memory details, read the last writer's transcript; Esc returns to the memory |
| `q` | Ask to discard a retained draft |
| `m`, `v` | Move the selected memory to a full dotted path, or verify it |
| `d` | Delete the selected memory by ID: asks first; `d` or `y` confirms, any other key cancels |
| `D` | Ask to delete the selected path's entire subtree, including hidden rows |
| `Space`, `X` | Mark or unmark a memory; ask to delete all marked memories in one request |
| `f`, `/` | Cycle the memory filter; enter a case-insensitive path substring (empty clears it) |
| `F` | Apply a metadata JSON object to the selected subtree, or submit blank to clear |
| `A`, `T` | Add a root task at the selected scope, or type the path of a project ledger (even when no row exists) |
| `P` | Open the pending-instruction reviewer |
| `B` | Preview the daemon’s rendered memory and byte budgets |
| `I` | Replace project directory and remote mappings |
| `S` | Browse trash and restore memories |
| `M`, `U` | Preview a subtree move, or reverse this cockpit session’s last completed tree move |
| `r`, `^L` | Refresh the snapshot and pending badge, or redraw the screen |
| `Esc`, `^Z`, `^C` / `^D` | Close the browser (Esc cancels an open prompt) |

**Pending review.** The badge is read from the named owner’s pending list.
Proposals do not broadcast a tree event; press `r` to check for new changes
(or open `P`). A `+` after the count means more pages: move down at the end to
fetch one. The cursor row is drawn with the same reverse-video highlight as
the tree rail. Select a row and press Enter to read its live-versus-proposed
diff. A proposed deletion strikes out the live text; identical bytes still need
an explicit decision. The diff and render preview escape abnormal characters —
`⟨CR⟩`, escape bytes, invalid UTF-8 and invisible Unicode formatting — while an
ordinary line feed is a normal line break and an ordinary tab is a space, and
neither counts toward the warning. The
cockpit checks both bodies against the listed SHA-256 digests before offering
a decision. Press `a` to approve or `x` to reject, then `y` to confirm.
A stale decision refreshes the list without retrying: reopen the diff before
choosing again. If the outcome is unknown, the decision may have applied. The
cockpit refreshes both the pending list and live tree without retrying;
check them before deciding again. A save blocked by an existing proposal keeps your
draft; use `P` to resolve the proposal and `e` to reopen the draft.

**Render preview.** `B` shows the daemon’s rendered text, byte budgets,
matching evidence, omissions and entry sizes. `/` selects a local checkout,
`m` sets the machine name used to match directory mappings, `c` cycles
interactive, child and child-without-tools profiles, and `t` sets an explicit
subset for the child profile. `p` switches between published text and an
authorized prospective approval preview. The cockpit verifies advanced renderer
support before requesting prospective text, a child profile, or a machine-specific
mapping. Without acknowledgment it shows no preview for that mode; published
interactive preview still works without those options.
Prospective text stays in the browser;
it is not copied to the input prompt or included in running or resumed agents.
Use a fresh session for corrected memory. Byte counts come from the daemon,
not from the wrapped terminal display.

**Project identity.** Select a project subtree or type its slug after pressing
`I`. Edit the `dirs` and `remotes` JSON arrays, then press `Ctrl+S`. Supply
both arrays, using `[]` to clear one. The daemon validates and replaces both
arrays, rather than merging them. This is last-writer-wins: a save can
overwrite a concurrent edit made since opening the editor. Reopen to check
the current mappings before replacing them. Directories use
`machine:/absolute/path` or `*:/absolute/path`; remotes accept URLs,
SCP-style remotes or canonical keys such as `org/repo`.

**Trash and tree moves.** Trash omits legacy unstamped deletions, which cannot
be restored. In `S`, Enter opens the selected row’s delete
batch; move down at the end for another page. `s` restores one row, `R`
restores the batch (Space marks a subset inside it), and `a` restores the
selected row at a different full dotted path. Confirm with `y`. A conflict leaves
the batch unchanged; choose another destination or a smaller selection. The
cockpit reloads trash after a restore and does not offer cached targets if
that refresh fails. In-place restore keeps the memory ID; restore-as may use
a new live ID, leaving the original tombstone for audit only. A move’s source
tombstone is not an undo while its destination is live.

Select a path and press `M` to enter a new subtree destination. Review the
partial, unverified client estimate: unloaded rows, including task-only
ledgers, may be missing, and counts may be stale. It is not a daemon dry-run.
Press `e` to explicitly use the estimate as the expected count, then `y` to
confirm. The daemon checks the count and conflicts atomically; a mismatch
changes nothing and is not retried. If the outcome is unknown, the cockpit
refreshes the tree without retrying and clears any previous inverse receipt.
Check both paths before taking further action. `U` previews a reverse move
from a confirmed receipt in this cockpit session, not current counts. The
reverse refuses diverged trees. Before confirmation the cockpit warns that
agents using the old project slug can recreate it and split the ledgers; it
cannot tell whether any actually do. Inspect the daemon’s advisory after
commit.

A refused or unavailable privileged view is not an empty list.

**All** starts with the owner root. Opening the browser or expanding an
unloaded path fetches one page of up to 200 immediate child nodes in path
order. A node can hold a memory and also have children; opening the memory
fetches its body separately. Folded levels keep pages already
loaded. Moving the cursor within ten visible rows of the last loaded row at
its own level fetches one more page if one is available. A navigation key at
the edge can qualify too. Other levels do not advance, and a page arriving
never fetches the next one. There is no load-more row. If a page fails, loaded
rows remain and the root header or owning path stays marked incomplete. Press
`r` in All to start again from a fresh root page.

The time modes query the selected path's entire subtree, including folded
descendants: **expired** (at or past the validity deadline), **unverified**
(last verified, or last updated if never verified, more than 30 days ago), and
**unread** (never read or more than 90 days ago). Open a path to change scope;
moving the cursor or opening a matching memory does not change scope. Move
near the end of the shown matches to fetch the next page. Each page uses the
same time cutoff. Each qualifying navigation key fetches at most one page.
Press `r` in a time mode to restart the selected subtree query. The `/` path substring narrows already loaded paths and keeps their
ancestors for navigation; clear it to browse unlisted branches. It does not
limit which descendants the server checks for the time filter. If there is
no selected path, `n` asks for a full dotted path.

`F` queries metadata containment on the server, e.g. `{"tag":"prune"}`. It
combines with the time filter, covers folded descendants, and uses the same
movement-based paging. `Space` and `X` prune only marked rows in the current
filtered results. An unacknowledged, failed, or pending page blocks pruning;
older daemons may ignore the filters and cannot be used for filtered pruning.
`D` is disabled with a metadata predicate because it deletes an entire subtree,
not just matches.

Paths also show their subtree task count, even when they contain no memories.
In All mode, expand an exact ledger to see its status counts, up to 200 marked
frontier shortcuts (`*`) and the numeric task tree. Completed and dropped
branches are hidden by default; `a` toggles them. Task pages contain up to 200
rows and use
those same movement and edge rules, without a load-more row. A selected task
shows its handle, name, status, assignee, blockers, metadata and a non-stamping
outline of memories under `<scope>.tasks.<handle>`.

| Task key | Action |
|---|---|
| `e` | Edit the selected task's content; Enter inserts a newline, `Ctrl+S` saves, Esc cancels. If the editor cannot preserve the original text, it leaves the task unchanged. |
| `s` | Cycle pending, in progress, blocked, completed and failed |
| `N`, `b` | Set the task name or replace its space-separated blocker refs |
| `c` | Ask to release the claim, naming the displayed assignee |
| `x` | Drop the task and its eligible descendants; a reason is required |
| `+` | Add a child of the selected task |

`A` creates a root task, not a child, even when a task is selected. Use it on
an existing path to create the first task there or to add another root. `T`
always asks for the ledger path first, then the root task content.

While the browser is open it watches for memory and task changes. A 250 ms
pause coalesces a burst into refreshes of the affected open levels. During
continuous writes, the browser starts a refresh after at most one second of
debouncing. A refreshed level starts at page one; move toward the end to
recover later pages. Watch errors show one notice per outage and retry from one
second up to 30 seconds.
Closing the browser cancels the watch and any pending retry. Use a user-token
profile for owner-bound ledgers, including ledger edits.

A move applies only to the row selected when `m` opened the prompt. If that
row has been replaced, refresh and select the intended source again.

The editor is `$VISUAL`, then `$EDITOR`, then `vi`. Adding just one final
newline is treated as no change. The cockpit edits a private temporary file;
your editor may leave swap, backup, or undo files outside that directory. Use
an editor configuration that disables those copies for sensitive memories.

Body and expiry drafts are saved against both the row ID and the version read
when you began. If the memory changed or was replaced, choose `o` to overwrite
against the freshly read row and version, `r` to explicitly discard the draft and show the
fresh row, or `e` to edit your draft again against that version. `Esc` dismisses
the conflict without discarding the draft. If saving fails, or the editor
exits with an error after writing the file, `e` reopens the retained draft.
Use `q` then `y` to discard it without saving. An expiry-only draft preserves
body and metadata, including when you explicitly apply it to a fresh row.

The last writer opens read-only via the stored conversation ID when available,
including closed history. A child-only attribution uses that child's authorized
history. Missing or inaccessible history shows a notice.

You can close the browser while it is busy without canceling an in-flight
operation. Drafts survive closing and reopening the browser in the same
cockpit. `^C` and `^D` close the browser rather than quitting. Save or discard a
pending draft before quitting the cockpit. If the terminal program returns
unexpectedly, the CLI reports the path to a private recovery copy of the
retained draft. Recover it manually and remove the file when finished.

Only `y` confirms a bulk delete; any other key cancels. With no active time or
metadata filter, a marked deletion also includes folded or path-hidden rows,
and the prompt counts how many are not shown. Subtree deletion takes the selected path row's server-supplied count
for the entire subtree, not just loaded or filtered matches. The owner root
is not deletable. If the count changed, nothing is deleted. The browser shows the
current count and waits for a new `y`, even if the new count is zero. The count
is not a snapshot of which memories are in the subtree.

## Answering questions

Press `^Q` to open the questions an agent has asked you. The left column lists
the open ones grouped by asker, oldest first, each marked `operator`, `asker`
or `asker closed`, and the right column previews the selected question with its
thread. A group whose ledger names a child (`child.<id>`) is headed by that
agent's place in the tree (`Sentinel/reviewer/worker`), never by the id: an id
is not something the cockpit can look up. A ledger that is already a name
(`projects.rafiki`) is shown as it stands. The status line carries a count of
the questions that are yours to answer, and hides at zero. With nothing open,
`^Q` says so on the status line and opens nothing; the overlay also closes
itself once the last open question is answered, dismissed or settled elsewhere
(the answered history, if you opened it, stays up until you leave it).

`⏎` opens the question view: the record full width, with the title, the body
rendered as markdown, the options numbered in the agent's order with every
detail shown, the recommendation marked and the asker's reason beneath it, and
the thread below as chat lines (`you ›`, `agent ›`, and system lines for edits,
withdrawals and the answer). A `▸` cursor sits on the option list and starts on
the recommended option. The last row, always numbered `0`, is **Other**: its
text is required and is the answer itself, sent with no option key.

Nothing is confirmed. `⏎` on an option answers with it at once, `c` opens a
one-line comment for that option and its `⏎` answers with the option and the
comment, `0` (or `⏎` on Other) opens the Other text, and `1`-`9` answer by
number. After an answer the next open question waiting on you opens, and the
list returns when there is none. `D` dismisses the question (the RPC is still
`WithdrawQuestion`). `A` accepts the recommended option for every open
operator-turn question in the selected question's group that has one, and
sends exactly that frozen list. `r` opens the reply composer, whose `⏎` sends a
reply and keeps the question view open; `⇧⏎` is the same where the terminal
speaks the Kitty keyboard protocol. Digits and letters go to an open input,
never to a shortcut.

The record you see is always the latest one the daemon pushed. An answer binds
to the revision you opened it on, so a change that lands while you are typing
is applied to the view and never to the payload. If the daemon refuses the
answer because the question changed, the cursor's option, the comment, the
Other text and the reply text are all kept and the overlay says
`question changed (rev N → M)`. Nothing is retried for you.

The feed reconnects with backoff when the connection drops, and replaces what
it holds with a fresh snapshot. A refusal a retry cannot fix (a bad credential,
or a daemon too old to serve the stream) stops it instead, and the overlay says
the questions are unavailable.

| Key | Action |
|---|---|
| `j` / `k`, `↑` / `↓` | Move the list selection, or the option cursor in the question view |
| `⏎` | Open the question view from the list; on an option, answer with it; on Other, open its text |
| `1`-`9` | Answer with that option, from the list or the question view |
| `0` | Open the Other text (required; its text is the answer) |
| `c` | Open a one-line comment for the cursor's option; its `⏎` answers with option and comment |
| `r`, `⇧⏎` | Reply. `⏎` sends and keeps the question view open, `esc` cancels and keeps the draft. Not offered when the asker has closed: a reply would be delivered to nobody |
| `A` | Accept the recommended option for every open operator-turn question in the selected question's group that has one |
| `D` | Dismiss the question (sent as `WithdrawQuestion`) |
| `h` | Toggle the answered history (`ListQuestions state=answered`), which pages as you reach the bottom |
| `PgUp` / `PgDn`, `home` / `end` | Scroll the question view |
| `esc` | Back out one level: input, then the question view, then the list; from the list it closes the overlay |

A model switch closes the source child, so the create form asks first when that
child still has open questions: answering them afterwards is possible, but
nothing you send reaches a closed asker.

## Secret definitions

`s` on the rail opens the definitions pane: one row per definition, with
`NAME`, `SOURCE`, `FIELDS` (as `key=ENV`, a trailing `!` marking a value that is
not scrubbed), `VALUES SET` (the field keys that hold a sealed value) and
`DESCRIPTION`. A value is never displayed anywhere in the cockpit, because no
RPC returns one: the pane writes, and the daemon seals.

| Key | Does |
|---|---|
| `↑` / `↓`, `k` / `j` | Move the cursor |
| `a` | Add a definition |
| `e` | Edit the selected definition; the name is fixed, since renaming would leave the old row behind |
| `v` | Write one field's value: the input is masked and is emptied the moment the write is issued, and `↑`/`↓` picks the field (`set` or `not set` beside each) |
| `d` | Delete the selected definition: the header asks `delete <name>? y/n`, and only `y` acts |
| `r` | Re-list |
| `esc`, `q` | Close the pane |

The add/edit form edits the name, the description (the row says `shown to
agents; not secret`), the source, and the field mapping as comma-separated
`key=ENV` pairs. `⏎` saves, `⇥` and `⇧⇥` move between rows, `←`/`→` cycles the
source, and `esc` cancels. The Vault rows appear only for that source, and a
Vault definition is not resolvable yet: the daemon refuses a call that names one.

The cursor stays on the same definition after a write, because values are set
one field at a time and a jump back to the top row would make a two-field secret
a hunt.

## Reading the transcript

Follows new output at the bottom, holds position when scrolled back; sending
returns you to the bottom. A bottom-right readout (`↓ 1840/2272 81%`) shows
position. Three weights make it scannable: solid `▌` gutter for the agent's
own prose, dotted `┊` for thinking, none for tool calls — which show their
argument (`⚒ bash go test ./...`) and truncate output from the *end* (where
the error usually is). No mouse support, deliberately — capturing it would
take away your terminal's own select-and-copy.

A solid `▌` bar marks the messages nothing human typed: the agent's own
harness's reminders (a heartbeat nudge, an environment update, a file-changed
notice) and the messages rafiki's daemon injects. It is the user message's bar
in a dark grey rather than the user's cyan — the shape says "something was said
to this agent", the weight says "and it was not you who said it".

The KIND gets a title row of its own (`▌ ⟳ daemon restart`), in magenta —
a colour used nowhere else in the transcript — with the urgent kinds in the
warning colour. That row identifies the block before a word of the body is
read, which is why the body can stay in ordinary text colour instead of being
dimmed into illegibility. The bar runs unbroken through the padding row below
the block, so the message reads as one unit.

They are always drawn. Hiding them by default was wrong: a reader who cannot
see that the daemon spoke cannot tell why the agent did what it did. They are
drawn SHORT instead — three rows, then `[+N lines]` — and the last `^O` level
expands every injected message to its full text, one step past the level that
opens tool arguments. The key is named in the footer. Each kind carries its own glyph
and names itself on the first row, expanded or not, so a restart is not a job
exit:

| Glyph | Kind |
|---|---|
| `⟳` | the daemon restarted under a working agent (in the warning colour) |
| `⏸` | an upstream rate limit paused a turn (warning colour) |
| `⊘` | a budget breach or a raised budget (warning colour) |
| `⚑` | a subagent settled |
| `♥` | a periodic "still working" check-in |
| `▣` | a background job exited |
| `◷` | a schedule fired |
| `▶` | a script child reported |
| `✉` | a third-party notification |
| `⌁` | an executor-side condition |
| `↳` | anything else — a harness reminder, a context update, a kind this build does not know |

The level of detail is a view decision: the messages stay in the transcript
already fetched, so the toggle costs no refetch, and scrolling and the position
readout are unaffected either way. A transcript whose only blocks are injected
is content, not an empty conversation, and is drawn as such.

## Timing in the transcript

`^T` cycles three levels. The times are the ones the daemon recorded for each
message, so a reattach or a replayed history shows when things happened, not
when your client received them.

| Level | Draws |
|---|---|
| periodic (default) | A dim divider above the first message, above the first message at least five minutes after the last divider, and wherever the day changed, plus each finished turn's duration in the footnote under its last reply (`── 12.4s`). A divider for today reads `── 14:32 ──`; for any other day it names the date and how long ago, `── Fri Nov 20 14:32 · 6d ago ──`, so an old conversation always says which day you are looking at |
| every message | Instead of the dividers (they would repeat it), the time right-aligned on the first row of every message, with the turn durations kept: `14:32:05` for today, `Nov 20 14:32:05 · 6d ago` for an older day, shortened to what fits |
| off | Nothing beyond a tool call's own duration, which is always shown |

A turn's duration is its `turn_start` to its `turn_end`. A conversation read
back from history carries no turn events, so those turns show dividers but no
duration.

## Unacknowledged sends

A send to a **claude** child moves through three states, and never through a
bright duplicate:

- **pending** — a grey-ground `▌` ghost in the overlay above the transcript
  (`Cockpit.optimistic`, `pkg/tui/optimistic.go`): rafiki still owns delivery.
  The ledger keeps the local attempt id, the original text and images, and the
  inbox id `Send` returns.
- **accepted** — the durable `message_delivered` receipt naming that inbox id
  removes the ghost and puts the same text INTO the transcript as a provisional
  user block with a muted `✓ delivered` note (`Session.InsertProvisional`). It
  draws in the ordinary user style and holds the position its captured message
  will occupy, so the reply already streaming stays BELOW the prompt instead of
  the prompt jumping under it. Claude Code's UUID echo is the custody handoff;
  capture is not required.
- **permanent** — a capture the daemon linked (`UserMessage.message_id`, see
  `docs/reference/control-protocol.md`) replaces that block IN PLACE
  (`applyUserMessage`'s provisional branch) and the ledger row retires.

A send the receipt accepted, whose linked capture never arrives, is dropped at
its turn's end: the turn that answered it is over, so the row it stood for is
not coming. Both event feeds carry `turn_end`, and the rule differs per feed
because they are unordered — the focus feed's ends the accepted send, while the
rail feed's ends one only for a child that is NOT the focused one, since the
focused child's linked capture must not be raced out of its block. A child's
EXIT is that same ending under the same per-feed rule — `Session.applyPayload`'s
`Event_ChildExited` case drops the provisional blocks, and the rail's
`endAcceptedSends` covers an unfocused child — because a claude child publishes
`turn_end` only from its result frame and a mid-turn kill or crash publishes
none, which would otherwise leave a `✓ delivered` row with no exit at all. Switching
away and back re-inserts every accepted send: a `GetHistory` read never carries
`message_id`, so the fetched transcript cannot hold the block and the ledger
rebuilds it, to be replaced in place when the capture lands.

Text and history never acknowledge a claude send. A receipt that beats its
`Send` response is buffered until the inbox id can be joined to its local
attempt. Receipts also ride the rail feed, so an unfocused child's send is
accepted too. A send made before the rail knows the child's kind uses the
receipt path conservatively and can linger without a receipt.

A **fundi** child is unchanged: its ghost retires when its persisted user row
arrives, matched on text. Pinned by
`TestClaudeDeliveryEchoMovesTheSendIntoTheTranscript`,
`TestClaudeDeliveryLinkedCaptureRetiresTheAcceptedSend`,
`TestClaudeDeliveryHistoryRefetchReinsertsAcceptedSends`,
`TestClaudeDeliveryRailTurnEndDropsAnUnfocusedChildsAcceptedSend`,
`TestClaudeDeliveryRailTurnEndSparesTheFocusedChild`,
`TestClaudeDeliveryChildExitEndsTheFocusedChildsAcceptedSend`,
`TestClaudeDeliveryRailChildExitDropsAnUnfocusedChildsAcceptedSend`,
`TestClaudeDeliveryLedgerDeliverIsIdempotent`,
`TestClaudeDeliveryFundiKeepsItsTextAcknowledgement` and
`TestClaudeDeliveryReceiptDoesNotAcknowledgeFundi` (`pkg/tui`), and by
`TestProvisionalUserBlockHoldsItsPlaceAboveTheReply`,
`TestTurnEndDropsAnUnlinkedProvisional` and
`TestLinkedCaptureAfterASettleReopensTheWatermark` (`pkg/tui/session`).

## Activity and attention

```
◌ spawning   ○ idle        ◐ streaming   ▶ running     ⚒ running a tool
⊛ compacting ‼ needs you   ◇ stopping    ⟳ retrying    ✓/✗ exited
⊖ maintenance (a queued fundi /clear or summary-less /compact; no model turn)
⧖ batch_wait (static — hours-scale work already submitted to the provider)
```

`▶ running` is a script child's whole run: the process is alive from spawn to
exit (a script never streams), and it spins while the run is going.

The badge counts only events worth a human (a finished turn, going idle,
blocking on you, an error, a child exiting) — an agent merely working shows a
glyph and no badge. Retries aren't badged (automatic retry means a
recoverable stream error isn't your problem), but the `⟳` glyph keeps one
from looking identical to progress.

Opening an agent clears its badge, and a badge is only cleared up to the
ordinal actually delivered to the transcript — scrolling back to reread does
not re-badge. When you don't intend to read a family, `a` on the rail marks the
selected agent and every subagent under it as read, and `A` does the same for
the whole rail; a later event badges again as usual. Both clear the underlying
rows, so a folded parent's badge cannot reappear when it is unfolded.

## The status line and footer

The status line above the input carries the daemon's state for the focused
agent on the left and, on the right, your Anthropic subscription's rate-limit
snapshot: `5h 94% (resets in 3h2m)  7d 60% (resets in 2d1h)`. Each window
carries its own countdown, because the two reset on very different clocks and
a bare percentage leaves "do I wait it out or route elsewhere" as arithmetic.
A window whose reported reset has already passed prints the percentage alone —
the snapshot predates the rollover, so a countdown there would be a lie. The
whole segment hides rather than showing a stale number once the poll lags by
more than `quotaStaleAfter`, and hides entirely for an account that has never
made a passthrough call. `rafiki claude --limits` prints the same data
verbosely.

A spawn's non-fatal diagnostics land on the status line too: the daemon's first
`SpawnResponse.warnings` entry is appended as `warning: <text>`, and the rest
collapse into a count — `warning: <first> (+N more)` — so a long list cannot
push the rail's notice out of the pane (`withWarnings`, `pkg/tui/lifecycle.go`).
A child that spawned unbound, or without a home, therefore says so where you
spawned it rather than leaving you to wonder why its tools are missing.

The footer's right edge is, in order: scroll position, context usage, spend,
and the focused agent's model. Context usage reads `ctx:310k/1000k (31%)`,
appends `, ~270k overhead` inside the brackets when a measurement exists, and
adds ` !` after them while there is an overhead warning; with no known window
it reads `ctx:310k (~270k overhead)`. The model is disambiguated by KIND, because a
model id alone does not name the runtime — `anthropic/claude-opus-5-5` is a
fundi child the daemon routes to that provider *and* a claude-kind child
running the Claude Code binary against your subscription, and those bill and
fail differently. A claude child therefore always reads
`claude/anthropic/claude-opus-5-5`; a fundi child needs no prefix while its id
starts with a provider (`openrouter/…`, `anthropic/…`) and gets `fundi/` when
it does not (`fundi/glm-5.2`). An agent row whose kind was never reported
shows the bare id rather than a guess.

## The web UI

**The web UI is a third client, served by the `rafiki` binary.** `rafiki web [--port N] [--no-open] [--dev-assets URL]` serves a browser UI from the `rafiki` binary itself: a `127.0.0.1`-only reverse proxy in front of the daemon's Connect control plane (rafikid never serves the UI). It prints a single-use link (`http://127.0.0.1:<port>/#k=<code>`) and opens it; the fragment code is exchanged for a per-tab session secret held in `sessionStorage` and sent as `X-Rafiki-Web`, with no cookies and no CORS headers. A Connect `Unauthenticated` on any call the localhost gate did not refuse triggers in-browser sign-in through the daemon's OIDC login (a popup). The proxy forwards `/rafiki.v1.Control/*` verbatim — its own upstream transport adds the bearer, the protocol epoch and the client API level — and never `/rafiki.v1.Login/*`. On a remote machine, forward the port with `ssh -L <port>:127.0.0.1:<port>`. See `docs/reference/control-protocol.md` §"Browser clients".

`make web` builds the UI into `pkg/webui/dist` and embeds it into the `rafiki` binary; a binary built without it refuses `rafiki web` (the one exception is `--dev-assets`, below). `make check-web` typechecks, lints and tests the UI under `web/`; both targets need node + pnpm + protoc on `PATH`. Dev loop: run `pnpm dev` in `web/`, then `rafiki web --dev-assets http://localhost:5173` to reverse-proxy static assets to the Vite dev server.
