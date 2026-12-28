# Recall and memory

The daemon indexes what it captures into a searchable recall index: every
captured conversation contributes **windows** - ~3200-char slices of dialogue
with tool-call arguments compacted in - and, when a summaries model is
configured, rolling **summaries**. Tool results are never indexed (they
appear only as size markers in context expansion); neither are the daemon's
own LLM conversations (`recall.ExcludedEntrypoints`). A spawned child may be
flagged `skip_derived_index` (OR-inherited down its subtree), in which case
its conversations still get windows and BM25 search but are never embedded
or summarised. On top of the derived index sits the **memory tree**:
dot-separated paths of small notes each user (or their agents) save
explicitly, always private to the saver.

Indexing is driven by message commits. Every stored message marks its
conversation, and once commits have paused for 3 seconds (30 at most under a
steady stream) the daemon windows exactly the marked conversations, then embeds
and summarises what became pending. A full pass over everything runs once a
minute for work no commit announces: time-gated summaries and embeddings,
backfill, and rebuilds after an extractor upgrade. A search embeds its query at
the same endpoint, so background requests are kept to about a second each when the
endpoint is slow, and a search that waits longer than 1.5 seconds answers from
words and paths alone. The embedding
backfill takes the newest pending rows first, so a backlog is embedded after
new work. Which conversations are
pending is decided by `conversation.extracted_ordinal`, the highest message
ordinal the indexer has read, not by where the last window ends.

Agents use `recall` for hybrid BM25 and vector search and `recall_context`
to expand one hit. A search also finds the memories whose path contains every
word of the query, so `auto-load` finds the instructions; a search of memories
alone puts them first. Use `memory_paths` to find where facts are kept and
`memory_tree` to see a first-line outline with the size and version of each
entry. The tool returns at most 20,000 characters, with whole lines and an
exact omitted count when truncated. A prefix too long for the footer itself
is abbreviated there. `memory_read` reads numbered lines; `memory_get` returns the whole body
and metadata, including version, size and any recorded expiry, verification,
read time or writer child ID.

A memory's key is its full dot-separated ltree `path`, such as
`projects.rafiki.auth`. The last label is its display name; everything before
it is the parent path. A key can also be a parent: `projects.rafiki.gotchas`
and `projects.rafiki.gotchas.dial-timeout` can both hold memories.

Use `memory_put` for whole replacements, `memory_edit` for exact replacements
within an entry, and `memory_append` for running notes. Use `memory_verify`
to confirm an entry is still true, `memory_move` and `memory_copy` to organize
entries, and `memory_delete` or `memory_delete_tree` to tombstone one entry or
a subtree. These tools are shared by fundi and the agent MCP face, but
`memory_delete_tree` refuses child credentials. A top-level MCP session with
a user credential can delete only at an ordinary prefix at least three labels
deep, with at most 25 live memories and no cap lift. Supply the live
`expect_count` explicitly. An over-cap refusal does not return a count;
protected or pending entries prevent deletion.

The MCP-only `memory_move_tree` tool is available to top-level sessions
with a user credential, not child credentials. Pass `source` and
`destination` and, optionally, a nonnegative integer `expect_count` for the
combined number of memories and tasks. Both prefixes must be ordinary paths
at least three labels deep; the destination must be empty and disjoint from
the source. The entire move is refused if any member is a protected memory
or has a pending memory proposal. The tool can move at most 25 memories and
tasks combined, with no cap lift or inverse. The CLI also exposes conditional
puts, path listings and atomic memory mutations:

```bash
rafiki recall "payment retry logic" --repo rafiki --limit 20
rafiki recall context w:9b1deb4d-3b7d-4bad-9bdd-2b0d7b3dcb6d --before 5
rafiki memory paths projects --depth 2
rafiki memory paths projects --children --page-size 20
rafiki memory tree projects --omit-body
rafiki memory put projects.rafiki.auth --body "tokens ride the transport" --expect-version 0
rafiki memory edit projects.rafiki.auth --old "the transport" --new "Connect"
rafiki memory append projects.rafiki.auth "Use the profile token."
rafiki memory verify projects.rafiki.auth
rafiki memory cp projects.rafiki.auth projects.archive.auth
rafiki memory mv projects.archive.auth projects.archive.control
rafiki memory rm -r projects.archive --expect-count 1
rafiki memory get projects.rafiki.auth
rafiki memory delete projects.rafiki.auth
rafiki memory status
```

`rafiki memory tree` follows every page before printing. `--page-size` sets
rows per request (default and maximum 200), not a total cap. `--expired-only`,
`--unverified-since` and `--unread-since` combine across the requested subtree;
the `--*-since` options take RFC3339 cutoffs and exclude rows at the cutoff.
Each page sees current rows, not a snapshot shared across pages. A row too large to fit in full is marked
truncated; use `rafiki memory get` to open it. To move only the displayed row, pass its UUID
as `rafiki memory mv --expect-source-id UUID`; a replacement at the same key
is not moved. When saving a fetched memory, pass `rafiki memory put
--expect-memory-id UUID --expect-version N` so a deleted and recreated row
is not overwritten, even if the version matches. Use `memory_get`'s `id` and
`version` for the analogous `memory_put` tool arguments. The CLI and
[cockpit browser](cockpit.md#browsing-memories) send conditional writes to
`PutMemoryGuarded`. A positive version on its own cannot detect a replacement
at the same version. An older daemon
refuses the unknown route before writing; neither client falls back to legacy
`PutMemory`. The browser uses both guards for body and expiry changes. Its metadata filter uses server-side
JSON containment and refuses filtered pruning unless every page acknowledges
the requested filters.

`rafiki memory paths` lists nodes strictly below the prefix. Each row indicates
whether a live memory is stored at that exact node (`memory`), counts live
memories and task rows at or below it separately, and reports the latest
`updated_at` in its subtree. Use `--children` for immediate children only or
`--depth N` to bound the levels listed. `--children`, a positive
`--page-size`, or `--page-token` requests one page, not an automatic walk.
Without these options the CLI follows all pages (up to 200 nodes and a
16 MiB budget per page). Re-run an explicitly paged query with the displayed
`--page-token` to load the next page. In paged mode, `-j` and `-J` return the
whole page with its continuation token when there is a next page.

The `memory_paths` agent tool has no paging options. If the complete listing
exceeds those limits, it returns an error instead of partial results. Narrow
the prefix or set a smaller positive depth (if depth is not already 1).

To remove a subtree, use the selected row's aggregate from `memory paths
--children` on its parent. Its `memories` count includes every live memory at and below the selected
path, even if memories exist only deeper down. Task rows are not deleted. The browser uses the
same aggregate. For agents, call `memory_paths` with `prefix` set to the
**parent** of the target and `depth: 1`, then take `memories` from the row whose
path is the target. The listing never includes the prefix itself. Do not add
counts across rows: nested subtrees overlap. `--expect-count` (tool:
`expect_count`) is mandatory,
including when the expected count is zero. The daemon locks and counts the live
rows, then tombstones exactly those rows in one transaction. Inserts outside
that selection survive. If a selected row is removed while the delete waits
for the lock, the delete makes no changes. A named-human caller gets the
rechecked count; a non-human caller gets a conflict without that count. List
the subtree again and explicitly confirm a fresh count before retrying. Tombstones
are retained. Recorded delete batches can be inspected and restored as
described below. Count confirmation is not a snapshot token: a same-count change
committed before deletion cannot be detected.

The CLI's `-j` and `-J` use protobuf JSON. `memory get` returns an object with a
`memory` field, `memory tree` encodes rows in protobuf JSON, and `memory put`
returns the saved row under `memory` instead of a status line. A `memory rm`
count mismatch exits nonzero in every output mode. `rm -r`, `restore` and
`move-tree` also exit nonzero on structured conflicts. In `-j` or `-J` modes
these refusals preserve the original protobuf JSON on stdout and report the
error on stderr. `actualCount`, when present, is a string, including `"0"`.
On a successful tree delete `actualCount` is absent, and `deleted` can be
omitted for zero.

Conversation-derived hits follow the credential - an admin's `rafiki recall`
sees every user's conversations, a user's only their own - while memories
are always the caller's own, admin included. Reading, listing or changing
saved memories requires a user owner, so those operations are unavailable on a
token-less local Unix-socket profile.

The case-sensitive root `shared` is reserved for future cross-user sharing.
Do not use it or its descendants for memory keys, memory watches, or
`rafiki recall --under`. `projects.shared` is an ordinary project.

Each label must be 1 to 256 ASCII letters, digits, underscores, or hyphens.
Spaces, slashes, and Unicode are not allowed, and dots separate labels rather
than appearing inside one. A single label, `projects.<slug>`, `child.<id>`,
and any path ending in `auto-load` are namespaces, not memory keys.
`recall.ValidWritePath` enforces the write grammar, including the requirement
that under `child` the second label match `c_[A-Za-z0-9]+`. The database's
`memory_key_shape` CHECK also refuses namespace keys. Existing-key operations
are validated by the store: an existing `child.<noncanonical>.x` remains
addressable for get, edit, append, verify, delete, or as a move/copy source.
It is not a valid creation or destination key.

## The memory block

`rafiki memory render` previews the top-level memory block for the current
working directory using your active profile. It includes published full-body instructions under `user.auto-load` and the
selected `projects.<slug>.auto-load`, memory and task-ledger directions, an index of first-line hooks from `user.*` and the selected
`projects.<slug>.*` (not their full bodies), and a project directory when a project
is matched. Index hooks are background, not instructions; read the full memory
and check it before relying on it.

Project matching takes the first applicable rule in this release:

1. **Git config (rule 1):** Set `git config rafiki.project <slug>` in the repo.
2. **Directory mapping (rule 2):** Use the selected machine’s configured executor
   name and an absolute directory prefix, matched at a path boundary. With no
   known local executor name, only `*:` mappings apply.
3. **Instruction marker (rule 3):** Put `rafiki-project: <slug>` on its own line
   in `CLAUDE.md` or `AGENTS.md` in the working directory or Git root. The
   working directory comes first, and `CLAUDE.md` wins a disagreement within
   one directory.
4. **Linked remote (rule 4):** Match a canonical remote associated with an
   identity anchor.
5. **Repository name (rule 5):** Derive a slug from Git remotes, preferring one
   you already use if the remotes disagree. Malformed network remotes are
   skipped without hiding valid matches. The interactive preview and top-level
   prompt report one `Memory problems` line without the remote names or URLs.
   File URLs, local paths, and Git remote-helper URLs (`<transport>::<address>`)
   are ignored quietly.
6. **Directory name (rule 6):** Use the main checkout's basename in Git, or the
   working directory's basename outside Git.

`rafiki memory render` waits up to three seconds for local project discovery.
If discovery times out or otherwise fails, rendering proceeds with only
`user.*` memories and the block reports the lookup problem. Use `--cwd DIR` to
preview another directory, and `--section auto-load|index|all` to choose the
server-rendered text (`all` is the default). Plain preview writes the selected
server bytes unchanged. `--stats` adds matching candidates, problems, byte
budgets, a per-entry breakdown and a rough token estimate. Counts are counts
of omissions the bounded renderer found; more may exist.

Interactive is the default profile. `--preview-child` simulates an authorized
caller's fresh parentless child, not a request made with child credentials.
Without `--preview-tool`, the daemon uses the profile's default tools. To
simulate an explicit allowlist in either profile, repeat `--preview-tool TOOL`; use
`--preview-tool=` alone to simulate no tools. `--include-pending` shows a
hypothetical approval preview, labels it before printing any proposed text,
and lists the proposals it found. It is for
review only and never writes; use `memory pending` to get exact review proofs.
Diagnostic views (`--stats` or `--include-pending`) label their escaped display
before the block. Terminal control characters and invisible Unicode formatting
characters appear as escapes, including in prospective text. Each rendered
line starts with `|`, distinguishing the block from the stats and proposal
list that follow. Counts and proofs still refer to the original bytes. Plain render and prompt mode keep
those bytes unchanged.

Pending preview, explicit simulation, and rendering with a known executor
machine name require an advanced daemon. The CLI first checks the same
endpoint with a read-only `auto-load` render that sends no pending flag,
profile, or project facts. This adds one round trip within the existing render
timeout. The probe does not authorize the real request. If support cannot be
verified the CLI does not print preview text or stats; hook mode instead adds
nothing to the prompt and reports the failure on stderr. In particular, a
standalone hook on a machine with a known executor contributes no text against
an older Phase 1a daemon. Do not enable the new hook ahead of the daemon
upgrade on named machines. Plain rendering with no known executor still works
against older renderers. Use a stable endpoint;
these checks do not support a mixed-version backend or replace the writer fence.

For a standalone Claude Code session, add this SessionStart hook to
`~/.claude/settings.json`:

```json
{"hooks": {"SessionStart": [{"hooks": [{"type": "command", "command": "rafiki memory render --format prompt"}]}]}}
```

Prompt mode prints only the selected block text. Before contacting the daemon
it refuses `--stats`, `--include-pending`, `--preview-child`, and
`--preview-tool`. When `RAFIKI_CHILD_ID` is set it prints nothing because managed children get their
block at spawn. If the daemon cannot render the block, the hook writes one
line to stderr and exits successfully without adding anything to the prompt.
Use a profile with a user credential, even when connecting to a local daemon.

## Managed child prompts

At spawn, an owned fundi child whose built-in allowlist keeps both `memory_get`
and `memory_put`, or an owned Claude child with rafiki's agent-control MCP
config, receives a memory block after its prompt appendix if the daemon has a
memory store.
Eligible spawned children see published instructions and the memory index, not
the top-level project directory.
Fundi uses the same project-source executor as its project instructions, even
if that executor is not its home. Daraja-hosted Claude uses its launch executor;
with no executor pool, eligible local launches read facts locally. If the
project source is a container and the same-owner parent's saved block names a
project, the child inherits that project without reading facts. Otherwise the
daemon resolves normally on the selected source. No source, a missing directory,
or a failed or timed-out lookup produces a user-only block with a diagnostic.
The local lookup's three-second budget includes waiting for one of four
lookup slots. A timed-out filesystem operation holds its slot until it returns,
so further spawns can fall back to user-only memory without starting more
filesystem lookups.

The daemon stores the exact block and its digest before launch. Ineligible
children, including scripts, have an empty artifact when the store is wired.
A refused spawn keeps any artifact it already wrote. At startup and every
minute, housekeeping removes up to 250 artifacts older than 24 hours that
have no matching child ID. An existing child row protects its artifact even
after the child is closed and regardless of owner.
Ineligible children receive no daemon-generated memory or recall directions;
the caller appendix and unrelated coordination instructions are unchanged.
Each relaunch rechecks eligibility and uses the exact saved text, without
re-rendering, when eligible. If it has to withhold a saved eligible nonempty
block, the daemon warns without changing the artifact or consuming queued
work. View the recorded warning with `rafiki logs <id> --types warning`.
Only an eligible legacy child with no stored row can receive the generic
recall nudge; for fundi the nudge also requires `recall` and `recall_context`.
A deliberately empty artifact never gains the nudge.
Forking checks eligibility and renders anew while preserving the caller's
appendix. A native Claude subagent shares its parent's process and receives no
separate block. Managed Claude launches disable Claude Code's native
auto-memory; interactive `rafiki claude` leaves it unchanged.

## Review and lifecycle

Approving, rejecting, previewing pending changes, replacing identity
associations, listing trash, restoring, undoing a tree rename, requesting cap
lifts, and performing shallow-tree operations require a **named human user
credential** on the active profile. A token-less local socket, a child token,
a per-boot token, and a notify-only token are not named user credentials. An
admin user token acts only on that user's own memories. The daemon checks
ownership, the operation's authority and conditional writes; CLI flags never
grant privilege. The review gate applies to memory-tool writes; it does
not isolate code running as the same OS user from that user’s credentials.

Instruction entries are strict descendants of `user.auto-load` or
`projects.<slug>.auto-load`; the roots themselves cannot hold a memory.
Instruction entries cannot expire. An agent's change to an instruction
stages one proposal. A direct agent `memory_get` or `memory_read` sees the effective proposed
text (not found for a proposed delete); human ordinary reads, search,
embedding and new prompts never expose the proposal. While a proposal exists, **no other
mutation may touch the key**, including an unchanged save, verify, delete,
move, copy, restore or a bulk operation. A pending member blocks the whole
operation. Only an explicit human approval or rejection clears the lock.
Proposals and rejections emit no memory-change notice. If an agent moves an
ordinary entry to an instruction destination, the source is tombstoned and
a source-delete notice is emitted after commit; the staged destination emits
no change unless and until approved. After rejection the ordinary source can
be restored from trash if there is no live destination or other conflict.

```bash
rafiki memory pending                         # live and proposed text; exact proof
rafiki memory pending -j                      # canonical protobuf JSON, including proof
rafiki memory approve ID                      # read it, verify it, confirm y/N
rafiki memory reject ID --yes                 # decide the current proof non-interactively
rafiki memory approve ID --generation N --pending-sha256 SHA --live-sha256 SHA
rafiki memory reject ID --generation N --pending-sha256 SHA --live-sha256 SHA
rafiki memory identity put sample --dir 'laptop:/work/sample' --remote 'example/sample'
rafiki memory identity put sample              # clear all associations
rafiki memory trash --batch BATCH
rafiki memory restore ID --as projects.sample.notes
rafiki memory restore --batch BATCH --select ID1 --select ID2
rafiki memory move-tree projects.sample projects.renamed --expect-count 12
rafiki memory move-tree --undo BATCH
rafiki memory move-tree --undo LARGE_BATCH --lift-caps
rafiki memory rm -r projects.archive --expect-count 40 --lift-caps
```

With only the ID, `approve` and `reject` read the pending list (paging until
the ID is found), verify both digests against the text they just read, print
the proposal, and ask for a `y/N` confirmation. Without a terminal they
refuse unless `--yes` is given, so a script must opt in explicitly. An ID that
is not currently pending, or a proof that no longer matches its text, is
refused before any decision: nothing is sent and nothing is retried.

Passing `--generation`, `--pending-sha256` and `--live-sha256` instead binds
the decision to an earlier review and never prompts; use it for scripts that
capture proof from `rafiki memory pending -j`. Supply all three or none - a
partial proof is an error. A proposed delete and an identical-body proposal
are both explicit review decisions. If the proof is stale, fetch and review
again before choosing; the CLI never refreshes the proof and reapplies a
decision for you.
`pending` and `trash` return one page. To continue, use `--page-token` with the
same filters (JSON and JSONL retain the continuation and the whole page).

Identity put replaces directory and remote associations together, not by
append. There is no compare-and-swap guard: the last successful write wins.
Supply the complete desired lists, and re-read the current associations if
someone else may have edited them. Repeat either flag to supply multiple
entries. Paths use
`machine:/absolute/path` or `*:/absolute/path`; remotes accept URLs, SCP-style
remotes or host-free canonical keys. Associations resolve projects for your
own memories only.

Legacy unstamped deletions are not listed in trash and cannot be restored by
ID, by batch selection or with `--as`. Restore in place uses the original key and retains the original ID, but
clears the deletion timestamp, batch ID, deletion actor kind and user, any
move-destination link, prior approval timestamp and approver, and the last
writer's child and conversation IDs. It records no separate durable restore
audit. `--as` to a different key creates a new live ID; look up that key to find
it. The original tombstone remains as audit evidence, no longer appears in
`memory trash` (even with `--batch`), and cannot be restored again, even if
the replacement later moves or is deleted. A batch restores its remaining
members unless you repeat
`--select`; it refuses atomically on conflict and never overwrites a live key.
A single-move source tombstone cannot be restored while its destination is
still live. A task note must still belong to the same task in the same ledger
and owner, identified by its full hierarchical numeric handle, not an alias.
A canonical task-note path starts with `<ledger>.tasks.<handle>`: handle
components are positive decimal integers without leading zeros. Paths that
match this shape are treated as notes because there is no marker to tell them
apart. Ordinary nonnumeric paths such as `notes.tasks.ideas` remain eligible
to move or restore under the ordinary rules. Restore refuses orphaned notes
and notes whose task moved after deletion, even if the old handle was reused.
`--as` can rename a note but cannot detach it or attach it to another task.

A tree rename counts memories and tasks together for `--expect-count`
(including explicit zero); a mismatch changes nothing. `rm -r` and forward
or inverse `move-tree` need explicit `--lift-caps` above the normal 25-member
limit. An inverse never inherits a previous lift. There is no second lift
cap, but transaction and wire limits still apply. The daemon checks the lift
inside the mutation transaction. Tree undo uses the rename receipt's
batch ID and refuses a diverged tree; a trash batch and a rename batch are
not interchangeable. Neither endpoint may be `child` or a descendant (even
for an offline child), an exact `<ledger>.tasks` path, or a numeric task-note
path. Move the whole ledger to keep its notes attached to the same tasks.
A note that would lose its task association refuses the whole move; the
conflict identifies the offending memory.

After a successful nonempty rename, the daemon may warn about same-owner
live agents still using the source slug only when the effective source is
exactly `projects.<slug>`, not a nested path. For undo, this is the forward
move's destination. Resume can still use a saved prompt for the old slug.

Bulk and tree delete, restore, and forward and inverse rename have a 30-second
transaction budget, from checkout through the commit attempt, subject to an
earlier request deadline. Rollback cleanup can take up to five additional
seconds on a separate context. PostgreSQL 17 and later also enforce a
transaction timeout.
The CLI does not automatically replay an ambiguous mutation. If the
connection fails, the request is canceled or times out, or the daemon returns
`Internal`, `Unknown`, or `Unavailable`, do not assume the mutation rolled
back. Before retrying, use `memory get` for a single-key write, checking both
keys for `memory mv` or `memory cp`. Check `memory pending` or `memory trash`
as applicable. For an uncertain tree move, inspect both endpoint trees and
trash. A plain HTTP 401 or 403 from ingress refuses the request before the
mutation handler: correct the credential rather than inspecting for a write.

## Protected-memory cutover and rollback

This is an operator procedure, **not a rolling upgrade**. Stop all daemons and
other memory/task writers and all renderers (including hooks that can reach
the database through a daemon) before migration. Keep them stopped until
migration is complete and the guarded daemon is ready to serve; do not mix
old writers or renderers with upgraded ones. The writer fence is operational,
not an automatic guarantee of the schema.

On a database awaiting migration 0084, use a **read-only aggregate** preflight that includes
all owners and tombstones; it must not read bodies or alter any rows:

```sql
BEGIN READ ONLY;
WITH keys AS (
  SELECT valid_until,
         (path <@ 'user.auto-load' OR path ~ 'projects.*{1}.auto-load.*') AS instruction,
         (path ~ 'projects.*{1}' AND name = 'identity') AS anchor
    FROM conversations.memory
)
SELECT count(*) FILTER (WHERE instruction) AS instruction_rows,
       count(*) FILTER (WHERE anchor) AS identity_rows,
       count(*) FILTER (WHERE instruction AND valid_until IS NOT NULL) AS expiring_instructions
  FROM keys;
COMMIT;
```

Apply the upgrade **only through transactional `rafikid migrate`** against the
intended database. Running the up SQL in psql autocommit is unsupported and
can continue after a preflight error. Migration 0084 refuses any preexisting
protected key, including tombstones; incompatible instruction expiry reports
`memory_instruction_no_expiry` and its count. If preflight finds rows or the
migration refuses, stop and keep writers/renderers stopped. Obtain separate,
explicit operator authorization to inspect the incompatible state and decide
how to resolve it before a retry. There is no adoption, automatic conversion,
re-keying, purging, or automatic repair.

Before the native-memory cutover, capture and review effective requests for a
managed child, an interactive session, and a child without memory tools, with
the global hook installed. Check variants with and without native memory,
with the hook, on resume, and with the daemon unavailable. Verify memory
directions appear only once where eligible, the native `MEMORY.md` load is
absent where it is disabled, and hook output lands in the intended message
role. Keep the evidence and a native-memory rollback (re-enable the native
setting) before changing settings. These Phase 5 checks and changes are manual
operator work; toggling native memory does not fence database writers.

`RAFIKI_DISABLE_MEMORY_AUTOLOAD=1` at guarded daemon startup disables new
full-body consumption, identity matching and pending preview; index rendering
remains available. Already-running and resumed eligible children retain their
saved prompt artifacts. Use a fresh session for corrected text; restarting or
resuming a child is not a purge or rewrite of its saved prompt. Rendering
refuses the owner's entire identity snapshot if it exceeds 512 live anchors
or 8 MiB of projected mapping data. To recover, temporarily start guarded
writers with auto-load disabled and have that owner inspect and prune their
identity anchors. No partial set of mappings is used.

Before permitting **any** old writer, follow the stopped-writer/stopped-renderer
[rollback and re-entry procedure](deployment.md#binary-rollback-and-guarded-re-entry).
Record the protected-row baseline before old writers run and check it after
stopping them. Migration 0084's preflight does not run again if 0084 is
retained. Keep rendering disabled until every difference has been reviewed and
resolved by the owning human. Without a trustworthy baseline, require explicit
owner review of every current protected entry.

## Project task ledgers

Do not use `shared` or its descendants as ledger scopes. A new task also cannot
be added to a ledger with an exact `auto-load` label anywhere in its scope.
Existing `auto-load` ledgers remain readable and can be updated without a
resolution; `task_update` rejects a batch that would save a resolution there.

**Before the first migration attempt, stop all old task and memory writers
on the database**, including every daemon using it. Keep them stopped through
preflight, repair, any retry, and startup of the upgraded writers. Do not run
old and new writers together: task ledgers have a one-time migration preflight,
not a database constraint, so an old writer could recreate a reserved ledger
that upgraded writers cannot address.

The migration that reserves `shared` (0081) refuses existing task ledgers and
memory rows at or below that exact root, including memory tombstones. It does
not move or delete rows. Back up the database, then have an operator relocate
the affected ledgers and memories intact to valid, non-conflicting non-`shared`
scopes and paths. Retry with all old writers still stopped.

For a downgrade across this boundary, stop all task and memory writers first.
Do not point old writers at the upgraded schema as a rollback: the memory
constraint still rejects `shared`, but old writers can create invalid ledgers.
If restoring a pre-upgrade schema (or removing the constraint via a schema
rollback), old writers can recreate both kinds of row. Stop them again before
re-upgrading and repeat the preflight and repair if needed.

The [cockpit tree browser](cockpit.md#browsing-memories) can browse and edit
these ledgers when the profile has a user owner. Task-only scopes are visible
even with no memory rows; task memory outlines are read without refreshing
`read_at`. A token-less local Unix-socket profile can manage unowned ledgers
with `rafiki tasks`, but cannot use the memory-backed browser.

Use a shared scope such as `projects.rafiki.memory_v2` as the `ledger`
argument to work from the same task list as other agents of your owner.
Without a scope, agent calls use `child.<child_id>`; a user credential needs
an explicit scope for single-ledger tools. An ownerless fundi agent can
use in-process task tools only in its own ledger. An ownerless child's
secret cannot authenticate to MCP or Control. To collaborate in a project ledger, spawn
with a user credential that owns the project. `task_ledgers` discovers
accessible scopes, `task_frontier` selects available work, and `task_claim`
claims it as the calling agent or authenticated user. The frontier is ordered
by numeric dotted handles, and releasing open work returns it to pending.
Completed, failed and dropped tasks cannot be released.

Legacy task ledgers that could not be mapped to a child, including per-user
MCP ledgers, are preserved under their existing owner as project ledgers at
`unmapped.<conversation_id>`. Find them with `rafiki tasks ledgers` and use
`rafiki tasks --ledger unmapped.<conversation_id>` to list their tasks. The
legacy `ListTasks` conversation selector does not resolve these scopes.

Keep project map notes under the ledger path and unknowns (fog) under
`<ledger>.fog`. Keep notes and discussion for a task under
`<ledger>.tasks.<handle>`. Save decisions with `task_update` by passing
`resolution` alongside `status: completed`, or on its own to leave the status
unchanged. The decision becomes the `resolution` memory at that task path.
Put the decision itself on the first line so it is visible in tree previews.

## Watch memory changes

An agent can call `memory_watch(prefix)` to subscribe to its owner's memory
path and descendants. Use `memory_watches()` to list current prefixes and
`memory_unwatch(prefix)` to remove one. Prefixes match whole path labels and
can include bare `child` or a legacy path such as `child.notes`.

A content change by another agent or the user arrives as a `memory` event in
an inbox turn. Repeated pending writes to the same memory coalesce to the
latest change. Your own writes and verification-only writes do not notify you.
Exited agents receive no changes while stopped, but their subscriptions survive
until they are closed. Delivery does not replay changes missed while stopped.
If the daemon's 1024-change delivery queue fills, new changes are dropped from
agent delivery and the daemon logs a warning. Committed writes are unaffected.

A small subtree delete without a lift normally sends one `delete_tree`
change at the deleted root, matching watches above, at, or below that root.
Deletes rooted at `projects` or `projects.<slug>` instead match the actual
deleted keys; identity anchors are human-only. Small unlifted by-ID deletes
also notify per key.

Any lifted delete or rename uses a durable refresh prompt instead of per-key
child notifications, regardless of size. Restore uses that prompt only when
it restores more than 25 memories. A live child gets one inbox entry for the
operation if an open watch matches an actual visible changed path, not merely
the operation root. Overlapping watches do not add entries. The prompt contains no keys, content, counts, or writer and is not
subject to the volatile delivery queue limit above. Refresh your watched
prefixes before relying on the old view.

A notification is information, not a request. Do not write under a path you
watch just because it changed. If two watchers respond to each other with
writes, they can keep waking each other and spending until their budgets halt
them.

Clients can subscribe to live changes through the Control `WatchTree` stream.
Lifted tree deletes stream exact matching visible keys, not the child
refresh prompt. If the stream cannot buffer the complete matching visible
batch, it disconnects with `ResourceExhausted` rather than queue part of the
batch. There is no replay cursor. Re-read the tree and resubscribe after an
interrupted stream.

## Memory storage semantics

- A memory body is limited to 16 KiB (16,384 bytes, not characters). Keep a
  short description in the body and put a pointer to the full document in
  `meta.ref`.
- Puts, first appends, and move or copy destinations under `child` require a
  child ID label (for example, `child.c_01ABC.notes`): `c_` followed by one or
  more ASCII letters or digits. Reads, listings, deletes, and search accept
  bare `child` and legacy child paths. Existing legacy entries can also be
  edited, appended to, verified, or used as move or copy sources.
- A live entry starts at version 1. Changing its body, metadata, or expiry
  advances the version and update time. A put is a whole replacement:
  omitting `valid_until` clears any expiry. Edit, append, and verify preserve
  expiry. Only a body change invalidates the embedding. An identical put
  confirms the entry without changing the version, update time, or writer.
  Deletion keeps a tombstone rather than removing the stored row.
- The store supports conditional puts (omit the expected version for an
  unconditional put; `0` requires absence; a positive version must match the
  live entry). The store can also edit one exact, non-empty, unique substring
  or append text under a row lock without a caller-supplied version. Append
  creates a missing entry, or adds a newline separator if the existing body
  does not end in one. The cap applies to the resulting body in both cases.
- Puts, content-changing edits and appends, and newly inserted move or copy
  targets set `verified_at` to the write time. Explicit verification updates
  only `verified_at`.
  Agent `memory_get`, `memory_read` and `recall_context` refresh `read_at`
  only if it is unset or older than an hour. Control `RecallContext` applies
  the same rule for child credentials only. Control `GetMemory`, operator
  context expansion, listings and search do not count as reads.
- Memory hit lines show the update age, the verification age when available,
  and an expired marker when the expiry has passed. The search store can filter
  memory hits by JSON metadata containment, minimum verification time, or
  expiry. The verification filter uses update time only when no verification
  timestamp is stored. These filters do not apply to conversation hits.

On the agent tools, `memory_put` accepts `expect_version` and `valid_until`.
`recall` accepts the memory-only `meta`, `verified_since` and `exclude_expired`
filters. The timestamp arguments use RFC3339.

Oversized legacy memories remain readable, including their read timestamp
refresh, and can be verified or deleted. Put, edit, and append must produce a
body within the cap; move and copy also enforce it because they insert a row.
An oversized entry cannot be replaced through the store just to change metadata
or expiry while retaining its oversized body. A shrinking edit can bring it
within the limit. The database's `memory_body_cap` trigger also protects inserts
and changed bodies in direct SQL; a raw metadata update with an unchanged body
is allowed, even on a legacy oversized row.

Two optional tables in `providers.toml` configure the LLM-backed halves:

```toml
[embeddings]
url = "https://api.openai.com/v1/embeddings"
api_key_env = "OPENAI_API_KEY"
model = "text-embedding-3-small"
dimensions = 1536
# provider = "openrouter"  # optional: whose per-user provider keys apply

[summaries]
model = "openrouter/<model>"
# max_segment_tokens = 200000
```

Background work is billed to the conversation's owner through that
conversation's provider key: a summary or embedding uses the conversation's
child's key for the model's provider, else the owner's default, else the
central key; a search-query embedding uses the searching user's default, else
central. `[embeddings]` is a URL, not a provider name, so without `provider =`
it uses only the central key. A named key that fails is never replaced: the job
is skipped (and marked per owner, provider and key name for an hour so it
cannot block other users' work). A ChatGPT login can pay for summaries on its
provider; a Claude subscription cannot, because the daemon never holds that
login. Each user can turn background spending off with `rafiki key background
off`. The spend queries report summaries and reviews separately from agent
turns; embeddings are not in the spend query. See
[Per-user provider API keys](provider-keys.md).

`rafiki setup` writes `providers.toml` and owns it while it is unchanged since
setup wrote it (the SHA-256 is kept in `install.toml`); a re-run rewrites an
owned file only when its answers change. Once you edit the file, setup leaves it
alone - it validates it and asks for the keys it references, and offers to
replace it (backing the old file up as `providers.toml.<timestamp>.bak`). Keys
are never written to `providers.toml`; they live in `service.env`.

Without `[embeddings]` search is keyword-only (BM25); without `[summaries]`
there are no conversation summaries. Historical conversations are never
summarized automatically - the summarizer only touches conversations active
after it first ran; use `rafiki memory backfill --since DURATION|RFC3339
--max-cost USD` (admin credential) to arm a budgeted backfill of older ones.

**The database decides what recall can do.** The recall migration creates
`ltree` for memory paths, and `vector`/`pg_textsearch` when the server has them
available (`pg_textsearch` also belongs in `shared_preload_libraries`); both of
those are untrusted extensions, so a superuser may have to `CREATE EXTENSION`
them first. The daemon probes what is actually installed at startup and
degrades instead of failing:

- **No `pg_textsearch`** (always the case on an `embedded` install today):
  recall search is off. `Recall` answers Connect `Unavailable` - "recall search
  needs the pg_textsearch extension, which this database does not have" - and
  `RecallBackfill` refuses the same way (after its authority and budget checks),
  the recall indexer and summarizer do not run, and memory put/get/tree/delete
  work normally. Those two verbs are the only ones gated: expanding a hit id you
  already hold (`RecallContext`) still works, because it reads one entry and
  never searches - and so do the memory verbs and `RecallStatus`.
- **No `vector`**: recall is BM25-only; embeddings are skipped even if
  `[embeddings]` is configured.

**Order matters on a database you provide.** The migration chooses the schema's
shape once, so `vector` and `pg_textsearch` must exist before the first
`rafikid migrate`. Create them afterwards and the tables keep what that first
run chose - `bytea` embedding columns, no bm25 indexes - because migrations
never re-run, while the startup probe now reports the extension present, so the
degradation above no longer applies and search fails at query time instead.
Nothing converts such an install automatically: it needs `ALTER TABLE ... ALTER
COLUMN embedding TYPE vector` on each of `memory`, `conversation_window` and
`conversation_summary`, plus the three bm25 `CREATE INDEX` statements, by hand
(the exact DDL is in `pkg/store/migrations/0036_recall.up.sql`).
