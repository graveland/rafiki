# Memory lifecycle

A memory key is one full ltree path, unique among an owner's live entries
(`memory_live_key` on `owner_user_id, path`). The final label is the display
name (`recall.Leaf` in Go, `subpath(path, -1)` in SQL); there is no separate
name column. A node may hold a memory and have descendants. Single-label
roots, `projects.<slug>`, `child.<id>`, and keys ending in `auto-load` cannot
hold a memory (`memory_key_shape` and `recall.ValidWritePath`). Instruction
entries are strict descendants of `user.auto-load` or
`projects.<slug>.auto-load`, as enforced by `instruction_root` and
`recall.ClassifyKey`.

Deletes are transactional soft deletes. Each operation stamps one batch UUID,
writer kind and owner, including move-source tombstones and approved deletes.
There is no purge operation or purge job. Legacy unstamped tombstones stay
in storage, but are excluded from trash and ineligible for all restore modes.

The actor comes from authenticated ingress, not the request. Named humans can
list their own trash, restore, or explicitly lift the normal 25-row limit.
For agents, bulk delete accepts up to 25 distinct IDs and refuses a set with any
invalid, missing, foreign or protected entry without distinguishing those cases.
The historical bare store interface counts submitted IDs instead. Child agents
cannot delete or rename trees. Top-level MCP agents may only do so below a
root at depth three or deeper, never in shared or protected namespaces. A pending
proposal blocks the whole write. A named human receives `actual_count` with
nothing deleted if a selected member is concurrently removed before its lock;
rows inserted after the selection snapshot are not selected. Recount and ask
for fresh confirmation on a mismatch; do not retry automatically. For tree
delete, list the target's parent at depth 1 with `MemoryPaths` and use the
matching node's `memories` as `expect_count`. This counts live memories at
and below the target, not tasks; the listing never includes the prefix node.
If the parent listing exceeds 200 nodes or the 16 MiB page budget, unpaged
`MemoryPaths` returns `InvalidArgument` without any rows. Use paged children
mode to find the target. For a target within the delete cap, a mismatched
`expect_count` returns the actual live count without deleting anything.

Trash has an owner- and batch-bound continuation. Restore accepts a row or a
batch (optionally selecting members); restore-as requires exactly one row and a full destination path.
Restore never overwrites. A move-source tombstone cannot be restored while its
linked destination is live. A rejected never-published placeholder is not
restorable. Restore is a new human write, not a replay of prior approval; old
approval and embedding metadata are cleared from the restored row. An
in-place restore keeps its row ID but clears the historical deleter and batch
stamp. It does not record a separate restorer or preserve that delete audit.
Restore-as to a different key creates a
new live row ID and retains the original tombstone at its old key, with its
original deletion audit and any original move link intact. The source's
separate restore link permanently consumes it: it is no longer listed in
restorable trash, and restoring it again is refused even if the replacement
later moves or is deleted. Missing, foreign and unstamped targets all return
not found; a batch selection containing one is refused atomically.
The restore response remains a count, batch and conflicts; look up the
requested destination key for the new ID.

Rename moves in place, invalidates embeddings and records member revisions. Undo
is an inverse batch, not a restore; divergence at either prefix refuses the
whole inverse. Task-aware rename includes task-only ledgers, notes and
resolutions, and keeps task handles and parent relationships. The empty,
disjoint destination and injective scope translation guarantee no handle,
alias or sibling-ordinal collisions. Undo compares task revisions, not task
position. `MoveMemoryTree` on Control requires a named user; the MCP
`memory_move_tree` verb only accepts top-level user-authenticated agents. A live-agent warning is advisory only; a caller holding the old slug can
recreate it after commit. The advisory applies only when the effective source
is exactly a project root (`projects.<slug>`), including when undoing a rename.
Rename refuses either endpoint in the `child` ledger namespace, even for an
offline child, or at `<ledger>.tasks` or a numeric task-note path. A full
ledger move keeps its notes on the same task. Notes use the exact owner,
ledger and hierarchical numeric handle, never a mutable task alias. Ordinary
nonnumeric memory paths such as `notes.tasks.ideas` can move or restore. A
numeric path that looks like a task note is conservatively treated as one:
older rows have no explicit marker distinguishing a note from such a collision. Restore refuses a task note if
its original association no longer exists or the task has moved since the
delete. Restore-as may give a note a different name for the same task, but
cannot detach it or attach it to another task. For an unrooted-note rename
refusal, the structured receipt names only the first offending key in row-ID
order. It is not an exhaustive list; a refusal writes and notifies nothing.

Owner namespace lock comes first, then any ledger locks, then row locks in UUID
order (across both relations); the embedding indexer also takes memory row
locks in UUID order. Pool checkout and lock waits are bounded to five seconds;
statements are bounded to 15 seconds. Bulk/tree delete, rename, inverse and
restore each have a 30-second budget spanning checkout, statements and the
commit attempt, followed if needed by up to five seconds of rollback cleanup.
Supported PostgreSQL versions also enforce a transaction limit on the server.
A pre-commit timeout is a known refusal; an error during commit can leave the
outcome uncertain. During a lifecycle
write, other writes by the same owner may wait or time out. Other owners have
independent namespace locks. Run a large rename when same-owner writers are
quiet; after a timeout or uncertain response, inspect both endpoints and trash
before deciding whether to retry explicitly. Do not split an atomic rename
into a move into an already-populated destination. For cleanup or restore, use
smaller disjoint subtrees or explicitly selected members only when independent
commits are acceptable. There is no automatic retry of a user mutation. DB-backed `task_update`
resolves handles and aliases in the same transaction that changes task state
and saves resolution memories. Control's status-only task update shares the
lock but has no resolution field. The in-memory task ledger does not open a
PostgreSQL connection. A short child-exit task sweep cannot wait indefinitely
behind a lifecycle write. The daemon revisits durable exited-child rows with
unfinished assignments in bounded pages at startup and periodically, after the
recovery walk. Each pass advances across up to eight 16-assignee pages within
its ten-second budget. A confirmed local stop or definitive local refusal can
be marked exited without overwriting a newer row. Unclassified recovery errors
retain restart eligibility. The sweep skips live children, executor-loss
relaunches, pending or active resumes, and open rows owned by another daemon.
The task transaction rechecks ownership, exit status and live leases.
Refusals, rollbacks and pending proposals do not publish content notices. A
proposal that is made, replaced or decided publishes a `proposal` change without
text to the owner's own streams, and nothing to child watches.

### Assignments on remote exit and close

Automatic release requires durable evidence that the old launch stopped and
cannot resume. An acknowledged exit of a non-respawning daraja script can be
recorded. A Claude process exit or shutdown response does not prove that its
host cannot respawn or restart. Disconnect, missing executor status, a recycled
process group ID, and an attempted reap are not proof. `rafiki close` finalizes
the daemon record; it is not a remote stop receipt. An uncertain remote
assignment keeps its assignee and state across restart and close, possibly
indefinitely. This is intentional: releasing it prematurely could assign the
same work to two workers.

A database-backed daemon can queue a lifecycle notice for an open, same-owner
**direct** parent (including an ownerless direct lineage), even with
`notify=result`. It reports remote uncertainty, an unverified wrapper exit or
close, or a transient local auto-resume failure. A local failure does not mark
the child terminal or change its retry eligibility. The daemon records one
uncertainty, one separate wrapper-exit observation, and one uncertain close per
remote host launch. The uncertain close notice is sent only for a closed child
that still holds unfinished assignments, by the exited-assignment sweep;
closing a child that holds none, singly or with `rafiki close` on every exited
child, queues nothing. Boot ignores historical exited rows without unfinished
assignments unless they have an unresolved launch intent.

The ordinary exit settlement is separate: the parent gets the observed outcome
with the stored result, or the applicable stderr tail. Connected top-level MCP
sessions of the worker's owner still get the ordinary settle notification, not
a coordinator inbox notice. There is no coordinator inbox without direct
lineage, or across owners or to a closed parent. Self-kill still suppresses the
ordinary settle for the initiating audience where that outcome is already
known; it does not suppress independent remote uncertainty. An uncertainty
observation can arrive before or after the ordinary result or exit fragment;
none of the wrapper outcome, process code, or stop attempt proves that a
respawning remote execution stopped. If the durable settle insert fails, the
ordinary event buffer can still deliver it live without replay durability.
Prompt-mode settle fallback respects a budget hold. Its volatile queue is
capped at 64 fragments per parent and can drain after an idle resume on the
same daemon. Close discards it, and it does not survive a daemon restart.

The durable notice and its dedup entry commit together. Live wakeup (plus a
roughly five-second reconciliation poll) is part of the memory-watch refresh
loop, after budget seeding. It needs an idle parent on its serving daemon and,
for a leased fundi parent, that daemon's lease. A busy parent is rechecked; a
budget-held prompt stays pending until the hold clears. An exited parent can
replay notices on resume; if it never resumes, or closes, a queued notice may
never be delivered. Script coordinators pull available inbox rows via `Receive`.
On enqueue failure the daemon makes up to two delayed retries; a later boot or
the closed-assignment sweep can re-observe qualifying uncertainty, but a crash
before observation, continued outage, or an unavailable recipient can lose a
notice. There is no delivery guarantee.

A managed executor host launch requires a random generation committed before
its launch RPC. It is not a stop receipt. After a failed attempt that may have sent the RPC, the daemon exposes an
unresolved child for inspection or close, including after restart. It never
automatically relaunches that intent. A definite pre-RPC failure can be
retried. Closing releases the sibling name, not the execution boundary; verify
stop and side effects before starting replacement work. In-host Claude process restarts are part of the same
host launch. An incomplete first spawn is not resumable from its intent alone.
If the database loses both a fresh reservation's commit acknowledgement and
confirmation of its cleanup, the spawn error names the allocated child ID,
says that the reservation status is uncertain, and confirms no launch RPC
was sent. The reservation may hold the name without appearing in the current
daemon's list until boot reloads it. Inspect and close it if present before
retrying. The daemon does not create a live in-memory child or publish a
remote-start observation from an unconfirmed database write. A lost relaunch compare-and-swap
acknowledgement may also leave the daemon with an old launch key: further resumes
may be refused until boot reloads the durable intent. Neither case authorizes an
automatic retry or proves stop.

The coordinator should use its normal authority to inspect the child
(`agent_list`, `agent_view`), its assigned work (`task_list`), and any executor
or jobs it can access, and manage the child with ordinary subtree operations.
Before releasing or reassigning, verify the execution boundary stopped and
cannot resume, and check results and side effects. Then complete or release
individual tasks. Kill and close alone are not independent verification.
Executor connection status and workspace/job tools do not expose a complete
remote process tree or necessarily cover detached work. Escalate only that
specific missing evidence or unavailable operation; keep the assignment held
if stop cannot be verified. Never fabricate a stop receipt.

The startup readiness probe has a five-second deadline. A missed response can
produce one specific notification, not a claim of death. Ready-on-spawn
runtimes do not wait for a response they are not expected to send.

A DB-backed daemon can also notify the direct parent when a managed Fundi or
Claude child using `notify=result` reports working but **no model output or
tool milestone has been observed** for ten minutes. The daemon measures known
turn activity at child-output ingress, not heartbeat age. Before the first advisory, new observed work restarts the interval.
There is at most one advisory per turn, even if work later resumes or that
turn enters and leaves a known UI, batch, or compaction wait. Those waits
pause the measurement; returning to work starts a fresh interval. A disconnected
relay is excluded; a changed connection restarts the interval when sampled.
If a budget hold is seen at the check, no new notice is generated, and clearing
a hold restarts the interval. The notice
is a timestamped, non-steering prompt, deduped while one for that worker is
pending or unconfirmed; recipient ownership, idle, lease and budget gates
still apply. Tool milestones are start and completion: the managed Fundi runtime
has no trustworthy incremental tool-output event on this path, so silent tools
can still trigger the advisory. The timer is in-memory. On an enqueue error or
lagging persisted status, the daemon allows one retry per failure class after a
second, at most three attempts total, only while the same observation is
current. New progress cancels a pending retry. If the retry for a class is
exhausted, the daemon logs the failure and sends no out-of-band prompt.

A silent tool or provider can be healthy; a loop emitting output may still
be stuck. This signal does not detect script, native thread or detached job
progress. It cannot establish a stop or authorize reassignment. If the
coordinator needs a stronger guarantee, use operation-specific deadlines or
an explicit progress checkpoint from the worker, and inspect the child,
executor and tasks within normal authority.

Small non-lift deletes of `projects` and `projects.<slug>` emit exact per-key
notices from the committed receipt; anchor keys are human-only. Other small
non-lift tree deletes keep the aggregate root notice. For lifted operations
and restores of more than 25 memories, persistent child watches instead get a
fixed refresh prompt, with no member text, keys, counts, or writer. For each
operation, one inbox row per affected live, same-owner child is enlisted in the
mutation transaction; multiple matching prefixes do not multiply rows. Matching
uses the actual visible affected paths (both endpoints of a rename), not the
operation root. Wake failures do not undo committed writes: the daemon reconciles
pending refreshes, and normal durable inbox replay handles restart. Pending
refreshes coalesce at delivery and are not subject to ordinary fragment caps.

WatchTree reserves room for the complete matching visible batch. When there is
not enough room, it disconnects with ResourceExhausted and the client must
resnapshot. The normal 25-row mutation cap has no secondary human-lift cap.
Undo above 25 memories plus tasks requires its own explicit `lift_caps`; it
never inherits lift from the original operation. Inspect state after a timeout
or ambiguous outcome; do not automatically retry a mutation.
