# Memory lifecycle

Deletes are transactional soft deletes. Each operation stamps one batch UUID,
writer kind and owner, including move-source tombstones and approved deletes.
There is no purge operation or purge job. A legacy tombstone can have no batch.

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
for fresh confirmation on a mismatch; do not retry automatically.

Trash has an owner- and batch-bound continuation. Restore accepts a row or a
batch (optionally selecting members); restore-as requires exactly one row.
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
later moves or is deleted. This also applies to legacy unstamped tombstones.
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
Refusals, rollbacks and pending proposals do not publish content notices.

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

The direct parent coordinator receives a queued executor notice when the
remote launch state is uncertain, even with `notify=result`. The notice names
the child and says unfinished assignments were not automatically released;
it is not a terminal settlement. After restart the daemon can also surface a
closed remote child with held work. There is at most one notice for a launch's
uncertainty and one for its uncertain close. An idle parent can be woken;
a busy or budget-held parent keeps the notice queued for normal delivery.

The parent coordinator should inspect the child and the task ledger using its
normal subtree and ledger authority. Before releasing or reassigning work,
verify the complete execution boundary stopped and cannot resume, and check
results and side effects. Then complete or release individual tasks with the
normal task tools. If a specific required action is outside the coordinator's
authority (for example, checking outside the executor boundary it can inspect),
escalate that action, not the ordinary child lifecycle. If stop cannot be
verified, keep the assignment held. Never fabricate a stop receipt.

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
