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
proposal blocks the whole write. Check counts again before acting on a mismatch.

Trash has an owner- and batch-bound continuation. Restore accepts a row or a
batch (optionally selecting members); restore-as requires exactly one row.
Restore never overwrites. A move-source tombstone cannot be restored while its
linked destination is live. A rejected never-published placeholder is not
restorable. Restore is a new human write, not a replay of prior approval; old
approval and embedding metadata are cleared from the restored row. An
in-place restore keeps its row ID. Restore-as to a different key creates a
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
recreate it after commit.

Owner namespace lock comes first, then any ledger locks, then row locks in UUID
order (across both relations). Pool checkout and lock waits are bounded to
five seconds; statements are bounded to 15 seconds. DB-backed `task_update`
resolves handles and aliases in the same transaction that changes task state
and saves resolution memories. Control's status-only task update shares the
lock but has no resolution field. The in-memory task ledger does not open a
PostgreSQL connection. Refusals, rollbacks and pending proposals do not publish content notices.
The project roots `projects` and `projects.<slug>` emit exact per-key delete
notices from the committed receipt; anchor keys are human-only. Other delete
trees emit an aggregate root notice. An individual operation emitting per-key
notices is bounded to 100 members even with lift (at most 200 events for a move).
For larger project cleanup use child prefixes or select ID batches of up to 100;
aggregate-only tree deletion may lift beyond 100. If a lock or statement times
out, inspect the current tree before attempting a narrower cleanup. A timed-out
mutation is never automatically retried.
