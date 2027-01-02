# Deploying rafiki for real

[Installing rafiki](install.md) covers one machine: `rafiki setup` puts the
database, daemon and executor on your laptop, and everything talks over a unix
socket. This page is for the other shape: a daemon on a server (a VM or
Kubernetes) that several people, executors and integrations reach over the
network.

There is no `rafiki setup` for this. On Kubernetes, the Helm chart in
[`chart/`](../../chart/README.md) deploys the daemon, with either an
external PostgreSQL or `postgres.mode=embedded` (the daemon's own server on a
PersistentVolumeClaim). Elsewhere you run the pieces yourself; this page lists
what they need.

## The pieces

```
  laptops ── rafiki / web UI / SDK ──┐   Connect + proxy faces, TLS, bearer tokens
                                     ▼
  senders ── rafiki-hooks ──────▶  rafikid ──────▶ PostgreSQL
  (GitHub, Gitea, devices)           ▲  ▲          (vector, pg_textsearch)
                                     │  │
        executors dial IN over TLS ──┘  └── LLM providers (Anthropic, OpenRouter, …)
        (VMs, containers, laptops)
```

| Piece | Where it runs | Needs |
|---|---|---|
| PostgreSQL | managed or self-run | version 18 or newer; two extensions for recall search (below) |
| `rafikid` | one process per daemon identity | the database, TLS cert, provider keys |
| executors (`rafiki executor serve`) | wherever agents should work | outbound TLS to the daemon, an enrollment token |
| `rafiki-hooks` | optional, internet-facing | the daemon's URL and a narrow token |
| clients | anywhere | a profile naming the daemon and a token |

Executors and clients always dial the daemon; the daemon never dials them.
Executors can therefore sit behind NAT or inside a VM with no inbound ports.

## Daemon configuration

Put non-secret daemon settings in [`rafikid.toml`](../reference/rafikid-config.md)
under `$XDG_CONFIG_HOME/rafiki` (usually `~/.config/rafiki`). The process
environment takes precedence over `service.env`, then `rafikid.toml`, then
the reader's default. Keep credentials such as `PGPASSWORD` in the process
environment or `service.env`, never in TOML.

`rafiki service install` records nonempty shell exports for `RAFIKI_DB`, `RAFIKI_PROXY_LISTEN`,
`RAFIKI_PROXY_KINDS`, `RAFIKI_URL`, and `RAFIKI_DEFAULT_MODEL` in TOML. An
external DSN's password goes to `service.env` as `PGPASSWORD`. A conflict
with an existing TOML value stops the install before the unit is rewritten;
edit `rafikid.toml` or unset the conflicting shell variable. An existing unit
can still override TOML with settings baked into that unit; the daemon logs the
names of environment overrides at startup. Reinstall does not read the old unit.
Before reinstalling, explicitly persist values that exist only in that unit.

Run `rafikid config show` (`-j` for JSON) to inspect this invocation's values
and sources without printing credentials. It does not query the running daemon. Run `rafikid config migrate` to move registered
settings out of `service.env`; if values conflict, resolve the differences and
try again. Restart the daemon to apply configuration changes.

## PostgreSQL

`rafikid` caches per-conversation token totals in memory for spend displays and
subtree budget checks. Its own usage writes invalidate the cache at once. Writes
from another daemon, DB-backed standalone fundi or direct SQL do not: the
daemon serves the cached total for up to five minutes after it was read, so
spend and budget checks can lag such a write by that long. Restart the daemon
to see an offline usage correction immediately.

`rafikid` refuses to start without `RAFIKI_DB`: history, cost accounting, the
task ledger, user identity, the executor plane and conversation leases all live
in the database, so there is no database-less mode. (The `embedded` mode is a
single-machine install - `rafikid` runs its own PostgreSQL there; see [Installing
rafiki](install.md#the-embedded-database). A server deployment uses a real
database, below.)

- **PostgreSQL 18 or newer.** The schema defaults every id to `uuidv7()`, which
  is PostgreSQL 18's own function and ships with no shim here, so an older server
  fails at the first migration. (`NULLS NOT DISTINCT`, which the schema also
  uses, only needs 15.)
- **Extensions `vector` and `pg_textsearch` are needed for recall SEARCH only.**
  Both are untrusted extensions, and `pg_textsearch` must be in
  `shared_preload_libraries`. The recall migration creates them when the server
  has them available, but that needs superuser and the daemon's role does not
  need to be, and in production should not be, one - so have a superuser
  `CREATE EXTENSION` both before `rafikid migrate`. Without `pg_textsearch` the
  daemon runs and memory put/get/tree/delete work, but recall search is off -
  `Recall` and `RecallBackfill` answer Connect `Unavailable` ("recall search
  needs the pg_textsearch extension, which this database does not have") and the
  recall indexer and summarizer do not run. Without `vector` alone, recall
  search is BM25-only and embeddings are skipped.
- **They must exist BEFORE the first `rafikid migrate`.** The recall migration
  picks the schema's shape once - `vector` embedding columns and the three bm25
  indexes where the extensions are present, `bytea` placeholders and no bm25
  indexes where they are not - and nothing re-runs it later. Install `vector` or
  `pg_textsearch` after that first migrate and the startup probe reports them
  present, so the daemon does not take the degraded path, while the tables keep
  the old shape: recall search then fails at query time. Nothing converts such
  an install automatically: it needs `ALTER TABLE ... ALTER COLUMN embedding
  TYPE vector` on each of `memory`, `conversation_window` and
  `conversation_summary`, plus the three bm25 `CREATE INDEX` statements, run by
  hand - the exact DDL is in `pkg/store/migrations/0036_recall.up.sql` - or a
  database migrated from empty.
- **rafiki needs no TimescaleDB; the migrations create ordinary tables.** A
  database that still holds TimescaleDB's three tables -
  `conversations.conversation_turn`, `openrouter.broadcast` and
  `conversations.raw_http_request` - is converted by migration `0068`. That is a
  stop-the-daemon step with its own backup, disk, pre-flight and rollback story:
  see [Removing TimescaleDB](#removing-timescaledb).
- **The daemon owns the schema.** `rafikid migrate` brings the database to the
  head of the embedded migration chain. It is idempotent, and concurrent callers
  are serialized by an advisory lock, so two daemons booting together apply it
  exactly once. The daemon itself migrates **only with `--dev`**
  (`cmd/rafikid/main.go`); a production daemon started without it runs against
  whatever schema is there and fails loudly on the first write a new column
  needs, so run `rafikid migrate` as its own step.
- **`rafikid migrate` refuses a database a daemon uses.** A running daemon keeps
  writing with the schema it was built for. Migrate refuses when this host's
  daemon answers on its control socket and the target is the embedded database,
  or when any connection to the target reports `application_name=rafikid`, which
  every daemon's pool sets (so this catches external databases and daemons on
  other hosts). Stop the daemons first; `--force` migrates anyway.
  `rafiki service refresh` stops the daemon before it migrates.

### Backups

`rafikid db backup <path>` writes a `pg_dump -Fc` archive over the wire (the
connection rides `PG*`, never argv), and `rafikid db restore <path> --force`
puts one back. For a configured `RAFIKI_DB` both need a `pg_dump`/`pg_restore` on
the daemon host's `PATH`: `pg_dump` is refused when it is older than the server
(it cannot dump a newer one), and `pg_restore` must be new enough to read the
archive it is given. The embedded server needs neither: its own tree ships them,
at its exact major, and they are what run. A physical copy of the data directory
(`--format txz|tgz`) is a different thing, embedded-only, chosen only explicitly,
and stops that server for the duration.
A physical operation ignores use claims and holds the cluster lock through
shutdown, copy or swap, and recovery. An interrupt can abort the archive work or
prevent the swap,
but it does not cancel a shutdown already in progress or the bounded restart
of the original database. This explicit downtime is separate from automatic
restarts for updated binaries or tuning. The daemon and `rafikid` commands that
open pools via `RAFIKI_DB=embedded` take a shared use claim before provisioning
and keep it until their pools close. Automatic restarts are deferred while a
claim is held, including before the daemon's control socket is ready. Logical
backup and restore keep the claim until their client exits. Direct connections
and `rafikid db psql` sessions that exec into `psql` do not hold a use claim.

For logical backups and restores, both the connection checks and the client
programs ignore ambient `PG*` defaults such as `PGHOST`, `PGUSER`, and
`PGSERVICE`. Name the target in `--db` or `RAFIKI_DB`. If no host or address is
specified, the client uses the host or socket directory and port selected by
the connection check rather than libpq's build-time defaults. The check shares
its `~/.pgpass` password only when the resolved DSN has no password and names
neither `host` nor `hostaddr`. It passes that password in the client's
environment, never on the command line. For explicit targets, the check and
client look up any needed password independently.

Logical backup and restore refuse `hostaddr` without `host`. If you set both,
use the same single numeric IP address for each, for example
`host=192.0.2.10 hostaddr=192.0.2.10`. To connect by hostname or use a host list,
set `host` and omit `hostaddr`. This keeps the check and client from dialing
different servers.

The restore is `pg_restore --clean --if-exists --single-transaction`, plus
`--no-owner` only when the connecting role is not a superuser (see Ownership
below): every object the ARCHIVE contains is dropped and recreated in one
transaction, so a failure rolls back, and everything the archive does not contain
is left alone. It destroys what it covers, so `--force` is required; a run
without it only names the database it would replace.

**A post-`0068` dump needs no extension hook, given the right target.** Since
`0068` the archive holds ordinary tables, so `pg_restore --clean` never meets the
`ALTER TABLE ONLY` statement TimescaleDB refuses. Two conditions come with that:

- **The target must be empty or already past `0068`.** Restoring over a database
  migrated before `0068` makes `--clean` drop and recreate that database's own
  TimescaleDB tables, which fails on `ALTER TABLE ONLY` however ordinary the
  archive is. Restore into a fresh database, or migrate the target to `0068`
  first.
- **The archive can still carry `CREATE EXTENSION timescaledb`.** A dump taken
  while the SOURCE still had the extension installed contains that statement, so
  a target database without it needs the extension files on that server and a
  role allowed to create it - an existing database is no different from a fresh
  one here. A dump taken after the extension was dropped carries no Timescale
  object at all.

**A dump taken BEFORE `0068` is restored by hand.** It still holds hypertable
definitions and the extension's own catalog, so it restores only into a server
that has `timescaledb` installed, at the same extension version, and only with
the extension's hooks around `pg_restore`. `rafikid db restore` no longer runs
them - the previous release's does, and that is the simplest rollback. By hand it
is `pg_restore`'s own flags with the two calls bracketing them, as a superuser
against the target database (the hooks are superuser-only), and with the post
call in a shell `trap` so that it runs even when `pg_restore` fails or you
interrupt it: `timescaledb_pre_restore()` leaves `timescaledb.restoring` set for
every later session on that database until it does.

```sh
#!/bin/sh
# Restore a pre-0068 dump into the target database. Run as a superuser: set DSN
# to that database's superuser connection string, or RAFIKI_DB to it.
set -u
DSN=${DSN:-${RAFIKI_DB:?set DSN or RAFIKI_DB}}
DUMP=/var/backups/rafiki/rafiki-pre-0068.dump

psql "$DSN" -X -q -v ON_ERROR_STOP=1 -c 'SELECT timescaledb_pre_restore();' || exit 1

posted=0
post() {
    [ "$posted" = 1 ] && return
    posted=1
    psql "$DSN" -X -q -c 'SELECT timescaledb_post_restore();'
}
trap post EXIT
trap 'exit 130' INT TERM HUP

# The flags `rafikid db restore` would have used. --no-owner is passed only when
# the connecting role is NOT a superuser, and this bracket needs one, so it is
# omitted here: the archive's OWNER TO statements put the original owners back.
rc=0
pg_restore -d "$DSN" --clean --if-exists --single-transaction "$DUMP" || rc=$?
exit $rc
```

`--single-transaction` is what makes a failed restore leave the database as it
was; `--clean --if-exists` drops what the archive replaces, and the `trap` is
what keeps the database usable afterwards - it covers a dropped ssh session too,
which is why `HUP` is in it. Run `rafikid migrate` against the restored database
next - that is the step that makes its tables ordinary.

**Ownership is the connecting role's, decided rather than constant.** `pg_restore
--no-owner` makes that role the owner of everything it creates, so a superuser
restore does not pass it: the archive's `OWNER TO` statements put the original
owners back, which for an in-place restore is the daemon's unprivileged role. A
dump restored by a superuser *with* `--no-owner` hands the whole schema to the
superuser, and the daemon then gets `permission denied` on its first query -
during an incident. If the archive names a role this server does not have, the
restore fails whole rather than reassigning.

**A dump restore that creates extensions is a superuser operation**, and that is
not only a fresh database: the archive creates the untrusted `vector` and
`pg_textsearch` extensions (and `--clean` drops the target's first), and only a
superuser may create those, so a non-superuser attempt fails at that
`CREATE EXTENSION` and rolls back. While the source still has `timescaledb`
installed, its archive carries that extension too, with the same consequence on
any target that lacks it.

**Stop every daemon on the database first**, dump restores included: a restore
replaces tables a running daemon keeps writing to, so those writes are lost and
the rows it adds afterwards need not match the restored schema. `rafikid db
restore` refuses to start while a local daemon answers on its socket for that
reason, and `--force` is the acknowledgement.

### Upgrading agent context storage

Stop **every daemon sharing the database** before running `rafikid migrate` through
`0100` and `0101`. `0101` validates the composite foreign key for the active pin
launch against the existing `conversations.child` rows. The column add takes
`ACCESS EXCLUSIVE` on that table and the transaction holds it through FK
validation and commit, blocking even reads. Size the maintenance window on a
representative restored copy. Do not restart daemons until migration succeeds.

`0100` refuses if a child has multiple open compactions (including `failed`).
Reconcile those operations explicitly while quiesced, then retry; migration does
not choose a winner. Do not rewrite already-applied migrations. A snapshot made
by a development build before versioned launch snapshots is not a verified
empty launch: reads refuse it. Keep its generation until reconciliation proves
it unreachable; build a new checked artifact for a new launch, not for an old
runtime.

Pin admission reserves space for the fixed text, both headings and all fallback
markers. A legacy development pin set admitted without that reserve can still
fail to render if fixed text and mandatory markers cannot fit together (or if
it already exceeds the pin count). Reconcile pending pins explicitly before
relaunch in that case; fixed instructions are never truncated or silently
removed. Batch admission may demote oversized resolved memory to an over-budget
marker; explicitly supplied spawn memory must still resolve. Reconciliation of
pending pins does not prove a staged generation is unreachable or authorize
deleting its launch snapshot.

A newly secret value that spans the rendered pin section can cause that section
to be replaced with a checked withheld marker. This is distinct from an empty
launch. A child ID that now matches a secret is omitted from new pin snapshots
but remains the internal routing key. Older snapshots are not rewritten;
recheck them before display or re-delivery.

### Compacting stored request prefixes

Stop every daemon sharing the database and any running compactor before
running `rafikid migrate`. It applies all pending migrations carried by the
binary. The `0088` prefix lookup index build
takes a `SHARE` lock on `conversations.conversation_turn` that blocks capture
and compactor writes for the duration of the build. When `0089` is pending,
it validates the new check constraint against **all existing**
`conversations.event_log` rows before retention can run. The `ALTER TABLE`
holds `ACCESS EXCLUSIVE` on the event log, blocking readers and writers.
Time both the `0088` index build and the `0089` validation on a representative
restored backup to size the maintenance window.

On macOS, `rafiki service stop` unloads the launchd job and waits for it
to disappear, keeping its plist installed. For a pre-upgrade backup, stop
the daemon rather than uninstalling it: `rafiki upgrade` can then recognize
the installation, migrate the database, and restart the service. To resume
without upgrading, use `rafiki service start`.

Migration `0090_event_retention_cursor` is metadata-only: it creates a
singleton durable cursor for resuming interrupted retention sweeps. It does
not validate, scan, or rewrite `conversations.event_log`. Apply it before
starting a daemon that uses the cursor.

Migration `0091` adds two partial replay-anchor indexes. Run pending migrations
with daemons stopped; `0091` builds the indexes transactionally, scans the
existing event log for each index, and locks out writers during the builds.
Allow time and disk space for the index builds on a restored copy before
deploying a large log.
Neither migration rewrites the event rows. The down migrations remove the
added schema only; they cannot restore events already pruned.

**Upgrade all readers before allowing any writer to store split prefixes or
event references, or running the backfill.**
Replace all old daemon binaries before starting any upgraded daemon. Start
the upgraded daemons after migration; they can stay online during compaction.

Migration `0088` reserves `conversations.conversation_turn_prefix_content_idx`.
It accepts the expected usable keyed index or replaces the expected usable
content-only index. It refuses an invalid or incompatible object at that name.
If migration reports a conflict, keep daemons and the compactor stopped and
inspect the object in the target database with `rafikid db psql` before
changing anything. Use the same search path and quoting as the `0088` guard:

```sql
BEGIN READ ONLY;
SET LOCAL search_path = pg_catalog;
SET LOCAL quote_all_identifiers = off;
SELECT c.oid::regclass AS object_name, c.relkind, c.relispartition, c.reloptions,
       i.indrelid::regclass AS indexed_table,
       i.indisvalid, i.indisready, i.indislive, i.indisexclusion,
       pg_get_indexdef(i.indexrelid) AS definition,
       COALESCE(
           i.indrelid = to_regclass('conversations.conversation_turn')
           AND c.relkind = 'i' AND NOT c.relispartition AND c.reloptions IS NULL
           AND NOT i.indisexclusion AND i.indisvalid AND i.indisready AND i.indislive
           AND pg_get_indexdef(i.indexrelid) = (
               'CREATE INDEX conversation_turn_prefix_content_idx ON conversations.conversation_turn'
               || ' USING btree (conversation_id, prefix_key, created_at DESC, id DESC)'
               || ' WHERE ((prefix_content IS NOT NULL) AND (prefix_key IS NOT NULL))'
           ), false
       ) AS shipped_keyed_index
FROM pg_class AS c
LEFT JOIN pg_index AS i ON i.indexrelid = c.oid
WHERE c.oid = to_regclass('conversations.conversation_turn_prefix_content_idx');
ROLLBACK;
```

No row means the name is free; a row with no index definition means the name
belongs to a different kind of relation. `shipped_keyed_index` is true only
when the index meets the guard's catalog checks and the deparsed definition
matches exactly, including the predicate and the absence of non-default
operator classes or collations. The accepted content-only index also reports
false; `0088` checks that variant separately when the migration is pending.
If `0088` is pending, have the database owner review the object's provenance
and dependencies. Only remove a confirmed disposable leftover index after that
review, with a verified backup and all writers stopped, then rerun
`rafikid migrate`. For an unknown or independently managed object, resolve the
conflict with its owner before retrying; do not drop or rename it just to make
migration pass. Do not edit migration records to bypass a refusal.

A pre-release database already stamped with `0088` does not rerun the guard:
migrations are skipped by version number. Before resuming daemons or
compaction, require a row with `shipped_keyed_index` true from the inspection
above. If it returns no row or false, do not rely on rerunning `rafikid migrate`
to repair it. Keep writers stopped and arrange a reviewed repair with the
database owner that installs and verifies the shipped index, or restore a
verified compatible pre-upgrade backup and upgrade from it. A restore discards
all writes made after the backup.

A database already stamped with an interim pre-release `0089` also skips
that version. Rerunning `rafikid migrate` does not install the shipped
[`0089_event_log_message_ref.up.sql`](../../pkg/store/migrations/0089_event_log_message_ref.up.sql).
With daemons still stopped, verify the catalog in the target database before
starting the upgraded binaries. Run the following inspection on the target
using `psql` and on a fresh scratch database on the same PostgreSQL major
version migrated with the shipped SQL. The queries only read system catalogs;
they do not read event payloads, apply DDL, or change migration records.

```sql
BEGIN READ ONLY;
SET LOCAL search_path = pg_catalog;
SET LOCAL quote_all_identifiers = off;
SELECT attname AS column_name, format_type(atttypid, atttypmod) AS data_type,
       attnotnull AS not_null
FROM pg_attribute
WHERE attrelid = to_regclass('conversations.event_log')
  AND attnum > 0 AND NOT attisdropped
  AND attname IN ('payload', 'ref_conversation_id', 'ref_node_id',
                  'ref_ts_seconds', 'ref_ts_nanos')
ORDER BY attname;

SELECT conname, contype, convalidated, pg_get_constraintdef(oid) AS definition
FROM pg_constraint
WHERE conrelid = to_regclass('conversations.event_log')
  AND conname = 'event_log_payload_or_ref';
ROLLBACK;
```

Expect five nullable columns (`not_null` is false): `payload` is `jsonb`,
`ref_conversation_id` and `ref_node_id` are `uuid`, `ref_ts_seconds` is
`bigint`, and `ref_ts_nanos` is `integer`. Require one validated check
(`contype = 'c'`, `convalidated` is true) with the same definition as the
fresh scratch database, including the inline-versus-reference alternatives,
timestamp bounds, and allowed reference event types. A missing object or
mismatch is not safe to ignore: replay can fail even for inline rows.

For an incompatible disposable database, discard it and migrate a freshly
created database with the shipped binary, then verify the catalog again.
For a retained database, keep writers stopped and arrange an explicit recovery
reviewed by the database owner: either a repair that preserves data and
verifies the resulting schema, or a restore from a verified compatible
backup followed by any pending upgrades and the same catalog check. A restore
discards writes after the backup. Do not edit migration stamps or rewrite
stored rows to bypass the check.

`rafikid db compact-prefixes --dry-run` counts candidates without rewriting
turns or reading large envelope payloads. Run `rafikid db compact-prefixes`
to deduplicate legacy envelopes on completed turns and fill in missing
comparison keys. It pages by the primary key and commits one bounded batch
at a time. `--batch` defaults to 200 turns, not a byte or memory limit. The
command holds decoded and reconstructed envelope data in memory, which can
be several times the on-disk size. Start with a smaller batch, such as
`--batch 10`, when envelope sizes are unknown or unusually large; use
`--batch 1` to minimize memory use. A single large envelope still has to fit
in memory. The command reads, reconstructs, and verifies each rewritten
envelope and writes replacement rows and parts. Allow time and disk space
for that work and the WAL it generates. Writing inherited keys also rewrites
turn rows and their index entries, even when no envelope is stored, and
generates WAL. There is no fixed runtime estimate: batch time depends on
candidate density and how closely turn IDs follow creation time. Sparse
candidates can require scanning many rows, and IDs that do not follow creation
time can widen the inheritance scan. Monitor compactor progress, database
latency, free disk space, WAL generation, and replication lag (if applicable).
Stop and resume the compactor if the load exceeds your operating limits.
An embedded run holds a use claim for its duration, so a PostgreSQL binary
or tuning restart must wait until compaction releases it.

Pending and error turns are left alone because they can receive late writes.
JSON `null` envelopes stay keyless. A completed turn without an envelope stays
keyless unless its nearest stored predecessor envelope is complete, keyed,
and has the same non-NULL routing prefix hash. The compactor reads back the
stored envelope and its parts inside the batch transaction and checks that they
reconstruct the source JSONB. JSONB normalizes numbers, so live and backfilled
comparison keys or part addresses can differ for equivalent wire content. The
routing prefix hash is not changed. The before/after byte counts cover only
rewritten `prefix_content`, not parts, indexes, or reclaimable disk space. The
starting and final inventories separately count keyless, non-complete turns
with stored prefix content and estimate its stored size. These rows and their
raw prefix content survive both compaction and `VACUUM FULL`.

If an envelope is invalid or fails reconstruction, the batch rolls back and
previous batches stay committed. Record the reported turn ID and inspect its
status, envelope type (`jsonb_typeof(prefix_content)`), and key presence with a
read-only query on a protected backup or copy. Do not share raw envelope data
or delete, clear, or re-key the row or any part to bypass the failure. Resolve
the underlying data issue before rerunning; a rerun skips committed keyed rows.

There is no supported schema downgrade command. To roll back, stop all
daemons and the compactor, and restore a verified pre-upgrade backup that is
compatible with the older binary. **Restoring a backup discards all writes
made after it.** Take the backup immediately before upgrading, after stopping
all writers, to minimize the writes you would lose on rollback. The `0087`
down migration's refusal while keyed stored envelopes exist is a safety guard,
not a supported rollback workflow. Do not bypass the guard or point an older
binary at split data.

The `0090` down migration removes only the cursor state. After `0090` is
reapplied, the initialized cursor has no saved position and the sweep starts
from the beginning. A cursor-aware daemon needs the cursor table to run the
sweep. Dropping the cursor cannot restore pruned events or undo the reference
schema or prefix changes. Do not use down migrations as an operator rollback
workflow; restore a verified, compatible pre-upgrade backup as described above.

Ordinary autovacuum makes dead row and TOAST space reusable without stopping
the daemon. To return freed space to the operating system, stop every daemon
using the database before the following table rewrite, which takes an exclusive
lock and needs temporary disk space:

```sh
rafikid db psql -- -c 'VACUUM FULL conversations.conversation_turn'
```

### Removing TimescaleDB

rafiki no longer uses TimescaleDB. The migrations create ordinary tables, and
`0068` converted the three hypertables an older database still had. None of this
is needed to run rafiki: once the tables are ordinary, the extension has nothing
left to manage, and the daemon logs one WARN per start - and `rafikid migrate`
one after migrating - while `timescaledb` or `timescaledb_toolkit` is installed,
naming the statements in the second half of this section.

#### Converting the tables (`0068`)

**Stop every daemon writing to the database.** `0068` takes `ACCESS EXCLUSIVE` on
each of the three tables in turn and holds every lock until its one transaction
commits, so a daemon left running blocks the migration and loses whatever it
writes afterwards. TimescaleDB's background job scheduler keeps running once the
daemon stops; it can only cause a retryable deadlock. Readers delay it too - a
Grafana or FDW query on `conversations.v_turn` - so run it where that wait is
affordable, or fail fast: `PGOPTIONS='-c lock_timeout=30s' rafikid migrate --db
"$RAFIKI_DB"` aborts and rolls back rather than queueing behind a long query.

**Take a backup, and rehearse restoring it.**

```sh
rafikid db backup --db "$RAFIKI_DB" /var/backups/rafiki/rafiki-pre-0068.dump
```

`db backup` requires the path (it appends `.dump` when you give a name without an
extension) and writes it on the host that runs the command; `--db` names the
database explicitly, because every invocation loads `service.env` and that is
where `RAFIKI_DB` points. **This dump is a PRE-`0068` dump**: this release's
`rafikid db restore` cannot put it back, because it no longer runs TimescaleDB's
hooks. Rolling back means the previous release's `rafikid db restore --force`
(which still brackets the restore) or the hand procedure under
[Backups](#backups) - rehearse exactly that, before you migrate. A backup you
have not restored is not a rollback.

**Check what the conversion does not carry.** `0068` recreates a table's rows,
owner, ACL, comment, constraints, indexes and identity-sequence state, and nothing
else: `DROP TABLE` does not fail on a trigger, and a column ACL, a table
reloption, row security, a non-default replica identity, a publication
membership, a comment on an index or a constraint, and a sequence ACL are not
carried at all. Run this against the three tables and deal with whatever comes
back before migrating - re-apply it by hand afterwards, or move the object out of
the way:

```sql
WITH three AS (
  SELECT c.*
    FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
   WHERE (n.nspname, c.relname) IN (('conversations', 'conversation_turn'),
                                    ('openrouter', 'broadcast'),
                                    ('conversations', 'raw_http_request'))
)
SELECT 'column ACL' AS what, t.relname, a.attname AS object
  FROM three t JOIN pg_attribute a ON a.attrelid = t.oid
 WHERE a.attacl IS NOT NULL AND a.attnum > 0 AND NOT a.attisdropped
UNION ALL
SELECT 'table ACL', relname, array_to_string(relacl, ', ') FROM three WHERE relacl IS NOT NULL
UNION ALL
SELECT 'reloptions', relname, array_to_string(reloptions, ', ') FROM three WHERE reloptions IS NOT NULL
UNION ALL
SELECT 'row security', relname, format('enabled=%s forced=%s', relrowsecurity, relforcerowsecurity)
  FROM three WHERE relrowsecurity OR relforcerowsecurity
UNION ALL
SELECT 'replica identity', relname, relreplident::text FROM three WHERE relreplident <> 'd'
UNION ALL
SELECT 'publication', t.relname, p.pubname
  FROM three t JOIN pg_publication_rel r ON r.prrelid = t.oid
              JOIN pg_publication p ON p.oid = r.prpubid
UNION ALL
SELECT 'trigger', t.relname, g.tgname
  FROM three t JOIN pg_trigger g ON g.tgrelid = t.oid
 WHERE NOT g.tgisinternal
   AND NOT EXISTS (SELECT 1 FROM pg_proc pr JOIN pg_namespace pn ON pn.oid = pr.pronamespace
                    WHERE pr.oid = g.tgfoid AND pn.nspname LIKE '\_timescaledb%')
UNION ALL
SELECT 'policy', t.relname, p.polname FROM three t JOIN pg_policy p ON p.polrelid = t.oid
UNION ALL
SELECT 'index comment', t.relname, i.relname
  FROM three t JOIN pg_index x ON x.indrelid = t.oid JOIN pg_class i ON i.oid = x.indexrelid
 WHERE obj_description(i.oid, 'pg_class') IS NOT NULL
UNION ALL
SELECT 'constraint comment', t.relname, k.conname
  FROM three t JOIN pg_constraint k ON k.conrelid = t.oid
 WHERE obj_description(k.oid, 'pg_constraint') IS NOT NULL
UNION ALL
SELECT 'sequence ACL', t.relname, s.relname
  FROM three t JOIN pg_depend d ON d.refobjid = t.oid AND d.deptype IN ('i', 'a')
              JOIN pg_class s ON s.oid = d.objid AND s.relkind = 'S'
 WHERE s.relacl IS NOT NULL;
```

`table ACL` is the one row that is information rather than loss: `0068` regrants
the table's ACL verbatim. The rest is destroyed by the conversion. The
`_timescaledb` filter excludes any trigger TimescaleDB installs itself - an older
install's `ts_insert_blocker`, for instance, whose function lives in
`_timescaledb_functions` - so anything the query does return was added by hand.
Keep a `\d+` of each of the three as well: it is the cheapest before-and-after
diff.

**Size the disk for all three at once, from a measurement, not a formula.** Every
table is rewritten inside ONE transaction, so nothing is reclaimed until it
commits: all three old tables and their three new twins coexist for the whole run.
Compressed chunks are copied out decompressed into ordinary heap and TOAST, so the
new twin of a compressed table is larger than the table it replaces; the
indexes are rebuilt after the rows load; and every byte of the copy and of each
index build is WAL-logged too. No arithmetic on the current sizes is a safe bound,
because the expansion is not bounded by them. Measure instead.

Measure each table's uncompressed footprint - what it takes now, plus what its
compressed chunks need when they are expanded back into ordinary heap and TOAST.
`hypertable_compression_stats` reports no rows for a table that has never been
compressed, so that term is zero there:

```sql
SELECT format('%I.%I', h.hypertable_schema, h.hypertable_name) AS relation,
       pg_size_pretty(
         hypertable_size(format('%I.%I', h.hypertable_schema, h.hypertable_name)::regclass)
         + coalesce((SELECT before_compression_total_bytes
                       FROM hypertable_compression_stats(format('%I.%I', h.hypertable_schema, h.hypertable_name)::regclass)), 0)
       ) AS uncompressed
  FROM timescaledb_information.hypertables h
 WHERE (h.hypertable_schema, h.hypertable_name) IN
       (('conversations', 'conversation_turn'),
        ('openrouter', 'broadcast'),
        ('conversations', 'raw_http_request'));
```

That over-counts a compressed table by its compressed footprint, because the two
terms overlap - the direction to be wrong in. Add the three up, then add the new
indexes (built after the rows are loaded) and the WAL those copies and builds
write.

**Then size the volume from the rehearsal's measured peak, not from that sum.**
Sample the destination through the run - `pg_database_size(current_database())`
once a minute, or the volume's own high-water mark - and use that number with
headroom on top. The sum above is the estimate you check the rehearsal against; a
figure from another install is not a measurement of yours.

Check `max_wal_size`, archive and replication-slot headroom, and replica lag with
the rehearsal's peak in hand: it is gigabytes inside a single transaction.
`conversations.raw_http_request` is a debugging aid, so `TRUNCATE
conversations.raw_http_request` before the backup makes the dump, the rehearsal
and the conversion all cheap.

**Migrate.** `rafikid migrate --db "$RAFIKI_DB"`. `0068` is one transaction, so a
failure - a lock timeout, a row count that does not match, a volume that filled -
rolls the whole of it back and leaves the three tables exactly as they were. The
rollback writes no second copy: it logs an abort record and unlinks the
relfilenodes the copy created, so it gives that space back. The hazard is the copy
itself - a WAL volume that fills during it PANICs the server, and crash
recovery then needs the space back before it can finish; a data volume that
fills stops the copy with an ordinary error, which rolls the migration back.
That is what the measured peak and its headroom are for, and what the backup is
for.

**Start the daemon, then take the dump you would actually restore from.**

```sh
rafikid db backup --db "$RAFIKI_DB" /var/backups/rafiki/rafiki-post-0068.dump
```

It holds ordinary tables. While `timescaledb` is still installed it also carries
`CREATE EXTENSION timescaledb` (see [Backups](#backups)); after the extension is
dropped, a dump carries no Timescale object at all.

#### Dropping the extension

Optional. An installed extension is harmless once the tables are ordinary - the
daemon only warns - so leaving it in place is a supported end state.

**Keep the right backup.** The dump from the step above is the one to hold on to.
Every dump taken while `timescaledb` was installed carries
`CREATE EXTENSION timescaledb` and restores only into a server with the extension
files at the same version, so dropping the extension strands the older ones. Take
one more after the drop if you want an archive that needs nothing of TimescaleDB.

**rafiki never drops it itself.** Dropping the extension needs a superuser, and
the daemon's role deliberately is not one; the server may also hold hypertables
that are not rafiki's. `DROP EXTENSION` without `CASCADE` REFUSES while any
dependent object remains and names what it found, so the drop is blocked rather
than destructive - `DROP EXTENSION timescaledb CASCADE` is the destructive form,
and nothing here uses it. The checks below tell you whether the drop will be
blocked, and what it would name.

**The preload list is per CLUSTER; the catalog checks are per DATABASE.**
`shared_preload_libraries` is a server setting: taking `timescaledb` out of it and
restarting changes every database on that PostgreSQL cluster, while `pg_extension`
and `timescaledb_information.hypertables` answer for the one database you are
connected to. Inventory all of them first, as a superuser (both `psql` calls take
their connection from `PG*`, so run it on the server's host):

```sh
psql -X -At -d postgres -c "SELECT datname FROM pg_database WHERE datallowconn" |
while read -r db; do
  printf '%-24s %s\n' "$db" \
    "$(psql -X -At -d "$db" -c "SELECT coalesce(string_agg(extname, ', '), '-') FROM pg_extension WHERE extname IN ('timescaledb','timescaledb_toolkit')")"
done
```

The filter is `datallowconn` and nothing else, so **`template1` is in that list**:
it is a database like any other for this purpose, `pg_extension` answers for it,
and an image-built cluster routinely has `timescaledb` installed there - the
`timescaledb-ha` image's own initdb does exactly that. Anything installed in
`template1` is copied into every database created from it afterwards, so leaving
it out hides the extension from precisely the databases that will inherit it.
`template0` is excluded because it accepts no connections, and it never carries
the extension.

Every database has to answer `-` before you touch `shared_preload_libraries`. A
database that still uses TimescaleDB is worse off without the preload than with
it: the extension's event triggers are C functions from the library, so DDL in
that database FATALs. A PostgreSQL cluster dedicated to rafiki makes this a
one-line answer, which is the other way to close it.

**Drop first, then remove the preload entry and restart.** In that order, in every
database that has it, and the wrong order has a specific cost:

- **Installed and preloaded** (the normal state): drop `timescaledb_toolkit` and
  then `timescaledb` in each database that has them, then edit the preload list
  and restart.
- **Installed but NOT preloaded** (you removed the preload entry first): in every
  such database, `DROP EXTENSION timescaledb_toolkit` and every other DDL
  statement - `rafikid migrate` included - FATALs with `extension "timescaledb"
  must be preloaded`. `DROP EXTENSION timescaledb` itself still works.
- **The way back**, without a restart: in each affected database run
  `DROP EXTENSION timescaledb;` first and drop the toolkit after it. Or put
  `timescaledb` back into `shared_preload_libraries` and restart, which restores
  the state the first bullet assumes.

In each such database, as a superuser, look before you drop:

```sql
SELECT * FROM timescaledb_information.hypertables;
```

On a database `rafikid migrate` has taken to `0068` or later the answer is no rows
for rafiki's three, because they are ordinary tables. Anything else listed belongs
to something else on this server: it is not rafiki's, and the drop below will
refuse while it is there.

Then, while `timescaledb` is still preloaded, drop the toolkit first:

```sql
DROP EXTENSION timescaledb_toolkit;
DROP EXTENSION timescaledb;
```

`timescaledb_toolkit` is absent on many installs; when that first statement
reports it does not exist, skip it and run the second. Neither extension declares
a dependency on the other in `pg_depend`, so this order is caution rather than a
requirement - but it is the safe order, and the order the daemon's WARN prints.

**Stop the daemon before the drop.** The drop takes the extension's schemas
(`_timescaledb_functions` among them) out from under any query already running,
and a pooled connection whose cached plan names one of them fails with
`schema "_timescaledb_functions" does not exist` (SQLSTATE 3F000) until it
reconnects - that is a `recall indexer` WARN in the daemon log, not corruption,
and it clears on its own once the drop finishes. Stopping the daemon first makes
the window impossible; restarting it afterwards is worth doing anyway, because
its connections predate the drop.

Only when every database on the cluster answers `-` for `timescaledb` do you
remove it from `shared_preload_libraries` in `postgresql.conf` and restart the
server. Nothing rafiki's schema needs comes from it, so this is a step for a
database that already had it.

## The daemon image

The `Dockerfile`'s default target, `release`, builds the daemon image:
`rafikid` plus the `rafiki` CLI, `ripgrep` (which the `fundi` runtime requires
on `PATH`) and `rtk`. It runs as uid 1000 (`rafiki`), has `rafikid` as its
entrypoint, and exposes two ports:

| Port | What |
|---|---|
| `8035` | the proxy face (`RAFIKI_PROXY_LISTEN`): Anthropic `/v1/messages`, OpenAI `/v1/chat/completions`, `/mcp`, `/healthz`, `/metrics`. Children reach their own daemon here over loopback |
| `8036` | the TLS control listener (`RAFIKI_CONTROL_LISTEN=tcp:8036`) |

```sh
docker build -t rafikid .
docker run -d --name rafikid -p 8036:8036 \
  -e RAFIKI_DB=postgres://rafiki:…@db.internal:5432/rafiki?sslmode=verify-full \
  -e RAFIKI_DAEMON_ID=rafikid-0 \
  -e RAFIKI_CONTROL_LISTEN=tcp:8036 \
  -e RAFIKI_CONTROL_TLS_CERT=/tls/tls.crt \
  -e RAFIKI_CONTROL_TLS_KEY=/tls/tls.key \
  -e RAFIKI_EXECUTORS_ENABLED=1 \
  -e ANTHROPIC_API_KEY=… \
  -v /etc/rafiki/tls:/tls:ro \
  rafikid
```

### What the daemon needs

| Setting | Why |
|---|---|
| `RAFIKI_DB` | required; see above |
| `RAFIKI_DAEMON_ID` | a stable name for this daemon, recorded as the holder of its conversation leases so a restarting daemon reclaims its own children at once instead of waiting out the 5-minute lease TTL. **Required where the filesystem is ephemeral** (Kubernetes) because the laptop default generates one into the data dir. **Must be unique per running daemon**: two daemons sharing a value reclaim each other's leases and both drive the same conversation |
| `RAFIKI_CONTROL_LISTEN`, `RAFIKI_CONTROL_TLS_CERT`, `RAFIKI_CONTROL_TLS_KEY` | the remote control plane. All three or the daemon refuses to start; TLS is mandatory on TCP. Certificates are re-read on every handshake, so cert-manager rotation needs no restart |
| `RAFIKI_EXECUTORS_ENABLED=1` | executor enrollment is **off** by default once a TCP control listener exists, so that opening the control plane does not silently open executor enrollment. Turn it on deliberately |
| provider keys | `ANTHROPIC_API_KEY` for `fundi` children (and `OPENROUTER_API_KEY` for non-Anthropic models) in the daemon's environment, or a `providers.toml` in its config dir. Users may instead store named keys per provider ([Per-user provider API keys](provider-keys.md)); leave the central variable unset to have everyone bring their own |
| `RAFIKI_CONFIG` | optional path to `rafikid.toml` (telemetry, and the `[mcp_oauth]` destination policy) |
| `RAFIKI_SECRETS_KEY` | optional; seals provider logins, per-user provider API keys and MCP OAuth credentials at rest. Without it those writes and logins answer `Unavailable` and the rest of the daemon runs normally |

The whole variable list is in [Configuration](configuration.md#environment) and
`.env.example`. Config files (`providers.toml`, `oidc.toml`, `rafikid.toml`,
`instructions.md`, `mcp.json`) are read from the daemon's config dir
(`$XDG_CONFIG_HOME/rafiki`, i.e. `~/.config/rafiki` for the `rafiki` user);
mount them as a ConfigMap/Secret or a volume.

### One hostname, one port, one certificate

The TLS listener serves everything remote parties need: the Connect control
plane, the executor link (`/executor/connect`), the daraja link
(`/daraja/connect`), the proxy faces, `/rafiki.v1.Login/`, `/healthz` and
`/metrics`. The executor and daraja links are HTTP/1.1 connection upgrades, so
the listener advertises only `http/1.1` in ALPN and requires TLS 1.2 or newer.

If you put a load balancer or ingress in front, it must pass HTTP/1.1 upgrades
through to the daemon. Terminating TLS there is possible, but the daemon's
listener is TLS-only, so re-encrypt to it. Every request is authenticated
by the daemon itself; the network layer is not trusted to do it.

## Identity

There is no bootstrap mode. A fresh daemon with a database has zero users, logs
that once, and refuses every unauthenticated remote command. Create the first
admin on a host that can reach the database (a `kubectl exec` into the pod, or
any machine with the DSN):

```sh
rafikid user create alice --admin --token
```

The plaintext token prints once. Then, from a laptop:

```sh
rafiki profile add prod --url https://rafiki.example.net --token "$TOKEN"
rafiki profile use prod
```

For anything beyond a single shared token, configure single sign-on (`oidc.toml`)
so people log in with `rafiki login` and tokens expire on your terms. Both
flows, the `oidc.toml` keys and the provider recipes are in
[Authentication](authentication.md). Automation (CI, cron) uses minted service
tokens from the same page.

Ownership follows the user: presets, conversations and executors belong to the
user who created them, and an executor only serves its owner's agents.

## Executors

Agents have no workspace tools until an executor exists, and on a server the
daemon's own filesystem is deliberately not one. Run executors where you want
agents to work:

```sh
# on the machine the executor will run on
rafiki executor name builder-1
# wherever you are logged in as the owner: mint the enrollment token
rafiki executor enroll --name builder-1
# back on the executor machine
rafiki executor serve --connect rafiki.example.net:443 --enroll-token <token> \
  --root /work --launch claude
```

Run it under a service manager (`rafiki executor service install`) or as a
container:

```sh
docker run -d --name rafiki-executor -v /srv/work:/work \
  ghcr.io/graveland/rafiki-sandbox:latest \
  rafiki executor serve --connect rafiki.example.net:443 --enroll-token <token> --root /work
```

Declare what the machine is on its row, because the executor asserts nothing
about itself: `rafiki executor create --isolation container --workspace-mode
ephemeral --root /work --label env=ci`. `ephemeral` machines are interchangeable
(a lost executor reschedules its children elsewhere); `pinned` ones park their
children until they return. `--launch claude` lets the machine host Claude Code
children through daraja, and `--launch script` lets it host script children.

Isolation is whatever you compose: a container's mounts, a VM, a dedicated
host user. `--root` is a working directory, not a sandbox. Details, the relay
for local inference servers and sandboxes are in
[Executors, daraja and sandboxes](executors.md).

## Remote MCP servers that need a login

A `fundi` child's MCP servers come from `mcp.json` on the daemon, and a direct
`url` entry may require OAuth 2.1. The daemon brokers that login: a user runs
`rafiki mcp login <server>`, the daemon runs the whole flow, and children spend
the sealed grant passively. [Agents and subagents](agents.md#mcp-servers-and-oauth)
is the user's view, [MCP OAuth](../reference/mcp-oauth.md) the runtime contract,
and [Configuration](configuration.md#mcp-oauth) the `[mcp_oauth]` keys. What a
server deployment has to get right:

- **The schema first.** `rafikid migrate` must reach migration 0067
  (`conversations.mcp_credential`, `conversations.mcp_endpoint`) before a daemon
  of this release starts - it is already the upgrade step, and skipping it lands
  the login verbs on missing tables. The migration only ADDS two tables and their
  indexes, so a previous-release daemon keeps running against the migrated
  schema: no stop-the-world, just don't skip it.
- **One secrets key, shared.** `RAFIKI_SECRETS_KEY` seals MCP client secrets and
  access/refresh tokens exactly as it seals provider logins and per-user
  provider API keys - one AES-256-GCM ciphertext per grant, bound to its owner
  and canonical resource, so it cannot be opened for another user or moved to
  another server. Every daemon serving the same database needs the same key;
  replacing the value makes every stored grant and stored provider API key
  unreadable and people add or log in again. There is no MCP-specific key.
- **Reach: the MCP server AND its OAuth endpoints.** The daemon, not the client
  and not the executor, contacts the configured MCP endpoint plus whatever
  discovery points at - protected-resource metadata, authorization-server
  metadata, dynamic client registration, the token endpoint, and revocation. All
  of them must be reachable from the daemon host.
- **Public HTTPS is the default; the opt-in is the operator's - for servers you
  log into.** Only an entry with a stored grant dials through the guarded
  client: that destination must resolve to a public unicast address, a cleartext
  `http://` URL is refused, and the daemon's own `HTTP_PROXY`/`HTTPS_PROXY` are
  ignored for that dial (a proxy resolves the name itself, so the destination
  check would not see the address reached). An internal MCP server you log into
  therefore needs its exact host in `[mcp_oauth] allow_hosts` (or its range in
  `allow_cidrs`), and an `http://` one additionally needs the host in
  `allow_http_hosts` - see [Configuration](configuration.md#mcp-oauth) for all
  three lists and the bounds. That file is the only thing that can widen the
  policy: a project `.mcp.json`, a flag passed to `rafiki mcp login`, and a
  server's own metadata cannot.
- **Logging in does not re-route your other MCP servers.** An entry with an
  explicit `Authorization` header, an entry with no stored grant (a public or
  unauthenticated server, or one using other custom headers), and every stdio
  and `via_executor` entry keep the transport they had before -
  `DefaultTransport` and the daemon's proxy environment included. Two rules with
  two scopes: the exact-endpoint header containment covers EVERY direct-`url`
  entry that carries configured headers (a static `X-Api-Key` or a hand-set
  `Authorization` never follows a redirect either), while the destination policy
  and the bearer drop on an origin change belong to OAuth-backed dials. A
  protected server with no stored grant still answers 401 with the
  `server <name> needs a login` hint, because the passive handler is attached to
  every direct-`url` entry that names no `Authorization` of its own. One case
  gets no hint: a connection with no authenticated owner (a token-less local
  caller). Its entry dials unauthenticated, and a 401 on it stays a 401 - there
  is nobody for `rafiki mcp login` to store a grant for, so the daemon does not
  pretend a login would help.
- **The config file must exist on the daemon host.** `rafiki mcp login` resolves
  an ABSOLUTE path (`--mcp-config` > `./.mcp.json` > `$RAFIKI_MCP_CONFIG` >
  `<config dir>/mcp.json`) and then the daemon reads that exact file and entry;
  a relative path is refused, and nothing uploads a project file. With a remote
  profile, mount the file where the daemon can read it (or point
  `RAFIKI_MCP_CONFIG` / the config dir's `mcp.json` at it). Running
  `rafiki mcp login` from a project directory names a path that exists only
  there unless the daemon has the same tree.
- **The login callback is on the user's machine, at a fixed port.** The CLI
  serves `127.0.0.1:1456` at `/mcp/oauth/callback` - the redirect URI the login
  registered, so the port cannot move and a user needs it free. The URL is
  always printed, and the redirect URL can always be pasted back; `--no-browser`
  only skips opening a browser, which is the flow for a browser on another
  machine (clipboard the URL across, paste the redirect back into the
  terminal). Nothing is relayed through the daemon.
- **Without the key, this feature is unavailable and nothing else degrades.**
  The capability needs the daemon's credential store - the database, which
  `rafikid` cannot start without - and `RAFIKI_SECRETS_KEY`, so the key is the
  part an operator supplies. Without it the daemon logs the fact once (`MCP
  OAuth is unavailable` with the reason), the three login verbs answer
  `Unavailable`, and children dial exactly as before: a static-header or
  unauthenticated MCP server keeps working, and a protected one is skipped with
  the login hint. Standalone `rafikid fundi` is unaffected either way, since it
  holds no store.
- **A refresh that cannot be completed fails closed.** Before spending a
  single-use refresh token the store commits a durable intent, makes at most one
  upstream attempt, and then re-checks the grant under the owner lock. A
  refusal, a crash or a rotation that cannot be committed leaves that grant
  login-required: there is no automatic replay, even after a restart, and the
  fix is `rafiki mcp login <server>` again. A refresh merely IN FLIGHT in
  another session is the transient case, and it reads like the permanent one: a
  second acquisition is refused as login-required for the duration, so a turn
  can tell the user to log in while a concurrent session is already rotating the
  token. Retrying once that refresh completes succeeds with the rotated token
  and needs no login. A database error refuses use of the credential and is
  reported as a store failure, never as "no credential".
- **Logout is authoritative; upstream revocation is best effort.** `rafiki mcp
  logout` drops every endpoint binding to the grant locally first, advancing a
  fence so an older in-flight login cannot recreate it, and only then offers the
  token back to the authorization server - one attempt per grant, bounded at
  5s, which is how long the logout call itself can block; it is skipped when the
  issuer advertises no revocation endpoint. A failed revocation changes nothing:
  the local invalidation already stands, and the child's next request gets the
  re-login hint.
- **Scope.** This is the direct-`url` `fundi` path only. `via_executor` entries
  keep their static headers (their argv, environment and credentials live on the
  executor machine), stdio servers keep their own credential management,
  standalone `rafikid fundi` is unchanged, and a `claude` child authenticates
  with Claude Code on its own host - a headless child cannot run that login for
  anyone. Rafiki's own `/mcp` face stays a bearer-only agent-control surface and
  advertises no protected-resource metadata: this is outbound OAuth, not a new
  authorization server.

## Webhooks from third parties

Put `rafiki-hooks` (a separate static, nonroot, distroless image) at the
internet edge instead of exposing the daemon. It holds one token that can do
nothing but `Notify`, and no database credential. Setup, the route config, the
response codes and the deploy-order rule for notify tokens are in
[Webhook gateway](webhooks.md).

## Startup and readiness

A starting daemon does not answer clients until its answers are correct:

1. **Loading agents.** The proxy port is bound at once, so a port conflict is
   reported immediately, but nothing on it is answered. The unix socket and the
   TLS control port are not open yet.
2. **Waiting for executors.** Every port is open. Control calls and event
   streams are held, on all of them, until the executors that were connected
   before the restart are back, or for `RAFIKI_EXECUTOR_STARTUP_WAIT` (default
   40 s, `0` disables). `/healthz` answers 503. Executor links, `/v1/messages`,
   `/mcp`, sign-in and `/metrics` are served normally. If the limit passes, the
   daemon logs the missing executors and carries on; they can still join later.
   Recovered `fundi` agents are rebuilt after this wait, because that is when
   they read their project instructions, project skills and executor-hosted MCP
   servers. Messages sent to one meanwhile are queued. Control calls are then
   held for up to 10 more seconds, until those agents are running.

The daemon waits for enabled executors whose last-seen time is within 90 seconds
of the most recent one and no more than 10 minutes old. It does not wait for
executors installed over an ssh tunnel, which start on their next use. Another
daemon on the same database also updates those times, so it can cause a wait up
to the limit.

Use `/healthz` as a readiness probe. As a liveness probe it needs a failure
window longer than the limit, or the daemon is killed while it waits.

Remote executors reach the daemon through the same port as clients, so whatever
routes that port must not wait for `/healthz`. If it does, no executor can
reconnect and every restart takes the full limit. The chart's control Service
sets `publishNotReadyAddresses: true` for this reason; set it on your own
Service too.

## Observability

- `GET /healthz` answers `ok` on the daemon once it is ready (see
  [Startup and readiness](#startup-and-readiness)) and on the gateway (the gateway's
  probe does not touch the daemon, so liveness and delivery are separate
  signals).
- `GET /metrics` serves Prometheus metrics.
- Traces: set `OTEL_EXPORTER_OTLP_ENDPOINT` (or `[telemetry]` in
  `rafikid.toml`). One trace per agent turn; prompt text is off unless you opt
  in. See [Telemetry](../reference/telemetry.md).
- `RAFIKI_LOG_LEVEL=debug` for per-request housekeeping lines.

## Upgrading

1. Upgrade the **daemon** first, and run `rafikid migrate` before starting it
   (a production daemon does not migrate itself - only `--dev` does). Migration
   0067, the MCP OAuth credential tables, is part of this step: a daemon serving
   `rafiki mcp login` needs it. If the database still has TimescaleDB's three
   tables, `0068` makes this a stop-the-daemon migration with its own disk and
   backup requirements - see [Removing TimescaleDB](#removing-timescaledb).
   Setting `RAFIKI_SECRETS_KEY` and logging into a
   server does not change which destinations your other MCP servers may reach -
   only an entry with a stored grant dials through the guarded client.
2. Then upgrade executors and clients. The client link carries a protocol epoch
   (frozen at 8, raised only when the API-level scheme cannot express a change)
   and a client API level (`Rafiki-Api-Level`); the executor and daraja links
   carry their own link epoch. A peer below a minimum is refused loudly rather
   than misbehaving, so a client or executor left behind shows up as an error
   naming the epoch or API level, not as corrupt data. `rafiki upgrade` upgrades
   a self-managed install (verifying the release signature against keys built
   into the binary); Homebrew users use `brew upgrade`.
3. Restarting a daemon interrupts live agents. They recover on restart: leases
   are reclaimed by `RAFIKI_DAEMON_ID`, undelivered inbox messages replay, and
   executors reconnect with backoff.
4. **Mint notify tokens only after every daemon sharing the database is
   upgraded, and revoke them before rolling any daemon back.** An older daemon
   reads a notify-scoped token as a full-authority one.
   Provider keys (migration 0104) are the same shape: an older daemon ignores a
   child's `provider_keys` and bills its own central key, so roll back only if
   that billing is acceptable.
5. Before adding a migration while another branch is deployed, check the
   highest version in the target database: the chain must stay contiguous.
6. At a release, refresh the client proto baseline with `make proto-baseline`,
   which rewrites `proto/client-baseline.binpb` from the released
   `control.proto` and `event.proto`. The compatibility check (`pkg/protocompat`)
   compares the tree against that file, so the baseline must start from what was
   released.

### Upgrading across a backfill

A migration that rewrites data (migration 0057, which places every existing
conversation on the content-addressed tree, is the worked example) is a
**stop-the-daemon** upgrade: it holds `ACCESS EXCLUSIVE` on the message table
while it runs, and a daemon of the *old* release still writing afterwards leaves
rows the new one cannot see. The full procedure and its reasoning are in
[Conversation tree → Cutover procedure](../reference/conversation-tree.md); the
order that matters:

1. Truncate the debugging tables you do not need in the backup
   (`conversations.raw_http_request`), then `pg_dump -Fc` with the daemon
   stopped (`rafikid db backup --format dump <path>` is the same dump, when the
   daemon host has a matching `pg_dump`). **The dump is the rollback** - a
   migration that rewrites data has no down path worth trusting.
2. Rehearse the restore (into a fresh database, or in place as `rafikid db
   restore --force <path>`), migrate, `rafikid tree check`, repeat until clean.
3. On the real database: stop every daemon writing to it, `rafikid migrate`
   (capture the log - the backfill's own validity signal is a line only it
   prints), `rafikid tree check` (must exit 0), `VACUUM FULL` the rewritten table
   if the migration changed its `fillfactor`, then start the new daemon.
4. After go-live the same `rafikid tree check` is the health probe and must exit
   0; it reports structure only, so a fork or compaction does not move it.

An installation upgrading from a release before the conversation tree must first
upgrade to the last release carrying migrations 0057-0061 and run the gate there:
see [Conversation tree → Cutover procedure](../reference/conversation-tree.md).

Measured on a 3,583-conversation / 321,165-message database: 1 m 07 s to migrate
and 49 s for the check, about 2 minutes of downtime, 63 MB peak RSS.

## Protected memory cutover and rollback

Migrations 0084 and 0085 use a stopped-writer **and** stopped-renderer cutover. Stop all
`rafikid` processes, task and memory writers (including direct database jobs),
and consumers that render from the database, including session hooks. Keep
those paths stopped until migration succeeds and the guarded daemon is ready.
Rehearse with a verified backup first. There is no supported mixed-version
rollout: an old writer can overwrite a live body even while a review is pending.
The stop order is the fence; a migration success, SDK capability probe, or
Claude native-memory setting is not a substitute. Migration 0085 creates a
non-concurrent partial index on `conversations.tasks` for unfinished assigned
tasks. Keep task writers stopped through index creation.

Migration `0086_memory_single_ltree_path` rewrites every memory row, including
its tombstones, to a single ltree key and clears stored memory embeddings for
reindexing. Stop every daemon and every memory writer and renderer before
applying it, and keep them stopped until it completes. Its transactional
preflight refuses without changing any rows if a row has a name that is not
an allowed ltree label, if the joined key would be a namespace, or if two
live rows of the same owner would have the same joined key. Label and
namespace checks include tombstones; the label check also covers memory
rename audit entries. On refusal, keep all processes stopped. The operator
must rename or delete offending rows in the pre-migration database before
retrying. A soft delete cannot clear a refusal that also checks tombstones.
Run the migration through `rafikid migrate`, not SQL autocommit.

With the fleet stopped, use this read-only aggregate preflight on a database
awaiting migration 0084. It uses that migration's key predicates. It counts all owners and includes tombstones;
it does not print names, owners, or bodies.

```sql
SELECT count(*) FILTER (WHERE instruction AND valid_until IS NOT NULL) AS expiring_instructions,
       count(*) FILTER (WHERE instruction) AS protected_instructions,
       count(*) FILTER (WHERE anchor) AS protected_anchors
FROM (
  SELECT valid_until,
         (path <@ 'user.auto-load' OR path ~ 'projects.*{1}.auto-load.*') AS instruction,
         (path ~ 'projects.*{1}' AND name = 'identity') AS anchor
  FROM conversations.memory
) AS legacy;
```

Any nonzero count blocks the upgrade. Stop and obtain a separate operator
decision before inspecting or resolving incompatible rows. Do not adopt,
auto-convert, re-key, delete, or purge those rows to get the migration through.
Run the upgraded `rafikid migrate` against the verified target, not the SQL file
under `psql` autocommit (the migration depends on the transaction). Start only
writers with the guards. If the deployment or capture gate has not yet passed,
keep fresh full-body rendering off with `RAFIKI_DISABLE_MEMORY_AUTOLOAD=1`.

### Claude request capture release gate

Before relying on the managed native-memory disable flag or changing an
interactive Claude profile's native-memory setting, verify the *effective*
requests with the candidate `rafikid`, `rafiki`, and pinned Claude Code builds.
Use a scratch daemon, scratch Claude profile and checkout, and a single
synthetic marker for each source (native `MEMORY.md`, hook, saved launch block,
and any diagnostic pending proposal). Use only a dedicated test credential
if the upstream requires one. Do not point the recorder at production Claude
profiles, prompts, or the production daemon.

For each run create an empty private record directory on encrypted scratch
storage excluded from backups and sync. Start the recorder in a separate
terminal, without `--exec`:

```sh
umask 077
records=$(mktemp -d "${TMPDIR:-/tmp}/rafiki-memory-record.XXXXXX") &&
chmod 700 "$records" &&
rafikid proxy record --listen 127.0.0.1:0 \
  --upstream "${SCRATCH_UPSTREAM:?set the scratch upstream URL}" --record-dir "$records"
```

For **both interactive and managed** launches, route the scratch daemon's
Anthropic upstream to the recorder. In its isolated `providers.toml` (or set
`RAFIKI_PROVIDERS` to the absolute path of that file), configure:

```toml
default_provider = "anthropic"

[providers.anthropic]
kind = "anthropic"
api_key_env = "ANTHROPIC_API_KEY"
base_url = "http://127.0.0.1:<recorder-port>"
```

Use the recorder's announced port as `base_url` and explicitly set
`RAFIKI_PROVIDERS` to that file. When `RAFIKI_PROVIDERS` names a file, a
missing, unreadable, or invalid registry stops startup instead of falling
back to public defaults. Clear `OPENROUTER_API_KEY` from the scratch daemon's
environment and scratch service configuration; this capture does not use
OpenRouter credentials. Removing that key is credential hygiene, not a
substitute for correct registry endpoints or OS-level egress controls.
Confirm the startup log says
`msg="provider registry loaded" providers=[anthropic]`: the set must be
**exactly** `[anthropic]`, not merely include it (the public defaults also
include `openrouter`). Stop if this check fails. Use an Anthropic model so its
Messages proxy takes the recorder route.

Run automated synthetic acceptance in an OS-isolated network namespace (for
example Docker `--network none`), with the daemon, recorder, fake upstream and
scratch database sharing only loopback. The preflight requires Linux with
exactly one interface (`lo`), readable `/proc/net/route` and
`/proc/net/ipv6_route`, no non-loopback routes, and no usable default route.
It fails closed even in network-none setups with DOWN, addressless fallback
interfaces or an unreadable or absent IPv6 route table. Point `RAFIKI_TEST_DSN`
at disposable loopback PostgreSQL and put `rg` (ripgrep) on the isolated
runner's PATH. When the DSN is present, the memory lifecycle tests fail at
preflight outside this supported namespace; they do not skip. For final
acceptance, set `RAFIKI_REQUIRE_PROTECTED_MEMORY=1` so a missing DSN also fails
instead of skipping. For a scoped check (not the release gate), use:

```sh
RAFIKI_REQUIRE_PROTECTED_MEMORY=1 go test -race -count=1 ./test/integration -run '^TestMemoryLifecycle'
```

Run **one composite final gate** against the same reviewed, immutable integration
HEAD:

1. Run unfiltered `make check` inside verified network-none Linux with disposable
   loopback PostgreSQL 18. Use a fresh archive or checkout **without `.env`**;
   `make test` sources `.env` after inheriting the runner environment, so a host
   `.env` can override the synthetic `RAFIKI_TEST_DSN`. Set the DSN explicitly
   to the disposable database and set both `RAFIKI_REQUIRE_DB=1` and
   `RAFIKI_REQUIRE_PROTECTED_MEMORY=1`. Use only synthetic credentials; do not
   expose host credentials or a real Claude executable to the runner.
2. For that Linux run, provision real `rg` (ripgrep) and `golangci-lint` on PATH,
   a pre-populated, read-only `GOMODCACHE`, and a fresh writable `GOCACHE`. Set
   `GOFLAGS=-mod=readonly GOPROXY=off GOSUMDB=off GOTOOLCHAIN=local`. A cached
   test pass cannot verify the current namespace. Provision an executable
   Python with `pytest` and `httpx` from `sdk/python/uv.lock`; point
   `RAFIKI_TEST_SDK_PYTHON` to that executable (or an executable wrapper).
   Alternatively, make the matching pre-synced SDK test venv available to `uv`
   in the runner and set `UV_OFFLINE=1`. The verbose `test-sdk-python` output
   inside `make check` must show `TestPythonSDKUnitTests` passing; a Python SDK
   skip is a **failed gate**, even if `make check` exits zero.
3. Run `PNPM_CONFIG_OFFLINE=true CARGO_NET_OFFLINE=true make check-web check-sdk-rust check-sdk-swift`
   on macOS at exactly that HEAD, using pre-populated dependency caches.
   `check-sdk-swift` needs Xcode and already-resolved Swift packages.

A bare `make check` with `RAFIKI_TEST_DSN` set on macOS or any other
nonisolated host fails lifecycle isolation preflight by design; the tests do
not skip on those hosts. Do not bypass the preflight, unset the DSN, or select
tests out of the gate. The composite gate covers Go runtime behavior on Linux,
not on Darwin.
A deny HTTP(S) proxy can witness and reject
attempted CONNECTs, but DNS, proxy-bypassing transports and subprocesses can
ignore proxy environment variables. For the separately authorised manual
matrix, enforce the scratch network boundary at the OS level: allow only the
required local services and the recorder's approved upstream, not arbitrary
daemon or client egress.

Set the scratch Rafiki profile's `proxy` to the **daemon's** loopback proxy URL
and its Control endpoint to the scratch daemon. Run plain interactive
`rafiki claude` with that active profile. Non-scripted `rafiki claude` doesn't
use `ANTHROPIC_BASE_URL` to select its proxy and it requires a successful
`GET /healthz` there. The recorder handles only `POST /v1/messages`; pointing
`--url` or the profile directly at it fails before Claude starts. Do not
substitute `--turn` or `--turn-file`: scripted mode replaces the native system
prompt and cannot validate native directions or hook placement. Keep the
SessionStart hook on the scratch profile. For the unavailable-hook row, leave
the daemon's Messages proxy reachable and point **only** the hook's scratch
Control endpoint at a nonexistent socket.

For an Anthropic model, interactive `--passthrough-auth=auto` uses the scratch
Claude login as the upstream credential. For daemon-key requests (including
managed launches using the daemon key), use only a dedicated scratch upstream
key in the scratch daemon's `ANTHROPIC_API_KEY`, if required.

Capture a first turn and a resumed turn in each applicable cell. After the
recorder stops, check the output in the same shell using the per-run `records`
value. Missing, empty or unmatched captures fail this shell check:

```sh
check_memory_capture() (
  cd -- "${1:?missing scratch record directory}" || exit 1
  found=0
  for request in ./*-request.http; do
    [ -f "$request" ] || continue
    [ -s "$request" ] && [ -s "${request%-request.http}-response.http" ] || exit 1
    found=1
  done
  for response in ./*-response.http; do
    [ -f "$response" ] || continue
    [ -s "$response" ] && [ -s "${response%-response.http}-request.http" ] || exit 1
  done
  [ "$found" -eq 1 ]
)
check_memory_capture "$records" || (printf '%s\n' 'Capture failed: no complete nonempty recording set' >&2; exit 1)
```

A failed check is not a passing negative control. A passing check is only a
file-integrity prerequisite: verify a successful exchange for **each**
expected turn and locate the markers in the request positions in the matrix.

Use the native-enabled control as a baseline, then repeat with native memory
disabled (`CLAUDE_CODE_DISABLE_AUTO_MEMORY=1`, and test the interactive
`autoMemoryEnabled` setting if used). Do not assume either switch works merely
because it appears in the environment or settings.

| Launch | Global SessionStart hook | Release check |
| --- | --- | --- |
| Managed Claude with memory tools | Off, then installed | Eligible launch appendix appears once in `system`; the global hook does not add a second copy. Native directions and the native `MEMORY.md` marker are both absent when disabled. |
| Interactive Claude | Off, then installed | No Rafiki hook block with the hook off. With it on, exactly one block in the intended Claude hook context, not promoted into a user-authored instruction. Check both native directions and the native file marker separately. |
| Managed Claude without memory tools | Installed | No launch memory block and no hook fallback; no native directions or file marker when native memory is disabled. |
| Same-id managed resume; fresh eligible launch after an approval | Installed | Resume keeps its original block; fresh launch has the newly approved marker. Pending preview text never appears in either request. |
| Interactive Claude with the hook Control endpoint unavailable | Installed | Hook fails quiet: no partial instructions or diagnostics on hook stdout. Native-memory behavior follows the independent Claude setting. |

Retain only a sanitised matrix of versions, modes, request positions, marker
counts, and pass/fail. Treat raw HTTP recordings as secret-bearing even when
known credential headers are digested: bodies and other metadata may contain
private data. No raw captures in commits, tickets, chat, or build artifacts.
After recording the sanitised result (including failures), stop the recorder,
confirm `$records` still names the private directory created for this run
and is not a symlink. Manually remove only the recorded request/response
files you inspected, then use `rmdir -- "$records"` (it refuses a nonempty
directory). If other files are present, inspect them instead of recursively
removing the directory. Unlinking is not secure erasure of SSD blocks or
snapshots.
Automated fake-provider acceptance is not evidence that the real Claude client
obeys this matrix.

### Roll back without dropping review state

For a rendering incident, stop renderers and restart **only guarded writers**
with `RAFIKI_DISABLE_MEMORY_AUTOLOAD=1` while investigating. That switch stops
new consumption of full instruction bodies and identity mappings (including
hook and preview render); proposals, guards, and approval still work. Running
children are unchanged and a resume retains its saved launch bytes. Start a
fresh session to recover from text already in a saved artifact.

### Binary rollback and guarded re-entry

`rafikid db memory-reentry capture` writes a JSON baseline with `Format` set
to `2` and records each protected row's key as its full `path` without a
separate name field. The protected set covers instruction entries strictly
below `user.auto-load` and `projects.<slug>.auto-load`, plus the project
anchors `projects.<slug>.identity`. `memory-reentry check` rejects format 1
with a `protected baseline format is unsupported` error. Baselines are bound
to the database and schema and cannot be carried across migration 0086.
Capture a fresh baseline on the same database and schema that `check` will
use, after applying 0086 if the cutover crosses it.

This is a manual cutover, not a daemon startup check. Prefer the guarded
build with rendering disabled. Before any old writer is allowed against the
same database with 0084 retained:

1. Stop **all** old and new writers and renderers, including hooks, jobs,
   and any direct database writer. Keep full-body rendering off for the whole
   rollback and reconciliation. Preserve pending and recorded lifecycle state.
2. Take a verified backup and capture the pre-rollback inventory with the
   guarded executable on the database host. Use a trusted, non-shared directory
   (0700), a new absolute file path, and a maintenance-role `RAFIKI_DB` DSN
   for the intended, already-running PostgreSQL primary (an explicit socket DSN
   for embedded, not `embedded`). The role needs unfiltered `SELECT` on
   `conversations.memory`, schema usage, and `EXECUTE` on
   `pg_catalog.pg_control_system()` to bind the inventory to the database.
   The command does not start PostgreSQL, run migrations, or write to the DB.

   ```sh
   umask 077
   rafikid db memory-reentry capture "$baseline"
   ```

   Record the emitted SHA-256 separately in the trusted cutover record,
   alongside the database, rollback event and guarded executable used. Protect
   the 0600 file and the independent record from old-writer and agent access;
   use storage with equivalent access control for copies. Do not attach the
   inventory to tickets or logs: owner IDs, keys and hashes are private even
   without plaintext bodies or metadata. Keys are stored in clear text, and
   unsalted hashes can let someone with the file guess short bodies. The
   capture includes every owner's live protected rows, pending placeholders
   and all protected tombstones, not a page or a render-limited view. Do not
   admit old writers if capture fails.
3. After stopping **every old writer** and with new writers and all renderers
   still stopped, compare against a complete fresh snapshot of that same
   database. Use the same guarded executable as for capture, and supply the
   digest from the independent cutover record, not one computed from the file
   you are checking.

   ```sh
   rafikid db memory-reentry check "$baseline" --sha256 "$recorded_digest"
   ```

   Exit zero means the protected row fingerprints match, not that rendering
   has been enabled or the writer fence proved. Any other exit means keep it
   disabled. With 0084 retained, `rafikid migrate` **does not rerun** its legacy
   preflight. It cannot replace this comparison.

   Routine reads that update `read_at`, indexing that updates `embedding`
   or `embedding_model`, and schema changes that alter the fingerprinted
   row shape can all produce `changed` rows. The check deliberately does
   not suppress these changes or classify them separately from content
   changes: every reported row needs owner review. The trade-off is extra
   manual review and a maintenance command that must track the memory schema.
4. Every reported addition, change or removal requires the named owning human
   to inspect the entry (and the verified backup where needed) and explicitly
   re-author it as a guarded human write or remove it from use, with rendering
   still disabled. Keep old writers stopped. If necessary, start only guarded
   writers with `RAFIKI_DISABLE_MEMORY_AUTOLOAD=1` for the owner to reconcile
   their entries. Fence agent access, automatic writers and unrelated human
   writes in this window; admit only the named owners performing reconciliation.
   Resolve pending proposals explicitly under the existing guards. For a removed entry the owner either re-authors it or explicitly
   confirms it stays removed. Historical tombstones must stay inert; record
   the owner's decision not to restore them. Never purge the audit trail or
   automatically approve or adopt old content. If the named owner or needed
   evidence is unavailable, keep rendering off.
5. A missing, corrupt, incomplete or untrusted baseline is **not** a clean
   comparison. Capture a separate inventory labeled untrusted, and require
   that same explicit owner review and disposition for **every** current
   protected row. Account for missing history with the backup, if available;
   do not use the untrusted inventory as the pre-rollback baseline. Once all
   refusals have been resolved, stop the guarded writers again, retain the
   original evidence, and record the owners' dispositions and a separate
   approved post-review inventory and digest. `check` that approved checkpoint
   against the still-fenced database before enabling rendering. Only the
   operator may authorize re-enable, after the clean comparison or documented
   owner reconciliation and final comparison. No old writer may return.

The database cannot distinguish a pre-guard write from a legitimate human
write. The comparison detects differences in stored row state between captures;
it is not an audit log and cannot detect transient writes that left identical
state, authenticate operator decisions, or prevent an operator bypassing the
procedure. It covers protected rows only, not ordinary memory or task
ledgers. The primary identity check cannot distinguish a physical restore
or promoted replica that retains the same cluster and database identifiers;
verify independently that this is the intended database. Capture assumes
`ltree` operators are in `public` and holds the complete inventory in memory
without a row cap or its own statement timeout. Cancel if needed and treat
an incomplete capture as a refusal. Do not use the check to justify
simultaneous old writers and renderers.

Binary rollback does not require schema rollback. A separate, explicitly
approved schema rollback keeps all writers/renderers stopped and reverses
0085 first (drop only its task index), then attempts 0084. The 0084 down
refuses live protected keys and recorded lifecycle state, including pending,
review, stamped ordinary deletions and rename records. Transactionally pair
any down with its migration bookkeeping; running the raw down alone does not
update it. Do not clear state to force a downgrade after a refusal. If 0084 is
actually rolled down and its bookkeeping removed, its next up preflight does
run and refuses protected rows including tombstones. This is a different
recovery, possibly requiring a verified backup; do not treat it as the
same-database retained-schema comparison.

To roll back the Claude-specific cutover, disable the global Rafiki hook in the
affected profile and restore its previous native-memory setting, including
removing the disabling environment override in the launch configuration where
applicable. Verify in a fresh session. Re-enabling native memory must not
re-enable database auto-load or permit old database writers.

## Production checklist

- [ ] Postgres ≥ 15 with `vector` and `pg_textsearch`; the daemon's role is not a superuser
- [ ] `RAFIKI_DB` uses a verified-TLS connection if the database is remote
- [ ] `RAFIKI_DAEMON_ID` set and unique per daemon
- [ ] Control listener has a real certificate; clients connect with `https://`
- [ ] First admin created with `rafikid user create --admin`; the token is stored somewhere safe
- [ ] SSO configured, or tokens minted per person and per automation, never shared
- [ ] `RAFIKI_EXECUTORS_ENABLED=1` only because you intend to enroll executors
- [ ] Executors run inside the isolation you declared on their rows
- [ ] Provider keys are in the daemon's environment or `providers.toml`, not on clients
- [ ] `/healthz` wired to your probes, `/metrics` scraped, an OTLP endpoint configured if you want traces
- [ ] The webhook gateway, if any, runs as its own image with only a notify-scoped token
- [ ] `RAFIKI_SECRETS_KEY` is set, backed up and identical on every daemon sharing the database
- [ ] `[mcp_oauth]` names each internal MCP server you log into, and its OAuth endpoints, if they are not public HTTPS; other MCP servers keep their own transport
