// Package tasksdb implements the task ledger without linking pgx into task clients.
package tasksdb

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"go.graveland.dev/rafiki/pkg/tasks"
)

func NewPostgresStore(pool *pgxpool.Pool) *PostgresStore { return &PostgresStore{pool: pool} }

type PostgresStore struct{ pool *pgxpool.Pool }

var _ tasks.Store = (*PostgresStore)(nil)

// LedgerForConversation mirrors the migration: native thread IDs are not ledger
// owners, so their conversations resolve via the spawning child.
func (ps *PostgresStore) LedgerForConversation(ctx context.Context, convID string) (tasks.Ledger, bool, error) {
	if _, err := uuid.Parse(convID); err != nil {
		return tasks.Ledger{}, false, nil
	}
	var childID, owner string
	err := ps.pool.QueryRow(ctx, `SELECT ch.child_id, coalesce(ch.owner_user_id::text,c.owner_user_id::text,'')
 FROM conversations.conversation c JOIN conversations.child ch
 ON strpos(ch.child_id, ':') = 0
 AND (ch.conversation_id=c.id OR ch.session_id=c.id::text OR c.external_ref=ch.child_id
 OR starts_with(c.external_ref,ch.child_id||':')) WHERE c.id=$1
 ORDER BY (ch.conversation_id=c.id OR ch.session_id=c.id::text OR c.external_ref=ch.child_id) DESC NULLS LAST,ch.child_id LIMIT 1`, convID).Scan(&childID, &owner)
	if errors.Is(err, pgx.ErrNoRows) {
		return tasks.Ledger{}, false, nil
	}
	if err != nil {
		return tasks.Ledger{}, false, err
	}
	return tasks.ChildLedger(owner, childID), true, nil
}

const table = `conversations.tasks AS t`
const numericHandleKey = `string_to_array(t.handle::text,'.')::int[]`
const columns = `t.id::text, coalesce(t.conversation_id::text,''), coalesce(t.owner_user_id::text,''),
 t.scope::text, t.handle::text, coalesce(t.name,''), coalesce(t.parent_id::text,''), t.ordinal,
 t.content, t.active_form, t.status, coalesce(t.drop_reason,''), coalesce(t.assignee,''), t.metadata,
 ARRAY(SELECT b.handle::text FROM conversations.task_blocker e JOIN conversations.tasks b ON b.id=e.blocker_id
       WHERE e.task_id=t.id ORDER BY b.handle)`

func scanTask(row pgx.Row) (t tasks.Task, err error) {
	err = row.Scan(&t.ID, &t.ConversationID, &t.OwnerUserID, &t.Scope, &t.Handle, &t.Name, &t.ParentID, &t.Ordinal, &t.Content, &t.ActiveForm, &t.Status, &t.DropReason, &t.Assignee, &t.Metadata, &t.BlockedBy)
	if len(t.BlockedBy) == 0 {
		t.BlockedBy = nil
	}
	return t, err
}

type querier interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
	QueryRow(context.Context, string, ...any) pgx.Row
}

func collect(ctx context.Context, q querier, sql string, args ...any) ([]tasks.Task, error) {
	rows, err := q.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (tasks.Task, error) { return scanTask(r) })
}

// Use indexed equality (or IS NULL) rather than an IS NOT DISTINCT FROM
// predicate, which does not serve as a btree index condition.
func ownerWhere(owner string, n int) string {
	if owner == "" {
		return fmt.Sprintf(`(t.owner_user_id IS NULL AND $%d::text='')`, n)
	}
	return fmt.Sprintf(`t.owner_user_id=$%d::uuid`, n)
}
func ledgerWhere(l tasks.Ledger) string {
	return ownerWhere(l.OwnerUserID, 1) + ` AND t.scope=$2::text::ltree`
}

var handleRef = regexp.MustCompile(`^[0-9]+(\.[0-9]+)*$`)

func resolve(ctx context.Context, q querier, l tasks.Ledger, ref string) (tasks.Task, error) {
	var field string
	switch {
	case handleRef.MatchString(ref):
		field = `t.handle=$3::text::ltree`
	case tasks.ValidName(ref):
		field = `t.name=$3`
	default:
		return tasks.Task{}, fmt.Errorf("%w: %q", tasks.ErrNotFound, ref)
	}
	row, err := scanTask(q.QueryRow(ctx, `SELECT `+columns+` FROM `+table+` WHERE `+ledgerWhere(l)+` AND `+field, l.OwnerUserID, l.Scope, ref))
	if errors.Is(err, pgx.ErrNoRows) {
		return row, fmt.Errorf("%w: %q", tasks.ErrNotFound, ref)
	}
	return row, err
}

func inTx[T any](ctx context.Context, pool *pgxpool.Pool, fn func(pgx.Tx) (T, error)) (T, error) {
	var zero T
	tx, err := BeginNamespaceWrite(ctx, pool)
	if err != nil {
		return zero, err
	}
	defer func() {
		rollback, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		_ = tx.Rollback(rollback)
	}()
	value, err := fn(tx)
	if err != nil {
		return zero, err
	}
	if err = tx.Commit(ctx); err != nil {
		return zero, err
	}
	return value, nil
}

func lock(ctx context.Context, tx pgx.Tx, key string, shared bool) error {
	fn := `pg_advisory_xact_lock`
	if shared {
		fn += `_shared`
	}
	_, err := tx.Exec(ctx, `SELECT `+fn+`(hashtextextended($1,0))`, key)
	return err
}
func lockKey(l tasks.Ledger) string { return l.OwnerUserID + "|" + l.Scope + "|" }

func nameError(err error) error {
	var pe *pgconn.PgError
	if errors.As(err, &pe) && pe.Code == "23505" && pe.ConstraintName == "tasks_name_key" {
		return tasks.ErrNameTaken
	}
	return err
}

func (ps *PostgresStore) Add(ctx context.Context, l tasks.Ledger, parentRef string, items []tasks.NewTask) ([]tasks.Task, error) {
	for _, item := range items {
		if item.Name != "" && !tasks.ValidName(item.Name) {
			return nil, tasks.ErrBadName
		}
	}
	return ledgerTx(ctx, ps.pool, l, func(tx pgx.Tx) ([]tasks.Task, error) {
		// Use a shared tree lock against Drop's exclusive lock so a drop's
		// subtree cannot gain a row between its lock and update statements.
		key := lockKey(l)
		if err := lock(ctx, tx, "tasks-tree|"+key, true); err != nil {
			return nil, err
		}
		var parentID, prefix string
		if parentRef != "" {
			p, err := resolve(ctx, tx, l, parentRef)
			if err != nil {
				return nil, err
			}
			parentID = p.ID
			prefix = p.Handle + "."
		}
		// A row lock cannot serialize an empty sibling partition. Serialize MAX+1
		// per owner, scope and parent even when no sibling row exists yet.
		if err := lock(ctx, tx, "tasks-ordinal|"+key+parentID, false); err != nil {
			return nil, err
		}
		var next int
		err := tx.QueryRow(ctx, `SELECT coalesce(max(t.ordinal),0)+1 FROM `+table+` WHERE `+ledgerWhere(l)+`
 AND t.parent_id IS NOT DISTINCT FROM nullif($3::text,'')::uuid`, l.OwnerUserID, l.Scope, parentID).Scan(&next)
		if err != nil {
			return nil, err
		}
		var out []tasks.Task
		for i, item := range items {
			r, err := scanTask(tx.QueryRow(ctx, `INSERT INTO `+table+`
 (owner_user_id,scope,handle,conversation_id,parent_id,ordinal,name,content,active_form,metadata)
 VALUES (nullif($1::text,'')::uuid,$2::text::ltree,$3::text::ltree,nullif($4::text,'')::uuid,
 nullif($5::text,'')::uuid,$6,nullif($7,''),$8,$9,$10) RETURNING `+columns,
				l.OwnerUserID, l.Scope, prefix+strconv.Itoa(next+i), item.CreatedByConversation, parentID, next+i, item.Name, item.Content, item.ActiveForm, metadataOrEmpty(item.Metadata)))
			if err != nil {
				return nil, nameError(err)
			}
			out = append(out, r)
		}
		return out, nil
	})
}

func metadataOrEmpty(m map[string]string) map[string]string {
	if m == nil {
		return map[string]string{}
	}
	return m
}

func (ps *PostgresStore) Update(ctx context.Context, l tasks.Ledger, changes []tasks.Change) ([]tasks.Task, error) {
	return ledgerTx(ctx, ps.pool, l, func(tx pgx.Tx) ([]tasks.Task, error) {
		statuses := make(map[string]tasks.Status, len(changes))
		ids := make([]string, 0, len(changes))
		for _, ch := range changes {
			if !ch.Status.UserSettable() {
				return nil, tasks.ErrInvalidStatus
			}
			t, err := resolve(ctx, tx, l, ch.Handle)
			if err != nil {
				return nil, err
			}
			if _, ok := statuses[t.ID]; !ok {
				ids = append(ids, t.ID)
			}
			statuses[t.ID] = ch.Status
		}
		// Every multi-row mutation locks in UUID order, independent of input order.
		if err := lockRows(ctx, tx, ids); err != nil {
			return nil, err
		}
		var out []tasks.Task
		for _, id := range ids {
			t, err := scanTask(tx.QueryRow(ctx, `UPDATE `+table+` SET status=$2,updated_at=now() WHERE id=$1 RETURNING `+columns, id, statuses[id]))
			if err != nil {
				return nil, err
			}
			out = append(out, t)
		}
		tasks.SortTasks(out)
		return out, nil
	})
}

func lockRows(ctx context.Context, tx pgx.Tx, ids []string) error {
	rows, err := tx.Query(ctx, `SELECT id FROM conversations.tasks WHERE id=ANY($1::text[]::uuid[]) ORDER BY id FOR NO KEY UPDATE`, ids)
	if err != nil {
		return err
	}
	rows.Close()
	return rows.Err()
}

func (ps *PostgresStore) Drop(ctx context.Context, l tasks.Ledger, ref, reason string) ([]tasks.Task, error) {
	if reason == "" {
		return nil, tasks.ErrDropReason
	}
	return ledgerTx(ctx, ps.pool, l, func(tx pgx.Tx) ([]tasks.Task, error) {
		if err := lock(ctx, tx, "tasks-tree|"+lockKey(l), false); err != nil {
			return nil, err
		}
		root, err := resolve(ctx, tx, l, ref)
		if err != nil {
			return nil, err
		}
		// Lock every subtree row, including the unassigned ones Assign/Claim race for.
		rows, err := tx.Query(ctx, `SELECT t.id::text,coalesce(t.assignee,'') FROM `+table+` WHERE `+
			ledgerWhere(l)+` AND t.handle <@ $3::text::ltree ORDER BY t.id FOR NO KEY UPDATE`, l.OwnerUserID, l.Scope, root.Handle)
		if err != nil {
			return nil, err
		}
		defer rows.Close()
		var ids []string
		for rows.Next() {
			var id, a string
			if err = rows.Scan(&id, &a); err != nil {
				return nil, err
			}
			if a != "" {
				return nil, fmt.Errorf("%w: %s", tasks.ErrAssigned, a)
			}
			ids = append(ids, id)
		}
		if err = rows.Err(); err != nil {
			return nil, err
		}
		out, err := collect(ctx, tx, `UPDATE `+table+` SET status='dropped',drop_reason=$2,updated_at=now()
 WHERE id=ANY($1::text[]::uuid[]) AND status NOT IN ('completed','failed','dropped') RETURNING `+columns, ids, reason)
		tasks.SortTasks(out)
		return out, err
	})
}

func (ps *PostgresStore) List(ctx context.Context, f tasks.ListFilter) ([]tasks.Task, error) {
	sql := `SELECT ` + columns + ` FROM ` + table + ` WHERE true`
	var args []any
	if f.Ledger != nil {
		sql += ` AND ` + ledgerWhere(*f.Ledger)
		args = append(args, f.Ledger.OwnerUserID, f.Ledger.Scope)
	} else {
		if f.OwnerUserID != nil {
			args = append(args, *f.OwnerUserID)
			sql += ` AND ` + ownerWhere(*f.OwnerUserID, len(args))
		}
		if f.ScopeUnder != "" {
			args = append(args, f.ScopeUnder)
			sql += fmt.Sprintf(` AND t.scope <@ $%d::text::ltree`, len(args))
		}
	}
	if !f.IncludeDropped {
		sql += ` AND t.status <> 'dropped'`
	}
	if f.Status != "" {
		args = append(args, f.Status)
		sql += fmt.Sprintf(` AND t.status=$%d`, len(args))
	}
	if f.Assignee != "" {
		args = append(args, f.Assignee)
		sql += fmt.Sprintf(` AND t.assignee=$%d`, len(args))
	}
	if len(f.Metadata) > 0 {
		args = append(args, f.Metadata)
		sql += fmt.Sprintf(` AND t.metadata @> $%d::jsonb`, len(args))
	}
	// Keep the ordering and exclusive keyset predicate identical. A C
	// collation matches the in-memory store's bytewise scope comparisons.
	key := `t.scope::text,` + numericHandleKey
	if f.OwnerUserID != nil || f.After.Handle != "" {
		key = `t.scope::text COLLATE "C",` + numericHandleKey
	}
	if f.After.Handle != "" {
		args = append(args, f.After.Scope, f.After.Handle)
		sql += fmt.Sprintf(` AND (`+key+`) > ($%d::text,string_to_array($%d::text,'.')::int[])`, len(args)-1, len(args))
	}
	sql += ` ORDER BY t.owner_user_id NULLS FIRST,` + key
	if f.Limit > 0 {
		args = append(args, f.Limit)
		sql += fmt.Sprintf(` LIMIT $%d`, len(args))
	}
	return collect(ctx, ps.pool, sql, args...)
}

func (ps *PostgresStore) mutate(ctx context.Context, l tasks.Ledger, ref, clause string, args ...any) (tasks.Task, error) {
	return ledgerTx(ctx, ps.pool, l, func(tx pgx.Tx) (tasks.Task, error) {
		t, err := resolve(ctx, tx, l, ref)
		if err != nil {
			return tasks.Task{}, err
		}
		return scanTask(tx.QueryRow(ctx, `UPDATE `+table+` SET updated_at=now(), `+clause+` WHERE t.id=$1 RETURNING `+columns, append([]any{t.ID}, args...)...))
	})
}

func (ps *PostgresStore) Assign(ctx context.Context, l tasks.Ledger, ref, assignee string) (tasks.Task, error) {
	return ps.mutate(ctx, l, ref, `assignee=nullif($2,'')`, assignee)
}

const release = `assignee=NULL, status='pending', drop_reason=NULL,
 metadata=t.metadata || jsonb_build_object('released_from',coalesce(t.assignee,''))`

func (ps *PostgresStore) Release(ctx context.Context, l tasks.Ledger, ref string) (tasks.Task, error) {
	return ledgerTx(ctx, ps.pool, l, func(tx pgx.Tx) (tasks.Task, error) {
		t, err := resolve(ctx, tx, l, ref)
		if err != nil {
			return tasks.Task{}, err
		}
		updated, err := scanTask(tx.QueryRow(ctx, `UPDATE `+table+` SET updated_at=now(), `+release+`
 WHERE t.id=$1 AND t.status IN ('pending','in_progress','blocked','orphaned') RETURNING `+columns, t.ID))
		if errors.Is(err, pgx.ErrNoRows) {
			return tasks.Task{}, tasks.ErrNotClaimable
		}
		return updated, err
	})
}

func (ps *PostgresStore) SetContent(ctx context.Context, l tasks.Ledger, ref, content string) (tasks.Task, error) {
	return ps.mutate(ctx, l, ref, `content=$2`, content)
}

func (ps *PostgresStore) SetName(ctx context.Context, l tasks.Ledger, ref, name string) (tasks.Task, error) {
	if name != "" && !tasks.ValidName(name) {
		return tasks.Task{}, tasks.ErrBadName
	}
	t, err := ps.mutate(ctx, l, ref, `name=nullif($2,'')`, name)
	return t, nameError(err)
}

func (ps *PostgresStore) Claim(ctx context.Context, l tasks.Ledger, ref, assignee string) (tasks.Task, error) {
	if assignee == "" {
		return tasks.Task{}, tasks.ErrEmptyAssignee
	}
	return ledgerTx(ctx, ps.pool, l, func(tx pgx.Tx) (tasks.Task, error) {
		t, err := resolve(ctx, tx, l, ref)
		if err != nil {
			return tasks.Task{}, err
		}
		// Lock for the diagnosis as well as the update, so a concurrent Release
		// cannot erase the reason a claim lost. The write itself is conditional.
		var alreadyAssigned bool
		if err = tx.QueryRow(ctx, `SELECT assignee IS NOT NULL FROM conversations.tasks WHERE id=$1 FOR NO KEY UPDATE`, t.ID).Scan(&alreadyAssigned); err != nil {
			return tasks.Task{}, err
		}
		updated, err := scanTask(tx.QueryRow(ctx, `UPDATE `+table+` SET assignee=$2,status='in_progress',updated_at=now()
 WHERE id=$1 AND assignee IS NULL AND status='pending' RETURNING `+columns, t.ID, assignee))
		if errors.Is(err, pgx.ErrNoRows) {
			if alreadyAssigned {
				return tasks.Task{}, tasks.ErrClaimed
			}
			return tasks.Task{}, tasks.ErrNotClaimable
		}
		return updated, err
	})
}

func (ps *PostgresStore) OrphanAssigned(ctx context.Context, assignee string) ([]tasks.Task, error) {
	return ps.orphanAssigned(ctx, assignee, nil)
}

// OrphanExitedAssigned is the guarded daemon path. The local caller holds the
// child resume claim; recheck durable ownership/status and exclude live
// leases after waiting for the task namespaces, in the same transaction.
func (ps *PostgresStore) OrphanExitedAssigned(ctx context.Context, assignee, daemon string) ([]tasks.Task, error) {
	return ps.orphanAssigned(ctx, assignee, &daemon)
}

// Closed children cannot resume and are not adopted on restart. Any daemon
// may reconcile those retained tombstones, still excluding a live lease.
// For daraja, a relay disconnect or an abandoned wait can look like an exit
// locally, but only a concrete process outcome is evidence for reassignment.
const eligibleExited = `c.status='exited'
AND (coalesce(nullif(c.labels->>'rafiki/daraja-notice-launch',''),c.labels->>'rafiki/daraja-pgid','')='' OR c.labels->>'rafiki/daraja-exit-confirmed'='true')
AND (c.closed_at IS NOT NULL OR
 (coalesce(c.daemon_id,'')=$2 AND coalesce(c.labels->>'rafiki/daemon', $2)=$2))
AND NOT EXISTS (SELECT 1 FROM conversations.conversation_lease l WHERE l.conversation_id=c.conversation_id AND l.expires_at>clock_timestamp())`

// ExitAssignmentCandidate is a distinct unfinished assignee and its current
// durable eligibility. Non-exited candidates still advance the page cursor.
type ExitAssignmentCandidate struct {
	Assignee        string
	Exited          bool
	UncertainClosed bool
}

// ExitedWithAssignments seeks one distinct assignee per step in the partial
// unfinished-assignee index. At most limit child/lease lookups are needed even
// if the entire page consists of ineligible assignees or one child has many
// tasks. The result is a hint, never a claim.
func (ps *PostgresStore) ExitedWithAssignments(ctx context.Context, after, daemon string, limit int) ([]ExitAssignmentCandidate, error) {
	rows, err := ps.pool.Query(ctx, `WITH RECURSIVE page(assignee,n) AS (
		VALUES($1::text,0) UNION ALL
		SELECT next.assignee,page.n+1 FROM page CROSS JOIN LATERAL (
			SELECT t.assignee FROM conversations.tasks t WHERE t.assignee>page.assignee
			AND t.status IN ('pending','in_progress','blocked') ORDER BY t.assignee LIMIT 1
		) next WHERE page.n<$3
	) SELECT p.assignee, EXISTS (SELECT 1 FROM conversations.child c WHERE c.child_id=p.assignee AND `+eligibleExited+`),
     EXISTS (SELECT 1 FROM conversations.child c WHERE c.child_id=p.assignee AND c.closed_at IS NOT NULL
       AND coalesce(nullif(c.labels->>'rafiki/daraja-notice-launch',''),c.labels->>'rafiki/daraja-pgid','')<>'' AND c.labels->>'rafiki/daraja-exit-confirmed' IS DISTINCT FROM 'true')
	FROM page p WHERE p.n>0 ORDER BY p.n`, after, daemon, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[ExitAssignmentCandidate])
}

func (ps *PostgresStore) orphanAssigned(ctx context.Context, assignee string, daemon *string) ([]tasks.Task, error) {
	if assignee == "" {
		return nil, nil
	}
	out, err := inTx(ctx, ps.pool, func(tx pgx.Tx) ([]tasks.Task, error) {
		rows, err := tx.Query(ctx, `SELECT DISTINCT coalesce(owner_user_id::text,'') FROM conversations.tasks WHERE assignee=$1 AND status IN ('pending','in_progress','blocked')`, assignee)
		if err != nil {
			return nil, err
		}
		owners, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			return nil, err
		}
		slices.Sort(owners)
		for _, owner := range owners {
			if err := lockTaskNamespace(ctx, tx, owner); err != nil {
				return nil, err
			}
		}
		rows, err = tx.Query(ctx, `SELECT DISTINCT coalesce(owner_user_id::text,''),scope::text FROM conversations.tasks WHERE assignee=$1 AND coalesce(owner_user_id::text,'')=ANY($2::text[]) AND status IN ('pending','in_progress','blocked') ORDER BY 1,2`, assignee, owners)
		if err != nil {
			return nil, err
		}
		ledgers, err := pgx.CollectRows(rows, pgx.RowToStructByPos[tasks.Ledger])
		if err != nil {
			return nil, err
		}
		for _, l := range ledgers {
			if err := LockLedgers(ctx, tx, l.OwnerUserID, l.Scope); err != nil {
				return nil, err
			}
		}
		if daemon != nil {
			var id string
			err := tx.QueryRow(ctx, `SELECT c.child_id FROM conversations.child c WHERE c.child_id=$1 AND `+eligibleExited+` FOR UPDATE OF c`, assignee, *daemon).Scan(&id)
			if errors.Is(err, pgx.ErrNoRows) {
				return nil, nil
			}
			if err != nil {
				return nil, err
			}
		}
		return collect(ctx, tx, `WITH held AS MATERIALIZED (
 SELECT id FROM conversations.tasks WHERE assignee=$1 AND coalesce(owner_user_id::text,'')=ANY($2::text[]) AND status IN ('pending','in_progress','blocked') ORDER BY id FOR NO KEY UPDATE
 ) UPDATE `+table+` SET updated_at=now(),
 status=CASE WHEN t.scope <@ 'child' THEN 'orphaned' ELSE 'pending' END,
 assignee=CASE WHEN t.scope <@ 'child' THEN t.assignee END,
 drop_reason=CASE WHEN t.scope <@ 'child' THEN t.drop_reason END,
 metadata=CASE WHEN t.scope <@ 'child' THEN t.metadata ELSE t.metadata || jsonb_build_object('released_from',t.assignee) END
 FROM held WHERE t.id=held.id RETURNING `+columns, assignee, owners)
	})
	err = MapGuardedMemoryError(ctx, err)
	tasks.SortTasks(out)
	return out, err
}

func (ps *PostgresStore) SetBlockedBy(ctx context.Context, l tasks.Ledger, ref string, refs []string) (tasks.Task, error) {
	return ledgerTx(ctx, ps.pool, l, func(tx pgx.Tx) (tasks.Task, error) {
		// Serialize graph edits before reading any edge. Two transactions adding
		// opposite edges would otherwise both see an acyclic snapshot.
		if err := lock(ctx, tx, "tasks-blockers|"+lockKey(l), false); err != nil {
			return tasks.Task{}, err
		}
		t, err := resolve(ctx, tx, l, ref)
		if err != nil {
			return tasks.Task{}, err
		}
		var ids []string
		seen := make(map[string]bool, len(refs))
		for _, ref := range refs {
			b, err := resolve(ctx, tx, l, ref)
			if errors.Is(err, tasks.ErrNotFound) {
				if id, parseErr := uuid.Parse(ref); parseErr == nil {
					b, err = scanTask(tx.QueryRow(ctx, `SELECT `+columns+` FROM `+table+` WHERE t.id=$1 AND `+ownerWhere(l.OwnerUserID, 2), id.String(), l.OwnerUserID))
					if errors.Is(err, pgx.ErrNoRows) {
						err = tasks.ErrNotFound
					}
				}
			}
			if err != nil {
				return tasks.Task{}, err
			}
			if b.Ledger() != l {
				return tasks.Task{}, tasks.ErrCrossLedger
			}
			if !seen[b.ID] {
				ids = append(ids, b.ID)
				seen[b.ID] = true
			}
		}
		var cycle bool
		err = tx.QueryRow(ctx, `WITH RECURSIVE reachable(id) AS (
 SELECT unnest($1::text[]::uuid[])
 UNION SELECT e.blocker_id FROM conversations.task_blocker e JOIN reachable r ON r.id=e.task_id
 ) SELECT EXISTS(SELECT 1 FROM reachable WHERE id=$2)`, ids, t.ID).Scan(&cycle)
		if err != nil {
			return tasks.Task{}, err
		}
		if cycle {
			return tasks.Task{}, tasks.ErrCycle
		}
		if _, err = tx.Exec(ctx, `DELETE FROM conversations.task_blocker WHERE task_id=$1`, t.ID); err != nil {
			return tasks.Task{}, err
		}
		if _, err = tx.Exec(ctx, `INSERT INTO conversations.task_blocker(task_id,blocker_id) SELECT $1, unnest($2::text[]::uuid[])`, t.ID, ids); err != nil {
			return tasks.Task{}, err
		}
		return scanTask(tx.QueryRow(ctx, `UPDATE `+table+` SET updated_at=now() WHERE id=$1 RETURNING `+columns, t.ID))
	})
}

func (ps *PostgresStore) Frontier(ctx context.Context, l tasks.Ledger, metadata map[string]string, limit int) ([]tasks.Task, error) {
	if limit <= 0 {
		limit = 100
	}
	return collect(ctx, ps.pool, `SELECT `+columns+` FROM `+table+` WHERE `+ledgerWhere(l)+`
 AND t.status='pending' AND t.assignee IS NULL AND t.metadata @> $3::jsonb
 AND NOT EXISTS(SELECT 1 FROM conversations.task_blocker e JOIN conversations.tasks b ON b.id=e.blocker_id
 WHERE e.task_id=t.id AND b.status NOT IN ('completed','dropped')) ORDER BY `+numericHandleKey+` LIMIT $4`, l.OwnerUserID, l.Scope, metadataOrEmpty(metadata), limit)
}

func (ps *PostgresStore) Ledgers(ctx context.Context, owner, under string) ([]tasks.LedgerSummary, error) {
	sql := `SELECT t.scope::text,t.status,count(*) FROM ` + table + ` WHERE ` + ownerWhere(owner, 1)
	args := []any{owner}
	if under != "" {
		sql += ` AND t.scope <@ $2::text::ltree`
		args = append(args, under)
	}
	rows, err := ps.pool.Query(ctx, sql+` GROUP BY t.scope,t.status ORDER BY t.scope::text`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []tasks.LedgerSummary
	for rows.Next() {
		var scope string
		var s tasks.Status
		var n int
		if err = rows.Scan(&scope, &s, &n); err != nil {
			return nil, err
		}
		if len(out) == 0 || out[len(out)-1].Ledger.Scope != scope {
			out = append(out, tasks.LedgerSummary{Ledger: tasks.Ledger{OwnerUserID: owner, Scope: scope}, Counts: make(map[tasks.Status]int)})
		}
		out[len(out)-1].Counts[s] = n
	}
	return out, rows.Err()
}
