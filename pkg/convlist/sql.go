// SPDX-License-Identifier: Apache-2.0

package convlist

import (
	"encoding/json"
	"fmt"
	"strings"

	"go.graveland.dev/rafiki/pkg/insights"
	"go.graveland.dev/rafiki/pkg/recall"
)

type argList struct{ args []any }

func (a *argList) next(v any) string {
	a.args = append(a.args, v)
	return fmt.Sprintf("$%d", len(a.args))
}

// EligibleSQL is the listing's eligibility rule for the conversation aliased
// as alias: a conversation is listed once it has a message or borrows one.
func EligibleSQL(alias string) string {
	return "(" + alias + ".node_count > 0 OR " + alias + ".fork_from IS NOT NULL)"
}

func eligibleWhere(a *argList, scope insights.Scope) string {
	return scope.Where(&a.args, "c.owner_user_id", "c.id", "c.external_ref") +
		" AND coalesce(c.origin_entrypoint, '') <> ALL(" + a.next(recall.ExcludedEntrypoints) + "::text[])" +
		" AND " + EligibleSQL("c")
}

// eligibleRows projects conversation and agent fields from a source aliased c.
func eligibleRows(from string) string {
	return `
	SELECT c.id AS id,
	       coalesce(c.name, '') AS name,
	       coalesce(u.username, '') AS owner,
	       coalesce(c.model, '') AS model,
	       c.cwd AS cwd,
	       c.created_at AS created_at,
	       c.updated_at AS updated_at,
	       c.closed_at AS closed_at,
	       c.parent_conversation_id AS parent_id,
	       coalesce(k1.child_id, k2.child_id) AS child_id,
	       coalesce(k1.kind, k2.kind) AS child_kind,
	       coalesce(k1.name, k2.name) AS child_name,
	       coalesce(k1.cwd, k2.cwd) AS child_cwd,
	       coalesce(k1.labels, k2.labels) AS child_labels,
	       coalesce(k1.closed_at, k2.closed_at) AS child_closed_at,
	       coalesce(k1.exited_at, k2.exited_at) AS child_exited_at,
	       CASE
	           WHEN coalesce(k1.child_id, k2.child_id) IS NULL THEN '` + string(StateNoAgent) + `'
	           WHEN coalesce(k1.closed_at, k2.closed_at) IS NOT NULL THEN '` + string(StateClosed) + `'
	           WHEN coalesce(k1.exited_at, k2.exited_at) IS NOT NULL THEN '` + string(StateExited) + `'
	           ELSE '` + string(StateOpen) + `'
	       END AS state
	FROM ` + from + `
	LEFT JOIN conversations.users u ON u.id = c.owner_user_id
	-- child_conversation_idx is not unique: two child rows can share one
	-- conversation, and a plain join would duplicate the row, double its
	-- ChildCount and double its listing. Take one child deterministically,
	-- the lowest child_id.
	LEFT JOIN LATERAL (
	    SELECT ch.* FROM conversations.child ch
	    WHERE ch.conversation_id = c.id
	    ORDER BY ch.child_id
	    LIMIT 1
	) k1 ON true
	LEFT JOIN conversations.child k2 ON k2.child_id = split_part(c.external_ref, ':', 1)`
}

const pageColumns = `p.id::text,
       p.name,
       p.model,
       p.owner,
       p.created_at,
       p.updated_at,
       p.closed_at,
       coalesce(p.parent_id::text, ''),
       coalesce(p.child_id, ''),
       coalesce(p.child_name, ''),
       coalesce(p.child_kind, ''),
       p.state`

func parentClause(a *argList, col, parent string) string {
	if parent == "" {
		return col + " IS NULL"
	}
	return col + " = " + a.next(parent) + "::uuid"
}

func sortColumn(sort Sort) string {
	switch sort {
	case SortCreated:
		return "created_at"
	case SortRelevance:
		return "score"
	default:
		return "updated_at"
	}
}

func keysetClause(a *argList, sort Sort, cursor listCursorState) string {
	var value any
	op := "<"
	if sort == SortRelevance {
		if cursor.F == nil {
			return ""
		}
		value, op = *cursor.F, ">"
	} else {
		if cursor.T == nil {
			return ""
		}
		value = *cursor.T
	}
	return " AND (" + sortColumn(sort) + ", id) " + op + " (" + a.next(value) + ", " + a.next(cursor.ID) + "::uuid)"
}

func pageOrder(sort Sort, prefix string) string {
	direction := " DESC"
	if sort == SortRelevance {
		direction = " ASC"
	}
	// Qualify id in the outer query to order by uuid, not the text projection.
	return prefix + sortColumn(sort) + direction + ", " + prefix + "id" + direction
}

func unfilteredPageSQL(scope insights.Scope, sort Sort, parent string, cursor listCursorState, limit int) (string, []any) {
	var a argList
	where := eligibleWhere(&a, scope) + " AND " + parentClause(&a, "c.parent_conversation_id", parent) + keysetClause(&a, sort, cursor)
	// Bound the conversation scan before joining users and agents. The row's
	// parent need not itself be eligible or in scope.
	from := `(SELECT c.* FROM conversations.conversation c WHERE ` + where + `
 ORDER BY ` + pageOrder(sort, "") + ` LIMIT ` + a.next(limit+1) + `) c`
	return `SELECT ` + pageColumns + ` FROM (` + eligibleRows(from) + `) p
 ORDER BY ` + pageOrder(sort, "p."), a.args
}

func childCountsSQL(scope insights.Scope, ids []string) (string, []any) {
	a := argList{args: []any{ids}}
	return `SELECT c.parent_conversation_id::text, count(*)
 FROM conversations.conversation c
 WHERE c.parent_conversation_id = ANY($1::uuid[]) AND ` + eligibleWhere(&a, scope) + ` GROUP BY 1`, a.args
}

const turnCountsSQL = `SELECT conversation_id::text, count(*)
 FROM conversations.conversation_turn WHERE conversation_id = ANY($1::uuid[]) GROUP BY 1`

func filteredPageSQL(scope insights.Scope, f Filter, sort Sort, parent string, cursor listCursorState, limit int) (string, []any, error) {
	var a argList
	elig := eligibleRows("conversations.conversation c") + " WHERE " + eligibleWhere(&a, scope)
	haveQuery := f.Query != ""
	var mConds []string
	if len(f.States) > 0 {
		states := make([]string, len(f.States))
		for n, s := range f.States {
			states[n] = string(s)
		}
		mConds = append(mConds, "e.state = ANY("+a.next(states)+")")
	}
	if len(f.Kinds) > 0 {
		// No-agent rows carry a NULL child_kind, which never matches ANY, so a
		// non-empty kind list excludes them without a separate clause.
		mConds = append(mConds, "e.child_kind = ANY("+a.next(f.Kinds)+")")
	}
	if f.NameContains != "" {
		pat := a.next(ilikePattern(f.NameContains))
		mConds = append(mConds, "(e.name ILIKE "+pat+" ESCAPE '\\' OR coalesce(e.child_name, '') ILIKE "+pat+" ESCAPE '\\')")
	}
	if f.CwdContains != "" {
		pat := a.next(ilikePattern(f.CwdContains))
		mConds = append(mConds, "(coalesce(e.cwd, '') ILIKE "+pat+" ESCAPE '\\' OR coalesce(e.child_cwd, '') ILIKE "+pat+" ESCAPE '\\')")
	}
	if len(f.Labels) > 0 {
		b, err := json.Marshal(f.Labels)
		if err != nil {
			return "", nil, fmt.Errorf("encode labels filter: %w", err)
		}
		// A child's labels column is NOT NULL, and a no-agent row has no
		// labels at all, so the containment also drops childless rows.
		mConds = append(mConds, "e.child_labels @> "+a.next(string(b))+"::jsonb")
	}
	if f.Since != nil {
		mConds = append(mConds, "e.updated_at >= "+a.next(*f.Since))
	}
	if f.Until != nil {
		mConds = append(mConds, "e.updated_at < "+a.next(*f.Until))
	}

	// The score of a matched conversation is the min BM25 expression over its
	// windows: negative for a match, so score < 0 is the match test and the
	// same expression feeds the relevance order.
	matched := "SELECT e.*"
	if haveQuery {
		qArg := a.next(f.Query)
		matched += ", wm.score"
		matched += `
	FROM elig e
	CROSS JOIN LATERAL (
	    SELECT min(w.text <@> to_bm25query(` + qArg + ", '" + bm25WindowIndex + `')) AS score
	    FROM conversations.conversation_window w
	    WHERE w.conversation_id = e.id
	) wm`
	} else {
		matched += "\nFROM elig e"
	}
	if haveQuery {
		mConds = append([]string{"wm.score < 0"}, mConds...)
	}
	if len(mConds) > 0 {
		matched += "\nWHERE " + strings.Join(mConds, "\n  AND ")
	}

	// The visible set: matched rows plus every ancestor that is itself
	// eligible. With relevance the walk also carries each matched row's score
	// up the parent chain so an ancestor-only row takes the best score among
	// its matched descendants.
	var visible string
	if sort == SortRelevance {
		visible = `,
	walk AS (
	    SELECT m.id AS node, m.parent_id AS up, m.id AS origin, m.score AS score
	    FROM matched m
	    UNION
	    SELECT e.id, e.parent_id, walk.origin, walk.score
	    FROM elig e JOIN walk ON e.id = walk.up
	),
	vrow AS (
	    SELECT e.*,
	           CASE WHEN m.id IS NOT NULL THEN m.score
	                ELSE (SELECT min(walk.score) FROM walk
	                       WHERE walk.node = v.node AND walk.origin <> v.node)
	           END AS score
	    FROM (SELECT DISTINCT node FROM walk) v
	    JOIN elig e ON e.id = v.node
	    LEFT JOIN matched m ON m.id = v.node
	)`
	} else {
		visible = `,
	tree AS (
	    SELECT id, parent_id FROM matched
	    UNION
	    SELECT e.id, e.parent_id FROM elig e JOIN tree ON e.id = tree.parent_id
	),
	vrow AS (
	    SELECT e.* FROM elig e JOIN tree ON e.id = tree.id
	)`
	}

	pageWhere := parentClause(&a, "parent_id", parent) + keysetClause(&a, sort, cursor)
	limArg := a.next(limit + 1)

	query := `WITH RECURSIVE elig AS (` + elig + `
),
matched AS (` + matched + `)` + visible + `,
page AS (
    SELECT * FROM vrow
    WHERE ` + pageWhere + `
    ORDER BY ` + pageOrder(sort, "") + `
    LIMIT ` + limArg + `
)
SELECT ` + pageColumns + `, coalesce(cc.n, 0)` + scoreColumn(sort) + `
FROM page p
LEFT JOIN (
    SELECT parent_id, count(*)::int AS n
    FROM vrow WHERE parent_id IS NOT NULL GROUP BY parent_id
) cc ON cc.parent_id = p.id
ORDER BY ` + pageOrder(sort, "p.")
	return query, a.args, nil
}

// scoreColumn appends the trailing score output column for the relevance sort.
func scoreColumn(sort Sort) string {
	if sort == SortRelevance {
		return ",\n       p.score"
	}
	return ""
}
