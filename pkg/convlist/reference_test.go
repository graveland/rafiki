// SPDX-License-Identifier: Apache-2.0

package convlist

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/insights"
	"go.graveland.dev/rafiki/pkg/recall"
)

// referenceList keeps the original recursive listing and lateral aggregates
// as an independent SQL oracle. Its legacy cost field is not compared.
func referenceList(ctx context.Context, db *Store, scope insights.Scope, f Filter) ([]Row, string, error) {
	limit := f.Limit
	if limit <= 0 {
		limit = defaultListLimit
	} else if limit > maxListLimit {
		limit = maxListLimit
	}
	sort := normalizeListSort(f.Sort)
	if sort == SortRelevance && f.Query == "" {
		return nil, "", ErrRelevanceNeedsQuery
	}

	// A malformed parent matches nothing, the same answer an unknown
	// well-formed parent gives, so callers cannot distinguish the two the
	// same way Visible cannot. The check is strict: spellings uuid.Parse
	// tolerates but Postgres' ::uuid cast refuses must land here too, not in
	// a SQL error. A canonical uuid spelled in either case names one parent,
	// so the id is lower-cased once, here: the cursor carries that spelling
	// and the page clause binds it, and a continuation that passes the id
	// this listing reports (Postgres renders uuids in lower case) must be
	// accepted.
	parent := ""
	if f.ParentConversationID != "" {
		if !strictUUID(f.ParentConversationID) {
			return nil, "", nil
		}
		parent = strings.ToLower(f.ParentConversationID)
	}

	var cursorID string
	var cursorAt *time.Time
	var cursorScore *float64
	if f.Cursor != "" {
		cs, err := decodeListCursor(f.Cursor, sort, parent)
		if err != nil {
			return nil, "", err
		}
		cursorID = cs.ID
		cursorAt = cs.T
		cursorScore = cs.F
	}

	haveQuery := f.Query != ""
	if haveQuery {
		ok, err := db.bm25WindowAvailable(ctx)
		if err != nil {
			return nil, "", err
		}
		if !ok {
			return nil, "", ErrContentSearchUnavailable
		}
	}

	// Placeholders map to bind args by allocation order, not by their
	// position in the SQL text: each clause below allocates its own
	// arguments as the builder reaches it.
	var a argList
	scopeCond := scope.Where(&a.args, "c.owner_user_id", "c.id", "c.external_ref")
	exclArg := a.next(recall.ExcludedEntrypoints)

	elig := `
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
	FROM conversations.conversation c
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
	LEFT JOIN conversations.child k2 ON k2.child_id = split_part(c.external_ref, ':', 1)
	WHERE ` + scopeCond + `
	  AND coalesce(c.origin_entrypoint, '') <> ALL(` + exclArg + `::text[])
	  AND (c.node_count > 0 OR c.fork_from IS NOT NULL)`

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
			return nil, "", fmt.Errorf("encode labels filter: %w", err)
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

	pageWhere := ""
	if parent == "" {
		pageWhere = "parent_id IS NULL"
	} else {
		pageWhere = "parent_id = " + a.next(parent) + "::uuid"
	}
	switch sort {
	case SortCreated:
		if cursorAt != nil {
			tArg := a.next(*cursorAt)
			idArg := a.next(cursorID)
			pageWhere += "\n  AND (created_at, id) < (" + tArg + ", " + idArg + "::uuid)"
		}
	case SortRelevance:
		if cursorScore != nil {
			fArg := a.next(*cursorScore)
			idArg := a.next(cursorID)
			pageWhere += "\n  AND (score, id) > (" + fArg + ", " + idArg + "::uuid)"
		}
	default:
		if cursorAt != nil {
			tArg := a.next(*cursorAt)
			idArg := a.next(cursorID)
			pageWhere += "\n  AND (updated_at, id) < (" + tArg + ", " + idArg + "::uuid)"
		}
	}
	limArg := a.next(limit + 1)

	order := ""
	// outerOrder qualifies every term: a bare id would resolve to the
	// p.id::text output column and order ties by text, while the page and the
	// keyset order by uuid.
	outerOrder := ""
	switch sort {
	case SortCreated:
		order = "created_at DESC, id DESC"
		outerOrder = "p.created_at DESC, p.id DESC"
	case SortRelevance:
		order = "score ASC, id ASC"
		outerOrder = "p.score ASC, p.id ASC"
	default:
		order = "updated_at DESC, id DESC"
		outerOrder = "p.updated_at DESC, p.id DESC"
	}

	query := `WITH RECURSIVE elig AS (` + elig + `
),
matched AS (` + matched + `)` + visible + `,
page AS (
    SELECT * FROM vrow
    WHERE ` + pageWhere + `
    ORDER BY ` + order + `
    LIMIT ` + limArg + `
)
SELECT p.id::text,
       p.name,
       p.model,
       p.owner,
       p.created_at,
       p.updated_at,
       p.closed_at,
       coalesce(tt.turns, 0),
       coalesce(tc.cost_usd, 0),
       coalesce(p.parent_id::text, ''),
       cc.n,
       coalesce(p.child_id, ''),
       coalesce(p.child_name, ''),
       coalesce(p.child_kind, ''),
       p.state` + scoreColumn(sort) + `
FROM page p
LEFT JOIN LATERAL (
    SELECT count(*) AS turns
    FROM conversations.conversation_turn WHERE conversation_id = p.id
) tt ON true
LEFT JOIN LATERAL (
    SELECT coalesce(sum(
        coalesce(t2.input_tokens, 0)       * coalesce(mp.prompt_usd, 0) +
        coalesce(t2.output_tokens, 0)      * coalesce(mp.completion_usd, 0) +
        coalesce(t2.cache_read_tokens, 0)  * coalesce(mp.cache_read_usd, 0)
    ), 0) AS cost_usd
    FROM conversations.conversation_turn t2
    LEFT JOIN conversations.model_pricing mp ON mp.model_id = t2.model
    WHERE t2.conversation_id = p.id
) tc ON true
LEFT JOIN LATERAL (
    SELECT count(*)::int AS n FROM vrow vv WHERE vv.parent_id = p.id
) cc ON true
ORDER BY ` + outerOrder

	rows, err := db.pool.Query(ctx, query, a.args...)
	if err != nil {
		return nil, "", fmt.Errorf("list conversations: %w", err)
	}
	defer rows.Close()

	out := make([]Row, 0, limit)
	// scores rides alongside out for the relevance sort only: the cursor
	// needs the last returned row's score, which the listing does not carry.
	scores := make([]float64, 0, limit)
	for rows.Next() {
		var l Row
		var state string
		dest := []any{
			&l.ID, &l.Name, &l.Model, &l.Owner,
			&l.CreatedAt, &l.LastActivity, &l.ClosedAt,
			&l.Turns, &l.CostUSD,
			&l.ParentConversationID, &l.ChildCount,
			&l.ChildID, &l.ChildName, &l.Kind,
			&state,
		}
		var score float64
		if sort == SortRelevance {
			dest = append(dest, &score)
		}
		if err := rows.Scan(dest...); err != nil {
			return nil, "", fmt.Errorf("scan conversation listing: %w", err)
		}
		l.State = State(state)
		out = append(out, l)
		scores = append(scores, score)
	}
	if err := rows.Err(); err != nil {
		return nil, "", fmt.Errorf("list conversations: %w", err)
	}

	next := ""
	if len(out) > limit {
		out = out[:limit]
		scores = scores[:limit]
		last := out[len(out)-1]
		var at *time.Time
		var sc *float64
		switch sort {
		case SortCreated:
			// The keyset compares the sort column: created_at here,
			// updated_at for the recent sort.
			at = &last.CreatedAt
		case SortRelevance:
			sc = &scores[len(out)-1]
		default:
			at = &last.LastActivity
		}
		next = encodeListCursor(sort, parent, last.ID, at, sc)
	}
	return out, next, nil
}

func TestListMatchesReference(t *testing.T) {
	ctx := context.Background()
	pool := newTestPool(t)
	db := New(pool, nil)
	owner := listOwnerUser(t, pool, "reference-owner")
	other := listOwnerUser(t, pool, "reference-other")
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	after := base.Add(time.Minute)
	before := base.Add(-time.Minute)
	zero := 0
	const exactRef, refPrefix = "c_reference_mid", "c_reference_sibling:"
	root := listConversation(t, pool, listConvSeed{ownerID: owner, updatedAt: before})
	mid := listConversation(t, pool, listConvSeed{ownerID: owner, parentID: root, ref: exactRef, updatedAt: before})
	low := listConversation(t, pool, listConvSeed{ownerID: owner, parentID: mid, updatedAt: before})
	leaf := listConversation(t, pool, listConvSeed{ownerID: owner, parentID: low, name: "needle", cwd: "/needle", updatedAt: after})
	sibling := listConversation(t, pool, listConvSeed{ownerID: owner, parentID: root, ref: refPrefix + "thread", name: "needle", updatedAt: after})
	// An eligible child outside both restricted scopes must not contribute to root's count.
	listConversation(t, pool, listConvSeed{ownerID: other, parentID: root, name: "needle"})
	foreign := listConversation(t, pool, listConvSeed{ownerID: other, name: "needle"})
	foreignChild := listConversation(t, pool, listConvSeed{ownerID: owner, parentID: foreign, name: "needle"})
	ledger := listConversation(t, pool, listConvSeed{ownerID: owner, parentID: root, nodeCnt: &zero, name: "needle"})
	ledgerChild := listConversation(t, pool, listConvSeed{ownerID: owner, parentID: ledger, name: "needle"})
	excluded := listConversation(t, pool, listConvSeed{ownerID: owner, parentID: root, entry: "recall-summary", name: "needle"})
	independent := listConversation(t, pool, listConvSeed{ownerID: owner, name: "needle", updatedAt: after})
	another := listConversation(t, pool, listConvSeed{ownerID: owner, name: "needle", updatedAt: after})
	listChild(t, pool, listChildSeed{childID: "c_reference_open", convID: leaf, kind: "fundi", labels: map[string]string{"team": "infra"}})
	listChild(t, pool, listChildSeed{childID: "c_reference_exited", convID: sibling, kind: "fundi", exitedAt: &after})
	listChild(t, pool, listChildSeed{childID: "c_reference_closed", convID: independent, kind: "claude", closedAt: &after})
	insertTurn(t, pool, leaf, seedTurn{ordinal: 0})
	insertTurn(t, pool, sibling, seedTurn{ordinal: 0})
	insertTurn(t, pool, sibling, seedTurn{ordinal: 1})
	token := fmt.Sprintf("reference%d", time.Now().UnixNano())
	bm25 := listBM25Ready(t, pool)
	if bm25 {
		listWindow(t, pool, leaf, owner, token, 0)
		listWindow(t, pool, sibling, owner, token+" "+token, 0)
		listWindow(t, pool, independent, owner, token, 0)
		listWindow(t, pool, another, owner, token, 0)
	}
	subtree := insights.ScopeSubtree(insights.SubtreeSelector{
		ConversationIDs:     []string{root, low, leaf, foreignChild, ledger, ledgerChild, excluded, independent, another},
		ExternalRefs:        []string{exactRef},
		ExternalRefPrefixes: []string{refPrefix},
	})
	t.Run("subtree_ref_arms", func(t *testing.T) {
		// Both list paths share Scope.Where, so assert the selected children
		// independently of the reference query here.
		c := assert.NewAborting(t)
		rows, next, err := db.List(ctx, subtree, Filter{ParentConversationID: root})
		c.NoError(err, "expand root")
		c.Eq("", next, "next cursor")
		got := make(map[string]bool, len(rows))
		for _, row := range rows {
			got[row.ID] = true
		}
		c.EqDeep(map[string]bool{mid: true, sibling: true}, got, "children selected by exact ref and ref prefix")
	})
	scopes := []struct {
		name  string
		scope insights.Scope
	}{
		{"all", insights.ScopeAll()},
		{"owner", insights.ScopeOwner(owner)},
		{"subtree", subtree},
	}
	parents := []struct{ name, id string }{
		{"top", ""}, {"root", root}, {"foreign", foreign}, {"ledger", ledger},
	}
	filters := []struct {
		name   string
		filter Filter
	}{
		{"none", Filter{}}, {"query", Filter{Query: token}},
		{"state", Filter{States: []State{StateOpen, StateNoAgent}}},
		{"kind", Filter{Kinds: []string{"fundi"}}},
		{"name", Filter{NameContains: "needle"}}, {"cwd", Filter{CwdContains: "/needle"}},
		{"labels", Filter{Labels: map[string]string{"team": "infra"}}},
		{"since", Filter{Since: &base}}, {"until", Filter{Until: &base}},
	}
	sorts := []struct {
		name string
		sort Sort
	}{
		{"recent", SortRecent}, {"created", SortCreated}, {"relevance", SortRelevance},
	}
	for _, s := range scopes {
		for _, order := range sorts {
			for _, p := range parents {
				for _, test := range filters {
					if order.sort == SortRelevance && test.filter.Query == "" {
						continue
					}
					t.Run(s.name+"/"+order.name+"/"+p.name+"/"+test.name, func(t *testing.T) {
						if test.filter.Query != "" && !bm25 {
							t.Skip("BM25 index unavailable")
						}
						c := assert.NewAborting(t)
						f := test.filter
						f.Sort, f.ParentConversationID, f.Limit = order.sort, p.id, 2
						for {
							want, wantNext, err := referenceList(ctx, db, s.scope, f)
							c.NoError(err, "reference list")
							got, next, err := db.List(ctx, s.scope, f)
							c.NoError(err, "list")
							for n := range want {
								want[n].CostUSD = 0
							}
							for n := range got {
								got[n].CostUSD = 0
							}
							// Root has three eligible children in ScopeAll but only two
							// under either restricted scope. Ledger and excluded never count.
							c.EqDeep(want, got, "rows at cursor %q", f.Cursor)
							c.Eq(wantNext, next, "next cursor")
							if next == "" {
								break
							}
							c.True(next != f.Cursor, "cursor must advance")
							f.Cursor = next
						}
					})
				}
			}
		}
	}
}
