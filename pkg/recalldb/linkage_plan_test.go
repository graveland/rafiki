package recalldb

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/multigres/testkit/assert"
)

// TestLinkageMatchesEveryRefShape covers what linkageSQL must keep matching:
// child ids that themselves contain ':' (native subagents), refs more than one
// segment deep, and '_' in an id that must not act as a wildcard.
func TestLinkageMatchesEveryRefShape(t *testing.T) {
	c := assert.NewCollecting(t)
	_, pool := testStore(t)
	root := fmt.Sprintf("c_link%d", time.Now().UnixNano())
	native := root + ":native"
	insertChild(t, pool, childFixture{ID: root, Status: "running"}, "")
	insertChild(t, pool, childFixture{ID: native, Status: "running"}, "")

	for ref, want := range map[string]string{
		root:                               root,
		root + ":t1":                       root,
		root + ":t1:t2":                    root,
		native:                             root + "," + native,
		native + ":t1":                     root + "," + native,
		root + "x":                         "",
		strings.Replace(root, "_", "X", 1): "",
		strings.Replace(root, "_", "X", 1) + ":t": "",
		"": "", // stored as NULL
	} {
		conv := insertConversation(t, pool, convFixture{Name: "link", ExternalRef: ref})
		var got string
		c.NoError(pool.QueryRow(context.Background(), `SELECT coalesce(string_agg(ch.child_id, ',' ORDER BY ch.child_id), '')
			FROM conversations.conversation c
			JOIN conversations.child ch ON (`+linkageSQL+`)
			WHERE c.id = $1::uuid`, conv).Scan(&got), "query %q", ref)
		c.Eq(want, got, "children linked to external_ref %q", ref)
	}
}

// TestPendingWindowEmbedsPlanUsesIndexes pins the backfill picker's access
// paths: child rows by index condition, windows in created_at index order so
// the LIMIT stops the walk.
func TestPendingWindowEmbedsPlanUsesIndexes(t *testing.T) {
	c := assert.NewAborting(t)
	_, pool := testStore(t)
	ctx := context.Background()
	conn, err := pool.Acquire(ctx)
	c.NoError(err, "acquire")
	defer conn.Release()
	for _, set := range []string{"SET enable_seqscan = off", "SET enable_sort = off"} {
		_, err := conn.Exec(ctx, set)
		c.NoError(err, set)
	}

	sql, args := pendingWindowEmbedsSQL("plan-model", "", false, 10)
	rows, err := conn.Query(ctx, "EXPLAIN "+sql, args...)
	c.NoError(err, "explain")
	defer rows.Close()
	var plan strings.Builder
	for rows.Next() {
		var line string
		c.NoError(rows.Scan(&line), "scan plan line")
		plan.WriteString(line + "\n")
	}
	c.NoError(rows.Err(), "plan rows")
	c.StrContains(plan.String(), "conversation_window_created_at_idx", "windows not walked in created_at order:\n%s", plan.String())
	c.StrContains(plan.String(), "Index Cond: (child_id = ", "child not probed by id:\n%s", plan.String())
	c.NotStrContains(plan.String(), "Seq Scan on child", "child seq-scanned:\n%s", plan.String())
}
