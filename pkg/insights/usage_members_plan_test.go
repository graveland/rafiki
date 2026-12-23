// SPDX-License-Identifier: Apache-2.0

package insights

import (
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/multigres/testkit/assert"
)

// With sequential scans disabled, one survives in a plan only where no index can
// serve the predicate. GENERIC_PLAN is what a prepared statement gets.
func TestUsageMembersByRefNeedsNoScan(t *testing.T) {
	pool := newTestPool(t)
	c := assert.NewCollecting(t)
	plan := genericPlan(t, pool, usageMembersByRefSQL)
	c.StrContains(plan, "conversation_external_ref_c_idx", "prefixes probe the range index")
	c.False(strings.Contains(plan, "Seq Scan on conversation"), "no arm scans: %s", plan)
}

func genericPlan(t *testing.T, pool *pgxpool.Pool, query string) string {
	t.Helper()
	a := assert.NewAborting(t)
	tx, err := pool.Begin(t.Context())
	a.NoError(err, "begin")
	defer func() { _ = tx.Rollback(t.Context()) }()
	_, err = tx.Exec(t.Context(), "SET LOCAL enable_seqscan = off")
	a.NoError(err, "disable seqscan")
	// The raw connection, because pgx refuses placeholders without arguments.
	res, err := tx.Conn().PgConn().Exec(t.Context(), "EXPLAIN (GENERIC_PLAN) "+query).ReadAll()
	a.NoError(err, "explain")
	var lines []string
	for _, row := range res[0].Rows {
		lines = append(lines, string(row[0]))
	}
	return strings.Join(lines, "\n")
}
