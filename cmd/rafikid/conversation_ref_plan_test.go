// SPDX-License-Identifier: Apache-2.0

package main

import (
	"strings"
	"testing"

	"github.com/multigres/testkit/assert"
)

// The provider-key stamp runs on child row writes, so none of its arms may need
// a scan of conversation: with sequential scans disabled, one survives only
// where no index can serve the predicate.
func TestStampConversationKeysNeedsNoScan(t *testing.T) {
	pool := scratchPool(t)
	a := assert.NewAborting(t)
	tx, err := pool.Begin(t.Context())
	a.NoError(err, "begin")
	defer func() { _ = tx.Rollback(t.Context()) }()
	_, err = tx.Exec(t.Context(), "SET LOCAL enable_seqscan = off")
	a.NoError(err, "disable seqscan")
	// The raw connection, because pgx refuses placeholders without arguments.
	res, err := tx.Conn().PgConn().Exec(t.Context(), "EXPLAIN (GENERIC_PLAN) "+stampConversationKeysSQL).ReadAll()
	a.NoError(err, "explain")
	var lines []string
	for _, row := range res[0].Rows {
		lines = append(lines, string(row[0]))
	}
	plan := strings.Join(lines, "\n")

	c := assert.NewCollecting(t)
	c.StrContains(plan, "conversation_external_ref_c_idx", "the thread arm probes the range index")
	c.False(strings.Contains(plan, "Seq Scan on conversation c"), "the update scans: %s", plan)
}
