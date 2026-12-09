// SPDX-License-Identifier: Apache-2.0

package store

import (
	"os"
	"testing"

	"github.com/multigres/testkit/assert"
)

func TestMigrate0092KeepsLegacyPeerRows(t *testing.T) {
	ck := assert.NewAborting(t)
	ctx := t.Context()
	p := testPool(t)
	ck.NoError(migrateTo(ctx, p, 91))
	_, err := p.Exec(ctx, `INSERT INTO conversations.agent_inbox
(id, child_id, mode, source, coalesce_key, body, state, attachments) VALUES
('old-pending','recipient','steer','!agent-message','a','first','pending','[{"media_type":"image/png","data":"AQI="}]'),
('old-sent','recipient','steer','!agent-message','b','second','sent',NULL)`)
	ck.NoError(err)
	ck.NoError(Migrate(ctx, p))
	var count int
	ck.NoError(p.QueryRow(ctx, `SELECT count(*) FROM conversations.agent_inbox WHERE peer_payload_bytes IS NULL`).Scan(&count))
	ck.Eq(2, count, "no rewrite or admission reclassification")
	verify := func() {
		t.Helper()
		ck.NoError(p.QueryRow(ctx, `SELECT count(*) FROM conversations.agent_inbox WHERE
(id='old-pending' AND source='!agent-message' AND coalesce_key='a' AND state='pending' AND body='first' AND attachments->0->>'data'='AQI=') OR
(id='old-sent' AND source='!agent-message' AND coalesce_key='b' AND state='sent' AND body='second' AND attachments IS NULL)`).Scan(&count))
		ck.Eq(2, count)
	}
	verify()
	down, err := os.ReadFile("migrations/0092_inbox_delivery_indexes.down.sql")
	ck.NoError(err)
	_, err = p.Exec(ctx, string(down))
	ck.NoError(err)
	verify() // Only storage metadata is removed, not payloads or queue state.
}
