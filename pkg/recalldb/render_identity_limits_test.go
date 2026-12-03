// SPDX-License-Identifier: Apache-2.0

package recalldb

import (
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/multigres/testkit/assert"
)

func TestRenderIdentitySnapshotLimits(t *testing.T) {
	for _, tc := range []struct {
		name     string
		count    int
		seed     string
		overflow string
	}{
		{"count", 512, `INSERT INTO conversations.memory(owner_user_id,path,body) SELECT $1, ('projects.a'||i||'.identity')::ltree,'' FROM generate_series(1,512) i`, `INSERT INTO conversations.memory(owner_user_id,path,body) VALUES ($1, 'projects.over.identity'::ltree,'')`},
		// Every projected JSONB value is exactly 512 KiB, including syntax.
		// These legacy/direct-SQL shapes exercise the snapshot byte ceiling,
		// independently of the normal per-anchor validator and count ceiling.
		{"bytes", 16, `INSERT INTO conversations.memory(owner_user_id,path,body,meta)
    SELECT $1, ('projects.a'||i||'.identity')::ltree,'',jsonb_build_object('dirs',jsonb_build_array(repeat('x',524288-octet_length('{"dirs": [""], "remotes": null}')))) FROM generate_series(1,16) i`,
			`UPDATE conversations.memory SET meta=jsonb_build_object('dirs',jsonb_build_array(meta->'dirs'->>0 || 'x')) WHERE owner_user_id=$1 AND path='projects.a1.identity'`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, p := testStore(t)
			ctx := t.Context()
			c := assert.NewAborting(t)
			owner, other := insertUser(t, p, "owner"), insertUser(t, p, "other")
			exec := func(p *pgxpool.Pool, sql string, owner string) { _, err := p.Exec(ctx, sql, owner); c.NoError(err) }
			exec(p, tc.seed, owner)
			exec(p, `INSERT INTO conversations.memory(owner_user_id,path,body) VALUES ($1, 'projects.foreign.identity'::ltree,'')`, other)
			check := func(owner string, want int, wantRefusal bool) {
				t.Helper()
				called := false
				err := s.WithRenderSnapshot(ctx, owner, func(reader RenderReader) error {
					called = true
					anchors, err := reader.Identities(ctx)
					c.Eq(want, len(anchors))
					return err
				})
				c.True(called)
				if wantRefusal {
					c.ErrorContains(err, "RAFIKI_DISABLE_MEMORY_AUTOLOAD=1")
					c.ErrorContains(err, "inspect and prune")
					c.False(strings.Contains(err.Error(), "foreign"))
				} else {
					c.NoError(err)
				}
			}
			check(owner, tc.count, false)
			exec(p, tc.overflow, owner)
			check(owner, 0, true)
			check(other, 1, false)
		})
	}
}
