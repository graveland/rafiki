// SPDX-License-Identifier: Apache-2.0

package store

import (
	"os"
	"testing"

	"github.com/multigres/testkit/assert"
)

func TestMigrate0083MovesWorkspaceProjectOutOfConfigAndBack(t *testing.T) {
	a := assert.NewAborting(t)
	ctx := t.Context()
	pool := testPool(t)
	a.NoError(migrateTo(ctx, pool, 82))

	// Carry the entire legacy JSON object, including fields unknown to Go.
	const withProject = `{"workspaceProject":{"executor":"source","text":"line 1\nline 2","extra":["keep"]},"systemPrompt":"also keep"}`
	const noProject = `{"noSkills":true}`
	for id, config := range map[string]string{"saved": withProject, "unset": noProject} {
		_, err := pool.Exec(ctx, `INSERT INTO conversations.child(child_id, kind, status, spawned_at, config)
			VALUES ($1, 'fundi', 'exited', now(), $2::jsonb)`, id, config)
		a.NoError(err)
	}

	a.NoError(migrateTo(ctx, pool, 83))
	var moved, configPreserved bool
	a.NoError(pool.QueryRow(ctx, `SELECT workspace_project IS NOT DISTINCT FROM ($1::jsonb->'workspaceProject'),
		config = ($1::jsonb - 'workspaceProject') FROM conversations.child WHERE child_id = 'saved'`, withProject).
		Scan(&moved, &configPreserved))
	a.True(moved, "entire project copied")
	a.True(configPreserved, "project key removed and unrelated config retained")
	var unset bool
	a.NoError(pool.QueryRow(ctx, `SELECT workspace_project IS NULL, config = $1::jsonb
		FROM conversations.child WHERE child_id = 'unset'`, noProject).Scan(&unset, &configPreserved))
	a.True(unset, "rows without a project keep SQL NULL")
	a.True(configPreserved)

	down, err := os.ReadFile("migrations/0083_child_workspace_project.down.sql")
	a.NoError(err)
	_, err = pool.Exec(ctx, string(down))
	a.NoError(err)
	for id, config := range map[string]string{"saved": withProject, "unset": noProject} {
		var restored, dropped bool
		a.NoError(pool.QueryRow(ctx, `SELECT config = $2::jsonb, NOT (to_jsonb(c) ? 'workspace_project')
			FROM conversations.child c WHERE child_id = $1`, id, config).Scan(&restored, &dropped))
		a.True(restored, "original config restored for %s", id)
		a.True(dropped, "dedicated column dropped")
	}
}
