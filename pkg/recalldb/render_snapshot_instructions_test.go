// SPDX-License-Identifier: Apache-2.0

package recalldb

import (
	"strings"

	"testing"

	"github.com/google/uuid"
	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/recall"
)

func TestAutoLoadSnapshotPinsIdentityAndPublishedRows(t *testing.T) {
	s, pool := testStore(t)
	ck := assert.NewAborting(t)
	ctx := t.Context()
	owner := insertUser(t, pool, uuid.NewString())
	_, err := pool.Exec(ctx, `INSERT INTO conversations.memory(owner_user_id,path,name,body,meta,valid_until)
 VALUES ($1,'projects.demo','identity','anchor','{"dirs":["*:/demo"]}',NULL),
 ($1,'user.auto-load','expired','expired','{}',now()-interval '1 second'),
 ($1,'projects.demo.auto-load','live','old body','{}',NULL)`, owner)
	ck.NoError(err)
	ck.NoError(s.WithRenderSnapshot(ctx, owner, func(r RenderReader) error {
		ids, err := r.Identities(ctx)
		ck.NoError(err)
		ck.Eq("demo", ids[0].Slug)
		_, err = pool.Exec(ctx, `UPDATE conversations.memory SET body='new body' WHERE owner_user_id=$1 AND name='live'`, owner)
		ck.NoError(err)
		rows, more, err := r.Instructions(ctx, "demo", false)
		ck.NoError(err)
		ck.Eq(0, more)
		ck.Eq(1, len(rows))
		ck.Eq("old body", rows[0].Body)
		_, _, err = r.Instructions(ctx, "demo", true)
		ck.ErrorIs(err, recall.ErrNoOwner)
		return nil
	}))
	_, err = pool.Exec(ctx, `INSERT INTO conversations.memory(owner_user_id,path,name,body) SELECT $1,'user.auto-load','test-'||i,'text'
 FROM generate_series(1,$2) i`, owner, recall.InstructionScanLimit+6)
	ck.NoError(err)
	ck.NoError(s.WithRenderSnapshot(ctx, owner, func(r RenderReader) error {
		rows, more, err := r.Instructions(ctx, "demo", false)
		ck.NoError(err)
		ck.Eq(2, more)
		ck.Eq(recall.InstructionScanLimit+recall.InstructionNoticeKeys, len(rows))
		got := recall.Render(recall.RenderInput{Instructions: rows, InstructionMore: more})
		ck.StrContains(got.AutoLoadText, rows[recall.InstructionScanLimit].Name)
		ck.StrContains(got.AutoLoadText, "at least 2 more omitted")
		ck.Eq(7, got.Stats.AutoLoadOmitted)
		ck.Eq("user.auto-load", rows[0].Path)
		return nil
	}))
}

func TestAutoLoadBoundedSamplesAndAnchorPresence(t *testing.T) {
	s, pool := testStore(t)
	ck := assert.NewAborting(t)
	ctx := t.Context()
	owner := insertUser(t, pool, uuid.NewString())
	_, err := pool.Exec(ctx, `INSERT INTO conversations.memory(owner_user_id,path,name,body,meta,pending_body,pending_by_kind,pending_at,review_generation) VALUES
 ($1,'projects.aa-anchor','identity','','{"dirs":["*:/anchor"]}',NULL,NULL,NULL,0),
 ($1,'projects.aa-hidden.auto-load','pending','','{}','secret','top_level_agent',now(),1)`, owner)
	ck.NoError(err)
	n := renderSourceLimit * 3
	for _, p := range []string{"user.auto-load", "user"} {
		_, err = pool.Exec(ctx, `INSERT INTO conversations.memory(owner_user_id,path,name,body) SELECT $1,$2,'n-'||lpad(i::text,6,'0'),'body' FROM generate_series(1,$3) i`, owner, p, n)
		ck.NoError(err)
	}
	_, err = pool.Exec(ctx, `INSERT INTO conversations.tasks(owner_user_id,scope,ordinal,handle,content) SELECT $1,('projects.z'||lpad(i::text,6,'0'))::ltree,1,'1','task' FROM generate_series(1,$2) i`, owner, n)
	ck.NoError(err)
	ck.NoError(s.WithRenderSnapshot(ctx, owner, func(r RenderReader) error {
		instructions, more, e := r.Instructions(ctx, "", false)
		ck.NoError(e)
		ck.Eq(recall.InstructionScanLimit+recall.InstructionNoticeKeys, len(instructions))
		ck.Eq(renderSourceLimit+1-len(instructions), more)
		index, ids, indexMore, e := r.IndexDetails(ctx, "")
		ck.NoError(e)
		ck.Eq(renderIndexLimit, len(index))
		ck.Eq(len(index), len(ids))
		ck.Eq(renderSourceLimit+1-len(index), indexMore)
		dir, dirMore, e := r.DirectoryDetails(ctx)
		ck.NoError(e)
		ck.Eq(renderDirectoryLimit, len(dir))
		ck.Eq(renderSourceLimit+2-len(dir), dirMore)
		ck.Eq("aa-anchor", dir[0].Slug)
		ck.Eq("z000001", dir[1].Slug)
		names, e := r.ExistingProjects(ctx, []string{"aa-anchor", "aa-hidden", "absent"})
		ck.NoError(e)
		ck.EqDeep(map[string]bool{"aa-anchor": true}, names)
		text := recall.Render(recall.RenderInput{TopLevel: true, Match: recall.ProjectMatch{Slug: "aa-anchor", Rule: recall.RuleGitConfig}, Instructions: instructions, InstructionMore: more, Index: index, IndexOverflow: indexMore, Directory: dir, DirectoryOverflow: dirMore})
		ck.StrContains(text.AutoLoadText, "scan limited; at least ")
		ck.StrContains(text.IndexText, "Index truncated: at least ")
		ck.StrContains(text.Text, "Project directory truncated: at least ")
		return nil
	}))
}

func TestAutoLoadQueriesLimitRowsBeforeAggregation(t *testing.T) {
	ck := assert.NewAborting(t)
	for _, tc := range []struct{ name, sql, limit string }{
		{"instructions", renderInstructionsSQL("body", "published", "body"), "ORDER BY path,name LIMIT $6"},
		{"index", renderIndexSQL, "ORDER BY path,name LIMIT $4"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ck := assert.NewAborting(t)
			pos := strings.Index(tc.sql, "count(*) OVER()")
			ck.True(pos > 0, "bounded sample count must exist")
			bounded := tc.sql[:pos]
			ck.Eq(2, strings.Count(bounded, tc.limit), "each root independently caps native index rows before sorting/counting")
			ck.StrContains(bounded, "sample AS MATERIALIZED")
		})
	}
	ck.StrContains(renderProjectNamesCTE, "ORDER BY path,name LIMIT $3")
	ck.StrContains(renderProjectNamesCTE, "ORDER BY scope,handle LIMIT $3")
	ck.Eq(2, strings.Count(renderProjectNamesCTE, "AS MATERIALIZED"))
}
