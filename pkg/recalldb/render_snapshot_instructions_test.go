// SPDX-License-Identifier: Apache-2.0

package recalldb

import (
	"regexp"
	"strings"

	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/recall"
)

func TestAutoLoadSnapshotPinsIdentityAndPublishedRows(t *testing.T) {
	s, pool := testStore(t)
	ck := assert.NewAborting(t)
	ctx := t.Context()
	owner := insertUser(t, pool, uuid.NewString())
	_, err := pool.Exec(ctx, `INSERT INTO conversations.memory(owner_user_id,path,body,meta,valid_until)
 VALUES ($1, 'projects.demo.identity'::ltree,'anchor','{"dirs":["*:/demo"]}',NULL),
 ($1, 'user.stale.expired'::ltree,'expired','{}',now()-interval '1 second'),
 ($1, 'projects.demo.auto-load.live'::ltree,'old body','{}',NULL)`, owner)
	ck.NoError(err)
	ck.NoError(s.WithRenderSnapshot(ctx, owner, func(r RenderReader) error {
		ids, err := r.Identities(ctx)
		ck.NoError(err)
		ck.Eq("demo", ids[0].Slug)
		_, err = pool.Exec(ctx, `UPDATE conversations.memory SET body='new body' WHERE owner_user_id=$1 AND subpath(path, -1)::text='live'`, owner)
		ck.NoError(err)
		rows, more, err := r.Instructions(ctx, "demo", false)
		ck.NoError(err)
		ck.Eq(recall.ScanRemainder{}, more)
		ck.Eq(1, len(rows))
		ck.Eq("old body", rows[0].Body)
		_, _, err = r.Instructions(ctx, "demo", true)
		ck.ErrorIs(err, recall.ErrNoOwner)
		return nil
	}))
	_, err = pool.Exec(ctx, `INSERT INTO conversations.memory(owner_user_id,path,body) SELECT $1, (('user.auto-load')::text || '.' || ('test-'||i)::text)::ltree,'text'
 FROM generate_series(1,$2) i`, owner, recall.InstructionScanLimit+6)
	ck.NoError(err)
	ck.NoError(s.WithRenderSnapshot(ctx, owner, func(r RenderReader) error {
		rows, more, err := r.Instructions(ctx, "demo", false)
		ck.NoError(err)
		ck.Eq(recall.ScanRemainder{Count: 2}, more)
		ck.Eq(recall.InstructionScanLimit+recall.InstructionNoticeKeys, len(rows))
		got := recall.Render(recall.RenderInput{Instructions: rows, InstructionMore: more})
		ck.StrContains(got.AutoLoadText, recall.Leaf(rows[recall.InstructionScanLimit].Path))
		ck.StrContains(got.AutoLoadText, "2 more instructions omitted")
		ck.Eq(7, got.Stats.AutoLoadOmitted)
		ck.Eq("user.auto-load.test-1", rows[0].Path)
		return nil
	}))
}

func TestAutoLoadBoundedSamplesAndAnchorPresence(t *testing.T) {
	s, pool := testStore(t)
	ck := assert.NewAborting(t)
	ctx := t.Context()
	owner := insertUser(t, pool, uuid.NewString())
	_, err := pool.Exec(ctx, `INSERT INTO conversations.memory(owner_user_id,path,body,meta,pending_body,pending_by_kind,pending_at,review_generation) VALUES
 ($1, 'projects.aa-anchor.identity'::ltree,'','{"dirs":["*:/anchor"]}',NULL,NULL,NULL,0),
 ($1, 'projects.aa-hidden.auto-load.pending'::ltree,'','{}','secret','top_level_agent',now(),1)`, owner)
	ck.NoError(err)
	n := renderSourceLimit * 3
	for _, p := range []string{"user.auto-load", "user"} {
		_, err = pool.Exec(ctx, `INSERT INTO conversations.memory(owner_user_id,path,body) SELECT $1, (($2)::text || '.' || ('n-'||lpad(i::text,6,'0'))::text)::ltree,'body' FROM generate_series(1,$3) i`, owner, p, n)
		ck.NoError(err)
	}
	_, err = pool.Exec(ctx, `INSERT INTO conversations.tasks(owner_user_id,scope,ordinal,handle,content) SELECT $1,('projects.z'||lpad(i::text,6,'0'))::ltree,1,'1','task' FROM generate_series(1,$2) i`, owner, n)
	ck.NoError(err)
	ck.NoError(s.WithRenderSnapshot(ctx, owner, func(r RenderReader) error {
		instructions, more, e := r.Instructions(ctx, "", false)
		ck.NoError(e)
		ck.Eq(recall.InstructionScanLimit+recall.InstructionNoticeKeys, len(instructions))
		ck.Eq(recall.ScanRemainder{Count: renderSourceLimit + 1 - len(instructions), Capped: true}, more)
		index, ids, indexMore, e := r.IndexDetails(ctx, "")
		ck.NoError(e)
		ck.Eq(renderIndexLimit, len(index))
		ck.Eq(len(index), len(ids))
		ck.Eq(recall.ScanRemainder{Count: renderSourceLimit + 1 - len(index), Capped: true}, indexMore)
		dir, dirMore, e := r.DirectoryDetails(ctx)
		ck.NoError(e)
		ck.Eq(renderDirectoryLimit, len(dir))
		ck.Eq(recall.ScanRemainder{Count: renderDirectoryLimit + 2 - len(dir), Capped: true}, dirMore)
		ck.Eq("aa-anchor", dir[0].Slug)
		ck.Eq("z000001", dir[1].Slug)
		names, e := r.ExistingProjects(ctx, []string{"aa-anchor", "aa-hidden", "absent"})
		ck.NoError(e)
		ck.EqDeep(map[string]bool{"aa-anchor": true}, names)
		text := recall.Render(recall.RenderInput{TopLevel: true, Match: recall.ProjectMatch{Slug: "aa-anchor", Rule: recall.RuleGitConfig}, Instructions: instructions, InstructionMore: more, Index: index, IndexOverflow: indexMore, Directory: dir, DirectoryOverflow: dirMore})
		ck.StrContains(text.AutoLoadText, "scan limited; at least ")
		ck.StrContains(text.IndexText, "Index truncated: scan limited; at least ")
		ck.StrContains(text.Text, "Project directory truncated: scan limited; at least ")
		return nil
	}))
}

func TestAutoLoadQueriesLimitRowsBeforeAggregation(t *testing.T) {
	ck := assert.NewAborting(t)
	for _, tc := range []struct{ name, sql, limit string }{
		{"instructions", renderInstructionsSQL("body", "published", "body"), renderInstructionOrder + " LIMIT $6"},
		{"index", renderIndexSQL, "ORDER BY path LIMIT $4"},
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
	ck.Eq(2, strings.Count(renderProjectNamesCTE, "ORDER BY slug LIMIT 1"))
	ck.Eq(2, strings.Count(renderProjectNamesCTE, "WHERE s.n<$3"))
}

func TestAutoLoadDirectorySeeksPastLargeAndExpiredProjects(t *testing.T) {
	s, pool := testStore(t)
	ck := assert.NewAborting(t)
	ctx := t.Context()
	owner := insertUser(t, pool, uuid.NewString())
	_, err := pool.Exec(ctx, `INSERT INTO conversations.memory(owner_user_id,path,body,valid_until)
 SELECT $1::uuid, (('projects.aa-large'::ltree)::text || '.' || ('n'||i)::text)::ltree,'a',NULL FROM generate_series(1,5000) i
 UNION ALL SELECT $1::uuid,('projects.bb-expired.n'||i)::ltree,'a',now()-interval '1 day' FROM generate_series(1,5000) i
 UNION ALL SELECT $1::uuid,'projects.zz-after.about'::ltree,'still here',NULL`, owner)
	ck.NoError(err)
	// Confirm the actual query's plan uses the two seek dimensions, not a
	// row-by-row walk over the large or expired slug. Analyze the fixture so
	// the choice is not driven by the empty-table startup statistics.
	_, err = pool.Exec(ctx, `ANALYZE conversations.memory`)
	ck.NoError(err)
	planRows, err := pool.Query(ctx, `EXPLAIN (ANALYZE,COSTS OFF,TIMING OFF) `+renderProjectNamesCTE+` SELECT slug FROM names LIMIT $2`, pgx.QueryExecModeExec, owner, renderDirectoryLimit+1, renderDirectoryLimit+1)
	ck.NoError(err)
	plan, err := pgx.CollectRows(planRows, pgx.RowTo[string])
	ck.NoError(err)
	lines := strings.Join(plan, "\n")
	ck.StrContains(lines, "memory_render_directory")
	ck.StrContains(lines, "COALESCE(valid_until, 'infinity'::timestamp with time zone) > now()")
	ck.NoError(s.WithRenderSnapshot(ctx, owner, func(r RenderReader) error {
		dirs, more, err := r.DirectoryDetails(ctx)
		ck.NoError(err)
		ck.Eq(recall.ScanRemainder{}, more)
		ck.EqDeep([]recall.DirEntry{{Slug: "aa-large"}, {Slug: "zz-after", About: "still here"}}, dirs)
		return nil
	}))
}

func TestAutoLoadPublishedSeekExcludesPendingAndBackgroundJunk(t *testing.T) {
	s, pool := testStore(t)
	ck := assert.NewAborting(t)
	ctx := t.Context()
	owner := insertUser(t, pool, uuid.NewString())
	human := recall.WithActor(ctx, recall.Actor{Kind: recall.ActorHuman, OwnerUserID: owner})
	// More than the old candidate cap, before the published sentinel in both
	// root ranges. The SQL fixture matches actual held-create row shape.
	for _, root := range []string{"user.auto-load", "projects.demo.auto-load"} {
		_, err := pool.Exec(ctx, `INSERT INTO conversations.memory(owner_user_id,path,body,pending_body,pending_by_kind,pending_at,review_generation)
   SELECT $1, (($2)::text || '.' || ('a'||lpad(i::text,6,'0'))::text)::ltree,'','held','top_level_agent',now(),nextval('conversations.memory_review_generation_seq') FROM generate_series(1,4101) i`, owner, root)
		ck.NoError(err)
	}
	_, err := pool.Exec(ctx, `INSERT INTO conversations.memory(owner_user_id,path,body,valid_until) VALUES
 ($1, 'user.auto-load.zz-user'::ltree,'owned directive',NULL),($1, 'projects.demo.auto-load.zz-project'::ltree,'project directive',NULL),
 ($1, 'user.zz.ordinary'::ltree,'user hook',NULL),($1, 'projects.demo.zz.ordinary'::ltree,'project hook',NULL)`, owner)
	ck.NoError(err)
	for _, root := range []string{"user.tasks", "projects.demo.tasks"} {
		_, err = pool.Exec(ctx, `INSERT INTO conversations.memory(owner_user_id,path,body)
  SELECT $1, (($2)::text || '.' || ('t'||i)::text)::ltree,'noise' FROM generate_series(1,4101) i`, owner, root)
		ck.NoError(err)
	}
	_, err = pool.Exec(ctx, `ANALYZE conversations.memory`)
	ck.NoError(err)
	const selected = "projects.demo.auto-load"
	explain := func(sql string, args ...any) string {
		t.Helper()
		rows, err := pool.Query(ctx, `EXPLAIN (ANALYZE,COSTS OFF,TIMING OFF) `+sql, append([]any{pgx.QueryExecModeExec}, args...)...)
		ck.NoError(err)
		plan, err := pgx.CollectRows(rows, pgx.RowTo[string])
		ck.NoError(err)
		return strings.Join(plan, "\n")
	}
	args := []any{owner, selected, recall.InstructionScanLimit + recall.InstructionNoticeKeys, recall.AutoLoadBudgetBytes, recall.InstructionScanLimit, renderSourceLimit + 1}
	plan := explain(renderInstructionsSQL("body", "published", "body"), args...)
	t.Log(plan)
	ck.Eq(2, strings.Count(plan, "using memory_render_instruction_live"))
	ck.NotStrContains(plan, "Seq Scan on memory")
	for _, line := range strings.Split(plan, "\n") {
		if strings.Contains(line, "using memory_render_instruction_live") {
			ck.True(regexp.MustCompile(`actual rows=1(?:\.0+)? loops=1`).MatchString(line), "expected one qualifying row: %s", line)
		}
	}
	prospectivePlan := explain(renderInstructionsSQL("coalesce(pending_body,body)", "coalesce(pending_body,body) <> ''", "body,pending_body"), args...)
	ck.Eq(2, strings.Count(prospectivePlan, "using memory_render_instruction_prospective"))
	ck.NotStrContains(prospectivePlan, "Seq Scan on memory")
	indexPlan := explain(renderIndexSQL, owner, "projects.demo", renderIndexLimit, renderSourceLimit+1)
	t.Log(indexPlan)
	ck.Eq(2, strings.Count(indexPlan, "using memory_render_background"))
	ck.NotStrContains(indexPlan, "Seq Scan on memory")
	ck.NoError(s.WithRenderSnapshot(ctx, owner, func(r RenderReader) error {
		rows, more, err := r.Instructions(ctx, "demo", false)
		ck.NoError(err)
		ck.Eq(recall.ScanRemainder{}, more)
		ck.Eq(2, len(rows))
		live := recall.Render(recall.RenderInput{Match: recall.ProjectMatch{Slug: "demo", Rule: recall.RuleGitConfig}, Instructions: rows})
		ck.StrContains(live.AutoLoadText, "owned directive\n\nproject directive")
		ck.NotStrContains(live.AutoLoadText, "held")
		index, _, extra, err := r.IndexDetails(ctx, "demo")
		ck.NoError(err)
		ck.Eq(recall.ScanRemainder{}, extra)
		ck.Eq(2, len(index))
		ck.Eq("project hook", index[0].Hook)
		ck.Eq("user hook", index[1].Hook)
		hypothetical, extra, err := r.Instructions(human, "demo", true)
		ck.NoError(err)
		ck.True(extra.Capped)
		ck.Eq("held", hypothetical[0].Body)
		pending, err := r.RenderPending(human, "demo")
		ck.NoError(err)
		ck.Eq(recall.MaxMemoryLifecyclePage, len(pending))
		ck.Eq("held", pending[0].PendingBody)
		return nil
	}))
}

func TestAutoLoadUnaffectedByBoundedBackgroundExpiry(t *testing.T) {
	s, pool := testStore(t)
	ck := assert.NewAborting(t)
	ctx := t.Context()
	owner := insertUser(t, pool, uuid.NewString())
	_, err := pool.Exec(ctx, `INSERT INTO conversations.memory(owner_user_id,path,body,valid_until)
 SELECT $1, (('user.aa')::text || '.' || ('expire'||i)::text)::ltree,'expired background',now()-interval '1 day' FROM generate_series(1,4101) i`, owner)
	ck.NoError(err)
	_, err = pool.Exec(ctx, `INSERT INTO conversations.memory(owner_user_id,path,body) VALUES
 ($1, 'user.zz.background'::ltree,'background past cap'),($1, 'user.auto-load.zz.policy'::ltree,'unaffected directive')`, owner)
	ck.NoError(err)
	ck.NoError(s.WithRenderSnapshot(ctx, owner, func(r RenderReader) error {
		ind, _, extra, err := r.IndexDetails(ctx, "")
		ck.NoError(err)
		ck.Empty(ind)
		ck.Eq(recall.ScanRemainder{Capped: true}, extra)
		rows, more, err := r.Instructions(ctx, "", false)
		ck.NoError(err)
		ck.Eq(recall.ScanRemainder{}, more)
		got := recall.Render(recall.RenderInput{Instructions: rows, Index: ind, IndexOverflow: extra})
		ck.StrContains(got.Text, "more memories may exist")
		ck.StrContains(got.AutoLoadText, "unaffected directive")
		return nil
	}))
}
