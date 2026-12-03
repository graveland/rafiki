// SPDX-License-Identifier: Apache-2.0

package store

import (
	"os"
	"testing"

	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/tasks"
)

func TestMigrate0080BackfillsScopeAndHandles(t *testing.T) {
	a := assert.NewAborting(t)
	ctx := t.Context()
	pool := testPool(t)
	a.NoError(migrateTo(ctx, pool, 79))
	user := seedM77User(t, ctx, pool, "m80_conversation_owner")
	childOwner := seedM77User(t, ctx, pool, "m80_child_owner")
	seedChild := func(id, session, conversation, owner string) {
		_, err := pool.Exec(ctx, `INSERT INTO conversations.child(child_id,kind,name,status,spawned_at,session_id,conversation_id,owner_user_id)
    VALUES ($1,'fundi',$1,'idle',now(),nullif($2,''),nullif($3,'')::uuid,nullif($4,'')::uuid)`, id, session, conversation, owner)
		a.NoError(err)
	}
	type expected struct {
		task         tasks.Task
		scope, owner string
		before       string
	}
	var want []expected
	for _, tc := range []struct{ arm, ref, childID, owner string }{
		{"direct", "c_prefix:thread", "c_direct", childOwner},
		{"session", "session-ref", "c_session", user},
		{"external", "c_external", "c_external", childOwner},
		{"thread", "c_prefix:another-thread", "c_prefix", childOwner},
		{"unmapped", "cXprefix:not-a-literal-match", "", user},
	} {
		var conv string
		a.NoError(pool.QueryRow(ctx, `INSERT INTO conversations.conversation(origin_entrypoint,driven_by,external_ref,owner_user_id)
   VALUES ('test','client',$1,$2) RETURNING id::text`, tc.ref, user).Scan(&conv))
		scope := "child." + tc.childID
		switch tc.arm {
		case "direct":
			seedChild("c_prefix", "", "", childOwner)
			seedChild(tc.childID, "", conv, childOwner)
			seedChild("c_direct_z", conv, "", user)
		case "session":
			seedChild(tc.childID, conv, "", "")
		case "external":
			seedChild(tc.childID, "", "", childOwner)
		case "thread":
			_, err := pool.Exec(ctx, `INSERT INTO conversations.child
 (child_id,kind,name,status,spawned_at,session_id,conversation_id,owner_user_id,labels)
 VALUES ($1,'claude','task:another-thread','idle',now(),$2::text,$2::text::uuid,$3,
 jsonb_build_object('rafiki/native-subagent','1','rafiki/parent',$4::text,'rafiki/root',$4::text))`,
				tc.ref, conv, childOwner, tc.childID)
			a.NoError(err)
		case "unmapped":
			scope = "unmapped." + conv
		}
		var parent string
		for _, ordinal := range []int{2, 7, 11} {
			var row tasks.Task
			var old string
			row.ParentID = parent
			row.Ordinal = ordinal
			row.ConversationID = conv
			a.NoError(pool.QueryRow(ctx, `INSERT INTO conversations.tasks AS t(conversation_id,parent_id,ordinal,content,active_form,status,assignee,metadata)
    VALUES($1,nullif($2::text,'')::uuid,$3,'keep this','keeping it','in_progress','c_worker','{"keep":"value"}')
    RETURNING id::text,to_jsonb(t)::text`, conv, parent, ordinal).Scan(&row.ID, &old))
			want = append(want, expected{row, scope, tc.owner, old})
			parent = row.ID
		}
	}
	originals := make([]tasks.Task, 0, len(want))
	for _, w := range want {
		originals = append(originals, w.task)
	}
	handles := make(map[string]string, len(want))
	for _, r := range tasks.AssignHandles(originals) {
		handles[r.ID] = r.Handle
	}
	// Keep the whole-row and down-migration checks on 0080's schema, not head.
	a.NoError(migrateTo(ctx, pool, 80))
	for _, w := range want {
		var scope, handle, owner, old string
		a.NoError(pool.QueryRow(ctx, `SELECT scope::text,handle::text,owner_user_id::text,
     (to_jsonb(t)-ARRAY['scope','handle','owner_user_id','name'])::text FROM conversations.tasks t WHERE id=$1`, w.task.ID).Scan(&scope, &handle, &owner, &old))
		a.Eq(w.scope, scope)
		a.Eq(w.owner, owner)
		a.Eq(handles[w.task.ID], handle)
		a.Eq(w.before, old)
	}
	var count int
	a.NoError(pool.QueryRow(ctx, `SELECT count(*) FROM conversations.tasks`).Scan(&count))
	a.Eq(len(want), count)
	// Deleting the source conversation severs provenance without deleting its tasks.
	provenance := want[3].task.ConversationID
	_, err := pool.Exec(ctx, `DELETE FROM conversations.conversation WHERE id=$1`, provenance)
	a.NoError(err)
	a.NoError(pool.QueryRow(ctx, `SELECT count(*) FROM conversations.tasks WHERE scope='child.c_session' AND conversation_id IS NULL`).Scan(&count))
	a.Eq(3, count)
	down, err := os.ReadFile("migrations/0080_task_ledger_scope.down.sql")
	a.NoError(err)
	_, err = pool.Exec(ctx, string(down))
	a.NoError(err)
	a.NoError(pool.QueryRow(ctx, `SELECT count(*) FROM conversations.tasks`).Scan(&count))
	a.Eq(len(want)-3, count)
	for _, w := range append(want[:3:3], want[6:]...) {
		var old string
		a.NoError(pool.QueryRow(ctx, `SELECT to_jsonb(t)::text FROM conversations.tasks t WHERE id=$1`, w.task.ID).Scan(&old))
		a.Eq(w.before, old)
	}
}
