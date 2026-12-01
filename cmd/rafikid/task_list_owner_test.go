// SPDX-License-Identifier: Apache-2.0

package main

import (
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/google/uuid"
	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/connectapi"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/tasks"
	"go.graveland.dev/rafiki/pkg/tasksdb"
)

func TestListTasksOwnerChildDoesNotRequireConversation(t *testing.T) {
	a := assert.NewAborting(t)
	st := childstore.New()
	store := tasks.NewMemoryStore()
	st.Insert(&childstore.Session{ChildID: "c_agent", Kind: protocol.KindClaude, StartedAt: time.Now(), OwnerUserID: "owner"})
	l := tasks.ChildLedger("owner", "c_agent")
	_, err := store.Add(t.Context(), l, "", []tasks.NewTask{{Content: "visible before a conversation"}})
	a.NoError(err)
	_, err = store.Add(t.Context(), tasks.ChildLedger("", "c_agent"), "", []tasks.NewTask{{Content: "wrong owner"}})
	a.NoError(err)
	c := &Controller{st: st, tasks: store}
	rows, err := c.TaskList(t.Context(), protocol.TaskListRequest{OwnerChildID: "c_agent"})
	a.NoError(err)
	a.Len(rows, 1)
	a.Eq("visible before a conversation", rows[0].Content)
	a.Eq("", rows[0].ConversationID)
	rows, err = c.TaskList(t.Context(), protocol.TaskListRequest{OwnerChildID: "c_unknown"})
	a.NoError(err)
	a.Len(rows, 0)
}

func TestListTasksConversationIDResolvesToChildLedger(t *testing.T) {
	a := assert.NewAborting(t)
	pool := scratchPool(t)
	ctx := t.Context()
	childID := "c_" + uuid.NewString()
	var conversation, other string
	a.NoError(pool.QueryRow(ctx, `INSERT INTO conversations.conversation(origin_entrypoint,driven_by,external_ref)
 VALUES ('test','client',$1) RETURNING id::text`, childID+":thread").Scan(&conversation))
	a.NoError(pool.QueryRow(ctx, `INSERT INTO conversations.conversation(origin_entrypoint,driven_by)
 VALUES ('test','client') RETURNING id::text`).Scan(&other))
	// scratchPool drops this entire database; its native child has both exact links.
	_, err := pool.Exec(ctx, `INSERT INTO conversations.child(child_id,kind,name,status,spawned_at) VALUES ($1,'claude',$1,'idle',now())`, childID)
	a.NoError(err)
	nativeID := childID + ":thread"
	labels := map[string]string{labelNativeSubagent: "1", childstore.LabelParent: childID, childstore.LabelRoot: childID}
	_, err = pool.Exec(ctx, `INSERT INTO conversations.child
 (child_id,kind,name,status,spawned_at,session_id,conversation_id,labels)
 VALUES ($1,'claude','task:thread','idle',now(),$2::text,$2::text::uuid,$3::jsonb)`, nativeID, conversation, labels)
	a.NoError(err)
	store := tasksdb.NewPostgresStore(pool)
	_, err = store.Add(ctx, tasks.ChildLedger("", childID), "", []tasks.NewTask{{Content: "other provenance", CreatedByConversation: other}, {Content: "no provenance"}})
	a.NoError(err)
	st := childstore.New()
	st.Insert(&childstore.Session{ChildID: childID, Kind: protocol.KindClaude, StartedAt: time.Now()})
	st.Insert(&childstore.Session{ChildID: nativeID, Kind: protocol.KindClaude, Native: true, StartedAt: time.Now(), SessionID: conversation, Labels: labels})
	c := &Controller{st: st, tasks: store}
	srv := &connectapi.Server{}
	srv.SetTaskLister(c)
	res, err := srv.ListTasks(ctx, connect.NewRequest(&rafikiv1.ListTasksRequest{ConversationId: conversation}))
	a.NoError(err)
	rows := res.Msg.GetTasks()
	a.Len(rows, 2)
	a.Eq(other, rows[0].GetConversationId())
	a.Eq("", rows[1].GetConversationId())
	res, err = srv.ListTasks(ctx, connect.NewRequest(&rafikiv1.ListTasksRequest{ConversationId: other}))
	a.NoError(err)
	a.Len(res.Msg.GetTasks(), 0)
	res, err = srv.ListTasks(ctx, connect.NewRequest(&rafikiv1.ListTasksRequest{OwnerChildId: nativeID}))
	a.NoError(err)
	a.Len(res.Msg.GetTasks(), 0, "a native child has no separate ledger")
}
