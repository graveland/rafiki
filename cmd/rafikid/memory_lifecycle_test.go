package main

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/google/uuid"
	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/connectapi"
	pb "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/gen/rafiki/v1/rafikiv1connect"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/recall"
	"go.graveland.dev/rafiki/pkg/recalldb"
	"go.graveland.dev/rafiki/pkg/server"
)

func mountedMemoryLifecycle(t *testing.T, f *forkFixture, face *mcpFace) (rafikiv1connect.ControlClient, *http.ServeMux) {
	t.Helper()
	s := connectapi.NewServer(nil)
	mountMemoryLifecycle(s, f.ctrl)
	h := &server.Handler{}
	h.ControlPath, h.Control = connectControlRoute(s, newStreamRegistry(), nil)
	if face != nil {
		face.SetController(f.ctrl)
		h.MCPPath, h.MCP = face.Routes()
	}
	mux := http.NewServeMux()
	h.Mount(mux, ingressMemoryAuth(f.ctrl, f.owner).Middleware)
	ts := httptest.NewServer(mux)
	t.Cleanup(ts.Close)
	return rafikiv1connect.NewControlClient(epochClient(ts.Client()), ts.URL), mux
}

func TestMemoryLifecycleMountedLiftPartitionsReceipts(t *testing.T) {
	for _, tc := range []struct {
		name                       string
		ordinary                   int
		anchor, rollback, rejected bool
	}{
		{"anchor-only", 0, true, false, false}, {"ordinary-only", 100, false, false, false}, {"mixed", 99, true, false, false}, {"rolled-back", 1, true, true, false}, {"burst-refused", 100, true, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newForkFixture(t)
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			ck := assert.NewAborting(t)
			f.ctrl.st.Insert(&childstore.Session{ChildID: "c_child", OwnerUserID: f.owner, Kind: protocol.KindFundi})
			// Exercise the production queue writer with a stationary consumer to pin
			// the true burst size and exact queued ordinary keys without sleeps.
			f.ctrl.watchQueue = make(chan recall.Change, 1024)
			raw := recalldb.New(f.pool)
			f.ctrl.recall = &recallRuntime{render: raw, st: recall.Observing(raw, f.ctrl.publishTreeChange)}
			client, _ := mountedMemoryLifecycle(t, f, nil)
			const root = "projects.demo"
			_, err := f.pool.Exec(ctx, `INSERT INTO conversations.memory(owner_user_id,path,name,body) SELECT $1::uuid,'projects.demo.notes','m-'||g,'body' FROM generate_series(1,$2::int) g`, f.owner, tc.ordinary)
			ck.NoError(err)
			count := tc.ordinary
			if tc.anchor {
				_, err = f.pool.Exec(ctx, `INSERT INTO conversations.memory(owner_user_id,path,name,body) VALUES($1::uuid,'projects.demo','identity','private')`, f.owner)
				ck.NoError(err)
				count++
			}
			if tc.rollback {
				_, err = f.pool.Exec(ctx, `CREATE FUNCTION conversations.fail_lifecycle_delete() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'private commit failure'; END $$;
   CREATE CONSTRAINT TRIGGER fail_lifecycle_delete AFTER UPDATE ON conversations.memory DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (OLD.deleted_at IS NULL AND NEW.deleted_at IS NOT NULL) EXECUTE FUNCTION conversations.fail_lifecycle_delete()`)
				ck.NoError(err)
			}
			open := func(token string) *connect.ServerStreamForClient[pb.TreeChange] {
				s, err := client.WatchTree(ctx, memoryBearer(token, &pb.WatchTreeRequest{Prefix: root}))
				ck.NoError(err)
				t.Cleanup(func() { _ = s.Close() })
				_ = s.ResponseHeader()
				return s
			}
			human, child := open(proxyUserToken), open(proxyChildToken)
			deleteReq := &pb.DeleteMemoryTreeRequest{Path: root, ExpectCount: new(int32(count)), LiftCaps: new(true)}
			_, err = client.DeleteMemoryTree(ctx, memoryBearer(proxyChildToken, deleteReq))
			ck.Eq(connect.CodePermissionDenied, connect.CodeOf(err))
			result, err := client.DeleteMemoryTree(ctx, memoryBearer(proxyUserToken, deleteReq))
			switch {
			case tc.rollback:
				ck.Eq(connect.CodeInternal, connect.CodeOf(err))
				ck.NotStrContains(err.Error(), "private commit failure")
			case tc.rejected:
				ck.Eq(connect.CodeFailedPrecondition, connect.CodeOf(err))
			default:
				ck.NoError(err)
				ck.Eq(int32(count), result.Msg.GetDeleted())
				ck.True(result.Msg.GetBatchId() != "")
				trash, err := client.ListMemoryTrash(ctx, memoryBearer(proxyUserToken, &pb.ListMemoryTrashRequest{BatchId: new(result.Msg.GetBatchId())}))
				ck.NoError(err)
				ck.True(len(trash.Msg.GetEntries()) > 0)
			}
			_, err = client.PutMemory(ctx, memoryBearer(proxyUserToken, &pb.PutMemoryRequest{Path: root + ".notes", Name: "barrier", Body: "end"}))
			ck.NoError(err)
			n := tc.ordinary
			if tc.rollback || tc.rejected {
				n = 0
				count = 0
			}
			for _, w := range []struct {
				s      *connect.ServerStreamForClient[pb.TreeChange]
				count  int
				anchor bool
			}{{human, count, tc.anchor}, {child, n, false}} {
				seen := make(map[string]bool)
				for range w.count {
					ck.True(w.s.Receive(), "%v", w.s.Err())
					ch := w.s.Msg()
					ck.Eq("delete", ch.GetOp())
					ck.Eq("", ch.GetFirstLine())
					ck.False(seen[ch.GetName()])
					seen[ch.GetName()] = true
					if ch.GetName() == "identity" {
						ck.True(w.anchor)
						ck.Eq(root, ch.GetPath())
					} else {
						ck.Eq(root+".notes", ch.GetPath())
					}
				}
				ck.True(w.s.Receive(), "%v", w.s.Err())
				ck.Eq("barrier", w.s.Msg().GetName())
			}
			ck.Eq(n+1, len(f.ctrl.watchQueue))
			seen := make(map[string]bool)
			for range n {
				ch := <-f.ctrl.watchQueue
				ck.Eq("delete", ch.Op)
				ck.Eq(root+".notes", ch.Path)
				ck.Eq("", ch.FirstLine)
				ck.False(seen[ch.Name])
				seen[ch.Name] = true
			}
			ck.Eq("barrier", (<-f.ctrl.watchQueue).Name)
		})
	}
}

func TestMemoryLifecycleMountedCredentialsAndMCP(t *testing.T) {
	f := newForkFixture(t)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	startRecall(ctx, f.ctrl, f.pool, nil, nil, discardLogger())
	ck := assert.NewAborting(t)
	f.ctrl.st.Insert(&childstore.Session{ChildID: "c_child", OwnerUserID: f.owner, Kind: protocol.KindFundi})
	face := newMCPFace(discardLogger(), nil, "test")
	client, mux := mountedMemoryLifecycle(t, f, face)
	ordinary, err := client.PutMemory(ctx, memoryBearer(proxyUserToken, &pb.PutMemoryRequest{Path: "projects.src.deep", Name: "ordinary", Body: "body"}))
	ck.NoError(err)
	anchor, err := client.PutMemory(ctx, memoryBearer(proxyUserToken, &pb.PutMemoryRequest{Path: "projects.src", Name: "identity", Body: "private"}))
	ck.NoError(err)
	other := insertOwnerUser(t, f.pool, "another", false)
	var foreign string
	ck.NoError(f.pool.QueryRow(ctx, `INSERT INTO conversations.memory(owner_user_id,path,name,body) VALUES($1::uuid,'user.notes','foreign','text') RETURNING id::text`, other).Scan(&foreign))
	var safe string
	for _, id := range []string{anchor.Msg.GetMemory().GetId(), uuid.NewString(), foreign, "invalid"} {
		_, err = client.DeleteMemories(ctx, memoryBearer(proxyChildToken, &pb.DeleteMemoriesRequest{Ids: []string{ordinary.Msg.GetMemory().GetId(), id}}))
		ck.Eq(connect.CodePermissionDenied, connect.CodeOf(err))
		if safe == "" {
			safe = err.Error()
		}
		ck.Eq(safe, err.Error())
	}
	request := &pb.MoveMemoryTreeRequest{Source: "projects.src.deep", Destination: "projects.dst.deep"}
	_, err = client.MoveMemoryTree(ctx, memoryBearer(proxyChildToken, request))
	ck.Eq(connect.CodePermissionDenied, connect.CodeOf(err))
	for _, token := range []string{proxyChildToken, proxyUserToken} {
		sid := mcpHandshake(t, mux, token)
		_, _, messages := mcpPost(t, mux, sid, token, `{"jsonrpc":"2.0","id":3,"method":"tools/list"}`)
		if token == proxyChildToken {
			ck.NotStrContains(fmt.Sprint(messages), "memory_move_tree")
			continue
		}
		ck.StrContains(fmt.Sprint(messages), "memory_move_tree")
		_, _, messages = mcpPost(t, mux, sid, token, `{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"memory_move_tree","arguments":{"source":"projects.src.deep","destination":"projects.dst.deep","expect_count":1}}}`)
		result, failed := mcpResultText(t, messages, 4)
		ck.False(failed, "%s", result)
	}
	_, err = client.GetMemory(ctx, memoryBearer(proxyUserToken, &pb.GetMemoryRequest{Path: "projects.dst.deep", Name: "ordinary"}))
	ck.NoError(err)
}

func TestMemoryLifecycleMountedNamespaceTimeoutAndLargeCleanup(t *testing.T) {
	f := newForkFixture(t)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	ck := assert.NewAborting(t)
	raw := recalldb.New(f.pool)
	f.ctrl.recall = &recallRuntime{render: raw, st: recall.Observing(raw, f.ctrl.publishTreeChange)}
	client, _ := mountedMemoryLifecycle(t, f, nil)
	_, err := f.pool.Exec(ctx, `INSERT INTO conversations.memory(owner_user_id,path,name,body) SELECT $1::uuid,'user.cleanup','m-'||g,'temporary' FROM generate_series(1,5000) g`, f.owner)
	ck.NoError(err)
	holder, err := f.pool.Begin(ctx)
	ck.NoError(err)
	defer holder.Rollback(context.Background())
	ck.NoError(recalldb.LockMemoryNamespace(ctx, holder, f.owner))
	req := &pb.DeleteMemoryTreeRequest{Path: "user.cleanup", ExpectCount: new(int32(5000)), LiftCaps: new(true)}
	_, err = client.DeleteMemoryTree(ctx, memoryBearer(proxyUserToken, req))
	ck.Eq(connect.CodeUnavailable, connect.CodeOf(err))
	ck.Eq("guarded memory write timed out; retry explicitly", err.(*connect.Error).Message())
	var stillLive int
	ck.NoError(holder.QueryRow(ctx, `SELECT count(*) FROM conversations.memory WHERE owner_user_id=$1::uuid AND deleted_at IS NULL`, f.owner).Scan(&stillLive))
	ck.Eq(5000, stillLive)
	ck.NoError(holder.Rollback(ctx))
	r, err := client.DeleteMemoryTree(ctx, memoryBearer(proxyUserToken, req))
	ck.NoError(err)
	ck.Eq(int32(5000), r.Msg.GetDeleted())
	ck.True(r.Msg.GetBatchId() != "")
}
