package main

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/connectapi"
	pb "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/gen/rafiki/v1/rafikiv1connect"
	"go.graveland.dev/rafiki/pkg/inbox"
	"go.graveland.dev/rafiki/pkg/memwatchdb"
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
		name                           string
		ordinary                       int
		anchor, rollback, inboxFailure bool
	}{
		{"anchor-only", 0, true, false, false}, {"ordinary-only", 101, false, false, false}, {"mixed", 101, true, false, false}, {"rolled-back", 1, true, true, false}, {"inbox-failure", 1, true, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newForkFixture(t)
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			ck := assert.NewAborting(t)
			f.ctrl.st.Insert(&childstore.Session{ChildID: "c_child", OwnerUserID: f.owner, Kind: protocol.KindFundi})
			watches := memwatchdb.New(f.pool)
			foreign := insertOwnerUser(t, f.pool, "foreign", false)
			for _, w := range []struct{ id, owner, prefix string }{
				{"matched", f.owner, "projects.demo.notes"}, {"matched", f.owner, "projects"},
				{"unrelated", f.owner, "projects.demo.notes2"}, {"foreign", foreign, "projects"},
				{"exited", f.owner, "projects"}, {"closed", f.owner, "projects"},
			} {
				f.child(t, w.id, "", "", w.owner, "")
				_, err := watches.Add(ctx, w.owner, w.id, w.prefix)
				ck.NoError(err)
			}
			_, err := f.pool.Exec(ctx, `UPDATE conversations.child SET status='exited' WHERE child_id='exited'; UPDATE conversations.memory_watch SET closed_at=now() WHERE child_id='closed'`)
			ck.NoError(err)
			// Exercise the production queue writer with a stationary consumer to pin
			// actual saturated volatile buffer without sleeps.
			f.ctrl.watchRefreshWake = make(chan struct{}, 1)
			f.ctrl.watchQueue = make(chan recall.Change, watchQueueCapacity)
			for range cap(f.ctrl.watchQueue) {
				f.ctrl.watchQueue <- recall.Change{Path: "prefilled"}
			}
			raw := recalldb.New(f.pool)
			f.ctrl.recall = &recallRuntime{render: raw, st: recall.Observing(raw, f.ctrl.publishTreeChange)}
			client, _ := mountedMemoryLifecycle(t, f, nil)
			const root = "projects.demo"
			_, err = f.pool.Exec(ctx, `INSERT INTO conversations.memory(owner_user_id,path,body) SELECT $1::uuid,text2ltree('projects.demo.notes.m-'||g),'body' FROM generate_series(1,$2::int) g`, f.owner, tc.ordinary)
			ck.NoError(err)
			count := tc.ordinary
			if tc.anchor {
				_, err = f.pool.Exec(ctx, `INSERT INTO conversations.memory(owner_user_id,path,body) VALUES($1::uuid,'projects.demo.identity','private')`, f.owner)
				ck.NoError(err)
				count++
			}
			if tc.rollback {
				_, err = f.pool.Exec(ctx, `CREATE FUNCTION conversations.fail_lifecycle_delete() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'private commit failure'; END $$;
   CREATE CONSTRAINT TRIGGER fail_lifecycle_delete AFTER UPDATE ON conversations.memory DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (OLD.deleted_at IS NULL AND NEW.deleted_at IS NOT NULL) EXECUTE FUNCTION conversations.fail_lifecycle_delete()`)
				ck.NoError(err)
			}
			if tc.inboxFailure {
				_, err = f.pool.Exec(ctx, `CREATE FUNCTION conversations.fail_lifecycle_inbox() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'private commit failure'; END $$;
                CREATE TRIGGER fail_lifecycle_inbox BEFORE INSERT ON conversations.agent_inbox FOR EACH ROW EXECUTE FUNCTION conversations.fail_lifecycle_inbox()`)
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
			case tc.rollback || tc.inboxFailure:
				ck.Eq(connect.CodeInternal, connect.CodeOf(err))
				ck.NotStrContains(err.Error(), "private commit failure")
			default:
				ck.NoError(err)
				ck.Eq(int32(count), result.Msg.GetDeleted())
				ck.True(result.Msg.GetBatchId() != "")
				trash, err := client.ListMemoryTrash(ctx, memoryBearer(proxyUserToken, &pb.ListMemoryTrashRequest{BatchId: new(result.Msg.GetBatchId())}))
				ck.NoError(err)
				ck.True(len(trash.Msg.GetEntries()) > 0)
			}
			_, err = client.PutMemory(ctx, memoryBearer(proxyUserToken, &pb.PutMemoryRequest{Path: root + ".notes" + ".barrier", Body: "end"}))
			ck.NoError(err)
			n := tc.ordinary
			if tc.rollback || tc.inboxFailure {
				var live int
				ck.NoError(f.pool.QueryRow(ctx, `SELECT count(*) FROM conversations.memory WHERE deleted_at IS NULL AND path <> 'projects.demo.notes.barrier'`).Scan(&live))
				ck.Eq(count, live)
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
					ck.False(seen[recall.Leaf(ch.GetPath())])
					seen[recall.Leaf(ch.GetPath())] = true
					if recall.Leaf(ch.GetPath()) == "identity" {
						ck.True(w.anchor)
						ck.Eq(root+".identity", ch.GetPath())
					} else {
						ck.True(strings.HasPrefix(ch.GetPath(), root+".notes."))
					}
				}
				ck.True(w.s.Receive(), "%v", w.s.Err())
				ck.Eq("barrier", recall.Leaf(w.s.Msg().GetPath()))
			}
			ck.Eq(watchQueueCapacity, len(f.ctrl.watchQueue))
			wantWake := 1
			if n == 0 {
				wantWake = 0
			}
			ck.Eq(wantWake, len(f.ctrl.watchRefreshWake))
			for range cap(f.ctrl.watchQueue) {
				ck.Eq("prefilled", (<-f.ctrl.watchQueue).Path)
			}
			store := inboxStore(f.pool)
			for _, id := range []string{"matched", "unrelated", "foreign", "exited", "closed"} {
				rows, err := store.Pending(ctx, id)
				ck.NoError(err)
				if id == "matched" && n > 0 {
					ck.Len(rows, 1)
					ck.Eq(memwatchdb.LifecycleRefreshText, rows[0].Text)
					ck.Eq(inbox.MemoryRefreshKey, rows[0].Key)
				} else {
					ck.Len(rows, 0)
				}
			}
			if n > 0 {
				// New controller/queue and no process-local wake: a different daemon can
				// discover the committed rows, and repeated reconciliation cannot insert rows.
				restarted := newTestController(t)
				restarted.daemonID = ""
				restarted.st.Insert(&childstore.Session{ChildID: "matched", OwnerUserID: f.owner, Kind: protocol.KindFundi})
				var deliveries []inbox.Batch
				restarted.inbox = inbox.NewQueue(inbox.QueueConfig{Store: store, Batch: inbox.BatchConfig{MaxFragments: 1, MaxBytesPerFlush: 1}, Deliver: func(_ context.Context, b inbox.Batch) (bool, error) {
					deliveries = append(deliveries, b)
					return false, nil
				}})
				// Fill the ordinary inbox batch too: it cannot omit the refresh.
				_, err = restarted.inbox.Accept(ctx, inbox.Inbound{ChildID: "matched", Source: "memory", Key: "ordinary", Text: strings.Repeat("x", 50)})
				ck.NoError(err)
				restarted.reconcileLifecycleRefresh(ctx, watches)
				restarted.reconcileLifecycleRefresh(ctx, watches)
				ck.Len(deliveries, 2)
				ck.EqDeep([]string{memwatchdb.LifecycleRefreshText}, deliveries[0].Frags)
				var total int
				ck.NoError(f.pool.QueryRow(ctx, `SELECT count(*) FROM conversations.agent_inbox WHERE child_id='matched' AND coalesce_key=$1`, inbox.MemoryRefreshKey).Scan(&total))
				ck.Eq(1, total)
			}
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
	ordinary, err := client.PutMemory(ctx, memoryBearer(proxyUserToken, &pb.PutMemoryRequest{Path: "projects.src.deep.ordinary", Body: "body"}))
	ck.NoError(err)
	anchor, err := client.PutMemory(ctx, memoryBearer(proxyUserToken, &pb.PutMemoryRequest{Path: "projects.src.identity", Body: "private"}))
	ck.NoError(err)
	other := insertOwnerUser(t, f.pool, "another", false)
	var foreign string
	ck.NoError(f.pool.QueryRow(ctx, `INSERT INTO conversations.memory(owner_user_id,path,body) VALUES($1::uuid,'user.notes.foreign','text') RETURNING id::text`, other).Scan(&foreign))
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
	_, err = client.GetMemory(ctx, memoryBearer(proxyUserToken, &pb.GetMemoryRequest{Path: "projects.dst.deep.ordinary"}))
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
	_, err := f.pool.Exec(ctx, `INSERT INTO conversations.memory(owner_user_id,path,body) SELECT $1::uuid,text2ltree('user.cleanup.m-'||g),'temporary' FROM generate_series(1,5000) g`, f.owner)
	ck.NoError(err)
	holder, err := f.pool.Begin(ctx)
	ck.NoError(err)
	defer func() { _ = holder.Rollback(context.Background()) }()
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

func TestMemoryLifecycleMountedLargeRenameInverseRestoreAndWatchOverflow(t *testing.T) {
	f := newForkFixture(t)
	ck := assert.NewAborting(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	raw := recalldb.New(f.pool)
	f.ctrl.recall = &recallRuntime{render: raw, st: recall.Observing(raw, f.ctrl.publishTreeChange)}
	client, _ := mountedMemoryLifecycle(t, f, nil)
	watches := memwatchdb.New(f.pool)
	for _, scope := range []string{"projects.old", "projects.new"} {
		f.child(t, scope, "", "", f.owner, "")
		_, err := watches.Add(ctx, f.owner, scope, scope)
		ck.NoError(err)
	}
	const n = treeSubscriberCapacity + 1
	_, err := f.pool.Exec(ctx, `INSERT INTO conversations.memory(owner_user_id,path,body) SELECT $1::uuid,text2ltree((CASE WHEN g=1 THEN 'projects.old.narrow.m-' ELSE 'projects.old.rest.m-' END)||g),'secret' FROM generate_series(1,$2::int) g`, f.owner, n)
	ck.NoError(err)
	open := func(prefix string) *connect.ServerStreamForClient[pb.TreeChange] {
		s, err := client.WatchTree(ctx, memoryBearer(proxyUserToken, &pb.WatchTreeRequest{Prefix: prefix}))
		ck.NoError(err)
		_ = s.ResponseHeader()
		t.Cleanup(func() { _ = s.Close() })
		return s
	}
	broad, narrow := open("projects.old"), open("projects.old.narrow")
	moved, err := client.MoveMemoryTree(ctx, memoryBearer(proxyUserToken, &pb.MoveMemoryTreeRequest{Source: "projects.old", Destination: "projects.new", LiftCaps: new(true)}))
	ck.NoError(err)
	ck.Eq(int64(n), moved.Msg.GetMovedMemories())
	ck.False(broad.Receive())
	ck.Eq(connect.CodeResourceExhausted, connect.CodeOf(broad.Err()))
	ck.True(narrow.Receive())
	ck.Eq("delete", narrow.Msg().GetOp())
	ck.Eq("m-1", recall.Leaf(narrow.Msg().GetPath()))
	inverse := &pb.MoveMemoryTreeRequest{InverseBatchId: moved.Msg.GetBatchId()}
	refused, err := client.MoveMemoryTree(ctx, memoryBearer(proxyUserToken, inverse))
	ck.NoError(err)
	ck.Eq(int64(0), refused.Msg.GetMovedMemories())
	ck.Eq(pb.MemoryConflictKind_MEMORY_CONFLICT_KIND_CAP, refused.Msg.GetConflicts()[0].GetKind())
	inverse.LiftCaps = new(true)
	back, err := client.MoveMemoryTree(ctx, memoryBearer(proxyUserToken, inverse))
	ck.NoError(err)
	ck.Eq(int64(n), back.Msg.GetMovedMemories())
	deleted, err := client.DeleteMemoryTree(ctx, memoryBearer(proxyUserToken, &pb.DeleteMemoryTreeRequest{Path: "projects.old", ExpectCount: new(int32(n)), LiftCaps: new(true)}))
	ck.NoError(err)
	ck.Eq(int32(n), deleted.Msg.GetDeleted())
	restored, err := client.RestoreMemory(ctx, memoryBearer(proxyUserToken, &pb.RestoreMemoryRequest{Target: &pb.RestoreMemoryRequest_BatchId{BatchId: deleted.Msg.GetBatchId()}}))
	ck.NoError(err)
	ck.Eq(int64(n), restored.Msg.GetRestored())
	for id, want := range map[string]int{"projects.old": 4, "projects.new": 2} {
		rows, err := inboxStore(f.pool).Pending(ctx, id)
		ck.NoError(err)
		ck.Len(rows, want)
		for _, row := range rows {
			ck.Eq(memwatchdb.LifecycleRefreshText, row.Text)
		}
		batches := inbox.Coalesce(rows, inbox.BatchConfig{})
		ck.Len(batches, 1)
		ck.Len(batches[0].Frags, 1)
	}
}

func TestMemoryLifecycleWatchHardFullHasNoPartialBatch(t *testing.T) {
	var bus treeSubscriptions
	actor := recall.Actor{Kind: recall.ActorHuman, OwnerUserID: "owner"}
	full, stop := bus.subscribeActor(actor, "projects")
	defer stop()
	for range treeSubscriberCapacity {
		bus.publish(recall.Change{OwnerUserID: "owner", Path: "projects.p.previous"})
	}
	exact, cancel := bus.subscribeActor(actor, "projects.p.narrow")
	defer cancel()
	batch := []recall.Change{{OwnerUserID: "owner", Path: "projects.p.narrow.a"}, {OwnerUserID: "owner", Path: "projects.p.narrow.b"}}
	done := make(chan struct{})
	go func() { bus.publishBatch(batch); close(done) }()
	<-done
	ck := assert.NewAborting(t)
	select {
	case <-full.dropped:
	default:
		t.Fatal("full subscriber not disconnected")
	}
	ck.Eq(treeSubscriberCapacity, len(full.changes))
	for range treeSubscriberCapacity {
		ck.Eq("projects.p.previous", (<-full.changes).Path)
	}
	ck.Eq(2, len(exact.changes))
	ck.Eq("projects.p.narrow.a", (<-exact.changes).Path)
	ck.Eq("projects.p.narrow.b", (<-exact.changes).Path)
}

// Kill the process at the commit/wake seam; no Go cleanup or observer runs.
func TestMemoryLifecycleRefreshSurvivesProcessDeath(t *testing.T) {
	const marker = "RAFIKI_TEST_LIFECYCLE_CRASH_DB"
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	ck := assert.NewAborting(t)
	if name := os.Getenv(marker); name != "" {
		cfg, err := pgxpool.ParseConfig(os.Getenv("RAFIKI_TEST_DSN"))
		ck.NoError(err)
		ck.Eq("127.0.0.1", cfg.ConnConfig.Host)
		ck.Eq(uint16(5434), cfg.ConnConfig.Port)
		ck.Eq("rafiki_test", cfg.ConnConfig.Database)
		ck.True(strings.HasPrefix(name, "rafiki_close_stamp_"))
		cfg.ConnConfig.Database = name
		cfg.MaxConns = 1
		pool, err := pgxpool.NewWithConfig(ctx, cfg)
		ck.NoError(err)
		actor := recall.Actor{Kind: recall.ActorHuman, OwnerUserID: os.Getenv(marker + "_OWNER")}
		r, _, err := recalldb.New(pool).DeleteMemoryTreeLifecycle(recall.WithActor(ctx, actor), "projects.crash.notes", new(int32(1)), true)
		ck.NoError(err)
		ck.Eq(int64(1), r.Memories)
		ck.NoError(syscall.Kill(os.Getpid(), syscall.SIGKILL))
		t.Fatal("failed to crash")
	}
	f := newForkFixture(t)
	w := memwatchdb.New(f.pool)
	for id, prefix := range map[string]string{"writer": "projects.crash.other", "peer": "projects.crash"} {
		f.child(t, id, "", "", f.owner, "")
		_, err := w.Add(ctx, f.owner, id, prefix)
		ck.NoError(err)
	}
	_, err := f.pool.Exec(ctx, `INSERT INTO conversations.memory(owner_user_id,path,body) VALUES($1::uuid,'projects.crash.notes.entry','private')`, f.owner)
	ck.NoError(err)
	// A nonempty writer is only possible at the enlistment boundary here:
	// a named human at the public lifecycle ingress has no child ID. Use a
	// real matching watch and roll back this independent transaction probe.
	_, err = w.Add(ctx, f.owner, "writer", "projects.crash")
	ck.NoError(err)
	tx, err := f.pool.Begin(ctx)
	ck.NoError(err)
	defer func() { _ = tx.Rollback(context.Background()) }()
	ck.NoError(memwatchdb.EnlistLifecycleRefresh(ctx, tx, f.owner, "writer", []recall.Change{{Kind: "memory", Path: "projects.crash.notes.entry"}}))
	var recipients []string
	ck.NoError(tx.QueryRow(ctx, `SELECT array_agg(child_id ORDER BY child_id) FROM conversations.agent_inbox`).Scan(&recipients))
	ck.EqDeep([]string{"peer"}, recipients)
	ck.NoError(tx.Rollback(ctx))
	ck.NoError(w.Remove(ctx, "writer", "projects.crash"))
	exe, err := os.Executable()
	ck.NoError(err)
	process := exec.CommandContext(ctx, exe, "-test.run=^TestMemoryLifecycleRefreshSurvivesProcessDeath$")
	process.Env = append(os.Environ(), marker+"="+f.pool.Config().ConnConfig.Database, marker+"_OWNER="+f.owner)
	output, err := process.CombinedOutput()
	ee, ok := err.(*exec.ExitError)
	ck.True(ok, "%v: %s", err, output)
	ck.Eq(syscall.SIGKILL, ee.Sys().(syscall.WaitStatus).Signal(), "%s", output)
	ck.NoError(ctx.Err())
	var tombstones int
	ck.NoError(f.pool.QueryRow(ctx, `SELECT count(*) FROM conversations.memory WHERE owner_user_id=$1::uuid AND deleted_at IS NOT NULL`, f.owner).Scan(&tombstones))
	ck.Eq(1, tombstones)
	store := inboxStore(f.pool)
	writerRows, err := store.Pending(ctx, "writer")
	ck.NoError(err)
	ck.Len(writerRows, 0)
	f.ctrl.daemonID = ""
	f.ctrl.st.Insert(&childstore.Session{ChildID: "peer", Kind: protocol.KindFundi, OwnerUserID: f.owner})
	delivered := 0
	f.ctrl.inbox = inbox.NewQueue(inbox.QueueConfig{Store: store, Deliver: func(_ context.Context, b inbox.Batch) (bool, error) {
		delivered++
		ck.EqDeep([]string{memwatchdb.LifecycleRefreshText}, b.Frags)
		return false, nil
	}})
	var concurrent sync.WaitGroup
	for range 2 {
		concurrent.Go(func() { f.ctrl.reconcileLifecycleRefresh(ctx, w) })
	}
	concurrent.Wait()
	ck.Eq(1, delivered)
}

func TestMemoryLifecycleMountedMoveWarningsAndSafeMCPError(t *testing.T) {
	f := newForkFixture(t)
	ck := assert.NewAborting(t)
	ctx := t.Context()
	raw := recalldb.New(f.pool)
	f.ctrl.recall = &recallRuntime{render: raw, st: recall.Observing(raw, f.ctrl.publishTreeChange)}
	face := newMCPFace(discardLogger(), nil, "test")
	client, mux := mountedMemoryLifecycle(t, f, face)
	addLive := func(project string) {
		id := "c_" + project
		f.ctrl.st.Insert(&childstore.Session{ChildID: id, OwnerUserID: f.owner, Kind: protocol.KindFundi, Status: protocol.StatusIdle})
		ck.NoError(raw.PutMemoryBlock(ctx, recall.MemoryBlock{ChildID: id, OwnerUserID: f.owner, RendererVersion: recall.RendererVersion, Project: project, Rule: recall.RuleNone, Digest: make([]byte, 32)}))
	}
	addLive("old")
	_, err := client.PutMemory(ctx, memoryBearer(proxyUserToken, &pb.PutMemoryRequest{Path: "projects.old.notes.entry", Body: "kept"}))
	ck.NoError(err)
	sid := mcpHandshake(t, mux, proxyUserToken)
	_, _, messages := mcpPost(t, mux, sid, proxyUserToken, `{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"memory_move_tree","arguments":{"source":"projects.old","destination":"projects.new.notes"}}}`)
	text, failed := mcpResultText(t, messages, 4)
	ck.True(failed)
	ck.Eq(recall.ErrProtectedMemory.Error(), text)
	_, err = client.GetMemory(ctx, memoryBearer(proxyUserToken, &pb.GetMemoryRequest{Path: "projects.old.notes.entry"}))
	ck.NoError(err)
	move := func(spec *pb.MoveMemoryTreeRequest) *pb.MoveMemoryTreeResponse {
		r, err := client.MoveMemoryTree(ctx, memoryBearer(proxyUserToken, spec))
		ck.NoError(err)
		ck.Eq(int64(1), r.Msg.GetMovedMemories())
		return r.Msg
	}
	internal := move(&pb.MoveMemoryTreeRequest{Source: "projects.old.notes", Destination: "projects.old.other"})
	ck.Len(internal.GetWarnings(), 0)
	root := move(&pb.MoveMemoryTreeRequest{Source: "projects.old", Destination: "projects.new"})
	ck.Len(root.GetWarnings(), 1)
	// Only the destination is live; inverse must not warn about it.
	inverse := move(&pb.MoveMemoryTreeRequest{InverseBatchId: root.GetBatchId()})
	ck.Len(inverse.GetWarnings(), 0)
	root = move(&pb.MoveMemoryTreeRequest{Source: "projects.old", Destination: "projects.new"})
	ck.Len(root.GetWarnings(), 1)
	f.ctrl.st.Delete("c_old")
	addLive("new")
	inverse = move(&pb.MoveMemoryTreeRequest{InverseBatchId: root.GetBatchId()})
	ck.Len(inverse.GetWarnings(), 1)

	const orphan = "projects.old.tasks.7"
	put, err := client.PutMemory(ctx, memoryBearer(proxyUserToken, &pb.PutMemoryRequest{Path: orphan + ".note", Body: "must stay put"}))
	ck.NoError(err)
	refused, err := client.MoveMemoryTree(ctx, memoryBearer(proxyUserToken, &pb.MoveMemoryTreeRequest{Source: "projects.old", Destination: "projects.new"}))
	ck.NoError(err)
	ck.Eq(int64(0), refused.Msg.GetMovedMemories())
	ck.Len(refused.Msg.GetWarnings(), 0)
	ck.Len(refused.Msg.GetConflicts(), 1)
	conflict := refused.Msg.GetConflicts()[0]
	ck.Eq(pb.MemoryConflictKind_MEMORY_CONFLICT_KIND_INELIGIBLE, conflict.GetKind())
	ck.Eq(orphan+".note", conflict.GetPath())
	ck.Eq("note", recall.Leaf(conflict.GetPath()))
	ck.Eq(put.Msg.GetMemory().GetId(), conflict.GetId())
}
