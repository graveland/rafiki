// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/fundi/tools"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/gen/rafiki/v1/rafikiv1connect"
	"go.graveland.dev/rafiki/pkg/memwatch"
	"go.graveland.dev/rafiki/pkg/memwatchdb"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/recall"
	"go.graveland.dev/rafiki/pkg/server"
	"go.graveland.dev/rafiki/pkg/users"
)

type watchMatches struct {
	memwatch.Store
	children []string
}

func (m watchMatches) Match(context.Context, string, string) ([]string, error) {
	return m.children, nil
}

func fixtureChange() recall.Change {
	return recall.Change{Kind: "memory", OwnerUserID: "u1", Path: "p.q", Name: "n", Op: "put", WriterChildID: "c_w1", FirstLine: "first", At: time.Now()}
}

func TestWatchDeliversToMatchingChildNotWriter(t *testing.T) {
	ck := assert.NewAborting(t)
	c, clk, cap := settleFixture(t)
	c.watches = watchMatches{children: []string{"c_w1", "c_w2"}}
	c.deliverMemoryWatch(t.Context(), fixtureChange())
	clk.Advance(6 * time.Second)
	batches := cap.batches()
	ck.Len(batches, 1)
	ck.Eq("c_w2", batches[0].childID)
	ck.Eq("memory", batches[0].source)
	ck.EqDiff([]string{"memory put p.q/n by c_w1: first"}, batches[0].fragments)
}

func TestWatchSkipsExitedChild(t *testing.T) {
	c, clk, cap := settleFixture(t)
	c.watches = watchMatches{children: []string{"c_w2"}}
	c.st.SetStatus("c_w2", protocol.StatusExited)
	c.deliverMemoryWatch(t.Context(), fixtureChange())
	clk.Advance(6 * time.Second)
	assert.NewAborting(t).Len(cap.batches(), 0)
}

func TestWatchCoalescesRepeatedWrites(t *testing.T) {
	ck := assert.NewAborting(t)
	c, clk, cap := settleFixture(t)
	c.watches = watchMatches{children: []string{"c_w2"}}
	ch := fixtureChange()
	c.deliverMemoryWatch(t.Context(), ch)
	ch.Op, ch.FirstLine, ch.WriterChildID = "edit", "second", ""
	c.deliverMemoryWatch(t.Context(), ch)
	clk.Advance(6 * time.Second)
	batches := cap.batches()
	ck.Len(batches, 1)
	ck.EqDiff([]string{"memory edit p.q/n by user: second"}, batches[0].fragments)
}

func TestWatchPublishQueueOverflow(t *testing.T) {
	t.Run("TestPublishTreeChangeNeverBlocks", TestPublishTreeChangeNeverBlocks)
}

func TestPublishTreeChangeNeverBlocks(t *testing.T) {
	ck := assert.NewAborting(t)
	c := &Controller{watchQueue: make(chan recall.Change, watchQueueCapacity)}
	for range watchQueueCapacity {
		c.watchQueue <- fixtureChange()
	}
	done := make(chan struct{})
	go func() { c.publishTreeChange(fixtureChange()); close(done) }()
	select {
	case <-done:
	case <-time.After(time.Second):
		ck.True(false, "publisher blocked on the full queue")
	}
	ck.Len(c.watchQueue, watchQueueCapacity)
}

func TestWatchTreeSubscriberDroppedWhenFull(t *testing.T) {
	ck := assert.NewAborting(t)
	c := &Controller{}
	slow, cancel := c.treeSubscriptions.subscribeActor(recall.Actor{Kind: recall.ActorHuman, OwnerUserID: "u1"}, "p")
	defer cancel()
	for range treeSubscriberCapacity {
		c.publishTreeChange(fixtureChange())
	}
	fast, stop := c.treeSubscriptions.subscribeActor(recall.Actor{Kind: recall.ActorHuman, OwnerUserID: "u1"}, "p")
	defer stop()
	c.publishTreeChange(fixtureChange())
	select {
	case <-slow.dropped:
	default:
		ck.True(false, "full subscriber was not dropped")
	}
	ck.Len(fast.changes, 1)
	ck.Len(c.treeSubscriptions.byOwner["u1"], 1)
}

func TestWatchClosedWithChild(t *testing.T) {
	ck := assert.NewAborting(t)
	pool := scratchPool(t)
	var owner string
	ck.NoError(pool.QueryRow(t.Context(), `INSERT INTO conversations.users (username, token_sha256) VALUES ('watcher', 'watcher') RETURNING id::text`).Scan(&owner))
	c, _, _ := settleFixture(t)
	c.children = stubChildStore{}
	c.watches = memwatchdb.New(pool)
	for _, id := range []string{"c_w1", "c_w2"} {
		_, err := c.watches.Add(t.Context(), owner, id, "child")
		ck.NoError(err)
		c.st.SetStatus(id, protocol.StatusExited)
	}
	ck.NoError(c.Close("c_w1"))
	matches, err := c.watches.Match(t.Context(), owner, "child.legacy")
	ck.NoError(err)
	ck.EqDiff([]string{"c_w2"}, matches)
	_, err = c.CloseAllExited(0, nil)
	ck.NoError(err)
	matches, err = c.watches.Match(t.Context(), owner, "child.legacy")
	ck.NoError(err)
	ck.Len(matches, 0)
}

func TestRecallRuntimeStoreIsObserved(t *testing.T) {
	ck := assert.NewAborting(t)
	pool := scratchPool(t)
	var owner string
	ck.NoError(pool.QueryRow(t.Context(), `INSERT INTO conversations.users (username, token_sha256) VALUES ('writer', 'writer') RETURNING id::text`).Scan(&owner))
	ctx, cancel := context.WithCancel(t.Context())
	c := &Controller{}
	startRecall(ctx, c, pool, nil, nil, discardLogger())
	defer func() { cancel(); c.recallWg.Wait(); c.watchWg.Wait() }()
	sub, stop := c.treeSubscriptions.subscribeActor(recall.Actor{Kind: recall.ActorHuman, OwnerUserID: owner}, "")
	defer stop()
	caller := server.WithIdentity(ctx, &server.Identity{UserID: owner, Via: server.ProvenanceUser})
	adapter := connectRecall{c: c}
	m := recall.Memory{Path: "project", Name: "n", Body: "user write"}
	_, err := adapter.PutMemory(caller, m, recall.PutOpts{})
	ck.NoError(err)
	_, err = adapter.PutMemory(caller, m, recall.PutOpts{})
	ck.NoError(err)
	binding := newRecallBinding(c, users.Identity{UserID: owner}, "c_writer")
	tool, err := (tools.MemoryPutBlueprint{}).Materialize(tools.ToolOpts{Recall: binding})
	ck.NoError(err)
	_, err = tool.Execute(ctx, tools.ToolInput(`{"path":"project","name":"n","body":"child write"}`))
	ck.NoError(err)
	ck.Len(sub.changes, 2, "verification-only upsert does not notify")
	first, second := <-sub.changes, <-sub.changes
	ck.Eq("user write", first.FirstLine)
	ck.Eq("", first.WriterChildID)
	ck.Eq("child write", second.FirstLine)
	ck.Eq("c_writer", second.WriterChildID)
}

func mountedWatchTreeClient(t *testing.T, c *Controller) rafikiv1connect.ControlClient {
	t.Helper()
	srv := connectapi.NewServer(nil)
	srv.SetTreeWatcher(connectTree{c})
	auth := server.NewUserTokenAuth(fakeUserStore{token: proxyUserToken, id: users.Identity{UserID: "u2"}}, proxyBootToken, server.DefaultAuthCacheTTL)
	auth.SetChildTokenLookup(func(token string) (string, string, bool) {
		return "c_child", "u1", token == proxyChildToken
	})
	h := &server.Handler{}
	h.ControlPath, h.Control = connectControlRoute(srv, newStreamRegistry(), nil)
	mux := http.NewServeMux()
	h.Mount(mux, auth.Middleware)
	ts := httptest.NewServer(mux)
	t.Cleanup(ts.Close)
	return rafikiv1connect.NewControlClient(epochClient(ts.Client()), ts.URL)
}

func TestWatchTreeLegacyPrefixes(t *testing.T) {
	c := &Controller{}
	client := mountedWatchTreeClient(t, c)
	for _, prefix := range []string{"child", "child.legacy-name", ""} {
		t.Run(prefix+"/child credential", func(t *testing.T) {
			ck := assert.NewAborting(t)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			req := connect.NewRequest(&rafikiv1.WatchTreeRequest{Prefix: prefix})
			req.Header().Set("Authorization", "Bearer "+proxyChildToken)
			stream, err := client.WatchTree(ctx, req)
			ck.NoError(err)
			defer func() { _ = stream.Close() }()
			_ = stream.ResponseHeader() // The handler flushes only after registering.
			ch := fixtureChange()
			ch.Path, ch.OwnerUserID = "child.legacy-name.notes", "u2"
			c.publishTreeChange(ch)
			ch.OwnerUserID = "u1"
			if prefix != "" {
				ch.Path = prefix + "x.notes"
				c.publishTreeChange(ch)
			}
			ch.Path, ch.FirstLine = "child.legacy-name.notes", "matching"
			c.publishTreeChange(ch)
			ck.True(stream.Receive(), "expected matching event: %v", stream.Err())
			ck.Eq(ch.Path, stream.Msg().GetPath())
			ck.Eq(ch.FirstLine, stream.Msg().GetFirstLine())
		})
	}
	for _, cred := range childCredentials()[1:] {
		t.Run(cred.name, func(t *testing.T) {
			ck := assert.NewAborting(t)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			req := connect.NewRequest(&rafikiv1.WatchTreeRequest{})
			cred.set(req.Header())
			stream, err := client.WatchTree(ctx, req)
			if err == nil {
				defer func() { _ = stream.Close() }()
				ck.False(stream.Receive())
				err = stream.Err()
			}
			ck.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "%v", err)
		})
	}
}

func TestWatchTreeMountedSubtreeRecipients(t *testing.T) {
	c := &Controller{}
	client := mountedWatchTreeClient(t, c)
	for _, prefix := range []string{"child", "child.legacy-name", "child.legacy-name.notes"} {
		t.Run(prefix, func(t *testing.T) {
			ck := assert.NewAborting(t)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			req := connect.NewRequest(&rafikiv1.WatchTreeRequest{Prefix: prefix})
			req.Header().Set("Authorization", "Bearer "+proxyChildToken)
			stream, err := client.WatchTree(ctx, req)
			ck.NoError(err)
			defer func() { _ = stream.Close() }()
			_ = stream.ResponseHeader()

			ch := fixtureChange()
			ch.Op, ch.Path, ch.Name, ch.OwnerUserID = recall.OpDeleteTree, "child.legacy-name", "", "u2"
			c.publishTreeChange(ch) // Foreign owner, same root.
			ch.OwnerUserID = "u1"
			ch.Path = prefix + "x" // Adjacent label, not a subtree overlap.
			c.publishTreeChange(ch)
			if prefix == "child.legacy-name.notes" {
				ch.Path = "child.legacy" // Partial label in the reverse direction.
				c.publishTreeChange(ch)
				ch.Path, ch.Op = "child.legacy-name", "put"
				c.publishTreeChange(ch) // Normal ancestor writes don't reach descendants.
			}
			ch.Path, ch.Op, ch.FirstLine = "child.legacy-name", recall.OpDeleteTree, ""
			c.publishTreeChange(ch)
			ck.True(stream.Receive(), "missing subtree event: %v", stream.Err())
			ck.Eq(ch.Path, stream.Msg().GetPath())
			ck.Eq(recall.OpDeleteTree, stream.Msg().GetOp())
			ck.Eq("", stream.Msg().GetFirstLine(), "foreign owner must not be delivered")
			ck.Eq("", stream.Msg().GetName())
		})
	}
}

func TestWatchObservedWritesReachWorkerAndInbox(t *testing.T) {
	ck := assert.NewAborting(t)
	pool := scratchPool(t)
	var owner string
	ck.NoError(pool.QueryRow(t.Context(), `INSERT INTO conversations.users (username, token_sha256) VALUES ('worker-watch', 'worker-watch') RETURNING id::text`).Scan(&owner))
	c, clk, capture := settleFixture(t)
	pushed := make(chan string, 12)
	c.evbuf.SetOnChange(func(childID string) {
		// Only the push arms a pending batch. Ignore the callback after a flush.
		if c.evbuf.Pending(childID) {
			pushed <- childID
		}
	})
	ctx, cancel := context.WithCancel(t.Context())
	startRecall(ctx, c, pool, nil, nil, discardLogger())
	defer func() { cancel(); c.recallWg.Wait(); c.watchWg.Wait() }()
	caller := server.WithIdentity(ctx, &server.Identity{UserID: owner, Via: server.ProvenanceUser})
	adapter := connectRecall{c: c}
	const root = "project"
	const watched = root + ".notes"

	// Register the real watch tools with the production owner/child binding.
	binding := c.memoryWatchesFor(owner, "c_w2")
	ck.NotNil(binding)
	verbs := make(map[string]tools.Tool)
	for _, bp := range tools.MemoryWatchBlueprints() {
		tool, err := bp.(tools.Materializer).Materialize(tools.ToolOpts{Watches: binding})
		ck.NoError(err)
		ck.NotNil(tool)
		verbs[bp.Name()] = tool
	}
	call := func(name, input string) string {
		t.Helper()
		result, err := verbs[name].Execute(ctx, tools.ToolInput(input))
		ck.NoError(err, "%s", name)
		return result.Text
	}
	const input = `{"prefix":"project.notes"}`
	call("memory_watch", input)
	var prefixes []string
	ck.NoError(json.Unmarshal([]byte(call("memory_watches", `{}`)), &prefixes))
	ck.EqDiff([]string{watched}, prefixes)
	matches, err := c.watches.Match(ctx, owner, watched+".leaf")
	ck.NoError(err)
	ck.EqDiff([]string{"c_w2"}, matches)

	awaitPush := func() {
		t.Helper()
		select {
		case id := <-pushed:
			ck.Eq("c_w2", id)
		case <-time.After(5 * time.Second):
			ck.True(false, "observed write never reached the event buffer")
		}
		clk.Advance(6 * time.Second)
	}
	for _, name := range []string{"first", "second"} {
		_, err := adapter.PutMemory(caller, recall.Memory{Path: watched, Name: name, Body: name}, recall.PutOpts{})
		ck.NoError(err)
		awaitPush()
	}
	result, err := adapter.DeleteMemoryTree(caller, root, new(int32(2)))
	ck.NoError(err)
	ck.Eq(int32(2), result.Deleted)
	awaitPush()
	batches := capture.batches()
	ck.Len(batches, 3, "two puts and one subtree deletion")
	ck.Eq("memory", batches[0].source)
	ck.EqDiff([]string{"memory put project.notes/first by user: first"}, batches[0].fragments)
	ck.Eq("memory", batches[2].source)
	ck.EqDiff([]string{"memory delete_tree project/ by user: "}, batches[2].fragments)

	call("memory_unwatch", input)
	ck.Eq(`[]`, call("memory_watches", `{}`))
	matches, err = c.watches.MatchSubtree(ctx, owner, root)
	ck.NoError(err)
	ck.Len(matches, 0)
}

// Direct ordinary-event fixtures do not get named-human authority.
func (b *treeSubscriptions) subscribe(owner, prefix string) (*treeSubscriber, func()) {
	return b.subscribeActor(recall.Actor{Kind: recall.ActorTopLevelAgent, OwnerUserID: owner}, prefix)
}

func TestWatchAnchorNeverReachesChildQueueOrInbox(t *testing.T) {
	ck := assert.NewAborting(t)
	c, clk, capture := settleFixture(t)
	c.watchQueue = make(chan recall.Change, 4)
	c.watches = watchMatches{children: []string{"c_w2"}}
	anchor := fixtureChange()
	anchor.Path, anchor.Name, anchor.FirstLine = "projects.demo", "identity", "private anchor preview"
	c.publishTreeChange(anchor)
	ck.Len(c.watchQueue, 0, "anchor must never enter shared child watch queue")
	c.deliverMemoryWatch(t.Context(), anchor)
	clk.Advance(6 * time.Second)
	ck.Len(capture.batches(), 0, "worker must refuse direct anchor delivery too")
	// The matching child still receives ordinary events below the same project;
	// never use a broad projects.* filter for individual rows.
	recall.ObserveMemoryTreeDeletion(c.publishTreeChange, anchor.OwnerUserID, anchor.Path, anchor.WriterChildID, 2, []recall.MemoryKey{
		{Path: anchor.Path, Name: anchor.Name}, {Path: anchor.Path, Name: "note"},
	})
	ck.Len(c.watchQueue, 1, "only the ordinary member reaches the worker")
	c.deliverMemoryWatch(t.Context(), <-c.watchQueue)
	clk.Advance(6 * time.Second)
	ck.Len(capture.batches(), 1)
	ck.EqDiff([]string{"memory delete projects.demo/note by c_w1: "}, capture.batches()[0].fragments)
	aggregate := anchor
	aggregate.Name, aggregate.FirstLine, aggregate.Op = "", "", recall.OpDeleteTree
	c.publishTreeChange(aggregate)
	ck.Len(c.watchQueue, 0, "even an empty subtree notice reveals an anchor-only deletion")
}
