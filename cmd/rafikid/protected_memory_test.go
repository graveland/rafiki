// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/fundi/tools"
	pb "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/gen/rafiki/v1/rafikiv1connect"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/recall"
	"go.graveland.dev/rafiki/pkg/rpcreason"
	"go.graveland.dev/rafiki/pkg/server"
	"go.graveland.dev/rafiki/pkg/users"
)

// Only the store is substituted. All callers run their real adapters and
// mounted handlers. The SQL integration test below uses no such substitution.
type ingressMemoryStore struct {
	recall.Store
	connectapi.MemoryReviewHandler
	mu            sync.Mutex
	seen          []recall.Actor
	live, pending string
	version       int64
}

func (s *ingressMemoryStore) PutMemory(ctx context.Context, owner string, m recall.Memory, opts recall.PutOpts) (recall.Memory, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	a := recall.ActorFromContext(ctx)
	s.seen = append(s.seen, a)
	if owner != a.OwnerUserID || opts.Writer != (recall.Writer{ChildID: a.ChildID, ConversationID: a.ConversationID}) || owner == "" {
		return recall.Memory{}, recall.ErrInvalidScope
	}
	if opts.ExpectVersion != nil && *opts.ExpectVersion != s.version {
		return recall.Memory{}, recall.ErrVersionMismatch
	}
	if s.pending != "" {
		return recall.Memory{}, recall.ErrPendingLocked
	}
	if fixtureAgentInstruction(a, m.Path) {
		s.pending = m.Body
		m.Unchanged = true
	} else {
		s.live = m.Body
		s.version++
	}
	m.Body = s.live
	m.ID = "memory"
	m.Version = s.version
	return m, nil
}

func (s *ingressMemoryStore) GetMemory(ctx context.Context, owner, path string) (recall.Memory, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	a := recall.ActorFromContext(ctx)
	s.seen = append(s.seen, a)
	if owner != a.OwnerUserID || owner == "" {
		return recall.Memory{}, recall.ErrInvalidScope
	}
	body := s.live
	if s.pending != "" && fixtureAgentInstruction(a, path) {
		body = s.pending
	}
	return recall.Memory{ID: "memory", Path: path, Body: body, Version: s.version}, nil
}
func (s *ingressMemoryStore) InspectMemory(ctx context.Context, owner, path string) (recall.Memory, error) {
	return s.GetMemory(ctx, owner, path)
}

func (s *ingressMemoryStore) ListPendingMemories(ctx context.Context, _ recall.LifecyclePage) (recall.PendingMemoryPage, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	a := recall.ActorFromContext(ctx)
	s.seen = append(s.seen, a)
	if !a.NamedHuman() {
		return recall.PendingMemoryPage{}, recall.ErrInvalidScope
	}
	return recall.PendingMemoryPage{Pending: []recall.PendingMemory{{LiveBody: s.live, PendingBody: s.pending}}}, nil
}
func (s *ingressMemoryStore) lastActor() recall.Actor {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.seen[len(s.seen)-1]
}

func fixtureAgentInstruction(a recall.Actor, path string) bool {
	return (a.Kind == recall.ActorChildAgent || a.Kind == recall.ActorTopLevelAgent) && recall.ClassifyKey(path) == recall.KeyInstruction
}

const protectedIngressPath = "user.auto-load"

func ingressMemoryAuth(c *Controller, owner string) *server.UserTokenAuth {
	auth := server.NewUserTokenAuth(&mcpStubUsers{tokens: map[string]users.Identity{
		proxyUserToken: {UserID: owner, IsAdmin: true}, "notify": {UserID: owner, Capabilities: []string{"notify"}},
	}}, proxyBootToken, time.Second)
	auth.SetChildTokenLookup(func(token string) (string, string, bool) {
		if token != proxyChildToken {
			return "", "", false
		}
		owner, ok := c.OwnerUserIDForChild("c_child")
		return "c_child", owner, ok
	})
	auth.SetChildOwnerLookup(c.OwnerUserIDForChild)
	return auth
}

func ingressMemoryMount(t *testing.T, c *Controller, auth *server.UserTokenAuth, face *mcpFace) (rafikiv1connect.ControlClient, *http.ServeMux) {
	t.Helper()
	s := connectapi.NewServer(nil)
	wireConnectMemory(s, c)
	h := &server.Handler{}
	h.ControlPath, h.Control = connectControlRoute(s, newStreamRegistry(), nil)
	if face != nil {
		h.MCPPath, h.MCP = face.Routes()
	}
	mux := http.NewServeMux()
	h.Mount(mux, auth.Middleware)
	ts := httptest.NewServer(mux)
	t.Cleanup(ts.Close)
	return rafikiv1connect.NewControlClient(epochClient(ts.Client()), ts.URL), mux
}

func memoryBearer[T any](token string, msg *T) *connect.Request[T] {
	r := connect.NewRequest(msg)
	if token != "" {
		r.Header().Set("Authorization", "Bearer "+token)
	}
	return r
}

func TestProtectedMemoryMountedIngress(t *testing.T) {
	ck := assert.NewAborting(t)
	face, _ := mcpFaceFixture(t)
	c := face.controller()
	c.st.Insert(&childstore.Session{ChildID: "c_child", OwnerUserID: "owner", Kind: protocol.KindFundi, SessionID: "verified-conversation"})
	st := &ingressMemoryStore{live: "before", pending: "proposal", version: 4}
	c.recall = &recallRuntime{st: st}
	auth := ingressMemoryAuth(c, "owner")
	client, mux := ingressMemoryMount(t, c, auth, face)
	put := func(token, body string) *connect.Request[pb.PutMemoryRequest] {
		return memoryBearer(token, &pb.PutMemoryRequest{Path: protectedIngressPath + ".rule", Body: body})
	}
	// Ordinary writes still traverse the same binding on the declaration-only base.
	st.pending = ""
	cas := put(proxyChildToken, "before")
	cas.Msg.Path = "ordinary.rule"
	right := int64(4)
	cas.Msg.ExpectVersion = &right
	res, err := client.PutMemoryGuarded(t.Context(), cas)
	ck.NoError(err)
	ck.Nil(res.Msg.ReviewDisposition)
	ck.Eq("before", res.Msg.GetMemory().GetBody())
	ck.Eq(int64(5), res.Msg.GetMemory().GetVersion())
	ck.Eq(recall.Actor{Kind: recall.ActorChildAgent, OwnerUserID: "owner", ChildID: "c_child", ConversationID: "verified-conversation"}, st.lastActor())
	st.mu.Lock()
	st.pending = "proposal" // Review fixture; the real store drives staging below.
	st.mu.Unlock()
	for _, token := range []string{proxyChildToken, proxyUserToken} {
		got, err := client.GetMemory(t.Context(), memoryBearer(token, &pb.GetMemoryRequest{Path: protectedIngressPath + ".rule"}))
		ck.NoError(err)
		want := "before"
		if token == proxyChildToken {
			want = "proposal"
		}
		ck.Eq(want, got.Msg.GetMemory().GetBody())
	}
	for _, token := range []string{proxyChildToken, proxyBootToken, "notify", ""} {
		_, err := client.ListPendingMemories(t.Context(), memoryBearer(token, &pb.ListPendingMemoriesRequest{}))
		ck.True(err != nil, "unnamed review: %s", token)
	}
	pending, err := client.ListPendingMemories(t.Context(), memoryBearer(proxyUserToken, &pb.ListPendingMemoriesRequest{}))
	ck.NoError(err)
	ck.Eq("proposal", pending.Msg.GetPending()[0].GetPendingBody())
	ck.Eq(recall.Actor{Kind: recall.ActorHuman, OwnerUserID: "owner"}, st.lastActor())
	for _, test := range []struct {
		token string
		kind  recall.ActorKind
	}{{proxyUserToken, recall.ActorTopLevelAgent}, {proxyChildToken, recall.ActorChildAgent}} {
		sid := mcpHandshake(t, mux, test.token)
		code, _, msgs := mcpPost(t, mux, sid, test.token, `{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"memory_get","arguments":{"path":"user.auto-load.rule","actor":"human"}}}`)
		ck.Eq(http.StatusOK, code)
		text, isErr := mcpResultText(t, msgs, 3)
		ck.False(isErr)
		ck.StrContains(text, "proposal")
		ck.Eq(test.kind, st.lastActor().Kind)
		code, _, msgs = mcpPost(t, mux, sid, test.token, mcpListToolsBody)
		ck.Eq(http.StatusOK, code)
		raw, err := json.Marshal(msgs)
		ck.NoError(err)
		for _, name := range []string{"approve_memory", "reject_memory", "list_pending_memories", "put_project_identity"} {
			ck.False(strings.Contains(string(raw), name), "catalog contains %s", name)
		}
	}
	// A credential-free UDS can reach the handler but cannot bind a human.
	uds := connectapi.NewServer(nil)
	wireConnectMemory(uds, c)
	sock := filepath.Join(shortTempDir(t), "s")
	ln, err := serveConnectUDS(t.Context(), uds, auth, newStreamRegistry(), nil, sock, nil)
	ck.NoError(err)
	t.Cleanup(func() { _ = ln.Close() })
	local := rafikiv1connect.NewControlClient(udsHTTPClient(sock), "http://connect.rafiki.invalid")
	_, err = local.PutMemory(t.Context(), put("", "tamper"))
	ck.Eq(connect.CodePermissionDenied, connect.CodeOf(err))
	_, err = local.ListPendingMemories(t.Context(), connect.NewRequest(&pb.ListPendingMemoriesRequest{}))
	ck.Eq(connect.CodePermissionDenied, connect.CodeOf(err))
}

func TestProtectedMemoryUnwiredStoreFailsClosed(t *testing.T) {
	ck := assert.NewAborting(t)
	st := &fakeConnectRecallStore{}
	m := connectRecallWith(st)
	ctx := server.WithIdentity(t.Context(), &server.Identity{UserID: "owner", Via: server.ProvenanceUser})
	_, err := m.PutMemory(ctx, recall.Memory{Path: protectedIngressPath + ".rule", Body: "unsafe"}, recall.PutOpts{})
	ck.ErrorIs(err, connectapi.ErrMemoryGuardUnavailable)
	ck.Eq("", st.putOwner, "no protected write reached the unguarded store")
	_, err = m.PutMemory(ctx, recall.Memory{Path: "projects.demo.note", Body: "ordinary"}, recall.PutOpts{})
	ck.NoError(err, "preserve ordinary writes")
	poison := recall.WithActor(t.Context(), recall.Actor{Kind: recall.ActorHuman, OwnerUserID: "owner"})
	_, err = m.PutMemory(poison, recall.Memory{Path: protectedIngressPath + ".rule"}, recall.PutOpts{})
	ck.ErrorIs(err, recall.ErrInvalidScope)
}

func TestProtectedMemoryIngressActorProvenance(t *testing.T) {
	c := &Controller{st: childstore.New()}
	c.st.Insert(&childstore.Session{ChildID: "c_child", OwnerUserID: "owner", Kind: protocol.KindFundi, SessionID: "known-conversation"})
	child := recall.Actor{Kind: recall.ActorChildAgent, OwnerUserID: "owner", ChildID: "c_child", ConversationID: "known-conversation"}
	for _, tc := range []struct {
		name         string
		id           *server.Identity
		control, mcp recall.Actor
	}{
		{name: "nil"},
		{name: "bare boot", id: &server.Identity{}},
		{name: "child attributed boot", id: &server.Identity{Via: server.ProvenanceChildAttributed, UserID: "owner", IsAdmin: true, ChildID: "c_child"}},
		{name: "notify", id: &server.Identity{Via: server.ProvenanceNotify, UserID: "owner", IsAdmin: true}},
		{name: "unnamed user", id: &server.Identity{Via: server.ProvenanceUser, IsAdmin: true}},
		{name: "named user", id: &server.Identity{Via: server.ProvenanceUser, UserID: "owner", IsAdmin: true, ChildID: "c_child"},
			control: recall.Actor{Kind: recall.ActorHuman, OwnerUserID: "owner"}, mcp: recall.Actor{Kind: recall.ActorTopLevelAgent, OwnerUserID: "owner"}},
		{name: "verified child", id: &server.Identity{Via: server.ProvenanceChildToken, UserID: "owner", IsAdmin: true, ChildID: "c_child"}, control: child, mcp: child},
		{name: "child token without child ID", id: &server.Identity{Via: server.ProvenanceChildToken, UserID: "owner", IsAdmin: true}},
		{name: "child token without owner", id: &server.Identity{Via: server.ProvenanceChildToken, ChildID: "c_child"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ck := assert.NewAborting(t)
			ctx := server.WithIdentity(t.Context(), tc.id)
			ctx = recall.WithActor(ctx, recall.Actor{Kind: recall.ActorHuman, OwnerUserID: "foreign"})
			ck.Eq(tc.control, recall.ActorFromContext(c.bindControlMemoryActor(ctx)), "Control actor replaces forged context actor")
			ck.Eq(tc.mcp, c.memoryIngressActor(ctx, recall.ActorTopLevelAgent), "MCP actor")
		})
	}
}

func TestProtectedMemoryInProcessRequiresChildID(t *testing.T) {
	c := &Controller{recall: &recallRuntime{st: &fakeRecallStore{}}}
	owner := users.Identity{UserID: "owner", IsAdmin: true}
	ck := assert.NewAborting(t)
	ck.Nil(newRecallBinding(c, owner, ""), "missing child ID must not grant top-level agent authority")
	b := newRecallBinding(c, owner, "c_parentless")
	ck.Eq(recall.Actor{Kind: recall.ActorChildAgent, OwnerUserID: "owner", ChildID: "c_parentless"}, b.actor)
	ck.Eq(recall.Scope{OwnerUserID: "owner"}, b.scope)
}

func TestProtectedMemoryInProcessBinding(t *testing.T) {
	ck := assert.NewAborting(t)
	st := &ingressMemoryStore{live: "old", version: 9}
	c := &Controller{recall: &recallRuntime{st: st}}
	b := newRecallBinding(c, users.Identity{UserID: "owner"}, "c_parentless")
	ctx := recall.WithActor(t.Context(), recall.Actor{Kind: recall.ActorHuman, OwnerUserID: "foreign"})
	ctx = context.WithValue(ctx, tools.ConversationIDKey{}, "fundi-conversation")
	put, err := (tools.MemoryPutBlueprint{}).Materialize(tools.ToolOpts{Recall: b})
	ck.NoError(err)
	out, err := put.Execute(ctx, tools.ToolInput(`{"path":"ordinary.rule","body":"in-process","expect_version":9}`))
	ck.NoError(err)
	ck.Eq("saved memory ordinary.rule (version 10)", out.Text, "stub returned no authoritative receipt")
	ck.Eq(recall.Actor{Kind: recall.ActorChildAgent, OwnerUserID: "owner", ChildID: "c_parentless", ConversationID: "fundi-conversation"}, st.lastActor())
	body, err := b.MemoryRead(ctx, "ordinary.rule", 0, 0)
	ck.NoError(err)
	ck.StrContains(body, "in-process")
	_, err = b.MemoryDeleteTree(ctx, "ordinary", nil)
	ck.ErrorIs(err, recall.ErrInvalidScope)
	bad := newRecallBinding(c, users.Identity{}, "c_ownerless")
	_, err = bad.MemoryGet(ctx, protectedIngressPath+".rule")
	ck.ErrorIs(err, recall.ErrInvalidScope)
}

func TestProtectedMemoryDeleteRequiresReceiptCapability(t *testing.T) {
	ck := assert.NewAborting(t)
	st := &fakeConnectRecallStore{}
	type reviewOnlyStore struct {
		*fakeConnectRecallStore
		connectapi.MemoryReviewHandler
	}
	m := connectRecallWith(reviewOnlyStore{fakeConnectRecallStore: st})
	ctx := server.WithIdentity(t.Context(), &server.Identity{UserID: "owner", Via: server.ProvenanceUser})
	_, err := m.DeleteMemoryWithReview(ctx, protectedIngressPath+".rule")
	ck.ErrorIs(err, connectapi.ErrMemoryGuardUnavailable)
	ck.Eq("", st.deleted)
	disposition, err := m.DeleteMemoryWithReview(ctx, "ordinary.rule")
	ck.NoError(err)
	ck.Eq(recall.ReviewNone, disposition)
	ck.Eq("ordinary.rule", st.deleted)
}

func TestProtectedMemoryRealReviewMount(t *testing.T) {
	f := newForkFixture(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	startRecall(ctx, f.ctrl, f.pool, nil, nil, slog.Default())
	if _, ok := f.ctrl.recall.st.(connectapi.MemoryReviewHandler); !ok {
		t.Fatal("production observer does not expose the review handler")
	}
	ck := assert.NewAborting(t)
	f.ctrl.st.Insert(&childstore.Session{ChildID: "c_child", OwnerUserID: f.owner, Kind: protocol.KindFundi})
	client, _ := ingressMemoryMount(t, f.ctrl, ingressMemoryAuth(f.ctrl, f.owner), nil)
	sub, stop := f.ctrl.treeSubscriptions.subscribeActor(recall.Actor{Kind: recall.ActorHuman, OwnerUserID: f.owner}, protectedIngressPath)
	defer stop()
	put := func(token, body string) (*connect.Response[pb.PutMemoryResponse], error) {
		return client.PutMemory(ctx, memoryBearer(token, &pb.PutMemoryRequest{Path: protectedIngressPath + ".rule", Body: body}))
	}
	_, err := put(proxyUserToken, "before")
	ck.NoError(err)
	checkEvent := func(line string) {
		t.Helper()
		select {
		case ch := <-sub.changes:
			ck.Eq(line, ch.FirstLine)
		case <-time.After(time.Second):
			t.Fatal("missing live tree event")
		}
	}
	checkEvent("before")
	agent, stopAgent := f.ctrl.treeSubscriptions.subscribeActor(recall.Actor{Kind: recall.ActorTopLevelAgent, OwnerUserID: f.owner, ChildID: "c_other"}, protectedIngressPath)
	defer stopAgent()
	// The owner learns that the proposal changed and never what it holds, and
	// another agent learns nothing.
	checkProposal := func() {
		t.Helper()
		select {
		case ch := <-sub.changes:
			ck.Eq(recall.OpProposal, ch.Op)
			ck.Eq(protectedIngressPath+".rule", ch.Path)
			ck.Eq("", ch.FirstLine)
		case <-time.After(time.Second):
			t.Fatal("the proposal was not announced")
		}
		for len(agent.changes) > 0 {
			ck.NotEq(recall.OpProposal, (<-agent.changes).Op)
		}
	}
	wrong := int64(99)
	_, err = client.PutMemoryGuarded(ctx, memoryBearer(proxyChildToken, &pb.PutMemoryRequest{Path: protectedIngressPath + ".rule", Body: "stale", ExpectVersion: &wrong}))
	ck.Eq(connect.CodeFailedPrecondition, connect.CodeOf(err))
	proposed, err := put(proxyChildToken, "after")
	ck.NoError(err)
	ck.Eq("before", proposed.Msg.GetMemory().GetBody())
	ck.Eq(pb.MemoryReviewDisposition_MEMORY_REVIEW_DISPOSITION_PENDING, proposed.Msg.GetReviewDisposition())
	checkProposal()
	_, err = put(proxyUserToken, "before")
	ck.Eq(connect.CodeFailedPrecondition, connect.CodeOf(err))
	ck.StrContains(err.Error(), recall.ErrPendingLocked.Error())
	list, err := client.ListPendingMemories(ctx, memoryBearer(proxyUserToken, &pb.ListPendingMemoriesRequest{}))
	ck.NoError(err)
	ck.Eq(1, len(list.Msg.GetPending()))
	p := list.Msg.GetPending()[0]
	ck.Eq("after", p.GetPendingBody())
	ck.Eq("c_child", p.GetPendingByChild())
	done, err := client.ApproveMemory(ctx, memoryBearer(proxyUserToken, &pb.ApproveMemoryRequest{Id: p.GetId(), ExpectReviewGeneration: p.GetReviewGeneration(), ExpectLiveSha256: p.GetLiveSha256(), ExpectPendingSha256: p.GetPendingSha256()}))
	ck.NoError(err)
	ck.Eq("after", done.Msg.GetMemory().GetBody())
	checkEvent("after")
	checkProposal()
	_, err = put(proxyChildToken, "reject this")
	ck.NoError(err)
	checkProposal()
	list, err = client.ListPendingMemories(ctx, memoryBearer(proxyUserToken, &pb.ListPendingMemoriesRequest{}))
	ck.NoError(err)
	ck.Eq(1, len(list.Msg.GetPending()))
	p = list.Msg.GetPending()[0]
	rejected, err := client.RejectMemory(ctx, memoryBearer(proxyUserToken, &pb.RejectMemoryRequest{
		Id: p.GetId(), ExpectReviewGeneration: p.GetReviewGeneration(), ExpectLiveSha256: p.GetLiveSha256(), ExpectPendingSha256: p.GetPendingSha256(),
	}))
	ck.NoError(err)
	ck.Eq("after", rejected.Msg.GetMemory().GetBody())
	checkProposal()
	// Each row-returning mutation must report the real receipt. Seed distinct
	// published keys so staging one cannot explain the next outcome.
	for _, key := range []string{"edit", "append"} {
		_, err := client.PutMemory(ctx, memoryBearer(proxyUserToken, &pb.PutMemoryRequest{Path: protectedIngressPath + "." + key, Body: "live"}))
		ck.NoError(err)
		checkEvent("live")
	}
	edited, err := client.EditMemory(ctx, memoryBearer(proxyChildToken, &pb.EditMemoryRequest{Path: protectedIngressPath + ".edit", OldString: "live", NewString: "proposed"}))
	ck.NoError(err)
	ck.Eq(pb.MemoryReviewDisposition_MEMORY_REVIEW_DISPOSITION_PENDING, edited.Msg.GetReviewDisposition())
	ck.Eq("live", edited.Msg.GetMemory().GetBody())
	appended, err := client.AppendMemory(ctx, memoryBearer(proxyChildToken, &pb.AppendMemoryRequest{Path: protectedIngressPath + ".append", Text: " extra"}))
	ck.NoError(err)
	ck.Eq(pb.MemoryReviewDisposition_MEMORY_REVIEW_DISPOSITION_PENDING, appended.Msg.GetReviewDisposition())
	ck.Eq("live", appended.Msg.GetMemory().GetBody())
	_, err = client.VerifyMemory(ctx, memoryBearer(proxyUserToken, &pb.VerifyMemoryRequest{Path: protectedIngressPath + ".edit"}))
	ck.Eq(connect.CodeFailedPrecondition, connect.CodeOf(err))
	_, err = client.PutMemory(ctx, memoryBearer(proxyUserToken, &pb.PutMemoryRequest{Path: "ordinary.to-move", Body: "carry"}))
	ck.NoError(err)
	moved, err := client.MoveMemory(ctx, memoryBearer(proxyChildToken, &pb.MoveMemoryRequest{FromPath: "ordinary.to-move", ToPath: protectedIngressPath + ".moved"}))
	ck.NoError(err)
	ck.Eq(pb.MemoryReviewDisposition_MEMORY_REVIEW_DISPOSITION_PENDING, moved.Msg.GetReviewDisposition())
	ck.Eq("", moved.Msg.GetMemory().GetBody())
	// A transfer's outcome comes from the committed destination receipt.
	// Copying out of a published instruction is an ordinary live write.
	outward, err := client.CopyMemory(ctx, memoryBearer(proxyChildToken, &pb.CopyMemoryRequest{
		FromPath: protectedIngressPath + ".rule", ToPath: "ordinary.copy",
	}))
	ck.NoError(err)
	ck.Nil(outward.Msg.ReviewDisposition)
	ck.Eq("after", outward.Msg.GetMemory().GetBody())
	inward, err := client.CopyMemory(ctx, memoryBearer(proxyChildToken, &pb.CopyMemoryRequest{
		FromPath: "ordinary.copy", ToPath: protectedIngressPath + ".staged-copy",
	}))
	ck.NoError(err)
	ck.Eq(pb.MemoryReviewDisposition_MEMORY_REVIEW_DISPOSITION_PENDING, inward.Msg.GetReviewDisposition())
	ck.Eq("", inward.Msg.GetMemory().GetBody(), "receipt must not include staged bytes")
	b := newRecallBinding(f.ctrl, users.Identity{UserID: f.owner}, "c_child")
	copyTool, err := (tools.MemoryPutBlueprint{}).Materialize(tools.ToolOpts{Recall: b})
	ck.NoError(err)
	out, err := copyTool.Execute(ctx, tools.ToolInput(`{"path":"user.auto-load.other","body":"private proposal"}`))
	ck.NoError(err)
	ck.Eq(recall.PendingReviewReminder, out.Text)
	deleted, err := client.DeleteMemory(ctx, memoryBearer(proxyChildToken, &pb.DeleteMemoryRequest{Path: protectedIngressPath + ".rule"}))
	ck.NoError(err)
	ck.Eq(pb.MemoryReviewDisposition_MEMORY_REVIEW_DISPOSITION_PENDING, deleted.Msg.GetReviewDisposition())
	live, err := client.GetMemory(ctx, memoryBearer(proxyUserToken, &pb.GetMemoryRequest{Path: protectedIngressPath + ".rule"}))
	ck.NoError(err)
	ck.Eq("after", live.Msg.GetMemory().GetBody())
	var staged []string
	for len(sub.changes) > 0 {
		ch := <-sub.changes
		ck.Eq(recall.OpProposal, ch.Op)
		ck.Eq("", ch.FirstLine)
		staged = append(staged, recall.Leaf(ch.Path))
	}
	ck.EqDeep([]string{"edit", "append", "moved", "staged-copy", "other", "rule"}, staged)
	_, err = client.PutMemory(ctx, memoryBearer(proxyUserToken, &pb.PutMemoryRequest{Path: protectedIngressPath + ".live-delete", Body: "live"}))
	ck.NoError(err)
	checkEvent("live")
	applied, err := client.DeleteMemory(ctx, memoryBearer(proxyUserToken, &pb.DeleteMemoryRequest{Path: protectedIngressPath + ".live-delete"}))
	ck.NoError(err)
	ck.Nil(applied.Msg.ReviewDisposition)
	checkEvent("")
	select {
	case ch := <-sub.changes:
		t.Fatalf("live delete notified twice: %+v", ch)
	default:
	}
	identity, err := client.PutProjectIdentity(ctx, memoryBearer(proxyUserToken, &pb.PutProjectIdentityRequest{Slug: "demo", Remotes: []string{"org/demo"}}))
	ck.NoError(err)
	ck.Eq("projects.demo.identity", identity.Msg.GetMemory().GetPath())
	ck.Eq("identity", recall.Leaf(identity.Msg.GetMemory().GetPath()))
	// The mounted route reaches the real store's canonical refusals.
	checkRefusal := func(err error, code connect.Code, message string) {
		t.Helper()
		var reply *connect.Error
		ck.True(errors.As(err, &reply))
		ck.Eq(code, reply.Code())
		ck.Eq(message, reply.Message())
		ck.Eq(0, len(reply.Details()))
	}
	_, err = client.GetMemory(ctx, memoryBearer(proxyChildToken, &pb.GetMemoryRequest{Path: "projects.demo.identity"}))
	checkRefusal(err, connect.CodePermissionDenied, recall.ErrProtectedMemory.Error())
	_, err = client.PutMemory(ctx, memoryBearer(proxyChildToken, &pb.PutMemoryRequest{Path: "projects.demo.identity", Body: "do not write"}))
	checkRefusal(err, connect.CodePermissionDenied, recall.ErrProtectedMemory.Error())
	_, err = client.PutMemory(ctx, memoryBearer(proxyChildToken, &pb.PutMemoryRequest{Path: protectedIngressPath + ".bad", Body: ""}))
	checkRefusal(err, connect.CodeInvalidArgument, recall.ErrInvalidInstruction.Error())
	ordinary, err := client.PutMemory(ctx, memoryBearer(proxyUserToken, &pb.PutMemoryRequest{Path: "ordinary.bulk", Body: "kept"}))
	ck.NoError(err)
	_, err = client.DeleteMemories(ctx, memoryBearer(proxyChildToken, &pb.DeleteMemoriesRequest{Ids: []string{ordinary.Msg.GetMemory().GetId(), identity.Msg.GetMemory().GetId()}}))
	checkRefusal(err, connect.CodePermissionDenied, recall.ErrProtectedMemory.Error())
	kept, err := client.GetMemory(ctx, memoryBearer(proxyUserToken, &pb.GetMemoryRequest{Path: "ordinary.bulk"}))
	ck.NoError(err)
	ck.Eq("kept", kept.Msg.GetMemory().GetBody())

	// Pin the guarded legacy path (no lifecycle adapter is installed on this
	// mount) for the same named-human credential used to seed this owner.
	ordinaryID := ordinary.Msg.GetMemory().GetId()
	pendingID := live.Msg.GetMemory().GetId() // The child staged a deletion above.
	snapshot := func() string {
		t.Helper()
		var rows string
		var count int
		var pending bool
		err := f.pool.QueryRow(ctx, `
			SELECT count(*), coalesce(bool_or(id = $3::uuid AND pending_body = ''), false),
			       jsonb_agg(to_jsonb(m) ORDER BY id)::text
			FROM conversations.memory AS m
			WHERE owner_user_id = $1::uuid AND id IN ($2::uuid, $3::uuid) AND deleted_at IS NULL`,
			f.owner, ordinaryID, pendingID).Scan(&count, &pending, &rows)
		ck.NoError(err)
		ck.Eq(2, count, "both owner rows are live")
		ck.True(pending, "pending deletion is still present")
		return rows
	}
	before := snapshot()
	bulkWatch, stopBulkWatch := f.ctrl.treeSubscriptions.subscribeActor(recall.Actor{Kind: recall.ActorHuman, OwnerUserID: f.owner}, "")
	defer stopBulkWatch()
	overCap := make([]string, 26)
	for i := range overCap {
		overCap[i] = ordinaryID // Legacy counts submitted entries, not distinct IDs.
	}
	for _, tc := range []struct {
		ids    []string
		reason string
		cause  error
	}{
		{overCap, "memory_lifecycle_conflict", recall.ErrLifecycleConflict},
		{[]string{ordinaryID, pendingID}, "memory_pending_locked", recall.ErrPendingLocked},
	} {
		_, err := client.DeleteMemories(ctx, memoryBearer(proxyUserToken, &pb.DeleteMemoriesRequest{Ids: tc.ids}))
		var reply *connect.Error
		ck.True(errors.As(err, &reply))
		ck.Eq(connect.CodeFailedPrecondition, reply.Code())
		ck.Eq(tc.cause.Error(), reply.Message())
		ck.Eq(tc.reason, rpcreason.Reason(err))
		ck.Eq(before, snapshot(), "the entire refused batch must remain unchanged")
		select {
		case ch := <-bulkWatch.changes:
			t.Fatalf("refused bulk delete published: %+v", ch)
		default:
		}
	}
}

func TestProtectedMemoryByIDMountedActors(t *testing.T) {
	f := newForkFixture(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	startRecall(ctx, f.ctrl, f.pool, nil, nil, slog.Default())
	f.ctrl.st.Insert(&childstore.Session{ChildID: "c_child", OwnerUserID: f.owner, Kind: protocol.KindFundi})
	other := insertOwnerUser(t, f.pool, "by-id-foreign", true)
	const otherToken = "foreign-token"
	auth := server.NewUserTokenAuth(&mcpStubUsers{tokens: map[string]users.Identity{
		proxyUserToken: {UserID: f.owner, IsAdmin: true}, otherToken: {UserID: other, IsAdmin: true},
	}}, proxyBootToken, time.Second)
	auth.SetChildTokenLookup(func(token string) (string, string, bool) {
		if token != proxyChildToken {
			return "", "", false
		}
		owner, ok := f.ctrl.OwnerUserIDForChild("c_child")
		return "c_child", owner, ok
	})
	face := newMCPFace(discardLogger(), nil, "test")
	face.SetController(f.ctrl)
	client, mux := ingressMemoryMount(t, f.ctrl, auth, face)
	ck := assert.NewAborting(t)
	put := func(token, path, body string) string {
		t.Helper()
		out, err := client.PutMemory(ctx, memoryBearer(token, &pb.PutMemoryRequest{Path: path + ".rule", Body: body}))
		ck.NoError(err)
		return recall.HitID(recall.SourceMemory, out.Msg.GetMemory().GetId())
	}
	identity, err := client.PutProjectIdentity(ctx, memoryBearer(proxyUserToken, &pb.PutProjectIdentityRequest{Slug: "demo", Remotes: []string{"org/demo"}}))
	ck.NoError(err)
	anchor := recall.HitID(recall.SourceMemory, identity.Msg.GetMemory().GetId())
	missing := recall.HitID(recall.SourceMemory, "019cfd00-9876-7123-8123-123456789abc")
	foreign := put(otherToken, "ordinary", "foreign secret")
	own := put(proxyUserToken, protectedIngressPath, "published instruction")
	ck.Eq(own, put(proxyChildToken, protectedIngressPath, "pending instruction"))
	control := func(token, id string) (string, error) {
		r, err := client.RecallContext(ctx, memoryBearer(token, &pb.RecallContextRequest{Id: id}))
		if err != nil {
			return "", err
		}
		return r.Msg.GetText(), nil
	}
	text, err := control(proxyUserToken, anchor)
	ck.NoError(err)
	ck.StrContains(text, "projects.demo.identity")
	view, err := client.GetMemory(ctx, memoryBearer(proxyUserToken, &pb.GetMemoryRequest{Path: "projects.demo.identity"}))
	ck.NoError(err)
	ck.Nil(view.Msg.GetMemory().GetReadAt(), "human expansion is read-only")
	_, err = control(otherToken, anchor)
	ck.Eq(connect.CodeNotFound, connect.CodeOf(err), "foreign admin must not gain an owner's anchor")
	text, err = control(proxyChildToken, own)
	ck.NoError(err)
	ck.StrContains(text, "published instruction")
	ck.NotStrContains(text, "pending instruction")
	_, unknown := control(proxyChildToken, missing)
	ck.Eq(connect.CodeNotFound, connect.CodeOf(unknown))
	for _, id := range []string{anchor, foreign} {
		_, err := control(proxyChildToken, id)
		ck.Eq(unknown.Error(), err.Error(), "hidden IDs must be indistinguishable from missing IDs")
	}
	view, err = client.GetMemory(ctx, memoryBearer(proxyChildToken, &pb.GetMemoryRequest{Path: protectedIngressPath + ".rule"}))
	ck.NoError(err)
	ck.Eq("pending instruction", view.Msg.GetMemory().GetBody(), "key GET is effective, by-ID expansion is live")
	ck.Nil(view.Msg.GetMemory().GetReadAt(), "pending keys cannot be updated even by the read timestamp bump")
	ordinary := put(proxyUserToken, "ordinary", "own ordinary text")
	text, err = control(proxyChildToken, ordinary)
	ck.NoError(err)
	ck.StrContains(text, "own ordinary text")
	view, err = client.GetMemory(ctx, memoryBearer(proxyUserToken, &pb.GetMemoryRequest{Path: "ordinary.rule"}))
	ck.NoError(err)
	ck.NotNil(view.Msg.GetMemory().GetReadAt(), "child expansion of an unproposed key still refreshes the read timestamp")
	for _, token := range []string{proxyUserToken, proxyChildToken} {
		sid := mcpHandshake(t, mux, token)
		call := func(id string) (string, bool) {
			code, _, messages := mcpPost(t, mux, sid, token, fmt.Sprintf(`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"recall_context","arguments":{"id":%q}}}`, id))
			ck.Eq(http.StatusOK, code)
			return mcpResultText(t, messages, 3)
		}
		text, refused := call(own)
		ck.False(refused)
		ck.StrContains(text, "published instruction")
		ck.NotStrContains(text, "pending instruction")
		unknownText, refused := call(missing)
		ck.True(refused)
		for _, id := range []string{anchor, foreign} {
			text, refused = call(id)
			ck.True(refused)
			ck.Eq(unknownText, text)
		}
	}
	binding := newRecallBinding(f.ctrl, users.Identity{UserID: f.owner}, "c_child")
	poisoned := recall.WithActor(ctx, recall.Actor{Kind: recall.ActorHuman, OwnerUserID: f.owner})
	_, err = binding.Context(poisoned, anchor, 0, 0, 0)
	ck.ErrorIs(err, recall.ErrNotFound, "in-process binding overwrites a forged human actor")
	text, err = binding.Context(poisoned, own, 0, 0, 0)
	ck.NoError(err)
	ck.StrContains(text, "published instruction")
	ck.NotStrContains(text, "pending instruction")
}

type anchorVisibilityEmbedder struct{}

func (anchorVisibilityEmbedder) Model() string   { return "anchorvisibility" }
func (anchorVisibilityEmbedder) Dimensions() int { return 3 }
func (anchorVisibilityEmbedder) Embed(context.Context, []string) ([][]float32, error) {
	return [][]float32{{1, 2, 3}}, nil
}

func TestProtectedMemoryAnchorMountedVisibility(t *testing.T) {
	f := newForkFixture(t)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	startRecall(ctx, f.ctrl, f.pool, nil, nil, discardLogger())
	ck := assert.NewAborting(t)
	f.ctrl.recall.emb = anchorVisibilityEmbedder{}
	f.ctrl.st.Insert(&childstore.Session{ChildID: "c_child", OwnerUserID: f.owner, Kind: protocol.KindFundi})
	foreign := insertOwnerUser(t, f.pool, "foreign-anchor-reader", true)
	const foreignToken = "foreign-anchor-reader-token"
	auth := server.NewUserTokenAuth(&mcpStubUsers{tokens: map[string]users.Identity{
		proxyUserToken: {UserID: f.owner, IsAdmin: true}, foreignToken: {UserID: foreign, IsAdmin: true},
	}}, proxyBootToken, time.Second)
	auth.SetChildTokenLookup(func(token string) (string, string, bool) { return "c_child", f.owner, token == proxyChildToken })
	face := newMCPFace(discardLogger(), nil, "test")
	face.SetController(f.ctrl)
	client, mux := ingressMemoryMount(t, f.ctrl, auth, face)
	watch := func(token string) *connect.ServerStreamForClient[pb.TreeChange] {
		t.Helper()
		stream, err := client.WatchTree(ctx, memoryBearer(token, &pb.WatchTreeRequest{Prefix: "projects"}))
		ck.NoError(err)
		t.Cleanup(func() { _ = stream.Close() })
		_ = stream.ResponseHeader()
		return stream
	}
	human, child, other := watch(proxyUserToken), watch(proxyChildToken), watch(foreignToken)
	put := func(token, path, name, body, meta string) *pb.MemoryRow {
		t.Helper()
		r, err := client.PutMemory(ctx, memoryBearer(token, &pb.PutMemoryRequest{Path: path + "." + name, Body: body, MetaJson: meta}))
		ck.NoError(err)
		return r.Msg.GetMemory()
	}
	const path = "projects.aa"
	const marker = "anchortestsecret"
	anchor := put(proxyUserToken, path, "identity", marker, `{"dirs":["*:/some/private/mapping"]}`)
	ordinary := put(proxyUserToken, "projects.bb", "note", "ordinary barrier", "")
	foreignOrdinary := put(foreignToken, "projects.foreign", "note", "foreign barrier", "")
	for _, v := range []struct {
		s          *connect.ServerStreamForClient[pb.TreeChange]
		name, body string
	}{{human, "identity", marker}, {human, "note", ordinary.GetBody()}, {child, "note", ordinary.GetBody()}, {other, "note", foreignOrdinary.GetBody()}} {
		ck.True(v.s.Receive(), "stream failed: %v", v.s.Err())
		ck.Eq(v.name, recall.Leaf(v.s.Msg().GetPath()))
		ck.Eq(v.body, v.s.Msg().GetFirstLine())
	}
	// BM25-only first, then a query with no BM25 matches and one installed
	// vector, so the positive result proves mounted vector execution.
	search := func(token, query string) []*pb.RecallHit {
		t.Helper()
		r, err := client.Recall(ctx, memoryBearer(token, &pb.RecallRequest{Sources: []string{"memory"}, Query: query, Under: "projects"}))
		ck.NoError(err)
		return r.Msg.GetHits()
	}
	ck.Len(search(proxyUserToken, marker), 1)
	ck.Len(search(proxyChildToken, marker), 0)
	ck.Len(search(foreignToken, marker), 0)
	ck.Len(search(proxyUserToken, "vectoronlytest"), 0)
	_, err := f.pool.Exec(ctx, `UPDATE conversations.memory SET embedding='[1,2,3]'::vector, embedding_model=$2 WHERE id=$1::uuid`, anchor.GetId(), f.ctrl.recall.emb.Model())
	ck.NoError(err)
	ck.Len(search(proxyUserToken, "vectoronlytest"), 1)
	ck.Len(search(proxyChildToken, "vectoronlytest"), 0)
	ck.Len(search(foreignToken, "vectoronlytest"), 0)
	for _, token := range []string{proxyUserToken, proxyChildToken, foreignToken} {
		human := token == proxyUserToken
		for _, limit := range []int32{0, 1} {
			tree, err := client.MemoryTree(ctx, memoryBearer(token, &pb.MemoryTreeRequest{Path: path, Limit: limit}))
			ck.NoError(err)
			if human {
				ck.Len(tree.Msg.GetMemories(), 1)
				ck.Eq(anchor.GetId(), tree.Msg.GetMemories()[0].GetId())
				ck.StrContains(tree.Msg.GetMemories()[0].GetMetaJson(), "/some/private/mapping")
			} else {
				ck.Len(tree.Msg.GetMemories(), 0)
				ck.Eq("", tree.Msg.GetNextPageToken())
			}
		}
		paths, err := client.MemoryPaths(ctx, memoryBearer(token, &pb.MemoryPathsRequest{Prefix: "projects", Children: true}))
		ck.NoError(err)
		wantPath := "projects.bb"
		if token == foreignToken {
			wantPath = "projects.foreign"
		}
		if human {
			ck.Len(paths.Msg.GetPaths(), 2)
			ck.Eq(path, paths.Msg.GetPaths()[0].GetPath())
		} else {
			ck.Len(paths.Msg.GetPaths(), 1)
			ck.Eq(wantPath, paths.Msg.GetPaths()[0].GetPath())
		}
		direct, err := client.MemoryPaths(ctx, memoryBearer(token, &pb.MemoryPathsRequest{Prefix: path, Children: true, Limit: 1}))
		ck.NoError(err)
		if human {
			ck.Len(direct.Msg.GetPaths(), 1)
			ck.Eq(anchor.GetPath(), direct.Msg.GetPaths()[0].GetPath())
			ck.True(direct.Msg.GetPaths()[0].GetMemory())
		} else {
			ck.Len(direct.Msg.GetPaths(), 0)
			ck.Eq("", direct.Msg.GetNextPageToken())
		}
	}
	for _, token := range []string{proxyUserToken, proxyChildToken} {
		sid := mcpHandshake(t, mux, token)
		for i, q := range []struct{ tool, args, want string }{
			{"memory_tree", `{"path":"projects"}`, "ordinary barrier"},
			{"memory_paths", `{"prefix":"projects"}`, "projects.bb"},
			{"recall", `{"query":"vectoronlytest","sources":["memory"],"under":"projects"}`, ""},
		} {
			id := i + 3
			code, _, messages := mcpPost(t, mux, sid, token, fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"method":"tools/call","params":{"name":%q,"arguments":%s}}`, id, q.tool, q.args))
			ck.Eq(http.StatusOK, code)
			text, failed := mcpResultText(t, messages, float64(id))
			ck.False(failed, "%s", text)
			if q.want != "" {
				ck.StrContains(text, q.want)
			}
			ck.NotStrContains(text, "projects.aa")
			ck.NotStrContains(text, marker)
			ck.NotStrContains(text, "/some/private/mapping")
		}
	}
}

func TestProtectedMemoryProjectTreeDeletePartitionsCommittedNotices(t *testing.T) {
	const root = "projects.demo"
	const near = root + ".notes"
	const far = root + ".untouched"
	for _, tc := range []struct {
		name                       string
		anchor, ordinary, rollback bool
	}{
		{"anchor-only", true, false, false}, {"ordinary-only", false, true, false}, {"mixed", true, true, false}, {"rollback", true, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newForkFixture(t)
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			startRecall(ctx, f.ctrl, f.pool, nil, nil, discardLogger())
			ck := assert.NewAborting(t)
			f.ctrl.st.Insert(&childstore.Session{ChildID: "c_child", OwnerUserID: f.owner, Kind: protocol.KindFundi})
			client, _ := ingressMemoryMount(t, f.ctrl, ingressMemoryAuth(f.ctrl, f.owner), nil)
			put := func(path, name string) {
				t.Helper()
				_, err := client.PutMemory(ctx, memoryBearer(proxyUserToken, &pb.PutMemoryRequest{Path: path + "." + name, Body: "must not be in delete notice"}))
				ck.NoError(err)
			}
			var count int32
			if tc.anchor {
				put(root, "identity")
				count++
			}
			if tc.ordinary {
				put(near, "ordinary")
				count++
			}
			if tc.rollback {
				// A deferred constraint trigger aborts COMMIT after both tombstones
				// were stamped and the candidate observation keys assembled.
				_, err := f.pool.Exec(ctx, `CREATE FUNCTION conversations.fail_fixture_delete() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'fixture fails at commit'; END $$;
    CREATE CONSTRAINT TRIGGER fail_fixture_delete AFTER UPDATE ON conversations.memory DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
    WHEN (OLD.deleted_at IS NULL AND NEW.deleted_at IS NOT NULL) EXECUTE FUNCTION conversations.fail_fixture_delete()`)
				ck.NoError(err)
			}
			open := func(token, prefix string) *connect.ServerStreamForClient[pb.TreeChange] {
				t.Helper()
				stream, err := client.WatchTree(ctx, memoryBearer(token, &pb.WatchTreeRequest{Prefix: prefix}))
				ck.NoError(err)
				t.Cleanup(func() { _ = stream.Close() })
				_ = stream.ResponseHeader()
				return stream
			}
			human, child, childNarrow, childUnrelated := open(proxyUserToken, root), open(proxyChildToken, root), open(proxyChildToken, near), open(proxyChildToken, far)
			_, err := client.DeleteMemoryTree(ctx, memoryBearer(proxyUserToken, &pb.DeleteMemoryTreeRequest{Path: root, ExpectCount: &count}))
			if tc.rollback {
				ck.Eq(connect.CodeInternal, connect.CodeOf(err))
				for _, key := range []recall.MemoryKey{{Path: root + ".identity"}, {Path: near + ".ordinary"}} {
					_, err := client.GetMemory(ctx, memoryBearer(proxyUserToken, &pb.GetMemoryRequest{Path: key.Path}))
					ck.NoError(err, "commit failure left the row live")
				}
			} else {
				ck.NoError(err)
			}
			// Ordered ordinary puts are barriers: a wrongly queued delete must appear
			// before them. No sleeps or Receive-with-timeout for negative assertions.
			put(near, "barrier-"+tc.name)
			put(far, "barrier-"+tc.name)
			next := func(stream *connect.ServerStreamForClient[pb.TreeChange]) *pb.TreeChange {
				t.Helper()
				ck.True(stream.Receive(), "stream ended: %v", stream.Err())
				return stream.Msg()
			}
			wantHuman := map[string]string{}
			if tc.anchor && !tc.rollback {
				wantHuman["identity"] = root + ".identity"
			}
			if tc.ordinary && !tc.rollback {
				wantHuman["ordinary"] = near + ".ordinary"
			}
			for range len(wantHuman) {
				ch := next(human)
				ck.Eq("delete", ch.GetOp())
				ck.Eq("", ch.GetFirstLine())
				ck.Eq(wantHuman[recall.Leaf(ch.GetPath())], ch.GetPath())
				delete(wantHuman, recall.Leaf(ch.GetPath()))
			}
			if tc.ordinary && !tc.rollback {
				for _, stream := range []*connect.ServerStreamForClient[pb.TreeChange]{child, childNarrow} {
					ch := next(stream)
					ck.Eq("delete", ch.GetOp())
					ck.Eq(near+".ordinary", ch.GetPath())
					ck.Eq("ordinary", recall.Leaf(ch.GetPath()))
					ck.Eq("", ch.GetFirstLine())
				}
			}
			for _, stream := range []*connect.ServerStreamForClient[pb.TreeChange]{human, child, childNarrow, childUnrelated} {
				ch := next(stream)
				ck.Eq("put", ch.GetOp())
				ck.Eq("barrier-"+tc.name, recall.Leaf(ch.GetPath()))
			}
		})
	}
}

func TestProtectedMemoryRecallStatusCountsAllLiveRows(t *testing.T) {
	f := newForkFixture(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	startRecall(ctx, f.ctrl, f.pool, nil, nil, discardLogger())
	ck := assert.NewAborting(t)
	f.ctrl.st.Insert(&childstore.Session{ChildID: "c_child", OwnerUserID: f.owner, Kind: protocol.KindFundi})
	client, _ := ingressMemoryMount(t, f.ctrl, ingressMemoryAuth(f.ctrl, f.owner), nil)
	other := insertOwnerUser(t, f.pool, "other-status-owner", false)
	_, err := f.pool.Exec(ctx, `INSERT INTO conversations.memory(owner_user_id,path,body,deleted_at) VALUES
  ($1,'projects.demo.identity','anchor',NULL),
  ($1,'user.notes.ordinary','first',NULL),
  ($2,'user.notes.ordinary','second',NULL),
  ($2,'user.notes.tombstone','excluded',now())`, f.owner, other)
	ck.NoError(err)
	status := &pb.RecallStatusRequest{}
	human, err := client.RecallStatus(ctx, memoryBearer(proxyUserToken, status))
	ck.NoError(err)
	ck.Eq(int64(3), human.Msg.GetMemories())
	child, err := client.RecallStatus(ctx, memoryBearer(proxyChildToken, status))
	ck.Eq(connect.CodePermissionDenied, connect.CodeOf(err))
	ck.Nil(child)
	srv := connectapi.NewServer(nil)
	wireConnectMemory(srv, f.ctrl)
	sock := filepath.Join(shortTempDir(t), "s")
	ln, err := serveConnectUDS(ctx, srv, nil, newStreamRegistry(), nil, sock, nil)
	ck.NoError(err)
	defer ln.Close()
	uds := rafikiv1connect.NewControlClient(udsHTTPClient(sock), "http://connect.rafiki.invalid")
	local, err := uds.RecallStatus(ctx, connect.NewRequest(status))
	ck.NoError(err)
	ck.Eq(int64(3), local.Msg.GetMemories())
}

func TestProtectedMemoryMountedWriteTimeoutsAreRedacted(t *testing.T) {
	f := newForkFixture(t)
	ctx, cancel := context.WithTimeout(t.Context(), 35*time.Second)
	defer cancel()
	startRecall(ctx, f.ctrl, f.pool, nil, nil, discardLogger())
	ck := assert.NewAborting(t)
	client, _ := ingressMemoryMount(t, f.ctrl, ingressMemoryAuth(f.ctrl, f.owner), nil)
	put := func(name string) {
		t.Helper()
		_, err := client.PutMemory(ctx, memoryBearer(proxyUserToken, &pb.PutMemoryRequest{Path: "user.notes" + "." + name, Body: "before"}))
		ck.NoError(err)
	}
	appendBody := func(ctx context.Context, name string) error {
		_, err := client.AppendMemory(ctx, memoryBearer(proxyUserToken, &pb.AppendMemoryRequest{Path: "user.notes" + "." + name, Text: " after"}))
		return err
	}
	refuse := func(err error) {
		t.Helper()
		var wire *connect.Error
		ck.True(errors.As(err, &wire))
		ck.Eq(connect.CodeUnavailable, wire.Code())
		ck.Eq("guarded memory write timed out; retry explicitly", wire.Message())
		ck.Len(wire.Details(), 0)
	}
	put("row-lock")
	blocker, err := f.pool.Begin(ctx)
	ck.NoError(err)
	defer func() { _ = blocker.Rollback(context.Background()) }()
	_, err = blocker.Exec(ctx, `SELECT id FROM conversations.memory WHERE path='user.notes.row-lock' FOR UPDATE`)
	ck.NoError(err)
	done := make(chan error, 1)
	abortCtx, abort := context.WithCancel(ctx)
	defer abort()
	go func() { done <- appendBody(abortCtx, "row-lock") }()
	// Start cancellation only once the request demonstrably holds the owner
	// namespace and is blocked on the real row. Use the same barrier below for
	// the row timeout, not an assumed request start time.
	awaitBlocked := func() {
		t.Helper()
		for {
			var blocked bool
			ck.NoError(blocker.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_locks WHERE locktype='advisory' AND granted AND pg_backend_pid()=ANY(pg_blocking_pids(pid)))`).Scan(&blocked))
			if blocked {
				return
			}
			select {
			case err := <-done:
				t.Fatalf("write exited before contention: %v", err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case <-time.After(10 * time.Millisecond):
			}
		}
	}
	awaitBlocked()
	abort()
	ck.Eq(connect.CodeCanceled, connect.CodeOf(<-done))
	go func() { done <- appendBody(ctx, "row-lock") }()
	awaitBlocked()
	select {
	case err := <-done:
		refuse(err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	var body string
	ck.NoError(blocker.QueryRow(ctx, `SELECT body FROM conversations.memory WHERE path='user.notes.row-lock'`).Scan(&body))
	ck.Eq("before", body)
	put("statement-timeout") // unrelated same-owner write, blocker still holds the first row
	ck.NoError(blocker.Rollback(ctx))
	_, err = f.pool.Exec(ctx, `CREATE FUNCTION conversations.fixture_slow_memory() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_sleep(25); RETURN NEW; END $$;
  CREATE TRIGGER fixture_slow_memory BEFORE UPDATE OF body ON conversations.memory FOR EACH ROW WHEN (OLD.path='user.notes.statement-timeout') EXECUTE FUNCTION conversations.fixture_slow_memory()`)
	ck.NoError(err)
	// The server-side 15s timer, not the outer caller deadline, cancels this
	// actual guarded write and leaves the live row unchanged.
	refuse(appendBody(ctx, "statement-timeout"))
	ck.NoError(f.pool.QueryRow(ctx, `SELECT body FROM conversations.memory WHERE path='user.notes.statement-timeout'`).Scan(&body))
	ck.Eq("before", body)
	put("progress-after-statement-timeout")
}
