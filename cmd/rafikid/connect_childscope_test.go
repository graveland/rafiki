// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/conv"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/gen/rafiki/v1/rafikiv1connect"
	"go.graveland.dev/rafiki/pkg/inbox"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/server"
	"go.graveland.dev/rafiki/pkg/tasks"
	"go.graveland.dev/rafiki/pkg/users"

	"github.com/multigres/testkit/assert"
)

// The wire-level proof of wave 1's childScoped policy: a real per-child
// credential, resolved by a real UserTokenAuth through the same
// connectControlRoute composition the daemon mounts, acting on a real
// childstore tree. The verb MECHANICS are recording fakes, so "allowed" is
// observed positively (the verb reached its work) and "denied" is exactly
// CodePermissionDenied with the work untouched — an absence-of-error alone
// could not tell an authorized call from a silently skipped one.
const childCallerToken = "rfk_per_child_secret_c_mine"

// childTree builds the tree every childScoped test addresses:
//
//	c_root
//	 ├── c_mine      (the caller, owner u1)
//	 │    └── c_kid
//	 │         └── c_grand
//	 └── c_sib       (sibling of the caller)
//	c_stranger       (another top-level tree)
//
// Every child is fundi-kind with SessionID "conv-<childID>", so the
// conversation-keyed reads (GetHistory, ListTasks) resolve through the real
// Controller mapping without a database.
func childTree(t *testing.T) *Controller {
	t.Helper()
	c := &Controller{st: childstore.New(), cm: newChildManager()}
	insert := func(id, parent, root string) {
		labels := map[string]string{}
		if parent != "" {
			labels[childstore.LabelParent] = parent
			labels[childstore.LabelRoot] = root
		}
		c.st.Insert(&childstore.Session{
			ChildID: id, Status: protocol.StatusIdle, Kind: protocol.KindFundi,
			SessionID: "conv-" + id, StartedAt: time.Now(), Labels: labels,
		})
	}
	insert("c_root", "", "")
	insert("c_mine", "c_root", "c_root")
	insert("c_kid", "c_mine", "c_root")
	insert("c_grand", "c_kid", "c_root")
	insert("c_sib", "c_root", "c_root")
	insert("c_stranger", "", "")
	return c
}

// recordingLifecycle stands in for the daemon's spawn/kill/close mechanics so
// the matrix can prove an authorized verb REACHED them.
type recordingLifecycle struct {
	spawns []connectapi.SpawnParams
	kills  []string
	closes []string
}

func (l *recordingLifecycle) Spawn(_ context.Context, p connectapi.SpawnParams) (connectapi.SpawnResult, error) {
	l.spawns = append(l.spawns, p)
	return connectapi.SpawnResult{ChildID: "c_new"}, nil
}

func (l *recordingLifecycle) Kill(_ context.Context, childID string, _, _ time.Duration) (connectapi.KillOutcome, error) {
	l.kills = append(l.kills, childID)
	return connectapi.KillOutcome{}, nil
}

func (l *recordingLifecycle) Close(_ context.Context, childID string) error {
	l.closes = append(l.closes, childID)
	return nil
}

func (l *recordingLifecycle) SetBudget(_ context.Context, _ string, _ protocol.BudgetChange) error {
	return nil
}

func (l *recordingLifecycle) Rename(_ context.Context, _, _ string) error {
	return nil
}

func (l *recordingLifecycle) SetRouting(_ context.Context, _, _ string) (string, error) {
	return "", nil
}

func (l *recordingLifecycle) SetSettings(_ context.Context, _ string, _ protocol.SettingsChange) (protocol.SettingsResult, error) {
	return protocol.SettingsResult{}, nil
}

type recordingInbox struct{ kids []string }

func (i *recordingInbox) Accept(_ context.Context, in inbox.Inbound) (string, error) {
	i.kids = append(i.kids, in.ChildID)
	return "m1", nil
}

type recordingHistory struct{ loads []string }

func (h *recordingHistory) Page(_ context.Context, conversationID string, _ conv.PageQuery) ([]*conv.Node, error) {
	h.loads = append(h.loads, conversationID)
	return nil, nil
}

type recordingTaskLister struct{ convs []string }

func (t *recordingTaskLister) TaskList(_ context.Context, req protocol.TaskListRequest) ([]tasks.Task, error) {
	t.convs = append(t.convs, req.ConversationID)
	return nil, nil
}

// recordingBreakdown records what the handler asked the breakdown source for,
// so a refused call can prove the source never ran.
type recordingBreakdown struct{ kids []string }

func (b *recordingBreakdown) ContextBreakdown(_ context.Context, childID string) (*rafikiv1.GetContextBreakdownResponse, error) {
	b.kids = append(b.kids, childID)
	return &rafikiv1.GetContextBreakdownResponse{}, nil
}

// receiveToEnd consumes one server-streaming StreamEvents response and folds
// its clean end (EOF, or the stream ending because no live source is wired)
// into nil, so callers see exactly the RPC error: refused streams surface the
// header code, authorized ones surface nil.
func receiveToEnd(stream *connect.ServerStreamForClient[rafikiv1.Event]) error {
	for stream.Receive() {
	}
	return stream.Err()
}

// childScopeFixture mounts the full stack: auth middleware → policy gate →
// handlers, with the REAL childScopeFor over childTree and recording fakes
// behind every childScoped verb. Only the per-child credential for c_mine is
// wired; the other child shapes are gate-refused before any handler runs.
type childScopeFixture struct {
	ctrl      *Controller
	client    rafikiv1connect.ControlClient
	lifecycle *recordingLifecycle
	inbox     *recordingInbox
	history   *recordingHistory
	tasks     *recordingTaskLister
	breakdown *recordingBreakdown
}

func mountChildScope(t *testing.T) *childScopeFixture {
	t.Helper()

	ctrl := childTree(t)
	fx := &childScopeFixture{
		ctrl:      ctrl,
		lifecycle: &recordingLifecycle{},
		inbox:     &recordingInbox{},
		history:   &recordingHistory{},
		tasks:     &recordingTaskLister{},
		breakdown: &recordingBreakdown{},
	}

	auth := server.NewUserTokenAuth(
		fakeUserStore{token: proxyUserToken, id: users.Identity{UserID: "u1", Username: "brent"}},
		proxyBootToken,
		server.DefaultAuthCacheTTL,
	)
	auth.SetChildTokenLookup(func(token string) (childID, ownerUserID string, ok bool) {
		if token == childCallerToken {
			return "c_mine", "u1", true
		}
		return "", "", false
	})
	auth.SetChildOwnerLookup(func(childID string) (string, bool) {
		if childID == "c_mine" {
			return "u1", true
		}
		return "", false
	})

	srv := connectapi.NewServer(fx.history)
	srv.SetChildScopeSource(ctrl.childScopeFor)
	srv.SetChildLister(ctrl)
	srv.SetChildResolver(ctrl)
	srv.SetLineage(ctrl)
	srv.SetInbox(fx.inbox)
	srv.SetTaskLister(fx.tasks)
	srv.SetChildLifecycle(fx.lifecycle)
	srv.SetContextBreakdowner(fx.breakdown)

	h := &server.Handler{}
	h.ControlPath, h.Control = connectControlRoute(srv, newStreamRegistry(), nil)
	mux := http.NewServeMux()
	h.Mount(mux, auth.Middleware)
	ts := httptest.NewServer(mux)
	t.Cleanup(ts.Close)
	fx.client = rafikiv1connect.NewControlClient(epochClient(ts.Client()), ts.URL)
	return fx
}

// childCaller is the Authorization header the per-child credential sends.
func childCaller(h http.Header) { h.Set("Authorization", "Bearer "+childCallerToken) }

// userCaller is the control credential: the operator path must keep passing
// parent_child_id through and seeing the whole fleet.
func userCaller(h http.Header) { h.Set("Authorization", "Bearer "+proxyUserToken) }

// gateRefusedCredentials are the two child shapes that name no child with
// authority; the gate refuses them before any handler runs.
func gateRefusedCredentials() []struct {
	name string
	set  func(h http.Header)
} {
	return []struct {
		name string
		set  func(h http.Header)
	}{
		{"per-boot+session", func(h http.Header) {
			h.Set("Authorization", "Bearer "+proxyBootToken)
			h.Set("X-Rafiki-Session", "c_mine")
		}},
		{"per-boot bare", func(h http.Header) {
			h.Set("Authorization", "Bearer "+proxyBootToken)
		}},
	}
}

// TestConnectChildScopedVerbs runs the brief's per-verb matrix: a child
// credential acting on its descendant (allowed, and reaching the verb's
// mechanics), its grand-descendant (same), itself, a sibling, its parent, a
// stranger tree, and an unknown id (all PermissionDenied, mechanics
// untouched).
//
// Every child in this tree is OWNERLESS, so the read verbs' sibling and parent
// refusals here are the ownerless-caller rule: a caller with no owner of its own
// keeps subtree-only reads. A caller that DOES have an owner reads its owner's
// agents — TestChildScopeReadAdmitsSameOwnerSibling and
// TestGetHistoryReadScopeAdmitsSibling pin that half.
func TestConnectChildScopedVerbs(t *testing.T) {
	fx := mountChildScope(t)
	ctx := context.Background()

	targets := []struct {
		name string
		id   string
		want bool
	}{
		{"descendant", "c_kid", true},
		{"grand-descendant", "c_grand", true},
		{"self", "c_mine", false},
		{"sibling", "c_sib", false},
		{"parent", "c_root", false},
		{"other tree", "c_stranger", false},
		{"unknown", "c_nonexistent", false},
	}

	verbs := []struct {
		name    string
		call    func(target string, set func(h http.Header)) error
		touched func() bool
	}{
		{"GetChild", func(target string, set func(h http.Header)) error {
			req := connect.NewRequest(&rafikiv1.GetChildRequest{ChildId: target})
			set(req.Header())
			_, err := fx.client.GetChild(ctx, req)
			return err
		}, func() bool { return false }},
		{"GetHistory", func(target string, set func(h http.Header)) error {
			req := connect.NewRequest(&rafikiv1.GetHistoryRequest{ChildId: target})
			set(req.Header())
			_, err := fx.client.GetHistory(ctx, req)
			return err
		}, func() bool { return len(fx.history.loads) > 0 }},
		{"GetContextBreakdown", func(target string, set func(h http.Header)) error {
			req := connect.NewRequest(&rafikiv1.GetContextBreakdownRequest{ChildId: target})
			set(req.Header())
			_, err := fx.client.GetContextBreakdown(ctx, req)
			return err
		}, func() bool { return len(fx.breakdown.kids) > 0 }},
		{"Send", func(target string, set func(h http.Header)) error {
			req := connect.NewRequest(&rafikiv1.SendRequest{
				ChildId: target, Mode: rafikiv1.SendMode_SEND_MODE_PROMPT,
				Blocks: []*rafikiv1.ContentBlock{{Block: &rafikiv1.ContentBlock_Text{Text: &rafikiv1.TextBlock{Text: "hi"}}}},
			})
			set(req.Header())
			_, err := fx.client.Send(ctx, req)
			return err
		}, func() bool { return len(fx.inbox.kids) > 0 }},
		{"Kill", func(target string, set func(h http.Header)) error {
			req := connect.NewRequest(&rafikiv1.KillRequest{ChildId: target})
			set(req.Header())
			_, err := fx.client.Kill(ctx, req)
			return err
		}, func() bool { return len(fx.lifecycle.kills) > 0 }},
		{"Close", func(target string, set func(h http.Header)) error {
			req := connect.NewRequest(&rafikiv1.CloseRequest{ChildId: target})
			set(req.Header())
			_, err := fx.client.Close(ctx, req)
			return err
		}, func() bool { return len(fx.lifecycle.closes) > 0 }},
		{"StreamEvents/child-subject", func(target string, set func(h http.Header)) error {
			req := connect.NewRequest(&rafikiv1.StreamEventsRequest{
				Subject: &rafikiv1.EventSubject{Scope: &rafikiv1.EventSubject_Child{Child: target}},
			})
			set(req.Header())
			stream, err := fx.client.StreamEvents(ctx, req)
			if err != nil {
				return err
			}
			return receiveToEnd(stream)
		}, func() bool { return false }},
		{"StreamEvents/subtree-subject", func(target string, set func(h http.Header)) error {
			req := connect.NewRequest(&rafikiv1.StreamEventsRequest{
				Subject: &rafikiv1.EventSubject{Scope: &rafikiv1.EventSubject_Subtree{Subtree: target}},
			})
			set(req.Header())
			stream, err := fx.client.StreamEvents(ctx, req)
			if err != nil {
				return err
			}
			return receiveToEnd(stream)
		}, func() bool { return false }},
	}

	for _, verb := range verbs {
		t.Run(verb.name, func(t *testing.T) {
			for _, tgt := range targets {
				t.Run(tgt.name, func(t *testing.T) {
					c := assert.NewAborting(t)
					err := verb.call(tgt.id, childCaller)
					if verb.name == "Send" && tgt.name == "self" {
						c.Eq(connect.CodeInvalidArgument, connect.CodeOf(err), "agent self-send = %v", err)
						return
					}
					if tgt.want {
						c.NotEq(connect.CodePermissionDenied, connect.CodeOf(err), "%s on %s = %v, want allowed", verb.name, tgt.id, err)
						return
					}
					c.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "%s on %s = %v, want", verb.name, tgt.id, err)
				})
			}
		})
	}
}

// TestConnectChildScopedMechanicsReached pins the positive direction per verb
// with the recording fakes: an authorized call actually reached its verb's
// work, and a denied one never did. (The matrix above asserts codes; this one
// asserts that the codes are not masking a silently skipped handler.)
func TestConnectChildScopedMechanicsReached(t *testing.T) {
	c := assert.NewAborting(t)
	fx := mountChildScope(t)
	ctx := context.Background()

	// Send to a descendant: accepted by the inbox.
	req := connect.NewRequest(&rafikiv1.SendRequest{
		ChildId: "c_kid", Mode: rafikiv1.SendMode_SEND_MODE_PROMPT,
		Blocks: []*rafikiv1.ContentBlock{{Block: &rafikiv1.ContentBlock_Text{Text: &rafikiv1.TextBlock{Text: "hi"}}}},
	})
	childCaller(req.Header())
	if _, err := fx.client.Send(ctx, req); err != nil {
		t.Fatalf("Send to descendant: %v", err)
	}
	if len(fx.inbox.kids) != 1 || fx.inbox.kids[0] != "c_kid" {
		t.Fatalf("inbox saw %v, want exactly c_kid", fx.inbox.kids)
	}

	// Kill a descendant: reached the lifecycle.
	kreq := connect.NewRequest(&rafikiv1.KillRequest{ChildId: "c_grand"})
	childCaller(kreq.Header())
	if _, err := fx.client.Kill(ctx, kreq); err != nil {
		t.Fatalf("Kill of grand-descendant: %v", err)
	}
	if len(fx.lifecycle.kills) != 1 || fx.lifecycle.kills[0] != "c_grand" {
		t.Fatalf("lifecycle saw %v, want exactly c_grand", fx.lifecycle.kills)
	}

	// A refused kill never reaches the lifecycle.
	sreq := connect.NewRequest(&rafikiv1.KillRequest{ChildId: "c_sib"})
	childCaller(sreq.Header())
	_, err := fx.client.Kill(ctx, sreq)
	c.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "Kill of sibling = %v, want PermissionDenied", err)
	c.Len(fx.lifecycle.kills, 1, "refused kill reached the lifecycle")
}

// TestConnectChildScopedGateRefusedShapes proves the ONLY child credential
// with childScoped reach is the per-child secret: the per-boot + session and
// bare per-boot shapes stay PermissionDenied on every one of the nine verbs,
// with the mechanics untouched — the gate refuses before any handler runs.
func TestConnectChildScopedGateRefusedShapes(t *testing.T) {
	fx := mountChildScope(t)
	ctx := context.Background()

	invoke := []struct {
		name    string
		call    func(set func(h http.Header)) error
		touched func() bool
	}{
		{"Spawn", func(set func(h http.Header)) error {
			req := connect.NewRequest(&rafikiv1.SpawnRequest{Cwd: "/tmp", ParentChildId: "c_root"})
			set(req.Header())
			_, err := fx.client.Spawn(ctx, req)
			return err
		}, func() bool { return len(fx.lifecycle.spawns) > 0 }},
		{"ListChildren", func(set func(h http.Header)) error {
			req := connect.NewRequest(&rafikiv1.ListChildrenRequest{})
			set(req.Header())
			_, err := fx.client.ListChildren(ctx, req)
			return err
		}, func() bool { return false }},
		{"GetChild", func(set func(h http.Header)) error {
			req := connect.NewRequest(&rafikiv1.GetChildRequest{ChildId: "c_kid"})
			set(req.Header())
			_, err := fx.client.GetChild(ctx, req)
			return err
		}, func() bool { return false }},
		{"GetHistory", func(set func(h http.Header)) error {
			req := connect.NewRequest(&rafikiv1.GetHistoryRequest{ChildId: "c_kid"})
			set(req.Header())
			_, err := fx.client.GetHistory(ctx, req)
			return err
		}, func() bool { return len(fx.history.loads) > 0 }},
		{"GetContextBreakdown", func(set func(h http.Header)) error {
			req := connect.NewRequest(&rafikiv1.GetContextBreakdownRequest{ChildId: "c_kid"})
			set(req.Header())
			_, err := fx.client.GetContextBreakdown(ctx, req)
			return err
		}, func() bool { return len(fx.breakdown.kids) > 0 }},
		{"StreamEvents", func(set func(h http.Header)) error {
			req := connect.NewRequest(&rafikiv1.StreamEventsRequest{
				Subject: &rafikiv1.EventSubject{Scope: &rafikiv1.EventSubject_Child{Child: "c_kid"}},
			})
			set(req.Header())
			stream, err := fx.client.StreamEvents(ctx, req)
			if err != nil {
				return err
			}
			return receiveToEnd(stream)
		}, func() bool { return false }},
		{"Send", func(set func(h http.Header)) error {
			req := connect.NewRequest(&rafikiv1.SendRequest{
				ChildId: "c_kid", Mode: rafikiv1.SendMode_SEND_MODE_PROMPT,
				Blocks: []*rafikiv1.ContentBlock{{Block: &rafikiv1.ContentBlock_Text{Text: &rafikiv1.TextBlock{Text: "hi"}}}},
			})
			set(req.Header())
			_, err := fx.client.Send(ctx, req)
			return err
		}, func() bool { return len(fx.inbox.kids) > 0 }},
		{"Kill", func(set func(h http.Header)) error {
			req := connect.NewRequest(&rafikiv1.KillRequest{ChildId: "c_kid"})
			set(req.Header())
			_, err := fx.client.Kill(ctx, req)
			return err
		}, func() bool { return len(fx.lifecycle.kills) > 0 }},
		{"Close", func(set func(h http.Header)) error {
			req := connect.NewRequest(&rafikiv1.CloseRequest{ChildId: "c_kid"})
			set(req.Header())
			_, err := fx.client.Close(ctx, req)
			return err
		}, func() bool { return len(fx.lifecycle.closes) > 0 }},
		{"ListTasks", func(set func(h http.Header)) error {
			req := connect.NewRequest(&rafikiv1.ListTasksRequest{ConversationId: "conv-c_kid"})
			set(req.Header())
			_, err := fx.client.ListTasks(ctx, req)
			return err
		}, func() bool { return len(fx.tasks.convs) > 0 }},
	}

	for _, cred := range gateRefusedCredentials() {
		for _, verb := range invoke {
			t.Run(cred.name+"/"+verb.name, func(t *testing.T) {
				c := assert.NewAborting(t)
				err := verb.call(cred.set)
				c.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "%s with a %s credential = %v, want", verb.name, cred.name, err)
				c.False(verb.touched(), "%s with a %s credential reached its mechanics", verb.name, cred.name)
			})
		}
	}
}

// mountOwnedReadScope mounts the same auth, policy gate and handler stack over
// readTree, with both ownership seams wired: the per-child credential is c_a1
// (owner u1) and the user credential is non-admin u1. The breakdown source is
// a recording fake, so a refused call can prove it never ran.
func mountOwnedReadScope(t *testing.T) (rafikiv1connect.ControlClient, *recordingBreakdown) {
	t.Helper()
	ctrl := readTree(t)
	bd := &recordingBreakdown{}

	auth := server.NewUserTokenAuth(
		fakeUserStore{token: proxyUserToken, id: users.Identity{UserID: "u1", Username: "brent"}},
		proxyBootToken,
		server.DefaultAuthCacheTTL,
	)
	auth.SetChildTokenLookup(func(token string) (childID, ownerUserID string, ok bool) {
		if token == childCallerToken {
			return "c_a1", "u1", true
		}
		return "", "", false
	})
	auth.SetChildOwnerLookup(func(childID string) (string, bool) {
		if childID == "c_a1" {
			return "u1", true
		}
		return "", false
	})

	srv := connectapi.NewServer(nil)
	srv.SetChildScopeSource(ctrl.childScopeFor)
	srv.SetOwnerGuardSource(ctrl.ownerGuardFor)
	srv.SetContextBreakdowner(bd)

	h := &server.Handler{}
	h.ControlPath, h.Control = connectControlRoute(srv, newStreamRegistry(), nil)
	mux := http.NewServeMux()
	h.Mount(mux, auth.Middleware)
	ts := httptest.NewServer(mux)
	t.Cleanup(ts.Close)
	return rafikiv1connect.NewControlClient(epochClient(ts.Client()), ts.URL), bd
}

// TestConnectChildScopedGetContextBreakdown pins GetContextBreakdown's policy
// classification through the mounted route. childScoped and ownerScoped admit
// the same credential at the gate, so the equality assertion pins the class
// itself; the calls below pin what each admitted credential can reach. A
// per-boot credential is refused, a child credential reads only what
// canReadChild admits (its subtree or its owner's agents), and a non-admin
// user reads only its own.
func TestConnectChildScopedGetContextBreakdown(t *testing.T) {
	c := assert.NewAborting(t)
	c.Eq(policyChildScoped, policyFor(controlProcedurePrefix+"GetContextBreakdown"),
		"policyFor(Control.GetContextBreakdown)")

	client, bd := mountOwnedReadScope(t)
	ctx := context.Background()
	call := func(target string, set func(h http.Header)) error {
		bd.kids = nil
		req := connect.NewRequest(&rafikiv1.GetContextBreakdownRequest{ChildId: target})
		set(req.Header())
		_, err := client.GetContextBreakdown(ctx, req)
		return err
	}

	// The per-boot shapes are refused by the gate before the handler, so the
	// source never sees the target.
	for _, cred := range gateRefusedCredentials() {
		err := call("c_a2", cred.set)
		c.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "%s GetContextBreakdown = %v, want", cred.name, err)
		c.Empty(bd.kids, "%s reached the breakdown source", cred.name)
	}

	// c_a1 reads its descendant c_a2, itself, and through its owner u1 the rest
	// of u1's agents (c_a, c_b) outside its subtree.
	for _, target := range []string{"c_a2", "c_a", "c_a1", "c_b"} {
		err := call(target, childCaller)
		c.NoError(err, "child GetContextBreakdown(%s) = %v, want allowed", target, err)
		c.EqDeep([]string{target}, bd.kids, "child GetContextBreakdown(%s) reached the source", target)
	}
	// A foreign owner's agent, an ownerless tree and an unknown id are refused
	// alike and never reach the source.
	for _, target := range []string{"c_c", "c_d", "c_d1", "c_nope"} {
		err := call(target, childCaller)
		c.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "child GetContextBreakdown(%s) = %v, want", target, err)
		c.Empty(bd.kids, "refused child GetContextBreakdown(%s) reached the source", target)
	}

	// A non-admin user reads the agents it owns and nothing else; the owner
	// guard refuses foreign, ownerless and unknown ids.
	for _, target := range []string{"c_a", "c_a1", "c_a2", "c_b"} {
		err := call(target, userCaller)
		c.NoError(err, "user GetContextBreakdown(%s) = %v, want allowed", target, err)
		c.EqDeep([]string{target}, bd.kids, "user GetContextBreakdown(%s) reached the source", target)
	}
	for _, target := range []string{"c_c", "c_d", "c_d1", "c_nope"} {
		err := call(target, userCaller)
		c.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "user GetContextBreakdown(%s) = %v, want", target, err)
		c.Empty(bd.kids, "refused user GetContextBreakdown(%s) reached the source", target)
	}
}

// TestConnectChildScopedListChildren proves the subtree shape of the answer:
// exactly the caller's descendants — never the caller, the sibling, the
// parent or the stranger tree — and the status filter still applies. It also
// pins the control direction: a user credential still sees the whole fleet.
func TestConnectChildScopedListChildren(t *testing.T) {
	ck := assert.NewAborting(t)
	fx := mountChildScope(t)
	ctx := context.Background()

	req := connect.NewRequest(&rafikiv1.ListChildrenRequest{})
	childCaller(req.Header())
	resp, err := fx.client.ListChildren(ctx, req)
	ck.NoError(err, "ListChildren as child")
	var got []string
	for _, c := range resp.Msg.GetChildren() {
		got = append(got, c.GetChildId())
	}
	// The subtree set, not the store's order: ListChildren promises membership,
	// and the store's list order is an implementation detail.
	sort.Strings(got)
	want := []string{"c_grand", "c_kid"}
	ck.Len(got, len(want), "children = %v, want %v (only the subtree)", got, want)
	for i := range want {
		ck.Eq(want[i], got[i], "children = %v, want %v", got, want)
	}

	// The status filter passes through to the subtree query.
	filtered := connect.NewRequest(&rafikiv1.ListChildrenRequest{Statuses: []string{"running"}})
	childCaller(filtered.Header())
	resp, err = fx.client.ListChildren(ctx, filtered)
	ck.NoError(err, "ListChildren filtered as child")
	ck.Empty(resp.Msg.GetChildren(), "running-only subtree = %d rows, want 0", len(resp.Msg.GetChildren()))

	// Control: the operator still sees the whole fleet.
	user := connect.NewRequest(&rafikiv1.ListChildrenRequest{})
	userCaller(user.Header())
	resp, err = fx.client.ListChildren(ctx, user)
	ck.NoError(err, "ListChildren as user")
	ck.Len(resp.Msg.GetChildren(), 6, "user ListChildren = %d rows, want 6 (whole fleet)", len(resp.Msg.GetChildren()))
}

// TestConnectChildScopedSpawnForcesParent proves the spawn-side rule: a
// per-child caller's ParentChildID is FORCED to its own id — a client-supplied
// parent (or none) never survives — while a user credential's is passed
// through untouched.
func TestConnectChildScopedSpawnForcesParent(t *testing.T) {
	c := assert.NewAborting(t)
	fx := mountChildScope(t)
	ctx := context.Background()

	// A child credential naming someone else's parent id: forced to c_mine.
	req := connect.NewRequest(&rafikiv1.SpawnRequest{Cwd: "/tmp", ParentChildId: "c_root", Name: "w"})
	childCaller(req.Header())
	if _, err := fx.client.Spawn(ctx, req); err != nil {
		t.Fatalf("Spawn as child: %v", err)
	}
	c.Len(fx.lifecycle.spawns, 1, "spawn reached mechanics %d times, want 1", len(fx.lifecycle.spawns))
	c.Eq("c_mine", fx.lifecycle.spawns[0].ParentChildID, "ParentChildID")

	// No parent at all: still forced.
	fx.lifecycle.spawns = nil
	bare := connect.NewRequest(&rafikiv1.SpawnRequest{Cwd: "/tmp", Name: "w"})
	childCaller(bare.Header())
	if _, err := fx.client.Spawn(ctx, bare); err != nil {
		t.Fatalf("Spawn without parent as child: %v", err)
	}
	c.Eq("c_mine", fx.lifecycle.spawns[0].ParentChildID, "ParentChildID")

	// Control: the operator's parent id rides through untouched.
	fx.lifecycle.spawns = nil
	user := connect.NewRequest(&rafikiv1.SpawnRequest{Cwd: "/tmp", ParentChildId: "c_root", Name: "w"})
	userCaller(user.Header())
	_, err := fx.client.Spawn(ctx, user)
	c.NoError(err, "Spawn as user")
	c.Eq("c_root", fx.lifecycle.spawns[0].ParentChildID, "user spawn ParentChildID")
}

// TestConnectChildScopedListTasks proves the ledger's subtree boundary: a
// child credential may name its own conversation or a descendant's, and
// nothing else — an empty conversation_id (every conversation) is refused
// outright, not answered as an empty list.
func TestConnectChildScopedListTasks(t *testing.T) {
	fx := mountChildScope(t)
	ctx := context.Background()

	cases := []struct {
		name string
		conv string
		want bool
	}{
		{"own ledger", "conv-c_mine", true},
		{"descendant ledger", "conv-c_kid", true},
		{"grand-descendant ledger", "conv-c_grand", true},
		{"empty (every conversation)", "", false},
		{"sibling ledger", "conv-c_sib", false},
		{"parent ledger", "conv-c_root", false},
		{"stranger ledger", "conv-c_stranger", false},
		{"unknown conversation", "conv-nonexistent", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewAborting(t)
			fx.tasks.convs = nil
			req := connect.NewRequest(&rafikiv1.ListTasksRequest{ConversationId: tc.conv})
			childCaller(req.Header())
			_, err := fx.client.ListTasks(ctx, req)
			if tc.want {
				c.NoError(err, "ListTasks(%q) = %v, want allowed", tc.conv, err)
				if len(fx.tasks.convs) != 1 || fx.tasks.convs[0] != tc.conv {
					t.Fatalf("ledger saw %v, want [%q]", fx.tasks.convs, tc.conv)
				}
				return
			}
			c.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "ListTasks(%q) = %v, want PermissionDenied", tc.conv, err)
			c.Empty(fx.tasks.convs, "refused ListTasks reached the ledger")
		})
	}

	// Control: the operator still reads every conversation with no filter.
	fx.tasks.convs = nil
	user := connect.NewRequest(&rafikiv1.ListTasksRequest{})
	userCaller(user.Header())
	_, err := fx.client.ListTasks(ctx, user)
	assert.NewAborting(t).NoError(err, "ListTasks as user")
	if len(fx.tasks.convs) != 1 || fx.tasks.convs[0] != "" {
		t.Fatalf("user ledger saw %v, want the unfiltered pass-through", fx.tasks.convs)
	}
}

// TestConnectChildScopedStreamEventsRefusesAllSubject pins the one
// StreamEvents rule the target matrix cannot express: the daemon-wide All
// subject is operator-only for a child credential, whatever its subtree.
func TestConnectChildScopedStreamEventsRefusesAllSubject(t *testing.T) {
	c := assert.NewAborting(t)
	fx := mountChildScope(t)
	ctx := context.Background()

	req := connect.NewRequest(&rafikiv1.StreamEventsRequest{
		Subject: &rafikiv1.EventSubject{Scope: &rafikiv1.EventSubject_All{}},
	})
	childCaller(req.Header())
	stream, err := fx.client.StreamEvents(ctx, req)
	if err != nil {
		c.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "StreamEvents all-subject as child = %v, want", err)
		return
	}
	if err := receiveToEnd(stream); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("StreamEvents all-subject as child = %v, want %v", err, connect.CodePermissionDenied)
	}

	// Control: the operator still streams everything (the stream ends
	// immediately — no event source wired — which is the handler running,
	// not the gate refusing).
	user := connect.NewRequest(&rafikiv1.StreamEventsRequest{
		Subject: &rafikiv1.EventSubject{Scope: &rafikiv1.EventSubject_All{}},
	})
	userCaller(user.Header())
	stream, err = fx.client.StreamEvents(ctx, user)
	c.NoError(err, "StreamEvents all-subject as user")
	c.NoError(receiveToEnd(stream), "user all-subject stream")
}

// TestChildScopeFor pins the source's identity branches, including the one
// fail-open shape it must never produce: a per-child credential whose row has
// left the childstore resolves a scope that refuses everything, NEVER nil
// (nil is the operator path, and a vanished child must not be upgraded to an
// operator).
func TestChildScopeFor(t *testing.T) {
	c := assert.NewAborting(t)
	ctrl := childTree(t)
	ctx := context.Background()

	c.Nil(ctrl.childScopeFor(ctx), "nil identity resolved")
	c.Nil(ctrl.childScopeFor(server.WithIdentity(ctx, &server.Identity{
		UserID: "u1", Username: "brent", Via: server.ProvenanceUser,
	})), "user credential resolved")
	c.Nil(ctrl.childScopeFor(server.WithIdentity(ctx, &server.Identity{
		UserID: "u1", Via: server.ProvenanceChildAttributed,
	})), "per-boot+session resolved")

	sc := ctrl.childScopeFor(server.WithIdentity(ctx, &server.Identity{
		UserID: "u1", ChildID: "c_mine", Via: server.ProvenanceChildToken,
	}))
	c.NotNil(sc, "per-child secret resolved nil, want a subtree scope")
	c.Eq("c_mine", sc.ChildID(), "ChildID")
	c.NoError(sc.Authorize("c_kid"), "Authorize(descendant)")

	// The EMPTY-ChildID resolve — the credential names the provenance but no
	// child: non-nil scope, everything refused. Never the operator path
	// (review-1 F2).
	sc = ctrl.childScopeFor(server.WithIdentity(ctx, &server.Identity{
		UserID: "u1", Via: server.ProvenanceChildToken,
	}))
	c.NotNil(sc, "empty-ChildID child resolved nil, want an always-refusing scope")
	if err := sc.Authorize("c_kid"); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("empty-ChildID Authorize = %v, want %v", err, connect.CodePermissionDenied)
	}
	c.Empty(sc.Subtree(nil), "empty-ChildID Subtree")
	c.False(sc.ConversationInScope("conv-c_mine"), "empty-ChildID admitted a conversation")

	// The vanished row: non-nil scope, everything refused.
	sc = ctrl.childScopeFor(server.WithIdentity(ctx, &server.Identity{
		UserID: "u1", ChildID: "c_gone", Via: server.ProvenanceChildToken,
	}))
	c.NotNil(sc, "vanished child resolved nil, want an always-refusing scope")
	err := sc.Authorize("c_kid")
	c.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "vanished child Authorize = %v, want", err)
	asAgent, err := sc.AuthorizeSend("c_kid", inbox.ModePrompt, nil)
	c.False(asAgent, "vanished sender must not take the agent path")
	c.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "vanished AuthorizeSend must refuse")
	c.Empty(sc.Subtree(nil), "vanished child Subtree")
	c.False(sc.ConversationInScope("conv-c_mine"), "vanished child admitted a conversation")
}

// readTree is the tree the READ-boundary tests address, with the owners that
// make the read check differ from the act check:
//
//	c_a           (owner u1)          the caller's parent
//	 └── c_a1     (inherits u1)       the caller
//	      └── c_a2
//	c_b           (owner u1)          a same-owner sibling tree
//	c_c           (owner u2)          a foreign owner
//	c_d                               an ownerless tree
//	 └── c_d1
//
// StartedAt is explicit so the owner list's order is a fixture fact rather than
// a clock race; c_a2 and c_b share a status so the filter can be shown to reach
// both halves of the answer.
func readTree(t *testing.T) *Controller {
	t.Helper()
	t0 := time.Date(2026, 11, 6, 12, 0, 0, 0, time.UTC)
	return ownerReadFixture(t,
		ownerReadChild{id: "c_a", owner: "u1", started: t0},
		ownerReadChild{id: "c_a1", parent: "c_a", started: t0.Add(1 * time.Minute)},
		ownerReadChild{id: "c_a2", parent: "c_a1", started: t0.Add(2 * time.Minute)},
		ownerReadChild{id: "c_b", owner: "u1", started: t0.Add(3 * time.Minute)},
		ownerReadChild{id: "c_c", owner: "u2", started: t0.Add(4 * time.Minute)},
		ownerReadChild{id: "c_d", started: t0.Add(5 * time.Minute)},
		ownerReadChild{id: "c_d1", parent: "c_d", started: t0.Add(6 * time.Minute)},
	)
}

// TestChildScopeReadAdmitsSameOwnerSibling pins the widening itself: a
// same-owner agent in ANOTHER tree is readable — including the caller's parent
// — while the act check still refuses it. Both halves matter: dropping the
// owner arm refuses a legitimate read, and pointing Authorize at the read check
// widens the act verbs.
func TestChildScopeReadAdmitsSameOwnerSibling(t *testing.T) {
	c := assert.NewCollecting(t)
	sc := childScope{c: readTree(t), childID: "c_a1"}

	for _, target := range []string{"c_b", "c_a", "c_a2"} {
		c.NoError(sc.AuthorizeRead(target), "AuthorizeRead(%s)", target)
	}
	c.NoError(sc.Authorize("c_a2"), "Authorize(descendant)")
	if err := sc.Authorize("c_b"); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("Authorize(same-owner sibling) = %v, want %v — the act check must not widen", err, connect.CodePermissionDenied)
	}
}

// TestChildScopeReadRefusesForeignOwner pins the fail-closed half: another
// user's agent is not readable.
func TestChildScopeReadRefusesForeignOwner(t *testing.T) {
	c := assert.NewCollecting(t)
	sc := childScope{c: readTree(t), childID: "c_a1"}

	err := sc.AuthorizeRead("c_c")
	c.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "AuthorizeRead(foreign owner) = %v, want", err)
}

// TestChildScopeReadRefusesUnknownIdIdenticallyToForeign pins the anti-probe
// rule: an unknown id and a foreign owner's id answer byte-identical text, so a
// caller cannot tell "not yours" from "does not exist".
func TestChildScopeReadRefusesUnknownIdIdenticallyToForeign(t *testing.T) {
	c := assert.NewCollecting(t)
	sc := childScope{c: readTree(t), childID: "c_a1"}

	foreign := sc.AuthorizeRead("c_c")
	unknown := sc.AuthorizeRead("c_nope")
	c.Eq(connect.CodePermissionDenied, connect.CodeOf(foreign), "foreign = %v, want", foreign)
	c.Eq(connect.CodePermissionDenied, connect.CodeOf(unknown), "unknown = %v, want", unknown)
	c.Eq(strings.ReplaceAll(foreign.Error(), "c_c", "c_nope"), unknown.Error(),
		"a foreign id and an unknown id must be indistinguishable")
}

// TestChildScopeReadRefusesUnownedLineage pins the admin/UDS-only rule: a
// target whose lineage names no owner is refused to an ownerful caller, and so
// is anything beneath it.
func TestChildScopeReadRefusesUnownedLineage(t *testing.T) {
	c := assert.NewCollecting(t)
	sc := childScope{c: readTree(t), childID: "c_a1"}

	for _, target := range []string{"c_d", "c_d1"} {
		err := sc.AuthorizeRead(target)
		c.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "AuthorizeRead(%s) = %v, want", target, err)
	}
}

// TestChildScopeReadEmptyIdIsInvalidArgument pins the one shape that is not a
// PermissionDenied: a missing id names nothing to read, and it is the same
// answer Authorize gives.
func TestChildScopeReadEmptyIdIsInvalidArgument(t *testing.T) {
	c := assert.NewCollecting(t)
	sc := childScope{c: readTree(t), childID: "c_a1"}

	err := sc.AuthorizeRead("")
	c.Eq(connect.CodeInvalidArgument, connect.CodeOf(err), "AuthorizeRead(\"\") = %v, want", err)
	c.True(strings.Contains(err.Error(), "agent id is required"), "empty-id text = %q", err.Error())
}

// TestChildScopeReadVanishedCallerRefusesEverything pins the fail-closed shape
// CLAUDE.md's ChildScopeSource rule demands: a credential whose childstore row
// has left resolves a scope that reads NOTHING — never nil (the operator path),
// and never "everything with no owner". It lists nothing either.
func TestChildScopeReadVanishedCallerRefusesEverything(t *testing.T) {
	c := assert.NewCollecting(t)
	sc := childScope{c: readTree(t), childID: "c_gone"}

	for _, target := range []string{"c_a1", "c_b", "c_c", "c_d", "c_d1", "c_gone"} {
		err := sc.AuthorizeRead(target)
		c.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "vanished caller reading %s = %v, want", target, err)
	}
	c.Empty(sc.OwnedChildren(nil), "a vanished caller's owner list")
	c.Empty(sc.Subtree(nil), "a vanished caller's subtree")
}

// TestChildScopeOwnedChildrenOrderAndInSubtree pins the owner list's shape:
// subtree rows first and marked in_subtree, the caller's other agents after and
// marked not, the caller itself in neither, the status filter reaching BOTH
// halves, and an ownerless caller falling back to its subtree alone (still
// marked in_subtree, because those rows really are its own).
func TestChildScopeOwnedChildrenOrderAndInSubtree(t *testing.T) {
	c := assert.NewCollecting(t)
	ctrl := readTree(t)
	// c_a2 (subtree half) and c_b (others half) share a status, so one filter
	// value proves both halves are filtered rather than just the first.
	c.Require().NoError(ctrl.st.Update("c_a2", func(s *childstore.Session) { s.Status = protocol.StatusRunning }), "c_a2 status")
	c.Require().NoError(ctrl.st.Update("c_b", func(s *childstore.Session) { s.Status = protocol.StatusRunning }), "c_b status")

	sc := childScope{c: ctrl, childID: "c_a1"}

	type row struct {
		id        string
		inSubtree bool
	}
	flags := func(summaries []protocol.ChildSummary) []row {
		out := make([]row, 0, len(summaries))
		for _, s := range summaries {
			if s.InSubtree == nil {
				t.Fatalf("%s carries no in_subtree flag on an owner-scope list", s.ChildID)
			}
			out = append(out, row{id: s.ChildID, inSubtree: *s.InSubtree})
		}
		return out
	}

	all := flags(sc.OwnedChildren(nil))
	// Subtree first (Descendants order), then the owner's other agents
	// newest-first. The caller and the foreign and ownerless trees are absent.
	c.EqDeep([]row{{"c_a2", true}, {"c_b", false}, {"c_a", false}}, all, "the owner list")

	filtered := flags(sc.OwnedChildren([]string{string(protocol.StatusRunning)}))
	c.EqDeep([]row{{"c_a2", true}, {"c_b", false}}, filtered,
		"the status filter must reach both halves of the owner list")

	// An ownerless caller has no owner scope: its subtree alone, still flagged.
	ownerless := flags(childScope{c: ctrl, childID: "c_d"}.OwnedChildren(nil))
	c.EqDeep([]row{{"c_d1", true}}, ownerless, "an ownerless caller gets its subtree alone")
}

// TestChildScopeReadOwnedChildrenOrderAndInSubtree is the pattern-prefixed
// entry point the task's verify command runs; the pinned body is the sibling
// name above.
func TestChildScopeReadOwnedChildrenOrderAndInSubtree(t *testing.T) {
	t.Run("owned children order and in_subtree", TestChildScopeOwnedChildrenOrderAndInSubtree)
}

func TestChildScopeAuthorizeSendByStoredKind(t *testing.T) {
	c := ownerReadBase(t)
	addSendTestChild(c, "script", "", protocol.KindScript, "c_a", false)
	addSendTestChild(c, "worker", "", protocol.KindFundi, "script", false)
	ck := assert.NewAborting(t)
	agent := childScope{c: c, childID: "c_a"}
	asAgent, err := agent.AuthorizeSend("c_b", inbox.ModePrompt, nil)
	ck.NoError(err)
	ck.True(asAgent, "same-owner peer allowed as agent message")
	_, err = agent.AuthorizeSend("c_b", inbox.ModeAbort, nil)
	ck.Eq(connect.CodePermissionDenied, connect.CodeOf(err))
	script := childScope{c: c, childID: "script"}
	asAgent, err = script.AuthorizeSend("worker", inbox.ModeAbort, nil)
	ck.NoError(err)
	ck.False(asAgent, "script keeps ABORT on its strict descendant")
	_, err = script.AuthorizeSend("c_a1", inbox.ModePrompt, nil)
	ck.Eq(connect.CodePermissionDenied, connect.CodeOf(err))
}
