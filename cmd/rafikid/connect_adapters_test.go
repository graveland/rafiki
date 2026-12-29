// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"connectrpc.com/connect"

	"go.graveland.dev/rafiki/pkg/agentcli"
	"go.graveland.dev/rafiki/pkg/agentcli/local"
	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/connectapi"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/gen/rafiki/v1/rafikiv1connect"
	"go.graveland.dev/rafiki/pkg/insights"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/rpcreason"
	"go.graveland.dev/rafiki/pkg/server"

	"github.com/multigres/testkit/assert"
)

// capturingCoster records the selector it was handed.
type capturingCoster struct {
	sel  insights.SubtreeSelector
	rows []insights.ConversationCost
}

func (c *capturingCoster) UsageByConversation(context.Context, insights.SubtreeSelector) ([]insights.ConversationUsage, error) {
	return nil, nil
}

func (c *capturingCoster) PriceUsage([]insights.ConversationUsage) (float64, []string) {
	return 0, nil
}

func (c *capturingCoster) CostsByConversation(
	_ context.Context, sel insights.SubtreeSelector,
) ([]insights.ConversationCost, error) {
	c.sel = sel
	return c.rows, nil
}

// The two correlation routes are not interchangeable. A conversation is found
// by UUID for a fundi child (SessionID) and by external_ref for a proxy child,
// where the daemon sets X-Rafiki-Session to the CHILD id. Handing SessionID to
// both routes makes every proxy child match neither and roll up a non-nil
// zero, which then overwrites cost the rail accumulated from turn_end.
func TestCostsForCorrelatesExternalRefByChildID(t *testing.T) {
	cap := &capturingCoster{}
	c := &Controller{coster: cap}

	c.costsFor(context.Background(), []childstore.Snapshot{
		{ChildID: "c_fundi", SessionID: "11111111-1111-1111-1111-111111111111"},
		{ChildID: "c_proxy"},
	})

	if got, want := cap.sel.ConversationIDs, []string{"11111111-1111-1111-1111-111111111111"}; !slices.Equal(got, want) {
		t.Errorf("ConversationIDs = %v, want %v (the SESSION id)", got, want)
	}
	got, want := cap.sel.ExternalRefs, []string{"c_fundi", "c_proxy"}
	assert.NewCollecting(t).EqDiff(want, got, "ExternalRefs")
}

// One round trip for the whole list, not one per child.
func TestCostsForIssuesASingleRollup(t *testing.T) {
	ck := assert.NewCollecting(t)
	cap := &capturingCoster{rows: []insights.ConversationCost{
		{ConversationID: "22222222-2222-2222-2222-222222222222", Cost: 2.0},
		{ConversationID: "33333333-3333-3333-3333-333333333333", ExternalRef: "c_proxy", Cost: 5.0},
	}}
	c := &Controller{coster: cap}

	got := c.costsFor(context.Background(), []childstore.Snapshot{
		{ChildID: "c_fundi", SessionID: "22222222-2222-2222-2222-222222222222"},
		{ChildID: "c_proxy"},
		{ChildID: "c_idle", SessionID: "44444444-4444-4444-4444-444444444444"},
	})

	ck.Eq(2.0, got["c_fundi"], "c_fundi")
	ck.Eq(5.0, got["c_proxy"], "c_proxy")
	// Present and zero is a real answer -- the query ran and found no turns --
	// and is distinct from absent, which leaves CostUSD nil.
	if v, ok := got["c_idle"]; !ok || v != 0 {
		t.Errorf("c_idle = (%v, %v), want (0, true)", v, ok)
	}
}

// A child reachable by BOTH routes resolves to one conversation row and must
// be counted once.
func TestCostsForCountsOneConversationOnce(t *testing.T) {
	conv := "55555555-5555-5555-5555-555555555555"
	cap := &capturingCoster{rows: []insights.ConversationCost{
		{ConversationID: conv, ExternalRef: "c_both", Cost: 4.0},
	}}
	c := &Controller{coster: cap}

	got := c.costsFor(context.Background(), []childstore.Snapshot{{ChildID: "c_both", SessionID: conv}})
	assert.NewCollecting(t).Eq(4.0, got["c_both"], "c_both")
}

// A thread branch with no child of its own is a tool call the parent made --
// Claude Code's WebFetch summarizer and WebSearch driver fork a branch each and
// get no synthetic child, because they declare no client tools and so are not
// agents. Their spend must land on the parent: TOTAL is summed from child rows,
// so a branch nothing claims is money that silently leaves the report.
func TestCostsForRollsUnclaimedBranchesIntoTheParent(t *testing.T) {
	ck := assert.NewCollecting(t)
	cap := &capturingCoster{rows: []insights.ConversationCost{
		{ConversationID: "66666666-6666-6666-6666-666666666666",
			ExternalRef: "c_parent", Cost: 1.0},
		{ConversationID: "77777777-7777-7777-7777-777777777777",
			ExternalRef: "c_parent:aaaa", Cost: 0.25},
		{ConversationID: "88888888-8888-8888-8888-888888888888",
			ExternalRef: "c_parent:bbbb", Cost: 0.75},
	}}
	st := childstore.New()
	st.Insert(&childstore.Session{ChildID: "c_parent"})
	c := &Controller{coster: cap, st: st}

	// The prefix route is what reaches those branches at all; without it the
	// query never returns them and there is nothing to attribute.
	got := c.costsFor(context.Background(), []childstore.Snapshot{{ChildID: "c_parent"}})
	ck.Contains(cap.sel.ExternalRefPrefixes, "c_parent:", "ExternalRefPrefixes")
	ck.Eq(2.0, got["c_parent"], "c_parent")
}

// A branch a real subagent DOES claim is that subagent's spend, not the
// parent's -- otherwise every Task subagent's cost is reported twice, once on
// its own row and once folded into its parent's.
func TestCostsForLeavesAClaimedBranchOnItsOwnChild(t *testing.T) {
	ck := assert.NewCollecting(t)
	branch := "c_parent:cccc"
	cap := &capturingCoster{rows: []insights.ConversationCost{
		{ConversationID: "99999999-9999-9999-9999-999999999999",
			ExternalRef: "c_parent", Cost: 1.0},
		{ConversationID: "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa",
			ExternalRef: branch, Cost: 3.0},
	}}
	st := childstore.New()
	st.Insert(&childstore.Session{ChildID: "c_parent"})
	st.Insert(&childstore.Session{ChildID: branch, Native: true})
	c := &Controller{coster: cap, st: st}

	got := c.costsFor(context.Background(), []childstore.Snapshot{
		{ChildID: "c_parent"},
		{ChildID: branch},
	})
	ck.Eq(1.0, got["c_parent"], "c_parent")
	ck.Eq(3.0, got[branch], "%s = %v, want 3.0", branch, got[branch])
}

// Claimed-ness is a property of the CHILDSTORE, never of the snapshot slice:
// snaps is routinely status-filtered, and a real subagent filtered out of the
// list must not have its cost slide onto its parent as if it were a helper.
func TestCostsForChecksClaimsAgainstTheStoreNotTheFilteredList(t *testing.T) {
	branch := "c_parent:dddd"
	cap := &capturingCoster{rows: []insights.ConversationCost{
		{ConversationID: "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb",
			ExternalRef: branch, Cost: 3.0},
	}}
	st := childstore.New()
	st.Insert(&childstore.Session{ChildID: "c_parent"})
	st.Insert(&childstore.Session{ChildID: branch, Native: true})
	c := &Controller{coster: cap, st: st}

	// Only the parent is listed -- the subagent exists but was filtered out.
	got := c.costsFor(context.Background(), []childstore.Snapshot{{ChildID: "c_parent"}})
	assert.NewCollecting(t).Eq(0, got["c_parent"], "c_parent")
}

// No cost source means NOT KNOWN, which must leave CostUSD nil rather than
// reporting a zero the rail would then adopt.
func TestCostsForWithNoCosterIsAbsentNotZero(t *testing.T) {
	c := &Controller{}
	assert.NewCollecting(t).Nil(c.costsFor(context.Background(), []childstore.Snapshot{{ChildID: "c1"}}), "costsFor with no coster")
}

// ─── Conversation query adapters (Connect plane) ─────────────────────────────

// fakeInsightsBackend stands in for the agentcli.Backend the Controller's
// insights field holds. Only Search and Export are reachable: the embedded
// interface is nil, so an unexpected call panics rather than passing
// silently.
type fakeInsightsBackend struct {
	agentcli.Backend

	gotScope   insights.Scope
	gotExport  string
	transcript *insights.Transcript
	exportErr  error

	searchRows []insights.ConversationSummary
	searchErr  error

	gotName   string
	gotFilter insights.StatsFilter
	queryRows insights.QueryResult
	queryErr  error
}

func (f *fakeInsightsBackend) Search(_ context.Context, scope insights.Scope, _ insights.SearchFilter) ([]insights.ConversationSummary, error) {
	f.gotScope = scope
	return f.searchRows, f.searchErr
}

func (f *fakeInsightsBackend) Export(_ context.Context, scope insights.Scope, id string) (*insights.Transcript, error) {
	f.gotScope = scope
	f.gotExport = id
	return f.transcript, f.exportErr
}

func (f *fakeInsightsBackend) Query(_ context.Context, scope insights.Scope, name string, flt insights.StatsFilter) (insights.QueryResult, error) {
	f.gotScope = scope
	f.gotName = name
	f.gotFilter = flt
	return f.queryRows, f.queryErr
}

// TestConversationReadNotFoundClassifiesTheControllersNotFoundAnswer covers
// conversationReadNotFound directly. The ControllerError branch is the one
// that matters: translateInsightsErr folds the sentinel into a
// ControllerError that does not Unwrap, so the code comparison is what makes
// "a scope miss reads as not-found" hold at all.
func TestConversationReadNotFoundClassifiesTheControllersNotFoundAnswer(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{"controller not-found", &connectapi.ControllerError{
			Code: protocol.ErrNotFound, Message: "export: conversation x: insights: conversation not found",
		}, true},
		{"wrapped controller not-found", fmt.Errorf("load: %w",
			&connectapi.ControllerError{Code: protocol.ErrNotFound}), true},
		{"raw sentinel", insights.ErrNotFound, true},
		{"controller internal", &connectapi.ControllerError{
			Code: protocol.ErrInternal, Message: "boom",
		}, false},
		{"nil", nil, false},
		{"plain error", errors.New("boom"), false},
	}
	for _, tc := range cases {
		got := conversationReadNotFound(tc.err)
		assert.NewCollecting(t).Eq(tc.want, got, "%s: conversationReadNotFound(%v) = %v, want", tc.name, tc.err, got)
	}
}

// TestConversationExportAdapterFoldsNotFoundIntoOkFalse pins the full chain
// as ONE property: Controller.ConversationExport -> translateInsightsErr ->
// conversationReadNotFound -> ok=false, err=nil. A scope miss and a missing
// conversation must be indistinguishable all the way out of the adapter, and
// the caller's scope must actually have been threaded down to the backend.
func TestConversationExportAdapterFoldsNotFoundIntoOkFalse(t *testing.T) {
	ck := assert.NewCollecting(t)
	fb := &fakeInsightsBackend{exportErr: insights.ErrNotFound}
	a := connectConversations{c: &Controller{insights: fb}}

	ctx := server.WithIdentity(context.Background(),
		&server.Identity{UserID: "u1", Username: "brent", Via: server.ProvenanceUser})
	tr, ok, err := a.Export(ctx, "conv-1")
	ck.Require().False(ok || err != nil || tr.ConversationID != "" || len(tr.Turns) != 0, "Export not-found = (ok=%v, err=%v, tr=%+v), want (false, nil, zero)", ok, err, tr)
	ck.Eq(insights.ScopeOwner("u1"), fb.gotScope, "backend scope")
	ck.Eq("conv-1", fb.gotExport, "backend got conversation id")
}

// TestConversationSearchAdapterMapsNoAgentDB pins the ControllerError
// translation end to end, now routed through connectapi.ConnectErr instead of
// the retired controllerConnectError/controllerConnectCode: the backend's
// ErrNoPool is promoted by translateInsightsErr to a ControllerError carrying
// a curated, actionable message, which must reach the caller as Unavailable
// with that text -- Unavailable per connectapi's errCodeTable (ErrNoAgentDB),
// not FailedPrecondition (the retired mapper's own answer) and not Internal
// (the message is ours, not redacted).
func TestConversationSearchAdapterMapsNoAgentDB(t *testing.T) {
	ck := assert.NewCollecting(t)
	fb := &fakeInsightsBackend{searchErr: local.ErrNoPool}
	a := connectConversations{c: &Controller{insights: fb}}

	ctx := server.WithIdentity(context.Background(),
		&server.Identity{UserID: "u1", Via: server.ProvenanceUser})
	_, err := a.Search(ctx, connectapi.ConversationSearchFilter{})
	var ce *connect.Error
	ck.Require().False(!errors.As(err, &ce) || ce.Code() != connect.CodeUnavailable, "Search ErrNoPool err = %v, want CodeUnavailable", err)
	ck.StrContains(ce.Message(), "no agent database configured", "message")
	ck.Eq(protocol.ErrNoAgentDB, rpcreason.Reason(err), "rpcreason.Reason(err)")
}

// TestScopeForRefusesANonUserCredential covers the credential that CARRIES a
// UserID but is not a user: child-attributed identity, the case the design's
// §3 warns about -- it carries the owner's UserID (here "u1"), so a
// non-empty-UserID check would hand the agent its owner's whole corpus.
// The nil-identity case moved to TestScopeForNilIsScopeAll: nil is UDS local
// trust, not a refusal (see TestScopeForNilIsUnreachableOffTheUDS for the
// proof that nil cannot reach here off the UDS).
func TestScopeForRefusesANonUserCredential(t *testing.T) {
	ctx := server.WithIdentity(context.Background(),
		&server.Identity{UserID: "u1", Via: server.ProvenanceChildAttributed})
	_, err := scopeFor(ctx)
	assert.NewAborting(t).Eq(connect.CodePermissionDenied, connect.CodeOf(err), "scopeFor(child-attributed with owner UserID) err = %v, want", err)
}

// TestScopeForNilIsScopeAll pins the local-trust rule: a nil identity is the
// unix socket's local trust, the same inference the framed plane already
// makes, and must resolve every conversation (ScopeAll), not a refusal --
// without this a token-less local profile loses `rafiki conversations`.
func TestScopeForNilIsScopeAll(t *testing.T) {
	c := assert.NewCollecting(t)
	got, err := scopeFor(context.Background())
	c.Require().NoError(err, "scopeFor(nil identity) err")
	c.Eq(insights.ScopeAll(), got, "scopeFor(nil identity)")
}

// TestScopeForNilIsUnreachableOffTheUDS is the proof scopeFor's nil-is-local-
// trust rule depends on: a nil identity must never reach scopeFor on the
// proxy face (TLS/loopback), only on the local unix socket. It drives
// ConversationSearch -- a userOnly, scopeFor-backed verb -- through the exact
// route proxy.go mounts (proxyFaceConnectRoute: connectControlRoute behind
// tokenAuth.Middleware) with NO credential at all, and asserts the request is
// refused before any Control handler -- and so before scopeFor -- ever runs.
//
// tokenAuth.Middleware (pkg/server/usertoken.go) answers a missing
// Authorization/x-api-key/X-Rafiki-Token header with a plain HTTP 401 before
// calling next.ServeHTTP, so the Connect handler is never invoked; connect-go's
// httpToCode maps HTTP 401 to CodeUnauthenticated on the client's side. If the
// proxy face ever started admitting an unauthenticated request instead
// (downgrading it to a nil identity, the UDS's own trust shape), this test
// fails: scopeFor would then read that nil as local trust and grant it
// ScopeAll over every user's conversations from the network-reachable face.
func TestScopeForNilIsUnreachableOffTheUDS(t *testing.T) {
	client := proxyFaceConnectRoute(t)
	_, err := client.ConversationSearch(context.Background(),
		connect.NewRequest(&rafikiv1.ConversationSearchRequest{}))
	assert.NewAborting(t).Error(err, "ConversationSearch with no credential on the proxy face succeeded, want a refusal")
	switch code := connect.CodeOf(err); code {
	case connect.CodeUnauthenticated, connect.CodePermissionDenied:
	default:
		t.Fatalf("ConversationSearch with no credential err = %v (code %v), want Unauthenticated or PermissionDenied", err, code)
	}
}

// TestScopeForMapsAUserCredentialOntoItsOwnScope pins the positive path.
func TestScopeForMapsAUserCredentialOntoItsOwnScope(t *testing.T) {
	c := assert.NewCollecting(t)
	ctx := server.WithIdentity(context.Background(),
		&server.Identity{UserID: "u1", Username: "brent", Via: server.ProvenanceUser})
	got, err := scopeFor(ctx)
	c.Require().NoError(err, "scopeFor(user) err =")
	c.Eq(insights.ScopeOwner("u1"), got, "scopeFor(user u1)")
}

// TestScopeForMapsAnAdminOntoAll pins the admin path.
func TestScopeForMapsAnAdminOntoAll(t *testing.T) {
	c := assert.NewCollecting(t)
	ctx := server.WithIdentity(context.Background(),
		&server.Identity{UserID: "u1", Username: "brent", Via: server.ProvenanceUser, IsAdmin: true})
	got, err := scopeFor(ctx)
	c.Require().NoError(err, "scopeFor(admin) err =")
	c.Eq(insights.ScopeAll(), got, "scopeFor(admin)")
}

// TestConversationSearchHandlerPreservesTheRefusedCredentialCode drives a
// child-attributed identity through the real ConversationSearch handler with
// the production adapter wired: the returned error must still be
// permission_denied. This is the pass-through property the handler's
// queryError exists to keep -- before it, the blanket CodeInternal wrap
// turned every refusal into an internal error.
func TestConversationSearchHandlerPreservesTheRefusedCredentialCode(t *testing.T) {
	srv := connectapi.NewServer(nil)
	srv.SetConversationInsights(connectConversations{c: &Controller{insights: &fakeInsightsBackend{}}})

	ctx := server.WithIdentity(context.Background(),
		&server.Identity{UserID: "u1", Via: server.ProvenanceChildAttributed})
	_, err := srv.ConversationSearch(ctx,
		connect.NewRequest(&rafikiv1.ConversationSearchRequest{}))
	assert.NewAborting(t).Eq(connect.CodePermissionDenied, connect.CodeOf(err), "handler refused credential err = %v, want permission_denied (not re-wrapped internal)", err)
}

// TestConversationSearchOverUDSRefusesAChildAttributedCredential is the
// wire-level proof for the same property: the per-boot child secret plus
// X-Rafiki-Session resolves to a child-attributed identity, and the RPC that
// identity reaches must answer permission_denied on the wire, never
// internal.
func TestConversationSearchOverUDSRefusesAChildAttributedCredential(t *testing.T) {
	ck := assert.NewAborting(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	auth := server.NewUserTokenAuth(stubUserStore{}, "child-boot-secret", time.Minute)
	auth.SetChildOwnerLookup(func(childID string) (string, bool) {
		if childID == "c_child" {
			return "u1", true
		}
		return "", false
	})

	srv := connectapi.NewServer(nil)
	srv.SetConversationInsights(connectConversations{c: &Controller{insights: &fakeInsightsBackend{}}})

	// t.TempDir() embeds the test NAME, and this one is long enough to push
	// the socket path past the sun_path limit (macOS 104) -- hence a short
	// custom dir rather than the pattern the sibling UDS tests use.
	dir, err := os.MkdirTemp("", "cuds")
	ck.NoError(err, "MkdirTemp")
	defer os.RemoveAll(dir)
	sock := filepath.Join(dir, "s")
	ln, err := serveConnectUDS(ctx, srv, auth, newStreamRegistry(), nil, sock, nil)
	ck.NoError(err, "serveConnectUDS")
	defer ln.Close()

	client := rafikiv1connect.NewControlClient(udsHTTPClient(sock), "http://connect.rafiki.invalid")
	req := connect.NewRequest(&rafikiv1.ConversationSearchRequest{})
	req.Header().Set("Authorization", "Bearer child-boot-secret")
	req.Header().Set("X-Rafiki-Session", "c_child")
	if _, err := client.ConversationSearch(ctx, req); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("ConversationSearch over UDS with a child-attributed credential err = %v, want permission_denied", err)
	}
}

// TestConnectConversationsQueryMapsEntryTypes drives the full adapter: one
// StringEntry, one IntEntry and one FloatEntry must round-trip into the
// matching QueryRowValue fields, with the kind flags selecting the wire oneof
// further down. The scope must also be threaded down -- RunQuery derives it
// from ctx, never from the filter.
func TestConnectConversationsQueryMapsEntryTypes(t *testing.T) {
	ck := assert.NewCollecting(t)
	fb := &fakeInsightsBackend{queryRows: insights.QueryResult{
		Columns: []insights.Column{
			{Name: "tool", Kind: insights.ColString},
			{Name: "calls", Kind: insights.ColInt},
			{Name: "cost", Kind: insights.ColFloat, Format: "usd"},
		},
		Rows: [][]insights.Entry{{
			insights.StringEntry("bash"),
			insights.IntEntry(42),
			insights.FloatEntry(0.125),
		}},
	}}
	a := connectConversations{c: &Controller{insights: fb}}

	ctx := server.WithIdentity(context.Background(),
		&server.Identity{UserID: "u1", Username: "brent", Via: server.ProvenanceUser})
	got, err := a.RunQuery(ctx, "tools", connectapi.CatalogueFilter{Owner: "brent", Path: "proxy"})
	ck.Require().NoError(err, "RunQuery")
	ck.Eq(insights.ScopeOwner("u1"), fb.gotScope, "backend scope")
	ck.Eq("tools", fb.gotName, "backend got name")
	if fb.gotFilter.Owner != "brent" || fb.gotFilter.Path != insights.Path("proxy") {
		t.Errorf("backend filter = %+v, want owner=brent path=proxy", fb.gotFilter)
	}

	wantCols := []connectapi.QueryColumnMeta{
		{Name: "tool", Kind: "string"},
		{Name: "calls", Kind: "int"},
		{Name: "cost", Kind: "float", Format: "usd"},
	}
	ck.Require().Len(got.Columns, len(wantCols), "columns = %+v, want %+v", got.Columns, wantCols)
	for i, wc := range wantCols {
		ck.Eq(wc, got.Columns[i], "column[%d] = %+v, want", i, got.Columns[i])
	}
	ck.Require().False(len(got.Rows) != 1 || len(got.Rows[0]) != 3, "rows = %+v, want one row of three cells", got.Rows)
	cells := got.Rows[0]
	ck.Eq((connectapi.QueryRowValue{Str: "bash"}), cells[0], "cell[0]")
	ck.Eq((connectapi.QueryRowValue{Int: 42, IsInt: true}), cells[1], "cell[1]")
	ck.Eq((connectapi.QueryRowValue{Float: 0.125, IsFloat: true}), cells[2], "cell[2]")
}

// A child-attributed identity carries its owner's UserID, so scopeFor's
// refusal -- not a scope -- is what RunQuery must answer it.
func TestConnectConversationsQueryRequiresUserCredential(t *testing.T) {
	ck := assert.NewCollecting(t)
	fb := &fakeInsightsBackend{}
	a := connectConversations{c: &Controller{insights: fb}}

	ctx := server.WithIdentity(context.Background(),
		&server.Identity{UserID: "u1", Via: server.ProvenanceChildAttributed})
	got, err := a.RunQuery(ctx, "tools", connectapi.CatalogueFilter{})
	ck.Require().Eq(connect.CodePermissionDenied, connect.CodeOf(err), "RunQuery(child-attributed) err = %v, want", err)
	ck.False(got.Columns != nil || got.Rows != nil, "RunQuery refused returned a result %+v, want zero", got)
	if fb.gotName != "" || fb.gotScope != (insights.Scope{}) {
		t.Errorf("backend reached (name %q, scope %v), want untouched", fb.gotName, fb.gotScope)
	}
}

// The summary always carries max_children, including a zero: "may not spawn"
// is a real cap, and an unset field would be indistinguishable from it.
func TestChildSummaryCarriesMaxChildren(t *testing.T) {
	ck := assert.NewAborting(t)
	snap := childstore.Snapshot{ChildID: "c_1", Status: protocol.StatusIdle, MaxChildren: 0}

	cs := snapshotToSummary(snap, nil, nil)
	ck.Require().NotNil(cs.MaxChildren, "a zero cap must still be set")
	ck.Eq(0, *cs.MaxChildren, "MaxChildren")

	snap.MaxChildren = 3
	cs = snapshotToSummary(snap, nil, nil)
	ck.Require().NotNil(cs.MaxChildren, "MaxChildren must be set")
	ck.Eq(3, *cs.MaxChildren, "MaxChildren")
}

// TestChildSummaryCarriesProviderKeys pins that snapshotToSummary copies the
// child's provider key selection, keeping nil absent and an empty non-nil map
// present.
func TestChildSummaryCarriesProviderKeys(t *testing.T) {
	ck := assert.NewAborting(t)
	snap := childstore.Snapshot{ChildID: "c_1", Status: protocol.StatusIdle}
	cs := snapshotToSummary(snap, nil, nil)
	ck.Nil(cs.ProviderKeys, "a nil stored selection stays absent")

	snap.ProviderKeys = map[string]string{}
	cs = snapshotToSummary(snap, nil, nil)
	ck.Require().NotNil(cs.ProviderKeys, "a present empty selection stays present")
	ck.Len(cs.ProviderKeys, 0, "ProviderKeys")

	snap.ProviderKeys = map[string]string{"openrouter": "acme"}
	cs = snapshotToSummary(snap, nil, nil)
	ck.EqDeep(map[string]string{"openrouter": "acme"}, cs.ProviderKeys, "ProviderKeys")
}

// TestChildSummaryCarriesClaudeTools pins that snapshotToSummary copies the
// claude child's stored tool selection with its tri-state intact: nil stays
// absent, a non-nil empty slice stays present and empty (none), and a list
// carries its items.
func TestChildSummaryCarriesClaudeTools(t *testing.T) {
	ck := assert.NewAborting(t)
	snap := childstore.Snapshot{ChildID: "c_1", Status: protocol.StatusIdle}
	cs := snapshotToSummary(snap, nil, nil)
	ck.Nil(cs.ClaudeMCPServers, "a nil stored selection stays absent")
	ck.Nil(cs.ClaudeTools, "a nil stored selection stays absent")

	snap.ClaudeMCPServers = []string{}
	snap.ClaudeTools = []string{}
	cs = snapshotToSummary(snap, nil, nil)
	ck.Require().NotNil(cs.ClaudeMCPServers, "a present empty selection stays present")
	ck.Len(*cs.ClaudeMCPServers, 0, "ClaudeMCPServers")
	ck.Require().NotNil(cs.ClaudeTools, "a present empty selection stays present")
	ck.Len(*cs.ClaudeTools, 0, "ClaudeTools")

	snap.ClaudeMCPServers = []string{"linear", "docs/tool"}
	snap.ClaudeTools = []string{"Read"}
	cs = snapshotToSummary(snap, nil, nil)
	ck.EqDeep([]string{"linear", "docs/tool"}, *cs.ClaudeMCPServers, "ClaudeMCPServers")
	ck.EqDeep([]string{"Read"}, *cs.ClaudeTools, "ClaudeTools")
}

// TestClaudeToolsSpawnWireCarriesTheTriState pins the last hop of the
// claude_mcp_servers and claude_tools wire fields: the Connect handler's
// SpawnParams pointer is copied verbatim, so nil stays nil and a present empty
// set stays non-nil and empty.
func TestClaudeToolsSpawnWireCarriesTheTriState(t *testing.T) {
	ck := assert.NewCollecting(t)
	absent := buildProtocolSpawnRequest(connectapi.SpawnParams{Cwd: "/tmp"})
	ck.Nil(absent.ClaudeMCPServers, "an absent set must stay nil")
	ck.Nil(absent.ClaudeTools, "an absent set must stay nil")

	none := []string{}
	empty := buildProtocolSpawnRequest(connectapi.SpawnParams{Cwd: "/tmp", ClaudeMCPServers: &none, ClaudeTools: &none})
	ck.Require().NotNil(empty.ClaudeMCPServers, "a present empty set must stay non-nil")
	ck.Len(*empty.ClaudeMCPServers, 0, "ClaudeMCPServers")
	ck.Require().NotNil(empty.ClaudeTools, "a present empty set must stay non-nil")
	ck.Len(*empty.ClaudeTools, 0, "ClaudeTools")

	servers := []string{"all", "linear/tool"}
	tools := []string{"Read"}
	got := buildProtocolSpawnRequest(connectapi.SpawnParams{Cwd: "/tmp", ClaudeMCPServers: &servers, ClaudeTools: &tools})
	ck.Require().NotNil(got.ClaudeMCPServers, "a set must arrive non-nil")
	ck.EqDeep(servers, *got.ClaudeMCPServers, "claude_mcp_servers")
	ck.Require().NotNil(got.ClaudeTools, "a set must arrive non-nil")
	ck.EqDeep(tools, *got.ClaudeTools, "claude_tools")
}

// connectLifecycle routes by provenance: a per-child credential goes through
// SetChildBudget (direct child only, bounded by the caller's grant) with the
// whole change intact, and nil identity goes through the operator path, which
// reaches any depth.
func TestConnectLifecycleSetBudgetRoutesChange(t *testing.T) {
	ck := assert.NewAborting(t)
	ctx := context.Background()
	c := limitsFixture(t, 3, 3, 3) // c_d0 -> c_d1 -> c_d2
	_ = c.st.Update("c_d1", func(s *childstore.Session) {
		s.MaxCost = 10.00
		s.MaxChildren = 4
	})
	l := connectLifecycle{c: c}

	cost, children := 6.00, 2
	ck.NoError(l.SetBudget(childTokenCtx("c_d0"), "c_d1",
		protocol.BudgetChange{MaxCost: &cost, MaxChildren: &children}),
		"a child credential may change its own direct child")
	snap, _ := c.st.Get("c_d1")
	ck.Eq(6.00, snap.MaxCost, "the cost half of the change must reach the store")
	ck.Eq(2, snap.MaxChildren, "the children half of the change must reach the store")

	// Nil identity is the socket's operator: it reaches a grandchild, which
	// the child path would refuse, proving the route.
	grandchildren := 9
	ck.NoError(l.SetBudget(ctx, "c_d2", protocol.BudgetChange{MaxChildren: &grandchildren}),
		"nil identity must reach the operator path")
	snap, _ = c.st.Get("c_d2")
	ck.Eq(9, snap.MaxChildren, "c_d2.MaxChildren")
}

func TestConnectAdapterCarriesSpawnPins(t *testing.T) {
	c := assert.NewAborting(t)
	pins := []protocol.PinSpec{{Text: "first", Why: "reason"}, {MemoryPath: "user.rules", Why: "another reason"}}
	c.EqDeep(pins, buildProtocolSpawnRequest(connectapi.SpawnParams{Pins: pins}).Pins)
}
