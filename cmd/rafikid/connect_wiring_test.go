// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"connectrpc.com/connect"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/execpool"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/gen/rafiki/v1/rafikiv1connect"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/server"
	"go.graveland.dev/rafiki/pkg/tagsdb"

	"github.com/multigres/testkit/assert"
)

// TestControllerSatisfiesConnectSeams is a compile-time assertion with a
// runtime home: if a seam's signature drifts, this file stops compiling, which
// is the whole point. It is cheap and it is the only thing standing between a
// renamed method and a daemon that silently never wires its control plane.
func TestControllerSatisfiesConnectSeams(t *testing.T) {
	var _ connectapi.ChildLister = (*Controller)(nil)
	var _ connectapi.RecallDeleteReviewer = connectRecall{}
	var _ connectapi.RecallManager = connectRecall{}
	var _ connectapi.ChildLifecycle = connectLifecycle{}
	// DescendantLister is NOT part of ChildLifecycle: the cascade asserts it
	// off the lifecycle at runtime, so the compiler stays silent if the
	// adapter loses the method and every include_descendants request answers
	// "unimplemented". This line is the pin.
	var _ connectapi.DescendantLister = connectLifecycle{}
	// Same reasoning for the exited-descendant close: ClosableDescendantLister
	// is asserted off the lifecycle at runtime.
	var _ connectapi.ClosableDescendantLister = connectLifecycle{}
	// And for the check a close of a protected target makes before it touches
	// any descendant.
	var _ connectapi.CloseProtector = connectLifecycle{}
	var _ connectapi.ConversationResolver = (*Controller)(nil)
	// The sandbox adapters are wired as connectSandbox, not *Controller — the
	// compiler stays silent if the adapter drops a method, so this line is the
	// pin that every sandbox RPC stays reachable.
	var _ connectapi.SandboxManager = connectSandbox{}
	// *pathSyncer IS the PathSyncer wired onto the Connect server (it needs no
	// convert-and-delegate adapter), so this line is the pin that the type
	// wirePathSync hands to SetPathSyncer keeps satisfying the interface.
	var _ connectapi.PathSyncer = (*pathSyncer)(nil)
	// The provider-login backend is wired as *providerCreds itself (its method
	// names match the seam, so main.go needs no adapter). A rename there would
	// otherwise silently leave every login RPC answering "not yet wired".
	var _ connectapi.ProviderLoginBackend = (*providerCreds)(nil)
	// And the MCP OAuth backend: *mcpOAuth is wired as itself (its method names
	// match the seam), so a rename there would silently leave every MCP login
	// verb answering "not yet wired".
	var _ connectapi.McpLoginBackend = (*mcpOAuth)(nil)
}

// stubChildStore is a no-op childstore.ChildStore; stubLineageStore embeds it
// and adds Lineage, so a test can hand wireLineageSource one store of each
// kind and see the type assertion decide.
type stubChildStore struct{}

func (stubChildStore) Upsert(context.Context, childstore.ChildRecord) error   { return nil }
func (stubChildStore) Delete(context.Context, string) error                   { return nil }
func (stubChildStore) List(context.Context) ([]childstore.ChildRecord, error) { return nil, nil }
func (stubChildStore) AdoptOwnership(context.Context, string, string) error   { return nil }

// IsClosed answers "not closed": a stub store holds no rows, so no id it is asked
// about can carry a tombstone.
func (stubChildStore) IsClosed(context.Context, string) (bool, error) { return false, nil }

func (stubChildStore) NameHolder(context.Context, string, string, string) (string, string, bool, error) {
	return "", "", false, nil
}

type stubLineageStore struct{ stubChildStore }

func (stubLineageStore) Lineage(context.Context, string) ([]childstore.LineageRow, error) {
	return nil, nil
}

// TestControllerWiresLineageSourceFromChildStore pins the production wiring
// path: NewController calls wireLineageSource with its Postgres child store,
// which is what gives subtree spend and a child credential's conversation scope
// a view of closed children. The Controller's children field is the narrower
// childstore.ChildStore, which does NOT include Lineage — so the compiler stays
// silent if the wired store stops implementing LineageSource, and this runtime
// pin is the only thing that catches it (same reasoning as the DescendantLister
// line above).
func TestControllerWiresLineageSourceFromChildStore(t *testing.T) {
	c := assert.NewAborting(t)

	wired := &Controller{}
	wireLineageSource(wired, stubLineageStore{})
	c.True(wired.lineage != nil, "a store implementing childstore.LineageSource must be wired as the lineage source")

	// A store that is only a ChildStore leaves the field nil. That is a wiring
	// fault, not a degradation: every lineage read is then an error, so a budget
	// fails closed rather than pricing a subtree it cannot see.
	barren := &Controller{}
	wireLineageSource(barren, stubChildStore{})
	c.True(barren.lineage == nil, "a store without Lineage must leave the source nil")
	_, err := barren.subtreeSelector(context.Background(), "c_any")
	c.Error(err, "no lineage source must fail the read, not return an empty selector")

	// SetLineageSource refuses nil, the discipline the other Set* setters apply.
	refused := &Controller{}
	refused.SetLineageSource(nil)
	c.True(refused.lineage == nil, "SetLineageSource must refuse a nil interface")
}

// buildProtocolSpawnRequest must carry every Connect-plane param onto the
// framed request Controller.Spawn applies — preset included, since the daemon
// resolves it first. An unmapped field is a silent drop on the cockpit's
// spawn path. HomeExecutor is deliberately a DIFFERENT label from ExecutorRef,
// so a mapping that copied the ref into both fields could not pass.
func TestBuildProtocolSpawnRequestCarriesFieldsThrough(t *testing.T) {
	c := assert.NewCollecting(t)
	depth, children := 2, 3
	cost := 1.5
	got := buildProtocolSpawnRequest(connectapi.SpawnParams{
		Cwd: "/work", Name: "scout", Model: "claude-opus-5", Kind: "fundi",
		Preset: "reviewer", ParentChildID: "c_0",
		ExecutorSelector: "kind=native", ExecutorRef: "greyshift",
		HomeExecutor:   "blueshift",
		WorkspaceTools: "rafiki",
		Labels:         map[string]string{"team": "a"},
		ProviderKeys:   map[string]string{"openrouter": "acme"},
		MaxDepth:       &depth,
		MaxCost:        &cost,
		MaxChildren:    &children,
	})
	c.Eq("reviewer", got.Preset, "Preset")
	c.False(got.Kind != "fundi" || got.Model != "claude-opus-5" || got.Name != "scout", "identity fields wrong: %+v", got)
	c.False(got.ParentChildID != "c_0" || got.ExecutorRef != "greyshift", "lineage/executor wrong: %+v", got)
	c.Eq("blueshift", got.HomeExecutor, "home_executor did not reach the framed request: %+v", got)
	c.Eq("rafiki", got.WorkspaceTools, "workspace_tools did not reach the framed request: %+v", got)
	c.Eq("a", got.Labels["team"], "labels wrong: %+v", got.Labels)
	c.EqDeep(map[string]string{"openrouter": "acme"}, got.ProviderKeys, "provider_keys did not reach the framed request: %+v", got.ProviderKeys)
	c.False(got.MaxDepth == nil || *got.MaxDepth != 2 || got.MaxCost == nil || *got.MaxCost != 1.5 || got.MaxChildren == nil || *got.MaxChildren != 3, "budgets wrong: %+v", got)

	for _, tc := range []struct {
		name   string
		keys   map[string]string
		setKey bool
	}{
		{"absent provider_keys", nil, false},
		{"present empty provider_keys", map[string]string{}, true},
		{"present provider_keys", map[string]string{"anthropic": "work"}, true},
	} {
		got := buildProtocolSpawnRequest(connectapi.SpawnParams{Cwd: "/work", ProviderKeys: tc.keys})
		if !tc.setKey {
			c.Nil(got.ProviderKeys, "%s must stay nil", tc.name)
			continue
		}
		c.Require().NotNil(got.ProviderKeys, "%s must stay non-nil", tc.name)
		c.EqDeep(tc.keys, got.ProviderKeys, "%s", tc.name)
	}
}

// TestConnectLifecycleForwardsDescendantIDs runs the seam above at runtime:
// the compile-time line proves the adapter HAS DescendantIDs, this proves it
// forwards to the Controller's list rather than answering empty. A parent and
// one non-native subagent are enough to see the forwarding.
func TestConnectLifecycleForwardsDescendantIDs(t *testing.T) {
	c := assert.NewAborting(t)
	st := childstore.New()
	now := time.Now()
	st.Insert(&childstore.Session{
		ChildID: "a", Status: protocol.StatusIdle, StartedAt: now, Labels: map[string]string{},
	})
	st.Insert(&childstore.Session{
		ChildID: "b", Status: protocol.StatusIdle, StartedAt: now,
		Labels: map[string]string{childstore.LabelParent: "a", childstore.LabelRoot: "a"},
	})

	lc := connectLifecycle{c: &Controller{st: st}}
	c.EqDeep([]string{"b"}, lc.DescendantIDs("a"), "adapter forwards to the Controller's descendants")
}

// TestConnectLifecycleForwardsClosableDescendantIDs is the runtime half of the
// ClosableDescendantLister pin: an exited child is closable, so a forwarder
// answering empty would show here.
func TestConnectLifecycleForwardsClosableDescendantIDs(t *testing.T) {
	c := assert.NewAborting(t)
	st := childstore.New()
	now := time.Now()
	st.Insert(&childstore.Session{
		ChildID: "a", Status: protocol.StatusIdle, StartedAt: now, Labels: map[string]string{},
	})
	st.Insert(&childstore.Session{
		ChildID: "b", Status: protocol.StatusExited, StartedAt: now,
		Labels: map[string]string{childstore.LabelParent: "a", childstore.LabelRoot: "a"},
	})

	lc := connectLifecycle{c: &Controller{st: st}}
	c.EqDeep([]string{"b"}, lc.ClosableDescendantIDs("a"), "adapter forwards to the Controller's closable descendants")
}

// mountPathSyncRoute stands up the Connect Control route the way the UDS
// mount does: through connectControlRoute, with no auth wrapper, so the
// connection carries the unix socket's nil-identity local trust — which the
// policy gate admits on a childScoped verb like SyncPath. It returns a client
// pointed at the mounted stack, so nothing here can drift from the route the
// daemon actually serves.
func mountPathSyncRoute(t *testing.T, srv *connectapi.Server) rafikiv1connect.ControlClient {
	t.Helper()
	h := &server.Handler{}
	h.ControlPath, h.Control = connectControlRoute(srv, newStreamRegistry(), nil)
	mux := http.NewServeMux()
	h.Mount(mux, nil) // nil wrap is pass-through (pkg/server/handler.go)
	ts := httptest.NewServer(mux)
	t.Cleanup(ts.Close)
	return rafikiv1connect.NewControlClient(epochClient(ts.Client()), ts.URL)
}

// TestPathSyncerWiredOnTheConnectRoute drives SyncPath through the real route
// with a wired syncer and an INVALID request. A wired syncer validates the
// endpoints first and refuses the caller with InvalidArgument; the assertion
// fails either way it is broken — an unwired route answers Unavailable, and a
// wired route that swallowed the validation would answer something else.
func TestPathSyncerWiredOnTheConnectRoute(t *testing.T) {
	c := assert.NewAborting(t)
	srv := connectapi.NewServer(nil)
	srv.SetPathSyncer(newPathSyncer(&Controller{}, newTreeSyncPool(nil, nil)))
	client := mountPathSyncRoute(t, srv)

	// An empty src.executor is refused by validateSyncEndpoint before the pool
	// is ever consulted, so the fake pool needs no executors.
	_, err := client.SyncPath(context.Background(), connect.NewRequest(&rafikiv1.SyncPathRequest{
		Src: &rafikiv1.SyncEndpoint{Path: "/src"},
		Dst: &rafikiv1.SyncEndpoint{Executor: "e1", Path: "/dst"},
	}))
	c.Eq(connect.CodeInvalidArgument, connect.CodeOf(err),
		"a wired syncer answers the invalid request with InvalidArgument, never Unavailable")
}

// TestPathSyncerNotWiredWithoutExecutorPool pins the daemon's pool-less
// posture at the wiring seam: wirePathSync with a nil pool (here a typed-nil
// *execpool.Pool, the exact shape that would be a non-nil interface if the
// check happened after construction) must leave ctrl.syncer() nil and the
// route Unavailable.
func TestPathSyncerNotWiredWithoutExecutorPool(t *testing.T) {
	c := assert.NewAborting(t)
	ctrl := &Controller{}
	srv := connectapi.NewServer(nil)

	var noPool *execpool.Pool
	wirePathSync(ctrl, noPool, srv)
	c.True(ctrl.syncer() == nil, "a typed-nil executor pool must not install a syncer")

	client := mountPathSyncRoute(t, srv)
	_, err := client.SyncPath(context.Background(), connect.NewRequest(&rafikiv1.SyncPathRequest{}))
	c.Eq(connect.CodeUnavailable, connect.CodeOf(err),
		"a pool-less daemon keeps SyncPath Unavailable")
}

// TestWirePathSyncInstallsBothSides pins the production wiring on the NON-nil
// path: wirePathSync must install the syncer on BOTH the Controller (the fundi
// and MCP tool faces read it at construction) and the one Connect server both
// mounts serve. Deleting EITHER SetPathSyncer call inside wirePathSync turns
// this red — the Controller assertion catches a missing ctrl.SetPathSyncer, and
// the route assertion catches a missing srv.SetPathSyncer.
//
// wirePathSync takes a concrete *execpool.Pool, because its typed-nil guard
// (the pool-less daemon must install nothing) depends on that type: a
// treeSyncExecutors interface parameter would make the typed-nil
// *execpool.Pool look non-nil. So the non-nil pool here is a real, empty
// execpool.Pool — never a typed-nil, and never consulted, since an empty
// request is refused by endpoint validation before the pool is reached.
func TestWirePathSyncInstallsBothSides(t *testing.T) {
	c := assert.NewAborting(t)
	ctrl := &Controller{}
	srv := connectapi.NewServer(nil)

	wirePathSync(ctrl, execpool.New(nil), srv)
	c.True(ctrl.syncer() != nil,
		"wirePathSync must install the syncer on the Controller, or the fundi/MCP tool faces answer Unavailable")

	client := mountPathSyncRoute(t, srv)
	_, err := client.SyncPath(context.Background(), connect.NewRequest(&rafikiv1.SyncPathRequest{}))
	c.NotEq(connect.CodeUnavailable, connect.CodeOf(err),
		"wirePathSync must install the syncer on the Connect server too; got %v", err)
	c.Eq(connect.CodeInvalidArgument, connect.CodeOf(err),
		"a wired syncer refuses an empty request with InvalidArgument, never Unavailable")
}

// TestPathSyncerWiredGuards is a verify-pattern shim: the brief's verify
// command uses -run 'TestPathSyncerWired|...', an UNANCHORED substring match,
// and TestPathSyncerNotWiredWithoutExecutorPool does not contain that prefix.
// The subtest below calls the pinned body by name so both the exact required
// name and the verify pattern are satisfied.
func TestPathSyncerWiredGuards(t *testing.T) {
	t.Run("NotWiredWithoutExecutorPool", TestPathSyncerNotWiredWithoutExecutorPool)
}

// TestControllerSyncerNilUntilSet pins the accessor: a fresh Controller has no
// syncer, and SetPathSyncer installs one.
func TestControllerSyncerNilUntilSet(t *testing.T) {
	c := assert.NewAborting(t)
	ctrl := &Controller{}
	c.True(ctrl.syncer() == nil, "a fresh controller has no syncer")

	ctrl.SetPathSyncer(newPathSyncer(ctrl, newTreeSyncPool(nil, nil)))
	c.True(ctrl.syncer() != nil, "SetPathSyncer installs the syncer")
}

// TestControllerSetPathSyncerRefusesNil pins the nil discipline: a nil pointer
// is refused (never stored) and must not clobber an already-installed syncer.
func TestControllerSetPathSyncerRefusesNil(t *testing.T) {
	c := assert.NewAborting(t)
	ctrl := &Controller{}

	ctrl.SetPathSyncer(nil)
	c.True(ctrl.syncer() == nil, "a nil syncer is refused and the field stays nil")

	installed := newPathSyncer(ctrl, newTreeSyncPool(nil, nil))
	ctrl.SetPathSyncer(installed)
	ctrl.SetPathSyncer(nil)
	c.True(ctrl.syncer() == installed, "a nil setter leaves an installed syncer untouched")
}

// TestControllerSyncerGuards is the verify-pattern shim for
// TestControllerSetPathSyncerRefusesNil, whose name does not contain the
// verify pattern's TestControllerSyncer prefix.
func TestControllerSyncerGuards(t *testing.T) {
	t.Run("SetPathSyncerRefusesNil", TestControllerSetPathSyncerRefusesNil)
}

// stubForkStore is stubChildStore plus ForkSource, so a test can hand
// wireForkSource one store of each kind and see the type assertion decide.
type stubForkStore struct{ stubChildStore }

func (stubForkStore) ForkSource(context.Context, string) (childstore.ForkSource, bool, error) {
	return childstore.ForkSource{}, false, nil
}

// TestControllerWiresForkSourceFromChildStore pins the production wiring path
// for forks, the same way TestControllerWiresLineageSourceFromChildStore pins
// it for lineage: the Controller's children field is the narrower ChildStore,
// which does NOT include ForkSource, so a store that lost it would leave every
// fork refusing as "not visible" with nothing failing to compile.
func TestControllerWiresForkSourceFromChildStore(t *testing.T) {
	c := assert.NewAborting(t)

	wired := &Controller{}
	wireForkSource(wired, stubForkStore{})
	c.True(wired.forks != nil, "a store implementing ForkSource must be wired as the fork source")

	barren := &Controller{}
	wireForkSource(barren, stubChildStore{})
	c.True(barren.forks == nil, "a store without ForkSource must leave the source nil")

	refused := &Controller{}
	refused.SetForkSource(nil)
	c.True(refused.forks == nil, "SetForkSource must refuse a nil interface")
}

// TestTagManagerIsWired boots the tag wiring the daemon uses: the Tag RPCs
// must reach the manager rather than answer "tags not yet wired", and a daemon
// with no database must leave them Unavailable instead of nil-panicking.
func TestTagManagerIsWired(t *testing.T) {
	c := assert.NewAborting(t)
	pool := scratchPool(t)
	ctrl := newTestController(t)
	srv := connectapi.NewServer(nil)

	wireTagManager(srv, ctrl, tagsdb.New(pool))
	c.True(ctrl.tagStore != nil, "wireTagManager must give the Controller the same store")

	rows, err := srv.ListTags(context.Background(), connect.NewRequest(&rafikiv1.ListTagsRequest{
		NamePrefix: uniqueForkName("wired"), Limit: 5,
	}))
	c.NoError(err, "ListTags after wireTagManager")
	c.Eq(0, len(rows.Msg.GetRows()), "a fresh prefix lists nothing")

	bare := connectapi.NewServer(nil)
	wireTagManager(bare, ctrl, nil)
	_, err = bare.ListTags(context.Background(), connect.NewRequest(&rafikiv1.ListTagsRequest{}))
	c.Eq(connect.CodeUnavailable, connect.CodeOf(err), "an unwired daemon answers Unavailable, got %v", err)
}

// The executor set rides Connect params onto the framed request verbatim.
func TestBuildProtocolSpawnRequestCarriesExecutors(t *testing.T) {
	c := assert.NewCollecting(t)
	got := buildProtocolSpawnRequest(connectapi.SpawnParams{
		Cwd: "/work", Executors: []string{"greyshift", "x_1"},
	})
	c.EqDeep([]string{"greyshift", "x_1"}, got.Executors, "executors did not reach the framed request")
}
