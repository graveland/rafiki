// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/prometheus/client_golang/prometheus"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/connectapi"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/gen/rafiki/v1/rafikiv1connect"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/server"
	"go.graveland.dev/rafiki/pkg/users"

	"github.com/multigres/testkit/assert"
)

// Test fixtures for the Connect provenance gate: every credential the proxy
// face accepts, and the constants the tests address them by.
const (
	proxyUserToken  = "rfk_user_token_u1"
	proxyBootToken  = "rfk_per_boot_child_secret"
	proxyChildToken = "rfk_per_child_secret_c_child"
)

// proxyFaceConnectRoute mounts the Control service the way proxy.go mounts it
// on the proxy face — connectControlRoute behind tokenAuth.Middleware — with
// a REAL UserTokenAuth wired for all three child credentials, and the real
// child-subtree source wired with a childstore that knows c_child as a
// childless tree (so every target the matrix names is a non-descendant). It
// returns a Connect client pointed at the mounted stack.
//
// The route composition here goes through connectControlRoute, the same
// composer proxy.go and connect_uds.go mount through, so this test cannot
// drift from the stack the daemon actually serves.
func proxyFaceConnectRoute(t *testing.T) rafikiv1connect.ControlClient {
	t.Helper()

	auth := server.NewUserTokenAuth(
		fakeUserStore{token: proxyUserToken, id: users.Identity{UserID: "u1", Username: "brent"}},
		proxyBootToken,
		server.DefaultAuthCacheTTL,
	)
	auth.SetChildTokenLookup(func(token string) (childID, ownerUserID string, ok bool) {
		if token == proxyChildToken {
			return "c_child", "u1", true
		}
		return "", "", false
	})
	auth.SetChildOwnerLookup(func(childID string) (string, bool) {
		if childID == "c_child" {
			return "u1", true
		}
		return "", false
	})

	// The same construction proxy.go uses — through connectControlRoute, the
	// one composer both mounts share, plus the subtree source the childScoped
	// handlers consult. Kill is childScoped: its per-child refusal must come
	// from the REAL source (c_victim is not a descendant of c_child), or the
	// assertion would be proving that an unwired handler answers Unavailable.
	// The history seam is nil because no admitted request below reaches
	// GetHistory.
	ctrl := &Controller{st: childstore.New(), cm: newChildManager()}
	ctrl.st.Insert(&childstore.Session{
		ChildID: "c_child", Status: protocol.StatusIdle, Kind: protocol.KindFundi,
		StartedAt: time.Now(),
	})
	srv := connectapi.NewServer(nil)
	srv.SetChildScopeSource(ctrl.childScopeFor)
	h := &server.Handler{}
	h.ControlPath, h.Control = connectControlRoute(srv, newStreamRegistry(), nil)

	mux := http.NewServeMux()
	h.Mount(mux, auth.Middleware)
	ts := httptest.NewServer(mux)
	t.Cleanup(ts.Close)

	return rafikiv1connect.NewControlClient(epochClient(ts.Client()), ts.URL)
}

// childCredentials enumerates the three child-shaped credentials the proxy
// face resolves, each of which must fail every userOnly verb:
//
//   - per-child secret: resolves to ProvenanceChildToken, the credential a
//     script child will hold (wave 1 grants it scoped verbs).
//   - per-boot + session: ProvenanceChildAttributed — the shared boot secret
//     plus X-Rafiki-Session, what every claude child's ANTHROPIC_AUTH_TOKEN
//     resolves to when its session header is present.
//   - per-boot bare: the empty Identity{} — the shared boot secret with no
//     session header, which is a child credential, never a user.
func childCredentials() []struct {
	name string
	set  func(h http.Header)
} {
	return []struct {
		name string
		set  func(h http.Header)
	}{
		{"per-child secret", func(h http.Header) {
			h.Set("Authorization", "Bearer "+proxyChildToken)
		}},
		{"per-boot+session", func(h http.Header) {
			h.Set("Authorization", "Bearer "+proxyBootToken)
			h.Set("X-Rafiki-Session", "c_child")
		}},
		{"per-boot bare", func(h http.Header) {
			h.Set("Authorization", "Bearer "+proxyBootToken)
		}},
	}
}

// childUsableVerbs are the verbs the 0.1 brief names: each acts (or answers)
// with operator authority — lift a budget, rewrite what every future agent
// loads or runs — so a child credential must be refused on every one of them.
// Kill is childScoped and appears here anyway: with the subtree source wired,
// its per-child refusal comes from the handler layer (c_victim is not a
// descendant), with the identical code the gate gives the other two child
// credentials — so the test pins the CODE across all three shapes, and the
// per-verb matrix (TestConnectChildScopedVerbs) pins where each refusal
// originates.
func childUsableVerbs(client rafikiv1connect.ControlClient) []struct {
	name   string
	invoke func(ctx context.Context, set func(h http.Header)) error
} {
	return []struct {
		name   string
		invoke func(ctx context.Context, set func(h http.Header)) error
	}{
		{"Kill", func(ctx context.Context, set func(h http.Header)) error {
			req := connect.NewRequest(&rafikiv1.KillRequest{ChildId: "c_victim"})
			set(req.Header())
			_, err := client.Kill(ctx, req)
			return err
		}},
		{"SetBudget", func(ctx context.Context, set func(h http.Header)) error {
			req := connect.NewRequest(&rafikiv1.SetBudgetRequest{ChildId: "c_victim", MaxCost: f64ptr(100)})
			set(req.Header())
			_, err := client.SetBudget(ctx, req)
			return err
		}},
		{"DeleteSkill", func(ctx context.Context, set func(h http.Header)) error {
			req := connect.NewRequest(&rafikiv1.DeleteSkillRequest{Namespace: "user", Name: "s"})
			set(req.Header())
			_, err := client.DeleteSkill(ctx, req)
			return err
		}},
		{"BanProvider", func(ctx context.Context, set func(h http.Header)) error {
			req := connect.NewRequest(&rafikiv1.BanProviderRequest{Provider: "p"})
			set(req.Header())
			_, err := client.BanProvider(ctx, req)
			return err
		}},
		{"SetSkillEnabled", func(ctx context.Context, set func(h http.Header)) error {
			req := connect.NewRequest(&rafikiv1.SetSkillEnabledRequest{Namespace: "user", Name: "s", Enabled: false})
			set(req.Header())
			_, err := client.SetSkillEnabled(ctx, req)
			return err
		}},
	}
}

// TestProxyFaceConnectRefusesChildCredentials is the wire-level proof of the
// provenance gate: every child credential the proxy face resolves is refused
// with PermissionDenied on every operator verb, before any handler runs.
func TestProxyFaceConnectRefusesChildCredentials(t *testing.T) {
	client := proxyFaceConnectRoute(t)
	ctx := context.Background()

	for _, cred := range childCredentials() {
		for _, verb := range childUsableVerbs(client) {
			t.Run(cred.name+"/"+verb.name, func(t *testing.T) {
				err := verb.invoke(ctx, cred.set)
				assert.NewAborting(t).Eq(connect.CodePermissionDenied, connect.CodeOf(err), "%s with a %s credential = %v, want", verb.name, cred.name, err)
			})
		}
	}
}

// The control group: the gate must refuse child credentials specifically,
// not everyone. A real user credential reaches the (here unwired) handlers,
// and an anyCaller verb stays reachable by a child credential.
func TestProxyFaceConnectAdmitsUserAndAnyCaller(t *testing.T) {
	client := proxyFaceConnectRoute(t)
	ctx := context.Background()

	// A user credential passes the gate and reaches the handler layer. Every
	// manager below is unwired in this fixture, so the expected outcome is
	// CodeUnavailable — the handler ran. PermissionDenied here would mean the
	// gate rejects users too.
	user := func(h http.Header) { h.Set("Authorization", "Bearer "+proxyUserToken) }
	for _, verb := range childUsableVerbs(client) {
		t.Run("user/"+verb.name, func(t *testing.T) {
			err := verb.invoke(ctx, user)
			assert.NewAborting(t).Eq(connect.CodeUnavailable, connect.CodeOf(err), "%s with a user credential = %v, want %v (the handler ran)", verb.name, err, connect.CodeUnavailable)
		})
	}

	// anyCaller verbs stay callable by a child credential: read-only,
	// non-scoped, and the only verbs wave 0 grants a child. ListModels'
	// lister is unwired here, so CodeUnavailable again means "the handler
	// ran".
	child := childCredentials()[0].set
	req := connect.NewRequest(&rafikiv1.ListModelsRequest{})
	child(req.Header())
	if _, err := client.ListModels(ctx, req); connect.CodeOf(err) != connect.CodeUnavailable {
		t.Fatalf("ListModels with a per-child credential = %v, want %v (anyCaller)", err, connect.CodeUnavailable)
	}

	// The child-scoped reads admit the per-child secret too: the conversation
	// and pymodule managers are unwired here, so CodeUnavailable again means
	// the gate let it through to the handler.
	getPymodule := connect.NewRequest(&rafikiv1.GetPymoduleRequest{Name: "m"})
	child(getPymodule.Header())
	_, err := client.GetPymodule(ctx, getPymodule)
	assert.NewAborting(t).Eq(connect.CodeUnavailable, connect.CodeOf(err), "GetPymodule with a per-child credential = %v, want", err)
	export := connect.NewRequest(&rafikiv1.ConversationExportRequest{ConversationId: "01a0e4a1-4a46-7866-b2a3-5dc7501689c8"})
	child(export.Header())
	_, err = client.ConversationExport(ctx, export)
	assert.NewAborting(t).Eq(connect.CodeUnavailable, connect.CodeOf(err), "ConversationExport with a per-child credential = %v, want", err)

	// No credential at all never reaches the Control service on this face:
	// the proxy middleware answers 401 before Connect runs, which the client
	// surfaces as Unauthenticated.
	_, err = client.ListModels(ctx, connect.NewRequest(&rafikiv1.ListModelsRequest{}))
	assert.NewAborting(t).Eq(connect.CodeUnauthenticated, connect.CodeOf(err), "ListModels with no credential = %v, want", err)
}

// TestProxyFaceConnectSpawnRefusesOperatorOnlyFieldToAChildToken and
// TestProxyFaceConnectSpawnAdmitsAUserTokenWithEveryOperatorOnlyFieldSet drive
// connectapi.Server.Spawn's operator-only-field guard (verbs.go's
// firstOperatorOnlySet) through the REAL identity chain this face serves: a
// bearer token resolves through UserTokenAuth to a server.Identity, the
// policy gate (childScoped) admits it, childScopeFor resolves a per-child
// token to a non-nil subtree scope, and only then does the handler run the
// field guard. Each link is pinned separately elsewhere (TestAuthorizeControlProcedure,
// connect_childscope_test.go, verbs_test.go's per-field matrix); these two
// are the proof the chain agrees end to end (W2A MINOR 3).
func TestProxyFaceConnectSpawnRefusesOperatorOnlyFieldToAChildToken(t *testing.T) {
	c := assert.NewCollecting(t)
	client := proxyFaceConnectRoute(t)
	req := connect.NewRequest(&rafikiv1.SpawnRequest{
		Cwd: "/tmp",
		Env: map[string]string{"K": "V"},
	})
	req.Header().Set("Authorization", "Bearer "+proxyChildToken)

	_, err := client.Spawn(context.Background(), req)
	c.Require().Eq(connect.CodePermissionDenied, connect.CodeOf(err), "Spawn with env set (per-child token) = %v, want", err)
	c.StrContains(err.Error(), "env", "refusal")
}

func TestProxyFaceConnectSpawnAdmitsAUserTokenWithEveryOperatorOnlyFieldSet(t *testing.T) {
	client := proxyFaceConnectRoute(t)
	req := connect.NewRequest(&rafikiv1.SpawnRequest{
		Cwd:                "/tmp",
		ConfigDir:          "/cfg",
		AppendSystemPrompt: "be nice",
		Thinking:           "high",
		NoSession:          true,
		ResumeSession:      "sess-1",
		ForkSession:        "sess-0",
		Extensions:         []string{"ext"},
		NoExtensions:       true,
		Verbose:            true,
		ExtraArgs:          []string{"--flag"},
		SkillsDirs:         []string{"/skills"},
		McpConfig:          "/mcp.json",
		Env:                map[string]string{"K": "V"},
		RecordRequests:     true,
		PassthroughAuth:    "on",
	})
	req.Header().Set("Authorization", "Bearer "+proxyUserToken)

	// The child lifecycle is unwired in this fixture, so a user credential
	// that clears the guard reaches CodeUnavailable, not success -- that's
	// "the handler ran", the same acceptable outcome
	// TestProxyFaceConnectAdmitsUserAndAnyCaller uses for the other operator
	// verbs. What this test refuses to accept is PermissionDenied.
	_, err := client.Spawn(context.Background(), req)
	assert.NewAborting(t).NotEq(connect.CodePermissionDenied, connect.CodeOf(err), "Spawn with every operator-only field set (user token) = %v, want anything but", err)
}

// TestControlPolicyTableCoversEveryProcedure is the completeness gate: every
// procedure of the generated Control service descriptor must have a table
// entry, and the table must hold no stale names. A new RPC therefore cannot
// land unclassified — the same class of bug as the missing
// UnimplementedControlHandler embed, caught here at test time instead of in
// production as a fail-open default.
func TestControlPolicyTableCoversEveryProcedure(t *testing.T) {
	c := assert.NewCollecting(t)
	svc := rafikiv1.File_rafiki_v1_control_proto.Services().ByName("Control")
	c.Require().NotNil(svc, "no Control service in the generated descriptor")
	methods := svc.Methods()
	classified := make(map[string]bool, methods.Len())
	for i := 0; i < methods.Len(); i++ {
		name := string(methods.Get(i).Name())
		classified[name] = true
		policy, ok := controlPolicyTable[name]
		if !ok {
			t.Errorf("Control.%s has no entry in controlPolicyTable: classify it before the RPC ships, or it defaults (fail-closed) to userOnly unreviewed", name)
			continue
		}
		switch policy {
		case policyUserOnly, policyAnyCaller, policyChildScoped, policyOwnerScoped, policyNamedUser,
			policyNamedUserOrChildToken:
		default:
			t.Errorf("Control.%s has an out-of-range policy %d", name, policy)
		}
	}
	for name := range controlPolicyTable {
		c.False(!classified[name], "controlPolicyTable names %q, which is not a Control service procedure; drop the stale entry", name)
	}
}

func TestMemoryLifecycleWirePolicies(t *testing.T) {
	c := assert.NewCollecting(t)
	for _, name := range []string{"ListPendingMemories", "ApproveMemory", "RejectMemory", "PutProjectIdentity", "ListMemoryTrash", "RestoreMemory"} {
		procedure := controlProcedurePrefix + name
		c.Eq(policyNamedUser, policyFor(procedure))
		for _, id := range []*server.Identity{nil, {Via: server.ProvenanceUser, IsAdmin: true}, {Via: server.ProvenanceChildToken, UserID: "owner"}} {
			err := authorizeControlProcedure(server.WithIdentity(t.Context(), id), procedure)
			c.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "%s", name)
		}
		c.NoError(authorizeControlProcedure(server.WithIdentity(t.Context(), &server.Identity{Via: server.ProvenanceUser, UserID: "owner"}), procedure))
		c.NoError(authorizeControlProcedure(server.WithIdentity(t.Context(), &server.Identity{Via: server.ProvenanceUser, UserID: "admin-owner", IsAdmin: true}), procedure), "%s must admit a named admin without conferring wider owner scope", name)
	}
	c.Eq(policyOwnerScoped, policyFor(rafikiv1connect.ControlMoveMemoryTreeProcedure))

	client := proxyFaceConnectRoute(t)
	for _, cred := range childCredentials() {
		pending := connect.NewRequest(&rafikiv1.ListPendingMemoriesRequest{})
		cred.set(pending.Header())
		_, err := client.ListPendingMemories(t.Context(), pending)
		c.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "%s", cred.name)
		move := connect.NewRequest(&rafikiv1.MoveMemoryTreeRequest{})
		cred.set(move.Header())
		_, err = client.MoveMemoryTree(t.Context(), move)
		c.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "%s", cred.name)
	}
	pending := connect.NewRequest(&rafikiv1.ListPendingMemoriesRequest{})
	pending.Header().Set("Authorization", "Bearer "+proxyUserToken)
	_, err := client.ListPendingMemories(t.Context(), pending)
	c.Eq(connect.CodeUnavailable, connect.CodeOf(err), "named caller reaches the unwired handler")
}

// TestProviderKeyRPCsAreNamedUser pins the provider-key verbs' policy class:
// namedUser on every one, so the unix socket's local trust and every child
// credential are refused, and a named user reads and writes only its own keys.
func TestProviderKeyRPCsAreNamedUser(t *testing.T) {
	c := assert.NewCollecting(t)
	for _, name := range []string{"PutProviderKey", "ListProviderKeys", "SetDefaultProviderKey", "DeleteProviderKey", "SetBackgroundSpend"} {
		procedure := controlProcedurePrefix + name
		c.Eq(policyNamedUser, policyFor(procedure), "policyFor(%q)", procedure)
		for _, id := range []*server.Identity{nil, {Via: server.ProvenanceUser, IsAdmin: true}, {Via: server.ProvenanceChildToken, UserID: "owner"}} {
			err := authorizeControlProcedure(server.WithIdentity(t.Context(), id), procedure)
			c.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "%s with a non-named-user credential", name)
		}
		c.NoError(authorizeControlProcedure(server.WithIdentity(t.Context(), &server.Identity{Via: server.ProvenanceUser, UserID: "owner"}), procedure))
	}
}

// TestPushRPCsAreNamedUser pins that an agent and the unix socket cannot add a
// phone, which would then receive the questions of the user.
func TestPushRPCsAreNamedUser(t *testing.T) {
	c := assert.NewCollecting(t)
	for _, name := range []string{"GetPushSetup", "PutPushDevice", "ListPushDevices", "DeletePushDevice", "TestPush", "ReportActivity", "WatchNotices", "SeeNotice"} {
		c.Eq(policyNamedUser, policyFor(controlProcedurePrefix+name), "policyFor(%q)", name)
	}
}

// TestPolicyForDefaultsClosed pins the fail-closed resolution: a procedure
// outside the service and an unknown Control RPC are both userOnly, so a
// gap in the table can only over-refuse, never admit.
func TestPolicyForDefaultsClosed(t *testing.T) {
	for procedure, want := range map[string]controlPolicy{
		controlProcedurePrefix + "Kill":       policyChildScoped,
		controlProcedurePrefix + "ListModels": policyAnyCaller,
		controlProcedurePrefix + "GetSkill":   policyUserOnly,
		controlProcedurePrefix + "NoSuchRPC":  policyUserOnly,
		"/other.v1.Service/Do":                policyUserOnly,
		"not-a-procedure":                     policyUserOnly,
	} {
		got := policyFor(procedure)
		assert.NewCollecting(t).Eq(want, got, "policyFor(%q) = %v, want", procedure, got)
	}
}

// TestSandboxVerbsAreClassifiedForChildren pins the sandbox verbs' policy
// classes: CreateSandbox and RemoveSandbox are childScoped (a per-child
// credential may provision and tear down its own containers, bounded in the
// Controller), and ListSandboxes is ownerScoped (the caller's OWNER's rows,
// never an admin's whole fleet). A drift to userOnly would make the sandbox
// tools unreachable from a child; a drift to anyCaller would leak the fleet.
func TestSandboxVerbsAreClassifiedForChildren(t *testing.T) {
	for name, want := range map[string]controlPolicy{
		"CreateSandbox": policyChildScoped,
		"RemoveSandbox": policyChildScoped,
		"ListSandboxes": policyOwnerScoped,
	} {
		got := policyFor(controlProcedurePrefix + name)
		assert.NewCollecting(t).Eq(want, got, "policyFor(Control.%s) = %v, want", name, got)
	}
}

// TestSyncPathVerbsAreClassifiedForChildren pins the sync verbs' policy class:
// SyncPath and SyncRepo are childScoped (a per-child credential may relay a
// tree or a branch, and the syncer bounds it to executors the child can reach
// and sandboxes it or a descendant created). A drift to userOnly would make
// the sandbox sync tools unreachable from a child; a drift to anyCaller would
// let any credential move data between executors.
func TestSyncPathVerbsAreClassifiedForChildren(t *testing.T) {
	for name, want := range map[string]controlPolicy{
		"SyncPath": policyChildScoped,
		"SyncRepo": policyChildScoped,
	} {
		got := policyFor(controlProcedurePrefix + name)
		assert.NewCollecting(t).Eq(want, got, "policyFor(Control.%s) = %v, want", name, got)
	}
}

// TestAuthorizeControlProcedure pins the identity × policy matrix at the
// interceptor level. Admit is exactly nil; refuse is exactly
// CodePermissionDenied. The empty Identity{} — what a bare per-boot token
// resolves to — is a child credential, not a user: it carries no provenance
// and must not inherit operator authority because its UserID is empty rather
// than borrowed.
//
// childScoped admits ONE child credential at the gate: a per-child secret
// names a child with subtree authority, so it passes and the HANDLER layer
// resolves its subtree (connectapi.ChildScopeSource — the per-verb matrix is
// TestConnectChildScopedVerbs). The other two child shapes name no child with
// authority — an attributed identity's ChildID is empty by construction, and
// the bare per-boot secret names nothing at all — so both stay refused here,
// exactly as in wave 0. Gate admission is not operator authority: a handler
// without the wired source must never serve a child caller the operator path,
// which the wiring test and the per-verb matrix both pin.
func TestAuthorizeControlProcedure(t *testing.T) {
	c := assert.NewCollecting(t)
	const (
		userOnly   = controlProcedurePrefix + "GetSkill"
		anyCaller  = controlProcedurePrefix + "ListModels"
		childScope = controlProcedurePrefix + "Kill"
	)

	identities := []struct {
		name string
		id   *server.Identity
	}{
		{"nil identity (UDS local trust)", nil},
		{"user credential", &server.Identity{UserID: "u1", Username: "brent", Via: server.ProvenanceUser}},
		{"per-child secret", &server.Identity{UserID: "u1", ChildID: "c_child", Via: server.ProvenanceChildToken}},
		{"per-boot + session", &server.Identity{UserID: "u1", Via: server.ProvenanceChildAttributed}},
		{"bare per-boot (empty Identity{})", &server.Identity{}},
	}

	for _, id := range identities {
		ctx := context.Background()
		if id.id != nil {
			ctx = server.WithIdentity(ctx, id.id)
		}
		// A nil identity and a real user credential pass every policy. A
		// per-child secret passes only the anyCaller and childScoped verbs —
		// on childScoped it has yet to name a legal target, which the handler
		// layer enforces. The two unattributed child shapes pass only
		// anyCaller.
		trusted := id.id == nil || id.id.IsUserCredential()
		childToken := id.id != nil && id.id.Via == server.ProvenanceChildToken
		for _, tc := range []struct {
			procedure string
			wantAdmit bool
		}{
			{anyCaller, true},
			{userOnly, trusted},
			{childScope, trusted || childToken},
		} {
			err := authorizeControlProcedure(ctx, tc.procedure)
			if tc.wantAdmit {
				c.NoError(err, "%s, %s: %v, want admitted", id.name, tc.procedure, err)
				continue
			}
			c.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "%s, %s: %v, want", id.name, tc.procedure, err)
			c.StrContains(err.Error(), tc.procedure, "%s, %s: refusal %q does not name the procedure", id.name, tc.procedure, err)
		}
	}
}

// TestControlPolicyOwnerScopedVerbs is the -run pattern's entry point for the
// owner-scoped case (the verify command matches TestControlPolicy|…): the two
// pinned bodies below carry the assertions, and this shim keeps them reachable
// from that selection without renaming them.
func TestControlPolicyOwnerScopedVerbs(t *testing.T) {
	t.Run("admits only the per-child secret", TestOwnerScopedAdmitsOnlyPerChildSecret)
	t.Run("backfill and status refuse every child", TestRecallBackfillAndStatusRefuseEveryChild)
}

// TestOwnerScopedAdmitsOnlyPerChildSecret proves the ownerScoped gate: a
// per-child secret passes the owner-scoped recall and memory verbs, while
// a per-boot token with or without session attribution is refused with
// PermissionDenied. It also pins the fail-closed default: policyUserOnly
// must stay the zero value, or a table miss would silently classify some other
// policy.
func TestOwnerScopedAdmitsOnlyPerChildSecret(t *testing.T) {
	c := assert.NewCollecting(t)
	c.Eq(controlPolicy(0), policyUserOnly, "policyUserOnly must stay the zero value (the fail-closed default)")

	ownerScoped := []string{"Recall", "RecallContext", "GetMemory", "MemoryTree", "PutMemory", "PutMemoryGuarded", "DeleteMemory", "EditMemory", "AppendMemory", "VerifyMemory", "MemoryPaths", "MoveMemory", "CopyMemory", "DeleteMemoryTree", "DeleteMemories"}
	cases := []struct {
		name      string
		id        *server.Identity
		wantAdmit bool
	}{
		{"per-child secret", &server.Identity{UserID: "u1", ChildID: "c_child", Via: server.ProvenanceChildToken}, true},
		{"per-boot + session", &server.Identity{UserID: "u1", Via: server.ProvenanceChildAttributed}, false},
		{"bare per-boot (empty Identity{})", &server.Identity{}, false},
	}
	for _, name := range ownerScoped {
		procedure := controlProcedurePrefix + name
		for _, tc := range cases {
			ctx := server.WithIdentity(context.Background(), tc.id)
			err := authorizeControlProcedure(ctx, procedure)
			if tc.wantAdmit {
				c.NoError(err, "%s, %s: %v, want admitted", tc.name, procedure, err)
				continue
			}
			c.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "%s, %s: %v, want", tc.name, procedure, err)
		}
	}
}

// TestRecallBackfillAndStatusRefuseEveryChild proves RecallBackfill and
// RecallStatus stay userOnly: neither names a target the owner-scoped surface
// could bound, so all three child credentials are refused.
func TestRecallBackfillAndStatusRefuseEveryChild(t *testing.T) {
	c := assert.NewCollecting(t)
	for _, name := range []string{"RecallBackfill", "RecallStatus"} {
		procedure := controlProcedurePrefix + name
		for _, id := range []*server.Identity{
			{UserID: "u1", ChildID: "c_child", Via: server.ProvenanceChildToken},
			{UserID: "u1", Via: server.ProvenanceChildAttributed},
			{},
		} {
			ctx := server.WithIdentity(context.Background(), id)
			err := authorizeControlProcedure(ctx, procedure)
			c.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "%s with a %s credential: %v, want", procedure, childCredentialKind(id), err)
		}
	}
}

// TestProviderLoginRPCsRefuseEveryChildCredential is the gate-level half of
// the provider-login security boundary: all three verbs stay userOnly, so no
// child credential reaches them through the real policy decision. That matters
// more here than on the token RPCs, because a child credential CARRIES its
// owner's user id (pkg/server/usertoken.go): a child that got past this gate
// would be acting on its OWNER's provider logins, not its own. A {notify}
// token is refused too, by the branch ahead of the table, and the two admitted
// shapes (a real user credential, and the unix socket's nil identity) still
// pass, so the row is userOnly and not accidentally stricter.
func TestProviderLoginRPCsRefuseEveryChildCredential(t *testing.T) {
	c := assert.NewCollecting(t)
	for _, name := range []string{"BeginProviderLogin", "CompleteProviderLogin", "DeleteProviderCredential"} {
		procedure := controlProcedurePrefix + name
		for _, id := range []*server.Identity{
			{UserID: "u1", ChildID: "c_child", Via: server.ProvenanceChildToken},
			{UserID: "u1", Via: server.ProvenanceChildAttributed},
			{},
		} {
			ctx := server.WithIdentity(context.Background(), id)
			err := authorizeControlProcedure(ctx, procedure)
			c.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "%s with a %s credential: %v, want", procedure, childCredentialKind(id), err)
		}

		notifyCtx := server.WithIdentity(context.Background(),
			&server.Identity{UserID: "u1", TokenID: "tok-1", Via: server.ProvenanceNotify})
		err := authorizeControlProcedure(notifyCtx, procedure)
		c.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "%s with a notify-scoped token: %v, want", procedure, err)

		c.NoError(authorizeControlProcedure(server.WithIdentity(context.Background(),
			&server.Identity{UserID: "u1", Username: "brent", Via: server.ProvenanceUser}), procedure),
			"%s must admit a real user credential", procedure)
		c.NoError(authorizeControlProcedure(context.Background(), procedure),
			"%s must admit the unix socket's nil identity", procedure)
	}
}

// TestProviderLoginRPCsAreUserOnly pins the VALUE, not just the presence:
// TestControlPolicyTableCoversEveryProcedure accepts any in-range policy, so a
// flip of one of these three from userOnly to childScoped would keep that walk
// green while handing a child credential its owner's provider logins. The same
// assertion for the owner-isolation table lives next to its own completeness
// walk (TestProviderLoginRPCsAreOwnerExempt, connect_ownerguard_test.go).
func TestProviderLoginRPCsAreUserOnly(t *testing.T) {
	c := assert.NewCollecting(t)
	for _, name := range []string{"BeginProviderLogin", "CompleteProviderLogin", "DeleteProviderCredential"} {
		got := policyFor(controlProcedurePrefix + name)
		c.Eq(policyUserOnly, got, "policyFor(Control.%s) = %v, want policyUserOnly", name, got)
	}
}

// TestListClaudeToolsIsUserOnly pins the VALUE of the ListClaudeTools policy
// row: the completeness walk accepts any in-range class, so a flip to
// childScoped would keep it green while letting a child credential list another
// agent's Claude Code tools. The owner-isolation half is
// TestListClaudeToolsIsOwnerGuarded (connect_ownerguard_test.go).
func TestListClaudeToolsIsUserOnly(t *testing.T) {
	c := assert.NewCollecting(t)
	got := policyFor(controlProcedurePrefix + "ListClaudeTools")
	c.Eq(policyUserOnly, got, "policyFor(Control.ListClaudeTools) = %v, want policyUserOnly", got)
}

// TestListClaudeToolsRefusesEveryChildCredential checks the gate and the
// mounted proxy-face route: every child credential shape, a {notify} token and
// the empty identity are refused, while a user credential reaches the handler
// (Unavailable, because no lister is wired here).
func TestListClaudeToolsRefusesEveryChildCredential(t *testing.T) {
	c := assert.NewCollecting(t)
	procedure := controlProcedurePrefix + "ListClaudeTools"
	for _, id := range []*server.Identity{
		{UserID: "u1", ChildID: "c_child", Via: server.ProvenanceChildToken},
		{UserID: "u1", Via: server.ProvenanceChildAttributed},
		{},
	} {
		ctx := server.WithIdentity(context.Background(), id)
		err := authorizeControlProcedure(ctx, procedure)
		c.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "%s with a %s credential: %v, want", procedure, childCredentialKind(id), err)
	}
	notifyCtx := server.WithIdentity(context.Background(),
		&server.Identity{UserID: "u1", TokenID: "tok-1", Via: server.ProvenanceNotify})
	err := authorizeControlProcedure(notifyCtx, procedure)
	c.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "%s with a notify-scoped token: %v, want", procedure, err)
	c.NoError(authorizeControlProcedure(server.WithIdentity(context.Background(),
		&server.Identity{UserID: "u1", Username: "brent", Via: server.ProvenanceUser}), procedure),
		"%s must admit a real user credential", procedure)
	c.NoError(authorizeControlProcedure(context.Background(), procedure),
		"%s must admit the unix socket's nil identity", procedure)

	client := proxyFaceConnectRoute(t)
	call := func(set func(h http.Header)) error {
		req := connect.NewRequest(&rafikiv1.ListClaudeToolsRequest{ChildId: "c_child"})
		set(req.Header())
		_, err := client.ListClaudeTools(context.Background(), req)
		return err
	}
	for _, cred := range childCredentials() {
		c.Eq(connect.CodePermissionDenied, connect.CodeOf(call(cred.set)),
			"ListClaudeTools over the mounted route with %s", cred.name)
	}
	err = call(func(h http.Header) {})
	c.Eq(connect.CodeUnauthenticated, connect.CodeOf(err),
		"ListClaudeTools over the mounted route with no credential")
	err = call(func(h http.Header) { h.Set("Authorization", "Bearer "+proxyUserToken) })
	c.Eq(connect.CodeUnavailable, connect.CodeOf(err),
		"ListClaudeTools over the mounted route with the user token")
}

// TestMcpLoginRPCsRefuseEveryChildCredential is the same gate-level assertion
// for the three MCP OAuth verbs, and it matters for a sharper reason: an MCP
// grant is spendable by the owner's CHILDREN, so a child that got past this gate
// would be planting a credential its own siblings then dial with. A {notify}
// token is refused by the branch ahead of the table, and both admitted shapes
// (a real user credential, and the unix socket's nil identity — which the
// handler then refuses with FailedPrecondition, because there is no user to bind
// a grant to) still pass, so the row is userOnly rather than accidentally
// stricter.
func TestMcpLoginRPCsRefuseEveryChildCredential(t *testing.T) {
	c := assert.NewCollecting(t)
	for _, name := range []string{"BeginMcpLogin", "CompleteMcpLogin", "DeleteMcpCredential"} {
		procedure := controlProcedurePrefix + name
		for _, id := range []*server.Identity{
			{UserID: "u1", ChildID: "c_child", Via: server.ProvenanceChildToken},
			{UserID: "u1", Via: server.ProvenanceChildAttributed},
			{},
		} {
			ctx := server.WithIdentity(context.Background(), id)
			err := authorizeControlProcedure(ctx, procedure)
			c.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "%s with a %s credential: %v, want", procedure, childCredentialKind(id), err)
		}

		notifyCtx := server.WithIdentity(context.Background(),
			&server.Identity{UserID: "u1", TokenID: "tok-1", Via: server.ProvenanceNotify})
		err := authorizeControlProcedure(notifyCtx, procedure)
		c.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "%s with a notify-scoped token: %v, want", procedure, err)

		c.NoError(authorizeControlProcedure(server.WithIdentity(context.Background(),
			&server.Identity{UserID: "u1", Username: "brent", Via: server.ProvenanceUser}), procedure),
			"%s must admit a real user credential", procedure)
		c.NoError(authorizeControlProcedure(context.Background(), procedure),
			"%s must admit the unix socket's nil identity", procedure)
	}
}

// TestMcpLoginRPCsAreUserOnly pins the VALUE: the completeness walk accepts any
// in-range policy, so a flip of one of these three to childScoped would leave it
// green while handing a child credential the ability to bind its owner's MCP
// grants.
func TestMcpLoginRPCsAreUserOnly(t *testing.T) {
	c := assert.NewCollecting(t)
	for _, name := range []string{"BeginMcpLogin", "CompleteMcpLogin", "DeleteMcpCredential"} {
		got := policyFor(controlProcedurePrefix + name)
		c.Eq(policyUserOnly, got, "policyFor(Control.%s) = %v, want policyUserOnly", name, got)
	}
}

// TestServeConnectUDSRefusesChildCredentialsOnOperatorVerbs pins the OTHER
// mount of the Control service: the local socket composes the same policy
// gate behind its optional identity interceptor, and the same child-subtree
// source behind the gate. Kill is childScoped, so the three child credentials
// are refused from two different layers with one identical code — the
// per-boot shapes by the gate (they name no child with authority), the
// per-child secret by the handler's subtree check (c_victim is not a
// descendant of c_child) — while a credential-LESS caller, the socket's own
// trust model, still reaches the handlers. The two planes must agree: one
// that refuses a child credential and one that serves it would answer the
// same operator differently depending on which route the request took.
func TestServeConnectUDSRefusesChildCredentialsOnOperatorVerbs(t *testing.T) {
	c := assert.NewCollecting(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	auth := server.NewUserTokenAuth(stubUserStore{token: proxyUserToken, id: users.Identity{UserID: "u1", Username: "brent"}}, proxyBootToken, time.Minute)
	auth.SetChildTokenLookup(func(token string) (childID, ownerUserID string, ok bool) {
		if token == proxyChildToken {
			return "c_child", "u1", true
		}
		return "", "", false
	})
	auth.SetChildOwnerLookup(func(childID string) (string, bool) {
		if childID == "c_child" {
			return "u1", true
		}
		return "", false
	})

	ctrl := &Controller{st: childstore.New(), cm: newChildManager()}
	ctrl.st.Insert(&childstore.Session{
		ChildID: "c_child", Status: protocol.StatusIdle, Kind: protocol.KindFundi,
		StartedAt: time.Now(),
	})
	srv := connectapi.NewServer(nil)
	srv.SetChildScopeSource(ctrl.childScopeFor)
	sock := filepath.Join(shortTempDir(t), "s")
	ln, err := serveConnectUDS(ctx, srv, auth, newStreamRegistry(), nil, sock, nil)
	c.Require().NoError(err, "serveConnectUDS")
	defer ln.Close()

	client := rafikiv1connect.NewControlClient(udsHTTPClient(sock), "http://connect.rafiki.invalid")
	kill := func(set func(h http.Header)) error {
		req := connect.NewRequest(&rafikiv1.KillRequest{ChildId: "c_victim"})
		set(req.Header())
		_, err := client.Kill(ctx, req)
		return err
	}

	// The two child credentials the optional identity interceptor can
	// resolve from headers.
	for _, cred := range childCredentials() {
		err := kill(cred.set)
		c.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "Kill over UDS with a %s credential = %v, want", cred.name, err)
	}

	// No credential: the socket decided admission, and the call reaches the
	// handler layer (unwired here — Unavailable, never refused).
	if err := kill(func(h http.Header) {}); connect.CodeOf(err) != connect.CodeUnavailable {
		t.Errorf("Kill over UDS with no credential = %v, want %v (handler reached)", err, connect.CodeUnavailable)
	}

	// A user credential resolves and passes the gate the same way.
	if err := kill(func(h http.Header) { h.Set("Authorization", "Bearer "+proxyUserToken) }); connect.CodeOf(err) != connect.CodeUnavailable {
		t.Errorf("Kill over UDS with a user credential = %v, want %v (handler reached)", err, connect.CodeUnavailable)
	}
}

// TestScopeForNilIsUnreachableOnTheRealProxyFace is the load-bearing half of
// scopeFor's nil-is-local-trust proof (connect_adapters_test.go's
// TestScopeForNilIsUnreachableOffTheUDS is the other half, and stays --
// there is compositional value in pinning the auth wrapper alone). That test
// REBUILDS the stack: it calls h.Mount with its own wrap closure, which
// proves UserTokenAuth.Middleware itself refuses an unauthenticated caller,
// but not that proxy.go still WIRES that middleware onto the Control mount it
// actually serves. server.Handler.Mount treats a nil wrap as pass-through
// (pkg/server/handler.go), so if proxy.go ever dropped or reordered its wrap
// argument, the real proxy face would admit an anonymous Control call --
// scopeFor(nil) would then read that as local trust and grant ScopeAll over
// every user's conversations from the network face, and the rebuilt-stack
// test would still pass, none the wiser.
//
// This test instead calls startProxyFace -- the same constructor
// cmd/rafikid's main() calls to build the face it actually serves -- and
// drives ConversationSearch, a userOnly scopeFor-backed verb, through it with
// no credential at all. It fails the moment that composition stops
// authenticating.
func TestScopeForNilIsUnreachableOnTheRealProxyFace(t *testing.T) {
	t.Setenv("RAFIKI_PROXY_LISTEN", "127.0.0.1:0")
	t.Setenv("ANTHROPIC_API_KEY", "test-key")
	c := assert.NewAborting(t)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	face, err := startProxyFace(ctx, faceOptions{
		Logger:   slog.New(slog.DiscardHandler),
		Registry: prometheus.NewRegistry(),
	})
	c.NoError(err, "startProxyFace")
	defer face.Close(ctx)

	client := rafikiv1connect.NewControlClient(epochClient(http.DefaultClient), face.URL)
	_, err = client.ConversationSearch(context.Background(),
		connect.NewRequest(&rafikiv1.ConversationSearchRequest{}))
	c.Error(err, "ConversationSearch with no credential on the real proxy face succeeded, want a refusal")
	switch code := connect.CodeOf(err); code {
	case connect.CodeUnauthenticated, connect.CodePermissionDenied:
	default:
		t.Fatalf("ConversationSearch with no credential err = %v (code %v), want Unauthenticated or PermissionDenied", err, code)
	}
}

// secretVerbCalls returns one invocation per secret-definition RPC, keyed by
// procedure name and taking the header setter so a caller can present a
// credential. Shared by the proxy-face and unix-socket mount tests so both
// exercise the same request shapes.
func secretVerbCalls(client rafikiv1connect.ControlClient) map[string]func(ctx context.Context, set func(h http.Header)) error {
	return map[string]func(ctx context.Context, set func(h http.Header)) error{
		"PutSecretDefinition": func(ctx context.Context, set func(h http.Header)) error {
			req := connect.NewRequest(&rafikiv1.PutSecretDefinitionRequest{})
			set(req.Header())
			_, err := client.PutSecretDefinition(ctx, req)
			return err
		},
		"DeleteSecretDefinition": func(ctx context.Context, set func(h http.Header)) error {
			req := connect.NewRequest(&rafikiv1.DeleteSecretDefinitionRequest{Name: "github"})
			set(req.Header())
			_, err := client.DeleteSecretDefinition(ctx, req)
			return err
		},
		"ListSecretDefinitions": func(ctx context.Context, set func(h http.Header)) error {
			req := connect.NewRequest(&rafikiv1.ListSecretDefinitionsRequest{})
			set(req.Header())
			_, err := client.ListSecretDefinitions(ctx, req)
			return err
		},
		"PutSecretValue": func(ctx context.Context, set func(h http.Header)) error {
			req := connect.NewRequest(&rafikiv1.PutSecretValueRequest{
				Name: "github", Field: "token", Value: []byte("hunter2-hunter2"),
			})
			set(req.Header())
			_, err := client.PutSecretValue(ctx, req)
			return err
		},
		"ImportSecretDefinitions": func(ctx context.Context, set func(h http.Header)) error {
			req := connect.NewRequest(&rafikiv1.ImportSecretDefinitionsRequest{
				Prefix: "secret/data/team/creds",
			})
			set(req.Header())
			_, err := client.ImportSecretDefinitions(ctx, req)
			return err
		},
	}
}

// TestSecretRPCsAreNamedUser pins the VALUE of all five secret-definition
// rows, and does it through the MOUNTED route with credentials the fixture
// really resolves rather than by asserting the table alone: a handler-level
// test with an injected identity cannot see the interceptor at all, so it would
// pass whatever the table said.
//
// namedUser is stricter than userOnly on purpose. The owner of a secret
// definition is the caller's own durable user id, so the unix socket's local
// trust (no Authorization at all, which resolves the nil identity) has no owner
// to act as and must be refused alongside the three child credentials. The user
// token is the one admitted shape: the call reaches the unwired handler, which
// answers Unavailable, proving the gate let it through rather than refusing it.
func TestSecretRPCsAreNamedUser(t *testing.T) {
	c := assert.NewCollecting(t)
	names := []string{"PutSecretDefinition", "DeleteSecretDefinition", "ListSecretDefinitions", "PutSecretValue", "ImportSecretDefinitions"}
	for _, name := range names {
		procedure := controlProcedurePrefix + name
		c.Eq(policyNamedUser, policyFor(procedure), "policyFor(%s) = %v, want policyNamedUser", procedure, policyFor(procedure))

		for _, id := range []*server.Identity{
			{UserID: "u1", ChildID: "c_child", Via: server.ProvenanceChildToken},
			{UserID: "u1", Via: server.ProvenanceChildAttributed},
			{},
			{UserID: "u1", TokenID: "tok-1", Via: server.ProvenanceNotify},
		} {
			ctx := server.WithIdentity(context.Background(), id)
			err := authorizeControlProcedure(ctx, procedure)
			c.Eq(connect.CodePermissionDenied, connect.CodeOf(err),
				"%s with a %s credential: %v, want", procedure, childCredentialKind(id), err)
		}
		// The unix socket's local trust is a nil identity, and namedUser
		// refuses it: there is no user id to bind a definition to.
		err := authorizeControlProcedure(context.Background(), procedure)
		c.Eq(connect.CodePermissionDenied, connect.CodeOf(err),
			"%s with the unix socket's nil identity: %v, want", procedure, err)

		c.NoError(authorizeControlProcedure(server.WithIdentity(context.Background(),
			&server.Identity{UserID: "u1", Username: "brent", Via: server.ProvenanceUser}), procedure),
			"%s must admit a real user credential", procedure)
	}

	// The same five over the mounted route, where the credentials are resolved
	// by the real UserTokenAuth: every child shape and the anonymous socket are
	// refused PermissionDenied, and the user token reaches the handler.
	client := proxyFaceConnectRoute(t)
	invoke := secretVerbCalls(client)

	ctx := context.Background()
	for _, name := range names {
		call := invoke[name]
		anonymous := func(h http.Header) {}
		err := call(ctx, anonymous)
		// On the PROXY face no credential is refused by admission before the
		// gate runs, so the refusal is Unauthenticated; on the unix socket the
		// same shape is the nil identity and the gate refuses it
		// PermissionDenied. Either is a refusal, and neither reaches a handler.
		switch connect.CodeOf(err) {
		case connect.CodeUnauthenticated, connect.CodePermissionDenied:
		default:
			c.Eq(connect.CodePermissionDenied, connect.CodeOf(err),
				"%s over the mounted route with no credential: %v, want a refusal", name, err)
		}

		for _, cred := range childCredentials() {
			err := call(ctx, cred.set)
			c.Eq(connect.CodePermissionDenied, connect.CodeOf(err),
				"%s over the mounted route with %s: %v, want", name, cred.name, err)
		}

		user := func(h http.Header) { h.Set("Authorization", "Bearer "+proxyUserToken) }
		err = call(ctx, user)
		c.Eq(connect.CodeUnavailable, connect.CodeOf(err),
			"%s over the mounted route with the user token: %v, want Unavailable from the unwired handler", name, err)
	}
}

// TestSecretSpawnWireCarriesTheTriState pins the last hop of the
// wire field: the Connect handler's SpawnParams carry the secrets pointer and
// buildProtocolSpawnRequest copies it VERBATIM, so nil (the wire sent no set,
// the child inherits its spawner's) stays nil and an explicit empty set stays
// non-nil and empty. Dereferencing the pointer here would collapse the two, and
// Controller.Spawn would read "inherit" as "none".
func TestSecretSpawnWireCarriesTheTriState(t *testing.T) {
	c := assert.NewCollecting(t)

	absent := buildProtocolSpawnRequest(connectapi.SpawnParams{Cwd: "/tmp"})
	c.Nil(absent.Secrets, "an absent set must stay nil (inherit), got %#v", absent.Secrets)

	none := []string{}
	empty := buildProtocolSpawnRequest(connectapi.SpawnParams{Cwd: "/tmp", Secrets: &none})
	c.Require().NotNil(empty.Secrets, "an explicit empty set must stay non-nil")
	c.Eq(0, len(*empty.Secrets), "an explicit empty set must stay empty, got %#v", *empty.Secrets)

	some := []string{"all", "aws-*"}
	got := buildProtocolSpawnRequest(connectapi.SpawnParams{Cwd: "/tmp", Secrets: &some})
	c.Require().NotNil(got.Secrets, "a set must arrive non-nil")
	c.EqDeep(some, *got.Secrets, "the patterns must arrive in order")
}

// TestServeConnectUDSRefusesSecretVerbsWithoutANamedUser pins the LOCAL SOCKET
// mount of the five secret-definition verbs. They are namedUser, the one policy
// that refuses the socket's own trust model: with no credential the socket
// yields the nil identity, which has no user id to own a definition, so the
// call must be PermissionDenied rather than reaching the handler. The
// proxy-face half of TestSecretRPCsAreNamedUser cannot show that, because
// admission there refuses an anonymous request as Unauthenticated before the
// gate runs; this is the mount where "no credential" means local trust.
//
// Every child credential the identity interceptor can resolve from headers is
// refused the same way, and a real user token passes the gate: the manager is
// unwired here, so Unavailable is the proof the handler was reached.
func TestServeConnectUDSRefusesSecretVerbsWithoutANamedUser(t *testing.T) {
	c := assert.NewCollecting(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	auth := server.NewUserTokenAuth(stubUserStore{token: proxyUserToken, id: users.Identity{UserID: "u1", Username: "brent"}}, proxyBootToken, time.Minute)
	auth.SetChildTokenLookup(func(token string) (childID, ownerUserID string, ok bool) {
		if token == proxyChildToken {
			return "c_child", "u1", true
		}
		return "", "", false
	})
	auth.SetChildOwnerLookup(func(childID string) (string, bool) {
		if childID == "c_child" {
			return "u1", true
		}
		return "", false
	})

	srv := connectapi.NewServer(nil)
	sock := filepath.Join(shortTempDir(t), "s")
	ln, err := serveConnectUDS(ctx, srv, auth, newStreamRegistry(), nil, sock, nil)
	c.Require().NoError(err, "serveConnectUDS")
	defer ln.Close()

	client := rafikiv1connect.NewControlClient(udsHTTPClient(sock), "http://connect.rafiki.invalid")
	invoke := secretVerbCalls(client)

	noCredential := func(h http.Header) {}
	user := func(h http.Header) { h.Set("Authorization", "Bearer "+proxyUserToken) }
	for name, call := range invoke {
		err := call(ctx, noCredential)
		c.Eq(connect.CodePermissionDenied, connect.CodeOf(err),
			"%s over UDS with no credential: %v, want PermissionDenied (namedUser refuses local trust)", name, err)

		for _, cred := range childCredentials() {
			err := call(ctx, cred.set)
			c.Eq(connect.CodePermissionDenied, connect.CodeOf(err),
				"%s over UDS with %s: %v, want", name, cred.name, err)
		}

		err = call(ctx, user)
		c.Eq(connect.CodeUnavailable, connect.CodeOf(err),
			"%s over UDS with the user token: %v, want Unavailable from the unwired handler", name, err)
	}
	c.Eq(5, len(invoke), "every secret-definition RPC must be exercised over the UDS mount")
}

// mcpDefinitionVerbCalls returns one invocation per per-user MCP definition RPC,
// keyed by procedure name and taking the header setter so a caller can present
// a credential. Shared by the proxy-face and unix-socket mount tests.
func mcpDefinitionVerbCalls(client rafikiv1connect.ControlClient) map[string]func(ctx context.Context, set func(h http.Header)) error {
	return map[string]func(ctx context.Context, set func(h http.Header)) error{
		"PutMcpDefinition": func(ctx context.Context, set func(h http.Header)) error {
			req := connect.NewRequest(&rafikiv1.PutMcpDefinitionRequest{
				Definition: &rafikiv1.McpDefinition{
					Name: "linear-acme", Method: "http", Url: "https://mcp.example.com/mcp",
				},
			})
			set(req.Header())
			_, err := client.PutMcpDefinition(ctx, req)
			return err
		},
		"ListMcpDefinitions": func(ctx context.Context, set func(h http.Header)) error {
			req := connect.NewRequest(&rafikiv1.ListMcpDefinitionsRequest{})
			set(req.Header())
			_, err := client.ListMcpDefinitions(ctx, req)
			return err
		},
		"DeleteMcpDefinition": func(ctx context.Context, set func(h http.Header)) error {
			req := connect.NewRequest(&rafikiv1.DeleteMcpDefinitionRequest{Name: "linear-acme"})
			set(req.Header())
			_, err := client.DeleteMcpDefinition(ctx, req)
			return err
		},
		"TestMcpDefinition": func(ctx context.Context, set func(h http.Header)) error {
			req := connect.NewRequest(&rafikiv1.TestMcpDefinitionRequest{Name: "linear-acme"})
			set(req.Header())
			_, err := client.TestMcpDefinition(ctx, req)
			return err
		},
	}
}

// TestMcpDefinitionRPCsAreNamedUser pins the VALUE of all four per-user MCP
// definition rows, table and mounted route alike: namedUser refuses the unix
// socket's local trust and every child credential (a child that could write a
// definition could run argv with its owner's secrets), and a real user token
// reaches the unwired handler, which answers Unavailable.
func TestMcpDefinitionRPCsAreNamedUser(t *testing.T) {
	c := assert.NewCollecting(t)
	names := []string{"PutMcpDefinition", "ListMcpDefinitions", "DeleteMcpDefinition", "TestMcpDefinition"}
	for _, name := range names {
		procedure := controlProcedurePrefix + name
		c.Eq(policyNamedUser, policyFor(procedure), "policyFor(%s) = %v, want policyNamedUser", procedure, policyFor(procedure))

		for _, id := range []*server.Identity{
			{UserID: "u1", ChildID: "c_child", Via: server.ProvenanceChildToken},
			{UserID: "u1", Via: server.ProvenanceChildAttributed},
			{},
			{UserID: "u1", TokenID: "tok-1", Via: server.ProvenanceNotify},
		} {
			ctx := server.WithIdentity(context.Background(), id)
			err := authorizeControlProcedure(ctx, procedure)
			c.Eq(connect.CodePermissionDenied, connect.CodeOf(err),
				"%s with a %s credential: %v, want", procedure, childCredentialKind(id), err)
		}
		err := authorizeControlProcedure(context.Background(), procedure)
		c.Eq(connect.CodePermissionDenied, connect.CodeOf(err),
			"%s with the unix socket's nil identity: %v, want", procedure, err)

		c.NoError(authorizeControlProcedure(server.WithIdentity(context.Background(),
			&server.Identity{UserID: "u1", Username: "brent", Via: server.ProvenanceUser}), procedure),
			"%s must admit a real user credential", procedure)
	}

	client := proxyFaceConnectRoute(t)
	invoke := mcpDefinitionVerbCalls(client)
	ctx := context.Background()
	for _, name := range names {
		call := invoke[name]
		err := call(ctx, func(h http.Header) {})
		switch connect.CodeOf(err) {
		case connect.CodeUnauthenticated, connect.CodePermissionDenied:
		default:
			c.Eq(connect.CodePermissionDenied, connect.CodeOf(err),
				"%s over the mounted route with no credential: %v, want a refusal", name, err)
		}
		for _, cred := range childCredentials() {
			err := call(ctx, cred.set)
			c.Eq(connect.CodePermissionDenied, connect.CodeOf(err),
				"%s over the mounted route with %s: %v, want", name, cred.name, err)
		}
		user := func(h http.Header) { h.Set("Authorization", "Bearer "+proxyUserToken) }
		err = call(ctx, user)
		c.Eq(connect.CodeUnavailable, connect.CodeOf(err),
			"%s over the mounted route with the user token: %v, want Unavailable from the unwired handler", name, err)
	}
}

// TestServeConnectUDSRefusesMcpDefinitionVerbsWithoutANamedUser pins the LOCAL
// SOCKET mount: namedUser refuses the socket's own trust model (no credential
// resolves the nil identity, which has no user id to own a definition) alongside
// every child credential, while a user token reaches the unwired handler.
func TestServeConnectUDSRefusesMcpDefinitionVerbsWithoutANamedUser(t *testing.T) {
	c := assert.NewCollecting(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	auth := server.NewUserTokenAuth(stubUserStore{token: proxyUserToken, id: users.Identity{UserID: "u1", Username: "brent"}}, proxyBootToken, time.Minute)
	auth.SetChildTokenLookup(func(token string) (childID, ownerUserID string, ok bool) {
		if token == proxyChildToken {
			return "c_child", "u1", true
		}
		return "", "", false
	})
	auth.SetChildOwnerLookup(func(childID string) (string, bool) {
		if childID == "c_child" {
			return "u1", true
		}
		return "", false
	})

	srv := connectapi.NewServer(nil)
	sock := filepath.Join(shortTempDir(t), "s")
	ln, err := serveConnectUDS(ctx, srv, auth, newStreamRegistry(), nil, sock, nil)
	c.Require().NoError(err, "serveConnectUDS")
	defer ln.Close()

	client := rafikiv1connect.NewControlClient(udsHTTPClient(sock), "http://connect.rafiki.invalid")
	invoke := mcpDefinitionVerbCalls(client)
	noCredential := func(h http.Header) {}
	user := func(h http.Header) { h.Set("Authorization", "Bearer "+proxyUserToken) }
	for name, call := range invoke {
		err := call(ctx, noCredential)
		c.Eq(connect.CodePermissionDenied, connect.CodeOf(err),
			"%s over UDS with no credential: %v, want PermissionDenied (namedUser refuses local trust)", name, err)
		for _, cred := range childCredentials() {
			err := call(ctx, cred.set)
			c.Eq(connect.CodePermissionDenied, connect.CodeOf(err),
				"%s over UDS with %s: %v, want", name, cred.name, err)
		}
		err = call(ctx, user)
		c.Eq(connect.CodeUnavailable, connect.CodeOf(err),
			"%s over UDS with the user token: %v, want Unavailable from the unwired handler", name, err)
	}
	c.Eq(4, len(invoke), "every MCP definition RPC must be exercised over the UDS mount")
}

// TestMcpServersSpawnWireCarriesTheTriState pins the last hop of the
// mcp_servers wire field: absent leaves both protocol fields unset, a present
// empty set is NoMCP, and a non-empty list is the allowlist.
func TestMcpServersSpawnWireCarriesTheTriState(t *testing.T) {
	c := assert.NewCollecting(t)

	absent := buildProtocolSpawnRequest(connectapi.SpawnParams{Cwd: "/tmp"})
	c.Nil(absent.MCPServers, "an absent set must leave MCPServers nil, got %#v", absent.MCPServers)
	c.False(absent.NoMCP, "an absent set must leave NoMCP false")

	none := []string{}
	empty := buildProtocolSpawnRequest(connectapi.SpawnParams{Cwd: "/tmp", MCPServers: &none})
	c.True(empty.NoMCP, "an explicit empty set must become NoMCP")
	c.Nil(empty.MCPServers, "an explicit empty set must carry no allowlist")

	some := []string{"all", "linear-*"}
	got := buildProtocolSpawnRequest(connectapi.SpawnParams{Cwd: "/tmp", MCPServers: &some})
	c.False(got.NoMCP, "a list must not set NoMCP")
	c.EqDeep(some, got.MCPServers, "the patterns must arrive in order")
}

// TestListAgentToolsIsUserOnly pins the VALUE of the ListAgentTools policy
// row: a flip to childScoped would let a child credential list another
// agent's tools.
func TestListAgentToolsIsUserOnly(t *testing.T) {
	c := assert.NewCollecting(t)
	got := policyFor(controlProcedurePrefix + "ListAgentTools")
	c.Eq(policyUserOnly, got, "policyFor(Control.ListAgentTools) = %v, want policyUserOnly", got)
}

// TestListAgentToolsRefusesEveryChildCredential checks the gate and the
// mounted proxy-face route for the agent tool listing: every child credential
// shape, a {notify} token and the empty identity are refused, while a user
// credential reaches the handler (Unavailable, because no lister is wired here).
func TestListAgentToolsRefusesEveryChildCredential(t *testing.T) {
	c := assert.NewCollecting(t)
	procedure := controlProcedurePrefix + "ListAgentTools"
	for _, id := range []*server.Identity{
		{UserID: "u1", ChildID: "c_child", Via: server.ProvenanceChildToken},
		{UserID: "u1", Via: server.ProvenanceChildAttributed},
		{},
	} {
		ctx := server.WithIdentity(context.Background(), id)
		err := authorizeControlProcedure(ctx, procedure)
		c.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "%s with a %s credential: %v, want", procedure, childCredentialKind(id), err)
	}
	notifyCtx := server.WithIdentity(context.Background(),
		&server.Identity{UserID: "u1", TokenID: "tok-1", Via: server.ProvenanceNotify})
	c.Eq(connect.CodePermissionDenied, connect.CodeOf(authorizeControlProcedure(notifyCtx, procedure)),
		"%s with a notify-scoped token must be refused", procedure)
	c.NoError(authorizeControlProcedure(server.WithIdentity(context.Background(),
		&server.Identity{UserID: "u1", Username: "brent", Via: server.ProvenanceUser}), procedure),
		"%s must admit a real user credential", procedure)
	c.NoError(authorizeControlProcedure(context.Background(), procedure),
		"%s must admit the unix socket's nil identity", procedure)

	client := proxyFaceConnectRoute(t)
	call := func(set func(h http.Header)) error {
		req := connect.NewRequest(&rafikiv1.ListAgentToolsRequest{ChildId: "c_child"})
		set(req.Header())
		_, err := client.ListAgentTools(context.Background(), req)
		return err
	}
	for _, cred := range childCredentials() {
		c.Eq(connect.CodePermissionDenied, connect.CodeOf(call(cred.set)),
			"ListAgentTools over the mounted route with %s", cred.name)
	}
	c.Eq(connect.CodeUnauthenticated, connect.CodeOf(call(func(h http.Header) {})),
		"ListAgentTools over the mounted route with no credential")
	c.Eq(connect.CodeUnavailable, connect.CodeOf(call(func(h http.Header) { h.Set("Authorization", "Bearer "+proxyUserToken) })),
		"ListAgentTools over the mounted route with the user token")
}

// TestSetSettingsRefusesEveryChildCredentialOnTheMountedRoute pins that the
// tool-selection edit is operator authority on the mounted face: no child
// credential reaches the handler.
func TestSetSettingsRefusesEveryChildCredentialOnTheMountedRoute(t *testing.T) {
	c := assert.NewCollecting(t)
	client := proxyFaceConnectRoute(t)
	call := func(set func(h http.Header)) error {
		req := connect.NewRequest(&rafikiv1.SetSettingsRequest{
			ChildId: "c_child",
			Tools:   &rafikiv1.StringList{Items: []string{"bash"}},
		})
		set(req.Header())
		_, err := client.SetSettings(context.Background(), req)
		return err
	}
	for _, cred := range childCredentials() {
		c.Eq(connect.CodePermissionDenied, connect.CodeOf(call(cred.set)),
			"SetSettings over the mounted route with %s", cred.name)
	}
	c.Eq(connect.CodeUnauthenticated, connect.CodeOf(call(func(h http.Header) {})),
		"SetSettings over the mounted route with no credential")
}
