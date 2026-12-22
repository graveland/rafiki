// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/paths"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/providerkeys"
	"go.graveland.dev/rafiki/pkg/providers"
	"go.graveland.dev/rafiki/pkg/proxyenv"
	"go.graveland.dev/rafiki/pkg/server"
	"go.graveland.dev/rafiki/pkg/users"

	"github.com/multigres/testkit/assert"
)

func newResolverFixture(t *testing.T) (*Controller, *fakeProviderKeyStore, *providerKeysProxy) {
	t.Helper()
	ctrl, _ := newProviderKeyFixture(t, newFakeProviderKeyStore())
	store := ctrl.keys.store.(*fakeProviderKeyStore)
	return ctrl, store, newProviderKeysProxy(ctrl.keys, nil, slog.New(slog.DiscardHandler))
}

func TestProviderKeysProxyVerifiedChildResolution(t *testing.T) {
	c := assert.NewAborting(t)
	ctrl, store, proxy := newResolverFixture(t)
	store.add("u1", "anthropic", "acme", "sk-ant-acme", true)

	ctrl.st.Insert(&childstore.Session{
		ChildID: "c_mapped", OwnerUserID: "u1", Status: "idle",
		ProviderKeys: map[string]string{"anthropic": "acme", "openrouter": "central"},
	})
	ctrl.st.Insert(&childstore.Session{
		ChildID: "c_null", OwnerUserID: "u1", Status: "idle",
	})
	ctrl.st.Insert(&childstore.Session{
		ChildID: "c_no_provider", OwnerUserID: "u1", Status: "idle",
		ProviderKeys: map[string]string{"openrouter": "central"},
	})
	ctrl.st.Insert(&childstore.Session{
		ChildID: "c_ownerless", Status: "idle",
	})
	ctx := context.Background()

	value, id, err := proxy.ProxyKey(ctx, server.KeyCaller{ChildID: "c_mapped", OwnerUserID: "u1", Requested: "anthropic/other"}, "anthropic")
	c.NoError(err, "verified child named key")
	c.Eq("sk-ant-acme", value, "child key value")
	c.Eq("u1/anthropic/acme", id, "child key id")

	value, id, err = proxy.ProxyKey(ctx, server.KeyCaller{ChildID: "c_mapped", OwnerUserID: "u1"}, "openrouter")
	c.NoError(err, "child central entry")
	c.Eq("sk-or-central-123456", value, "central value")
	c.Eq("central", id, "central id")

	value, id, err = proxy.ProxyKey(ctx, server.KeyCaller{ChildID: "c_null", OwnerUserID: "u1"}, "anthropic")
	c.NoError(err, "NULL map means central")
	c.Eq("sk-ant-central-123456", value, "NULL map central value")
	c.Eq("central", id, "NULL map central id")

	_, _, err = proxy.ProxyKey(ctx, server.KeyCaller{ChildID: "c_no_provider", OwnerUserID: "u1"}, "anthropic")
	var missing *providerkeys.MissingError
	c.Require().True(errors.As(err, &missing), "missing provider entry must be a MissingError, got %v", err)
	c.Eq("anthropic", missing.Provider, "missing provider")
	c.Eq("", missing.Name, "no key name was selected")

	value, id, err = proxy.ProxyKey(ctx, server.KeyCaller{ChildID: "c_ownerless"}, "anthropic")
	c.NoError(err, "ownerless child uses central")
	c.Eq("sk-ant-central-123456", value, "ownerless central value")
	c.Eq("central", id, "ownerless central id")
}

func TestProviderKeysProxyDeletedChildKeyNeverFallsBack(t *testing.T) {
	c := assert.NewAborting(t)
	ctrl, store, proxy := newResolverFixture(t)
	store.add("u1", "anthropic", "acme", "sk-ant-acme", true)
	ctrl.st.Insert(&childstore.Session{
		ChildID: "c_mapped", OwnerUserID: "u1", Status: "idle",
		ProviderKeys: map[string]string{"anthropic": "acme"},
	})
	c.Require().NoError(proxy.keys.store.Delete(context.Background(), "u1", "anthropic", "acme"), "delete stored key")

	_, _, err := proxy.ProxyKey(context.Background(), server.KeyCaller{ChildID: "c_mapped", OwnerUserID: "u1"}, "anthropic")
	var missing *providerkeys.MissingError
	c.Require().True(errors.As(err, &missing), "deleted key must be MissingError, got %v", err)
	c.Eq("acme", missing.Name, "error names the deleted key")
}

func TestProviderKeysProxyUserTokenResolution(t *testing.T) {
	c := assert.NewAborting(t)
	_, store, proxy := newResolverFixture(t)
	store.add("u1", "anthropic", "acme", "sk-ant-acme", true)
	store.add("u1", "anthropic", "personal", "sk-ant-personal", false)
	store.add("u1", "openrouter", "acme", "sk-or-acme", true)
	ctx := context.Background()

	value, id, err := proxy.ProxyKey(ctx, server.KeyCaller{OwnerUserID: "u1", Requested: "anthropic/personal"}, "anthropic")
	c.NoError(err, "requested key")
	c.Eq("sk-ant-personal", value, "requested value")
	c.Eq("u1/anthropic/personal", id, "requested id")

	value, id, err = proxy.ProxyKey(ctx, server.KeyCaller{OwnerUserID: "u1"}, "anthropic")
	c.NoError(err, "owner default")
	c.Eq("sk-ant-acme", value, "default value")
	c.Eq("u1/anthropic/acme", id, "default id")

	// A Requested map that names a different provider leaves this provider to
	// the default rule.
	value, _, err = proxy.ProxyKey(ctx, server.KeyCaller{OwnerUserID: "u1", Requested: "openrouter/acme"}, "anthropic")
	c.NoError(err, "requested other provider")
	c.Eq("sk-ant-acme", value, "default applies to the unnamed provider")

	_, _, err = proxy.ProxyKey(ctx, server.KeyCaller{OwnerUserID: "u1", Requested: "anthropic/nope"}, "anthropic")
	var missing *providerkeys.MissingError
	c.Require().True(errors.As(err, &missing), "requested missing key must be MissingError, got %v", err)
	c.Eq("nope", missing.Name, "missing requested key name")

	// A user with no stored key and no central key is refused by name.
	badProxy := newProviderKeysProxy(newProviderKeys(store, func() *providers.Set {
		p := providerKeyTestSet("http://127.0.0.1:1")
		delete(p.Providers, "anthropic")
		p.Providers["anthropic"] = providers.Provider{Name: "anthropic", Kind: providers.KindAnthropic, BaseURL: "http://127.0.0.1:1", APIKeyEnv: "PK_TEST_ANTHROPIC_NONE"}
		return p
	}), nil, slog.New(slog.DiscardHandler))
	t.Setenv("PK_TEST_ANTHROPIC_NONE", "")
	_, _, err = badProxy.ProxyKey(ctx, server.KeyCaller{OwnerUserID: "u2"}, "anthropic")
	missing = nil
	c.Require().True(errors.As(err, &missing), "no key must be MissingError, got %v", err)
	c.Eq("anthropic", missing.Provider, "missing provider")
}

func TestProviderKeysProxyCentralOnlyCaller(t *testing.T) {
	c := assert.NewAborting(t)
	_, store, proxy := newResolverFixture(t)
	store.add("u1", "anthropic", "acme", "sk-ant-acme", true)
	ctx := context.Background()

	// Only the per-boot token: Requested is ignored and the central key is
	// spent, never u1's key.
	value, id, err := proxy.ProxyKey(ctx, server.KeyCaller{Requested: "anthropic/acme"}, "anthropic")
	c.NoError(err, "central only")
	c.Eq("sk-ant-central-123456", value, "central value")
	c.Eq("central", id, "central id")

	// A keyless provider needs no key.
	value, id, err = proxy.ProxyKey(ctx, server.KeyCaller{OwnerUserID: "u1"}, "local")
	c.NoError(err, "keyless provider")
	c.Eq("", value, "keyless value")
	c.Eq("central", id, "keyless id")

	// A ChatGPT-login provider takes no key.
	value, id, err = proxy.ProxyKey(ctx, server.KeyCaller{OwnerUserID: "u1"}, "chatgpt")
	c.NoError(err, "chatgpt provider")
	c.Eq("", value, "chatgpt value")
	c.Eq("central", id, "chatgpt id")
}

func TestProviderKeysManagerDeleteInUseFiltersByOwner(t *testing.T) {
	c := assert.NewAborting(t)
	ctrl, store, _ := newResolverFixture(t)
	store.add("u1", "openrouter", "acme", "sk-or-u1-acme", true)
	store.add("u2", "openrouter", "acme", "sk-or-u2-acme", true)

	ctrl.st.Insert(&childstore.Session{ChildID: "c_live_u1", OwnerUserID: "u1", Status: "idle",
		ProviderKeys: map[string]string{"openrouter": "acme"}})
	ctrl.st.Insert(&childstore.Session{ChildID: "c_live_u2", OwnerUserID: "u2", Status: "idle",
		ProviderKeys: map[string]string{"openrouter": "acme"}})
	ctrl.st.Insert(&childstore.Session{ChildID: "c_exited_u1", OwnerUserID: "u1", Status: "exited",
		ProviderKeys: map[string]string{"openrouter": "acme"}})

	mgr := newProviderKeysManager(ctrl.keys, func() []childstore.Snapshot { return ctrl.st.List() })
	ctx := context.Background()

	deleted, inUse, err := mgr.Delete(ctx, "u1", "openrouter", "acme", false)
	c.NoError(err, "refused delete")
	c.False(deleted, "delete refused")
	c.EqDeep([]string{"c_live_u1"}, inUse, "only this owner's live child is listed; another user's agent is absent")
	rows, _, _, err := mgr.List(ctx, "u1")
	c.NoError(err, "list after refusal")
	c.Len(rows, 1, "key still exists after a refused delete")

	deleted, inUse, err = mgr.Delete(ctx, "u1", "openrouter", "acme", true)
	c.NoError(err, "forced delete")
	c.True(deleted, "forced delete removes the key")
	c.EqDeep([]string{"c_live_u1"}, inUse, "forced delete still reports the user")
	rows, _, _, err = mgr.List(ctx, "u1")
	c.NoError(err, "list after delete")
	c.Len(rows, 0, "key removed")
}

func TestProviderKeysManagerMapsRowsAndRefusals(t *testing.T) {
	c := assert.NewAborting(t)
	ctrl, _, _ := newResolverFixture(t)
	mgr := newProviderKeysManager(ctrl.keys, nil)
	ctx := context.Background()

	row, err := mgr.Put(ctx, "u1", "openrouter", "acme", "sk-or-value-1234567890", true)
	c.NoError(err, "Put")
	c.Eq("openrouter", row.Provider, "provider")
	c.Eq("acme", row.Name, "name")
	c.Eq("7890", row.Hint, "hint is the last four, never the value")
	c.True(row.Default, "default")
	c.Eq(int64(1), row.Version, "version")

	rows, background, central, err := mgr.List(ctx, "u1")
	c.NoError(err, "List")
	c.Require().Len(rows, 1, "one row")
	c.Eq("7890", rows[0].Hint, "list hint")
	c.True(background, "background default")
	c.Contains(central, "anthropic", "central providers")

	c.NoError(mgr.SetDefault(ctx, "u1", "openrouter", "acme"), "SetDefault")
	c.NoError(mgr.SetBackground(ctx, "u1", false), "SetBackground")
	_, background, _, err = mgr.List(ctx, "u1")
	c.NoError(err, "List after SetBackground")
	c.False(background, "background off")

	_, err = mgr.Put(ctx, "u1", "local", "acme", "sk-or-value-1234567890", false)
	c.Error(err, "a keyless provider refuses a key")

	_, _, err = mgr.Delete(ctx, "u1", "openrouter", "absent", true)
	var missing *providerkeys.MissingError
	c.Require().True(errors.As(err, &missing), "deleting a missing key is MissingError, got %v", err)
}

func TestProviderKeysNoteConversationKeyNameFromID(t *testing.T) {
	c := assert.NewAborting(t)
	c.Eq("central", keyNameFromID("central"), "central id")
	c.Eq("acme", keyNameFromID("u1/openrouter/acme"), "named id")
	c.Eq("", keyNameFromID(""), "empty id")
}

func TestProviderKeysNoteConversationSetsOnlyMissingEntries(t *testing.T) {
	ck := assert.NewCollecting(t)
	pool := scratchPool(t)
	ctx := context.Background()
	var ownerID, convID string
	ck.Require().NoError(pool.QueryRow(ctx,
		`INSERT INTO conversations.users (username, token_sha256)
		 VALUES ('note-owner', 'note-owner-token') RETURNING id::text`).Scan(&ownerID), "insert owner")
	ck.Require().NoError(pool.QueryRow(ctx,
		`INSERT INTO conversations.conversation (origin_entrypoint, driven_by, owner_user_id, external_ref)
		 VALUES ('rafiki-claude','client',$1::uuid,'sess-ordinary') RETURNING id::text`, ownerID).Scan(&convID), "insert conversation")

	proxy := newProviderKeysProxy(nil, pool, slog.New(slog.DiscardHandler))
	proxy.NoteConversation(ctx, ownerID, convID, "openrouter", ownerID+"/openrouter/acme")
	proxy.NoteConversation(ctx, ownerID, convID, "openrouter", ownerID+"/openrouter/personal")
	proxy.NoteConversation(ctx, ownerID, convID, "anthropic", ownerID+"/anthropic/personal")

	var orName, antName string
	ck.Require().NoError(pool.QueryRow(ctx,
		`SELECT provider_keys->>'openrouter', provider_keys->>'anthropic'
		   FROM conversations.conversation WHERE id = $1::uuid`, convID).Scan(&orName, &antName), "read provider_keys")
	ck.Eq("acme", orName, "the first name written for openrouter stays")
	ck.Eq("personal", antName, "another provider merges in")
}

// NoteConversation enforces ownership and child-session exclusion in its
// UPDATE: a user token cannot write another user's or a child's conversation.
func TestProviderKeysNoteConversationRefusesForeignOwnerAndChildSessions(t *testing.T) {
	ck := assert.NewCollecting(t)
	pool := scratchPool(t)
	ctx := context.Background()
	var ownerA, ownerB string
	ck.Require().NoError(pool.QueryRow(ctx,
		`INSERT INTO conversations.users (username, token_sha256)
		 VALUES ('note-a', 'note-a-token') RETURNING id::text`).Scan(&ownerA), "insert owner A")
	ck.Require().NoError(pool.QueryRow(ctx,
		`INSERT INTO conversations.users (username, token_sha256)
		 VALUES ('note-b', 'note-b-token') RETURNING id::text`).Scan(&ownerB), "insert owner B")

	insertConv := func(owner, ref string) string {
		var id string
		ck.Require().NoError(pool.QueryRow(ctx,
			`INSERT INTO conversations.conversation (origin_entrypoint, driven_by, owner_user_id, external_ref)
			 VALUES ('rafiki-claude','client',$1::uuid,$2) RETURNING id::text`, owner, ref).Scan(&id), "insert conversation %s", ref)
		return id
	}
	readOpenRouter := func(convID string) string {
		var name string
		ck.Require().NoError(pool.QueryRow(ctx,
			`SELECT COALESCE(provider_keys->>'openrouter', '') FROM conversations.conversation WHERE id = $1::uuid`, convID).Scan(&name), "read provider_keys")
		return name
	}
	proxy := newProviderKeysProxy(nil, pool, slog.New(slog.DiscardHandler))

	foreign := insertConv(ownerA, "sess-foreign")
	proxy.NoteConversation(ctx, ownerB, foreign, "openrouter", ownerB+"/openrouter/b")
	ck.Eq("", readOpenRouter(foreign), "user B naming user A's session writes nothing")

	childByRef := insertConv(ownerA, "c_child_1:thread")
	_, err := pool.Exec(ctx, `INSERT INTO conversations.child (child_id, kind, status, spawned_at)
		VALUES ('c_child_1', 'claude', 'idle', now())`)
	ck.Require().NoError(err, "insert child row")
	proxy.NoteConversation(ctx, ownerA, childByRef, "openrouter", ownerA+"/openrouter/acme")
	ck.Eq("", readOpenRouter(childByRef), "a child session named by external_ref is untouched")

	childLinked := insertConv(ownerA, "sess-linked")
	_, err = pool.Exec(ctx, `INSERT INTO conversations.child (child_id, conversation_id, kind, status, spawned_at)
		VALUES ('c_child_2', $1::uuid, 'claude', 'idle', now())`, childLinked)
	ck.Require().NoError(err, "insert linked child row")
	proxy.NoteConversation(ctx, ownerA, childLinked, "openrouter", ownerA+"/openrouter/acme")
	ck.Eq("", readOpenRouter(childLinked), "a conversation linked to a child row is untouched")

	childExact := insertConv(ownerA, "c_child_3")
	_, err = pool.Exec(ctx, `INSERT INTO conversations.child (child_id, kind, status, spawned_at)
		VALUES ('c_child_3', 'claude', 'idle', now())`)
	ck.Require().NoError(err, "insert exact child row")
	proxy.NoteConversation(ctx, ownerA, childExact, "openrouter", ownerA+"/openrouter/acme")
	ck.Eq("", readOpenRouter(childExact), "a child id used as the external_ref is untouched")

	ordinary := insertConv(ownerA, "sess-ordinary")
	proxy.NoteConversation(ctx, ownerA, ordinary, "openrouter", ownerA+"/openrouter/acme")
	ck.Eq("acme", readOpenRouter(ordinary), "an ordinary rafiki claude session is recorded")
}

// A passthrough user-token session records an explicit empty object on a NULL
// provider_keys row; the same owner and no-child predicates still apply, and a
// later key write merges into it.
func TestProviderKeysNoteConversationPassthroughRecordsEmptySelection(t *testing.T) {
	ck := assert.NewCollecting(t)
	pool := scratchPool(t)
	ctx := context.Background()
	var ownerA, ownerB string
	ck.Require().NoError(pool.QueryRow(ctx,
		`INSERT INTO conversations.users (username, token_sha256)
		 VALUES ('empty-a', 'empty-a-token') RETURNING id::text`).Scan(&ownerA), "insert owner A")
	ck.Require().NoError(pool.QueryRow(ctx,
		`INSERT INTO conversations.users (username, token_sha256)
		 VALUES ('empty-b', 'empty-b-token') RETURNING id::text`).Scan(&ownerB), "insert owner B")

	insertConv := func(owner, ref string) string {
		var id string
		ck.Require().NoError(pool.QueryRow(ctx,
			`INSERT INTO conversations.conversation (origin_entrypoint, driven_by, owner_user_id, external_ref)
			 VALUES ('rafiki-claude','client',$1::uuid,$2) RETURNING id::text`, owner, ref).Scan(&id), "insert conversation %s", ref)
		return id
	}
	readRaw := func(convID string) string {
		var raw string
		ck.Require().NoError(pool.QueryRow(ctx,
			`SELECT COALESCE(provider_keys::text, 'NULL') FROM conversations.conversation WHERE id = $1::uuid`, convID).Scan(&raw), "read raw provider_keys")
		return raw
	}
	proxy := newProviderKeysProxy(nil, pool, slog.New(slog.DiscardHandler))

	passthrough := insertConv(ownerA, "sess-passthrough")
	proxy.NoteConversation(ctx, ownerA, passthrough, "", "")
	ck.Eq("{}", readRaw(passthrough), "a passthrough user-token session records an explicit empty selection")
	proxy.NoteConversation(ctx, ownerA, passthrough, "openrouter", ownerA+"/openrouter/acme")
	var orName string
	ck.Require().NoError(pool.QueryRow(ctx,
		`SELECT COALESCE(provider_keys->>'openrouter', '') FROM conversations.conversation WHERE id = $1::uuid`, passthrough).Scan(&orName), "read openrouter name")
	ck.Eq("acme", orName, "a later key write merges into the empty selection")

	foreign := insertConv(ownerA, "sess-foreign-empty")
	proxy.NoteConversation(ctx, ownerB, foreign, "", "")
	ck.Eq("NULL", readRaw(foreign), "user B's empty write does not touch user A's conversation")

	child := insertConv(ownerA, "c_child_empty")
	_, err := pool.Exec(ctx, `INSERT INTO conversations.child (child_id, kind, status, spawned_at)
		VALUES ('c_child_empty', 'claude', 'idle', now())`)
	ck.Require().NoError(err, "insert child row")
	proxy.NoteConversation(ctx, ownerA, child, "", "")
	ck.Eq("NULL", readRaw(child), "a child session gets no empty selection")
}

// ChildTokenProof returns the row's stored owner, never an ancestor's
// attribution owner.
func TestChildTokenProofUsesStoredOwnerNotAncestor(t *testing.T) {
	c := assert.NewAborting(t)
	ctrl := newTestController(t)
	ctrl.st.Insert(&childstore.Session{
		ChildID: "c_parent", OwnerUserID: "u_parent", Status: "idle",
	})
	ctrl.st.Insert(&childstore.Session{
		ChildID: "c_ownerless", OwnerUserID: "", Status: "idle",
		Labels: map[string]string{"rafiki/parent": "c_parent"},
	})
	ctrl.st.Insert(&childstore.Session{
		ChildID: "c_owned", OwnerUserID: "u_stored", Status: "idle",
		Labels: map[string]string{"rafiki/parent": "c_parent"},
	})

	child, owner, ok, err := ctrl.ChildTokenProof(ctrl.mintMCPToken("c_ownerless"))
	c.Require().NoError(err, "ownerless child proof")
	c.True(ok, "ownerless child resolves")
	c.Eq("c_ownerless", child, "child")
	c.Eq("", owner, "an ownerless child never borrows an ancestor's owner")

	child, owner, ok, err = ctrl.ChildTokenProof(ctrl.mintMCPToken("c_owned"))
	c.Require().NoError(err, "owned child proof")
	c.True(ok, "owned child resolves")
	c.Eq("c_owned", child, "child")
	c.Eq("u_stored", owner, "the row's stored owner")
}

func proxyFaceTestSet(primaryURL, openrouterURL string) *providers.Set {
	return &providers.Set{
		DefaultProvider: "anthropic",
		Providers: map[string]providers.Provider{
			"anthropic":  {Name: "anthropic", Kind: providers.KindAnthropic, BaseURL: primaryURL, APIKeyEnv: "PK_TEST_ANTHROPIC"},
			"openrouter": {Name: "openrouter", Kind: providers.KindAnthropicOpenRouter, BaseURL: openrouterURL, APIKeyEnv: "PK_TEST_OPENROUTER"},
		},
	}
}

func postMessages(t *testing.T, url, token string, headers map[string]string) (int, string) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, url+"/v1/messages",
		strings.NewReader(`{"model":"claude-haiku-4-5","messages":[{"role":"user","content":"hi"}]}`))
	assert.NewAborting(t).NoError(err, "new request")
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	assert.NewAborting(t).NoError(err, "do request")
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(body)
}

func TestProxyFaceSpendsTheVerifiedChildsKey(t *testing.T) {
	c := assert.NewAborting(t)
	t.Setenv("PK_TEST_ANTHROPIC", "sk-ant-central-123456")
	t.Setenv("PK_TEST_OPENROUTER", "sk-or-central-123456")

	var mu sync.Mutex
	seen := map[string]int{}
	primary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := r.Header.Get("x-api-key")
		mu.Lock()
		seen[key]++
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"type":"message","content":[],"stop_reason":"end_turn","usage":{"input_tokens":1,"output_tokens":1}}`)
	}))
	defer primary.Close()
	orSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"type":"message","content":[],"stop_reason":"end_turn","usage":{"input_tokens":1,"output_tokens":1}}`)
	}))
	defer orSrv.Close()

	set := proxyFaceTestSet(primary.URL, orSrv.URL)
	store := newFakeProviderKeyStore()
	store.add("u_A", "anthropic", "acme", "sk-ant-a-acme", true)
	store.add("u_B", "anthropic", "bmine", "sk-ant-b", true)
	ctrl := newTestController(t)
	ctrl.providers = set
	pk := newProviderKeys(store, func() *providers.Set { return set })
	ctrl.SetProviderKeys(pk)
	ctrl.st.Insert(&childstore.Session{
		ChildID: "c_A", OwnerUserID: "u_A", Status: "idle",
		ProviderKeys: map[string]string{"anthropic": "acme", "openrouter": "central"},
	})
	ctrl.st.Insert(&childstore.Session{
		ChildID: "c_B", OwnerUserID: "u_B", Status: "idle",
		ProviderKeys: map[string]string{"anthropic": "bmine", "openrouter": "central"},
	})
	tokA := ctrl.mintMCPToken("c_A")

	face, err := startProxyFace(t.Context(), faceOptions{
		Providers:    set,
		ProviderKeys: pk,
		Listen:       "127.0.0.1:0",
		Logger:       slog.New(slog.DiscardHandler),
		Users:        fakeUserStore{token: "rfk_user", id: users.Identity{UserID: "u_A"}},
	})
	c.Require().NoError(err, "startProxyFace")
	defer face.Close(t.Context())
	face.TokenAuth.SetChildOwnerLookup(ctrl.OwnerUserIDForChild)
	face.TokenAuth.SetChildTokenProofLookup(ctrl.ChildTokenProof)

	// Child A with B's session is 403.
	code, body := postMessages(t, face.URL, face.Token, map[string]string{
		proxyenv.ChildTokenHeader: tokA,
		"X-Rafiki-Session":        "c_B",
	})
	c.Eq(http.StatusForbidden, code, "child A naming B's session")
	c.StrContains(body, "does not match", "mismatch refusal")

	// Child A with its own proof spends its own key.
	code, body = postMessages(t, face.URL, face.Token, map[string]string{
		proxyenv.ChildTokenHeader: tokA,
		"X-Rafiki-Session":        "c_A",
	})
	c.Require().Eq(http.StatusOK, code, "child A request: %s", body)

	// The per-boot token alone, naming B's session, spends central and never
	// B's key.
	code, body = postMessages(t, face.URL, face.Token, map[string]string{
		"X-Rafiki-Session": "c_B",
	})
	c.Require().Eq(http.StatusOK, code, "per-boot request: %s", body)

	// A user token naming a key spends it, and an explicit header beats the
	// owner's default.
	code, body = postMessages(t, face.URL, "rfk_user", map[string]string{
		proxyenv.ProviderKeyHeader: "anthropic/acme",
	})
	c.Require().Eq(http.StatusOK, code, "user token request: %s", body)

	mu.Lock()
	defer mu.Unlock()
	c.Eq(2, seen["sk-ant-a-acme"], "A's key spent for child A and the user token")
	c.Eq(1, seen["sk-ant-central-123456"], "the per-boot alone spent central")
	c.Eq(0, seen["sk-ant-b"], "B's key never spent")
}

func TestProxyFaceChildTokenAndNoCentralStillServesKeyedChild(t *testing.T) {
	c := assert.NewAborting(t)
	t.Setenv("PK_TEST_ANTHROPIC", "")
	t.Setenv("PK_TEST_OPENROUTER", "")
	var gotKey, gotAuth string
	primary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotKey = r.Header.Get("x-api-key")
		gotAuth = r.Header.Get("Authorization")
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"type":"message","content":[],"stop_reason":"end_turn","usage":{"input_tokens":1,"output_tokens":1}}`)
	}))
	defer primary.Close()
	orSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"type":"message","content":[],"stop_reason":"end_turn","usage":{"input_tokens":1,"output_tokens":1}}`)
	}))
	defer orSrv.Close()

	set := proxyFaceTestSet(primary.URL, orSrv.URL)
	store := newFakeProviderKeyStore()
	store.add("u_A", "anthropic", "acme", "sk-ant-a-acme", true)
	ctrl := newTestController(t)
	ctrl.providers = set
	pk := newProviderKeys(store, func() *providers.Set { return set })
	ctrl.SetProviderKeys(pk)
	ctrl.st.Insert(&childstore.Session{
		ChildID: "c_A", OwnerUserID: "u_A", Status: "idle",
		ProviderKeys: map[string]string{"anthropic": "acme"},
	})
	tokA := ctrl.mintMCPToken("c_A")
	face, err := startProxyFace(t.Context(), faceOptions{
		Providers: set, ProviderKeys: pk, Listen: "127.0.0.1:0",
		Logger: slog.New(slog.DiscardHandler),
		Users:  fakeUserStore{token: "rfk_user", id: users.Identity{UserID: "u_A"}},
	})
	c.Require().NoError(err, "startProxyFace")
	defer face.Close(t.Context())
	face.TokenAuth.SetChildOwnerLookup(ctrl.OwnerUserIDForChild)
	face.TokenAuth.SetChildTokenProofLookup(ctrl.ChildTokenProof)

	code, body := postMessages(t, face.URL, face.Token, map[string]string{
		proxyenv.ChildTokenHeader: tokA,
		"X-Rafiki-Session":        "c_A",
	})
	c.Require().Eq(http.StatusOK, code, "keyed child with no central key: %s", body)
	c.Eq("sk-ant-a-acme", gotKey, "child key")

	// A keyed user token still works with no central key anywhere.
	code, body = postMessages(t, face.URL, "rfk_user", map[string]string{
		proxyenv.ProviderKeyHeader: "anthropic/acme",
	})
	c.Require().Eq(http.StatusOK, code, "keyed user token with no central key: %s", body)
	c.Eq("sk-ant-a-acme", gotKey, "user key")

	// A passthrough child forwards its own credential and resolves nothing.
	passReq, perr := http.NewRequestWithContext(t.Context(), http.MethodPost, face.URL+"/v1/messages",
		strings.NewReader(`{"model":"claude-haiku-4-5","messages":[{"role":"user","content":"hi"}]}`))
	c.NoError(perr, "build passthrough request")
	passReq.Header.Set("Content-Type", "application/json")
	passReq.Header.Set("X-Rafiki-Token", face.Token)
	passReq.Header.Set("Authorization", "Bearer sk-ant-caller-credential")
	passReq.Header.Set(proxyenv.ChildTokenHeader, tokA)
	passReq.Header.Set("X-Rafiki-Session", "c_A")
	passResp, perr := http.DefaultClient.Do(passReq)
	c.Require().NoError(perr, "do passthrough")
	passBody, _ := io.ReadAll(passResp.Body)
	passResp.Body.Close()
	c.Require().Eq(http.StatusOK, passResp.StatusCode, "passthrough child with no central key: %s", passBody)
	c.Eq("Bearer sk-ant-caller-credential", gotAuth, "caller credential forwarded")
	c.Eq("", gotKey, "no daemon key attached on passthrough")

	// A per-boot request with no child proof has no central key: 401 naming
	// the provider.
	code, body = postMessages(t, face.URL, face.Token, map[string]string{
		"X-Rafiki-Session": "c_A",
	})
	c.Eq(http.StatusUnauthorized, code, "no central key refuses the unproved caller")
	c.StrContains(body, "no API key for anthropic", "MissingError text")
}

// The local subprocess claude launch carries the per-child proof header built
// from the RAFIKI_MCP_TOKEN secret it was minted.
func TestProxyChildEnvClaudeCarriesChildProofHeader(t *testing.T) {
	c := assert.NewAborting(t)
	t.Setenv(paths.URL, "")
	ctl := &Controller{proxyURL: "http://localhost:8035", proxyToken: "tok"}
	env, _ := ctl.proxyChildEnv(protocol.SpawnRequest{Kind: protocol.KindClaude, Model: "glm-5.2"}, "c_abc")
	envMap := envKeys(env)
	c.NotEq("", envMap["RAFIKI_MCP_TOKEN"], "per-child MCP secret")
	c.StrContains(envMap["ANTHROPIC_CUSTOM_HEADERS"], proxyenv.ChildTokenHeader+": "+envMap["RAFIKI_MCP_TOKEN"], "the proxy proof header must carry the per-child secret")
}
