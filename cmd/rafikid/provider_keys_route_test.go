// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"

	"go.graveland.dev/rafiki/pkg/connectapi"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/gen/rafiki/v1/rafikiv1connect"
	"go.graveland.dev/rafiki/pkg/presets"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/server"
	"go.graveland.dev/rafiki/pkg/users"

	"github.com/multigres/testkit/assert"
)

// routeProviderKeys is a connectapi.ProviderKeyManager for the mounted-route
// test. It records the owner the handler passed and answers a row whose hint is
// the last four characters, never the value.
type routeProviderKeys struct {
	owner   string
	value   string
	putCall int
	calls   int
}

func (m *routeProviderKeys) Put(_ context.Context, owner, provider, name, value string, makeDefault bool) (connectapi.ProviderKeyRow, error) {
	m.owner, m.value = owner, value
	m.putCall++
	m.calls++
	now := time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC)
	return connectapi.ProviderKeyRow{
		Provider: provider, Name: name, Hint: value[len(value)-4:], Default: makeDefault,
		Version: 1, CreatedAt: now, UpdatedAt: now,
	}, nil
}

func (m *routeProviderKeys) List(_ context.Context, owner string) ([]connectapi.ProviderKeyRow, bool, []string, error) {
	m.owner = owner
	m.calls++
	return []connectapi.ProviderKeyRow{{
		Provider: "openrouter", Name: "acme", Hint: "6789", Default: true, Version: 2,
	}}, true, []string{"anthropic"}, nil
}

func (m *routeProviderKeys) SetDefault(context.Context, string, string, string) error {
	m.calls++
	return nil
}

func (m *routeProviderKeys) Delete(context.Context, string, string, string, bool) (bool, []string, error) {
	m.calls++
	return true, nil, nil
}

func (m *routeProviderKeys) SetBackground(context.Context, string, bool) error {
	m.calls++
	return nil
}

// routePresets is a connectapi.PresetManager whose record carries a provider
// key selection.
type routePresets struct{}

func (routePresets) ListPresets(context.Context, string) ([]presets.Record, error) {
	return []presets.Record{{
		ID: 1, Name: "seat", Kind: presets.KindFundi,
		ProviderKeys: map[string]string{"openrouter": "acme"},
	}}, nil
}

func (routePresets) GetPreset(context.Context, string, bool) ([]presets.Record, error) {
	return []presets.Record{{
		ID: 1, Name: "seat", Kind: presets.KindFundi,
		ProviderKeys: map[string]string{"openrouter": "acme"},
	}}, nil
}

func (routePresets) PutPreset(_ context.Context, spec presets.Spec) (presets.Record, error) {
	return spec.Record(), nil
}

func (routePresets) DeletePreset(context.Context, string) error { return nil }

// routeChildren is a connectapi.ChildLister whose summary carries a provider
// key selection.
type routeChildren struct{}

func (routeChildren) ListChildren([]string) []protocol.ChildSummary {
	return []protocol.ChildSummary{{
		ChildID: "c_child", Name: "scout", Kind: "fundi", Status: "idle",
		ProviderKeys: map[string]string{"openrouter": "acme"},
	}}
}

func (routeChildren) GetClosedChild(context.Context, string) (protocol.ChildSummary, bool, error) {
	return protocol.ChildSummary{}, false, nil
}

func (routeChildren) GetChild(childID string) (protocol.ChildSummary, bool) {
	if childID != "c_child" {
		return protocol.ChildSummary{}, false
	}
	return protocol.ChildSummary{
		ChildID: "c_child", Name: "scout", Kind: "fundi", Status: "idle",
		ProviderKeys: map[string]string{"openrouter": "acme"},
	}, true
}

// providerKeysRoute mounts the Control service through connectControlRoute and
// the real proxy-face auth middleware, so a per-child credential and a user
// credential resolve exactly as they do on the daemon's proxy face.
func providerKeysRoute(t *testing.T, srv *connectapi.Server) rafikiv1connect.ControlClient {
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
	h := &server.Handler{}
	h.ControlPath, h.Control = connectControlRoute(srv, newStreamRegistry(), nil)
	mux := http.NewServeMux()
	h.Mount(mux, auth.Middleware)
	ts := httptest.NewServer(mux)
	t.Cleanup(ts.Close)
	return rafikiv1connect.NewControlClient(epochClient(ts.Client()), ts.URL)
}

func newRouteServer(m *routeProviderKeys) *connectapi.Server {
	s := connectapi.NewServer(nil)
	s.SetPresetManager(routePresets{})
	s.SetChildLister(routeChildren{})
	if m != nil {
		s.SetProviderKeyManager(m)
	}
	return s
}

// TestProviderKeyNamesHiddenOnMountedRoute drives the key-name withholding
// through the mounted route: a per-child credential sees no provider key names
// in ListPresets/GetPreset/GetChild/ListChildren, while a user credential does.
func TestProviderKeyNamesHiddenOnMountedRoute(t *testing.T) {
	c := assert.NewCollecting(t)
	srv := newRouteServer(nil)
	client := providerKeysRoute(t, srv)
	ctx := context.Background()

	user := func(h http.Header) { h.Set("Authorization", "Bearer "+proxyUserToken) }
	child := func(h http.Header) { h.Set("Authorization", "Bearer "+proxyChildToken) }

	wantKeys := map[string]string{"openrouter": "acme"}

	checkPresets := func(t *testing.T, set func(http.Header), see bool) {
		t.Helper()
		list := connect.NewRequest(&rafikiv1.ListPresetsRequest{})
		set(list.Header())
		resp, err := client.ListPresets(ctx, list)
		c.Require().NoError(err, "ListPresets")
		c.Require().Len(resp.Msg.GetRows(), 1, "ListPresets rows")
		if see {
			c.EqDeep(wantKeys, resp.Msg.GetRows()[0].GetProviderKeys().GetKeys(), "ListPresets provider_keys")
		} else {
			c.Nil(resp.Msg.GetRows()[0].GetProviderKeys(), "ListPresets must withhold provider_keys from a child credential")
		}

		get := connect.NewRequest(&rafikiv1.GetPresetRequest{Name: "seat"})
		set(get.Header())
		resp2, err := client.GetPreset(ctx, get)
		c.Require().NoError(err, "GetPreset")
		c.Require().Len(resp2.Msg.GetRows(), 1, "GetPreset rows")
		if see {
			c.EqDeep(wantKeys, resp2.Msg.GetRows()[0].GetProviderKeys().GetKeys(), "GetPreset provider_keys")
		} else {
			c.Nil(resp2.Msg.GetRows()[0].GetProviderKeys(), "GetPreset must withhold provider_keys from a child credential")
		}
	}

	checkChildren := func(t *testing.T, set func(http.Header), see bool) {
		t.Helper()
		one := connect.NewRequest(&rafikiv1.GetChildRequest{ChildId: "c_child"})
		set(one.Header())
		resp, err := client.GetChild(ctx, one)
		c.Require().NoError(err, "GetChild")
		if see {
			c.EqDeep(wantKeys, resp.Msg.GetChild().GetProviderKeys().GetKeys(), "GetChild provider_keys")
		} else {
			c.Nil(resp.Msg.GetChild().GetProviderKeys(), "GetChild must withhold provider_keys from a child credential")
		}

		all := connect.NewRequest(&rafikiv1.ListChildrenRequest{})
		set(all.Header())
		resp2, err := client.ListChildren(ctx, all)
		c.Require().NoError(err, "ListChildren")
		c.Require().Len(resp2.Msg.GetChildren(), 1, "ListChildren children")
		if see {
			c.EqDeep(wantKeys, resp2.Msg.GetChildren()[0].GetProviderKeys().GetKeys(), "ListChildren provider_keys")
		} else {
			c.Nil(resp2.Msg.GetChildren()[0].GetProviderKeys(), "ListChildren must withhold provider_keys from a child credential")
		}
	}

	t.Run("per-child credential", func(t *testing.T) {
		checkPresets(t, child, false)
		checkChildren(t, child, false)
	})
	t.Run("user credential", func(t *testing.T) {
		checkPresets(t, user, true)
		checkChildren(t, user, true)
	})
}

// TestProviderKeyRPCsOnMountedRoute pins the namedUser gate end to end: a
// per-child credential is refused PermissionDenied on the provider-key verbs
// before any handler or manager runs, and a user credential reaches the wired
// manager with its own owner. No response carries the submitted value.
func TestProviderKeyRPCsOnMountedRoute(t *testing.T) {
	c := assert.NewCollecting(t)
	m := &routeProviderKeys{}
	client := providerKeysRoute(t, newRouteServer(m))
	ctx := context.Background()
	value := "sk-route-value-never-echoed-9876"

	put := func(set func(http.Header), val string) (*rafikiv1.PutProviderKeyResponse, error) {
		req := connect.NewRequest(&rafikiv1.PutProviderKeyRequest{
			Provider: "openrouter", Name: "acme", Value: val, MakeDefault: true,
		})
		set(req.Header())
		resp, err := client.PutProviderKey(ctx, req)
		if err != nil {
			return nil, err
		}
		return resp.Msg, nil
	}

	// Per-child credential: refused at the policy gate, never reaching the
	// manager.
	child := func(h http.Header) { h.Set("Authorization", "Bearer "+proxyChildToken) }
	_, err := put(child, value)
	c.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "PutProviderKey with a per-child credential")
	list := connect.NewRequest(&rafikiv1.ListProviderKeysRequest{})
	child(list.Header())
	_, err = client.ListProviderKeys(ctx, list)
	c.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "ListProviderKeys with a per-child credential")
	c.Eq(0, m.calls, "no manager call from a child credential")

	// Per-boot credential shapes are refused the same way.
	for _, cred := range childCredentials() {
		req := connect.NewRequest(&rafikiv1.SetBackgroundSpendRequest{Enabled: true})
		cred.set(req.Header())
		_, err := client.SetBackgroundSpend(ctx, req)
		c.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "SetBackgroundSpend with %s", cred.name)
	}

	// User credential: reaches the manager under the caller's own user id.
	user := func(h http.Header) { h.Set("Authorization", "Bearer "+proxyUserToken) }
	resp, err := put(user, value)
	c.Require().NoError(err, "PutProviderKey with a user credential")
	c.Eq("u1", m.owner, "owner must be the authenticated user id")
	c.Eq(value, m.value, "value reaches the manager")
	c.Require().NotNil(resp.GetRow(), "row")
	c.Eq("9876", resp.GetRow().GetHint(), "hint is the last four characters")
	c.False(strings.Contains(fmt.Sprintf("%v", resp), value), "the response must not contain the submitted value")

	listReq := connect.NewRequest(&rafikiv1.ListProviderKeysRequest{})
	user(listReq.Header())
	listResp, err := client.ListProviderKeys(ctx, listReq)
	c.Require().NoError(err, "ListProviderKeys with a user credential")
	c.Eq("u1", m.owner, "owner must be the authenticated user id")
	c.True(listResp.Msg.GetBackgroundSpend(), "background_spend")
	c.EqDeep([]string{"anthropic"}, listResp.Msg.GetCentralProviders(), "central_providers")
	c.Require().Len(listResp.Msg.GetRows(), 1, "rows")
}

// TestProviderKeyRPCsChildRefusedBeforeWiring pins that the refusal for a child
// credential is the gate's, not the handler's Unavailable: a daemon whose
// provider-key manager is not yet wired still answers PermissionDenied to a
// child credential, and a named user gets Unavailable.
func TestProviderKeyRPCsChildRefusedBeforeWiring(t *testing.T) {
	c := assert.NewCollecting(t)
	client := providerKeysRoute(t, newRouteServer(nil))
	ctx := context.Background()

	list := connect.NewRequest(&rafikiv1.ListProviderKeysRequest{})
	list.Header().Set("Authorization", "Bearer "+proxyChildToken)
	_, err := client.ListProviderKeys(ctx, list)
	c.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "child with an unwired manager")

	userList := connect.NewRequest(&rafikiv1.ListProviderKeysRequest{})
	userList.Header().Set("Authorization", "Bearer "+proxyUserToken)
	_, err = client.ListProviderKeys(ctx, userList)
	c.Eq(connect.CodeUnavailable, connect.CodeOf(err), "user with an unwired manager")
}
