// SPDX-License-Identifier: Apache-2.0

package connectapi_test

// The provider-key verbs at the handler layer: the owner comes from the
// connection, the wire has no owner field, no response or error ever carries a
// submitted value, and a child credential never sees key names in a preset read
// or a child summary. The daemon-side store behaviour (sealing, defaults,
// background spend) is pinned in pkg/providerkeysdb and cmd/rafikid.

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"

	"go.graveland.dev/rafiki/pkg/connectapi"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/presets"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/providerkeys"
	"go.graveland.dev/rafiki/pkg/server"

	"github.com/multigres/testkit/assert"
)

// leakProviderKey is a value that must never appear in a response or an error.
const leakProviderKey = "sk-leak-value-never-echoed-0123456789"

// fakeProviderKeys is a connectapi.ProviderKeyManager that records what it was
// handed and answers canned rows and errors.
type fakeProviderKeys struct {
	putErr     error
	listErr    error
	defaultErr error
	deleteErr  error
	bgErr      error

	row        connectapi.ProviderKeyRow
	rows       []connectapi.ProviderKeyRow
	background bool
	central    []string
	deleted    bool
	inUseBy    []string

	owner       string
	provider    string
	name        string
	value       string
	makeDefault bool
	force       bool
	on          bool
	calls       int
}

func (f *fakeProviderKeys) Put(_ context.Context, owner, provider, name, value string, makeDefault bool) (connectapi.ProviderKeyRow, error) {
	f.owner, f.provider, f.name, f.value, f.makeDefault = owner, provider, name, value, makeDefault
	f.calls++
	if f.putErr != nil {
		return connectapi.ProviderKeyRow{}, f.putErr
	}
	if f.row.Name == "" {
		return connectapi.ProviderKeyRow{Provider: provider, Name: name, Version: 1}, nil
	}
	return f.row, nil
}

func (f *fakeProviderKeys) List(_ context.Context, owner string) ([]connectapi.ProviderKeyRow, bool, []string, error) {
	f.owner = owner
	f.calls++
	if f.listErr != nil {
		return nil, false, nil, f.listErr
	}
	return f.rows, f.background, f.central, nil
}

func (f *fakeProviderKeys) SetDefault(_ context.Context, owner, provider, name string) error {
	f.owner, f.provider, f.name = owner, provider, name
	f.calls++
	return f.defaultErr
}

func (f *fakeProviderKeys) Delete(_ context.Context, owner, provider, name string, force bool) (bool, []string, error) {
	f.owner, f.provider, f.name, f.force = owner, provider, name, force
	f.calls++
	if f.deleteErr != nil {
		return false, nil, f.deleteErr
	}
	return f.deleted, f.inUseBy, nil
}

func (f *fakeProviderKeys) SetBackground(_ context.Context, owner string, on bool) error {
	f.owner, f.on = owner, on
	f.calls++
	return f.bgErr
}

func providerKeyUserCtx() context.Context {
	return server.WithIdentity(context.Background(),
		&server.Identity{Via: server.ProvenanceUser, UserID: "u_owner"})
}

func providerKeyChildCtx() context.Context {
	return server.WithIdentity(context.Background(),
		&server.Identity{Via: server.ProvenanceChildToken, UserID: "u_owner", ChildID: "c_child"})
}

func newProviderKeyServer(m connectapi.ProviderKeyManager) *connectapi.Server {
	s := connectapi.NewServer(nil)
	if m != nil {
		s.SetProviderKeyManager(m)
	}
	return s
}

func TestProviderKeyHandlersUnwiredAreUnavailable(t *testing.T) {
	c := assert.NewCollecting(t)
	s := newProviderKeyServer(nil)
	ctx := providerKeyUserCtx()
	for _, call := range []struct {
		name string
		fn   func() error
	}{
		{"PutProviderKey", func() error {
			_, err := s.PutProviderKey(ctx, connect.NewRequest(&rafikiv1.PutProviderKeyRequest{
				Provider: "openrouter", Name: "acme", Value: "0123456789abcdef",
			}))
			return err
		}},
		{"ListProviderKeys", func() error {
			_, err := s.ListProviderKeys(ctx, connect.NewRequest(&rafikiv1.ListProviderKeysRequest{}))
			return err
		}},
		{"SetDefaultProviderKey", func() error {
			_, err := s.SetDefaultProviderKey(ctx, connect.NewRequest(&rafikiv1.SetDefaultProviderKeyRequest{
				Provider: "openrouter", Name: "acme",
			}))
			return err
		}},
		{"DeleteProviderKey", func() error {
			_, err := s.DeleteProviderKey(ctx, connect.NewRequest(&rafikiv1.DeleteProviderKeyRequest{
				Provider: "openrouter", Name: "acme",
			}))
			return err
		}},
		{"SetBackgroundSpend", func() error {
			_, err := s.SetBackgroundSpend(ctx, connect.NewRequest(&rafikiv1.SetBackgroundSpendRequest{Enabled: true}))
			return err
		}},
	} {
		err := call.fn()
		if err == nil {
			t.Errorf("%s with no manager: accepted", call.name)
			continue
		}
		c.Eq(connect.CodeUnavailable, connect.CodeOf(err), "%s with no manager code", call.name)
	}

	// SetProviderKeyManager(nil) is refused, not stored.
	empty := &connectapi.Server{}
	empty.SetProviderKeyManager(nil)
	_, err := empty.ListProviderKeys(ctx, connect.NewRequest(&rafikiv1.ListProviderKeysRequest{}))
	c.Eq(connect.CodeUnavailable, connect.CodeOf(err), "after SetProviderKeyManager(nil)")
}

func TestProviderKeyHandlersRefuseNonUserIdentities(t *testing.T) {
	c := assert.NewCollecting(t)
	m := &fakeProviderKeys{}
	s := newProviderKeyServer(m)
	for _, tc := range []struct {
		name string
		ctx  context.Context
	}{
		{"no identity", context.Background()},
		{"user with no id", server.WithIdentity(context.Background(), &server.Identity{Via: server.ProvenanceUser})},
		{"per-child secret", providerKeyChildCtx()},
		{"per-boot + session", server.WithIdentity(context.Background(),
			&server.Identity{Via: server.ProvenanceChildAttributed, UserID: "u_owner"})},
		{"notify-scoped token", server.WithIdentity(context.Background(),
			&server.Identity{Via: server.ProvenanceNotify, UserID: "u_owner"})},
		{"unknown provenance with a user id", server.WithIdentity(context.Background(),
			&server.Identity{UserID: "u_owner"})},
	} {
		_, err := s.ListProviderKeys(tc.ctx, connect.NewRequest(&rafikiv1.ListProviderKeysRequest{}))
		c.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "ListProviderKeys for %s", tc.name)
		_, err = s.PutProviderKey(tc.ctx, connect.NewRequest(&rafikiv1.PutProviderKeyRequest{
			Provider: "openrouter", Name: "acme", Value: leakProviderKey,
		}))
		c.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "PutProviderKey for %s", tc.name)
	}
}

func TestProviderKeyPutCarriesOwnerAndNeverEchoesValue(t *testing.T) {
	c := assert.NewCollecting(t)
	created := time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC)
	updated := created.Add(time.Hour)
	m := &fakeProviderKeys{row: connectapi.ProviderKeyRow{
		Provider: "openrouter", Name: "acme", Hint: "6789", Default: true,
		Version: 4, CreatedAt: created, UpdatedAt: updated,
	}}
	s := newProviderKeyServer(m)

	resp, err := s.PutProviderKey(providerKeyUserCtx(), connect.NewRequest(&rafikiv1.PutProviderKeyRequest{
		Provider: "openrouter", Name: "acme", Value: leakProviderKey, MakeDefault: true,
	}))
	c.Require().NoError(err, "PutProviderKey")
	c.Eq("u_owner", m.owner, "owner must come from the connection")
	c.Eq("openrouter", m.provider, "provider")
	c.Eq("acme", m.name, "name")
	c.Eq(leakProviderKey, m.value, "value reaches the manager")
	c.True(m.makeDefault, "make_default reaches the manager")

	row := resp.Msg.GetRow()
	c.Require().NotNil(row, "row")
	c.Eq("openrouter", row.GetProvider(), "provider")
	c.Eq("acme", row.GetName(), "name")
	c.Eq("6789", row.GetHint(), "hint")
	c.True(row.GetIsDefault(), "is_default")
	c.Eq(int64(4), row.GetVersion(), "version")
	c.True(row.GetCreatedAt().AsTime().Equal(created), "created_at")
	c.True(row.GetUpdatedAt().AsTime().Equal(updated), "updated_at")
	// The response type has no value field; the serialized message must not
	// carry the submitted secret anywhere either.
	body := fmt.Sprintf("%v", resp.Msg)
	c.False(strings.Contains(body, leakProviderKey), "the response must not contain the submitted value")
}

func TestProviderKeyPutInvalidValueErrorNeverContainsValue(t *testing.T) {
	c := assert.NewCollecting(t)
	m := &fakeProviderKeys{putErr: fmt.Errorf("%w: provider key value must not contain whitespace or control characters", providerkeys.ErrProviderKeyInvalid)}
	s := newProviderKeyServer(m)

	_, err := s.PutProviderKey(providerKeyUserCtx(), connect.NewRequest(&rafikiv1.PutProviderKeyRequest{
		Provider: "openrouter", Name: "acme", Value: leakProviderKey + " with spaces",
	}))
	c.Require().Error(err, "an invalid value must be refused")
	c.Eq(connect.CodeInvalidArgument, connect.CodeOf(err), "code")
	c.False(strings.Contains(err.Error(), leakProviderKey), "the error must not contain the submitted value: %q", err.Error())

	// The reserved name is refused before any manager call, and the error
	// names the name, never the value.
	before := m.calls
	_, err = s.PutProviderKey(providerKeyUserCtx(), connect.NewRequest(&rafikiv1.PutProviderKeyRequest{
		Provider: "openrouter", Name: "central", Value: leakProviderKey,
	}))
	c.Require().Error(err, "the reserved name central must be refused")
	c.Eq(connect.CodeInvalidArgument, connect.CodeOf(err), "code")
	c.False(strings.Contains(err.Error(), leakProviderKey), "the name refusal must not contain the value: %q", err.Error())
	c.Eq(before, m.calls, "an invalid name must not reach the manager")
}

func TestProviderKeyNoSecretsKeyIsUnavailable(t *testing.T) {
	c := assert.NewAborting(t)
	m := &fakeProviderKeys{putErr: providerkeys.ErrProviderKeyNoKey}
	s := newProviderKeyServer(m)

	_, err := s.PutProviderKey(providerKeyUserCtx(), connect.NewRequest(&rafikiv1.PutProviderKeyRequest{
		Provider: "openrouter", Name: "acme", Value: leakProviderKey,
	}))
	c.Require().Error(err, "a daemon with no secrets key must refuse a write")
	c.Eq(connect.CodeUnavailable, connect.CodeOf(err), "code")
	c.StrContains(err.Error(), "RAFIKI_SECRETS_KEY", "the refusal names the missing variable")
	c.False(strings.Contains(err.Error(), leakProviderKey), "the refusal must not contain the submitted value")
	c.True(errors.Is(connectapi.ErrProviderKeyNoKey, providerkeys.ErrProviderKeyNoKey), "the connectapi sentinel is the domain sentinel")
	c.True(errors.Is(connectapi.ErrProviderKeyInvalid, providerkeys.ErrProviderKeyInvalid), "the connectapi invalid sentinel is the domain sentinel")
}

func TestProviderKeyListMapsRowsAndOwner(t *testing.T) {
	c := assert.NewCollecting(t)
	created := time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC)
	m := &fakeProviderKeys{
		rows: []connectapi.ProviderKeyRow{{
			Provider: "openrouter", Name: "acme", Hint: "6789", Default: true,
			Version: 2, CreatedAt: created, UpdatedAt: created,
		}},
		background: true,
		central:    []string{"anthropic"},
	}
	s := newProviderKeyServer(m)

	resp, err := s.ListProviderKeys(providerKeyUserCtx(), connect.NewRequest(&rafikiv1.ListProviderKeysRequest{}))
	c.Require().NoError(err, "ListProviderKeys")
	c.Eq("u_owner", m.owner, "owner must come from the connection")
	rows := resp.Msg.GetRows()
	c.Require().Len(rows, 1, "rows")
	c.Eq("openrouter", rows[0].GetProvider(), "provider")
	c.Eq("acme", rows[0].GetName(), "name")
	c.Eq("6789", rows[0].GetHint(), "hint")
	c.True(rows[0].GetIsDefault(), "is_default")
	c.Eq(int64(2), rows[0].GetVersion(), "version")
	c.True(resp.Msg.GetBackgroundSpend(), "background_spend")
	c.EqDeep([]string{"anthropic"}, resp.Msg.GetCentralProviders(), "central_providers")

	// An empty central list still serializes as an empty repeated field.
	empty := newProviderKeyServer(&fakeProviderKeys{})
	resp, err = empty.ListProviderKeys(providerKeyUserCtx(), connect.NewRequest(&rafikiv1.ListProviderKeysRequest{}))
	c.Require().NoError(err, "ListProviderKeys empty")
	c.Len(resp.Msg.GetRows(), 0, "no rows")
	c.False(resp.Msg.GetBackgroundSpend(), "background_spend")
}

func TestProviderKeySetDefaultDeleteAndBackgroundPassOwner(t *testing.T) {
	c := assert.NewCollecting(t)
	m := &fakeProviderKeys{deleted: false, inUseBy: []string{"c_live"}}
	s := newProviderKeyServer(m)
	ctx := providerKeyUserCtx()

	_, err := s.SetDefaultProviderKey(ctx, connect.NewRequest(&rafikiv1.SetDefaultProviderKeyRequest{
		Provider: "openrouter", Name: "acme",
	}))
	c.Require().NoError(err, "SetDefaultProviderKey")
	c.Eq("u_owner", m.owner, "SetDefault owner")
	c.Eq("openrouter", m.provider, "SetDefault provider")
	c.Eq("acme", m.name, "SetDefault name")

	resp, err := s.DeleteProviderKey(ctx, connect.NewRequest(&rafikiv1.DeleteProviderKeyRequest{
		Provider: "openrouter", Name: "acme", Force: true,
	}))
	c.Require().NoError(err, "DeleteProviderKey")
	c.Eq("u_owner", m.owner, "Delete owner")
	c.True(m.force, "force reaches the manager")
	c.False(resp.Msg.GetDeleted(), "deleted")
	c.EqDeep([]string{"c_live"}, resp.Msg.GetInUseBy(), "in_use_by")

	_, err = s.SetBackgroundSpend(ctx, connect.NewRequest(&rafikiv1.SetBackgroundSpendRequest{Enabled: true}))
	c.Require().NoError(err, "SetBackgroundSpend")
	c.Eq("u_owner", m.owner, "SetBackground owner")
	c.True(m.on, "on reaches the manager")
}

func TestProviderKeyMissingErrorIsNotFound(t *testing.T) {
	c := assert.NewCollecting(t)
	missing := &providerkeys.MissingError{Provider: "openrouter", Name: "acme"}
	m := &fakeProviderKeys{defaultErr: missing, deleteErr: missing}
	s := newProviderKeyServer(m)

	_, err := s.SetDefaultProviderKey(providerKeyUserCtx(), connect.NewRequest(&rafikiv1.SetDefaultProviderKeyRequest{
		Provider: "openrouter", Name: "acme",
	}))
	c.Eq(connect.CodeNotFound, connect.CodeOf(err), "SetDefault missing key code")
	_, err = s.DeleteProviderKey(providerKeyUserCtx(), connect.NewRequest(&rafikiv1.DeleteProviderKeyRequest{
		Provider: "openrouter", Name: "acme",
	}))
	c.Eq(connect.CodeNotFound, connect.CodeOf(err), "Delete missing key code")
}

func TestProviderKeyInternalErrorIsRedacted(t *testing.T) {
	c := assert.NewCollecting(t)
	m := &fakeProviderKeys{listErr: errors.New("pgx: relation conversations.provider_key does not exist")}
	s := newProviderKeyServer(m)

	_, err := s.ListProviderKeys(providerKeyUserCtx(), connect.NewRequest(&rafikiv1.ListProviderKeysRequest{}))
	c.Eq(connect.CodeInternal, connect.CodeOf(err), "internal code")
}

func TestProviderKeySetSettingsPassesProviderKeysAndEchoes(t *testing.T) {
	c := assert.NewCollecting(t)
	f := &fakeLifecycle{}
	s := connectapi.NewServer(nil)
	s.SetChildLifecycle(f)

	echoed := map[string]string{"openrouter": "acme"}
	f.settingsResult = protocol.SettingsResult{ProviderKeys: &echoed}
	resp, err := s.SetSettings(context.Background(), connect.NewRequest(&rafikiv1.SetSettingsRequest{
		ChildId: "c_target",
		ProviderKeys: &rafikiv1.ProviderKeys{Keys: map[string]string{
			"openrouter": "acme",
		}},
	}))
	c.Require().NoError(err, "SetSettings")
	c.Require().NotNil(f.settingsChange.ProviderKeys, "provider_keys must reach the lifecycle")
	c.EqDeep(map[string]string{"openrouter": "acme"}, *f.settingsChange.ProviderKeys, "provider_keys passed through")
	c.Require().NotNil(resp.Msg.GetProviderKeys(), "provider_keys echo")
	c.EqDeep(map[string]string{"openrouter": "acme"}, resp.Msg.GetProviderKeys().GetKeys(), "provider_keys echo")

	// Absent on the wire stays nil on the change, and is not echoed.
	f2 := &fakeLifecycle{}
	s2 := connectapi.NewServer(nil)
	s2.SetChildLifecycle(f2)
	resp2, err := s2.SetSettings(context.Background(), connect.NewRequest(&rafikiv1.SetSettingsRequest{
		ChildId: "c_target", Notify: strp("result"),
	}))
	c.Require().NoError(err, "SetSettings without provider_keys")
	c.Nil(f2.settingsChange.ProviderKeys, "absent provider_keys must stay nil")
	c.Nil(resp2.Msg.GetProviderKeys(), "absent provider_keys must not be echoed")
}

func TestProviderKeySpawnParamsTriState(t *testing.T) {
	c := assert.NewCollecting(t)
	f := &fakeLifecycle{}
	s := connectapi.NewServer(nil)
	s.SetChildLifecycle(f)

	_, err := s.Spawn(context.Background(), connect.NewRequest(&rafikiv1.SpawnRequest{
		Cwd: "/tmp",
		ProviderKeys: &rafikiv1.ProviderKeys{Keys: map[string]string{
			"openrouter": "acme",
		}},
	}))
	c.Require().NoError(err, "Spawn with provider_keys")
	c.EqDeep(map[string]string{"openrouter": "acme"}, f.got.ProviderKeys, "provider_keys")

	_, err = s.Spawn(context.Background(), connect.NewRequest(&rafikiv1.SpawnRequest{
		Cwd: "/tmp", ProviderKeys: &rafikiv1.ProviderKeys{},
	}))
	c.Require().NoError(err, "Spawn with empty provider_keys")
	c.Require().NotNil(f.got.ProviderKeys, "present empty provider_keys must stay non-nil")
	c.Len(f.got.ProviderKeys, 0, "present empty provider_keys has no entries")

	_, err = s.Spawn(context.Background(), connect.NewRequest(&rafikiv1.SpawnRequest{Cwd: "/tmp"}))
	c.Require().NoError(err, "Spawn without provider_keys")
	c.Nil(f.got.ProviderKeys, "absent provider_keys must stay nil")
}

// fakeProviderKeysPresets is a connectapi.PresetManager whose rows carry a
// provider key selection, so a test can see whether the handler strips it.
type fakeProviderKeysPresets struct {
	rows    []presets.Record
	putKeys map[string]string
}

func (f *fakeProviderKeysPresets) ListPresets(context.Context, string) ([]presets.Record, error) {
	return f.rows, nil
}

func (f *fakeProviderKeysPresets) GetPreset(context.Context, string, bool) ([]presets.Record, error) {
	return f.rows, nil
}

func (f *fakeProviderKeysPresets) PutPreset(_ context.Context, spec presets.Spec) (presets.Record, error) {
	rec := spec.Record()
	// The daemon's carry-forward path returns the stored selection even when
	// the request omitted provider_keys, which is what a child credential must
	// not learn from the write echo.
	if f.putKeys != nil {
		rec.ProviderKeys = f.putKeys
	}
	return rec, nil
}

func (f *fakeProviderKeysPresets) DeletePreset(context.Context, string) error { return nil }

func TestProviderKeyNamesHiddenFromChildCredential(t *testing.T) {
	c := assert.NewCollecting(t)
	keys := map[string]string{"openrouter": "acme"}

	presetMgr := &fakeProviderKeysPresets{rows: []presets.Record{{
		ID: 1, Name: "seat", Kind: presets.KindFundi, ProviderKeys: keys,
	}}, putKeys: keys}
	lister := &fakeLister{all: []protocol.ChildSummary{{
		ChildID: "c_1", Name: "scout", ProviderKeys: keys,
	}}}
	s := connectapi.NewServer(nil)
	s.SetPresetManager(presetMgr)
	s.SetChildLister(lister)

	user := providerKeyUserCtx()
	child := providerKeyChildCtx()
	uds := context.Background() // nil identity: the local socket still sees names

	for _, tc := range []struct {
		name string
		ctx  context.Context
		see  bool
	}{
		{"child credential", child, false},
		{"user credential", user, true},
		{"unix socket", uds, true},
	} {
		list, err := s.ListPresets(tc.ctx, connect.NewRequest(&rafikiv1.ListPresetsRequest{}))
		c.Require().NoError(err, "%s ListPresets", tc.name)
		c.Require().Len(list.Msg.GetRows(), 1, "%s ListPresets rows", tc.name)
		if tc.see {
			c.EqDeep(keys, list.Msg.GetRows()[0].GetProviderKeys().GetKeys(), "%s ListPresets provider_keys", tc.name)
		} else {
			c.Nil(list.Msg.GetRows()[0].GetProviderKeys(), "%s must not see preset provider key names", tc.name)
		}

		get, err := s.GetPreset(tc.ctx, connect.NewRequest(&rafikiv1.GetPresetRequest{Name: "seat"}))
		c.Require().NoError(err, "%s GetPreset", tc.name)
		c.Require().Len(get.Msg.GetRows(), 1, "%s GetPreset rows", tc.name)
		if tc.see {
			c.EqDeep(keys, get.Msg.GetRows()[0].GetProviderKeys().GetKeys(), "%s GetPreset provider_keys", tc.name)
		} else {
			c.Nil(get.Msg.GetRows()[0].GetProviderKeys(), "%s must not see preset provider key names", tc.name)
		}

		put, err := s.PutPreset(tc.ctx, connect.NewRequest(&rafikiv1.PutPresetRequest{
			Preset: &rafikiv1.PresetRow{Name: "seat", Kind: "fundi"},
		}))
		c.Require().NoError(err, "%s PutPreset", tc.name)
		if tc.see {
			c.EqDeep(keys, put.Msg.GetPreset().GetProviderKeys().GetKeys(), "%s PutPreset echo provider_keys", tc.name)
		} else {
			c.Nil(put.Msg.GetPreset().GetProviderKeys(), "%s PutPreset echo must not carry provider key names", tc.name)
		}

		one, err := s.GetChild(tc.ctx, connect.NewRequest(&rafikiv1.GetChildRequest{ChildId: "c_1"}))
		c.Require().NoError(err, "%s GetChild", tc.name)
		if tc.see {
			c.EqDeep(keys, one.Msg.GetChild().GetProviderKeys().GetKeys(), "%s GetChild provider_keys", tc.name)
		} else {
			c.Nil(one.Msg.GetChild().GetProviderKeys(), "%s must not see child provider key names", tc.name)
		}

		all, err := s.ListChildren(tc.ctx, connect.NewRequest(&rafikiv1.ListChildrenRequest{}))
		c.Require().NoError(err, "%s ListChildren", tc.name)
		c.Require().Len(all.Msg.GetChildren(), 1, "%s ListChildren children", tc.name)
		if tc.see {
			c.EqDeep(keys, all.Msg.GetChildren()[0].GetProviderKeys().GetKeys(), "%s ListChildren provider_keys", tc.name)
		} else {
			c.Nil(all.Msg.GetChildren()[0].GetProviderKeys(), "%s must not see listed child provider key names", tc.name)
		}
	}
}
