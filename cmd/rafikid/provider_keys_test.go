// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.graveland.dev/rafiki/pkg/batch"
	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/llm"
	"go.graveland.dev/rafiki/pkg/presets"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/providerkeys"
	"go.graveland.dev/rafiki/pkg/providers"
	"go.graveland.dev/rafiki/pkg/routing"
	"go.graveland.dev/rafiki/pkg/server"
	"go.graveland.dev/rafiki/pkg/tags"
	"go.graveland.dev/rafiki/pkg/users"

	"github.com/multigres/testkit/assert"
)

type fakeProviderKeyRow struct {
	provider  string
	name      string
	value     string
	isDefault bool
	version   int64
}

type fakeProviderKeyStore struct {
	mu         sync.Mutex
	keys       map[string]map[string]*fakeProviderKeyRow // owner -> provider/name
	background map[string]bool
	openCalls  int
	openErr    error
	listErr    error
	openAllErr error
}

func newFakeProviderKeyStore() *fakeProviderKeyStore {
	return &fakeProviderKeyStore{
		keys:       make(map[string]map[string]*fakeProviderKeyRow),
		background: make(map[string]bool),
	}
}

func (s *fakeProviderKeyStore) add(owner, provider, name, value string, makeDefault bool) providerkeys.Row {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.putLocked(owner, provider, name, value, makeDefault)
}

func (s *fakeProviderKeyStore) putLocked(owner, provider, name, value string, makeDefault bool) providerkeys.Row {
	if s.keys[owner] == nil {
		s.keys[owner] = make(map[string]*fakeProviderKeyRow)
	}
	id := provider + "/" + name
	existing := s.keys[owner][id]
	isDefault := makeDefault
	if existing != nil {
		isDefault = existing.isDefault || makeDefault
	} else if !makeDefault {
		count := 0
		for _, row := range s.keys[owner] {
			if row.provider == provider {
				count++
			}
		}
		isDefault = count == 0
	}
	if makeDefault {
		for _, row := range s.keys[owner] {
			if row.provider == provider {
				row.isDefault = false
			}
		}
	}
	version := int64(1)
	if existing != nil {
		version = existing.version + 1
	}
	row := &fakeProviderKeyRow{provider: provider, name: name, value: value, isDefault: isDefault, version: version}
	s.keys[owner][id] = row
	return providerkeys.Row{
		Provider: provider, Name: name, Hint: providerkeys.Hint(value),
		Default: isDefault, Version: version,
		CreatedAt: time.Now(), UpdatedAt: time.Now(),
	}
}

func (s *fakeProviderKeyStore) Put(_ context.Context, owner, provider, name, value string, makeDefault bool) (providerkeys.Row, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.putLocked(owner, provider, name, value, makeDefault), nil
}

func (s *fakeProviderKeyStore) List(_ context.Context, owner string) ([]providerkeys.Row, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.listErr != nil {
		return nil, s.listErr
	}
	rows := make([]providerkeys.Row, 0, len(s.keys[owner]))
	for _, row := range s.keys[owner] {
		rows = append(rows, providerkeys.Row{Provider: row.provider, Name: row.name, Hint: providerkeys.Hint(row.value), Default: row.isDefault, Version: row.version})
	}
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].Provider != rows[j].Provider {
			return rows[i].Provider < rows[j].Provider
		}
		return rows[i].Name < rows[j].Name
	})
	return rows, nil
}

func (s *fakeProviderKeyStore) SetDefault(_ context.Context, owner, provider, name string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	row := s.keys[owner][provider+"/"+name]
	if row == nil {
		return &providerkeys.MissingError{Provider: provider, Name: name}
	}
	for _, r := range s.keys[owner] {
		if r.provider == provider {
			r.isDefault = false
		}
	}
	row.isDefault = true
	return nil
}

func (s *fakeProviderKeyStore) Delete(_ context.Context, owner, provider, name string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	id := provider + "/" + name
	if s.keys[owner][id] == nil {
		return &providerkeys.MissingError{Provider: provider, Name: name}
	}
	delete(s.keys[owner], id)
	return nil
}

func (s *fakeProviderKeyStore) DeleteOwner(_ context.Context, owner string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.keys, owner)
	delete(s.background, owner)
	return nil
}

func (s *fakeProviderKeyStore) Open(_ context.Context, ref providerkeys.Ref) (string, int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.openCalls++
	if s.openErr != nil {
		return "", 0, s.openErr
	}
	row := s.keys[ref.Owner][ref.Provider+"/"+ref.Name]
	if row == nil {
		return "", 0, &providerkeys.MissingError{Provider: ref.Provider, Name: ref.Name}
	}
	return row.value, row.version, nil
}

func (s *fakeProviderKeyStore) OpenAll(_ context.Context, owner string) ([]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.openAllErr != nil {
		return nil, s.openAllErr
	}
	var ids []string
	for id := range s.keys[owner] {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	out := make([]string, 0, len(ids))
	for _, id := range ids {
		out = append(out, s.keys[owner][id].value)
	}
	return out, nil
}

func (s *fakeProviderKeyStore) BackgroundEnabled(_ context.Context, owner string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if v, ok := s.background[owner]; ok {
		return v, nil
	}
	return true, nil
}

func (s *fakeProviderKeyStore) SetBackground(_ context.Context, owner string, on bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.background[owner] = on
	return nil
}

func providerKeyTestSet(baseURL string) *providers.Set {
	return &providers.Set{
		DefaultProvider: "anthropic",
		Providers: map[string]providers.Provider{
			"anthropic":  {Name: "anthropic", Kind: providers.KindAnthropic, BaseURL: baseURL, APIKeyEnv: "PK_TEST_ANTHROPIC"},
			"openrouter": {Name: "openrouter", Kind: providers.KindAnthropicOpenRouter, BaseURL: baseURL, APIKeyEnv: "PK_TEST_OPENROUTER"},
			"local":      {Name: "local", Kind: providers.KindAnthropic, BaseURL: baseURL},
			"chatgpt":    {Name: "chatgpt", Kind: providers.KindOpenAIResponsesChatGPT},
		},
	}
}

func newProviderKeyFixture(t *testing.T, store *fakeProviderKeyStore) (*Controller, *providers.Set) {
	t.Helper()
	t.Setenv("PK_TEST_ANTHROPIC", "sk-ant-central-123456")
	t.Setenv("PK_TEST_OPENROUTER", "sk-or-central-123456")
	ctrl := newTestController(t)
	set := providerKeyTestSet("http://127.0.0.1:1")
	ctrl.providers = set
	ctrl.SetProviderKeys(newProviderKeys(store, func() *providers.Set { return ctrl.providers }))
	return ctrl, set
}

func spawnProviderKeyClaude(t *testing.T, ctrl *Controller, req protocol.SpawnRequest, owner users.Identity) string {
	t.Helper()
	req.Kind = protocol.KindClaude
	if req.Cwd == "" {
		req.Cwd = t.TempDir()
	}
	req.PiBinary = fakePiBin(t)
	req.NoSession = true
	if req.Model == "" {
		req.Model = "anthropic/claude-sonnet-4-5"
	}
	if req.PassthroughAuth == "" {
		req.PassthroughAuth = "on"
	}
	res, err := ctrl.Spawn(t.Context(), req, owner)
	assert.NewAborting(t).NoError(err, "Spawn")
	return res.ChildID
}

func providerKeysOf(t *testing.T, ctrl *Controller, childID string) map[string]string {
	t.Helper()
	snap, ok := ctrl.st.Get(childID)
	assert.NewAborting(t).True(ok, "child %s not found", childID)
	return snap.ProviderKeys
}

func controllerErrorCode(t *testing.T, err error) string {
	t.Helper()
	ck := assert.NewAborting(t)
	ck.Error(err, "expected an error")
	var ce *connectapi.ControllerError
	ck.Require().True(errors.As(err, &ce), "error %T is not a *connectapi.ControllerError: %v", err, err)
	return ce.Code
}

// TestProviderKeySelectionTable drives the spawn-time selection rules through
// Controller.Spawn: explicit over preset over default over central, and the
// parent copy beating both a request and a preset's keys.
func TestProviderKeySelectionTable(t *testing.T) {
	t.Run("explicit beats preset and default", func(t *testing.T) {
		ck := assert.NewAborting(t)
		store := newFakeProviderKeyStore()
		store.add("owner-a", "anthropic", "acme", "sk-acme-123456", false)
		store.add("owner-a", "anthropic", "personal", "sk-personal-123456", true)
		ctrl, _ := newProviderKeyFixture(t, store)
		ctrl.presetStore = newFakePresetStore("owner-a", presets.Record{
			Name: "seat", Kind: presets.KindClaude, ProviderKeys: map[string]string{"anthropic": "personal"},
		})
		id := spawnProviderKeyClaude(t, ctrl, protocol.SpawnRequest{
			Preset: "seat", ProviderKeys: map[string]string{"anthropic": "acme"}, Model: "anthropic/claude-sonnet-4-5",
		}, users.Identity{UserID: "owner-a"})
		ck.Eq("acme", providerKeysOf(t, ctrl, id)["anthropic"], "explicit selection")
	})

	t.Run("preset beats default", func(t *testing.T) {
		ck := assert.NewAborting(t)
		store := newFakeProviderKeyStore()
		store.add("owner-a", "anthropic", "defaultkey", "sk-default-123456", true)
		store.add("owner-a", "anthropic", "seatkey", "sk-seat-123456", false)
		ctrl, _ := newProviderKeyFixture(t, store)
		ctrl.presetStore = newFakePresetStore("owner-a", presets.Record{
			Name: "seat", Kind: presets.KindClaude, ProviderKeys: map[string]string{"anthropic": "seatkey"},
		})
		id := spawnProviderKeyClaude(t, ctrl, protocol.SpawnRequest{
			Preset: "seat", Model: "anthropic/claude-sonnet-4-5",
		}, users.Identity{UserID: "owner-a"})
		ck.Eq("seatkey", providerKeysOf(t, ctrl, id)["anthropic"], "preset selection")
	})

	t.Run("default beats central", func(t *testing.T) {
		ck := assert.NewAborting(t)
		store := newFakeProviderKeyStore()
		store.add("owner-a", "anthropic", "defaultkey", "sk-default-123456", true)
		ctrl, _ := newProviderKeyFixture(t, store)
		id := spawnProviderKeyClaude(t, ctrl, protocol.SpawnRequest{Model: "anthropic/claude-sonnet-4-5"}, users.Identity{UserID: "owner-a"})
		ck.Eq("defaultkey", providerKeysOf(t, ctrl, id)["anthropic"], "default selection")
	})

	t.Run("central when nothing is selected", func(t *testing.T) {
		ck := assert.NewAborting(t)
		store := newFakeProviderKeyStore()
		ctrl, _ := newProviderKeyFixture(t, store)
		id := spawnProviderKeyClaude(t, ctrl, protocol.SpawnRequest{Model: "anthropic/claude-sonnet-4-5"}, users.Identity{UserID: "owner-a"})
		got := providerKeysOf(t, ctrl, id)
		ck.Eq(providerkeys.Central, got["anthropic"], "anthropic selection")
		ck.Eq(providerkeys.Central, got["openrouter"], "openrouter selection")
	})

	t.Run("parent on acme with a preset naming personal gives acme", func(t *testing.T) {
		ck := assert.NewAborting(t)
		store := newFakeProviderKeyStore()
		store.add("owner-a", "anthropic", "acme", "sk-acme-123456", false)
		store.add("owner-a", "anthropic", "personal", "sk-personal-123456", false)
		ctrl, _ := newProviderKeyFixture(t, store)
		ctrl.presetStore = newFakePresetStore("owner-a", presets.Record{
			Name: "seat", Kind: presets.KindClaude, ProviderKeys: map[string]string{"anthropic": "personal"},
		})
		ctrl.st.Insert(&childstore.Session{
			ChildID: "c_parent", Kind: protocol.KindClaude, Status: protocol.StatusIdle,
			OwnerUserID: "owner-a", ExecutorSet: []string{childstore.ExecutorSetAll},
			MaxDepth: 3, MaxChildren: 5, ProviderKeys: map[string]string{"anthropic": "acme"},
			Labels: map[string]string{},
		})
		id := spawnProviderKeyClaude(t, ctrl, protocol.SpawnRequest{
			ParentChildID: "c_parent", Preset: "seat",
			ProviderKeys: map[string]string{"anthropic": "personal"},
		}, users.Identity{UserID: "owner-a"})
		ck.Eq("acme", providerKeysOf(t, ctrl, id)["anthropic"], "parent selection")
	})
}

// TestProviderKeySelectionRefusals pins the spawn-time refusals: explicit
// missing names, unknown/keyless/ChatGPT providers, ownerless explicit names,
// and a model whose own provider needs a key none resolves.
func TestProviderKeySelectionRefusals(t *testing.T) {
	baseStore := func() *fakeProviderKeyStore {
		store := newFakeProviderKeyStore()
		store.add("owner-a", "openrouter", "acme", "sk-or-acme-123456", false)
		return store
	}
	cases := []struct {
		name    string
		req     protocol.SpawnRequest
		owner   users.Identity
		code    string
		message string
	}{
		{
			name:    "unknown provider",
			req:     protocol.SpawnRequest{ProviderKeys: map[string]string{"nope": "acme"}},
			owner:   users.Identity{UserID: "owner-a"},
			code:    protocol.ErrInvalidArgs,
			message: `unknown provider "nope"`,
		},
		{
			name:    "keyless provider",
			req:     protocol.SpawnRequest{ProviderKeys: map[string]string{"local": "acme"}},
			owner:   users.Identity{UserID: "owner-a"},
			code:    protocol.ErrInvalidArgs,
			message: `provider "local" is keyless`,
		},
		{
			name:    "ChatGPT login provider",
			req:     protocol.SpawnRequest{ProviderKeys: map[string]string{"chatgpt": "acme"}},
			owner:   users.Identity{UserID: "owner-a"},
			code:    protocol.ErrInvalidArgs,
			message: `provider "chatgpt" uses a ChatGPT login`,
		},
		{
			name:    "missing explicit key",
			req:     protocol.SpawnRequest{ProviderKeys: map[string]string{"openrouter": "ghost"}},
			owner:   users.Identity{UserID: "owner-a"},
			code:    protocol.ErrInvalidArgs,
			message: `provider key "ghost" for openrouter does not exist; add it or change this agent's key`,
		},
		{
			name:    "ownerless explicit key",
			req:     protocol.SpawnRequest{ProviderKeys: map[string]string{"openrouter": "acme"}},
			owner:   users.Identity{},
			code:    protocol.ErrInvalidArgs,
			message: "provider keys require an owned agent",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ck := assert.NewAborting(t)
			store := baseStore()
			ctrl, _ := newProviderKeyFixture(t, store)
			req := tc.req
			req.Kind = protocol.KindClaude
			req.Cwd = t.TempDir()
			req.PiBinary = fakePiBin(t)
			req.NoSession = true
			req.PassthroughAuth = "on"
			req.Model = "anthropic/claude-sonnet-4-5"
			_, err := ctrl.Spawn(t.Context(), req, tc.owner)
			ck.Eq(tc.code, controllerErrorCode(t, err), "error code (%v)", err)
			ck.StrContains(err.Error(), tc.message, "error text")
		})
	}

	t.Run("model provider needs a key and none resolves", func(t *testing.T) {
		ck := assert.NewAborting(t)
		t.Setenv("PK_TEST_ANTHROPIC", "")
		t.Setenv("PK_TEST_OPENROUTER", "")
		ctrl := newTestController(t)
		ctrl.providers = providerKeyTestSet("http://127.0.0.1:1")
		store := newFakeProviderKeyStore()
		ctrl.SetProviderKeys(newProviderKeys(store, func() *providers.Set { return ctrl.providers }))
		_, err := ctrl.Spawn(t.Context(), protocol.SpawnRequest{
			Kind: protocol.KindFundi, Model: "openrouter/some/model", Cwd: t.TempDir(),
		}, users.Identity{UserID: "owner-a"})
		ck.Eq(protocol.ErrFailedPrecondition, controllerErrorCode(t, err), "error code (%v)", err)
		ck.Eq(`no API key for openrouter; add one with: rafiki key add openrouter/<name>`, err.Error(), "error text")
	})
}

func TestProviderKeySelectionSkipsRefusal(t *testing.T) {
	ck := assert.NewAborting(t)
	t.Setenv("PK_TEST_ANTHROPIC", "")
	t.Setenv("PK_TEST_OPENROUTER", "")
	ctrl := newTestController(t)
	ctrl.providers = providerKeyTestSet("http://127.0.0.1:1")
	store := newFakeProviderKeyStore()
	ctrl.SetProviderKeys(newProviderKeys(store, func() *providers.Set { return ctrl.providers }))

	skip := []protocol.SpawnRequest{
		{Kind: protocol.KindFundi, Model: "openrouter/x", APIKey: "sk-caller"},
		{Kind: protocol.KindClaude, Model: "anthropic/claude-sonnet-4-5", PassthroughAuth: "on"},
		{Kind: protocol.KindScript, Model: "openrouter/x"},
		{Kind: protocol.KindFundi, Model: "unknown/model"},
	}
	for i, req := range skip {
		_, err := ctrl.selectProviderKeys(context.Background(), "owner-a", req, nil)
		ck.NoError(err, "skip case %d must not refuse: %v", i, err)
	}
}

// fakeTagStore is the minimal tagStore needed by providerKeySourceChild's
// from_tag resolution.
type fakeTagStore struct {
	tags []tags.Tag
}

func (s *fakeTagStore) Create(context.Context, tags.Tag, bool) (tags.Tag, error) {
	return tags.Tag{}, nil
}
func (s *fakeTagStore) Move(context.Context, string, string, string, tags.Tag) (tags.Tag, error) {
	return tags.Tag{}, nil
}
func (s *fakeTagStore) Untag(context.Context, string, string, string) error { return nil }
func (s *fakeTagStore) Get(context.Context, string, string) (tags.Tag, bool, error) {
	return tags.Tag{}, false, nil
}
func (s *fakeTagStore) ByName(_ context.Context, owner, name string) ([]tags.Tag, error) {
	var out []tags.Tag
	for _, tag := range s.tags {
		if tag.OwnerUserID == owner && tag.Name == name {
			out = append(out, tag)
		}
	}
	return out, nil
}
func (s *fakeTagStore) List(context.Context, string, string) ([]tags.Tag, error) {
	return s.tags, nil
}
func (s *fakeTagStore) History(context.Context, string, string) ([]tags.Tag, error) {
	return nil, nil
}

// TestProviderKeySourceInheritance pins the fork/adoption/schedule-carry rule:
// each source field inherits the source child's selection ahead of a preset and
// the owner's default, and a NULL source row counts as central.
func TestProviderKeySourceInheritance(t *testing.T) {
	ck := assert.NewAborting(t)
	store := newFakeProviderKeyStore()
	store.add("owner-a", "anthropic", "personal", "sk-personal-123456", true)
	store.add("owner-a", "anthropic", "acme", "sk-acme-123456", false)
	ctrl, _ := newProviderKeyFixture(t, store)
	ctrl.st.Insert(&childstore.Session{
		ChildID: "c_source", Kind: protocol.KindFundi, Status: protocol.StatusExited,
		OwnerUserID: "owner-a", ProviderKeys: map[string]string{"anthropic": "acme"},
		Labels: map[string]string{},
	})
	ctrl.tagStore = &fakeTagStore{tags: []tags.Tag{{
		TagID: "t1", OwnerUserID: "owner-a", Name: "switch-tag", Scope: tags.ScopeOwner, SourceChildID: "c_source",
	}}}

	preset := map[string]string{"anthropic": "personal"}
	reqs := []struct {
		name string
		req  protocol.SpawnRequest
	}{
		{"fork_from", protocol.SpawnRequest{ForkFrom: &protocol.ForkFrom{ChildID: "c_source"}}},
		{"from_tag", protocol.SpawnRequest{FromTag: "switch-tag"}},
		{"adopt_children_from", protocol.SpawnRequest{AdoptChildrenFrom: "c_source"}},
		{"carry_schedules_from", protocol.SpawnRequest{CarrySchedulesFrom: "c_source"}},
	}
	for _, tc := range reqs {
		req := tc.req
		req.Kind = protocol.KindFundi
		req.Model = "anthropic/claude-sonnet-4-5"
		sel, err := ctrl.selectProviderKeys(context.Background(), "owner-a", req, &presets.Record{ProviderKeys: preset})
		ck.Require().NoError(err, "%s selection", tc.name)
		ck.Eq("acme", sel["anthropic"], "%s inherits the source selection", tc.name)
	}

	t.Run("source NULL counts as central", func(t *testing.T) {
		ck := assert.NewAborting(t)
		ctrl.st.Insert(&childstore.Session{
			ChildID: "c_null_source", Kind: protocol.KindFundi, Status: protocol.StatusExited,
			OwnerUserID: "owner-a", Labels: map[string]string{},
		})
		req := protocol.SpawnRequest{Kind: protocol.KindFundi, Model: "anthropic/claude-sonnet-4-5", AdoptChildrenFrom: "c_null_source"}
		sel, err := ctrl.selectProviderKeys(context.Background(), "owner-a", req, &presets.Record{ProviderKeys: preset})
		ck.Require().NoError(err, "selection")
		ck.Eq(providerkeys.Central, sel["anthropic"], "NULL source is central")
	})

	t.Run("another owner's source is ignored", func(t *testing.T) {
		ck := assert.NewAborting(t)
		store.add("owner-b", "anthropic", "acme", "sk-other-123456", false)
		ctrl.st.Insert(&childstore.Session{
			ChildID: "c_foreign", Kind: protocol.KindFundi, Status: protocol.StatusExited,
			OwnerUserID: "owner-b", ProviderKeys: map[string]string{"anthropic": "acme"},
			Labels: map[string]string{},
		})
		req := protocol.SpawnRequest{Kind: protocol.KindFundi, Model: "anthropic/claude-sonnet-4-5", AdoptChildrenFrom: "c_foreign"}
		sel, err := ctrl.selectProviderKeys(context.Background(), "owner-a", req, nil)
		ck.Require().NoError(err, "selection")
		ck.Eq("personal", sel["anthropic"], "foreign source ignored, default applies")
	})

	t.Run("source field priority", func(t *testing.T) {
		ck := assert.NewAborting(t)
		store.add("owner-a", "anthropic", "fromadopt", "sk-adopt-123456", false)
		store.add("owner-a", "anthropic", "fromcarry", "sk-carry-123456", false)
		ctrl.st.Insert(&childstore.Session{
			ChildID: "c_adopt", Kind: protocol.KindFundi, Status: protocol.StatusExited,
			OwnerUserID: "owner-a", ProviderKeys: map[string]string{"anthropic": "fromadopt"},
			Labels: map[string]string{},
		})
		ctrl.st.Insert(&childstore.Session{
			ChildID: "c_carry", Kind: protocol.KindFundi, Status: protocol.StatusExited,
			OwnerUserID: "owner-a", ProviderKeys: map[string]string{"anthropic": "fromcarry"},
			Labels: map[string]string{},
		})
		req := protocol.SpawnRequest{
			Kind: protocol.KindFundi, Model: "anthropic/claude-sonnet-4-5",
			ForkFrom: &protocol.ForkFrom{ChildID: "c_source"}, AdoptChildrenFrom: "c_adopt", CarrySchedulesFrom: "c_carry",
		}
		sel, err := ctrl.selectProviderKeys(context.Background(), "owner-a", req, nil)
		ck.Require().NoError(err, "selection")
		ck.Eq("acme", sel["anthropic"], "fork_from wins over adopt and carry")
	})
}

func anthropicOKBody() string {
	return `{"id":"msg_1","type":"message","role":"assistant","model":"m","content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn","usage":{"input_tokens":1,"output_tokens":1}}`
}

func keyedAnthropicClient(t *testing.T, set *providers.Set, ks llm.KeySource) *llm.Client {
	t.Helper()
	client, err := llm.NewClient(
		llm.WithProviders(set),
		llm.WithKeySource(ks),
		llm.WithCatalog(routing.NewModelCatalog(http.DefaultClient, time.Hour, slog.New(slog.DiscardHandler))),
		llm.WithLogger(slog.New(slog.DiscardHandler)),
	)
	assert.NewAborting(t).NoError(err, "llm.NewClient")
	return client
}

func sendOneTestTurn(t *testing.T, client *llm.Client, model string) error {
	t.Helper()
	conv, err := client.Conversation(context.Background(), llm.NewConversation("", "test"), llm.Model(model), llm.SystemText("sys"))
	assert.NewAborting(t).NoError(err, "Conversation")
	_, err = conv.Send(context.Background(), llm.UserText("hi"))
	return err
}

// TestProviderKeyPerRequestSpending pins per-request resolution: rotation
// reaches a running child, a deleted named key fails the next turn with ZERO
// requests carrying the central key, a legacy NULL row uses central, and an
// ownerless row never uses a user key.
func TestProviderKeyPerRequestSpending(t *testing.T) {
	ck := assert.NewAborting(t)
	store := newFakeProviderKeyStore()
	store.add("owner-a", "anthropic", "acme", "sk-acme-111111", false)
	var mu sync.Mutex
	var seen []string
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		mu.Lock()
		seen = append(seen, r.Header.Get("X-Api-Key"))
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, anthropicOKBody())
	}))
	t.Cleanup(srv.Close)

	ctrl := newTestController(t)
	t.Setenv("PK_TEST_ANTHROPIC", "sk-ant-central-999999")
	set := providerKeyTestSet(srv.URL)
	ctrl.providers = set
	ctrl.SetProviderKeys(newProviderKeys(store, func() *providers.Set { return ctrl.providers }))
	ctrl.st.Insert(&childstore.Session{
		ChildID: "c_child", Kind: protocol.KindFundi, Status: protocol.StatusIdle,
		OwnerUserID: "owner-a", ProviderKeys: map[string]string{"anthropic": "acme"},
	})
	ks := ctrl.keys.SourceForChild("c_child", "owner-a")
	client := keyedAnthropicClient(t, set, ks)

	ck.NoError(sendOneTestTurn(t, client, "anthropic/claude-x"), "first send")

	// Rotation through a local write reaches the next request.
	_, err := ctrl.keys.Put(context.Background(), "owner-a", "anthropic", "acme", "sk-acme-rotated-2", false)
	ck.NoError(err, "Put rotated key")
	ck.NoError(sendOneTestTurn(t, client, "anthropic/claude-x"), "send after rotation")

	// Deleting the selected key fails the next turn naming it, with no
	// request carrying the central key.
	ck.NoError(ctrl.keys.Delete(context.Background(), "owner-a", "anthropic", "acme"), "Delete selected key")
	err = sendOneTestTurn(t, client, "anthropic/claude-x")
	ck.Require().Error(err, "send after delete")
	ck.StrContains(err.Error(), `provider key "acme"`, "error names the missing key")
	ck.StrContains(err.Error(), "anthropic", "error names the provider")

	mu.Lock()
	gotSeen := append([]string(nil), seen...)
	mu.Unlock()
	ck.EqDeep([]string{"sk-acme-111111", "sk-acme-rotated-2"}, gotSeen, "keys seen upstream")
	for _, key := range gotSeen {
		ck.NotEq("sk-ant-central-999999", key, "a selected key never falls back to central")
	}
	ck.Eq(int32(2), hits.Load(), "the failed turn made no HTTP request")

	// A legacy NULL row uses central.
	ctrl.st.Insert(&childstore.Session{
		ChildID: "c_legacy", Kind: protocol.KindFundi, Status: protocol.StatusIdle,
		OwnerUserID: "owner-a",
	})
	legacy := ctrl.keys.SourceForChild("c_legacy", "owner-a")
	cred, err := legacy(context.Background(), "anthropic")
	ck.Require().NoError(err, "legacy source")
	ck.Eq("sk-ant-central-999999", cred.Value, "legacy NULL row uses the central key")
	ck.Eq("central", cred.ID, "legacy credential ID")

	// An ownerless row never uses a user key, even if one is named on it.
	ctrl.st.Insert(&childstore.Session{
		ChildID: "c_ownerless", Kind: protocol.KindFundi, Status: protocol.StatusIdle,
		OwnerUserID: "", ProviderKeys: map[string]string{"anthropic": "acme"},
	})
	ownerless := ctrl.keys.SourceForChild("c_ownerless", "")
	cred, err = ownerless(context.Background(), "anthropic")
	ck.Require().NoError(err, "ownerless source")
	ck.Eq("sk-ant-central-999999", cred.Value, "ownerless row uses central")
	ck.Eq("central", cred.ID, "ownerless credential ID")
}

// TestProviderKeyTwoOwnersSpendTheirOwnKeys proves two owners' children on one
// model each send their own key, through the runtime options the daemon builds.
func TestProviderKeyTwoOwnersSpendTheirOwnKeys(t *testing.T) {
	ck := assert.NewAborting(t)
	store := newFakeProviderKeyStore()
	store.add("owner-a", "anthropic", "acme", "sk-acme-aaaaaaaa", false)
	store.add("owner-b", "anthropic", "work", "sk-work-bbbbbbbb", false)
	var mu sync.Mutex
	var seen []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		seen = append(seen, r.Header.Get("X-Api-Key"))
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, anthropicOKBody())
	}))
	t.Cleanup(srv.Close)
	t.Setenv("PK_TEST_ANTHROPIC", "sk-ant-central-999999")
	ctrl := newTestController(t)
	set := providerKeyTestSet(srv.URL)
	ctrl.providers = set
	ctrl.SetProviderKeys(newProviderKeys(store, func() *providers.Set { return ctrl.providers }))
	ctrl.st.Insert(&childstore.Session{ChildID: "c_a", Kind: protocol.KindFundi, OwnerUserID: "owner-a", ProviderKeys: map[string]string{"anthropic": "acme"}})
	ctrl.st.Insert(&childstore.Session{ChildID: "c_b", Kind: protocol.KindFundi, OwnerUserID: "owner-b", ProviderKeys: map[string]string{"anthropic": "work"}})
	req := protocol.SpawnRequest{Kind: protocol.KindFundi, Cwd: t.TempDir(), Model: "anthropic/claude-sonnet-4-5"}

	roA, err := ctrl.agentRuntimeOptionsFor(req, "c_a", false, "", "owner-a", "owner-a", "")
	ck.Require().NoError(err, "runtime options A")
	roB, err := ctrl.agentRuntimeOptionsFor(req, "c_b", false, "", "owner-b", "owner-b", "")
	ck.Require().NoError(err, "runtime options B")
	ck.NotNil(roA.KeySource, "child A key source")
	ck.NotNil(roB.KeySource, "child B key source")

	clientA := keyedAnthropicClient(t, set, roA.KeySource)
	clientB := keyedAnthropicClient(t, set, roB.KeySource)
	ck.NoError(sendOneTestTurn(t, clientA, "anthropic/claude-x"), "send A")
	ck.NoError(sendOneTestTurn(t, clientB, "anthropic/claude-x"), "send B")

	mu.Lock()
	got := append([]string(nil), seen...)
	mu.Unlock()
	ck.Contains(got, "sk-acme-aaaaaaaa", "owner A key")
	ck.Contains(got, "sk-work-bbbbbbbb", "owner B key")
	for _, k := range got {
		ck.NotEq("sk-ant-central-999999", k, "no request carries the central key")
	}
}

// TestProviderKeySelectionSurvivesResumeAndRespawn pins that Resume and
// RespawnChild copy ProviderKeys from the stored snapshot into the rebuilt
// Session.
func TestProviderKeySelectionSurvivesResumeAndRespawn(t *testing.T) {
	ck := assert.NewAborting(t)
	store := newFakeProviderKeyStore()
	store.add("owner-a", "anthropic", "acme", "sk-acme-123456", false)
	ctrl, _ := newProviderKeyFixture(t, store)
	id := spawnProviderKeyClaude(t, ctrl, protocol.SpawnRequest{
		ProviderKeys: map[string]string{"anthropic": "acme"}, Model: "anthropic/claude-sonnet-4-5",
	}, users.Identity{UserID: "owner-a"})
	ck.Eq("acme", providerKeysOf(t, ctrl, id)["anthropic"], "spawn selection")

	_, err := ctrl.Kill(context.Background(), id, 2*time.Second, time.Second)
	ck.NoError(err, "Kill for resume")
	_, err = ctrl.Resume(context.Background(), id, "")
	ck.Require().NoError(err, "Resume")
	ck.Eq("acme", providerKeysOf(t, ctrl, id)["anthropic"], "resumed selection")

	_, err = ctrl.Kill(context.Background(), id, 2*time.Second, time.Second)
	ck.NoError(err, "Kill for respawn")
	_, err = ctrl.RespawnChild(context.Background(), id, "")
	ck.Require().NoError(err, "RespawnChild")
	ck.Eq("acme", providerKeysOf(t, ctrl, id)["anthropic"], "respawned selection")
}

// TestProviderKeysMethodsAndSettings pins Put/List/SetDefault/Delete/SetBackground
// and the partial settings merge, including the refusals.
func TestProviderKeysMethodsAndSettings(t *testing.T) {
	ck := assert.NewAborting(t)
	store := newFakeProviderKeyStore()
	ctrl, _ := newProviderKeyFixture(t, store)
	ctx := context.Background()

	_, err := ctrl.keys.Put(ctx, "owner-a", "local", "acme", "sk-local-123456", false)
	ck.Eq(protocol.ErrInvalidArgs, controllerErrorCode(t, err), "Put on a keyless provider")
	_, err = ctrl.keys.Put(ctx, "owner-a", "chatgpt", "acme", "sk-gpt-123456", false)
	ck.Eq(protocol.ErrInvalidArgs, controllerErrorCode(t, err), "Put on a ChatGPT provider")
	ck.Eq(protocol.ErrInvalidArgs, controllerErrorCode(t, ctrl.keys.SetDefault(ctx, "owner-a", "nope", "acme")), "SetDefault unknown provider")

	row, err := ctrl.keys.Put(ctx, "owner-a", "anthropic", "acme", "sk-acme-12345678", false)
	ck.Require().NoError(err, "Put")
	ck.True(row.Default, "first key is default")
	ck.Eq("5678", row.Hint, "hint")
	_, err = ctrl.keys.Put(ctx, "owner-a", "openrouter", "work", "sk-work-123456", true)
	ck.Require().NoError(err, "Put openrouter")
	ck.NoError(ctrl.keys.SetDefault(ctx, "owner-a", "anthropic", "acme"), "SetDefault")
	ck.NoError(ctrl.keys.SetBackground(ctx, "owner-a", false), "SetBackground off")

	rows, background, central, err := ctrl.keys.List(ctx, "owner-a")
	ck.Require().NoError(err, "List")
	ck.Len(rows, 2, "stored keys")
	ck.False(background, "background setting")
	ck.Contains(central, "anthropic", "anthropic central provider")
	ck.Contains(central, "openrouter", "openrouter central provider")
	ck.NotContains(central, "local", "keyless provider is not central")

	// Settings merge replaces listed providers and keeps the others.
	ctrl.st.Insert(&childstore.Session{
		ChildID: "c_kid", Kind: protocol.KindClaude, Status: protocol.StatusIdle, OwnerUserID: "owner-a",
		ProviderKeys: map[string]string{"anthropic": "acme", "openrouter": "work"},
		Labels:       map[string]string{},
	})
	ctrl.st.Insert(&childstore.Session{
		ChildID: "c_desc", Kind: protocol.KindClaude, Status: protocol.StatusIdle, OwnerUserID: "owner-a",
		Labels:       map[string]string{childstore.LabelParent: "c_kid"},
		ProviderKeys: map[string]string{"anthropic": "acme", "openrouter": "work"},
	})
	change := map[string]string{"anthropic": "acme"}
	res, err := ctrl.SetChildSettings(ctx, "c_kid", protocol.SettingsChange{ProviderKeys: &change})
	ck.Require().NoError(err, "SetChildSettings")
	ck.Require().NotNil(res.ProviderKeys, "result provider keys")
	ck.EqDeep(map[string]string{"anthropic": "acme", "openrouter": "work"}, *res.ProviderKeys, "merged result")
	ck.Eq("work", providerKeysOf(t, ctrl, "c_desc")["openrouter"], "descendant untouched")

	badUnknown := map[string]string{"anthropic": "ghost"}
	_, err = ctrl.SetChildSettings(ctx, "c_kid", protocol.SettingsChange{ProviderKeys: &badUnknown})
	ck.Eq(protocol.ErrInvalidArgs, controllerErrorCode(t, err), "unknown name refused")
	ck.StrContains(err.Error(), `provider key "ghost"`, "missing name text")

	t.Setenv("PK_TEST_OPENROUTER", "")
	badCentral := map[string]string{"openrouter": providerkeys.Central}
	_, err = ctrl.SetChildSettings(ctx, "c_kid", protocol.SettingsChange{ProviderKeys: &badCentral})
	ck.Eq(protocol.ErrInvalidArgs, controllerErrorCode(t, err), "central with no central key refused")

	childCtx := server.WithIdentity(ctx, &server.Identity{UserID: "owner-a", ChildID: "c_kid", Via: server.ProvenanceChildToken})
	_, err = ctrl.SetChildSettings(childCtx, "c_kid", protocol.SettingsChange{ProviderKeys: &change})
	ck.Eq(protocol.ErrPermissionDenied, controllerErrorCode(t, err), "child credential refused")
}

// TestProviderKeyCacheAndValue pins the value cache: a 30 second TTL, a store
// error serving a cached value younger than five minutes, and a definitive
// missing error never serving one.
func TestProviderKeyCacheAndValue(t *testing.T) {
	ck := assert.NewAborting(t)
	store := newFakeProviderKeyStore()
	store.add("owner-a", "anthropic", "acme", "sk-acme-123456", false)
	ctrl, _ := newProviderKeyFixture(t, store)
	now := time.Now()
	ctrl.keys.now = func() time.Time { return now }
	ref := providerkeys.Ref{Owner: "owner-a", Provider: "anthropic", Name: "acme"}

	value, err := ctrl.keys.Value(context.Background(), ref)
	ck.Require().NoError(err, "first Value")
	ck.Eq("sk-acme-123456", value, "value")
	ck.Eq(1, store.openCalls, "first Value opens once")

	// Within 30 s the cache serves the value without another store read.
	now = now.Add(20 * time.Second)
	value, err = ctrl.keys.Value(context.Background(), ref)
	ck.Require().NoError(err, "cached Value")
	ck.Eq("sk-acme-123456", value, "cached value")
	ck.Eq(1, store.openCalls, "cached Value makes no store read")

	// Past the TTL a store error may serve a value younger than five minutes.
	now = now.Add(15 * time.Second)
	store.openErr = errors.New("connection refused")
	value, err = ctrl.keys.Value(context.Background(), ref)
	ck.Require().NoError(err, "stale fallback on a store error")
	ck.Eq("sk-acme-123456", value, "stale cached value")
	store.openErr = nil

	// A definitive missing error does not fall back to the cached value.
	now = now.Add(45 * time.Second)
	store.openErr = &providerkeys.MissingError{Provider: "anthropic", Name: "acme"}
	_, err = ctrl.keys.Value(context.Background(), ref)
	ck.Error(err, "missing key must not use the stale cache")
	var missing *providerkeys.MissingError
	ck.True(errors.As(err, &missing), "missing error carries MissingError")
	store.openErr = nil

	// Central resolves from the provider's environment key.
	central, err := ctrl.keys.Value(context.Background(), providerkeys.Ref{Provider: "anthropic", Name: providerkeys.Central})
	ck.Require().NoError(err, "central value")
	ck.Eq("sk-ant-central-123456", central, "central key")
}

// TestProviderKeyBatchAndScrub pin the batch key mapping and the scrub set
// including invalidation on a write.
func TestProviderKeyBatchAndScrub(t *testing.T) {
	ck := assert.NewAborting(t)
	store := newFakeProviderKeyStore()
	store.add("owner-a", "anthropic", "acme", "sk-acme-123456", false)
	ctrl, set := newProviderKeyFixture(t, store)
	ctrl.st.Insert(&childstore.Session{
		ChildID: "c_child", Kind: protocol.KindFundi, OwnerUserID: "owner-a",
		ProviderKeys: map[string]string{"anthropic": "acme"},
	})
	ref, err := ctrl.keys.childKeyRef("c_child", "owner-a", "anthropic")
	ck.Require().NoError(err, "childKeyRef user")
	ck.Eq("owner-a", ref.Owner, "ref owner")
	ck.Eq("acme", ref.Name, "ref name")

	ctrl.st.Insert(&childstore.Session{
		ChildID: "c_central", Kind: protocol.KindFundi, OwnerUserID: "owner-a",
	})
	ref, err = ctrl.keys.childKeyRef("c_central", "owner-a", "anthropic")
	ck.Require().NoError(err, "childKeyRef central")
	ck.EqDeep(batch.CentralKey, ref, "central maps to batch.CentralKey exactly")

	p := set.Providers["anthropic"]
	key, err := batchKeyFunc(p, ctrl.keys)(context.Background(), batch.CentralKey)
	ck.Require().NoError(err, "batchKeyFunc central")
	ck.Eq("sk-ant-central-123456", key, "central batch key")
	key, err = batchKeyFunc(p, ctrl.keys)(context.Background(), batch.KeyRef{Owner: "owner-a", Name: "acme"})
	ck.Require().NoError(err, "batchKeyFunc user")
	ck.Eq("sk-acme-123456", key, "user batch key")
	_, err = batchKeyFunc(p, ctrl.keys)(context.Background(), batch.KeyRef{Owner: "owner-a", Name: providerkeys.Central})
	ck.Error(err, "an owner-scoped central key ref must be refused")

	// The scrub set includes provider key values and is invalidated on write.
	ctrl.st.Insert(&childstore.Session{ChildID: "c_scrub", Kind: protocol.KindFundi, OwnerUserID: "owner-a"})
	ck.Eq("x [secret:provider_key.key] y", ctrl.scrubOwner("owner-a")("x sk-acme-123456 y"), "provider key value scrubbed")
	_, err = ctrl.keys.Put(context.Background(), "owner-a", "anthropic", "acme", "sk-acme-rotated-2", false)
	ck.Require().NoError(err, "rotate")
	ck.Eq("x [secret:provider_key.key] y", ctrl.scrubOwner("owner-a")("x sk-acme-rotated-2 y"), "rotated value scrubbed")
	ck.Eq("x sk-acme-123456 y", ctrl.scrubOwner("owner-a")("x sk-acme-123456 y"), "old value no longer scrubbed")

	// DeleteOwner removes the keys and drops the cache.
	ck.NoError(ctrl.keys.DeleteOwner(context.Background(), "owner-a"), "DeleteOwner")
	rows, _, _, err := ctrl.keys.List(context.Background(), "owner-a")
	ck.Require().NoError(err, "List after DeleteOwner")
	ck.Empty(rows, "keys deleted")
}

// TestProviderKeySourceFromContext pins background work's context selection:
// no context selection is central only, a selection names the user key, and a
// non-nil selection missing the provider gives no key.
func TestProviderKeySourceFromContext(t *testing.T) {
	ck := assert.NewAborting(t)
	store := newFakeProviderKeyStore()
	store.add("owner-a", "anthropic", "acme", "sk-acme-123456", false)
	ctrl, _ := newProviderKeyFixture(t, store)
	src := ctrl.keys.SourceFromContext()

	cred, err := src(context.Background(), "anthropic")
	ck.Require().NoError(err, "no selection")
	ck.Eq("sk-ant-central-123456", cred.Value, "no selection uses central")
	ck.Eq("central", cred.ID, "central ID")

	ctx := providerkeys.WithSelection(context.Background(), "owner-a", providerkeys.Selection{"anthropic": "acme"})
	cred, err = src(ctx, "anthropic")
	ck.Require().NoError(err, "selection")
	ck.Eq("sk-acme-123456", cred.Value, "selection value")
	ck.Eq("owner-a/anthropic/acme", cred.ID, "credential ID")

	ctx = providerkeys.WithSelection(context.Background(), "owner-a", providerkeys.Selection{})
	_, err = src(ctx, "anthropic")
	ck.Error(err, "a provider absent from a non-nil selection has no key")
	var keyErr *llm.KeyUnavailableError
	ck.True(errors.As(err, &keyErr), "error %T must be KeyUnavailableError", err)

	ctx = providerkeys.WithSelection(context.Background(), "", providerkeys.Selection{"anthropic": "acme"})
	cred, err = src(ctx, "anthropic")
	ck.Require().NoError(err, "ownerless selection")
	ck.Eq("sk-ant-central-123456", cred.Value, "ownerless context uses central")
}

// TestProviderKeyErrorMessagesNameNoValue pins that errors name the provider
// and key name and never carry a value.
func TestProviderKeyErrorMessagesNameNoValue(t *testing.T) {
	ck := assert.NewAborting(t)
	store := newFakeProviderKeyStore()
	store.add("owner-a", "anthropic", "acme", "sk-acme-supersecret", false)
	store.openErr = errors.New("connection refused")
	ctrl, _ := newProviderKeyFixture(t, store)
	_, err := ctrl.keys.Value(context.Background(), providerkeys.Ref{Owner: "owner-a", Provider: "anthropic", Name: "acme"})
	ck.Require().Error(err, "store error")
	ck.NotStrContains(err.Error(), "sk-acme-supersecret", "error leaks a key value")
	if strings.Contains(err.Error(), "sk-") {
		t.Errorf("error names a value-shaped token: %v", err)
	}
}
