// SPDX-License-Identifier: Apache-2.0

package presetsdb

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"go.graveland.dev/rafiki/pkg/presets"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/store"
	"go.graveland.dev/rafiki/pkg/users"
	"go.graveland.dev/rafiki/pkg/usersdb"

	"github.com/multigres/testkit/assert"
)

// testStore gives each test its own scratch database, migrated fresh —
// mirrors pkg/skillsdb/postgres_test.go's testStore, so this never touches a
// developer's real database.
func testStore(t *testing.T) (presets.Store, *pgxpool.Pool) {
	t.Helper()
	c := assert.NewAborting(t)
	dsn := os.Getenv("RAFIKI_TEST_DSN")
	if dsn == "" {
		c.Eq("", os.Getenv("RAFIKI_REQUIRE_DB"), "RAFIKI_TEST_DSN not set but RAFIKI_REQUIRE_DB is")
		t.Skip("RAFIKI_TEST_DSN not set; skipping integration test")
	}
	ctx := context.Background()

	admin, err := pgxpool.New(ctx, dsn)
	c.NoError(err, "connect admin")
	t.Cleanup(admin.Close)

	name := fmt.Sprintf("rafiki_presets_%d", time.Now().UnixNano())
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+name); err != nil {
		t.Fatalf("create scratch db: %v", err)
	}
	t.Cleanup(func() {
		_, _ = admin.Exec(context.Background(), "DROP DATABASE "+name+" WITH (FORCE)")
	})

	cfg, err := pgxpool.ParseConfig(dsn)
	c.NoError(err, "parse dsn")
	cfg.ConnConfig.Database = name
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	c.NoError(err, "connect scratch db")
	t.Cleanup(pool.Close)

	c.NoError(store.Migrate(ctx, pool), "migrate")
	return NewPostgresStore(pool), pool
}

// newOwner creates a real conversations.users row and returns its id:
// owner_user_id is a uuid FK to that table, so attribution must go through
// real users, exactly as production callers resolve it.
func newOwner(t *testing.T, pool *pgxpool.Pool, username string) string {
	t.Helper()
	u, _, err := usersdb.NewPostgresStore(pool).Create(context.Background(), users.NewUser{Username: username})
	assert.NewAborting(t).NoError(err, "create user %s", username)
	return u.ID
}

// The array allowlists are TRI-STATE end to end: Go nil must survive the
// round trip as SQL NULL and come back nil (the kind's default), while a
// non-nil empty slice must come back NON-NIL empty ("none") -- never
// collapsed into one another. reflect.DeepEqual(nil, []string{}) is false,
// so each case asserts pointer state explicitly, not just a len() that a
// collapsed value would also pass. Also covers ContextFiles nil/false/true
// and MaxCost nil vs 0.
func TestPresetStoreTriStateRoundTrip(t *testing.T) {
	ck := assert.NewCollecting(t)
	st, _ := testStore(t)
	ctx := context.Background()

	boolPtr := func(b bool) *bool { return &b }
	floatPtr := func(f float64) *float64 { return &f }

	slices := []struct {
		name string
		want []string
	}{
		{"tri-nil", nil},
		{"tri-none", []string{}},
		{"tri-some", []string{"a", "b"}},
	}
	for _, s := range slices {
		_, err := st.Put(ctx, "", presets.Record{
			Name: s.name, Kind: presets.KindFundi,
			Tools: s.want, Skills: s.want, MCPServers: s.want, Secrets: s.want,
		})
		ck.Require().NoError(err, "put %s", s.name)
	}
	for _, s := range slices {
		got, err := st.Get(ctx, "", s.name)
		ck.Require().NoError(err, "get %s", s.name)
		ck.NotNil(got.Labels, "%s: Labels = nil, want a non-nil map (never nil after a read)", s.name)
		for _, field := range []struct {
			label string
			slice []string
		}{
			{"tools", got.Tools},
			{"skills", got.Skills},
			{"mcp_servers", got.MCPServers},
			{"secrets", got.Secrets},
		} {
			switch {
			case s.want == nil:
				ck.Nil(field.slice, "%s.%s = %#v, want nil (the kind default)", s.name, field.label, field.slice)
			case len(s.want) == 0:
				ck.False(field.slice == nil || len(field.slice) != 0, "%s.%s = %#v, want NON-NIL and empty (\"none\")", s.name, field.label, field.slice)
			default:
				ck.False(field.slice == nil || len(field.slice) != len(s.want) || field.slice[0] != s.want[0] || field.slice[1] != s.want[1], "%s.%s = %#v, want exactly %#v", s.name, field.label, field.slice, s.want)
			}
		}
	}

	contexts := []struct {
		name string
		want *bool
	}{
		{"ctx-nil", nil},
		{"ctx-false", boolPtr(false)},
		{"ctx-true", boolPtr(true)},
	}
	for _, c := range contexts {
		if _, err := st.Put(ctx, "", presets.Record{Name: c.name, Kind: presets.KindFundi, ContextFiles: c.want}); err != nil {
			t.Fatalf("put %s: %v", c.name, err)
		}
		got, err := st.Get(ctx, "", c.name)
		ck.Require().NoError(err, "get %s", c.name)
		ck.Eq((c.want == nil), (got.ContextFiles == nil), "%s: ContextFiles nil-ness = %v, want %v", c.name, got.ContextFiles == nil, c.want == nil)
		if c.want != nil && (*got.ContextFiles != *c.want) {
			t.Errorf("%s: ContextFiles = %v, want %v", c.name, *got.ContextFiles, *c.want)
		}
	}

	costs := []struct {
		name string
		want *float64
	}{
		{"cost-nil", nil},
		{"cost-zero", floatPtr(0)},
	}
	for _, c := range costs {
		if _, err := st.Put(ctx, "", presets.Record{Name: c.name, Kind: presets.KindFundi, MaxCost: c.want}); err != nil {
			t.Fatalf("put %s: %v", c.name, err)
		}
		got, err := st.Get(ctx, "", c.name)
		ck.Require().NoError(err, "get %s", c.name)
		ck.Eq((c.want == nil), (got.MaxCost == nil), "%s: MaxCost nil-ness = %v, want %v", c.name, got.MaxCost == nil, c.want == nil)
		if c.want != nil && (*got.MaxCost != *c.want) {
			t.Errorf("%s: MaxCost = %v, want %v", c.name, *got.MaxCost, *c.want)
		}
	}
}

// The nullable-by-absence text columns (provider, model, thinking, executor,
// system_prompt, append_system_prompt, written_by_child) encode "unset" as
// SQL NULL, never the empty string: Put maps Go "" through NULLIF and the
// read path COALESCEs NULL back to "". Get alone cannot prove the NULL half
// -- COALESCE hides a dropped NULLIF behind a read-back "" -- so the unset
// case also asserts the RAW columns are NULL through the pool.
func TestPresetStoreTextColumnsRoundTrip(t *testing.T) {
	ck := assert.NewCollecting(t)
	st, pool := testStore(t)
	ctx := context.Background()

	cols := []struct {
		column string                        // conversations.presets column
		value  string                        // non-empty value that must round-trip exactly
		set    func(*presets.Record, string) // the Record field the column is written from
		get    func(presets.Record) string   // the Record field the column scans into
	}{
		{"provider", "openrouter",
			func(r *presets.Record, v string) { r.Provider = v },
			func(r presets.Record) string { return r.Provider }},
		{"model", "z-ai/glm-4.6",
			func(r *presets.Record, v string) { r.Model = v },
			func(r presets.Record) string { return r.Model }},
		{"thinking", "high",
			func(r *presets.Record, v string) { r.Thinking = v },
			func(r presets.Record) string { return r.Thinking }},
		{"executor", "env=work,os=linux",
			func(r *presets.Record, v string) { r.Executor = v },
			func(r presets.Record) string { return r.Executor }},
		{"system_prompt", "You are a reviewer.",
			func(r *presets.Record, v string) { r.SystemPrompt = v },
			func(r presets.Record) string { return r.SystemPrompt }},
		{"append_system_prompt", "Be terse.",
			func(r *presets.Record, v string) { r.AppendSystemPrompt = v },
			func(r presets.Record) string { return r.AppendSystemPrompt }},
		{"written_by_child", "spawn-1",
			func(r *presets.Record, v string) { r.WrittenByChild = v },
			func(r presets.Record) string { return r.WrittenByChild }},
	}

	// Unset: every field is the zero "" -- stored as SQL NULL, read back "".
	if _, err := st.Put(ctx, "", presets.Record{Name: "text-unset", Kind: presets.KindFundi}); err != nil {
		t.Fatalf("put text-unset: %v", err)
	}
	got, err := st.Get(ctx, "", "text-unset")
	ck.Require().NoError(err, "get text-unset")
	for _, c := range cols {
		v := c.get(got)
		ck.Eq("", v, "text-unset.%s = %q, want \"\" (unset round-trips)", c.column, v)
	}
	var unsetIsNull bool
	ck.Require().NoError(pool.QueryRow(ctx, `SELECT
			provider IS NULL AND model IS NULL AND thinking IS NULL AND executor IS NULL
			AND system_prompt IS NULL AND append_system_prompt IS NULL AND written_by_child IS NULL
			FROM conversations.presets WHERE name = 'text-unset'`).Scan(&unsetIsNull), "read raw unset row")
	ck.True(unsetIsNull, "unset text columns must be stored as SQL NULL, not '' -- a NULLIF is missing from Put")

	// Non-empty: every column set at once (distinct values would also expose
	// a swapped NULLIF placeholder); each must come back exactly.
	full := presets.Record{Name: "text-full", Kind: presets.KindFundi}
	for _, c := range cols {
		c.set(&full, c.value)
	}
	if _, err := st.Put(ctx, "", full); err != nil {
		t.Fatalf("put text-full: %v", err)
	}
	got, err = st.Get(ctx, "", "text-full")
	ck.Require().NoError(err, "get text-full")
	for _, c := range cols {
		v := c.get(got)
		ck.Eq(c.value, v, "text-full.%s = %q, want exactly", c.column, v)
	}
}

// Put is append-only: two Puts under one name leave two rows, Get serves the
// second (higher id), and History returns both, newest first.
func TestPresetStoreAppendOnlyLatest(t *testing.T) {
	c := assert.NewCollecting(t)
	st, pool := testStore(t)
	ctx := context.Background()
	owner := newOwner(t, pool, "preset-append")

	first, err := st.Put(ctx, owner, presets.Record{Name: "review", Kind: presets.KindFundi, Description: "v1"})
	c.Require().NoError(err, "put first")
	second, err := st.Put(ctx, owner, presets.Record{Name: "review", Kind: presets.KindFundi, Description: "v2"})
	c.Require().NoError(err, "put second")
	c.Require().NotEq(second.ID, first.ID, "second Put returned id")

	got, err := st.Get(ctx, owner, "review")
	c.Require().NoError(err, "get")
	c.Require().False(got.ID != second.ID || got.Description != "v2", "get = %+v, want the second Put's row (id %d, description v2)", got, second.ID)

	hist, err := st.History(ctx, owner, "review")
	c.Require().NoError(err, "history")
	c.Require().Len(hist, 2, "history = %d rows, want 2", len(hist))
	if hist[0].ID != second.ID || hist[1].ID != first.ID {
		t.Fatalf("history ids = [%d %d], want newest first [%d %d]", hist[0].ID, hist[1].ID, second.ID, first.ID)
	}
	c.False(hist[0].DeletedAt != nil || hist[1].DeletedAt != nil, "live history rows must have nil DeletedAt: %+v", hist)
}

// Delete stamps every live version in place: Get and List then find nothing,
// History still returns both rows (now with non-nil DeletedAt), and a fresh
// Put revives the name. A delete of an unknown name is ErrNotFound.
func TestPresetStoreDeleteHidesAndPutRevives(t *testing.T) {
	c := assert.NewCollecting(t)
	st, pool := testStore(t)
	ctx := context.Background()
	owner := newOwner(t, pool, "preset-del-revive")

	if _, err := st.Put(ctx, owner, presets.Record{Name: "seat", Kind: presets.KindFundi, Description: "v1"}); err != nil {
		t.Fatalf("put v1: %v", err)
	}
	if _, err := st.Put(ctx, owner, presets.Record{Name: "seat", Kind: presets.KindFundi, Description: "v2"}); err != nil {
		t.Fatalf("put v2: %v", err)
	}
	c.Require().NoError(st.Delete(ctx, owner, "seat"), "delete")
	if _, err := st.Get(ctx, owner, "seat"); !errors.Is(err, presets.ErrNotFound) {
		t.Fatalf("get after delete = %v, want ErrNotFound", err)
	}
	rows, err := st.List(ctx, owner, "")
	c.Require().NoError(err, "list after delete")
	c.Require().Empty(rows, "list after delete")
	hist, err := st.History(ctx, owner, "seat")
	c.Require().NoError(err, "history after delete")
	c.Require().Len(hist, 2, "history after delete = %d rows, want both versions", len(hist))
	for _, h := range hist {
		c.NotNil(h.DeletedAt, "history row id %d has nil DeletedAt after delete", h.ID)
	}

	third, err := st.Put(ctx, owner, presets.Record{Name: "seat", Kind: presets.KindFundi, Description: "v3"})
	c.Require().NoError(err, "re-put")
	got, err := st.Get(ctx, owner, "seat")
	c.Require().NoError(err, "get after re-put")
	c.Require().False(got.ID != third.ID || got.Description != "v3", "get after re-put = %+v, want the fresh row (id %d, v3)", got, third.ID)

	c.Require().ErrorIs(st.Delete(ctx, owner, "ghost"), presets.ErrNotFound, "delete of unknown name")
}

// Owner scoping is absolute: owner B and the unattributed bucket must never
// see owner A's preset, and "" sees only "" rows.
func TestPresetStoreOwnerScoping(t *testing.T) {
	c := assert.NewAborting(t)
	st, pool := testStore(t)
	ctx := context.Background()
	ownerA := newOwner(t, pool, "preset-owner-a")
	ownerB := newOwner(t, pool, "preset-owner-b")

	a, err := st.Put(ctx, ownerA, presets.Record{Name: "shared", Kind: presets.KindFundi, Description: "a's"})
	c.NoError(err, "put a")
	b, err := st.Put(ctx, ownerB, presets.Record{Name: "shared", Kind: presets.KindFundi, Description: "b's"})
	c.NoError(err, "put b")
	unattr, err := st.Put(ctx, "", presets.Record{Name: "shared", Kind: presets.KindFundi, Description: "unattributed"})
	c.NoError(err, "put unattributed")

	want := map[string]presets.Record{ownerA: a, ownerB: b, "": unattr}
	for owner, rec := range want {
		got, err := st.Get(ctx, owner, "shared")
		c.NoError(err, "get %q", owner)
		c.False(got.ID != rec.ID || got.OwnerUserID != owner || got.Description != rec.Description, "get %q = %+v, want own row id %d: another owner's row must not leak", owner, got, rec.ID)
		rows, err := st.List(ctx, owner, "")
		c.NoError(err, "list %q", owner)
		c.False(len(rows) != 1 || rows[0].ID != rec.ID, "list %q = %+v, want exactly own row id %d", owner, rows, rec.ID)
	}
}

// The prefix filter is a literal prefix match, not LIKE: names local:a,
// local:b, default:a and local_x filtered by "local:" return exactly the two
// local: names -- local_x's underscore must not act as a wildcard.
func TestPresetStoreListPrefix(t *testing.T) {
	c := assert.NewAborting(t)
	st, pool := testStore(t)
	ctx := context.Background()
	owner := newOwner(t, pool, "preset-prefix")

	for _, name := range []string{"local:a", "local:b", "default:a", "local_x"} {
		if _, err := st.Put(ctx, owner, presets.Record{Name: name, Kind: presets.KindFundi}); err != nil {
			t.Fatalf("put %s: %v", name, err)
		}
	}
	rows, err := st.List(ctx, owner, "local:")
	c.NoError(err, "list prefix")
	var names []string
	for _, r := range rows {
		names = append(names, r.Name)
	}
	c.False(len(names) != 2 || names[0] != "local:a" || names[1] != "local:b", "list prefix %q = %v, want exactly [local:a local:b] ordered by name", "local:", names)

	all, err := st.List(ctx, owner, "")
	c.NoError(err, "list all")
	c.Len(all, 4, "list with empty prefix = %d rows, want all 4", len(all))
}

// A raw INSERT bypasses Validate entirely: the table's own CHECK must refuse
// a claude preset carrying a tools allowlist, independent of the domain rule.
func TestPresetStoreCheckRejectsClaudeTools(t *testing.T) {
	_, pool := testStore(t)
	ctx := context.Background()
	_, err := pool.Exec(ctx,
		`INSERT INTO conversations.presets (name, kind, tools) VALUES ('x', 'claude', '{}')`)
	assert.NewAborting(t).Error(err, "raw INSERT of a claude preset with tools = nil error, want the CHECK constraint to reject it")
}

// TestPresetStoreScriptKindRoundTrip pins the script-kind preset: a clean
// script preset inserts and reads back, and one carrying an LLM-shaping knob
// is refused by the database's own CHECK (0040's script arm), not merely by
// pkg/presets.Validate — the DB is the last gate Validate might be bypassed
// by.
func TestPresetStoreScriptKindRoundTrip(t *testing.T) {
	c := assert.NewAborting(t)
	st, _ := testStore(t)
	ctx := context.Background()

	if _, err := st.Put(ctx, "", presets.Record{
		Name: "script-roundtrip", Kind: presets.KindScript, MaxDepth: intPtr(1),
	}); err != nil {
		t.Fatalf("put a clean script preset: %v", err)
	}
	got, err := st.Get(ctx, "", "script-roundtrip")
	c.NoError(err, "get")
	c.Eq(presets.KindScript, got.Kind, "kind")

	for _, bad := range []struct {
		field string
		rec   presets.Record
	}{
		{"model", presets.Record{Name: "script-bad-model", Kind: presets.KindScript, Model: "anthropic/x"}},
		{"provider", presets.Record{Name: "script-bad-provider", Kind: presets.KindScript, Provider: "anthropic"}},
		{"thinking", presets.Record{Name: "script-bad-thinking", Kind: presets.KindScript, Thinking: "high"}},
		{"tools", presets.Record{Name: "script-bad-tools", Kind: presets.KindScript, Tools: []string{"read"}}},
		{"system_prompt", presets.Record{Name: "script-bad-prompt", Kind: presets.KindScript, SystemPrompt: "sp"}},
	} {
		if _, err := st.Put(ctx, "", bad.rec); err == nil {
			t.Errorf("script preset with %s set was accepted; the CHECK must refuse it", bad.field)
		}
	}
}

func intPtr(i int) *int { return &i }

// TestPresetStoreWorkspaceToolsNull pins the NULL ↔ nil rule for the preset
// column: nil means unset (the spawn's own choice stands) and must be stored as
// SQL NULL, never ”, while each set value round-trips exactly. Get alone
// cannot prove the NULL half — a missing NULLIF would read back as "" — so the
// unset case also asserts the RAW column through the pool.
func TestPresetStoreWorkspaceToolsNull(t *testing.T) {
	c := assert.NewCollecting(t)
	st, pool := testStore(t)
	ctx := context.Background()

	if _, err := st.Put(ctx, "", presets.Record{Name: "ws-unset", Kind: presets.KindClaude}); err != nil {
		t.Fatalf("put ws-unset: %v", err)
	}
	got, err := st.Get(ctx, "", "ws-unset")
	c.Require().NoError(err, "get ws-unset")
	c.Nil(got.WorkspaceTools, "ws-unset.WorkspaceTools = %v, want nil (unset)", got.WorkspaceTools)

	var storedNull bool
	c.Require().NoError(pool.QueryRow(ctx,
		`SELECT workspace_tools IS NULL FROM conversations.presets WHERE name = 'ws-unset'`).Scan(&storedNull),
		"read raw ws-unset row")
	c.True(storedNull, "an unset workspace_tools must be stored as SQL NULL, not '' -- a NULLIF is missing from Put")

	for _, want := range []string{"native", "rafiki"} {
		name := "ws-" + want
		if _, err := st.Put(ctx, "", presets.Record{Name: name, Kind: presets.KindClaude, WorkspaceTools: &want}); err != nil {
			t.Fatalf("put %s: %v", name, err)
		}
		got, err := st.Get(ctx, "", name)
		c.Require().NoError(err, "get %s", name)
		c.Require().NotNil(got.WorkspaceTools, "%s.WorkspaceTools = nil, want %q", name, want)
		c.Eq(want, *got.WorkspaceTools, "%s.WorkspaceTools", name)
	}
}

func TestPresetStorePinsRoundTrip(t *testing.T) {
	c := assert.NewAborting(t)
	s, _ := testStore(t)
	for i, pins := range [][]protocol.PinSpec{nil, {}, {{Text: "keep", Why: "first"}, {MemoryPath: "user.rules", Why: "second"}}} {
		name := fmt.Sprintf("pin-seat-%d", i)
		row, err := s.Put(t.Context(), "", presets.Record{Name: name, Kind: presets.KindFundi, Pins: pins})
		c.NoError(err)
		c.True(slices.Equal(pins, row.Pins))
		got, err := s.Get(t.Context(), "", name)
		c.NoError(err)
		c.True(slices.Equal(pins, got.Pins))
	}
}

// TestPresetStoreProviderKeysKeepsNilAndEmptyDistinct pins the preset column's
// tri-state: nil is SQL NULL (the preset does not choose keys), {} is a JSONB
// empty object, and a populated selection round-trips -- through Get and
// History alike, never collapsed.
func TestPresetStoreProviderKeysKeepsNilAndEmptyDistinct(t *testing.T) {
	c := assert.NewAborting(t)
	st, pool := testStore(t)
	ctx := context.Background()

	cases := []struct {
		name string
		keys map[string]string
	}{
		{"keys-nil", nil},
		{"keys-empty", map[string]string{}},
		{"keys-some", map[string]string{"openrouter": "acme", "anthropic": "work"}},
	}
	for _, tc := range cases {
		_, err := st.Put(ctx, "", presets.Record{Name: tc.name, Kind: presets.KindFundi, ProviderKeys: tc.keys})
		c.NoError(err, "put %s", tc.name)
	}
	for _, tc := range cases {
		got, err := st.Get(ctx, "", tc.name)
		c.Require().NoError(err, "get %s", tc.name)
		var isNull bool
		c.Require().NoError(pool.QueryRow(ctx,
			`SELECT provider_keys IS NULL FROM conversations.presets WHERE name = $1`, tc.name).Scan(&isNull),
			"read raw %s row", tc.name)
		switch {
		case tc.keys == nil:
			c.True(isNull, "%s must be stored as SQL NULL", tc.name)
			c.Nil(got.ProviderKeys, "%s.ProviderKeys = %#v, want nil", tc.name, got.ProviderKeys)
		case len(tc.keys) == 0:
			c.False(isNull, "%s must be stored as JSONB {}, not NULL", tc.name)
			c.Require().NotNil(got.ProviderKeys, "%s.ProviderKeys = nil, want a non-nil empty map", tc.name)
			c.Len(got.ProviderKeys, 0, "%s.ProviderKeys", tc.name)
		default:
			c.False(isNull, "%s must not be NULL", tc.name)
			c.EqDeep(tc.keys, got.ProviderKeys, "%s.ProviderKeys", tc.name)
		}
		hist, err := st.History(ctx, "", tc.name)
		c.Require().NoError(err, "history %s", tc.name)
		if tc.keys == nil {
			c.Nil(hist[0].ProviderKeys, "%s history must keep nil", tc.name)
		} else {
			c.EqDeep(tc.keys, hist[0].ProviderKeys, "%s history", tc.name)
		}
	}
}

// TestPresetStoreClaudeMCPCheck pins the database CHECK after migration 0106:
// a claude preset may name the MCP servers it connects, while the claude arm
// still refuses its other fundi-only knobs and a script preset is still
// refused by presets_script_check. Raw INSERTs, because Validate is not the
// gate under test here.
func TestPresetStoreClaudeMCPCheck(t *testing.T) {
	c := assert.NewAborting(t)
	_, pool := testStore(t)
	ctx := context.Background()

	if _, err := pool.Exec(ctx,
		`INSERT INTO conversations.presets (name, kind, mcp_servers) VALUES ('x-claude-mcp', 'claude', ARRAY['linear-acme'])`); err != nil {
		t.Fatalf("raw INSERT of a claude preset with mcp_servers = %v, want the CHECK to accept it", err)
	}
	for _, tc := range []struct {
		name string
		sql  string
	}{
		{
			name: "claude preset with tools",
			sql:  `INSERT INTO conversations.presets (name, kind, tools) VALUES ('x-claude-tools', 'claude', ARRAY['Bash'])`,
		},
		{
			name: "claude preset with system_prompt",
			sql:  `INSERT INTO conversations.presets (name, kind, system_prompt) VALUES ('x-claude-prompt', 'claude', 'be brief')`,
		},
	} {
		_, err := pool.Exec(ctx, tc.sql)
		c.Require().Error(err, "raw INSERT of a %s = nil error, want presets_check to refuse it", tc.name)
		c.StrContains(err.Error(), "presets_check", "the refusal of a %s must come from the claude arm's CHECK", tc.name)
	}
	_, err := pool.Exec(ctx,
		`INSERT INTO conversations.presets (name, kind, mcp_servers) VALUES ('x-script-mcp', 'script', ARRAY['linear-acme'])`)
	c.Require().Error(err, "raw INSERT of a script preset with mcp_servers = nil error, want the CHECK to refuse it")
	c.StrContains(err.Error(), "presets_script_check", "the refusal must come from the script arm's CHECK")
}

// TestPresetStoreClaudeToolSelectionRoundTrip pins the two claude lists at the
// preset row: SQL NULL stays nil (no choice stored), an empty array stays a
// non-nil empty list (none), and a set list comes back intact.
func TestPresetStoreClaudeToolSelectionRoundTrip(t *testing.T) {
	ck := assert.NewCollecting(t)
	st, _ := testStore(t)
	ctx := context.Background()

	cases := []struct {
		name    string
		servers []string
		tools   []string
	}{
		{"claude-tri-nil", nil, nil},
		{"claude-tri-none", []string{}, []string{}},
		{"claude-tri-some", []string{"github", "linear/acme"}, []string{"Bash", "Read"}},
	}
	for _, tc := range cases {
		if _, err := st.Put(ctx, "", presets.Record{
			Name: tc.name, Kind: presets.KindClaude,
			ClaudeMCPServers: tc.servers, ClaudeTools: tc.tools,
		}); err != nil {
			t.Fatalf("put %s: %v", tc.name, err)
		}
	}
	for _, tc := range cases {
		got, err := st.Get(ctx, "", tc.name)
		ck.Require().NoError(err, "get %s", tc.name)
		for _, field := range []struct {
			label string
			want  []string
			slice []string
		}{
			{"claude_mcp_servers", tc.servers, got.ClaudeMCPServers},
			{"claude_tools", tc.tools, got.ClaudeTools},
		} {
			switch {
			case field.want == nil:
				ck.Nil(field.slice, "%s.%s = %#v, want nil (no choice stored)", tc.name, field.label, field.slice)
			case len(field.want) == 0:
				ck.False(field.slice == nil || len(field.slice) != 0, "%s.%s = %#v, want NON-NIL and empty", tc.name, field.label, field.slice)
			default:
				ck.EqDiff(field.want, field.slice, "%s.%s", tc.name, field.label)
			}
		}
	}
}
