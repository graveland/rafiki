// SPDX-License-Identifier: Apache-2.0

package insights

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/prefixpart"
)

// insertPrefixTurn seeds a turn and sets prefix_key in a follow-up update
// when key is nonempty. Otherwise the key stays NULL.
func insertPrefixTurn(t *testing.T, pool *pgxpool.Pool, convID string, ordinal int, hash, key, content string) {
	t.Helper()
	id := insertTurn(t, pool, convID, seedTurn{ordinal: ordinal, prefixHash: hash, prefixContent: content})
	if key != "" {
		_, err := pool.Exec(t.Context(), `UPDATE conversations.conversation_turn SET prefix_key = $1 WHERE id = $2`, key, id)
		assert.NewAborting(t).NoError(err, "set turn prefix key")
	}
}

func TestDriftIgnoresVolatileFieldsWithKey(t *testing.T) {
	pool := newTestPool(t)
	ins := New(pool)
	for _, tc := range []struct {
		name         string
		keys         []string
		wantDistinct int64
		wantDrift    int64
	}{
		{"stable key", []string{"a", "a", "a"}, 1, 0},
		{"changed key", []string{"a", "b", "b"}, 2, 1},
		{"partly keyed", []string{"", "", "a"}, 3, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewAborting(t)
			convID := insertConversation(t, pool, "client", "")
			for ordinal, key := range tc.keys {
				if key != "" {
					key = fmt.Sprintf("%x", prefixpart.Hash([]byte(convID+key)))
				}
				hash := fmt.Sprintf("%x", prefixpart.Hash(fmt.Appendf(nil, "%s:%d", convID, ordinal)))
				insertPrefixTurn(t, pool, convID, ordinal, hash, key, "")
			}
			stats, err := ins.ConversationStats(t.Context(), ScopeAll(), convID)
			c.NoError(err)
			c.Eq(tc.wantDrift, stats.Prefix.DriftedConversations)
			c.Eq(tc.wantDistinct, stats.Prefix.DistinctPrefixes)
			c.Eq(int64(len(tc.keys)), stats.Prefix.TurnsWithPrefix)
		})
	}
}

func TestDriftFallsBackToHashForUnkeyedConversation(t *testing.T) {
	c := assert.NewAborting(t)
	pool := newTestPool(t)
	convID := insertConversation(t, pool, "client", "")
	insertPrefixTurn(t, pool, convID, 0, convID+"-hash-a", "", "")
	insertPrefixTurn(t, pool, convID, 1, convID+"-hash-b", "", "")
	stats, err := New(pool).ConversationStats(t.Context(), ScopeAll(), convID)
	c.NoError(err)
	c.Eq(int64(1), stats.Prefix.DriftedConversations)
}

func TestPrefixReuseGroupsByKeyAndSeparatesLegacyHash(t *testing.T) {
	c := assert.NewAborting(t)
	pool := newTestPool(t)
	a := insertConversation(t, pool, "client", "alice")
	b := insertConversation(t, pool, "client", "bob")
	legacy := insertConversation(t, pool, "client", "carol")
	key := fmt.Sprintf("%x", prefixpart.Hash([]byte(a)))
	insertPrefixTurn(t, pool, a, 0, a+"-hash", key, "")
	insertPrefixTurn(t, pool, b, 0, "", key, "")
	insertPrefixTurn(t, pool, legacy, 0, key, "", "")

	scope := ScopeSubtree(SubtreeSelector{ConversationIDs: []string{a, b, legacy}})
	stats, err := New(pool).GlobalStats(t.Context(), scope, StatsFilter{})
	c.NoError(err)
	c.Eq(int64(1), stats.Prefix.CrossUserPrefixes)
	c.Eq(int64(2), stats.Prefix.DistinctPrefixes)
	c.Eq(int64(3), stats.Prefix.TurnsWithPrefix)
}

func TestExportSkillCatalogFromSplitPrefix(t *testing.T) {
	c := assert.NewAborting(t)
	pool := newTestPool(t)
	ins := New(pool)
	splitID := insertConversation(t, pool, "client", "")
	raw, err := json.Marshal(map[string]string{
		"system": strings.Repeat("x", prefixpart.MinPartBytes) + "\n- brainstorming: explore ideas " + splitID,
	})
	c.NoError(err)
	key, err := prefixpart.Key(raw)
	c.NoError(err)
	split, parts, err := prefixpart.Split(raw)
	c.NoError(err)
	c.Eq(1, len(parts), "system text is stored as a part")
	c.NoError(prefixpart.StoreParts(t.Context(), pool, parts))
	insertPrefixTurn(t, pool, splitID, 0, "", key, string(split))

	rawID := insertConversation(t, pool, "client", "")
	insertPrefixTurn(t, pool, rawID, 0, "", "", string(raw))
	withSplit, err := ins.Export(t.Context(), ScopeAll(), splitID)
	c.NoError(err)
	withRaw, err := ins.Export(t.Context(), ScopeAll(), rawID)
	c.NoError(err)
	c.EqDeep([]string{"brainstorming"}, withSplit.AvailableSkills)
	c.EqDeep(withRaw.AvailableSkills, withSplit.AvailableSkills)

	// Test the existing and missing hashes independently: expanding the first
	// would leak a skill into the catalog; expanding the second would fail.
	missing := prefixpart.Hash([]byte("missing-" + splitID))
	for _, tc := range []struct {
		name string
		hash [32]byte
	}{{"existing part", parts[0].Hash}, {"missing part", missing}} {
		t.Run("legacy literal/"+tc.name, func(t *testing.T) {
			c := assert.NewAborting(t)
			id := insertConversation(t, pool, "client", "")
			literal := fmt.Sprintf(`{"system":["- writing-plans: draft a plan %s",{"$part":"%x"}]}`, id, tc.hash)
			insertPrefixTurn(t, pool, id, 0, "", "", literal)
			tr, err := ins.Export(t.Context(), ScopeAll(), id)
			c.NoError(err)
			c.EqDeep([]string{"writing-plans"}, tr.AvailableSkills)
		})
	}
	t.Run("missing part on keyed row", func(t *testing.T) {
		c := assert.NewAborting(t)
		id := insertConversation(t, pool, "client", "")
		insertPrefixTurn(t, pool, id, 0, "", key, fmt.Sprintf(`{"system":{"$part":"%x"}}`, missing))
		_, err := ins.Export(t.Context(), ScopeAll(), id)
		c.ErrorContains(err, "export: expand prefix_content: prefixpart: missing part")
	})

	malformed := fmt.Sprintf(`{"system":["- writing-plans: draft a plan %s",{"$part":"XYZ"}]}`, splitID)
	t.Run("malformed marker on keyed row", func(t *testing.T) {
		c := assert.NewAborting(t)
		id := insertConversation(t, pool, "client", "")
		insertPrefixTurn(t, pool, id, 0, "", key, malformed)
		_, err := ins.Export(t.Context(), ScopeAll(), id)
		c.ErrorContains(err, "export: expand prefix_content: prefixpart: malformed part reference")
	})
	t.Run("legacy literal/malformed marker", func(t *testing.T) {
		c := assert.NewAborting(t)
		id := insertConversation(t, pool, "client", "")
		insertPrefixTurn(t, pool, id, 0, "", "", malformed)
		tr, err := ins.Export(t.Context(), ScopeAll(), id)
		c.NoError(err)
		c.EqDeep([]string{"writing-plans"}, tr.AvailableSkills)
	})
}
