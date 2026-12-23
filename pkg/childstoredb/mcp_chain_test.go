package childstoredb

import (
	"context"
	"fmt"
	"testing"
	"time"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/protocol"

	"github.com/multigres/testkit/assert"
)

// TestMCPChainRoundTripThroughPostgres pins the ChildConfig JSONB field for
// the MCP chain: nil, an empty outer list and nested inner empty sets each
// come back exactly as written, so an empty set never collapses into nil on
// its way through the database.
func TestMCPChainRoundTripThroughPostgres(t *testing.T) {
	pool := testPool(t)
	s := New(pool)
	ctx := context.Background()

	cases := []struct {
		name  string
		chain [][]string
	}{
		{"nil", nil},
		{"empty outer", [][]string{}},
		{"nested empties", [][]string{{}, {"all"}, {}, {"linear-*", "github"}}},
		{"single set", [][]string{{"all"}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cc := assert.NewCollecting(t)
			id := fmt.Sprintf("c_mcpchain_%s_%d", tc.name, time.Now().UnixNano())
			rec := childstore.ChildRecord{
				ChildID:   id,
				Kind:      protocol.KindFundi,
				Status:    string(protocol.StatusIdle),
				SpawnedAt: time.Now(),
				Config:    childstore.ChildConfig{MCPChain: tc.chain},
			}
			cc.Require().NoError(s.Upsert(ctx, rec), "Upsert")
			t.Cleanup(func() { _ = s.Delete(context.Background(), id) })

			got := findRecord(t, s, id)
			if tc.chain == nil {
				cc.Nil(got.Config.MCPChain, "nil chain came back non-nil")
				return
			}
			cc.Require().NotNil(got.Config.MCPChain, "chain came back nil")
			cc.EqDeep(tc.chain, got.Config.MCPChain, "chain")
			cc.Eq(len(tc.chain), len(got.Config.MCPChain), "chain length")
			for i, set := range tc.chain {
				if set == nil {
					continue
				}
				cc.Require().NotNil(got.Config.MCPChain[i], "set %d came back nil", i)
				cc.Eq(len(set), len(got.Config.MCPChain[i]), "set %d length", i)
			}
		})
	}
}

// TestMCPChainLegacyRowReadsNil pins that a row whose config JSON has no
// mcpChain key decodes as nil, which is how EffectiveMCPChain tells a legacy
// row from one spawned with a chain.
func TestMCPChainLegacyRowReadsNil(t *testing.T) {
	c := assert.NewCollecting(t)
	pool := testPool(t)
	s := New(pool)
	ctx := context.Background()

	id := fmt.Sprintf("c_mcpchain_legacy_%d", time.Now().UnixNano())
	rec := childstore.ChildRecord{
		ChildID:   id,
		Kind:      protocol.KindFundi,
		Status:    string(protocol.StatusIdle),
		SpawnedAt: time.Now(),
	}
	c.Require().NoError(s.Upsert(ctx, rec), "Upsert")
	t.Cleanup(func() { _ = s.Delete(context.Background(), id) })

	_, err := pool.Exec(ctx,
		`UPDATE conversations.child SET config = '{"systemPrompt":"legacy"}'::jsonb WHERE child_id = $1`, id)
	c.Require().NoError(err, "override config JSON")

	got := findRecord(t, s, id)
	c.Nil(got.Config.MCPChain, "a config document without mcpChain must decode as nil")
	c.Eq("legacy", got.Config.SystemPrompt, "SystemPrompt")
}
