// SPDX-License-Identifier: Apache-2.0

package childstoredb

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/protocol"
)

// providerKeysPrefix keeps one run's child ids clear of the shared scratch
// database's history; every row is hard-deleted in cleanup.
func providerKeysPrefix() string {
	return fmt.Sprintf("c_providerkeys%d", time.Now().UnixNano())
}

func providerKeysRecord(id string, keys map[string]string) childstore.ChildRecord {
	return childstore.ChildRecord{
		ChildID:      id,
		Kind:         protocol.KindFundi,
		Status:       string(protocol.StatusIdle),
		SpawnedAt:    time.Now(),
		ProviderKeys: keys,
	}
}

// TestProviderKeysRoundTripThroughTheChildRow pins the storage half: NULL, {}
// and a populated selection each round-trip through the row and stay distinct.
func TestProviderKeysRoundTripThroughTheChildRow(t *testing.T) {
	c := assert.NewCollecting(t)
	pool := testPool(t)
	s := New(pool)
	ctx := context.Background()

	p := providerKeysPrefix()
	nilID, emptyID, someID := p+"_nil", p+"_empty", p+"_some"
	t.Cleanup(func() {
		_, _ = pool.Exec(context.Background(),
			`DELETE FROM conversations.child WHERE child_id = ANY($1)`, []string{nilID, emptyID, someID})
	})

	c.NoError(s.Upsert(ctx, providerKeysRecord(nilID, nil)), "upsert nil")
	c.NoError(s.Upsert(ctx, providerKeysRecord(emptyID, map[string]string{})), "upsert empty")
	c.NoError(s.Upsert(ctx, providerKeysRecord(someID, map[string]string{"openrouter": "acme"})), "upsert populated")

	gotNil := findRecord(t, s, nilID)
	c.Nil(gotNil.ProviderKeys, "a row written with nil must read back nil (SQL NULL)")

	gotEmpty := findRecord(t, s, emptyID)
	c.Require().NotNil(gotEmpty.ProviderKeys, "a row written with {} must read back non-nil")
	c.Len(gotEmpty.ProviderKeys, 0, "{} stays empty")

	gotSome := findRecord(t, s, someID)
	c.EqDeep(map[string]string{"openrouter": "acme"}, gotSome.ProviderKeys, "populated selection")

	snap := childstore.SessionFromRecord(gotSome).Snapshot()
	c.EqDeep(map[string]string{"openrouter": "acme"}, childstore.RecordFromSnapshot(snap).ProviderKeys, "snapshot round trip")
}

// TestStaleFullRowUpsertNeverReplacesProviderKeys is the stale-snapshot
// regression: provider_keys is written by the INSERT of a fresh row and by
// SetChildSettings afterwards, never by the conflict branch of the upsert, so
// a full-row write built before a settings change cannot undo it.
func TestStaleFullRowUpsertNeverReplacesProviderKeys(t *testing.T) {
	c := assert.NewCollecting(t)
	pool := testPool(t)
	s := New(pool)
	ctx := context.Background()

	id := providerKeysPrefix() + "_rewrite"
	t.Cleanup(func() {
		_, _ = pool.Exec(context.Background(),
			`DELETE FROM conversations.child WHERE child_id = $1`, id)
	})

	stale := providerKeysRecord(id, map[string]string{"openrouter": "acme"})
	c.Require().NoError(s.Upsert(ctx, stale), "fresh row")
	c.EqDeep(map[string]string{"openrouter": "acme"}, findRecord(t, s, id).ProviderKeys, "the INSERT writes the selection")

	updated := map[string]string{"anthropic": "work"}
	c.Require().NoError(s.SetChildSettings(ctx, id, childstore.SettingsWrite{ProviderKeys: &updated}), "settings writer")
	stale.Status = string(protocol.StatusStreaming)
	c.Require().NoError(s.Upsert(ctx, stale), "stale full-row write")

	got := findRecord(t, s, id)
	c.EqDeep(map[string]string{"anthropic": "work"}, got.ProviderKeys, "the stale snapshot must not undo the settings update")
	c.Eq(string(protocol.StatusStreaming), got.Status, "the rest of the row is still written")
}

// TestSetChildSettingsKeepsNilAndEmptyProviderKeysDistinct pins the targeted
// writer's tri-state: a pointer to {} writes {}, a pointer to nil writes SQL
// NULL, and an absent field leaves the column alone.
func TestSetChildSettingsKeepsNilAndEmptyProviderKeysDistinct(t *testing.T) {
	c := assert.NewCollecting(t)
	pool := testPool(t)
	s := New(pool)
	ctx := context.Background()

	id := providerKeysPrefix() + "_tri"
	t.Cleanup(func() {
		_, _ = pool.Exec(context.Background(),
			`DELETE FROM conversations.child WHERE child_id = $1`, id)
	})
	c.Require().NoError(s.Upsert(ctx, providerKeysRecord(id, map[string]string{"openrouter": "acme"})), "seed row")

	empty := map[string]string{}
	c.Require().NoError(s.SetChildSettings(ctx, id, childstore.SettingsWrite{ProviderKeys: &empty}), "empty clear")
	got := findRecord(t, s, id)
	c.Require().NotNil(got.ProviderKeys, "{} must stay a non-nil empty map")
	c.Len(got.ProviderKeys, 0, "the selection is cleared to {}")

	// An absent field leaves the column alone.
	policy := protocol.NotifyResult
	c.Require().NoError(s.SetChildSettings(ctx, id, childstore.SettingsWrite{NotifyPolicy: &policy}), "unrelated settings write")
	got = findRecord(t, s, id)
	c.Require().NotNil(got.ProviderKeys, "an unrelated settings write must not touch provider_keys")
	c.Len(got.ProviderKeys, 0, "the selection is still {}")

	var nilMap map[string]string
	c.Require().NoError(s.SetChildSettings(ctx, id, childstore.SettingsWrite{ProviderKeys: &nilMap}), "nil selection")
	c.Nil(findRecord(t, s, id).ProviderKeys, "a nil map must write SQL NULL")
}

// TestSetChildSettingsNeverWritesProviderKeysOfAClosedRow pins the late-write
// guard for the column.
func TestSetChildSettingsNeverWritesProviderKeysOfAClosedRow(t *testing.T) {
	c := assert.NewCollecting(t)
	pool := testPool(t)
	s := New(pool)
	ctx := context.Background()

	id := providerKeysPrefix() + "_closed"
	t.Cleanup(func() {
		_, _ = pool.Exec(context.Background(),
			`DELETE FROM conversations.child WHERE child_id = $1`, id)
	})
	c.Require().NoError(s.Upsert(ctx, providerKeysRecord(id, map[string]string{"openrouter": "acme"})), "seed row")
	c.Require().NoError(s.Delete(ctx, id), "close")

	updated := map[string]string{"anthropic": "work"}
	c.NoError(s.SetChildSettings(ctx, id, childstore.SettingsWrite{ProviderKeys: &updated}), "late settings write")

	var stored map[string]string
	c.Require().NoError(pool.QueryRow(ctx,
		`SELECT provider_keys FROM conversations.child WHERE child_id = $1`, id).Scan(&stored), "read row")
	c.EqDeep(map[string]string{"openrouter": "acme"}, stored, "a closed row's provider keys are not rewritten")
}
