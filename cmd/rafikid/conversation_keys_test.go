// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/protocol"

	"github.com/multigres/testkit/assert"
)

func setChildProviderKeys(t *testing.T, pool *pgxpool.Pool, childID, json string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := pool.Exec(ctx,
		`UPDATE conversations.child SET provider_keys = $2::jsonb WHERE child_id = $1`, childID, json)
	assert.NewAborting(t).NoError(err, "set provider_keys on child %s", childID)
}

func readConversationKeys(t *testing.T, pool *pgxpool.Pool, convID string) (string, time.Time) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var keys *string
	var updated time.Time
	err := pool.QueryRow(ctx,
		`SELECT provider_keys::text, updated_at FROM conversations.conversation WHERE id = $1::uuid`,
		convID).Scan(&keys, &updated)
	assert.NewAborting(t).NoError(err, "read conversation keys %s", convID)
	if keys == nil {
		return "", updated
	}
	return *keys, updated
}

func insertKeysSession(t *testing.T, ctrl *Controller, childID string, keys map[string]string) {
	t.Helper()
	ctrl.st.Insert(&childstore.Session{
		ChildID:      childID,
		Status:       protocol.StatusIdle,
		Kind:         protocol.KindClaude,
		ProviderKeys: keys,
	})
}

func TestConversationKeysStampLinksAndFollowsChanges(t *testing.T) {
	c := assert.NewAborting(t)
	pool := openTestPool(t)
	uniq := fmt.Sprintf("%d", time.Now().UnixNano())
	childID := "c_" + uniq + "_keys_child"

	convA := insertStampConversation(t, pool, "")
	convB := insertStampConversation(t, pool, childID)
	convC := insertStampConversation(t, pool, childID+":t1")
	decoyID := strings.Replace(childID, "_", "X", 1) + ":t1"
	convD := insertStampConversation(t, pool, decoyID)
	convE := insertStampConversation(t, pool, "unrelated-"+uniq)
	cleanupStampRows(t, pool, []string{childID}, []string{convA, convB, convC, convD, convE})

	// The fundi arm: the child's own conversation_id points at convA.
	insertStampChild(t, pool, childID, "", &convA)
	setChildProviderKeys(t, pool, childID, `{"openrouter":"acme"}`)

	ctrl := &Controller{pool: pool, st: childstore.New()}
	insertKeysSession(t, ctrl, childID, map[string]string{"openrouter": "acme"})

	_, beforeUpdated := readConversationKeys(t, pool, convA)
	c.Require().NoError(ctrl.stampConversationKeys(context.Background(), childID), "stampConversationKeys")
	for _, tc := range []struct{ name, conv, want string }{
		{"conversation_id arm", convA, `{"openrouter": "acme"}`},
		{"external_ref child arm", convB, `{"openrouter": "acme"}`},
		{"thread arm", convC, `{"openrouter": "acme"}`},
		{"wildcard-shaped decoy", convD, ""},
		{"unrelated", convE, ""},
	} {
		got, _ := readConversationKeys(t, pool, tc.conv)
		if tc.want == "" {
			c.Eq("", got, "%s must not be stamped", tc.name)
		} else {
			c.Eq("acme", parseKeyFromJSON(t, got)["openrouter"], "%s", tc.name)
		}
	}
	_, afterUpdated := readConversationKeys(t, pool, convA)
	c.True(beforeUpdated.Equal(afterUpdated), "the key stamp must not move updated_at")

	// A later selection change is stamped again on the next child row write.
	setChildProviderKeys(t, pool, childID, `{"openrouter":"other"}`)
	c.Require().NoError(ctrl.st.Update(childID, func(s *childstore.Session) {
		s.ProviderKeys = map[string]string{"openrouter": "other"}
	}), "update snapshot")
	c.Require().NoError(ctrl.stampConversationKeys(context.Background(), childID), "second stamp")
	for _, conv := range []string{convA, convB, convC} {
		got, _ := readConversationKeys(t, pool, conv)
		c.Eq("other", parseKeyFromJSON(t, got)["openrouter"], "follows later changes on %s", conv)
	}
	got, _ := readConversationKeys(t, pool, convD)
	c.Eq("", got, "the decoy stays untouched after a change")
}

// parseKeyFromJSON is a tiny JSON object decoder for assertions; "" yields
// an empty map.
func parseKeyFromJSON(t *testing.T, raw string) map[string]string {
	t.Helper()
	out := map[string]string{}
	if raw == "" || raw == "null" {
		return out
	}
	if err := json.Unmarshal([]byte(raw), &out); err != nil {
		t.Fatalf("decode provider keys %q: %v", raw, err)
	}
	return out
}

func TestConversationKeysNativeSubagentIsStampedFromItsOwnRow(t *testing.T) {
	c := assert.NewAborting(t)
	pool := openTestPool(t)
	uniq := fmt.Sprintf("%d", time.Now().UnixNano())
	parentID := "c_" + uniq + "_native_parent"
	nativeID := parentID + ":t1"

	parentConv := insertStampConversation(t, pool, parentID)
	branchConv := insertStampConversation(t, pool, nativeID)
	cleanupStampRows(t, pool, []string{parentID, nativeID}, []string{parentConv, branchConv})

	insertStampChild(t, pool, parentID, "", nil)
	setChildProviderKeys(t, pool, parentID, `{"openrouter":"parent-key"}`)
	insertStampChild(t, pool, nativeID, parentID, &branchConv)
	setChildProviderKeys(t, pool, nativeID, `{"openrouter":"native-key"}`)

	ctrl := &Controller{pool: pool, st: childstore.New()}
	insertKeysSession(t, ctrl, parentID, map[string]string{"openrouter": "parent-key"})
	insertKeysSession(t, ctrl, nativeID, map[string]string{"openrouter": "native-key"})

	// The parent's child_id:% arm must not stamp a native subagent's branch
	// conversation, because that conversation is the native row's own and the
	// native row carries a selection.
	c.Require().NoError(ctrl.stampConversationKeys(context.Background(), parentID), "parent stamp")
	got, _ := readConversationKeys(t, pool, parentConv)
	c.Eq("parent-key", parseKeyFromJSON(t, got)["openrouter"], "parent conversation stamped")
	got, _ = readConversationKeys(t, pool, branchConv)
	c.Eq("", got, "the parent stamp must not overwrite the native subagent conversation")

	// The native child row's own write stamps its branch conversation.
	c.Require().NoError(ctrl.stampConversationKeys(context.Background(), nativeID), "native stamp")
	got, _ = readConversationKeys(t, pool, branchConv)
	c.Eq("native-key", parseKeyFromJSON(t, got)["openrouter"], "native conversation stamped from its own row")

	// A later parent change still must not overwrite the native selection.
	setChildProviderKeys(t, pool, parentID, `{"openrouter":"parent-key-2"}`)
	c.Require().NoError(ctrl.st.Update(parentID, func(s *childstore.Session) {
		s.ProviderKeys = map[string]string{"openrouter": "parent-key-2"}
	}), "update parent snapshot")
	c.Require().NoError(ctrl.stampConversationKeys(context.Background(), parentID), "parent restamp")
	got, _ = readConversationKeys(t, pool, parentConv)
	c.Eq("parent-key-2", parseKeyFromJSON(t, got)["openrouter"], "parent conversation follows the change")
	got, _ = readConversationKeys(t, pool, branchConv)
	c.Eq("native-key", parseKeyFromJSON(t, got)["openrouter"], "the native selection survives the parent change")
}

// TestConversationKeysTopLevelChildStampsThroughStampConversationParent pins
// that the key stamp runs at the top of stampConversationParent, before its
// parent memo, so a top-level child's row write stamps its conversation when
// the write path calls stampConversationParent for it.
func TestConversationKeysTopLevelChildStampsThroughStampConversationParent(t *testing.T) {
	c := assert.NewAborting(t)
	pool := openTestPool(t)
	uniq := fmt.Sprintf("%d", time.Now().UnixNano())
	childID := "c_" + uniq + "_top_stamp"

	conv := insertStampConversation(t, pool, childID)
	cleanupStampRows(t, pool, []string{childID}, []string{conv})

	insertStampChild(t, pool, childID, "", nil)
	setChildProviderKeys(t, pool, childID, `{"openrouter":"acme"}`)

	ctrl := &Controller{pool: pool, st: childstore.New()}
	insertKeysSession(t, ctrl, childID, map[string]string{"openrouter": "acme"})

	c.Require().NoError(ctrl.stampConversationParent(context.Background(), childID), "stampConversationParent")
	got, _ := readConversationKeys(t, pool, conv)
	c.Eq("acme", parseKeyFromJSON(t, got)["openrouter"], "a top-level child's conversation is stamped through stampConversationParent")
}

// TestConversationKeysNativeChildWithNullSelectionIsNotOverwritten pins that
// the parent's child_id:% arm skips a native child's own conversation even
// when that native row carries no selection yet: its own row is the authority.
func TestConversationKeysNativeChildWithNullSelectionIsNotOverwritten(t *testing.T) {
	c := assert.NewAborting(t)
	pool := openTestPool(t)
	uniq := fmt.Sprintf("%d", time.Now().UnixNano())
	parentID := "c_" + uniq + "_null_parent"
	nativeID := parentID + ":t1"

	parentConv := insertStampConversation(t, pool, parentID)
	branchConv := insertStampConversation(t, pool, nativeID)
	cleanupStampRows(t, pool, []string{parentID, nativeID}, []string{parentConv, branchConv})

	insertStampChild(t, pool, parentID, "", nil)
	setChildProviderKeys(t, pool, parentID, `{"openrouter":"parent-key"}`)
	// The native row is left with provider_keys NULL.
	insertStampChild(t, pool, nativeID, parentID, &branchConv)

	ctrl := &Controller{pool: pool, st: childstore.New()}
	insertKeysSession(t, ctrl, parentID, map[string]string{"openrouter": "parent-key"})
	insertKeysSession(t, ctrl, nativeID, nil)

	c.Require().NoError(ctrl.stampConversationKeys(context.Background(), parentID), "parent stamp")
	got, _ := readConversationKeys(t, pool, parentConv)
	c.Eq("parent-key", parseKeyFromJSON(t, got)["openrouter"], "parent conversation stamped")
	got, _ = readConversationKeys(t, pool, branchConv)
	c.Eq("", got, "a native child's conversation is never stamped by the parent, even with a NULL native selection")

	// The parent's later change still leaves the native branch conversation
	// alone.
	setChildProviderKeys(t, pool, parentID, `{"openrouter":"parent-key-2"}`)
	c.Require().NoError(ctrl.st.Update(parentID, func(s *childstore.Session) {
		s.ProviderKeys = map[string]string{"openrouter": "parent-key-2"}
	}), "update parent snapshot")
	c.Require().NoError(ctrl.stampConversationKeys(context.Background(), parentID), "parent restamp")
	got, _ = readConversationKeys(t, pool, branchConv)
	c.Eq("", got, "the native branch conversation keeps its own (NULL) selection after the parent changes")
}

// TestConversationKeysMemoTracksTheDatabaseValue pins that the memo lives on
// the Controller, follows only the value the database actually holds (a failed
// settings persist cannot memoize a value the DB lacks), and is dropped by the
// close path's forget call.
func TestConversationKeysMemoTracksTheDatabaseValue(t *testing.T) {
	c := assert.NewAborting(t)
	pool := openTestPool(t)
	uniq := fmt.Sprintf("%d", time.Now().UnixNano())
	childID := "c_" + uniq + "_memo_child"

	conv := insertStampConversation(t, pool, childID)
	cleanupStampRows(t, pool, []string{childID}, []string{conv})
	insertStampChild(t, pool, childID, "", nil)
	setChildProviderKeys(t, pool, childID, `{"openrouter":"acme"}`)

	ctrl := &Controller{pool: pool, st: childstore.New()}
	insertKeysSession(t, ctrl, childID, map[string]string{"openrouter": "acme"})
	c.Require().NoError(ctrl.stampConversationKeys(context.Background(), childID), "first stamp")
	_, ok := ctrl.conversationKeyStamps.Load(childID)
	c.True(ok, "the memo lives on the Controller")

	// The in-memory snapshot changes but the row write failed: the stamp copies
	// the DB's old value and must memoize that, not the snapshot's new value.
	c.Require().NoError(ctrl.st.Update(childID, func(s *childstore.Session) {
		s.ProviderKeys = map[string]string{"openrouter": "new"}
	}), "update snapshot only")
	c.Require().NoError(ctrl.stampConversationKeys(context.Background(), childID), "stamp after failed persist")
	got, _ := readConversationKeys(t, pool, conv)
	c.Eq("acme", parseKeyFromJSON(t, got)["openrouter"], "the DB still holds the old selection")

	// Once the row really carries the new value, the next stamp must apply it
	// even though the snapshot did not change again.
	setChildProviderKeys(t, pool, childID, `{"openrouter":"new"}`)
	c.Require().NoError(ctrl.stampConversationKeys(context.Background(), childID), "stamp after persist succeeds")
	got, _ = readConversationKeys(t, pool, conv)
	c.Eq("new", parseKeyFromJSON(t, got)["openrouter"], "the new DB value reaches the conversation")

	ctrl.forgetConversationKeyStamp(childID)
	_, ok = ctrl.conversationKeyStamps.Load(childID)
	c.False(ok, "the close path's forget drops the child's memo entry")
}

// TestConversationKeysClosingAChildDropsItsMemo pins the close-path cleanup:
// publishChildClosed forgets the child's stamp memo so the map never grows
// without bound across closed children.
func TestConversationKeysClosingAChildDropsItsMemo(t *testing.T) {
	c := assert.NewAborting(t)
	ctrl := &Controller{st: childstore.New()}
	childID := "c_close_memo_child"
	ctrl.st.Insert(&childstore.Session{ChildID: childID, Status: protocol.StatusExited, Kind: protocol.KindClaude})
	ctrl.conversationKeyStamps.Store(childID, `{"openrouter":"acme"}`)
	ctrl.publishChildClosed(childID)
	_, ok := ctrl.conversationKeyStamps.Load(childID)
	c.False(ok, "closing a child drops its conversation-key stamp memo")
}

// TestConversationKeysNilSelectionStampsSQLNull pins that a nil child
// selection is stored as SQL NULL, not the JSON literal null, so the legacy
// central-only rule applies.
func TestConversationKeysNilSelectionStampsSQLNull(t *testing.T) {
	c := assert.NewAborting(t)
	pool := openTestPool(t)
	ctx := context.Background()
	uniq := fmt.Sprintf("%d", time.Now().UnixNano())
	childID := "c_" + uniq + "_nil_map_child"

	conv := insertStampConversation(t, pool, childID)
	cleanupStampRows(t, pool, []string{childID}, []string{conv})
	insertStampChild(t, pool, childID, "", nil)
	// The child row's provider_keys is SQL NULL (the pre-feature / no-selection
	// shape); the conversation previously carried a map.
	if _, err := pool.Exec(ctx, `UPDATE conversations.conversation SET provider_keys = '{"openrouter":"acme"}'::jsonb WHERE id = $1::uuid`, conv); err != nil {
		t.Fatalf("seed conversation keys: %v", err)
	}

	ctrl := &Controller{pool: pool, st: childstore.New()}
	insertKeysSession(t, ctrl, childID, nil)
	c.Require().NoError(ctrl.stampConversationKeys(ctx, childID), "stamp nil selection")
	var isNull, isJSONNull bool
	c.Require().NoError(pool.QueryRow(ctx, `SELECT provider_keys IS NULL, coalesce(provider_keys = 'null'::jsonb, false)
		FROM conversations.conversation WHERE id = $1::uuid`, conv).Scan(&isNull, &isJSONNull), "read column")
	c.True(isNull, "a nil selection is stored as SQL NULL")
	c.False(isJSONNull, "and never as jsonb 'null'")
}
