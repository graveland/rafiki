// SPDX-License-Identifier: Apache-2.0

package recalldb

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"go.graveland.dev/rafiki/pkg/providerkeysdb"
	"go.graveland.dev/rafiki/pkg/recall"
	"go.graveland.dev/rafiki/pkg/secretbox"

	"github.com/multigres/testkit/assert"
)

func setConversationKeys(t *testing.T, pool *pgxpool.Pool, convID, keysJSON string) {
	t.Helper()
	_, err := pool.Exec(context.Background(),
		`UPDATE conversations.conversation SET provider_keys = $2::jsonb WHERE id = $1::uuid`,
		convID, keysJSON)
	assert.NewAborting(t).NoError(err, "set provider_keys on %s", convID)
}

func itemsByID(items []recall.EmbedItem) map[string]recall.EmbedItem {
	out := make(map[string]recall.EmbedItem, len(items))
	for _, it := range items {
		out[it.ID] = it
	}
	return out
}

func TestStorePendingEmbedsFiltersBackgroundOffAndBlockedKeys(t *testing.T) {
	c := assert.NewAborting(t)
	st, pool := testStore(t)
	ctx := context.Background()
	ownerA := insertUser(t, pool, "pending-bg-off")
	ownerB := insertUser(t, pool, "pending-bg-on")
	if _, err := pool.Exec(ctx, `UPDATE conversations.users SET background_llm = false WHERE id = $1::uuid`, ownerA); err != nil {
		t.Fatalf("turn background off: %v", err)
	}

	convA := insertConversation(t, pool, convFixture{Owner: ownerA, Name: "bg-off"})
	winA := insertWindow(t, pool, convA, ownerA, 0, 0, 0, "bg off text", true)

	convB := insertConversation(t, pool, convFixture{Owner: ownerB, Name: "acme"})
	setConversationKeys(t, pool, convB, `{"openrouter":"acme"}`)
	winB := insertWindow(t, pool, convB, ownerB, 0, 0, 0, "acme text", true)

	convC := insertConversation(t, pool, convFixture{Name: "ownerless"})
	winC := insertWindow(t, pool, convC, "", 0, 0, 0, "ownerless text", true)

	convD := insertConversation(t, pool, convFixture{Owner: ownerB, Name: "default-key"})
	setConversationKeys(t, pool, convD, `null`)
	winD := insertWindow(t, pool, convD, ownerB, 0, 0, 0, "default text", true)

	pending := func() map[string]recall.EmbedItem {
		t.Helper()
		items, err := st.PendingEmbeds(ctx, "pm", 50, "openrouter")
		c.Require().NoError(err, "PendingEmbeds")
		return itemsByID(items)
	}

	got := pending()
	c.NotHasKey(got, winA, "an owner with background work off must be excluded")
	c.Require().HasKey(got, winB, "owner B's named-key window must be pending")
	c.Eq("acme", got[winB].KeyName, "window key name")
	c.Eq(ownerB, got[winB].OwnerUserID, "window owner")
	c.Require().HasKey(got, winC, "an ownerless window uses central and stays pending")
	c.Eq("", got[winC].OwnerUserID, "ownerless window has no owner")
	c.Eq("", got[winC].KeyName, "ownerless window has no key name")

	// A blocked named key removes only the rows whose effective key is it.
	c.Require().NoError(st.BlockProviderKey(ctx, ownerB, "openrouter", "acme", "revoked", time.Now().Add(time.Hour)), "block acme")
	got = pending()
	c.NotHasKey(got, winB, "a blocked named key excludes the conversation")
	c.HasKey(got, winD, "owner B has no default yet, so effective name is central, not acme")
	c.HasKey(got, winC, "ownerless work is unaffected")

	// A default key makes the unnamed conversation resolve to that key, so the
	// same block hides it too. Adding the key also clears the owner's blocks.
	box, err := secretbox.New(bytes.Repeat([]byte{7}, 32))
	c.NoError(err, "secretbox.New")
	keys := providerkeysdb.New(pool, box)
	_, err = keys.Put(ctx, ownerB, "openrouter", "acme", "sk-or-v1-1234567890", false)
	c.Require().NoError(err, "Put acme")
	got = pending()
	c.HasKey(got, winB, "adding the key back clears the block")
	c.HasKey(got, winD, "default key is live again")
	c.Require().NoError(st.BlockProviderKey(ctx, ownerB, "openrouter", "acme", "revoked", time.Now().Add(time.Hour)), "block acme again")
	got = pending()
	c.NotHasKey(got, winB, "the named conversation is blocked again")
	c.NotHasKey(got, winD, "unnamed conversation resolves to the owner's default and is blocked with it")

	// An expired block no longer hides the row.
	c.Require().NoError(st.BlockProviderKey(ctx, ownerB, "openrouter", "acme", "revoked", time.Now().Add(-time.Minute)), "expired block")
	got = pending()
	c.HasKey(got, winD, "an expired block lets pending work retry")

	// With no provider involved, the queries return what they return today.
	all, err := st.PendingEmbeds(ctx, "pm", 50)
	c.Require().NoError(err, "PendingEmbeds without provider")
	allByID := itemsByID(all)
	c.HasKey(allByID, winA, "provider-less query keeps background-off rows")
	c.HasKey(allByID, winB, "provider-less query keeps blocked rows")
}

func TestStoreEligibleForSummaryFiltersBackgroundOffAndBlockedKeys(t *testing.T) {
	c := assert.NewAborting(t)
	st, pool := testStore(t)
	ctx := context.Background()
	if err := st.SetState(ctx, "summaries_enabled_at", time.Now().UTC().Add(-2*time.Hour).Format(time.RFC3339)); err != nil {
		t.Fatalf("set enabled at: %v", err)
	}
	ownerOff := insertUser(t, pool, "summary-bg-off")
	ownerOn := insertUser(t, pool, "summary-bg-on")
	if _, err := pool.Exec(ctx, `UPDATE conversations.users SET background_llm = false WHERE id = $1::uuid`, ownerOff); err != nil {
		t.Fatalf("turn background off: %v", err)
	}

	offConv := insertConversation(t, pool, convFixture{Owner: ownerOff, Name: "off"})
	insertMessage(t, pool, offConv, 0, "user", "off work", ago(90*time.Minute))

	namedConv := insertConversation(t, pool, convFixture{Owner: ownerOn, Name: "named"})
	setConversationKeys(t, pool, namedConv, `{"openrouter":"acme"}`)
	insertMessage(t, pool, namedConv, 0, "user", "named work", ago(90*time.Minute))

	okConv := insertConversation(t, pool, convFixture{Owner: ownerOn, Name: "ok"})
	setConversationKeys(t, pool, okConv, `{"openrouter":"central"}`)
	insertMessage(t, pool, okConv, 0, "user", "ok work", ago(90*time.Minute))

	if err := st.BlockProviderKey(ctx, ownerOn, "openrouter", "acme", "revoked", time.Now().Add(time.Hour)); err != nil {
		t.Fatalf("block acme: %v", err)
	}
	opts := recall.EligibleOpts{PromptVersion: recall.SummaryPromptVersion, Model: "sum-model", Provider: "openrouter", Limit: 50}
	rows, err := st.EligibleForSummary(ctx, recall.ExcludedEntrypoints, opts)
	c.Require().NoError(err, "EligibleForSummary")
	byID := map[string]recall.ConversationMeta{}
	for _, r := range rows {
		byID[r.ID] = r
	}
	c.NotHasKey(byID, offConv, "background work off excludes the conversation")
	c.NotHasKey(byID, namedConv, "a blocked named key excludes the conversation")
	c.Require().HasKey(byID, okConv, "a live key stays eligible")
	c.Eq("central", byID[okConv].KeyName, "explicit central key name is reported")
	c.Eq(ownerOn, byID[okConv].OwnerUserID, "owner is reported")

	// No provider means no key or background-spend filtering.
	rows, err = st.EligibleForSummary(ctx, recall.ExcludedEntrypoints, recall.EligibleOpts{
		PromptVersion: recall.SummaryPromptVersion, Model: "sum-model", Limit: 50,
	})
	c.Require().NoError(err, "EligibleForSummary without provider")
	present := map[string]bool{}
	for _, r := range rows {
		present[r.ID] = true
	}
	c.True(present[offConv], "provider-less query keeps background-off rows")
	c.True(present[namedConv], "provider-less query keeps blocked rows")
}
