// SPDX-License-Identifier: Apache-2.0

package recalldb

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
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
	c.Eq("central", got[winC].KeyName, "ownerless window resolves to central")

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

	// With no provider involved, only the background-off filter applies: the
	// block filter is skipped.
	all, err := st.PendingEmbeds(ctx, "pm", 50)
	c.Require().NoError(err, "PendingEmbeds without provider")
	allByID := itemsByID(all)
	c.NotHasKey(allByID, winA, "background off stops every background query")
	c.HasKey(allByID, winB, "provider-less query skips the block filter")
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

	// No provider skips the block filter, but background off still stops it.
	rows, err = st.EligibleForSummary(ctx, recall.ExcludedEntrypoints, recall.EligibleOpts{
		PromptVersion: recall.SummaryPromptVersion, Model: "sum-model", Limit: 50,
	})
	c.Require().NoError(err, "EligibleForSummary without provider")
	present := map[string]bool{}
	for _, r := range rows {
		present[r.ID] = true
	}
	c.False(present[offConv], "background off stops every background query")
	c.True(present[namedConv], "provider-less query skips the block filter")
}

func insertKeyChild(t *testing.T, pool *pgxpool.Pool, childID, keysJSON string, closed bool, extRef string) {
	t.Helper()
	ctx := context.Background()
	var err error
	if keysJSON == "" {
		_, err = pool.Exec(ctx, `INSERT INTO conversations.child
			(child_id, kind, status, spawned_at, provider_keys, closed_at)
			VALUES ($1, 'claude', 'exited', now(), NULL, CASE WHEN $2 THEN now() ELSE NULL END)`,
			childID, closed)
	} else {
		_, err = pool.Exec(ctx, `INSERT INTO conversations.child
			(child_id, kind, status, spawned_at, provider_keys, closed_at)
			VALUES ($1, 'claude', 'exited', now(), $3::jsonb, CASE WHEN $2 THEN now() ELSE NULL END)`,
			childID, closed, keysJSON)
	}
	assert.NewAborting(t).NoError(err, "insert child %s", childID)
}

func TestStoreRecallConversationKeyResolutionFollowsChildAndLegacyRules(t *testing.T) {
	c := assert.NewAborting(t)
	st, pool := testStore(t)
	ctx := context.Background()
	owner := insertUser(t, pool, "resolution-owner")
	box, err := secretbox.New(bytes.Repeat([]byte{7}, 32))
	c.NoError(err, "secretbox.New")
	keys := providerkeysdb.New(pool, box)
	_, err = keys.Put(ctx, owner, "openrouter", "personal", "sk-personal-123456", true)
	c.Require().NoError(err, "Put default personal")
	closedAt := time.Now().UTC().Add(-2 * time.Hour)
	quiet := time.Now().UTC().Add(-90 * time.Minute)

	legacy := insertConversation(t, pool, convFixture{Owner: owner, Name: "legacy-null", ClosedAt: &closedAt})
	legacyWin := insertWindow(t, pool, legacy, owner, 0, 0, 0, "legacy text", true)
	insertMessage(t, pool, legacy, 0, "user", "legacy", &quiet)

	empty := insertConversation(t, pool, convFixture{Owner: owner, Name: "empty-map", ClosedAt: &closedAt})
	setConversationKeys(t, pool, empty, `{}`)
	emptyWin := insertWindow(t, pool, empty, owner, 0, 0, 0, "empty text", true)
	insertMessage(t, pool, empty, 0, "user", "empty", &quiet)

	childID := "c_resolve_child"
	insertKeyChild(t, pool, childID, `{"openrouter":"acme"}`, true, "")
	withChild := insertConversation(t, pool, convFixture{Owner: owner, Name: "null-with-child", ExternalRef: childID + ":t1", ClosedAt: &closedAt})
	withChildWin := insertWindow(t, pool, withChild, owner, 0, 0, 0, "child text", true)
	insertMessage(t, pool, withChild, 0, "user", "child", &quiet)

	nullChildID := "c_resolve_null_child"
	insertKeyChild(t, pool, nullChildID, "", true, "")
	nullChild := insertConversation(t, pool, convFixture{Owner: owner, Name: "null-with-null-child", ExternalRef: nullChildID, ClosedAt: &closedAt})
	nullChildWin := insertWindow(t, pool, nullChild, owner, 0, 0, 0, "null child text", true)
	insertMessage(t, pool, nullChild, 0, "user", "nullchild", &quiet)

	items, err := st.PendingEmbeds(ctx, "pm", 50, "openrouter")
	c.Require().NoError(err, "PendingEmbeds")
	byID := itemsByID(items)
	c.Eq("central", byID[legacyWin].KeyName, "legacy SQL NULL with no child is central only")
	c.Eq("", byID[emptyWin].KeyName, "{} resolves the owner's default")
	c.Eq("acme", byID[withChildWin].KeyName, "NULL with a linked closed child uses that child's map")
	c.Eq("central", byID[nullChildWin].KeyName, "NULL with a linked child whose map is NULL is central only")

	c.Require().NoError(st.SetState(ctx, "summaries_enabled_at", time.Now().UTC().Add(-3*time.Hour).Format(time.RFC3339)), "set enabled")
	rows, err := st.EligibleForSummary(ctx, recall.ExcludedEntrypoints, recall.EligibleOpts{
		PromptVersion: recall.SummaryPromptVersion, Model: "sum-model", Provider: "openrouter", Limit: 50,
	})
	c.Require().NoError(err, "EligibleForSummary")
	metaByID := map[string]recall.ConversationMeta{}
	for _, r := range rows {
		metaByID[r.ID] = r
	}
	c.Require().HasKey(metaByID, legacy, "legacy eligible")
	c.Eq("central", metaByID[legacy].KeyName, "legacy summary key")
	c.True(metaByID[legacy].CentralOnly, "legacy central only")
	c.Eq("", metaByID[empty].KeyName, "empty map summary key is the owner's default")
	c.False(metaByID[empty].CentralOnly, "empty map is not central only")
	c.Eq("acme", metaByID[withChild].KeyName, "null conversation resolves through child")
	c.Eq("acme", metaByID[withChild].ProviderKeys["openrouter"], "child map carried for failover")
	c.Eq("central", metaByID[nullChild].KeyName, "null child map resolves central")
	c.True(metaByID[nullChild].CentralOnly, "null child map is central only")
}

func TestStoreRecallUnstampedNewThreadResolvesThroughChildAfterEarlierStamp(t *testing.T) {
	c := assert.NewAborting(t)
	st, pool := testStore(t)
	ctx := context.Background()
	owner := insertUser(t, pool, "stamp-reach-owner")
	box, err := secretbox.New(bytes.Repeat([]byte{9}, 32))
	c.NoError(err, "secretbox.New")
	keys := providerkeysdb.New(pool, box)
	_, err = keys.Put(ctx, owner, "openrouter", "personal", "sk-personal-123456", true)
	c.Require().NoError(err, "Put default personal")
	_, err = keys.Put(ctx, owner, "openrouter", "acme", "sk-acme-123456", true)
	c.Require().NoError(err, "Put acme default")

	childID := "c_stamp_reach_child"
	insertKeyChild(t, pool, childID, `{"openrouter":"acme"}`, true, "")
	closedAt := time.Now().UTC().Add(-2 * time.Hour)
	quiet := time.Now().UTC().Add(-90 * time.Minute)
	first := insertConversation(t, pool, convFixture{Owner: owner, Name: "first", ExternalRef: childID, ClosedAt: &closedAt})
	setConversationKeys(t, pool, first, `{"openrouter":"acme"}`)
	firstWin := insertWindow(t, pool, first, owner, 0, 0, 0, "first text", true)
	insertMessage(t, pool, first, 0, "user", "first", &quiet)

	// A thread conversation created after the child's earlier stamp: no child
	// change and no later stamp write.
	thread := insertConversation(t, pool, convFixture{Owner: owner, Name: "new-thread", ExternalRef: childID + ":t-new", ClosedAt: &closedAt})
	threadWin := insertWindow(t, pool, thread, owner, 0, 0, 0, "thread text", true)
	insertMessage(t, pool, thread, 0, "user", "thread", &quiet)

	items, err := st.PendingEmbeds(ctx, "pm", 50, "openrouter")
	c.Require().NoError(err, "PendingEmbeds")
	byID := itemsByID(items)
	c.Eq("acme", byID[firstWin].KeyName, "stamped first conversation")
	c.Eq("acme", byID[threadWin].KeyName, "unstamped new thread resolves through its child, never the owner default personal")

	c.Require().NoError(st.SetState(ctx, "summaries_enabled_at", time.Now().UTC().Add(-3*time.Hour).Format(time.RFC3339)), "set enabled")
	rows, err := st.EligibleForSummary(ctx, recall.ExcludedEntrypoints, recall.EligibleOpts{
		PromptVersion: recall.SummaryPromptVersion, Model: "sum-model", Provider: "openrouter", Limit: 50,
	})
	c.Require().NoError(err, "EligibleForSummary")
	metaByID := map[string]recall.ConversationMeta{}
	for _, r := range rows {
		metaByID[r.ID] = r
	}
	c.Eq("acme", metaByID[first].KeyName, "first summary key")
	c.Eq("acme", metaByID[thread].KeyName, "new thread summary key is acme, never personal")
	c.Eq("acme", metaByID[thread].ProviderKeys["openrouter"], "thread map carried")
}

func TestStorePendingEmbedsUntilExcludesOwnerlessRows(t *testing.T) {
	c := assert.NewAborting(t)
	st, pool := testStore(t)
	ctx := context.Background()
	owner := insertUser(t, pool, "until-owner")
	owned := insertConversation(t, pool, convFixture{Owner: owner, Name: "owned"})
	ownedWin := insertWindow(t, pool, owned, owner, 0, 0, 0, "owned text", true)
	ownerless := insertConversation(t, pool, convFixture{Name: "ownerless"})
	ownerlessWin := insertWindow(t, pool, ownerless, "", 0, 0, 0, "ownerless text", true)

	all, err := st.PendingEmbeds(ctx, "pm", 50, "openrouter")
	c.Require().NoError(err, "PendingEmbeds")
	allByID := itemsByID(all)
	c.HasKey(allByID, ownedWin, "owned included")
	c.HasKey(allByID, ownerlessWin, "ownerless included normally")

	until, err := st.PendingEmbedsUntil(ctx, "pm", 50, "openrouter", time.Now().Add(time.Hour))
	c.Require().NoError(err, "PendingEmbedsUntil future")
	untilByID := itemsByID(until)
	c.HasKey(untilByID, ownedWin, "owned stays pending")
	c.NotHasKey(untilByID, ownerlessWin, "ownerless left out while central is unusable")

	expired, err := st.PendingEmbedsUntil(ctx, "pm", 50, "openrouter", time.Now().Add(-time.Minute))
	c.Require().NoError(err, "PendingEmbedsUntil expired")
	c.HasKey(itemsByID(expired), ownerlessWin, "ownerless rows return after the deadline")

	// The row was never dropped or marked done.
	after, err := st.PendingEmbeds(ctx, "pm", 50, "openrouter")
	c.Require().NoError(err, "PendingEmbeds after")
	c.HasKey(itemsByID(after), ownerlessWin, "ownerless row is still pending")
}

type ownerFailCompleter struct {
	model     string
	failOwner string
	failErr   error
	calls     map[string]int
}

func (c *ownerFailCompleter) Model() string              { return c.model }
func (c *ownerFailCompleter) ContextWindow() (int, bool) { return 100000, true }
func (c *ownerFailCompleter) Complete(_ context.Context, ownerUserID, system, user string, maxTokens int) (recall.Completion, error) {
	if c.calls == nil {
		c.calls = map[string]int{}
	}
	c.calls[ownerUserID]++
	if ownerUserID == c.failOwner {
		return recall.Completion{}, c.failErr
	}
	return recall.Completion{Text: "TITLE: Summary\n\nThe summary body.", Model: c.model}, nil
}

func seedSummaryCandidate(t *testing.T, pool *pgxpool.Pool, owner, name string, at time.Time) string {
	t.Helper()
	conv := insertConversation(t, pool, convFixture{Owner: owner, Name: name})
	insertMessage(t, pool, conv, 0, "user", "content for "+name, &at)
	return conv
}

func quietRecallLogger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func TestSummarizerOwnerlessKeyFailureCountsAFailureAndAgesOut(t *testing.T) {
	c := assert.NewAborting(t)
	st, pool := testStore(t)
	ctx := context.Background()
	c.Require().NoError(st.SetState(ctx, "summaries_enabled_at", time.Now().UTC().Add(-3*time.Hour).Format(time.RFC3339)), "set enabled")
	userOwner := insertUser(t, pool, "ageout-user")
	var ownerless []string
	for i := 0; i < 6; i++ {
		ownerless = append(ownerless, seedSummaryCandidate(t, pool, "", "ownerless-"+string(rune('a'+i)), time.Now().UTC().Add(-90*time.Minute)))
	}
	userConv := seedSummaryCandidate(t, pool, userOwner, "user-conv", time.Now().UTC().Add(-120*time.Minute))

	comp := &ownerFailCompleter{
		model:     "sum-model",
		failOwner: "",
		failErr:   &recall.KeyUnavailableError{Provider: "openrouter", Name: "central", Err: errors.New("no central key")},
	}
	s := recall.NewSummarizer(recall.SummarizerOptions{
		Store: st, Completer: comp, Provider: "openrouter", Logger: quietRecallLogger(),
	})
	for i := 0; i < recall.SummaryMaxFailures+2; i++ {
		c.Require().NoError(s.Pass(ctx), "Pass %d", i)
	}
	c.True(comp.calls[userOwner] > 0, "the other user's conversation was summarised after ownerless rows aged out")
	sums, err := st.Summaries(ctx, userConv)
	c.Require().NoError(err, "Summaries")
	c.NotEmpty(sums, "the other user's summary exists")
	// Ownerless conversations must not be marked done or summarised.
	for _, conv := range ownerless {
		got, err := st.Summaries(ctx, conv)
		c.NoError(err, "Summaries ownerless")
		c.Empty(got, "ownerless conversation was not summarised")
	}
}

func TestSummarizerChatGPTNoLoginBlocksKeyAndServesOtherUsers(t *testing.T) {
	c := assert.NewAborting(t)
	st, pool := testStore(t)
	ctx := context.Background()
	c.Require().NoError(st.SetState(ctx, "summaries_enabled_at", time.Now().UTC().Add(-3*time.Hour).Format(time.RFC3339)), "set enabled")
	chatOwner := insertUser(t, pool, "chatgpt-no-login")
	userOwner := insertUser(t, pool, "chatgpt-other-user")
	var blockedConvs []string
	for i := 0; i < 6; i++ {
		conv := insertConversation(t, pool, convFixture{Owner: chatOwner, Name: "chatgpt-" + string(rune('a'+i)), Entrypoint: "claude"})
		setConversationKeys(t, pool, conv, `{}`)
		insertMessage(t, pool, conv, 0, "user", "chatgpt content", ago(90*time.Minute))
		blockedConvs = append(blockedConvs, conv)
	}
	userConv := seedSummaryCandidate(t, pool, userOwner, "other-user", time.Now().UTC().Add(-120*time.Minute))

	comp := &ownerFailCompleter{
		model:     "sum-model",
		failOwner: chatOwner,
		failErr:   &recall.KeyUnavailableError{Provider: "chatgpt", Name: "central", Err: recall.ErrSummarySkipped},
	}
	s := recall.NewSummarizer(recall.SummarizerOptions{
		Store: st, Completer: comp, Provider: "chatgpt", Logger: quietRecallLogger(),
	})
	c.Require().NoError(s.Pass(ctx), "first pass")
	c.Require().NoError(s.Pass(ctx), "second pass")
	c.True(comp.calls[userOwner] > 0, "the other user's row was served once the login-less key was blocked")
	sums, err := st.Summaries(ctx, userConv)
	c.Require().NoError(err, "Summaries")
	c.NotEmpty(sums, "other user's summary exists")
	var failures int
	c.Require().NoError(pool.QueryRow(ctx, `SELECT count(*) FROM conversations.recall_summary_failure f
		JOIN conversations.conversation c ON c.id = f.conversation_id
		WHERE c.owner_user_id = $1::uuid`, chatOwner).Scan(&failures), "count failures")
	c.Eq(0, failures, "a login-less owner counts no summary failure")
	var blocks int
	c.Require().NoError(pool.QueryRow(ctx, `SELECT count(*) FROM conversations.provider_key_block
		WHERE owner_user_id = $1::uuid AND provider = 'chatgpt' AND name = 'central' AND blocked_until > now()`,
		chatOwner).Scan(&blocks), "count blocks")
	c.Eq(1, blocks, "the owner's chatgpt central key is blocked for an hour")
	for _, conv := range blockedConvs {
		got, err := st.Summaries(ctx, conv)
		c.NoError(err, "Summaries blocked")
		c.Empty(got, "login-less conversation was not summarised")
	}
}

func TestStoreEffectiveProviderKeyNameAndBlockNeverShortens(t *testing.T) {
	c := assert.NewAborting(t)
	st, pool := testStore(t)
	ctx := context.Background()
	owner := insertUser(t, pool, "effective-key")
	conv := insertConversation(t, pool, convFixture{Owner: owner, Name: "eff"})
	// An empty map (not SQL NULL) is the non-legacy shape: unnamed provider
	// resolves to the owner's default key, then central.
	setConversationKeys(t, pool, conv, `{}`)
	win := insertWindow(t, pool, conv, owner, 0, 0, 0, "eff text", true)

	name, err := st.EffectiveProviderKeyName(ctx, owner, "openrouter", "")
	c.Require().NoError(err, "EffectiveProviderKeyName no default")
	c.Eq("central", name, "with no default the effective name is central")
	name, err = st.EffectiveProviderKeyName(ctx, owner, "openrouter", "named")
	c.Require().NoError(err, "EffectiveProviderKeyName named")
	c.Eq("named", name, "an explicit name is returned as is")
	name, err = st.EffectiveProviderKeyName(ctx, "", "openrouter", "")
	c.Require().NoError(err, "EffectiveProviderKeyName ownerless")
	c.Eq("central", name, "ownerless work is central")

	box, err := secretbox.New(bytes.Repeat([]byte{8}, 32))
	c.Require().NoError(err, "secretbox.New")
	keys := providerkeysdb.New(pool, box)
	_, err = keys.Put(ctx, owner, "openrouter", "personal", "sk-or-v1-abcdefghijklmnop", true)
	c.Require().NoError(err, "Put personal as default")
	name, err = st.EffectiveProviderKeyName(ctx, owner, "openrouter", "")
	c.Require().NoError(err, "EffectiveProviderKeyName default")
	c.Eq("personal", name, "an unnamed group's effective name is the owner's default key")

	c.Require().NoError(st.BlockProviderKey(ctx, owner, "openrouter", "personal", "refused", time.Now().Add(time.Hour)), "block personal")
	items, err := st.PendingEmbeds(ctx, "em", 50, "openrouter")
	c.Require().NoError(err, "PendingEmbeds")
	_, has := itemsByID(items)[win]
	c.False(has, "a block under the effective name hides the unnamed window")

	c.Require().NoError(st.BlockProviderKey(ctx, owner, "openrouter", "personal", "transient", time.Now().Add(5*time.Minute)), "short block")
	var until time.Time
	c.Require().NoError(pool.QueryRow(ctx, `SELECT blocked_until FROM conversations.provider_key_block
		WHERE owner_user_id = $1::uuid AND provider = 'openrouter' AND name = 'personal'`, owner).Scan(&until), "read block")
	c.True(until.After(time.Now().Add(30*time.Minute)), "a five-minute deferral never shortens a live one-hour block, got %v", until)
	items, err = st.PendingEmbeds(ctx, "em", 50, "openrouter")
	c.Require().NoError(err, "PendingEmbeds after short block")
	_, has = itemsByID(items)[win]
	c.False(has, "the window stays hidden under the live block")
}
