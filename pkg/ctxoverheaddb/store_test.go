// SPDX-License-Identifier: Apache-2.0

package ctxoverheaddb_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/ctxoverheaddb"
	"go.graveland.dev/rafiki/pkg/prefixpart"
	"go.graveland.dev/rafiki/pkg/store"
)

// testStore connects to the shared test database and migrates it. Every test
// creates its own conversations and removes them, so runs share the database
// without colliding.
func testStore(t *testing.T) (*ctxoverheaddb.Store, *pgxpool.Pool) {
	t.Helper()
	c := assert.NewAborting(t)
	dsn := os.Getenv("RAFIKI_TEST_DSN")
	if dsn == "" {
		c.Eq("", os.Getenv("RAFIKI_REQUIRE_DB"), "RAFIKI_TEST_DSN not set but RAFIKI_REQUIRE_DB is")
		t.Skip("RAFIKI_TEST_DSN not set")
	}
	pool, err := pgxpool.New(context.Background(), dsn)
	c.NoError(err, "connect test database")
	t.Cleanup(pool.Close)
	c.NoError(store.Migrate(context.Background(), pool), "migrate")
	return ctxoverheaddb.New(pool), pool
}

func newConversation(t *testing.T, pool *pgxpool.Pool) string {
	t.Helper()
	c := assert.NewAborting(t)
	ctx := context.Background()
	var id string
	c.NoError(pool.QueryRow(ctx,
		`INSERT INTO conversations.conversation (origin_entrypoint, driven_by)
		 VALUES ('test', 'server') RETURNING id::text`).Scan(&id), "insert conversation")
	t.Cleanup(func() {
		bg := context.Background()
		_, _ = pool.Exec(bg, `DELETE FROM conversations.conversation_turn WHERE conversation_id=$1::uuid`, id)
		_, _ = pool.Exec(bg, `DELETE FROM conversations.conversation WHERE id=$1::uuid`, id)
	})
	return id
}

type turnSeed struct {
	status        string
	prefixKey     *string
	prefixContent []byte
	headID        *string
	trimFrom      *int
	trimTo        *int
	inputTokens   *int64
	cacheRead     *int64
	cacheCreate   *int64
	createdAt     time.Time
}

func ptr[T any](v T) *T { return &v }

func insertTurn(t *testing.T, pool *pgxpool.Pool, convID string, ordinal int, s turnSeed) {
	t.Helper()
	c := assert.NewAborting(t)
	status := s.status
	if status == "" {
		status = "complete"
	}
	createdAt := s.createdAt
	if createdAt.IsZero() {
		createdAt = time.Now()
	}
	var head, key, from, to, in, read, create any
	if s.headID != nil {
		head = *s.headID
	}
	if s.prefixKey != nil {
		key = *s.prefixKey
	}
	if s.trimFrom != nil {
		from = *s.trimFrom
	}
	if s.trimTo != nil {
		to = *s.trimTo
	}
	if s.inputTokens != nil {
		in = *s.inputTokens
	}
	if s.cacheRead != nil {
		read = *s.cacheRead
	}
	if s.cacheCreate != nil {
		create = *s.cacheCreate
	}
	var content any
	if len(s.prefixContent) > 0 {
		content = s.prefixContent
	}
	_, err := pool.Exec(context.Background(), `
		INSERT INTO conversations.conversation_turn
		  (conversation_id, ordinal, status, request_head_id, request_trim_from, request_trim_to,
		   input_tokens, cache_read_tokens, cache_creation_tokens, prefix_key, prefix_content, created_at)
		VALUES ($1::uuid, $2, $3, $4::uuid, $5, $6, $7, $8, $9, $10, $11::jsonb, $12)`,
		convID, ordinal, status, head, from, to, in, read, create, key, content, createdAt)
	c.NoError(err, "insert turn")
}

func jsonValue(t *testing.T, raw json.RawMessage) any {
	t.Helper()
	var v any
	assert.NewAborting(t).NoError(json.Unmarshal(raw, &v), "unmarshal %s", raw)
	return v
}

func TestLastTurnSkipsPendingAndHeadless(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	st, pool := testStore(t)
	conv := newConversation(t, pool)
	now := time.Now()

	headOld := uuid.NewString()
	headNew := uuid.NewString()
	headPending := uuid.NewString()
	headError := uuid.NewString()

	insertTurn(t, pool, conv, 0, turnSeed{
		status: "complete", headID: &headOld, prefixKey: ptr("key-old"),
		inputTokens: ptr(int64(10)), createdAt: now.Add(-time.Hour),
	})
	insertTurn(t, pool, conv, 1, turnSeed{
		status: "complete", headID: &headNew, prefixKey: ptr("key-new"),
		trimFrom: ptr(1), trimTo: ptr(3),
		inputTokens: ptr(int64(100)), cacheRead: ptr(int64(20)), cacheCreate: ptr(int64(5)),
		createdAt: now,
	})
	// Newer than the complete turn, but neither names a request nor completed.
	insertTurn(t, pool, conv, 2, turnSeed{
		status: "complete", prefixKey: ptr("key-headless"),
		inputTokens: ptr(int64(999)), createdAt: now.Add(2 * time.Hour),
	})
	insertTurn(t, pool, conv, 3, turnSeed{
		status: "pending", headID: &headPending, prefixKey: ptr("key-pending"),
		inputTokens: ptr(int64(999)), createdAt: now.Add(2 * time.Hour),
	})
	insertTurn(t, pool, conv, 4, turnSeed{
		status: "error", headID: &headError, prefixKey: ptr("key-error"),
		inputTokens: ptr(int64(999)), createdAt: now.Add(2 * time.Hour),
	})

	got, ok, err := st.LastTurn(ctx, conv)
	c.NoError(err, "LastTurn")
	c.True(ok, "LastTurn must find the newest complete turn that names its request")
	c.Eq("key-new", got.PrefixKey, "prefix key")
	c.Eq(headNew, got.HeadID, "head id")
	c.True(got.TrimFrom != nil && *got.TrimFrom == 1, "trim from = %v, want 1", got.TrimFrom)
	c.True(got.TrimTo != nil && *got.TrimTo == 3, "trim to = %v, want 3", got.TrimTo)
	c.Eq(int64(125), got.PromptTokens, "prompt tokens include cache reads and writes")

	empty := newConversation(t, pool)
	_, ok, err = st.LastTurn(ctx, empty)
	c.NoError(err, "LastTurn empty")
	c.False(ok, "a conversation with no complete turn has none")

	nullInput := newConversation(t, pool)
	headNull := uuid.NewString()
	insertTurn(t, pool, nullInput, 0, turnSeed{
		status: "complete", headID: &headNull,
		cacheRead: ptr(int64(10)), cacheCreate: ptr(int64(3)), createdAt: now,
	})
	got, ok, err = st.LastTurn(ctx, nullInput)
	c.NoError(err, "LastTurn null input")
	c.True(ok, "LastTurn null input")
	c.Eq(int64(0), got.PromptTokens, "prompt tokens are 0 when input_tokens is NULL")
	c.Eq("", got.PrefixKey, "prefix key is empty when stored NULL")
	c.Nil(got.TrimFrom, "trim from")
	c.Nil(got.TrimTo, "trim to")
}

func TestEnvelopeExpandsSplitParts(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	st, pool := testStore(t)
	conv := newConversation(t, pool)
	key := "key-" + uuid.NewString()
	now := time.Now()

	long := strings.Repeat("documentation ", 200)
	envelope := fmt.Appendf(nil, `{"model":"m","system":%q,"tools":[{"name":"read"}]}`, long)
	rewritten, parts, err := prefixpart.Split(envelope)
	c.NoError(err, "split envelope")
	c.True(len(parts) > 0, "the long system text must split into parts")
	c.NoError(prefixpart.StoreParts(ctx, pool, parts), "store parts")

	insertTurn(t, pool, conv, 0, turnSeed{
		prefixKey: ptr(key), prefixContent: rewritten, createdAt: now,
	})
	// A newer turn with the same key stores no content; the earlier one holds it.
	insertTurn(t, pool, conv, 1, turnSeed{
		prefixKey: ptr(key), createdAt: now.Add(time.Minute),
	})

	got, ok, err := st.Envelope(ctx, conv, ctxoverheaddb.Turn{PrefixKey: key})
	c.NoError(err, "Envelope")
	c.True(ok, "Envelope must find the stored content for the key")
	canonical, err := prefixpart.Canonical(envelope)
	c.NoError(err, "canonical envelope")
	c.Eq(string(canonical), string(got), "Envelope must expand the split parts")
	c.True(strings.Contains(string(got), long), "the expanded envelope must hold the part content")

	_, ok, err = st.Envelope(ctx, conv, ctxoverheaddb.Turn{PrefixKey: "other-key"})
	c.NoError(err, "Envelope other key")
	c.False(ok, "another key matches nothing")

	noContent := newConversation(t, pool)
	insertTurn(t, pool, noContent, 0, turnSeed{prefixKey: ptr(key), createdAt: now})
	_, ok, err = st.Envelope(ctx, noContent, ctxoverheaddb.Turn{PrefixKey: key})
	c.NoError(err, "Envelope without content")
	c.False(ok, "a keyed turn without stored content is not an envelope")
}

func TestEnvelopeUnkeyed(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	st, pool := testStore(t)
	conv := newConversation(t, pool)
	now := time.Now()

	// The marker-shaped value is a valid part reference pointing at no stored
	// part: expanding the envelope as split would fail, so the key-presence
	// flag Envelope passes to ExpandPrefix is observable here.
	marker := strings.Repeat("ab", 32)
	raw := []byte(`{"model":"m","tools":[{"name":"read"}],"system":{"$part":"` + marker + `"}}`)
	insertTurn(t, pool, conv, 0, turnSeed{
		prefixKey: nil, prefixContent: raw, createdAt: now,
	})
	insertTurn(t, pool, conv, 1, turnSeed{
		prefixKey: ptr("key-someone-else"), prefixContent: []byte(`{"model":"other"}`),
		createdAt: now.Add(time.Minute),
	})

	got, ok, err := st.Envelope(ctx, conv, ctxoverheaddb.Turn{PrefixKey: ""})
	c.NoError(err, "Envelope")
	c.True(ok, "Envelope must match the unkeyed row")
	canonical, err := prefixpart.Canonical(raw)
	c.NoError(err, "canonical envelope")
	c.Eq(string(canonical), string(got), "an unkeyed envelope is canonicalized without expanding markers")
	c.StrContains(string(got), `"$part":"`+marker+`"`, "the literal marker survives unexpanded")
	_, err = prefixpart.ExpandPrefix(ctx, pool, raw, true)
	c.Error(err, "the fixture marker has no stored part, so split expansion must fail")

	keyedOnly := newConversation(t, pool)
	insertTurn(t, pool, keyedOnly, 0, turnSeed{
		prefixKey: ptr("key-only"), prefixContent: []byte(`{"model":"m"}`), createdAt: now,
	})
	_, ok, err = st.Envelope(ctx, keyedOnly, ctxoverheaddb.Turn{PrefixKey: ""})
	c.NoError(err, "Envelope empty key against keyed row")
	c.False(ok, "an empty key must not match a keyed row")

	empty := newConversation(t, pool)
	_, ok, err = st.Envelope(ctx, empty, ctxoverheaddb.Turn{PrefixKey: ""})
	c.NoError(err, "Envelope empty conversation")
	c.False(ok, "a conversation with no envelope has none")
}

func TestInsertIsOncePerKey(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	st, pool := testStore(t)
	conv := newConversation(t, pool)

	groups := json.RawMessage(`[{"section":"overhead","kind":"tools","name":"built-in","count":2,"bytes":40,"tokens":10}]`)
	row := ctxoverheaddb.Row{
		ConversationID: conv,
		ChildID:        "child-" + uuid.NewString(),
		MeasureKey:     "key-" + uuid.NewString(),
		Signature:      "sig-" + uuid.NewString(),
		Loading:        true,
		OverheadTokens: 10,
		Groups:         groups,
		Warning:        "overhead is 12% of the context window (12k tokens)",
	}
	inserted, err := st.Insert(ctx, row)
	c.NoError(err, "first insert")
	c.True(inserted, "the first insert stores the row")

	retry := row
	retry.OverheadTokens = 99
	retry.Loading = false
	retry.Warning = "changed"
	inserted, err = st.Insert(ctx, retry)
	c.NoError(err, "second insert")
	c.False(inserted, "a measurement that already exists is not stored again")

	rows, err := st.InConversation(ctx, conv)
	c.NoError(err, "InConversation")
	c.Len(rows, 1, "one row per measure key")
	c.Eq(row.ConversationID, rows[0].ConversationID, "conversation id")
	c.Eq(row.ChildID, rows[0].ChildID, "child id")
	c.Eq(row.MeasureKey, rows[0].MeasureKey, "measure key")
	c.Eq(row.Signature, rows[0].Signature, "signature")
	c.Eq(true, rows[0].Loading, "loading survives the duplicate insert")
	c.Eq(int64(10), rows[0].OverheadTokens, "overhead tokens survive the duplicate insert")
	c.Eq(row.Warning, rows[0].Warning, "warning survives the duplicate insert")
	c.EqDeep(jsonValue(t, groups), jsonValue(t, rows[0].Groups), "groups")

	other := row
	other.MeasureKey = "key-" + uuid.NewString()
	inserted, err = st.Insert(ctx, other)
	c.NoError(err, "insert second key")
	c.True(inserted, "a new measure key in the same conversation is stored")

	otherConv := newConversation(t, pool)
	other.ConversationID = otherConv
	inserted, err = st.Insert(ctx, other)
	c.NoError(err, "insert same key in another conversation")
	c.True(inserted, "the same measure key in another conversation is stored")

	rows, err = st.InConversation(ctx, conv)
	c.NoError(err, "InConversation two keys")
	c.Len(rows, 2, "each distinct measure key has a row")
	c.Eq(row.MeasureKey, rows[0].MeasureKey, "oldest row first")
	c.Eq(other.MeasureKey, rows[1].MeasureKey, "newest row last")
}

func TestPreviousLaunchIgnoresOwnAndEmpty(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	st, pool := testStore(t)
	convB := newConversation(t, pool)
	convC := newConversation(t, pool)
	convA := newConversation(t, pool)
	sig := "sig-" + uuid.NewString()
	child := "child-" + uuid.NewString()

	insert := func(conv, key, signature string, tokens int64) {
		t.Helper()
		ok, err := st.Insert(ctx, ctxoverheaddb.Row{
			ConversationID: conv,
			ChildID:        child,
			MeasureKey:     key,
			Signature:      signature,
			OverheadTokens: tokens,
			Groups:         json.RawMessage(`[]`),
		})
		c.NoError(err, "insert %s", key)
		c.True(ok, "insert %s stores a new row", key)
	}

	insert(convB, "b-1", sig, 10)
	insert(convB, "b-2", sig, 20)
	insert(convC, "c-1", sig, 30)
	insert(convC, "c-2", sig, 40)
	insert(convC, "c-other", "sig-other-"+uuid.NewString(), 50)
	insert(convC, "c-empty", "", 60)
	// Inserted last, so the own conversation is the newest with this signature.
	insert(convA, "a-1", sig, 70)

	rows, err := st.PreviousLaunch(ctx, sig, convA)
	c.NoError(err, "PreviousLaunch")
	c.Len(rows, 2, "only the previous conversation's rows for this signature")
	c.Eq("c-1", rows[0].MeasureKey, "oldest row first")
	c.Eq("c-2", rows[1].MeasureKey, "newest row last")
	for _, r := range rows {
		c.Eq(convC, r.ConversationID, "rows come from the most recent other conversation")
		c.Eq(sig, r.Signature, "rows carry the requested signature")
	}

	rows, err = st.PreviousLaunch(ctx, "", convA)
	c.NoError(err, "PreviousLaunch empty signature")
	c.Len(rows, 0, "an empty signature matches nothing")

	ownSig := "sig-own-" + uuid.NewString()
	insert(convA, "a-own", ownSig, 80)
	rows, err = st.PreviousLaunch(ctx, ownSig, convA)
	c.NoError(err, "PreviousLaunch own only")
	c.Len(rows, 0, "the conversation's own rows are not a previous launch")

	rows, err = st.PreviousLaunch(ctx, "sig-fresh-"+uuid.NewString(), convA)
	c.NoError(err, "PreviousLaunch no match")
	c.Len(rows, 0, "a signature with no other conversation matches nothing")
}

func TestLatestByChild(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	st, pool := testStore(t)
	conv1 := newConversation(t, pool)
	conv2 := newConversation(t, pool)
	childA := "child-" + uuid.NewString()
	childB := "child-" + uuid.NewString()
	childMissing := "child-" + uuid.NewString()

	insert := func(conv, childID, key string, tokens int64) {
		t.Helper()
		ok, err := st.Insert(ctx, ctxoverheaddb.Row{
			ConversationID: conv,
			ChildID:        childID,
			MeasureKey:     key,
			OverheadTokens: tokens,
			Groups:         json.RawMessage(`[]`),
		})
		c.NoError(err, "insert %s", key)
		c.True(ok, "insert %s", key)
	}

	insert(conv1, childA, "a-1", 10)
	insert(conv1, childB, "b-1", 30)
	insert(conv2, childA, "a-2", 20)

	got, err := st.LatestByChild(ctx, []string{childA, childB, childMissing})
	c.NoError(err, "LatestByChild")
	c.Len(got, 2, "one row per named child that has one")
	c.Eq("a-2", got[childA].MeasureKey, "child A's newest row")
	c.Eq(int64(20), got[childA].OverheadTokens, "child A's newest tokens")
	c.Eq(conv2, got[childA].ConversationID, "child A's newest conversation")
	c.Eq("b-1", got[childB].MeasureKey, "child B's only row")
	_, has := got[childMissing]
	c.False(has, "a child with no rows is absent")

	none, err := st.LatestByChild(ctx, nil)
	c.NoError(err, "LatestByChild empty")
	c.NotNil(none, "an empty answer is a map, not nil")
	c.Len(none, 0, "no children named, no rows")
}
