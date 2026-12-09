// SPDX-License-Identifier: Apache-2.0

package capture

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/prefixpart"
)

func keyOf(t *testing.T, body []byte) string {
	t.Helper()
	key, err := prefixpart.Key(body)
	assert.NewAborting(t).NoError(err)
	return key
}

func withCompletionPrefixKey(t *testing.T, c TurnCompletion) TurnCompletion {
	t.Helper()
	envelope, _, err := c.Req.EnvelopeAndBreakpoints()
	assert.NewAborting(t).NoError(err)
	c.PrefixKey = keyOf(t, envelope)
	return c
}

func insertPrefixTestTurn(t *testing.T, s *CaptureStore, convID, hash, key string) (string, time.Time) {
	t.Helper()
	id, at, err := s.InsertTurnIntent(context.Background(), TurnIntent{ConversationID: convID, PrefixHash: hash, PrefixKey: key})
	assert.NewAborting(t).NoError(err)
	return id, at
}

func newPrefixTestConversation(t *testing.T, s *CaptureStore, session string) string {
	t.Helper()
	id := newCompletionConversation(t, s, session)
	t.Cleanup(func() {
		c := assert.NewAborting(t)
		for _, stmt := range []string{
			`DELETE FROM conversations.conversation_turn WHERE conversation_id=$1`,
			`UPDATE conversations.conversation SET head_id=NULL WHERE id=$1`,
			`DELETE FROM conversations.conversation_message WHERE conversation_id=$1`,
			`DELETE FROM conversations.conversation WHERE id=$1`,
		} {
			_, err := s.pool.Exec(context.Background(), stmt, id)
			c.NoError(err, "clean up test conversation")
		}
	})
	return id
}

func readStoredPrefix(t *testing.T, pool *pgxpool.Pool, id string) (key *string, value []byte) {
	t.Helper()
	err := pool.QueryRow(context.Background(), `SELECT prefix_key, prefix_content FROM conversations.conversation_turn WHERE id=$1`, id).Scan(&key, &value)
	assert.NewAborting(t).NoError(err)
	return key, value
}

func TestPrefixKeyWrittenAtIntent(t *testing.T) {
	s, pool := newTestStore(t)
	c := assert.NewAborting(t)
	convID := newPrefixTestConversation(t, s, uuid.NewString())
	key := keyOf(t, []byte(`{"model":"m"}`))
	id, _ := insertPrefixTestTurn(t, s, convID, "", key)
	got, value := readStoredPrefix(t, pool, id)
	c.NotNil(got)
	c.Eq(key, *got)
	c.Nil(value)
	id, _ = insertPrefixTestTurn(t, s, convID, "", "")
	got, _ = readStoredPrefix(t, pool, id)
	c.Nil(got)
}

func TestStoreReusesEarlierEnvelopeByPrefixKey(t *testing.T) {
	ctx := context.Background()
	s, pool := newTestStore(t)
	c := assert.NewAborting(t)
	convID := newPrefixTestConversation(t, s, uuid.NewString())
	body := func(volatile, description string) []byte {
		return fmt.Appendf(nil, `{"system":[{"type":"text","text":"x-anthropic-billing-header: cch=%s"},{"type":"text","text":"constant"}],"diagnostics":{"previous_message_id":%q},"tools":[{"name":"tool","description":%q}]}`, volatile, volatile, description)
	}
	store := func(body []byte, keyed bool) []byte {
		req := reqOf(t, body)
		key := ""
		if keyed {
			key = keyOf(t, body)
		}
		id, at := insertPrefixTestTurn(t, s, convID, req.PrefixHash(), key)
		c.NoError(s.StoreTurnPrefix(ctx, convID, id, at, key, req))
		_, value := readStoredPrefix(t, pool, id)
		return value
	}
	first := body("v1", "tool description")
	other := body("v3", "changed description")
	c.NotNil(store(first, false), "legacy writes raw content")
	c.NotNil(store(first, true), "legacy content cannot suppress keyed storage")
	c.Nil(store(body("v2", "tool description"), true), "volatile fields do not affect reuse")
	c.NotNil(store(other, true))
	c.Nil(store(first, true), "A/B/A reuses the first A")
	c.NotNil(store(other, false), "unkeyed writes still store raw content")
	c.Nil(store(other, true), "an intervening keyless row does not prevent reuse")
}

func TestStoreTurnPrefixRejectsMismatchedBreakpointsOnlyUpdate(t *testing.T) {
	ctx := t.Context()
	s, pool := newTestStore(t)
	c := assert.NewAborting(t)
	convID := newPrefixTestConversation(t, s, uuid.NewString())
	body := []byte(fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":[{"type":"text","text":"hi","cache_control":{"type":"ephemeral"}}]}]}`, uuid.NewString()))
	req := reqOf(t, body)
	key := keyOf(t, body)
	first, firstAt := insertPrefixTestTurn(t, s, convID, req.PrefixHash(), key)
	c.NoError(s.StoreTurnPrefix(ctx, convID, first, firstAt, key, req))

	// The target's key differs from the caller's, but the caller's key has
	// an earlier envelope. Both bad calls must take the breakpoints-only path.
	otherKey := keyOf(t, []byte(`{"model":"other"}`))
	wrongKeyTurn, wrongKeyAt := insertPrefixTestTurn(t, s, convID, "", otherKey)
	sameKeyTurn, sameKeyAt := insertPrefixTestTurn(t, s, convID, req.PrefixHash(), key)
	breakpoints := func(id string) *string {
		var got *string
		c.NoError(pool.QueryRow(ctx, `SELECT cache_breakpoints::text FROM conversations.conversation_turn WHERE id=$1`, id).Scan(&got))
		return got
	}
	c.ErrorContains(s.StoreTurnPrefix(ctx, convID, wrongKeyTurn, wrongKeyAt, key, req), "no matching turn")
	c.Nil(breakpoints(wrongKeyTurn), "wrong key must not write breakpoints")
	c.ErrorContains(s.StoreTurnPrefix(ctx, convID, sameKeyTurn, sameKeyAt.Add(time.Second), key, req), "no matching turn")
	c.Nil(breakpoints(sameKeyTurn), "stale timestamp must not write breakpoints")

	c.NoError(s.StoreTurnPrefix(ctx, convID, sameKeyTurn, sameKeyAt, key, req))
	got := breakpoints(sameKeyTurn)
	c.NotNil(got)
	c.Eq("[0]", *got)
	_, stored := readStoredPrefix(t, pool, sameKeyTurn)
	c.Nil(stored, "matching call only writes breakpoints")
}

func prefixPartFixture(t *testing.T, pool *pgxpool.Pool) (body []byte, refs [][]byte) {
	t.Helper()
	c := assert.NewAborting(t)
	body = fmt.Appendf(nil, `{"model":"m","tools":[{"name":"test","description":%q},{"name":"second","description":%q}],"messages":[{"role":"user","content":"hi"}]}`, uuid.NewString()+strings.Repeat("x", 2048), uuid.NewString()+strings.Repeat("y", 2048))
	envelope, _, err := reqOf(t, body).EnvelopeAndBreakpoints()
	c.NoError(err)
	_, parts, err := prefixpart.Split(envelope)
	c.NoError(err)
	c.Eq(2, len(parts))
	for i := range parts {
		refs = append(refs, parts[i].Hash[:])
	}
	t.Cleanup(func() {
		_, err := pool.Exec(context.Background(), `DELETE FROM conversations.prefix_part WHERE hash = ANY($1::bytea[])`, refs)
		c.NoError(err)
	})
	return body, refs
}

func assertPrefixPartCount(t *testing.T, pool *pgxpool.Pool, refs [][]byte, want int) {
	t.Helper()
	c := assert.NewAborting(t)
	var count int
	c.NoError(pool.QueryRow(context.Background(), `SELECT count(*) FROM conversations.prefix_part WHERE hash = ANY($1::bytea[])`, refs).Scan(&count))
	c.Eq(want, count)
}

func assertExpandedPrefix(t *testing.T, pool *pgxpool.Pool, body, stored []byte) {
	t.Helper()
	c := assert.NewAborting(t)
	c.StrContains(string(stored), `"$part"`)
	expanded, err := prefixpart.ExpandPrefix(context.Background(), pool, stored, true)
	c.NoError(err)
	envelope, _, err := reqOf(t, body).EnvelopeAndBreakpoints()
	c.NoError(err)
	original, err := prefixpart.Canonical(envelope)
	c.NoError(err)
	c.Eq(string(original), string(expanded))
}

func TestStoredPrefixIsSplit(t *testing.T) {
	ctx := context.Background()
	s, pool := newTestStore(t)
	c := assert.NewAborting(t)
	body, refs := prefixPartFixture(t, pool)
	req := reqOf(t, body)
	key := keyOf(t, body)
	for range 2 {
		convID := newPrefixTestConversation(t, s, uuid.NewString())
		id, at := insertPrefixTestTurn(t, s, convID, req.PrefixHash(), key)
		c.NoError(s.StoreTurnPrefix(ctx, convID, id, at, key, req))
		_, value := readStoredPrefix(t, pool, id)
		assertExpandedPrefix(t, pool, body, value)
		assertPrefixPartCount(t, pool, refs, 2)
	}
}

func TestCompleteCapturedTurnStoresPartsInTheTransaction(t *testing.T) {
	ctx := context.Background()
	s, pool := newTestStore(t)
	c := assert.NewAborting(t)
	body, refs := prefixPartFixture(t, pool)
	session := uuid.NewString()
	convID := newPrefixTestConversation(t, s, session)
	req := reqOf(t, body)
	hash, key := req.PrefixHash(), keyOf(t, body)
	id, at := insertPrefixTestTurn(t, s, convID, hash, key)
	call := withCompletionPrefixKey(t, completion(t, id, at, convID, session, "", "msg_prefix_reply", body, hash, canonicalReply("msg_prefix_reply", "ok")))
	stale := call
	stale.CreatedAt = at.Add(time.Second)
	c.ErrorContains(s.CompleteCapturedTurn(ctx, stale), "expected 1 row", "stale timestamp fails Finalize after inserting parts")
	_, value := readStoredPrefix(t, pool, id)
	c.Nil(value)
	assertPrefixPartCount(t, pool, refs, 0)
	c.NoError(s.CompleteCapturedTurn(ctx, call))
	_, value = readStoredPrefix(t, pool, id)
	assertPrefixPartCount(t, pool, refs, 2)
	assertExpandedPrefix(t, pool, body, value)
}

func TestCompleteCapturedTurnRecoversMissingSameKeyPrefix(t *testing.T) {
	for _, predecessor := range []string{"failed", "pending"} {
		t.Run(predecessor, func(t *testing.T) {
			ctx := t.Context()
			s, pool := newTestStore(t)
			c := assert.NewAborting(t)
			body, refs := prefixPartFixture(t, pool)
			session := uuid.NewString()
			convID := newPrefixTestConversation(t, s, session)
			req := reqOf(t, body)
			hash, key := req.PrefixHash(), keyOf(t, body)
			first, firstAt := insertPrefixTestTurn(t, s, convID, hash, key)
			if predecessor == "failed" {
				c.NoError(s.FailTurn(ctx, first, firstAt, "interrupted before prefix storage"))
			}
			second, secondAt := insertPrefixTestTurn(t, s, convID, hash, key)
			call := func(id string, at time.Time, reply string) TurnCompletion {
				return withCompletionPrefixKey(t, completion(t, id, at, convID, session, "", reply, body, hash, canonicalReply(reply, "ok")))
			}
			_, value := readStoredPrefix(t, pool, first)
			c.Nil(value)
			c.NoError(s.CompleteCapturedTurn(ctx, call(second, secondAt, "msg_second")))
			_, value = readStoredPrefix(t, pool, second)
			assertExpandedPrefix(t, pool, body, value)
			if predecessor == "pending" {
				// The two intents overlap. The older call must not reuse the
				// newer call's envelope when completing in reverse order.
				c.NoError(s.CompleteCapturedTurn(ctx, call(first, firstAt, "msg_first")))
				_, value = readStoredPrefix(t, pool, first)
				assertExpandedPrefix(t, pool, body, value)
			}
			assertPrefixPartCount(t, pool, refs, 2)
		})
	}
}

func TestCompleteCapturedTurnStoresUnkeyedEnvelopeRaw(t *testing.T) {
	s, pool := newTestStore(t)
	body, refs := prefixPartFixture(t, pool)
	session := uuid.NewString()
	convID := newPrefixTestConversation(t, s, session)
	for _, tc := range []struct {
		name string
		body []byte
	}{
		// A key error on an otherwise storable envelope leaves an unkeyed intent.
		{"key error", body},
		// No request nodes: use the head from the preceding completion.
		{"JSON null", []byte(`null`)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewAborting(t)
			id, at := insertPrefixTestTurn(t, s, convID, "", "")
			reply := "msg_" + uuid.NewString()
			call := completion(t, id, at, convID, session, "", reply, tc.body, "", canonicalReply(reply, "ok"))
			c.NoError(s.CompleteCapturedTurn(t.Context(), call))
			key, value := readStoredPrefix(t, pool, id)
			c.Nil(key)
			want, _, err := call.Req.EnvelopeAndBreakpoints()
			c.NoError(err)
			want, err = prefixpart.Canonical(want)
			c.NoError(err)
			got, err := prefixpart.Canonical(value)
			c.NoError(err)
			c.Eq(string(want), string(got))
		})
	}
	assertPrefixPartCount(t, pool, refs, 0)
}

func TestCompleteCapturedTurnRejectsMismatchedPrefixKey(t *testing.T) {
	ctx := t.Context()
	s, pool := newTestStore(t)
	c := assert.NewAborting(t)
	body, refs := prefixPartFixture(t, pool)
	session := uuid.NewString()
	convID := newPrefixTestConversation(t, s, session)
	intentKey := keyOf(t, []byte(`{"model":"other"}`))
	id, at := insertPrefixTestTurn(t, s, convID, "", intentKey)
	call := withCompletionPrefixKey(t, completion(t, id, at, convID, session, "", "msg_mismatch", body, "", canonicalReply("msg_mismatch", "ok")))
	c.ErrorContains(s.CompleteCapturedTurn(ctx, call), "stale/skewed key")
	key, value := readStoredPrefix(t, pool, id)
	c.NotNil(key)
	c.Eq(intentKey, *key)
	c.Nil(value)
	assertPrefixPartCount(t, pool, refs, 0)
	var status string
	var nodes int
	c.NoError(pool.QueryRow(ctx, `SELECT status FROM conversations.conversation_turn WHERE id=$1 AND created_at=$2`, id, at).Scan(&status))
	c.Eq("pending", status)
	c.NoError(pool.QueryRow(ctx, `SELECT count(*) FROM conversations.conversation_message WHERE conversation_id=$1`, convID).Scan(&nodes))
	c.Eq(0, nodes)
}

func TestUnkeyedPrefixStaysRaw(t *testing.T) {
	ctx := context.Background()
	s, pool := newTestStore(t)
	c := assert.NewAborting(t)
	convID := newPrefixTestConversation(t, s, uuid.NewString())
	// The number is a valid JSONB value but can't be a comparison-key envelope.
	for _, envelope := range []string{`null`, `42`} {
		key, err := prefixpart.Key([]byte(envelope))
		if envelope == `null` {
			c.NoError(err)
		} else {
			c.Error(err)
		}
		c.Eq("", key)
		id, at := insertPrefixTestTurn(t, s, convID, "", key)
		c.NoError(s.storeTurnPrefix(ctx, convID, id, at, []byte(envelope), nil, key))
		got, value := readStoredPrefix(t, pool, id)
		c.Nil(got)
		c.Eq(envelope, string(value))
	}
	// A caller that mismatches the intent must not store a raw value under a key.
	key := keyOf(t, []byte(`{"system":"text"}`))
	id, at := insertPrefixTestTurn(t, s, convID, "", key)
	c.Error(s.storeTurnPrefix(ctx, convID, id, at, []byte(`{"system":"text"}`), nil, ""))
	_, value := readStoredPrefix(t, pool, id)
	c.Nil(value)
}
