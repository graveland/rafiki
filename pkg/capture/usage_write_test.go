// SPDX-License-Identifier: Apache-2.0

package capture

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/routing"
)

func TestUsageWriteHookBracketsCaptureWrites(t *testing.T) {
	s, pool, _ := newTracedStore(t)
	ctx := t.Context()
	a := assert.NewAborting(t)
	session := "usage-write-" + uuid.NewString()
	id := newCompletionConversation(t, s, session)

	type usage struct{ turns, tokens int64 }
	read := func() (u usage) {
		a.NoError(pool.QueryRow(ctx, `SELECT count(*), coalesce(sum(input_tokens), 0)
			FROM conversations.conversation_turn WHERE conversation_id=$1::uuid`, id).Scan(&u.turns, &u.tokens), "read committed usage")
		return u
	}
	type observation struct {
		id            string
		before, after usage
	}
	var observed []observation
	s = s.WithUsageWriteHook(func(key string) func() {
		before := read()
		return func() { observed = append(observed, observation{key, before, read()}) }
	}).WithConv(s.ConvStore()) // Copies must preserve the hook.

	turnID, at := insertCompletionTurn(t, s, id, "requested-model", "")
	a.NoError(s.CompleteTurn(ctx, TurnResult{TurnID: turnID, CreatedAt: at,
		ConversationID: id, Model: "served-model", InputTokens: 3}), "direct completion with served model")

	turnID, at = insertCompletionTurn(t, s, id, "m", "")
	a.NoError(s.FailCompletedTurn(ctx, TurnResult{TurnID: turnID, CreatedAt: at,
		ConversationID: id, Model: "served-model", InputTokens: 5}, "provider stream error"), "billable failed completion")

	req := []byte(`{"model":"m","messages":[{"role":"user","content":"hi"}]}`)
	prefix := routing.PrefixHash(req)
	turnID, at = insertCompletionTurn(t, s, id, "m", prefix)
	call := completion(t, turnID, at, id, session, "", "msg_reply", req, prefix, canonicalReply("msg_reply", "ok"))
	a.NoError(s.CompleteCapturedTurn(ctx, call), "transactional proxy completion")
	call.CreatedAt = at.Add(time.Second)
	if err := s.CompleteCapturedTurn(ctx, call); err == nil {
		t.Fatal("expected stale completion key to abort transaction")
	}

	// An unscoped caller still fences the update: an empty key asks for
	// conservative invalidation of all conversations, never no invalidation.
	a.NoError(s.CompleteTurn(ctx, TurnResult{TurnID: turnID, CreatedAt: at, InputTokens: 12}), "completion without conversation ID")
	a.EqDeep([]observation{
		{id, usage{0, 0}, usage{1, 0}},
		{id, usage{1, 0}, usage{1, 3}},
		{id, usage{1, 3}, usage{2, 3}},
		{id, usage{2, 3}, usage{2, 8}},
		{id, usage{2, 8}, usage{3, 8}},
		{id, usage{3, 8}, usage{3, 18}},
		{id, usage{3, 18}, usage{3, 18}},
		{"", usage{3, 18}, usage{3, 20}},
	}, observed, "begin sees old committed totals and end sees commit or rollback")
}
