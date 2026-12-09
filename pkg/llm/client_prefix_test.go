// SPDX-License-Identifier: Apache-2.0

package llm

import (
	"context"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/msg"
	"go.graveland.dev/rafiki/pkg/prefixpart"
)

func TestNativeTurnStoresSplitPrefixOnChange(t *testing.T) {
	ctx := context.Background()
	c := assert.NewAborting(t)
	pool := convTestPool(t)
	cl := testClient(t, pool, nil)
	meta := SendMeta{ConversationID: uuid.NewString(), OriginEntrypoint: "agent"}
	description := uuid.NewString() + strings.Repeat("x", 2048)
	req := &msg.Request{Model: "anthropic/haiku-latest", Tools: []msg.ToolDef{{Name: "test", Description: description, InputSchema: []byte(`{"type":"object"}`)}}}
	begin := func() (string, []byte) {
		ref := cl.beginTurn(ctx, meta, req, "anthropic", "")
		c.True(ref.capturing)
		var key string
		var prefix []byte
		c.NoError(pool.QueryRow(ctx, `SELECT prefix_key,prefix_content FROM conversations.conversation_turn WHERE id=$1 AND created_at=$2`, ref.turnID, ref.createdAt).Scan(&key, &prefix))
		c.NotEmpty(key)
		return key, prefix
	}
	key, stored := begin()
	c.StrContains(string(stored), `"$part"`)
	expanded, err := prefixpart.ExpandPrefix(ctx, pool, stored, true)
	c.NoError(err)
	c.StrContains(string(expanded), description)
	secondKey, second := begin()
	c.Eq(key, secondKey)
	c.Nil(second)
}
