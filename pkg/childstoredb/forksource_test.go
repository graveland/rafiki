// SPDX-License-Identifier: Apache-2.0

package childstoredb

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/users"
	"go.graveland.dev/rafiki/pkg/usersdb"
)

func forkChildID(base string) string {
	return fmt.Sprintf("c_fork_%s_%d", base, time.Now().UnixNano())
}

// insertRefConversation writes a conversation whose external_ref is ref (NULL
// when ref is empty) and returns its id.
func insertRefConversation(t *testing.T, pool *pgxpool.Pool, ref string) string {
	t.Helper()
	var externalRef any
	if ref != "" {
		externalRef = ref
	}
	var id string
	err := pool.QueryRow(context.Background(),
		`INSERT INTO conversations.conversation (origin_entrypoint, driven_by, external_ref)
		 VALUES ('test','client',$1) RETURNING id::text`, externalRef).Scan(&id)
	assert.NewAborting(t).NoError(err, "insert conversation %q", ref)
	return id
}

func insertForkOwner(t *testing.T, pool *pgxpool.Pool, username string) string {
	t.Helper()
	u, _, err := usersdb.NewPostgresStore(pool).Create(context.Background(), users.NewUser{Username: username})
	assert.NewAborting(t).NoError(err, "create user")
	return u.ID
}

func upsertForkChild(t *testing.T, s *Store, rec childstore.ChildRecord) {
	t.Helper()
	if rec.Status == "" {
		rec.Status = string(protocol.StatusIdle)
	}
	if rec.SpawnedAt.IsZero() {
		rec.SpawnedAt = time.Now()
	}
	assert.NewAborting(t).NoError(s.Upsert(context.Background(), rec), "upsert %s", rec.ChildID)
}

func TestForkSourceFundi(t *testing.T) {
	c := assert.NewCollecting(t)
	pool := scratchPool(t)
	s := New(pool)
	ctx := context.Background()

	owner := insertForkOwner(t, pool, "fork-fundi")
	convID := insertRefConversation(t, pool, "")
	childID := forkChildID("fundi")
	upsertForkChild(t, s, childstore.ChildRecord{
		ChildID:        childID,
		ConversationID: convID,
		OwnerUserID:    owner,
		Kind:           protocol.KindFundi,
		Labels: map[string]string{
			childstore.LabelParent: "parent-child",
			childstore.LabelRoot:   "root-child",
		},
	})

	got, ok, err := s.ForkSource(ctx, childID)
	c.NoError(err, "fork source")
	c.True(ok, "a known child answers")
	c.Eq(childID, got.ChildID, "child id")
	c.Eq(owner, got.OwnerUserID, "owner")
	c.Eq(protocol.KindFundi, got.Kind, "kind")
	c.Eq(convID, got.ConversationID, "a fundi child's own conversation")
	c.Eq("parent-child", got.ParentID, "parent label")
	c.Eq("root-child", got.RootID, "root label")
	c.False(got.Closed, "a live child is not closed")
}

func TestForkSourceClaudeByExternalRef(t *testing.T) {
	c := assert.NewCollecting(t)
	pool := scratchPool(t)
	s := New(pool)
	ctx := context.Background()

	childID := forkChildID("claude")
	// The thread conversation is created FIRST, so a naive "first conversation
	// mentioning this child" would pick it. It must not: the bare child id is
	// the root thread.
	threadConv := insertRefConversation(t, pool, childID+":thread")
	rootConv := insertRefConversation(t, pool, childID)
	upsertForkChild(t, s, childstore.ChildRecord{
		ChildID: childID,
		Kind:    protocol.KindClaude,
		Labels:  map[string]string{childstore.LabelRoot: "root-child"},
	})

	got, ok, err := s.ForkSource(ctx, childID)
	c.NoError(err, "fork source")
	c.True(ok, "a claude child answers")
	c.Eq(protocol.KindClaude, got.Kind, "kind")
	c.Eq(rootConv, got.ConversationID, "a claude child resolves its root thread by external_ref")
	c.NotEq(threadConv, got.ConversationID, "a thread conversation is not the child's conversation")
	c.Eq("root-child", got.RootID, "root label")
	c.Eq("", got.ParentID, "no parent label")

	// A child with only a thread conversation resolves no conversation: the
	// bare id is the root thread and nothing else is.
	onlyThreadID := forkChildID("claude-thread-only")
	insertRefConversation(t, pool, onlyThreadID+":thread")
	upsertForkChild(t, s, childstore.ChildRecord{ChildID: onlyThreadID, Kind: protocol.KindClaude})

	got, ok, err = s.ForkSource(ctx, onlyThreadID)
	c.NoError(err, "fork source thread only")
	c.True(ok, "the child answers")
	c.Eq("", got.ConversationID, "a thread-only child has no conversation id")
}

func TestForkSourceClosedChild(t *testing.T) {
	c := assert.NewCollecting(t)
	pool := scratchPool(t)
	s := New(pool)
	ctx := context.Background()

	convID := insertRefConversation(t, pool, "")
	childID := forkChildID("closed")
	upsertForkChild(t, s, childstore.ChildRecord{
		ChildID:        childID,
		ConversationID: convID,
		Kind:           protocol.KindFundi,
	})
	assert.NewAborting(t).NoError(s.Delete(ctx, childID), "close the child")

	got, ok, err := s.ForkSource(ctx, childID)
	c.NoError(err, "fork source")
	c.True(ok, "a closed child still answers")
	c.True(got.Closed, "the row is closed")
	c.Eq(convID, got.ConversationID, "a closed child keeps its conversation")
}

func TestForkSourceMissing(t *testing.T) {
	c := assert.NewCollecting(t)
	pool := scratchPool(t)
	s := New(pool)

	got, ok, err := s.ForkSource(context.Background(), forkChildID("missing"))
	c.NoError(err, "an unknown child is not an error")
	c.False(ok, "an unknown child answers ok=false")
	c.EqDeep(childstore.ForkSource{}, got, "an unknown child answers the zero value")
}

// TestForkSourceLabelsShapeIsEnforcedAtTheWrite pins where a corrupt labels
// value is refused: migration 0076's child_labels_lineage_shape constraint, not
// a decode in ForkSource. The row cannot exist, so the read never has to answer
// for one — the parent/root columns it reads are always the strings or NULLs
// the constraint guarantees.
func TestForkSourceLabelsShapeIsEnforcedAtTheWrite(t *testing.T) {
	c := assert.NewAborting(t)
	pool := scratchPool(t)
	s := New(pool)
	ctx := context.Background()

	childID := forkChildID("badlabels")
	upsertForkChild(t, s, childstore.ChildRecord{ChildID: childID, Kind: protocol.KindFundi})

	_, err := pool.Exec(ctx, `UPDATE conversations.child SET labels = '[]'::jsonb WHERE child_id = $1`, childID)
	c.Error(err, "labels that are not a JSON object must be refused by the write")
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		c.Eq("child_labels_lineage_shape", pgErr.ConstraintName, "the refusal must name the shape constraint")
	}
}

func TestForkSourceAppendSystemPrompt(t *testing.T) {
	c := assert.NewCollecting(t)
	pool := scratchPool(t)
	s := New(pool)
	ctx := context.Background()

	withID := forkChildID("persona")
	upsertForkChild(t, s, childstore.ChildRecord{
		ChildID: withID,
		Kind:    protocol.KindFundi,
		Config:  childstore.ChildConfig{AppendSystemPrompt: "You are Zoe."},
	})
	withoutID := forkChildID("plain")
	upsertForkChild(t, s, childstore.ChildRecord{ChildID: withoutID, Kind: protocol.KindFundi})

	got, ok, err := s.ForkSource(ctx, withID)
	c.NoError(err, "fork source")
	c.True(ok, "known child")
	c.Eq("You are Zoe.", got.AppendSystemPrompt, "the persisted prompt is read back")

	got, _, err = s.ForkSource(ctx, withoutID)
	c.NoError(err, "fork source without a prompt")
	c.Eq("", got.AppendSystemPrompt, "no prompt reads as empty")
}

// TestForkSourceCarriesTheOperatorSelection pins the three edited lists on the
// fork view, keeping NULL (never edited) apart from {} (none) on a closed row.
func TestForkSourceCarriesTheOperatorSelection(t *testing.T) {
	c := assert.NewCollecting(t)
	pool := scratchPool(t)
	s := New(pool)
	ctx := context.Background()

	owner := insertForkOwner(t, pool, "fork-selection")
	edited := forkChildID("edited")
	upsertForkChild(t, s, childstore.ChildRecord{
		ChildID:     edited,
		OwnerUserID: owner,
		Kind:        protocol.KindFundi,
		Config:      childstore.ChildConfig{MCPChain: [][]string{{"all"}, {"linear"}}},
	})
	none := []string{}
	servers := []string{"linear/get_issue"}
	skills := []string{"all"}
	c.Require().NoError(s.SetChildSettings(ctx, edited, childstore.SettingsWrite{
		ToolSet: &none, MCPServerSet: &servers, SkillSet: &skills,
	}), "set child settings")
	c.Require().NoError(s.Delete(ctx, edited), "close the edited source")

	got, ok, err := s.ForkSource(ctx, edited)
	c.Require().NoError(err, "fork source")
	c.Require().True(ok, "a known child answers")
	c.True(got.Closed, "a closed source answers")
	c.Require().NotNil(got.ToolSet, "a present-empty tool_set must come back non-nil")
	c.Len(got.ToolSet, 0, "present-empty is none")
	c.EqDeep([]string{"linear/get_issue"}, got.MCPServerSet, "mcp_server_set")
	c.EqDeep([]string{"all"}, got.SkillSet, "skill_set")
	c.EqDiff([][]string{{"all"}, {"linear"}}, got.MCPChain, "the stored mcpChain rides the fork view")

	plain := forkChildID("plain")
	upsertForkChild(t, s, childstore.ChildRecord{
		ChildID:     plain,
		OwnerUserID: owner,
		Kind:        protocol.KindFundi,
	})
	c.Require().NoError(s.Delete(ctx, plain), "close the unedited source")
	plainSrc, ok, err := s.ForkSource(ctx, plain)
	c.Require().NoError(err, "fork source")
	c.Require().True(ok, "a known child answers")
	c.Nil(plainSrc.ToolSet, "an unedited source's tool_set stays NULL")
	c.Nil(plainSrc.MCPServerSet, "an unedited source's mcp_server_set stays NULL")
	c.Nil(plainSrc.SkillSet, "an unedited source's skill_set stays NULL")
	c.Nil(plainSrc.MCPChain, "a row with no stored chain answers no chain")
}

// TestForkSourceCarriesTheLegacyMCPFields pins the durable half of the legacy
// chain derivation: a row written before the chain existed answers its config's
// mcp_config, mcp_servers, no_mcp and extra_args with no stored chain.
func TestForkSourceCarriesTheLegacyMCPFields(t *testing.T) {
	c := assert.NewCollecting(t)
	pool := scratchPool(t)
	s := New(pool)
	ctx := context.Background()

	owner := insertForkOwner(t, pool, "fork-legacy-mcp")
	id := forkChildID("legacy")
	upsertForkChild(t, s, childstore.ChildRecord{
		ChildID:     id,
		OwnerUserID: owner,
		Kind:        protocol.KindFundi,
		Config: childstore.ChildConfig{
			MCPConfig:  "/tmp/mcp.json",
			MCPServers: []string{"lin*"},
			NoMCP:      true,
			ExtraArgs:  []string{"--no-mcp"},
		},
	})

	got, ok, err := s.ForkSource(ctx, id)
	c.Require().NoError(err, "fork source")
	c.Require().True(ok, "a known child answers")
	c.Nil(got.MCPChain, "a row from before the chain answers no chain")
	c.Eq("/tmp/mcp.json", got.MCPConfig, "mcp_config")
	c.EqDeep([]string{"lin*"}, got.MCPServers, "mcp_servers")
	c.True(got.NoMCP, "no_mcp")
	c.EqDeep([]string{"--no-mcp"}, got.ExtraArgs, "extra_args")
}
