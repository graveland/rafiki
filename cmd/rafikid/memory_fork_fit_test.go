// SPDX-License-Identifier: Apache-2.0

package main

import (
	"strings"
	"testing"

	"github.com/multigres/testkit/assert"

	pb "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/providers"
	"go.graveland.dev/rafiki/pkg/users"
)

func TestMemoryBlockForkFitIncludesDestinationInstructions(t *testing.T) {
	f := memoryBlockFixture(t)
	ck := assert.NewAborting(t)
	ctx := t.Context()
	source := uniqueForkName("fork-fit")
	f.forkableChild(t, source, "", source, f.owner, 1)
	var err error
	f.ctrl.providers, err = providers.Parse([]byte(`default_provider = "anthropic"
[providers.anthropic]
kind = "anthropic"
api_key_env = "ANTHROPIC_API_KEY"
[providers.anthropic.models.claude-sonnet-4-5]
id = "claude-sonnet-4-5"
context_window = 4096
`))
	ck.NoError(err)
	input := int64(3000)
	_, err = eventLogStore(f.pool).Append(ctx, source, &pb.Event{Payload: &pb.Event_TurnEnd{TurnEnd: &pb.TurnEnd{Usage: &pb.Usage{InputTokens: &input}}}})
	ck.NoError(err)
	_, err = f.pool.Exec(ctx, `INSERT INTO conversations.memory(owner_user_id,path,name,body) VALUES($1,'projects.demo.auto-load','dest',$2)`, f.owner, strings.Repeat("destination instructions\n", 260))
	ck.NoError(err)
	req := protocol.SpawnRequest{Kind: protocol.KindFundi, Model: forkTestModel, Cwd: memoryBlockRepo(t), ForkFrom: &protocol.ForkFrom{ChildID: source}}
	_, err = f.ctrl.Spawn(ctx, req, users.Identity{UserID: f.owner})
	ck.ErrorContains(err, "source 3000 tokens + destination memory")
	ck.ErrorContains(err, "> 4096 tokens")
	assertMemoryArtifactCount(t, f, 0)
	ck.Eq(0, len(f.ctrl.cm.LiveIDs()))
	ck.Eq(0, len(f.ctrl.st.List()))
	// Source alone and the directions fit; the gate must not over-refuse when
	// instructions are disabled for a new launch.
	f.ctrl.disableMemoryAutoload = true
	child, err := f.ctrl.Spawn(ctx, req, users.Identity{UserID: f.owner})
	ck.NoError(err)
	ck.NotStrContains(readSpawnMemoryBlock(t, f, child.ChildID).Body, "destination instructions")
}
