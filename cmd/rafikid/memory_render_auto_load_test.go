// SPDX-License-Identifier: Apache-2.0

package main

import (
	"testing"

	"connectrpc.com/connect"
	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/connectapi"
	pb "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/projectctx"
	"go.graveland.dev/rafiki/pkg/protocol"

	"go.graveland.dev/rafiki/pkg/recall"
	"go.graveland.dev/rafiki/pkg/server"
)

func TestMemoryRenderPublishedAndProspective(t *testing.T) {
	f := memoryBlockFixture(t)
	ck := assert.NewAborting(t)
	other := insertOwnerUser(t, f.pool, "other-preview", true)
	ctx := t.Context()
	_, err := f.pool.Exec(ctx, `INSERT INTO conversations.memory(owner_user_id,path,body,pending_body,pending_by_kind,pending_at,review_generation) VALUES
 ($1,'user.auto-load.keep','published user body',NULL,NULL,NULL,0),
 ($1,'user.auto-load.delete','published until removed','','child_agent',now(),1),
 ($1,'user.auto-load.new','','prospective user body','child_agent',now(),2),
 ($1,'projects.demo.auto-load.change','published project body','prospective project body','top_level_agent',now(),3),
 ($1,'projects.other.auto-load.mismatch','unmatched body',NULL,NULL,NULL,0),
 ($2,'user.auto-load.private','other private body',NULL,NULL,NULL,0)`, f.owner, other)
	ck.NoError(err)
	_, err = f.pool.Exec(ctx, `INSERT INTO conversations.memory(owner_user_id,path,body,meta) VALUES
 ($1,'projects.demo.identity','not an index hook','{"dirs":["host:/native"]}'),
 ($2,'projects.other.identity','not an index hook','{"dirs":["host:/native"]}')`, f.owner, other)
	ck.NoError(err)
	s := connectapi.NewServer(nil)
	s.SetRecallManager(connectRecall{c: f.ctrl})
	human := server.WithIdentity(ctx, &server.Identity{UserID: f.owner, Via: server.ProvenanceUser})
	render := func(contextOwner, section string, pending bool, profile *pb.MemoryPreviewProfile) *pb.RenderMemoryResponse {
		t.Helper()
		who := server.WithIdentity(ctx, &server.Identity{UserID: contextOwner, Via: server.ProvenanceUser})
		reply, e := s.RenderMemory(who, connect.NewRequest(&pb.RenderMemoryRequest{Facts: &pb.MemoryProjectFacts{Cwd: "/native/sub", MachineName: "host"}, Section: section, IncludePending: pending, PreviewProfile: profile}))
		ck.NoError(e)
		return reply.Msg
	}
	actual := render(f.owner, "all", false, nil)
	ck.Eq("demo", actual.GetProject())
	ck.Eq("dir-mapping", actual.GetRule())
	ck.Eq(7, len(actual.GetCandidates()))
	ck.StrContains(actual.GetText(), "published user body\n\npublished project body")
	ck.StrContains(actual.GetText(), "published until removed")
	ck.NotStrContains(actual.GetText(), "prospective")
	ck.NotStrContains(actual.GetText(), "unmatched body")
	ck.NotStrContains(actual.GetText(), "not an index hook")
	ck.Empty(actual.GetPending())
	ck.Eq(int64(len(actual.GetText())/4), actual.GetStats().GetEstimatedTokens())
	index := render(f.owner, "index", false, nil)
	ck.NotStrContains(index.GetText(), "published user body")
	preview := render(f.owner, "auto-load", true, nil)
	ck.StrContains(preview.GetText(), "prospective user body\n\nprospective project body")
	ck.NotStrContains(preview.GetText(), "published until removed")
	ck.Eq(3, len(preview.GetPending()))
	ck.Eq(actual.GetText(), render(f.owner, "all", false, nil).GetText(), "preview made no changes")
	ck.NotStrContains(render(other, "all", false, nil).GetText(), "published project body")
	ck.Eq("", render(f.owner, "all", false, &pb.MemoryPreviewProfile{ToolSubset: &pb.MemoryPreviewToolSubset{}}).GetText())
	wrong := recall.WithActor(human, recall.Actor{Kind: recall.ActorHuman, OwnerUserID: other})
	_, _, err = (connectRecall{c: f.ctrl}).RenderMemoryPreview(wrong, projectctx.Facts{}, nil, recall.RenderOptions{MemoryTools: true, IncludePending: true})
	ck.Eq(connect.CodePermissionDenied, connect.CodeOf(err))
	childCtx := server.WithIdentity(ctx, &server.Identity{UserID: f.owner, Via: server.ProvenanceChildToken})
	_, err = s.RenderMemory(childCtx, connect.NewRequest(&pb.RenderMemoryRequest{IncludePending: true}))
	ck.Eq(connect.CodePermissionDenied, connect.CodeOf(err))
	id := uniqueForkName("existing-render")
	_, err = f.ctrl.spawnMemoryBlock(ctx, protocol.SpawnRequest{}, id, f.owner, true, false, false, nil)
	ck.NoError(err)
	artifact := readSpawnMemoryBlock(t, f, id)
	f.ctrl.disableMemoryAutoload = true
	disabled := render(f.owner, "all", false, nil)
	ck.NotStrContains(disabled.GetText(), "published user body")
	ck.NotEq("demo", disabled.GetProject())
	_, err = s.RenderMemory(human, connect.NewRequest(&pb.RenderMemoryRequest{IncludePending: true}))
	ck.Eq(connect.CodeUnavailable, connect.CodeOf(err))
	body, _ := f.ctrl.relaunchMemory(id, &artifact, f.owner, true)
	ck.Eq(artifact.Body, body)
	ck.StrContains(body, "published user body")
	var warnings []string
	body, _ = f.ctrl.relaunchMemory(id, &artifact, other, true, &warnings)
	ck.Eq("", body)
	ck.Eq(1, len(warnings))
	f.ctrl.disableMemoryAutoload = false
	// Simulate the guard lane's three committed database transitions: reject
	// leaves the live body untouched, approval publishes new bytes, removal
	// stamps a tombstone. This lane has no write adapter on its branch.
	_, err = f.pool.Exec(ctx, `UPDATE conversations.memory SET pending_body=NULL,pending_at=NULL,pending_by_kind=NULL,
 body=CASE WHEN path='user.auto-load.new' THEN 'prospective user body' ELSE body END,
 deleted_at=CASE WHEN path='user.auto-load.delete' THEN now() ELSE deleted_at END
 WHERE owner_user_id=$1 AND pending_body IS NOT NULL`, f.owner)
	ck.NoError(err)
	settled := render(f.owner, "all", true, nil)
	ck.Empty(settled.GetPending())
	ck.StrContains(settled.GetText(), "prospective user body")
	ck.StrContains(settled.GetText(), "published project body")
	ck.NotStrContains(settled.GetText(), "prospective project body")
	ck.NotStrContains(settled.GetText(), "published until removed")
}
