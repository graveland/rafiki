// SPDX-License-Identifier: Apache-2.0

package connectapi

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/multigres/testkit/assert"
	"google.golang.org/protobuf/proto"

	pb "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/gen/rafiki/v1/rafikiv1connect"
	"go.graveland.dev/rafiki/pkg/recall"
	"go.graveland.dev/rafiki/pkg/server"
)

const lifecycleFixtureID = "019cfd00-1234-7123-8123-123456789abc"
const lifecycleGeneration = int64(1<<53 + 27)

type lifecycleWireReview struct{ owner string }

func (f *lifecycleWireReview) authorize(ctx context.Context) error {
	a := recall.ActorFromContext(ctx)
	if !a.NamedHuman() || a.OwnerUserID != f.owner {
		return recall.ErrNotFound
	}
	return nil
}
func (f *lifecycleWireReview) ListPendingMemories(ctx context.Context, p recall.LifecyclePage) (recall.PendingMemoryPage, error) {
	if err := f.authorize(ctx); err != nil {
		return recall.PendingMemoryPage{}, err
	}
	return recall.PendingMemoryPage{Pending: []recall.PendingMemory{{ID: lifecycleFixtureID, MemoryKey: recall.MemoryKey{Path: "user.auto-load", Name: "test"}, LiveBody: "é\r\n", ReviewGeneration: lifecycleGeneration, Proposer: recall.Actor{Kind: recall.ActorChildAgent, ChildID: "c-example", ConversationID: lifecycleFixtureID}, PendingAt: time.Unix(500, 123)}}, NextPageToken: fmt.Sprintf("%s:%d", p.PageToken, p.Limit)}, nil
}
func (f *lifecycleWireReview) ApproveMemory(ctx context.Context, p recall.ReviewProof) (recall.ReviewResult, error) {
	if err := f.authorize(ctx); err != nil {
		return recall.ReviewResult{}, err
	}
	if p.ID != lifecycleFixtureID || p.ExpectReviewGeneration != lifecycleGeneration || p.ExpectPendingSHA256 != recall.MemorySHA256("") || p.ExpectLiveSHA256 != recall.MemorySHA256("é\r\n") {
		return recall.ReviewResult{}, fmt.Errorf("private backend text: %w", recall.ErrStaleReview)
	}
	return recall.ReviewResult{BatchID: lifecycleFixtureID}, nil
}
func (f *lifecycleWireReview) RejectMemory(ctx context.Context, p recall.ReviewProof) (recall.ReviewResult, error) {
	if _, err := f.ApproveMemory(ctx, p); err != nil {
		return recall.ReviewResult{}, err
	}
	return recall.ReviewResult{Memory: &recall.Memory{ID: p.ID, Body: "é\r\n"}}, nil
}
func (f *lifecycleWireReview) PutProjectIdentity(ctx context.Context, v recall.ProjectIdentity) (recall.Memory, error) {
	if err := f.authorize(ctx); err != nil {
		return recall.Memory{}, err
	}
	if v.Slug != "demo" || v.Dirs == nil || v.Remotes == nil || len(v.Dirs)+len(v.Remotes) != 0 {
		return recall.Memory{}, recall.ErrInvalidProjectIdentity
	}
	return recall.Memory{ID: lifecycleFixtureID}, nil
}

type lifecycleWireDestructive struct{ lifecycleWireReview }

func (f *lifecycleWireDestructive) ListMemoryTrash(ctx context.Context, q recall.MemoryTrashQuery) (recall.MemoryTrashPage, error) {
	if err := f.authorize(ctx); err != nil {
		return recall.MemoryTrashPage{}, err
	}
	return recall.MemoryTrashPage{Entries: []recall.MemoryTrashEntry{{ID: lifecycleFixtureID, BatchID: q.BatchID, DeletedAt: time.Unix(600, 456), DeletedBy: recall.Actor{Kind: recall.ActorHuman, OwnerUserID: f.owner}}}}, nil
}
func (f *lifecycleWireDestructive) RestoreMemory(ctx context.Context, spec recall.RestoreMemorySpec) (recall.LifecycleResult, error) {
	if err := f.authorize(ctx); err != nil {
		return recall.LifecycleResult{}, err
	}
	if spec.RestoreAs == nil {
		return recall.LifecycleResult{Conflicts: []recall.MemoryConflict{{Kind: recall.ConflictOccupied, ID: lifecycleFixtureID, MemoryKey: recall.MemoryKey{Path: "ordinary", Name: "taken"}}}}, nil
	}
	return recall.LifecycleResult{Memories: 1, BatchID: spec.BatchID}, nil
}
func (f *lifecycleWireDestructive) MoveMemoryTree(ctx context.Context, spec recall.MoveMemoryTreeSpec) (recall.LifecycleResult, error) {
	if err := f.authorize(ctx); err != nil {
		return recall.LifecycleResult{}, err
	}
	if spec.ExpectCount == nil || *spec.ExpectCount != 0 || spec.InverseBatchID != lifecycleFixtureID || !spec.LiftCaps {
		return recall.LifecycleResult{}, recall.ErrExpectedCount
	}
	return recall.LifecycleResult{Memories: 2, Tasks: 1, BatchID: spec.InverseBatchID, Warnings: []string{"old slug in use"}}, nil
}
func (f *lifecycleWireDestructive) DeleteMemoryTree(ctx context.Context, _ string, _ *int32, lift bool) (recall.LifecycleResult, error) {
	return f.DeleteMemories(ctx, nil, lift)
}
func (f *lifecycleWireDestructive) DeleteMemories(ctx context.Context, _ []string, lift bool) (recall.LifecycleResult, error) {
	if err := f.authorize(ctx); err != nil {
		return recall.LifecycleResult{}, err
	}
	if !lift {
		return recall.LifecycleResult{}, recall.ErrLifecycleConflict
	}
	return recall.LifecycleResult{Memories: 3, BatchID: lifecycleFixtureID}, nil
}

func TestMemoryLifecycleWire(t *testing.T) {
	a := assert.NewAborting(t)
	s := new(Server)
	ctx := t.Context()
	named := &server.Identity{Via: server.ProvenanceUser, UserID: "named"}
	clientFor := func(id *server.Identity) rafikiv1connect.ControlClient {
		_, h := rafikiv1connect.NewControlHandler(s)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			// Deliberately bypass the daemon policy interceptor; test the strict handler.
			forged := recall.WithActor(r.Context(), recall.Actor{Kind: recall.ActorHuman, OwnerUserID: "named"})
			h.ServeHTTP(w, r.WithContext(server.WithIdentity(forged, id)))
		}))
		t.Cleanup(srv.Close)
		return rafikiv1connect.NewControlClient(srv.Client(), srv.URL, connect.WithProtoJSON())
	}
	c := clientFor(named)
	batch := lifecycleFixtureID
	list := &pb.ListPendingMemoriesRequest{PageToken: "cursor"}
	trash := &pb.ListMemoryTrashRequest{BatchId: &batch}
	s.SetMemoryReviewHandler((*lifecycleWireReview)(nil))
	s.SetMemoryLifecycleHandler((*lifecycleWireDestructive)(nil))
	_, err := c.ListPendingMemories(ctx, connect.NewRequest(list))
	a.Eq(connect.CodeUnavailable, connect.CodeOf(err))
	_, err = c.ApproveMemory(ctx, connect.NewRequest(&pb.ApproveMemoryRequest{}))
	a.Eq(connect.CodeUnavailable, connect.CodeOf(err))
	s.SetMemoryReviewHandler(&lifecycleWireReview{owner: "named"})
	s.SetMemoryReviewHandler(nil)
	_, err = c.ListMemoryTrash(ctx, connect.NewRequest(trash))
	a.Eq(connect.CodeUnavailable, connect.CodeOf(err))
	s.SetMemoryLifecycleHandler(&lifecycleWireDestructive{lifecycleWireReview{owner: "named"}})
	s.SetMemoryLifecycleHandler((*lifecycleWireDestructive)(nil))
	for _, id := range []*server.Identity{nil, {Via: server.ProvenanceUser, IsAdmin: true}, {Via: server.ProvenanceChildToken, UserID: "named", IsAdmin: true}, {Via: server.ProvenanceChildAttributed, UserID: "named"}, {Via: server.ProvenanceUnknown, UserID: "named"}, {Via: server.ProvenanceNotify, UserID: "named"}} {
		denied := clientFor(id)
		_, err = denied.ListPendingMemories(ctx, connect.NewRequest(list))
		a.Eq(connect.CodePermissionDenied, connect.CodeOf(err))
		_, err = denied.ApproveMemory(ctx, connect.NewRequest(&pb.ApproveMemoryRequest{}))
		a.Eq(connect.CodePermissionDenied, connect.CodeOf(err))
		_, err = denied.RejectMemory(ctx, connect.NewRequest(&pb.RejectMemoryRequest{}))
		a.Eq(connect.CodePermissionDenied, connect.CodeOf(err))
		_, err = denied.PutProjectIdentity(ctx, connect.NewRequest(&pb.PutProjectIdentityRequest{}))
		a.Eq(connect.CodePermissionDenied, connect.CodeOf(err))
		_, err = denied.ListMemoryTrash(ctx, connect.NewRequest(trash))
		a.Eq(connect.CodePermissionDenied, connect.CodeOf(err))
		_, err = denied.RestoreMemory(ctx, connect.NewRequest(&pb.RestoreMemoryRequest{}))
		a.Eq(connect.CodePermissionDenied, connect.CodeOf(err))
		_, err = denied.MoveMemoryTree(ctx, connect.NewRequest(&pb.MoveMemoryTreeRequest{}))
		a.Eq(connect.CodePermissionDenied, connect.CodeOf(err))
		_, err = denied.RenderMemory(ctx, connect.NewRequest(&pb.RenderMemoryRequest{IncludePending: true}))
		a.Eq(connect.CodePermissionDenied, connect.CodeOf(err))
		_, err = denied.DeleteMemories(ctx, connect.NewRequest(&pb.DeleteMemoriesRequest{LiftCaps: proto.Bool(true)}))
		a.Eq(connect.CodePermissionDenied, connect.CodeOf(err))
		_, err = denied.DeleteMemoryTree(ctx, connect.NewRequest(&pb.DeleteMemoryTreeRequest{LiftCaps: proto.Bool(true)}))
		a.Eq(connect.CodePermissionDenied, connect.CodeOf(err))
	}
	foreign := clientFor(&server.Identity{Via: server.ProvenanceUser, UserID: "foreign", IsAdmin: true})
	_, err = foreign.ListPendingMemories(ctx, connect.NewRequest(list))
	a.Eq(connect.CodeNotFound, connect.CodeOf(err))
	_, err = foreign.ListMemoryTrash(ctx, connect.NewRequest(trash))
	a.Eq(connect.CodeNotFound, connect.CodeOf(err))
	page, err := c.ListPendingMemories(ctx, connect.NewRequest(list))
	a.NoError(err)
	a.Eq("cursor:50", page.Msg.NextPageToken)
	r := page.Msg.Pending[0]
	a.True(r.PendingDelete)
	a.Eq(lifecycleGeneration, r.ReviewGeneration)
	a.Eq(recall.MemorySHA256("é\r\n"), r.LiveSha256)
	a.Eq(int32(123), r.PendingAt.Nanos)
	ap := &pb.ApproveMemoryRequest{Id: r.Id, ExpectReviewGeneration: r.ReviewGeneration, ExpectLiveSha256: r.LiveSha256, ExpectPendingSha256: r.PendingSha256}
	approved, err := c.ApproveMemory(ctx, connect.NewRequest(ap))
	a.NoError(err)
	a.Eq(batch, approved.Msg.BatchId)
	a.True(approved.Msg.Memory == nil)
	rejected, err := c.RejectMemory(ctx, connect.NewRequest(&pb.RejectMemoryRequest{Id: r.Id, ExpectReviewGeneration: r.ReviewGeneration, ExpectLiveSha256: r.LiveSha256, ExpectPendingSha256: r.PendingSha256}))
	a.NoError(err)
	a.Eq("é\r\n", rejected.Msg.Memory.Body)
	ap.ExpectReviewGeneration++
	_, err = c.ApproveMemory(ctx, connect.NewRequest(ap))
	a.Eq(connect.CodeFailedPrecondition, connect.CodeOf(err))
	a.False(strings.Contains(err.Error(), "private backend text"))
	ap.ExpectPendingSha256 = strings.ToUpper(r.PendingSha256)
	_, err = c.ApproveMemory(ctx, connect.NewRequest(ap))
	a.Eq(connect.CodeInvalidArgument, connect.CodeOf(err))
	_, err = c.ListPendingMemories(ctx, connect.NewRequest(&pb.ListPendingMemoriesRequest{Limit: 51}))
	a.Eq(connect.CodeInvalidArgument, connect.CodeOf(err))
	_, err = c.PutProjectIdentity(ctx, connect.NewRequest(&pb.PutProjectIdentityRequest{Slug: "demo"}))
	a.NoError(err)
	tr, err := c.ListMemoryTrash(ctx, connect.NewRequest(trash))
	a.NoError(err)
	a.Eq(batch, tr.Msg.Entries[0].BatchId)
	a.Eq(int32(456), tr.Msg.Entries[0].DeletedAt.Nanos)
	restore := &pb.RestoreMemoryRequest{Target: &pb.RestoreMemoryRequest_BatchId{BatchId: batch}, RestoreAsPath: proto.String("ordinary"), RestoreAsName: proto.String("renamed")}
	_, err = c.RestoreMemory(ctx, connect.NewRequest(restore))
	a.Eq(connect.CodeInvalidArgument, connect.CodeOf(err))
	restore.SelectedIds = []string{r.Id}
	restored, err := c.RestoreMemory(ctx, connect.NewRequest(restore))
	a.NoError(err)
	a.Eq(int64(1), restored.Msg.Restored)
	restore.RestoreAsName = nil
	restore.RestoreAsPath = nil
	restored, err = c.RestoreMemory(ctx, connect.NewRequest(restore))
	a.NoError(err)
	a.Eq(int64(0), restored.Msg.Restored)
	a.Eq(pb.MemoryConflictKind_MEMORY_CONFLICT_KIND_OCCUPIED, restored.Msg.Conflicts[0].Kind)
	moved, err := c.MoveMemoryTree(ctx, connect.NewRequest(&pb.MoveMemoryTreeRequest{InverseBatchId: batch, ExpectCount: proto.Int64(0), LiftCaps: proto.Bool(true)}))
	a.NoError(err)
	a.Eq(int64(1), moved.Msg.MovedTasks)
	a.Eq(batch, moved.Msg.BatchId)
	del, err := c.DeleteMemories(ctx, connect.NewRequest(&pb.DeleteMemoriesRequest{LiftCaps: proto.Bool(true)}))
	a.NoError(err)
	a.Eq(batch, del.Msg.BatchId)
	td, err := c.DeleteMemoryTree(ctx, connect.NewRequest(&pb.DeleteMemoryTreeRequest{LiftCaps: proto.Bool(true), ExpectCount: proto.Int32(0)}))
	a.NoError(err)
	a.Eq(batch, td.Msg.BatchId)
}
