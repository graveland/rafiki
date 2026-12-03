// SPDX-License-Identifier: Apache-2.0

package connectapi

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/multigres/testkit/assert"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/protobuf/proto"

	pb "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/gen/rafiki/v1/rafikiv1connect"
	"go.graveland.dev/rafiki/pkg/recall"
	"go.graveland.dev/rafiki/pkg/rpcreason"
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
	return recall.PendingMemoryPage{Pending: []recall.PendingMemory{{ID: lifecycleFixtureID, MemoryKey: recall.MemoryKey{Path: "user.auto-load.test"}, LiveBody: "é\r\n", ReviewGeneration: lifecycleGeneration, Proposer: recall.Actor{Kind: recall.ActorChildAgent, ChildID: "c-example", ConversationID: lifecycleFixtureID}, PendingAt: time.Unix(500, 123)}}, NextPageToken: fmt.Sprintf("%s:%d", p.PageToken, p.Limit)}, nil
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
	if v.Slug != "demo" || v.Dirs == nil || v.Remotes == nil || len(v.Dirs) != 0 || len(v.Remotes) != 0 && !slices.Equal(v.Remotes, []string{"org.example/team/repo"}) {
		return recall.Memory{}, recall.ErrInvalidProjectIdentity
	}
	return recall.Memory{ID: lifecycleFixtureID}, nil
}

type lifecycleWireDestructive struct{ lifecycleWireReview }

func (f *lifecycleWireDestructive) ListMemoryTrash(ctx context.Context, q recall.MemoryTrashQuery) (recall.MemoryTrashPage, error) {
	if err := f.authorize(ctx); err != nil {
		return recall.MemoryTrashPage{}, err
	}
	return recall.MemoryTrashPage{Entries: []recall.MemoryTrashEntry{{ID: lifecycleFixtureID, BatchID: q.BatchID, MoveTombstone: true, DeletedAt: time.Unix(600, 456), DeletedBy: recall.Actor{Kind: recall.ActorHuman, OwnerUserID: f.owner}}}}, nil
}
func (f *lifecycleWireDestructive) RestoreMemory(ctx context.Context, spec recall.RestoreMemorySpec) (recall.LifecycleResult, error) {
	if err := f.authorize(ctx); err != nil {
		return recall.LifecycleResult{}, err
	}
	if spec.RestoreAs == nil {
		return recall.LifecycleResult{Conflicts: []recall.MemoryConflict{{Kind: recall.ConflictOccupied, ID: lifecycleFixtureID, MemoryKey: recall.MemoryKey{Path: "ordinary.taken"}}}}, nil
	}
	if spec.RestoreAs.Path != "ordinary.renamed" {
		return recall.LifecycleResult{}, recall.ErrInvalidPath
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

// Test adapter deliberately rejects a premature actor binding, then replaces the
// injected marker from verified ingress. The fixture has one known child/owner;
// the production adapter must do that verification via the real lineage.
var untrustedDeleteActor = recall.Actor{Kind: recall.ActorSystem, OwnerUserID: "impostor"}

func (f *lifecycleWireDestructive) DeleteMemoryTree(ctx context.Context, path string, _ *int32, lift bool) (recall.LifecycleResult, error) {
	if path == "count-mismatch" {
		actual := int64(math.MaxInt32) + 1
		return recall.LifecycleResult{ActualCount: &actual}, nil
	}
	return f.DeleteMemories(ctx, []string{path}, lift)
}
func (f *lifecycleWireDestructive) DeleteMemories(ctx context.Context, ids []string, lift bool) (recall.LifecycleResult, error) {
	if recall.ActorFromContext(ctx) != untrustedDeleteActor {
		return recall.LifecycleResult{}, fmt.Errorf("handler changed the actor before delete adapter")
	}
	id := server.IdentityFromContext(ctx)
	if id == nil || id.UserID != f.owner {
		return recall.LifecycleResult{}, recall.ErrNotFound
	}
	switch {
	case id.IsUserCredential():
		ctx = recall.WithActor(ctx, recall.Actor{Kind: recall.ActorHuman, OwnerUserID: id.UserID})
	case id.Via == server.ProvenanceChildToken && id.ChildID == "c-verified" && !lift:
		ctx = recall.WithActor(ctx, recall.Actor{Kind: recall.ActorChildAgent, OwnerUserID: id.UserID, ChildID: id.ChildID})
	default:
		return recall.LifecycleResult{}, recall.ErrNotFound
	}
	actor := recall.ActorFromContext(ctx)
	if actor.Kind == recall.ActorChildAgent && actor.OwnerUserID == f.owner && actor.ChildID == "c-verified" {
		return recall.LifecycleResult{Memories: 1, BatchID: lifecycleFixtureID}, nil
	}
	if err := f.authorize(ctx); err != nil {
		return recall.LifecycleResult{}, err
	}
	if slices.Contains(ids, "overflow") {
		return recall.LifecycleResult{Memories: math.MaxInt32 + 1}, nil
	}
	if slices.Contains(ids, "max-count") {
		return recall.LifecycleResult{Memories: math.MaxInt32}, nil
	}
	if slices.Contains(ids, "backend-overflow") {
		return recall.LifecycleResult{}, recall.ErrDeleteCountOutOfRange
	}
	if lift {
		return recall.LifecycleResult{Memories: 3, BatchID: lifecycleFixtureID}, nil
	}
	return recall.LifecycleResult{Memories: 2, BatchID: lifecycleFixtureID}, nil
}

type legacyDeleteCountFixture struct{ RecallManager }

func (legacyDeleteCountFixture) DeleteMemories(context.Context, []string) (int, error) {
	return -1, nil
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
			forged := recall.WithActor(r.Context(), untrustedDeleteActor)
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
	_, err = c.PutProjectIdentity(ctx, connect.NewRequest(&pb.PutProjectIdentityRequest{Slug: "demo", Remotes: []string{"git@host.example:ORG.Example/Team/Repo.git", "org.example/team/repo"}}))
	a.NoError(err)
	tr, err := c.ListMemoryTrash(ctx, connect.NewRequest(trash))
	a.NoError(err)
	a.Eq(batch, tr.Msg.Entries[0].BatchId)
	a.Eq(int32(456), tr.Msg.Entries[0].DeletedAt.Nanos)
	a.True(tr.Msg.Entries[0].MoveTombstone)
	restore := &pb.RestoreMemoryRequest{Target: &pb.RestoreMemoryRequest_BatchId{BatchId: batch}, RestoreAsPath: proto.String("ordinary.renamed")}
	_, err = c.RestoreMemory(ctx, connect.NewRequest(restore))
	a.Eq(connect.CodeInvalidArgument, connect.CodeOf(err))
	restore.SelectedIds = []string{r.Id}
	restored, err := c.RestoreMemory(ctx, connect.NewRequest(restore))
	a.NoError(err)
	a.Eq(int64(1), restored.Msg.Restored)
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
	child := clientFor(&server.Identity{Via: server.ProvenanceChildToken, UserID: "named", ChildID: "c-verified", IsAdmin: true})
	ordinary, err := child.DeleteMemories(ctx, connect.NewRequest(&pb.DeleteMemoriesRequest{LiftCaps: proto.Bool(false)}))
	a.NoError(err)
	a.Eq(int32(1), ordinary.Msg.Deleted)
	ordinary, err = c.DeleteMemories(ctx, connect.NewRequest(&pb.DeleteMemoriesRequest{}))
	a.NoError(err)
	a.Eq(int32(2), ordinary.Msg.Deleted)
	ordinaryTree, err := c.DeleteMemoryTree(ctx, connect.NewRequest(&pb.DeleteMemoryTreeRequest{ExpectCount: proto.Int32(2)}))
	a.NoError(err)
	a.Eq(int32(2), ordinaryTree.Msg.Deleted)
	_, err = c.DeleteMemories(ctx, connect.NewRequest(&pb.DeleteMemoriesRequest{Ids: []string{"overflow"}}))
	a.Eq(connect.CodeOutOfRange, connect.CodeOf(err))
	_, err = c.DeleteMemories(ctx, connect.NewRequest(&pb.DeleteMemoriesRequest{Ids: []string{"backend-overflow"}}))
	a.Eq(connect.CodeOutOfRange, connect.CodeOf(err))
	ordinaryTree, err = c.DeleteMemoryTree(ctx, connect.NewRequest(&pb.DeleteMemoryTreeRequest{Path: "max-count", ExpectCount: proto.Int32(math.MaxInt32)}))
	a.NoError(err)
	a.Eq(int32(math.MaxInt32), ordinaryTree.Msg.Deleted)
	_, err = c.DeleteMemoryTree(ctx, connect.NewRequest(&pb.DeleteMemoryTreeRequest{Path: "overflow", ExpectCount: proto.Int32(math.MaxInt32)}))
	a.Eq(connect.CodeOutOfRange, connect.CodeOf(err))
	ordinaryTree, err = c.DeleteMemoryTree(ctx, connect.NewRequest(&pb.DeleteMemoryTreeRequest{Path: "count-mismatch", ExpectCount: proto.Int32(math.MaxInt32)}))
	a.NoError(err)
	a.Eq(int32(0), ordinaryTree.Msg.Deleted)
	a.Eq(int64(math.MaxInt32)+1, ordinaryTree.Msg.GetActualCount())
	legacy := new(Server)
	legacy.SetRecallManager(legacyDeleteCountFixture{})
	_, err = legacy.DeleteMemories(ctx, connect.NewRequest(&pb.DeleteMemoriesRequest{}))
	a.Eq(connect.CodeOutOfRange, connect.CodeOf(err))

}

type memoryRefusalWireFixture struct {
	MemoryReviewHandler
	MemoryLifecycleHandler
}

const privateMemoryRefusalText = "private backend text: unpublished proposal"

func (memoryRefusalWireFixture) ApproveMemory(context.Context, recall.ReviewProof) (recall.ReviewResult, error) {
	return recall.ReviewResult{}, fmt.Errorf("%s: %w", privateMemoryRefusalText, recall.ErrStaleReview)
}

func (memoryRefusalWireFixture) RejectMemory(context.Context, recall.ReviewProof) (recall.ReviewResult, error) {
	return recall.ReviewResult{}, fmt.Errorf("%s: %w", privateMemoryRefusalText, recall.ErrStaleReview)
}

func (memoryRefusalWireFixture) RestoreMemory(context.Context, recall.RestoreMemorySpec) (recall.LifecycleResult, error) {
	return recall.LifecycleResult{}, fmt.Errorf("%s: %w", privateMemoryRefusalText, recall.ErrLifecycleConflict)
}

func (memoryRefusalWireFixture) MoveMemoryTree(context.Context, recall.MoveMemoryTreeSpec) (recall.LifecycleResult, error) {
	return recall.LifecycleResult{}, fmt.Errorf("%s: %w", privateMemoryRefusalText, recall.ErrPendingLocked)
}

func TestMemoryLifecycleWireStructuredRefusals(t *testing.T) {
	s := new(Server)
	s.SetMemoryReviewHandler(memoryRefusalWireFixture{})
	s.SetMemoryLifecycleHandler(memoryRefusalWireFixture{})
	s.SetRecallManager(&fakeRecall{putErr: fmt.Errorf("%s: %w", privateMemoryRefusalText, recall.ErrPendingLocked)})
	_, h := rafikiv1connect.NewControlHandler(s)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := &server.Identity{Via: server.ProvenanceUser, UserID: "named"}
		h.ServeHTTP(w, r.WithContext(server.WithIdentity(r.Context(), id)))
	}))
	t.Cleanup(srv.Close)
	c := rafikiv1connect.NewControlClient(srv.Client(), srv.URL, connect.WithProtoJSON())
	ctx := t.Context()
	digest := recall.MemorySHA256("")
	for _, tc := range []struct {
		name, reason, message string
		call                  func() error
	}{
		{"approve", "memory_stale_review", recall.ErrStaleReview.Error(), func() error {
			_, err := c.ApproveMemory(ctx, connect.NewRequest(&pb.ApproveMemoryRequest{
				Id: lifecycleFixtureID, ExpectReviewGeneration: 1, ExpectLiveSha256: digest, ExpectPendingSha256: digest,
			}))
			return err
		}},
		{"reject", "memory_stale_review", recall.ErrStaleReview.Error(), func() error {
			_, err := c.RejectMemory(ctx, connect.NewRequest(&pb.RejectMemoryRequest{
				Id: lifecycleFixtureID, ExpectReviewGeneration: 1, ExpectLiveSha256: digest, ExpectPendingSha256: digest,
			}))
			return err
		}},
		{"restore", "memory_lifecycle_conflict", recall.ErrLifecycleConflict.Error(), func() error {
			_, err := c.RestoreMemory(ctx, connect.NewRequest(&pb.RestoreMemoryRequest{Target: &pb.RestoreMemoryRequest_BatchId{BatchId: lifecycleFixtureID}}))
			return err
		}},
		{"move tree", "memory_pending_locked", recall.ErrPendingLocked.Error(), func() error {
			_, err := c.MoveMemoryTree(ctx, connect.NewRequest(&pb.MoveMemoryTreeRequest{Source: "ordinary.source", Destination: "ordinary.destination", ExpectCount: proto.Int64(0)}))
			return err
		}},
		{"ordinary put", "memory_pending_locked", recall.ErrPendingLocked.Error(), func() error {
			_, err := c.PutMemory(ctx, connect.NewRequest(&pb.PutMemoryRequest{Path: "ordinary.item", Body: "new"}))
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := assert.NewAborting(t)
			err := tc.call()
			var ce *connect.Error
			a.True(errors.As(err, &ce), "want Connect error, got %v", err)
			a.Eq(connect.CodeFailedPrecondition, ce.Code())
			a.Eq(tc.message, ce.Message())
			a.Eq(tc.reason, rpcreason.Reason(err))
			a.Eq(1, len(ce.Details()))
			value, err := ce.Details()[0].Value()
			a.NoError(err)
			info, ok := value.(*errdetails.ErrorInfo)
			a.True(ok, "want google.rpc.ErrorInfo, got %T", value)
			a.Eq("rafiki", info.GetDomain())
			a.Eq(tc.reason, info.GetReason())
			a.Eq(0, len(info.GetMetadata()))
		})
	}
}
