// SPDX-License-Identifier: Apache-2.0

package connectapi

import (
	"context"
	"errors"
	"math"
	"reflect"

	"connectrpc.com/connect"
	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	pb "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/recall"
	"go.graveland.dev/rafiki/pkg/rpcreason"
	"go.graveland.dev/rafiki/pkg/server"
)

// MemoryReviewHandler serves protected review and identity operations. The
// context carries the verified actor; all storage predicates must use its owner.
type MemoryReviewHandler interface {
	ListPendingMemories(context.Context, recall.LifecyclePage) (recall.PendingMemoryPage, error)
	ApproveMemory(context.Context, recall.ReviewProof) (recall.ReviewResult, error)
	RejectMemory(context.Context, recall.ReviewProof) (recall.ReviewResult, error)
	PutProjectIdentity(context.Context, recall.ProjectIdentity) (recall.Memory, error)
}

// MemoryLifecycleHandler serves destructive lifecycle operations separately.
// For DeleteMemoryTree and DeleteMemories the adapter derives and overwrites
// the actor from verified ingress identity/lineage on EVERY call, with and
// without a cap lift. Never trust a recall.Actor already on the context. The
// Connect handler only authorizes the lift flag; it does not mint a delete actor.
// When deleting, prove the exact count fits the legacy signed 32-bit receipt
// before committing; refusal can return recall.ErrDeleteCountOutOfRange. A
// tree expectation mismatch retains the exact nonnegative int64 ActualCount.
type MemoryLifecycleHandler interface {
	ListMemoryTrash(context.Context, recall.MemoryTrashQuery) (recall.MemoryTrashPage, error)
	RestoreMemory(context.Context, recall.RestoreMemorySpec) (recall.LifecycleResult, error)
	MoveMemoryTree(context.Context, recall.MoveMemoryTreeSpec) (recall.LifecycleResult, error)
	DeleteMemoryTree(context.Context, string, *int32, bool) (recall.LifecycleResult, error)
	DeleteMemories(context.Context, []string, bool) (recall.LifecycleResult, error)
}

func (s *Server) SetMemoryReviewHandler(h MemoryReviewHandler) {
	if !nilMemoryHandler(h) {
		s.memoryReview.Store(&h)
	}
}

func (s *Server) SetMemoryLifecycleHandler(h MemoryLifecycleHandler) {
	if !nilMemoryHandler(h) {
		s.memoryLifecycle.Store(&h)
	}
}

func nilMemoryHandler(h any) bool {
	switch v := reflect.ValueOf(h); v.Kind() {
	case reflect.Invalid:
		return true
	case reflect.Chan, reflect.Func, reflect.Map, reflect.Pointer, reflect.Slice:
		return v.IsNil()
	default:
		return false
	}
}

// namedMemoryHuman deliberately ignores admin and UDS trust. A child can carry
// its owner's UserID but that never confers human authority.
func namedMemoryHuman(ctx context.Context) (context.Context, error) {
	id, err := authorizeNamedMemoryHuman(ctx)
	if err != nil {
		return ctx, err
	}
	return recall.WithActor(ctx, recall.Actor{Kind: recall.ActorHuman, OwnerUserID: id.UserID}), nil
}

func authorizeNamedMemoryHuman(ctx context.Context) (*server.Identity, error) {
	id := server.IdentityFromContext(ctx)
	if id == nil || !id.IsUserCredential() || id.UserID == "" {
		return nil, connect.NewError(connect.CodePermissionDenied, errors.New("a named human credential is required for this memory operation"))
	}
	return id, nil
}

func memoryDeleteCount(count int64) (int32, error) {
	if count < 0 || count > math.MaxInt32 {
		return 0, memoryLifecycleError(recall.ErrDeleteCountOutOfRange)
	}
	return int32(count), nil
}

func memoryLifecycleUnavailable() error {
	return connect.NewError(connect.CodeUnavailable, errors.New("memory lifecycle backend not wired"))
}

func memoryLifecycleInvalid(message string) error {
	return connect.NewError(connect.CodeInvalidArgument, errors.New(message))
}

// memoryRefusal returns a canonical, redacted refusal. In particular, do not
// transmit a wrapped store error: it may name another key or include body text.
func memoryRefusal(err error) *connect.Error {
	var safe error
	var reason string
	switch {
	case errors.Is(err, recall.ErrStaleReview):
		safe, reason = recall.ErrStaleReview, protocol.ErrMemoryStaleReview
	case errors.Is(err, recall.ErrPendingLocked):
		safe, reason = recall.ErrPendingLocked, protocol.ErrMemoryPendingLocked
	case errors.Is(err, recall.ErrLifecycleConflict):
		safe, reason = recall.ErrLifecycleConflict, protocol.ErrMemoryLifecycleConflict
	default:
		return nil
	}
	return rpcreason.Attach(connect.NewError(connect.CodeFailedPrecondition, safe), reason)
}

func memoryLifecycleError(err error) error {
	if refusal := memoryRefusal(err); refusal != nil {
		return refusal
	}
	switch {
	case errors.Is(err, recall.ErrDeleteCountOutOfRange):
		return connect.NewError(connect.CodeOutOfRange, recall.ErrDeleteCountOutOfRange)
	case errors.Is(err, recall.ErrInvalidProjectIdentity):
		return connect.NewError(connect.CodeInvalidArgument, recall.ErrInvalidProjectIdentity)
	case errors.Is(err, context.Canceled):
		return connect.NewError(connect.CodeCanceled, context.Canceled)
	case errors.Is(err, context.DeadlineExceeded):
		return connect.NewError(connect.CodeDeadlineExceeded, context.DeadlineExceeded)
	default:
		return recallError(err)
	}
}

func lifecyclePage(limit int32, token string) (recall.LifecyclePage, error) {
	if limit < 0 || limit > recall.MaxMemoryLifecyclePage || len(token) > 4096 {
		return recall.LifecyclePage{}, memoryLifecycleInvalid("invalid memory lifecycle page")
	}
	if limit == 0 {
		limit = recall.MaxMemoryLifecyclePage
	}
	return recall.LifecyclePage{Limit: int(limit), PageToken: token}, nil
}

func (s *Server) ListPendingMemories(ctx context.Context, req *connect.Request[pb.ListPendingMemoriesRequest]) (*connect.Response[pb.ListPendingMemoriesResponse], error) {
	ctx, err := namedMemoryHuman(ctx)
	if err != nil {
		return nil, err
	}
	h := s.memoryReview.Load()
	if h == nil {
		return nil, memoryLifecycleUnavailable()
	}
	page, err := lifecyclePage(req.Msg.GetLimit(), req.Msg.GetPageToken())
	if err != nil {
		return nil, err
	}
	result, err := (*h).ListPendingMemories(ctx, page)
	if err != nil {
		return nil, memoryLifecycleError(err)
	}
	return connect.NewResponse(&pb.ListPendingMemoriesResponse{Pending: pendingMemoryRows(result.Pending), NextPageToken: result.NextPageToken}), nil
}

func pendingMemoryRows(rows []recall.PendingMemory) []*pb.PendingMemory {
	out := make([]*pb.PendingMemory, 0, len(rows))
	for _, r := range rows {
		out = append(out, &pb.PendingMemory{Id: r.ID, Path: r.Path, Name: r.Name, LiveBody: r.LiveBody, PendingBody: r.PendingBody,
			PendingDelete: r.PendingBody == "", ReviewGeneration: r.ReviewGeneration, PendingSha256: recall.MemorySHA256(r.PendingBody), LiveSha256: recall.MemorySHA256(r.LiveBody),
			PendingByKind: memoryActorKind(r.Proposer.Kind), PendingByChild: r.Proposer.ChildID, PendingInConversation: r.Proposer.ConversationID, PendingAt: timestamppb.New(r.PendingAt)})
	}
	return out
}

func memoryActorKind(kind recall.ActorKind) pb.MemoryActorKind {
	switch kind {
	case recall.ActorHuman:
		return pb.MemoryActorKind_MEMORY_ACTOR_KIND_HUMAN
	case recall.ActorTopLevelAgent:
		return pb.MemoryActorKind_MEMORY_ACTOR_KIND_TOP_LEVEL_AGENT
	case recall.ActorChildAgent:
		return pb.MemoryActorKind_MEMORY_ACTOR_KIND_CHILD_AGENT
	case recall.ActorSystem:
		return pb.MemoryActorKind_MEMORY_ACTOR_KIND_SYSTEM
	default:
		return pb.MemoryActorKind_MEMORY_ACTOR_KIND_UNSPECIFIED
	}
}

type memoryReviewRequest interface {
	GetId() string
	GetExpectReviewGeneration() int64
	GetExpectPendingSha256() string
	GetExpectLiveSha256() string
}

func (s *Server) reviewMemory(ctx context.Context, req memoryReviewRequest, approve bool) (recall.ReviewResult, error) {
	ctx, err := namedMemoryHuman(ctx)
	if err != nil {
		return recall.ReviewResult{}, err
	}
	h := s.memoryReview.Load()
	if h == nil {
		return recall.ReviewResult{}, memoryLifecycleUnavailable()
	}
	proof := recall.ReviewProof{ID: req.GetId(), ExpectReviewGeneration: req.GetExpectReviewGeneration(), ExpectPendingSHA256: req.GetExpectPendingSha256(), ExpectLiveSHA256: req.GetExpectLiveSha256()}
	if proof.Validate() != nil || uuid.Validate(proof.ID) != nil {
		return recall.ReviewResult{}, memoryLifecycleInvalid(recall.ErrInvalidReviewProof.Error())
	}
	var result recall.ReviewResult
	if approve {
		result, err = (*h).ApproveMemory(ctx, proof)
	} else {
		result, err = (*h).RejectMemory(ctx, proof)
	}
	if err != nil {
		return recall.ReviewResult{}, memoryLifecycleError(err)
	}
	return result, nil
}

func (s *Server) ApproveMemory(ctx context.Context, req *connect.Request[pb.ApproveMemoryRequest]) (*connect.Response[pb.ApproveMemoryResponse], error) {
	result, err := s.reviewMemory(ctx, req.Msg, true)
	if err != nil {
		return nil, err
	}
	out := &pb.ApproveMemoryResponse{BatchId: result.BatchID}
	if result.Memory != nil {
		out.Memory = memoryRow(*result.Memory)
	}
	return connect.NewResponse(out), nil
}

func (s *Server) RejectMemory(ctx context.Context, req *connect.Request[pb.RejectMemoryRequest]) (*connect.Response[pb.RejectMemoryResponse], error) {
	result, err := s.reviewMemory(ctx, req.Msg, false)
	if err != nil {
		return nil, err
	}
	out := &pb.RejectMemoryResponse{}
	if result.Memory != nil {
		out.Memory = memoryRow(*result.Memory)
	}
	return connect.NewResponse(out), nil
}

func (s *Server) PutProjectIdentity(ctx context.Context, req *connect.Request[pb.PutProjectIdentityRequest]) (*connect.Response[pb.PutProjectIdentityResponse], error) {
	ctx, err := namedMemoryHuman(ctx)
	if err != nil {
		return nil, err
	}
	h := s.memoryReview.Load()
	if h == nil {
		return nil, memoryLifecycleUnavailable()
	}
	value, err := recall.NormalizeProjectIdentity(recall.ProjectIdentity{Slug: req.Msg.GetSlug(), Dirs: req.Msg.GetDirs(), Remotes: req.Msg.GetRemotes()})
	if err != nil {
		return nil, memoryLifecycleError(err)
	}
	result, err := (*h).PutProjectIdentity(ctx, value)
	if err != nil {
		return nil, memoryLifecycleError(err)
	}
	return connect.NewResponse(&pb.PutProjectIdentityResponse{Memory: memoryRow(result)}), nil
}

func (s *Server) ListMemoryTrash(ctx context.Context, req *connect.Request[pb.ListMemoryTrashRequest]) (*connect.Response[pb.ListMemoryTrashResponse], error) {
	ctx, err := namedMemoryHuman(ctx)
	if err != nil {
		return nil, err
	}
	h := s.memoryLifecycle.Load()
	if h == nil {
		return nil, memoryLifecycleUnavailable()
	}
	page, err := lifecyclePage(req.Msg.GetLimit(), req.Msg.GetPageToken())
	if err != nil {
		return nil, err
	}
	batch := req.Msg.GetBatchId()
	if req.Msg.BatchId != nil && uuid.Validate(batch) != nil {
		return nil, memoryLifecycleInvalid("invalid delete batch ID")
	}
	result, err := (*h).ListMemoryTrash(ctx, recall.MemoryTrashQuery{LifecyclePage: page, BatchID: batch})
	if err != nil {
		return nil, memoryLifecycleError(err)
	}
	out := &pb.ListMemoryTrashResponse{NextPageToken: result.NextPageToken}
	for _, r := range result.Entries {
		out.Entries = append(out.Entries, &pb.MemoryTrashEntry{Id: r.ID, Path: r.Path, Name: r.Name, BatchId: r.BatchID, DeletedAt: timestamppb.New(r.DeletedAt), DeletedByKind: memoryActorKind(r.DeletedBy.Kind), DeletedByUser: r.DeletedBy.OwnerUserID, MoveTombstone: r.MoveTombstone})
	}
	return connect.NewResponse(out), nil
}

func (s *Server) RestoreMemory(ctx context.Context, req *connect.Request[pb.RestoreMemoryRequest]) (*connect.Response[pb.RestoreMemoryResponse], error) {
	ctx, err := namedMemoryHuman(ctx)
	if err != nil {
		return nil, err
	}
	h := s.memoryLifecycle.Load()
	if h == nil {
		return nil, memoryLifecycleUnavailable()
	}
	r := req.Msg
	spec := recall.RestoreMemorySpec{ID: r.GetId(), BatchID: r.GetBatchId(), SelectedIDs: r.GetSelectedIds()}
	if (spec.ID == "") == (spec.BatchID == "") || (spec.ID != "" && (uuid.Validate(spec.ID) != nil || len(spec.SelectedIDs) > 0)) ||
		(spec.BatchID != "" && uuid.Validate(spec.BatchID) != nil) {
		return nil, memoryLifecycleInvalid("restore requires one valid memory or batch ID; selection applies only to a batch")
	}
	for _, id := range spec.SelectedIDs {
		if uuid.Validate(id) != nil {
			return nil, memoryLifecycleInvalid("invalid selected memory ID")
		}
	}
	if r.RestoreAsPath != nil || r.RestoreAsName != nil {
		if r.GetRestoreAsPath() == "" || r.GetRestoreAsName() == "" || (spec.ID == "" && len(spec.SelectedIDs) != 1) {
			return nil, memoryLifecycleInvalid("restore-as requires both path and name and one selected memory")
		}
		spec.RestoreAs = &recall.MemoryKey{Path: r.GetRestoreAsPath(), Name: r.GetRestoreAsName()}
	}
	result, err := (*h).RestoreMemory(ctx, spec)
	if err != nil {
		return nil, memoryLifecycleError(err)
	}
	return connect.NewResponse(&pb.RestoreMemoryResponse{Restored: result.Memories, BatchId: result.BatchID, Conflicts: memoryConflicts(result.Conflicts)}), nil
}

func (s *Server) MoveMemoryTree(ctx context.Context, req *connect.Request[pb.MoveMemoryTreeRequest]) (*connect.Response[pb.MoveMemoryTreeResponse], error) {
	// On Control there is no top-level-agent ingress (it is the user MCP face).
	// Child credentials may pass the coarse ownerScoped table but cannot rename.
	ctx, err := namedMemoryHuman(ctx)
	if err != nil {
		return nil, err
	}
	h := s.memoryLifecycle.Load()
	if h == nil {
		return nil, memoryLifecycleUnavailable()
	}
	r := req.Msg
	if (r.GetInverseBatchId() == "" && (r.GetSource() == "" || r.GetDestination() == "")) ||
		(r.GetInverseBatchId() != "" && (r.GetSource() != "" || r.GetDestination() != "" || uuid.Validate(r.GetInverseBatchId()) != nil)) || r.GetExpectCount() < 0 {
		return nil, memoryLifecycleInvalid("provide source and destination or one valid inverse batch ID, and a nonnegative expected count if set")
	}
	result, err := (*h).MoveMemoryTree(ctx, recall.MoveMemoryTreeSpec{Source: r.GetSource(), Destination: r.GetDestination(), InverseBatchID: r.GetInverseBatchId(), ExpectCount: r.ExpectCount, LiftCaps: r.GetLiftCaps()})
	if err != nil {
		return nil, memoryLifecycleError(err)
	}
	return connect.NewResponse(&pb.MoveMemoryTreeResponse{MovedMemories: result.Memories, MovedTasks: result.Tasks, BatchId: result.BatchID, ActualCount: result.ActualCount, Conflicts: memoryConflicts(result.Conflicts), Warnings: result.Warnings}), nil
}

func memoryConflicts(conflicts []recall.MemoryConflict) []*pb.MemoryConflict {
	out := make([]*pb.MemoryConflict, 0, len(conflicts))
	for _, c := range conflicts {
		out = append(out, &pb.MemoryConflict{Kind: memoryConflictKind(c.Kind), Id: c.ID, Path: c.Path, Name: c.Name})
	}
	return out
}

func memoryConflictKind(kind recall.MemoryConflictKind) pb.MemoryConflictKind {
	switch kind {
	case recall.ConflictOccupied:
		return pb.MemoryConflictKind_MEMORY_CONFLICT_KIND_OCCUPIED
	case recall.ConflictPending:
		return pb.MemoryConflictKind_MEMORY_CONFLICT_KIND_PENDING
	case recall.ConflictDiverged:
		return pb.MemoryConflictKind_MEMORY_CONFLICT_KIND_DIVERGED
	case recall.ConflictIneligible:
		return pb.MemoryConflictKind_MEMORY_CONFLICT_KIND_INELIGIBLE
	case recall.ConflictCap:
		return pb.MemoryConflictKind_MEMORY_CONFLICT_KIND_CAP
	default:
		return pb.MemoryConflictKind_MEMORY_CONFLICT_KIND_UNSPECIFIED
	}
}
