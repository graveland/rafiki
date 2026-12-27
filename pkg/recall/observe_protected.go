// SPDX-License-Identifier: Apache-2.0

package recall

import (
	"context"
	"errors"
	"time"
)

var _ MemoryReviewStore = (*observingStore)(nil)

func (s *observingStore) reviewStore() (MemoryReviewStore, error) {
	backend, ok := s.Store.(MemoryReviewStore)
	if !ok {
		return nil, ErrProtectedMemory
	}
	return backend, nil
}

func (s *observingStore) ListPendingMemories(ctx context.Context, page LifecyclePage) (PendingMemoryPage, error) {
	b, err := s.reviewStore()
	if err != nil {
		return PendingMemoryPage{}, err
	}
	return b.ListPendingMemories(ctx, page)
}

func (s *observingStore) ApproveMemory(ctx context.Context, p ReviewProof) (ReviewResult, error) {
	b, err := s.reviewStore()
	if err != nil {
		return ReviewResult{}, err
	}
	a := ActorFromContext(ctx)
	var prev Memory
	// Only deletion needs a before-image for its event. Its live key cannot
	// move while proposed, and a stale decision never emits a notice.
	if a.NamedHuman() && p.ExpectPendingSHA256 == MemorySHA256("") {
		prev, err = s.InspectMemoryByID(ctx, a.OwnerUserID, p.ID)
		if err != nil && !errors.Is(err, ErrNotFound) {
			return ReviewResult{}, err
		}
	}
	result, err := b.ApproveMemory(ctx, p)
	if err == nil {
		if result.Memory != nil {
			_, _ = s.write(a.OwnerUserID, "put", Writer{}, *result.Memory, nil)
		} else if prev.ID != "" {
			s.report(a.OwnerUserID, prev.Path, "delete", "", "", time.Now())
		}
		s.reportProposal(a.OwnerUserID, result.Path, "")
	}
	return result, err
}

func (s *observingStore) RejectMemory(ctx context.Context, p ReviewProof) (ReviewResult, error) {
	b, err := s.reviewStore()
	if err != nil {
		return ReviewResult{}, err
	}
	// Reject never changes live content, including when removing a placeholder.
	result, err := b.RejectMemory(ctx, p)
	if err == nil {
		s.reportProposal(ActorFromContext(ctx).OwnerUserID, result.Path, "")
	}
	return result, err
}

func (s *observingStore) PutProjectIdentity(ctx context.Context, id ProjectIdentity) (Memory, error) {
	b, err := s.reviewStore()
	if err != nil {
		return Memory{}, err
	}
	out, err := b.PutProjectIdentity(ctx, id)
	return s.write(ActorFromContext(ctx).OwnerUserID, "put", Writer{}, out, err)
}
