// SPDX-License-Identifier: Apache-2.0

package recall

import (
	"context"
	"errors"
)

var ErrProtectedMemory = errors.New("recall: actor not permitted for protected memory operation")
var ErrInvalidInstruction = errors.New("recall: instructions require non-empty text, no expiry and no agent metadata changes")

// WriteReviewDisposition reports the outcome of this write receipt, not the
// memory's current state. Read results have ReviewNone even for pending keys.
func (m Memory) WriteReviewDisposition() ReviewDisposition { return m.ReviewDisposition }

// MemoryDeleteReviewer is the optional receipt capability for single-key delete.
// A nil error with ReviewPending means the deletion was proposed, not applied.
type MemoryDeleteReviewer interface {
	DeleteMemoryWithReview(ctx context.Context, owner, path, name string) (ReviewDisposition, error)
}

// MemoryReviewStore is the optional review/identity persistence capability.
type MemoryReviewStore interface {
	ListPendingMemories(context.Context, LifecyclePage) (PendingMemoryPage, error)
	ApproveMemory(context.Context, ReviewProof) (ReviewResult, error)
	RejectMemory(context.Context, ReviewProof) (ReviewResult, error)
	PutProjectIdentity(context.Context, ProjectIdentity) (Memory, error)
}
