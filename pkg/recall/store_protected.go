// SPDX-License-Identifier: Apache-2.0

package recall

import (
	"context"
	"errors"
)

var ErrProtectedMemory = errors.New("recall: actor not permitted for protected memory operation")
var ErrInvalidInstruction = errors.New("recall: instructions require non-empty text, no expiry and no agent metadata changes")

// ProposalDisposition reports the outcome of this write receipt, not the
// memory's current state. Read results have ReviewNone even for pending keys.
func (m *Memory) ProposalDisposition() ReviewDisposition {
	if m == nil {
		return ReviewNone
	}
	return m.ReviewDisposition
}

// MemoryReviewStore is the optional review/identity persistence capability.
type MemoryReviewStore interface {
	ListPendingMemories(context.Context, LifecyclePage) (PendingMemoryPage, error)
	ApproveMemory(context.Context, ReviewProof) (ReviewResult, error)
	RejectMemory(context.Context, ReviewProof) (ReviewResult, error)
	PutProjectIdentity(context.Context, ProjectIdentity) (Memory, error)
}
