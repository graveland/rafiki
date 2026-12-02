// SPDX-License-Identifier: Apache-2.0

package recall

import (
	"context"
	"errors"
)

var ErrProtectedMemory = errors.New("recall: actor not permitted for protected memory operation")
var ErrInvalidInstruction = errors.New("recall: instructions require non-empty text, no expiry and no agent metadata changes")

// IsInstructionProposal identifies the success disposition for an agent's
// single-key delete, whose Store signature cannot carry a receipt.
func IsInstructionProposal(ctx context.Context, path, name string) bool {
	a := ActorFromContext(ctx)
	return (a.Kind == ActorTopLevelAgent || a.Kind == ActorChildAgent) && ClassifyKey(path, name) == KeyInstruction
}

// MemoryReviewStore is the optional review/identity persistence capability.
type MemoryReviewStore interface {
	ListPendingMemories(context.Context, LifecyclePage) (PendingMemoryPage, error)
	ApproveMemory(context.Context, ReviewProof) (ReviewResult, error)
	RejectMemory(context.Context, ReviewProof) (ReviewResult, error)
	PutProjectIdentity(context.Context, ProjectIdentity) (Memory, error)
}
