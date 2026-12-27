// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/server"
)

// closedChildStore reads the row a closed child leaves behind. Declared at the
// consumer because childstore.ChildStore covers live children only.
type closedChildStore interface {
	Closed(ctx context.Context, childID string) (childstore.ChildRecord, bool, error)
}

// GetClosedChild satisfies connectapi.ChildLister. The in-memory child store
// forgets a child when it is closed, so this reads its row, and so does the
// authority check: a user reads its own children, a child those of its owner.
func (c *Controller) GetClosedChild(ctx context.Context, childID string) (protocol.ChildSummary, bool, error) {
	st, ok := c.children.(closedChildStore)
	if !ok {
		return protocol.ChildSummary{}, false, nil
	}
	rec, ok, err := st.Closed(ctx, childID)
	if err != nil || !ok || !mayReadClosed(ctx, rec.OwnerUserID) {
		return protocol.ChildSummary{}, false, err
	}
	snap := childstore.SessionFromRecord(rec).Snapshot()
	// A crash can leave the row with the status it had while it ran.
	snap.Status = protocol.StatusExited
	sum := snapshotToSummary(snap, c.ContextWindow, func(string) (protocol.DisplayState, protocol.WaitingOn, string) {
		return protocol.DisplayExited, "", ""
	})
	sum.ClosedAt = &rec.ClosedAt
	ctx, cancel := context.WithTimeout(ctx, costRollupTimeout)
	defer cancel()
	if snap.Kind == protocol.KindScript {
		sum.CostUSD = c.scriptSpend(ctx, childID)
	} else if cost, ok := c.costsFor(ctx, []childstore.Snapshot{snap})[childID]; ok {
		sum.CostUSD = &cost
	}
	return sum, true, nil
}

func mayReadClosed(ctx context.Context, owner string) bool {
	if localOrAdmin(ctx) {
		return true
	}
	id := server.IdentityFromContext(ctx)
	return owner != "" && id.UserID == owner
}
