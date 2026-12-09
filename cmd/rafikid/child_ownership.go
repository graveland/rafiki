// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"time"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/protocol"
)

// Only call after a durable ownership write is acknowledged.
func setConfirmedChildDaemon(s *childstore.Session, daemon string) {
	s.DaemonID = daemon
	if daemon == "" {
		return
	}
	if s.Labels == nil {
		s.Labels = make(map[string]string)
	}
	s.Labels["rafiki/daemon"] = daemon
}

// Local Claude has no conversation lease. Explicit relaunch of a foreign
// placeholder must therefore first win the same observed-adoption CAS as boot.
// Managed Claude instead uses its launch-intent CAS before the executor RPC.
func (c *Controller) claimLocalClaudeOwner(ctx context.Context, snap *childstore.Snapshot) error {
	if c.claudeExecutorRouted() || c.children == nil || c.ownsPeerTarget(*snap) {
		return nil
	}
	refusal := &connectapi.ControllerError{Code: protocol.ErrUnavailable, Message: "cannot confirm local ownership of the Claude child"}
	db, ok := c.children.(interface {
		ObserveOwnership(context.Context, string) (childstore.ChildRecord, error)
		AdoptObservedOwnership(context.Context, childstore.ChildRecord, string) (time.Time, error)
	})
	if !ok || c.daemonID == "" {
		return refusal
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	rec, err := db.ObserveOwnership(ctx, snap.ChildID)
	if err != nil || recoveryOwnership(rec, c.daemonID, nil) != foreignLapsed {
		return refusal
	}
	if changed, err := db.AdoptObservedOwnership(ctx, rec, c.daemonID); err != nil || changed.IsZero() {
		return refusal
	}
	return c.st.Update(snap.ChildID, func(s *childstore.Session) { setConfirmedChildDaemon(s, c.daemonID) })
}

func (c *Controller) ownsPeerTarget(snap childstore.Snapshot) bool {
	return c.ownsChildRow(snap) && (snap.DaemonID == "" || snap.DaemonID == c.daemonID)
}
