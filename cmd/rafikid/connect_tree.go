// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"

	"connectrpc.com/connect"

	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/recall"
)

type connectTree struct{ c *Controller }

func (m connectTree) WatchTree(ctx context.Context, prefix string) (connectapi.TreeSubscription, error) {
	actor := recall.ActorFromContext(m.c.bindControlMemoryActor(ctx))
	if actor.OwnerUserID == "" {
		return connectapi.TreeSubscription{}, connect.NewError(connect.CodePermissionDenied, errors.New("memory tree requires an owner"))
	}
	s, cancel := m.c.treeSubscriptions.subscribeActor(actor, prefix)
	return connectapi.TreeSubscription{Changes: s.changes, Dropped: s.dropped, Cancel: cancel}, nil
}
