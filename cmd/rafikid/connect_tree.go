// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"

	"connectrpc.com/connect"

	"go.graveland.dev/rafiki/pkg/connectapi"
)

type connectTree struct{ c *Controller }

func (m connectTree) WatchTree(ctx context.Context, prefix string) (connectapi.TreeSubscription, error) {
	owner := recallIdentity(ctx).UserID
	if owner == "" {
		return connectapi.TreeSubscription{}, connect.NewError(connect.CodePermissionDenied, errors.New("memory tree requires an owner"))
	}
	s, cancel := m.c.treeSubscriptions.subscribe(owner, prefix)
	return connectapi.TreeSubscription{Changes: s.changes, Dropped: s.dropped, Cancel: cancel}, nil
}
