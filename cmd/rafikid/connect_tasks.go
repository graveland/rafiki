// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"

	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/server"
)

// connectTaskLedger binds explicit scopes to the authenticated owner, even for
// an admin. The local socket binds to the unowned ledger namespace.
func (c *Controller) connectTaskLedger(ctx context.Context) connectapi.TaskLedgerBinding {
	binding := connectapi.TaskLedgerBinding{Store: c.tasks, Assignee: "user:local"}
	if id := server.IdentityFromContext(ctx); id != nil {
		binding.OwnerUserID = id.UserID
		binding.Assignee = "user:" + id.Username
	}
	return binding
}
