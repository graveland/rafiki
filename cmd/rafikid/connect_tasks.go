// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"strings"

	"go.graveland.dev/rafiki/pkg/tasks"

	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/server"
)

// connectTaskLedger binds explicit scopes to the authenticated owner, even for
// an admin. The local socket binds to the unowned ledger namespace.
func (c *Controller) connectTaskLedger(ctx context.Context) connectapi.TaskLedgerBinding {
	binding := connectapi.TaskLedgerBinding{Store: c.tasksFor(""), Assignee: "user:local"}
	if id := server.IdentityFromContext(ctx); id != nil {
		binding.OwnerUserID = id.UserID
		binding.Assignee = taskUserAssignee(id)
		// A child-shaped internal identity must not inherit local socket trust.
		if id.Via == server.ProvenanceChildToken && id.UserID == "" {
			binding.OnlyScope = tasks.ChildLedger("", id.ChildID).Scope
		}
	}
	return binding
}

// taskUserAssignee is the shared attribution for authenticated human claims.
func taskUserAssignee(id *server.Identity) string {
	if id != nil && id.IsUserCredential() && id.UserID != "" && strings.TrimSpace(id.Username) != "" {
		return "user:" + id.Username
	}
	return ""
}
