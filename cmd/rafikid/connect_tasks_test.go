// SPDX-License-Identifier: Apache-2.0

package main

import (
	"testing"

	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/server"
	"go.graveland.dev/rafiki/pkg/tasks"
)

func TestConnectTaskLedgerBinding(t *testing.T) {
	ck := assert.NewAborting(t)
	c := &Controller{tasks: tasks.NewMemoryStore()}
	local := c.connectTaskLedger(t.Context())
	ck.Eq("", local.OwnerUserID)
	ck.Eq("user:local", local.Assignee)
	id := &server.Identity{UserID: "owner", Username: "alice", IsAdmin: true, Via: server.ProvenanceUser}
	binding := c.connectTaskLedger(server.WithIdentity(t.Context(), id))
	ck.Eq("owner", binding.OwnerUserID)
	ck.Eq("user:alice", binding.Assignee)
	ck.Eq(c.tasks, binding.Store)
}
