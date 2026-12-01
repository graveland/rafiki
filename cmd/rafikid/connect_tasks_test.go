// SPDX-License-Identifier: Apache-2.0

package main

import (
	"testing"

	"connectrpc.com/connect"
	"go.graveland.dev/rafiki/pkg/connectapi"
	pb "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"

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
	ck.NotNil(binding.Store)
}

func TestTaskHandlerDoesNotTreatOwnerlessChildAsLocalOperator(t *testing.T) {
	a := assert.NewAborting(t)
	ctrl := &Controller{tasks: tasks.NewMemoryStore()}
	srv := connectapi.NewServer(nil)
	srv.SetTaskLedgerSource(ctrl.connectTaskLedger)
	const own = "child.c_self"
	for _, scope := range []string{own, own + ".nested", "child.c_sibling", "projects.unowned"} {
		_, err := ctrl.tasks.Add(t.Context(), tasks.Ledger{Scope: scope}, "", []tasks.NewTask{{Content: scope}})
		a.NoError(err)
	}
	// Direct handler check, not a credential fixture. The mounts refuse an
	// ownerless per-child secret before it can yield this identity.
	ctx := server.WithIdentity(t.Context(), &server.Identity{Via: server.ProvenanceChildToken, ChildID: "c_self"})
	for _, req := range []*pb.ListTasksRequest{{Ledger: own}, {ScopeUnder: own}, {ScopeUnder: "child"}} {
		res, err := srv.ListTasks(ctx, connect.NewRequest(req))
		a.NoError(err)
		a.Len(res.Msg.GetTasks(), 1)
		a.Eq(own, res.Msg.GetTasks()[0].GetScope())
	}
	for _, scope := range []string{own + ".nested", "child.c_sibling", "projects.unowned"} {
		for _, req := range []*pb.ListTasksRequest{{Ledger: scope}, {ScopeUnder: scope}} {
			_, err := srv.ListTasks(ctx, connect.NewRequest(req))
			a.Eq(connect.CodePermissionDenied, connect.CodeOf(err))
		}
	}
	res, err := srv.ListTasks(t.Context(), connect.NewRequest(&pb.ListTasksRequest{Ledger: "projects.unowned"}))
	a.NoError(err)
	a.Len(res.Msg.GetTasks(), 1, "nil identity retains local operator access")
}
