// SPDX-License-Identifier: Apache-2.0

package integration_test

import (
	"context"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/multigres/testkit/assert"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/rpcreason"
)

// A protected agent outlives the sweep that closes its neighbour, also after
// the daemon was restarted, and closes once the protection is cleared.
func TestCloseProtectionEndToEnd(t *testing.T) {
	t.Parallel()
	ck := assert.NewAborting(t)
	daemonID := nextDaemonID()
	d := bootDaemonDB(t, daemonID)
	token := d.createMCPUser(t)
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	client := d.connectClient()

	kept := ownerIsolationSpawn(t, ctx, client, token, "")
	gone := ownerIsolationSpawn(t, ctx, client, token, "")
	_, err := client.Spawn(ctx, authorize(token, connect.NewRequest(&rafikiv1.SpawnRequest{
		Cwd: "/tmp", NoSession: true, Kind: protocol.KindFundi, Model: "anthropic/sonnet-latest",
		Labels: map[string]string{protocol.LabelCloseProtection: protocol.CloseProtectionOn},
	})))
	ck.Eq(connect.CodeInvalidArgument, connect.CodeOf(err), "a spawn cannot set the label: %v", err)

	_, err = client.SetLabels(ctx, authorize(token, connect.NewRequest(&rafikiv1.SetLabelsRequest{
		ChildId: kept, Set: map[string]string{protocol.LabelCloseProtection: protocol.CloseProtectionOn},
	})))
	ck.NoError(err, "protect")
	for _, id := range []string{kept, gone} {
		_, err := client.Kill(ctx, authorize(token, connect.NewRequest(&rafikiv1.KillRequest{ChildId: id})))
		ck.NoError(err, "stop %s", id)
	}

	d.stopDaemonNoRemove()
	d = restartDaemon(t, d, daemonID)
	client = d.connectClient()

	swept, err := client.CloseAllExited(ctx, authorize(token, connect.NewRequest(&rafikiv1.CloseAllExitedRequest{})))
	ck.NoError(err, "sweep")
	ck.EqDeep([]string{gone}, swept.Msg.GetChildIds(), "closed")
	ck.EqDeep([]string{kept}, swept.Msg.GetKeptChildIds(), "kept")
	_, err = client.Close(ctx, authorize(token, connect.NewRequest(&rafikiv1.CloseRequest{ChildId: kept})))
	ck.Eq(protocol.ErrCloseProtected, rpcreason.Reason(err), "a direct close: %v", err)

	_, err = client.SetLabels(ctx, authorize(token, connect.NewRequest(&rafikiv1.SetLabelsRequest{
		ChildId: kept, Remove: []string{protocol.LabelCloseProtection},
	})))
	ck.NoError(err, "clear")
	swept, err = client.CloseAllExited(ctx, authorize(token, connect.NewRequest(&rafikiv1.CloseAllExitedRequest{})))
	ck.NoError(err, "second sweep")
	ck.EqDeep([]string{kept}, swept.Msg.GetChildIds(), "closed once cleared")

	list, err := client.ListBuiltinTools(ctx, authorize(token, connect.NewRequest(&rafikiv1.ListBuiltinToolsRequest{})))
	ck.NoError(err, "ListBuiltinTools")
	ck.True(len(list.Msg.GetTools()) > 50, "the whole registry: %d", len(list.Msg.GetTools()))
}
