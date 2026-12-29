// SPDX-License-Identifier: Apache-2.0

package execpool

import (
	"context"
	"testing"
	"time"

	"connectrpc.com/connect"

	"go.graveland.dev/rafiki/pkg/executor"
	"go.graveland.dev/rafiki/pkg/executorpb"

	"github.com/multigres/testkit/assert"
)

// oldToolSelectionPeer is an executor binary that predates
// claude_tool_selection: its Describe omits the bit.
type oldToolSelectionPeer struct {
	*executor.Server
}

func (p *oldToolSelectionPeer) Describe(ctx context.Context, req *connect.Request[executorpb.DescribeRequest]) (*connect.Response[executorpb.DescribeResponse], error) {
	resp, err := p.Server.Describe(ctx, req)
	if err == nil {
		resp.Msg.ClaudeToolSelection = false
	}
	return resp, err
}

// SupportsClaudeToolSelection reads claude_tool_selection off the live
// connection the same way SupportsMCPChildServers reads its bit: a current
// executor reports it, an old one does not, and an unknown or disconnected
// executor answers false.
func TestSupportsClaudeToolSelection(t *testing.T) {
	c := assert.NewAborting(t)
	p, executorID := mcpDefinitionPoolFixture(t, executor.Options{})
	c.True(p.SupportsClaudeToolSelection(executorID), "a current executor must report claude_tool_selection")
	c.False(p.SupportsClaudeToolSelection("no-such-executor"), "an unknown executor must answer false")

	const oldID = "exec-old-tools"
	store := newFakeStore(oldID)
	q := New(store)
	q.healthInterval = time.Hour
	peer := &oldToolSelectionPeer{Server: executor.NewServer(executor.Options{Root: t.TempDir(), NoLSP: true})}
	c.NoError(joinViaUpgrade(t, q, peer), "join old peer")
	waitFor(t, 5*time.Second, "old executor to join", func() bool { return len(q.Live()) == 1 })
	c.False(q.SupportsClaudeToolSelection(oldID), "an old executor reported claude_tool_selection")
}
