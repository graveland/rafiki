// SPDX-License-Identifier: Apache-2.0

package execpool

import (
	"context"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/multigres/testkit/assert"
)

// A session connected through the real executor-transport path outlives the
// attempt context it was connected with.
func TestMCPStdioTransportSessionOutlivesAttemptContext(t *testing.T) {
	c := assert.NewAborting(t)
	p, executorID := mcpPoolFixture(t, map[string][]string{"fixture": mcpFixtureArgv("-mcpstdio")})

	tr := NewMCPStdioTransport(p, executorID, "fixture")
	client := mcp.NewClient(&mcp.Implementation{Name: "test-client"}, nil)
	attemptCtx, cancel := context.WithCancel(t.Context())
	session, err := client.Connect(attemptCtx, tr, nil)
	c.Require().NoError(err, "Connect")
	defer session.Close()
	cancel()

	select {
	case <-attemptCtx.Done():
	case <-time.After(time.Second):
		t.Fatal("attempt context was not cancelled")
	}

	res, err := session.CallTool(context.Background(), &mcp.CallToolParams{
		Name:      "echo",
		Arguments: map[string]any{"message": "after cancel"},
	})
	c.Require().NoError(err, "CallTool after the attempt context was cancelled")
	c.Require().Len(res.Content, 1, "content blocks")
	text, ok := res.Content[0].(*mcp.TextContent)
	c.Require().True(ok, "content is not text")
	c.Eq("echo: after cancel", text.Text, "tool result")
}
