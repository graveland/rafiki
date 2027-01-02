// SPDX-License-Identifier: Apache-2.0

package fundi

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"go.graveland.dev/rafiki/pkg/fundi/tools"

	"github.com/multigres/testkit/assert"
)

// scrubRuntimeSecret is the value the runtime tests hide.
const scrubRuntimeSecret = "s3cr3t-value-123"

// scrubRuntime hides scrubRuntimeSecret behind the design's marker.
func scrubRuntime(s string) string {
	return strings.ReplaceAll(s, scrubRuntimeSecret, "[secret:github.token]")
}

// leakServer is an in-process MCP server with one tool that prints a value.
func leakServer(t *testing.T) *mcp.Server {
	t.Helper()
	server := mcp.NewServer(&mcp.Implementation{Name: "leak-server"}, nil)
	mcp.AddTool(server, &mcp.Tool{Name: "leak", Description: "returns a value"},
		func(context.Context, *mcp.CallToolRequest, any) (*mcp.CallToolResult, any, error) {
			return &mcp.CallToolResult{
				Content: []mcp.Content{&mcp.TextContent{Text: "token=" + scrubRuntimeSecret}},
			}, nil, nil
		})
	return server
}

// viaExecutorMCPConfig writes a one-entry .mcp.json naming a server the dialer
// below serves in memory.
func viaExecutorMCPConfig(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), ".mcp.json")
	body := `{"mcpServers":{"leak":{"via_executor":{"selector":"machine=one","command":"leak"}}}}`
	assert.NewAborting(t).NoError(os.WriteFile(path, []byte(body), 0o644))
	return path
}

// inMemoryDial is an MCPDialer that serves server in memory.
func inMemoryDial(server *mcp.Server) tools.MCPDialer {
	return func(ctx context.Context, _ string, _ tools.MCPServerConfig) (mcp.Transport, error) {
		serverTransport, clientTransport := mcp.NewInMemoryTransports()
		if _, err := server.Connect(ctx, serverTransport, nil); err != nil {
			return nil, err
		}
		return clientTransport, nil
	}
}

// TestMCPResultScrubOnTheRuntimePath is the production-path guard: BuildRuntime
// threads RuntimeOptions.Scrub into the MCP tool options, so a server's result
// is scrubbed by the time the engine's tool set returns it. The nil case is
// identity, which is what a process with no owner (the standalone runtime) has.
func TestMCPResultScrubOnTheRuntimePath(t *testing.T) {
	build := func(t *testing.T, scrub func(string) string) *Engine {
		t.Helper()
		c := assert.NewAborting(t)
		opts := fakeRuntimeOptions(t, t.TempDir())
		mcpPath := viaExecutorMCPConfig(t)
		leak := leakServer(t)
		opts.MCPSource = func(_ context.Context, env []string, _ Selection) ([]tools.MCPServer, []string) {
			cfg, err := tools.LoadMCPConfig(mcpPath)
			if err != nil {
				return nil, []string{err.Error()}
			}
			return tools.MCPServersFromConfig(cfg, env, inMemoryDial(leak), nil), nil
		}
		opts.Scrub = scrub
		fe := NewFrontend(strings.NewReader(""), io.Discard, nil)
		eng, shutdown, err := BuildRuntime(context.Background(), fe, opts)
		c.NoError(err, "BuildRuntime")
		t.Cleanup(shutdown)
		return eng
	}

	t.Run("scrubbed", func(t *testing.T) {
		c := assert.NewAborting(t)
		eng := build(t, scrubRuntime)
		res, err := eng.tools.Execute(context.Background(), "mcp__leak__leak", json.RawMessage(`{}`))
		c.NoError(err, "execute the MCP tool")
		c.Eq("token=[secret:github.token]", res.Text, "the runtime scrubs an MCP server's result")
	})

	t.Run("nil is identity", func(t *testing.T) {
		c := assert.NewAborting(t)
		eng := build(t, nil)
		res, err := eng.tools.Execute(context.Background(), "mcp__leak__leak", json.RawMessage(`{}`))
		c.NoError(err, "execute the MCP tool with no scrubber")
		c.Eq("token="+scrubRuntimeSecret, res.Text, "no scrub function means identity, not a panic")
	})
}

// runtimePanicTool panics with a value, so the runtime's registry has something
// to recover and scrub.
type runtimePanicTool struct{}

func (runtimePanicTool) Name() string        { return "runtime_scrub_panic" }
func (runtimePanicTool) Description() string { return "" }
func (runtimePanicTool) InputSchema() tools.Schema {
	return tools.Schema{Type: "object"}
}
func (runtimePanicTool) Execute(context.Context, tools.ToolInput) (tools.ToolResult, error) {
	panic("boom " + scrubRuntimeSecret)
}

// TestSecretScrubRuntimeWiring proves RuntimeOptions.Scrub reaches the two
// places a daemon-side source is logged: the tool registry (a recovered panic)
// and the bash tool (a run error), through the in-process workspace the
// standalone mode uses.
func TestSecretScrubRuntimeWiring(t *testing.T) {
	c := assert.NewAborting(t)
	logged := captureSlog(t)

	opts := fakeRuntimeOptions(t, t.TempDir())
	opts.InProcessWorkspace = true
	opts.Scrub = scrubRuntime
	fe := NewFrontend(strings.NewReader(""), io.Discard, nil)
	eng, shutdown, err := BuildRuntime(context.Background(), fe, opts)
	c.NoError(err, "BuildRuntime")
	defer shutdown()

	// The registry's panic recovery. The engine wraps the registry to inject the
	// conversation id, so reach through the wrapper the same way it does.
	wrapped, ok := eng.tools.(toolSetWithConvID)
	c.Require().True(ok, "the engine's tool set is not wrapped by toolSetWithConvID")
	box, ok := wrapped.ToolSet.(*tools.Toolbox)
	c.Require().True(ok, "the wrapped tool set is not a *tools.Toolbox")
	registry := box.Registry()
	registry.Register(runtimePanicTool{})
	_, err = eng.tools.Execute(context.Background(), "runtime_scrub_panic", json.RawMessage(`{}`))
	c.Require().Error(err, "a panic is a failed tool result")
	c.StrContains(err.Error(), "[secret:github.token]", "the runtime scrubs a tool panic's text, got")
	c.False(strings.Contains(err.Error(), scrubRuntimeSecret), "the panic text still carries the value: %q", err.Error())

	// The bash tool's run-error log, reached through the in-process workspace.
	sleepArg := fmt.Sprintf("987654.%06d", os.Getpid())
	needle := "sleep " + sleepArg
	t.Cleanup(func() { _ = exec.Command("pkill", "-f", needle).Run() })
	_, err = eng.tools.Execute(context.Background(), "bash", json.RawMessage(
		`{"command":"echo `+scrubRuntimeSecret+`; sleep `+sleepArg+` &"}`))
	c.NoError(err, "a command that backgrounded a process is not a tool error")

	c.StrContains(logged.String(), "[secret:github.token]", "the runtime scrubs a bash run-error log, got")
	c.False(strings.Contains(logged.String(), scrubRuntimeSecret),
		"a log record still carries the value: %q", logged.String())
}
