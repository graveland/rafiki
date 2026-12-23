// SPDX-License-Identifier: Apache-2.0

package main

import (
	"fmt"
	"net/http"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"go.graveland.dev/rafiki/pkg/execpool"
	"go.graveland.dev/rafiki/pkg/executors"
	"go.graveland.dev/rafiki/pkg/fundi/tools"
)

// resolveMCPExecutor picks the executor for one via_executor entry: the first
// of relayCandidates whose labels match the selector AND which advertises the
// declared name. Another user's executor is never a candidate. Determinism
// matters: two live executors can satisfy one selector, and a child's server
// must land on the same machine twice in a row.
//
// Resolution happens when the server dials, and the chosen id is kept for that
// MCPServer's life.
func resolveMCPExecutor(name string, ve *tools.MCPViaExecutor, ownerUserID string, pool *execpool.Pool) (string, error) {
	if pool == nil {
		return "", fmt.Errorf("mcp server %q: via_executor requires the executor plane (set RAFIKI_EXECUTORS_ENABLED=1 and RAFIKI_DB)", name)
	}
	sel, err := executors.ParseSelector(ve.Selector)
	if err != nil {
		return "", fmt.Errorf("mcp server %q: via_executor.selector %q: %w", name, ve.Selector, err)
	}

	sawAdvertised := false
	for _, le := range relayCandidates(pool, ownerUserID) {
		if !advertisesMCPName(le, ve) {
			continue
		}
		sawAdvertised = true
		if sel.Matches(le.Executor.Labels) {
			return le.Executor.ID, nil
		}
	}
	logForeignRelay(pool, ownerUserID, sel, "mcp server", name, func(le execpool.LiveExecutor) bool {
		return advertisesMCPName(le, ve)
	})
	if !sawAdvertised {
		if ve.Proxy != "" {
			return "", fmt.Errorf("mcp server %q: no live executor matching selector %q advertises proxy %q (start one with --proxy %s=…)",
				name, ve.Selector, ve.Proxy, ve.Proxy)
		}
		return "", fmt.Errorf("mcp server %q: no live executor matching selector %q declares MCP command %q (start it with --mcp-command %s=…)",
			name, ve.Selector, ve.Command, ve.Command)
	}
	if ve.Proxy != "" {
		return "", fmt.Errorf("mcp server %q: no executor matching selector %q advertises proxy %q", name, ve.Selector, ve.Proxy)
	}
	return "", fmt.Errorf("mcp server %q: no executor matching selector %q declares MCP command %q", name, ve.Selector, ve.Command)
}

// mcpViaExecutorTransport builds the transport for a via_executor entry on the
// resolved executor: a proxy entry is relayed over the executor's proxy, and a
// command entry runs as a declared process on the executor.
func mcpViaExecutorTransport(name string, ve tools.MCPViaExecutor, headers map[string]string, executorID string, pool *execpool.Pool) (mcp.Transport, error) {
	switch {
	case ve.Proxy != "":
		// One flag covers "an HTTP endpoint this executor will forward to";
		// the executor neither knows nor cares that this one speaks MCP. The
		// origin here is synthetic: the executor rebuilds the real URL from
		// the base its operator declared with --proxy, so no endpoint address
		// travels from the daemon.
		return &mcp.StreamableClientTransport{
			Endpoint: "http://" + ve.Proxy,
			HTTPClient: &http.Client{Transport: tools.NewMCPResponseLimitTransport(&mcpHeaderRoundTripper{
				headers: headers,
				next:    execpool.NewProxyTransport(pool, executorID, ve.Proxy),
			})},
			MaxEventSize: tools.MaxMCPMessageBytes,
		}, nil
	case ve.Command != "":
		return execpool.NewMCPStdioTransport(pool, executorID, ve.Command), nil
	}
	return nil, fmt.Errorf("mcp server %q: via_executor names neither a command nor a proxy", name)
}

// advertisesMCPName reports whether a live executor self-reported the name this
// entry needs: a command for a stdio server, a proxy for a URL one.
func advertisesMCPName(le execpool.LiveExecutor, ve *tools.MCPViaExecutor) bool {
	if ve.Proxy != "" {
		for _, p := range le.Proxies {
			if p == ve.Proxy {
				return true
			}
		}
		return false
	}
	for _, c := range le.MCPCommands {
		if c == ve.Command {
			return true
		}
	}
	return false
}

// mcpHeaderRoundTripper applies a via_executor entry's headers (an
// Authorization, say) and hands the request to the executor relay. The same
// disclosure a keyed provider's entry already documents: those headers travel
// over the relay, because they are the server's own credential and the daemon
// is the one that holds it.
type mcpHeaderRoundTripper struct {
	headers map[string]string
	next    http.RoundTripper
}

func (t *mcpHeaderRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	if len(t.headers) > 0 {
		req = req.Clone(req.Context())
		for k, v := range t.headers {
			req.Header.Set(k, v)
		}
	}
	return t.next.RoundTrip(req)
}
