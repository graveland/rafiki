// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/fundi/tools"
	"go.graveland.dev/rafiki/pkg/mcpdefs"
	"go.graveland.dev/rafiki/pkg/mcpdefsdb"
	"go.graveland.dev/rafiki/pkg/protocol"
)

// connectMcpDefinitions adapts the daemon's mcpDefinitions manager to the
// connectapi.McpDefinitionManager seam, mapping store errors onto the
// interface's sentinels and building the rows only the daemon can describe.
type connectMcpDefinitions struct {
	m *mcpDefinitions
}

var _ connectapi.McpDefinitionManager = connectMcpDefinitions{}

// mcpDefinitionStoreErr maps a store or validation error onto the interface's
// sentinels. A caller-fault ControllerError becomes the invalid sentinel too;
// other ControllerErrors pass through.
func mcpDefinitionStoreErr(err error) error {
	if err == nil {
		return nil
	}
	switch {
	case errors.Is(err, mcpdefsdb.ErrNotFound):
		return connectapi.ErrMcpDefinitionNotFound
	case errors.Is(err, mcpdefsdb.ErrNameTaken), errors.Is(err, mcpdefsdb.ErrTooMany):
		return fmt.Errorf("%w: %v", connectapi.ErrMcpDefinitionInvalid, err)
	}
	var ce *connectapi.ControllerError
	if errors.As(err, &ce) {
		if ce.Code == protocol.ErrInvalidArgs {
			return fmt.Errorf("%w: %v", connectapi.ErrMcpDefinitionInvalid, ce)
		}
		return err
	}
	return err
}

func (a connectMcpDefinitions) executorConnected(id string) bool {
	if a.m == nil || a.m.c == nil || a.m.c.execPoolConn == nil {
		return false
	}
	for _, le := range a.m.c.execPoolConn.Live() {
		if le.Executor.ID == id {
			return true
		}
	}
	return false
}

func (a connectMcpDefinitions) row(ctx context.Context, owner string, d mcpdefs.Definition, cached map[string]mcpdefsdb.CachedTools) connectapi.McpDefinitionRow {
	row := connectapi.McpDefinitionRow{Definition: d}
	if d.ExecutorID != "" {
		if a.m != nil && a.m.c != nil {
			row.Executor = a.m.c.mcpExecutorDisplayName(d.ExecutorID)
		} else {
			row.Executor = d.ExecutorID
		}
		connected := a.executorConnected(d.ExecutorID)
		row.ExecutorConnected = &connected
	}
	if c, ok := cached[d.Name]; ok && c.Digest == d.Digest() {
		var ts []tools.MCPTool
		if err := json.Unmarshal(c.Tools, &ts); err == nil {
			n := len(ts)
			row.ToolCount = &n
			row.ToolsAt = c.FetchedAt
		}
	}
	return row
}

func (a connectMcpDefinitions) Put(ctx context.Context, owner string, d mcpdefs.Definition) (connectapi.McpDefinitionRow, error) {
	if a.m == nil {
		return connectapi.McpDefinitionRow{}, &connectapi.ControllerError{
			Code:    protocol.ErrUnavailable,
			Message: "MCP definitions require a database",
		}
	}
	stored, err := a.m.Put(ctx, owner, d)
	if err != nil {
		return connectapi.McpDefinitionRow{}, mcpDefinitionStoreErr(err)
	}
	var cached map[string]mcpdefsdb.CachedTools
	if a.m.store != nil {
		if c, lerr := a.m.store.ListTools(ctx, owner); lerr == nil {
			cached = c
		}
	}
	return a.row(ctx, owner, stored, cached), nil
}

func (a connectMcpDefinitions) List(ctx context.Context, owner string) ([]connectapi.McpDefinitionRow, []connectapi.McpCentralEntry, error) {
	if a.m == nil {
		return nil, nil, &connectapi.ControllerError{
			Code:    protocol.ErrUnavailable,
			Message: "MCP definitions require a database",
		}
	}
	defs, cached, err := a.m.List(ctx, owner)
	if err != nil {
		return nil, nil, mcpDefinitionStoreErr(err)
	}
	rows := make([]connectapi.McpDefinitionRow, 0, len(defs))
	replaced := make(map[string]bool, len(defs))
	for _, d := range defs {
		rows = append(rows, a.row(ctx, owner, d, cached))
		replaced[mcpdefs.NormalizeName(d.Name)] = true
	}
	centrals, err := a.m.Central(ctx)
	if err != nil {
		return nil, nil, mcpDefinitionStoreErr(err)
	}
	outCentral := make([]connectapi.McpCentralEntry, 0, len(centrals))
	for _, e := range centrals {
		outCentral = append(outCentral, connectapi.McpCentralEntry{
			Name:     e.Name,
			Method:   e.Method,
			Replaced: replaced[mcpdefs.NormalizeName(e.Name)],
		})
	}
	return rows, outCentral, nil
}

func (a connectMcpDefinitions) Delete(ctx context.Context, owner, name string) error {
	if a.m == nil {
		return &connectapi.ControllerError{
			Code:    protocol.ErrUnavailable,
			Message: "MCP definitions require a database",
		}
	}
	return mcpDefinitionStoreErr(a.m.Delete(ctx, owner, name))
}

func (a connectMcpDefinitions) Test(ctx context.Context, owner, name string) (connectapi.McpTestResult, error) {
	start := time.Now()
	if a.m == nil {
		return connectapi.McpTestResult{}, &connectapi.ControllerError{
			Code:    protocol.ErrUnavailable,
			Message: "MCP definitions require a database",
		}
	}
	ts, err := a.m.Test(ctx, owner, name)
	if err != nil {
		mapped := mcpDefinitionStoreErr(err)
		var ce *connectapi.ControllerError
		if errors.Is(mapped, connectapi.ErrMcpDefinitionNotFound) ||
			errors.Is(mapped, connectapi.ErrMcpDefinitionInvalid) ||
			errors.As(mapped, &ce) {
			return connectapi.McpTestResult{}, mapped
		}
		text := err.Error()
		if a.m.c != nil {
			if scrub := a.m.c.scrubOwnerFunc(owner); scrub != nil {
				text = scrub(text)
			}
		}
		return connectapi.McpTestResult{OK: false, Error: text, Took: time.Since(start)}, nil
	}
	names := make([]string, 0, len(ts))
	for _, t := range ts {
		names = append(names, t.Name)
	}
	return connectapi.McpTestResult{OK: true, Tools: names, Took: time.Since(start)}, nil
}
