// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"testing"

	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/mcpdefs"
	"go.graveland.dev/rafiki/pkg/mcpdefsdb"

	"github.com/multigres/testkit/assert"
)

// Store errors become the interface sentinels so the Connect handler answers
// NotFound / InvalidArgument instead of internal.
func TestConnectMcpDefinitionsMapsStoreErrors(t *testing.T) {
	c := assert.NewAborting(t)
	c.ErrorIs(mcpDefinitionStoreErr(mcpdefsdb.ErrNotFound), connectapi.ErrMcpDefinitionNotFound, "ErrNotFound")
	c.ErrorIs(mcpDefinitionStoreErr(mcpdefsdb.ErrNameTaken), connectapi.ErrMcpDefinitionInvalid, "ErrNameTaken")
	c.ErrorIs(mcpDefinitionStoreErr(mcpdefsdb.ErrTooMany), connectapi.ErrMcpDefinitionInvalid, "ErrTooMany")
	bad := &connectapi.ControllerError{Code: "invalid_args", Message: "bad input"}
	c.ErrorIs(mcpDefinitionStoreErr(bad), connectapi.ErrMcpDefinitionInvalid, "invalid_args ControllerError")
	c.StrContains(mcpDefinitionStoreErr(bad).Error(), "bad input", "message preserved")
	unavailable := &connectapi.ControllerError{Code: "unavailable", Message: "no database"}
	c.ErrorIs(mcpDefinitionStoreErr(unavailable), unavailable, "unavailable ControllerError passes through")
	c.NoError(mcpDefinitionStoreErr(nil), "nil")

	var m connectapi.McpDefinitionManager = connectMcpDefinitions{m: nil}
	owner := "u-1"
	_, err := m.Put(context.Background(), owner, mcpdefs.Definition{Name: "x"})
	c.Error(err, "unwired Put refused")
	_, _, err = m.List(context.Background(), owner)
	c.Error(err, "unwired List refused")
	c.Error(m.Delete(context.Background(), owner, "x"), "unwired Delete refused")
	_, err = m.Test(context.Background(), owner, "x")
	c.Error(err, "unwired Test refused")
}

func TestConnectMcpDefinitionsListMarksReplacedCentralAndPutRow(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newMCPFixture(t)
	ctx := context.Background()
	f.c.execStore = &fakeExecListStore{rows: nil}
	path := writeMCPConfig(t, `{"mcpServers":{
		"linear-acme":{"url":"https://mcp.example.net/mcp"},
		"other":{"url":"https://other.example.net/mcp"}
	}}`)
	t.Setenv("RAFIKI_MCP_CONFIG", path)

	m := connectMcpDefinitions{m: f.defs}
	row, err := m.Put(ctx, f.owner, mcpdefs.Definition{
		Name: "linear-acme", Method: mcpdefs.MethodHTTP, URL: "https://mcp.example.net/mcp",
	})
	ck.NoError(err, "Put")
	ck.Eq("linear-acme", row.Definition.Name, "row definition name")
	ck.Nil(row.ExecutorConnected, "no executor means no executor_connected")

	rows, central, err := m.List(ctx, f.owner)
	ck.NoError(err, "List")
	ck.Eq(1, len(rows), "rows")
	replaced := map[string]bool{}
	for _, c := range central {
		replaced[c.Name] = c.Replaced
	}
	ck.True(replaced["linear-acme"], "central entry replaced by the definition's normalized name")
	ck.False(replaced["other"], "unmatched central entry is not replaced")

	_, err = m.Put(ctx, f.owner, mcpdefs.Definition{
		Name: "linear_acme", Method: mcpdefs.MethodHTTP, URL: "https://mcp.example.net/mcp",
	})
	ck.True(errors.Is(err, connectapi.ErrMcpDefinitionInvalid), "normalized-name collision is ErrMcpDefinitionInvalid, got %v", err)

	_, err = m.Test(ctx, f.owner, "absent")
	ck.True(errors.Is(err, connectapi.ErrMcpDefinitionNotFound), "testing an absent definition is ErrMcpDefinitionNotFound, got %v", err)

	ck.NoError(m.Delete(ctx, f.owner, "linear-acme"), "Delete")
	err = m.Delete(ctx, f.owner, "linear-acme")
	ck.True(errors.Is(err, connectapi.ErrMcpDefinitionNotFound), "deleting a missing definition is ErrMcpDefinitionNotFound, got %v", err)
}

// TestConnectMcpDefinitionsTestReportsAFailedConnectionAsAnAnswer: a failed
// connection is OK=false with an error, not an RPC error.
func TestConnectMcpDefinitionsTestReportsAFailedConnectionAsAnAnswer(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newMCPFixture(t)
	ctx := context.Background()
	m := connectMcpDefinitions{m: f.defs}
	_, err := m.Put(ctx, f.owner, mcpdefs.Definition{
		Name: "dead", Method: mcpdefs.MethodHTTP, URL: "http://127.0.0.1:1/mcp",
	})
	ck.NoError(err, "Put")
	res, err := m.Test(ctx, f.owner, "dead")
	ck.NoError(err, "a failed connection is an answer, not an RPC error")
	ck.False(res.OK, "OK")
	ck.NotEq("", res.Error, "error text")
	ck.True(res.Took >= 0, "took")
}
