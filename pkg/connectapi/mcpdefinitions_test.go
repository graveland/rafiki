// SPDX-License-Identifier: Apache-2.0

package connectapi_test

// The per-user MCP definition verbs at the handler layer: the owner comes from
// the connection, the wire has no owner field, a nil setter and an unwired
// backend are refused, a child credential is refused, and no error quotes a
// header or env value. The daemon-side store and connection behaviour is pinned
// in pkg/mcpdefsdb and cmd/rafikid.

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"

	"go.graveland.dev/rafiki/pkg/connectapi"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/mcpdefs"
	"go.graveland.dev/rafiki/pkg/server"

	"github.com/multigres/testkit/assert"
)

// fakeMcpDefinitions is a connectapi.McpDefinitionManager that records what it
// was handed and answers canned rows and errors.
type fakeMcpDefinitions struct {
	putErr    error
	listErr   error
	deleteErr error
	testErr   error

	row     connectapi.McpDefinitionRow
	rows    []connectapi.McpDefinitionRow
	central []connectapi.McpCentralEntry
	testRes connectapi.McpTestResult

	owner       string
	putDef      mcpdefs.Definition
	deletedName string
	testName    string
	calls       int
}

func (f *fakeMcpDefinitions) Put(_ context.Context, owner string, d mcpdefs.Definition) (connectapi.McpDefinitionRow, error) {
	f.owner, f.putDef = owner, d
	f.calls++
	if f.putErr != nil {
		return connectapi.McpDefinitionRow{}, f.putErr
	}
	if f.row.Definition.Name == "" {
		return connectapi.McpDefinitionRow{Definition: d}, nil
	}
	return f.row, nil
}

func (f *fakeMcpDefinitions) List(_ context.Context, owner string) ([]connectapi.McpDefinitionRow, []connectapi.McpCentralEntry, error) {
	f.owner = owner
	f.calls++
	if f.listErr != nil {
		return nil, nil, f.listErr
	}
	return f.rows, f.central, nil
}

func (f *fakeMcpDefinitions) Delete(_ context.Context, owner, name string) error {
	f.owner, f.deletedName = owner, name
	f.calls++
	return f.deleteErr
}

func (f *fakeMcpDefinitions) Test(_ context.Context, owner, name string) (connectapi.McpTestResult, error) {
	f.owner, f.testName = owner, name
	f.calls++
	if f.testErr != nil {
		return connectapi.McpTestResult{}, f.testErr
	}
	return f.testRes, nil
}

// mcpDefUserCtx is a real user credential: the only caller shape these verbs
// admit.
func mcpDefUserCtx() context.Context {
	return server.WithIdentity(context.Background(),
		&server.Identity{UserID: "u1", Username: "brent", Via: server.ProvenanceUser})
}

func validMcpDefinition() *rafikiv1.McpDefinition {
	return &rafikiv1.McpDefinition{
		Name:   "linear-acme",
		Method: "http",
		Url:    "https://mcp.example.com/mcp",
		Headers: map[string]string{
			"Authorization": "Bearer {secret:linear.token}",
		},
	}
}

// TestMcpDefinitionSetManagerNilIsRefused pins the shared setter rule: a nil
// manager leaves the seam unwired rather than storing &m for a nil interface,
// which would defeat the Unavailable path and nil-panic the first handler call.
func TestMcpDefinitionSetManagerNilIsRefused(t *testing.T) {
	c := assert.NewCollecting(t)
	s := &connectapi.Server{}
	s.SetMcpDefinitionManager(nil)

	_, err := s.ListMcpDefinitions(mcpDefUserCtx(),
		connect.NewRequest(&rafikiv1.ListMcpDefinitionsRequest{}))
	c.Require().Error(err, "ListMcpDefinitions after SetMcpDefinitionManager(nil)")
	c.Eq(connect.CodeUnavailable, connect.CodeOf(err), "after SetMcpDefinitionManager(nil): want Unavailable")
}

// TestMcpDefinitionUnavailableWhenUnwired: every verb answers Unavailable until
// the daemon wires its manager, rather than panicking or reporting an empty
// success.
func TestMcpDefinitionUnavailableWhenUnwired(t *testing.T) {
	c := assert.NewCollecting(t)
	s := &connectapi.Server{}
	ctx := mcpDefUserCtx()

	_, err := s.PutMcpDefinition(ctx,
		connect.NewRequest(&rafikiv1.PutMcpDefinitionRequest{Definition: validMcpDefinition()}))
	c.Eq(connect.CodeUnavailable, connect.CodeOf(err), "PutMcpDefinition unwired")

	_, err = s.ListMcpDefinitions(ctx, connect.NewRequest(&rafikiv1.ListMcpDefinitionsRequest{}))
	c.Eq(connect.CodeUnavailable, connect.CodeOf(err), "ListMcpDefinitions unwired")

	_, err = s.DeleteMcpDefinition(ctx,
		connect.NewRequest(&rafikiv1.DeleteMcpDefinitionRequest{Name: "linear-acme"}))
	c.Eq(connect.CodeUnavailable, connect.CodeOf(err), "DeleteMcpDefinition unwired")

	_, err = s.TestMcpDefinition(ctx,
		connect.NewRequest(&rafikiv1.TestMcpDefinitionRequest{Name: "linear-acme"}))
	c.Eq(connect.CodeUnavailable, connect.CodeOf(err), "TestMcpDefinition unwired")
}

// TestMcpDefinitionNeedsAUserCredential: every non-user identity is refused
// PermissionDenied and the manager is never called. A child credential carries
// its owner's UserID, so the provenance clause is what separates it from a real
// user.
func TestMcpDefinitionNeedsAUserCredential(t *testing.T) {
	c := assert.NewCollecting(t)

	for _, tc := range []struct {
		name string
		ctx  context.Context
	}{
		{"nil identity", context.Background()},
		{"no user id", server.WithIdentity(context.Background(), &server.Identity{})},
		{"per-child secret", server.WithIdentity(context.Background(), &server.Identity{UserID: "u1", ChildID: "c_child", Via: server.ProvenanceChildToken})},
		{"per-boot + session", server.WithIdentity(context.Background(), &server.Identity{UserID: "u1", Via: server.ProvenanceChildAttributed})},
		{"notify-scoped token", server.WithIdentity(context.Background(), &server.Identity{UserID: "u1", TokenID: "tok-1", Via: server.ProvenanceNotify})},
		{"unknown provenance with a user id", server.WithIdentity(context.Background(), &server.Identity{UserID: "u1"})},
	} {
		f := &fakeMcpDefinitions{}
		s := &connectapi.Server{}
		s.SetMcpDefinitionManager(f)

		_, err := s.PutMcpDefinition(tc.ctx,
			connect.NewRequest(&rafikiv1.PutMcpDefinitionRequest{Definition: validMcpDefinition()}))
		c.Require().Error(err, "%s: PutMcpDefinition", tc.name)
		c.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "%s: PutMcpDefinition code", tc.name)

		_, err = s.ListMcpDefinitions(tc.ctx, connect.NewRequest(&rafikiv1.ListMcpDefinitionsRequest{}))
		c.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "%s: ListMcpDefinitions code", tc.name)

		_, err = s.DeleteMcpDefinition(tc.ctx,
			connect.NewRequest(&rafikiv1.DeleteMcpDefinitionRequest{Name: "linear-acme"}))
		c.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "%s: DeleteMcpDefinition code", tc.name)

		_, err = s.TestMcpDefinition(tc.ctx,
			connect.NewRequest(&rafikiv1.TestMcpDefinitionRequest{Name: "linear-acme"}))
		c.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "%s: TestMcpDefinition code", tc.name)

		c.Eq(0, f.calls, "%s: a non-user credential must never reach the manager", tc.name)
	}
}

// TestMcpDefinitionPutMapsAndPassesOwner pins the request/response mapping and
// that the manager receives the CALLER's user id, never a request field (there
// is none), plus the optional response fields' presence.
func TestMcpDefinitionPutMapsAndPassesOwner(t *testing.T) {
	c := assert.NewCollecting(t)
	updated := time.Unix(1700000000, 0).UTC()
	toolsAt := time.Unix(1700000100, 0).UTC()
	toolCount := 7
	connected := true
	stored := mcpdefs.Definition{
		ID:         "def-1",
		Owner:      "u1",
		Name:       "linear-acme",
		Version:    3,
		Method:     mcpdefs.MethodHTTP,
		URL:        "https://mcp.example.com/mcp",
		ExecutorID: "greyshift-id",
		Headers:    map[string]string{"Authorization": "Bearer {secret:linear.token}"},
		UpdatedAt:  updated,
	}
	f := &fakeMcpDefinitions{row: connectapi.McpDefinitionRow{
		Definition:        stored,
		Executor:          "greyshift",
		ToolCount:         &toolCount,
		ToolsAt:           toolsAt,
		ExecutorConnected: &connected,
	}}
	s := &connectapi.Server{}
	s.SetMcpDefinitionManager(f)

	resp, err := s.PutMcpDefinition(mcpDefUserCtx(),
		connect.NewRequest(&rafikiv1.PutMcpDefinitionRequest{Definition: &rafikiv1.McpDefinition{
			Name:     "linear-acme",
			Method:   "http",
			Url:      "https://mcp.example.com/mcp",
			Executor: "greyshift-id",
			Headers:  map[string]string{"Authorization": "Bearer {secret:linear.token}"},
			Argv:     nil,
			Env:      nil,
		}}))
	c.Require().NoError(err, "PutMcpDefinition")
	c.Eq("u1", f.owner, "the manager sees the caller's user id")
	c.Eq("linear-acme", f.putDef.Name, "name")
	c.Eq(mcpdefs.MethodHTTP, f.putDef.Method, "method")
	c.Eq("https://mcp.example.com/mcp", f.putDef.URL, "url")
	c.Eq("greyshift-id", f.putDef.ExecutorID, "the executor as typed reaches the manager")
	c.Eq("Bearer {secret:linear.token}", f.putDef.Headers["Authorization"], "header reference passes through")

	row := resp.Msg.GetRow()
	c.Require().NotNil(row, "put response carries the stored row")
	c.Eq(int64(3), row.GetVersion(), "version")
	c.Eq("greyshift", row.GetDefinition().GetExecutor(), "reading shows the resolved machine name")
	c.Require().NotNil(row.GetUpdatedAt(), "updated_at")
	c.Eq(updated.Unix(), row.GetUpdatedAt().AsTime().Unix(), "updated_at value")
	c.True(row.ToolCount != nil, "tool_count presence")
	c.Eq(int32(7), *row.ToolCount, "tool_count value")
	c.Require().NotNil(row.GetToolsAt(), "tools_at")
	c.Eq(toolsAt.Unix(), row.GetToolsAt().AsTime().Unix(), "tools_at value")
	c.True(row.ExecutorConnected != nil, "executor_connected presence")
	c.True(*row.ExecutorConnected, "executor_connected value")
}

// TestMcpDefinitionPutValidatesBeforeTheManager pins that a nil definition and
// a definition the package validation refuses never reach the manager.
func TestMcpDefinitionPutValidatesBeforeTheManager(t *testing.T) {
	c := assert.NewCollecting(t)
	f := &fakeMcpDefinitions{}
	s := &connectapi.Server{}
	s.SetMcpDefinitionManager(f)

	_, err := s.PutMcpDefinition(mcpDefUserCtx(),
		connect.NewRequest(&rafikiv1.PutMcpDefinitionRequest{}))
	c.Require().Error(err, "nil definition")
	c.Eq(connect.CodeInvalidArgument, connect.CodeOf(err), "nil definition code")

	badMethod := validMcpDefinition()
	badMethod.Method = "grpc"
	_, err = s.PutMcpDefinition(mcpDefUserCtx(),
		connect.NewRequest(&rafikiv1.PutMcpDefinitionRequest{Definition: badMethod}))
	c.Require().Error(err, "invalid method")
	c.Eq(connect.CodeInvalidArgument, connect.CodeOf(err), "invalid method code")
	c.Eq(0, f.calls, "an invalid definition must not reach the manager")
}

// TestMcpDefinitionErrorsNeverQuoteHeaderOrEnvValue searches every error the
// handler can return for an invalid definition's header and env values. A
// value is a place a pasted token can sit, so naming the header or env is
// allowed and quoting its value is not.
func TestMcpDefinitionErrorsNeverQuoteHeaderOrEnvValue(t *testing.T) {
	c := assert.NewCollecting(t)
	f := &fakeMcpDefinitions{}
	s := &connectapi.Server{}
	s.SetMcpDefinitionManager(f)

	const headerValue = "MARKER-header-value-3f9a"
	const headerName = "MARKER:header-name-7c21"
	const envValue = "MARKER-env-value-b6d4"
	for _, tc := range []struct {
		name  string
		def   *rafikiv1.McpDefinition
		value string
	}{
		{
			name: "literal authorization header value",
			def: &rafikiv1.McpDefinition{
				Name: "literal-auth", Method: "http", Url: "https://mcp.example.com/mcp",
				Headers: map[string]string{"Authorization": "Bearer " + headerValue},
			},
			value: headerValue,
		},
		{
			name: "header value with a CRLF",
			def: &rafikiv1.McpDefinition{
				Name: "crlf-header", Method: "http", Url: "https://mcp.example.com/mcp",
				Headers: map[string]string{"X-Note": headerValue + "\r\ninjected"},
			},
			value: headerValue,
		},
		{
			name: "header name that is not a token",
			def: &rafikiv1.McpDefinition{
				Name: "bad-header", Method: "http", Url: "https://mcp.example.com/mcp",
				Headers: map[string]string{headerName: "value"},
			},
			value: headerName,
		},
		{
			name: "env value with a CRLF",
			def: &rafikiv1.McpDefinition{
				Name: "crlf-env", Method: "stdio", Executor: "greyshift", Argv: []string{"hesabu"},
				Env: map[string]string{"LINEAR_TOKEN": envValue + "\r\ninjected"},
			},
			value: envValue,
		},
		{
			name: "env name outside the charset",
			def: &rafikiv1.McpDefinition{
				Name: "bad-env", Method: "stdio", Executor: "greyshift", Argv: []string{"hesabu"},
				Env: map[string]string{envValue: "value"},
			},
			value: envValue,
		},
	} {
		_, err := s.PutMcpDefinition(mcpDefUserCtx(),
			connect.NewRequest(&rafikiv1.PutMcpDefinitionRequest{Definition: tc.def}))
		c.Require().Error(err, "%s: PutMcpDefinition", tc.name)
		c.Eq(connect.CodeInvalidArgument, connect.CodeOf(err), "%s: code", tc.name)
		c.False(strings.Contains(err.Error(), tc.value),
			"%s: error %q must not quote the submitted value", tc.name, err.Error())
	}
	c.Eq(0, f.calls, "an invalid definition must never reach the manager")
}

// TestMcpDefinitionListMapsRowsAndCentral pins the listing shape, including
// that an unset optional stays unset while a set one keeps its value.
func TestMcpDefinitionListMapsRowsAndCentral(t *testing.T) {
	c := assert.NewCollecting(t)
	toolCount := 2
	f := &fakeMcpDefinitions{
		rows: []connectapi.McpDefinitionRow{
			{
				Definition: mcpdefs.Definition{
					Name: "linear-acme", Version: 4, Method: mcpdefs.MethodHTTP,
					URL: "https://mcp.example.com/mcp", ExecutorID: "greyshift-id",
				},
				Executor:  "greyshift",
				ToolCount: &toolCount,
			},
			{
				Definition: mcpdefs.Definition{
					Name: "wiki", Version: 1, Method: mcpdefs.MethodHTTP,
					URL: "https://wiki.example.com/mcp",
				},
			},
		},
		central: []connectapi.McpCentralEntry{
			{Name: "linear-acme", Method: "http", Replaced: true},
			{Name: "hesabu", Method: "stdio", Replaced: false},
		},
	}
	s := &connectapi.Server{}
	s.SetMcpDefinitionManager(f)

	resp, err := s.ListMcpDefinitions(mcpDefUserCtx(), connect.NewRequest(&rafikiv1.ListMcpDefinitionsRequest{}))
	c.Require().NoError(err, "ListMcpDefinitions")
	c.Eq("u1", f.owner, "the manager sees the caller's user id")
	c.Require().Eq(2, len(resp.Msg.GetRows()), "row count")
	c.Eq("linear-acme", resp.Msg.GetRows()[0].GetDefinition().GetName(), "first row name")
	c.Eq("greyshift", resp.Msg.GetRows()[0].GetDefinition().GetExecutor(), "first row executor is the machine name")
	c.True(resp.Msg.GetRows()[0].ToolCount != nil, "first row tool_count presence")
	c.Eq(int32(2), *resp.Msg.GetRows()[0].ToolCount, "first row tool_count value")
	c.True(resp.Msg.GetRows()[0].GetUpdatedAt() == nil, "an unset updated_at stays unset")
	c.True(resp.Msg.GetRows()[0].ExecutorConnected == nil, "an unset executor_connected stays unset")
	c.Eq("wiki", resp.Msg.GetRows()[1].GetDefinition().GetName(), "second row name")
	c.True(resp.Msg.GetRows()[1].ToolCount == nil, "an unset tool_count stays unset")
	c.True(resp.Msg.GetRows()[1].ExecutorConnected == nil, "second row has no executor")
	c.Require().Eq(2, len(resp.Msg.GetCentral()), "central count")
	c.Eq("linear-acme", resp.Msg.GetCentral()[0].GetName(), "first central name")
	c.Eq("http", resp.Msg.GetCentral()[0].GetMethod(), "first central method")
	c.True(resp.Msg.GetCentral()[0].GetReplaced(), "first central replaced")
	c.Eq("hesabu", resp.Msg.GetCentral()[1].GetName(), "second central name")
	c.False(resp.Msg.GetCentral()[1].GetReplaced(), "second central not replaced")
}

// TestMcpDefinitionDeleteAndTest pins the name requirement, the test outcome
// mapping (a failed connection is an answer, not an RPC error) and the error
// mapping for missing, invalid and uncoded manager failures.
func TestMcpDefinitionDeleteAndTest(t *testing.T) {
	c := assert.NewCollecting(t)
	f := &fakeMcpDefinitions{}
	s := &connectapi.Server{}
	s.SetMcpDefinitionManager(f)

	_, err := s.DeleteMcpDefinition(mcpDefUserCtx(),
		connect.NewRequest(&rafikiv1.DeleteMcpDefinitionRequest{}))
	c.Require().Error(err, "delete with empty name")
	c.Eq(connect.CodeInvalidArgument, connect.CodeOf(err), "delete empty name code")
	_, err = s.TestMcpDefinition(mcpDefUserCtx(),
		connect.NewRequest(&rafikiv1.TestMcpDefinitionRequest{}))
	c.Require().Error(err, "test with empty name")
	c.Eq(connect.CodeInvalidArgument, connect.CodeOf(err), "test empty name code")
	c.Eq(0, f.calls, "an empty name must not reach the manager")

	_, err = s.DeleteMcpDefinition(mcpDefUserCtx(),
		connect.NewRequest(&rafikiv1.DeleteMcpDefinitionRequest{Name: "linear-acme"}))
	c.Require().NoError(err, "DeleteMcpDefinition")
	c.Eq("u1", f.owner, "delete passes the caller's user id")
	c.Eq("linear-acme", f.deletedName, "delete passes the name")

	f.testRes = connectapi.McpTestResult{
		OK:    true,
		Tools: []string{"create_issue", "list_issues"},
		Took:  1500 * time.Millisecond,
	}
	resp, err := s.TestMcpDefinition(mcpDefUserCtx(),
		connect.NewRequest(&rafikiv1.TestMcpDefinitionRequest{Name: "linear-acme"}))
	c.Require().NoError(err, "TestMcpDefinition")
	c.Eq("u1", f.owner, "test passes the caller's user id")
	c.Eq("linear-acme", f.testName, "test passes the name")
	c.True(resp.Msg.GetOk(), "ok")
	c.Eq("", resp.Msg.GetError(), "no error on success")
	c.EqDeep([]string{"create_issue", "list_issues"}, resp.Msg.GetTools(), "tools")
	c.Require().NotNil(resp.Msg.GetTook(), "took")
	c.Eq(1500*time.Millisecond, resp.Msg.GetTook().AsDuration(), "took value")

	// A failed connection is an ANSWER: ok false with the reason, no RPC error.
	f.testRes = connectapi.McpTestResult{OK: false, Error: "connection refused but token-free"}
	resp, err = s.TestMcpDefinition(mcpDefUserCtx(),
		connect.NewRequest(&rafikiv1.TestMcpDefinitionRequest{Name: "linear-acme"}))
	c.Require().NoError(err, "a failed connection must not be an RPC error")
	c.False(resp.Msg.GetOk(), "ok false on a failed connection")
	c.Eq("connection refused but token-free", resp.Msg.GetError(), "the failure reason is carried")
	c.Eq(0, len(resp.Msg.GetTools()), "no tools on a failed connection")

	// Missing, invalid and uncoded failures map to their codes; a wrapped
	// sentinel is recognized.
	f.deleteErr = errors.Join(errors.New("context"), connectapi.ErrMcpDefinitionNotFound)
	_, err = s.DeleteMcpDefinition(mcpDefUserCtx(),
		connect.NewRequest(&rafikiv1.DeleteMcpDefinitionRequest{Name: "gone"}))
	c.Eq(connect.CodeNotFound, connect.CodeOf(err), "missing definition")

	f.testErr = connectapi.ErrMcpDefinitionInvalid
	_, err = s.TestMcpDefinition(mcpDefUserCtx(),
		connect.NewRequest(&rafikiv1.TestMcpDefinitionRequest{Name: "bad"}))
	c.Eq(connect.CodeInvalidArgument, connect.CodeOf(err), "invalid definition")

	f.testErr = errors.New("dial tcp 10.0.0.1:5432: refused")
	_, err = s.TestMcpDefinition(mcpDefUserCtx(),
		connect.NewRequest(&rafikiv1.TestMcpDefinitionRequest{Name: "boom"}))
	c.Eq(connect.CodeInternal, connect.CodeOf(err), "uncoded failure is internal")
	c.False(strings.Contains(err.Error(), "10.0.0.1"), "an uncoded failure's text is redacted")
}

// TestSpawnMcpServersTriState pins the wire field's tri-state at the handler:
// absent leaves SpawnParams.MCPServers nil (not stated), a present empty
// StringList is a non-nil empty slice (none), and items are carried in order.
func TestSpawnMcpServersTriState(t *testing.T) {
	for _, tc := range []struct {
		name string
		wire *rafikiv1.StringList
	}{
		{"absent", nil},
		{"present empty", &rafikiv1.StringList{}},
		{"items", &rafikiv1.StringList{Items: []string{"all", "linear-*"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewAborting(t)
			f := &fakeLifecycle{}
			s := connectapi.NewServer(nil)
			s.SetChildLifecycle(f)
			req := &rafikiv1.SpawnRequest{Cwd: "/tmp", McpServers: tc.wire}
			_, err := s.Spawn(mcpDefUserCtx(), connect.NewRequest(req))
			c.Require().NoError(err, "Spawn")
			switch tc.name {
			case "absent":
				c.Nil(f.got.MCPServers, "an absent set must stay nil (not stated)")
			case "present empty":
				c.Require().NotNil(f.got.MCPServers, "a present empty set must stay non-nil")
				c.Eq(0, len(*f.got.MCPServers), "a present empty set means none")
			default:
				c.Require().NotNil(f.got.MCPServers, "a list must arrive non-nil")
				c.EqDeep([]string{"all", "linear-*"}, *f.got.MCPServers, "patterns arrive in order")
			}
		})
	}
}

// TestSpawnMcpServersChildAllowedAndValidated pins field 44 as child-allowed
// and that a malformed pattern is refused InvalidArgument before the lifecycle.
func TestSpawnMcpServersChildAllowedAndValidated(t *testing.T) {
	c := assert.NewAborting(t)
	f := &fakeLifecycle{}
	s := childScopedServer(f)
	req := &rafikiv1.SpawnRequest{Cwd: "/tmp", McpServers: &rafikiv1.StringList{Items: []string{"all"}}}
	_, err := s.Spawn(context.Background(), connect.NewRequest(req))
	c.Require().NoError(err, "child Spawn with mcp_servers refused")
	c.Require().NotNil(f.got.MCPServers, "mcp_servers reached SpawnParams")
	c.EqDeep([]string{"all"}, *f.got.MCPServers, "mcp_servers items")

	f = &fakeLifecycle{}
	s = childScopedServer(f)
	bad := &rafikiv1.SpawnRequest{Cwd: "/tmp", McpServers: &rafikiv1.StringList{Items: []string{"a,b"}}}
	_, err = s.Spawn(context.Background(), connect.NewRequest(bad))
	c.Require().Error(err, "a comma in an MCP server pattern must be refused")
	c.Eq(connect.CodeInvalidArgument, connect.CodeOf(err), "malformed pattern code")
	c.Nil(f.got.MCPServers, "a refused pattern must not reach the lifecycle")
}
