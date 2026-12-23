// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/spf13/cobra"
	"google.golang.org/protobuf/types/known/durationpb"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/gen/rafiki/v1/rafikiv1connect"

	"github.com/multigres/testkit/assert"
)

// fakeMCPDefs is the MCP definition surface with no daemon behind it. It also
// implements ControlHandler so the same double can serve the mounted route,
// where a command's endpoint resolution, bearer and request mapping are real.
type fakeMCPDefs struct {
	rafikiv1connect.UnimplementedControlHandler

	mu        sync.Mutex
	rows      []*rafikiv1.McpDefinitionRow
	central   []*rafikiv1.McpCentralEntry
	putReq    *rafikiv1.PutMcpDefinitionRequest
	putErr    error
	listErr   error
	deleteReq *rafikiv1.DeleteMcpDefinitionRequest
	delErr    error
	testReq   *rafikiv1.TestMcpDefinitionRequest
	testResp  *rafikiv1.TestMcpDefinitionResponse
	testErr   error
	auths     []string
}

func (f *fakeMCPDefs) record(raw connect.AnyRequest) {
	if raw != nil {
		f.auths = append(f.auths, raw.Header().Get("Authorization"))
	}
}

func (f *fakeMCPDefs) PutMcpDefinition(
	_ context.Context, req *connect.Request[rafikiv1.PutMcpDefinitionRequest],
) (*connect.Response[rafikiv1.PutMcpDefinitionResponse], error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.record(req)
	f.putReq = req.Msg
	if f.putErr != nil {
		return nil, f.putErr
	}
	return connect.NewResponse(&rafikiv1.PutMcpDefinitionResponse{Row: &rafikiv1.McpDefinitionRow{
		Definition: req.Msg.GetDefinition(),
		Version:    1,
	}}), nil
}

func (f *fakeMCPDefs) ListMcpDefinitions(
	_ context.Context, req *connect.Request[rafikiv1.ListMcpDefinitionsRequest],
) (*connect.Response[rafikiv1.ListMcpDefinitionsResponse], error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.record(req)
	if f.listErr != nil {
		return nil, f.listErr
	}
	return connect.NewResponse(&rafikiv1.ListMcpDefinitionsResponse{Rows: f.rows, Central: f.central}), nil
}

func (f *fakeMCPDefs) DeleteMcpDefinition(
	_ context.Context, req *connect.Request[rafikiv1.DeleteMcpDefinitionRequest],
) (*connect.Response[rafikiv1.DeleteMcpDefinitionResponse], error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.record(req)
	f.deleteReq = req.Msg
	if f.delErr != nil {
		return nil, f.delErr
	}
	return connect.NewResponse(&rafikiv1.DeleteMcpDefinitionResponse{}), nil
}

func (f *fakeMCPDefs) TestMcpDefinition(
	_ context.Context, req *connect.Request[rafikiv1.TestMcpDefinitionRequest],
) (*connect.Response[rafikiv1.TestMcpDefinitionResponse], error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.record(req)
	f.testReq = req.Msg
	if f.testErr != nil {
		return nil, f.testErr
	}
	resp := f.testResp
	if resp == nil {
		resp = &rafikiv1.TestMcpDefinitionResponse{Ok: true}
	}
	return connect.NewResponse(resp), nil
}

func (f *fakeMCPDefs) lastPut() *rafikiv1.PutMcpDefinitionRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.putReq
}

func (f *fakeMCPDefs) lastDelete() *rafikiv1.DeleteMcpDefinitionRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.deleteReq
}

func (f *fakeMCPDefs) lastTest() *rafikiv1.TestMcpDefinitionRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.testReq
}

// newMCPDefsTestCmd is a bare command carrying the output flags outputOpts
// reads.
func newMCPDefsTestCmd() *cobra.Command {
	cmd := &cobra.Command{Use: "mcp"}
	cmd.Flags().StringP("output", "o", "auto", "")
	cmd.Flags().BoolP("json", "j", false, "")
	cmd.Flags().BoolP("jsonl", "J", false, "")
	cmd.Flags().StringP("color", "c", "auto", "")
	return cmd
}

func withOutputFlags(cmd *cobra.Command) *cobra.Command {
	cmd.Flags().StringP("output", "o", "auto", "")
	cmd.Flags().BoolP("json", "j", false, "")
	cmd.Flags().BoolP("jsonl", "J", false, "")
	cmd.Flags().StringP("color", "c", "auto", "")
	return cmd
}

// parseMCPAdd parses one add invocation's flags through the real command and
// returns the options the RunE would build.
func parseMCPAdd(t *testing.T, argv ...string) (mcpAddOptions, error) {
	t.Helper()
	cmd := newMCPAddCmd()
	assert.NewAborting(t).NoError(cmd.ParseFlags(argv), "ParseFlags(%v)", argv)
	return mcpAddOptionsFromFlags(cmd, cmd.Flags().Args())
}

func TestMCPAddHTTPDefinitionSavesThenReportsToolCount(t *testing.T) {
	c := assert.NewAborting(t)
	opts, err := parseMCPAdd(t,
		"linear-acme",
		"--url", "https://mcp.linear.app/mcp",
		"--header", "Authorization=Bearer {secret:linear-acme.token}",
		"--header", "X-Note=a=b")
	c.Require().NoError(err, "parse add")

	f := &fakeMCPDefs{testResp: &rafikiv1.TestMcpDefinitionResponse{
		Ok:    true,
		Tools: []string{"create_issue", "list_issues"},
	}}
	cmd := withOutputFlags(newMCPAddCmd())
	var stdout, stderr bytes.Buffer
	cmd.SetOut(&stdout)
	cmd.SetErr(&stderr)
	c.Require().NoError(mcpAdd(cmd, f, opts), "mcpAdd")
	c.Eq("saved linear-acme (2 tools)\n", stdout.String(), "stdout")
	c.Eq("", stderr.String(), "stderr")

	def := f.lastPut().GetDefinition()
	c.Require().NotNil(def, "no PutMcpDefinition reached the daemon")
	c.Eq("linear-acme", def.GetName(), "name")
	c.Eq("http", def.GetMethod(), "method")
	c.Eq("https://mcp.linear.app/mcp", def.GetUrl(), "url")
	c.Eq("a=b", def.GetHeaders()["X-Note"], "a header value splits at the first =")
	c.Eq("Bearer {secret:linear-acme.token}", def.GetHeaders()["Authorization"], "header value")
	c.Eq(0, len(def.GetArgv()), "http has no argv")
	c.Eq("linear-acme", f.lastTest().GetName(), "TestMcpDefinition name")
}

func TestMCPAddStdioDefinitionCarriesExecutorEnvAndArgv(t *testing.T) {
	c := assert.NewAborting(t)
	opts, err := parseMCPAdd(t,
		"hesabu", "--executor", "greyshift", "--env", "TOKEN={secret:hesabu.token}",
		"--", "hesabu", "mcp", "--stdio")
	c.Require().NoError(err, "parse add")
	c.Eq("hesabu", opts.name, "name")
	c.EqDeep([]string{"hesabu", "mcp", "--stdio"}, opts.argv, "command after --")

	f := &fakeMCPDefs{testResp: &rafikiv1.TestMcpDefinitionResponse{
		Ok:    true,
		Tools: []string{"query"},
	}}
	cmd := withOutputFlags(newMCPAddCmd())
	var stdout, stderr bytes.Buffer
	cmd.SetOut(&stdout)
	cmd.SetErr(&stderr)
	c.Require().NoError(mcpAdd(cmd, f, opts), "mcpAdd")
	c.Eq("saved hesabu (1 tools)\n", stdout.String(), "stdout")
	c.Eq("", stderr.String(), "stderr")

	def := f.lastPut().GetDefinition()
	c.Eq("stdio", def.GetMethod(), "method")
	c.EqDeep([]string{"hesabu", "mcp", "--stdio"}, def.GetArgv(), "argv")
	c.Eq("greyshift", def.GetExecutor(), "executor")
	c.Eq("{secret:hesabu.token}", def.GetEnv()["TOKEN"], "env")
	c.Eq("", def.GetUrl(), "stdio has no url")
}

func TestMCPAddFailedTestPrintsWarningToStderrAndSucceeds(t *testing.T) {
	c := assert.NewAborting(t)
	opts := mcpAddOptions{name: "linear-acme", url: "https://mcp.linear.app/mcp"}
	f := &fakeMCPDefs{testResp: &rafikiv1.TestMcpDefinitionResponse{
		Ok:    false,
		Error: `401 from linear-acme: run: rafiki mcp login linear-acme`,
		Took:  durationpb.New(1500 * time.Millisecond),
	}}
	cmd := withOutputFlags(newMCPAddCmd())
	var stdout, stderr bytes.Buffer
	cmd.SetOut(&stdout)
	cmd.SetErr(&stderr)
	c.Require().NoError(mcpAdd(cmd, f, opts), "a failed test is a warning, not a command failure")
	c.Eq("", stdout.String(), "a failed test prints no success line")
	c.StrContains(stderr.String(),
		"saved linear-acme, but it did not connect: 401 from linear-acme: run: rafiki mcp login linear-acme",
		"stderr names the saved definition and the daemon's error unchanged")
	c.StrContains(stderr.String(), "\n", "the warning ends with a newline")
}

func TestMCPAddTestRPCErrorIsAlsoAWarning(t *testing.T) {
	c := assert.NewAborting(t)
	opts := mcpAddOptions{name: "linear-acme", url: "https://mcp.linear.app/mcp"}
	f := &fakeMCPDefs{testErr: errors.New("connection reset")}
	cmd := withOutputFlags(newMCPAddCmd())
	var stdout, stderr bytes.Buffer
	cmd.SetOut(&stdout)
	cmd.SetErr(&stderr)
	c.Require().NoError(mcpAdd(cmd, f, opts), "mcpAdd")
	c.Eq("", stdout.String(), "stdout")
	c.StrContains(stderr.String(), "saved linear-acme, but it did not connect: connection reset", "stderr")
}

func TestMCPAddNoTestSkipsTheConnectionTest(t *testing.T) {
	c := assert.NewAborting(t)
	opts := mcpAddOptions{name: "linear-acme", url: "https://mcp.linear.app/mcp", noTest: true}
	f := &fakeMCPDefs{}
	cmd := withOutputFlags(newMCPAddCmd())
	var stdout, stderr bytes.Buffer
	cmd.SetOut(&stdout)
	cmd.SetErr(&stderr)
	c.Require().NoError(mcpAdd(cmd, f, opts), "mcpAdd")
	c.Eq("saved linear-acme\n", stdout.String(), "stdout")
	c.Eq("", stderr.String(), "stderr")
	c.Nil(f.lastTest(), "--no-test must not call TestMcpDefinition")
}

func TestMCPAddNeedsExactlyOneOfURLAndCommand(t *testing.T) {
	c := assert.NewAborting(t)
	for _, tc := range []struct {
		name string
		argv []string
		want string
	}{
		{"neither", []string{"linear-acme"}, "give --url"},
		{"both", []string{"linear-acme", "--url", "https://x.example/mcp", "--", "cmd"}, "not both"},
	} {
		_, err := parseMCPAdd(t, tc.argv...)
		c.Require().Error(err, "%s: nil error", tc.name)
		c.StrContains(err.Error(), tc.want, "%s: error = %v", tc.name, err)
	}
}

func TestMCPAddPairsSplitAtFirstEqualsAndNeverQuoteValues(t *testing.T) {
	c := assert.NewAborting(t)

	pairs, err := mcpDefsPairs("--header", []string{"X-Note=a=b=c", "Authorization=Bearer {secret:a.b}"})
	c.Require().NoError(err, "mcpDefsPairs")
	c.Eq("a=b=c", pairs["X-Note"], "split at the first =")
	c.Eq("Bearer {secret:a.b}", pairs["Authorization"], "value")

	_, err = mcpDefsPairs("--header", []string{"Bearer secret-token"})
	c.Require().Error(err, "a spec with no = must be refused")
	c.StrContains(err.Error(), "--header", "error = %v", err)
	c.NotStrContains(err.Error(), "secret-token", "the error must not quote the value")

	_, err = mcpDefsPairs("--env", []string{"=value"})
	c.Require().Error(err, "an empty name is refused")
	c.StrContains(err.Error(), "name must not be empty", "error = %v", err)

	_, err = mcpDefsPairs("--header", []string{"X-A=1", "X-A=2"})
	c.Require().Error(err, "a repeated name is refused")
	c.StrContains(err.Error(), "more than once", "error = %v", err)

	none, err := mcpDefsPairs("--header", nil)
	c.Require().NoError(err, "no pairs")
	c.Nil(none, "no pairs yields nil")
}

func TestMCPAddSurfacesAServerValidationErrorUnchanged(t *testing.T) {
	c := assert.NewAborting(t)
	opts := mcpAddOptions{name: "hesabu", argv: []string{"hesabu", "mcp", "--stdio"}}
	serverErr := connect.NewError(connect.CodeInvalidArgument,
		errors.New(`mcp definition "hesabu": a stdio server needs an executor: without one it would run on the daemon host`))
	f := &fakeMCPDefs{putErr: serverErr}
	cmd := withOutputFlags(newMCPAddCmd())
	err := mcpAdd(cmd, f, opts)
	c.Require().Error(err, "a refused put must fail the command")
	c.Eq(connect.CodeInvalidArgument, connect.CodeOf(err), "the Connect code is preserved")
	c.Eq(serverErr.Error(), err.Error(), "the server's refusal is printed unchanged")
	c.Nil(f.lastTest(), "a refused put must not test")
}

func TestMCPListRendersColumnsStatesAndCentralEntries(t *testing.T) {
	c := assert.NewAborting(t)
	toolCount := int32(12)
	connected := true
	offline := false
	res := &rafikiv1.ListMcpDefinitionsResponse{
		Rows: []*rafikiv1.McpDefinitionRow{
			{
				Definition: &rafikiv1.McpDefinition{
					Name: "linear-acme", Method: "http", Url: "https://mcp.linear.app/mcp",
					Headers: map[string]string{"Authorization": "Bearer {secret:linear-acme.token}"},
				},
				ToolCount: &toolCount, ExecutorConnected: &connected,
			},
			{
				Definition: &rafikiv1.McpDefinition{
					Name: "hesabu", Method: "stdio", Executor: "greyshift",
					Env: map[string]string{"TOKEN": "{secret:hesabu.token}"},
				},
				ExecutorConnected: &connected,
			},
			{
				Definition: &rafikiv1.McpDefinition{
					Name: "wiki", Method: "http", Url: "http://localhost:9000/mcp", Executor: "greyshift",
				},
				ToolCount: &toolCount, ExecutorConnected: &offline,
			},
		},
		Central: []*rafikiv1.McpCentralEntry{
			{Name: "github", Method: "http"},
			{Name: "linear_acme", Method: "http", Replaced: true},
		},
	}

	var out bytes.Buffer
	c.Require().NoError(emitMCPDefinitionList(&out, res, outputAuto, false), "emit list")
	table := out.String()
	for _, want := range []string{
		"NAME", "METHOD", "WHERE", "TOOLS", "STATE",
		"linear-acme", "mcp.linear.app", "12", "ok",
		"hesabu", "greyshift", "never connected",
		"wiki", "localhost:9000", "executor offline",
		"github", "central",
		"linear_acme", "central, replaced",
	} {
		c.StrContains(table, want, "table missing %q:\n%s", want, table)
	}
	c.NotStrContains(table, "Bearer", "the table must not print a header value:\n%s", table)
	c.NotStrContains(table, "secret:", "the table must not print a reference value:\n%s", table)
	c.NotStrContains(table, "TOKEN", "the table must not print an env name:\n%s", table)
}

func TestMCPListJSONReturnsTheResponseMessage(t *testing.T) {
	c := assert.NewAborting(t)
	row := &rafikiv1.McpDefinitionRow{
		Definition: &rafikiv1.McpDefinition{
			Name: "linear-acme", Method: "http", Url: "https://mcp.linear.app/mcp",
			Headers: map[string]string{"Authorization": "Bearer {secret:linear-acme.token}"},
		},
		Version: 3,
	}
	res := &rafikiv1.ListMcpDefinitionsResponse{
		Rows:    []*rafikiv1.McpDefinitionRow{row},
		Central: []*rafikiv1.McpCentralEntry{{Name: "github", Method: "http", Replaced: true}},
	}

	var out bytes.Buffer
	c.Require().NoError(emitMCPDefinitionList(&out, res, outputJSON, false), "emit list json")
	var doc map[string]any
	c.Require().NoError(json.Unmarshal(out.Bytes(), &doc), "json does not parse:\n%s", out.String())
	rows, ok := doc["rows"].([]any)
	c.Require().True(ok && len(rows) == 1, "rows = %v", doc["rows"])
	def := rows[0].(map[string]any)["definition"].(map[string]any)
	headers := def["headers"].(map[string]any)
	c.Eq("Bearer {secret:linear-acme.token}", headers["Authorization"],
		"-j returns the response message, whose header value is the reference")
	central := doc["central"].([]any)
	c.Eq(true, central[0].(map[string]any)["replaced"], "central replaced flag survives")

	var lines bytes.Buffer
	c.Require().NoError(emitMCPDefinitionList(&lines, res, outputJSONL, false), "emit list jsonl")
	c.Eq(1, strings.Count(lines.String(), "\n"), "-J writes one compact record per line")
}

func TestMCPListCallsTheRPCAndUsesItsResponse(t *testing.T) {
	c := assert.NewAborting(t)
	f := &fakeMCPDefs{rows: []*rafikiv1.McpDefinitionRow{{
		Definition: &rafikiv1.McpDefinition{Name: "linear-acme", Method: "http", Url: "https://mcp.linear.app/mcp"},
	}}}
	cmd := newMCPDefsTestCmd()
	var out bytes.Buffer
	cmd.SetOut(&out)
	c.Require().NoError(mcpList(cmd, f), "mcpList")
	c.StrContains(out.String(), "linear-acme", "the listing prints the row")

	f.listErr = errors.New("boom")
	c.Require().Error(mcpList(cmd, f), "a listing failure must fail the command")
}

func TestMCPTestPrintsToolsAndTimeAndFailsNonZero(t *testing.T) {
	c := assert.NewAborting(t)
	f := &fakeMCPDefs{testResp: &rafikiv1.TestMcpDefinitionResponse{
		Ok:    true,
		Tools: []string{"create_issue", "list_issues"},
		Took:  durationpb.New(1500 * time.Millisecond),
	}}
	cmd := newMCPDefsTestCmd()
	var stdout bytes.Buffer
	cmd.SetOut(&stdout)
	c.Require().NoError(mcpTest(cmd, f, "linear-acme"), "mcpTest")
	out := stdout.String()
	c.StrContains(out, "create_issue", "tool names")
	c.StrContains(out, "list_issues", "tool names")
	c.StrContains(out, "1.5s", "the time taken")
	c.StrContains(out, "(2 tools)", "the tool count")
}

func TestMCPTestFailureReturnsAnErrorWithTheDaemonsText(t *testing.T) {
	c := assert.NewAborting(t)
	f := &fakeMCPDefs{testResp: &rafikiv1.TestMcpDefinitionResponse{
		Ok:    false,
		Error: "connection refused",
		Took:  durationpb.New(250 * time.Millisecond),
	}}
	cmd := newMCPDefsTestCmd()
	var stdout bytes.Buffer
	cmd.SetOut(&stdout)
	err := mcpTest(cmd, f, "linear-acme")
	c.Require().Error(err, "a failed test must exit non-zero")
	c.StrContains(err.Error(), "linear-acme", "error names the definition: %v", err)
	c.StrContains(err.Error(), "250ms", "error names the time taken: %v", err)
	c.StrContains(err.Error(), "connection refused", "error carries the daemon's text: %v", err)
	c.Eq("", stdout.String(), "a failed human test prints no success line")
}

func TestMCPTestJSONWritesTheResponseAndStillFailsNonZero(t *testing.T) {
	c := assert.NewAborting(t)
	f := &fakeMCPDefs{testResp: &rafikiv1.TestMcpDefinitionResponse{
		Ok:    false,
		Error: "connection refused",
		Took:  durationpb.New(250 * time.Millisecond),
	}}
	cmd := newMCPDefsTestCmd()
	c.Require().NoError(cmd.Flags().Set("json", "true"), "set -j")
	var stdout bytes.Buffer
	cmd.SetOut(&stdout)
	err := mcpTest(cmd, f, "linear-acme")
	c.Require().Error(err, "a failed test must still exit non-zero in JSON mode")
	var doc map[string]any
	c.Require().NoError(json.Unmarshal(stdout.Bytes(), &doc), "-j output does not parse:\n%s", stdout.String())
	c.Eq("connection refused", doc["error"], "the response message is printed")
}

func TestMCPRmPrintsNoPromptAndKeepsRunningAgents(t *testing.T) {
	c := assert.NewAborting(t)
	f := &fakeMCPDefs{}
	cmd := newMCPDefsTestCmd()
	var stdout bytes.Buffer
	cmd.SetOut(&stdout)
	c.Require().NoError(mcpRemove(cmd, f, "linear-acme"), "mcpRemove")
	c.Eq("removed linear-acme; running agents keep it until they reconnect\n",
		stdout.String(), "stdout")
	c.Eq("linear-acme", f.lastDelete().GetName(), "DeleteMcpDefinition name")
}

// serveMCPDefsScratch isolates the profile environment and serves f on the
// socket newConnectEndpoint dials, so the commands' endpoint resolution and the
// wire mapping are real.
func serveMCPDefsScratch(t *testing.T, f *fakeMCPDefs) {
	t.Helper()
	c := assert.NewAborting(t)
	isolateProfiles(t)
	resetProfileCache()

	dir, err := os.MkdirTemp("", "rafiki-mcpdefs")
	c.Require().NoError(err, "MkdirTemp")
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	sock := filepath.Join(dir, "controller.sock")

	path, handler := rafikiv1connect.NewControlHandler(f)
	serveConnectOnUnixSocket(t, sock, path, handler)
	writeTokenedProfile(t, sock, "rfk_mcpdefs")
}

func TestMCPListRunsOverTheConnectPlane(t *testing.T) {
	c := assert.NewAborting(t)
	f := &fakeMCPDefs{
		rows: []*rafikiv1.McpDefinitionRow{{
			Definition: &rafikiv1.McpDefinition{Name: "linear-acme", Method: "http", Url: "https://mcp.linear.app/mcp"},
		}},
		central: []*rafikiv1.McpCentralEntry{{Name: "github", Method: "http"}},
	}
	serveMCPDefsScratch(t, f)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	root, stdout, stderr := mcpCLIRoot(t, ctx, strings.NewReader(""), "mcp", "ls", "-j")
	c.Require().NoError(root.Execute(), "mcp ls -j:\n%s", stderr.String())
	var doc map[string]any
	c.Require().NoError(json.Unmarshal(stdout.Bytes(), &doc), "output is not JSON:\n%s", stdout.String())
	rows := doc["rows"].([]any)
	c.Eq("linear-acme", rows[0].(map[string]any)["definition"].(map[string]any)["name"], "row name")
}

func TestMCPAddRunsOverTheConnectPlane(t *testing.T) {
	c := assert.NewAborting(t)
	f := &fakeMCPDefs{testResp: &rafikiv1.TestMcpDefinitionResponse{
		Ok:    true,
		Tools: []string{"create_issue", "list_issues"},
	}}
	serveMCPDefsScratch(t, f)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	root, stdout, stderr := mcpCLIRoot(t, ctx, strings.NewReader(""), "mcp", "add", "linear-acme",
		"--url", "https://mcp.linear.app/mcp",
		"--header", "Authorization=Bearer {secret:linear-acme.token}")
	c.Require().NoError(root.Execute(), "mcp add:\n%s", stderr.String())
	c.Eq("saved linear-acme (2 tools)\n", stdout.String(), "stdout")
	c.Eq("linear-acme", f.lastPut().GetDefinition().GetName(), "the definition reached the daemon")
	c.Eq("Bearer {secret:linear-acme.token}",
		f.lastPut().GetDefinition().GetHeaders()["Authorization"], "the header reference reached the daemon")
}
