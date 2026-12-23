// SPDX-License-Identifier: Apache-2.0

package main

// The definition verbs of `rafiki mcp`: add, ls, test and rm drive the
// per-user MCP definition RPCs. Like cmd_secret.go, every verb resolves its
// endpoint through newConnectEndpoint and is written against a narrow client
// interface so the flag handling, the request shape and the rendering are
// testable against a fake, with no daemon and no dial.
//
// No verb here prints a header or environment value: the table shows the name,
// method, where, tool count and connection state, and -j/-J return the response
// message, whose header and env values are secret references.

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/url"
	"strconv"
	"strings"
	"time"

	"connectrpc.com/connect"
	"github.com/spf13/cobra"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/profile"
	"go.graveland.dev/rafiki/pkg/secrets"
	"go.graveland.dev/rafiki/pkg/table"
)

// mcpDefsClient is the slice of the Connect client the definition verbs use.
// Narrow on purpose: it is what makes the flag handling, the request and the
// output testable against a fake, with no daemon and no dial.
type mcpDefsClient interface {
	PutMcpDefinition(context.Context, *connect.Request[rafikiv1.PutMcpDefinitionRequest]) (*connect.Response[rafikiv1.PutMcpDefinitionResponse], error)
	ListMcpDefinitions(context.Context, *connect.Request[rafikiv1.ListMcpDefinitionsRequest]) (*connect.Response[rafikiv1.ListMcpDefinitionsResponse], error)
	DeleteMcpDefinition(context.Context, *connect.Request[rafikiv1.DeleteMcpDefinitionRequest]) (*connect.Response[rafikiv1.DeleteMcpDefinitionResponse], error)
	TestMcpDefinition(context.Context, *connect.Request[rafikiv1.TestMcpDefinitionRequest]) (*connect.Response[rafikiv1.TestMcpDefinitionResponse], error)
}

func newMCPListCmd() *cobra.Command {
	return &cobra.Command{
		Use:     "list",
		Aliases: []string{"ls"},
		Short:   "List your MCP server definitions and the central entries",
		Long: `List your MCP server definitions with their method, where they are reached,
cached tool count and connection state, then the daemon's central mcp.json
entries as METHOD/NAME only.

STATE is ok (a connection has succeeded with the current configuration), never
connected (no connection has succeeded yet), or executor offline (the
definition names an executor that is not connected). A central entry's STATE is
central, or central, replaced when one of your definitions replaces it.

Header and environment values are never printed as values: they are secret
references. -j returns the response message in full.`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			ep, err := newConnectEndpoint(cmd)
			if err != nil {
				return err
			}
			return mcpList(cmd, ep.control())
		},
	}
}

func mcpList(cmd *cobra.Command, c mcpDefsClient) error {
	resp, err := c.ListMcpDefinitions(cmdCtx(cmd),
		connect.NewRequest(&rafikiv1.ListMcpDefinitionsRequest{}))
	if err != nil {
		return err
	}
	mode, useColor, err := outputOpts(cmd)
	if err != nil {
		return err
	}
	return emitMCPDefinitionList(cmd.OutOrStdout(), resp.Msg, mode, useColor)
}

// emitMCPDefinitionList writes list's output in the resolved mode: the
// response message's canonical protojson for -j/-J, a NAME/METHOD/WHERE/TOOLS/
// STATE table otherwise. Definitions come first, in the daemon's order, then
// the central entries.
func emitMCPDefinitionList(w io.Writer, res *rafikiv1.ListMcpDefinitionsResponse, mode outputMode, useColor bool) error {
	if mode == outputJSON || mode == outputJSONL {
		return emitProto(w, res, mode)
	}
	tb := table.New(w, table.Options{Color: useColor})
	tb.Header(dimHeader(useColor, "NAME", "METHOD", "WHERE", "TOOLS", "STATE")...)
	for _, row := range res.GetRows() {
		tb.Row(mcpDefinitionCells(row)...)
	}
	for _, c := range res.GetCentral() {
		state := "central"
		if c.GetReplaced() {
			state = "central, replaced"
		}
		tb.Row(c.GetName(), c.GetMethod(), "-", "-", state)
	}
	return tb.Render()
}

// mcpDefinitionCells renders one definition row: name, method, where, cached
// tool count and connection state. Never a header or env value.
func mcpDefinitionCells(row *rafikiv1.McpDefinitionRow) []string {
	def := row.GetDefinition()
	return []string{
		def.GetName(),
		def.GetMethod(),
		mcpWhereCell(row),
		mcpToolsCell(row),
		mcpStateCell(row),
	}
}

// mcpWhereCell names where the server is reached: the URL host when the
// definition has a URL, else the executor's machine name.
func mcpWhereCell(row *rafikiv1.McpDefinitionRow) string {
	def := row.GetDefinition()
	if raw := def.GetUrl(); raw != "" {
		if u, err := url.Parse(raw); err == nil && u.Host != "" {
			return u.Host
		}
		return raw
	}
	return defaultDash(def.GetExecutor())
}

// mcpToolsCell shows the cached tool count, or "-" when no connection has
// succeeded with the current configuration.
func mcpToolsCell(row *rafikiv1.McpDefinitionRow) string {
	if row.ToolCount == nil {
		return "-"
	}
	return strconv.Itoa(int(*row.ToolCount))
}

// mcpStateCell derives the definition's connection state. An offline executor
// is checked first: a cached tool list from before the executor dropped still
// cannot be used now.
func mcpStateCell(row *rafikiv1.McpDefinitionRow) string {
	if row.ExecutorConnected != nil && !*row.ExecutorConnected {
		return "executor offline"
	}
	if row.ToolCount == nil {
		return "never connected"
	}
	return "ok"
}

func newMCPAddCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "add <name>",
		Short: "Create or replace one MCP server definition and test the connection",
		Long: `Create or replace one of your MCP server definitions. Give EITHER a URL
(an http server) OR a command after -- (a stdio server, which must name an
executor and never runs on the daemon host). An existing definition of the same
name is replaced.

Header and environment values are secret REFERENCES, never values:

  rafiki mcp add linear-acme --url https://mcp.linear.app/mcp \
      --header 'Authorization=Bearer {secret:linear-acme.token}'
  rafiki mcp add hesabu --executor greyshift \
      --env 'TOKEN={secret:hesabu.token}' -- hesabu mcp --stdio

--header and --env repeat and split at the first '='. After saving, the
definition is connected once and the tool count is printed; a failed connection
is a warning and the definition is kept. A server refusing the token names the
matching 'rafiki mcp login'. --no-test skips the connection test.`,
		Args: cobra.MinimumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			opts, err := mcpAddOptionsFromFlags(cmd, args)
			if err != nil {
				return err
			}
			ep, err := newConnectEndpoint(cmd)
			if err != nil {
				return err
			}
			return mcpAdd(cmd, ep.control(), opts)
		},
	}
	cmd.Flags().String("url", "", "http server URL")
	cmd.Flags().String("executor", "", "executor machine name or id; required for a stdio command")
	cmd.Flags().StringArray("header", nil, "http header as NAME=VALUE (repeatable)")
	cmd.Flags().StringArray("env", nil, "stdio environment variable as NAME=VALUE (repeatable)")
	cmd.Flags().Bool("no-test", false, "save without trying to connect")
	return cmd
}

// mcpAddOptions is one `mcp add` as the caller wrote it.
type mcpAddOptions struct {
	name     string
	url      string
	executor string
	headers  map[string]string
	env      map[string]string
	argv     []string
	noTest   bool
}

// mcpAddOptionsFromFlags reads one add invocation. Exactly one of --url and a
// command after -- is required; the command is args[1:], after the name.
func mcpAddOptionsFromFlags(cmd *cobra.Command, args []string) (mcpAddOptions, error) {
	o := mcpAddOptions{name: args[0], argv: append([]string{}, args[1:]...)}
	o.url, _ = cmd.Flags().GetString("url")
	o.executor, _ = cmd.Flags().GetString("executor")
	o.noTest, _ = cmd.Flags().GetBool("no-test")
	if o.url != "" && len(o.argv) > 0 {
		return o, errors.New("give either --url or a command after --, not both")
	}
	if o.url == "" && len(o.argv) == 0 {
		return o, errors.New("give --url <url>, or a command after --")
	}
	headerSpecs, _ := cmd.Flags().GetStringArray("header")
	headers, err := mcpDefsPairs("--header", headerSpecs)
	if err != nil {
		return o, err
	}
	o.headers = headers
	envSpecs, _ := cmd.Flags().GetStringArray("env")
	env, err := mcpDefsPairs("--env", envSpecs)
	if err != nil {
		return o, err
	}
	o.env = env
	return o, nil
}

// mcpDefsPairs parses repeated NAME=VALUE specs, splitting each at the FIRST
// '=', so a value may itself contain '='. A name given twice is refused rather
// than silently overwriting the first value; the message never quotes a value.
func mcpDefsPairs(flagName string, specs []string) (map[string]string, error) {
	if len(specs) == 0 {
		return nil, nil
	}
	out := make(map[string]string, len(specs))
	for _, spec := range specs {
		name, value, ok := strings.Cut(spec, "=")
		if !ok {
			return nil, fmt.Errorf("%s: want NAME=VALUE (split at the first =)", flagName)
		}
		if name == "" {
			return nil, fmt.Errorf("%s: the name must not be empty", flagName)
		}
		if _, dup := out[name]; dup {
			return nil, fmt.Errorf("%s: %q is given more than once", flagName, name)
		}
		out[name] = value
	}
	return out, nil
}

// mcpAddDefinition shapes the request from the caller's flags. The method is
// chosen by which of --url and a command was given; every field the caller set
// travels, so the daemon's rules (a stdio server needs an executor, an http
// server takes no env, a stdio server takes no headers) are the refusal.
func mcpAddDefinition(o mcpAddOptions) *rafikiv1.McpDefinition {
	method := "http"
	if o.url == "" {
		method = "stdio"
	}
	return &rafikiv1.McpDefinition{
		Name:     o.name,
		Method:   method,
		Url:      o.url,
		Argv:     o.argv,
		Executor: o.executor,
		Headers:  o.headers,
		Env:      o.env,
	}
}

// mcpAdd saves the definition, then tests it unless --no-test. A failed test is
// a warning on stderr and exits 0: the definition is stored either way.
func mcpAdd(cmd *cobra.Command, c mcpDefsClient, o mcpAddOptions) error {
	def := mcpAddDefinition(o)
	if _, err := c.PutMcpDefinition(cmdCtx(cmd),
		connect.NewRequest(&rafikiv1.PutMcpDefinitionRequest{Definition: def})); err != nil {
		return err
	}
	if o.noTest {
		fmt.Fprintf(cmd.OutOrStdout(), "saved %s\n", o.name)
		return nil
	}
	res, err := testMCPDefinition(cmdCtx(cmd), c, o.name)
	if err != nil {
		fmt.Fprintf(cmd.ErrOrStderr(), "saved %s, but it did not connect: %v\n", o.name, err)
		return nil
	}
	if !res.GetOk() {
		fmt.Fprintf(cmd.ErrOrStderr(), "saved %s, but it did not connect: %s\n", o.name, mcpTestFailureText(res))
		return nil
	}
	fmt.Fprintf(cmd.OutOrStdout(), "saved %s (%d tools)\n", o.name, len(res.GetTools()))
	return nil
}

func testMCPDefinition(ctx context.Context, c mcpDefsClient, name string) (*rafikiv1.TestMcpDefinitionResponse, error) {
	resp, err := c.TestMcpDefinition(ctx,
		connect.NewRequest(&rafikiv1.TestMcpDefinitionRequest{Name: name}))
	if err != nil {
		return nil, err
	}
	return resp.Msg, nil
}

// mcpTestFailureText is the error a failed test carries. The daemon's answer
// already names the fix (for a refused token, the matching `rafiki mcp login`);
// it is printed unchanged.
func mcpTestFailureText(res *rafikiv1.TestMcpDefinitionResponse) string {
	if msg := res.GetError(); msg != "" {
		return msg
	}
	return "the connection failed"
}

func newMCPTestCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "test <name>",
		Short: "Connect to one of your MCP definitions and list its tools",
		Long: `Connect to one of your MCP definitions once, print the tool names and the
time the connection took, and save the tool list for the next spawn. Exits
non-zero when the connection fails. -j/-J return the TestMcpDefinition response
message instead.`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			ep, err := newConnectEndpoint(cmd)
			if err != nil {
				return err
			}
			return mcpTest(cmd, ep.control(), args[0])
		},
	}
	cmd.ValidArgsFunction = completeMCPDefinitionNames
	return cmd
}

// mcpTest runs one test connection. A failed connection is an error (exit 1);
// -j/-J still write the response message to stdout before the error returns.
func mcpTest(cmd *cobra.Command, c mcpDefsClient, name string) error {
	res, err := testMCPDefinition(cmdCtx(cmd), c, name)
	if err != nil {
		return err
	}
	mode, _, err := outputOpts(cmd)
	if err != nil {
		return err
	}
	if err := emitMCPTest(cmd.OutOrStdout(), name, res, mode); err != nil {
		return err
	}
	if !res.GetOk() {
		return mcpTestError(name, res)
	}
	return nil
}

// emitMCPTest writes test's output: the response message's canonical protojson
// for -j/-J, a connected line naming the time and tool count followed by one
// tool name per line otherwise. A failed connection returns the error instead
// of printing a human line.
func emitMCPTest(w io.Writer, name string, res *rafikiv1.TestMcpDefinitionResponse, mode outputMode) error {
	if mode == outputJSON || mode == outputJSONL {
		return emitProto(w, res, mode)
	}
	if !res.GetOk() {
		return mcpTestError(name, res)
	}
	fmt.Fprintf(w, "%s: connected in %s (%d tools)\n",
		name, mcpTookText(res.GetTook().AsDuration()), len(res.GetTools()))
	for _, tool := range res.GetTools() {
		fmt.Fprintf(w, "  %s\n", tool)
	}
	return nil
}

// mcpTestError is test's failure: the daemon's message, unchanged, with the
// time the attempt took.
func mcpTestError(name string, res *rafikiv1.TestMcpDefinitionResponse) error {
	return fmt.Errorf("%s did not connect after %s: %s",
		name, mcpTookText(res.GetTook().AsDuration()), mcpTestFailureText(res))
}

// mcpTookText renders the connection time: milliseconds under a second, then
// fmtDur's seconds form.
func mcpTookText(d time.Duration) string {
	if d < time.Second {
		return d.Round(time.Millisecond).String()
	}
	return fmtDur(d)
}

func newMCPRmCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:     "rm <name>",
		Aliases: []string{"remove", "delete"},
		Short:   "Delete one of your MCP server definitions",
		Long: `Delete one of your MCP definitions. There is no prompt. A running agent
keeps the definition it started with until its next rebuild (compaction,
/clear or resume); its next connection after this command is refused.`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			ep, err := newConnectEndpoint(cmd)
			if err != nil {
				return err
			}
			return mcpRemove(cmd, ep.control(), args[0])
		},
	}
	cmd.ValidArgsFunction = completeMCPDefinitionNames
	return cmd
}

func mcpRemove(cmd *cobra.Command, c mcpDefsClient, name string) error {
	if _, err := c.DeleteMcpDefinition(cmdCtx(cmd),
		connect.NewRequest(&rafikiv1.DeleteMcpDefinitionRequest{Name: name})); err != nil {
		return err
	}
	fmt.Fprintf(cmd.OutOrStdout(), "removed %s; running agents keep it until they reconnect\n", name)
	return nil
}

// completeMCPDefinitionNames completes one of the caller's definition names for
// mcp test and mcp rm. It never exits, never prints, and cannot block past
// completionDeadline: every failure degrades to "no candidates".
func completeMCPDefinitionNames(cmd *cobra.Command, args []string, toComplete string) ([]string, cobra.ShellCompDirective) {
	if len(args) > 0 {
		return nil, cobra.ShellCompDirectiveNoFileComp
	}
	return filterByPrefix(completionMCPServers(cmd, false), toComplete), cobra.ShellCompDirectiveNoFileComp
}

// parseMCPServersValue reads a --mcp-servers value into the tri-state set
// profile.ParseMCPServers returns: "all" is nil (the whole set, no narrowing),
// "none" is a non-nil empty set, and a list is those patterns. A blank value
// is refused: an omitted flag already means "not stated".
func parseMCPServersValue(flagName, raw string) (*[]string, error) {
	if strings.TrimSpace(raw) == "" {
		return nil, fmt.Errorf(`%s needs a value: pass a name, a glob, "all", or "none" for the empty set`, flagName)
	}
	set, err := profile.ParseMCPServers(raw)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", flagName, err)
	}
	return set, nil
}

// mcpServersProfileValue is the profile `mcp_servers` string for a parsed set:
// "all" stores the empty (unset) key, "none" stores "none", and a list is
// joined with commas.
func mcpServersProfileValue(set *[]string) string {
	if set == nil {
		return ""
	}
	if len(*set) == 0 {
		return "none"
	}
	return strings.Join(*set, ",")
}

// formatMCPServersSet renders a parsed set for confirmation output: "all" for
// nil, "none" for the empty set, and the patterns joined with commas.
func formatMCPServersSet(set *[]string) string {
	if set == nil {
		return secrets.LiteralPattern
	}
	if len(*set) == 0 {
		return "none"
	}
	return strings.Join(*set, ",")
}

// profileMCPServerSet reads a profile's `mcp_servers` key with the shared
// parser, so create and the profile manifest cannot read the key differently.
func profileMCPServerSet(p profile.Resolved) (*[]string, error) {
	set, err := profile.ParseMCPServers(p.MCPServers)
	if err != nil {
		return nil, fmt.Errorf("profile %q mcp_servers: %w", p.Name, err)
	}
	return set, nil
}
