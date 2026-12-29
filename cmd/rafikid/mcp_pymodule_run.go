// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/types/known/durationpb"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/executorpb"
	"go.graveland.dev/rafiki/pkg/executorpb/executorpbconnect"
	"go.graveland.dev/rafiki/pkg/fundi/tools"
)

// mcpPyModuleRunToolName is the MCP tool name the progress middleware
// (mcpBashPosts.middleware) keys on.
const mcpPyModuleRunToolName = "pymodule_run"

// newMCPPyModuleExecutor resolves childID's live executor binding and
// returns a tools.PyModuleExecutor proxying pymodule_run calls to it. ok is
// false when the child has no "rafiki/executor" label, or that executor is
// not currently live in pool.Live() -- the caller (getServer) must leave
// ToolOpts.PyModuleExecutor nil in that case, which is how
// mcpPyModuleRunBlueprint declines.
//
// The returned proxy binds the caller's OWN working directory (snap.Cwd) and
// workspace id (rafiki/workspace, empty for a claude child on Claude Code's own
// file and shell tools) into the proxy, never into a method parameter. Both feed bindCwd and the
// ExecuteRequest below: without them every call lands on the executor's ROOT
// registry, whose cwd is the executor's process root — the executor's
// checkout directory, not the calling child's — and a relative `cwd` on the
// call then resolves against the wrong tree, loudly when the name does not
// exist there and silently when it does.
//
// pool is the pymodulePool interface already defined in pymodulesync.go
// (Live() []execpool.LiveExecutor, ConnectClientFor(string)
// (executorpbconnect.ExecutorServiceClient, error)) -- reused here, not
// redefined, and satisfied directly by *execpool.Pool
// (Controller.execPoolConn) in production. Taking it as an interface
// parameter, rather than reaching into Controller fields inside this
// function, is what makes this function testable against
// pymodulesync_test.go's existing fakePymodulePool.
func newMCPPyModuleExecutor(pool pymodulePool, snap childstore.Snapshot) (tools.PyModuleExecutor, bool) {
	executorID := snap.Labels["rafiki/executor"]
	if executorID == "" {
		return nil, false
	}
	live := false
	for _, le := range pool.Live() {
		if le.Executor.ID == executorID {
			live = true
			break
		}
	}
	if !live {
		return nil, false
	}
	client, err := pool.ConnectClientFor(executorID)
	if err != nil {
		return nil, false
	}
	return &mcpPyModuleRunExecutor{
		client:      client,
		callerCwd:   snap.Cwd,
		workspaceID: snap.Labels["rafiki/workspace"],
		// A raw ConnectClientFor caller: the pool's scrubbing client is not in
		// this path, so the run's output is scrubbed here before it reaches the
		// MCP face's caller.
		scrub: scrubForPool(pool, executorID),
	}, true
}

// mcpPyModuleRunExecutor holds an already-resolved executor client and
// proxies Run calls to that executor's own "pymodule_run" tool over the
// generic ExecutorService.Execute RPC -- the same RPC fundi uses when its own
// pymodule_run is routed to a remote executor, with the one difference the
// MCP surface cannot avoid: fundi's routing goes through a
// workspace-scoped client, so its Execute carries the child's workspace id,
// while this proxy must supply it from the child's stored labels. No
// script/module validation happens here: the executor's own pymodule_run
// (pkg/fundi/tools/pymodule_run.go, served via pkg/executor's
// MaterializeOnly) already validates everything. The ONE thing this proxy
// owns is cwd resolution — see bindCwd.
type mcpPyModuleRunExecutor struct {
	client executorpbconnect.ExecutorServiceClient
	// callerCwd is the calling child's own working directory: the "your
	// working directory" the tool description promises. Empty (or, never seen
	// in practice, non-absolute — every spawn path enforces absolute) disables
	// bindCwd, leaving the executor's root as the resolution base.
	callerCwd string
	// workspaceID routes the call to the child's own workspace registry when
	// it has one. Without one its calls stay on the root registry and rely
	// entirely on bindCwd for cwd semantics.
	workspaceID string
	// scrub hides the owner's secret values in what the run returned. It is
	// identity when the pool cannot resolve an owner, which is the same rule the
	// pool applies to an unowned executor.
	scrub func(string) string
}

// Run starts the module in the child's workspace. The label the id came from
// outlives its workspace: a restarted child gets a new one on its first
// workspace tool call, and an MCP session keeps the id it was opened with. The
// executor refuses an unknown id before it starts anything, so the call is
// repeated on the root registry, where bindCwd supplies the directory.
func (e *mcpPyModuleRunExecutor) Run(ctx context.Context, input json.RawMessage) (string, error) {
	text, failure, err := e.runIn(ctx, e.workspaceID, input)
	if err == nil && e.workspaceID != "" && failure.GetCode() == executorpb.Failure_CODE_EXECUTOR_LOST {
		text, failure, err = e.runIn(ctx, "", input)
	}
	if err != nil {
		return "", err
	}
	if failure != nil {
		return "", fmt.Errorf("pymodule_run: executor: %s (code %v)", e.scrubText(failure.Message), failure.Code)
	}
	return e.scrubText(text), nil
}

func (e *mcpPyModuleRunExecutor) runIn(ctx context.Context, workspaceID string, input json.RawMessage) (string, *executorpb.Failure, error) {
	stream, err := e.client.Execute(ctx, connect.NewRequest(&executorpb.ExecuteRequest{
		Tool:        "pymodule_run",
		InputJson:   e.bindCwd(input),
		Timeout:     durationpb.New(10 * time.Minute), // matches pkg/executorclient.Client.Execute's bound
		WorkspaceId: workspaceID,
	}))
	if err != nil {
		return "", nil, fmt.Errorf("pymodule_run: executor execute: %w", err)
	}
	defer stream.Close()

	var resultText string
	var failure *executorpb.Failure
	for stream.Receive() {
		switch ev := stream.Msg().Event.(type) {
		case *executorpb.ExecuteResponse_Result:
			for _, c := range ev.Result.Content {
				if t := c.GetText(); t != "" {
					resultText += t
				}
			}
		case *executorpb.ExecuteResponse_Failed:
			failure = ev.Failed
		}
	}
	if err := stream.Err(); err != nil {
		return "", nil, fmt.Errorf("pymodule_run: executor stream: %w", err)
	}
	return resultText, failure, nil
}

// scrubText hides the owner's secret values. A nil scrub is identity, which is
// what a proxy built without the pool's scrubber seam gets.
func (e *mcpPyModuleRunExecutor) scrubText(s string) string {
	if e.scrub == nil {
		return s
	}
	return e.scrub(s)
}

// bindCwd makes the input's `cwd` mean the CALLING CHILD's working directory.
// All of the work lives in bindCwdTo, the free function the send-step runner
// reuses for its own cwd binding.
func (e *mcpPyModuleRunExecutor) bindCwd(input json.RawMessage) json.RawMessage {
	return bindCwdTo(e.callerCwd, input)
}

// bindCwdTo makes the input's `cwd` mean callerCwd -- the "your working
// directory" the tool description promises -- instead of the executor's root,
// which is what the executor-side implementation would otherwise resolve
// against: its registry is materialized with Cwd = root for every
// workspace-less caller, so a relative path and the empty default both land
// there. Absent means the caller's cwd; relative means relative to it,
// exactly like the file tools resolve against a workspace; absolute and
// ~-prefixed pass through untouched, the executor expanding ~ against its own
// home as it always did.
//
// The rewrite happens BEFORE the bytes leave, so the executor-side
// implementation stays untouched: what arrives is an absolute path, and
// resolveToolPath's own cwd join never fires. Fields the proxy does not know
// about survive the round-trip byte-exact (the map carries json.RawMessage,
// not decoded values), keeping the patch surgical.
//
// The raw input is forwarded as-is, rather than rewritten or rejected, when
// the caller carries no usable cwd, or its JSON cannot be read, or `cwd` is
// not a string (json's null is a silent no-op into a string field, so it
// reads as the default on both sides — exactly how the executor's own
// unmarshal treats it): the executor's own unmarshal then reports the
// malformed input, so this proxy never invents a second diagnostic for the
// same bytes.
func bindCwdTo(callerCwd string, input json.RawMessage) json.RawMessage {
	if callerCwd == "" || !filepath.IsAbs(callerCwd) {
		return input
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(input, &fields); err != nil {
		return input
	}
	resolved := callerCwd
	if raw, ok := fields["cwd"]; ok {
		var s string
		if err := json.Unmarshal(raw, &s); err != nil {
			return input
		}
		if s == "" {
			// Explicit empty means the default, as it does on the executor.
		} else if filepath.IsAbs(s) || strings.HasPrefix(s, "~") {
			return input
		} else {
			resolved = filepath.Join(callerCwd, s)
		}
	}
	cwd, err := json.Marshal(resolved)
	if err != nil {
		return input
	}
	fields["cwd"] = cwd
	out, err := json.Marshal(fields)
	if err != nil {
		return input
	}
	return out
}

const mcpPymoduleRunDescription = "Run a Python script you saved with pymodule_put, or one from a " +
	"registered repo, by its module name. `repo` picks the source: " +
	"\"local\" for your own saved pymodules (pymodule_put), or a repo's " +
	"name as reported by discovery. `script` is the module name exactly as saved with pymodule_put -- not " +
	"a path, and not inline code; if you have edited a module's code since saving it, " +
	"pymodule_put it again before running. `modules` names further saved pymodules the " +
	"script imports, resolved within the same repo. If the script or any named module " +
	"declares a requirements block " +
	"(`# pymodule-requirements:`, see pymodule_put), its installed packages are on " +
	"PYTHONPATH for the run and the script's own venv interpreter is used (script only). " +
	"`cwd` optionally sets the working directory -- absolute, or " +
	"relative to your working directory; the default is your working directory. Returns " +
	"combined stdout/stderr and the exit code. The call blocks until the run ends " +
	"(progress notifications keep the request alive when the client sent a progress token); " +
	"it is never moved to a background job, so use pymodule_start for work that outlives your turn."

type mcpPyModuleRunBlueprint struct{}

func (mcpPyModuleRunBlueprint) Name() string        { return mcpPyModuleRunToolName }
func (mcpPyModuleRunBlueprint) Description() string { return mcpPymoduleRunDescription }
func (mcpPyModuleRunBlueprint) InputSchema() tools.Schema {
	return tools.Schema{
		Type: "object",
		Properties: []tools.SchemaProperty{
			{Name: "repo", Type: "string", Description: "Which pymodule source to use: \"local\" for your own saved pymodules (pymodule_put), or a repo's name as reported by discovery."},
			{Name: "script", Type: "string", Description: "Name of the pymodule to run (e.g. \"analyze\"): for repo \"local\", exactly as saved with pymodule_put; otherwise a discovered script name of the repo, as reported by discovery. A bare Python identifier, not a path."},
			{Name: "modules", Type: "array", Items: &tools.Schema{Type: "string"}, Description: "Names of further pymodules the script imports, resolved within the same repo: for repo \"local\", from pymodule_put; otherwise discovered packages of the repo, as reported by discovery."},
			{Name: "cwd", Type: "string", Description: "Optional working directory for the run -- absolute, ~-expanded, or relative to your working directory. Default: your working directory."},
			{Name: "args", Type: "array", Items: &tools.Schema{Type: "string"}, Description: "Extra command-line arguments passed to the script."},
		},
		Required: []string{"script", "repo"},
	}
}
func (mcpPyModuleRunBlueprint) Execute(context.Context, tools.ToolInput) (tools.ToolResult, error) {
	panic("blueprint: call Materialize first")
}
func (mcpPyModuleRunBlueprint) Materialize(opts tools.ToolOpts) (tools.Tool, error) {
	if opts.PyModuleExecutor == nil {
		return nil, nil
	}
	return &mcpPyModuleRunTool{exec: opts.PyModuleExecutor}, nil
}

type mcpPyModuleRunTool struct {
	mcpPyModuleRunBlueprint
	exec tools.PyModuleExecutor
}

func (t *mcpPyModuleRunTool) Execute(ctx context.Context, input tools.ToolInput) (tools.ToolResult, error) {
	out, err := t.exec.Run(ctx, json.RawMessage(input))
	if err != nil {
		return tools.ToolResult{}, err
	}
	return tools.NewTextResult(out), nil
}
