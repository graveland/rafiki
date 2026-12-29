// SPDX-License-Identifier: Apache-2.0

package main

// Choosing and listing Claude Code's own MCP servers and built-in tools for a
// claude child: the spawn-time choice (`chooseClaudeTools`), the once-per-
// launch resolution into argv flags (`resolveClaudeLaunch`), the listing cache
// the resolution and ListClaudeTools share, the parts of Spawn the planned-
// spawn listing runs too (`resolveSpawnBase`, `resolveSpawnClaudeTools`,
// `resolveSpawnMachineFacts`, `claudeLaunchExecutor`), and the ListClaudeTools
// RPC's daemon-side implementation for an existing child and a planned spawn.

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"sort"
	"strings"
	"sync"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/types/known/timestamppb"

	"go.graveland.dev/rafiki/pkg/adminpb"
	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/claudetools"
	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/execpool"
	"go.graveland.dev/rafiki/pkg/executors"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/presets"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/proxyenv"
	"go.graveland.dev/rafiki/pkg/users"
)

const (
	// claudeToolListingTTL is how old a cached listing may be and still answer
	// a launch or a ListClaudeTools request.
	claudeToolListingTTL = 10 * time.Minute
	// claudeToolListingTimeout bounds one listing run. It is also the timeout
	// the executor applies, so a launch gives the machine a minute's worth of
	// Claude Code startup without holding a caller past it.
	claudeToolListingTimeout = 45 * time.Second
)

// claudeToolListingKey identifies one cached listing: which machine (an
// executor id, or "" for the daemon's own), the directory whose Claude Code
// configuration is read, and whether the listing follows the launch's
// passthrough auth mode (Claude Code's own login, not a token). The auth mode
// must be in the key because the same server loads as a connector or as a
// plugin depending on it. A local listing (executor "") also keys on the
// child's config dir and a hash of its env overrides: two children in one cwd
// with different Claude accounts can load different servers, so one account's
// inventory must never answer for the other. An executor listing reads the
// executor's own environment, so its key carries neither.
type claudeToolListingKey struct {
	executor    string
	cwd         string
	passthrough bool
	configDir   string
	envHash     string
}

// claudeListingKeyFor builds the key for one listing target. For a local
// target (executor "") it includes the config dir and a hash of the env
// overrides, sorted so the same map always hashes the same and nil and empty
// hash alike.
func claudeListingKeyFor(executorID, cwd string, passthrough bool, configDir string, env map[string]string) claudeToolListingKey {
	key := claudeToolListingKey{executor: executorID, cwd: cwd, passthrough: passthrough}
	if executorID == "" {
		key.configDir = configDir
		key.envHash = claudeListingEnvHash(env)
	}
	return key
}

// claudeListingEnvHash hashes the child's env overrides: names sorted, each
// name and value separated by NUL (an env value cannot contain NUL). A nil or
// empty map hashes the same, the empty string.
func claudeListingEnvHash(env map[string]string) string {
	if len(env) == 0 {
		return ""
	}
	keys := make([]string, 0, len(env))
	for k := range env {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	for _, k := range keys {
		b.WriteString(k)
		b.WriteByte(0)
		b.WriteString(env[k])
		b.WriteByte(0)
	}
	sum := sha256.Sum256([]byte(b.String()))
	return hex.EncodeToString(sum[:])
}

// claudeListingTarget is everything one listing run needs: the cache key,
// the model the run asks for, and the local launch's own machine settings
// (used only when the key names no executor).
type claudeListingTarget struct {
	key       claudeToolListingKey
	model     string
	binary    string
	configDir string
	env       map[string]string
}

type claudeToolListingEntry struct {
	inv *claudetools.Inventory
	at  time.Time
}

// claudeToolListingCall is one listing in flight. Every caller asking for the
// same key waits on done, so concurrent resolutions cause one listing run.
type claudeToolListingCall struct {
	done chan struct{}
	inv  *claudetools.Inventory
	at   time.Time
	err  error
	// waiters counts the callers sharing this run: the one that started it and
	// every caller that joined while it was in flight.
	waiters int
}

// claudeToolListingCache is the daemon's listing cache. The zero value is
// ready to use.
type claudeToolListingCache struct {
	mu       sync.Mutex
	entries  map[claudeToolListingKey]claudeToolListingEntry
	inflight map[claudeToolListingKey]*claudeToolListingCall
	// now, when set, is the clock the entry age and listed_at are read from;
	// ttl and timeout override the constants in tests.
	now     func() time.Time
	ttl     time.Duration
	timeout time.Duration
}

func (l *claudeToolListingCache) clock() time.Time {
	if l.now != nil {
		return l.now()
	}
	return time.Now()
}

func (l *claudeToolListingCache) expiry() time.Duration {
	if l.ttl > 0 {
		return l.ttl
	}
	return claudeToolListingTTL
}

func (l *claudeToolListingCache) limit() time.Duration {
	if l.timeout > 0 {
		return l.timeout
	}
	return claudeToolListingTimeout
}

// dropLocked removes every cached entry executorID produced. Caller holds l.mu.
func (l *claudeToolListingCache) dropLocked(executorID string) {
	for k := range l.entries {
		if k.executor == executorID {
			delete(l.entries, k)
		}
	}
}

// dropClaudeToolListings drops every cached listing executorID produced. An
// executor's machine state can change with the process that serves it, so a
// disconnect (or a fresh connection) never answers from an older connection's
// listing.
func (c *Controller) dropClaudeToolListings(executorID string) {
	if c == nil || executorID == "" {
		return
	}
	l := &c.claudeListings
	l.mu.Lock()
	defer l.mu.Unlock()
	l.dropLocked(executorID)
}

// claudeListingExecutorLive reports whether a cached listing for executorID
// still names a connection that can answer. The local machine ("") needs no
// check.
func (c *Controller) claudeListingExecutorLive(executorID string) bool {
	if executorID == "" {
		return true
	}
	return c.execPoolConn != nil && c.execPoolConn.SupportsClaudeToolSelection(executorID)
}

// claudeToolInventory answers one listing for target. A fresh cached entry
// answers unless refresh is set; otherwise one listing runs and every
// concurrent caller for the same key shares it. The run is bounded by
// claudeToolListingTimeout and is NOT attached to any one caller's
// cancellation, so a caller that gives up leaves the listing other callers are
// waiting for running. A failure is never cached.
func (c *Controller) claudeToolInventory(ctx context.Context, target claudeListingTarget, refresh bool) (*claudetools.Inventory, time.Time, error) {
	l := &c.claudeListings
	key := target.key
	now := l.clock()

	l.mu.Lock()
	if key.executor != "" && c.execPoolConn != nil && !c.claudeListingExecutorLive(key.executor) {
		l.dropLocked(key.executor)
	}
	if refresh {
		delete(l.entries, key)
	} else if e, ok := l.entries[key]; ok {
		if now.Sub(e.at) < l.expiry() {
			l.mu.Unlock()
			return e.inv, e.at, nil
		}
		delete(l.entries, key)
	}
	if call, ok := l.inflight[key]; ok {
		call.waiters++
		l.mu.Unlock()
		return waitClaudeToolListing(ctx, call)
	}
	call := &claudeToolListingCall{done: make(chan struct{}), waiters: 1}
	if l.inflight == nil {
		l.inflight = make(map[claudeToolListingKey]*claudeToolListingCall)
	}
	l.inflight[key] = call
	limit := l.limit()
	l.mu.Unlock()

	go func() {
		runCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), limit)
		defer cancel()
		inv, err := c.fetchClaudeToolInventory(runCtx, target)

		l.mu.Lock()
		delete(l.inflight, key)
		if err == nil {
			if l.entries == nil {
				l.entries = make(map[claudeToolListingKey]claudeToolListingEntry)
			}
			call.at = l.clock()
			call.inv = inv
			l.entries[key] = claudeToolListingEntry{inv: inv, at: call.at}
		} else {
			call.err = err
		}
		close(call.done)
		l.mu.Unlock()
	}()
	return waitClaudeToolListing(ctx, call)
}

// waitClaudeToolListing waits for one shared listing, or for this caller to
// give up.
func waitClaudeToolListing(ctx context.Context, call *claudeToolListingCall) (*claudetools.Inventory, time.Time, error) {
	select {
	case <-call.done:
		return call.inv, call.at, call.err
	case <-ctx.Done():
		return nil, time.Time{}, ctx.Err()
	}
}

// fetchClaudeToolInventory runs one listing on the machine target names. A
// test may replace it with claudeToolListingFetch to stand in for both the
// executor RPC and the claude binary.
func (c *Controller) fetchClaudeToolInventory(ctx context.Context, target claudeListingTarget) (*claudetools.Inventory, error) {
	if c.claudeToolListingFetch != nil {
		return c.claudeToolListingFetch(ctx, target)
	}
	if target.key.executor != "" {
		return c.listClaudeToolsOnExecutor(ctx, target)
	}
	return c.listClaudeToolsLocally(ctx, target)
}

// listClaudeToolsOnExecutor asks the executor to run the listing on its own
// machine through its AdminService.
func (c *Controller) listClaudeToolsOnExecutor(ctx context.Context, target claudeListingTarget) (*claudetools.Inventory, error) {
	if c.execPoolConn == nil {
		return nil, fmt.Errorf("executor %s: %w", target.key.executor, execpool.ErrExecutorLost)
	}
	client, err := c.execPoolConn.AdminClientFor(target.key.executor)
	if err != nil {
		return nil, err
	}
	resp, err := client.ListClaudeTools(ctx, connect.NewRequest(&adminpb.ListClaudeToolsRequest{
		Cwd:             target.key.cwd,
		Model:           target.model,
		PassthroughAuth: target.key.passthrough,
	}))
	if err != nil {
		return nil, err
	}
	return inventoryFromAdmin(resp.Msg), nil
}

// inventoryFromAdmin maps one admin listing response onto the domain inventory.
func inventoryFromAdmin(msg *adminpb.ListClaudeToolsResponse) *claudetools.Inventory {
	inv := &claudetools.Inventory{
		Servers:  make([]claudetools.Server, 0, len(msg.GetServers())),
		Builtins: make([]claudetools.Tool, 0, len(msg.GetBuiltins())),
	}
	for _, s := range msg.GetServers() {
		srv := claudetools.Server{
			Name:   s.GetName(),
			Status: s.GetStatus(),
			Tools:  make([]claudetools.Tool, 0, len(s.GetTools())),
		}
		for _, t := range s.GetTools() {
			srv.Tools = append(srv.Tools, claudetools.Tool{Name: t.GetName(), Bytes: t.GetBytes()})
		}
		inv.Servers = append(inv.Servers, srv)
	}
	for _, t := range msg.GetBuiltins() {
		inv.Builtins = append(inv.Builtins, claudetools.Tool{Name: t.GetName(), Bytes: t.GetBytes()})
	}
	return inv
}

// listClaudeToolsLocally runs the listing in the daemon with the environment
// the local launch uses: the daemon's own environment, the child's env
// overrides and config dir, and the managed-child Claude settings pointed at
// the stand-in API. The listing runs in the auth mode the launch uses: a
// proxied local launch always carries the proxy token, so the listing carries
// the placeholder the stand-in API never checks, while an unproxied launch
// uses Claude Code's own login, so the listing is passthrough with no token.
func (c *Controller) listClaudeToolsLocally(ctx context.Context, target claudeListingTarget) (*claudetools.Inventory, error) {
	bin, err := resolveClaudeBinary(target.binary)
	if err != nil {
		return nil, err
	}
	return claudetools.List(ctx, claudetools.ListOptions{
		Binary: bin,
		Cwd:    target.key.cwd,
		Model:  target.model,
		Env: func(baseURL string) []string {
			base := append([]string(nil), os.Environ()...)
			keys := make([]string, 0, len(target.env))
			for k := range target.env {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			for _, k := range keys {
				base = append(base, k+"="+target.env[k])
			}
			if target.configDir != "" {
				base = append(base, "CLAUDE_CONFIG_DIR="+target.configDir)
			}
			opts := proxyenv.ClaudeOptions{
				ManagedChild:    true,
				URL:             baseURL,
				Model:           target.model,
				EagerTools:      true,
				PassthroughAuth: target.key.passthrough,
			}
			if !target.key.passthrough {
				// No launch credential reaches the listing: the token is the
				// placeholder the stand-in API never checks.
				opts.Token = "listing"
			}
			env, _ := proxyenv.ClaudeEnv(base, opts)
			return env
		},
	})
}

// chooseClaudeTools applies the spawn's claude_mcp_servers and claude_tools
// rules, directly after the workspace mode is resolved. A non-claude kind with
// either field set is refused (a script child keeps its own table of
// refusals); a claude request is validated, and an absent list takes the
// default. When ExtraArgs already carries --tools, --strict-mcp-config or
// --mcp-config the caller controls those flags, so both lists are left nil and
// no default is filled.
func chooseClaudeTools(kind, parentChildID, workspaceTools string, servers, tools *[]string, extraArgs []string) (*[]string, *[]string, error) {
	if kind != protocol.KindClaude {
		if kind == protocol.KindScript {
			// validateScriptSpawn names these fields in its own table.
			return servers, tools, nil
		}
		if servers != nil {
			return nil, nil, &connectapi.ControllerError{
				Code:    protocol.ErrInvalidArgs,
				Message: "claude_mcp_servers applies only to claude children",
			}
		}
		if tools != nil {
			return nil, nil, &connectapi.ControllerError{
				Code:    protocol.ErrInvalidArgs,
				Message: "claude_tools applies only to claude children",
			}
		}
		return nil, nil, nil
	}
	if err := claudetools.ValidateServers(claudeListValue(servers)); err != nil {
		return nil, nil, &connectapi.ControllerError{Code: protocol.ErrInvalidArgs, Message: err.Error()}
	}
	if err := claudetools.ValidateTools(claudeListValue(tools)); err != nil {
		return nil, nil, &connectapi.ControllerError{Code: protocol.ErrInvalidArgs, Message: err.Error()}
	}
	if claudeFlagsInExtraArgs(extraArgs) {
		return nil, nil, nil
	}
	if servers == nil {
		d := claudetools.DefaultServers(parentChildID == "")
		servers = &d
	}
	if tools == nil {
		d := claudetools.DefaultTools(workspaceTools == protocol.WorkspaceToolsRafiki)
		tools = &d
	}
	return servers, tools, nil
}

// claudeFlagInExtraArgs reports whether extra already carries flag. Any
// spelling a flag parser accepts counts: one or two leading dashes, and the
// --flag=value form. A positional value is not a flag: requiring a leading
// dash before comparing keeps "--some-flag tools" from reading as --tools.
func claudeFlagInExtraArgs(extra []string, flag string) bool {
	for _, a := range extra {
		if !strings.HasPrefix(a, "-") {
			continue
		}
		bare := strings.TrimLeft(a, "-")
		if bare == flag || strings.HasPrefix(bare, flag+"=") {
			return true
		}
	}
	return false
}

// claudeFlagsInExtraArgs reports whether ExtraArgs already carries one of the
// flags a tool selection would set.
func claudeFlagsInExtraArgs(extra []string) bool {
	for _, flag := range []string{"tools", "strict-mcp-config", "mcp-config"} {
		if claudeFlagInExtraArgs(extra, flag) {
			return true
		}
	}
	return false
}

// claudeToolSelectionOverrideFlag returns the flag in extra that makes the
// selection's own --tools or --strict-mcp-config ineffective: ExtraArgs is
// appended last, so the caller's flag wins. --mcp-config is not one of them.
func claudeToolSelectionOverrideFlag(extra []string) string {
	for _, flag := range []string{"tools", "strict-mcp-config"} {
		if claudeFlagInExtraArgs(extra, flag) {
			return "--" + flag
		}
	}
	return ""
}

// resolveClaudeLaunch resolves req's claude_mcp_servers and claude_tools into
// req.ClaudeLaunch for the launch about to happen. exec is the executor the
// child launches on, nil when the daemon launches it itself. It runs once per
// launch (spawn, resume, respawn and model switch all reach it after the
// launch machine is known and before the request is mapped to ClaudeParams or
// argv), so a preset or stored-selection edit never reaches a running child.
//
// Both lists nil leaves ClaudeLaunch nil: a row written before this feature
// launches exactly as it did before. An executor that lacks
// claude_tool_selection leaves it nil with a warning, because sending flags it
// does not understand would break the launch. A selection that names servers
// lists the machine first; a listing failure is logged and Resolve answers
// strict with its own warning, so the child gets no Claude Code servers rather
// than all of them.
func (c *Controller) resolveClaudeLaunch(ctx context.Context, req *protocol.SpawnRequest, childID, credentialOwner string, exec *executors.Executor, warnOut ...*[]string) {
	if req.ClaudeMCPServers == nil && req.ClaudeTools == nil {
		return
	}
	executorID := ""
	if exec != nil {
		if c.execPoolConn == nil || !c.execPoolConn.SupportsClaudeToolSelection(exec.ID) {
			name := exec.Labels["machine"]
			if name == "" {
				name = exec.ID
			}
			msg := fmt.Sprintf("executor %s is too old to limit a claude agent's own tools; upgrade it", name)
			slog.Warn(msg, "child", childID, "executor", exec.ID)
			if len(warnOut) > 0 {
				c.warnAppend(warnOut[0], msg)
			}
			return
		}
		executorID = exec.ID
	}
	sel := claudetools.Selection{
		Servers: claudeListValue(req.ClaudeMCPServers),
		Tools:   claudeListValue(req.ClaudeTools),
	}
	var inv *claudetools.Inventory
	if claudetools.NeedsInventory(sel) {
		target := c.claudeLaunchListingTarget(executorID, *req)
		var err error
		inv, _, err = c.claudeToolInventory(ctx, target, false)
		if err != nil {
			// The listing's own details stay out of the log; the spawn warning
			// Resolve adds is the generic one a caller should act on.
			slog.Warn("claude tool listing failed", "child", childID, "executor", executorID)
			inv = nil
		}
	}
	// Only a live gateway serves these names: on a daemon with no proxy URL
	// or with claude outside RAFIKI_PROXY_KINDS there is no gateway to exempt,
	// so a Claude Code server that happens to share a name is denied like any
	// other.
	var gateway []string
	if c.claudeMCPEnabled(protocol.KindClaude) {
		gateway = append(gateway, "rafiki")
		names, _ := c.claudeMCPServerNames(*req, childID, credentialOwner)
		gateway = append(gateway, names...)
	}

	launch, warnings := claudetools.Resolve(sel, inv, gateway)
	if len(launch.Deny) > 0 && claudeFlagInExtraArgs(req.ExtraArgs, "disallowedTools") {
		warnings = append(warnings,
			"extra_args --disallowedTools replaces the claude_mcp_servers deny list; Claude Code MCP servers this agent was not chosen to use can load")
	}
	req.ClaudeLaunch = &protocol.ClaudeLaunchTools{
		Tools:     claudeListPtr(launch.Tools),
		StrictMCP: launch.StrictMCP,
		Deny:      append([]string(nil), launch.Deny...),
	}
	if len(warnOut) > 0 {
		c.warnAppend(warnOut[0], warnings...)
		return
	}
	for _, w := range warnings {
		slog.Warn("claude tool selection warning", "child", childID, "warning", w)
	}
}

// claudePassthroughAuth is the billing choice a claude launch resolves to,
// the same derivation darajaClaudeParams applies: an invalid mode degrades to
// auto.
func claudePassthroughAuth(req protocol.SpawnRequest) bool {
	mode, err := proxyenv.ParsePassthroughMode(req.PassthroughAuth)
	if err != nil {
		mode = proxyenv.PassthroughAuto
	}
	return proxyenv.PassthroughAuthFor(mode, req.Model)
}

// claudeListingPassthrough is the auth mode a claude listing must run in: the
// mode the launch itself uses. An unproxied daemon (no proxy URL, or claude
// outside RAFIKI_PROXY_KINDS) launches through Claude Code's own login on both
// the local and executor paths, so the listing is passthrough there. A proxied
// local launch always carries the proxy token, while a proxied executor launch
// follows the billing choice.
func (c *Controller) claudeListingPassthrough(executorID string, req protocol.SpawnRequest) bool {
	if !c.claudeMCPEnabled(protocol.KindClaude) {
		return true
	}
	if executorID == "" {
		return false
	}
	return claudePassthroughAuth(req)
}

// warmClaudeToolListing warms the cached listing a relaunch is about to need
// while the old process is still running, so a cold 45-second listing never
// sits between the stop and the resume. It is best effort: the resume resolves
// again and answers a listing failure with strict as before.
func (c *Controller) warmClaudeToolListing(ctx context.Context, snap childstore.Snapshot, model string) {
	if snap.Kind != protocol.KindClaude {
		return
	}
	sel := claudetools.Selection{
		Servers: copyClaudeListValue(snap.ClaudeMCPServers),
		Tools:   copyClaudeListValue(snap.ClaudeTools),
	}
	if !claudetools.NeedsInventory(sel) {
		return
	}
	executorID := snap.Labels["rafiki/executor"]
	if executorID != "" && (c.execPoolConn == nil || !c.execPoolConn.SupportsClaudeToolSelection(executorID)) {
		return
	}
	if model == "" {
		model = snap.Model
	}
	target := claudeListingTarget{
		key: claudeListingKeyFor(executorID, snap.Cwd,
			c.claudeListingPassthrough(executorID, protocol.SpawnRequest{Kind: protocol.KindClaude, Model: model}),
			snap.ConfigDir, nil),
		model:     model,
		binary:    snap.PiBinary,
		configDir: snap.ConfigDir,
	}
	if _, _, err := c.claudeToolInventory(ctx, target, false); err != nil {
		slog.Warn("claude tool listing warm-up failed", "child", snap.ChildID, "executor", executorID)
	}
}

// ListClaudeTools lists what Claude Code would load for a claude child on the
// machine it runs on, or for a claude agent that does not exist yet. Only a
// claude child can be listed (anything else is InvalidArgument), an
// executor-bound child whose executor is disconnected is Unavailable, and
// refresh asks the machine again instead of answering from the cache. No model
// is called. Nothing is started or stored for a planned spawn.
func (c *Controller) ListClaudeTools(ctx context.Context, ask connectapi.ClaudeToolListing) (*rafikiv1.ListClaudeToolsResponse, error) {
	if (ask.ChildID == "") == (ask.Spawn == nil) {
		return nil, &connectapi.ControllerError{Code: protocol.ErrInvalidArgs,
			Message: "exactly one of child_id and spawn is required"}
	}
	if ask.ChildID != "" {
		if ask.ChoiceOnly {
			return nil, &connectapi.ControllerError{Code: protocol.ErrInvalidArgs,
				Message: "choice_only applies only to a planned spawn"}
		}
		return c.listClaudeChildTools(ctx, ask.ChildID, ask.Refresh)
	}
	return c.listPlannedClaudeTools(ctx, ask)
}

// listClaudeChildTools answers ListClaudeTools for an existing claude child,
// with the selection stored on its row and the machine it runs on.
func (c *Controller) listClaudeChildTools(ctx context.Context, childID string, refresh bool) (*rafikiv1.ListClaudeToolsResponse, error) {
	snap, ok := c.st.Get(childID)
	if !ok || snap.Kind != protocol.KindClaude {
		return nil, connect.NewError(connect.CodeInvalidArgument,
			fmt.Errorf("child %s is not a claude child", childID))
	}
	executorID := snap.Labels["rafiki/executor"]
	if executorID != "" {
		if c.execPoolConn == nil {
			return nil, connect.NewError(connect.CodeUnavailable,
				fmt.Errorf("executor %s is not connected", c.executorNameForID(executorID)))
		}
		if _, err := c.execPoolConn.AdminClientFor(executorID); err != nil {
			return nil, connect.NewError(connect.CodeUnavailable,
				fmt.Errorf("executor %s is not connected", c.executorNameForID(executorID)))
		}
		if !c.execPoolConn.SupportsClaudeToolSelection(executorID) {
			return nil, connect.NewError(connect.CodeFailedPrecondition,
				fmt.Errorf("executor %s is too old to list Claude Code's tools; upgrade it", c.executorNameForID(executorID)))
		}
	}
	target := claudeListingTarget{
		key: claudeListingKeyFor(executorID, snap.Cwd,
			c.claudeListingPassthrough(executorID, protocol.SpawnRequest{Kind: protocol.KindClaude, Model: snap.Model}),
			snap.ConfigDir, nil),
		model:     snap.Model,
		binary:    snap.PiBinary,
		configDir: snap.ConfigDir,
	}
	inv, at, err := c.claudeToolInventory(ctx, target, refresh)
	if err != nil {
		return nil, claudeListingConnectError(err, executorID)
	}
	resp := claudeToolsResponse(inv, at)
	resp.ChosenMcpServers = claudeWireList(snap.ClaudeMCPServers)
	resp.ChosenTools = claudeWireList(snap.ClaudeTools)
	resp.Machine = c.executorNameForID(executorID)
	return resp, nil
}

// claudeChoiceDefault, claudeChoicePreset and claudeChoiceRequest are the
// values ListClaudeToolsResponse.choice_source carries for a planned spawn.
const (
	claudeChoiceDefault = "default"
	claudeChoicePreset  = "preset"
	claudeChoiceRequest = "request"
)

// listPlannedClaudeTools answers ListClaudeTools for a claude agent that does
// not exist yet. It resolves the request exactly as a spawn does, in the same
// order and through the same functions: the preset, model alias, routing, kind,
// workspace mode and claude tool choice, then the agent-naming authority
// checks and the launch machine. It starts nothing and stores nothing.
func (c *Controller) listPlannedClaudeTools(ctx context.Context, ask connectapi.ClaudeToolListing) (*rafikiv1.ListClaudeToolsResponse, error) {
	req := buildProtocolSpawnRequest(*ask.Spawn)
	if !ask.ChoiceOnly && req.Cwd == "" {
		return nil, &connectapi.ControllerError{Code: protocol.ErrInvalidArgs, Message: "cwd is required"}
	}
	owner := spawnOwner(ctx)
	requestServers := req.ClaudeMCPServers != nil
	requestTools := req.ClaudeTools != nil

	base, err := c.resolveSpawnBase(ctx, req, owner.UserID)
	if err != nil {
		return nil, err
	}
	req = base.req
	if req.Kind != protocol.KindClaude {
		return nil, &connectapi.ControllerError{Code: protocol.ErrInvalidArgs,
			Message: "only a claude agent has Claude Code's own tools"}
	}
	presetServers := !requestServers && req.ClaudeMCPServers != nil
	presetTools := !requestTools && req.ClaudeTools != nil
	if _, _, err := c.resolveSpawnClaudeTools(&req); err != nil {
		return nil, err
	}
	source := claudeChoiceDefault
	if req.ClaudeMCPServers != nil || req.ClaudeTools != nil {
		switch {
		case requestServers || requestTools:
			source = claudeChoiceRequest
		case presetServers || presetTools:
			source = claudeChoicePreset
		}
	}

	if err := c.checkPlannedSpawnReferences(ctx, req, owner); err != nil {
		return nil, err
	}
	// The local host check Spawn runs (`checksCwdLocally`) for a claude child it
	// launches itself: a cwd missing on this daemon is InvalidArgument with the
	// same "cwd: ..." text instead of the listing's Internal fallthrough. A
	// routed launch never stats here, because cwd lives on that executor, and
	// choice_only needs no cwd at all.
	if !ask.ChoiceOnly && c.execPoolConn == nil {
		if _, err := os.Stat(req.Cwd); err != nil {
			return nil, &connectapi.ControllerError{Code: protocol.ErrInvalidArgs, Message: "cwd: " + err.Error()}
		}
	}
	parentLabel, rootLabel, err := computeLineageLabels(c.st, req.ParentChildID)
	if err != nil {
		return nil, err
	}
	facts := childLabelFacts{ModelAlias: base.modelAlias, Preset: base.preset, Parent: parentLabel, Root: rootLabel}
	factsReq, ownerName, factsErr := c.resolveSpawnMachineFacts(req, owner, facts)
	if factsErr != nil && !ask.ChoiceOnly {
		return nil, factsErr
	}
	var exec *executors.Executor
	if factsErr == nil {
		req = factsReq
		exec, err = c.claudeLaunchExecutor(req, executorOwner{Name: ownerName, UserID: owner.UserID}, nil)
		if err != nil {
			if !ask.ChoiceOnly {
				return nil, spawnRunnerError(err)
			}
			exec = nil
		}
	}
	resp := &rafikiv1.ListClaudeToolsResponse{
		ChosenMcpServers: claudeWireList(claudeListValue(req.ClaudeMCPServers)),
		ChosenTools:      claudeWireList(claudeListValue(req.ClaudeTools)),
		ChoiceSource:     source,
		Machine:          claudeMachineName(exec),
	}
	if ask.ChoiceOnly {
		return resp, nil
	}
	executorID := ""
	if exec != nil {
		if c.execPoolConn == nil || !c.execPoolConn.SupportsClaudeToolSelection(exec.ID) {
			return nil, connect.NewError(connect.CodeFailedPrecondition,
				fmt.Errorf("executor %s is too old to list Claude Code's tools; upgrade it", claudeMachineName(exec)))
		}
		executorID = exec.ID
	}
	target := c.claudeLaunchListingTarget(executorID, req)
	inv, at, err := c.claudeToolInventory(ctx, target, ask.Refresh)
	if err != nil {
		name := executorID
		if exec != nil {
			name = claudeMachineName(exec)
		}
		return nil, claudeListingConnectError(err, name)
	}
	listed := claudeToolsResponse(inv, at)
	listed.ChosenMcpServers = resp.ChosenMcpServers
	listed.ChosenTools = resp.ChosenTools
	listed.ChoiceSource = resp.ChoiceSource
	listed.Machine = resp.Machine
	return listed, nil
}

// spawnResolvedBase is what resolveSpawnBase decided: the request with its
// preset, model alias, routing and kind resolved, the preset row it came from
// and the model alias the applied model travelled through.
type spawnResolvedBase struct {
	req        protocol.SpawnRequest
	preset     *presets.Record
	modelAlias string
}

// resolveSpawnBase is Spawn's preset, model alias, routing and kind
// resolution: everything a request needs decided before its workspace mode and
// tool choice. Spawn and the planned-spawn ListClaudeTools answer both call it,
// so an unknown preset, an unknown model alias and a bad routing spec are
// refused with the code and text a spawn answers.
func (c *Controller) resolveSpawnBase(ctx context.Context, req protocol.SpawnRequest, ownerUserID string) (spawnResolvedBase, error) {
	// The model the REQUEST named, captured before applyPreset can replace it
	// with the preset's: resolveRouting parses both and merges spawn over
	// preset, so it needs the original spelled-out here.
	spawnModel := req.Model

	// Preset resolution runs FIRST, before anything reads req (notably the kind
	// it may fill, which every later step branches on, and every later step that
	// overrides or narrows a preset-supplied field). The error is already a
	// *connectapi.ControllerError.
	req, presetRec, err := c.applyPreset(ctx, req, ownerUserID)
	if err != nil {
		return spawnResolvedBase{}, err
	}

	// Model aliases resolve ONCE, here, before routing: resolveRouting parses
	// the spawn's and the preset's model strings, so both are rewritten to their
	// targets first (the caller's spec merged over the alias's). Only THIS
	// spawn's copy of the preset is resolved (presetRec below is still the
	// stored row, and the stored row keeps the alias name), which is what makes
	// repointing an alias reach the preset's future spawns. A miss is refused
	// (a slash-free model that is not an alias is a mistake, not a model id) and
	// a store outage is Unavailable; neither falls through.
	spawnModel, spawnAlias, err := c.resolveModelAlias(ctx, ownerUserID, spawnModel)
	if err != nil {
		return spawnResolvedBase{}, err
	}
	routingPreset := presetRec
	var presetAlias string
	if presetRec != nil && presetRec.Model != "" {
		cp := *presetRec
		if cp.Model, presetAlias, err = c.resolveModelAlias(ctx, ownerUserID, cp.Model); err != nil {
			return spawnResolvedBase{}, presetModelAliasError(presetRec.Name, err)
		}
		routingPreset = &cp
	}
	// The alias the APPLIED model came through (the request's when it named a
	// model, else the preset's), matching the rule resolveRouting applies below.
	// The test is on the RESOLVED spawnModel, which is correct because the
	// helper maps "" to "" and nothing else to it.
	modelAlias := spawnAlias
	if spawnModel == "" {
		modelAlias = presetAlias
	}

	// Routing resolves ONCE, immediately after the preset it merges under: the
	// spawn/preset specs are parsed out of Model (brackets stripped into the
	// base id) and their DECLARED merge rides req.Routing from here on (stored
	// on the session, plumbed to the child, labelled, and kept verbatim across
	// resume). The routing policy is deliberately NOT folded in: it is resolved
	// on every request (RoutingFor, the fundi child's live source), so a
	// `rafiki providers route set` edit reaches a child that is already running.
	req, err = c.resolveRouting(spawnModel, routingPreset, req)
	if err != nil {
		return spawnResolvedBase{}, err
	}

	// An empty kind is the fundi default, and it is resolved ONCE here so
	// every consumer agrees on it. resolveSpawnPlan applies the same default
	// when it builds argv, but that is too late for agentRunner's switch: a
	// raw empty kind fell through the switch (no case matches "") to the
	// nil-Runner subprocess path, where the fundi engine runs as a
	// `rafikid fundi` subprocess that cannot know its owner: the child's
	// conversation row landed unattributed (owner_user_id NULL) and every
	// owner-scoped read over it (ConversationExport first among them)
	// answered not-found. A preset's kind, if any, already replaced req.Kind
	// above, so this only fills the genuinely-absent case.
	if req.Kind == "" {
		req.Kind = protocol.KindFundi
	}
	return spawnResolvedBase{req: req, preset: presetRec, modelAlias: modelAlias}, nil
}

// resolveSpawnClaudeTools runs Spawn's workspace-tools and claude-tool choice
// steps on req and returns the resolved workspace mode and the non-fatal notice
// when an undeclared mode fell back to the built-ins. Spawn and the
// planned-spawn ListClaudeTools answer both call it, so the chosen lists, the
// defaults and the refusals can never differ.
func (c *Controller) resolveSpawnClaudeTools(req *protocol.SpawnRequest) (workspaceTools, wsDegraded string, err error) {
	// workspace_tools resolves ONCE here, beside the kind it depends on, and is
	// persisted on the session like NotifyPolicy: a preset edit must never reach
	// a running or resumed child. resolveWorkspaceTools owns both halves (the
	// UNDECLARED default, rafiki's executor-routed tools for a claude child
	// wherever this daemon can serve them, and the refusal for a pin it cannot
	// honour), so a spawn that named no mode and one that named a mode are
	// decided by the same predicate. Every refusal happens before anything is
	// minted, forked or written, so a refusal starts no process.
	//
	// req carries the RESOLVED value from here on rather than the caller's
	// spelling: the launch paths (claudeargv.ParamsFromSpawnRequest, daraja's
	// ClaudeParamsForRequest) and claudeRunner's workspace binding all read
	// req.WorkspaceTools, and a resume reads the row this persists.
	ws, wsRefusal, degraded := c.resolveWorkspaceTools(req.Kind, req.WorkspaceTools)
	if wsRefusal != "" {
		return "", "", &connectapi.ControllerError{Code: protocol.ErrInvalidArgs, Message: wsRefusal}
	}
	req.WorkspaceTools = ws

	// claude_mcp_servers and claude_tools: the choice resolves ONCE here,
	// directly after the workspace mode it depends on, like every other preset
	// field. A non-claude kind is refused, an absent list takes the default
	// (`claude_docs` for a top-level child, none for a subagent; the built-ins
	// Skill, WebSearch, WebFetch and TaskStop, plus Claude Code's file and shell
	// tools in native workspace mode), and ExtraArgs carrying --tools,
	// --strict-mcp-config or --mcp-config leaves both absent so that caller's
	// own flags stand.
	servers, tools, err := chooseClaudeTools(req.Kind, req.ParentChildID, ws, req.ClaudeMCPServers, req.ClaudeTools, req.ExtraArgs)
	if err != nil {
		return "", "", err
	}
	req.ClaudeMCPServers, req.ClaudeTools = servers, tools
	return ws, degraded, nil
}

// resolveSpawnMachineFacts is the part of Spawn that decides what the launch
// machine is allowed to be: the executor grant inherited from the parent, the
// owner name admission reads, a promoted bare executor ref, the labels the
// child's row will carry and the executor set fixed from the spawner's. Spawn
// and the planned-spawn ListClaudeTools answer both call it, so a listing asks
// the machine the same way the spawn will.
func (c *Controller) resolveSpawnMachineFacts(req protocol.SpawnRequest, owner users.Identity, facts childLabelFacts) (protocol.SpawnRequest, string, error) {
	// A silent executor grant INHERITS the spawner's. Done here, before
	// anything reads req, so every path gets it: the runtime's resolveExecutor,
	// the workspace provisioning check, and the selector stored on the new
	// session.
	req = c.inheritExecutorGrant(req)

	// A child inherits its parent's derived-index suppression. Done in the same
	// pre-read block as the executor grant, before anything reads req.
	req = c.inheritSkipDerivedIndex(req)

	// Computed before the executor-grant normalization and before agentRunner,
	// rather than alongside the rest of initLabels: the normalization's ref
	// resolution and agentRunner's own executor selection (chooseExecutor) both
	// run admission against labels this child does not have a childstore entry
	// to carry yet (see admissionLabels). The owner must already be in hand or a
	// session executor's "admits: owner=<user>" (every one, see
	// ExecutorSession) refuses every top-level spawn outright.
	ownerName := attestOwner(c.st, req, owner)

	// A bare machine name is a REF, not a selector: ParseSelector would read
	// "greyshift" as "must carry a label named greyshift", a guaranteed zero
	// match against {owner, machine} labels, and exactly why an MCP caller's
	// executor: "greyshift" was refused while the same word works on the CLI
	// (--executor is a ref). Promotion rewrites it so resolveRef matches the
	// machine label against the spawner's executor set.
	req = promoteBareExecutorRef(req)

	// The child's executor set is fixed here, as a subset of the spawner's, so
	// it reaches the stored session and every later resume reads it from the
	// row. A sandboxed child addresses its sandbox and nothing else (set
	// below). Runs while nothing is minted, so a refusal starts no process.
	req.RowLabels = newChildLabels(req, ownerName, facts)
	if req.Sandbox == nil {
		var err error
		req, err = c.resolveSpawnExecutorSet(req, executorOwner{Name: ownerName, UserID: owner.UserID})
		if err != nil {
			return protocol.SpawnRequest{}, "", err
		}
	}
	return req, ownerName, nil
}

// checkPlannedSpawnReferences runs the authority checks Spawn makes on the
// agents a spawn names: the adoption source, the schedule-carry source and a
// fork. A planned listing answers nothing for a source the caller could not
// spawn with. Spawn holds the lineage lock longer because it is about to
// create the child; a listing holds it only across the check.
func (c *Controller) checkPlannedSpawnReferences(ctx context.Context, req protocol.SpawnRequest, owner users.Identity) error {
	if req.AdoptChildrenFrom != "" {
		c.lineageBirth.Lock()
		defer c.lineageBirth.Unlock()
		if err := c.validateChildAdoption(ctx, req, owner); err != nil {
			return err
		}
	} else if req.ParentChildID != "" {
		c.lineageBirth.RLock()
		defer c.lineageBirth.RUnlock()
	}
	if err := c.validateScheduleCarry(ctx, req, owner); err != nil {
		return err
	}
	_, _, err := c.resolveFork(ctx, req, owner)
	return err
}

// claudeLaunchExecutor resolves the machine a claude launch runs on: nil when
// the daemon hosts it itself (no executor pool), else the executor
// darajaLaunchExecutor picks for the request (a pinned one for a resume). It is
// the one branch claudeRunnerWithContext and a planned-spawn listing both read.
func (c *Controller) claudeLaunchExecutor(req protocol.SpawnRequest, owner executorOwner, snap *childstore.Snapshot) (*executors.Executor, error) {
	if !c.claudeExecutorRouted() {
		return nil, nil
	}
	exec, err := c.darajaLaunchExecutor(req, owner, snap)
	if err != nil {
		return nil, err
	}
	return &exec, nil
}

// claudeLaunchListingTarget is the listing target for a launch on executorID
// ("" for the daemon's own host). resolveClaudeLaunch and the planned-spawn
// ListClaudeTools answer both build it here, so the cache key a listing fills
// is the one the later spawn reads.
func (c *Controller) claudeLaunchListingTarget(executorID string, req protocol.SpawnRequest) claudeListingTarget {
	return claudeListingTarget{
		key:       claudeListingKeyFor(executorID, req.Cwd, c.claudeListingPassthrough(executorID, req), req.ConfigDir, req.Env),
		model:     req.Model,
		binary:    req.PiBinary,
		configDir: req.ConfigDir,
		env:       req.Env,
	}
}

// claudeMachineName is the machine a listing names: an executor's machine
// label (its id when it has none), or "" when the daemon's own host runs it.
func claudeMachineName(exec *executors.Executor) string {
	if exec == nil {
		return ""
	}
	if name := exec.Labels["machine"]; name != "" {
		return name
	}
	return exec.ID
}

// claudeWireList carries a tri-state list onto the wire: nil stays absent, a
// non-nil slice (empty included) becomes a present StringList.
func claudeWireList(xs []string) *rafikiv1.StringList {
	if xs == nil {
		return nil
	}
	return &rafikiv1.StringList{Items: append([]string{}, xs...)}
}

// executorNameForID names an executor the way operator-facing text does: its
// machine label while it is connected, its id otherwise.
func (c *Controller) executorNameForID(executorID string) string {
	if c.execPool != nil {
		for _, le := range c.execPool.Live() {
			if le.Executor.ID != executorID {
				continue
			}
			if name := le.Executor.Labels["machine"]; name != "" {
				return name
			}
			return le.Executor.ID
		}
	}
	return executorID
}

// claudeListingConnectError maps a listing failure onto a Connect code: a
// disconnected executor is Unavailable, a deadline or cancel keeps its own
// code, and anything else is Internal.
func claudeListingConnectError(err error, executorID string) error {
	if executorID != "" && (errors.Is(err, execpool.ErrExecutorLost) ||
		errors.Is(err, execpool.ErrParked) || errors.Is(err, execpool.ErrDraining)) {
		return connect.NewError(connect.CodeUnavailable, fmt.Errorf("executor %s is not connected", executorID))
	}
	var ce *connect.Error
	if errors.As(err, &ce) {
		switch ce.Code() {
		case connect.CodeInvalidArgument, connect.CodeFailedPrecondition,
			connect.CodeDeadlineExceeded, connect.CodeCanceled:
			return err
		}
		return connect.NewError(connect.CodeInternal, errors.New(ce.Message()))
	}
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return connect.NewError(connect.CodeDeadlineExceeded, errors.New("claude tool listing timed out"))
	case errors.Is(err, context.Canceled):
		return connect.NewError(connect.CodeCanceled, err)
	}
	return connect.NewError(connect.CodeInternal, err)
}

// claudeToolsResponse renders one inventory as the Control response, with each
// server's short name filled from claudetools.ShortName and listed_at set to
// the time the listing ran (which is entry age, not now, when the answer came
// from the cache).
func claudeToolsResponse(inv *claudetools.Inventory, at time.Time) *rafikiv1.ListClaudeToolsResponse {
	resp := &rafikiv1.ListClaudeToolsResponse{
		Servers:  make([]*rafikiv1.ClaudeMcpServer, 0, len(inv.Servers)),
		Builtins: make([]*rafikiv1.ClaudeTool, 0, len(inv.Builtins)),
	}
	for _, s := range inv.Servers {
		srv := &rafikiv1.ClaudeMcpServer{
			Name:      s.Name,
			ShortName: claudetools.ShortName(s.Name),
			Status:    s.Status,
			Tools:     make([]*rafikiv1.ClaudeTool, 0, len(s.Tools)),
		}
		for _, t := range s.Tools {
			srv.Tools = append(srv.Tools, &rafikiv1.ClaudeTool{Name: t.Name, Bytes: t.Bytes})
		}
		resp.Servers = append(resp.Servers, srv)
	}
	for _, t := range inv.Builtins {
		resp.Builtins = append(resp.Builtins, &rafikiv1.ClaudeTool{Name: t.Name, Bytes: t.Bytes})
	}
	if !at.IsZero() {
		resp.ListedAt = timestamppb.New(at)
	}
	return resp
}

// noteLaunchedClaudeTools records the selection a child's current launch used.
// A nil selection clears the record: the launch carried no flags, and an abort
// restart must not restore a previous launch's.
func (c *Controller) noteLaunchedClaudeTools(childID string, sel *protocol.ClaudeLaunchTools) {
	if c == nil || childID == "" {
		return
	}
	c.claudeLaunchMu.Lock()
	defer c.claudeLaunchMu.Unlock()
	if sel == nil {
		delete(c.launchedClaudeTools, childID)
		return
	}
	if c.launchedClaudeTools == nil {
		c.launchedClaudeTools = make(map[string]*protocol.ClaudeLaunchTools)
	}
	c.launchedClaudeTools[childID] = copyClaudeLaunchTools(sel)
}

// launchedClaudeToolSelection returns a copy of the selection childID's
// current launch used, or nil when it launched with none.
func (c *Controller) launchedClaudeToolSelection(childID string) *protocol.ClaudeLaunchTools {
	if c == nil {
		return nil
	}
	c.claudeLaunchMu.Lock()
	defer c.claudeLaunchMu.Unlock()
	return copyClaudeLaunchTools(c.launchedClaudeTools[childID])
}

// forgetLaunchedClaudeTools drops childID's launch records when the child
// exits, so the maps stay bounded by the live fleet. The selection record goes
// with the resolved flags: a later launch records both afresh.
func (c *Controller) forgetLaunchedClaudeTools(childID string) {
	if c == nil {
		return
	}
	c.claudeLaunchMu.Lock()
	delete(c.launchedClaudeTools, childID)
	delete(c.launchedClaudeSelections, childID)
	c.claudeLaunchMu.Unlock()
}

// copyClaudeLaunchTools deep-copies a selection so a caller cannot mutate the
// record.
func copyClaudeLaunchTools(in *protocol.ClaudeLaunchTools) *protocol.ClaudeLaunchTools {
	if in == nil {
		return nil
	}
	return &protocol.ClaudeLaunchTools{
		Tools:     claudeListPtr(claudeListValue(in.Tools)),
		StrictMCP: in.StrictMCP,
		Deny:      copyClaudeListValue(in.Deny),
	}
}

// claudeListValue dereferences an optional tri-state list. A nil pointer stays
// nil (no choice); a non-nil pointer is copied, so an empty list stays
// non-nil empty ("none").
func claudeListValue(p *[]string) []string {
	if p == nil {
		return nil
	}
	out := make([]string, len(*p))
	copy(out, *p)
	return out
}

// claudeListPtr is claudeListValue's inverse: nil stays nil, any non-nil slice
// (empty included) becomes a pointer to a copy.
func claudeListPtr(xs []string) *[]string {
	if xs == nil {
		return nil
	}
	out := make([]string, len(xs))
	copy(out, xs)
	return &out
}

// copyClaudeListValue copies a plain slice keeping nil and empty distinct.
func copyClaudeListValue(xs []string) []string {
	if xs == nil {
		return nil
	}
	out := make([]string, len(xs))
	copy(out, xs)
	return out
}
