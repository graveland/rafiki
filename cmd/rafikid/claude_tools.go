// SPDX-License-Identifier: Apache-2.0

package main

// Choosing and listing Claude Code's own MCP servers and built-in tools for a
// claude child: the spawn-time choice (`chooseClaudeTools`), the once-per-
// launch resolution into argv flags (`resolveClaudeLaunch`), the listing cache
// the resolution and ListClaudeTools share, and the ListClaudeTools RPC's
// daemon-side implementation.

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
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/proxyenv"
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
		target := claudeListingTarget{
			key:       claudeListingKeyFor(executorID, req.Cwd, c.claudeListingPassthrough(executorID, *req), req.ConfigDir, req.Env),
			model:     req.Model,
			binary:    req.PiBinary,
			configDir: req.ConfigDir,
			env:       req.Env,
		}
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
// machine it runs on. Only a claude child can be listed (anything else is
// InvalidArgument), an executor-bound child whose executor is disconnected is
// Unavailable, and refresh asks the machine again instead of answering from
// the cache. No model is called.
func (c *Controller) ListClaudeTools(ctx context.Context, childID string, refresh bool) (*rafikiv1.ListClaudeToolsResponse, error) {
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
	return claudeToolsResponse(inv, at), nil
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
