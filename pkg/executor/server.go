// Package executor implements the executor server: a Connect RPC surface over
// which the daemon dispatches filesystem and shell tool calls.
package executor

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"time"

	"connectrpc.com/connect"

	"google.golang.org/protobuf/types/known/timestamppb"

	"go.graveland.dev/rafiki/internal/providerhttp"
	"go.graveland.dev/rafiki/pkg/executorpb"
	"go.graveland.dev/rafiki/pkg/executorpb/executorpbconnect"
	"go.graveland.dev/rafiki/pkg/fundi/lsp"
	"go.graveland.dev/rafiki/pkg/fundi/lspadapter"
	"go.graveland.dev/rafiki/pkg/fundi/tools"
	"go.graveland.dev/rafiki/pkg/projectctx"
	"go.graveland.dev/rafiki/pkg/toolmeta"
)

// Options configures an executor server.
type Options struct {
	// Root is the absolute working directory this executor serves.
	Root string
	// Concurrency is the maximum number of concurrent tool calls.
	Concurrency int
	// Version is the executor build version, reported in Describe.
	Version string
	// RTK is whether tools may rewrite commands through rtk.
	//
	// Explicit, because the zero RTKMode is NOT RTKOff — rtkRewrite only
	// short-circuits on the literal "off" — so leaving this unset made every
	// executor rewrite through rtk with nobody having chosen it. It is the
	// executor operator's setting rather than the child's: the executor is a
	// different machine, and the child cannot know what is installed there.
	RTK tools.RTKMode
	// SpillDir is where oversized tool results and background job output are
	// written. Empty means os.TempDir().
	SpillDir string
	// JobOutputBudget is how many bytes of retained background-job output one
	// workspace may hold. Zero means defaultJobBudget.
	JobOutputBudget int64
	// BashPromoteAfter overrides how long a bash call blocks before moving to
	// the background. Zero means tools.BashPromoteAfter; tests set it so a
	// promotion does not take a minute.
	BashPromoteAfter time.Duration
	// LSPConfig is the path to an lsp.json describing language servers this
	// executor may start. Empty means auto-detect what is installed on PATH.
	//
	// The executor is the right place to decide this and the child is not: the
	// child cannot know what toolchain is installed on a machine it has never
	// seen, which is the same reasoning that made RTK an executor option.
	LSPConfig string

	// NoLSP disables language servers entirely on this executor.
	NoLSP bool
	// Env is the environment EVERYTHING this executor spawns runs under:
	// tool subprocesses (ToolOpts.Env), language servers, and the daraja and
	// script children Launch hosts. nil means os.Environ() at each spawn —
	// the legacy behavior, which a long-lived process should not rely on:
	// serve builds this ONCE, as a snapshot of the process environment taken
	// right after the environment files are applied, so the overrides file's
	// values (PATH above all — launchd seeds its own and the operator's
	// executor-overrides.env is the sanctioned way to fix it) keep winning
	// over anything that later mutates the process environment, however that
	// mutation happens.
	Env []string

	// Proxies is the LLM-endpoint allowlist: name -> base URL, from repeated
	// --proxy flags. Empty means this executor forwards nothing, which is the
	// default and the right one — relaying is opt-in per machine.
	Proxies map[string]string

	// LaunchKinds are the child protocols this executor will host, from
	// --launch. Empty means none, deliberately: hosting is opt-in.
	LaunchKinds []string

	// MCPCommands is the MCP server-process allowlist: name -> argv, from
	// repeated --mcp-command flags. Empty means this executor hosts no MCP
	// servers, which is the default and the right one.
	//
	// The argv lives HERE and never travels for a declared name: a caller names
	// a server, and this map decides what that name runs, under this process's
	// own environment and working directory. A daemon may also send an argv of
	// its own definition, unless MCPDeclaredOnly is set.
	MCPCommands map[string][]string

	// MCPDeclaredOnly refuses MCPStdioStart.argv and ProxyStart.target_url:
	// this executor runs only the MCP servers declared on its command line,
	// and Describe reports mcp_definitions false.
	MCPDeclaredOnly bool

	// SkillsSync lets the daemon push its skill corpus onto this executor's
	// Claude config directory. Off by default: it writes into the operator's
	// home directory, which is not something to enable by accident.
	SkillsSync bool

	// PyModulesSync lets the daemon push this executor's owner's pymodule
	// corpus onto its disposable cache directory. Off by default, same
	// reasoning as SkillsSync.
	PyModulesSync bool

	// RepoSync lets the daemon refresh this executor's owner's
	// registered repos into its pymodule-repo cache: the executor clones or
	// fetches a repo its owner registered, which means
	// running `git` as a subprocess against whatever URL was registered.
	// Off by default, same reasoning as SkillsSync.
	RepoSync bool

	// SandboxMountRoots are the host paths a sandboxed child's container may
	// bind-mount from, from repeated --sandbox-mount-root flags. A bind whose
	// source is not under one of these (or the relay dir) is refused by the
	// docker proxy guard before the create request reaches the daemon. Empty
	// means no bind is permitted, which is the right default: the operator of
	// this machine, not the daemon, decides what it will expose.
	SandboxMountRoots []string

	// SandboxRelayDir is the one directory (beyond the mount roots) a sandbox
	// container may bind-mount from — the host side of the rafiki relay socket.
	// It is checked by equality rather than containment so that handing the
	// container one socket does not hand it the whole directory tree above it.
	SandboxRelayDir string

	// SandboxRelayVolume is the name of the docker volume a foothold container
	// serves the relay socket on. Mutually exclusive with SandboxRelayDir.
	SandboxRelayVolume string

	// BeforeSandboxCreate, when non-nil, runs after the docker create guard
	// passes and before a container-create is forwarded. A non-nil error refuses
	// the create (Unavailable). The foothold's Ensure is wired here.
	BeforeSandboxCreate func(context.Context) error

	// ConnectAddr is the daemon address this executor itself dials, "host:port";
	// empty when it dials none (unix socket, stdio, or a relay). A launcher uses
	// it as the address a target should reach: the probe asks the target whether
	// it can, and a direct launch hands it to the remote executor as its
	// --connect. It is never sent to the daemon and gates nothing.
	ConnectAddr string
}

// Server implements executorpbconnect.ExecutorServiceHandler.
type Server struct {
	executorpbconnect.UnimplementedExecutorServiceHandler
	id      string
	opts    Options
	labels  map[string]string
	reg     *tools.Registry
	tracker *tools.FileTracker
	jobs    *jobRegistry
	sem     chan struct{} // bounds concurrent Execute calls
	wsReg   *workspaceRegistry
	lsp     *lsp.Manager

	projectFactsSlots   chan struct{} // separate from Execute; only held by actual facts workers
	projectFactsWaiters chan struct{} // handlers waiting for a facts worker
	projectFactsResolve func(string, string) (string, error)
	projectFactsLoad    func(context.Context, string) (projectctx.Facts, error)

	// proxyMu guards proxyClients, which caches one HTTP client per declared
	// proxy name that points at a unix socket. Built lazily; never held across
	// a request (the pool/cache lock must not be held while dialing).
	proxyMu      sync.Mutex
	proxyClients map[string]*http.Client
	// definitionClient serves ProxyStart.target_url: a dedicated client with
	// no environment proxy and same-origin redirects only.
	definitionClient *http.Client

	// mcpBudgetsMu guards mcpBudgets: one spawn budget per budget key
	// (name:<name> for a declared command, def:<budget_key> for a definition),
	// shared by every stream on this executor (a shared laptop can have ten
	// children retrying at once; see mcpBudget).
	mcpBudgetsMu sync.Mutex
	mcpBudgets   map[string]*mcpBudget
}

// NewServer returns a Server ready to be mounted on an HTTP mux.
func NewServer(opts Options) *Server {
	if opts.Concurrency <= 0 {
		opts.Concurrency = 6
	}
	if opts.SpillDir == "" {
		opts.SpillDir = os.TempDir()
	}
	if opts.RTK == "" {
		opts.RTK = tools.RTKAuto
	}
	// MaterializeOnly, not MaterializeAll: the full blueprint would give the
	// executor the parent's credentialed tools and a nil task store.
	tracker := tools.NewFileTracker()
	// The job registry is built BEFORE the root registry so the registry's
	// bash tool can be handed its Backgrounder: the auto-background seam is
	// wired at Materialize time, and a backgrounder over a registry that does
	// not exist yet would be a nil one.
	jobs := newJobRegistry(opts.SpillDir, opts.Root, opts.JobOutputBudget)
	reg, lspMgr := registryFor(opts, opts.Root, tracker, &registryBackgrounder{r: jobs, workspaceID: ""})
	return &Server{
		id:   randomID(),
		opts: opts,
		labels: map[string]string{
			"rafiki/executor-version": opts.Version,
		},
		projectFactsResolve: resolveWorkdir,
		projectFactsLoad:    projectctx.LoadFacts,
		projectFactsSlots:   make(chan struct{}, projectFactsConcurrency),
		projectFactsWaiters: make(chan struct{}, projectFactsWaitCapacity),
		reg:                 reg,
		tracker:             tracker,
		jobs:                jobs,
		sem:                 make(chan struct{}, opts.Concurrency),
		wsReg:               newWorkspaceRegistry(),
		lsp:                 lspMgr,
		mcpBudgets:          map[string]*mcpBudget{},
	}
}

// registryFor materializes the workspace-tier tool registry a root serves,
// plus the language-server manager rooted at that root (nil when this machine
// has none to offer). NewServer builds it once for opts.Root; Provision builds
// one per workspace so a workspace whose workdir differs from the root gets
// tools that start THERE — bash's cmd.Dir, the file tools' relative-path
// resolution and the LSP root all follow the workspace, not the process.
//
// tracker is shared across every registry this server ever builds: the
// read-before-edit invariant is per-path, and two workspaces can touch the
// same file when one workdir contains the other.
//
// bg is the tools.Backgrounder the registry's bash tool gets: the executor's
// job registry scoped to the workspace this registry serves ("" for the
// executor's root). It is wired here rather than left nil because bash only
// auto-backgrounds when BOTH the call opted in AND a backgrounder was
// provided; a missing one silently keeps kill-at-timeout.
func registryFor(opts Options, root string, tracker *tools.FileTracker, bg tools.Backgrounder) (*tools.Registry, *lsp.Manager) {
	opt := toolOptsFor(opts, root)
	opt.FileTracker = tracker
	opt.Backgrounder = bg

	// Language servers run HERE because the files are here. A manager started
	// in the daemon would index the daemon's filesystem and answer about files
	// the agent is not editing — and lsp_rename would write to them.
	lspMgr := newLSPManager(opts, root)
	if lspMgr != nil {
		opt.LSP = lspadapter.New(lspMgr, tracker)
		opt.FileChanged = lspMgr
	}

	return tools.DefaultBlueprint.MaterializeOnly(opt, tools.ExecutorLocalTools()), lspMgr
}

// newLSPManager builds the executor's language-server manager rooted at root,
// or returns nil when there is nothing to manage.
//
// nil is a real answer, not a failure: an executor on a machine with no
// toolchain installed should serve no LSP tools at all rather than eight that
// can only answer "executable file not found in $PATH", which costs the model a
// turn to learn nothing.
func newLSPManager(opts Options, root string) *lsp.Manager {
	if opts.NoLSP {
		return nil
	}

	var cfg lsp.Config
	if opts.LSPConfig != "" {
		var err error
		cfg, err = lsp.LoadConfig(opts.LSPConfig)
		if err != nil {
			slog.Warn("executor: lsp config unreadable; continuing without language servers",
				"path", opts.LSPConfig, "error", err)
			return nil
		}
	} else {
		cfg = lsp.AutoDetect()
	}
	if len(cfg.Servers) == 0 {
		return nil
	}

	mgr := lsp.NewManager(cfg, root, opts.Env)
	if !mgr.HasInstalledServer() {
		slog.Warn("executor: no configured language server found on PATH; lsp tools disabled",
			"config", opts.LSPConfig)
		return nil
	}
	return mgr
}

// Close stops everything the server owns.
//
// Language servers are subprocesses that index a whole tree; leaving one
// running after the executor exits leaks a process holding significant memory,
// and on a laptop executor that memory is the operator's.
//
// It exists only now because the executor previously owned nothing with a
// lifetime — the tool registry is values, and jobs are bounded by the workspace
// they belong to. A subprocess is the first thing that outlives the request
// that made it.
func (s *Server) Close() error {
	if s.lsp != nil {
		s.lsp.Shutdown(context.Background())
	}
	s.proxyMu.Lock()
	if s.definitionClient != nil {
		s.definitionClient.CloseIdleConnections()
	}
	s.proxyMu.Unlock()
	return nil
}

// toolOptsFor maps the executor's options onto the tool options its registry is
// built from, rooted at root — opts.Root for the executor's own registry, the
// workspace's workdir for a per-workspace one. Extracted so the mapping is
// testable: every field here was once simply absent, and an unset ToolOpts
// field does not fail — it takes a zero value that may not mean what the zero
// value looks like. RTK is the example: RTKMode("") is not RTKOff, so leaving
// it unset made every executor rewrite through rtk with nobody having chosen it.
func toolOptsFor(opts Options, root string) tools.ToolOpts {
	return tools.ToolOpts{
		Cwd:          root,
		RTK:          opts.RTK,
		OutputPolicy: tools.OutputPolicy{SpillDir: opts.SpillDir},
		Env:          opts.Env,

		BashPromoteAfter: opts.BashPromoteAfter,
		// Web is set unconditionally: the executor has no web POLICY of its
		// own — the daemon's ToolsWeb decides whether an agent's tools[]
		// contains download, and this registry only materializes workspace
		// tools (ExecutorLocalTools), so webfetch/websearch (daemon tier) are
		// never built here. What the flag does buy is materializing download;
		// whether it can actually reach the network is the host's business
		// (a sandbox with network=none fails the dial, which is correct).
		Web: true,
	}
}

func (s *Server) Describe(
	_ context.Context,
	_ *connect.Request[executorpb.DescribeRequest],
) (*connect.Response[executorpb.DescribeResponse], error) {
	resp := connect.NewResponse(&executorpb.DescribeResponse{
		ExecutorId:          s.id,
		Platform:            runtime.GOOS + "/" + runtime.GOARCH,
		Roots:               []string{s.opts.Root},
		Concurrency:         int32(s.opts.Concurrency),
		Tools:               s.servedTools(),
		Version:             s.opts.Version,
		SelfReportedLabels:  s.labels,
		Proxies:             s.ProxyNames(),
		LaunchKinds:         s.LaunchKinds(),
		SkillsSync:          s.opts.SkillsSync,
		PymodulesSync:       s.opts.PyModulesSync,
		RepoSync:            s.opts.RepoSync,
		TreeSync:            true,
		McpCommands:         s.MCPCommandNames(),
		SandboxMountRoots:   append([]string(nil), s.opts.SandboxMountRoots...),
		SandboxRelayDir:     s.opts.SandboxRelayDir,
		SandboxRelayVolume:  s.opts.SandboxRelayVolume,
		CallEnv:             true,
		McpDefinitions:      !s.opts.MCPDeclaredOnly,
		McpChildServers:     true,
		ClaudeToolSelection: true,
	})
	resp.Header().Set(providerhttp.RelayHeader, "1")
	return resp, nil
}

// LaunchKinds returns the declared launchable kinds, for DescribeResponse.
func (s *Server) LaunchKinds() []string {
	return append([]string(nil), s.opts.LaunchKinds...)
}

// servedTools returns the tool names this executor's registry actually holds.
//
// This is the truth Describe advertises. The static RoutedToExecutor() includes
// the parent-side background-job verbs (which this registry does not contain)
// and the lsp_* family even when no language server is installed, so using it
// here over-claimed both. The parent builds a child's tools[] from this list,
// so it must be exactly what Execute can run.
func (s *Server) servedTools() []string {
	names := make([]string, 0, 16)
	for _, def := range s.reg.Definitions() {
		names = append(names, def.Name)
	}
	return names
}

func (s *Server) Health(
	_ context.Context,
	_ *connect.Request[executorpb.HealthRequest],
) (*connect.Response[executorpb.HealthResponse], error) {
	var diskFree int64
	if free, err := freeBytes(s.opts.Root); err == nil {
		diskFree = int64(free)
	}
	return connect.NewResponse(&executorpb.HealthResponse{
		DiskFreeBytes:  diskFree,
		RunningHandles: s.jobs.running(),
	}), nil
}

func (s *Server) Provision(
	_ context.Context,
	req *connect.Request[executorpb.ProvisionRequest],
) (*connect.Response[executorpb.ProvisionResponse], error) {
	// The request's mounts, network and workspace_mode are ignored, and the
	// response's isolation is left EMPTY on purpose. This process serves the
	// filesystem it can see; what that view can reach is decided by its
	// filesystem — the container's mounts, chosen in `docker run`, or the host
	// user's permissions — and described, for humans and for selectors, on the
	// executor's row. An isolation string invented here would be the executor
	// asserting a fact that gates it.
	//
	workdir, err := resolveWorkdir(req.Msg.GetWorkdir(), s.opts.Root)
	var pending string
	if err != nil {
		if !req.Msg.GetAllowMissingWorkdir() || !errors.Is(err, os.ErrNotExist) {
			return nil, connect.NewError(connect.CodeInvalidArgument, err)
		}
		pending, workdir = filepath.Clean(req.Msg.GetWorkdir()), s.opts.Root
	}
	// Per-workspace options: the pinned env plus this child's agent markers
	// (tools.AgentEnv), so tool shells on this executor can tell an agent is
	// driving them and which child it is.
	wsOpts := s.opts
	wsOpts.Env = tools.AgentEnv(s.opts.Env, req.Msg.GetChildId())
	// The id is minted BEFORE the registry is built so the backgrounder the
	// registry's bash tool gets is scoped to this workspace: a job started
	// through it must carry this workspace's id, or Release would not end it.
	id := randomID()
	reg, lspMgr := registryFor(wsOpts, workdir, s.tracker, &registryBackgrounder{r: s.jobs, workspaceID: id})
	ws := &workspace{
		id:      id,
		workdir: workdir,
		pending: pending,
		opts:    wsOpts,
		roots:   []string{s.opts.Root},
		reg:     reg,
		lsp:     lspMgr,
	}
	s.wsReg.put(ws)
	return connect.NewResponse(&executorpb.ProvisionResponse{
		WorkspaceId:    ws.id,
		Roots:          ws.roots,
		Workdir:        workdir,
		PendingWorkdir: pending,
	}), nil
}

// resolveWorkdir validates a requested workdir against the executor's own
// filesystem view. Empty means the root. A requested path must exist and be a
// directory HERE — this executor's view of the filesystem is the only
// vocabulary it shares with the caller, and a path it cannot see is exactly
// "somewhere the child cannot write", which the proto refuses rather than
// silently starting in.
//
// Deliberately NOT required: that the workdir sit under the root. A native
// executor has no path confinement — bash can reach the whole machine — so an
// under-root check is not a boundary, and it would refuse the sibling git
// worktrees coordinators create beside a repository to isolate workers. The
// existence check is what does the real work for container executors: a host
// path that is not one of the container's mounts does not exist in the
// container's view, so it is rejected here with the same error.
func resolveWorkdir(requested, root string) (string, error) {
	if requested == "" {
		return root, nil
	}
	cleaned := filepath.Clean(requested)
	if !filepath.IsAbs(cleaned) {
		return "", fmt.Errorf("workdir %q must be an absolute path in the executor's filesystem", requested)
	}
	info, err := os.Stat(cleaned)
	if err != nil {
		return "", fmt.Errorf("workdir %q does not exist in this executor's filesystem: %w", requested, err)
	}
	if !info.IsDir() {
		return "", fmt.Errorf("workdir %q is not a directory", requested)
	}
	return cleaned, nil
}

func (s *Server) Release(
	_ context.Context,
	req *connect.Request[executorpb.ReleaseRequest],
) (*connect.Response[executorpb.ReleaseResponse], error) {
	id := req.Msg.WorkspaceId
	if ws := s.wsReg.remove(id); ws != nil {
		s.jobs.releaseWorkspace(id)
		ws.shutdown()
	}

	// Idempotent: release a non-existent workspace without error.
	return connect.NewResponse(&executorpb.ReleaseResponse{}), nil
}

func (s *Server) Execute(
	ctx context.Context,
	req *connect.Request[executorpb.ExecuteRequest],
	stream *connect.ServerStream[executorpb.ExecuteResponse],
) error {
	msg := req.Msg

	// The call's extra environment (granted secret values) is attached ONCE,
	// before any path can run the tool, so the foreground call, an
	// auto-background promotion and an explicit background job cannot disagree
	// about what the call's environment is. Nothing logs it: it is a secret.
	if len(msg.Env) > 0 {
		ctx = tools.WithCallEnv(ctx, msg.Env)
	}

	// A present timeout must be a valid Duration; unset or zero means no
	// timeout, exactly as the old timeout_ms=0 did.
	if t := msg.GetTimeout(); t != nil {
		if err := t.CheckValid(); err != nil {
			return connect.NewError(connect.CodeInvalidArgument, err)
		}
	}

	// Look up the workspace. An empty workspace_id means the executor's own
	// root.
	var ws *workspace
	if msg.WorkspaceId != "" {
		var ok bool
		ws, ok = s.wsReg.get(msg.WorkspaceId)
		if !ok {
			return stream.Send(&executorpb.ExecuteResponse{
				Event: &executorpb.ExecuteResponse_Failed{
					Failed: &executorpb.Failure{
						Code:    executorpb.Failure_CODE_EXECUTOR_LOST,
						Message: fmt.Sprintf("unknown workspace %q", msg.WorkspaceId),
					},
				},
			})
		}
	}

	reg, dir := s.reg, s.opts.Root
	if ws != nil {
		var notice *executorpb.WorkdirNotice
		reg, dir, notice = s.workspaceTools(ws)
		if reg == nil {
			return connect.NewError(connect.CodeNotFound, errors.New("workspace released"))
		}
		if notice != nil {
			if err := stream.Send(&executorpb.ExecuteResponse{Event: &executorpb.ExecuteResponse_Workdir{Workdir: notice}}); err != nil {
				return err
			}
		}
	}

	if msg.Background && msg.Tool == "bash" {
		return s.startBackground(ctx, msg, ws, dir, stream)
	}

	// Bound concurrent tool calls. Describe advertises Options.Concurrency
	// and the README documents it; without this it is decoration.
	select {
	case s.sem <- struct{}{}:
		defer func() { <-s.sem }()
	case <-ctx.Done():
		return ctx.Err()
	}

	// A bash call eligible for auto-background OWNS its own deadline, so the
	// caller's msg.Timeout must NOT be imposed on it. runAuto's promote timer
	// fires at the call's timeout_ms and the call ends at promote; wrapping ctx
	// with msg.Timeout would let a caller deadline that is not comfortably
	// greater than timeout_ms pre-empt (or race) the promote, and the
	// DeadlineExceeded check below would then override a live, promoted job with
	// CODE_TIMEOUT — orphaning a job whose exit event still arrives for a call
	// the daemon counts as failed. Every registry this server builds carries a
	// Backgrounder (registryFor), so the flag alone decides the auto path.
	bashAuto := msg.Tool == "bash" && msg.AutoBackground

	// Honour the client's deadline, EXCEPT on the auto path: there bash's own
	// promote timer is the deadline (see bashAuto above), and the executor must
	// not add a second one that could fire first.
	if d := msg.GetTimeout().AsDuration(); d > 0 && !bashAuto {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, d)
		defer cancel()
	}

	// Verify expect_mtime before dispatching.
	for path, expectedNS := range msg.ExpectMtime {
		info, err := os.Stat(path)
		if err != nil {
			return stream.Send(&executorpb.ExecuteResponse{
				Event: &executorpb.ExecuteResponse_Failed{
					Failed: &executorpb.Failure{
						Code:    executorpb.Failure_CODE_TOOL_FAILED,
						Message: "file changed under us: " + err.Error(),
					},
				},
			})
		}
		expected := time.Unix(0, expectedNS)
		if !info.ModTime().Equal(expected) {
			return stream.Send(&executorpb.ExecuteResponse{
				Event: &executorpb.ExecuteResponse_Failed{
					Failed: &executorpb.Failure{
						Code: executorpb.Failure_CODE_DENIED,
						Message: fmt.Sprintf("%s was modified on disk since it was last read (expected mtime %s, found %s)",
							path, expected, info.ModTime()),
					},
				},
			})
		}
	}

	// Bash owns the promotion threshold and the command kill deadline.
	if bashAuto {
		ctx = tools.WithAutoBackground(ctx, msg.Owner)
		if d := msg.GetPromoteAfter().AsDuration(); d > 0 {
			ctx = tools.WithPromoteAfter(ctx, d)
		}
	}

	toolRes, err := reg.Execute(ctx, msg.Tool, json.RawMessage(msg.InputJson))

	// Check the deadline before the tool's own error, and even when the
	// tool reports success: bash specifically treats a killed-by-context
	// command as a completed call and folds a "[bash: command timed out
	// ...]" note into its (nil-error) result text rather than returning an
	// error, so err == nil is not proof the deadline held. Once our own
	// timeout has elapsed the call is CODE_TIMEOUT regardless of what the
	// tool itself reports.
	//
	// Gated on !bashAuto: on the auto path ctx carries no executor deadline at
	// all (the wrapper above was skipped), so a done ctx there means only
	// Canceled — a client disconnect, which runAuto has already discarded on.
	// A DeadlineExceeded can never describe the auto path.
	if !bashAuto && errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return stream.Send(&executorpb.ExecuteResponse{
			Event: &executorpb.ExecuteResponse_Failed{
				Failed: &executorpb.Failure{
					Code:    executorpb.Failure_CODE_TIMEOUT,
					Message: fmt.Sprintf("tool %q exceeded timeout=%s", msg.Tool, msg.GetTimeout().AsDuration()),
				},
			},
		})
	}
	if err != nil {
		return stream.Send(&executorpb.ExecuteResponse{
			Event: &executorpb.ExecuteResponse_Failed{
				Failed: &executorpb.Failure{
					Code:    executorpb.Failure_CODE_TOOL_FAILED,
					Message: err.Error(),
				},
			},
		})
	}

	result := &executorpb.Result{
		Content:       encodeToolResult(toolRes),
		ObservedMtime: s.collectObservedMtimes(msg.Tool, msg.InputJson),
		PromotedJob:   toolRes.PromotedJob,
	}
	return stream.Send(&executorpb.ExecuteResponse{
		Event: &executorpb.ExecuteResponse_Result{Result: result},
	})
}

// encodeToolResult turns a tool's result into the executor wire's content
// blocks: images first, then text. The order mirrors the request-side block
// order so an executor round-trip and an in-process call produce identical
// sequences.
func encodeToolResult(r toolmeta.Result) []*executorpb.ContentBlock {
	blocks := make([]*executorpb.ContentBlock, 0, len(r.Images)+1)
	for _, img := range r.Images {
		if len(img.Data) == 0 {
			continue
		}
		blocks = append(blocks, &executorpb.ContentBlock{
			Block: &executorpb.ContentBlock_Image{Image: &executorpb.ImageBlock{MediaType: img.MediaType, Data: img.Data}},
		})
	}
	blocks = append(blocks, &executorpb.ContentBlock{
		Block: &executorpb.ContentBlock_Text{Text: r.Text},
	})
	return blocks
}

// startBackground launches a bash command as a background job and streams the
// handle back immediately.
func (s *Server) startBackground(
	ctx context.Context,
	msg *executorpb.ExecuteRequest,
	ws *workspace,
	dir string,
	stream *connect.ServerStream[executorpb.ExecuteResponse],
) error {
	var in struct {
		Command string `json:"command"`
	}
	if err := json.Unmarshal(msg.InputJson, &in); err != nil || in.Command == "" {
		return stream.Send(&executorpb.ExecuteResponse{
			Event: &executorpb.ExecuteResponse_Failed{
				Failed: &executorpb.Failure{
					Code:    executorpb.Failure_CODE_TOOL_FAILED,
					Message: "background bash requires a command",
				},
			},
		})
	}

	wsID := ""
	if ws != nil {
		wsID = ws.id
	}

	// A background job is never rewritten through rtk, whatever Options.RTK
	// says, and that is deliberate rather than an omission. The rewrite is only
	// safe because bash.go can watch stderr after the command exits and re-run
	// the original when rtk itself refused — a long-running job offers no exit
	// to inspect and no output it could take back, so a rewrite here would be
	// one with no way to undo it.
	//
	// The registry builds the command. It used to be built here, which is how
	// the background path came to run `sh -c` for a workspaced job and
	// `bash -c` for a bare one.
	// Background jobs start in the workspace's workdir too — a job launched
	// from a worktree must not silently run in the executor's root, or its
	// build outputs and git commands land in the wrong tree.
	//
	// The call's extra env goes with it: a job keeps the environment it was
	// started with, so the values are read from ctx once, here.
	handle, err := s.jobs.startWithEnv(in.Command, msg.CallId, wsID, dir, msg.Owner, tools.CallEnvEntries(ctx))
	if err != nil {
		return stream.Send(&executorpb.ExecuteResponse{
			Event: &executorpb.ExecuteResponse_Failed{
				Failed: &executorpb.Failure{
					Code:    executorpb.Failure_CODE_TOOL_FAILED,
					Message: "background bash failed to start: " + err.Error(),
				},
			},
		})
	}

	return stream.Send(&executorpb.ExecuteResponse{
		Event: &executorpb.ExecuteResponse_Handle{Handle: handle},
	})
}

// WatchJobs streams background-job lifecycle events for this executor. One
// stream per daemon connection covers every job: the replay (a JobRunning for
// every running job, a JobExited for every finished unacked one) is sent first,
// then ReplayComplete marks its end, then live events follow. A subscriber that
// falls behind is ended with CodeUnavailable rather than silently skipped; the
// daemon resubscribes and the replay covers everything unacked.
func (s *Server) WatchJobs(
	ctx context.Context,
	_ *connect.Request[executorpb.WatchJobsRequest],
	stream *connect.ServerStream[executorpb.WatchJobsResponse],
) error {
	// Register the subscriber and build the replay in ONE critical section, so
	// an event is either in the replay or on the live channel, never both and
	// never reordered.
	ch, running, exited, cancel := s.jobs.subscribeSnapshot()
	defer cancel()

	for _, ev := range running {
		if err := stream.Send(jobRunningResponse(ev)); err != nil {
			return err
		}
	}
	for _, ev := range exited {
		if err := stream.Send(jobExitedResponse(ev)); err != nil {
			return err
		}
	}
	if err := stream.Send(&executorpb.WatchJobsResponse{
		Event: &executorpb.WatchJobsResponse_ReplayComplete{ReplayComplete: &executorpb.ReplayComplete{}},
	}); err != nil {
		return err
	}

	for {
		select {
		case <-ctx.Done():
			// The daemon went away; a fresh subscribe replays everything
			// unacked. Not an error.
			return nil
		case ev, ok := <-ch:
			if !ok {
				// The registry closed the channel because this subscriber
				// could not keep up. Signal a resubscribe rather than pretend
				// the stream is still healthy.
				return connect.NewError(connect.CodeUnavailable,
					errors.New("job event subscriber fell behind; resubscribe"))
			}
			msg := jobRunningResponse(ev)
			if !ev.running {
				msg = jobExitedResponse(ev)
			}
			if err := stream.Send(msg); err != nil {
				return err
			}
		}
	}
}

// AckJobExits records that finished jobs' exits have been delivered, so they
// stop being replayed and become eligible for byte-budget eviction.
func (s *Server) AckJobExits(
	_ context.Context,
	req *connect.Request[executorpb.AckJobExitsRequest],
) (*connect.Response[executorpb.AckJobExitsResponse], error) {
	s.jobs.ack(req.Msg.Handles)
	return connect.NewResponse(&executorpb.AckJobExitsResponse{}), nil
}

// jobRunningResponse renders a running-job event.
func jobRunningResponse(ev jobEvent) *executorpb.WatchJobsResponse {
	return &executorpb.WatchJobsResponse{
		Event: &executorpb.WatchJobsResponse_Running{Running: &executorpb.JobRunning{
			Handle:      ev.handle,
			WorkspaceId: ev.workspaceID,
			Owner:       ev.owner,
			Command:     ev.command,
		}},
	}
}

// jobExitedResponse renders an exited-job event.
func jobExitedResponse(ev jobEvent) *executorpb.WatchJobsResponse {
	return &executorpb.WatchJobsResponse{
		Event: &executorpb.WatchJobsResponse_Exited{Exited: &executorpb.JobExited{
			Handle:      ev.handle,
			WorkspaceId: ev.workspaceID,
			Owner:       ev.owner,
			Command:     ev.command,
			ExitCode:    int32(ev.exitCode),
			FinishedAt:  timestamppb.New(ev.finishedAt),
		}},
	}
}

func (s *Server) Cancel(
	ctx context.Context,
	req *connect.Request[executorpb.CancelRequest],
) (*connect.Response[executorpb.CancelResponse], error) {
	handle := req.Msg.CallId
	if err := s.jobs.kill(handle); err != nil {
		slog.Warn("executor: cancel failed", "handle", handle, "error", err)
	}
	return connect.NewResponse(&executorpb.CancelResponse{}), nil
}

// JobOutput is the one-shot poll behind bash_output. It never blocks: it
// answers from the ring as it stands and returns immediately, whether or not
// the job has exited.
func (s *Server) JobOutput(
	ctx context.Context,
	req *connect.Request[executorpb.JobOutputRequest],
) (*connect.Response[executorpb.JobOutputResponse], error) {
	data, total, exited, code, found := s.jobs.output(req.Msg.Handle, req.Msg.Since)
	return connect.NewResponse(&executorpb.JobOutputResponse{
		Data:     data,
		Total:    total,
		Exited:   exited,
		ExitCode: int32(code),
		Found:    found,
	}), nil
}

// collectObservedMtimes stats files touched by a tool call and returns their
// current mtimes. The parent uses these to populate its FileTracker so it can
// pass expect_mtime on the next write.
func (s *Server) collectObservedMtimes(tool string, input json.RawMessage) map[string]int64 {
	paths := filePathsFromInput(tool, input)
	if len(paths) == 0 {
		return nil
	}
	out := make(map[string]int64, len(paths))
	for _, p := range paths {
		info, err := os.Stat(p)
		if err != nil {
			continue
		}
		out[p] = info.ModTime().UnixNano()
	}
	return out
}

// filePathsFromInput extracts file paths from a tool's JSON input for mtime
// reporting. Best-effort: it only parses fields that carry a single file path
// (read, write, edit); directory tools (glob, grep, ls) are omitted because
// their observed set is unbounded.
func filePathsFromInput(tool string, input json.RawMessage) []string {
	switch tool {
	case "read", "write", "edit":
		var in struct {
			FilePath string `json:"file_path"`
		}
		if json.Unmarshal(input, &in) == nil && in.FilePath != "" {
			return []string{in.FilePath}
		}
	}
	return nil
}

func randomID() string {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		slog.Warn("executor: crypto/rand failed, using fallback id", "err", err)
		return "fallback"
	}
	return hex.EncodeToString(b[:])
}
