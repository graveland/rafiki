// Package main is the rafiki daemon entry point. It sets up directories, loads
// persisted state, starts the UDS server, and blocks until a signal triggers
// graceful shutdown. (rafiki began as a fork of pi-controller, and the control
// plane still speaks the same newline-delimited JSON frame protocol.)
package main

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
	"go.opentelemetry.io/otel/trace/noop"

	"go.graveland.dev/rafiki/pkg/chatgptauth"
	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/compactopsdb"
	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/darajapool"
	"go.graveland.dev/rafiki/pkg/execpool"
	"go.graveland.dev/rafiki/pkg/executorinstall"
	"go.graveland.dev/rafiki/pkg/executorinstalldb"
	"go.graveland.dev/rafiki/pkg/executors"
	"go.graveland.dev/rafiki/pkg/executorsdb"
	"go.graveland.dev/rafiki/pkg/fundi/tools"
	"go.graveland.dev/rafiki/pkg/llm"
	"go.graveland.dev/rafiki/pkg/mcpdefsdb"
	"go.graveland.dev/rafiki/pkg/mcpoauth"
	"go.graveland.dev/rafiki/pkg/modelaliasdb"
	"go.graveland.dev/rafiki/pkg/oidclogin"
	"go.graveland.dev/rafiki/pkg/paths"
	"go.graveland.dev/rafiki/pkg/persist"
	"go.graveland.dev/rafiki/pkg/pinsdb"
	"go.graveland.dev/rafiki/pkg/presetsdb"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/providercreds"
	"go.graveland.dev/rafiki/pkg/providercredsdb"
	"go.graveland.dev/rafiki/pkg/providerkeysdb"
	"go.graveland.dev/rafiki/pkg/providers"
	"go.graveland.dev/rafiki/pkg/pymodules"
	"go.graveland.dev/rafiki/pkg/pymodulesdb"
	"go.graveland.dev/rafiki/pkg/rafikidconfig"
	"go.graveland.dev/rafiki/pkg/rawtrace"
	"go.graveland.dev/rafiki/pkg/repos"
	"go.graveland.dev/rafiki/pkg/reposdb"
	"go.graveland.dev/rafiki/pkg/routepolicy"
	"go.graveland.dev/rafiki/pkg/routing"
	"go.graveland.dev/rafiki/pkg/sandbox"
	"go.graveland.dev/rafiki/pkg/sandboxdb"
	"go.graveland.dev/rafiki/pkg/schedulesdb"
	"go.graveland.dev/rafiki/pkg/secretbox"
	"go.graveland.dev/rafiki/pkg/secretsdb"
	"go.graveland.dev/rafiki/pkg/server"
	"go.graveland.dev/rafiki/pkg/skills"
	"go.graveland.dev/rafiki/pkg/skillsdb"
	"go.graveland.dev/rafiki/pkg/store"
	"go.graveland.dev/rafiki/pkg/tagsdb"
	"go.graveland.dev/rafiki/pkg/telemetry"
	"go.graveland.dev/rafiki/pkg/upgradeconn"
	"go.graveland.dev/rafiki/pkg/users"
	"go.graveland.dev/rafiki/pkg/usersdb"
	"go.graveland.dev/rafiki/pkg/version"
)

// modelCatalogTTL matches llm.NewClient's own default (the catalog a
// ClientOption-less client would build for itself) — sharing one instance
// between the proxy face and the Controller (ChildSummary's ContextWindow)
// only makes sense if both see the same refresh cadence.
const modelCatalogTTL = time.Hour

func main() {
	// Fill gaps in the process environment before dispatch, including for
	// the operator's wrapped command in proxy record --exec.
	serviceEnvPath = paths.ServiceEnvFile()
	serviceEnvKeys = configEnvSet(loadServiceEnv(serviceEnvPath))

	// Match Cobra's routing, including flags before the subcommand. Rebuild
	// after injection so flag defaults use the resolved environment.
	normalizeArgsForPflag()
	root := newRootCmd()
	target, _, _ := root.Find(os.Args[1:])
	// The recorder and its --exec child get ordinary environment inheritance.
	// The recorder does not validate daemon TOML or interpret database settings.
	if target.CommandPath() != "rafikid proxy record" {
		if target.CommandPath() == "rafikid config migrate" && !serviceEnvKeys["PGPASSWORD"] {
			inheritedPGPassword = rafikidconfig.InheritedPasswordOverride()
		}
		if err := injectDaemonConfig(); err != nil {
			if target.Parent() != root || target.Name() != protocol.KindFundi {
				slog.Error("rafikid.toml", "error", err)
				os.Exit(1)
			}
			// A new subprocess can inherit settings from a running daemon whose
			// on-disk config no longer parses. Do not reload any invalid settings.
			slog.Warn("fundi is using environment and defaults without rafikid.toml", "error", err)
		}
		if err := consumePGCredentials(); err != nil {
			slog.Error("could not isolate database credentials", "error", err)
			os.Exit(1)
		}
		root = newRootCmd()
	}

	// Resolve the config paths once at startup for the help text.
	root.Long = rootLong()

	if err := root.Execute(); err != nil {
		fmt.Fprintln(os.Stderr, "rafikid:", err)
		os.Exit(1)
	}
}

// rootLong returns the full daemon usage string with resolved config paths.
func rootLong() string {
	var b strings.Builder
	fmt.Fprintln(&b, `rafikid — coding-agent controller daemon and native agent runtime.

Subcommands:
  fundi     Run one agent child on stdio (pi rpc protocol).
            Spawned by the daemon; see 'rafikid fundi -h'.
  agent     DSN-backed insights CLI: stats|search|export|
            analyze|findings. See 'rafikid agent' with no verb.
  config    Show daemon settings or migrate service.env settings to TOML.
  migrate   Apply the conversations schema migration chain.
  tree      Inspect the conversation tree; 'tree check' verifies its
            invariants.
  user      Create a user directly against the database, bypassing a
            running daemon. See 'rafikid user create -h'.
  proxy     Record raw provider HTTP exchanges to disk, with no
            daemon or database. See 'rafikid proxy record -h'.

The command-line client is a separate binary, "rafiki".

The daemon listens on a unix socket and stores its state under the XDG base
directories (override with the standard XDG_* variables). These are this
process's own resolved paths — a client (rafiki, or a launchd/systemd unit
with a different environment) may resolve differently if its HOME or XDG_*
variables disagree with the daemon's:`)
	fmt.Fprintf(&b, "\n  %-12s %s\n", "socket", paths.SocketPath())
	fmt.Fprintf(&b, "  %-12s %s\n", "records", paths.RecordsDir())
	fmt.Fprintf(&b, "  %-12s %s\n", "logs", paths.LogsDir())
	fmt.Fprintf(&b, "  %-12s %s\n", "instructions", paths.InstructionsFile())
	for i, d := range paths.SkillsDirs() {
		label := ""
		if i == 0 {
			label = "skills"
		}
		fmt.Fprintf(&b, "  %-12s %s\n", label, d)
	}
	fmt.Fprintf(&b, "  %-12s %s\n", "mcp", paths.GlobalMCPConfig())
	fmt.Fprint(&b, `
$RAFIKI_SOCKET overrides the socket path for both the daemon's clients
and any child it spawns. $RAFIKI_INSTRUCTIONS, $RAFIKI_SKILLS_DIRS, and
$RAFIKI_MCP_CONFIG override the instructions/skills/mcp paths above.
`)
	return b.String()
}

// Keep DSNs read from the environment out of help output. DefValue is used
// for display only; it does not change the flag's actual default value.
func hideDBFlagDefault(cmd *cobra.Command) {
	for _, set := range []*pflag.FlagSet{cmd.Flags(), cmd.PersistentFlags()} {
		if flag := set.Lookup("db"); flag != nil {
			flag.DefValue = ""
		}
	}
	for _, sub := range cmd.Commands() {
		hideDBFlagDefault(sub)
	}
}

func newRootCmd() *cobra.Command {
	return newRootCmdWithRuntimes(runDaemonRuntime, runAgentRuntime)
}

// Runtime callbacks are the boundary before state, database, MCP and network
// initialization. Command tests substitute callbacks without starting either runtime.
func newRootCmdWithRuntimes(daemon func(runDaemonOpts, *providers.Set) error, agent func(agentFlags, *providers.Set, string, int64) int) *cobra.Command {
	var configPath string
	var listenAddr string
	var dbDSN string
	var dev bool
	var logLevel string

	root := &cobra.Command{
		Use:           "rafikid",
		Short:         "Coding-agent controller daemon and native agent runtime",
		Version:       version.String(),
		SilenceUsage:  true,
		SilenceErrors: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, err := loadConfig(configPath)
			if err != nil {
				return err
			}
			return runDaemon(runDaemonOpts{
				Config:   cfg,
				Listen:   listenAddr,
				DB:       dbDSN,
				Dev:      dev,
				LogLevel: logLevel,
			}, daemon)
		},
	}

	root.Flags().StringVar(&configPath, "config", "", "config file (openai routes, default model)")
	root.Flags().StringVar(&listenAddr, "listen", "", "proxy face listen address (overrides RAFIKI_PROXY_LISTEN)")
	root.Flags().StringVar(&dbDSN, "db", "", "postgres DSN (overrides RAFIKI_DB)")
	root.Flags().BoolVar(&dev, "dev", false, "dev mode: auto-migrate the schema")
	root.Flags().StringVar(&logLevel, "log-level", "", "log level: debug|info|warn|error (overrides RAFIKI_LOG_LEVEL; default info)")

	root.AddCommand(newFundiCmd(agent))
	root.AddCommand(newAgentCmd())
	root.AddCommand(newConfigCmd())
	root.AddCommand(newMigrateCmd())
	root.AddCommand(newDbCmd())
	root.AddCommand(newTreeCmd())
	root.AddCommand(newUserCmd())
	root.AddCommand(newProxyRecordCmd())
	root.AddCommand(newVaultCmd())

	hideDBFlagDefault(root)
	return root
}

func newFundiCmd(start func(agentFlags, *providers.Set, string, int64) int) *cobra.Command {
	var f agentFlags

	cmd := &cobra.Command{
		Use:   protocol.KindFundi,
		Short: "Run one agent child on stdio (pi rpc protocol)",
		Long: `Runs a single agent child speaking pi's rpc protocol on stdio, in place of
Claude Code. Normally spawned by the rafiki daemon rather than invoked directly.`,
		SilenceUsage: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			// pflag: detect whether --tools-web appeared in argv.
			if fl := cmd.Flags().Lookup("tools-web"); fl != nil {
				f.toolsWebSet = fl.Changed
			}

			if f.model == "" || !strings.Contains(f.model, "/") {
				return fmt.Errorf(`--model is required and must be provider-qualified, e.g. "anthropic/sonnet-latest" or "deepseek/deepseek-chat"`)
			}

			code, err := runAgentWithFlags(f, start)
			if err != nil {
				return err
			}
			if code != 0 {
				os.Exit(code)
			}
			return nil
		},
	}

	cmd.Flags().StringVar(&f.model, "model", "", "provider-qualified model id, e.g. \"anthropic/sonnet-latest\" or \"deepseek/deepseek-chat\" (required)")
	cmd.Flags().StringVar(&f.thinking, "thinking", "off", "extended-thinking level: off|low|medium|high|xhigh")
	cmd.Flags().StringVar(&f.systemPrompt, "system-prompt", "", "override the base system prompt")
	cmd.Flags().StringVar(&f.appendSystemPrompt, "append-system-prompt", "", "append to the system prompt")
	cmd.Flags().BoolVar(&f.noContextFiles, "no-context-files", false, "skip loading CLAUDE.md/AGENTS.md context files")
	cmd.Flags().StringArrayVar(&f.skillsDir, "skills-dir", nil, "additional skills directory (repeatable)")
	cmd.Flags().StringVar(&f.skills, "skills", "", "comma-separated list restricting discovered skills to these names")
	cmd.Flags().BoolVar(&f.noSkills, "no-skills", false, "disable skill discovery and the skill tool entirely")
	cmd.Flags().StringVar(&f.tools, "tools", "", "comma-separated allowlist of built-in tools (empty means all); MCP tools are governed by --mcp-servers/--no-mcp")
	cmd.Flags().BoolVar(&f.noBuiltinTools, "no-builtin-tools", false, "disable every built-in tool; wins over --tools")
	cmd.Flags().StringVar(&f.mcpConfig, "mcp-config", "", "path to .mcp.json (default: <cwd>/.mcp.json if present, else $RAFIKI_MCP_CONFIG or <ConfigDir>/mcp.json)")
	cmd.Flags().StringVar(&f.lspConfig, "lsp-config", "", "path to lsp.json (default: <cwd>/.lsp.json if present, else $RAFIKI_LSP_CONFIG or <ConfigDir>/lsp.json)")
	cmd.Flags().StringVar(&f.ref, "ref", paths.Get(paths.ChildID), "external ref correlating the conversation across restarts")
	cmd.Flags().StringVar(&f.db, "db", paths.Get(paths.DB), "postgres url for conversation persistence (empty: in-memory)")
	cmd.Flags().StringVar(&f.spillDir, "spill-dir", "", "directory for clipped tool output (default: <XDG_CACHE_HOME>/rafiki/spill/<ref>)")
	cmd.Flags().StringVar(&f.name, "name", "", "session name reported through get_state")
	cmd.Flags().IntVar(&f.maxOutputTokens, "max-output-tokens", 0, "per-turn output token cap sent to upstream (0 = the model's catalog maximum, at most half its context window; 16384 when unknown)")
	cmd.Flags().BoolVar(&f.recordRequests, "record-requests", false, "Record raw LLM API requests and responses for debugging")
	cmd.Flags().StringVar(&f.bashRTK, "bash-rtk", "", "route bash commands through rtk for output compression: auto, on, or off (overrides $RAFIKI_BASH_RTK)")
	cmd.Flags().BoolVar(&f.toolsWeb, "tools-web", false, "enable the webfetch/websearch tools (overrides $RAFIKI_TOOLS_WEB; default off; disable with --tools-web=false)")
	cmd.Flags().StringVar(&f.fakeTurns, "fake-turns", "", "replay a recorded turn file instead of calling upstream (testing)")

	return cmd
}

func newAgentCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "agent",
		Short: "DSN-backed insights CLI: stats, search, export, query, analyze, findings",
		Long: `DSN-backed CLI over the same conversation store the proxy captures into.
Subcommands: stats (aggregates), search (full-text + filters),
export (single transcript), query (named catalogue queries),
analyze (LLM-driven skill-gap detector), findings (triage analysis output).`,
		SilenceUsage: true,
	}

	// Persistent flags shared by every agent subcommand.
	cmd.PersistentFlags().String("db", dbDSNDefault(), "postgres DSN (or RAFIKI_DB, then RAFIKI_TEST_DSN)")
	cmd.PersistentFlags().BoolP("json", "j", false, "JSON output, indented")
	cmd.PersistentFlags().BoolP("json-compact", "J", false, "JSON output, compact")

	cmd.AddCommand(newAgentStatsCmd())
	cmd.AddCommand(newAgentSearchCmd())
	cmd.AddCommand(newAgentExportCmd())
	cmd.AddCommand(newAgentQueryCmd())
	cmd.AddCommand(newAgentAnalyzeCmd())
	cmd.AddCommand(newAgentFindingsCmd())

	return cmd
}

func newMigrateCmd() *cobra.Command {
	var dbDSN string
	var force bool

	cmd := &cobra.Command{
		Use:   "migrate",
		Short: "Apply the conversations schema migration chain",
		Long: `Apply the conversations schema migration chain.

A running daemon keeps writing with the schema it was built for, so migrate
refuses while one uses the target database: this host's daemon answering on its
control socket (embedded database), or any connection reporting
application_name=` + daemonApplicationName + `. Stop the daemon first, or pass --force.`,
		SilenceUsage:  true,
		SilenceErrors: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			if dbDSN == "" {
				return errors.New("--db (or RAFIKI_DB) is required")
			}
			if !force {
				if err := refuseMigrateUnderLocalDaemon(dbDSN); err != nil {
					return err
				}
			}
			ctx := context.Background()
			pool, closePool, err := openResolvedDatabasePool(ctx, dbDSN)
			if err != nil {
				return err
			}
			defer closePool()
			if !force {
				if err := refuseMigrateUnderConnectedDaemon(ctx, pool); err != nil {
					return err
				}
			}
			if err := store.Migrate(ctx, pool); err != nil {
				return err
			}
			warnLegacyTimescale(ctx, pool)
			return nil
		},
	}

	cmd.Flags().StringVar(&dbDSN, "db", dbDSNDefault(), "postgres DSN (or RAFIKI_DB, then RAFIKI_TEST_DSN)")
	cmd.Flags().BoolVar(&force, "force", false, "migrate even while a daemon uses the database")

	return cmd
}

// runDaemonOpts is the cobra-parsed daemon configuration.
type runDaemonOpts struct {
	Config   Config
	Listen   string
	DB       string
	Dev      bool
	LogLevel string
}

// runDaemon configures logging and loads the provider registry before handing
// off to the runtime.
func runDaemon(opts runDaemonOpts, start func(runDaemonOpts, *providers.Set) error) error {
	level, err := resolveLogLevel(opts.LogLevel)
	if err != nil {
		return err
	}
	// The trace-id handler makes every log line joinable to the span it was
	// logged in; installed with the logger itself, so lines logged during
	// tracing setup carry ids too.
	slog.SetDefault(slog.New(telemetry.NewLogHandler(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{
		Level: level,
	}))))

	// The provider registry is a startup requirement, explicit or implicit.
	// Check it before touching state, starting embedded Postgres, or opening
	// any clients: a file that exists and fails to load refuses startup, never
	// falls back to the built-in registry (which would silently hide every
	// provider the operator configured). Only an ABSENT implicit file yields
	// the built-ins, inside providers.Load.
	prov, err := providers.LoadConfigured()
	if err != nil {
		return err
	}

	return start(opts, prov)
}

func runDaemonRuntime(opts runDaemonOpts, prov *providers.Set) error {
	retention, err := readEventRetention()
	if err != nil {
		return err
	}
	warnDaemonConfig()
	// XDG locations, NOT ~/.pi — that is pi's own directory, and a daemon must
	// not write its runtime state into another program's config directory.
	// (Historically this also prevented a socket collision with pi-controller.)
	stateDir := paths.RecordsDir()
	logsDir := paths.LogsDir()
	socketPath := paths.SocketPath()

	// The socket's directory is created separately: it comes from
	// XDG_RUNTIME_DIR when that is set, which is a different tree from the data
	// and state dirs, so creating those would not create it.
	for _, dir := range []string{stateDir, logsDir, filepath.Dir(socketPath)} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			slog.Error("mkdir", "dir", dir, "error", err)
			os.Exit(1)
		}
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// baseCtx is the daemon's own lifetime context, threaded into every
	// in-process agent child (Controller.baseCtx -> fundi.RuntimeOptions) so a
	// hard daemon exit cancels them too. It is deliberately a SEPARATE context
	// from ctx/cancel above: ctx is cancelled early (below, "stop the
	// background sweeper") well before ShutdownAllChildren runs, and reusing
	// it here would abort every in-flight in-process turn before
	// ShutdownAllChildren's graceful stdin-close ladder (mirrored by
	// inproc.Runner.Terminate/Kill for in-process children) gets a chance to
	// run. baseCancel only fires when main() itself returns — strictly after
	// ShutdownAllChildren has already had its full timeout window.
	baseCtx, baseCancel := context.WithCancel(context.Background())
	defer baseCancel()

	// The agent kind's in-process children share one pool across the whole
	// daemon (fundi.RuntimeOptions.Pool); BuildEngine/BuildRuntime never open
	// or close one themselves.
	//
	// The database is REQUIRED as of 2026-08-25 (Phase C design 2.1). This
	// used to be a warning and a nil pool; the comment here used to say "'The
	// database is required' is a phase 2 decision that has not been made".
	// It has been made.
	dsn, err := requireDSN(opts.DB)
	if err != nil {
		slog.Error("cannot start", "error", err)
		os.Exit(1)
	}
	// A configured RAFIKI_DB=embedded is resolved here, before anything reads
	// the DSN: the private server has to be running before the pool parses it.
	dsn, releaseDB, err := resolveDSN(baseCtx, dsn)
	if err != nil {
		slog.Error("cannot start", "error", err)
		os.Exit(1)
	}

	// rafikid.toml is the daemon's own configuration. An unknown key is fatal:
	// a setting that silently does nothing is worse than a failed startup.
	rcfg, err := rafikidconfig.Load(paths.DaemonConfigFile())
	if err != nil {
		slog.Error("rafikid.toml", "error", err)
		os.Exit(1)
	}

	// oidc.toml is optional (a missing file means login is not configured),
	// but an existing file that fails to load refuses startup like the other
	// config files: running with login silently disabled hides the
	// misconfiguration.
	oidcCfg, err := oidclogin.LoadConfig(paths.OIDCFile())
	if err != nil {
		slog.Error("oidc.toml", "file", paths.OIDCFile(), "error", err)
		os.Exit(1)
	}

	// Resolve the daemon id early: tracing stamps it as service.instance.id.
	// The Controller keeps its own copy, resolved in NewController.
	daemonID, daemonIDSource, daemonIDErr := paths.DaemonID()
	if daemonIDErr != nil {
		// Not fatal: a daemon with no writable data dir and no env var can
		// still run, it just cannot hold a lease, so it will not auto-resume
		// anything. Failing to start would be worse.
		slog.Warn("no daemon id; conversation leases disabled", "error", daemonIDErr)
		daemonID = ""
	} else {
		slog.Info("daemon identity", "daemonId", daemonID, "source", daemonIDSource)
	}

	// Tracing must come before the pool: connections get the tracer when the
	// pool config is built, not after they are handed out.
	tp, shutdownTracing, err := setupTracing(baseCtx, rcfg.Telemetry, daemonID)
	if err != nil {
		// Tracing being unavailable must not switch the metrics off: the span
		// observer is what carries the five turn/tool/cost metric families, and
		// EnableTracing(nil) builds no observer. A noop provider (not nil) keeps
		// the observer and its Prometheus Recorder live with spans going nowhere.
		slog.Error("otlp tracing setup failed; continuing with noop tracing", "error", err)
		tp = noop.NewTracerProvider()
	} else {
		defer shutdownTracing()
	}

	pcfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		slog.Error("database DSN is invalid", "env", paths.DB, "error", databaseConfigError(err))
		os.Exit(1)
	}
	if tp != nil {
		pcfg.ConnConfig.Tracer = newPGTracer(tp)
	}
	// Set unconditionally, over any DSN value: `rafikid migrate` finds a
	// running daemon by this name.
	pcfg.ConnConfig.RuntimeParams["application_name"] = daemonApplicationName
	pool, err := pgxpool.NewWithConfig(baseCtx, pcfg)
	if err != nil {
		slog.Error("database DSN is invalid", "env", paths.DB, "error", err)
		os.Exit(1)
	}
	closeDB := sync.OnceFunc(func() { closePoolBounded(pool, poolCloseTimeout, releaseDB) })
	defer closeDB()
	// ParseConfig only PARSES the DSN. Ping is what proves the database is
	// reachable, and an unreachable database is a startup failure now rather
	// than a daemon that runs with every persistent feature silently dead.
	pingCtx, pingCancel := context.WithTimeout(baseCtx, 10*time.Second)
	err = pool.Ping(pingCtx)
	pingCancel()
	if err != nil {
		slog.Error("database is not reachable", "env", paths.DB, "error", err)
		os.Exit(1)
	}
	slog.Info("agent database pool opened")
	warnLegacyTimescale(baseCtx, pool)
	if opts.Dev {
		if err := store.Migrate(baseCtx, pool); err != nil {
			slog.Error("dev mode: migrate failed", "error", err)
			os.Exit(1)
		}
		slog.Info("dev mode: store migrated")
	}

	// The daemon's ONE conversation node cache, built here because it is the
	// pool's cache: every in-daemon reader and writer of conversation history
	// (the proxy face and its capture store, the review worker, every fundi
	// child) opens conversations through this instance. A second store would be
	// a second cache over the same rows — one face's append a miss for the
	// next. A bad RAFIKI_CONV_CACHE_BYTES is fatal: an operator who set a budget
	// must learn it was rejected, not get the default silently.
	convs, err := newConvStore(pool)
	if err != nil {
		slog.Error("cannot start", "error", err)
		return err
	}

	reg := prometheus.NewRegistry()
	// The daemon's Prometheus instrumentation, built exactly ONCE: NewMetrics
	// registers its metric families, so a second construction panics. The proxy
	// face takes this instance through faceOptions and the span observer gets
	// it as its turn/tool Recorder.
	metrics := server.NewMetrics(reg)
	reg.MustRegister(newConvCacheCollector(convs))
	if pool != nil {
		reg.MustRegister(newPgxPoolCollector(pool))
	}

	// One catalog shared between the proxy face's llm.Client and the
	// Controller (ChildSummary's ContextWindow field) — built here,
	// independent of whether the proxy face itself manages to start, so a
	// failed face doesn't also cost GetChild its context-window data.
	//
	// WithCache loads the on-disk snapshot immediately, so a freshly started
	// or restarted daemon doesn't spawn agents against an empty catalog: without
	// it, ModelInfo can't resolve a context window until the first refresh
	// completes, silently leaving AutoCompactWindow at 0 and Claude Code
	// compacting at its own 200K assumption instead of the model's real window.
	catalogStore := routing.FileSnapshotStore{Path: filepath.Join(paths.CacheDir(), "openrouter_catalog.json")}
	catalog := routing.NewModelCatalog(http.DefaultClient, modelCatalogTTL, slog.Default()).WithCache(catalogStore)

	// Raw request/response trace store. Created whenever the daemon has a
	// database pool so per-session opt-in via --record-requests always works.
	// RAFIKI_RECORD_REQUESTS=1 lifts the per-request gate on BOTH faces: the
	// Claude Code proxy (MessagesProxy.rawTraceAll) and every daemon-managed
	// fundi child (Controller.rawTraceAll, consulted in agentRuntimeOptionsFor),
	// every request is recorded unconditionally, regardless of header or
	// --record-requests.
	var rawTrace *rawtrace.RawTraceStore
	rawTraceAll := false
	if pool != nil {
		rawTrace = rawtrace.NewRawTraceStore(pool)
		if paths.Get(paths.RecordRequests) == "1" {
			rawTraceAll = true
			slog.Info("raw request capture enabled (RAFIKI_RECORD_REQUESTS=1, record-all)")
		}
	}

	// Identity store. Nil when RAFIKI_DB is unset — every user verb then
	// returns ErrNoAgentDB rather than pretending an empty user table.
	var userStore users.Store
	if pool != nil {
		userStore = usersdb.NewPostgresStore(pool)
	}

	// Database-backed skills tier. Same nil rule as userStore: no pool, no
	// store, and children get only their on-disk skill tiers.
	var skillStore skills.Store
	if pool != nil {
		skillStore = skillsdb.NewPostgresStore(pool)
	}
	if err := syncCoreSkills(baseCtx, skillStore); err != nil {
		// Not fatal: the daemon serves children from whatever the store
		// already holds. Last-good-wins, exactly as the executor sync and
		// sc's own reconcile behave.
		slog.Warn("core skills sync failed; corpus left as-is", "error", err)
	}

	// The registry was loaded in runDaemon, before state or the database: a
	// provider file that exists and does not load has already refused startup.
	slog.Info("provider registry loaded", "providers", prov.Names())

	// Per-owner provider credentials: the ChatGPT subscription login, its
	// access-token cache, its idle sweep and the login backend the Connect
	// plane calls. Built ONCE here, after the pool and the registry it reads,
	// and handed to the Controller below for the spawn path.
	//
	// A missing or malformed RAFIKI_SECRETS_KEY does not stop the daemon: the
	// store is not constructed at all (providercredsdb.New panics on a nil box,
	// deliberately, because a plaintext fallback must be impossible), the
	// capability is unavailable with the reason, and every ChatGPT-kind
	// provider refuses with it. newCredentialBox also strips the key from the
	// environment once it is in memory, so nothing this daemon execs can read
	// it.
	//
	// ONE box, THREE sealed stores (provider credentials, MCP OAuth and
	// per-user provider API keys). They are built from the same box because the
	// key is read once and then unset: a second secretbox.FromEnv after this
	// point would find nothing, and a second read of the environment would be a
	// second chance to leak it.
	credBox, credsWhy := newCredentialBox(pool)
	var credStore providercreds.Store
	if credBox != nil {
		credStore = providercredsdb.New(pool, credBox)
	}
	var providerKeyStore providerKeyStore
	if pool != nil {
		providerKeyStore = providerkeysdb.New(pool, credBox)
	}
	pk := newProviderKeys(providerKeyStore, func() *providers.Set { return prov })
	// Secret definitions share the same box and, unlike the provider store,
	// tolerate a nil one: definition CRUD works without RAFIKI_SECRETS_KEY and
	// a value write then answers Unavailable naming the variable. A nil pool
	// leaves the store nil, which the spawn-time typo check reports as "secrets
	// need a database" rather than accepting a set nothing could resolve.
	var secretStore *secretsdb.Store
	if pool != nil {
		secretStore = secretsdb.New(pool, credBox)
	}
	creds := newProviderCreds(baseCtx, credStore, chatgptauth.New(http.DefaultClient), credsWhy,
		func() *providers.Set { return prov })
	if credsWhy != "" && usesProviderLogins(prov) {
		// Only warn when a configured provider actually needs this: a daemon
		// with no ChatGPT-kind provider has nothing to be unavailable about.
		slog.Warn("ChatGPT logins are unavailable", "reason", credsWhy)
	}

	// MCP OAuth: the interactive login engine for remote MCP servers plus the
	// owner-bound passive factory fundi children dial direct-URL entries with.
	// Same degradation as the provider store — no pool or no key means the
	// capability answers Unavailable with its reason, and static or
	// unauthenticated MCP servers keep working.
	//
	// The policy compiled here is the operator's [mcp_oauth] section, and
	// rafikidconfig.Load already refused an invalid one above whether or not
	// this daemon has credentials: a bad destination policy is a startup error,
	// never a permission that silently matches nothing. The policy is passed as
	// the COMPILED section (zero value = public HTTPS only), never nil, so a
	// later caller cannot widen it by omission.
	mcpPolicy, policyErr := mcpoauth.Config(rcfg.MCPOAuth).Policy()
	if policyErr != nil {
		// Unreachable through Load, which validates the same section; kept so a
		// future load path cannot skip the check silently.
		slog.Error("invalid [mcp_oauth] configuration", "error", policyErr)
		os.Exit(1)
	}
	mcpAuth := newMCPOAuth(baseCtx, pool, credBox, mcpPolicy, credsWhy, slog.Default())
	if ok, why := mcpAuth.available(); !ok {
		slog.Info("MCP OAuth is unavailable", "reason", why)
	}

	// Validate [telemetry] once providers.toml's names are known: a rule
	// naming a provider that does not exist must fail startup, not silently
	// never match.
	if err := rcfg.Telemetry.Validate(prov.Names()); err != nil {
		slog.Error("invalid telemetry configuration", "error", err)
		os.Exit(1)
	}

	// OIDC login is unconfigured when oidc.toml is absent (oidcCfg == nil);
	// a missing file is the ordinary state and logs once at Info.
	var oidcSvc *oidclogin.Service
	switch {
	case oidcCfg == nil:
		slog.Info("OIDC login not configured")
	case pool == nil || userStore == nil:
		// Login resolves users and mints tokens against the database; without
		// one every login would die at mint time, so do not advertise it.
		slog.Warn("OIDC login is configured but the daemon has no user database; login disabled", "file", paths.OIDCFile())
	default:
		oidcSvc = oidclogin.New(oidcCfg, usersdb.NewOIDCResolver(pool), userStore)
	}

	// The parked-call batcher, built once right after the provider registry
	// it submits through. ok=false (no usable openrouter provider, or a
	// DB-less daemon) leaves the daemon without batch transport: :batch first
	// calls fail with pkg/llm's "no batcher configured" error. Start BLOCKS
	// and is begun after ctrl exists (below), on the daemon's base context,
	// so shutdown cancels it alongside the sweeper and the recall indexer.
	batcher, batcherOK := newBatcher(prov, pool, pk)

	// The routing-policy store and the in-memory view the request paths
	// consult. Built once, here: the Connect adapter (newConnectRoutes) writes
	// through the store and refreshes the view; resolveRouting and the proxy
	// face's RoutingResolver read the view. A load failure (unreadable
	// database, or a stored spec that no longer parses — Load swaps nothing in
	// that case) is logged and the daemon starts with an EMPTY policy: never
	// refuses to start, the same degradation a failed provider-registry load
	// keeps. A database-less daemon gets an empty view and no store, so the
	// Connect route verbs answer Unavailable rather than nil-panic.
	routePolicy := routepolicy.NewPolicy()
	var routeStore routepolicy.Store
	if pool != nil {
		routeStore = routepolicy.NewPostgres(pool)
		rows, err := routeStore.Active(baseCtx)
		if err != nil {
			slog.Warn("routing policy load failed; starting with an empty policy", "error", err)
		} else if err := routePolicy.Load(rows); err != nil {
			slog.Warn("routing policy load failed; starting with an empty policy", "error", err)
		} else {
			slog.Info("routing policy loaded", "lines", len(rows))
		}
	}

	// One stream-revocation registry per daemon, built before anything that
	// mounts or cuts streams: both Connect mounts register their admitted
	// streams in it (connectControlRoute), and the Controller's revocation
	// hooks (connectUserAdmin.RevokeToken, UserRm) cut through it. The face
	// is constructed before the Controller, so the registry is built before
	// the face and handed to the Controller after it.
	streamRevoke := newStreamRegistry()

	// One provider guard for the whole daemon: the face's routing and every
	// in-process child's llm.Client read the same bans and ejections. Built
	// here rather than inside the face so a face that fails to start does not
	// take the children's bans down with it.
	guard := buildProviderGuard(baseCtx, pool, slog.Default())
	// The ModelRoutes explainer, built only when the daemon actually routes via
	// OpenRouter — the same gate the provider directory sits behind, because a
	// daemon that never sends there has nothing to explain. It reads the SAME
	// guard the request paths consult (never a second one), so a ban it shows
	// is the ban that would apply. Left nil otherwise: ModelRoutes then answers
	// Unavailable rather than inventing an endpoint list.
	var routeExplainer connectapi.RouteExplainer
	if routesViaOpenRouter(prov) {
		guard.SetDirectory(routing.NewProviderDirectory(http.DefaultClient, slog.Default()))
		routeExplainer = connectRouteExplainer{
			cat:   routing.NewEndpointCatalog(http.DefaultClient, slog.Default()),
			stats: routing.NewPageStats(http.DefaultClient, slog.Default()),
			guard: guard,
		}
	}

	// OpenRouter OTLP broadcast receiver (opt-in, separate port).
	broadcastSrv, err := startBroadcastListener(baseCtx, pool, slog.Default())
	if err != nil {
		slog.Error("failed to start broadcast listener", "error", err)
		os.Exit(1)
	}

	st := childstore.New()
	dumper := persist.NewLogDumper(logsDir, persist.ModeOnExit)

	// The executor store backs both the control-plane verbs (enroll/list/
	// label/disable) and the reverse-dial listener's authentication. Build it
	// once, up front, when the listener is configured; both consumers share it.
	//
	// controlAddr is resolved here (rather than at its original call site
	// further down) so executorsEnabled's default can depend on it; the TCP
	// listener setup below reuses this same value instead of re-parsing it.
	controlAddr := parseControlListenAddr()
	var execStore executors.Store
	if executorsEnabled(controlAddr, pool != nil) {
		execStore = executorsdb.NewPostgresStore(pool)
	}

	// Sandbox configuration is env-derived and read once at startup; a
	// malformed value is fatal — the daemon must not run with a sandbox config
	// nobody can trust.
	sandboxCfg, err := sandbox.ConfigFromEnv(os.Getenv)
	if err != nil {
		slog.Error("invalid sandbox configuration", "error", err)
		os.Exit(1)
	}
	// The sandbox registry: daemon-only, beside the other stores. A database-
	// less daemon leaves it nil, and every sandbox verb then answers ErrInternal.
	var sandboxStore sandbox.Store
	if pool != nil {
		sandboxStore = sandboxdb.NewPostgresStore(pool)
	}

	pushes, err := newPushService(pool, credBox, credsWhy)
	if err != nil {
		slog.Error("invalid push configuration", "error", err)
		os.Exit(1)
	}

	ctrl := NewController(st, stateDir, logsDir, socketPath, dumper, pool, rawTrace, rawTraceAll, baseCtx, execStore, userStore, skillStore, prov)
	ctrl.setPush(pushes)
	ctrl.contextWarning = resolveContextWarning()
	ctrl.contextWarningMinTokens = resolveContextWarningMinTokens()
	ctrl.contextOverheadWarning = resolveContextOverheadWarning()
	if pool != nil {
		ctrl.pins = pinsdb.New(pool)
		ctrl.compactions = compactopsdb.New(pool)
	}
	// The secret store is both the definitions backend and the owner's scrub
	// source; it is attached before any child can spawn, so the spawn-time typo
	// check and a later call resolve see the same store.
	ctrl.SetSecretStore(secretStore)
	// Provider-key resolution and selection: attached before any child spawns
	// or recovers, with its store shared with the batch transport above.
	ctrl.SetProviderKeys(pk)
	// The Vault secret source: off unless RAFIKI_VAULT_ADDR is set, and never a
	// boot dependency. A missing or locally invalid configuration logs one error
	// and leaves the source disabled while the daemon serves; construction makes
	// no network request, but the lifecycle started just below may renew
	// persisted rows during startup, and an unreachable Vault stays configured and
	// fails only the operation that needs it. The importer it builds is installed
	// on the Connect face below; the runtime and lifecycle are attached to the
	// Controller here, before loadChildren arms the recovery revokes.
	vaultSource := newVaultWiring(ctrl, pool, credBox, credsWhy, secretStore)
	if vaultSource != nil {
		ctrl.vaultLife.start(baseCtx)
	}
	ctrl.eventRetention = retention
	// The daemon id resolved above is the tracing resource's instance id; the
	// Controller resolves its own copy in NewController, before it starts the
	// goroutines that read it, so nothing is patched onto it after construction.
	ctrl.llmErrors = llmErrorObserver(metrics)
	ctrl.fleet = newFleetMetrics(reg)
	ctrl.metricsReg = reg
	reg.MustRegister(newFleetCollector(ctrl), newEventBusCollector(ctrl.native))
	ctrl.sandboxCfg = sandboxCfg
	ctrl.sandboxStore = sandboxStore
	// The sandbox sweeper's boot pass abandons a `creating` row only when it
	// predates this instant: a row created after process start is an in-flight
	// create this process is running. Captured here, before any client can reach
	// the socket.
	ctrl.sandboxBootTime = time.Now()
	ctrl.streamRevoke = streamRevoke
	ctrl.providerCreds = creds
	// The MCP OAuth broker: the login engine the Connect verbs reach (wired
	// onto the face below) and the passive factory every fundi child binds its
	// direct-URL MCP servers through. One broker per daemon, shared by both
	// Connect mounts and every child, like the provider credential machinery
	// beside it.
	ctrl.mcpOAuth = mcpAuth
	// The user MCP definition manager: the store, executor resolution on write
	// and the test connection. DB-only, like every Postgres-backed store. The
	// OAuth broker resolves an empty config_path login against it too.
	if pool != nil {
		ctrl.mcpDefs = &mcpDefinitions{store: mcpdefsdb.New(pool), c: ctrl}
		mcpAuth.defs = ctrl.mcpDefs
	}
	// The daemon's one conversation store: this Controller's capture store and
	// every fundi child's llm.Client go through the same cache the proxy face
	// captures into.
	ctrl.setConvStore(convs)
	ctrl.enableUsageCache()
	ctrl.wireEventBuffer()
	ctrl.SetCatalog(catalog)
	ctrl.SetProviderGuard(guard)
	ctrl.SetRoutePolicy(routePolicy)
	// The schedule table: DB-only, like every other Postgres-backed store. A
	// DSN-less daemon leaves it nil, so the schedule tools decline and no fire
	// timer is ever armed. Wired before loadChildren, whose schedule gate seeds
	// the budget set before draining recovered catch-up registrations.
	if pool != nil {
		ctrl.SetScheduleStore(schedulesdb.New(pool))
	}
	if batcherOK {
		ctrl.SetBatcher(batcher)
		go batcher.Start(baseCtx)
	}
	// The conversation-review worker: one bounded queue drained by a single
	// goroutine, pool-gated like every other DB-backed component. A DSN-less
	// daemon gets no reviewer at all — ConversationReview then answers
	// FailedPrecondition instead of accepting jobs nothing will ever run.
	if pool != nil {
		ctrl.reviewQ = newReviewQueue(pool, prov, catalog, convs)
		ctrl.reviewQ.llmErrors = ctrl.llmErrors
		ctrl.reviewQ.start(baseCtx)
	}

	// Tracing is wired once, here — after the Controller exists, before the
	// proxy face can route a child, and long before loadChildren recovers one:
	// EnableTracing's contract is "once, before any child spawns". tp is never
	// nil: setupTracing returns a noop provider when tracing is off, and the
	// error path above installs one too, so the observer and its Prometheus
	// recorder always exist while spans may go nowhere.
	tel, err := newConnectTracing(tp)
	if err != nil {
		slog.Error("Connect tracing setup failed", "error", err)
		os.Exit(1)
	}
	obs := ctrl.EnableTracing(tp, rcfg.Telemetry.Policy(), metrics)

	if err := startPprof(baseCtx, slog.Default()); err != nil {
		return err
	}

	// The daemon's own proxy face. pi and claude children are separate
	// processes and can only speak HTTP, so they need an address — and making
	// that a second daemon someone must remember to start is how a child ends
	// up talking to a provider directly. Serving it here means it cannot be
	// down while the daemon is up.
	var captureReady func() bool
	if claudeCompactionAvailable {
		captureReady = ctrl.claudeCaptureBoot.isDone
	}
	startup := newStartupGate(ctx)
	face, err := bindProxyFace(baseCtx, faceOptions{
		Startup:      startup,
		Pool:         pool,
		Logger:       slog.Default(),
		Tracer:       tp,
		Registry:     reg,
		Config:       opts.Config,
		Listen:       opts.Listen,
		Catalog:      catalog,
		ConvStore:    convs,
		UsageWrite:   ctrl.usageWriteHook(),
		CaptureReady: captureReady,
		RawTrace:     rawTrace,
		RawTraceAll:  rawTraceAll,
		Users:        userStore,
		Providers:    prov,
		StreamRevoke: streamRevoke,
		Guard:        guard,
		Metrics:      metrics,
		SpanParent:   obs,
		ConnectTrace: tel,
		ProviderKeys: pk,
		ToolTimes:    &ctrl.toolTimes,
	})
	if err != nil {
		// Not fatal: agent children reach the library in-process and are
		// unaffected, and killing the daemon would take them down for a face
		// they never use.
		slog.Error("could not start the proxy face; pi and claude children will not be routed through it",
			"error", err)
	}

	// Daemon-side revocation must refuse the NEXT request, not the one after
	// the auth cache's TTL: revokeToken/revokeUser purge the face's identity
	// cache before cutting open streams. The face holds the one UserTokenAuth
	// both Control mounts resolve through (proxy.go; the UDS mount via
	// IdentifyStrict), so this hook is the whole wiring.
	if face != nil {
		streamRevoke.forget = face.TokenAuth
	}

	// The executor pool no longer owns a listener. It is reached at a PATH on
	// the shared TLS listener below, upgraded out of HTTP/1.1, so the control
	// plane and the executor link share one port and one certificate — and the
	// executor link inherits GetCertificate, which its own listener never had
	// (a cert-manager rotation used to need a pod restart to reach it).
	// recoveryDone closes once loadChildren has populated the child store. The
	// local executor unix listener below accepts connections BEFORE that walk,
	// so the pool holds the first WatchJobs subscription on every connection
	// until this closes: otherwise an executor reconnecting over the local
	// socket could replay an unacked job exit before its owner is loaded, and
	// the handler would drop the fragment and ack it, losing the only copy.
	// loadChildren is synchronous, so closing right after it covers every return
	// path (including the early ones that leave the store empty).
	recoveryDone := make(chan struct{})

	var execPool *execpool.Pool
	if execStore != nil {
		execPool = execpool.New(execStore)
		// An executor's cached Claude Code listings die with its connection: a
		// reconnected executor may come back on another image with another set
		// of servers.
		execPool.SetOnLost(func(id string) {
			ctrl.dropClaudeToolListings(id)
			ctrl.HandleExecutorLost(id)
		})
		ctrl.execPool = execPool
		reg.MustRegister(newExecutorCollector(execPool))
		ctrl.execPoolConn = execPool
		// The job-lifecycle push wiring: the pool opens ONE WatchJobs stream per
		// executor connection and delivers its running/exited/replay-complete
		// events to the controller, which routes them to the owning child and
		// acks each exit back through the pool. Registered before any executor
		// can connect (the listener starts below), so no event is missed.
		ctrl.jobAcks = execPool
		execPool.SetJobEventHandler(ctrl.handleJobEvent)
		execPool.HoldJobEventsUntil(recoveryDone)
		// The secret scrubber: every result, job output and failure the pool
		// returns for an owner's executor passes through that owner's scrubber,
		// whoever asked. Installed here, before any executor can connect, so no
		// early result is read unscrubbed.
		execPool.SetScrubber(ctrl.scrubberForOwner)
		// The sandbox Docker Engine reaches a launcher's docker proxy through
		// the pool: one transport per launcher, built lazily per call.
		ctrl.sandboxEngine = func(launcherID string) *sandbox.Engine {
			return sandbox.NewEngine(execpool.NewProxyTransport(execPool, launcherID, sandbox.DockerProxyName))
		}
		// One sweeper for the pool, regardless of how many listeners feed it.
		// It used to start inside the TLS branch, which was correct only while
		// that was the sole way in; the unix listener below is the second.
		execPool.StartSweeper(ctx)

		// The executor-install orchestrator. It needs BOTH a database (the
		// launch recipes) and this pool (the launcher's client and the tunnel
		// server); with either missing the two RPCs stay Unavailable rather than
		// half-working. Its two seams are the pool's own: one executor's
		// ExecutorService client — the launcher that runs ssh — and ServeConn,
		// which puts a tunnelled connection on the SAME upgrade handler a dialled
		// one reaches, so the two differ in how they arrived and in nothing else.
		if pool != nil {
			install := newInstallState(executorinstalldb.New(pool), newExecutorDepot())
			install.launcher = func(executorID string) (installLauncher, error) {
				cl, err := execPool.ConnectClientFor(executorID)
				if err != nil {
					return nil, err
				}
				return launcherRemote{cl: cl}, nil
			}
			install.serve = execPool.ServeConn
			ctrl.install = install
		}
	}

	// Both pushers are constructed before skill-manager registration so
	// connectSkills can hold a push callback, and before the executor pool's
	// on-connect wiring so one callback can serve both.
	if skillStore != nil && execPool != nil {
		ctrl.skillPusher = &skillPusher{pool: execPool, store: skillStore, version: version.String()}
	}
	var pymoduleStore pymodules.Store
	if pool != nil {
		pymoduleStore = pymodulesdb.NewPostgresStore(pool)
	}
	ctrl.pymoduleStore = pymoduleStore
	// Presets are database-backed only: a pool is the only backing a preset
	// store has, so a DB-less daemon leaves ctrl.presetStore nil and the
	// Connect manager is never registered.
	if pool != nil {
		ctrl.presetStore = presetsdb.NewPostgresStore(pool)
		ctrl.modelAliasStore = modelaliasdb.NewPostgresStore(pool)
	}
	// Recall: the store behind the recall/recall_context/memory_* tools, plus
	// the background indexer (windows, embeddings, rolling summaries) started
	// on ctx — the same lifetime the sweeper runs on, so Stop() at shutdown
	// waits on it after cancel() has already told it to stop. The llm client
	// is the proxy face's: the summarizer's completions ride the same
	// provider set, catalog and capture path as everything else the daemon
	// sends. A face that failed to start leaves the daemon without summaries
	// (windowing and memories are client-free and still run).
	var recallLLM *llm.Client
	if face != nil {
		recallLLM = face.LLM
	}
	startRecall(ctx, ctrl, pool, prov, recallLLM, slog.Default())
	if pymoduleStore != nil && execPool != nil {
		ctrl.pymodulePusher = &pymodulePusher{
			pool: execPool, store: pymoduleStore, version: version.String(),
			// The blob pusher's rule is "unknown means push nothing" — found
			// =false for ANY reason, a store error included — because a wrong
			// guess about ownership hands one user's private pymodule corpus to
			// another user's executor. (The repo pusher takes the 3-value
			// resolver directly: there, only a genuine miss is unattributed.)
			resolveOwnerID: func(ctx context.Context, username string) (string, bool) {
				id, found, err := ctrl.resolveUsernameToUserID(ctx, username)
				if !found || err != nil {
					slog.Warn("pymodule sync: owner label does not resolve to an active user; pushing nothing",
						"owner", username, "error", err)
				}
				return id, found
			},
		}
	}
	var repoStore repos.Store
	if pool != nil {
		repoStore = reposdb.NewPostgresStore(pool)
	}
	ctrl.repoStore = repoStore
	var repoOSUser string
	if u, err := osUser(); err == nil {
		repoOSUser = u
	} else {
		slog.Warn("repo refresh: cannot determine the daemon's OS user; unresolvable owner labels will never be treated as unattributed", "error", err)
	}
	if repoStore != nil && execPool != nil {
		// The repo pusher takes the 3-value resolver directly: only a genuine
		// miss (found=false, err=nil) whose label IS the daemon's OS user is
		// the unattributed owner; any other miss, or a resolver error, skips
		// the executor.
		ctrl.repoPusher = newRepoPusher(execPool, repoStore, ctrl.resolveUsernameToUserID, repoOSUser)
		// A refresh stores the skills the checkout ships, under the repo's own
		// repo:<name> source marker, and pushes the corpus on when that write
		// changed something — the same on-write push every other skill write
		// uses. Both are nil-safe, so a daemon without them still refreshes.
		ctrl.repoPusher.skillStore = skillStore
		if ctrl.skillPusher != nil {
			pusher := ctrl.skillPusher
			ctrl.repoPusher.skillPush = func(ctx context.Context) { pusher.pushAll(ctx) }
		}
	}
	// The per-repo refresh schedule: one timer per source with an interval, on
	// the daemon's own lifetime (ctx), so shutdown cancels an in-flight fire and
	// stop() disarms the rest. A daemon with no pusher has nothing to refresh on
	// a timer, so it runs no scheduler at all.
	var repoSched *repoScheduler
	if ctrl.repoPusher != nil {
		repoSched = newRepoScheduler(ctrl.repoPusher, repoStore)
		repoSched.start(ctx)
	}
	if execPool != nil {
		// The on-connect hook (onExecutorConnect) pushes the skill and pymodule
		// trees and resumes the children waiting for the executor.
		ctrl.wireExecutorConnect(baseCtx, execPool)
	}

	if face != nil {
		ctrl.SetProxy(face.URL, face.Token)
		if face.TokenAuth != nil {
			face.TokenAuth.SetChildOwnerLookup(ctrl.OwnerUserIDForChild)
			// Per-child MCP secrets minted at spawn resolve here; the proxy
			// face's MCP agent-control surface authenticates on them.
			face.TokenAuth.SetChildTokenLookup(ctrl.ChildForMCPToken)
			// The same secret proves which child is calling the proxy, for
			// provider key selection only (X-Rafiki-Child-Token).
			face.TokenAuth.SetChildTokenProofLookup(ctrl.ChildTokenProof)
		}
		if face.Control != nil {
			// The OIDC login engine — wired BEFORE SetUserAdmin below, which
			// captures LoginConfigured at construction. One Server instance
			// serves both Connect mounts (the proxy face's Control route and
			// the UDS listener, via serveConnectUDS), so one SetLoginBackend
			// covers both; the mounts themselves live in proxy.go and
			// connect_uds.go, both outside authentication.
			if oidcSvc != nil {
				face.Control.SetLoginBackend(oidcSvc)
				slog.Info("OIDC login enabled", "issuer", oidcCfg.Issuer,
					"session_ttl", time.Duration(oidcCfg.SessionTTL).String())
			}
			face.Control.SetChildResolver(ctrl)
			face.Control.SetEventSource(ctrl.nativeEventSource())
			ctrl.wireEventReplay(face.Control)
			face.Control.SetInbox(ctrl.connectInbox())
			face.Control.SetChildLister(ctrl)
			if pool != nil {
				face.Control.SetContextBreakdowner(ctrl)
			}
			face.Control.SetTaskLister(ctrl)
			face.Control.SetTaskLedgerSource(ctrl.connectTaskLedger)
			face.Control.SetChildLifecycle(connectLifecycle{c: ctrl})
			face.Control.SetScriptHub(ctrl.connectScriptHub())
			// The child credential's subtree authority for the nine childScoped
			// verbs. The policy gate admits a ProvenanceChildToken caller on
			// them; without this wiring the gate's admission would have no
			// subtree boundary to enforce at the handler layer, so it is wired
			// alongside the gate it completes (pinned by the wiring test).
			face.Control.SetChildScopeSource(ctrl.childScopeFor)
			// The non-admin user credential's owner isolation for the live-agent
			// verbs. The policy gate admits every user credential; without this
			// wiring the handlers would serve the unrestricted path, so it is
			// wired alongside the child-scope source it complements (pinned end
			// to end by TestConnectOwnerIsolationOnTheConnectPlane in
			// test/integration).
			face.Control.SetOwnerGuardSource(ctrl.ownerGuardFor)
			// The claude tool listing source: a claude child's machine is listed
			// through its executor's AdminService, or in the daemon for a local
			// child. Wired unconditionally: a daemon whose machine has no claude
			// binary answers the listing's own error rather than looking unwired.
			face.Control.SetClaudeToolLister(ctrl)
			face.Control.SetModelLister(connectModels{c: ctrl})
			// The provider-login surface: *providerCreds IS the backend (its
			// method names match the seam), and it answers Unavailable with its
			// reason rather than "not yet wired" when the key or the database is
			// missing.
			face.Control.SetProviderLoginBackend(creds)
			// The MCP OAuth verbs: the same broker the fundi runtime dials
			// through, so an interactive login and a child's passive dial can
			// never disagree about what is stored. An unavailable broker answers
			// its own reason (no key, no database) rather than "not yet wired".
			// One Server instance serves both Control mounts, so this one wire
			// covers the proxy face and the local socket.
			face.Control.SetMcpLoginBackend(mcpAuth)
			face.Control.SetConversationInsights(connectConversations{c: ctrl})
			face.Control.SetConversationReviewer(connectReview{c: ctrl})
			face.Control.SetConversationFindingsReader(connectFindingsReader{c: ctrl})
			face.Control.SetExecutorLister(connectExecutors{c: ctrl})
			// The route-policy RPCs' backend: writes go through the append-only
			// store, and the same Policy instance the request paths resolve
			// against is refreshed on every write. Gated on the store — with no
			// database there is nothing to write through, and the verbs must
			// answer Unavailable rather than nil-panic on the store.
			if routeStore != nil {
				face.Control.SetRouteManager(newConnectRoutes(routeStore, routePolicy))
			}
			if routeExplainer != nil {
				// The explainer resolves an alias through the Controller, which
				// does not exist where the explainer is built (above): wire it
				// here, before the face serves a single request.
				if exp, ok := routeExplainer.(connectRouteExplainer); ok {
					exp.c = ctrl
					routeExplainer = exp
				}
				face.Control.SetRouteExplainer(routeExplainer)
			}
			// The new-seam backends: child ops, executor admin, user admin,
			// raw child I/O and executor sessions. Each adapter is pure
			// convert-and-delegate to the Controller; a seam left unwired
			// answers its handler's "not yet wired" Unavailable, so a wire is
			// what makes its RPCs reachable (pinned end to end by
			// TestConnectNewRPCsWired in test/integration, which CALLS each new
			// RPC on a real daemon and fails when one answers Unavailable).
			face.Control.SetChildOps(connectChildOps{c: ctrl})
			face.Control.SetBuiltinTools(builtinTools(tools.DefaultBlueprint.All()))
			// The agent tool listing: what a fundi or claude agent's tools, MCP
			// servers and skills could be, for the operator who edits them.
			face.Control.SetAgentToolLister(ctrl)
			face.Control.SetSendStepRunner(newSendStepRunner(ctrl))
			face.Control.SetExecutorAdmin(connectExecutorAdmin{c: ctrl})
			// The install verbs, wired only where the orchestrator exists: a
			// daemon with no database has no recipe table and answers
			// Unavailable from the handler's own "not yet wired" path. That is
			// the SAME Unavailable a dropped wire produces, which is why this
			// one is pinned by CALLING InstallExecutor/UninstallExecutor on a
			// daemon that has the orchestrator (TestConnectNewRPCsWired), and
			// why their policy classification is pinned separately through the
			// mounted route (TestConnectInstallExecutorRouteAdmission) — both in
			// test/integration.
			if ctrl.install != nil {
				face.Control.SetExecutorInstaller(connectExecutorInstaller{c: ctrl})
			}
			face.Control.SetUserAdmin(connectUserAdmin{c: ctrl, loginConfigured: face.Control.LoginConfigured})
			face.Control.SetRawChildIO(connectRawChildIO{c: ctrl})
			face.Control.SetExecutorSessions(connectExecutorSessions{c: ctrl})
			// Per-user provider API keys: the adapter maps the caller's own
			// durable user id from the connection identity and refuses a
			// delete of a key a live child of that owner still selects.
			face.Control.SetProviderKeyManager(newProviderKeysManager(pk, func() []childstore.Snapshot {
				return ctrl.st.List()
			}))
			if skillStore != nil {
				// Push-on-write: a skill edit reaches every eligible executor on
				// the write itself, not on a reconnect or a timer.
				face.Control.SetSkillManager(connectSkills{
					st: skillStore,
					push: func(ctx context.Context) {
						if ctrl.skillPusher != nil {
							ctrl.skillPusher.pushAll(ctx)
						}
					},
				})
			}
			// The notification backend is unconditional: Notify's durability
			// comes from the durable child store and the event buffer, not
			// from an optional store, and the Controller answers Unavailable
			// itself on a daemon missing either.
			face.Control.SetNotifier(ctrl)
			if ctrl.pymoduleStore != nil {
				face.Control.SetPymoduleManager(connectPyModules{c: ctrl})
			}
			if ctrl.presetStore != nil {
				face.Control.SetPresetManager(connectPresets{c: ctrl})
			}
			if ctrl.modelAliasStore != nil {
				face.Control.SetModelAliasManager(connectModelAliases{c: ctrl})
			}
			// The question verbs: the record store built beside the pool, plus
			// the in-process watch hub every committed write publishes into. A
			// daemon with no database leaves all nine Unavailable rather than
			// half-working, since a question is a durable record.
			if ctrl.push != nil {
				face.Control.SetPushManager(ctrl.push)
			}
			if ctrl.questionStore != nil {
				face.Control.SetQuestionManager(&questionService{c: ctrl, store: ctrl.questionStore})
			}
			// Secret definitions: the Connect verbs need the store, not the
			// Controller, and a daemon with no database leaves them Unavailable
			// rather than half-working. The wrapper invalidates the owner's
			// scrubber on every successful write, so a value stored through the
			// API is hidden by the very next tool result.
			if secretStore != nil {
				face.Control.SetSecretManager(scrubInvalidatingSecrets{
					next:       connectSecretManager{st: secretStore, afterVaultPut: ctrl.primeVaultOwner},
					invalidate: ctrl.invalidateOwnerScrubber,
				})
			}
			// The Vault import backend: a configured source answers the import
			// RPC, and a daemon without one leaves the handler's own Unavailable
			// path ("Vault is not configured") in place.
			if vaultSource != nil && vaultSource.importer != nil {
				face.Control.SetSecretImporter(vaultSource.importer)
			}
			// Per-user MCP definitions: the Connect verbs manage the caller's
			// own definitions through the daemon's manager adapter.
			if ctrl.mcpDefs != nil {
				face.Control.SetMcpDefinitionManager(connectMcpDefinitions{m: ctrl.mcpDefs})
			}
			// Tags are DB-backed and shared: ONE store serves both the Tag RPCs
			// and a from_tag spawn's resolution, so a tag a caller just created
			// is one a spawn can fork from. A daemon with no database leaves
			// both unwired, and both answer their own refusal.
			if pool != nil {
				wireTagManager(face.Control, ctrl, tagsdb.New(pool))
			}
			mountMemoryLifecycle(face.Control, ctrl)
			if ctrl.repoStore != nil {
				face.Control.SetRepoManager(connectRepos{c: ctrl, sched: repoSched})
			}
			if ctrl.sandboxStore != nil {
				face.Control.SetSandboxManager(connectSandbox{c: ctrl})
			}
			// Path sync shares the executor pool and the one Connect server
			// both mounts serve. wirePathSync skips it entirely on a daemon
			// with no pool (the pool pointer is checked before the syncer is
			// constructed), leaving SyncPath/SyncRepo Unavailable there.
			wirePathSync(ctrl, execPool, face.Control)
			if face.QuotaStore != nil {
				face.Control.SetQuotaReader(connectQuota{store: face.QuotaStore})
			}
		}
		if face.MCP != nil {
			face.MCP.SetController(ctrl)
			ctrl.SetMCPSessionCloser(face.MCP.closeChildSessions)
			go face.MCP.RunSessionSweep(ctx)
		}
		// The proxy face's thread observer: a captured request on a non-root
		// Claude Code thread materializes a child record so lineage, the rail
		// and the cost rollup all see the subagent.
		face.SetController(ctrl)
	}
	// Daraja pool: accepts per-child reverse-dialled connections.
	var darajaPool *darajapool.Pool
	if execStore != nil {
		darajaPool = darajapool.New(darajapool.NewRegistry())
	}

	// Wire the controller's reach-through callbacks on connect/disconnect.
	if darajaPool != nil {
		dialAddr := paths.ExecutorSocketPath() // local default
		if controlAddr != "" {
			dialAddr = controlAddr // TCP address for remote launches
		}
		// The daemon's own claude spawns (agent_runtime.go's claudeRunner)
		// need this address too, to launch a daraja exactly the way the
		// DarajaLaunch RPC handler below does — hence passing it into
		// WireDaraja rather than only into DarajaDependencies.
		ctrl.WireDaraja(darajaPool, darajaPool.Reg(), dialAddr)
		// Daraja RPCs on Connect: also wire them to the control plane.
		if execPool != nil && face != nil && face.Control != nil {
			face.Control.SetDaraja(connectapi.DarajaDependencies{
				ExecPool:   execPool,
				DarajaReg:  darajaPool.Reg(),
				DarajaPool: darajaPool,
				DialAddr:   dialAddr,
			})
		}
	}

	var expectedExecs map[string]string
	if execPool != nil {
		var installs executorinstall.Store
		if ctrl.install != nil {
			installs = ctrl.install.store
		}
		expectedExecs = loadExpectedExecutors(ctx, execStore, installs)

		execSock := paths.ExecutorSocketPath()
		if ln, err := serveExecutorUDS(ctx, execPool, darajaPool, execSock); err != nil {
			// Not fatal. A daemon whose TLS listener serves a whole fleet must
			// not fail to start because a stale local socket is held by
			// something else; local enrollment is a convenience and the remote
			// path is unaffected.
			slog.Warn("executor unix listener unavailable; local enrollment disabled",
				"path", execSock, "error", err)
		} else {
			defer ln.Close()
			slog.Info("rafiki daemon accepting executors (unix)", "path", execSock)
		}
	}

	// Recovery must complete BEFORE the canonical socket accepts. The socket
	// going live is every client's readiness signal (the integration harness
	// dials it in a loop and treats acceptance as "daemon ready"), so a client
	// that dials the instant it accepts must never observe the pre-recovery
	// store: ListChildren/GetChild would report children missing that the
	// database still holds. The retired framed listener bound this same path
	// only after loadChildren for exactly that reason — keep the invariant on
	// the one surviving socket.
	//
	// The shutdown handler is installed before the first child can start, not
	// where it is awaited: exec passes an ignored signal through to the child
	// but resets a handled one to its default, so a daemon launched with
	// SIGINT ignored (a non-job-control shell's `&`) would otherwise resume
	// children that Child.Interrupt cannot reach. Anything signalled from here
	// on is a graceful shutdown once startup finishes.
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM, syscall.SIGHUP)
	if len(expectedExecs) > 0 && executorStartupWait() > 0 {
		ctrl.recoveryHold = newRecoveryHold()
	}
	ctrl.loadChildren(baseCtx)
	// One stored lookup fills each live child's overhead state so summaries
	// carry the last overhead total and warning before any turn runs.
	ctrl.seedContextOverhead(baseCtx)
	// Recovery is done: release the WatchJobs hold so executors may subscribe.
	close(recoveryDone)

	// The child store is loaded, so the proxy face can answer. Control calls
	// stay held until the executors are back; everything else is served now,
	// because children on executors that are already here need it.
	liveExecutors := func() []string {
		if execPool == nil {
			return nil
		}
		live := execPool.Live()
		ids := make([]string, 0, len(live))
		for _, e := range live {
			ids = append(ids, e.Executor.ID)
		}
		return ids
	}
	openWhenExecutorsReturn(ctx, startup, expectedExecs, executorStartupWait(), liveExecutors, func() {
		ctrl.recoveryHold.release(ctx, heldResumeSettle)
	})
	face.serve()

	if face != nil && face.Control != nil {
		if ln, err := serveConnectUDS(ctx, face.Control, face.TokenAuth, streamRevoke, tel, socketPath, startup); err != nil {
			// Fatal. This socket is how every local client reaches the daemon;
			// a daemon serving no control plane looks alive and answers nothing.
			slog.Error("cannot serve the local Connect control plane",
				"path", socketPath, "error", err)
			os.Exit(1)
		} else {
			defer ln.Close()
			slog.Info("rafiki daemon serving Connect (unix)", "path", socketPath)
		}
	}

	ctrl.startPeriodicSweeps(ctx)
	pushDone := make(chan struct{})
	go func() {
		defer close(pushDone)
		ctrl.push.run(ctx)
	}()
	ctrl.startLeaseRenewal(ctx)
	ctrl.startSandboxSweeper(ctx)

	if pool != nil {
		go syncPricingLoop(baseCtx, pool, catalog)
	}

	// Remote TLS listener (optional — for remote attach, k8s deployment).
	if addr := controlAddr; addr != "" {
		// Remote serving requires a database: user auth is row-backed and
		// there is nothing to degrade to. Without this check the daemon
		// comes up serving a TLS listener that cannot authenticate anyone.
		if userStore == nil {
			slog.Error("RAFIKI_CONTROL_LISTEN requires RAFIKI_DB: user identity is database-backed")
			os.Exit(1)
		}
		certFile := paths.Get(paths.ControlTLSCert)
		keyFile := paths.Get(paths.ControlTLSKey)
		if certFile == "" || keyFile == "" {
			slog.Error("RAFIKI_CONTROL_TLS_CERT and RAFIKI_CONTROL_TLS_KEY must be set when RAFIKI_CONTROL_LISTEN is set")
			os.Exit(1)
		}
		initialCert, err := tls.LoadX509KeyPair(certFile, keyFile)
		if err != nil {
			slog.Error("failed to load TLS cert/key for control plane", "cert", certFile, "key", keyFile, "error", err)
			os.Exit(1)
		}
		tlsConfig := &tls.Config{
			MinVersion:   tls.VersionTLS12,
			Certificates: []tls.Certificate{initialCert},
			GetCertificate: func(_ *tls.ClientHelloInfo) (*tls.Certificate, error) {
				cert, err := tls.LoadX509KeyPair(certFile, keyFile)
				if err != nil {
					slog.Error("control: TLS cert reload failed; using last known good cert", "error", err)
					return nil, nil // fall back to Certificates[0]
				}
				return &cert, nil
			},
		}
		// http/1.1 only. net/http can hijack an HTTP/1.1 connection and not an
		// HTTP/2 one, and every protocol here is reached by upgrading out of a
		// plain request.
		tlsConfig.NextProtos = execpool.ALPNProtocols

		ln, err := tls.Listen("tcp", addr, tlsConfig)
		if err != nil {
			slog.Error("TCP control listener failed", "addr", addr, "error", err)
			os.Exit(1)
		}

		mux := http.NewServeMux()
		if execPool != nil {
			mux.Handle(upgradeconn.PathFor(upgradeconn.Executor), execPool.UpgradeHandler())
		}
		if darajaPool != nil {
			mux.Handle(upgradeconn.PathFor(upgradeconn.Daraja), darajaPool.UpgradeHandler())
		}

		// Everything else on this listener is the proxy face: /v1/messages,
		// /v1/chat/completions, the Connect control route, /healthz, /metrics
		// and its unrouted-request logger. ServeMux prefers the longest
		// matching pattern, so the two exact paths above win and the rest
		// falls through here.
		//
		// This is what makes ONE hostname on ONE port serve all three surfaces.
		// The face keeps its loopback listener too — children talk to their own
		// daemon over 127.0.0.1 and should not need a certificate to do it.
		if face != nil && face.Handler != nil {
			mux.Handle("/", face.Handler)
		}

		muxSrv := &http.Server{Handler: mux, ReadHeaderTimeout: 10 * time.Second}
		go func() {
			if err := muxSrv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
				slog.Error("executor/proxy listener stopped", "error", err)
			}
		}()
		// A listener with no users is unreachable to everyone: identity is
		// row-backed, so every credential presented is refused. Say so ONCE,
		// where the operator is reading the log, and name the recovery —
		// `rafikid user create` opens the database directly, bypassing this
		// listener and everything else on the host.
		if n, err := userStore.CountActive(ctx); err == nil && n == 0 {
			slog.Warn("no users exist: create one on this host with rafikid user create <name> --admin --token",
				"addr", addr)
		}

		slog.Info("rafiki daemon listening (TCP/TLS)", "addr", addr,
			"executor", upgradeconn.PathFor(upgradeconn.Executor),
			"daraja", upgradeconn.PathFor(upgradeconn.Daraja),
			"executorEnabled", execPool != nil)
	}

	sig := <-sigCh

	slog.Info("shutting down", "signal", sig)

	cancel() // stop the background sweeper

	// The repo schedule goes with it: stop() disarms every timer and cancels a
	// fire in flight, so no refresh outlives the daemon it belongs to.
	repoSched.stop()

	// Stop every live child with the one agent stop policy (agentShutdownGrace,
	// then agentKillGrace, then SIGKILL) before closing the server, so none dies
	// by pipe-death when launchd or systemd stops the daemon. Children are
	// resumed from their rows on the next start, so nothing waits for a turn in
	// flight or a final compaction.
	//
	// globalTimeout bounds the whole drain, a margin above the ladder and the
	// kill-reap wait. The pool close and broadcast shutdown after it keep the
	// worst case under the service's stop timeout (ExitTimeOut /
	// TimeoutStopSec, 45s); a unit installed before that value changed keeps the
	// old one until it is reinstalled.
	const globalTimeout = 20 * time.Second
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), globalTimeout)
	defer shutdownCancel()
	// Stop the Connect control plane BEFORE draining children: face.Close's
	// http.Server.Shutdown waits for active requests without cancelling their
	// contexts, so a parked ExecutorSession stream would otherwise hold the
	// drain for its remaining lifetime against the 180s budget. Stop unblocks
	// those handlers; net/http then cancels each stream's context, which is
	// the eviction trigger, so the session executors release while the drain
	// proceeds. Idempotent — every call after the first is a no-op.
	if face != nil && face.Control != nil {
		face.Control.Stop()
	}
	if err := ctrl.ShutdownAllChildren(shutdownCtx, agentShutdownGrace, agentKillGrace); err != nil {
		slog.Warn("child shutdown errors", "error", err)
	}

	// After the children are down: nothing is left to serve, and shutting it
	// earlier would fail their final in-flight turns.
	face.Close(shutdownCtx)

	if broadcastSrv != nil {
		bcCtx, bcCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer bcCancel()
		if err := broadcastSrv.Shutdown(bcCtx); err != nil {
			slog.Warn("broadcast listener shutdown error", "error", err)
		}
	}

	ctrl.Stop() // wait for sweeper goroutine to exit
	ctrl.ReleaseAllLeases()

	// Close the pool only after ShutdownAllChildren has returned: every
	// in-process agent's own shutdown (e.g. flushing conversation state) runs
	// before this point, so closing earlier could pull the pool out from
	// under a child still finishing its own graceful stop.
	//
	// baseCancel is called explicitly here, ahead of its own defer, rather
	// than left to fire whenever main() eventually returns: pgxpool.Pool.Close
	// blocks until every acquired connection is released, and
	// ShutdownAllChildren can still return at its 180s global bound with a
	// child's shutdown ladder mid-flight (still holding a connection).
	// Cancelling baseCtx first unblocks that straggler's own ctx-derived work
	// so it releases its connection promptly, bounding pool.Close()'s wait
	// instead of leaving it to block on a child that is never coming back.
	// CancelFunc is idempotent, so the deferred baseCancel() at the top of
	// main is a harmless no-op once this fires.
	baseCancel()
	// The Vault lifecycle loop goes with it: it is bounded by its own stop
	// timeout, so a renewal already in flight against a slow server cannot hold
	// shutdown, and the pool below is then closed under nothing Vault work.
	if ctrl.vaultLife != nil {
		ctrl.vaultLife.stop()
	}
	// Drain credential work before the pool goes: a refresh that completed
	// upstream but whose write has not landed yet is retried on its own
	// goroutine with context.WithoutCancel, and closing the pool underneath it
	// would lose a rotated token the issuer has already spent. Wait returns once
	// every flight, save and the sweep have finished, or at its own bound when
	// the database has stopped answering; then it logs the rotations it could
	// not save and shutdown continues.
	creds.Wait()
	// A push that has gone out is written down before the pool closes, or another
	// daemon would send it again.
	<-pushDone
	// Same rule for MCP logins: closing the engine terminates every pending flow
	// and waits for its task, so no flow is mid-exchange when the pool goes. A
	// flow that outlived it would write through a closed database and lose a
	// rotation the authorization server has already issued.
	mcpAuth.close()
	closeDB()

	slog.Info("done")
	return nil
}

// newCredentialBox resolves RAFIKI_SECRETS_KEY once and returns the sealed box
// both credential stores are built from, or explains why the capability is
// unavailable (the box is then nil, and every capability that needs one reports
// that reason instead of failing startup).
//
// The key is REMOVED from the process environment as soon as the box exists.
// Nothing after this point reads RAFIKI_SECRETS_KEY: the box holds it in
// memory, and the environment is inherited by every process this daemon starts
// (a stdio MCP server, a child's shell, an executor enrolled from the same
// shell), so an exported key beside a DSN would open every user's ChatGPT grant
// and every MCP grant to agent-run code. On the failure paths the variable is
// left exactly as it was: there is no box, and the variable is what the
// operator's service file sets for the next start.
//
// ONE call per process. The provider store and the MCP store share this box
// (main.go), because a second secretbox.FromEnv after the unset finds nothing.
func newCredentialBox(pool *pgxpool.Pool) (*secretbox.Box, string) {
	if pool == nil {
		return nil, "provider credentials need a database; no agent database is configured"
	}
	box, err := secretbox.FromEnv()
	if err != nil {
		if errors.Is(err, secretbox.ErrNoKey) {
			return nil, "RAFIKI_SECRETS_KEY is not set; run rafiki setup or set it in service.env"
		}
		return nil, err.Error()
	}
	os.Unsetenv(secretbox.EnvKey)
	return box, ""
}

// newCredentialStore is the provider-only entry point: newCredentialBox plus
// the provider store built over it. The daemon itself builds BOTH sealed stores
// from one newCredentialBox call (a second resolution would find the key
// already unset); this wrapper is what a caller that needs only the provider
// store — and the test that pins the environment rule — uses.
func newCredentialStore(pool *pgxpool.Pool) (providercreds.Store, string) {
	box, why := newCredentialBox(pool)
	if box == nil {
		return nil, why
	}
	return providercredsdb.New(pool, box), ""
}

// wirePathSync installs the path-sync backend on the Controller and on the
// one Connect server both mounts share (proxy face and UDS, exactly as the
// sandbox manager is installed). A daemon with no executor pool serves no
// sync: the nil check is on the POOL POINTER, before newPathSyncer, so a
// typed-nil *execpool.Pool never enters the treeSyncExecutors interface — the
// SyncPath/SyncRepo RPCs stay Unavailable and ctrl.syncer() stays nil instead
// of the first call nil-panicking on the nil pool.
func wirePathSync(ctrl *Controller, execPool *execpool.Pool, srv *connectapi.Server) {
	if execPool == nil {
		return
	}
	ps := newPathSyncer(ctrl, execPool)
	ctrl.SetPathSyncer(ps)
	srv.SetPathSyncer(ps)
}

// poolCloseTimeout bounds the wait on pgxpool.Pool.Close at daemon exit. Sized
// well under the 45s platform stop timeout the service unit advertises, and
// generous next to the milliseconds a normal close takes once baseCtx is
// cancelled.
const poolCloseTimeout = 15 * time.Second

// closePoolBounded closes pool but refuses to wait on it forever.
//
// pgxpool.Pool.Close blocks until every acquired connection is released.
// Cancelling baseCtx first (see the caller) releases every connection whose
// work is ctx-derived, which is all of them in practice — pgx tears a
// connection down on context cancellation. It is NOT a guarantee: a child that
// Child.Shutdown ABANDONED rather than reaped (see internal/child's
// abandonTimeout) is by definition blocked in something a context cannot
// interrupt, and if that something is holding a pooled connection then
// baseCancel cannot pry it loose. Now that abandonment is a designed outcome
// rather than a theoretical one, the last unbounded wait on the exit path has
// to go: a daemon that has already reported "done" for every child must not
// hang here and get SIGKILLed by the service manager instead of exiting.
//
// Leaking the pool on timeout is safe: the process is about to exit, and the
// kernel closes the sockets.
func closePoolBounded(pool *pgxpool.Pool, timeout time.Duration, releaseDB func()) {
	closed := make(chan struct{})
	go func() {
		defer close(closed)
		pool.Close()
		releaseDB()
	}()
	select {
	case <-closed:
		slog.Info("agent database pool closed")
	case <-time.After(timeout):
		slog.Error("agent database pool did not close in time; exiting without it. "+
			"A connection is still held by work no context could cancel — most likely an abandoned child",
			"waited", timeout)
	}
}

// executorsEnabled decides whether to build the executor store, per the
// RAFIKI_EXECUTORS_ENABLED doc comment in pkg/paths/envvar.go: explicit "0"/
// "false" always refuses, any other explicit value always enables (subject to
// dbConfigured, since there is nothing to back the store with otherwise), and
// an unset value defaults on when there is no TCP control listener (the only
// executor path is then the local UDS socket, no new exposure to gate) and
// off once one is configured (that path would otherwise be reachable
// remotely the moment RAFIKI_CONTROL_LISTEN is turned on).
func executorsEnabled(controlAddr string, dbConfigured bool) bool {
	if !dbConfigured {
		return false
	}
	switch paths.Get(paths.ExecutorsEnabled) {
	case "0", "false":
		return false
	case "":
		return controlAddr == ""
	default:
		return true
	}
}

// parseControlListenAddr returns the TCP address string from
// RAFIKI_CONTROL_LISTEN, stripping an optional "tcp:" prefix. Returns ""
// when the env var is unset or not a valid host:port.
//
// A bare port after stripping the prefix (the documented "tcp:8036" form,
// used verbatim in .env.example, docs/guide/configuration.md, and
// docs/reference/control-protocol.md) has no colon at all, so
// net.SplitHostPort would reject it with "missing port in address" — that
// silently disabled the TCP control listener for anyone following the docs.
// Such a value is promoted to ":8036" (all-interfaces, that port) before
// validation. Already-valid forms ("host:port", ":port") pass through
// unchanged.
func parseControlListenAddr() string {
	v := paths.Get(paths.ControlListen)
	if v == "" {
		return ""
	}
	addr := strings.TrimPrefix(v, "tcp:")
	if addr != "" && !strings.Contains(addr, ":") {
		addr = ":" + addr
	}
	if _, _, err := net.SplitHostPort(addr); err != nil {
		slog.Warn("RAFIKI_CONTROL_LISTEN is not a valid address; ignoring", "value", v, "error", err)
		return ""
	}
	return addr
}

// resolveLogLevel picks the daemon's log level: the --log-level flag first,
// then RAFIKI_LOG_LEVEL, then info. The two sources get different treatment
// on an invalid value: the flag is the caller typing at a prompt this very
// second, so it fails the run loudly; the env var is a line in a unit or .env
// file that may have been sitting there for months, so it warns and falls
// back to info — matching how parseControlListenAddr treats a bad
// RAFIKI_CONTROL_LISTEN. A silent downgrade would be the expensive failure:
// "why can't I see debug lines" is unanswerable from the log alone, so the
// warning names the value that was ignored.
func resolveLogLevel(flagValue string) (slog.Level, error) {
	v := flagValue
	if v == "" {
		v = paths.Get(paths.LogLevel)
	}
	if v == "" {
		return slog.LevelInfo, nil
	}
	level, err := parseLogLevel(v)
	if err != nil {
		if flagValue != "" {
			return slog.LevelInfo, fmt.Errorf("--log-level: %w", err)
		}
		slog.Warn("RAFIKI_LOG_LEVEL is not a valid level; using info", "value", v)
		return slog.LevelInfo, nil
	}
	return level, nil
}

// parseLogLevel maps a level name to slog's level. Names only, matching the
// --log-level help: slog's own UnmarshalText would also accept offset forms
// ("INFO+2"), which are more power than selecting a daemon's verbosity needs
// and one more syntax to get wrong in a unit file.
func parseLogLevel(s string) (slog.Level, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "debug":
		return slog.LevelDebug, nil
	case "info":
		return slog.LevelInfo, nil
	case "warn":
		return slog.LevelWarn, nil
	case "error":
		return slog.LevelError, nil
	}
	return slog.LevelInfo, fmt.Errorf("unknown log level %q (want debug, info, warn or error)", s)
}

// loadServiceEnv applies the daemon's environment file (see
// paths.ServiceEnvFile). It is where credentials and any multi-header
// ANTHROPIC_CUSTOM_HEADERS belong: unit files are world-readable, and systemd's
// line-based Environment= cannot represent a value containing the literal
// newline that variable requires as its separator.
//
// Everything here is best-effort but never silent. A missing file is normal and
// says nothing; a load error, a malformed line or loose permissions are all
// reported, because the failure this replaces — configuration that looks
// present and is not — is the expensive one. The applied names are logged (not
// their values) so the log answers "did the daemon actually get the DSN".
func loadServiceEnv(path string) []string {
	applied, warnings, err := paths.LoadEnvFile(path)
	if err != nil {
		slog.Error("could not read the environment file; continuing without it",
			"path", path, "error", err)
	}
	for _, w := range warnings {
		slog.Warn("environment file", "detail", w)
	}
	if len(applied) > 0 {
		slog.Info("loaded environment file", "path", path, "vars", applied)
	}
	return applied
}

// normalizeArgsForPflag converts single-dash long flags (-model) to double-dash
// form (--model) in os.Args before cobra parses them. stdlib flag accepts both
// -db and --db; pflag rejects -db as "unknown shorthand flag: 'd'".
// Spawn's caller-supplied ExtraArgs reach rafikid fundi through
// buildAgentArgv, so single-dash forms are a wire-visible contract.
//
// Single-character args (-j) are left alone as shorthands.
//
// It stops at the first `--`, POSIX end-of-flags: everything after it is an
// operand, and rewriting one changes what the command hands on.
// `rafikid db psql -- -Atc "select 1"` passes psql its own combined shorthand,
// and "-Atc" rewritten to "--Atc" is a psql option that does not exist ("psql:
// unrecognized option `--Atc'"). The stop is at the `--` and NOT at the first
// positional argument on purpose: pflag parses interspersed by default, so
// `rafikid fundi some text -model x` reaches a flag today, and that keeps
// working.
func normalizeArgsForPflag() {
	normalized := make([]string, len(os.Args))
	for i, a := range os.Args {
		if a == "--" {
			copy(normalized[i:], os.Args[i:])
			break
		}
		normalized[i] = normalizeArg(a)
	}
	os.Args = normalized
}

// syncPricingLoop runs SyncModelPricing once at startup and then on the given
// interval, keeping the model_pricing table populated so conversation search and
// v_turn views can compute costs in SQL.
func syncPricingLoop(ctx context.Context, pool *pgxpool.Pool, src store.PriceSource) {
	interval := 6 * time.Hour
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	syncOnce := func() {
		n, err := store.SyncModelPricing(ctx, pool, src)
		if err != nil {
			slog.Warn("sync model pricing failed", "error", err)
			return
		}
		slog.Info("model pricing synced", "rows", n)
	}

	syncOnce()
	for {
		select {
		case <-ticker.C:
			syncOnce()
		case <-ctx.Done():
			return
		}
	}
}

// form. Single-char (-j), double-dash (--x), and non-flag args pass through.
func normalizeArg(a string) string {
	if !strings.HasPrefix(a, "-") || strings.HasPrefix(a, "--") {
		return a
	}
	// -x=value or -x value forms; strip the leading dash.
	rest := a[1:]
	if eq := strings.IndexByte(rest, '='); eq >= 0 {
		name := rest[:eq]
		if len(name) > 1 {
			return "--" + rest
		}
		return a // single-char shorthand with =value (-j=...)
	}
	// No = sign.
	if len(rest) > 1 {
		return "--" + rest
	}
	return a // single-char shorthand (-j)
}
