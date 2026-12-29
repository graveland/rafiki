package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"os/exec"
	"os/user"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"connectrpc.com/connect"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/oklog/ulid/v2"
	"github.com/prometheus/client_golang/prometheus"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"go.graveland.dev/rafiki/pkg/agentcli"
	"go.graveland.dev/rafiki/pkg/agentcli/local"
	"go.graveland.dev/rafiki/pkg/batch"
	"go.graveland.dev/rafiki/pkg/capture"
	"go.graveland.dev/rafiki/pkg/child"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/childstoredb"
	"go.graveland.dev/rafiki/pkg/claudeargv"
	"go.graveland.dev/rafiki/pkg/claudetools"
	"go.graveland.dev/rafiki/pkg/clock"
	"go.graveland.dev/rafiki/pkg/compactops"
	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/conv"
	"go.graveland.dev/rafiki/pkg/convlist"
	"go.graveland.dev/rafiki/pkg/daraja"
	"go.graveland.dev/rafiki/pkg/darajapb"
	"go.graveland.dev/rafiki/pkg/darajapool"
	"go.graveland.dev/rafiki/pkg/eventbuf"
	"go.graveland.dev/rafiki/pkg/eventlog"
	"go.graveland.dev/rafiki/pkg/eventlogdb"
	"go.graveland.dev/rafiki/pkg/execpool"
	"go.graveland.dev/rafiki/pkg/executors"
	"go.graveland.dev/rafiki/pkg/fundi/tools"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/inbox"
	"go.graveland.dev/rafiki/pkg/inboxdb"
	"go.graveland.dev/rafiki/pkg/insights"
	"go.graveland.dev/rafiki/pkg/llm"
	"go.graveland.dev/rafiki/pkg/memwatch"
	"go.graveland.dev/rafiki/pkg/modelalias"
	"go.graveland.dev/rafiki/pkg/nativebus"
	"go.graveland.dev/rafiki/pkg/paths"
	"go.graveland.dev/rafiki/pkg/persist"
	"go.graveland.dev/rafiki/pkg/pins"
	"go.graveland.dev/rafiki/pkg/presets"
	"go.graveland.dev/rafiki/pkg/promptfile"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/providers"
	"go.graveland.dev/rafiki/pkg/proxyenv"
	"go.graveland.dev/rafiki/pkg/pymodules"
	"go.graveland.dev/rafiki/pkg/questions"
	"go.graveland.dev/rafiki/pkg/questionsdb"
	"go.graveland.dev/rafiki/pkg/rawtrace"
	"go.graveland.dev/rafiki/pkg/recall"
	"go.graveland.dev/rafiki/pkg/repos"
	"go.graveland.dev/rafiki/pkg/ring"
	"go.graveland.dev/rafiki/pkg/routepolicy"
	"go.graveland.dev/rafiki/pkg/routing"
	"go.graveland.dev/rafiki/pkg/sandbox"
	"go.graveland.dev/rafiki/pkg/sched"
	"go.graveland.dev/rafiki/pkg/schedules"
	"go.graveland.dev/rafiki/pkg/skills"
	"go.graveland.dev/rafiki/pkg/store"
	"go.graveland.dev/rafiki/pkg/tasks"
	"go.graveland.dev/rafiki/pkg/tasksdb"
	"go.graveland.dev/rafiki/pkg/turntrace"
	"go.graveland.dev/rafiki/pkg/users"
	"go.graveland.dev/rafiki/pkg/version"
)

// Controller wires together the store, child lifecycle and persistence behind
// the Connect control plane. It is safe for concurrent use.
type Controller struct {
	pins                    pins.Store
	pinWitnesses            sync.Map // child -> exact installed generation in this daemon
	pinRunners              sync.Map // child -> in-process pin runner token
	pinStopped              sync.Map // child -> witnessed local generation that has stopped
	toolNotices             toolNoticeQueues
	contextWarning          float64
	contextWarningMinTokens int
	// contextOverheadWarning is the fraction of the model window above which
	// a request's overhead raises a warning; 0 turns both overhead warnings off.
	contextOverheadWarning float64
	st                     *childstore.Store
	cm                     *ChildManager
	dumper                 *persist.LogDumper
	startedAt              time.Time
	socketPath             string
	logsDir                string
	stateDir               string
	sweeperWg              sync.WaitGroup

	disableMemoryAutoload bool // startup-only: governs fresh rendering, not saved artifacts

	// clk is the controller's time source and the clock the deadline
	// scheduler runs on. A zero-value Controller (a test fixture) has none,
	// and now() reads the wall clock in that case.
	clk clock.Clock
	// sched fires heartbeat, schedule and sweep deadlines, replacing by key.
	// Nil-safe: every method is a no-op on a nil *sched.Scheduler, so a
	// fixture that never sets it never panics.
	sched *sched.Scheduler

	// pool is the daemon's shared database pool, handed to every in-process
	// agent child (fundi.RuntimeOptions.Pool). Nil means every agent
	// conversation is in-memory. Owned and closed by main.go, not here.
	pool *pgxpool.Pool

	// captureStore, when non-nil, resolves which captured thread a supervisor
	// observation belongs to (HandleSubagentObservation). Nil on a DB-less
	// daemon, which captures no turns and so never attributes a subagent.
	captureStore *capture.CaptureStore

	// toolTimes remembers when each tool call ran, fed by this controller's
	// single publish path so the proxy's capture store can put the times on
	// the row holding the call's tool_result (tool_times.go). The zero value
	// is ready to use: a fixture has an empty registry, never a nil one.
	toolTimes toolTimes

	// convs is the daemon's one conversation store (newConvStore, built beside
	// the pool in main.go), attached by setConvStore: the node cache this
	// Controller's capture store writes through and every in-process fundi
	// child's llm.Client opens its conversations through, so a turn captured
	// here is already cached for the child that resumes it. Nil in a fixture,
	// where each client keeps llm's private default.
	convs *conv.Store

	// children is the durable child-state store. Nil when pool is nil, which
	// means children live in memory only and do not survive a restart.
	children childstore.ChildStore
	// setWriter writes only a child row's executor_set column; see
	// childstore.ExecutorSetWriter. Nil without a database.
	setWriter childstore.ExecutorSetWriter
	// settingsWriter writes only a child row's post-spawn settings columns; see
	// childstore.SettingsWriter. Nil without a database.
	settingsWriter childstore.SettingsWriter

	// lineage resolves a child's FULL line for the reads that must cover closed
	// descendants too — subtree spend (checkBudget, sweepBudgets, SetChildBudget)
	// and a child credential's conversation scope. It is the ONLY lineage source:
	// every child, native subagents included, has a row, so nothing derives a
	// subtree from live state. Unlike c.st, which is live-state only and forgets a
	// child the moment it is closed, this source reads the database (tombstoned
	// rows included). Wired once at startup via SetLineageSource from the Postgres
	// child store — see wireLineageSource. Nil is an ERROR at the read, never an
	// empty (cheap) scope: a daemon that cannot read its lineage cannot enforce a
	// budget.
	lineage childstore.LineageSource

	// forks is the child store's fork view: the durable row (closed children
	// included) a fork or a tag reads a source's owner, kind and conversation
	// from, and the parent chain ancestorsOf walks. Wired once at startup from
	// the Postgres child store — see wireForkSource. Nil on a DB-less daemon or
	// in a test, where a fork fails closed rather than guessing an authority.
	forks forkSourceStore

	// tagStore is the tag persistence a from_tag spawn resolves through, wired
	// once at startup beside the Connect tag manager (wireTagManager), which
	// shares the same instance. Nil on a DB-less daemon, where from_tag refuses.
	tagStore            tagStore
	compactions         compactops.Store
	compactMu           sync.Mutex
	compactHold         map[string]string
	compactRuns         map[string]*compactionRun
	compactOrphans      map[string][]inbox.Inbound
	claudePinBoundaries map[string]claudePinBoundary // guarded by compactMu

	// secrets is the daemon's secrets bookkeeping: the store behind the
	// definitions, the resolved-value cache and the per-owner scrubbers (see
	// secrets_state.go). Attached once at startup via SetSecretStore; the zero
	// value means "no database", where a non-empty literal set is refused at
	// spawn and nothing resolves.
	secrets secretsState

	// vaultLife is the Vault lifecycle: the renewal loop, the static expiry and
	// the recovery grace. Nil when the Vault source is not configured; the boot
	// walk and the job-exit path check it before scheduling anything.
	vaultLife *vaultLifecycle

	// vaultClosedPending remembers children this daemon closed while a job they
	// started was still running. Close deletes the row, so the job's later exit
	// can no longer read the child; the memo is what keeps the token renewing
	// until then and lets that exit revoke it (see vault_lifecycle.go).
	vaultClosedMu      sync.Mutex
	vaultClosedPending map[string]struct{}

	// stopping is set once the daemon's own shutdown sequence begins
	// (ShutdownAllChildren). Child exits handled after that point skip the row
	// persist on purpose: the process is dying and its children die with it,
	// so the rows must keep their live statuses for the next daemon's
	// recovery — writing "exited" here would make every redeploy read as mass
	// terminal exit. A child that ends while the daemon is healthy (kill,
	// close, engine fatal) persists status=exited and stays dead across
	// restarts.
	stopping atomic.Bool

	// sessionIDEnded holds the ids of claude children already being ended for
	// reporting a different session id, so a second report during the same
	// launch ends nothing twice. activateLiveChild clears the entry when the
	// child is relaunched.
	sessionIDEnded sync.Map

	// clearExpected holds the ids of children whose process is about to change
	// session id on purpose, because a /clear was accepted for them. The next
	// id such a child reports is adopted rather than treated as a change.
	// activateLiveChild clears the entry, so a relaunch inherits no arm.
	clearExpected sync.Map

	// clearMarker flags a child's main conversation for capture when a /clear
	// is accepted. Nil when there is no database (the same pool gate as
	// captureStore), where capture is disabled entirely.
	clearMarker clearMarker

	// leases gates who may WRITE to a conversation. Nil under the same
	// condition as children.
	leases *store.LeaseStore

	// daemonID is this daemon's stable identity: what a lease records as its
	// holder, and what says whose pid namespace the pid column belongs to.
	daemonID string

	// nsToken identifies this daemon's PID namespace so a recorded pid can
	// be proven to belong to the same namespace before it is signalled.
	nsToken string

	// pendingResumes holds recovered children whose auto-resume waits for an
	// executor to connect; the sweep fires on every executor connection. See
	// pending_resume.go.
	pendingResumes pendingResumes

	// recoveryWalk gates the pending sweep on the boot walk's completion: an
	// executor connecting DURING the walk must not sweep a half-filled set.
	recoveryWalk      recoveryGate
	claudeCaptureBoot recoveryGate

	// claimRetryDelay and claimRetryWindow bound how a recovery resume waits
	// for a lifecycle claim another verb holds (see spawnRecoveryResume).
	// Fields rather than constants so a test can shorten them.
	claimRetryDelay  time.Duration
	claimRetryWindow time.Duration

	// heldLeases maps childID to the conversation lease this daemon holds for
	// it. Guarded by heldLeasesMu.
	heldLeasesMu sync.Mutex
	heldLeases   map[string]store.Lease

	// rawTrace, when non-nil, is the store raw LLM API request/response
	// capture writes to (the debug raw_http_request table). Created at
	// daemon startup whenever a DB pool exists, independent of
	// RAFIKI_RECORD_REQUESTS — whether a given spawn actually records is
	// req.RecordRequests OR rawTraceAll, decided in agentRuntimeOptionsFor.
	// Handed to agent children via fundi.RuntimeOptions.RawTrace.
	rawTrace *rawtrace.RawTraceStore

	// rawTraceAll mirrors MessagesProxy.rawTraceAll for native fundi children:
	// RAFIKI_RECORD_REQUESTS=1 must capture every spawn regardless of whether
	// it passed --record-requests, the same "global switch beats per-request
	// opt-in" rule the proxy face already applies.
	rawTraceAll bool

	// insights answers the conversation-insight RPCs. Always constructed —
	// agentcli/local.New is nil-pool-safe, so a nil pool just means every
	// read method below returns local.ErrNoPool instead of panicking.
	insights agentcli.Backend

	// proxyURL and proxyToken address the daemon's own proxy face, which pi
	// and claude children are pointed at so their turns are captured and
	// routed by the same code the agent kind uses in-process. Set once at
	// startup via SetProxy; empty means no face was started.
	proxyURL   string
	proxyToken string

	// mcpTokens maps a per-child MCP secret to the child that holds it. In
	// memory and per boot, matching the lifetime of the proxy bearer these
	// same children carry: a child that survives a daemon restart has a stale
	// proxy token and cannot reach /v1/messages regardless, so persisting
	// this one would widen its lifetime past anything that can use it.
	// mcpTokensByChild is the reverse index mintMCPToken consults, so resume
	// and RespawnChild — which rebuild the spawn environment through the same
	// proxyChildEnv/darajaClaudeParams path — reuse the secret the child
	// already holds instead of minting a second one it can never learn about.
	// Both guarded by mcpTokensMu. mcpSweepAt is the size at which the next
	// lazy sweep fires; zero means "not armed", which sweepMCPTokensIfDue
	// treats as mcpTokenSweepThreshold.
	mcpTokensMu      sync.RWMutex
	mcpSessionCloser atomic.Pointer[func(childID string)]
	mcpTokens        map[string]string // secret -> childID
	mcpTokensByChild map[string]string // childID -> secret
	mcpSweepAt       int

	// claudeListings caches what Claude Code would load on a machine, keyed
	// by executor, cwd and passthrough; a zero value is ready to use. See
	// claude_tools.go.
	claudeListings claudeToolListingCache
	// claudeToolListingFetch overrides the listing a claude tool selection
	// resolves against in tests. Nil in production: an executor-bound child is
	// listed over its executor's AdminService and a local one by running
	// Claude Code in the daemon.
	claudeToolListingFetch func(ctx context.Context, target claudeListingTarget) (*claudetools.Inventory, error)
	// claudeLaunchMu guards launchedClaudeTools and launchedClaudeSelections:
	// the resolved selection each live claude child's current launch used (so an
	// abort restart carries the flags the process actually ran with without
	// listing again), and the two tri-state lists that launch was resolved from
	// (so a stored edit is compared with what really runs, and the overhead
	// signature follows the running process). Both move together and are
	// dropped with the launch.
	claudeLaunchMu           sync.Mutex
	launchedClaudeTools      map[string]*protocol.ClaudeLaunchTools
	launchedClaudeSelections map[string]claudeLaunchSelection
	// claudeRelaunch runs at most one tool-selection check per child on its own
	// goroutine; a zero value is ready to use. See claude_relaunch.go.
	claudeRelaunch claudeRelaunchState
	// claudeTasks holds each live claude child's open tasks (a Task subagent
	// or a background Bash command), reported by claude's own task lifecycle
	// frames; a non-empty set holds a tool relaunch. See claude_relaunch.go.
	claudeTasks claudeTasks
	// claudeRelaunchHoldMu guards claudeRelaunchHolds: per child, how many
	// relaunches are holding its inbox (one). While held, a claude row stays in
	// the durable inbox instead of being written to the process about to stop.
	claudeRelaunchHoldMu sync.Mutex
	claudeRelaunchHolds  map[string]int
	// claudeTaskFallback overrides the claude task-end fallback delay in tests.
	claudeTaskFallback time.Duration

	// catalog answers ChildSummary's ContextWindow/
	// MaxCompletionTokens fields). Set once at startup via SetCatalog, from
	// the SAME *routing.ModelCatalog instance the proxy face's llm.Client
	// uses (main.go builds one and hands it to both) — a nil catalog here
	// just means ContextWindow always returns ok=false, matching "the proxy
	// face failed to start" or any other reason main.go has none to give.
	catalog *routing.ModelCatalog

	// batcher is the daemon's ONE parked-call batcher (see newBatcher), set
	// once at startup via SetBatcher next to SetCatalog. nil means the daemon
	// runs without batch transport: every :batch first call fails with
	// pkg/llm's "no batcher configured" error, and no child parks. The field
	// is the CONCRETE *batch.Batcher (not the llm.Batcher interface) exactly
	// so SetBatcher can refuse a typed nil before it can ever reach an
	// interface field — see that setter's doc comment.
	batcher *batch.Batcher

	// providerGuard is the daemon's ONE provider cache guard (operator bans
	// plus cache ejections), set once at startup via SetProviderGuard — the
	// same instance the proxy face routes through. agentRuntimeOptionsFor hands
	// it to every in-process child; nil means their requests carry no
	// provider.ignore at all.
	providerGuard *routing.ProviderGuard

	// sendSenderLookup overrides only the send classification read in tests.
	// Target authority and all other lookups still use the real store.
	sendSenderLookup func(string) (childstore.Snapshot, bool)

	// trace builds one span per turn from the normalized event stream (see
	// turntrace_wiring.go). Nil until EnableTracing runs; every method is
	// nil-safe, so an untraced daemon publishes events unchanged.
	trace *turntrace.Observer

	// tracerProvider is the provider EnableTracing was handed — the same
	// instance every in-process child's llm.Client and both proxy faces carry,
	// so their spans share one exporter and one resource.
	tracerProvider trace.TracerProvider

	// routePolicy is the daemon's in-memory routing-policy view (routepolicy.
	// Policy), resolved on EVERY request: the proxy face's RoutingFor and every
	// in-process fundi child's live routing source merge the current rows under
	// the child's declared spec, so a row written now fixes a child that is
	// already running. resolveRouting also reads it at spawn — only for the
	// :batch refusal, since the policy is never stored on the session. Set once
	// at startup via SetRoutePolicy; nil means no policy is loaded (a
	// database-less daemon, or a failed startup load, which is logged and
	// absorbed): resolution degrades to the child's declared spec only, never a
	// refusal to start.
	routePolicy *routepolicy.Policy

	// reviewQ is the conversation-review worker's bounded queue. Non-nil
	// only when pool is non-nil (main.go constructs and starts it there): a
	// DSN-less daemon gets no reviewer, and ConversationReview answers
	// FailedPrecondition rather than silently accepting jobs nothing will
	// ever run.
	reviewQ *reviewQueue

	// reviewInsights answers the review verbs' scoped reads (FilterByScope,
	// Findings, RecentAnalyses). An interface rather than *insights.Insights
	// so the accept-path tests run without a database; production sets it to
	// insights.New(pool) alongside coster. The methods live on
	// *insights.Insights (pkg/insights owns scope-to-SQL translation), NOT
	// on the agentcli.Backend interface c.insights carries — that seam has no
	// review methods, so this field is the one place the Controller reaches
	// them. Nil exactly when pool is nil, same condition as reviewQ.
	reviewInsights reviewReads

	// lister answers conversation listing and visibility reads. Nil without a pool.
	lister convlist.Lister

	// conversationKeyStamps remembers, per child id, the provider_keys JSON
	// value stampConversationKeys last wrote to the child's conversations. A
	// child's entry is dropped when it closes; a zero value is ready to use.
	conversationKeyStamps sync.Map

	// stampedParents holds the children whose conversation parent link this
	// daemon has settled, so writeRecordLastStatus's stamp costs no lookups on
	// later row writes: either the conversation carries a parent (stamped here
	// or before this daemon saw it) or the child has no parent label, so there
	// is nothing to find. A child whose parent conversation does not exist yet
	// is absent and keeps retrying. It only grows; a zero value is ready to
	// use.
	stampedParents sync.Map

	// baseCtx is the daemon's own context, threaded into inproc.Options.Parent
	// so cancelling it stops every in-process agent child at once. Distinct
	// from the per-request ctx passed to Spawn/Resume/RespawnChild, which only
	// bounds the spawn call itself.
	baseCtx context.Context

	// spawnClaims excludes relaunch, close and stopped-row reconciliation
	// for the same child ID. Only relaunch admits work for an exited child.
	spawnClaims childClaimSet

	// tasks is the task ledger, nil when there is no database pool (daemon
	// with no database has no ledger to sweep). Populated in NewController.
	tasks tasks.Store

	// questionStore is the operator-question record store, nil when there is no
	// database pool: a question is a durable record, so a daemon without a
	// database serves none rather than pretending. Populated in NewController
	// next to tasks, and read by questionService (the Connect verbs, and later
	// the agent tools) and by catchUpQuestions.
	questionStore questions.Store

	// push sends notifications to phones; nil without a database.
	push *pushService

	// questionWatch fans committed question changes out to WatchQuestions
	// subscribers. In memory and daemon-local: a restart drops the streams and
	// every reconnect resnapshots. Built in NewController so a fixture that
	// publishes has a hub.
	questionWatch *questionHub

	// questionAskedMu guards askedSinceSettle, the in-memory set of children
	// that have asked or revised a question since their last turn-end settle.
	// notifyTurnEnd takes and clears an entry (takeQuestionAsked), so a quiet
	// (notify=result) spawner wakes on a NEW question rather than on every
	// unrelated settle while one question stays open: that is why this is a
	// transient set and not a row, since a persistent open question must not
	// re-wake the spawner turn after turn. Losing the set on a restart costs at
	// most one missed wake; the question itself is durable and the spawner reads
	// it with question_list. noteQuestionAsked initializes the map, so a
	// hand-built Controller needs no constructor work.
	questionAskedMu  sync.Mutex
	askedSinceSettle map[string]bool
	// withheldSettles, also under questionAskedMu, holds the children whose
	// turn-end settle was dropped only because their own children still had
	// work (releaseWithheld sends it).
	withheldSettles map[string]bool

	// evbuf coalesces externally-injected agent events (subagent settles,
	// budget warnings, executor loss) into debounced frames so N events
	// cost one model turn instead of N. Nil means the buffer is disabled.
	evbuf *eventbuf.Buffer

	// jobRunning tracks the background jobs the daemon believes are running on
	// each executor, keyed executor id -> handle -> {owner, command}. It is
	// populated from the executor's WatchJobs events (cmd/rafikid/jobwatch.go)
	// and is what lets a ReplayComplete tell a job that finished from one an
	// executor restart lost. jobReplay holds the handles seen during the
	// CURRENT replay of an executor's subscription, so a Running learned this
	// replay is never misreported gone by the ReplayComplete that closes it;
	// jobReplaying marks whether an executor is inside a replay right now, so a
	// LIVE event after ReplayComplete does not leak into jobReplay and hide a
	// lost job from the next replay. All three maps are guarded by jobRunningMu.
	jobRunningMu sync.Mutex
	jobRunning   map[string]map[string]jobRef
	jobReplay    map[string]map[string]bool
	jobReplaying map[string]bool

	// jobExitMu guards the in-flight notices and serializes their recipient
	// checks with resume replacing a child in the store. jobExits holds exit
	// notices; jobGones holds gone notices (deliverJobGone). A gone flight is
	// never acked and cannot be recovered from the executor, so its retry
	// window is this process's lifetime; the map exists so a resume can push
	// the orphan fallback the moment the child can receive notices again.
	jobExitMu sync.Mutex
	jobExits  map[jobExitKey]*jobExitFlight
	jobGones  map[jobExitKey]*jobExitFlight

	// jobAcks delivers job-exit acknowledgements to executors (*execpool.Pool
	// in production). Nil in hand-built Controllers, where acks are inert.
	jobAcks jobAckSeam

	// bound retains each child's boundExecutor, keyed by child id. The executor
	// client handed to the fundi runtime at spawn is otherwise held nowhere the
	// daemon can reach; it is kept here so a per-call consumer (and the
	// teardown that drops it) has a handle on the child's current binding. It is
	// NOT a polling registry — job lifecycle is push-based now (jobwatch.go).
	boundMu sync.Mutex
	bound   map[string]*boundExecutor

	// scriptOutputs holds the per-child ScriptOutput coalescer of every live
	// script child, keyed by child id. An entry is created lazily on the
	// child's FIRST line of output (scriptOutputHook) and taken and closed by
	// handleChildExit — before the exit event publishes, so the child's last
	// output precedes child_exited in ordinal order. scriptOutputState is the
	// per-spawn hook state registered at wiring time; taking the coalescer
	// marks its state exited in the same critical section, so a line arriving
	// after the exit (the abandon path) is dropped rather than registering a
	// coalescer nobody would ever close.
	scriptOutputsMu   sync.Mutex
	scriptOutputs     map[string]*scriptOutputCoalescer
	scriptOutputState map[string]*scriptOutputHookState

	// native fans rafiki-native events out per child, for the Connect
	// control plane's StreamEvents.
	native *nativebus.Registry

	// fleet counts child launches, exits and held inbox deliveries; nil (and
	// safe) on a Controller built without metrics. metricsReg is where
	// subsystems started later (the recall indexer) register their collectors.
	fleet      *fleetMetrics
	metricsReg prometheus.Registerer
	// llmErrors counts failed upstream calls of the daemon's own agents and
	// jobs by class (server.Metrics.ObserveLLMError); nil counts nothing.
	llmErrors llm.ErrorObserver

	// capturePub dedupes the message events CaptureReported publishes.
	capturePub     capturePublisher
	captureFlights captureFlights

	// publishLocks serializes append+publish per child, so a child's durable
	// events reach subscribers in ordinal order (see publishEvent).
	publishLocks publishLocks
	// overhead measures each agent's request overhead after a turn ends and
	// holds the per-child state behind ChildSummary's context_overhead_* fields.
	overhead *overheadObserver
	// Serialize snapshot + Upsert per child, independently of event publication.
	childRowWrites keyedMutex

	// gateLookup resolves the live child whose message gate a capture report
	// releases; nil means the child manager. A test seam.
	gateLookup func(childID string) (heldEventReleaser, bool)

	// evlog is the durable event log.
	evlog          eventlog.Store
	eventSweeper   eventSweeper
	eventRetention time.Duration

	// inbox is the durable queue every turn-bound message rides: a prompt, a
	// steer or an abort is persisted before it is written to a child, so a
	// daemon that dies between accepting and delivering replays it on restart
	// instead of stranding whoever was waiting for it. Nil only in tests that
	// build a Controller by hand and never send.
	inbox *inbox.Queue
	// peerLocks and peerStates are the per-target debounce and wake-limit
	// state for peer agent messages (peer_inbox.go). In memory: a restart
	// resets them, and the pending rows are delivered by the next daemon.
	peerLocks  peerLocks
	peerStates sync.Map // child ID -> *peerInboxState, guarded by peerLocks

	// inboxStore is the durable store behind inbox, kept because a
	// notification is written straight to it: the queue's ValidateFn answers a
	// command-plane question ("can this child still be sent to") that a
	// notification must not be subject to (notifyAccepter, notify.go).
	inboxStore inbox.Store

	// inboxBatch caps one delivered batch. Held here as well as inside the
	// queue because the orphan path (eventbuf fragments whose durable write
	// failed) coalesces with the same rules and must not drift from them.
	inboxBatch inbox.BatchConfig

	// sentFrames maps a written frame id to the rows it accounts for, until
	// the child confirms it took them into a turn. In memory on purpose: see
	// sentFrame's doc comment.
	sentMu     sync.Mutex
	sentFrames map[string]sentFrame

	// claudeDeliveries maps a claude delivery uuid to the inbox row it names,
	// per LAUNCH. Separate from sentFrames on purpose — a claude row is
	// consumed on the write, and this only ever drives a receipt. See
	// claude_delivery.go.
	claudeDeliveries claudeDeliveryRegistry

	// sendFrameFn, when non-nil, replaces Controller.sendFrame for delivery.
	// A test seam: a claude child's acceptance echo arrives on its own stdout
	// goroutine, so the "echo landed before the write returned" ordering can
	// only be reproduced by a write that calls the hook itself.
	sendFrameFn func(childID string, frame json.RawMessage) error

	// coster resolves what an agent subtree has spent. An interface rather
	// than *insights.Insights so the admission logic is testable without a
	// database — the number's correctness is insights' problem, what the
	// controller does with it is this package's.
	coster     subtreeCoster
	usageCache *insights.UsageCache

	// breaches bounds the budget sweep to one steer per breach.
	breaches     budgetBreaches
	heldSettleMu sync.Mutex
	heldSettles  map[string][]inbox.Inbound // volatile, bounded outage fallback only

	// schedules is the durable schedule table. Nil on a DB-less daemon: the
	// schedule tools decline and no fire timer is ever armed. See schedules.go.
	schedules schedules.Store
	// Serializes adoption against local ordinary and native child births.
	lineageBirth sync.RWMutex

	watches           memwatch.Store
	watchQueue        chan recall.Change
	watchRefreshWake  chan struct{}
	watchWg           sync.WaitGroup
	treeSubscriptions treeSubscriptions
	// daemonZone is the daemon's own IANA zone, resolved once at startup
	// (SetScheduleStore). It is the fallback for a job whose owner has no
	// timezone; "" means neither resolved and CronCreate refuses.
	daemonZone string
	// schedGate serializes the boot walk's catch-up registrations with the
	// budget seed — see scheduleGate.
	schedGate scheduleGate

	// wakeClock holds the per-child clock-line state for wake frames.
	// In-memory: a restart stamps the first wake and claims no gap it did not
	// observe. See wake_clock.go.
	wakeClock wakeClockState

	// rateWatch is the claude rate-limit auto-resume watch: per-child 429
	// marks, reset times and at most one pending resume timer. In-memory on
	// purpose (a restart loses the pending resume, the same stall there was
	// before the feature). See ratelimit_resume.go.
	rateWatch rateLimitWatch

	// heartbeats tracks long-running children's working spells, so each
	// spell's scheduled check-in can name its elapsed time. See
	// heartbeat_sweep.go.
	heartbeats        heartbeatState
	workerSilence     workerSilenceState
	startupProbeLimit time.Duration // zero uses production default
	// heartbeatInterval is how long a child must be continuously working
	// before its parent gets a check-in push. Zero disables the feature.
	heartbeatInterval time.Duration

	// turnOutcomes remembers the most recent fundi.TurnOutcome per child, so
	// handleStatusChange's idle-transition settle notification can name the
	// real reason (a cost budget, an upstream error) instead of a generic
	// "it's idle now". See turn_outcomes.go.
	turnOutcomes turnOutcomeStore

	// selfKilled marks children a coordinator killed itself via agent_kill,
	// so handleChildExit can suppress the redundant "exited" notification.
	// See self_kill.go.
	selfKilled selfKillStore

	// nudgedOnce bounds prompting.md's enforcement ladder to one nudge per
	// child. Guarded by nudgedMu.
	nudgedMu   sync.Mutex
	nudgedOnce map[string]bool

	// execPool is the live executor connection registry. Nil when the
	// executor listener is not configured.
	execPool executorPool

	// streamRevoke is the daemon's one stream-revocation registry, shared
	// with both Connect mounts (see connectControlRoute). Revocation through
	// the daemon's own paths — connectUserAdmin.RevokeToken, UserRm below —
	// cuts the open streams it names; revocation written to the database
	// behind a running daemon's back cannot reach it and is not attempted.
	// Nil in hand-built test Controllers, where every method is inert.
	streamRevoke *streamRegistry

	// execPoolConn is the SAME pool as execPool, at its concrete type.
	// relayTransport needs execpool.NewProxyTransport, which only the
	// concrete *execpool.Pool can build (it reaches a private method,
	// connectClientFor, that the narrow executorPool interface does not
	// expose); everything else in this file deliberately goes through the
	// interface so selection stays testable without a listener. Nil under
	// exactly the same condition as execPool.
	execPoolConn *execpool.Pool

	// skillPusher and pymodulePusher deliver the daemon's corpora to
	// executors: skills whole-corpus, pymodules owner-scoped. Both are
	// constructed at startup (main.go) before skill-manager registration —
	// connectSkills holds a push callback into the skill pusher — and before
	// the executor pool's on-connect wiring, which one callback serves for
	// both. Nil when the daemon lacks the corresponding store or an executor
	// pool: nothing to read, or nothing to push to.
	skillPusher    *skillPusher
	pymodulePusher *pymodulePusher

	// repoPusher fans a registered repo's refresh out to the
	// owner's eligible executors and caches each latest reported inventory.
	// Nil under the same condition as pymodulePusher.
	repoPusher *repoPusher

	// pymoduleStore is the owner-scoped pymodule backend, read by the
	// pymoduleWriter bound into each fundi child (agent_pymodules.go) and by
	// pymodulePusher. Nil when the daemon has no database: pymodule_put
	// declines to materialize and the dynamic python-modules skill is not
	// advertised. Deliberately NOT conditioned on the executor pool -- a
	// DB-but-no-executors daemon still lets a child save and list modules.
	pymoduleStore pymodules.Store

	// presetStore is the owner-scoped preset backend; nil on a DB-less
	// daemon, which refuses any spawn naming a preset.
	presetStore presets.Store

	// modelAliasStore is the owner-scoped model-alias backend; nil on a
	// DB-less daemon, where every alias lookup misses.
	modelAliasStore modelalias.Store

	// recall is the wired recall subsystem (store, optional embedder, the
	// background indexer and summarizer). Nil on a DB-less daemon: the
	// recall/recall_context/memory_* tools decline and conversation close
	// stamping has no indexer to nudge.
	recall *recallRuntime

	// recallWg tracks the recall indexer goroutine; waited on by Stop, the
	// same contract as sweeperWg.
	recallWg sync.WaitGroup

	// providerCreds owns every per-user provider credential (today the ChatGPT
	// subscription login) and the access-token cache its senders draw from. Nil
	// on a Controller a test built by hand, and on a daemon whose
	// RAFIKI_SECRETS_KEY or database is missing: the spawn path then treats a
	// ChatGPT-kind provider as having no usable credential and says why.
	providerCreds *providerCreds

	// keys is the daemon's provider-key selection and value resolver. Nil on a
	// hand-built Controller, which keeps the legacy nil selection (central for
	// every provider). Attached once at startup via SetProviderKeys.
	keys *providerKeys

	// settingsMu serializes SetChildSettings from validation through the
	// in-memory update, the durable persist and native-row propagation, so all
	// three agree with the last accepted change. settingsLock is a nil-default
	// test seam that replaces lock acquisition to observe ordering.
	settingsMu   sync.Mutex
	settingsLock func() func()

	// mcpOAuth is the daemon's MCP OAuth broker: the interactive login engine
	// the Control verbs reach, the owner-bound passive factory a central
	// direct-URL entry dials through, and the operator policy whose guarded
	// stream client every direct HTTP definition uses. Nil on a Controller a
	// test built by hand and on a daemon whose RAFIKI_SECRETS_KEY or database
	// is missing: a definition still dials through the zero policy (public
	// HTTPS only), and a central entry produces the `rafiki mcp login` hint
	// for a protected one.
	mcpOAuth *mcpOAuth

	// mcpDefs is the MCP definition manager (store and connection tracking).
	// Nil on a daemon with no database or a hand-built Controller.
	mcpDefs *mcpDefinitions
	// mcpGateway holds one upstream MCPClient per (child, server) for the
	// claude child's /mcp/s/<name> surface.
	mcpGateway mcpGateway
	// mcpLastResolved caches each child's last resolved MCP servers for a
	// definitions-store outage. Guarded by mcpLastMu.
	mcpLastMu       sync.Mutex
	mcpLastResolved map[string][]tools.MCPServer
	// mcpSessions tracks open definition client sessions per owner so a user
	// removal can close them. mcpRemovedOwners remembers owners already removed
	// so a session that connects mid-dial is closed at once. Guarded by
	// mcpSessionsMu.
	mcpSessionsMu    sync.Mutex
	mcpSessions      map[string]map[*mcp.ClientSession]struct{}
	mcpRemovedOwners map[string]struct{}
	// vaultEndedMu guards vaultEnded: child ids whose Vault use has ended. The
	// guard refuses a late background resolve after abort/exit, until a
	// relaunch reopens the child. Guarded by vaultEndedMu.
	vaultEndedMu sync.Mutex
	vaultEnded   map[string]struct{}
	// vaultRelaunching holds children whose relaunch has reopened the Vault
	// transition and not yet committed or rolled back, so a resolve during that
	// window is allowed even before the child goes live.
	vaultRelaunchMu  sync.Mutex
	vaultRelaunching map[string]struct{}
	// warningsMu serializes appends to a spawn/resume warning slice and the
	// copies read back from it: a startup-probe timeout can let the runtime
	// build keep appending after Spawn reads the slice.
	warningsMu sync.Mutex

	// display-state refresh worker (see display_state_service.go). displayWake
	// is nil on a hand-built Controller that never ran NewController, which is
	// what makes refreshDisplayState a no-op there. displayMu guards the
	// coalescing enqueue set (displayPending) and the last published tuple per
	// child (displayLast). displayDrain carries a barrier to the worker so
	// drainDisplayRefresh can block until the queue is empty without spinning;
	// displayDone closes when the worker exits. displayCancel stops the worker;
	// Stop cancels it and waits through sweeperWg.
	displayMu      sync.Mutex
	displayPending map[string]struct{}
	displayWake    chan struct{}
	displayLast    map[string]displayValue
	displayDrain   chan chan struct{}
	displayDone    chan struct{}
	displayCancel  context.CancelFunc

	// repoStore is the owner-scoped repo backend (the `repo`
	// scopes the pymodule tool surface addresses). Nil when the daemon has no
	// database: `rafiki repo` answers that the backend is not wired,
	// the same DB-less posture the blob store has.
	repoStore repos.Store

	// execStore is the durable executor registry. Nil when the executor
	// listener is not configured (require the pool to mint tokens).
	execStore executors.Store

	// execSets serialises child executor-set writes.
	execSets executorSetState
	// executorSetLookupTimeout overrides the default lookup timeout when set
	// before the controller starts handling executor operations.
	executorSetLookupTimeout time.Duration

	// install is the executor-install orchestrator: the launch-recipe store,
	// this daemon's binary depot, and the two seams into the executor pool (a
	// launcher's ExecutorService client and the tunnel server). Nil when the
	// daemon has no database or no executor pool — InstallExecutor and
	// UninstallExecutor then answer Unavailable rather than half-working. See
	// executor_install.go.
	install *installState

	// sandboxStore is the durable sandbox registry (conversations.sandbox).
	// Nil on a database-less daemon: every sandbox verb then returns
	// ErrInternal "sandboxes require a database" — there is no DB-less path.
	sandboxStore sandbox.Store
	// sandboxCfg is the daemon's sandbox configuration, resolved once from the
	// environment at startup (main.go). Zero on a database-less daemon, where
	// no sandbox verb runs.
	sandboxCfg sandbox.Config
	// sandboxEngine builds the Docker Engine client for one launcher executor.
	// In production it is sandbox.NewEngine over execpool.NewProxyTransport for
	// the executor's own docker proxy; tests install a seam over an httptest
	// transport. Nil only when the feature is unwired (a hand-built test
	// Controller), where the sandbox verbs fail closed.
	sandboxEngine func(launcherID string) *sandbox.Engine
	// sandboxBootTime is when this daemon process started, captured once at
	// startup (main.go). The sandbox sweeper's FIRST pass abandons a `creating`
	// row only when the row was created BEFORE this instant: a row created after
	// it is an in-flight create THIS process is running (the first pass fires a
	// few seconds after the socket is already serving clients), so the boot pass
	// leaves it to the age gate. Injectable so a test can pin it; the zero value
	// disables the boot abandonment (only the age gate then applies).
	sandboxBootTime time.Time

	// pathSync is the path-sync backend, set once at boot by main (wirePathSync);
	// nil means path sync is unavailable on this daemon and the SyncPath/SyncRepo
	// RPCs answer Unavailable. It is a plain accessor target: the authorization
	// lives entirely in pathSyncer.resolve, never here.
	pathSync *pathSyncer

	// skillStore is the database-backed skills tier. nil when the daemon has
	// no store, in which case children get only their on-disk tiers.
	skillStore skills.Store

	// users is the identity store backing the user RPCs. Nil when RAFIKI_DB is
	// unset — every user verb then returns errNoUserStore rather than
	// pretending an empty user table.
	users users.Store

	// providers is the loaded provider registry, shared across every child
	// spawn. Nil means providers.Default() — which is what a daemon without a
	// providers.toml file (the historical case) uses.
	providers *providers.Set

	// wsLabels holds workspace IDs and executor IDs provisioned for children
	// whose spawn is in flight. Keyed by childID; set by agentRunner before
	// Spawn builds the store record, consumed by Spawn for label insertion
	// and by handleChildExit for release.
	wsLabels   map[string]workspaceLabels
	wsLabelsMu sync.Mutex

	// binderForOverride, when non-nil, replaces the spawn path's executor binder
	// (agentRuntimeOptionsFor). It exists for tests that script a home bind's
	// refusal or its failure cause through a fake binder: those are decisions
	// the spawn path makes, and a test can drive them without standing up an
	// executor that provisions. Nil in production; nothing else reads it.
	binderForOverride func(protocol.SpawnRequest, executorOwner) executorBinder

	// sessionExecMu guards sessionExecs, keyed by an opaque session key:
	// Connect's ExecutorSession stream uses its own per-call context, which is
	// unique already and needs no separate lookup table.
	sessionExecMu sync.Mutex
	sessionExecs  map[any]sessionExecutor

	// sessionExecWg tracks each session's ctx.Done() watcher goroutine so it
	// is provably gone, not just unreferenced, after its context ends.
	sessionExecWg sync.WaitGroup

	// darajaReg holds the in-memory credential registry, recorded by WireDaraja
	// so Close and Kill can revoke credentials before the row vanishes.
	darajaReg *darajapool.Registry
	// darajaPool and darajaDialAddr let claudeRunner (agent_runtime.go) launch
	// a daraja and drive it the same way the DarajaLaunch RPC handler does,
	// from inside Controller.Spawn/Resume rather than over a Connect call.
	darajaPool     *darajapool.Pool
	darajaDialAddr string
	// darajaLost holds the children whose daraja never reconnected within the
	// Runner's grace window (Pool.OnLost). handleChildExit takes the entry and
	// relaunches the child, so a host that vanished mid-session heals once its
	// executor is back instead of leaving the child exited.
	darajaLost           sync.Map
	darajaNoticeBindings sync.Map // childID -> darajaNoticeBinding (in-process only)

	// lastRecentSource records which branch GetRecent took ("db", "live",
	// "exited"). Test seam: the branches are otherwise indistinguishable when
	// every source is empty, which is exactly the failure this guards against.
	// Atomic because GetRecent runs concurrently per control connection; reset
	// at entry so a not-found call cannot report the previous call's branch.
	lastRecentSource atomic.Value
}

type workspaceLabels struct {
	workspaceID   string
	executorID    string
	mode          string // "ephemeral" or "pinned"
	executorState string // "unbound" until the first successful NoteBinding
	// homeExecutorID is the child's resolved HOME executor, stashed by
	// noteHomeExecutor before the child's record exists. Spawn merges it into
	// rafiki/home-executor, which is what a later resume reproduces exactly.
	homeExecutorID string
	// pgid is set only by claudeRunner's stashDarajaBinding — the daraja
	// process group's pid from the Launch result, recorded as
	// rafiki/daraja-pgid. Zero for every fundi tool-binding use of this
	// struct.
	pgid         int32
	darajaIntent *childstore.ChildRecord
}

// NewController constructs a Controller. Call loadOrphans() after construction
// to pre-populate the store from persisted state.
//
// dumper may be nil; when nil, no log dumps are written on child exit.
// pool is the shared database pool for in-process agent children (nil means
// in-memory conversations); baseCtx is the daemon's own context, threaded into
// every in-process child so cancelling it stops them all at once. Both are
// owned by main.go — this constructor only stores them.
// SetProxy records the address of the daemon's own proxy face, which pi and
// claude children are pointed at. Called once at startup, before the socket
// accepts anything, so no child can observe it unset.
func (c *Controller) SetProxy(url, token string) {
	c.proxyURL, c.proxyToken = url, token
}

// SetCatalog records the daemon's shared model catalog, consulted by
// ContextWindow and by the insights backend (pricing). Called once at startup,
// before the socket accepts anything — mirrors SetProxy. A nil cat is legal
// (main.go passes one through regardless of whether the proxy face itself
// started) and just means every ContextWindow call returns ok=false and every
// cost reads as unpriced.
func (c *Controller) SetCatalog(cat *routing.ModelCatalog) {
	c.catalog = cat
	if cat != nil {
		// Re-create the insights backend with a pricer wrapped from the catalog.
		// The initial backend in NewController is pricer-less because the catalog
		// is not yet available; by the time SetCatalog returns the socket is not
		// yet listening, so no concurrent read can observe the intermediate state.
		c.insights = local.New(local.Options{Pool: c.pool, Pricer: catalogPricer(cat, c.providers)})
		// The COSTER gets the same pricer, for the same reason. NewController
		// built it as a bare insights.New(pool), and CostsByConversation
		// short-circuits to NO rows while unpriced (pkg/insights/subtree.go) —
		// so every child seeded a non-nil zero, the cockpit adopted it, and an
		// attached session showed no cost for anything predating the client's
		// own turn_end stream, even though every turn was captured. Priced here
		// rather than in NewController because the catalog does not exist yet.
		if c.pool != nil {
			c.coster = c.newCoster()
		}
	}
}

// catalogPricer wraps a model catalog's Pricing lookup with the provider
// registry's catalog-id candidates (providers.Set.CatalogIDs), so a turn
// recorded under a provider-LOCAL model id is priced at its catalog entry.
//
// A stored model id does not name its provider: conversation_turn.model holds
// the provider-local id (pkg/llm's prepareSend rewrites the request's model
// before capture), so an openai-responses provider's "gpt-6.1-sol" is stored
// bare while the catalog indexes "openai/gpt-6.1-sol". Pricing that row by its
// raw id MISSES, and a missed row is indistinguishable from a free one. Every
// spend consumer built on this pricer then reports 0 for a turn that cost real
// money (`rafiki stats spend`, CostsByConversation, which feeds the daemon's
// subtree and budgetHalted input, and the cockpit's per-child cost), so a
// maxCost budget can never stop a ChatGPT-billed child.
//
// Candidates are tried in CatalogIDs' order: the raw id FIRST, then whatever
// each configured provider KIND rewrites it to. Every catalog-shaped kind maps
// to the identity, so an existing kind's price is unchanged bit for bit, and a
// conversation that failed over BETWEEN kinds still bills each turn at its own
// model's rate rather than at whatever the newest kind's id shape implies.
// A nil catalog leaves the pricer nil (as before); a nil set leaves the raw
// lookup alone.
func catalogPricer(cat *routing.ModelCatalog, set *providers.Set) insights.Pricer {
	if cat == nil {
		return nil
	}
	raw := cat.Pricing
	if set == nil {
		return raw
	}
	return func(model string) (routing.ModelPricing, bool) {
		for _, id := range set.CatalogIDs(model) {
			if mp, ok := raw(id); ok {
				return mp, true
			}
		}
		return routing.ModelPricing{}, false
	}
}

// SetRoutePolicy records the daemon's routing-policy view, resolved per request
// by RoutingFor on the proxy face and by every in-process child's live routing
// source. Called once at startup, before the socket accepts anything — mirrors
// SetCatalog. A nil policy is refused and leaves the field nil (the same rule
// connectapi's Set*Manager setters enforce): an absent policy must stay
// "absent", degrading resolution to the child's declared spec only, never a
// nil-panicking *routepolicy.Policy.
func (c *Controller) SetRoutePolicy(p *routepolicy.Policy) {
	if p == nil {
		return
	}
	c.routePolicy = p
}

// SetBatcher records the daemon's parked-call batcher, consulted by
// agentRuntimeOptionsFor (ro.Batcher) so every in-process child's llm.Client can
// park :batch first calls. Called once at startup, before the socket accepts
// anything — mirrors SetCatalog. Passing nil (the no-batcher case) leaves the
// controller with none, which is fine; passing a nil *batch.Batcher is REFUSED
// and leaves the field nil, never stored: a typed-nil pointer assigned to the
// llm.Batcher interface field downstream would be a NON-nil interface value,
// so pkg/llm would believe a batcher exists and nil-panic on the first :batch
// send. Same rule as connectapi's Set*Manager setters — the interface widening
// must happen only over a value that is actually usable.
func (c *Controller) SetBatcher(b *batch.Batcher) {
	if b == nil {
		return
	}
	c.batcher = b
}

// SetProviderGuard records the daemon's provider cache guard, consulted by
// agentRuntimeOptionsFor (ro.ProviderGuard). Called once at startup, before the
// socket accepts anything — mirrors SetCatalog.
func (c *Controller) SetProviderGuard(g *routing.ProviderGuard) {
	c.providerGuard = g
}

// SetLineageSource records the daemon's lineage source: the child store's view
// of a child's full line, closed descendants included. Consulted by
// subtreeSelector and subtreeSpend (limits.go) so subtree spend and a child
// credential's conversation scope keep covering a child that has been closed.
// Wired once at startup, before the socket accepts anything.
//
// A nil interface is REFUSED and leaves the field nil — the same discipline
// SetRoutePolicy, SetBatcher and connectapi's Set*Manager setters apply. An
// absent source must stay absent, never be stored as a non-nil interface over a
// nil pointer that nil-panics on the first Lineage call; a read with no source
// is an error (there is no live-set fallback), so the daemon fails closed rather
// than pricing a subtree it cannot see.
func (c *Controller) SetLineageSource(src childstore.LineageSource) {
	if src == nil {
		return
	}
	c.lineage = src
}

// SetPathSyncer installs the path-sync backend, wired once at boot by main
// through wirePathSync. A nil pointer is REFUSED: the field is left untouched
// (so an already-installed syncer survives a stray nil) and a warning is
// logged — the same discipline SetLineageSource and connectapi's Set*Manager
// setters apply. Storing nil is what would make an unwired daemon claim a
// non-nil syncer and nil-panic on the first SyncPath call.
func (c *Controller) SetPathSyncer(p *pathSyncer) {
	if p == nil {
		slog.Warn("SetPathSyncer refused a nil syncer; path sync stays unavailable")
		return
	}
	c.pathSync = p
}

// syncer returns the path-sync backend, nil until SetPathSyncer installs one.
// It is a plain accessor for the per-child tool adapters: it grants no
// authority, because every endpoint a caller names is still resolved (and
// authorized) through pathSyncer.resolve.
func (c *Controller) syncer() *pathSyncer {
	return c.pathSync
}

// wireLineageSource gives ctrl the child store's lineage view when the store
// can provide one. It is the production wiring path, extracted from
// NewController so TestControllerSatisfiesConnectSeams can pin it with a stub:
// the Controller's children field is typed as the narrower ChildStore, which
// does NOT include Lineage, so a store that lost its Lineage method would
// still satisfy that field and leave subtree spend and child scope with no
// lineage source — which is an error at every read, not a degraded answer. The
// assertion is explicit at the wiring site for exactly that reason.
func wireLineageSource(ctrl *Controller, store childstore.ChildStore) {
	if src, ok := store.(childstore.LineageSource); ok {
		ctrl.SetLineageSource(src)
	}
}

func NewController(st *childstore.Store, stateDir, logsDir, socketPath string, dumper *persist.LogDumper, pool *pgxpool.Pool, rawTrace *rawtrace.RawTraceStore, rawTraceAll bool, baseCtx context.Context, execStore executors.Store, userStore users.Store, skillStore skills.Store, prov *providers.Set) *Controller {
	// The heartbeat is a deadline on the scheduler, not a periodic sweep: the
	// first check-in of a spell lands at exactly this interval after the spell
	// started. See defaultHeartbeatInterval.
	hb := defaultHeartbeatInterval
	if h := paths.Get(paths.HeartbeatInterval); h != "" {
		if d, err := time.ParseDuration(h); err == nil && d >= 0 {
			hb = d
		}
	}
	clk := clock.RealClock()
	events := eventLogStore(pool)
	sweeper, _ := events.(eventSweeper)
	c := &Controller{
		st:                st,
		cm:                newChildManager(),
		clk:               clk,
		sched:             sched.New(clk, schedAbandonAfter),
		dumper:            dumper,
		startedAt:         time.Now(),
		socketPath:        socketPath,
		logsDir:           logsDir,
		stateDir:          stateDir,
		heartbeatInterval: hb,
		pool:              pool,
		rawTrace:          rawTrace,
		rawTraceAll:       rawTraceAll,
		insights:          local.New(local.Options{Pool: pool}),
		baseCtx:           baseCtx,
		tasks:             taskStore(pool),
		evbuf:             newEventBuffer(),
		execStore:         execStore,
		users:             userStore,
		skillStore:        skillStore,
		providers:         prov,
		heldLeases:        make(map[string]store.Lease),
		claimRetryDelay:   claimRetryDelay,
		claimRetryWindow:  claimRetryWindow,
		native:            nativebus.New(),
		evlog:             events,
		eventSweeper:      sweeper,
		inboxBatch:        inboxBatchConfig(),
		sentFrames:        make(map[string]sentFrame),
		secrets: secretsState{
			resolved:  make(map[secretResolveKey]map[string][]byte),
			scrubbers: make(map[string]secretScrubEntry),
			scrubGen:  make(map[string]uint64),
		},
		rateWatch: rateLimitWatch{
			m:          make(map[string]*rateLimitState),
			buffer:     rateLimitResumeBuffer,
			minBackoff: rateLimitMinBackoff,
			maxBackoff: rateLimitMaxBackoff,
		},

		disableMemoryAutoload: memoryAutoloadDisabledAtStartup(),
		questionWatch:         newQuestionHub(),
	}
	// After the literal: the queue's Validate and Deliver are methods on c.
	c.inbox = c.newInboxQueue(inboxStore(pool))
	c.overhead = newOverheadObserver(c)
	// Pool-gated like taskStore: a nil pool must leave captureStore nil, not a
	// store over a nil pool, because HandleSubagentObservation's nil check is
	// the only thing between a supervisor hook and a panic.
	if pool != nil {
		c.captureStore = capture.NewCaptureStore(pool)
		c.clearMarker = c.captureStore
	}
	c.bound = make(map[string]*boundExecutor)

	// The display-state refresh worker: one goroutine, fed by a coalescing
	// enqueue set and a buffered wake. It rides a context derived from baseCtx
	// so a daemon teardown stops it, and Stop cancels it explicitly and waits
	// through sweeperWg — see display_state_service.go.
	c.displayPending = make(map[string]struct{})
	c.displayWake = make(chan struct{}, 1)
	c.displayLast = make(map[string]displayValue)
	c.displayDrain = make(chan chan struct{})
	c.displayDone = make(chan struct{})
	displayParent := baseCtx
	if displayParent == nil {
		displayParent = context.Background()
	}
	displayCtx, displayCancel := context.WithCancel(displayParent)
	c.displayCancel = displayCancel
	c.sweeperWg.Add(1)
	go func() {
		defer c.sweeperWg.Done()
		c.displayStateWorker(displayCtx)
	}()

	// The daemon id is resolved here, in the constructor, so that every
	// Controller — main's and a test's — has an identity before any child or
	// goroutine exists. An EMPTY id is not neutral: ownsChildRow treats it as
	// "every row is mine", so a Controller patched after construction, or one
	// built without an id, would destroy another daemon's durable state.
	// main reads the same value early only to stamp the tracing resource.
	if id, _, err := paths.DaemonID(); err != nil {
		// Not fatal: a daemon with no writable data dir and no env var can
		// still run, it just cannot hold a lease, so it will not auto-resume
		// anything. Failing to start would be worse.
		slog.Warn("no daemon id; conversation leases disabled", "error", err)
	} else {
		c.daemonID = id
	}

	if tok, ok := paths.PIDNamespaceToken(); ok {
		c.nsToken = tok
	} else {
		slog.Info("pid namespace token unavailable; orphan pids will not be signalled")
	}

	// Wire the coster only when there is a database: without one every
	// budgeted spawn fails closed (which is what checkBudget does when
	// coster is nil), while unbudgeted ones are unaffected. PRICER-LESS here
	// on purpose — the catalog does not exist yet; SetCatalog rebuilds it
	// with the catalog's Pricing so ListChildren can fill CostUSD.
	if pool != nil {
		c.coster = insights.New(pool)
		childStore := childstoredb.New(pool)
		c.children = childStore
		c.setWriter = childStore
		c.settingsWriter = childStore
		// The same store also resolves an ancestor's full lineage (closed
		// descendants included); wire it so subtree spend and child conversation
		// scope keep covering closed children.
		wireLineageSource(c, childStore)
		// The same store answers a fork's source row and parent chain; without
		// it every fork would refuse as "not visible".
		wireForkSource(c, childStore)
		c.leases = store.NewLeases(pool)
		// The review verbs' read surface. Pricer-less like coster's initial
		// value: RecentAnalyses reads cost off the stored analysis row, it
		// does not re-price anything, so the catalog's pricer is irrelevant
		// here and this needs no SetCatalog rebuild.
		c.reviewInsights = insights.New(pool)
		c.lister = convlist.New(pool, func() convlist.Usage {
			if c.coster == nil {
				return nil
			}
			return c.coster
		})
		// The question record store. Its inbox half inserts the asker's
		// notification on the SAME transaction that writes the question, which
		// is what makes "the record and the delivery commit together" true; the
		// daemon id is the fence that denies a row for a child another daemon
		// owns. A daemon with no pool keeps this nil, and the question verbs
		// answer Unavailable.
		c.questionStore = questionsdb.New(pool, inboxdb.New(pool), c.daemonID)
	}
	return c
}

// setConvStore attaches the daemon's one conversation store: the cache this
// Controller's capture store writes through, and the store every in-process
// child's llm.Client opens conversations through (agentRuntimeOptionsFor).
//
// It must move clearMarker with captureStore — both point at the same capture
// store, and a /clear marker written through a stale one would land in a cache
// no reader consults. A nil cs (a fixture with no daemon store) leaves both
// alone: there is nothing to share.
func (c *Controller) setConvStore(cs *conv.Store) {
	c.convs = cs
	if cs == nil || c.captureStore == nil {
		return
	}
	c.captureStore = c.captureStore.WithConv(cs)
	c.clearMarker = c.captureStore
}

// taskStore returns a task ledger or nil when there is no database.
func taskStore(pool *pgxpool.Pool) tasks.Store {
	if pool == nil {
		return nil
	}
	return tasksdb.NewPostgresStore(pool)
}

// eventLogStore returns a durable event log store.
func eventLogStore(pool *pgxpool.Pool) eventlog.Store {
	if pool == nil {
		return eventlog.NewMemory()
	}
	return eventlogdb.New(pool)
}

// Stop waits for background goroutines to exit: the lease-renewal and sandbox
// sweeper loops (sweeperWg), recall indexer (recallWg), and memory watch worker
// (watchWg). The caller is
// responsible for cancelling the context passed to startLeaseRenewal,
// startSandboxSweeper and startRecall before calling Stop. The two periodic
// reconciliations (startPeriodicSweeps) are scheduler jobs, not goroutines:
// sched.Stop below drains them, and cancelling their context stops them at
// their next fire.
func (c *Controller) Stop() {
	// Close the scheduler to new registration FIRST: a heartbeat or schedule
	// callback that fires during the drain must not arm a successor. Then
	// drain — a callback already running is bounded by schedAbandonAfter.
	c.sched.Stop()
	// Flush any queued operator-state publish, then stop the display worker.
	// It rides sweeperWg, so the Wait below proves it gone. Order matters:
	// drain while the worker is still alive, then cancel.
	if c.displayCancel != nil {
		c.drainDisplayRefresh()
		c.displayCancel()
	}
	c.sweeperWg.Wait()
	c.recallWg.Wait()
	c.watchWg.Wait()
}

// ─── Control-plane queries and lifecycle ─────────────────────────────────────

// publishEvent is the ONE path by which a native event reaches anybody.
//
// Durable events are appended to the log first and the assigned ordinal is
// stamped onto the copy that goes to subscribers, because a subscriber builds
// its cursor from what it received: an event delivered without its ordinal is
// unresumable, which defeats the entire tier.
//
// Every c.native.Publish call site goes through here. A rule enforced at N
// call sites is a rule the N+1th will break.
func (c *Controller) publishEvent(childID string, ev *rafikiv1.Event) {
	c.publishEventWithRef(childID, ev, eventlog.MessageRef{})
}

// publishEventWithRef accepts an optional candidate from the committed-message
// publishers. Only replayable messages use it; live subscribers get the full event.
func (c *Controller) publishEventWithRef(childID string, ev *rafikiv1.Event, ref eventlog.MessageRef) {
	c.publishEventWithSource(childID, ev, ref, nil)
}

// claudeSession, when present, is the stdout session at enqueue, not the
// active session at publication. It scopes only the warning side effect.
func (c *Controller) publishEventWithSource(childID string, ev *rafikiv1.Event, ref eventlog.MessageRef, claudeSession *string) {
	// The turn this event belongs to, captured before the span builder sees it:
	// the event that ends a turn closes the span, and its own log append is
	// still part of that turn.
	turnSC := c.trace.TurnSpanContext(childID)
	// Remember tool-call times from the one publication path: a captured
	// conversation row is written when the next API call completes, long
	// after these live events, and the row carries the times it finds here.
	c.noteToolTimes(childID, ev)
	// Spans are built from the same single path every consumer reads.
	c.observeEvent(childID, ev)
	promptSize, window := c.contextWarningSample(childID, ev)
	// ONE publisher per child across BOTH the append and the publish. Ordinals
	// are allocated by the log (the unique (child_id, ordinal) arbitrates
	// concurrent appends); without this the publish that follows is not ordered,
	// and a late publish of a lower ordinal is silently dropped by every
	// cursor-based consumer as an already-delivered duplicate.
	// See publishLocks.
	unlock := c.publishLocks.lock(childID)
	defer func() {
		unlock()
		// Observation runs after the publish lock is released: it returns
		// immediately and measures on its own goroutine, so a slow database
		// never holds a child's publication stream.
		if ev.GetTurnEnd() != nil {
			c.overhead.observe(childID)
			c.checkClaudeRelaunch(childID)
		}
	}()
	if ev.GetCompactionBoundary() != nil {
		// The runtime already changed roots. Drop local advice even if the
		// event append or the daemon-fenced dedup update cannot be written.
		c.resetContextNotices(childID)
	}
	if status := ev.GetAgentStatus(); status != nil {
		status.State = string(c.publishedChildStatus(childID, protocol.Status(status.State)))
	}
	if eventlog.TierOf(ev) == eventlog.TierDurable && c.evlog != nil {
		spanCtx, endSpan := c.trace.EventAppend(childID, turnSC, eventlog.TypeName(ev))
		ctx, cancel := context.WithTimeout(spanCtx, 5*time.Second)
		var ord int32
		var err error
		if c.canReferenceEvent(childID, ev, ref) {
			ord, err = c.evlog.AppendRef(ctx, childID, eventlog.TypeName(ev), ev.Ts.AsTime(), ref)
		} else {
			ord, err = c.evlog.Append(ctx, childID, ev)
		}
		cancel()
		endSpan(ord, err)
		if err != nil {
			// Best-effort: a log write must never stop a turn. A rejected
			// insert consumes no ordinal; an unrecorded event cannot replay.
			//
			// The ordinal is CLEARED rather than left as it came. A capture-built
			// event carries its CONVERSATION ordinal (eventconv.EventsFromNodes),
			// a small number every consumer has long passed: left in place the
			// event is dropped as a duplicate by delivery.live and by the
			// cockpit's session, and the message it carries vanishes with no
			// error anywhere. Ordinal-less, it is delivered and applied.
			ev.Ordinal = nil
			warnDBFailure("event log append", err, "childId", childID, "type", eventlog.TypeName(ev))
		} else {
			ev.Ordinal = &ord
			c.contextWarningAfterAppend(childID, ev, promptSize, window, claudeSession)
		}
	}
	if c.native != nil {
		c.native.Publish(childID, ev)
	}
}

// childHooks builds the per-child callbacks every SpawnSpec carries.
//
// All three are installed for EVERY kind, deliberately. NativeSink used to be
// set only inside `if runner != nil`, which is fundi-only (agentRunner returns
// a nil Runner for every other kind), so the claude translator in pkg/child
// was unreachable and attaching to a claude child showed an empty pane. A
// child whose provider has no native translation simply produces no events;
// there is nothing to gate.
//
// OnMeta persists the sniffed session id immediately. The store's own sync runs
// in monitorChild off BUS frames, and claude's system/init produces none, so
// without this the id reaches the database only on the first bus frame of the
// first turn — and resume reads that column.
//
// OnSubagent attributes a native subagent to the Task call that spawned it.
// Unlike the other two it runs on its own goroutine (see SpawnSpec.OnSubagent).
func (c *Controller) childHooks(childID string) (func(*rafikiv1.Event), func(child.SnifferMetadata), func(child.SubagentObservation)) {
	sink := func(ev *rafikiv1.Event) {
		if ev.GetChildId() == "" {
			ev.ChildId = childID
		}
		// A logged-out claude consumes what it is sent without answering, so
		// the error carries those messages: the input pane was cleared when
		// they were sent and this is the only copy left on screen.
		if e := ev.GetError(); e != nil && e.GetCode() == child.ClaudeNotLoggedInCode {
			e.Message = withHeldMessages(e.GetMessage(), c.claudeDeliveries.heldTexts(childID))
		}
		c.publishEvent(childID, ev)
	}
	onMeta := func(md child.SnifferMetadata) {
		if md.SessionID == "" || c.managedClaudeCutActive(childID) {
			return
		}
		// The `changed` guard is load-bearing, not an optimisation. This runs on
		// the child's readStdout goroutine and writeRecord is a database upsert
		// with a 5s timeout, so an unguarded write would stall stdout once per
		// TURN: claudeProvider.Parse reports metadata on every `result` frame,
		// not only on `system/init`. Guarded, it writes once per child.
		changed := false
		held := ""
		if err := c.st.Update(childID, func(s *childstore.Session) {
			held = s.SessionID
			if s.SessionID != md.SessionID && (s.Kind != protocol.KindClaude || s.SessionID == "") {
				s.SessionID = md.SessionID
				changed = true
			}
		}); err != nil {
			return
		}
		if c.refuseClaudeSessionIDChange(childID, held, md.SessionID) {
			return
		}
		if !changed {
			return
		}
		if err := c.writeRecord(childID); err != nil {
			slog.Warn("write state record (after session sniff)", "childId", childID, "error", err)
		}
	}
	return sink, onMeta, func(obs child.SubagentObservation) {
		// Before the capture bookkeeping: the observer only needs the ids, and
		// a slow capture write must not delay the mapping a later span needs.
		c.trace.ObserveSubagent(childID, obs.MessageID, obs.ParentToolUseID)
		c.HandleSubagentObservation(childID, obs)
	}
}

// installChildHooks fills in every per-child callback a SpawnSpec carries,
// including the ones only one kind gets, and returns the acknowledgement
// GENERATION it minted for a claude launch (0 for any other kind).
//
// Every claude LAUNCH path — a fresh spawn, a manual resume, a crash-recovery
// resume, a respawn after an abort, and a daraja-backed run (which is a
// child.Spawn with a Runner, same as any other) — constructs a SpawnSpec and
// calls this, so no path can end up with a hook that only works on the initial
// spawn. The generation is bound into the callback installed below, so an echo
// from a process this daemon has since replaced publishes nothing; the caller
// hands it back to claudeDeliveries.attach once child.Spawn has produced the
// instance, which is what lets the exit path retire THIS launch rather than
// whatever happens to be current then.
func (c *Controller) installChildHooks(spec *child.SpawnSpec, kind string) (claudeGen uint64) {
	spec.NativeSink, spec.OnMeta, spec.OnSubagent = c.childHooks(spec.ChildID)
	if kind == protocol.KindClaude || kind == protocol.KindFundi {
		spec.OnWorkerProgress = c.workerProgress
		spec.ShouldObserveWorkerProgress = c.observesWorkerProgress
	}
	// A script child's raw output is published as coalesced durable ScriptOutput
	// events (script_output.go). Every other kind leaves the hook nil — its
	// output keeps the old paths and nothing else changes.
	if kind == protocol.KindScript {
		spec.OnScriptOutput = c.scriptOutputHook(spec.ChildID)
	}
	if kind == protocol.KindClaude {
		childID := spec.ChildID
		spec.NativeTurnEndSink = func(ev *rafikiv1.Event, sessionID string) {
			c.publishEventWithSource(childID, ev, eventlog.MessageRef{}, &sessionID)
		}
		// beginLaunch retires the previous launch's outstanding deliveries
		// before the new process exists, so the callback below and the entries
		// a delivery registers can only ever agree on one generation.
		claudeGen = c.claudeDeliveries.beginLaunch(spec.ChildID)
		// Task lifecycle frames hold a tool relaunch while a Task subagent or
		// a background Bash command runs; the set starts empty for each launch
		// generation.
		c.claudeTasks.begin(spec.ChildID, claudeGen)
		c.cancelClaudeTaskEndFallback(spec.ChildID)
		spec.OnTask = c.claudeTaskHook(spec.ChildID, claudeGen)
		original := spec.OnMeta
		spec.OnMeta = func(md child.SnifferMetadata) {
			if !c.noteFencedClaudeClear(spec.ChildID, claudeGen, md) {
				original(md)
			}
		}
		spec.OnUserReplay = c.claudeReplayHook(spec.ChildID, claudeGen)
		spec.OnAssistantMessage = c.claudeAssistantHook(spec.ChildID, claudeGen)
	}
	return claudeGen
}

func (c *Controller) List(filter protocol.ListFilter) []childstore.Snapshot {
	snaps := c.st.List()
	if filter.Status == "" && filter.Name == "" && filter.NameContains == "" &&
		filter.CwdContains == "" && filter.Since.IsZero() &&
		len(filter.Labels) == 0 && len(filter.HasLabel) == 0 {
		return snaps
	}
	out := snaps[:0]
	for _, s := range snaps {
		if filter.Status != "" && string(c.publishedChildStatus(s.ChildID, s.Status)) != filter.Status {
			continue
		}
		if filter.Name != "" && s.Name != filter.Name {
			continue
		}
		if filter.NameContains != "" && !strings.Contains(s.Name, filter.NameContains) {
			continue
		}
		if filter.CwdContains != "" && !strings.Contains(s.Cwd, filter.CwdContains) {
			continue
		}
		if !filter.Since.IsZero() && s.StartedAt.Before(filter.Since) {
			continue
		}
		if !matchesLabelFilter(s.Labels, filter.Labels, filter.HasLabel) {
			continue
		}
		out = append(out, s)
	}
	return out
}

func (c *Controller) Get(childID string) (childstore.Snapshot, bool) {
	return c.st.Get(childID)
}

// OwnerUserIDForChild implements server.ChildOwnerLookup: it lets the proxy
// face attribute a child-secret-authenticated request to the user whose
// SUBTREE the child belongs to. Every child is stamped at spawn with its
// subtree's owner — a user credential's spawn carries the id, and the
// controller spawner hands its own row's id down (agent_spawner.go) — so the
// common case resolves on the child's own row. The parent-chain walk exists
// for rows written before that inheritance landed: resume preserves the
// stored row without backfilling it, so a child spawned by an agent under an
// older daemon keeps an empty id for its whole life. Only a lineage with NO
// owner anywhere — the anonymous local-unix-socket spawn shape — refuses,
// falling back to the anonymous identity as before. The walk is in-memory
// childstore hops, never a database round trip: it runs per request on the
// attribution face.
func (c *Controller) OwnerUserIDForChild(childID string) (string, bool) {
	cur := childID
	// The bound is a cycle guard, not a depth limit: ParentOf links only point
	// at earlier children, so the chain terminates. hopsTo bounds the same
	// walk the same way.
	for hops := 0; hops < 64; hops++ {
		snap, ok := c.st.Get(cur)
		if !ok {
			return "", false
		}
		if snap.OwnerUserID != "" {
			return snap.OwnerUserID, true
		}
		parent, ok := c.st.ParentOf(cur)
		if !ok || parent == "" {
			return "", false
		}
		cur = parent
	}
	return "", false
}

// mintMCPToken returns the per-child MCP secret for childID, minting one on
// the first call for that child and REUSING it on every later call. Resume and
// RespawnChild rebuild the spawn environment through the same proxyChildEnv /
// darajaClaudeParams path a fresh spawn takes, and the design requires resume
// to reuse the stored secret rather than mint a fresh one — a second secret
// would orphan the credential the still-running child holds and break its next
// MCP connection. The secret is 32 crypto/rand bytes, hex encoded; it is never
// logged and never reaches argv (it travels to the child by environment only).
//
// The maps are lazily initialized here rather than in NewController because a
// hand-built Controller (the proxyenv tests' zero-value literal) also mints.
func (c *Controller) mintMCPToken(childID string) string {
	c.mcpTokensMu.RLock()
	if tok, ok := c.mcpTokensByChild[childID]; ok && tok != "" {
		c.mcpTokensMu.RUnlock()
		return tok
	}
	c.mcpTokensMu.RUnlock()

	secret := make([]byte, 32)
	if _, err := rand.Read(secret); err != nil {
		// A per-child credential that cannot be random must not ship: better
		// a loud spawn failure than a predictable MCP credential.
		panic(fmt.Sprintf("mintMCPToken: crypto/rand failed: %v", err))
	}
	tok := hex.EncodeToString(secret)

	c.mcpTokensMu.Lock()
	defer c.mcpTokensMu.Unlock()
	if c.mcpTokens == nil {
		c.mcpTokens = make(map[string]string)
	}
	if c.mcpTokensByChild == nil {
		c.mcpTokensByChild = make(map[string]string)
	}
	c.mcpTokens[tok] = childID
	c.mcpTokensByChild[childID] = tok
	return tok
}

// mcpTokenSweepThreshold is how much the credential map grows past its last
// sweep before the next one runs. Sweeping is O(map size) store lookups on
// the spawn path, so it must not fire per mint — the offset after each sweep
// keeps the cost amortized over that many new mints and bounds the map at
// roughly live-children + one threshold.
const mcpTokenSweepThreshold = 256

// sweepMCPTokensIfDue drops credential entries whose child no longer exists
// or has exited, both of which ChildForMCPToken already refuses — the sweep
// is memory hygiene, not a correctness fix. Triggered lazily from
// mintMCPToken: the daemon spawns a child, and if the map has grown one
// threshold past the last sweep it pays one bounded scan. A controller with
// no store (the hand-built zero-value fixtures that mint) never sweeps.
func (c *Controller) sweepMCPTokensIfDue() {
	if c.st == nil {
		return
	}
	c.mcpTokensMu.RLock()
	at := c.mcpSweepAt
	if at == 0 {
		at = mcpTokenSweepThreshold
	}
	n := len(c.mcpTokensByChild)
	var children []string
	if n >= at {
		children = make([]string, 0, n)
		for id := range c.mcpTokensByChild {
			children = append(children, id)
		}
	}
	c.mcpTokensMu.RUnlock()
	if children == nil {
		return
	}

	for _, id := range children {
		// forgetMCPToken takes the write lock itself, so the candidate list is
		// snapshotted first and the lock is released — see the mint call site.
		if snap, ok := c.st.Get(id); !ok || snap.Status == protocol.StatusExited {
			c.forgetMCPToken(id)
		}
	}

	c.mcpTokensMu.Lock()
	c.mcpSweepAt = len(c.mcpTokensByChild) + mcpTokenSweepThreshold
	c.mcpTokensMu.Unlock()
}

// ChildForMCPToken implements server.ChildTokenLookup: it resolves a per-child
// MCP secret to the child that holds it and that child's owner — the row's
// own id, or the nearest ancestor's when the row predates spawn-time
// inheritance (see OwnerUserIDForChild). ok is false for an unknown secret, a
// child that has exited, or a lineage with no recorded owner (the
// anonymous-spawn case OwnerUserIDForChild also refuses).
func (c *Controller) ChildForMCPToken(token string) (childID, ownerUserID string, ok bool) {
	c.mcpTokensMu.RLock()
	childID, known := c.mcpTokens[token]
	c.mcpTokensMu.RUnlock()
	if !known || childID == "" {
		return "", "", false
	}
	// forgetMCPToken runs in handleChildExit beside MarkExited, so a dead
	// child's mapping is normally already gone; the status check covers the
	// ordering window an exit record and the forget can land in either order
	// around.
	if snap, exists := c.st.Get(childID); !exists || snap.Status == protocol.StatusExited {
		return "", "", false
	}
	owner, owned := c.OwnerUserIDForChild(childID)
	if !owned {
		return "", "", false
	}
	return childID, owner, true
}

// ChildTokenProof implements server.ChildTokenProofLookup: it resolves a
// per-child secret to the child that holds it and that child's stored owner
// (the row's own OwnerUserID), for the proxy's X-Rafiki-Child-Token proof.
// Unlike ChildForMCPToken an ownerless child still resolves, with an empty
// owner (central key only), and an ancestor's attribution is never borrowed.
// The lookup is in-memory, so it never reports an outage.
func (c *Controller) ChildTokenProof(token string) (childID, ownerUserID string, ok bool, err error) {
	c.mcpTokensMu.RLock()
	childID, known := c.mcpTokens[token]
	c.mcpTokensMu.RUnlock()
	if !known || childID == "" {
		return "", "", false, nil
	}
	if c.st == nil {
		return "", "", false, nil
	}
	snap, exists := c.st.Get(childID)
	if !exists || snap.Status == protocol.StatusExited {
		return "", "", false, nil
	}
	return childID, snap.OwnerUserID, true, nil
}

// forgetMCPToken drops childID's per-child MCP secret, called from
// handleChildExit — already the one place an exit is recorded — so a dead
// child's secret stops resolving. Both indexes go together: keeping the
// child->secret half would make the next mint for a respawned child return a
// credential whose secret->child half no longer exists, i.e. one that can
// never authenticate.
//
// The child's live MCP sessions end here too: the secret only gates new
// requests, and an initialized session otherwise outlives a client that died
// without disconnecting.
func (c *Controller) forgetMCPToken(childID string) {
	c.mcpTokensMu.Lock()
	if tok, ok := c.mcpTokensByChild[childID]; ok {
		delete(c.mcpTokensByChild, childID)
		delete(c.mcpTokens, tok)
	}
	c.mcpTokensMu.Unlock()
	c.forgetMCPServers(childID)
	c.closeMCPGateway(childID)
	if closer := c.mcpSessionCloser.Load(); closer != nil {
		(*closer)(childID)
	}
}

// SetMCPSessionCloser installs the function forgetMCPToken calls to close a
// dead child's MCP sessions. Called once from main.go.
func (c *Controller) SetMCPSessionCloser(closeSessions func(childID string)) {
	if closeSessions == nil {
		return
	}
	c.mcpSessionCloser.Store(&closeSessions)
}

// ConversationID satisfies connectapi.ConversationResolver: it maps a child
// id to the conversation UUID that owns its persisted message history.
//
// Delegates to conversationIDForChild, which GetRecent already used, rather
// than keeping a second resolver: this one gated on KindFundi, so Connect
// GetHistory answered NotFound for every claude child while GetRecent served
// the same child's rows happily. A real claude child at least streamed live
// through the event log and merely lost its backfill; a synthetic thread child
// (rafiki/native-subagent) has no event log entries at all, so GetHistory is
// its ONLY source and the cockpit rendered it permanently empty.
func (c *Controller) ConversationID(childID string) (string, bool) {
	snap, ok := c.st.Get(childID)
	if !ok {
		return "", false
	}
	id := c.conversationIDForChild(snap)
	return id, id != ""
}

// recentSource reads the GetRecent branch seam atomically. "" before the
// first call of this Controller.
func (c *Controller) recentSource() string {
	v, _ := c.lastRecentSource.Load().(string)
	return v
}

// recentQuery carries the parameters for GetRecent. It used to be
// pkg/control's RecentQuery — the framed dispatch's request struct — and
// moves here with the dispatch retired, since GetRecent is now reachable
// only through the Connect adapters and this package's own callers.
type recentQuery struct {
	Limit    int
	Since    int64
	Include  []string
	Exclude  []string
	Rendered bool
}

// searchQuery carries the parameters for Search, with the same history as
// recentQuery.
type searchQuery struct {
	Query         string
	Regex         bool
	Limit         int
	Context       int
	SessionFilter protocol.SearchSessionFilter
}

func (c *Controller) GetRecent(childID string, q recentQuery) (protocol.GetRecentResponseData, error) {
	c.lastRecentSource.Store("")
	snap, ok := c.st.Get(childID)
	if !ok {
		return protocol.GetRecentResponseData{}, &connectapi.ControllerError{
			Code:    protocol.ErrChildNotFound,
			Message: "child not found: " + childID,
		}
	}

	ch, alive := c.cm.Get(childID)

	// Select the source event slice based on whether the child's persisted
	// conversation resolves, then on liveness. A resolvable conversation (fundi
	// children, claude children the proxy captured) reads from the database
	// (canonical store); the rest keep the ring-buffer + on-disk-dump path.
	var events []ring.Event
	var total int
	var oldestTS int64

	convID, fromDB := c.dbSourced(snap)
	if fromDB {
		// Fundi children stay in this branch even when the conversation id does
		// not resolve (an exited-before-first-turn child): their contract is
		// db-only, with no disk fallback (TestGetRecentFundiNoDB).
		c.lastRecentSource.Store("db")
		events = c.dbRecent(convID, q)
		total = len(events)
		if len(events) > 0 {
			oldestTS = events[0].Timestamp
		}
	} else if alive {
		c.lastRecentSource.Store("live")
		if q.Rendered && ch.Normalizes() {
			events = ch.RenderRecent(ring.Query{Limit: q.Limit, Since: q.Since})
			total, oldestTS = ch.RenderStats()
		} else {
			r := ch.Ring()
			events = r.Recent(ring.Query{Limit: q.Limit, Since: q.Since})
			total, _, oldestTS = r.Stats()
		}
	} else {
		c.lastRecentSource.Store("exited")
		// Exited: pick the snapshot, falling back to the on-disk dump for
		// orphans reloaded after a restart (in-memory snapshots are lost then).
		var all []ring.Event
		if q.Rendered {
			all = snap.ExitedRenderRing
			if len(all) == 0 {
				all = c.readDiskEvents(childID, "render.jsonl.gz")
			}
		}
		// Fall back to the raw stream UNLESS this is a rendered request for a
		// normalizing (claude) child: claude's raw stdout is NOT renderable, so
		// an empty render-ring must stay empty rather than dumping raw frames
		// into the rendered view (matches the live path). pi's raw ring already
		// IS pi-vocabulary, so pi rendered requests still fall through here.
		if len(all) == 0 && (!q.Rendered || snap.Kind != protocol.KindClaude) {
			all = snap.ExitedRing
			if len(all) == 0 {
				all = c.readDiskEvents(childID, "out.jsonl.gz")
			}
		}
		total = len(all)
		if len(all) > 0 {
			oldestTS = all[0].Timestamp
		}
		if q.Since > 0 {
			i := 0
			// A zero timestamp means "unknown" (render frames sourced from the
			// on-disk render.jsonl.gz carry no timestamp) — keep those rather
			// than dropping the whole disk-sourced rendered backfill.
			for i < len(all) && all[i].Timestamp != 0 && all[i].Timestamp < q.Since {
				i++
			}
			all = all[i:]
		}
		if q.Limit > 0 && len(all) > q.Limit {
			all = all[len(all)-q.Limit:]
		}
		events = all
	}

	out := make([]json.RawMessage, 0, len(events))
	for _, ev := range events {
		if framePassesTypeFilter(ev.Bytes, q.Include, q.Exclude) {
			out = append(out, jsonSafeEvent(ev.Bytes))
		}
	}

	// The response is a single JSONL frame and every reader caps frames at
	// protocol.MaxFrameBytes; keep the newest events that fit half that
	// budget (headroom for the response envelope and other data fields).
	size := 0
	cut := len(out)
	for i := len(out) - 1; i >= 0; i-- {
		if size+len(out[i])+1 > recentResponseBudget {
			break
		}
		size += len(out[i]) + 1
		cut = i
	}
	truncatedBySize := cut > 0
	out = out[cut:]

	return protocol.GetRecentResponseData{
		Events:           out,
		TotalInBuffer:    total,
		OldestTimestamp:  oldestTS,
		TruncatedByLimit: q.Limit > 0 && len(out) == q.Limit,
		TruncatedBySize:  truncatedBySize,
	}, nil
}

// recentResponseBudget bounds the summed event bytes in one GetRecent
// response so the marshaled frame stays well under protocol.MaxFrameBytes.
const recentResponseBudget = protocol.MaxFrameBytes / 2

// jsonSafeEvent returns b unchanged when it is already valid JSON, and as a
// JSON string otherwise. The ring is a JSONL store whose appenders are
// supposed to emit frames — but a script child's stdout is free-form text
// (its provider publishes every line verbatim), so its ring events are bare
// lines, and one non-JSON event among them made json.Marshal drop the ENTIRE
// response's data (okResponse swallows the marshal error) — `rafiki logs` and
// every other GetRecent consumer read an empty payload for a child whose logs
// were sitting right there. Quoting the strays keeps the content verbatim (a
// JSON string escapes it) and makes the response always marshalable.
func jsonSafeEvent(b []byte) json.RawMessage {
	if json.Valid(b) {
		return json.RawMessage(b)
	}
	quoted, err := json.Marshal(string(b))
	if err != nil {
		// Cannot happen for any Go string, but a fallback that is still valid
		// JSON beats reintroducing the silent drop.
		return json.RawMessage(`"<unmarshalable event>"`)
	}
	return json.RawMessage(quoted)
}

// readDiskEvents reads a per-child on-disk dump file (out.jsonl.gz /
// render.jsonl.gz) into ring.Events with zero timestamps. Returns nil when the
// dump is absent or unreadable (best-effort backfill after a restart).
func (c *Controller) readDiskEvents(childID, name string) []ring.Event {
	if c.logsDir == "" {
		return nil
	}
	frames, err := persist.ReadGzLines(filepath.Join(c.logsDir, childID, name))
	if err != nil {
		if !errors.Is(err, fs.ErrNotExist) {
			slog.Debug("readDiskEvents: backfill dump unreadable", "child", childID, "file", name, "error", err)
		}
		return nil
	}
	out := make([]ring.Event, len(frames))
	for i, f := range frames {
		out[i] = ring.Event{Bytes: f}
	}
	return out
}

func (c *Controller) GetStreams(childID string, which string) (protocol.GetStreamsResponseData, error) {
	if _, ok := c.st.Get(childID); !ok {
		return protocol.GetStreamsResponseData{}, &connectapi.ControllerError{
			Code:    protocol.ErrChildNotFound,
			Message: "child not found: " + childID,
		}
	}
	ch, alive := c.cm.Get(childID)
	if !alive {
		return protocol.GetStreamsResponseData{Alive: false}, nil
	}
	res := protocol.GetStreamsResponseData{Alive: true}
	if which == "" || which == "all" || which == "in" {
		res.In = ch.InSnapshot()
	}
	// Live stderr is intentionally omitted: errBuf is an unguarded bytes.Buffer
	// written by the readStderr goroutine, so StderrSnapshot races until Done()
	// is closed. Stderr for a live child is therefore left nil; callers fall
	// back to the on-disk dump, which becomes available after the child exits.
	return res, nil
}

func (c *Controller) Search(q searchQuery) protocol.SearchResponseData {
	start := time.Now()
	limit := q.Limit
	if limit <= 0 {
		limit = 100
	}

	snaps := c.st.List()
	var hits []protocol.SearchHit
	scanned := 0

	for _, snap := range snaps {
		if !matchesSessionFilter(snap, q.SessionFilter) {
			continue
		}
		ch, alive := c.cm.Get(snap.ChildID)
		if !alive {
			continue // exited children have no ring buffer in v1
		}

		events := ch.Ring().Recent(ring.Query{})
		for _, ev := range events {
			scanned++
			idx := strings.Index(string(ev.Bytes), q.Query)
			if idx < 0 {
				continue
			}
			snippet := string(ev.Bytes)
			const maxSnippet = 256
			if len(snippet) > maxSnippet {
				snippet = snippet[:maxSnippet]
			}
			hits = append(hits, protocol.SearchHit{
				ChildID:     snap.ChildID,
				SessionFile: snap.SessionFile,
				SessionID:   snap.SessionID,
				SessionName: snap.Name,
				Timestamp:   time.UnixMilli(ev.Timestamp),
				Snippet:     snippet,
				MatchStart:  idx,
				MatchEnd:    idx + len(q.Query),
			})
			if len(hits) >= limit {
				return protocol.SearchResponseData{
					Hits:      hits,
					TotalHits: len(hits),
					Scanned:   scanned,
					Elapsed:   time.Since(start),
				}
			}
		}
	}
	return protocol.SearchResponseData{
		Hits:      hits,
		TotalHits: len(hits),
		Scanned:   scanned,
		Elapsed:   time.Since(start),
	}
}

func (c *Controller) Status() protocol.StatusResponseData {
	snaps := c.st.List()
	var live, exited int
	for _, s := range snaps {
		if s.Status == protocol.StatusExited {
			exited++
		} else {
			live++
		}
	}
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	return protocol.StatusResponseData{
		Version:     version.String(),
		StartedAt:   c.startedAt,
		Children:    protocol.ChildCounts{Live: live, Exited: exited},
		MemoryBytes: int64(ms.Sys),
		Socket:      c.socketPath,
		LogsDir:     c.logsDir,
	}
}

// ─── Conversation insights (backed by the agent database) ────────────────────

// translateInsightsErr translates errors from the agentcli/local backend into
// the wire error codes clients can act on, distinguishing expected,
// actionable states from a genuine query failure:
//   - agentcli/local.ErrNoPool ("no database pool configured") means the
//     daemon has no agent database configured at all.
//   - insights.ErrNotFound means the request named a specific conversation
//     (ConversationStatsByID / ConversationExport) that does not exist.
//
// Any other error is returned unchanged, so dispatch's mapErr falls back to
// protocol.ErrInternal.
func translateInsightsErr(err error) error {
	if errors.Is(err, local.ErrNoPool) {
		return &connectapi.ControllerError{
			Code:    protocol.ErrNoAgentDB,
			Message: "no agent database configured (RAFIKI_DB unset); set it and run `rafiki service install`",
		}
	}
	if errors.Is(err, insights.ErrNotFound) {
		return &connectapi.ControllerError{
			Code:    protocol.ErrNotFound,
			Message: err.Error(),
		}
	}
	return err
}

// The scope threading through these five methods is derived per connection by
// pkg/control's scopeForConnection (empty identity → ScopeAll, admin →
// ScopeAll, user → ScopeOwner) and passed through untouched — the Controller
// adds no scope decision of its own.
func (c *Controller) ConversationStats(ctx context.Context, scope insights.Scope, f insights.StatsFilter) (*insights.Stats, error) {
	st, err := c.insights.Stats(ctx, scope, f)
	if err != nil {
		return nil, translateInsightsErr(err)
	}
	return st, nil
}

func (c *Controller) ConversationStatsByID(ctx context.Context, scope insights.Scope, id string) (*insights.Stats, error) {
	st, err := c.insights.ConversationStats(ctx, scope, id)
	if err != nil {
		return nil, translateInsightsErr(err)
	}
	return st, nil
}

func (c *Controller) ConversationSearch(ctx context.Context, scope insights.Scope, f insights.SearchFilter) ([]insights.ConversationSummary, error) {
	rows, err := c.insights.Search(ctx, scope, f)
	if err != nil {
		return nil, translateInsightsErr(err)
	}
	return rows, nil
}

func (c *Controller) ConversationList(ctx context.Context, scope insights.Scope, f convlist.Filter) ([]convlist.Row, string, error) {
	if c.lister == nil {
		return nil, "", local.ErrNoPool
	}
	rows, next, err := c.lister.List(ctx, scope, f)
	if err != nil {
		return nil, "", translateInsightsErr(err)
	}
	return rows, next, nil
}

func (c *Controller) ConversationVisible(ctx context.Context, scope insights.Scope, conversationID string) (bool, error) {
	if c.lister == nil {
		return false, translateInsightsErr(local.ErrNoPool)
	}
	ok, err := c.lister.Visible(ctx, scope, conversationID)
	if err != nil {
		return false, translateInsightsErr(err)
	}
	return ok, nil
}

// agentRunnerError classifies a runner-construction failure: a hosting
// precondition the operator can fix is failed_precondition (its message
// carries the remedy), anything else a spawn failure.
func agentRunnerError(err error) *connectapi.ControllerError {
	code := protocol.ErrSpawnFailed
	if errors.Is(err, errScriptHosting) {
		code = protocol.ErrFailedPrecondition
	}
	return &connectapi.ControllerError{Code: code, Message: "agent runner: " + err.Error(), Err: err}
}

func spawnRunnerError(err error) error {
	var memoryFailure *memoryBlockFailure
	if errors.As(err, &memoryFailure) || errors.Is(err, errMemoryForkOverflow) {
		return err
	}
	return agentRunnerError(err)
}

func (c *Controller) ConversationExport(ctx context.Context, scope insights.Scope, id string) (*insights.Transcript, error) {
	tr, err := c.insights.Export(ctx, scope, id)
	if err != nil {
		return nil, translateInsightsErr(err)
	}
	return tr, nil
}

func (c *Controller) ConversationQuery(ctx context.Context, scope insights.Scope, name string, f insights.StatsFilter) (insights.QueryResult, error) {
	res, err := c.insights.Query(ctx, scope, name, f)
	if err != nil {
		return insights.QueryResult{}, translateInsightsErr(err)
	}
	return res, nil
}

// reviewReads is the pkg/insights surface the two review verbs consume. The
// methods live on *insights.Insights (pkg/insights alone owns scope-to-SQL
// translation — see constraints.md), so an interface over exactly these
// three is what lets ConversationReview/ConversationFindings stay testable
// without a database while production wires the real *insights.Insights.
type reviewReads interface {
	FilterByScope(ctx context.Context, scope insights.Scope, ids []string) (canonical, spellings []string, err error)
	RecentAnalyses(ctx context.Context, scope insights.Scope, conversationIDs []string, limit int) ([]insights.AnalysisRow, error)
	Findings(ctx context.Context, scope insights.Scope, f insights.FindingsFilter) ([]insights.Finding, error)
}

// errReviewNoDB is the review verbs' answer on a daemon with no agent
// database: neither reviewQ nor reviewInsights exists. Shaped here (the
// adapters return the Controller's error verbatim) with the same code
// controllerConnectCode gives ErrNoAgentDB — a configuration gap, not a
// transient failure.
var errReviewNoDB = connect.NewError(connect.CodeFailedPrecondition,
	errors.New("no agent database configured (RAFIKI_DB unset); conversation review is unavailable"))

// ConversationReview validates req.Model (if set, or its env default)
// against c.catalog, resolves every optional field per design §3 (request >
// RAFIKI_REVIEW_* env > profile defaults — profile defaults are resolved
// lazily inside the worker via resolveProfile, so this method only fills the
// env tier), clamps budget_usd against RAFIKI_REVIEW_MAX_BUDGET_USD when set
// (downward only; a negative ceiling is treated as 0 — no ceiling — before
// the max-env logic), and calls c.reviewQ.tryAccept once per (scope-filtered)
// conversation id. Requested ids may be conversation uuids or child ids (the
// client's Resolve produces child ids); FilterByScope canonicalizes the
// survivors to their conversation uuids index-aligned with the surviving
// caller spellings, and this method queues on the CANONICAL value while the
// response echoes the CALLER's spelling — so two spellings of one
// conversation (its uuid and its child id) collide correctly in the
// single-flight map. Returns one connectapi.ReviewAccept per surviving id, in
// input order. An id matching neither arm — nonexistent or out of scope — is
// dropped silently — the same not-found-shaped scope miss pkg/insights uses
// elsewhere; never a permission error, which would leak the id's existence.
// Never blocks on an LLM call: the worker owns the run.
//
// Model validation happens HERE, not inside the worker: a request naming an
// unresolvable model must fail the whole request (design §6), not surface
// as a per-id status. budget_usd and min_turns apply per conversation, never
// divided or aggregated across a batch (design §4).
func (c *Controller) ConversationReview(ctx context.Context, scope insights.Scope, req connectapi.ReviewRequest) ([]connectapi.ReviewAccept, error) {
	if c.reviewQ == nil || c.reviewInsights == nil {
		return nil, errReviewNoDB
	}

	// Stage: connectapi's proto mapping leaves only "detect"/"rank", but
	// this method is also called directly (tests, future internal callers),
	// so normalize defensively — StopAfter must never be "" (design §7,
	// draft must never run from this verb).
	stage := req.Stage
	if stage != "rank" {
		stage = "detect"
	}

	// Config resolution, design §3. The request tier wins; the env tier
	// fills gaps; the profile tier is the worker's business.
	model := req.Model
	if model != "" {
		// The request's model goes through the SAME strict alias resolution a
		// spawn does: a slash-free name that is not an alias is a mistake, not
		// a model id. The env fallback below is an operator declaration, not a
		// caller's alias, and is deliberately left unresolved.
		resolved, _, aerr := c.resolveModelAlias(ctx, spawnOwner(ctx).UserID, model)
		if aerr != nil {
			return nil, aerr
		}
		model = resolved
	}
	if model == "" {
		model = os.Getenv("RAFIKI_REVIEW_MODEL")
	}
	if model != "" && !c.reviewModelResolves(model) {
		return nil, connect.NewError(connect.CodeInvalidArgument,
			fmt.Errorf("conversation review: model %q does not resolve in the daemon's model catalog or provider registry", model))
	}
	profileName := req.Profile
	if profileName == "" {
		profileName = os.Getenv("RAFIKI_REVIEW_PROFILE")
	}
	budgetUSD := 0.0
	if req.HasBudgetUSD {
		budgetUSD = req.BudgetUSD
	} else if v, ok := envFloat("RAFIKI_REVIEW_BUDGET_USD"); ok {
		budgetUSD = v
	}
	// The clamp is the one daemon-side cost knob (design §6): when set, a
	// request's budget_usd is clamped DOWN to it — unset env means the
	// request's own cap is the only cap, and a zero (unrequested) ceiling
	// becomes the max rather than staying unlimited.
	// A negative ceiling is malformed, not "spend nothing": 0 already means
	// no ceiling here, so fold the negative to 0 BEFORE the max-env logic.
	if budgetUSD < 0 {
		budgetUSD = 0
	}
	if max, ok := envFloat("RAFIKI_REVIEW_MAX_BUDGET_USD"); ok && (budgetUSD == 0 || budgetUSD > max) {
		budgetUSD = max
	}
	minTurns := int32(0)
	if req.HasMinTurns {
		minTurns = req.MinTurns
	} else if v, ok := envInt32("RAFIKI_REVIEW_MIN_TURNS"); ok {
		minTurns = v
	}

	canonical, admitted, err := c.reviewInsights.FilterByScope(ctx, scope, req.ConversationIDs)
	if err != nil {
		return nil, err
	}

	accepted := make([]connectapi.ReviewAccept, 0, len(admitted))
	for k, spelling := range admitted {
		accepted = append(accepted, connectapi.ReviewAccept{
			ConversationID: spelling,
			Status: c.reviewQ.tryAccept(reviewJob{
				conversationID: canonical[k],
				stage:          stage,
				model:          model,
				profileName:    profileName,
				budgetUSD:      budgetUSD,
				minTurns:       minTurns,
				force:          req.Force,
			}),
		})
	}
	return accepted, nil
}

// reviewModelResolves reports whether model names something the daemon can
// actually serve a review job with. providers.Set.Split is the base gate —
// the worker's LLM client routes through the same registry, so an unknown
// provider fails here with an actionable message rather than mid-run as a
// per-conversation error. Beyond it, two sources, mirroring ModelInfo's own
// resolution: the provider's declared model (a custom or locally-served
// provider's model is never in the OpenRouter catalog — the declaration table
// is how the operator registers it) and the OpenRouter catalog. The catalog
// resolves the id Split already SUBSTITUTED — the provider-local spelling,
// which is what real catalog keys are ("z-ai/glm-5.3-flash",
// "anthropic/claude-sonnet-5"), never the qualified request string: Split
// only accepts "openrouter/<id>", which is the spelling the daemon's own
// surfaces (ListModelRows, agent_models, the picker) offer, and no catalog
// carries that prefix.
//
// A "<name>-latest" request additionally gets the same pin the conversation
// client applies (llm.ResolveProviderLatest) before the catalog is asked: the
// picker offers "<provider>/gpt-<tier>-latest" and "anthropic/<tier>-latest",
// and neither spelling is a catalog key — only what they RESOLVE to is.
func (c *Controller) reviewModelResolves(model string) bool {
	set := c.providers
	if set == nil {
		set = providers.Default()
	}
	p, _, err := set.Split(model)
	if err != nil {
		return false
	}
	// The request-side local id is the declaration KEY on the provider Split
	// returned; a bare id resolved against DefaultProvider inside Split, so
	// no provider-name handling is needed here. A declared model means the
	// operator registered the model with the daemon.
	if _, localID := providers.SplitRaw(model); localID != "" {
		if _, declared := p.Models[localID]; declared {
			return true
		}
	}
	if c.catalog == nil {
		return false
	}
	// Resolve the REQUEST first, exactly as the conversation hook does, so a
	// latest name becomes the concrete model it means (and a tier nothing
	// serves stays unresolved, which a spawn refuses the same way).
	pinned, err := llm.ResolveProviderLatest(set, c.catalog, model)
	if err != nil {
		return false
	}
	if _, ok := c.catalog.ResolveID(pinned); ok {
		return true
	}
	// The pinned id is the provider's own spelling ("<provider>/gpt-6.1-terra"),
	// and the catalog only carries OpenRouter ids. Map it through the kind, as
	// fundi's sender selection does: a Responses-kind provider's model lives at
	// "openai/<local>", while an Anthropic-kind one is already catalog-named.
	if pp, local, serr := set.Split(pinned); serr == nil && local != pinned {
		_, ok := c.catalog.ResolveID(providers.CatalogModelID(pp.Kind, local))
		return ok
	}
	return false
}

// ConversationFindings delegates to the review read surface (pkg/insights
// owns the scoped SQL), scoped exactly like ConversationReview. Both halves
// come back: findings for the filter, and the recent analysis rows that show
// an enqueued review's outcome over the wire.
func (c *Controller) ConversationFindings(ctx context.Context, scope insights.Scope, f connectapi.ReviewFindingsFilter) ([]connectapi.ReviewFinding, []connectapi.ReviewAnalysis, error) {
	if c.reviewInsights == nil {
		return nil, nil, errReviewNoDB
	}
	rows, err := c.reviewInsights.Findings(ctx, scope, insights.FindingsFilter{
		Axis: f.Axis, Skill: f.Skill, Status: f.Status,
		ConversationIDs: f.ConversationIDs, Limit: f.Limit,
	})
	if err != nil {
		return nil, nil, err
	}
	analyses, err := c.reviewInsights.RecentAnalyses(ctx, scope, f.ConversationIDs, f.Limit)
	if err != nil {
		return nil, nil, err
	}
	findings := make([]connectapi.ReviewFinding, 0, len(rows))
	for _, r := range rows {
		findings = append(findings, connectapi.ReviewFinding{
			ID: r.ID, AnalysisID: r.AnalysisID, ConversationID: r.ConversationID,
			Axis: r.Axis, TopicKey: r.TopicKey, SkillName: r.SkillName, Title: r.Title,
			ExpectedSavingsTokens: r.ExpectedSavingsTokens, Status: r.Status,
		})
	}
	analysisRows := make([]connectapi.ReviewAnalysis, 0, len(analyses))
	for _, a := range analyses {
		analysisRows = append(analysisRows, connectapi.ReviewAnalysis{
			ID: a.ID, ConversationID: a.ConversationID, Model: a.Model, Profile: a.Profile,
			Status: a.Status, Error: a.Error,
			InputTokens: a.InputTokens, OutputTokens: a.OutputTokens,
			CostUSD: a.CostUSD, CreatedAt: a.CreatedAt,
		})
	}
	return findings, analysisRows, nil
}

// inheritSkipDerivedIndex ORs the parent's flag into a parented spawn: a child
// can switch derived indexing off for its subtree and can never switch it back
// on beneath a parent that has it off.
func (c *Controller) inheritSkipDerivedIndex(req protocol.SpawnRequest) protocol.SpawnRequest {
	if req.ParentChildID == "" {
		return req
	}
	if parent, ok := c.st.Get(req.ParentChildID); ok && parent.SkipDerivedIndex {
		req.SkipDerivedIndex = true
	}
	return req
}

// checkTaskHandle refuses a spawn whose task handle the spawner's ledger does
// not hold. The post-spawn Assign is best-effort by design (a running child is
// never killed for a bookkeeping miss), so without this check a typo'd handle
// started a child and left the ledger untouched with nothing said to the
// caller. Checked before the child exists, so a refusal writes nothing.
func (c *Controller) checkTaskHandle(ctx context.Context, req protocol.SpawnRequest, owner string) error {
	if req.Task == "" || c.tasks == nil || req.ParentChildID == "" {
		return nil
	}
	ledger := tasks.ChildLedger(owner, req.ParentChildID)
	rows, err := c.tasks.List(ctx, tasks.ListFilter{Ledger: &ledger})
	if err != nil {
		return fmt.Errorf("check task handle %q: %w", req.Task, err)
	}
	for _, r := range rows {
		if r.Handle == req.Task || r.Name == req.Task {
			return nil
		}
	}
	return &connectapi.ControllerError{
		Code:    protocol.ErrInvalidArgs,
		Message: fmt.Sprintf("task handle %q is not in your task ledger; use a handle task_add returned (task_list shows them)", req.Task),
	}
}

// siblingNameSuffixLimit bounds the <name>-2 … <name>-N suffixes a tool-spawn
// claims before it gives up and refuses.
const siblingNameSuffixLimit = 32

// nameHeldError is the refusal a taken sibling name answers with, from both
// spawn admission and rename. It names who holds the name and how to free it,
// because the caller's only real options are "pick another" or "close that
// one".
func nameHeldError(name, holderID, holderStatus string) error {
	return &connectapi.ControllerError{
		Code:    protocol.ErrAlreadyExists,
		Message: fmt.Sprintf("name %q is held by %s (%s); close it to reuse the name", name, holderID, holderStatus),
	}
}

// claimSiblingName returns the name a spawn should actually use: name itself
// when it is free among the owner's live siblings under parentID ("" = top
// level), a fresh <name>-N when suffix is set, and a refusal otherwise.
//
// This is ADMISSION, not the authority. The rule — "among an owner's non-closed
// children, a non-empty name is unique among siblings" — is enforced by the
// child_sibling_name_live index, so a spawn that loses the race between this
// check and its initial write still fails, via the ErrNameTaken backstop in
// Spawn. Checking here is what turns the common refusal into something the
// caller can act on instead of a 23505.
//
// suffix is set only by the daemon's own tool spawners (agent_spawn and the MCP
// face): a model that reuses a name should get name-2 rather than an error it
// tends to retry unchanged. Every operator surface passes false.
//
// A store error refuses the spawn. An unchecked name must not run: the child
// would then be refused by its initial write, after a process and possibly a
// sandbox exist.
func (c *Controller) claimSiblingName(ctx context.Context, ownerUserID, parentID, name string, suffix bool) (string, error) {
	// name == "" is the index's own emptiness test (coalesce(name,'') <> '').
	// TrimSpace here would let a whitespace-only name past admission and fail it
	// at the initial write instead — after a process exists, with the
	// "taken concurrently" message rather than the holder's.
	if c.children == nil || name == "" {
		return name, nil
	}
	holderID, holderStatus, taken, err := c.children.NameHolder(ctx, ownerUserID, parentID, name)
	if err != nil {
		return "", fmt.Errorf("check name %q: %w", name, err)
	}
	if !taken {
		return name, nil
	}
	if !suffix {
		return "", nameHeldError(name, holderID, holderStatus)
	}
	for i := 2; i <= siblingNameSuffixLimit; i++ {
		candidate := fmt.Sprintf("%s-%d", name, i)
		_, _, taken, err := c.children.NameHolder(ctx, ownerUserID, parentID, candidate)
		if err != nil {
			return "", fmt.Errorf("check name %q: %w", candidate, err)
		}
		if !taken {
			return candidate, nil
		}
	}
	return "", &connectapi.ControllerError{
		Code:    protocol.ErrAlreadyExists,
		Message: fmt.Sprintf("name %q and its suffixes -2..-%d are all held", name, siblingNameSuffixLimit),
	}
}

// checkLoginProviderUsable refuses, at spawn, a fundi child whose model is
// billed to a per-user ChatGPT login that this spawn cannot use. It sits beside
// checkClaudeModelRoutable and for the same reason: without it the child starts,
// attaches, and dies on its first turn with a 401 (or, worse, bills a
// credential the caller did not know was involved).
//
// It checks the SAME provider set providerSenders will build senders for, which
// is the model's own provider plus that provider's one-level Fallback chain and
// nothing else (llm.Client sends to a fallback directly and never recurses into
// a fallback's own Fallback, so a two-hop target is unreachable and is not
// checked). A ChatGPT provider reachable only through Fallback is exactly as
// billable as the primary, so it gets the same three refusals.
//
// Three refusals, each a different repair:
//
//   - no owner: the daemon has no login to spend and there is deliberately no
//     daemon-wide fallback credential for this kind, so the caller must spawn
//     with a user credential. InvalidArgs, matching checkClaudeModelRoutable's
//     neighbour, because the request as made cannot be served.
//   - credential machinery unavailable (no RAFIKI_SECRETS_KEY, or no store):
//     Unavailable with the reason, the same answer BeginProviderLogin gives and
//     for the same cause. Nothing the caller did; the daemon is missing a
//     setting.
//   - no login for this owner: FailedPrecondition naming the fix, because the
//     request is fine and one command makes it work.
//   - the store could not answer at all: Unavailable, the code every other
//     store outage on this daemon answers with. A failed lookup is NOT "no
//     login": telling a user to log in again when the database is down sends
//     them to fix the wrong thing.
//
// Only a spawn checks. A resume or a startup recovery re-checks nothing: the
// child already exists, and a credential that has since expired surfaces as the
// turn's own error from the token source, which is where the owner can see it.
func (c *Controller) checkLoginProviderUsable(ctx context.Context, req protocol.SpawnRequest, ownerUserID string) error {
	if req.Kind != protocol.KindFundi || req.Model == "" {
		return nil
	}
	set := providersOrDefault(c.providers)
	if set == nil {
		return nil
	}
	p, _, err := set.Split(req.Model)
	if err != nil {
		// An unresolvable model is another check's business (agentRuntimeOptionsFor
		// reports it), and nothing is reachable from it.
		return nil
	}
	for _, name := range loginProviderChain(set, p) {
		if err := c.checkLoginProvider(ctx, name, ownerUserID); err != nil {
			return err
		}
	}
	return nil
}

// loginProviderChain is every provider this spawn could bill a per-user login
// to: the ChatGPT-kind members of the model's own provider and its Fallback
// chain, primary first. It is the billing counterpart of reachableProviders,
// which providerSenders uses to decide which providers it may build at all.
func loginProviderChain(set *providers.Set, primary providers.Provider) []string {
	var out []string
	seen := map[string]bool{}
	consider := func(name string) {
		if name == "" || seen[name] {
			return
		}
		seen[name] = true
		if p, ok := set.Get(name); ok && p.Kind == providers.KindOpenAIResponsesChatGPT {
			out = append(out, name)
		}
	}
	consider(primary.Name)
	for _, fb := range primary.Fallback {
		consider(fb)
	}
	return out
}

// checkLoginProvider is checkLoginProviderUsable's body for one provider.
func (c *Controller) checkLoginProvider(ctx context.Context, name, ownerUserID string) error {
	if ownerUserID == "" {
		return &connectapi.ControllerError{
			Code: protocol.ErrInvalidArgs,
			Message: fmt.Sprintf("provider %s bills a user's ChatGPT subscription; "+
				"spawn with a user credential (this child has no owner)", name),
		}
	}
	creds := c.providerCreds
	if ok, why := creds.Available(); !ok {
		return &connectapi.ControllerError{Code: protocol.ErrUnavailable, Message: why}
	}
	has, err := creds.HasCredential(ctx, ownerUserID, name)
	if err != nil {
		return &connectapi.ControllerError{
			Code:    protocol.ErrUnavailable,
			Message: fmt.Sprintf("cannot read the ChatGPT login for %s: %v", name, err),
		}
	}
	if !has {
		return &connectapi.ControllerError{
			Code:    protocol.ErrFailedPrecondition,
			Message: fmt.Sprintf("no ChatGPT login for %s; run: rafiki providers login %s", name, name),
		}
	}
	return nil
}

func (c *Controller) Spawn(ctx context.Context, req protocol.SpawnRequest, owner users.Identity) (protocol.SpawnResponseData, error) {
	return c.spawn(ctx, req, owner, nil)
}

// spawnLinked is Spawn that also returns the link it armed for the child's
// first turn, so a caller whose initial prompt is then refused withdraws
// exactly that link (the zero Link when none was armed).
func (c *Controller) spawnLinked(ctx context.Context, req protocol.SpawnRequest, owner users.Identity) (protocol.SpawnResponseData, turntrace.Link, error) {
	var link turntrace.Link
	res, err := c.spawn(ctx, req, owner, &link)
	return res, link, err
}

func (c *Controller) spawn(ctx context.Context, req protocol.SpawnRequest, owner users.Identity, link *turntrace.Link) (protocol.SpawnResponseData, error) {
	// The model the REQUEST named, captured before applyPreset can replace it
	// with the preset's: resolveRouting parses both and merges spawn over
	// preset, so it needs the original spelled-out here.
	spawnModel := req.Model

	// Preset resolution runs FIRST, before anything reads req — notably
	// checksCwdLocally below, which reads req.Kind, and every later step that
	// overrides or narrows a preset-supplied field. The error is already a
	// *connectapi.ControllerError.
	req, presetRec, err := c.applyPreset(ctx, req, owner.UserID)
	if err != nil {
		return protocol.SpawnResponseData{}, err
	}

	// Model aliases resolve ONCE, here, before routing: resolveRouting parses
	// the spawn's and the preset's model strings, so both are rewritten to their
	// targets first (the caller's spec merged over the alias's). Only THIS
	// spawn's copy of the preset is resolved — presetRec below is still the
	// stored row, and the stored row keeps the alias name — which is what makes
	// repointing an alias reach the preset's future spawns. A miss is refused
	// (a slash-free model that is not an alias is a mistake, not a model id) and
	// a store outage is Unavailable; neither falls through.
	spawnModel, spawnAlias, err := c.resolveModelAlias(ctx, owner.UserID, spawnModel)
	if err != nil {
		return protocol.SpawnResponseData{}, err
	}
	routingPreset := presetRec
	var presetAlias string
	if presetRec != nil && presetRec.Model != "" {
		cp := *presetRec
		if cp.Model, presetAlias, err = c.resolveModelAlias(ctx, owner.UserID, cp.Model); err != nil {
			return protocol.SpawnResponseData{}, presetModelAliasError(presetRec.Name, err)
		}
		routingPreset = &cp
	}
	// The alias the APPLIED model came through — the request's when it named a
	// model, else the preset's — matching the rule resolveRouting applies below.
	// The test is on the RESOLVED spawnModel, which is correct because the
	// helper maps "" to "" and nothing else to it.
	modelAlias := spawnAlias
	if spawnModel == "" {
		modelAlias = presetAlias
	}

	// Routing resolves ONCE, immediately after the preset it merges under: the
	// spawn/preset specs are parsed out of Model (brackets stripped into the
	// base id) and their DECLARED merge rides req.Routing from here on — stored
	// on the session, plumbed to the child, labelled, and kept verbatim across
	// resume. The routing policy is deliberately NOT folded in: it is resolved
	// on every request (RoutingFor, the fundi child's live source), so a
	// `rafiki providers route set` edit reaches a child that is already running.
	req, err = c.resolveRouting(spawnModel, routingPreset, req)
	if err != nil {
		return protocol.SpawnResponseData{}, err
	}

	// An empty kind is the fundi default, and it is resolved ONCE here so
	// every consumer agrees on it. resolveSpawnPlan applies the same default
	// when it builds argv, but that is too late for agentRunner's switch: a
	// raw empty kind fell through the switch (no case matches "") to the
	// nil-Runner subprocess path, where the fundi engine runs as a
	// `rafikid fundi` subprocess that cannot know its owner — the child's
	// conversation row landed unattributed (owner_user_id NULL) and every
	// owner-scoped read over it (ConversationExport first among them)
	// answered not-found. A preset's kind, if any, already replaced req.Kind
	// above, so this only fills the genuinely-absent case.
	if req.Kind == "" {
		req.Kind = protocol.KindFundi
	}

	// workspace_tools resolves ONCE here, beside the kind it depends on, and
	// is persisted on the session like NotifyPolicy: a preset edit must never
	// reach a running or resumed child. resolveWorkspaceTools owns both halves
	// — the UNDECLARED default (rafiki's executor-routed tools for a claude
	// child, wherever this daemon can serve them) and the refusal for a pin it
	// cannot honour — so a spawn that named no mode and one that named a mode
	// are decided by the same predicate. Every refusal happens before anything
	// is minted, forked or written, so a refusal starts no process.
	//
	// req carries the RESOLVED value from here on rather than the caller's
	// spelling: the launch paths (claudeargv.ParamsFromSpawnRequest, daraja's
	// ClaudeParamsForRequest) and claudeRunner's workspace binding all read
	// req.WorkspaceTools, and a resume reads the row this persists.
	workspaceTools, wsRefusal, wsDegraded := c.resolveWorkspaceTools(req.Kind, req.WorkspaceTools)
	if wsRefusal != "" {
		return protocol.SpawnResponseData{}, &connectapi.ControllerError{
			Code:    protocol.ErrInvalidArgs,
			Message: wsRefusal,
		}
	}
	req.WorkspaceTools = workspaceTools
	if wsDegraded != "" {
		// The spawn still proceeds — an undeclared mode is a default, and a
		// default never refuses a spawn — but this daemon HAS the executor
		// pool, so the only thing missing is the MCP surface and the operator
		// needs to know their claude children are quietly on the built-ins.
		slog.Warn("spawn: workspace tools defaulted to Claude Code's built-ins",
			"kind", req.Kind, "reason", wsDegraded)
	}

	// claude_mcp_servers and claude_tools: the choice resolves ONCE here,
	// directly after the workspace mode it depends on, like every other
	// preset field. A non-claude kind is refused, an absent list takes the
	// default (`claude_docs` for a top-level child, none for a subagent; the
	// built-ins Skill, WebSearch, WebFetch and TaskStop, plus Claude Code's
	// file and shell tools in native workspace mode), and ExtraArgs carrying
	// --tools, --strict-mcp-config or --mcp-config leaves both absent so that
	// caller's own flags stand.
	claudeServers, claudeTools, err := chooseClaudeTools(req.Kind, req.ParentChildID, workspaceTools, req.ClaudeMCPServers, req.ClaudeTools, req.ExtraArgs)
	if err != nil {
		return protocol.SpawnResponseData{}, err
	}
	req.ClaudeMCPServers, req.ClaudeTools = claudeServers, claudeTools

	// The child's secret set resolves ONCE here, after the preset and the
	// workspace-tools mode it depends on and before anything is minted or
	// written, so a refusal starts no process. The value is a permission filter
	// on names: it resolves nothing, and a spawn that names `all` costs nothing
	// until a call uses a secret.
	secretSet, err := c.resolveSecretSet(ctx, req, req.Kind, workspaceTools, owner.UserID)
	if err != nil {
		return protocol.SpawnResponseData{}, err
	}

	// The child's MCP server chain resolves ONCE here, next to the secret set:
	// the parent's chain, then the preset's set, then the request's, and {"all"}
	// when neither stated one. It is stored on the child row, and the runtime
	// narrows it by the model's mcp_servers default at each launch. A script
	// child starts no agent runtime and gets no chain.
	if req.Kind != protocol.KindScript {
		chain, err := c.resolveSpawnMCPChain(ctx, req, presetRec, owner)
		if err != nil {
			return protocol.SpawnResponseData{}, err
		}
		req.MCPChain = chain
		if req.Kind != protocol.KindClaude {
			req.MCPConfig = scanSpawnMCPFlags(req).configPath
		}
	}

	if req.AdoptChildrenFrom != "" {
		c.lineageBirth.Lock()
		defer c.lineageBirth.Unlock()
		if err := c.validateChildAdoption(ctx, req, owner); err != nil {
			return protocol.SpawnResponseData{}, err
		}
	} else if req.ParentChildID != "" {
		c.lineageBirth.RLock()
		defer c.lineageBirth.RUnlock()
	}
	if err := c.validateScheduleCarry(ctx, req, owner); err != nil {
		return protocol.SpawnResponseData{}, err
	}

	// A fork resolves ONCE, here: the node the new child's conversation starts
	// after is settled before anything is minted, named or written, so a
	// refusal starts no process. The node rides the child's session from this
	// point on, which is what makes moving a tag unreachable from an existing
	// fork and a resume a plain reopen of the conversation the fork created.
	forkFromNodeID, forkSourceChild, err := c.resolveFork(ctx, req, owner)
	if err != nil {
		return protocol.SpawnResponseData{}, err
	}
	req, err = c.inheritForkAppendPrompt(ctx, req)
	if err != nil {
		return protocol.SpawnResponseData{}, err
	}

	// The child's provider-key selection resolves ONCE here, after the preset is
	// applied and after a fork's source child is resolved, before anything is
	// minted or written. A child copies its parent's selection; a no-parent
	// fork/adoption/carry inherits its source's; otherwise explicit, preset,
	// default and central apply in that order. A provider with no key
	// is left out and never refuses a spawn. The fork's already-resolved source rides the context so a from_tag
	// source is not resolved a second time.
	if forkSourceChild != "" {
		ctx = withSpawnSourceChild(ctx, forkSourceChild)
	}
	providerKeySel, err := c.selectProviderKeys(ctx, owner.UserID, req, presetRec)
	if err != nil {
		return protocol.SpawnResponseData{}, err
	}

	// A name a live SIBLING already holds is refused here (suffixed, for the
	// daemon's tool spawners) — after the preset and routing resolution that
	// decide the effective kind, and before anything is minted, forked or
	// sandboxed, so a refusal starts no process. The index stays the
	// authority: the initial writeRecord below is the backstop for a name taken
	// between this check and that write.
	req.Name, err = c.claimSiblingName(ctx, owner.UserID, req.ParentChildID, req.Name, req.SuffixNameOnConflict)
	if err != nil {
		return protocol.SpawnResponseData{}, err
	}

	// A spawn block confines the child to a sandbox workspace, which only a
	// fundi child can be. A claude or script child is LAUNCHED, not
	// workspace-bound, so a sandbox on one would be built and then never used —
	// refused here, before the sandbox is created. Checked after preset
	// resolution so the effective kind is the one that will actually run.
	if req.Sandbox != nil && req.Kind != protocol.KindFundi {
		return protocol.SpawnResponseData{}, &connectapi.ControllerError{
			Code:    protocol.ErrInvalidArgs,
			Message: "a sandbox spawn block is only supported for kind=fundi: claude and script children are launched, not workspace-bound",
		}
	}

	notifyPolicy, notifyOK := protocol.NormalizeNotify(req.Notify)
	if !notifyOK {
		return protocol.SpawnResponseData{}, &connectapi.ControllerError{
			Code:    protocol.ErrInvalidArgs,
			Message: fmt.Sprintf("notify %q is not one of %q, %q", req.Notify, protocol.NotifyAll, protocol.NotifyResult),
		}
	}
	if notifyPolicy == protocol.NotifyAll {
		notifyPolicy = ""
	}

	taskOwner, _ := c.OwnerUserIDForChild(req.ParentChildID)
	if err := c.checkTaskHandle(ctx, req, taskOwner); err != nil {
		return protocol.SpawnResponseData{}, err
	}

	if err := c.checkClaudeModelRoutable(req, providerKeySel); err != nil {
		return protocol.SpawnResponseData{}, err
	}

	// A child on a ChatGPT-login provider is billed to its owner's subscription,
	// so it needs an owner with a working login. Refused here, next to the
	// routing check and before anything is minted or written, so a spawn that
	// could only fail its first turn starts nothing.
	if err := c.checkLoginProviderUsable(ctx, req, owner.UserID); err != nil {
		return protocol.SpawnResponseData{}, err
	}

	// A pre-fill the child could not run is refused here, before anything
	// else reads req — same ordering argument as applyPreset above: the
	// preset's kind and tool shaping are already resolved, so the check sees
	// the request the child would actually receive.
	if err := validatePrefill(req); err != nil {
		return protocol.SpawnResponseData{}, err
	}
	req = foldClaudePrefill(req)

	// A kind=script request that names any fundi/claude-only field is
	// refused here, before lineage or limits read req. It runs after
	// applyPreset so the kind is resolved and preset-filled fields are seen
	// as they would reach the runner.
	if err := validateScriptSpawn(req); err != nil {
		return protocol.SpawnResponseData{}, err
	}

	// Validate cwd exists on THIS machine (dispatch already checks it's
	// absolute) — but only for kinds the daemon itself forks a subprocess
	// for. A fundi child never touches the daemon's own filesystem: its
	// tools, if any, run against whichever executor gets bound after this
	// point, and that executor validates its own root independently. A
	// claude child is the same story once an executor pool is configured —
	// its daraja (and the claude process it hosts) run on the EXECUTOR's
	// machine, not this one, so cwd lives there too. Stat-ing req.Cwd here
	// for either case checks the wrong machine — wrongly rejecting a valid
	// path that exists only on a remote executor, or wrongly accepting a
	// coincidentally-existing but unrelated path on the daemon host. Only a
	// claude child with NO executor pool configured actually forks locally
	// (claudeRunner's local-subprocess fallback), so that is the only
	// remaining case this check applies to.
	checksCwdLocally := req.Kind != protocol.KindFundi &&
		(req.Kind != protocol.KindClaude || c.execPoolConn == nil) &&
		(req.Kind != protocol.KindScript || !c.scriptExecutorRouted())
	if checksCwdLocally {
		if _, err := os.Stat(req.Cwd); err != nil {
			return protocol.SpawnResponseData{}, &connectapi.ControllerError{
				Code:    protocol.ErrInvalidArgs,
				Message: "cwd: " + err.Error(),
			}
		}
	}

	// Validate user-supplied labels: no invalid keys, no rafiki/ prefix.
	if err := validateUserLabelKeys(req.Labels); err != nil {
		return protocol.SpawnResponseData{}, &connectapi.ControllerError{
			Code:    protocol.ErrInvalidArgs,
			Message: err.Error(),
		}
	}

	// Resolve lineage before spawning: a bad parentChildId must fail without
	// leaving a started process behind.
	parentLabel, rootLabel, err := computeLineageLabels(c.st, req.ParentChildID)
	if err != nil {
		return protocol.SpawnResponseData{}, err
	}

	// Before the grant is inherited, not after: this asks what the PARENT was
	// confined to, and inheritExecutorGrant would copy that grant onto a child
	// whose kind cannot honour it, making the two indistinguishable.
	if err := checkKindNarrowing(c.st, req, c.claudeExecutorRouted(), c.scriptExecutorRouted()); err != nil {
		return protocol.SpawnResponseData{}, err
	}

	// A :batch model is submitted with the DAEMON's OpenRouter key (the
	// batcher built at startup, SetBatcher), so a spawn carrying its own
	// per-spawn key could never honour it — and running the batch on the
	// daemon's key while the caller believed their own was billing would be
	// worse than refusing. Refused here, in the same request-validation block
	// as the other refusals, before anything is minted. The resolved model id
	// (declaration substitution included) is what carries the suffix.
	if req.APIKey != "" && req.Model != "" {
		if _, modelID, err := providersOrDefault(c.providers).Split(req.Model); err == nil && llm.IsBatchModel(modelID) {
			return protocol.SpawnResponseData{}, &connectapi.ControllerError{
				Code:    protocol.ErrInvalidArgs,
				Message: ":batch models are submitted with the daemon's OpenRouter key; this spawn carries its own API key",
			}
		}
	}

	// A silent executor grant INHERITS the spawner's. Done here, before
	// anything reads req, so every path gets it: the runtime's
	// resolveExecutor, the workspace provisioning check, and the selector
	// stored on the new session.
	req = c.inheritExecutorGrant(req)

	// A child inherits its parent's derived-index suppression. Done in the same
	// pre-read block as the executor grant, before anything reads req.
	req = c.inheritSkipDerivedIndex(req)

	// Computed before the executor-grant normalization and before agentRunner,
	// rather than alongside the rest of initLabels below: the normalization's
	// ref resolution and agentRunner's own executor selection (chooseExecutor)
	// both run admission against labels this child does not have a childstore
	// entry to carry yet (see admissionLabels). The owner must already be in
	// hand or a session executor's "admits: owner=<user>" (every one — see
	// ExecutorSession) refuses every top-level spawn outright.
	ownerName := attestOwner(c.st, req, owner)

	// A bare machine name is a REF, not a selector: ParseSelector would read
	// "greyshift" as "must carry a label named greyshift" — a guaranteed zero
	// match against {owner, machine} labels, and exactly why an MCP caller's
	// executor: "greyshift" was refused while the same word works on the CLI
	// (--executor is a ref). Promotion rewrites it so resolveRef matches the
	// machine label against the spawner's executor set.
	req = promoteBareExecutorRef(req)

	// The child's executor set is fixed here, as a subset of the spawner's, so
	// it reaches the stored session and every later resume reads it from the
	// row. A sandboxed child addresses its sandbox and nothing else (set below).
	// Runs while nothing is minted, so a refusal starts no process.
	labelFacts := childLabelFacts{
		ModelAlias: modelAlias, Preset: presetRec, ForkSource: forkSourceChild,
		Parent: parentLabel, Root: rootLabel,
	}
	req.RowLabels = newChildLabels(req, ownerName, labelFacts)
	if req.Sandbox == nil {
		req, err = c.resolveSpawnExecutorSet(req, executorOwner{Name: ownerName, UserID: owner.UserID})
		if err != nil {
			return protocol.SpawnResponseData{}, err
		}
	}

	// Resource admission. Deliberately before the childID is minted and long
	// before anything is registered: a refusal must leave no process, no
	// store entry, no record and — with phase 04's ordering — no task
	// assignment to roll back.
	if err := c.checkSpawnLimits(req); err != nil {
		return protocol.SpawnResponseData{}, err
	}

	ctx = c.forkMemoryFitContext(ctx, req, forkSourceChild, owner.UserID)

	if err := c.checkForkMemoryLowerBound(ctx, owner.UserID); err != nil {
		return protocol.SpawnResponseData{}, err
	}

	// childID is minted before resolveSpawnPlan (rather than after, as
	// before) because the "fundi" kind needs it to pin --spill-dir
	// (see buildAgentArgv/agentSpillDir).
	childID := newChildID()

	// A spawn block: create the sandbox NOW, before the runtime is built.
	// spawnAgentRuntimeOptions eagerly binds below, and a correct bind needs the
	// sandbox row in place; the row itself records every access-gating fact the
	// bind relies on. A failure REFUSES the spawn — a sandboxed child must never
	// start toolless or native.
	//
	// On success the request's sibling grant is rewritten to the sandbox's
	// machine label, and its executor set to the sandbox alone: selection
	// excludes child-owned sandbox rows, so a set resolved by selection could
	// never express the pin.
	//
	// sandboxOwnedChild, while non-empty, is the child whose sandbox a later
	// failure must tear down. It is cleared once the child's own row is written.
	sandboxOwnedChild := ""
	if req.Sandbox != nil {
		executor, rowID, containerWorkdir, err := c.sandboxCreateForSpawn(ctx, owner, req.ParentChildID, childID, *req.Sandbox)
		if err != nil {
			return protocol.SpawnResponseData{}, err
		}
		machine := executor.Labels["machine"]
		if machine == "" {
			machine = sandboxSpawnMachineName(rowID)
		}
		req.ExecutorRef = ""
		req.ExecutorSelector = "machine=" + machine
		req.Executors = []string{executor.ID}
		// The child's cwd is a path in the CONTAINER, not on the daemon host.
		// agent_spawn (and the operator CLI) default cwd to the PARENT's — a host
		// path the executor, running inside the container, cannot see, so every
		// workspace tool would fail at Provision. Rewrite it to the sandbox's
		// resolved workdir (the container root when the spec names none), which
		// is the only vocabulary the sandbox executor shares with us. Nothing
		// else rewrites Cwd; an inherited host path would otherwise reach the
		// executor verbatim.
		req.Cwd = containerWorkdir
		req.RowLabels = newChildLabels(req, ownerName, labelFacts)
		sandboxOwnedChild = childID
		defer func() {
			if sandboxOwnedChild == "" {
				return
			}
			// Best-effort sandbox teardown on a refused spawn is not proof that
			// executor-hosted work never ran or cannot continue. WithoutCancel: teardown
			// must still run when the spawn's own context was cancelled.
			c.removeSandboxesOwnedBy(context.WithoutCancel(ctx), sandboxOwnedChild)
		}()
	}

	var spawning *child.Child
	committed := false
	admittedPins, pinErr := c.spawnPinBatch(ctx, req, presetRec, childID, owner.UserID, forkSourceChild)
	defer func() {
		if !committed && admittedPins && !c.claudeExecutorRoutedFor(req.Kind) {
			c.discardFreshPins(childID)
		}
	}()
	if pinErr != nil {
		if admittedPins {
			c.discardFreshPins(childID)
		}
		return protocol.SpawnResponseData{}, spawnPinsError(pinErr)
	}
	if admittedPins && !c.claudeExecutorRoutedFor(req.Kind) {
		rec := childstore.ChildRecord{ChildID: childID, OwnerUserID: owner.UserID, DaemonID: c.daemonID, Kind: req.Kind, Name: req.Name, Cwd: req.Cwd, Labels: req.RowLabels, Status: string(protocol.StatusSpawning), SpawnedAt: c.now(), LastActivity: c.now()}
		defer func() {
			if !committed {
				_ = c.tombstoneChild(childID)
				c.retireClosedPinLaunch(childID)
			}
		}()
		if c.children == nil {
			return protocol.SpawnResponseData{}, spawnPinsError(errPinClaim)
		}
		if err := c.children.Upsert(ctx, rec); err != nil {
			if errors.Is(err, childstore.ErrNameTaken) {
				return protocol.SpawnResponseData{}, &connectapi.ControllerError{Code: protocol.ErrAlreadyExists, Message: "spawn name was taken concurrently; retry", Err: err}
			}
			return protocol.SpawnResponseData{}, spawnPinsError(errPinClaim)
		}
	}
	defer func() {
		if !committed {
			c.abortSpawn(childID, spawning)
		}
	}()
	req.SuppressRecallNudge = c.suppressRecallNudge(owner.UserID)
	var spawnWarnings []string
	env, vals := c.buildEnv(req, childID, c.socketPath, owner.UserID, &spawnWarnings)
	localClaude := req.Kind == protocol.KindClaude && !c.claudeExecutorRouted()
	if localClaude {
		// Do not read local facts for a child that cannot use this host.
		if _, err := c.claudeRunnerWithContext(ctx, req, childID, ownerName, owner.UserID, nil, nil, &spawnWarnings); err != nil {
			return protocol.SpawnResponseData{}, spawnRunnerError(err)
		}
		mcp := vals.MCPConfig != ""
		req.MemoryBlock, err = c.spawnMemoryBlock(ctx, req, childID, owner.UserID, mcp, mcp, false, localProjectFacts(req.Cwd))
		if err != nil {
			return protocol.SpawnResponseData{}, err
		}
		// The launch machine is this daemon, so the selection resolves here,
		// before argv is built. An executor-routed child resolves inside
		// claudeRunnerWithContext, after its launch executor is known.
		c.resolveClaudeLaunch(ctx, &req, childID, owner.UserID, nil, &spawnWarnings)
	}

	// claudeEnv is only meaningful for the local-subprocess path — once
	// claudeRunner returns a non-nil daraja-backed Runner, child.Spawn never
	// reads spec.Env at all (see the "if runner != nil" branch below), so
	// building it for the executor-routed case is dead weight that invites a
	// future reader to think it does something.
	var localPinGeneration string
	if localClaude {
		env = append(env, claudeEnv(req.ConfigDir)...)
		localPinGeneration, err = c.stageLocalClaudePins(ctx, &req, childID, owner.UserID, vals.MCPConfig != "", false)
		if err != nil {
			return protocol.SpawnResponseData{}, spawnPinsError(err)
		}
		defer func() {
			if !committed && spawning == nil {
				c.retireUnsentPinLaunch(childID, localPinGeneration)
			}
		}()
	}

	req.CompactGuidance = req.Kind == protocol.KindClaude && c.compactions != nil
	bin, argv, prov, err := resolveSpawnPlan(req, childID, c.stateDir, vals)
	if err != nil {
		return protocol.SpawnResponseData{}, &connectapi.ControllerError{
			Code:    protocol.ErrSpawnFailed,
			Message: "spawn plan: " + err.Error(),
		}
	}

	// spawnWarnings collects the NON-FATAL diagnostics the runtime build
	// produced (no home, a home that would not bind, several machines holding
	// the child's cwd). They ride SpawnResponseData.Warnings back to the caller
	// and are logged here at WARN, which is how a PARENTED spawn's warnings
	// become visible at all: agent_spawn's tool result carries none.
	var runner child.Runner
	if !localClaude {
		runner, err = c.agentRunnerFor(ctx, req, childID, false, ownerName, owner.UserID, nil, forkFromNodeID, nil, &spawnWarnings)
		if errors.Is(err, childstore.ErrNameTaken) {
			return protocol.SpawnResponseData{}, &connectapi.ControllerError{Code: protocol.ErrAlreadyExists,
				Message: fmt.Sprintf("name %q was taken concurrently; retry", req.Name)}
		}
		if err != nil {
			if errors.Is(err, darajapool.ErrLaunchMayHaveStarted) {
				return protocol.SpawnResponseData{}, &connectapi.ControllerError{Code: protocol.ErrSpawnFailed, Message: fmt.Sprintf("child %s: remote launch may have started; inspect the retained child before retrying", childID), Err: err}
			}
			return protocol.SpawnResponseData{}, spawnRunnerError(err)
		}
	}

	if req.Kind == protocol.KindClaude {
		if bin, err = resolveClaudeBinaryIfNeeded(req, runner); err != nil {
			return protocol.SpawnResponseData{}, &connectapi.ControllerError{
				Code:    protocol.ErrSpawnFailed,
				Message: "spawn plan: " + err.Error(),
			}
		}
	}

	spec := child.SpawnSpec{
		ChildID:     childID,
		Cwd:         req.Cwd,
		PiBinary:    bin,
		Argv:        argv,
		Env:         env,
		EnvOverride: req.EnvOverride,
		Provider:    prov,
		Runner:      runner,
	}
	claudeGen := c.installChildHooks(&spec, req.Kind)

	if runner != nil {
		// The agent kind's argv is parsed into RuntimeOptions above, not
		// executed; leave PiBinary/Argv empty so nothing accidentally execs it.
		spec.PiBinary = ""
		spec.Argv = nil
	}

	now := time.Now()

	ch, err := child.Spawn(ctx, spec)
	if err != nil {
		c.wsLabelsMu.Lock()
		retained := c.wsLabels[childID].darajaIntent != nil
		c.wsLabelsMu.Unlock()
		if retained {
			return protocol.SpawnResponseData{}, &connectapi.ControllerError{Code: protocol.ErrSpawnFailed, Message: fmt.Sprintf("child %s: remote launch may have started; inspect the retained child before retrying", childID), Err: err}
		}
		return protocol.SpawnResponseData{}, &connectapi.ControllerError{
			Code:    protocol.ErrSpawnFailed,
			Message: err.Error(),
		}
	}
	// The instance now exists, so its launch generation has an owner: the exit
	// path retires THIS generation, never whatever is current when it runs.
	spawning = ch
	if localClaude {
		// The launch succeeded: remember the selection it actually ran with,
		// so an abort restart never lists again to rebuild it and a stored
		// edit is compared with what really runs. The routed path records the
		// same thing inside claudeRunnerWithContext.
		c.noteClaudeLaunch(childID, &req)
	}
	if localPinGeneration != "" {
		c.confirmPinLaunch(childID, localPinGeneration, false)
	}
	c.claudeDeliveries.attach(ch, claudeGen)

	// Register the child in the ChildManager immediately after spawn, so any
	// watcher of the spawned announcement (below) finds the child ready in
	// the manager. monitorChild is still started after Idle().
	c.cm.Add(childID, ch)

	// Build initial labels: user-supplied labels (already validated) plus
	// static auto-labels. Model/provider labels are added after Idle() in
	// activateLiveChild once pi reports its resolved model.
	initLabels := newChildLabels(req, ownerName, labelFacts)
	initLabels["rafiki/pid"] = strconv.Itoa(ch.PID())
	// Merge the binding spawnAgentRuntimeOptions made before this record existed.
	// A binding made AFTER it exists goes straight to the store — see NoteBinding.
	//
	// Guarded on non-empty rather than written unconditionally: a claude
	// child's daraja binding (stashDarajaBinding) has no workspaceID at all —
	// claude has no workspace concept — and writing rafiki/workspace="" would
	// be misleading noise on every daraja-hosted claude child. Every fundi
	// tool-binding call into this stash always sets workspaceID/executorID/
	// mode, so this guard is a no-op for that path.
	if wl, ok := c.takeWorkspaceLabels(childID); ok {
		if wl.workspaceID != "" {
			initLabels["rafiki/workspace"] = wl.workspaceID
		}
		if wl.executorID != "" {
			initLabels["rafiki/executor"] = wl.executorID
		}
		if wl.mode != "" {
			initLabels["rafiki/workspace-mode"] = wl.mode
		}
		if wl.executorState != "" {
			initLabels["rafiki/executor-state"] = wl.executorState
		}
		// The home executor resolved before this record existed: durable from
		// the child's first moment, so a resume rebuilds the same home.
		if wl.homeExecutorID != "" {
			initLabels[homeExecutorLabel] = wl.homeExecutorID
		}
		if wl.darajaIntent != nil {
			initLabels[darajaNoticeLaunchLabel] = wl.darajaIntent.Labels[darajaNoticeLaunchLabel]
		}
		if wl.pgid != 0 {
			initLabels["rafiki/daraja-pgid"] = strconv.Itoa(int(wl.pgid))
		}
	}
	// Read before the map is handed to the store: the session keeps initLabels
	// itself, and a child's first frames write labels into it concurrently.
	attemptedRemoteLaunch := initLabels[darajaNoticeLaunchLabel] != ""

	var project *childstore.WorkspaceProjectContext
	if req.Kind == protocol.KindFundi {
		if bound := c.boundExecutorFor(childID); bound != nil {
			project = bound.workspaceProject()
		}
	}

	// FIX 5: Insert a minimal record at StatusSpawning immediately after the
	// process is confirmed running. A crash between exec and Idle() would
	// otherwise leave an orphan pi process with no persisted record.
	sess := &childstore.Session{
		WorkspaceProject: project,
		ChildID:          childID,
		OwnerUserID:      owner.UserID,
		PID:              ch.PID(),
		Status:           protocol.StatusSpawning,
		Name:             req.Name,
		Cwd:              req.Cwd,
		Kind:             req.Kind,
		ConfigDir:        req.ConfigDir,
		Provider:         req.Provider,
		Model:            req.Model,
		Thinking:         req.Thinking,
		StartedAt:        now,
		LastActivity:     now,
		Labels:           initLabels,

		NoSession:          req.NoSession,
		SessionDir:         req.SessionDir,
		ResumeSession:      req.ResumeSession,
		ForkSession:        req.ForkSession,
		Tools:              splitComma(req.Tools),
		NoTools:            req.NoTools,
		NoBuiltinTools:     req.NoBuiltinTools,
		Routing:            req.Routing,
		ForkFromNodeID:     forkFromNodeID,
		Extensions:         req.Extensions,
		NoExtensions:       req.NoExtensions,
		Skills:             req.Skills,
		NoSkills:           req.NoSkills,
		SkillsDirs:         req.SkillsDirs,
		MCPConfig:          req.MCPConfig,
		MCPServers:         req.MCPServers,
		NoMCP:              req.NoMCP,
		MCPChain:           req.MCPChain,
		HomeTools:          c.launchedHomeTools(childID, nil),
		PromptTemplates:    req.PromptTemplates,
		NoPromptTemplates:  req.NoPromptTemplates,
		Themes:             req.Themes,
		NoThemes:           req.NoThemes,
		NoContextFiles:     req.NoContextFiles,
		SystemPrompt:       req.SystemPrompt,
		AppendSystemPrompt: req.AppendSystemPrompt,
		Prefill:            req.Prefill,
		Verbose:            req.Verbose,
		PiBinary:           bin,
		ExtraArgs:          req.ExtraArgs,
		RecordRequests:     req.RecordRequests,
		ExecutorSelector:   req.ExecutorSelector,
		ExecutorSet:        req.Executors,
		SecretSet:          secretSet,
		ProviderKeys:       map[string]string(providerKeySel),
		SkipDerivedIndex:   req.SkipDerivedIndex,
		NotifyPolicy:       notifyPolicy,
		WorkspaceMode:      req.WorkspaceMode,
		// Resolved above, from the request-or-preset value; stored here so
		// resume and the MCP face read the decision rather than re-making it.
		WorkspaceTools: workspaceTools,
		// Resolved above, defaults included: nil stays nil (only reachable on a
		// row written before this feature, since spawn fills the defaults) and
		// a list is the selection. Nothing reads this row to re-resolve it.
		ClaudeMCPServers: claudeListValue(req.ClaudeMCPServers),
		ClaudeTools:      claudeListValue(req.ClaudeTools),
		MaxDepth:         grantedDepth(req, childDepthFor(c.st, req.ParentChildID), resolveAbsoluteDepthCeiling()),
		MaxCost:          grantedCost(req),
		MaxChildren:      grantedChildren(req),
	}
	c.st.Insert(sess)

	if err := c.writeRecord(childID); err != nil {
		// FIX 5's minimal row must exist before anything else: the lineage
		// walk cannot cross a MISSING intermediate row, so a lost initial
		// insert would hide a whole sub-subtree from its ancestor's spend.
		// With a persistence store configured, a failed insert REFUSES the
		// spawn and unwinds its runtime resources. The memory artifact is
		// left for age-gated housekeeping. A store-less controller keeps
		// the best-effort warn (there is no row to write in a DB-less test).
		if c.children != nil {
			// A name a sibling claimed between claimSiblingName and this
			// write is the ONE failure here the caller can fix by retrying,
			// so it is reported as a conflict rather than a spawn failure.
			if errors.Is(err, childstore.ErrNameTaken) {
				return protocol.SpawnResponseData{}, &connectapi.ControllerError{
					Code:    protocol.ErrAlreadyExists,
					Message: fmt.Sprintf("name %q was taken concurrently; retry", req.Name),
				}
			}
			return protocol.SpawnResponseData{}, fmt.Errorf("spawn %s: %w", childID, err)
		}
		slog.Warn("write state record (spawning)", "childId", childID, "error", err)
	}

	// Move only after the destination row exists, as the last fallible step
	// before commitment. A definite refusal goes through abortSpawn below.
	var moved []schedules.Job
	var adopted []string
	var carryErr error
	if req.AdoptChildrenFrom != "" || req.CarrySchedulesFrom != "" {
		moved, adopted, carryErr = c.commitSpawnContinuity(ctx, req, childID)
		if carryErr != nil && !errors.Is(carryErr, schedules.ErrMoveUncertain) {
			// An attempted remote launch keeps its inspectable intent, as in
			// abortSpawn. An ordinary rejected launch must not leave a live row.
			if !attemptedRemoteLaunch {
				if err := c.tombstoneChild(childID); err != nil {
					carryErr = errors.Join(carryErr, err)
				}
			}
			return protocol.SpawnResponseData{}, spawnContinuityError(req, childID, carryErr)
		}
	}

	if bound := c.boundExecutorFor(childID); bound != nil {
		bound.enableProjectPublication()
	}

	// The child's own row is written (or the daemon has no store to write to).
	// From here the spawn cannot be unwound, so its sandbox must NOT be: clear
	// the failure-path teardown armed above.
	committed = true
	sandboxOwnedChild = ""

	// Causality for the child's first turn, armed once the spawn is accepted:
	// a refused spawn returned above and leaves no link, and nothing after this
	// point fails a fresh spawn (activateLiveChild's fresh branch returns no
	// error). A caller that delivers an initial prompt gets the link back and
	// withdraws it if that prompt is refused. The child cannot open
	// a turn yet (its first prompt is delivered after Spawn returns), so the
	// link still precedes any event the turn publishes. A parent's open turn is
	// the cause when a coordinator spawned it; otherwise whatever span the
	// operator's request carried (a Connect server span, a CLI call, a
	// scheduler fire) is. With neither, the turn opens with trigger "unknown".
	spawnCause := c.spawnCause(ctx, req.ParentChildID)
	armed := c.trace.LinkNext(childID, spawnCause.sc, spawnCause.reason)
	if link != nil {
		*link = armed
	}

	// Assign the ledger row now that the child is admitted and registered.
	// Ordering is load-bearing: phase 05 refuses spawns for depth, cost and
	// concurrency, and every one of those refusals returns BEFORE this point,
	// so a refused spawn can never leave a row pointing at a child that never
	// started — no rollback, no compensating write.
	//
	// The assignment publishes on the SPAWNER's bus (ParentChildID), and
	// SpawnRequest.Task is honoured only under a parent: without one there is
	// no conversation the notice belongs to.
	if req.Task != "" && req.ParentChildID != "" && c.tasks != nil {
		assignCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		if _, err := c.tasksFor(req.ParentChildID).Assign(assignCtx, tasks.ChildLedger(taskOwner, req.ParentChildID), req.Task, childID); err != nil {
			// Best-effort, and deliberately not fatal: the child is already
			// running, and killing a healthy agent because a bookkeeping row
			// would not update trades a recoverable inconsistency for an
			// unrecoverable one. The warning is the record.
			slog.Warn("spawn: could not assign task to new child",
				"childId", childID, "task", req.Task, "error", err)
		} else {
			_, _ = c.st.SetLabels(childID, map[string]string{labelTaskHandle: req.Task}, nil)
		}
		cancel()
	}

	c.publishSpawnLineage(childID, req.ParentChildID, req.Name, req.Kind, adopted)

	// Post-Idle: name reconciliation, metadata update, status transition,
	// monitorChild start. Shared with the Resume/RespawnChild paths via
	// activateLiveChild (baseSnap==nil selects the Spawn-specific branch).
	// noSession/resumeSession/forkSession are unused by that branch (req is used
	// instead); pass zero values for clarity.
	res, err := c.activateLiveChild(childID, ch, bin, req, nil, false, "", "")
	if err != nil {
		return res, err
	}
	if carryErr != nil {
		// A lost COMMIT answer may mean the destination already owns the jobs.
		// Keep it inspectable and arm hints for the candidate rows: fireSchedule
		// re-reads their actual owner. Don't mutate their due times on a guess.
		for _, j := range moved {
			c.armSchedule(j)
		}
		return res, &connectapi.ControllerError{
			Code: protocol.ErrSpawnFailed, Message: fmt.Sprintf("child %s spawned, but switch state transfer could not be confirmed; inspect both children before retrying", childID), Err: carryErr,
		}
	}
	if len(moved) != 0 {
		regCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		c.armRegisteredSchedules(regCtx, moved, false)
		cancel()
		c.refreshDisplayState(req.CarrySchedulesFrom)
		c.refreshDisplayState(childID)
	}
	// The spawn-time warnings, on the response the caller reads and in this
	// daemon's log. Logged HERE rather than where each is produced so a
	// parented spawn (whose tool result carries no warnings) still leaves a
	// WARN naming the child behind it.
	lateSpawnWarnings := c.warningsCopy(&spawnWarnings)
	res.Warnings = append(res.Warnings, lateSpawnWarnings...)
	for _, w := range lateSpawnWarnings {
		slog.Warn("spawn warning", "child", childID, "warning", w)
	}
	return res, nil
}

func (c *Controller) publishSpawnLineage(childID, parentID, name, kind string, adopted []string) {
	// Announce the spawn. Published on the SPAWNED child's bus, not the
	// parent's, so child_id and the delivery bus agree -- a subtree subscriber
	// sees it because the child is in the subtree, and every subject predicate
	// stays free of a lifecycle special case.
	c.publishEvent(childID, &rafikiv1.Event{
		ChildId: childID,
		Ts:      timestamppb.Now(),
		Payload: &rafikiv1.Event_ChildSpawned{ChildSpawned: &rafikiv1.ChildSpawned{
			ChildId:  childID,
			ParentId: parentID,
			Name:     name,
			// The kind is known here and immutable afterwards, so the event that
			// introduces the row carries it: a client that only learned it from
			// ListChildren showed a Kind-less row until the next re-list.
			Kind:            kind,
			AdoptedChildIds: adopted,
		}},
	})
}

// activateLiveChild handles the post-spawn registration sequence. It waits for
// the child to become idle, resolves provider/model from metadata, and then
// takes one of two paths based on whether baseSnap is nil.
//
// Fresh Spawn (baseSnap == nil): the caller has already inserted a
// StatusSpawning session, called cm.Add, and announced the spawn.
// This method performs name reconciliation (if req.Name is set), updates the
// existing session with post-Idle metadata, persists a record, emits the
// spawning→idle status transition, and starts monitorChild.
//
// Resume / RespawnChild (baseSnap != nil): the caller has already deleted the
// old exited session. noSession/resumeSession/forkSession are the session-
// continuity fields that differ between the two callers. This method builds
// the full Session from baseSnap with those overrides, inserts it, calls
// cm.Add, persists a record, announces the spawn, and starts monitorChild.
func (c *Controller) activateLiveChild(
	childID string,
	ch *child.Child,
	piBin string,
	req protocol.SpawnRequest,
	baseSnap *childstore.Snapshot,
	noSession bool,
	resumeSession string,
	forkSession string,
) (protocol.SpawnResponseData, error) {
	c.sessionIDEnded.Delete(childID)
	c.clearExpected.Delete(childID)
	if baseSnap != nil {
		c.fleet.launch(spawnKindLabel(baseSnap.Kind))
	} else {
		c.fleet.launch(spawnKindLabel(req.Kind))
	}
	stalled := false
	select {
	case <-ch.Idle():
	case <-ch.Done():
	case <-time.After(c.startupProbeWait()):
		stalled = true
		slog.Warn("child did not become idle after spawn", "childId", childID)
	}

	meta := ch.Metadata()
	now := time.Now()

	if baseSnap == nil {
		// Fresh Spawn path. Perform name reconciliation before reading final
		// metadata so the returned SessionName reflects any rename.
		//
		// kind=script is excluded with claude: the reconciliation writes a
		// set_session_name frame to the child's stdin, and a script child has
		// no stdin protocol — the frame would be dropped by the provider (and
		// the rename could never apply anyway). The name the spawn asked for
		// is recorded on the row at insert time.
		if !stalled && req.Kind != protocol.KindClaude && req.Kind != protocol.KindScript && req.Name != "" && meta.SessionName != req.Name {
			renameID := "controller-rename-1"
			frame := []byte(fmt.Sprintf(`{"type":"set_session_name","id":%q,"name":%q}`, renameID, req.Name))
			if err := ch.Send(frame); err == nil {
				deadline := time.Now().Add(5 * time.Second)
				for time.Now().Before(deadline) {
					if ch.Metadata().SessionName == req.Name {
						break
					}
					time.Sleep(20 * time.Millisecond)
				}
				if ch.Metadata().SessionName != req.Name {
					slog.Warn("set_session_name timed out", "childId", childID, "want", req.Name)
				}
			}
			meta = ch.Metadata()
		}

		provider, model := splitModel(meta.Model)
		if provider == "" {
			provider = req.Provider
		}
		if model == "" {
			model = req.Model
		}

		// Update the StatusSpawning session inserted before Idle() with the
		// session metadata that is only available after pi responds.
		_ = c.st.Update(childID, func(s *childstore.Session) {
			s.SessionID = meta.SessionID
			s.SessionFile = meta.SessionFile
			s.Provider = provider
			s.Model = model
			// Update model auto-labels now that pi has reported the resolved model.
			if s.Labels == nil {
				s.Labels = make(map[string]string)
			}
			if provider != "" {
				s.Labels["rafiki/provider"] = provider
			} else {
				delete(s.Labels, "rafiki/provider")
			}
			if model != "" {
				s.Labels["rafiki/model"] = model
			} else {
				delete(s.Labels, "rafiki/model")
			}
		})
		if err := c.writeRecord(childID); err != nil {
			slog.Warn("write state record (after idle)", "childId", childID, "error", err)
		}
		// Emit the spawning→idle transition — by draining what the child
		// actually recorded, not by asserting the pair, so this cannot disagree
		// with the state machine. handleStatusChange also fixes the byStatus
		// index that Insert left at StatusSpawning.
		//
		// Draining HERE, before monitorChild starts, is what keeps the status
		// visible in the store by the time Spawn returns.
		//
		// The old `if !stalled` guard is gone because the drain emits exactly
		// what the state machine recorded, which is right in BOTH stalled cases:
		//
		//   - Nothing was recorded (the usual stall: the child answered nothing).
		//     The drain emits nothing and the record stays spawning, as before.
		//   - Something WAS recorded despite the stall. This is reachable: for pi
		//     only response.get_state sets FirstResponse, while agent_start
		//     transitions to streaming unconditionally — so a child that streams
		//     without ever answering the readiness probe is stalled AND has
		//     recorded spawning→streaming. Emitting it is the fix, not a
		//     regression: the old guard suppressed that event, and monitorChild's
		//     initial `lastStatus := ch.Status()` sample already read streaming,
		//     so the store sat at spawning for the child's whole life.
		//
		// A child that reaches idle just after the timeout expires is likewise
		// now reported correctly rather than left as spawning.
		c.drainChildStatus(childID, ch)
		if stalled {
			c.noticeStartupProbeTimeout(childID, ch)
		}

		c.syncWorkerSilence(childID, ch, ch.Status())
		go c.monitorChild(childID, ch)

		return protocol.SpawnResponseData{
			ChildID:     childID,
			SessionID:   meta.SessionID,
			SessionFile: meta.SessionFile,
			Model:       joinModel(provider, model),
		}, nil
	}

	// Resume / RespawnChild path.
	snap := *baseSnap
	provider, model := splitModel(meta.Model)
	if provider == "" {
		provider = snap.Provider
	}
	if model == "" {
		model = snap.Model
	}

	// Discard the transitions the new process made while starting up, rather than
	// emitting them — and do it BEFORE the ch.Status() read that populates the
	// record below. This path inserts its record already post-idle, so no
	// subscriber ever saw the resumed child as spawning, and announcing
	// spawning→idle after the spawned announcement below would describe a
	// transition none of them could have observed.
	//
	// The ORDER is the point: draining after the Status() read leaves a window
	// where a transition landing in between is both discarded AND absent from
	// the inserted record — the store would say idle while the state machine
	// said streaming, with no event to correct it until the next transition.
	// Draining first means anything that arrives after it stays queued, wakes
	// monitorChild, and is delivered. Practically unreachable (a just-resumed pi
	// child emits nothing unprompted) but it is the same class of bug as the one
	// this queue exists to fix.
	//
	// This is the one place a transition is deliberately dropped, and it drops
	// nothing a consumer is owed.
	ch.DrainTransitions()

	// Recompute auto-labels from the snapshot's user labels with fresh pid/model.
	resumeLabels := copyLabels(snap.Labels)
	if resumeLabels == nil {
		resumeLabels = make(map[string]string)
	}
	resumeLabels["rafiki/cwd"] = snap.Cwd
	resumeLabels["rafiki/pid"] = strconv.Itoa(ch.PID())
	resumeLabels["rafiki/kind"] = spawnKindLabel(snap.Kind)
	delete(resumeLabels, "rafiki/session-error")
	delete(resumeLabels, darajaStateLabel)
	delete(resumeLabels, darajaExitConfirmedLabel)
	delete(resumeLabels, childstore.DarajaIntentLabel)
	if snap.ConfigDir != "" {
		resumeLabels["rafiki/config_dir"] = snap.ConfigDir
	}
	if provider != "" {
		resumeLabels["rafiki/provider"] = provider
	} else {
		delete(resumeLabels, "rafiki/provider")
	}
	if model != "" {
		resumeLabels["rafiki/model"] = model
	} else {
		delete(resumeLabels, "rafiki/model")
	}

	// A claude child is silent until prompted, so a freshly resumed process has
	// reported no session id yet. Keep the one it was resumed from: the next
	// relaunch before the first turn would otherwise have no --resume token and
	// start a brand-new conversation under the same child.
	sessionID := meta.SessionID
	if sessionID == "" || snap.Labels[claudeCutOpLabel] != "" {
		sessionID = snap.SessionID
	}

	sess := &childstore.Session{
		ChildID:            childID,
		OwnerUserID:        snap.OwnerUserID,
		PID:                ch.PID(),
		Name:               snap.Name,
		Cwd:                snap.Cwd,
		Kind:               snap.Kind,
		ConfigDir:          snap.ConfigDir,
		Provider:           provider,
		Model:              model,
		Thinking:           snap.Thinking,
		SessionID:          sessionID,
		SessionFile:        meta.SessionFile,
		Status:             ch.Status(),
		StartedAt:          now,
		LastActivity:       now,
		NoSession:          noSession,
		SessionDir:         snap.SessionDir,
		ResumeSession:      resumeSession,
		ForkSession:        forkSession,
		Labels:             resumeLabels,
		Tools:              snap.Tools,
		NoTools:            snap.NoTools,
		NoBuiltinTools:     snap.NoBuiltinTools,
		Routing:            snap.Routing,        // resolved ONCE at the original spawn; never re-resolved
		ForkFromNodeID:     snap.ForkFromNodeID, // same rule: the fork edge never moves
		Extensions:         snap.Extensions,
		NoExtensions:       snap.NoExtensions,
		Skills:             snap.Skills,
		NoSkills:           snap.NoSkills,
		SkillsDirs:         snap.SkillsDirs,
		MCPConfig:          snap.MCPConfig,
		MCPServers:         snap.MCPServers,
		NoMCP:              snap.NoMCP,
		MCPChain:           mcpChainForRow(snap),
		HomeTools:          c.launchedHomeTools(childID, snap.HomeTools),
		PromptTemplates:    snap.PromptTemplates,
		NoPromptTemplates:  snap.NoPromptTemplates,
		Themes:             snap.Themes,
		NoThemes:           snap.NoThemes,
		NoContextFiles:     snap.NoContextFiles,
		SystemPrompt:       snap.SystemPrompt,
		AppendSystemPrompt: snap.AppendSystemPrompt,
		Prefill:            snap.Prefill,
		Verbose:            snap.Verbose,
		PiBinary:           piBin,
		ExtraArgs:          snap.ExtraArgs,
		RecordRequests:     snap.RecordRequests,
		ExecutorSelector:   snap.ExecutorSelector,
		// Read back verbatim: nil stays a legacy row, empty stays "addresses nothing".
		ExecutorSet:      snap.ExecutorSet,
		SecretSet:        snap.SecretSet,
		ProviderKeys:     copyProviderKeysMap(snap.ProviderKeys),
		SkipDerivedIndex: snap.SkipDerivedIndex,
		NotifyPolicy:     snap.NotifyPolicy,
		ContextWarning:   snap.ContextWarning,
		WorkspaceMode:    snap.WorkspaceMode,
		// Read back, never re-resolved: dropping it here persists native mode, and
		// the MCP face then stops serving the replacements for built-ins the
		// child's argv still disallows.
		WorkspaceTools: snap.WorkspaceTools,
		// Read back verbatim, nil staying nil: a nil list is a row written
		// before this feature, and a resume must not invent a choice for it.
		ClaudeMCPServers: copyClaudeListValue(snap.ClaudeMCPServers),
		ClaudeTools:      copyClaudeListValue(snap.ClaudeTools),
		MaxDepth:         snap.MaxDepth,
		MaxCost:          snap.MaxCost,
		MaxChildren:      snap.MaxChildren,
	}
	// Replace the old exited entry HERE, not back in Resume/RespawnChild
	// before the Idle() wait above. Deleting there left the child absent from
	// the store — and so from every list and get — for
	// as long as the new process took to answer, up to activateLiveChild's
	// full 5s stall timeout. That hole is reached on every daemon restart now
	// that recovery auto-resumes children, and it made a recovered child
	// vanish from `rafiki list` while it was in fact starting fine.
	//
	// Deleting immediately before the Insert keeps the original property that
	// motivated the late delete (a FAILED spawn returns before this point and
	// leaves the exited record intact) while closing the window: the store
	// goes from the old record straight to the new one. snap is a copy taken
	// before the spawn, so nothing here reads what Delete removes. The Delete
	// is still needed rather than relying on Insert's overwrite because the
	// secondary byName/byCwd/byStatus buckets are keyed by the OLD values.
	c.jobExitMu.Lock()
	// Resume can reach activation without a successful lease acquisition.
	// Carry the current loss marker across replacement, serializing with
	// trackLease so a successful acquisition clears it on either session.
	c.heldLeasesMu.Lock()
	current, hasCurrent := c.st.Get(childID)
	leaseLost := current.LastRetryError == leaseLostReason
	if leaseLost {
		sess.LastRetryError = leaseLostReason
	}
	// A settings edit that landed while the resume ran has already updated the
	// row this replacement replaces. Keep its stored claude tool selection
	// rather than reverting it to the snapshot the resume started from, so the
	// relaunch check sees the edit and applies it next.
	if hasCurrent {
		sess.ClaudeMCPServers = copyClaudeListValue(current.ClaudeMCPServers)
		sess.ClaudeTools = copyClaudeListValue(current.ClaudeTools)
	}
	c.st.Delete(childID)
	c.st.Insert(sess)
	c.cm.Add(childID, ch)
	c.heldLeasesMu.Unlock()
	fallbacks := c.claimJobNoticeFallbacksLocked(childID)
	c.jobExitMu.Unlock()
	// The replacement can receive job notices now. Do not wait for a durable
	// retry (which may still be blocked in the store) or the resume's writes.
	for _, flight := range fallbacks {
		c.pushJobExitFallback(flight)
	}

	if !leaseLost {
		if err := c.writeRecord(childID); err != nil {
			slog.Warn("write state record", "childId", childID, "error", err)
		}
	}

	// Announce the resumed/respawned child. Published on the SPAWNED child's
	// bus, not the parent's, so child_id and the delivery bus agree -- a
	// subtree subscriber sees it because the child is in the subtree, and every
	// subject predicate stays free of a lifecycle special case.
	c.publishEvent(childID, &rafikiv1.Event{
		ChildId: childID,
		Ts:      timestamppb.Now(),
		Payload: &rafikiv1.Event_ChildSpawned{ChildSpawned: &rafikiv1.ChildSpawned{
			ChildId:  childID,
			ParentId: snap.Labels[childstore.LabelParent],
			Name:     snap.Name,
			// A resume re-announces the same child, and its kind never changes;
			// carrying it keeps a client that re-learned the row from a
			// reconnect from having to wait for a re-list to know it. req.Kind,
			// not snap.Kind: a row written before the empty-kind default existed
			// carries "" in its snapshot, and the resolved kind rides the request
			// (see the resume path's req.Kind assignment).
			Kind: req.Kind,
		}},
	})

	if stalled {
		c.noticeStartupProbeTimeout(childID, ch)
	}
	c.releaseVolatileSettles(childID)
	c.syncWorkerSilence(childID, ch, ch.Status())
	go c.monitorChild(childID, ch)
	// Pending peer rows, including any a previous daemon accepted, go out once
	// the target is live here.
	c.kickPeerInbox(childID)

	return protocol.SpawnResponseData{
		ChildID:     childID,
		SessionID:   sessionID,
		SessionFile: meta.SessionFile,
		Model:       joinModel(provider, model),
	}, nil
}

// resumeRequestFromSnapshot rebuilds a SpawnRequest from an exited child's
// snapshot. The resume token differs by kind: pi re-opens its session file via
// --session <path> (ResumeSession=SessionFile); claude re-attaches its stored
// conversation via --resume <id> (ResumeSession=SessionID).
func resumeRequestFromSnapshot(snap childstore.Snapshot, apiKey string) protocol.SpawnRequest {
	req := protocol.SpawnRequest{
		Kind:           snap.Kind,
		ConfigDir:      snap.ConfigDir,
		Name:           snap.Name,
		Cwd:            snap.Cwd,
		Provider:       snap.Provider,
		Model:          snap.Model,
		Thinking:       snap.Thinking,
		APIKey:         apiKey,
		NoSession:      snap.NoSession,
		SessionDir:     snap.SessionDir,
		ForkSession:    snap.ForkSession,
		Tools:          strings.Join(snap.Tools, ","),
		NoTools:        snap.NoTools,
		NoBuiltinTools: snap.NoBuiltinTools,
		Routing:        snap.Routing, // resolved ONCE at the original spawn; resume never re-resolves
		Extensions:     snap.Extensions,
		NoExtensions:   snap.NoExtensions,
		Skills:         snap.Skills,
		NoSkills:       snap.NoSkills,
		SkillsDirs:     snap.SkillsDirs,
		MCPConfig:      snapshotMCPConfigPath(snap),
		MCPServers:     snap.MCPServers,
		NoMCP:          snap.NoMCP,
		// The stored chain, or for a legacy row the chain derived once from its
		// fields and extra_args; resume and respawn never re-resolve selection.
		MCPChain:           mcpChainForRow(snap),
		PromptTemplates:    snap.PromptTemplates,
		NoPromptTemplates:  snap.NoPromptTemplates,
		Themes:             snap.Themes,
		NoThemes:           snap.NoThemes,
		NoContextFiles:     snap.NoContextFiles,
		SystemPrompt:       snap.SystemPrompt,
		AppendSystemPrompt: snap.AppendSystemPrompt,
		Prefill:            snap.Prefill,
		Verbose:            snap.Verbose,
		PiBinary:           snap.PiBinary,
		ExtraArgs:          snap.ExtraArgs,
		ExecutorSelector:   snap.ExecutorSelector,
		Executors:          snap.ExecutorSet,
		// The stored secret set, read back verbatim: a resume never re-resolves
		// it, so nothing here consults the preset or the parent again. The
		// pointer form keeps the tri-state, so a legacy nil row stays "the field
		// was absent" rather than becoming an explicit empty set.
		Secrets: secretSetPtr(snap.SecretSet),
		// The stored provider-key selection, carried verbatim across resume and
		// respawn: neither re-resolves it. nil versus empty stays distinct.
		ProviderKeys: copyProviderKeysMap(snap.ProviderKeys),
		// The child's persisted home executor, carried into the request so home
		// resolution REPRODUCES it exactly rather than re-running the rules and
		// landing the child on a different machine than the one its cwd and
		// CLAUDE.md came from. It is the only durable record of the home: the
		// in-memory binding dies with the daemon.
		//
		// rafiki/executor is the fallback for a child that predates
		// rafiki/home-executor (or started unbound and bound lazily): that label
		// names the HOME binding's executor, because NoteBinding is the only
		// writer of the three binding labels and only the home binding calls it.
		// Without the fallback a legacy child re-runs rules 2–5 and can land
		// somewhere other than its recorded machine.
		HomeExecutor:     persistedHomeLabel(snap.Labels),
		SkipDerivedIndex: snap.SkipDerivedIndex,
		Notify:           snap.NotifyPolicy,
		WorkspaceMode:    snap.WorkspaceMode,
		// The mode resolved at spawn, read back off the row: resume must never
		// re-resolve it through a preset, which may have been edited since.
		WorkspaceTools: snap.WorkspaceTools,
		// The claude tool selection resolved at spawn, read back off the row the
		// same way: nil stays nil (a row from before this feature, which
		// launches unchanged), a list stays present, empty included.
		ClaudeMCPServers: claudeListPtr(snap.ClaudeMCPServers),
		ClaudeTools:      claudeListPtr(snap.ClaudeTools),
		RecordRequests:   snap.RecordRequests,
		MaxDepth:         &snap.MaxDepth,
		MaxCost:          &snap.MaxCost,
		MaxChildren:      &snap.MaxChildren,
	}
	if snap.Kind == protocol.KindClaude {
		req.ResumeSession = snap.SessionID
	} else {
		req.ResumeSession = snap.SessionFile
	}
	if snap.Kind == protocol.KindFundi {
		// The fundi kind carries its provider inside the model id and
		// resolveSpawnPlan rejects a separate Provider outright - but the
		// snapshot stores the two halves split, because splitModel took them
		// apart at spawn time. Rejoin them or resume fails for every
		// agent-kind child.
		//
		// ResumeSession stays empty on purpose: an agent child has no pi
		// session file to reopen. It reattaches its stored conversation by
		// external ref instead - `rafikid agent --ref` defaults to
		// $RAFIKI_CHILD_ID, and resume reuses the same childID, so the
		// conversation is found without a resume token.
		req.Provider = ""
		req.Model = joinModel(snap.Provider, snap.Model)
	}
	return req
}

var errClaudeResumeTokenMissing = errors.New("captured Claude history has no resume token")

// checkClaudeResumeToken refuses a claude resume that would start a brand-new
// session under a child that already has captured history. A claude child
// resumes by --resume <session id>; with no id there is nothing to name, claude
// starts fresh, and its first request lands in the old child's conversation
// (the capture layer cannot tell the two histories apart). hasHistory is
// whether the child already has a captured conversation — a child that never
// reached a turn has none and resumes fresh harmlessly.
func checkClaudeResumeToken(snap childstore.Snapshot, hasHistory bool) error {
	if snap.Kind != protocol.KindClaude || snap.SessionID != "" || !hasHistory {
		return nil
	}
	return &connectapi.ControllerError{
		Code: protocol.ErrNotResumable,
		Err:  errClaudeResumeTokenMissing,
		Message: "claude child has a captured conversation but no recorded session id, so a resume would " +
			"start a new session inside the old conversation; forget it and spawn a new child instead",
	}
}

// childClaimSet excludes lifecycle operations that act on an exited child.
// Resume and RespawnChild replace the snapshot after launching a process;
// Close and CloseAllExited tombstone and remove it. Neither operation may
// run on a snapshot the other is about to replace or delete. Stopped-row
// reconciliation also claims the ID before it releases assignments.
//
// A map[string]*sync.Mutex was considered and rejected: entries would have to
// live forever, because a mutex can never be safely deleted while another
// goroutine might be about to Lock it — so the map would grow by one entry
// for every childID ever resumed or respawned over the daemon's lifetime.
// A claim set instead only ever holds entries for IDs currently in flight:
// membership *is* the state, so release (delete) is always safe — "absent"
// and "never claimed" are indistinguishable to any other goroutine, so a
// delete can never race with a concurrent locker the way freeing a live
// mutex could. The set's size is bounded by concurrently in-flight
// lifecycle operations, not by history.
//
// The mutex here is a leaf lock: every method takes it, does an O(1) map
// operation, and releases it before returning. It is never held while
// calling into c.st, c.cm, or child.Spawn, so it cannot participate in any
// lock-ordering cycle with the store, ChildManager, or connsMu.
type childClaimSet struct {
	mu  sync.Mutex
	ids map[string]bool // true only when sends may queue for a relaunch
}

// tryClaim attempts to claim id for the calling goroutine. It returns true
// iff this call now has exclusive ownership of id; a false return means
// another lifecycle operation for the same id is already in flight and the
// caller must not proceed (report a clear error to its caller instead of
// blocking — blocking would just turn a client bug/retry into a hang for the
// duration of a spawn).
func (s *childClaimSet) tryClaim(id string) bool {
	return s.claim(id, true)
}

func (s *childClaimSet) tryClaimStopped(id string) bool {
	return s.claim(id, false)
}

func (s *childClaimSet) claim(id string, relaunch bool) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ids == nil {
		s.ids = make(map[string]bool)
	}
	if _, busy := s.ids[id]; busy {
		return false
	}
	s.ids[id] = relaunch
	return true
}

// release relinquishes a claim taken by tryClaim. Must be called exactly
// once per successful tryClaim, on every return path — callers use `defer`
// immediately after a successful tryClaim so release runs on every error
// return and on panic unwind, never just the success path.
func (s *childClaimSet) release(id string) {
	s.mu.Lock()
	delete(s.ids, id)
	s.mu.Unlock()
}

// relaunching reports whether id has a resume/respawn in flight. The stored
// snapshot reads exited for the child's whole claimed window (recoverOne, and
// Resume/RespawnChild's own check-then-act sequence, both write that status
// before the claim is taken and only replace it once the new engine is fully
// live) — so this is what lets a caller tell "exited" from "about to be
// live again" apart. See validateSendTarget's use.
func (s *childClaimSet) relaunching(id string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.ids[id]
}

// resumeOwnerUserID resolves the owner's user id for a resumed child.
//
// snap.OwnerUserID is authoritative when present: it was written at the
// child's original spawn by a daemon new enough to carry the column, and the
// upsert's COALESCE keeps it alive across later resume upserts. Older rows
// carry only the owner's USERNAME in Labels["owner"] — resolved through the
// users store here, active rows only, because a tombstone must never receive
// an attribution (see users.Store.LookupUsername).
//
// A failed resolution is NOT fatal: this is a best-effort recovery of a name
// an older daemon wrote, and refusing a resume over attribution would trade a
// working child for a bookkeeping field. The child continues unattributed,
// exactly the shape an anonymous spawn has always been. The same resolution
// feeds quota_status (agentRuntimeOptionsFor), which is why a resumed child's
// quota_status returns real data after a daemon restart instead of always
// reporting "no data captured".
func (c *Controller) resumeOwnerUserID(ctx context.Context, childID string, snap childstore.Snapshot) string {
	if snap.OwnerUserID != "" {
		return snap.OwnerUserID
	}
	name := snap.Labels["owner"]
	if name == "" || c.users == nil {
		return ""
	}
	id, err := c.users.LookupUsername(ctx, name)
	if err != nil {
		if errors.Is(err, users.ErrNotFound) {
			slog.Warn("resume: owner label does not name an active user; continuing unattributed",
				"child", childID, "owner", name)
		} else {
			slog.Warn("resume: owner lookup failed; continuing unattributed",
				"child", childID, "owner", name, "error", err)
		}
		return ""
	}
	return id
}

// resolveUsernameToUserID resolves a username to a conversations.users id for
// the pymodule pushers' owner attribution, using the same users-store lookup
// resumeOwnerUserID performs (active rows only — a tombstone must never
// receive an attribution). It returns (id, found, err): found=false with a
// NIL error means the label names no active user (empty name, no store, or
// users.ErrNotFound) — the repo pusher reads that as the UNATTRIBUTED owner,
// the blob pusher as "push nothing". found=false with an ERROR means the
// store itself failed: a caller must skip on that, never read it as
// unattributed, or a store outage would hand anonymous sources to a user's
// executor.
func (c *Controller) resolveUsernameToUserID(ctx context.Context, username string) (string, bool, error) {
	if username == "" || c.users == nil {
		return "", false, nil
	}
	id, err := c.users.LookupUsername(ctx, username)
	if err != nil {
		if errors.Is(err, users.ErrNotFound) {
			return "", false, nil
		}
		return "", false, err
	}
	return id, true, nil
}

func (c *Controller) Resume(ctx context.Context, childID string, apiKey string) (protocol.SpawnResponseData, error) {
	resp, err := c.resumeInternal(ctx, childID, apiKey, false)
	if err == nil {
		// A manual resume re-arms the child's open jobs; an overdue recurring
		// job is skipped to its next future occurrence rather than firing a
		// catch-up burst.
		c.registerSchedules(ctx, childID, false)
	}
	return resp, err
}

// resumeClaimedWithAutoRecovery is the auto-recovery version of Resume: it
// sets AutoResume on the engine so the worker calls agentloop.Resume on
// startup (finalising any incomplete previous turn) before accepting inbound
// prompts. The caller already holds childID's claim (recoverOne, which claims
// before it starts the resume goroutine so the child never reads as plainly
// exited in between).
func (c *Controller) resumeClaimedWithAutoRecovery(ctx context.Context, childID string) (protocol.SpawnResponseData, error) {
	return c.resumeClaimed(ctx, childID, "", true)
}

// resumeInternal is the shared implementation of Resume and auto-recovery resume.
func (c *Controller) resumeInternal(ctx context.Context, childID string, apiKey string, autoResume bool) (protocol.SpawnResponseData, error) {
	// Claim childID for the whole check-then-act window below: from before
	// the exited-status check, through the child.Spawn fork, to after the
	// old exited record is replaced by activateLiveChild. See childClaimSet's
	// doc comment for why this is a set rather than a per-ID mutex, and for
	// the lock-ordering argument (this is always the outermost and
	// shortest-held lock in the call path).
	//
	// A losing concurrent caller gets ErrNotResumable immediately rather than
	// blocking: from its perspective the child genuinely is not resumable
	// right now (a lifecycle operation for it is already in flight), and blocking for the
	// duration of a spawn would just convert a client bug/retry into a
	// confusing hang instead of an actionable error.
	if !c.spawnClaims.tryClaim(childID) && (autoResume || !c.claimClaudeKillResume(ctx, childID)) {
		return protocol.SpawnResponseData{}, &connectapi.ControllerError{
			Code:    protocol.ErrNotResumable,
			Message: "child lifecycle operation already in progress: " + childID,
		}
	}
	defer c.spawnClaims.release(childID)
	if !autoResume {
		if handled, res, err := c.resumeFailedClaudeCut(ctx, childID, apiKey); handled {
			return res, err
		}
	}
	if err := c.checkCompactionOpen(ctx, childID, true); err != nil {
		return protocol.SpawnResponseData{}, err
	}
	return c.resumeClaimed(ctx, childID, apiKey, autoResume)
}

// resumeClaimed is resumeInternal's body for a caller that already holds
// childID's spawnClaims claim; it does not release it.
//
// The Vault token reopen is the LAST thing before the launch and is rolled back
// if the launch fails before the child is live: an attempted resume that returns
// an error is not the successful resume transition the design authorises, and
// reopening early (or on a candidate that is then refused) would remove the
// tombstone that keeps a late resolve from minting a credential for a dead
// child. See reopenVaultForRelaunch.
func (c *Controller) resumeClaimed(ctx context.Context, childID string, apiKey string, autoResume bool) (res protocol.SpawnResponseData, retErr error) {
	c.lineageBirth.RLock()
	defer c.lineageBirth.RUnlock()
	if claudeCompactionAvailable && c.claudeKillNeedsExactStop(childID) {
		if _, explicit := ctx.Value(resumeClaudeKillKey{}).(string); !explicit {
			return res, compactBusy()
		}
	}
	snap, ok := c.st.Get(childID)
	if !ok {
		return protocol.SpawnResponseData{}, &connectapi.ControllerError{
			Code:    protocol.ErrNotFound,
			Message: "child not found: " + childID,
		}
	}
	// A native thread child has nothing to resume: it is not a process but a
	// thread inside its parent's, so it comes back when its parent does (a
	// parent that re-enters the thread lands on this row again through
	// EnsureThreadChild, which re-idles it). Checked before the status test so
	// an exited subagent gets the actionable refusal, not "not resumable".
	if snap.Native {
		return protocol.SpawnResponseData{}, nativeSubagentRefusal(snap)
	}
	if snap.Status != protocol.StatusExited {
		return protocol.SpawnResponseData{}, &connectapi.ControllerError{
			Code:    protocol.ErrNotResumable,
			Message: "child is not exited (status: " + string(snap.Status) + ")",
		}
	}
	if err := c.checkRelaunchOpen(ctx, childID); err != nil {
		return protocol.SpawnResponseData{}, err
	}

	if err := ctx.Err(); err != nil {
		return protocol.SpawnResponseData{}, err
	}
	override, relaunching := ctx.Value(claudeRelaunchOverrideKey{}).(claudeRelaunchOverride)
	if relaunching {
		// The session the live process is on; "" launches without --resume. A
		// relaunch that names no model keeps the stored one.
		snap.SessionID = override.session
	}
	modelSwitch := relaunching && override.model != ""
	if modelSwitch {
		snap.Provider, snap.Model = splitModel(override.model)
	}
	// A relaunch starts the child's MCP view fresh: the first non-empty tool
	// list and its upstream clients belong to the previous launch.
	c.closeMCPGateway(childID)
	kind := snap.Kind
	if kind == "" {
		kind = protocol.KindFundi
	}
	if kind == protocol.KindScript {
		// A script's exit IS its result: re-running the pymodule from a resume
		// would silently start the work over, and the childstore row carries
		// no ScriptSpec to rebuild the spawn from anyway. Re-spawn it.
		return protocol.SpawnResponseData{}, &connectapi.ControllerError{
			Code:    protocol.ErrNotResumable,
			Message: "script children cannot be resumed: a script's exit is its result; spawn it again",
		}
	}

	if kind == protocol.KindClaude {
		// A recovered remote generation cannot safely resume as a local
		// subprocess if executor routing was disabled after its launch.
		if childstore.IsDaraja(snap.Labels) && !c.claudeExecutorRouted() {
			return protocol.SpawnResponseData{}, &connectapi.ControllerError{
				Code: protocol.ErrNotResumable, Message: "cannot resume an executor-hosted Claude child without executor routing",
			}
		}
		if snap.SessionID == "" {
			id, err := c.lookupChildConversation(ctx, snap)
			if err != nil {
				return protocol.SpawnResponseData{}, fmt.Errorf("look up Claude resume history: %w", err)
			}
			if err := checkClaudeResumeToken(snap, id != ""); err != nil {
				return protocol.SpawnResponseData{}, err
			}
		}
		// The row carries the mode RESOLVED at spawn and a resume never
		// re-resolves it, so this is the only place that notices a mode this
		// daemon can no longer serve — see workspaceToolsResumeRefusal.
		if refusal := c.workspaceToolsResumeRefusal(snap.Kind, snap.WorkspaceTools); refusal != "" {
			slog.Warn("resume refused: workspace tools mode cannot be served",
				"childId", childID, "workspaceTools", snap.WorkspaceTools)
			return protocol.SpawnResponseData{}, &connectapi.ControllerError{
				Code:    protocol.ErrNotResumable,
				Message: refusal,
			}
		}
		// A set is never re-resolved on resume, so this is the only place that
		// notices a child whose stored tools no longer pass through the daemon:
		// a native-mode claude child keeps its set on the row and can never use
		// it, so it is refused rather than relaunched with a promise it cannot
		// keep.
		if refusal := secretSetResumeRefusal(kind, snap.WorkspaceTools, snap.SecretSet); refusal != "" {
			slog.Warn("resume refused: secrets need rafiki workspace tools",
				"childId", childID, "workspaceTools", snap.WorkspaceTools)
			return protocol.SpawnResponseData{}, &connectapi.ControllerError{
				Code:    protocol.ErrNotResumable,
				Message: refusal,
			}
		}
		slog.Info("resuming claude child", "childId", childID, "resumeSession", snap.SessionID, "autoResume", autoResume)
	}

	artifact, err := c.loadMemoryBlock(ctx, childID)
	if err != nil {
		return protocol.SpawnResponseData{}, err
	}
	req := resumeRequestFromSnapshot(snap, apiKey)
	cut, cutLaunch := ctx.Value(claudeCutLaunchKey{}).(claudeCutLaunch)
	if cutLaunch {
		req.ResumeSession, req.ForkSession = "", ""
		req.NoSession = false
	}
	ownerUserID := c.resumeOwnerUserID(ctx, childID, snap)

	var resumeWarnings []string
	var localPinGeneration string
	env, vals := c.buildEnv(req, childID, c.socketPath, credentialOwnerUserID(ownerUserID, &snap), &resumeWarnings)
	if req.Kind == protocol.KindClaude && !c.claudeExecutorRouted() {
		req.MemoryBlock, req.SuppressRecallNudge = c.relaunchMemory(childID, artifact, ownerUserID, vals.MCPConfig != "", &resumeWarnings)
		localPinGeneration, err = c.stageLocalClaudePins(ctx, &req, childID, ownerUserID, vals.MCPConfig != "", true)
		if err != nil {
			return protocol.SpawnResponseData{}, spawnPinsError(err)
		}
		defer func() {
			if localPinGeneration != "" {
				c.retireUnsentPinLaunch(childID, localPinGeneration)
			}
		}()
	}
	// claudeEnv is only meaningful for the local-subprocess path — once
	// claudeRunner returns a non-nil daraja-backed Runner, child.Spawn never
	// reads spec.Env at all (see the "if runner != nil" branch below), so
	// building it for the executor-routed case is dead weight that invites a
	// future reader to think it does something.
	if kind == protocol.KindClaude && !c.claudeExecutorRouted() {
		env = append(env, claudeEnv(req.ConfigDir)...)
		// The launch machine is this daemon, so the stored selection resolves
		// into argv here, before the plan is built. An executor-routed child
		// resolves inside claudeRunnerWithContext once its executor is known.
		c.resolveClaudeLaunch(ctx, &req, childID, credentialOwnerUserID(ownerUserID, &snap), nil, &resumeWarnings)
	}

	req.CompactGuidance = req.Kind == protocol.KindClaude && c.compactions != nil
	bin, argv, prov, err := resolveSpawnPlan(req, childID, c.stateDir, vals)
	if err != nil {
		return protocol.SpawnResponseData{}, &connectapi.ControllerError{
			Code:    protocol.ErrSpawnFailed,
			Message: "spawn plan: " + err.Error(),
		}
	}

	// The owner was already attested at the child's original spawn (see
	// Spawn's ownerName computation) and lives on in snap.Labels; a resume
	// re-derives nothing, it reuses that value so chooseExecutor's admission
	// check (for an ExecutorSelector carried over from snap) sees the same
	// owner the executor's row was minted to admit. The owner's USER ID comes
	// from resumeOwnerUserID: snap.OwnerUserID when the row carries it, else
	// the Labels["owner"] username resolved through the users store — which
	// is what attributes the resumed conversation and feeds quota_status.
	// resumeWarnings collects the same NON-FATAL home-resolution diagnostics a
	// fresh spawn surfaces on SpawnResponseData.Warnings. Return them and
	// publish them for background recovery and response-less relaunches.
	var relaunch *vaultRelaunchToken
	if cutLaunch {
		// Managed runner construction sends the executor Launch RPC. Reopen
		// before it, not before child.Spawn wraps the already-live process.
		relaunch, err = c.reopenVaultForRelaunch(ctx, snap)
		if err != nil {
			return res, err
		}
	}
	defer func() { relaunch.rollbackOnFailure(&retErr) }()
	runner, err := c.agentRunnerFor(ctx, req, childID, autoResume, snap.Labels["owner"], ownerUserID, &snap, snap.ForkFromNodeID, artifact, &resumeWarnings)
	if err != nil {
		return protocol.SpawnResponseData{}, agentRunnerError(err)
	}
	daraja, _ := runner.(*darajaClaudeRunner)
	if daraja != nil {
		defer func() {
			if daraja.abortUnwrapped != nil {
				daraja.abortUnwrapped()
			}
		}()
	}
	if req.Kind == protocol.KindClaude {
		if bin, err = resolveClaudeBinaryIfNeeded(req, runner); err != nil {
			return protocol.SpawnResponseData{}, &connectapi.ControllerError{
				Code:    protocol.ErrSpawnFailed,
				Message: "spawn plan: " + err.Error(),
			}
		}
	}

	spec := child.SpawnSpec{
		ChildID:     childID,
		Cwd:         req.Cwd,
		PiBinary:    bin,
		Argv:        argv,
		Env:         env,
		EnvOverride: req.EnvOverride,
		Provider:    prov,
		Runner:      runner,
	}
	claudeGen := c.installChildHooks(&spec, req.Kind)
	if cutLaunch {
		if daraja == nil {
			return res, errors.New("compact: managed Claude runner required")
		}
		launch := daraja.LaunchID()
		ordinary := spec.OnMeta
		spec.OnMeta = func(md child.SnifferMetadata) {
			if _, held := c.compactionHeld(childID); held {
				if md.ClaudeInit {
					c.adoptClaudeCompactionInit(cut, launch, md.SessionID)
				}
				return
			}
			ordinary(md)
		}
	}
	if runner != nil {
		// The agent kind's argv is parsed into RuntimeOptions above, not
		// executed; leave PiBinary/Argv empty so nothing accidentally execs it.
		spec.PiBinary = ""
		spec.Argv = nil
	}

	// Every pure validation and refusal has run above this line. Reopen the
	// revoked token row now, immediately before the launch, and roll it back if
	// the launch fails before activateLiveChild makes the child live.
	if !cutLaunch {
		relaunch, err = c.reopenVaultForRelaunch(ctx, snap)
		if err != nil {
			return res, err
		}
	}

	ch, err := child.Spawn(ctx, spec)
	if err != nil {
		if claudeGen != 0 {
			c.claudeDeliveries.abandonGeneration(childID, claudeGen)
		}
		return protocol.SpawnResponseData{}, &connectapi.ControllerError{
			Code:    protocol.ErrSpawnFailed,
			Message: err.Error(),
		}
	}
	if kind == protocol.KindClaude && !c.claudeExecutorRouted() {
		c.noteClaudeLaunch(childID, &req)
	}
	if autoResume && kind == protocol.KindFundi {
		// The runner builds asynchronously. Don't register/persist an exit of
		// a replacement which never completed its bootstrap (e.g. DB/lease
		// refusal). Once bootstrap succeeds, the normal monitor owns exits.
		select {
		case <-ch.Idle():
		case <-ch.Done():
			// Idle may also be closed; a just-started engine can already
			// have reached a definitive turn failure (e.g. resume cap).
			select {
			case <-ch.Idle():
			default:
				_, _ = ch.Shutdown(0, 0) // close stdin of the exited runner
				return protocol.SpawnResponseData{}, errors.New("fundi recovery exited before bootstrap")
			}
		case <-ctx.Done():
			_, _ = ch.Shutdown(time.Second, time.Second)
			return protocol.SpawnResponseData{}, ctx.Err()
		}
	}

	if daraja != nil {
		daraja.bindWrapped()
		daraja.bindWrapped, daraja.abortUnwrapped = nil, nil
	}
	// The instance now exists, so its launch generation has an owner: the exit
	// path retires THIS generation, never whatever is current when it runs.
	if localPinGeneration != "" {
		c.confirmPinLaunch(childID, localPinGeneration, false)
		localPinGeneration = ""
	}
	c.claudeDeliveries.attach(ch, claudeGen)

	if modelSwitch {
		snap.Labels = copyLabels(snap.Labels)
		if snap.Labels == nil {
			snap.Labels = make(map[string]string)
		}
		snap.Labels["rafiki/model"] = snap.Model
		snap.Labels["rafiki/provider"] = snap.Provider
	}
	// activateLiveChild (baseSnap != nil path): waits for Idle, replaces the
	// old exited entry, builds the full Session from snap with Resume's
	// session-continuity values, inserts it,
	// adds to cm, persists, announces the spawn, starts monitorChild.
	res, err = c.activateLiveChild(childID, ch, bin, protocol.SpawnRequest{}, &snap,
		snap.NoSession, snap.SessionFile, snap.ForkSession)
	if err != nil {
		return res, err
	}
	// The child is live: its token row must stay reopened. From here an error
	// would be reported against a running child, so the rollback is disarmed
	// before anything else can fail.
	relaunch.commit()
	if cutLaunch {
		c.compactMu.Lock()
		cut.run.claude.replacement = ch
		c.compactMu.Unlock()
	}
	lateResumeWarnings := c.warningsCopy(&resumeWarnings)
	res.Warnings = append(res.Warnings, lateResumeWarnings...)
	c.publishRelaunchWarnings(childID, lateResumeWarnings)
	return res, nil
}

// RespawnChild kills the existing child (the caller must have already done so
// and waited for StatusExited) and starts a replacement with a session
// override. sessionPath controls session continuity:
//
//   - "" (empty): fresh pi session — no --session flag, pi creates a new one.
//   - non-empty: pi resumes that specific session file via --session <path>.
//
// All other spawn configuration is inherited from the child's persisted
// snapshot. The childID is preserved across the respawn. This is the
// implementation path for new_session and switch_session interception (spec §5.1).
//
// Shares Controller.spawnClaims with Resume: RespawnChild has the identical
// check-then-act-around-a-fork shape (read exited status, child.Spawn, then
// delete-and-replace the record), reached via a concurrent Send
// {new_session|switch_session} on the same childID (see
// handleInterceptedSend), and a shared claim set also blocks the cross-path
// case of a resume racing an intercepted respawn for the same exited
// childID. See childClaimSet's doc comment for the full rationale.
func (c *Controller) RespawnChild(ctx context.Context, childID, sessionPath string) (res protocol.SpawnResponseData, retErr error) {
	c.lineageBirth.RLock()
	defer c.lineageBirth.RUnlock()
	if !c.spawnClaims.tryClaim(childID) {
		return protocol.SpawnResponseData{}, &connectapi.ControllerError{
			Code:    protocol.ErrNotResumable,
			Message: "child lifecycle operation already in progress: " + childID,
		}
	}
	defer c.spawnClaims.release(childID)
	if err := c.checkCompactionOpen(ctx, childID, false); err != nil {
		return protocol.SpawnResponseData{}, err
	}

	snap, ok := c.st.Get(childID)
	if !ok {
		return protocol.SpawnResponseData{}, &connectapi.ControllerError{
			Code:    protocol.ErrChildNotFound,
			Message: "child not found: " + childID,
		}
	}
	if snap.Status != protocol.StatusExited {
		return protocol.SpawnResponseData{}, &connectapi.ControllerError{
			Code:    protocol.ErrNotResumable,
			Message: "child is not exited (status: " + string(snap.Status) + ")",
		}
	}

	if snap.Native {
		return protocol.SpawnResponseData{}, nativeSubagentRefusal(snap)
	}
	if err := c.checkRelaunchOpen(ctx, childID); err != nil {
		return protocol.SpawnResponseData{}, err
	}

	if snap.Labels[darajaInitialIntentLabel] == "true" || (childstore.IsDaraja(snap.Labels) && (snap.Kind != protocol.KindClaude || !c.claudeExecutorRouted())) {
		return protocol.SpawnResponseData{}, &connectapi.ControllerError{Code: protocol.ErrNotResumable, Message: "cannot respawn this remote child in the current runtime"}
	}
	// Reconstruct the same SpawnRequest Resume feeds to resolveSpawnPlan
	// (rather than a separately hand-built one) so every kind — not just
	// "pi" — resolves through the correct dispatch branch, and so no field
	// (e.g. Kind itself, agent's split Provider/Model) can drift between the
	// two respawn paths. Then apply RespawnChild's own session-continuity
	// override: fresh start (no --no-session, no --fork), sessionPath
	// non-empty adds --session <sessionPath>.
	artifact, err := c.loadMemoryBlock(ctx, childID)
	if err != nil {
		return protocol.SpawnResponseData{}, err
	}
	req := resumeRequestFromSnapshot(snap, "")
	ownerUserID := c.resumeOwnerUserID(ctx, childID, snap)
	req.NoSession = false
	req.ResumeSession = sessionPath
	req.ForkSession = ""

	kind := snap.Kind
	if kind == "" {
		kind = protocol.KindFundi
	}
	// Legacy rows written before the empty-kind default existed carry Kind
	// "" in their snapshot; resumeRequestFromSnapshot copies it verbatim.
	// agentRunner's switch has no case for "" — it would route a fundi argv
	// through the owner-less `rafikid fundi` subprocess path — so the
	// resolved default rides on the request too, mirroring Spawn.
	req.Kind = kind

	// A respawn relaunches from the row exactly as a resume does, so it owes
	// the same answer about a mode this daemon can no longer serve — see
	// workspaceToolsResumeRefusal.
	if refusal := c.workspaceToolsResumeRefusal(req.Kind, req.WorkspaceTools); refusal != "" {
		slog.Warn("respawn refused: workspace tools mode cannot be served",
			"childId", childID, "workspaceTools", req.WorkspaceTools)
		return protocol.SpawnResponseData{}, &connectapi.ControllerError{
			Code:    protocol.ErrNotResumable,
			Message: refusal,
		}
	}
	// Same rule for the stored secret set: a respawn never re-resolves it, so a
	// native-mode claude child carrying one is refused here too.
	if refusal := secretSetResumeRefusal(req.Kind, req.WorkspaceTools, snap.SecretSet); refusal != "" {
		slog.Warn("respawn refused: secrets need rafiki workspace tools",
			"childId", childID, "workspaceTools", req.WorkspaceTools)
		return protocol.SpawnResponseData{}, &connectapi.ControllerError{
			Code:    protocol.ErrNotResumable,
			Message: refusal,
		}
	}

	var respawnWarnings []string
	var localPinGeneration string
	c.closeMCPGateway(childID)
	env, vals := c.buildEnv(req, childID, c.socketPath, credentialOwnerUserID(ownerUserID, &snap), &respawnWarnings)
	if req.Kind == protocol.KindClaude && !c.claudeExecutorRouted() {
		req.MemoryBlock, req.SuppressRecallNudge = c.relaunchMemory(childID, artifact, ownerUserID, vals.MCPConfig != "", &respawnWarnings)
		localPinGeneration, err = c.stageLocalClaudePins(ctx, &req, childID, ownerUserID, vals.MCPConfig != "", true)
		if err != nil {
			return protocol.SpawnResponseData{}, spawnPinsError(err)
		}
		defer func() {
			if localPinGeneration != "" {
				c.retireUnsentPinLaunch(childID, localPinGeneration)
			}
		}()
	}
	// See Resume's identical guard: claudeEnv is dead weight once
	// claudeRunner returns a daraja-backed Runner (child.Spawn never reads
	// spec.Env in that case).
	if req.Kind == protocol.KindClaude && !c.claudeExecutorRouted() {
		env = append(env, claudeEnv(req.ConfigDir)...)
		// See Resume's identical call: the stored selection resolves into argv
		// for a local launch, while an executor-routed child resolves inside
		// claudeRunnerWithContext.
		c.resolveClaudeLaunch(ctx, &req, childID, credentialOwnerUserID(ownerUserID, &snap), nil, &respawnWarnings)
	}

	req.CompactGuidance = req.Kind == protocol.KindClaude && c.compactions != nil
	bin, argv, prov, err := resolveSpawnPlan(req, childID, c.stateDir, vals)
	if err != nil {
		return protocol.SpawnResponseData{}, &connectapi.ControllerError{
			Code:    protocol.ErrSpawnFailed,
			Message: "spawn plan: " + err.Error(),
		}
	}

	// See Resume's identical call: the owner was attested at the child's
	// original spawn and lives on in snap.Labels; the USER ID comes from
	// resumeOwnerUserID (snap.OwnerUserID, else the label resolved through
	// the users store). respawnWarnings is the same home-resolution diagnostic
	// sink Resume uses; the result and the WARN log both retain it.
	runner, err := c.agentRunnerFor(ctx, req, childID, false, snap.Labels["owner"], ownerUserID, &snap, snap.ForkFromNodeID, artifact, &respawnWarnings)
	if err != nil {
		return protocol.SpawnResponseData{}, agentRunnerError(err)
	}
	daraja, _ := runner.(*darajaClaudeRunner)
	if daraja != nil {
		defer func() {
			if daraja.abortUnwrapped != nil {
				daraja.abortUnwrapped()
			}
		}()
	}
	if req.Kind == protocol.KindClaude {
		if bin, err = resolveClaudeBinaryIfNeeded(req, runner); err != nil {
			return protocol.SpawnResponseData{}, &connectapi.ControllerError{
				Code:    protocol.ErrSpawnFailed,
				Message: "spawn plan: " + err.Error(),
			}
		}
	}

	spec := child.SpawnSpec{
		ChildID:  childID,
		Cwd:      req.Cwd,
		PiBinary: bin,
		Argv:     argv,
		Env:      env,
		Provider: prov,
		Runner:   runner,
	}
	claudeGen := c.installChildHooks(&spec, req.Kind)
	if runner != nil {
		// The agent kind's argv is parsed into RuntimeOptions above, not
		// executed; leave PiBinary/Argv empty so nothing accidentally execs it.
		spec.PiBinary = ""
		spec.Argv = nil
	}

	// Every pure validation and refusal has run above this line. A respawn is a
	// relaunch of an exited child, so it is the same resume transition for the
	// Vault token; the reopen happens here, immediately before the launch, and is
	// rolled back if the launch fails before the child is live.
	relaunch, err := c.reopenVaultForRelaunch(ctx, snap)
	if err != nil {
		return protocol.SpawnResponseData{}, err
	}
	defer relaunch.rollbackOnFailure(&retErr)

	ch, err := child.Spawn(ctx, spec)
	if err != nil {
		if claudeGen != 0 {
			c.claudeDeliveries.abandonGeneration(childID, claudeGen)
		}
		return protocol.SpawnResponseData{}, &connectapi.ControllerError{
			Code:    protocol.ErrSpawnFailed,
			Message: err.Error(),
		}
	}
	if req.Kind == protocol.KindClaude && !c.claudeExecutorRouted() {
		c.noteClaudeLaunch(childID, &req)
	}
	if daraja != nil {
		daraja.bindWrapped()
		daraja.bindWrapped, daraja.abortUnwrapped = nil, nil
	}
	// The instance now exists, so its launch generation has an owner: the exit
	// path retires THIS generation, never whatever is current when it runs.
	if localPinGeneration != "" {
		c.confirmPinLaunch(childID, localPinGeneration, false)
		localPinGeneration = ""
	}
	c.claudeDeliveries.attach(ch, claudeGen)

	// activateLiveChild (baseSnap != nil path): waits for Idle, replaces the
	// old exited entry, builds the full Session from snap with RespawnChild's
	// session-continuity values (fresh
	// start: noSession=false, resumeSession=sessionPath, forkSession=""),
	// inserts, adds to cm, persists, announces the spawn, starts monitorChild.
	res, err = c.activateLiveChild(childID, ch, bin, protocol.SpawnRequest{}, &snap,
		false, sessionPath, "")
	if err != nil {
		return res, err
	}
	// The child is live: disarm the rollback before anything else can fail.
	relaunch.commit()
	lateRespawnWarnings := c.warningsCopy(&respawnWarnings)
	res.Warnings = append(res.Warnings, lateRespawnWarnings...)
	c.publishRelaunchWarnings(childID, lateRespawnWarnings)
	return res, nil
}

// exitPersistDeadline bounds the wait for handleChildExit to finish after a
// child process has been reaped.
//
// It is a backstop, not a timeout anyone should hit in the common case, but
// "just MarkExited and cm.Remove" stopped being true once handleChildExit
// grew synchronous durable I/O on the critical path ahead of cm.Remove:
// notifySubagentSettled's eventbuf Push (acceptTimeout, 5s), releaseInboxOnExit's
// Queue.Reset (10s), the task orphan sweep (3s), and releaseLease's
// LeaseStore.Release (5s) — writeRecordLastStatus's own DB upsert (5s) runs
// even earlier. Under real DB latency those can stack to ~28s worst case; 2s
// was already too short to survive a single one of them, let alone all four,
// which is what let a completed Kill still read "shutting_down" — the exact
// failure CLAUDE.md records as misdiagnosed as a timing flake for months.
// Raised with headroom above that worst case rather than to the sum exactly,
// since a slow-but-live database should still resolve within the wait.
const exitPersistDeadline = 45 * time.Second

// waitForChildRemoval blocks until handleChildExit has finished for childID,
// or the deadline passes. It reports whether the child was removed.
//
// cm.Remove is the final step of handleChildExit, so a child's absence from
// the manager is the observable signal that MarkExited has already run and
// the store snapshot therefore reports "exited". Every caller that reports a
// kill as complete, or that touches on-disk state afterwards, has to wait
// for this. Two of them were each spinning on it with a private copy of the
// loop and their own comment; Kill was missing it entirely.
func waitForChildRemoval(cm *ChildManager, childID string, within time.Duration) bool {
	deadline := time.Now().Add(within)
	for time.Now().Before(deadline) {
		if _, alive := cm.Get(childID); !alive {
			return true
		}
		time.Sleep(5 * time.Millisecond)
	}
	return false
}

// The one stop policy for an agent: close its stdin and give it agentShutdownGrace
// to exit, then SIGTERM and give it agentKillGrace, then SIGKILL. There is no
// polite wait for a turn in flight or a final compaction; the daemon's own
// shutdown and Kill's defaults use it. Lease loss stops the runner immediately.
// A caller that wants longer passes shutdown_timeout / kill_timeout.
//
// agentKillGrace is child.TermGrace plus a margin: a host that owns the process
// (an executor, a daraja) runs its own SIGTERM-to-SIGKILL of child.TermGrace
// after the daemon's SIGTERM, and the daemon's SIGKILL must not land first.
const (
	agentShutdownGrace = 2 * time.Second
	agentKillGrace     = child.TermGrace + 500*time.Millisecond
)

// Kill's defaults when the caller names no timeout.
const (
	defaultKillShutdown = agentShutdownGrace
	defaultKillTimeout  = agentKillGrace
)

func (c *Controller) Kill(ctx context.Context, childID string, shutdownTimeout, killTimeout time.Duration) (protocol.KillResponseData, error) {
	return c.killWithClaimTimeout(ctx, childID, shutdownTimeout, killTimeout, 75*time.Second)
}

func (c *Controller) killWithClaimTimeout(ctx context.Context, childID string, shutdownTimeout, killTimeout, claimTimeout time.Duration) (protocol.KillResponseData, error) {
	// Native threads have no process; reject before touching the operation or
	// any pending resume state.
	if snap, ok := c.st.Get(childID); ok && snap.Native {
		return protocol.KillResponseData{}, nativeSubagentRefusal(snap)
	}

	claimed := c.spawnClaims.tryClaimStopped(childID)
	var stopped *child.Child
	var res protocol.KillResponseData
	var stopErr error
	var deferredManagedStop bool
	rekick := true
	if !claimed {
		// A managed cut must admit Kill under the claim before stopping its
		// runner. Interrupt the attempt, not the durable operation. It can
		// still finish work already committed before the cancellation.
		ch, _ := c.cm.Get(childID)
		deferredManagedStop = c.isHeldManagedClaude(childID)
		if deferredManagedStop {
			if run := c.interruptClaudeKillAttempt(childID); run != nil {
				// The cancelled attempt won't retry itself. Only a claim timeout
				// or failed precheck leaves this retry to us; settlement, Close
				// and Resume have their own disposition of the hold.
				defer func() {
					if rekick {
						c.rekickInterruptedClaudeKill(childID, run)
					}
				}()
			}
		} else {
			// The driver may be between runners. Fence its dispatch even
			// if there is nothing tracked for Kill to stop yet.
			held := c.markCompactionStop(childID, true)
			if ch != nil {
				snap, _ := c.st.Get(childID)
				res, stopErr = c.stopForKill(context.WithoutCancel(ctx), childID, ch, held || snap.Kind == protocol.KindFundi, shutdownTimeout, killTimeout)
				stopped = ch
			}
		}
		waitCtx, cancel := context.WithTimeout(c.baseCtx, claimTimeout)
		defer cancel()
		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()
		for !c.spawnClaims.tryClaimStopped(childID) {
			select {
			case <-waitCtx.Done():
				return res, &connectapi.ControllerError{Code: protocol.ErrInternal, Message: "kill: lifecycle reconciliation timed out; cancellation was not confirmed", Err: stopErr}
			case <-ticker.C:
			}
		}
	}
	defer func() {
		c.spawnClaims.release(childID)
		// handleChildExit may have deferred end of use because Kill held
		// the claim. Recheck after releasing it, even if cancellation failed.
		c.endVaultAsync(childID)
	}()
	ch, _ := c.cm.Get(childID)
	if stopped == nil || (ch != nil && ch != stopped) || stopErr != nil || res.Abandoned || c.isHeldManagedClaude(childID) {
		res, stopErr = c.stopForClaimedKill(context.WithoutCancel(ctx), childID, ch, deferredManagedStop, shutdownTimeout, killTimeout)
	} else {
		// Admission may have installed the hold while we were stopping.
		c.markCompactionStop(childID, true)
		ch = stopped // preserve the tracked stop result after removal
	}
	rekick = errors.Is(stopErr, errClaudeKillPrecheck)
	return res, c.finishClaimedKill(ctx, childID, ch, res, stopErr)
}

// Only stopForClaimedKill produces these sentinels, under the lifecycle claim.
var (
	errClaudeRecoveryClosed = &connectapi.ControllerError{Code: protocol.ErrChildExited, Message: "child has already exited and its close committed"}
	errClaudeRecoveryReaped = &connectapi.ControllerError{Code: protocol.ErrChildExited, Message: "child has already exited"}
	errClaudeKillPrecheck   = errors.New("could not admit Claude recovery Kill")
)

func (c *Controller) finishClaimedKill(ctx context.Context, childID string, ch *child.Child, res protocol.KillResponseData, stopErr error) error {
	if stopErr == errClaudeRecoveryClosed || errors.Is(stopErr, errClaudeKillPrecheck) {
		return stopErr
	}

	// No capture callback may adopt an armed /clear after the owning launch
	// stopped. The command is no longer eligible for redelivery.
	c.disarmFencedClear(childID, nil)
	// Preserve the typed remote answer independently of the database work.
	// In particular, commit a durable witness now, but keep retrying exact
	// stop reconciliation before releasing the hold.
	var stop *connectapi.ControllerError
	unknown := errors.As(stopErr, &stop) && stop.Code == protocol.ErrExitedStopUnconfirmed
	if _, held := c.compactionHeld(childID); held && claudeCompactionAvailable {
		proofErr := stopErr
		requireProof := c.claudeKillNeedsExactStop(childID)
		if requireProof {
			switch stopErr {
			case errClaudeRecoveryReaped:
				proofErr = nil
			case nil:
				proofErr = errDarajaBindingMismatch // a generic stop success is not exact proof
			}
		}
		if err := c.finishKilledClaudeCut(ctx, childID, proofErr, requireProof); err != nil || (requireProof && proofErr != nil) {
			c.kickCompaction(childID)
			if unknown {
				return stopErr
			}
			return &connectapi.ControllerError{Code: protocol.ErrInternal, Message: "Claude compaction Kill reconciliation was not confirmed", Err: errors.Join(proofErr, err)}
		}
	}

	// Use the same bounded storage check even for a disconnected caller: the
	// process has already been stopped, and cancellation is still owed.
	if err := c.cancelCompaction(context.WithoutCancel(ctx), childID, "killed"); err != nil {
		c.kickCompaction(childID)
		message := "child stopped; compaction cancellation was not confirmed"
		if stopErr != nil || res.Abandoned {
			message = "child stop was not confirmed; compaction cancellation was not confirmed"
		}
		return &connectapi.ControllerError{Code: protocol.ErrInternal, Message: message, Err: errors.Join(stopErr, err)}
	}
	if c.claudeKillNeedsExactStop(childID) {
		if err := c.settleClaudeKill(ctx, childID); err != nil {
			c.kickCompaction(childID)
			return &connectapi.ControllerError{Code: protocol.ErrInternal, Message: "child stop confirmed; Kill settlement could not be persisted", Err: err}
		}
	}
	if stopErr == errClaudeRecoveryReaped || (stopErr == nil && !res.Abandoned) || ch == nil {
		c.releaseCompaction(childID)
	} else {
		c.kickCompaction(childID)
	}
	if stopErr == errClaudeRecoveryReaped && ch != nil {
		return nil
	}
	return stopErr
}

// The exited-recovery precheck must precede Kill intent, including on the
// contended path: a failed read must not cancel an otherwise untouched run.
func (c *Controller) stopForClaimedKill(ctx context.Context, childID string, ch *child.Child, deferredManagedStop bool, shutdownTimeout, killTimeout time.Duration) (protocol.KillResponseData, error) {
	// A composed Close retry may Kill first because a lost commit reply left
	// the recovery hold visible. Do not probe the executor or let Kill clear
	// the hold that the retry still needs to finish that committed Close.
	if ch == nil && claudeCompactionAvailable {
		if snap, ok := c.st.Get(childID); ok && snap.Kind == protocol.KindClaude && snap.Status == protocol.StatusExited {
			if _, held := c.compactionHeld(childID); held {
				lookup, cancel := context.WithTimeout(ctx, 5*time.Second)
				owned, closed, err := c.compactionRowState(lookup, childID)
				cancel()
				if err != nil {
					return protocol.KillResponseData{}, &connectapi.ControllerError{Code: protocol.ErrInternal, Message: "cannot check Claude recovery child state", Err: errors.Join(errClaudeKillPrecheck, err)}
				}
				if owned && closed {
					return protocol.KillResponseData{}, errClaudeRecoveryClosed
				}
			}
		}
	}
	heldManaged := c.isHeldManagedClaude(childID)
	if heldManaged || deferredManagedStop {
		snap, _ := c.st.Get(childID)
		if ch != nil {
			launch, _ := ch.ManagedLaunch()
			if !ch.IsManagedClaudeRunner() || launch == "" || launch != bindingOf(snap).launch {
				return protocol.KillResponseData{}, &connectapi.ControllerError{Code: protocol.ErrInternal, Message: "cannot verify current managed Claude runner", Err: errClaudeKillPrecheck}
			}
		}
		if heldManaged && snap.Labels[childstore.ClaudeKillOpLabel] == "" {
			opID, _ := c.compactionHeld(childID)
			lookup, cancel := context.WithTimeout(ctx, 5*time.Second)
			op, err := c.compactions.Get(lookup, opID)
			cancel()
			if err == nil {
				err = c.persistClaudeKill(ctx, snap, op)
			}
			if err != nil {
				return protocol.KillResponseData{}, &connectapi.ControllerError{Code: protocol.ErrInternal, Message: "cannot persist Claude recovery Kill intent", Err: errors.Join(errClaudeKillPrecheck, err)}
			}
		} else if err := c.checkDarajaBinding(ctx, snap); err != nil {
			return protocol.KillResponseData{}, &connectapi.ControllerError{Code: protocol.ErrInternal, Message: "cannot verify Claude recovery Kill binding", Err: errors.Join(errClaudeKillPrecheck, err)}
		}
		if ch != nil {
			res, err := c.stopForKill(ctx, childID, ch, true, shutdownTimeout, killTimeout)
			// Keep the caller's stop result when the tracked generation
			// was retired; an unwrapped reconciliation has no such result.
			if c.waitCurrentClaudeKillReaped(ctx, snap) == nil {
				return res, errClaudeRecoveryReaped
			}
			if _, live := c.cm.Get(childID); live || res.Abandoned {
				return res, &connectapi.ControllerError{Code: protocol.ErrInternal, Message: "remote Claude stop was not confirmed", Err: err}
			}
		} else {
			// Keep ordinary Kill's Shutdown attempt. Its successful response
			// still does not certify exact slot retirement.
			_, err := c.stopForKill(ctx, childID, nil, true, shutdownTimeout, killTimeout)
			var stop *connectapi.ControllerError
			if (errors.As(err, &stop) && stop.Code == protocol.ErrChildExited) ||
				(err == nil && c.probeClaudeKillReaped(ctx, snap) == nil) {
				return protocol.KillResponseData{}, errClaudeRecoveryReaped
			}
		}
		return protocol.KillResponseData{}, &connectapi.ControllerError{Code: protocol.ErrExitedStopUnconfirmed, Message: "remote Claude stop was not confirmed; check the pinned executor"}
	}
	force := c.markCompactionStop(childID, true)
	return c.stopForKill(ctx, childID, ch, force, shutdownTimeout, killTimeout)
}

// Capture ch before stopping it: a held fundi runner can disappear from the
// manager immediately after lifetime cancellation, and that is a successful stop.
func (c *Controller) stopForKill(ctx context.Context, childID string, ch *child.Child, force bool, shutdownTimeout, killTimeout time.Duration) (protocol.KillResponseData, error) {
	// Revoke the daraja's reconnect credential so a dead child cannot
	// re-authenticate on a later port scan or stale-connection replay. The
	// belt dies with the credential: a killed child is settled by the kill
	// ladder's Shutdown RPC, never from the belt, so leaving its events would
	// only leak them (≤8 MiB per child, unbounded across children) and a
	// later Watch could revive frames of a child that no longer exists.
	if c.darajaReg != nil {
		c.darajaReg.Forget(childID)
	}
	if c.darajaPool != nil {
		c.darajaPool.DropReplay(childID)
	}

	// An operator's kill must not be undone by a pending rate-limit resume:
	// drop the watch here, where the intent is known, not in handleChildExit
	// (a passive stdin close makes the same death read as the child's own —
	// fake-pi and claude alike exit 0 on EOF). This drops the ROW's
	// pending-resume label too, so a later boot cannot re-arm what the operator
	// deliberately stopped.
	// A relaunch's stop is the first half of a restart: its pending rate-limit
	// auto-resume (and a pending recovery resume) must survive and fire against
	// the resumed child, so only a real kill drops them.
	if relaunchStop, _ := ctx.Value(claudeRelaunchStopKey{}).(bool); !relaunchStop {
		c.dropRateLimitWatch(childID)
		// A pending recovery resume must not fire for a child the operator killed
		// while it waited for its executor.
		c.dropPendingResume(childID)
	}

	if ch == nil {
		if snap, ok := c.st.Get(childID); ok && snap.Kind == protocol.KindClaude && (childstore.IsDaraja(snap.Labels) || bindingOf(snap).executor != "") {
			return c.stopUnwrappedDaraja(ctx, snap)
		}
		if snap, ok2 := c.st.Get(childID); ok2 && snap.Status == protocol.StatusExited {
			return protocol.KillResponseData{}, &connectapi.ControllerError{
				Code:    protocol.ErrChildExited,
				Message: "child has already exited",
			}
		}
		return protocol.KillResponseData{}, &connectapi.ControllerError{
			Code:    protocol.ErrChildNotFound,
			Message: "child not found: " + childID,
		}
	}

	// Drive the SM to shutting_down so every watcher sees the
	// transition before the graceful-shutdown sequence begins (spec §6.5).
	if changed, prev := ch.BeginShutdown(); changed {
		c.handleStatusChange(childID, protocol.StatusShuttingDown, prev)
	}

	shutdown := durOrDefault(shutdownTimeout, defaultKillShutdown)
	kill := durOrDefault(killTimeout, defaultKillTimeout)

	var stopErr error
	if force {
		stopErr = ch.StopRunner()
	}
	res, err := ch.Shutdown(shutdown, kill)
	if ch.IsManagedClaudeRunner() {
		// A wrapper may reach Done before the Host (e.g. a relay failure or
		// a spontaneous exit which the Host intends to restart). Still make
		// the digest-bound Shutdown attempt. Runner makes it idempotent.
		stopErr = errors.Join(stopErr, ch.StopRunner())
		if res.Abandoned || res.ExitCode == -1 {
			err = errors.Join(err, errors.New("remote Claude stop was not confirmed"))
		}
	}

	// ch.Shutdown returns when the child PROCESS is reaped, but the status
	// only becomes "exited" once handleChildExit calls MarkExited, and that
	// runs asynchronously on monitorChild's goroutine. Returning here left a
	// window in which a client that killed a child and immediately read its
	// status saw "shutting_down": the kill had succeeded, but the state the
	// caller can observe said otherwise, so the operation reported itself
	// complete before it was. Forget and ShutdownAllChildren already wait on
	// exactly this; Kill was the one caller that did not.
	settle, cancel := context.WithTimeout(ctx, exitPersistDeadline)
	defer cancel()
	if !waitForClaimedStop(settle, c.cm, ch) {
		err = errors.Join(err, errors.New("child wrapper has not finished settling"))
	}

	var exitCode *int
	if res.Signal == "" {
		code := res.ExitCode
		exitCode = &code
	}
	return protocol.KillResponseData{
		ExitCode:  exitCode,
		Signal:    res.Signal,
		Duration:  res.Duration,
		Escalated: res.Escalated,
		Abandoned: res.Abandoned,
	}, errors.Join(stopErr, err)
}

// ShutdownAllChildren gracefully shuts down every live child concurrently.
// For each child it:
//  1. Calls BeginShutdown to drive the SM to shutting_down and emit the
//     status-change event to any connected subscribers.
//  2. Launches a goroutine that calls ch.Shutdown(perChildShutdown, perChildKill).
//
// ctx bounds the total wait. If it expires before all children exit the
// function returns ctx.Err() and logs a warning; the outstanding Shutdown
// goroutines continue and will SIGKILL the remaining children on their own
// schedule — they die via pipe-death otherwise.
//
// Per-child errors are logged and collected; all of them are returned as a
// joined error so the caller can decide whether to treat them as fatal.
func (c *Controller) ShutdownAllChildren(ctx context.Context, perChildShutdown, perChildKill time.Duration) error {
	// End every open turn as interrupted BEFORE the children are torn down, so
	// a dying daemon reports the turn it was in the middle of rather than a
	// span that only the exporter's own timeout would ever close.
	c.trace.Shutdown()

	// The daemon is dying. From here on, child exits must not persist rows:
	// recovery on the next daemon reads status, and a row saying "exited"
	// would keep a child that was merely stopped by its daemon's death from
	// ever resuming. The latch is one-way and single-writer — the daemon's own
	// shutdown sequence is the only production caller — so the CAS buys no
	// race safety (the atomic type already makes the latch torn-read-free and
	// a duplicate Store would be a harmless no-op); it marks the TRANSITION so
	// the log fires exactly once even if the sequence is entered twice (its
	// per-child goroutines can outlive an expired context), and gives any
	// future one-time work a first-flipper hook. Set before LiveIDs so an
	// exit racing the start of the sequence is covered too.
	if c.stopping.CompareAndSwap(false, true) {
		slog.Info("daemon stopping; child exits will no longer be persisted — rows keep their live statuses for restart recovery")
	}

	// The daemon is dying: pending rate-limit resumes go with it (the watch is
	// in-memory by design — see ratelimit_resume.go). Killing every timer here
	// also means a child killed by the shutdown cannot be prompted by a timer
	// that outlived the decision to stop it.
	c.rateWatch.dropAll()

	ids := c.cm.LiveIDs()
	if len(ids) == 0 {
		return nil
	}

	slog.Info("shutting down children", "count", len(ids))

	type result struct {
		id        string
		err       error
		abandoned bool
		duration  time.Duration
		escalated bool
	}
	done := make(chan result, len(ids))

	for _, id := range ids {
		id := id
		ch, ok := c.cm.Get(id)
		if !ok {
			// Already removed between LiveIDs() and Get(); count it as done.
			done <- result{id: id}
			continue
		}
		// Drive SM to shutting_down and publish the transition
		// before the Shutdown sequence begins (mirrors what Kill does).
		if changed, prev := ch.BeginShutdown(); changed {
			c.handleStatusChange(id, protocol.StatusShuttingDown, prev)
		}
		go func() {
			res, err := ch.Shutdown(perChildShutdown, perChildKill)
			// ch.Shutdown returns when the child *process* is reaped, but
			// handleChildExit — which persists the exit code/signal to the
			// state record — runs asynchronously in monitorChild's goroutine.
			// Wait for that goroutine to finish (signalled by cm.Remove)
			// before reporting this child done, so a racing daemon shutdown
			// doesn't close before exit info is persisted.
			deadline := time.Now().Add(perChildShutdown + perChildKill)
			for time.Now().Before(deadline) {
				if _, alive := c.cm.Get(id); !alive {
					break
				}
				time.Sleep(10 * time.Millisecond)
			}
			done <- result{id: id, err: err, abandoned: res.Abandoned, duration: res.Duration, escalated: res.Escalated}
		}()
	}

	var errs []error
	remaining := len(ids)
	for remaining > 0 {
		select {
		case r := <-done:
			remaining--
			switch {
			case r.err != nil:
				slog.Warn("child shutdown error", "childId", r.id, "error", r.err, "duration", r.duration, "escalated", r.escalated)
				errs = append(errs, fmt.Errorf("child %s: %w", r.id, r.err))
			case r.abandoned:
				// Not an error — Shutdown did everything it could — but "shut
				// down" would be a lie: the goroutine is still in there.
				slog.Error("child abandoned rather than reaped; its execution context is leaked", "childId", r.id, "duration", r.duration, "escalated", r.escalated)
			default:
				slog.Info("child shut down", "childId", r.id, "duration", r.duration, "escalated", r.escalated)
			}
		case <-ctx.Done():
			slog.Warn("graceful shutdown deadline exceeded", "remaining", remaining)
			return ctx.Err()
		}
	}
	return errors.Join(errs...)
}

// ownsChildRow reports whether this daemon may destroy a child's durable state.
//
// Child rows are shared, so loadChildren inserts every daemon's children into
// the local store as exited — including children that are alive on another
// daemon right now. Hard-deleting one of those rows destroys the durable state
// of a running child, and irrecoverably if its daemon crashes before its next
// writeRecord.
//
// A row with no owner label is ours: it predates the label, and refusing to
// forget it would strand it forever.
func (c *Controller) ownsChildRow(snap childstore.Snapshot) bool {
	if c.daemonID == "" {
		return true
	}
	owner := snap.Labels["rafiki/daemon"]
	return owner == "" || owner == c.daemonID
}

// abortSpawn releases temporary resources. A remotely attempted launch may
// have run despite failure to install a wrapper; retain its intent as an
// inspectable exited placeholder, not a receipt that the executor stopped.
func (c *Controller) abortSpawn(childID string, ch *child.Child) {
	if ch != nil {
		if _, err := ch.Shutdown(5*time.Second, 5*time.Second); err != nil {
			slog.Warn("abort spawn: shutdown", "childId", childID, "errorType", fmt.Sprintf("%T", err))
		}
	}
	snap, hadRow := c.st.Get(childID)
	c.st.Delete(childID)
	// The id is abandoned for good, so its telemetry state goes with it — the
	// caller may already have queued a spawn/operator link for it.
	c.trace.ChildGone(childID)
	c.cm.Remove(childID)
	c.dropRateLimitWatch(childID)
	c.dropPendingResume(childID)
	if be := c.boundExecutorFor(childID); be != nil {
		be.ReleaseOthers(c.controlContext(), "", "")
	}
	c.forgetBoundExecutor(childID)
	binding, _ := c.takeWorkspaceLabels(childID)
	c.darajaNoticeBindings.Delete(childID)
	if c.darajaReg != nil {
		c.darajaReg.Forget(childID)
	}
	if ch == nil && binding.pgid > 0 {
		// Launch succeeded, but child.Spawn rejected the wrapper before Start.
		c.reapUnwrappedDaraja(childID, binding.executorID)
	} else if c.darajaPool != nil {
		c.darajaPool.DropReplay(childID)
	}
	c.dropInboxForForgotten(childID, "spawn aborted")
	if binding.darajaIntent != nil || (hadRow && snap.Labels[darajaNoticeLaunchLabel] != "") {
		rec := binding.darajaIntent
		if rec == nil {
			row := childstore.RecordFromSnapshot(snap)
			rec = &row
		}
		sess := childstore.SessionFromRecord(*rec)
		sess.Status = protocol.StatusExited
		sess.Labels[childstore.DarajaIntentLabel] = "true"
		sess.Labels[darajaInitialIntentLabel] = "true"
		c.st.Insert(sess)
		if err := c.writeRecord(childID); err != nil {
			slog.Warn("persist unresolved fresh launch", "childId", childID, "error", err)
		}
		c.noticeDarajaUncertain(sess.Snapshot(), "launch did not finish installing its local wrapper")
	}
	// A refused spawn never reaches handleChildExit, so the acknowledgement
	// generation installChildHooks minted before child.Spawn is retired here —
	// with the instance when there is one, and by "current" only when the
	// process never started (nothing else can hold a generation for an id that
	// was minted moments ago).
	if ch != nil {
		c.claudeDeliveries.endLaunch(childID, ch)
	} else {
		c.claudeDeliveries.abandonLaunch(childID)
	}
	// The per-child MCP secret is minted BEFORE the initial insert (buildEnv /
	// scriptRunner run before writeRecord), and forgetMCPToken normally runs
	// from handleChildExit — which never runs for a refused spawn, so the
	// credential would stay live until a later mint triggered sweepMCPTokens.
	c.forgetMCPToken(childID)
	c.forgetMCPServers(childID)
	c.forgetLaunchedClaudeTools(childID)
	c.claudeTasks.end(childID, 0)
	c.cancelClaudeTaskEndFallback(childID)
	c.overhead.drop(childID)
	// An MCP definition's secret resolution during the failed build may have
	// stored a Vault token for this child that will never exist.
	c.endVaultForAbortedSpawn(childID)
	// The script-output hook registers per-spawn state at spec-build time and
	// creates the coalescer lazily on the child's first line; both live until
	// handleChildExit takes them. A refused spawn has an output line's worth of
	// window (child.Spawn runs before the insert), so release them here too:
	// take drops the state entry, and Close stops the coalescer's goroutine.
	if co := c.takeScriptOutputCoalescer(childID); co != nil {
		co.Close()
	}
}

// Close finalizes an exited child: it tombstones the owned row and prunes one
// page of its replay buffer before announcing and removing the in-memory entry.
// Script history and non-script replay anchors survive, as do transcripts and
// usage. The child cannot be resumed, reattached or continued.
//
// The verb is spelled Forget
// protocol is frozen (see docs/plans/2026-09-01-model-catalog-and-close-design.md
// §3.0), and its old clients must keep working regardless.
func (c *Controller) Close(childID string) error {
	// Give the exit handler its full teardown window without blocking the
	// task sweep or loss recovery from taking their own lifecycle claim.
	waitForChildRemoval(c.cm, childID, 2*time.Second)

	finalizing, claimed := c.tryClaimClose(childID)
	if !claimed && !finalizing {
		if resume := c.pauseClaudeRecoveryForClose(childID); resume != nil {
			defer resume()
			finalizing, claimed = c.waitClaimRecoveryClose(childID)
		}
	}
	if claimed {
		defer c.spawnClaims.release(childID)
	} else if !finalizing {
		return closeLifecycleBusy(childID)
	}

	snap, ok := c.st.Get(childID)
	if !ok {
		return &connectapi.ControllerError{Code: protocol.ErrNotFound, Message: "child not found: " + childID}
	}
	if snap.Status != protocol.StatusExited {
		return &connectapi.ControllerError{Code: protocol.ErrNotExited, Message: "child is still running"}
	}

	if _, tracked := c.cm.Get(childID); tracked || finalizing {
		return &connectapi.ControllerError{Code: protocol.ErrNotExited, Message: "child exit is still being finalized: " + childID}
	}
	opID, recovering := c.compactionHeld(childID)
	if kill := snap.Labels[childstore.ClaudeKillOpLabel]; kill != "" {
		opID, recovering = kill, true
	}
	recovering = claudeCompactionAvailable && snap.Kind == protocol.KindClaude && recovering
	if recovering && (!claimed || !c.ownsChildRow(snap)) {
		return closeLifecycleBusy(childID)
	}

	// A native thread child has no process, inbox, daraja binding or log dump.
	if snap.Native {
		return c.closeNativeChildClaimed(childID)
	}

	// The snapshot records the child's session_id/conversation_id before the
	// tombstone, so forgetting it cannot lose its lineage or ancestors' spend.
	// ErrClosed alone confirms that the row is already tombstoned (including
	// when a commit acknowledgment was lost). Other write failures leave the
	// child in memory and stop before any close or cleanup work.
	//
	// Only for a row THIS daemon owns: a recovered row belonging to another
	// daemon is not ours to write (the upsert would stamp our daemon label and
	// our exited status onto a live child's row), and we do not tombstone it
	// below for the same reason.
	//
	// THE ORDER IS THE INVARIANT: parent persist → native children (persist then
	// tombstone) → parent tombstone. It is the only order in which every
	// reachable failure leaves a consistent pair. A parent persist failure closes
	// NOTHING (no native row has been touched yet); a native persist failure
	// fails the parent's close with the parent still live and un-tombstoned, so
	// the pair is retried together on the next call; and this close tombstones a
	// thread child only while its parent is still live, which is the shape that
	// used to leave a parent's thread traffic writing to a tombstoned child. (A
	// LIVE parent can still end up with a closed thread — an operator closing a
	// native id directly, or a close that left one closed and the parent live —
	// which is why EnsureThreadChild's refusal of a tombstoned row is a real path,
	// not a hypothetical one.)
	owns := c.ownsChildRow(snap)
	if owns && !recovering {
		if err := c.writeRecord(childID); err != nil && !errors.Is(err, childstore.ErrClosed) {
			// A persist that keeps failing would otherwise leave no trace once the
			// error is discarded: the caller sees one refusal, and a sweep's
			// best-effort Close sees nothing at all. Log the child id and the error
			// TYPE only — never the message, which can name infrastructure — then
			// still return the wrapped error.
			slog.Warn("close: child not persisted", "childId", childID, "errorType", fmt.Sprintf("%T", err))
			return fmt.Errorf("close %s: %w", childID, err)
		}
	}

	// Now its thread children: persisted and tombstoned one by one, with the same
	// fail-closed rule, while the parent is still live. A native child whose row
	// cannot be written fails the parent's close before the parent's own row goes,
	// so a tombstoned parent never leaves a live subagent under it.
	if _, err := c.closeNativeChildrenOf(childID); err != nil {
		return err
	}

	if owns {
		if recovering {
			// The recovery placeholder is backed by an existing durable row.
			// Do not overwrite its launch/session association with a snapshot.
			if err := c.closeClaudeRecovery(childID, opID); err != nil {
				return err
			}
		} else if err := c.tombstoneChild(childID); err != nil {
			return err
		}
		c.retireClosedPinLaunch(childID)
		// The tombstone is what makes the asker durably closed, so republish its
		// open questions now: a watcher holding one keeps the reply box until it
		// hears the new state, and a reply to a closed asker is delivered to
		// nobody (design §5.4).
		c.publishClosedAskerQuestions(childID)
	}

	// The child's Vault token goes with the row. Run the end-of-use check
	// SYNCHRONOUSLY, before st.Delete and before the row is gone: it reads the
	// snapshot for ownership. A job the child started and that is still running
	// keeps the credential, so the child is remembered until that job's exit
	// arrives, which is the only later point at which the row no longer exists.
	//
	// Only a row this daemon owns is touched: another daemon's child is its
	// token, and remembering it would put its id in this process's revoke set.
	// The check runs directly when THIS call holds the lifecycle claim (it
	// does), because maybeEndVault would otherwise see the claim taken and
	// leave the work to a sweep. When another close owns the claim, that close
	// runs the same check.
	//
	// A failed revoke records the close memo the same way a running job does:
	// the row is deleted right below, so without it the pending retry would
	// find no row and no memo, conclude nothing is owed, and leave the token
	// neither renewed nor revoked.
	if owns && c.secrets.vault != nil {
		if c.runningJobsFor(childID) > 0 {
			c.rememberVaultClosedChild(childID)
		} else if claimed {
			if err := c.endVaultUse(childID); err != nil {
				c.rememberVaultClosedChild(childID)
				c.keepVaultEndPending(childID, err)
			}
		}
	}

	// Revoke the daraja's ability to reconnect — the row is going away.
	// Must run before st.Delete; once the row is gone the OnDisconnect handler
	// (fired if the daraja was still connected) has no child to label. The
	// belt goes with the row: a forgotten child can never be settled from it,
	// and a later Watch must not revive its frames.
	if c.darajaReg != nil {
		c.darajaReg.Forget(childID)
	}
	if c.darajaPool != nil {
		c.darajaPool.DropReplay(childID)
	}

	// Announce the close before the row goes: the event carries the lineage
	// every subscriber still drawing the row needs to admit it (see
	// publishChildClosed).
	c.publishChildClosed(childID)
	c.st.Delete(childID)
	c.toolTimes.dropChild(childID)
	c.overhead.drop(childID)
	// Its span state goes with the row: a turn no exit event ever closed (for a
	// child closed while another daemon owned its conversation) ends here.
	c.trace.ChildGone(childID)
	// A forgotten child is never coming back: nothing must resurrect it, so
	// its rate-limit watch goes with the row. CloseAllExited, the other
	// forget site, drops the same way.
	c.dropRateLimitWatch(childID)
	// A pending recovery resume must not fire for a child that was closed
	// while it waited for its executor.
	c.dropPendingResume(childID)
	// Its watcher entry goes with it: nothing else will poll a binding whose
	// child cannot receive the news.
	c.forgetBoundExecutor(childID)
	// After the store delete, so a message accepted concurrently cannot slip
	// in behind the drop: validateSendTarget refuses an unknown child.
	//
	// Gated on ownsChildRow, the SAME authority the tombstone above
	// uses, not holdsLease, which is false for every legitimately forgotten
	// child (its lease was already released on exit) and would disable this
	// drop entirely. loadChildren inserts every daemon's children into this
	// daemon's local store as exited, including ones genuinely alive on
	// another daemon right now; recoverOne's placeholder StatusExited write
	// (before its async resume goroutine even runs) means a Close landing in
	// that window read this daemon's own local snapshot and, unguarded, would
	// Drop — a full, terminal delete, worse than the reset-to-pending
	// recoverOne's own resume path can cause — another daemon's live child's
	// queue.
	if owns {
		c.dropInboxForForgotten(childID, "child forgotten")
	}
	if c.children != nil && owns {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		// A closed child's schedules go with it: tombstone every open job so a
		// stale timer finds a closed row rather than firing for a child that no
		// longer exists.
		if c.schedules != nil {
			if err := c.schedules.CloseForChild(ctx, childID); err != nil {
				slog.Warn("close schedules", "childId", childID, "error", err)
			}
		}
		c.closeMemoryWatches(ctx, childID)
		if err := c.stampConversationsClosed(ctx, childID); err != nil {
			slog.Warn("stamp conversation closed", "childId", childID, "error", err)
		}
		// A conversation just became stopped: its tail windows may now be
		// sealed and embedded and its summary chain advanced. Nudge the indexer
		// so that happens now rather than on the next tick. recall and the
		// durable child store share the same nil condition (both need the
		// pool), but the guard stays independent so a future wiring change
		// cannot silently drop the nudge.
		if c.recall != nil {
			c.recall.indexer.Nudge()
		}
		cancel()
	}
	if err := c.deleteLogDump(childID); err != nil {
		slog.Warn("delete log dump", "childId", childID, "error", err)
	}
	if snap.Kind == protocol.KindFundi {
		if err := c.deleteSpillDir(childID); err != nil {
			slog.Warn("delete spill dir", "childId", childID, "error", err)
		}
	}
	if snap.Kind == protocol.KindScript {
		// The script host directory held the child's materialized pymodule
		// and its per-child socket; the socket was unlinked at exit
		// (scriptRunner.Wait). Removing the directory finishes removing the
		// child's footprint, the same way the spill dir goes for fundi.
		if err := c.deleteScriptHostDir(childID); err != nil {
			slog.Warn("delete script host dir", "childId", childID, "error", err)
		}
	}

	// A spawn-block sandbox exists only for its child. The child's row is
	// tombstoned above (or never was ours to write), so tear the sandbox down
	// now rather than waiting for the reaper. Best-effort and bounded: a failed
	// removal is logged (removeSandboxesOwnedBy) and must NEVER fail the close —
	// the reaper finishes any container left behind.
	closeCtx, closeCancel := context.WithTimeout(context.Background(), time.Minute)
	c.removeSandboxesOwnedBy(closeCtx, childID)
	closeCancel()
	return nil
}

// deleteLogDump removes the per-child log dump directory at ~/.pi/run/logs/<childID>.
// Close calls this so finalizing a child fully removes its footprint rather
// than leaving orphan dumps to accumulate forever.  Missing directory is not
// an error (no dump was written, e.g. for a child that crashed pre-Idle).
func (c *Controller) deleteLogDump(childID string) error {
	if c.logsDir == "" {
		return nil
	}
	path := filepath.Join(c.logsDir, childID)
	if err := os.RemoveAll(path); err != nil && !os.IsNotExist(err) {
		return err
	}
	return nil
}

// stampConversationsClosed stamps closed_at on every conversation linked to a
// closed child. A conversation is linked when it is the child's own
// conversation (fundi children set child.conversation_id), or when its
// external_ref is the child id (claude root threads) or child_id + ":" +
// thread (claude subagent threads). _ and % are escaped in the LIKE because
// child ids are c_<ulid> and _ is a single-character wildcard — an unescaped
// pattern for c_1 would also stamp cX1:t1.
//
// Only conversations whose closed_at is still NULL are stamped, so a re-close
// or a Close racing another closer cannot overwrite an existing close time.
// Kill paths must not call this: a killed child is not a closed conversation.
func (c *Controller) stampConversationsClosed(ctx context.Context, childID string) error {
	if c.pool == nil {
		return nil
	}
	const q = `
UPDATE conversations.conversation c SET closed_at = now()
 WHERE c.closed_at IS NULL
   AND (c.id = (SELECT conversation_id FROM conversations.child WHERE child_id = $1)
        OR c.external_ref = $1
        OR (c.external_ref COLLATE "C" >= $1 || ':' AND c.external_ref COLLATE "C" < $1 || ';'))`
	if _, err := c.pool.Exec(ctx, q, childID); err != nil {
		return fmt.Errorf("stamp conversations closed %s: %w", childID, err)
	}
	return nil
}

// deleteScriptHostDir removes a script child's materialization directory
// (scriptHostDir: the pymodule tree plus its per-child socket path). Close
// and CloseAllExited call it so 'rafiki forget' fully removes the child's
// footprint, mirroring deleteSpillDir. Missing directory is not an error.
func (c *Controller) deleteScriptHostDir(childID string) error {
	path := scriptHostDir(c.stateDir, childID)
	if err := os.RemoveAll(path); err != nil && !os.IsNotExist(err) {
		return err
	}
	return nil
}

// deleteSpillDir removes an agent-kind child's clipped-tool-output spill
// directory (see buildAgentArgv/agentSpillDir). Close/CloseAllExited call
// this for "fundi" kind children so 'rafiki forget' fully removes the child's
// footprint, mirroring deleteLogDump. Missing directory is not an error (the
// child may have exited before writing any spilled output).
func (c *Controller) deleteSpillDir(childID string) error {
	path := agentSpillDir(c.stateDir, childID)
	if err := os.RemoveAll(path); err != nil && !os.IsNotExist(err) {
		return err
	}
	return nil
}

// CloseAllExited closes every exited child older than olderThan. owns is nil
// for full authority (the operator, the anonymous unix socket); non-nil it is
// the caller's owner guard predicate, and a child it refuses is skipped before
// any work — the age filter and the cascade below would otherwise close
// another user's children.
func (c *Controller) CloseAllExited(olderThan time.Duration, owns func(childID string) bool) ([]string, error) {
	snaps := c.st.FindByStatus(protocol.StatusExited)
	now := time.Now()
	var closed []string
	failed := 0
	for _, candidate := range snaps {
		if owns != nil && !owns(candidate.ChildID) {
			continue
		}
		ids, err := c.closeExitedCandidate(candidate.ChildID, now, olderThan)
		closed = append(closed, ids...)
		if err != nil {
			failed++
		}
	}
	if failed > 0 {
		return closed, fmt.Errorf("close-all-exited: %d child(ren) not finalized", failed)
	}
	return closed, nil
}

// closeExitedCandidate rechecks the sweep's selection under the lifecycle
// claim. Busy children and children still finishing exit are not eligible.
func (c *Controller) closeExitedCandidate(childID string, now time.Time, olderThan time.Duration) ([]string, error) {
	if _, claimed := c.tryClaimClose(childID); !claimed {
		return nil, nil
	}
	defer c.spawnClaims.release(childID)

	s, ok := c.st.Get(childID)
	// Native rows close with their parent, or through an explicit Close.
	if !ok || s.Native || s.Status != protocol.StatusExited {
		return nil, nil
	}
	if _, tracked := c.cm.Get(childID); tracked {
		return nil, nil
	}
	if _, held := c.compactionHeld(childID); claudeCompactionAvailable && s.Kind == protocol.KindClaude && (held || s.Labels[childstore.ClaudeKillOpLabel] != "") {
		return nil, nil // explicit Close owns recovery cancellation
	}
	if olderThan > 0 && !s.ExitedAt.IsZero() && now.Sub(s.ExitedAt) < olderThan {
		return nil, nil
	}
	// Gated on ownsChildRow, same reasoning as Forget above: a recovered
	// record, including one belonging to a still-live OTHER daemon's child,
	// is loaded as exited and carries its old ExitedAt, so it passes the
	// olderThan filter and reaches this sweep like any child of ours.
	ownedRow := c.ownsChildRow(s)
	// Persist before forgetting: the upsert carries the child's session_id
	// to conversations.child before the tombstone stamps closed_at. A child
	// whose lineage could not be recorded must not silently drop out of its
	// ancestors' spend, so skip it (leave the row for a later CloseAllExited
	// call), log the child id, and count the failure to surface in the
	// result. Only for a row this daemon owns — another daemon's recovered
	// row is not ours to write (nor to tombstone below).
	//
	// Same order as Close, for the same reason: parent persist → its native
	// children → parent tombstone. A parent whose own write fails hasn't
	// touched them, and a native failure leaves the parent live and
	// un-tombstoned for a later sweep.
	if ownedRow {
		if err := c.writeRecord(s.ChildID); err != nil && !errors.Is(err, childstore.ErrClosed) {
			slog.Warn("close-all-exited: child not persisted", "childId", s.ChildID, "errorType", fmt.Sprintf("%T", err))
			return nil, err
		}
	}
	nativeClosed, err := c.closeNativeChildrenOf(s.ChildID)
	if err != nil {
		slog.Warn("close-all-exited: native child not finalized", "childId", s.ChildID, "errorType", fmt.Sprintf("%T", err))
		return nativeClosed, err
	}
	if ownedRow {
		if err := c.tombstoneChild(s.ChildID); err != nil {
			return nativeClosed, err
		}
		c.retireClosedPinLaunch(s.ChildID)
	}
	c.publishChildClosed(s.ChildID)
	c.st.Delete(s.ChildID)
	c.toolTimes.dropChild(s.ChildID)
	c.overhead.drop(s.ChildID)
	// The row is gone for good; free whatever observer state a late event
	// (or a send queued before the close) re-created for it.
	c.trace.ChildGone(s.ChildID)
	// Terminalize the queue promptly and report what was dropped. The
	// inbox sweep reconciles owned tombstones after an interrupted close.
	if ownedRow {
		c.dropInboxForForgotten(s.ChildID, "child forgotten")
		c.dropRateLimitWatch(s.ChildID)
	}
	c.dropPendingResume(s.ChildID)
	if c.children != nil && ownedRow {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		// No remote-stop notice: see the same point in Close.
		if c.schedules != nil {
			if err := c.schedules.CloseForChild(ctx, s.ChildID); err != nil {
				slog.Warn("close schedules", "childId", s.ChildID, "error", err)
			}
		}
		c.closeMemoryWatches(ctx, s.ChildID)
		if err := c.stampConversationsClosed(ctx, s.ChildID); err != nil {
			slog.Warn("stamp conversation closed", "childId", s.ChildID, "error", err)
		}
		cancel()
	}
	if err := c.deleteLogDump(s.ChildID); err != nil {
		slog.Warn("delete log dump", "childId", s.ChildID, "error", err)
	}
	if s.Kind == protocol.KindFundi {
		if err := c.deleteSpillDir(s.ChildID); err != nil {
			slog.Warn("delete spill dir", "childId", s.ChildID, "error", err)
		}
	}
	if s.Kind == protocol.KindScript {
		if err := c.deleteScriptHostDir(s.ChildID); err != nil {
			slog.Warn("delete script host dir", "childId", s.ChildID, "error", err)
		}
	}
	// A spawn-block sandbox exists only for its child; the child's row is
	// tombstoned above, so tear the sandbox down now rather than waiting for
	// the reaper. Best-effort: a failure is logged and never fails the sweep.
	closeCtx, closeCancel := context.WithTimeout(context.Background(), time.Minute)
	c.removeSandboxesOwnedBy(closeCtx, s.ChildID)
	closeCancel()
	return append(nativeClosed, s.ChildID), nil
}

// SetLabels mutates labels on the named child. Rejects keys with the rafiki/
// prefix or invalid characters.
func (c *Controller) SetLabels(childID string, set map[string]string, remove []string) (map[string]string, error) {
	if _, ok := c.st.Get(childID); !ok {
		return nil, &connectapi.ControllerError{
			Code:    protocol.ErrChildNotFound,
			Message: "child not found: " + childID,
		}
	}
	if err := validateUserLabelKeys(set); err != nil {
		return nil, &connectapi.ControllerError{Code: protocol.ErrInvalidArgs, Message: err.Error()}
	}
	if err := validateUserRemoveKeys(remove); err != nil {
		return nil, &connectapi.ControllerError{Code: protocol.ErrInvalidArgs, Message: err.Error()}
	}
	merged, err := c.st.SetLabels(childID, set, remove)
	if err != nil {
		return nil, &connectapi.ControllerError{Code: protocol.ErrChildNotFound, Message: "child not found: " + childID}
	}
	if err := c.writeRecord(childID); err != nil {
		slog.Warn("write state record after set_labels", "childId", childID, "error", err)
	}
	return merged, nil
}

// Send is the one place a frame is classified.
//
// A prompt, a steer or an abort is work for a turn: it is durably accepted
// before it is written, so a daemon that dies between accepting and delivering
// replays it on restart instead of stranding whoever was waiting for it. Every
// other frame — get_state, extension_ui_response, new_session — is a control
// frame with no turn semantics and goes straight down.
//
// Interception runs FIRST: a claude abort is a signal plus a resume cycle
// rather than a message, and persisting one would replay a cancellation into
// an unrelated later turn.
//
// "Accepted" now means durably queued, not written to a pipe. A child whose
// command channel is momentarily full no longer answers ErrBackpressure to the
// caller: the row is persisted, the delivery failure is logged, and the idle
// drain retries it. That is strictly better than discarding the message.
func (c *Controller) Send(childID string, frame json.RawMessage) error {
	return c.sendCaused(childID, frame, sendCause{})
}

// sendCaused is Send with an explicit cause for the target's next turn, for a
// caller whose cause is not on any context (an agent's own open turn). The link
// is armed only for an accepted prompt or steer; see armSendLink.
func (c *Controller) sendCaused(childID string, frame json.RawMessage, cause sendCause) error {
	if err := c.refuseNativeSend(childID); err != nil {
		return err
	}
	var header struct {
		Type string `json:"type"`
	}
	_ = json.Unmarshal(frame, &header)
	if header.Type == "compact" {
		return &connectapi.ControllerError{Code: protocol.ErrInvalidArgs, Message: "compact is an internal frame"}
	}
	if _, held := c.compactionHeld(childID); held {
		if in, queued := inboundFromFrame(childID, frame); !queued || in.Mode == inbox.ModeAbort || c.inbox == nil {
			return compactBusy()
		}
	}
	if c.inbox == nil {
		// With no queue, the write is the acceptance and a turn can open from
		// it at once, so the link is armed first and withdrawn if the write
		// fails.
		var link turntrace.Link
		if in, ok := inboundFromFrame(childID, frame); ok && in.Mode != inbox.ModeAbort {
			link = c.trace.LinkNext(childID, cause.sc, cause.reason)
		}
		err := c.sendFrame(childID, frame)
		if err != nil {
			link.Withdraw()
		}
		return err
	}
	if _, intercepted := inspect(frame); intercepted {
		return c.sendFrame(childID, frame)
	}
	if isAbortFrame(frame) && c.isClaudeAbortTarget(childID) {
		return c.sendFrame(childID, frame)
	}
	in, ok := inboundFromFrame(childID, frame)
	if !ok {
		return c.sendFrame(childID, frame)
	}
	ctx, cancel := context.WithTimeout(withSendCause(context.Background(), cause), 30*time.Second)
	defer cancel()
	// The command layer classifies BEFORE the message is persisted: /exit acts
	// synchronously and queues nothing, while /clear and /compact do their side
	// effects and then fall through to the normal persist-and-deliver path.
	handled, err := c.handleSlashCommand(ctx, in)
	if err != nil {
		return err
	}
	if handled {
		return nil
	}
	_, err = c.acceptAndDeliver(ctx, in)
	return err
}

// isClaudeKind reports whether childID is a registered claude child.
func (c *Controller) isClaudeKind(childID string) bool {
	if c == nil || c.st == nil {
		return false
	}
	snap, ok := c.st.Get(childID)
	return ok && snap.Kind == protocol.KindClaude
}

// sendFrame is the raw write path to a child. Everything that reaches a child
// goes through here, INCLUDING inbox delivery: that is why it must never call
// Send, on pain of infinite recursion.
func (c *Controller) sendFrame(childID string, frame json.RawMessage) error {
	// new_session and switch_session are handled via kill+respawn rather than
	// forwarded to pi (spec §5.1).
	if decision, ok := inspect(frame); ok {
		return c.handleInterceptedSend(childID, decision)
	}

	// Claude abort: claude -p has no in-band abort frame and can only be
	// interrupted by signalling the process. Intercept abort for claude
	// children and run the interrupt+resume cycle; pi children fall through and
	// forward abort natively to --mode rpc.
	if isAbortFrame(frame) && c.isClaudeAbortTarget(childID) {
		return c.handleClaudeAbort(childID)
	}

	if err := c.validateSendTarget(childID); err != nil {
		return err
	}

	ch, ok := c.cm.Get(childID)
	if !ok {
		return &connectapi.ControllerError{Code: protocol.ErrChildNotFound, Message: "child not found: " + childID}
	}

	// Mark a claude user frame BEFORE the write: the process may answer (an
	// assistant frame) before Send returns, and a mark landing after that would
	// stick. A failed write clears it below.
	claudeFrame := c.isClaudeKind(childID)
	if claudeFrame {
		c.claudeDeliveries.markUserWritten(childID)
		// Re-read the relaunch hold AFTER the mark: the relaunch sets the hold
		// before it reads userFramePending, so one side always sees the other.
		// A hold set since deliverInbox's check means this row must stay
		// pending for the replacement process rather than be written to the
		// process about to be stopped.
		if c.claudeRelaunchHeld(childID) {
			c.claudeDeliveries.unmarkUserWritten(childID)
			return errInboxRelaunchHeld
		}
	}
	if err := ch.Send(frame); err != nil {
		if claudeFrame {
			c.claudeDeliveries.unmarkUserWritten(childID)
		}
		msg := err.Error()
		if strings.Contains(msg, "backpressure") {
			return &connectapi.ControllerError{Code: protocol.ErrBackpressure, Message: msg}
		}
		if strings.Contains(msg, "shutting down") {
			return &connectapi.ControllerError{Code: protocol.ErrChildShuttingDown, Message: msg}
		}
		return err
	}
	return nil
}

// handleInterceptedSend handles new_session and switch_session by killing the
// current child process and re-spawning it with the same childId (spec §5.1).
// Per-child subscriptions are preserved across the kill+resume cycle so that
// clients observe a seamless transition. A synthesized pi-level response is
// delivered to subscribers after the new process is ready.
func (c *Controller) handleInterceptedSend(childID string, decision interceptDecision) error {
	snap, ok := c.st.Get(childID)
	if !ok {
		return &connectapi.ControllerError{
			Code:    protocol.ErrChildNotFound,
			Message: "child not found: " + childID,
		}
	}

	// Refuse both commands outright for an agent child. Every piece of the
	// respawn below assumes a child whose conversation identity lives in a pi
	// session file that --session can point at; an agent child's conversation
	// is keyed by the daemon's child id instead. buildAgentArgv ignores
	// ResumeSession entirely, and appendDaemonRef pins --ref to the SAME
	// unchanged childID (deliberately, so a caller cannot aim one child at
	// another's history) — so a respawn here reattaches the ENTIRE prior
	// conversation and reports success. A user who asked for a fresh session
	// would get their old one back with nothing to indicate it.
	//
	// Before RespawnChild was routed through resolveSpawnPlan this produced a
	// dead child, which at least told the user something was wrong. Failing
	// loudly is the honest replacement; it stays this way until agent
	// conversations have an identity of their own, separate from the child id.
	if snap.Kind == protocol.KindFundi {
		return &connectapi.ControllerError{
			Code: protocol.ErrInvalidArgs,
			Message: string(decision.Type) + " is not supported for an agent child: an agent conversation is " +
				"identified by the child id itself, so a respawn would silently reattach the same conversation " +
				"rather than starting a new one. Spawn a new agent child instead.",
		}
	}

	// Refuse for a script child too, and before the kill — the fundi refusal
	// above makes the same point the other way: killing-and-then-failing
	// leaves the caller with a dead child AND an error, the worst of both. A
	// script has no session to switch to, and respawn is off for the kind (a
	// script's exit is its result): a respawn here would silently start the
	// work over, reporting success for a different run.
	if snap.Kind == protocol.KindScript {
		return &connectapi.ControllerError{
			Code: protocol.ErrInvalidArgs,
			Message: string(decision.Type) + " is not supported for a script child: a script has no session " +
				"and cannot be respawned — its exit is its result, so a respawn would silently start the " +
				"work over. Spawn a new script child instead.",
		}
	}

	// Gracefully shut down the current child.
	if _, err := c.Kill(context.Background(), childID, respawnShutdownGrace, respawnKillGrace); err != nil {
		var ce *connectapi.ControllerError
		if !errors.As(err, &ce) ||
			(ce.Code != protocol.ErrChildExited && ce.Code != protocol.ErrChildShuttingDown) {
			return fmt.Errorf("intercept kill: %w", err)
		}
	}

	// Spin-wait for handleChildExit (running on the monitorChild goroutine) to
	// call cm.Remove. Kill returns once c.done is closed (process reaped), but
	// monitorChild runs concurrently and calls handleChildExit shortly after.
	// We must wait for cm.Remove to complete; otherwise RespawnChild.cm.Add
	// races with handleChildExit.cm.Remove and the new entry can be deleted
	// immediately, causing the restored subscribers to be silently dropped.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if _, alive := c.cm.Get(childID); !alive {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}

	// Respawn the child with the same childId, applying the session override
	// dictated by the intercepted command (spec §5.1).
	sessionPath := "" // new_session: let pi create a fresh session
	if decision.Type == interceptSwitchSession {
		sessionPath = decision.SessionPath
	}
	if _, err := c.RespawnChild(context.Background(), childID, sessionPath); err != nil {
		return fmt.Errorf("intercept respawn: %w", err)
	}

	return nil
}

// isAbortFrame reports whether a raw frame is the normalized abort
// command ({"type":"abort"}). Used to special-case claude children, whose
// headless stream-json stdin has no abort frame (see handleClaudeAbort).
func isAbortFrame(frame []byte) bool {
	if len(frame) == 0 {
		return false
	}
	var hdr struct {
		Type string `json:"type"`
	}
	if err := json.Unmarshal(frame, &hdr); err != nil {
		return false
	}
	return hdr.Type == "abort"
}

// liveOrRecordedSessionID is the session a claude restart resumes: the id the
// running process announced, else the one the store recorded. A claude child
// resumed after a daemon restart prints no system/init until its next prompt,
// so its live id is empty while the recorded one still names the conversation.
func liveOrRecordedSessionID(ch *child.Child, snap childstore.Snapshot) string {
	if id := ch.Metadata().SessionID; id != "" {
		return id
	}
	return snap.SessionID
}

// handleClaudeAbort cancels an in-flight turn on a claude child. claude -p has
// no in-band abort frame, so we SIGINT the process (claude flushes a
// "[Request interrupted by user]" frame + result:error_during_execution, which
// the translator turns into agent_end so the TUI unblocks, and persists the
// turn), wait for exit, then re-spawn with --resume <session_id> via the
// kind-aware Resume. The childID and per-child subscribers are preserved.
func (c *Controller) handleClaudeAbort(childID string) error {
	c.disarmFencedClear(childID, nil)
	ch, ok := c.cm.Get(childID)
	if !ok {
		return &connectapi.ControllerError{Code: protocol.ErrChildNotFound, Message: "child not found: " + childID}
	}
	snap, ok := c.st.Get(childID)
	if !ok {
		return &connectapi.ControllerError{Code: protocol.ErrChildNotFound, Message: "child not found: " + childID}
	}
	if snap.Status == protocol.StatusShuttingDown {
		return &connectapi.ControllerError{Code: protocol.ErrChildShuttingDown, Message: "child is shutting down"}
	}
	if snap.Status == protocol.StatusExited {
		return &connectapi.ControllerError{Code: protocol.ErrChildExited, Message: "child has exited"}
	}

	// A daraja-routed claude child never exits on abort: the relay stream and
	// the Child object survive a Restart by design (see the daraja design
	// doc's "The relay stream survives a restart"), so the local-subprocess
	// dance below (Interrupt + wait-for-Exited + Resume) does not apply —
	// there is nothing to wait for and nothing to re-spawn from rafikid's
	// side. rafiki/executor is set only for a daraja-routed claude child
	// (claudeRunner/Task 7), never for the local-subprocess fallback.
	if snap.Labels["rafiki/executor"] != "" {
		return c.handleDarajaClaudeAbort(childID, ch, snap)
	}

	// Resume threads --resume <snap.SessionID>. The store's SessionID is synced
	// lazily by monitorChild on the first bus event, but claude's system/init
	// produces no bus frame, so snap.SessionID can lag the live sniffed value
	// (which is set right after init, at spawn). Read the live metadata and
	// persist it before Resume so the resumed child actually continues the
	// conversation rather than silently starting a fresh session. Without any
	// sniffed id there is nothing to resume — refuse rather than discard history
	// (this window only exists before claude's first system/init).
	sessionID := liveOrRecordedSessionID(ch, snap)
	if sessionID == "" {
		return &connectapi.ControllerError{Code: protocol.ErrInvalidArgs, Message: "cannot abort claude child before its session is established"}
	}
	if snap.SessionID != sessionID {
		_ = c.st.Update(childID, func(s *childstore.Session) { s.SessionID = sessionID })
	}

	// Armed before the signal so the launch's teardown keeps whatever the dying
	// process was handed and never took into a request; see resendUndelivered.
	c.claudeDeliveries.beginAbort(childID)
	if err := ch.Interrupt(); err != nil {
		c.claudeDeliveries.cancelAbort(childID)
		return fmt.Errorf("claude abort interrupt: %w", err)
	}

	// Wait for the process to exit (status flips to Exited via handleChildExit).
	// Escalate to a hard Kill if SIGINT didn't take within the grace window.
	deadline := time.Now().Add(3 * time.Second)
	exited := false
	for time.Now().Before(deadline) {
		if snap, ok := c.st.Get(childID); ok && snap.Status == protocol.StatusExited {
			exited = true
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if !exited {
		if _, err := c.Kill(context.Background(), childID, abortShutdownGrace, abortKillGrace); err != nil {
			var ce *connectapi.ControllerError
			if !errors.As(err, &ce) || (ce.Code != protocol.ErrChildExited && ce.Code != protocol.ErrChildShuttingDown) {
				return fmt.Errorf("claude abort kill: %w", err)
			}
		}
		// Wait again for Exited.
		deadline = time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if snap, ok := c.st.Get(childID); ok && snap.Status == protocol.StatusExited {
				break
			}
			time.Sleep(5 * time.Millisecond)
		}
	}

	// Wait for handleChildExit to call cm.Remove before calling Resume, which
	// calls cm.Add. If cm.Add races with cm.Remove, the new entry can be
	// silently deleted.
	cmDeadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(cmDeadline) {
		if _, alive := c.cm.Get(childID); !alive {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}

	// Re-spawn resumed. apiKey "" is correct for claude (auth via CLAUDE_CONFIG_DIR,
	// no --api-key); Resume uses snap.SessionID for kind == "claude".
	lost := c.claudeDeliveries.takeCarried(childID)
	if _, err := c.Resume(context.Background(), childID, ""); err != nil {
		c.parkUndelivered(childID, lost)
		return fmt.Errorf("claude abort resume: %w", err)
	}
	c.resendUndelivered(childID, lost)

	return nil
}

// handleDarajaClaudeAbort aborts a daraja-routed claude child's in-flight
// turn. Unlike handleClaudeAbort's local-subprocess path, this makes exactly
// ONE call: Pool.Restart asks daraja to SIGINT-wait-respawn atomically on its
// own machine (grace mirrors handleClaudeAbort's own 3s SIGINT window before
// escalating to SIGKILL — see the design doc's "Restart" section). The Child
// object, its relay stream, and its subscribers all survive untouched: there
// is no exit to wait for and no Resume to re-spawn, because daraja's Restart
// already did both halves of that in one round trip. darajapool.Runner's
// pending-reset flag (set from the SAME RelayResponse_Restarted event this
// call's Restart produces) makes readStdout reset the claude translator's
// stale turnActive/model/message state before it sees the replacement
// process's first frame — see Runner.TakeResetPending and
// claudeProvider.ResetState.
//
// rafikid supplies the ChildSpec (kind, model, resume_session, permission
// mode) explicitly rather than passing spec=nil (which would tell daraja to
// reuse whatever ChildSpec it was ORIGINALLY launched with): the original
// launch's ChildSpec has an empty resume_session (a fresh conversation has no
// session yet), so reusing it would respawn claude into a brand-new
// conversation and silently discard history. This mirrors handleClaudeAbort's
// own comment about resolving the live sniffed session id, and matches
// claudeRunner's own PermissionMode default exactly, so a restarted process
// is launched the same way the original one was.
func (c *Controller) handleDarajaClaudeAbort(childID string, ch *child.Child, snap childstore.Snapshot) error {
	if c.darajaPool == nil {
		return &connectapi.ControllerError{Code: protocol.ErrInvalidArgs, Message: "daraja pool not wired"}
	}
	sessionID := liveOrRecordedSessionID(ch, snap)
	if sessionID == "" {
		return &connectapi.ControllerError{Code: protocol.ErrInvalidArgs, Message: "cannot abort claude child before its session is established"}
	}
	artifact, err := c.loadMemoryBlock(c.controlContext(), childID)
	if err != nil {
		return err
	}
	if snap.SessionID != sessionID {
		_ = c.st.Update(childID, func(s *childstore.Session) { s.SessionID = sessionID })
	}
	spec := c.darajaClaudeAbortSpec(childID, snap, sessionID)
	req := resumeRequestFromSnapshot(snap, "")
	mcp := ch.RelaunchMCPConfigured()
	var warnings []string
	req.MemoryBlock, req.SuppressRecallNudge = c.relaunchMemory(childID, artifact, c.resumeOwnerUserID(c.controlContext(), childID, snap), mcp, &warnings)
	if c.pins != nil {
		if _, err := c.stageLocalClaudePins(c.controlContext(), &req, childID, snap.OwnerUserID, mcp, true); err != nil {
			return spawnPinsError(err)
		}
	}
	req.CompactGuidance = c.compactions != nil && isPinAgent(snap)
	spec.Claude.AppendSystemPrompt = claudeargv.LaunchAppendix(req, mcp)
	// No exit teardown runs here (the Child and its launch generation survive
	// the restart), so the undelivered messages are taken now. A failed restart
	// still resends them: the process state is unknown, and a duplicate is
	// better than a message the user believes arrived.
	lost := c.claudeDeliveries.retireOutstanding(childID)
	// The killed process's open tasks will never report an end; the restart is
	// a new launch under the same generation, so its task set starts empty.
	c.resetClaudeTasksForRestart(childID)
	_, err = c.darajaPool.Restart(context.Background(), childID, spec, 3*time.Second)
	c.resendUndelivered(childID, lost)
	if err != nil {
		return fmt.Errorf("claude abort restart: %w", err)
	}
	c.publishRelaunchWarnings(childID, warnings)
	return nil
}

// Background relaunches and aborts have no Resume response. Publish the same
// diagnostics as operator events, not model messages or turn failures.
func (c *Controller) publishRelaunchWarnings(childID string, warnings []string) {
	for _, warning := range warnings {
		slog.Warn("resume warning", "childId", childID, "warning", warning)
		c.publishEvent(childID, &rafikiv1.Event{
			ChildId: childID, Ts: timestamppb.Now(),
			Payload: &rafikiv1.Event_Warning{Warning: &rafikiv1.WarningEvent{Message: warning}},
		})
	}
}

// darajaClaudeAbortSpec builds the abort restart spec for childID from the
// selection its current launch actually used, which the launcher recorded.
// Aborting never lists again: a fresh listing would cost a Claude Code
// startup and could change the flags the running process was launched with.
func (c *Controller) darajaClaudeAbortSpec(childID string, snap childstore.Snapshot, sessionID string) *darajapb.ChildSpec {
	return buildDarajaAbortSpec(snap, sessionID, c.launchedClaudeToolSelection(childID))
}

// buildDarajaAbortSpec builds the ChildSpec a daraja-routed claude abort
// restarts with. Pulled out of handleDarajaClaudeAbort as a pure function so
// its one job — reconstruct an equivalent launch spec but with the FRESH
// sniffed session id — is unit-testable with no pool, no connection, and no
// child.Child at all. See handleDarajaClaudeAbort's doc comment for why the
// spec cannot be nil (which would tell daraja to reuse the ORIGINAL launch's
// spec, whose resume_session is empty).
func buildDarajaAbortSpec(snap childstore.Snapshot, sessionID string, toolSelection *protocol.ClaudeLaunchTools) *darajapb.ChildSpec {
	return &darajapb.ChildSpec{
		Kind: darajapb.Kind_KIND_CLAUDE,
		Claude: &darajapb.ClaudeParams{
			Model:         snap.Model,
			ResumeSession: sessionID,
			// Matches claudeRunner's own default exactly (agent_runtime.go) —
			// a daemon-managed child has no human to answer an interactive
			// permission prompt, restarted or not. The constant, not a literal:
			// the same word the two launch paths state.
			PermissionMode: claudeargv.PermissionModeBypass,
			// AppendSystemPrompt and ExtraArgs are argv-shaped RESTART fields,
			// unlike the launch-only block below: daraja rebuilds the child's
			// argv from this spec on every Restart, so dropping either here
			// silently restarts the child without the system-prompt appendix
			// and operator flags it was launched with. (Contrast the
			// launch-only block — ProxyUrl/ProxyToken/PassthroughAuth/
			// AutoCompactWindow/RecordRequests — which this function
			// deliberately omits: those are launch-only (see the proto comment
			// on ClaudeParams) — daraja's environment is fixed at ITS OWN
			// process startup and a Restart never rebuilds it, only argv. The
			// Restart RPC's spec is used purely for argv.)
			// WorkspaceTools joins them: the disallow list and the workspace
			// paragraph are argv too, and an abort restart that dropped the mode
			// would hand back the built-ins the child's MCP replacements replace.
			AppendSystemPrompt: snap.AppendSystemPrompt,
			ExtraArgs:          snap.ExtraArgs,
			WorkspaceTools:     snap.WorkspaceTools,
			// The resolved tool selection is argv as well. An abort restart
			// carries the selection the process was actually launched with (the
			// launcher's resolved record, never a fresh listing); dropping it
			// would restore every Claude Code server and built-in the launch
			// denied.
			ToolSelection: daraja.ToolSelectionToProto(toolSelection),
		},
	}
}

// ─── monitorChild ─────────────────────────────────────────────────────────────

// monitorChild runs as a goroutine for each live child. It consumes the
// child's bus frames, delivers status transitions, handles rename detection,
// model-label updates, and child exit.
//
// Status transitions are DRAINED from the child, never sampled off Status().
// The state machine transitions on the child's readStdout goroutine, which runs
// far ahead of this loop's consumption of the bus (a JSON header decode per
// frame versus a store lookup and three subscriber fan-outs), so a turn whose
// frames arrive in one burst used to complete its whole idle→streaming→idle
// round trip between two samples and lose BOTH ends of it — a subscriber
// watching a fast turn saw nothing at all. Draining is loss-free whatever the
// relative speed of the two goroutines.
func (c *Controller) monitorChild(childID string, ch *child.Child) {
	busCh, cancel := ch.Bus().Subscribe()
	defer cancel()

	// drainChildStatus (below) is the ONLY path from a child-side transition to
	// handleStatusChange, and once this goroutine is running it is the only
	// caller, which is what keeps delivery exactly-once.
	drainStatus := func() { c.drainChildStatus(childID, ch) }

	// Initialise last-known name from the store so we can detect renames.
	// Initialise last-known model so we can detect model changes (set_model/cycle_model).
	lastKnownName := ""
	lastKnownModel := ""
	lastKnownSessionID := ""
	lastKnownSessionFile := ""
	slashSynced := false
	if snap, ok := c.st.Get(childID); ok {
		lastKnownName = snap.Name
		lastKnownModel = joinModel(snap.Provider, snap.Model)
		lastKnownSessionID = snap.SessionID
		lastKnownSessionFile = snap.SessionFile
	}

	for {
		select {
		case _, ok := <-busCh:
			if !ok {
				// Bus was closed (shouldn't happen in normal operation).
				// Drain first: a transition recorded just before the bus went
				// away is still owed to the store, and handleChildExit reports
				// the store's status as last_status.
				drainStatus()
				c.handleChildExit(childID, ch)
				return
			}
			// Emit any status transitions this frame (or an earlier one) caused,
			// keeping the store in sync. Draining here rather than only on the
			// StatusChanged wake keeps a status change behind the frames that
			// produced it in the common case: handleFrame records a transition
			// only after publishing the frame that caused it.
			drainStatus()

			// Detect session name changes produced by the sniffer. The sniffer
			// updates Metadata().SessionName when set_session_name completes.
			// Polling on each bus event is the right moment because the sniffer
			// update happens in the same readStdout goroutine that feeds the bus
			// (spec §7.5).
			md := ch.Metadata()
			if md.SessionName != "" && md.SessionName != lastKnownName {
				c.handleChildRenamed(childID, md.SessionName, lastKnownName)
				lastKnownName = md.SessionName
			}

			// Detect model changes from set_model / cycle_model responses.
			// Update the store and persist.
			if md.Model != "" && md.Model != lastKnownModel {
				c.handleModelChange(childID, md.Model)
				lastKnownModel = md.Model
			}

			// Sync session id / file once they appear. For ReadyOnSpawn children
			// (claude) the process is silent until prompted, so these are unknown
			// at spawn and only surface on the first turn's init; without this the
			// store would keep the empty session id captured at activate time and
			// resume could not re-attach.
			//
			// A claude child already holding an id is a different case: the id
			// it reports now naming another session means the process started a
			// new conversation under this child. That ends the child rather
			// than overwriting the id, so the row keeps pointing at the
			// original conversation and a resume goes back to it.
			if s, held := c.compactionHeld(childID); held && s != "" && c.managedClaudeCutActive(childID) {
				// A compaction may adopt only through the exact init callback.
			} else if md.SessionID != "" && md.SessionID != lastKnownSessionID && c.refuseClaudeSessionIDChange(childID, lastKnownSessionID, md.SessionID) {
				// Neither id nor file is synced from a process being ended.
			} else if (md.SessionID != "" && md.SessionID != lastKnownSessionID) ||
				(md.SessionFile != "" && md.SessionFile != lastKnownSessionFile) {
				c.handleSessionMetaChange(childID, md.SessionID, md.SessionFile)
				lastKnownSessionID = md.SessionID
				lastKnownSessionFile = md.SessionFile
			}

			// Capture claude's advertised slash commands once they appear
			// (claude emits them in the init frame; static for the session).
			if len(md.SlashCommands) > 0 && !slashSynced {
				sc := md.SlashCommands
				_ = c.st.Update(childID, func(s *childstore.Session) { s.SlashCommands = sc })
				slashSynced = true
			}

		case <-ch.StatusChanged():
			// A transition was recorded without a bus frame following it — the
			// last one of a turn. Without this wake it would sit in the queue
			// until the next frame arrived, which for a child that has gone
			// quiet is never.
			//
			// This is the shape that bites: the burst tests do NOT cover this
			// case and pass with this branch deleted, because readStdout
			// records before monitorChild consumes the frame that caused it.
			drainStatus()

		case <-ch.Done():
			// Then the transitions the frames caused, BEFORE handleChildExit:
			// after handleChildExit a transition would be unreachable
			// (cm.Remove drops the child). Draining first also means the exit
			// event's last_status reflects the child's real final status.
			//
			// This drain is DEFENSIVE, and deliberately kept as such: no test
			// covers it, and deleting it breaks nothing (30 runs of the
			// burst-then-exit test and the full suite stay green). The window it
			// closes is real but narrow — the wake token is set strictly before
			// done closes, so a parked monitorChild takes the StatusChanged case
			// and drains before the reap even completes. Losing a transition here
			// needs monitorChild to be busy across the whole record→reap interval
			// AND the select to pick Done over an equally-ready StatusChanged.
			// Cheap insurance against a uniformly-random select; do not read the
			// absence of a failing test as evidence it is unnecessary.
			drainStatus()
			c.handleChildExit(childID, ch)
			return
		}
	}
}

// drainChildStatus emits every status transition the child has queued, oldest
// first. It is used by activateLiveChild to flush the startup transitions
// synchronously, before monitorChild takes over draining for the rest of the
// child's life. Only one goroutine drains a given child at a time: this call
// completes before `go c.monitorChild` starts.
func (c *Controller) drainChildStatus(childID string, ch *child.Child) {
	for _, t := range ch.DrainTransitions() {
		c.handleStatusChange(childID, t.To, t.From)
		c.syncWorkerSilence(childID, ch, t.To)
	}
}

func (c *Controller) handleStatusChange(childID string, newStatus, prev protocol.Status) {
	if newStatus == protocol.StatusCompacting || prev == protocol.StatusCompacting {
		c.observeClaudePinStatus(childID, newStatus, prev)
	}
	// now feeds only the transition announcement's timestamp — hoisted here
	// because that is where every other status-change timestamp in this
	// function is captured. A working spell's start and its heartbeat deadline
	// are measured on the controller's own clock (c.now()), never this
	// wall-clock reading.
	now := time.Now()
	storePrev, ok, applied := c.st.SetStatusUnlessExited(childID, newStatus)
	if !applied {
		// The stored row is already StatusExited, which is terminal. A stop's
		// shutting_down that raced the child's own exit (Interrupt, a foreign
		// kill, a crash) must not resurrect it: an exited child is never
		// shutting_down, and leaving it here strands relaunches that read the
		// row as "still settling". Drop the stale transition whole.
		return
	}
	// Held peer rows go out when the target turns idle, and for free when it
	// starts a turn for any other reason.
	if ok && prev == protocol.StatusCompacting && newStatus != protocol.StatusCompacting {
		c.noteCompactAttemptEnded(childID)
	}
	if ok && newStatus == protocol.StatusIdle {
		c.kickCompaction(childID)
	}
	if ok && newStatus != storePrev && (newStatus == protocol.StatusIdle || (peerMidTurn(newStatus) && !peerMidTurn(storePrev))) {
		c.kickTrackedPeerInbox(childID)
	}
	// Publish onto the native/rafiki-v1 event stream so the TUI rail can
	// render a working spinner and an accurate glyph. This is the ONLY
	// producer of agent_status in the whole daemon, and it is deliberately
	// here rather than in a per-kind path: handleStatusChange already fires
	// for every kind (pi/claude via ch.DrainTransitions, fundi via the same
	// StateMachine driven by its own pi-shaped frames -- see child.Child's
	// handleFrame), so one call site covers all of them. Before this, the
	// rail's Status was frozen at whatever ListChildren reported when the TUI
	// last (re)seeded -- the working spinner and glyph never moved again for
	// the rest of the attachment, no matter which kind of child it was.
	if ok && storePrev != newStatus {
		c.publishEvent(childID, &rafikiv1.Event{
			ChildId: childID,
			Ts:      timestamppb.New(now),
			Payload: &rafikiv1.Event_AgentStatus{AgentStatus: &rafikiv1.AgentStatus{State: string(newStatus)}},
		})
	}
	// An LLM child settles every turn, so a result set by an EARLIER turn would
	// otherwise ride a later settle fragment (notifySubagentSettled carries
	// whatever Result is stored at settle time). Clear it when a new turn
	// starts — the transition out of a non-working status into a working one.
	// A compaction entered from idle (a manual /compact) is not a turn: it runs
	// no model turn of its own, so it must not discard a result the parent has
	// not read yet. Compaction mid-turn is working → working and never reaches
	// here.
	// Script children are exempt: their result is the work product of the whole
	// run, not of one turn. The check lives inside the Update closure, not in a
	// preceding Get: SetResult runs on a Connect handler goroutine, and a result
	// landing between a Get and the Update would otherwise be wiped. The guard
	// means the clear mutates only when a result was actually present, so the
	// ordinary per-turn status churn costs no extra row write — persistence is
	// this function's unconditional tail writeRecord, not a second one here.
	if ok && !isWorkingStatus(storePrev) && isWorkingStatus(newStatus) && newStatus != protocol.StatusCompacting {
		// A new turn cancels a task-end fallback: its own end is the trigger.
		c.cancelClaudeTaskEndFallback(childID)
		if err := c.st.Update(childID, func(s *childstore.Session) {
			// A new turn consumes whatever the previous turn left for the
			// operator: the last turn's error goes with the result, for EVERY
			// kind, so a fundi/claude/script child all clear on turn start. Only
			// mutate when something is present, so ordinary status churn costs no
			// extra row write; the script-exempt Result clear keeps its own guard.
			if (s.Kind != protocol.KindScript && s.Result != "") || s.LastTurnError != "" {
				if s.Kind != protocol.KindScript {
					s.Result = ""
				}
				s.LastTurnError = ""
			}
		}); err != nil {
			slog.Warn("clear turn result", "childId", childID, "error", err)
		}
	}
	// Release any event batches deferred while this child was mid-turn.
	// This is rafiki's turn-end drain; it is why no busy-poller is needed.
	if ok && newStatus == protocol.StatusIdle && storePrev != protocol.StatusIdle {
		// A turn ended: the turn-end relaunch check runs here too, because a
		// stdout TurnEnd is published before the store shows this idle
		// transition, so the TurnEnd hook can find the child still working.
		c.cancelClaudeTaskEndFallback(childID)
		c.checkClaudeRelaunch(childID)
		if c.evbuf != nil {
			if isWorkingStatus(storePrev) {
				c.notifyTurnEnd(childID)
			}
			c.evbuf.DrainIdle(childID)
		}
		// Retry anything a failed immediate delivery left pending. Outside the
		// evbuf guard: the inbox is the durable queue whether or not an event
		// buffer is configured. On its own goroutine, because this runs on
		// monitorChild's status path and must not be held up by a database
		// round trip.
		go c.drainInbox(c.inbox, childID)
		c.releaseVolatileSettles(childID)
		c.heartbeats.stopWorking(childID)
		// The spell is over: its check-in deadline must not outlive it (the
		// fire-time status re-check is the belt; this cancellation is the
		// braces).
		c.cancelTimer(heartbeatKey(childID))
		// The turn just settled: if the upstream's latest verdict for this
		// child was a 429, that verdict is what killed it — schedule the
		// auto-resume (claude children only; the gate is inside). In-memory
		// work only, so it stays on the status path.
		c.maybeRateLimitResume(childID)
	}
	if ok && isWorkingStatus(newStatus) {
		// A working→working transition (streaming → tool_running) is not a
		// new spell: startWorking reports false and the deadline is left
		// where it was. Only a genuinely new spell arms a check-in.
		if c.heartbeats.startWorking(childID, c.now()) {
			c.armHeartbeat(childID)
		}
	}
	// A graceful shutdown overwrites EVERY live child's status with
	// shutting_down — idle and mid-turn alike — and status is recovery's only
	// resume signal. Stamp what the child was doing BEFORE the overwrite so a
	// restarted daemon can still tell "was working, cycle lost" from "was
	// idle"; the claude continuation prompt keys off it. It gates a nudge,
	// never a resume (status gates that), so the last_status-never-gates rule
	// is untouched. The tail writeRecord below persists the label with the
	// shutting_down status in one upsert.
	if ok && newStatus == protocol.StatusShuttingDown && isWorkingStatus(prev) {
		if err := c.st.Update(childID, func(s *childstore.Session) {
			if s.Labels == nil {
				s.Labels = map[string]string{}
			}
			s.Labels[preShutdownStatusLabel] = string(prev)
		}); err != nil {
			slog.Warn("stamp pre-shutdown status", "childId", childID, "error", err)
		}
	}
	if err := c.writeRecord(childID); err != nil {
		slog.Warn("write state record after status change", "childId", childID, "error", err)
	}
	// Refresh this child's operator display state (and its ancestors') after
	// the transition is persisted. A non-blocking enqueue: the surrounding code
	// is explicit that a database round trip must not hold up this status path.
	c.refreshDisplayState(childID)
}

// handleModelChange updates the store's Provider/Model fields and the
// rafiki/model + rafiki/provider auto-labels when the sniffer detects a model change
// via set_model or cycle_model responses.
func (c *Controller) handleModelChange(childID, modelStr string) {
	provider, model := splitModel(modelStr)
	_ = c.st.Update(childID, func(s *childstore.Session) {
		s.Provider = provider
		s.Model = model
		if s.Labels == nil {
			s.Labels = make(map[string]string)
		}
		if provider != "" {
			s.Labels["rafiki/provider"] = provider
		} else {
			delete(s.Labels, "rafiki/provider")
		}
		if model != "" {
			s.Labels["rafiki/model"] = model
		} else {
			delete(s.Labels, "rafiki/model")
		}
	})
	if err := c.writeRecord(childID); err != nil {
		slog.Warn("write state record after model change", "childId", childID, "error", err)
	}
}

// refuseClaudeSessionIDChange reports whether reported is a CHANGE of the
// session id a claude child already holds, and if so ends the child (once per
// launch). A claude child whose /clear was accepted adopts the next id it
// reports, once, and any other id change ends the child. Every other kind has
// none, and a child holding no id yet simply adopts its first one — so only a
// claude child with a held id can trip it. Callers must not store a refused id.
//
// The OnMeta hook and monitorChild can both report the same system/init.
// Use the publication stripe for the store-holds check and one-shot adoption,
// so neither a duplicate report nor a context warning can interleave with
// the reset. No separate session lock is needed.
func (c *Controller) refuseClaudeSessionIDChange(childID, held, reported string) bool {
	if held == "" || reported == "" || held == reported {
		return false
	}
	unlock := c.publishLocks.lock(childID)
	defer unlock()

	snap, ok := c.st.Get(childID)
	if !ok || snap.Kind != protocol.KindClaude {
		return false
	}
	// The other call site already adopted reported: its `held` is stale, but
	// the store now carries the reported id, so this is not a change.
	if snap.SessionID == reported {
		return false
	}
	// A /clear was accepted for this child, so the next id it reports is the
	// intentional one. Adopt it once and persist it.
	if arm, armed := c.clearExpected.Load(childID); armed {
		if _, fenced := arm.(*captureClearArm); fenced {
			return true // only the exact stdout callback can adopt
		}
		if !c.clearExpected.CompareAndDelete(childID, arm) {
			return true
		}
		c.resetContextNotices(childID)
		if c.st.Update(childID, func(s *childstore.Session) { s.SessionID = reported }) == nil {
			c.persistClaudeClear(snap, reported)
		}
		return false
	}
	if _, already := c.sessionIDEnded.LoadOrStore(childID, struct{}{}); !already {
		go c.endChildOnSessionIDChange(childID, held, reported)
	}
	return true
}

// endChildOnSessionIDChange ends a claude child whose process reported a
// session id other than the one it holds. The stored id is left alone on
// purpose, and the reason goes on the row, so the failure is visible and the
// original conversation is still the one a resume returns to. A broken child
// now is better than a conversation silently split across sessions: capture
// keys on the child, so a second session would write over the first's history.
//
// It runs on its own goroutine: Kill waits for monitorChild's handleChildExit
// to remove the child, and the caller IS monitorChild.
func (c *Controller) endChildOnSessionIDChange(childID, was, now string) {
	reason := fmt.Sprintf("claude session id changed from %s to %s; the child was ended instead of continuing in a different conversation", was, now)
	slog.Error("claude child reported a different session id; ending it", "childId", childID, "was", was, "now", now)
	_ = c.st.Update(childID, func(s *childstore.Session) {
		if s.Labels == nil {
			s.Labels = make(map[string]string)
		}
		s.Labels["rafiki/session-error"] = reason
	})
	if err := c.writeRecord(childID); err != nil {
		slog.Warn("write state record after session id change", "childId", childID, "error", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if _, err := c.Kill(ctx, childID, 5*time.Second, 5*time.Second); err != nil {
		slog.Error("end child after session id change", "childId", childID, "error", err)
	}
}

// handleSessionMetaChange syncs the child's sniffed session id / file into the
// store and persists the record. For ReadyOnSpawn children (claude) these are
// unknown at spawn — the process is silent until prompted — and only appear on
// the first turn's init; without this sync the store keeps the empty session id
// captured at activate time and resume cannot re-attach.
func (c *Controller) handleSessionMetaChange(childID, sessionID, sessionFile string) {
	_ = c.st.Update(childID, func(s *childstore.Session) {
		if sessionID != "" {
			s.SessionID = sessionID
		}
		if sessionFile != "" {
			s.SessionFile = sessionFile
		}
	})
	if err := c.writeRecord(childID); err != nil {
		slog.Warn("write state record after session meta change", "childId", childID, "error", err)
	}
}

// handleChildRenamed updates the store when the sniffer detects that the
// child's process changed its session name.
//
// The name here is the child's own report, not a request: nothing has admitted
// it. Applying it unchecked can walk the child onto a name a live SIBLING
// already holds, and then every later writeRecord for the child fails against
// child_sibling_name_live — it silently stops persisting its session id, which
// is the row a resume needs. So the same pre-read Rename does runs first: a
// name a DIFFERENT live sibling holds is skipped, and the process keeps
// displaying what it reported while the store keeps the old name. A failed
// check skips it too — an unchecked name is never applied.
//
// monitorChild (the only caller) has no context to lend: it is a goroutine
// loop over the child's bus, started with `go`. So this takes a background
// context bounded by renameCheckTimeout rather than an invented one.
func (c *Controller) handleChildRenamed(childID, newName, previous string) {
	_ = previous // kept in the signature: the previous name is caller context
	snap, ok := c.st.Get(childID)
	if !ok {
		return
	}
	if c.children != nil {
		// "" parent (no parent label) is top level, and ParentOf reads the same
		// rafiki/parent label the index groups by — the same sibling set Rename
		// checks.
		parent, _ := c.st.ParentOf(childID)
		ctx, cancel := context.WithTimeout(context.Background(), renameCheckTimeout)
		holderID, holderStatus, taken, err := c.children.NameHolder(ctx, snap.OwnerUserID, parent, newName)
		cancel()
		if err != nil {
			slog.Warn("skip session rename: the name cannot be checked",
				"childId", childID, "name", newName, "error", err)
			return
		}
		if taken && holderID != childID {
			slog.Debug("skip session rename: a live sibling holds the name",
				"childId", childID, "name", newName, "holder", holderID, "holderStatus", holderStatus)
			return
		}
	}
	_ = c.st.Rename(childID, newName)
}

// renameCheckTimeout bounds the sibling-name pre-read on the sniffer's rename
// path. The caller is a per-child monitor goroutine: a stalled database must
// not park it indefinitely.
const renameCheckTimeout = 5 * time.Second

func (c *Controller) handleChildExit(childID string, ch *child.Child) {
	// A child that has exited cannot have its conversation captured again, so
	// its tool-call times are no longer worth keeping.
	c.toolTimes.dropChild(childID)
	c.syncWorkerSilence(childID, ch, protocol.StatusExited)
	res := ch.ExitResult()
	c.notePinExit(childID, res.Abandoned)
	recCode, exitSignal := recordedExit(res)
	now := time.Now()
	if exitSnap, ok := c.st.Get(childID); ok {
		c.fleet.exit(spawnKindLabel(exitSnap.Kind), recCode, exitSignal)
	}

	// A spontaneous exit KEEPS its rate-limit watch: the fire path relaunches
	// an exited child via Resume, which is the whole point of keeping it. The
	// exits that must NOT be undone — an operator's Kill, the daemon's own
	// shutdown — drop the watch at their own call sites (Kill,
	// ShutdownAllChildren), where the intent is known, rather than here,
	// where a passive stdin close makes an operator's kill read as the
	// child's own death (fake-pi and claude alike exit 0 on EOF).

	// Determine last known status before marking exited. Recorded in the
	// row's last_status column and the log dump's ExitInfo as observability —
	// what the child was doing when it ended. The recovery predicate reads
	// rec.Status, never this.
	snap, _ := c.st.Get(childID)
	lastStatus := string(snap.Status)
	// When the daemon gracefully shut this child down, the store status is
	// "shutting_down"; record the child's real pre-shutdown state instead.
	if lastStatus == string(protocol.StatusShuttingDown) {
		if ps := ch.PreShutdownStatus(); ps != "" {
			lastStatus = string(ps)
		}
	}

	// Snapshot the ring before removing the child so GetRecent continues
	// to work after the child is gone (spec §11.4).
	ringSnapshot := ch.Ring().Recent(ring.Query{})
	// RenderRecent has returned nil since B4 removed the render ring; the call
	// is kept so MarkExited's signature stays honest about what it stores.
	// Rendered reads for an exited child are served from conversation_message.
	renderEvents := ch.RenderRecent(ring.Query{})

	// Flush the script coalescer BEFORE MarkExited: nothing between here and
	// the final durable appends depends on the coalescer still being open, and
	// MarkExited is what makes status "exited" visible to a polling client —
	// which must not see "exited" until the child's last output is in the log.
	// The flushed appends are durable, so they precede the child_exited event
	// below in ordinal order.
	if co := c.takeScriptOutputCoalescer(childID); co != nil {
		co.Close()
	}

	// MarkExited sets Status, ExitedAt, ExitCode, ExitSignal, and ExitedRing
	// atomically under one sess.mu hold so a concurrent Snapshot() cannot
	// observe Status=Exited with ExitedRing still nil.
	if darajaExitProven(snap, res) {
		_, _ = c.st.SetLabels(childID, map[string]string{darajaExitConfirmedLabel: "true"}, nil)
	}
	// Drop the launch record BEFORE the exit becomes visible: a resume or
	// respawn only starts once MarkExited made it readable, and one that
	// launched and recorded a new selection must not have it cleared here.
	c.forgetLaunchedClaudeTools(childID)
	c.st.MarkExited(childID, now, recCode, exitSignal, ringSnapshot, renderEvents)

	// A dead child's per-child MCP secret stops resolving (the proxy face
	// consults it on every request). handleChildExit is already the one place
	// an exit is recorded, so no new exit hook is added.
	c.forgetMCPToken(childID)

	// Persist AFTER MarkExited so the row records the exit itself: rec.Status
	// comes off the snapshot as "exited", which is the one durable fact the
	// recovery predicate reads — "this child ended while a daemon was alive to
	// record it" — and lastStatus rides along as observability. Skipped during
	// the daemon's own shutdown (see c.stopping): the rows must keep saying
	// idle/streaming so the next daemon resumes them.
	// Definitive lease loss is not authority to overwrite an adopted row.
	if !c.stopping.Load() && snap.LastRetryError != leaseLostReason {
		if err := c.writeRecordLastStatus(childID, lastStatus); err != nil {
			slog.Warn("write state record on exit", "childId", childID, "error", err)
		}
	}

	// Dump logs before removing from the manager so per-child subscribers are
	// still reachable for the exit event delivery below.
	if c.dumper != nil {
		dumpSnap, _ := c.st.Get(childID)
		meta := persist.Meta{
			ChildID:     childID,
			Name:        dumpSnap.Name,
			Cwd:         dumpSnap.Cwd,
			Model:       joinModel(dumpSnap.Provider, dumpSnap.Model),
			SessionFile: dumpSnap.SessionFile,
			SpawnedAt:   dumpSnap.StartedAt.Unix(),
			ExitedAt:    now.Unix(),
			ExitCode:    recCode,
			ExitSignal:  exitSignal,
			Argv:        dumpSnap.ExtraArgs,
		}
		exitInfo := persist.ExitInfo{
			ExitCode:   recCode,
			Signal:     exitSignal,
			LastStatus: lastStatus,
		}
		renderBytes := make([][]byte, len(renderEvents))
		for i, e := range renderEvents {
			renderBytes[i] = e.Bytes
		}
		if err := c.dumper.Dump(childID, ch.InSnapshot(), ch.RingSnapshot(), renderBytes, ch.StderrSnapshot(), meta, exitInfo); err != nil {
			slog.Warn("log dump failed", "child", childID, "error", err)
		} else if c.dumper.Writes(exitInfo) {
			// The output is on disk, and GetRecent reads it from there once
			// the in-memory copy is gone (as it always does after a restart).
			// Keeping every exited child's ring in memory made the daemon's
			// heap grow with the number of children it had ever run.
			c.st.ReleaseExitedRings(childID)
		}
	}

	// A Task subagent runs inside this process, so it dies with it — at this
	// child's own exit time, because that is when its thread stopped existing.
	// Before the exit event below purely for ordering legibility: a subscriber
	// that sees the parent gone has already been told about its threads.
	c.exitNativeChildrenOf(childID, now)

	var exitCode *int
	if exitSignal == "" {
		code := recCode
		exitCode = &code
	}

	var exitCodePtr *int32
	if exitCode != nil {
		c32 := int32(*exitCode)
		exitCodePtr = &c32
	}
	// A child that just died cannot finish the turn it was in, so its spans end
	// as interrupted here rather than with an unbounded open turn. The
	// ChildExited event below reaches Observe too, whose ChildGone handler is
	// idempotent — this call is the explicit lifecycle site, published first so
	// a subscriber that sees the exit is not still watching a live turn.
	c.trace.ChildGone(childID)

	// Durable, so it precedes the exit event below in ordinal order: the
	// child's last output was flushed to the log at the top of this handler,
	// before MarkExited made "exited" visible.
	c.publishEvent(childID, &rafikiv1.Event{
		ChildId: childID,
		Ts:      timestamppb.Now(),
		Payload: &rafikiv1.Event_ChildExited{ChildExited: &rafikiv1.ChildExited{
			ChildId:  childID,
			ExitCode: exitCodePtr,
			Signal:   exitSignal,
		}},
	})

	// Read once and reused below: a script child's settle tail comes from the
	// same bounded buffer.
	stderr := ch.StderrSnapshot()

	// Every child's death is logged here, once, with what ended it. Nothing
	// else in the daemon log records an exit: an operator whose claude child
	// died at launch had a `child_exited` event and nothing to grep, which is
	// the "not logging enough to tell what went wrong" shape. A clean exit or a
	// kill (a signal, an operator's or the abort ladder's) is INFO; an unclean
	// exit — a nonzero code the process chose — is WARN and carries the stderr
	// tail, which for a claude launch failure is the whole diagnosis.
	unclean := exitSignal == "" && recCode != 0
	attrs := []any{
		"childId", childID, "kind", snap.Kind, "name", snap.Name,
		"exitCode", recCode, "signal", exitSignal, "lastStatus", lastStatus,
	}
	if snap.SessionID != "" {
		attrs = append(attrs, "sessionId", snap.SessionID)
	}
	if unclean {
		attrs = append(attrs, "stderr", lastStderrTail(stderr, claudeLaunchStderrBytes))
		slog.Warn("child exited uncleanly", attrs...)
	} else {
		slog.Info("child exited", attrs...)
	}

	// A claude child that died at LAUNCH says so: ChildExited carries only a
	// code, and the binary's own stderr (a rejected flag, a bad credential) is
	// the actionable part. Published before the settlement notice below so a
	// coordinator reads why it died, not just that it did. Never a relaunch and
	// never a probe — the fix for a rejected flag is to upgrade Claude Code.
	if ev := claudeLaunchFailure(snap.Kind, snap.SessionID, res, stderr); ev != nil {
		c.publishEvent(childID, &rafikiv1.Event{
			ChildId: childID,
			Ts:      timestamppb.Now(),
			Payload: &rafikiv1.Event_Error{Error: ev},
		})
	}

	// No process is left to echo a delivery back, so this launch's outstanding
	// receipts are retired here. Scoped to the generation THIS Child instance
	// was launched under, not to whatever is current: MarkExited (near the top
	// of this handler) makes the child resumable, so a client can Resume it
	// while the rest of this runs — and retiring the successor's generation
	// would silently stop every receipt for the resumed launch.
	if gen, ok := c.claudeDeliveries.generationOf(ch); ok {
		c.claudeTasks.end(childID, gen)
	}
	c.cancelClaudeTaskEndFallback(childID)
	c.claudeDeliveries.endLaunch(childID, ch)
	c.disarmFencedClear(childID, ch)
	if c.deferClaudeCompactionExit(childID, ch, func() {
		c.finishChildExit(childID, snap, res, stderr, lastStatus, true)
	}) {
		if b, ok := c.darajaNoticeBindings.Load(childID); ok && b.(darajaNoticeBinding).launch == bindingOf(snap).launch {
			c.darajaNoticeBindings.CompareAndDelete(childID, b)
		}
		c.heartbeats.stopWorking(childID)
		c.cancelTimer(heartbeatKey(childID))
		c.turnOutcomes.take(childID)
		// The claimed cut, not generic relay-loss recovery, owns this exit.
		c.darajaLost.Delete(childID)
		c.cm.Remove(childID)
		c.kickCompaction(childID)
		return
	}

	c.finishChildExit(childID, snap, res, stderr, lastStatus, false)
}

func (c *Controller) finishChildExit(childID string, snap childstore.Snapshot, res child.ShutdownResult, stderr []byte, lastStatus string, claimed bool) {
	// Tell the parent its worker is gone. This runs before Forget (which
	// clears batches aimed AT this child, not at its parent) and before
	// cm.Remove, which is the observable "teardown complete" signal.
	//
	// A kill the caller initiated itself via agent_kill suppresses the notice
	// the audience that called it already has an answer for — that call blocks
	// until cm.Remove, so its tool result already confirmed termination. But
	// only when the death was the kill's own doing (exitCausedByShutdown): a
	// daraja-hosted claude exits 143 from the SIGTERM the ladder sent, which
	// is the kill's doing, while a fundi panic's ExitCode=2 or a foreign
	// SIGKILL landing during the passive stdin-close wait is news even when a
	// kill was in flight. And only for the audience that acted: a coordinator
	// suppresses its parent fragment; an MCP caller's own user is excluded
	// from the fan-out while the parent (a coordinator that did not act) is
	// still told. checkTaskResidue runs either way: killing a subagent with
	// unresolved tasks is itself worth surfacing, self-initiated or not.
	mark, selfKilled := c.selfKilled.take(childID)
	d := selfKillDispositionFor(mark, selfKilled && (exitCausedByShutdown(res) || mark.relaunch))
	uncertain := childstore.IsDaraja(snap.Labels) && !darajaExitProven(snap, res)
	// A kill the agent surface drove, whose shutdown observed the exit, is the
	// stop the caller already saw acknowledged by its own tool call; a wrapper
	// exit notice would only echo it. An abandoned wait, an unreachable relay,
	// a crash or a foreign signal racing the kill is still uncertain and still
	// notifies.
	killAcked := killAcknowledged(selfKilled, res)
	if d.suppressParent {
		c.checkTaskResidue(childID)
	} else {
		// A script child's settle is its exit, with the semantics the kind
		// implies: exit 0 settles done, anything else failed, and the
		// fragment carries the stored SetResult — or, when the script never
		// called SetResult, the last 4 KiB of its stderr. Every other kind
		// keeps the plain "exited" reason with no tail.
		reason, tail := scriptSettleFor(snap.Kind, res, stderr)
		if uncertain {
			observed := fmt.Sprintf("exit code %d", res.ExitCode)
			if res.Signal != "" {
				observed = "signal " + res.Signal
			}
			if res.Abandoned {
				observed = "wait abandoned, outcome unknown"
			}
			reason = fmt.Sprintf("wrapper exited (%s; %s); the remote execution may still be live or able to resume", reason, observed)
			tail = lastStderrTail(stderr, claudeLaunchStderrBytes)
		}
		c.notifySubagentSettled(childID, reason, tail, d.excludeMCPUser)
	}
	if binding, ok := c.darajaNoticeBindings.Load(childID); ok && binding.(darajaNoticeBinding).launch == snap.Labels[darajaNoticeLaunchLabel] {
		c.darajaNoticeBindings.CompareAndDelete(childID, binding)
	}
	if uncertain && !killAcked && c.ownsChildRow(snap) {
		c.tryDarajaNotice(childID, snap.Labels[darajaNoticeLaunchLabel], "its local wrapper exited; this is not a remote stop receipt", inbox.LifecycleWrapperExit, 2)
	}

	// Drop any buffered events aimed at this child. It will never transition
	// to idle again, so DrainIdle can never clear them.
	if c.evbuf != nil {
		c.evbuf.Forget(childID)
	}

	// And its retained boundExecutor, for the same reason: exited is terminal
	// (pkg/protocol/types.go), so nothing will poll a binding whose child can
	// no longer be told anything. Close does this too, but Close is optional —
	// a child that exits and is never closed would otherwise hold its binding,
	// and the executor client it references, for the daemon's lifetime.
	//
	// Retained for the Release workspace block below FIRST: a child that called
	// tools on two machines has workspaces the labels never name, and once this
	// drop has run there is nothing left that knows them.
	be := c.boundExecutorFor(childID)
	c.forgetBoundExecutor(childID)

	// Return this child's unconfirmed inbox rows to pending. A RESET, not a
	// drop: the child can be resumed and its queue is exactly what a resume
	// should run. Before cm.Remove for the same reason as the task sweep
	// below — cm.Remove is the observable "teardown complete" signal, so a
	// caller that has seen it must not still find rows marked sent to a
	// process that no longer exists.
	//
	// Skipped for a fundi child this daemon never actually held the lease
	// for. recoverOne's resume path can spawn a competing in-process engine
	// for a conversation another daemon already owns; that engine's lease
	// acquisition is refused, but the failure surfaces asynchronously (see
	// holdsLease's doc comment), so THIS exit — not resumeWithAutoRecovery's
	// return — is where "did this daemon ever really own the child" first
	// becomes checkable on this path. Resetting the OWNING daemon's still-
	// live child's inbox here is the other half of the bug replayInbox's own
	// holdsLease gate closes: verified live, a doomed competing build's exit
	// reached this call and reset the row to 'pending' with nobody left to
	// redeliver it, stranding it exactly like an unguarded replay would —
	// gating replayInbox alone was not sufficient. A claude/pi child never
	// acquires a lease at all (agentRunner returns a nil Runner for anything
	// but fundi), so it is exempt rather than silently skipped by an
	// always-false holdsLease.
	//
	// c.leases == nil is checked FIRST and short-circuits the rest: without a
	// database pool (inboxStore(nil), the default dev configuration)
	// OnConversationResolved's own short-circuit means NO fundi child ever
	// calls trackLease, so holdsLease is permanently false and every exit
	// would otherwise skip this reset — silently stranding rows at 'sent'
	// (invisible to the pending-only idle drain) and logging a false WARN on
	// every single fundi exit. A prior version of this condition copied only
	// half of OnConversationResolved's own bypass test
	// (`c.leases == nil || c.daemonID == ""`); this restores the other half.
	if c.leases == nil || snap.Kind != protocol.KindFundi || c.daemonID == "" || c.holdsLease(childID) {
		c.releaseInboxOnExit(childID)
	} else {
		slog.Warn("child exited without this daemon ever holding its lease; not resetting its inbox",
			"childId", childID)
	}

	c.nudgedMu.Lock()
	delete(c.nudgedOnce, childID)
	c.nudgedMu.Unlock()

	// Clear tracked heartbeat/turn-outcome state too, or both leak forever
	// for a child that exits without going through a clean idle transition
	// first (an engine fatal, an operator kill) — handleStatusChange's own
	// idle-transition cleanup never runs for those.
	c.heartbeats.stopWorking(childID)
	c.cancelTimer(heartbeatKey(childID))
	c.turnOutcomes.take(childID)

	// Resetting the inbox needed our lease. The task sweep below instead
	// refuses any live lease, so release this stopped launch's lease first.
	c.releaseLease(childID)

	// Keep the immediate sweep before Kill's completion signal. A timeout
	// leaves the durable exited row and assignments for reconciliation.
	if c.tasks != nil && !c.stopping.Load() {
		sweepCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		sweep := c.sweepExitedAssignments
		if claimed {
			sweep = c.sweepExitedAssignmentsClaimed
		}
		if _, err := sweep(sweepCtx, childID); err != nil {
			slog.Warn("exit task sweep deferred to reconciliation", "childId", childID, "error", err)
		}
		cancel()
	}

	// Release workspace. Best-effort under a short deadline: a docker hiccup
	// must not wedge child teardown, exactly like the orphan sweep above.
	//
	// The labels name the HOME workspace only, so be.ReleaseOthers covers the
	// rest: every workspace this child provisioned on another executor (a tool
	// call naming a second machine) is a live workspace nothing else will ever
	// release. Same goroutine, same deadline — the two are one teardown.
	//
	// The label pair is read best-effort: a child whose row is already gone
	// still holds bindings, and those must not leak just because there is
	// nothing left to read the labels from.
	var wID, eID string
	if snap, ok := c.st.Get(childID); ok {
		wID = snap.Labels["rafiki/workspace"]
		eID = snap.Labels["rafiki/executor"]
	}
	leftover := c.jobWorkspacesOf(childID)
	if wID != "" || be != nil || len(leftover) > 0 {
		go func() {
			rctx, rcancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer rcancel()
			if wID != "" {
				c.releaseWorkspace(rctx, eID, wID)
			}
			if be != nil {
				be.ReleaseOthers(rctx, eID, wID)
			}
			// What the two above did not end: jobs from before a daemon
			// restart, in workspaces that no binding names any more.
			for _, ws := range leftover {
				if c.workspaceHasJob(ws.executorID, ws.workspaceID) {
					c.releaseWorkspace(rctx, ws.executorID, ws.workspaceID)
				}
			}
		}()
	}

	var relaunch *childstore.ChildRecord
	_, lost := c.darajaLost.Load(childID)
	if lost {
		if s, ok := c.st.Get(childID); ok {
			rec := childstore.RecordFromSnapshot(s)
			rec.Status = lastStatus
			rec.DaemonID = c.daemonID
			relaunch = &rec
		}
	}
	c.cm.Remove(childID)
	c.compactMu.Lock()
	delete(c.claudePinBoundaries, childID)
	c.compactMu.Unlock()
	c.kickCompaction(childID)
	if relaunch != nil {
		c.relaunchLostDaraja(*relaunch)
	}
	if lost {
		// Keep the loss marker until recovery has registered a pending resume
		// or taken a spawn claim, so reconciliation cannot see a false exit.
		c.darajaLost.Delete(childID)
	}

	// handleChildExit never reaches handleStatusChange — it sets the exited
	// status with MarkExited directly — so this is the only place a child's
	// exit refreshes its operator display state. The exited child is still in
	// the live store (only Close deletes it), so the walk publishes exited for
	// it and recomputes every ancestor: a descendant's exit drops it from
	// LiveDescendants, which is what releases a coordinator from waiting on
	// children.
	c.refreshDisplayState(childID)

	// The child's Vault token ends with its use, off this goroutine: an exit
	// must not wait on Vault. A job this child started and that is still
	// running keeps the token renewing until the job's exit arrives.
	c.endVaultAsync(childID)
}

// ─── persistence ─────────────────────────────────────────────────────────────

func (c *Controller) writeRecord(childID string) error {
	return c.writeRecordLastStatus(childID, "")
}

// writeRecordLastStatus persists the child's child-state record. lastStatus,
// when non-empty, is the pre-exit state recorded by handleChildExit rather
// than the store's Status at the time of an ordinary write. It is written on
// that path only, and is observability — the recovery predicate reads the
// row's status column. The upsert COALESCEs an empty value so an ordinary
// write cannot blank what the last real exit recorded.
//
// A failed upsert is RETURNED as well as logged, so a caller that must not let
// a child drop out of the database (Close, CloseAllExited, the spawn-fatal
// insert) can fail closed; the ordinary best-effort callers log and carry on.
// A child absent from the in-memory store leaves nothing to write and is not an
// error.
//
// noteConversationID records a child's resolved conversation id on its store
// entry so the next writeRecord carries it to conversations.child.
//
// This is the first moment the daemon knows the id. Before it, conversation_id
// was filled only from a snapshot's SessionID, which for a fundi child is not
// set until its first turn completes.
func (c *Controller) noteConversationID(childID, conversationID string) {
	if err := c.st.Update(childID, func(s *childstore.Session) {
		s.SessionID = conversationID
	}); err != nil {
		slog.Warn("record conversation id", "childId", childID, "error", err)
		return
	}
	if err := c.writeRecord(childID); err != nil {
		slog.Warn("write child row after conversation id", "childId", childID, "error", err)
	}
}

func (c *Controller) writeRecordLastStatus(childID string, lastStatus string) error {
	if c.children == nil {
		return nil
	}
	if _, err := c.upsertChildSnapshot(childID, lastStatus); err != nil {
		return fmt.Errorf("write child row %s: %w", childID, err)
	}
	// stampConversationParent runs for every child to bookkeep the conversation's
	// parent link and enrich its parent. It is best-effort and outside the
	// snapshot write lock. A later row write retries if the parent conversation
	// is not ready yet; stampConversationParent no-ops and memoizes a parentless
	// child itself.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := c.stampConversationParent(ctx, childID); err != nil {
		slog.Warn("stamp conversation parent", "childId", childID, "error", err)
	}
	return nil
}

// upsertChildSnapshot serializes the read AND write for each child. Spawn and
// the in-process conversation callback can both try the first insert: Postgres
// arbitrates on child_id, not on the partial unique sibling-name index. A lock
// taken after the read would still let a stale snapshot overwrite a newer one.
func (c *Controller) upsertChildSnapshot(childID, lastStatus string) (bool, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	unlock, locked := c.childRowWrites.lock(ctx, childID)
	if !locked {
		return false, ctx.Err()
	}
	defer unlock()

	snap, ok := c.st.Get(childID)
	if !ok {
		return false, nil
	}

	// Stamp the owning daemon label so Forgets can check ownership.
	// Ordering matters: this must run before RecordFromSnapshot so
	// the label reaches the row.
	if c.daemonID != "" {
		if err := c.st.Update(childID, func(s *childstore.Session) {
			if s.Labels == nil {
				s.Labels = map[string]string{}
			}
			s.Labels["rafiki/daemon"] = c.daemonID
		}); err != nil {
			slog.Warn("stamp owning daemon label", "childId", childID, "error", err)
		}
		snap, ok = c.st.Get(childID)
		if !ok {
			return false, nil
		}
	}

	rec := childstore.RecordFromSnapshot(snap)
	rec.LastStatus = lastStatus
	rec.DaemonID = c.daemonID
	rec.NSToken = c.nsToken
	// A fundi child's SessionID IS its conversation id. A native thread child
	// has no Claude Code session of its own — it runs inside its parent's
	// process — so its SessionID slot carries the branch conversation the
	// thread's turns land on, which is exactly what the row's conversation_id
	// is (see EnsureThreadChild).
	if snap.Kind == protocol.KindFundi || snap.Native {
		rec.ConversationID = snap.SessionID
	}
	// A close commits before removing the in-memory entry. Late snapshot
	// writers must not reopen a tombstone, even if they read the entry
	// before it disappeared. Native ids can also be addressed by later
	// turns, so the database is the authority in both cases.
	rec.RefuseIfClosed = true
	if err := c.children.Upsert(ctx, rec); err != nil {
		return false, err
	}
	_, hasParent := childstore.ParentLabel(snap.Labels)
	return hasParent, nil
}

// computeLineageLabels resolves the rafiki/parent and rafiki/root label
// values for a child being spawned under parentID. Both are empty when
// parentID is empty (a top-level child).
//
// root is taken from the parent's own root label when it has one, and is
// otherwise the parent's id — the parent is then top-level. This never walks
// the chain: the parent's labels are correct by induction, which is what
// keeps spawn O(1) regardless of tree depth.
func computeLineageLabels(st *childstore.Store, parentID string) (parent, root string, err error) {
	if parentID == "" {
		return "", "", nil
	}
	if _, ok := st.Get(parentID); !ok {
		return "", "", &connectapi.ControllerError{
			Code:    protocol.ErrChildNotFound,
			Message: "parentChildId: no such child: " + parentID,
		}
	}
	return parentID, st.RootOf(parentID), nil
}

// ─── helpers ──────────────────────────────────────────────────────────────────

func newChildID() string {
	return "c_" + ulid.Make().String()
}

// resolveClaudeBinary resolves the Claude Code CLI binary path. Precedence:
// explicit override → CLAUDE_BINARY env → ~/.local/bin/claude (the path the
// user's claudew/claudep wrappers exec) → PATH lookup of "claude".
func resolveClaudeBinary(override string) (string, error) {
	if override != "" {
		return override, nil
	}
	if env := os.Getenv("CLAUDE_BINARY"); env != "" {
		return env, nil
	}
	if u, err := user.Current(); err == nil {
		cand := filepath.Join(u.HomeDir, ".local", "bin", "claude")
		if _, err := os.Stat(cand); err == nil {
			return cand, nil
		}
	}
	return exec.LookPath("claude")
}

// resolveClaudeBinaryIfNeeded resolves the local claude binary path, but only
// when it will actually be used. runner is agentRunner's result: non-nil
// means claudeRunner already built a daraja-backed Runner, and child.Spawn
// never reads spec.PiBinary in that case (every caller clears it right after
// this — "if runner != nil { spec.PiBinary = "" ... }"). Called AFTER
// agentRunner, never inside resolveSpawnPlan, which runs before agentRunner
// even decides whether this spawn routes through daraja — resolving it there
// aborted every claude spawn on a daemon with no local claude install before
// daraja got a chance to route it elsewhere.
func resolveClaudeBinaryIfNeeded(req protocol.SpawnRequest, runner child.Runner) (string, error) {
	if req.Kind != protocol.KindClaude || runner != nil {
		return "", nil
	}
	return resolveClaudeBinary(req.PiBinary)
}

// buildClaudeArgv converts a SpawnRequest into the claude CLI argument list
// (excluding the binary itself) for stream-json bidirectional driving.
// buildClaudeArgv is a thin wrapper over claudeargv.Build — the ONE claude
// argv builder shared with the executor's AdminService and daraja's own
// Restart/respawn path (see that package's doc comment). This is the pure
// form: the exec path STAGES the launch files in resolveSpawnPlan (moving the
// system-prompt appendix and MCP config off argv where `ps` shows them) and
// this function is what tests build against directly.
//
// The req→Params mapping itself lives in claudeargv.ParamsFromSpawnRequest,
// NOT here: it must be reachable from test/integration, whose
// TestClaudeArgvIdenticalAcrossPaths drives this path and the daraja path
// (daraja.ClaudeParamsForRequest → SpecFromProto → ChildSpec.Argv) against
// each other. Keep this a delegation — any field mapping added here instead
// of there is mapping the cross-path test cannot see.
//
// vals carries the proxy's argv decisions (proxyChildEnv → buildEnv →
// resolveSpawnPlan): MCPConfig becomes the single --mcp-config element and
// ModelArgs REPLACES the plain --model pair req.Model would otherwise emit,
// so a proxied child carries exactly one --model.
func buildClaudeArgv(req protocol.SpawnRequest, vals proxyenv.Values) []string {
	return claudeargv.Build(claudeargv.ParamsFromSpawnRequest(req, vals))
}

// resolveSpawnPlan picks the binary, argv, and ProtocolProvider for a spawn
// request based on its Kind. Empty Kind defaults to "fundi". Shared by Spawn and
// Resume so the two paths can never diverge on protocol selection.
//
// childID and stateDir are only used by the "fundi" kind, which needs both to
// pin --spill-dir to a location Forget can find deterministically later (see
// buildAgentArgv/agentSpillDir). claude ignores them but consumes vals, the
// proxy's argv decisions (see buildClaudeArgv); the other kinds ignore it.
func resolveSpawnPlan(req protocol.SpawnRequest, childID, stateDir string, vals proxyenv.Values) (bin string, argv []string, prov child.ProtocolProvider, err error) {
	kind := req.Kind
	if kind == "" {
		kind = protocol.KindFundi
	}
	switch kind {
	case protocol.KindClaude:
		// The binary path is resolved LAZILY, by resolveClaudeBinaryIfNeeded
		// after agentRunner decides whether this spawn routes through daraja
		// — never here. Resolving it unconditionally made every claude spawn
		// fail outright on a daemon with no local claude install (the exact
		// production topology daraja exists for: a remote/k8s daemon with an
		// executor pool doing all the hosting), because this function's error
		// aborts the spawn before agentRunner/claudeRunner ever gets a chance
		// to route it through daraja instead — bin/argv from here are
		// discarded anyway once a non-nil Runner is returned (see the
		// "if runner != nil" clearing at each call site).
		//
		// The launch files (system-prompt appendix, MCP config) are staged here,
		// immediately before Build, so neither text rides argv where `ps` shows
		// it. A respawn restages from the same held text (Stage is keyed by
		// content hash, so it converges).
		p, err := claudeargv.Stage(claudeargv.ParamsFromSpawnRequest(req, vals), promptfile.Dir())
		if err != nil {
			return "", nil, nil, fmt.Errorf("claude launch files: %w", err)
		}
		return "", claudeargv.Build(p), child.ClaudeProvider{}, nil
	case protocol.KindFundi:
		// The fundi runtime is `rafikid fundi ...`: the daemon re-execs itself
		// rather than shelling out to a separate binary. It speaks pi's rpc
		// protocol natively (pkg/fundi/frontend.go), so no translator is
		// needed — the identity provider is correct for fundi's stdout.
		//
		// --model is a required flag for `rafikid fundi` (parseAgentFlags):
		// reject an unresolvable model here, at spawn time, rather than
		// exec'ing a child that immediately dies on the flag-parse error.
		if !agentSpawnHasModel(req) {
			return "", nil, nil, errors.New(`fundi kind requires a model: set SpawnRequest.Model (provider-qualified, e.g. "anthropic/sonnet-latest") or pass --model via ExtraArgs`)
		}
		// Unlike pi/claude, the fundi kind carries its provider inside the
		// model id itself (e.g. "anthropic/sonnet-latest" - see
		// pkg/fundi/config.go's senderOptions); there is no separate
		// --provider flag for `rafikid agent` to consume. A caller-supplied
		// req.Provider here would silently be dropped were it not for this
		// check, or worse, get double-prefixed onto the reported model - so
		// reject it explicitly rather than exec'ing a child whose model
		// doesn't match what the caller asked for.
		if req.Provider != "" {
			return "", nil, nil, errors.New(`fundi kind does not accept a separate Provider: fold it into a provider-qualified Model (e.g. "anthropic/sonnet-latest") instead`)
		}
		self, selfErr := os.Executable()
		if selfErr != nil {
			return "", nil, nil, fmt.Errorf("resolving own binary for fundi kind: %w", selfErr)
		}
		return self, buildAgentArgv(req, childID, stateDir), child.IdentityProvider{}, nil
	case protocol.KindScript:
		// The Runner (scriptRunner) execs the interpreter and carries the
		// process; only the provider is decided here, so stdout lines get the
		// script provider's liveness semantics (and nothing is ever written
		// to the script's stdin). bin/argv stay empty — a non-nil runner
		// discards them, and a script has no binary of its own to resolve.
		return "", nil, child.ScriptProvider{}, nil
	default:
		return "", nil, nil, fmt.Errorf("unknown kind: %s", kind)
	}
}

// agentSpillDir returns the deterministic spill directory for an agent-kind
// child's clipped tool output: <stateDir>/spill/<childID>. Shared by
// buildAgentArgv (which pins the child's --spill-dir here, overriding Task
// 14's own os.TempDir()-based default) and Close/CloseAllExited (which
// remove it), so the two can never diverge on the path.
func agentSpillDir(stateDir, childID string) string {
	return filepath.Join(stateDir, "spill", childID)
}

// agentSpawnHasModel reports whether a "fundi" kind SpawnRequest resolves to
// a non-empty --model: either req.Model itself, or a "--model VALUE"/
// "--model=VALUE" pair supplied through the ExtraArgs escape hatch
// (buildAgentArgv appends ExtraArgs last, so an ExtraArgs --model can stand
// in for req.Model even though req.Model itself is required by
// parseAgentFlags). Checked by resolveSpawnPlan before ever building the
// argv/exec'ing the child - `rafikid agent` treats a missing --model as a hard
// flag-parse error, and a spawn-time rejection here is a far cleaner failure
// than a child that execs and immediately dies.
//
// A bare "--model" token only counts when it is followed by a value that
// isn't itself another flag: "--model" as the last ExtraArgs element, or
// immediately followed by a "-"-prefixed token, is exactly the shape that
// leaves parseAgentFlags with no value - the same failure as --model being
// absent entirely - so it must not satisfy this guard.
func agentSpawnHasModel(req protocol.SpawnRequest) bool {
	if req.Model != "" {
		return true
	}
	for i, a := range req.ExtraArgs {
		if strings.HasPrefix(a, "--model=") {
			return true
		}
		if a == "--model" && i+1 < len(req.ExtraArgs) && !strings.HasPrefix(req.ExtraArgs[i+1], "-") {
			return true
		}
	}
	return false
}

// buildAgentArgv converts a SpawnRequest into the `rafikid fundi` CLI argument
// list (excluding the binary itself), mirroring Task 14's flag contract
// (cmd/rafikid/agent.go's parseAgentFlags). The leading "fundi" token is
// required so main.go's `os.Args[1] == protocol.KindFundi` dispatch fires on
// re-exec.
//
// --spill-dir is always pinned to agentSpillDir(stateDir, childID) so the
// daemon and the agent child agree on where clipped tool output lives,
// letting Forget clean it up deterministically - this intentionally
// overrides parseAgentFlags' own os.TempDir()-based default. It is emitted
// before req.ExtraArgs so the existing "extra args win last" escape hatch
// (see buildArgv/buildClaudeArgv) still lets a caller override it.
func buildAgentArgv(req protocol.SpawnRequest, childID, stateDir string) []string {
	argv := []string{protocol.KindFundi}

	if req.Model != "" {
		argv = append(argv, "--model", req.Model)
	}
	if req.Thinking != "" {
		argv = append(argv, "--thinking", req.Thinking)
	}
	if req.SystemPrompt != "" {
		argv = append(argv, "--system-prompt", req.SystemPrompt)
	}
	if req.AppendSystemPrompt != "" {
		argv = append(argv, "--append-system-prompt", req.AppendSystemPrompt)
	}
	if len(req.Prefill) > 0 {
		// JSON.Marshal of []PrefillRead (plain string/int fields) cannot fail;
		// the branch exists so a future field that could fail degrades to a
		// child with no pre-fill instead of one that dies on the flag parse.
		b, err := json.Marshal(req.Prefill)
		if err != nil {
			slog.Error("agent spawn: marshal prefill; omitting --prefill",
				"childId", childID, "error", err)
		} else {
			argv = append(argv, "--prefill", string(b))
		}
	}
	if len(req.Skills) > 0 {
		argv = append(argv, "--skills", strings.Join(req.Skills, ","))
	}
	if req.NoSkills {
		argv = append(argv, "--no-skills")
	}
	if req.Tools != "" {
		argv = append(argv, "--tools", req.Tools)
	}
	if req.NoBuiltinTools {
		argv = append(argv, "--no-builtin-tools")
	}
	// The resolved routing spec, as the child's llm.Client's WithRouting. The
	// daemon resolved it once; the child never re-resolves.
	if req.Routing != "" {
		argv = append(argv, "--routing", req.Routing)
	}
	if req.NoContextFiles {
		argv = append(argv, "--no-context-files")
	}
	if req.Name != "" {
		argv = append(argv, "--name", req.Name)
	}
	for _, d := range req.SkillsDirs {
		argv = append(argv, "--skills-dir", d)
	}
	if req.MCPConfig != "" {
		argv = append(argv, "--mcp-config", req.MCPConfig)
	}
	if len(req.MCPServers) > 0 {
		argv = append(argv, "--mcp-servers", strings.Join(req.MCPServers, ","))
	}
	if req.NoMCP {
		argv = append(argv, "--no-mcp")
	}
	if req.RecordRequests {
		argv = append(argv, "--record-requests")
	}
	argv = append(argv, "--spill-dir", agentSpillDir(stateDir, childID))

	// Extra args are appended last (last-flag-wins override), same convention
	// as buildArgv/buildClaudeArgv.
	argv = append(argv, req.ExtraArgs...)
	return argv
}

// spawnKindLabel normalizes a SpawnRequest/snapshot Kind into the value used for
// the rafiki/kind auto-label. Empty defaults to "fundi",
// matching resolveSpawnPlan's kind handling.
func spawnKindLabel(kind string) string {
	if kind == "" {
		return protocol.KindFundi
	}
	return kind
}

// claudeEnv returns the extra env entries a claude child needs. Currently just
// CLAUDE_CONFIG_DIR; returns nil when configDir is empty so the child inherits
// the controller's default config dir.
func claudeEnv(configDir string) []string {
	if configDir == "" {
		return nil
	}
	return []string{"CLAUDE_CONFIG_DIR=" + configDir}
}

// buildEnv assembles the per-process env var additions for a child process.
// The slice is passed to SpawnSpec.Env. Whether these additions replace or
// extend the parent environment is controlled by SpawnSpec.EnvOverride
// (honoured in child.Spawn, not here). The second return value carries the
// proxy's argv decisions as data (proxyenv.Values, empty when no proxy
// applies); the caller threads them into resolveSpawnPlan, whose
// buildClaudeArgv turns them into the child's argv — there is no post-hoc
// argv append any more, so the flags land in claudeargv.Build's canonical
// positions and --mcp-config/--model are emitted exactly once. They take
// effect only on the local-subprocess path (a non-nil runner discards argv
// entirely; the daraja path rebuilds argv from ClaudeParams instead).
//
// The two reserved controller vars are always injected regardless of mode.
//
// Note on API key propagation for the "fundi" kind: unlike pi/claude, `rafikid
// fundi` has no --api-key flag (pkg/fundi.Config.AnthropicAPIKey /
// OpenRouterAPIKey are read from the environment by cmd/rafikid/agent.go's
// runAgent, deliberately, so tests can exercise the missing-key path without
// mutating the process env - see pkg/fundi/config.go's Config doc
// comment). Two paths feed the child those vars: (1) when EnvOverride is
// false (the default), child.Spawn merges os.Environ() - the daemon's own
// inherited env - into the child's env for free, so an ANTHROPIC_API_KEY /
// OPENROUTER_API_KEY already present in the daemon's environment reaches the
// child with no code here; (2) when the caller supplies req.APIKey
// explicitly (the same field pi/claude thread via --api-key), this function
// translates it into the correctly-named var below so it isn't silently
// dropped for agent kind. Which var name to use is decided the same way
// `rafikid agent` itself decides routing (pkg/fundi/config.go's
// senderOptions): an "anthropic/" prefixed model needs ANTHROPIC_API_KEY,
// anything else needs OPENROUTER_API_KEY - there is no separate --provider
// concept any more.
func (c *Controller) buildEnv(req protocol.SpawnRequest, childID, socketPath, credentialOwner string, warnOut *[]string) (env []string, vals proxyenv.Values) {
	for k, v := range req.Env {
		env = append(env, k+"="+v)
	}
	env = append(env,
		paths.ChildID+"="+childID,
		paths.Socket+"="+socketPath,
	)
	if req.Kind == protocol.KindFundi && req.APIKey != "" {
		envVar := "OPENROUTER_API_KEY"
		if strings.HasPrefix(req.Model, "anthropic/") {
			envVar = "ANTHROPIC_API_KEY"
		}
		env = append(env, envVar+"="+req.APIKey)
	}
	proxyEnv, vals := c.proxyChildEnvWithWarnings(req, childID, credentialOwner, warnOut)
	env = append(env, proxyEnv...)
	return env, vals
}

// proxyChildEnv returns the environment variables and argv decisions that
// point a child at the rafiki proxy, or nothing when no proxy is configured
// or this kind is not routed. The env additions are appended to SpawnSpec.Env;
// the argv decisions travel as proxyenv.Values and reach the child's argv only
// through buildClaudeArgv (via resolveSpawnPlan) on the local-subprocess path
// — never appended after the fact, which is what used to emit a second,
// duplicate --model.
//
// The agent kind is never routed: it reaches rafiki in-process through pkg/llm
// and pkg/routing, so there is no HTTP face to point it at, and doing so would
// put a network hop in front of a library call.
// proxyEndpoint resolves the URL/token a child should be pointed at: the
// embedded proxy face, unless an explicit RAFIKI_URL names an external rafiki
// instead (useful for aiming a whole machine at a shared capture server, whose
// token then comes from the environment file rather than this daemon's own).
// Shared by proxyChildEnv (the local-subprocess path) and claudeRunner's
// daraja path so the two cannot resolve a different endpoint for the same
// daemon.
func (c *Controller) proxyEndpoint() (url, token string) {
	url, token = c.proxyURL, c.proxyToken
	if v := paths.Get(paths.URL); v != "" {
		url, token = v, paths.Get(paths.Token)
	}
	return url, token
}

func (c *Controller) proxyChildEnv(req protocol.SpawnRequest, childID string, credentialOwner ...string) (env []string, vals proxyenv.Values) {
	return c.proxyChildEnvWithWarnings(req, childID, launchOwner(c, childID, credentialOwner), nil)
}

func (c *Controller) proxyChildEnvWithWarnings(req protocol.SpawnRequest, childID, credentialOwner string, warnOut *[]string) (env []string, vals proxyenv.Values) {
	url, token := c.proxyEndpoint()
	if url == "" || req.Kind == protocol.KindFundi || !proxyRoutesKind(req.Kind) {
		return proxyenv.ClaudeEnv(nil, proxyenv.ClaudeOptions{ManagedChild: req.Kind == protocol.KindClaude})
	}

	// childID rather than the session id: it exists before the child does, is
	// stable for the child's whole life, and already identifies it everywhere
	// else in the daemon. The proxy stores it as external_ref, so a captured
	// conversation traces back to the child that produced it.
	headers := map[string]string{
		"X-Rafiki-Session": childID,
		"X-Rafiki-Source":  req.Kind,
	}

	if req.RecordRequests {
		headers["X-Rafiki-Record-Requests"] = "1"
	}

	switch req.Kind {
	case protocol.KindClaude:
		// Built by the same code as `rafiki claude`, so the two cannot drift.
		// Passing a nil environ yields only the additions, which is what is
		// wanted: the child inherits os.Environ and this is appended to it,
		// where the last assignment wins.
		//
		// PassthroughAuth is deliberately NOT set here and must not be: this
		// path passes nil for the environ and receives only ADDITIONS, which
		// buildEnv appends to the daemon's own os.Environ(). Passthrough is
		// defined by the absence of ANTHROPIC_AUTH_TOKEN and
		// ANTHROPIC_API_KEY, and appending cannot un-set anything — the
		// daemon's own ANTHROPIC_API_KEY would reach the child and it would
		// quietly use API-key auth. Supporting children means converting this
		// path to a full-environment contract first. Note the same asymmetry
		// already makes proxyenv.Credentials inert here: children do inherit
		// the daemon's ANTHROPIC_API_KEY today, and only Claude Code's own
		// precedence (ANTHROPIC_AUTH_TOKEN outranks it) keeps that harmless.
		//
		// vals (MCPConfig, ModelArgs) is consumed by buildClaudeArgv through
		// resolveSpawnPlan, not appended here: ModelArgs replaces the plain
		// --model pair instead of duplicating it, and MCPConfig lands in
		// claudeargv.Build's canonical position rather than the end of argv.
		// MCPToken is the per-child MCP secret, distinct from the proxy bearer
		// above (which stays the per-boot secret for billing attribution). It
		// is mint-or-reused per child so a resume/respawn of the same child
		// keeps the credential it already holds, and proxyenv renders it into
		// RAFIKI_MCP_TOKEN plus the --mcp-config placeholder — never argv.
		names, warnings := c.claudeMCPServerNames(req, childID, credentialOwner)
		// The daraja path reports these warnings from darajaClaudeParams; a
		// local launch reports them here.
		if warnOut != nil && (req.Kind != protocol.KindClaude || !c.claudeExecutorRouted()) {
			c.warnAppend(warnOut, warnings...)
		}
		env, vals = proxyenv.ClaudeEnv(nil, proxyenv.ClaudeOptions{
			URL: url, Token: token, Model: req.Model, Headers: headers,
			MCPToken: c.mintMCPToken(childID), ManagedChild: true,
			MCPServers: names,
		})
		// A mint grew the credential map; the sweep that bounds it hangs off
		// the mints that grew it (see sweepMCPTokensIfDue — forget only runs
		// from handleChildExit, so failed spawns and sibling-closed rows leak).
		c.sweepMCPTokensIfDue()
		return env, vals
	default:
		// Only claude is proxied. Fundi runs in-process (no HTTP face to point
		// it at), and anything else is not a routeable kind.
		return nil, proxyenv.Values{}
	}
}

// proxyRoutesKind reports whether kind is listed in RAFIKI_PROXY_KINDS, which
// defaults to "claude".
func proxyRoutesKind(kind string) bool {
	kinds := splitComma(paths.Get(paths.ProxyKinds))
	if len(kinds) == 0 {
		kinds = []string{protocol.KindClaude}
	}
	return slices.Contains(kinds, kind)
}

// splitModel splits "provider/model" into provider and model. If no slash is
// present the entire string is the model and provider is empty.
func splitModel(s string) (provider, model string) {
	if i := strings.Index(s, "/"); i >= 0 {
		return s[:i], s[i+1:]
	}
	return "", s
}

// joinModel returns "provider/model" if both are non-empty, otherwise just model.
func joinModel(provider, model string) string {
	if provider != "" && model != "" {
		return provider + "/" + model
	}
	return model
}

func splitComma(s string) []string {
	if s == "" {
		return nil
	}
	parts := strings.Split(s, ",")
	out := parts[:0]
	for _, p := range parts {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

func durOrDefault(d time.Duration, def time.Duration) time.Duration {
	if d <= 0 {
		return def
	}
	return d
}

// The kill ladder's production grace periods. Each is a named time.Duration so
// a bare millisecond literal can never silently become nanoseconds at a
// Controller.Kill call site (the wave that made the timeouts Durations).
const (
	respawnShutdownGrace = 3 * time.Second
	respawnKillGrace     = 500 * time.Millisecond
	abortShutdownGrace   = time.Second
	abortKillGrace       = 500 * time.Millisecond
)

func framePassesTypeFilter(frame []byte, include, exclude []string) bool {
	if len(include) == 0 && len(exclude) == 0 {
		return true
	}
	var hdr struct {
		Type string `json:"type"`
	}
	if err := parseEventType(frame, &hdr); err != nil {
		return true
	}
	for _, ex := range exclude {
		if ex == hdr.Type {
			return false
		}
	}
	if len(include) > 0 {
		for _, inc := range include {
			if inc == hdr.Type {
				return true
			}
		}
		return false
	}
	return true
}

func matchesSessionFilter(snap childstore.Snapshot, f protocol.SearchSessionFilter) bool {
	if f.CwdContains != "" && !strings.Contains(snap.Cwd, f.CwdContains) {
		return false
	}
	if f.NameContains != "" && !strings.Contains(snap.Name, f.NameContains) {
		return false
	}
	if !f.Since.IsZero() && snap.StartedAt.Before(f.Since) {
		return false
	}
	if !matchesLabelFilter(snap.Labels, f.Labels, f.HasLabel) {
		return false
	}
	return true
}

// matchesLabelFilter returns true when labels satisfies both the AND-match
// required map and the key-presence hasLabels list.
func matchesLabelFilter(labels, required map[string]string, hasLabels []string) bool {
	for k, v := range required {
		if labels[k] != v {
			return false
		}
	}
	for _, k := range hasLabels {
		if _, ok := labels[k]; !ok {
			return false
		}
	}
	return true
}

// parseEventType partially decodes a JSON frame into hdr. Using a shared helper
// avoids duplicating json.Unmarshal calls in hot paths.
func parseEventType(frame []byte, hdr any) error {
	return json.Unmarshal(frame, hdr)
}

// TaskList queries the requested child ledger or the operator's cross-ledger view.
func (c *Controller) TaskList(ctx context.Context, req protocol.TaskListRequest) ([]tasks.Task, error) {
	if c.tasks == nil {
		return nil, &connectapi.ControllerError{Code: protocol.ErrNoAgentDB, Message: "task ledger unavailable: no database configured"}
	}
	f := tasks.ListFilter{Assignee: req.ChildID, Status: tasks.Status(req.Status), IncludeDropped: req.All, Limit: req.Limit}
	if req.OwnerChildID != "" {
		snap, ok := c.st.Get(req.OwnerChildID)
		if !ok {
			return nil, nil
		}
		l, ok := c.ownTaskLedger(snap)
		if !ok {
			return nil, nil
		}
		f.Ledger = &l
	} else if req.ConversationID != "" {
		resolver, ok := c.tasks.(interface {
			LedgerForConversation(context.Context, string) (tasks.Ledger, bool, error)
		})
		if !ok {
			return nil, nil
		}
		l, found, err := resolver.LedgerForConversation(ctx, req.ConversationID)
		if err != nil || !found {
			return nil, err
		}
		// Check the selected target too. A second join arm can resolve a different
		// child than the authorization's conversation lookup in an ambiguous row.
		childID, _ := strings.CutPrefix(l.Scope, "child.")
		if sc := c.childScopeFor(ctx); sc != nil && childID != sc.ChildID() && sc.Authorize(childID) != nil {
			return nil, &connectapi.ControllerError{Code: protocol.ErrPermissionDenied, Message: "task ledger is outside your child subtree"}
		}
		if g := c.ownerGuardFor(ctx); g != nil {
			if err := g.Authorize(childID); err != nil {
				return nil, err
			}
			owner, _ := c.OwnerUserIDForChild(childID)
			if l.OwnerUserID != owner {
				return nil, &connectapi.ControllerError{Code: protocol.ErrPermissionDenied, Message: "task ledger is not owned by you"}
			}
		}
		f.Ledger = &l
	}
	return c.tasks.List(ctx, f)
}

// ─── Executor management ────────────────────────────────────────────────────

// requireExecutorStore returns a ControllerError when the executor store is
// nil — controller methods call this so the error message names one condition
// instead of five places that must all agree on wording.
func (c *Controller) requireExecutorStore() error {
	if c.execStore == nil {
		return &connectapi.ControllerError{
			Code:    protocol.ErrInternal,
			Message: "no executor store configured (requires RAFIKI_DB; also requires RAFIKI_EXECUTORS_ENABLED=1 when RAFIKI_CONTROL_LISTEN is set)",
		}
	}
	return nil
}

// ExecutorEnroll mints a one-time enrollment token.
// translateExecutorErr promotes the executor store's domain sentinels into
// ControllerErrors, so their text — which this codebase wrote and which tells
// an operator something actionable ("enrollment token already consumed") —
// survives mapErr's allowlist. Anything else is returned unchanged and is
// therefore treated as internal: unexpected store failures carry the store's
// own text, and a pgx connection failure names the database host, user and
// database. That belongs in the daemon log, not in a response.
func translateExecutorErr(err error) error {
	if err == nil {
		return nil
	}
	var code string
	switch {
	case errors.Is(err, executors.ErrNotFound), errors.Is(err, executors.ErrTokenUnknown):
		code = protocol.ErrNotFound
	case errors.Is(err, executors.ErrTokenConsumed),
		errors.Is(err, executors.ErrTokenExpired),
		errors.Is(err, executors.ErrDisabled):
		// The argument is real but no longer usable — a client error, not ours.
		code = protocol.ErrInvalidArgs
	case errors.Is(err, executors.ErrMachineNameTaken):
		// A collision on (owner, machine) is the operator naming a machine
		// twice, not a daemon fault. Left as the store's raw text it reaches
		// the client as ERR_INTERNAL / 503, which reads as "the daemon is
		// broken" for a mistake only the operator can fix.
		//
		// Its own message rather than err.Error(): the sentinel's text is
		// written for the EXECUTOR, which learns of the collision when it
		// redeems its token and can only be told to get a different token. An
		// operator holding a control connection has the row in reach instead.
		//
		// Phrased to be true on BOTH control paths. It reaches an operator
		// naming a new executor (CreateExecutor) and one renaming an
		// existing one (LabelExecutor), so it must not say "--name",
		// which the label verb has no flag for, nor "relabel the existing
		// executor", which on the label path is the thing they just tried.
		// What both need is the same: which executor is holding the name.
		return &connectapi.ControllerError{
			Code: protocol.ErrInvalidArgs,
			Message: "that executor name is already taken for this owner — (owner, " +
				"machine) names exactly one executor. Choose a different name, or " +
				"free this one by relabelling or deleting whichever executor holds " +
				"it: `rafiki executor list --selector machine=<name>`",
		}
	default:
		return err
	}
	return &connectapi.ControllerError{Code: code, Message: err.Error()}
}

// executorTrustLabels merges the operator's own labels with the two the DAEMON
// owns, and refuses a request that tries to write either itself.
//
// owner and machine are stamped HERE, from the connection and from a validated
// --name — never from req.Labels. Both gate access: owner is what an executor's
// admits selector matches, and machine decides which durable executor an
// interactive client on that box binds its children to. A client that could
// name either would be granting itself access to another operator's machine.
//
// Refusing is deliberate rather than silently overwriting: a caller who wrote
// `--label owner=x` needs to learn that their selector will not mean what they
// wrote.
func executorTrustLabels(id users.Identity, name string, given map[string]string) (map[string]string, error) {
	owner, err := sessionOwner(id)
	if err != nil {
		return nil, &connectapi.ControllerError{Code: protocol.ErrInvalidArgs, Message: err.Error()}
	}
	return executorTrustLabelsFor(owner, name, given)
}

// executorTrustLabelsFor is executorTrustLabels with the owner NAME supplied by
// the caller instead of derived from the connection. The sandbox provisioner
// uses it: every child-provenance identity carries an EMPTY Username, so
// sessionOwner would stamp the DAEMON's OS user on a child's sandbox — the bug
// attestOwner exists to avoid for the child's own label.
func executorTrustLabelsFor(owner, name string, given map[string]string) (map[string]string, error) {
	if _, ok := given["owner"]; ok {
		return nil, &connectapi.ControllerError{
			Code:    protocol.ErrInvalidArgs,
			Message: "owner is derived from the connection and cannot be set with --label",
		}
	}
	if _, ok := given["machine"]; ok {
		return nil, &connectapi.ControllerError{
			Code:    protocol.ErrInvalidArgs,
			Message: "machine is set with --name, not with --label",
		}
	}
	labels := make(map[string]string, len(given)+2)
	for k, v := range given {
		labels[k] = v
	}
	labels["owner"] = owner
	if name != "" {
		// Validated daemon-side as well as in the CLI: a name lands in a
		// comma-separated selector, so a comma or an equals sign silently
		// reparses into a different selector.
		if err := paths.ValidateMachineName(name); err != nil {
			return nil, &connectapi.ControllerError{Code: protocol.ErrInvalidArgs, Message: err.Error()}
		}
		labels["machine"] = name
	}
	return labels, nil
}

func (c *Controller) ExecutorCreate(id users.Identity, req protocol.ExecutorCreateRequest) (protocol.ExecutorCreateResponseData, error) {
	if err := c.requireExecutorStore(); err != nil {
		return protocol.ExecutorCreateResponseData{}, err
	}
	labels, err := executorTrustLabels(id, req.Name, req.Labels)
	if err != nil {
		return protocol.ExecutorCreateResponseData{}, err
	}
	e, credential, err := c.execStore.Create(context.Background(), executors.NewToken{
		Labels:        labels,
		Roots:         req.Roots,
		Isolation:     req.Isolation,
		WorkspaceMode: req.WorkspaceMode,
		Admits:        req.Admits,
		OwnerUserID:   id.UserID,
	})
	if err != nil {
		return protocol.ExecutorCreateResponseData{}, translateExecutorErr(fmt.Errorf("create executor: %w", err))
	}
	return protocol.ExecutorCreateResponseData{ExecutorID: e.ID, Credential: credential}, nil
}

func (c *Controller) ExecutorEnroll(id users.Identity, req protocol.ExecutorEnrollRequest) (protocol.ExecutorEnrollResponseData, error) {
	if err := c.requireExecutorStore(); err != nil {
		return protocol.ExecutorEnrollResponseData{}, err
	}
	labels, err := executorTrustLabels(id, req.Name, req.Labels)
	if err != nil {
		return protocol.ExecutorEnrollResponseData{}, err
	}
	ttl := req.TTL
	if ttl <= 0 {
		ttl = 72 * time.Hour
	}
	token, err := c.execStore.MintToken(context.Background(), executors.NewToken{
		Labels:        labels,
		Roots:         req.Roots,
		Isolation:     req.Isolation,
		WorkspaceMode: req.WorkspaceMode,
		Admits:        req.Admits,
		OwnerUserID:   id.UserID,
		ExpiresAt:     time.Now().Add(ttl),
	})
	if err != nil {
		return protocol.ExecutorEnrollResponseData{}, translateExecutorErr(fmt.Errorf("mint token: %w", err))
	}
	return protocol.ExecutorEnrollResponseData{Token: token}, nil
}

// ExecutorList returns enrolled executors, optionally filtered.
func (c *Controller) ExecutorList(req protocol.ExecutorListRequest) ([]executors.Executor, error) {
	if err := c.requireExecutorStore(); err != nil {
		return nil, err
	}
	execs, err := c.execStore.List(context.Background())
	if err != nil {
		return nil, translateExecutorErr(err)
	}
	// Connected/ConnectedAt are a view over the live pool, not the store: the
	// row cannot tell a client whether an executor is currently up.
	//
	// The pool is also a SOURCE here, not only a decoration. A transient
	// executor has no row at all, and `waitExecutorLive` polls this verb to
	// learn its own session executor connected — a list built from the store
	// alone can never answer, so the client times out and tears down a healthy
	// executor.
	if c.execPool != nil {
		seen := make(map[string]int, len(execs))
		for i := range execs {
			seen[execs[i].ID] = i
		}
		for _, le := range c.execPool.Live() {
			t := le.ConnectedAt
			if i, ok := seen[le.Executor.ID]; ok {
				execs[i].Connected = true
				execs[i].ConnectedAt = &t
				continue
			}
			e := le.Executor
			e.Connected = true
			e.ConnectedAt = &t
			execs = append(execs, e)
		}
	}
	if req.Selector != "" {
		sel, pErr := executors.ParseSelector(req.Selector)
		if pErr != nil {
			return nil, &connectapi.ControllerError{Code: protocol.ErrInvalidArgs, Message: pErr.Error()}
		}
		var filtered []executors.Executor
		for _, e := range execs {
			if sel.Matches(e.Labels) {
				filtered = append(filtered, e)
			}
		}
		execs = filtered
	}
	if req.Limit > 0 && len(execs) > req.Limit {
		execs = execs[:req.Limit]
	}
	return execs, nil
}

// ListExecutorRows enumerates the LIVE executors this owner could spawn onto,
// with kind-scoped eligibility. It mirrors chooseExecutor/chooseLaunchExecutor
// exactly — via the shared executorReason helper — for a HYPOTHETICAL
// top-level spawn (no parent), which is what a human deciding "which executor
// should I use" is actually asking.
//
// Deliberately live-only, not merged with persisted-but-offline rows the way
// ExecutorList is: an offline durable executor cannot serve a fresh spawn
// either, so this answers exactly what a spawn attempt would see. `rafiki
// executor list` remains the place to see the full management-table view.
func (c *Controller) ListExecutorRows(ctx context.Context, kind, ownerName, ownerUserID string) ([]connectapi.ExecutorRow, error) {
	if c.execPool == nil {
		return nil, errNoExecutorPool
	}
	// A top-level spawn addresses every executor of its owner, so the preview
	// reads the same set a real one would resolve to.
	req := protocol.SpawnRequest{Executors: []string{childstore.ExecutorSetAll}}
	launchKind := kind
	if kind == "" || kind == protocol.KindFundi {
		launchKind = ""
	}
	// ownerName is the display label Admits selectors match against (only
	// ever matched, never compared for identity) and ownerUserID the durable
	// id the ownership rule compares. Both come from the caller's connection
	// identity — the same pair Controller.Spawn would carry into a real
	// top-level spawn, so the preview cannot disagree with one. A nil
	// identity (the unix socket) arrives as ""/"": an unowned caller, whose
	// spawns are unowned, sees exactly the unowned executors — the same
	// match-both-empty rule selection applies.
	_, parentSet, childLabels, sel, err := c.narrowedExecutorCandidates(req, executorOwner{Name: ownerName, UserID: ownerUserID})
	if err != nil {
		return nil, err
	}
	launchable := launchKindSet(c.execPool.Live(), launchKind)

	live := c.execPool.Live()
	out := make([]connectapi.ExecutorRow, 0, len(live))
	for _, le := range live {
		e := le.Executor
		reason := executorReason(e, req, launchable, launchKind, sel, childLabels, parentSet, ownerUserID)
		out = append(out, connectapi.ExecutorRow{
			ID:            e.ID,
			Machine:       e.Labels["machine"],
			Labels:        e.Labels,
			Isolation:     e.Isolation,
			WorkspaceMode: e.WorkspaceMode,
			Roots:         e.Roots,
			Admits:        e.Admits,
			Enabled:       e.Enabled,
			Connected:     true,
			LaunchKinds:   le.Describe.GetLaunchKinds(),
			Eligible:      reason == "",
			Reason:        reason,
		})
	}
	return out, nil
}

// ExecutorLabel sets or removes labels on an executor row.
func (c *Controller) ExecutorLabel(req protocol.ExecutorLabelRequest) (executors.Executor, error) {
	if err := c.requireExecutorStore(); err != nil {
		return executors.Executor{}, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), executorAdminTimeout)
	defer cancel()
	e, err := c.resolveExecutorRef(ctx, req.ExecutorID)
	if err != nil {
		return executors.Executor{}, err
	}
	e, err = c.execStore.SetLabels(ctx, e.ID, req.Set, req.Remove)
	return e, translateExecutorErr(err)
}

// ExecutorDisable disables an executor.
func (c *Controller) ExecutorDisable(req protocol.ExecutorDisableRequest) error {
	return c.setExecutorEnabled(req.ExecutorID, false)
}

// ExecutorEnable re-enables a disabled executor.
func (c *Controller) ExecutorEnable(req protocol.ExecutorEnableRequest) error {
	return c.setExecutorEnabled(req.ExecutorID, true)
}

// setExecutorEnabled switches an executor on or off. The whole operation ends
// with executorAdminTimeout.
func (c *Controller) setExecutorEnabled(ref string, enabled bool) error {
	if err := c.requireExecutorStore(); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), executorAdminTimeout)
	defer cancel()
	e, err := c.resolveExecutorRef(ctx, ref)
	if err != nil {
		return err
	}
	return translateExecutorErr(c.execStore.SetEnabled(ctx, e.ID, enabled))
}

// ExecutorDelete permanently removes an executor row. Unlike disable, this
// cannot be undone — there is no tombstone for executors.
func (c *Controller) ExecutorDelete(req protocol.ExecutorDeleteRequest) error {
	if err := c.requireExecutorStore(); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), executorAdminTimeout)
	defer cancel()
	e, err := c.resolveExecutorRef(ctx, req.ExecutorID)
	if err != nil {
		return err
	}
	// A sandbox's executor row backs a container that restarts forever
	// (`--restart unless-stopped`). Deleting the row alone would evict nothing
	// and orphan that container, so the sandbox must be removed through the
	// path that stops it first. Presence of the label, not value: a row written
	// with an empty value is still a sandbox.
	//
	// The refusal holds only while a LIVE sandbox row backs this executor. A row
	// whose sandbox row is absent or already tombstoned (crash-F1: a create
	// rollback that failed to delete the executor, or a launcher that vanished)
	// would otherwise be UNDELETABLE by any CLI — `rafiki sandbox rm` cannot
	// find a tombstoned row — and would block its (owner, machine) name forever.
	if _, isSandbox := e.Labels[sandbox.RowLabelSandbox]; isSandbox {
		live, err := c.sandboxRowLive(ctx, e.Labels[sandbox.RowLabelID])
		if err != nil {
			return err
		}
		if live {
			sbx := e.Labels[sandbox.RowLabelID]
			if sbx == "" {
				sbx = shortID(e.ID)
			}
			return &connectapi.ControllerError{
				Code: protocol.ErrInvalidArgs,
				Message: fmt.Sprintf(
					"executor %s is sandbox %q: deleting its row would orphan a container that restarts forever — remove it with `rafiki sandbox rm`",
					shortID(e.ID), sbx),
			}
		}
	}
	if err := translateExecutorErr(c.execStore.Delete(ctx, e.ID)); err != nil {
		return err
	}
	// The row is gone, so what decides whose set shrinks (owner, labels) comes
	// from the row read above.
	c.removeFromExecutorSets(e.ID, e.OwnerUserID, e.Labels)
	return nil
}

// executorRefMinLen is the shortest trailing fragment resolveExecutorRef will
// look for. Four characters is long enough that accidental suffix collisions
// stay rare while still forgiving to type; anything shorter answers not-found
// rather than guessing.
const executorRefMinLen = 4

// maxAmbiguousRefs caps how many matching ids an ambiguity error spells out.
const maxAmbiguousRefs = 5

// resolveExecutorRef maps a possibly-truncated executor id onto exactly one row.
//
// An exact row id always wins. Anything else is matched by SUFFIX, never by
// prefix: executor ids are UUIDv7s whose leading bits are a millisecond
// timestamp, so every row minted in the same window shares its front and only
// the tail carries distinguishing entropy. Matching by suffix is what makes the
// fragment the list command displays usable verbatim as the <executor-id>
// argument of the label/enable/disable verbs.
//
// A fragment that matches no row is not-found; one that matches several rows is
// an invalid-args error naming them, never a silent pick.
func (c *Controller) resolveExecutorRef(ctx context.Context, ref string) (executors.Executor, error) {
	notFound := &connectapi.ControllerError{
		Code:    protocol.ErrNotFound,
		Message: fmt.Sprintf("executor %q: no such row", ref),
	}
	if ref == "" {
		return executors.Executor{}, &connectapi.ControllerError{
			Code:    protocol.ErrInvalidArgs,
			Message: "executor id required",
		}
	}
	e, exactErr := c.execStore.Get(ctx, ref)
	switch {
	case exactErr == nil:
		return e, nil
	case !errors.Is(exactErr, executors.ErrNotFound):
		return executors.Executor{}, translateExecutorErr(exactErr)
	}
	if len(ref) < executorRefMinLen {
		return executors.Executor{}, notFound
	}
	all, listErr := c.execStore.List(ctx)
	if listErr != nil {
		return executors.Executor{}, translateExecutorErr(listErr)
	}
	var matches []executors.Executor
	for _, cand := range all {
		if strings.HasSuffix(cand.ID, ref) {
			matches = append(matches, cand)
		}
	}
	switch len(matches) {
	case 0:
		return executors.Executor{}, notFound
	case 1:
		return matches[0], nil
	}
	slices.SortFunc(matches, func(a, b executors.Executor) int {
		return strings.Compare(a.ID, b.ID)
	})
	listed, more := matches, 0
	if len(listed) > maxAmbiguousRefs {
		listed, more = listed[:maxAmbiguousRefs], len(listed)-maxAmbiguousRefs
	}
	ids := make([]string, len(listed))
	for i, m := range listed {
		ids[i] = m.ID
	}
	msg := fmt.Sprintf("executor id %q is ambiguous — it matches %d rows: %s",
		ref, len(matches), strings.Join(ids, ", "))
	if more > 0 {
		msg += fmt.Sprintf(", and %d more", more)
	}
	return executors.Executor{}, &connectapi.ControllerError{
		Code:    protocol.ErrInvalidArgs,
		Message: msg,
	}
}

// executorForOwnerCheck resolves ref to a row for connect_executoradmin.go's
// RPC-scoping check ahead of a mutation: the durable store first, through the
// same exact-or-suffix resolution ExecutorLabel/Disable/Enable/Delete
// themselves use (resolveExecutorRef), then the live pool for a transient
// session executor, which carries no row at all. ok is false when ref
// resolves to nothing — the caller lets the request through in that case, so
// the downstream Controller call reports its own not-found rather than this
// helper inventing one.
func (c *Controller) executorForOwnerCheck(ctx context.Context, ref string) (executors.Executor, bool) {
	if c.execStore != nil {
		if e, err := c.resolveExecutorRef(ctx, ref); err == nil {
			return e, true
		}
	}
	if c.execPool != nil {
		for _, le := range c.execPool.Live() {
			if le.Executor.ID == ref {
				return le.Executor, true
			}
		}
	}
	return executors.Executor{}, false
}

// ─── Identity ──────────────────────────────────────────────────────────────

// errNoUserStore is returned when identity commands are used on a daemon with
// no database. Every user verb needs a row; there is nothing to degrade to.
var errNoUserStore = &connectapi.ControllerError{
	Code:    protocol.ErrNoAgentDB,
	Message: "no database configured (RAFIKI_DB unset); user identity requires one",
}

func (c *Controller) UserCreate(ctx context.Context, username string) (protocol.UserCreateResponseData, error) {
	return c.createUser(ctx, username, false)
}

// createUser is the one place a users row is minted. isAdmin is never
// inferred: `rafikid user create --admin` passes true because an operator
// must be able to review every owner's conversations, and every
// authenticated Connect create passes false. Nothing else may set the bit.
func (c *Controller) createUser(ctx context.Context, username string, isAdmin bool) (protocol.UserCreateResponseData, error) {
	if c.users == nil {
		return protocol.UserCreateResponseData{}, errNoUserStore
	}
	u, token, err := c.users.Create(ctx, users.NewUser{Username: username, IsAdmin: isAdmin, MintToken: true})
	if err != nil {
		return protocol.UserCreateResponseData{}, err
	}
	slog.Info("user created", "username", u.Username, "id", u.ID, "is_admin", u.IsAdmin)
	return protocol.UserCreateResponseData{
		ID: u.ID, Username: u.Username, Token: token,
		CreatedAt: u.CreatedAt.UTC().Format(time.RFC3339),
	}, nil
}

func (c *Controller) UserList(ctx context.Context, includeDeleted bool, limit int) ([]users.User, error) {
	if c.users == nil {
		return nil, errNoUserStore
	}
	return c.users.List(ctx, includeDeleted, limit)
}

func (c *Controller) UserRm(ctx context.Context, username string) error {
	if c.users == nil {
		return errNoUserStore
	}
	// The user id is resolved BEFORE the tombstone: after Delete the row is
	// gone and LookupUsername would answer ErrNotFound for a user that
	// existed a moment ago. Both calls return ErrNotFound for the same
	// unknown-or-tombstoned shapes, so the error the caller sees is unchanged.
	userID, err := c.users.LookupUsername(ctx, username)
	if err != nil {
		return err
	}
	if err := c.users.Delete(ctx, username); err != nil {
		return err
	}
	// The cut: every stream any of the user's tokens held open ends, and
	// every executor serving that user's children is disconnected — revocation
	// is a security act, so it cuts rather than waiting for the connections
	// to notice. Stream counts are logged by the registry; the executor count
	// rides this line. The pool is nil when no executor listener is
	// configured; the registry is inert on a nil receiver, so only the
	// interface value needs the guard.
	streams := c.streamRevoke.revokeUser(userID)
	var disconnected int
	if c.execPool != nil {
		disconnected = c.execPool.DisconnectOwner(userID)
	}
	// The user row is tombstoned, not deleted, and their provider credentials
	// (the ChatGPT logins) are separate rows: left alone, the idle sweep keeps
	// refreshing a removed user's grant forever and a resumed child of theirs
	// keeps billing the account. Deleting them is best effort — it logs a WARN
	// and does not fail the removal, which has already happened.
	c.providerCreds.DeleteOwnerCredentials(ctx, userID)
	if c.keys != nil {
		if err := c.keys.DeleteOwner(ctx, userID); err != nil {
			slog.Warn("user removed: delete provider keys failed", "username", username, "error", err)
		}
	}
	// MCP definitions belong to the user too: mark the owner removed and close
	// every definition session still open for them (a session that connects
	// mid-dial is closed when it arrives), then tombstone the definitions and
	// their cached tool lists.
	c.closeMCPDefinitionSessions(userID)
	c.closeMCPGatewayOwner(userID)
	if c.mcpDefs != nil {
		if err := c.mcpDefs.DeleteOwner(ctx, userID); err != nil {
			slog.Warn("user removed: delete MCP definitions failed", "username", username, "error", err)
		}
	}
	// The MCP grants go the same way, with the order the design fixes: local
	// invalidation FIRST (cancel this daemon's pending logins, then advance
	// every grant/binding/endpoint fence), and only a bounded best-effort
	// afterwards. The users-row tombstone written above is the fail-closed
	// authority — every engine read and write re-checks it — so cleanup that
	// fails, or a login another daemon instance still holds, cannot resurrect a
	// grant for a removed user.
	c.mcpOAuth.deleteOwner(ctx, userID)
	slog.Info("user removed", "username", username, "streams_cancelled", streams, "executors_disconnected", disconnected)
	return nil
}
