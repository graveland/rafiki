package execpool

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"sync"
	"sync/atomic"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/types/known/durationpb"

	"go.graveland.dev/rafiki/internal/providerhttp"
	"go.graveland.dev/rafiki/pkg/adminpb/adminpbconnect"
	"go.graveland.dev/rafiki/pkg/executorpb"
	"go.graveland.dev/rafiki/pkg/executorpb/executorpbconnect"
	"go.graveland.dev/rafiki/pkg/executors"
	"go.graveland.dev/rafiki/pkg/fundi/tools"
	"go.graveland.dev/rafiki/pkg/projectctx"
	"go.graveland.dev/rafiki/pkg/secrets/scrub"
	"go.graveland.dev/rafiki/pkg/skills"
	"go.graveland.dev/rafiki/pkg/toolmeta"
	"go.graveland.dev/rafiki/pkg/upgradeconn"
)

// Pool is the live executor registry. It holds connections; the DATABASE holds
// identity. Nothing authoritative is cached here beyond the last Describe and
// Health, both of which are self-reported and therefore non-authoritative by
// construction.
const parkTimeout = 5 * time.Minute

// executorCallTimeout bounds ONE executor RPC from the caller's side (Execute --
// the daemon has no other timeout to hand it). The executor applies this as the
// call's context deadline, and a bash call that reaches its timeout_ms is
// PROMOTED to a background job by a timer firing at exactly timeout_ms. The two
// must therefore NOT fire together: a deadline at or below the bash timeout
// makes ctx.Done() and the promote timer ready at once, and the select's
// coin-flip then sometimes takes ctx.Done() — killing a command the design says
// is no longer killed at the threshold. So the bound STRICTLY exceeds the bash
// tool's own clamped maximum (tools.MaxBashTimeout) by a comfortable margin
// (30s, comfortably more than send_steps.go's 5s drain slack, so the promote
// path has room to convert the process to a job before any deadline). This
// matters only on the auto-background path (a bash Execute that sets
// AutoBackground, which pkg/execpool does); pkg/executorclient stays
// kill-at-timeout and so is unaffected by its own flat 10-minute bound.
const executorCallTimeout = tools.MaxBashTimeout + 30*time.Second

const (
	// defaultHealthInterval is how often a live executor is polled.
	defaultHealthInterval = 30 * time.Second
	// defaultHealthTimeout bounds ONE Health call. Unbounded, a black-holed
	// connection wedges the health loop forever: the executor is never
	// parked, its children never learn it is gone, and the goroutine leaks
	// for the lifetime of the daemon.
	defaultHealthTimeout = 10 * time.Second
	// defaultJoinTimeout bounds the Describe that admits an executor. The
	// upgrade request's headers have their own read deadline, but it is
	// cleared once they are read -- an executor that completes the upgrade
	// and then stops answering held an accept goroutine open indefinitely.
	defaultJoinTimeout = 10 * time.Second
)

type Pool struct {
	mu        sync.RWMutex
	store     executors.Store
	live      map[string]*liveConn
	parked    map[string]*parkedEntry
	onLost    func(executorID string) // fired when a park expires; see SetOnLost
	onConnect func(executorID string) // fired after a connection is installed; see SetOnConnect

	// jobEventHandler receives background-job lifecycle events from every
	// executor connection; see SetJobEventHandler. Nil disables the WatchJobs
	// subscription entirely.
	jobEventHandler func(JobEvent)

	// jobEventGate, when non-nil, holds the FIRST WatchJobs subscription on
	// every executor connection until it is closed; see HoldJobEventsUntil. Nil
	// (the zero value, and how a component-only pool is built) means no hold.
	jobEventGate <-chan struct{}

	// scrubber is the per-owner secret scrubber lookup installed by
	// SetScrubber. Atomic so it can be installed after the pool is serving.
	scrubber atomic.Pointer[ScrubberFunc]

	// evicted holds ids whose owning control connection closed while the
	// executor's handleConn was still running. Between Redeem (early) and
	// installLive/installTransient (late) sits the Describe join timeout, so
	// Revoke is already a no-op when the control connection closes and Evict
	// finds nothing live — the executor would install after that and, because
	// refreshRow skips transients, never be reaped.
	evicted map[string]time.Time

	// Timeouts, fields rather than constants so the health path is testable
	// in milliseconds instead of in half-minutes. Nothing outside tests
	// changes them.
	healthInterval time.Duration
	healthTimeout  time.Duration
	joinTimeout    time.Duration
	tickets        *TicketRegistry

	counters poolCounters
}

type liveConn struct {
	executor      executors.Executor
	describe      *executorpb.DescribeResponse
	providerRelay bool
	client        *executorClient
	httpCli       *http.Client // shared inverted-h2 client; also backs AdminServiceClient
	draining      bool
	// remoteAddr is the peer address, kept for the log line when a second
	// connection is refused: two different addresses for one credential is the
	// shape of a credential on two machines.
	remoteAddr string
	// network is the transport this connection used — "unix" for UDS or "tcp"
	// for TCP/TLS. Used by DarajaLaunch to decide whether a UDS dial address
	// is reachable: an executor that connected over UDS is local by definition.
	network string
	// connectedAt is when THIS connection joined the pool — not the
	// executor's row-level EnrolledAt/LastSeenAt, which survive reconnects.
	// A client watching `rafiki executor list` wants to know how long the
	// CURRENT connection has held, distinct from when it was last seen at all.
	connectedAt time.Time
	done        chan struct{}
	// transient marks an executor with NO database row — one authenticated by
	// a session ticket and owned by a control connection. refreshRow must skip
	// it: store.Get would answer ErrNotFound, which refreshRow correctly
	// treats as "this row was deleted, evict now", killing a healthy executor
	// on its first health tick.
	transient bool
	// closeOnce guards done. Teardown arrives from two independent
	// directions — a health failure on this connection, and a reconnect that
	// displaces it — and closing a channel twice panics the daemon rather
	// than erroring.
	closeOnce sync.Once
}

// shutdown signals everything waiting on this connection to unwind: its
// handleConn (blocked on <-done) and its healthLoop. Idempotent by design.
func (lc *liveConn) shutdown() {
	lc.closeOnce.Do(func() { close(lc.done) })
}

// ErrAlreadyConnected refuses a second connection for one executor identity.
var ErrAlreadyConnected = errors.New("execpool: this executor already has a live connection")

// admit decides whether a newly authenticated connection may join.
//
// One credential names one row, and the pool holds one connection per row, so a
// second connection is one of two things: a reconnect whose predecessor is not
// yet known to be dead, or the same credential on two machines. Arrival order
// cannot tell those apart — but LIVENESS can, so the incumbent is probed and
// only one that fails to answer is replaced.
//
// Refusing rather than displacing is the point. Displacing meant a stolen
// credential could kick the legitimate executor off its own daemon, and the two
// would then flap against each other indefinitely, each displacement looking
// exactly like an ordinary reconnect in the log.
//
// Displacing WAS defensible when a dead connection took ~15 minutes of TCP
// retransmission to notice, because defending an incumbent that had silently
// gone away would have stranded the real executor for that long. The h2
// keepalive added for A2 changed that: a black-holed peer now fails this probe
// within healthTimeout, so defending the incumbent costs a waking laptop one
// bounded probe rather than a quarter of an hour.
func (p *Pool) admit(ctx context.Context, id, remote string) error {
	p.mu.RLock()
	incumbent := p.live[id]
	p.mu.RUnlock()

	if incumbent == nil {
		return nil
	}

	// Probed with the lock RELEASED. Blocking on a network call while holding
	// p.mu wedges Live(), ClientFor() and every subsequent accept — one unwell
	// executor taking the whole executor plane down.
	if p.connIsAlive(ctx, incumbent) {
		slog.Warn("execpool: refused a second connection for an executor that is already connected. "+
			"If this repeats, the credential is in use on more than one machine",
			"executorId", id, "incumbent", incumbent.remoteAddr, "refused", remote)
		return ErrAlreadyConnected
	}

	slog.Info("execpool: the previous connection no longer answers; admitting the new one",
		"executorId", id, "previous", incumbent.remoteAddr, "new", remote)
	return nil
}

// connIsAlive reports whether a connection still answers, bounded by
// healthTimeout so a black hole cannot stall an accept.
func (p *Pool) connIsAlive(ctx context.Context, lc *liveConn) bool {
	ctx, cancel := context.WithTimeout(ctx, p.healthTimeout)
	defer cancel()
	_, err := lc.client.inner.Health(ctx, connect.NewRequest(&executorpb.HealthRequest{}))
	return err == nil
}

// installLive publishes lc as THE connection for id, tearing down whatever it
// displaces.
//
// An executor restart reconnects long before the old connection's health loop
// notices its socket is dead — up to a full 30s tick later. Both connections
// are therefore live at once, and the map can only hold one. Displacing the
// old one is the right call rather than refusing the new: the whole point of
// park/reattach is that a laptop waking up recovers immediately, and making it
// wait out the previous connection's health timeout would undo that.
//
// But a displaced connection MUST be signalled. Its handleConn is parked on
// <-done and its healthLoop on the same channel; with nothing to close it they
// both run forever, holding a TLS connection and writing TouchSeen every 30s
// on behalf of an executor that has already left.
func (p *Pool) installLive(id string, lc *liveConn) {
	p.mu.Lock()
	displaced := p.live[id]
	p.live[id] = lc
	p.mu.Unlock()
	if displaced != lc {
		p.counters.connects.Add(1)
	}

	if displaced != nil && displaced != lc {
		p.counters.displaced.Add(1)
		slog.Info("execpool: executor reconnected; tearing down the previous connection", "executorId", id)
		displaced.shutdown()
	}
}

// removeLive deletes id's entry only if lc is still the connection mapped
// there, and reports whether it did.
//
// Keying the delete on the ID alone let a stale connection evict its own
// replacement: the old health loop fails, deletes the entry a reconnect had
// just installed, and parks an executor that is working perfectly — after
// which the park expiring fires onLost against children that are running fine.
func (p *Pool) removeLive(id string, lc *liveConn) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if cur, ok := p.live[id]; ok && cur == lc {
		delete(p.live, id)
		return true
	}
	return false
}

// New creates a Pool backed by the executor store.
func New(store executors.Store) *Pool {
	return &Pool{
		store:          store,
		live:           make(map[string]*liveConn),
		parked:         make(map[string]*parkedEntry),
		evicted:        make(map[string]time.Time),
		healthInterval: defaultHealthInterval,
		healthTimeout:  defaultHealthTimeout,
		joinTimeout:    defaultJoinTimeout,
		tickets:        NewTicketRegistry(),
	}
}

// SetOnConnect registers a callback fired once per successful executor
// connection, AFTER the connection is installed.
//
// The callback runs on its own goroutine and never under Pool.mu. That is not
// a convenience: Pool.mu is a non-reentrant RWMutex, so a callback that touched
// Live() or ClientFor() while it was held would deadlock, and one that merely
// blocked would wedge every subsequent accept. onLost has the same rule for the
// same reason.
func (p *Pool) SetOnConnect(fn func(executorID string)) {
	p.mu.Lock()
	p.onConnect = fn
	p.mu.Unlock()
}

// fireOnConnect reads the callback under the lock and invokes it outside.
func (p *Pool) fireOnConnect(executorID string) {
	p.mu.RLock()
	fn := p.onConnect
	p.mu.RUnlock()
	if fn == nil {
		return
	}
	go fn(executorID)
}

// UpgradeHandler is the executor endpoint as an http.Handler, for mounting on a
// mux alongside anything else.
//
// The executor is reached by PATH and upgraded out of HTTP/1.1, which is what
// lets it share a port and a certificate with the control plane. Exposed as a
// handler rather than a listener so the daemon can mount it on the listener it
// already has.
func (p *Pool) UpgradeHandler() http.Handler {
	return upgradeconn.Handler(upgradeconn.Executor, p.authorize,
		func(c *upgradeconn.Conn, a admission) { p.serve(c, a) })
}

// Serve runs the executor endpoint on a listener of its own.
//
// It mounts UpgradeHandler on a private mux, so a dedicated executor port and a
// shared one run byte-for-byte the same code. That matters more than the
// convenience: this repo has twice shipped a correct guard that something else
// routed around, and two accept paths is exactly that shape.
func (p *Pool) Serve(ln net.Listener) error {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go p.parkSweep(ctx)

	mux := http.NewServeMux()
	mux.Handle(upgradeconn.PathFor(upgradeconn.Executor), p.UpgradeHandler())
	srv := &http.Server{Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	return srv.Serve(ln)
}

// StartSweeper runs the park sweeper for a pool whose connections arrive from
// someone else's listener. Serve does this itself; a mounted pool needs it
// started once.
func (p *Pool) StartSweeper(ctx context.Context) { go p.parkSweep(ctx) }

// admission is what authorize hands serve: an authenticated identity, plus
// whether it arrived without a row.
type admission struct {
	executor executors.Executor
	// credential is non-empty on enrollment and on a minting install ticket,
	// and the 101's header is the only place it may travel.
	credential string
	transient  bool
}

// authorize authenticates the upgrade request and decides admission, BEFORE
// the connection is hijacked. A refusal is therefore an ordinary HTTP
// response — the peer is told why, with a status it can classify, instead of
// watching an authenticated connection close under it.
//
// r.Context() is safe for the store and admit calls here: they finish before
// the hijack, so the request's lifetime bounds them.
func (p *Pool) authorize(r *http.Request) (admission, http.Header, error) {
	scheme, secret, ref := upgradeconn.AuthorizationFrom(r)
	if ref != nil {
		return admission{}, nil, ref
	}

	var e executors.Executor
	var credential string
	var transient bool
	// mint, when set, rotates a row-bound ticket's credential, and consume,
	// when set, spends the ticket that admitted this connection. BOTH run after
	// admission has SUCCEEDED, mint first; see the SchemeTicket branch.
	var mint func(context.Context) (string, error)
	// settle gives the ticket back for a refusal the peer may retry, and drops
	// it for one it may not. Nil for the schemes that carry no ticket.
	var settle func(retryable bool)
	var commit func() bool

	switch scheme {
	case upgradeconn.SchemeTicket:
		// A ticket was minted over an authenticated control connection, and
		// redeeming it is what that connection's authentication buys. What it
		// buys depends on the grant: a row-less grant stands for a transient
		// executor, a row-bound one authenticates an existing durable row.
		//
		// CLAIMED here, atomically, and committed LAST. Two connections
		// presenting one ticket cannot both get past the claim, so exactly one
		// of them can rotate the row's credential — a second rotation would
		// invalidate the credential the first was just handed, and replaying a
		// ticket would be enough to strand a legitimate executor.
		//
		// The claim is BOOKED, not spent: everything between here and the
		// commit can still refuse, and each of those refusals either hands the
		// ticket back for a retry (a store outage, a 409 against a healthy
		// incumbent, a failed rotation) or drops it when retrying cannot help
		// (the row is gone or disabled). A ticket spent by a connection that
		// was then refused would make the retry a terminal 401 and take the
		// executor out of service over a database blip.
		grant, ok := p.tickets.Claim(secret)
		if !ok {
			// Terminal. A ticket is one-shot and tied to a control
			// connection; retrying cannot make a spent one valid, and a
			// retry loop here would spin for the life of the process.
			return admission{}, nil, &upgradeconn.Refusal{
				Status: http.StatusUnauthorized,
				Reason: "session ticket is unknown, already used, or revoked",
			}
		}
		settle = func(retryable bool) {
			if retryable {
				p.tickets.Release(secret)
				return
			}
			p.tickets.Commit(secret)
		}
		commit = func() bool { return p.tickets.Commit(secret) }
		if grant.RowID == "" {
			// A transient executor: no row, no credential, no enrollment.
			e, transient = grant.Executor(), true
		} else {
			// A row-bound ticket: the ticket is the credential, the ROW is the
			// identity — every gating fact (isolation, workspace_mode, roots,
			// admits, owner) comes from the store, exactly as it does for a
			// Bearer credential. Nothing is synthesised from the grant, and
			// `transient` stays false, so admission, refreshRow and parking all
			// take the durable path.
			var err error
			e, err = p.store.Get(r.Context(), grant.RowID)
			if err != nil {
				// An outage is retryable and hands the claim back; a row that
				// does not exist is not, and drops it.
				settle(!executors.IsTerminalAuthError(err))
				return admission{}, nil, authRefusal(err)
			}
			if !e.Enabled {
				// The row exists and is switched off. Admitting it anyway would
				// let a control connection's ticket undo `rafiki executor
				// disable`, which is a revocation. The enabled check sits BEFORE
				// the rotation, and the rotation runs only after admission, so a
				// refused ticket never invalidates the credential a running
				// executor still holds.
				settle(false)
				return admission{}, nil, &upgradeconn.Refusal{
					Status: http.StatusUnauthorized,
					Reason: "executor is disabled",
				}
			}
			if grant.MintCredential {
				// The install path's direct mode: every launch presents a fresh
				// one-shot ticket and leaves with a durable credential it keeps,
				// so it never has to be handed a secret out of band.
				//
				// DEFERRED, not done here: committing the rotation spends the
				// credential the running executor holds, and p.admit below can
				// still refuse this connection 409 when a healthy incumbent
				// answers. Rotating inline would then leave that incumbent on a
				// credential that no longer authenticates, so its next reconnect
				// is a terminal 401. Recording the closure and running it only
				// after admission SUCCEEDED means a refused ticket costs nothing;
				// the enabled check above guards the other refusal path.
				//
				// The CLAIM above already makes one ticket one connection, so a
				// replay cannot rotate a second time.
				//
				// RULING: the rotation is still not serialised ACROSS different
				// tickets. Two DIFFERENT minting tickets for the SAME row, in
				// flight at once, both rotate; the last write wins and the other
				// peer's 101 credential is already dead. The scope boundary is
				// that the daemon never mints two minting tickets for one row
				// concurrently: the launcher coalesces relaunches per executor id,
				// and install mints one ticket per launch. Crossing that boundary
				// costs one failed launch — the loser's credential is dead, and
				// its next relaunch mints a fresh one, so it self-heals.
				id := e.ID
				mint = func(ctx context.Context) (string, error) {
					return p.store.RotateCredential(ctx, id)
				}
			}
		}
	case upgradeconn.SchemeEnroll:
		// First enrollment.
		vals, err := url.ParseQuery(r.Header.Get(upgradeconn.HeaderSelfReported))
		if err != nil {
			return admission{}, nil, &upgradeconn.Refusal{
				Status: http.StatusBadRequest,
				Reason: "malformed Rafiki-Self-Reported header",
			}
		}
		self := make(map[string]string, len(vals))
		for k, vs := range vals {
			if len(vs) > 0 {
				self[k] = vs[0]
			}
		}
		e, credential, err = p.store.Enroll(r.Context(), secret, self)
		if err != nil {
			return admission{}, nil, authRefusal(err)
		}
	case upgradeconn.SchemeBearer:
		var err error
		e, err = p.store.Authenticate(r.Context(), secret)
		if err != nil {
			return admission{}, nil, authRefusal(err)
		}
	default:
		// AuthorizationFrom returns only the schemes above; a new one must
		// be handled here rather than admitted as a zero-valued executor.
		return admission{}, nil, fmt.Errorf("unhandled authorization scheme %q", scheme)
	}

	// Decided BEFORE the 101, so a refused peer is told why rather than
	// watching an authenticated connection close under it.
	if err := p.admit(r.Context(), e.ID, r.RemoteAddr); err != nil {
		if settle != nil {
			// Both answers here are retryable: a live incumbent is told to
			// retry shortly, and any other admit error is infrastructure.
			settle(true)
		}
		if errors.Is(err, ErrAlreadyConnected) {
			return admission{}, nil, &upgradeconn.Refusal{
				Status: http.StatusConflict,
				Reason: "another connection for this executor is already live and answering; " +
					"if this machine is not sharing its credential with another, retry shortly",
			}
		}
		return admission{}, nil, err
	}

	if mint != nil {
		cred, rerr := mint(r.Context())
		if rerr != nil {
			// The same mapping every other credential check uses: an outage
			// stays 503-class (retried), never a terminal 401 that would take
			// the executor out of service. A terminal rotation error (the row
			// is gone) drops the claim, a retryable one hands it back, so the
			// retry presents a ticket that still works.
			if settle != nil {
				settle(!executors.IsTerminalAuthError(rerr))
			}
			return admission{}, nil, authRefusal(rerr)
		}
		credential = cred
	}
	if commit != nil && !commit() {
		// The ticket was REVOKED while this connection held it — the launcher
		// gave up on the launch — so the claim commits into nothing and the
		// connection is dropped before the 101. Revocation wins over an
		// in-flight claim, or a launch the daemon abandoned would bring an
		// executor up anyway.
		return admission{}, nil, &upgradeconn.Refusal{
			Status: http.StatusUnauthorized,
			Reason: "session ticket is unknown, already used, or revoked",
		}
	}

	hdr := http.Header{upgradeconn.HeaderExecutorID: {e.ID}}
	if credential != "" {
		// The 101 is the credential's ONE carrier: enrollment mints one, and so
		// does a minting install ticket. Nothing logs it and no other response
		// field carries it.
		hdr.Set(upgradeconn.HeaderCredential, credential)
	}
	return admission{executor: e, credential: credential, transient: transient}, hdr, nil
}

// authRefusal answers a failed Enroll or Authenticate, telling the peer
// whether the answer is about its CREDENTIAL or about our ability to check it.
//
// The non-terminal branch deliberately does not forward err.Error(). A store
// failure is an internal error — a pgx message carrying the DSN, a hostname,
// a query — and the peer on the other end has, by definition, not yet proved
// who it is. The real error goes to the log, where it belongs.
func authRefusal(err error) *upgradeconn.Refusal {
	if executors.IsTerminalAuthError(err) {
		return &upgradeconn.Refusal{Status: http.StatusUnauthorized, Reason: err.Error()}
	}
	slog.Error("execpool: could not verify an executor credential", "error", err)
	return &upgradeconn.Refusal{
		Status: http.StatusServiceUnavailable,
		Reason: "rafikid could not verify the credential right now; retry",
	}
}

// serve runs the post-authentication half of the executor link. It runs on
// the request goroutine after the hijack, so the connection outlives the
// request — hence context.Background, not r.Context().
func (p *Pool) serve(conn *upgradeconn.Conn, a admission) {
	defer conn.Close()

	e := a.executor
	transient := a.transient
	ctx := context.Background()

	remote := conn.RemoteAddr().String()

	watched := newGoneConn(conn)
	httpClient, err := ClientForConn(watched)
	if err != nil {
		slog.Warn("execpool: client for conn failed", "error", err, "executorId", e.ID)
		return
	}

	cl := executorpbconnect.NewExecutorServiceClient(httpClient, "http://executor")

	// Bounded: Describe is otherwise the one unbounded call on the
	// admission path — the connection is about to live for hours, so no
	// read deadline protects it — where a peer that completes the upgrade
	// handshake and then goes silent holds this goroutine and its
	// connection open forever.
	joinCtx, cancelJoin := context.WithTimeout(ctx, p.joinTimeout)
	desc, err := cl.Describe(joinCtx, connect.NewRequest(&executorpb.DescribeRequest{}))
	cancelJoin()
	if err != nil {
		slog.Warn("execpool: Describe failed on join", "error", err, "executorId", e.ID)
		return
	}

	if !transient {
		_ = p.store.TouchSeen(ctx, e.ID)
	}

	// If this executor was parked, reattach it. A transient
	// executor has no row and thus no parking/reconnection
	// lifecycle — its ticket is one-shot, so there is nothing to
	// reattach to.
	if !transient {
		p.reattach(e.ID)
	}

	client := &executorClient{
		inner:       cl,
		facts:       newProjectFactsClient(httpClient, "http://executor"),
		inflight:    &inFlight{id: e.ID},
		ownerUserID: e.OwnerUserID,
		callEnv:     desc.Msg.GetCallEnv(),
		executorID:  e.ID,
	}
	// Resolved per call, not captured once: a secret written after this
	// connection was made must still be hidden from its output.
	client.scrubLookup = func() *scrub.Scrubber { return p.scrubberFor(client.ownerUserID) }

	lc := &liveConn{
		executor:      e,
		describe:      desc.Msg,
		providerRelay: desc.Header().Get(providerhttp.RelayHeader) == "1",
		client:        client,
		httpCli:       httpClient,
		remoteAddr:    remote,
		network:       conn.RemoteAddr().Network(),
		connectedAt:   time.Now(),
		done:          make(chan struct{}),
		transient:     transient,
	}

	if transient {
		if !p.installTransient(e.ID, lc) {
			slog.Warn("execpool: transient executor evicted before join completed; "+
				"its owning control connection closed", "executorId", e.ID)
			return
		}
	} else {
		p.installLive(e.ID, lc)
	}

	slog.Info("execpool: executor joined", "id", e.ID, "machine", e.Labels["machine"], "tools", desc.Msg.Tools)

	// Poll Health every 30s, and hold ONE WatchJobs subscription for this
	// connection's lifetime (see watchJobs).
	go p.healthLoop(ctx, e.ID, lc)
	go p.watchJobs(e.ID, lc)

	p.fireOnConnect(e.ID)

	// Block until the connection is done: torn down by a health failure or a
	// displacing reconnect, or closed by the peer. A closed connection is
	// gone until the executor redials, so it leaves the pool now and is
	// parked like any other departure.
	select {
	case <-lc.done:
	case <-watched.gone:
		slog.Info("execpool: executor connection closed", "executorId", e.ID)
		p.onHealthFailure(e.ID, lc)
	}

	p.removeLive(e.ID, lc)
	slog.Info("execpool: executor left", "id", e.ID)
}

// DisconnectOwner tears down every live connection — durable and transient —
// whose executor names userID as its owner, returning how many were cut.
// It is the user-removal hook: revocation is a security act, so it cuts
// rather than waiting for the connection to notice on its own. Evict is the
// close path on purpose: the entry leaves the pool immediately (no client is
// handed out for a connection being torn down) and the ordinary teardown
// bookkeeping — removal from the parked set, the conn close, handleConn's
// exit logging — runs unchanged.
//
// An empty userID is a no-op returning 0, never a mass-disconnect of every
// unowned executor: "" means "unowned" on the executor row, so a bug that
// routed an unresolved owner here must cut nothing.
func (p *Pool) DisconnectOwner(userID string) int {
	if p == nil || userID == "" {
		return 0
	}
	p.mu.RLock()
	var owned []string
	for id, lc := range p.live {
		if lc.executor.OwnerUserID == userID {
			owned = append(owned, id)
		}
	}
	p.mu.RUnlock()
	// Evicted outside the lock: Evict takes p.mu itself, and sync.RWMutex is
	// not reentrant — collecting under RLock and cutting after it is the same
	// discipline onHealthFailure uses for Park.
	for _, id := range owned {
		p.Evict(id)
	}
	return len(owned)
}

// Live returns all currently connected executors with their last Describe info.
func (p *Pool) Live() []LiveExecutor {
	p.mu.RLock()
	defer p.mu.RUnlock()
	var out []LiveExecutor
	for _, lc := range p.live {
		out = append(out, LiveExecutor{
			Executor:    lc.executor,
			Describe:    lc.describe,
			Proxies:     lc.describe.GetProxies(),
			MCPCommands: lc.describe.GetMcpCommands(),
			ConnectedAt: lc.connectedAt,
		})
	}
	return out
}

// HasUDSEnrolled reports whether at least one live executor enrolled via Unix
// domain socket. An UDS-enrolled executor is local by definition — it dialed
// a filesystem socket — so a daraja launched for it can reach the same UDS
// path that the executor used to enroll. When dialAddr names a UDS socket,
// this method tells DarajaLaunch whether that socket is actually reachable:
// only when at least one UDS executor lives.
func (p *Pool) HasUDSEnrolled() bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	for _, lc := range p.live {
		if lc.network == "unix" {
			return true
		}
	}
	return false
}

// IsEnrolledViaUDS reports whether the given executor ID is currently held on a
// connection that arrived over Unix domain socket. Used by DarajaLaunch to
// filter candidates to ones whose transport matches a UDS dial address.
func (p *Pool) IsEnrolledViaUDS(id string) bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	lc := p.live[id]
	if lc == nil {
		return false
	}
	return lc.network == "unix"
}

// SupportsCallEnv reports whether executorID's live connection advertised
// ExecuteRequest.env in its Describe. An executor with no live connection
// answers false: there is nothing to send the values to.
func (p *Pool) SupportsCallEnv(executorID string) bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	lc, ok := p.live[executorID]
	if !ok {
		return false
	}
	return lc.describe.GetCallEnv()
}

// SupportsMCPDefinitions reports whether executorID's live connection
// advertised mcp_definitions in its Describe. An executor with no live
// connection answers false: there is nothing to send a definition to.
func (p *Pool) SupportsMCPDefinitions(executorID string) bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	lc, ok := p.live[executorID]
	if !ok {
		return false
	}
	return lc.describe.GetMcpDefinitions()
}

// SupportsMCPChildServers reports whether executorID's live connection
// advertised mcp_child_servers in its Describe. An executor with no live
// connection answers false.
func (p *Pool) SupportsMCPChildServers(executorID string) bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	lc, ok := p.live[executorID]
	if !ok {
		return false
	}
	return lc.describe.GetMcpChildServers()
}

// SupportsClaudeToolSelection reports whether executorID's live connection
// advertised claude_tool_selection in its Describe: it honours
// ClaudeParams.tool_selection and answers ListClaudeTools. An executor with no
// live connection answers false.
func (p *Pool) SupportsClaudeToolSelection(executorID string) bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	lc, ok := p.live[executorID]
	if !ok {
		return false
	}
	return lc.describe.GetClaudeToolSelection()
}

// OwnerOf returns the user id executorID serves, or "" when it has no live
// connection or is unowned. It is the secrets path's re-check of what
// selection already decided: values go only to an executor of the child's own
// owner.
func (p *Pool) OwnerOf(executorID string) string {
	p.mu.RLock()
	defer p.mu.RUnlock()
	lc, ok := p.live[executorID]
	if !ok {
		return ""
	}
	return lc.executor.OwnerUserID
}

// LiveExecutor carries a connected executor's current state.
type LiveExecutor struct {
	Executor executors.Executor
	Describe *executorpb.DescribeResponse
	// Proxies are the LLM-endpoint names this executor self-reported at
	// Describe time. Self-reporting is fine here — unlike isolation and
	// workspace_mode, this only ever NARROWS what the executor will forward,
	// and it is enforced on the executor's own side (pkg/executor's allowlist),
	// not trusted on this one.
	Proxies []string
	// MCPCommands are the MCP server-process names this executor self-reported
	// at Describe time, declared by its operator with --mcp-command. Same
	// reasoning as Proxies: it only ever NARROWS what the executor will host,
	// and it is enforced on the executor's own side, before a spawn.
	MCPCommands []string
	// ConnectedAt is when this specific connection joined the pool — distinct
	// from the executor row's LastSeenAt, which a reconnect does not reset.
	ConnectedAt time.Time
}

// ExecutorsWithProxy returns the IDs of live executors that advertise
// proxyName.
func (p *Pool) ExecutorsWithProxy(proxyName string) []string {
	var out []string
	for _, le := range p.Live() { // Live() takes the lock itself; do not nest
		for _, name := range le.Proxies {
			if name == proxyName {
				out = append(out, le.Executor.ID)
				break
			}
		}
	}
	return out
}

// ClientFor returns a tools.ExecutorClient for executorID, or an error if
// the executor is not currently connected.
func (p *Pool) ClientFor(executorID string) (tools.ExecutorClient, error) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if lc, ok := p.live[executorID]; ok {
		if lc.draining {
			return nil, fmt.Errorf("executor %s: %w", executorID, ErrDraining)
		}
		return lc.client, nil
	}
	// Parked and lost are different answers, and the caller acts differently on
	// each: a parked executor may still come back inside its timeout, so the
	// child should wait for it; a lost one never will, so the child has to be
	// rehomed or failed. Collapsing both into one "not connected" string makes
	// that undecidable at the call site, which is what the typed sentinels in
	// departure.go exist to prevent.
	if _, parked := p.parked[executorID]; parked {
		return nil, fmt.Errorf("executor %s: %w", executorID, ErrParked)
	}
	return nil, fmt.Errorf("executor %s: %w", executorID, ErrExecutorLost)
}

// connectClientFor returns the raw generated Connect client for executorID.
// It exists alongside ClientFor for callers that need an RPC the
// tools.ExecutorClient interface does not expose — currently just Proxy.
// Same locking discipline as ClientFor: RLock, read, unlock. The returned
// client is safe to use after the lock is released; callers must NOT invoke
// Proxy (or any other long-lived stream) while holding p.mu, since the stream
// is expected to outlive many health ticks.
func (p *Pool) connectClientFor(executorID string) (executorpbconnect.ExecutorServiceClient, error) {
	return p.connectClientForProxy(executorID, false)
}

// Check the capability on the same connection that will carry the request.
// Checking a separate live snapshot could race a reconnect to an old binary.
func (p *Pool) connectClientForProxy(executorID string, provider bool) (executorpbconnect.ExecutorServiceClient, error) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	lc, ok := p.live[executorID]
	if !ok {
		if _, parked := p.parked[executorID]; parked {
			return nil, fmt.Errorf("executor %s: %w", executorID, ErrParked)
		}
		return nil, fmt.Errorf("executor %s: %w", executorID, ErrExecutorLost)
	}
	if lc.draining {
		return nil, fmt.Errorf("executor %s: %w", executorID, ErrDraining)
	}
	if provider && !lc.providerRelay {
		return nil, fmt.Errorf("executor %s: %w", executorID, providerhttp.ErrRelayUpgradeRequired)
	}
	return lc.client.inner, nil
}

// executorLabel is the name an operator knows an executor by: its machine
// label when it has one, else its id.
func executorLabel(e executors.Executor) string {
	if name := e.Labels["machine"]; name != "" {
		return name
	}
	return e.ID
}

// mcpDefinitionsUnsupportedError is the refusal a peer that does not report
// mcp_definitions gets before any stream opens.
type mcpDefinitionsUnsupportedError struct{ executor string }

func (e *mcpDefinitionsUnsupportedError) Error() string {
	return fmt.Sprintf("executor %s does not accept MCP definitions: upgrade it, or remove --mcp-declared-only", e.executor)
}

// connectClientForMCPDefinitions returns the raw generated Connect client for
// executorID on the same connection that will carry the request, refusing an
// executor whose Describe does not report mcp_definitions. The check runs
// before anything is sent, so an old executor receives no definition.
func (p *Pool) connectClientForMCPDefinitions(executorID string) (executorpbconnect.ExecutorServiceClient, error) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	lc, ok := p.live[executorID]
	if !ok {
		if _, parked := p.parked[executorID]; parked {
			return nil, fmt.Errorf("executor %s: %w", executorID, ErrParked)
		}
		return nil, fmt.Errorf("executor %s: %w", executorID, ErrExecutorLost)
	}
	if lc.draining {
		return nil, fmt.Errorf("executor %s: %w", executorID, ErrDraining)
	}
	if !lc.describe.GetMcpDefinitions() {
		return nil, &mcpDefinitionsUnsupportedError{executor: executorLabel(lc.executor)}
	}
	return lc.client.inner, nil
}

// ConnectClientFor returns the raw ExecutorService client for executorID, for
// callers that need an RPC the tools.ExecutorClient facade does not carry.
func (p *Pool) ConnectClientFor(executorID string) (executorpbconnect.ExecutorServiceClient, error) {
	return p.connectClientFor(executorID)
}

// AdminClientFor returns an AdminServiceClient for executorID. It builds the
// client from the same inverted-h2 http.Client that backs the executor service,
// so calls reach the same live connection. Nil is returned when the executor
// is not connected, parked, or draining — matching ClientFor's semantics.
func (p *Pool) AdminClientFor(executorID string) (adminpbconnect.AdminServiceClient, error) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	lc, ok := p.live[executorID]
	if !ok {
		if _, parked := p.parked[executorID]; parked {
			return nil, fmt.Errorf("executor %s: %w", executorID, ErrParked)
		}
		return nil, fmt.Errorf("executor %s: %w", executorID, ErrExecutorLost)
	}
	if lc.draining || lc.httpCli == nil {
		return nil, fmt.Errorf("executor %s: %w", executorID, ErrDraining)
	}
	return adminpbconnect.NewAdminServiceClient(lc.httpCli, "http://executor"), nil
}

// ClientForWorkspace returns a tools.ExecutorClient for executorID whose
// Execute calls are scoped to workspaceID. The connection is shared; the
// workspace is not. Returning the pool's shared client for a workspaced child
// would run its tools in whatever workspace the last caller happened to use —
// a cross-child data leak that no test would catch, because both children
// usually see plausible files.
func (p *Pool) ClientForWorkspace(executorID, workspaceID string) (tools.ExecutorClient, error) {
	base, err := p.ClientFor(executorID)
	if err != nil {
		return nil, err
	}
	ec, ok := base.(*executorClient)
	if !ok {
		return nil, fmt.Errorf("execpool: client is not an *executorClient")
	}
	return &workspaceClient{executorClient: ec, workspaceID: workspaceID}, nil
}

// Tickets is the registry of unredeemed session tickets for transient
// executors.
func (p *Pool) Tickets() *TicketRegistry { return p.tickets }

// Evict force-closes an executor's live connection.
//
// This is how a closed control connection takes its transient executor down
// immediately, rather than waiting for a health tick to notice. Idempotent:
// teardown arrives from two directions and closing a connection twice must not
// panic.
func (p *Pool) Evict(executorID string) {
	p.mu.Lock()
	lc, ok := p.live[executorID]
	if ok {
		delete(p.live, executorID)
	}
	delete(p.parked, executorID)
	// Record the tombstone regardless of whether the executor was live.
	// The control connection can close between Redeem and installTransient,
	// and at that point the executor is not yet in p.live — the tombstone
	// must still stop it from installing afterwards.
	if isTransientID(executorID) {
		p.evicted[executorID] = time.Now()
	}
	p.mu.Unlock()

	if ok && lc != nil {
		lc.shutdown()
	}
}

// evictConn removes id's entry only if lc is still the connection mapped
// there, and reports whether it did. For callers that hold the *liveConn,
// this avoids the identity-hole: a reconnect installs a new liveConn under
// the same id, and the stale one must not evict it.
func (p *Pool) evictConn(id string, want *liveConn) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if cur, ok := p.live[id]; ok && cur == want {
		delete(p.live, id)
		delete(p.parked, id)
		if isTransientID(id) {
			p.evicted[id] = time.Now()
		}
		want.shutdown()
	}
}

// installTransient publishes a transient executor's liveConn, refusing if
// its owning connection already closed while it was joining.
func (p *Pool) installTransient(id string, lc *liveConn) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if _, evicted := p.evicted[id]; evicted {
		return false
	}
	p.live[id] = lc
	p.counters.connects.Add(1)
	return true
}

// isTransientID reports whether an id looks like a transient executor id
// (sess-<ULID>), as opposed to a durable UUID.
func isTransientID(id string) bool {
	return len(id) >= 5 && id[:5] == "sess-"
}

// workspaceClient wraps an executorClient, adding a workspace id to every
// Execute and StartJob call.
type workspaceClient struct {
	*executorClient
	workspaceID             string
	pendingWorkdir          atomic.Bool
	workdir, wanted, legacy string
}

// SetWorkdir records provisioning metadata before the client is published.
func (c *workspaceClient) SetWorkdir(dir, pending, legacy string) {
	c.workdir, c.wanted, c.legacy = dir, pending, legacy
	c.pendingWorkdir.Store(pending != "" || legacy != "")
}

func (c *workspaceClient) PendingWorkdir() bool { return c.pendingWorkdir.Load() }

func (c *workspaceClient) Workdir() string {
	if c.wanted != "" && !c.PendingWorkdir() {
		return c.wanted
	}
	return c.workdir
}

func (c *workspaceClient) LegacyWorkdir() string { return c.legacy }

func (c *workspaceClient) reportWorkdir(ctx context.Context, notice *executorpb.WorkdirNotice) {
	if notice.GetState() == executorpb.WorkdirNotice_SWITCHED {
		c.pendingWorkdir.Store(false)
	}
	if notify, _ := ctx.Value(workdirNoticeKey{}).(func(*executorpb.WorkdirNotice)); notify != nil {
		notify(notice)
	}
}

type workdirNoticeKey struct{}

// WithWorkdirNotice observes the workdir frame for this call, if supplied.
func WithWorkdirNotice(ctx context.Context, notify func(*executorpb.WorkdirNotice)) context.Context {
	return context.WithValue(ctx, workdirNoticeKey{}, notify)
}

// A dispatched call on a modern pending workspace always carries a fallback
// frame while the directory is missing. A result without one confirms the
// workspace switched even if we never received the original switch frame.
func (c *workspaceClient) observeDispatch(ctx context.Context) {
	if c.wanted != "" && c.pendingWorkdir.Swap(false) {
		c.reportWorkdir(ctx, &executorpb.WorkdirNotice{State: executorpb.WorkdirNotice_SWITCHED, Wanted: c.wanted, Using: c.wanted})
	}
}

func (c *workspaceClient) Execute(ctx context.Context, tool string, input json.RawMessage) (toolmeta.Result, error) {
	defer c.inflight.enter()()
	if err := c.callEnvRefusal(ctx); err != nil {
		return toolmeta.Result{}, err
	}
	stream, err := c.inner.Execute(ctx, connect.NewRequest(&executorpb.ExecuteRequest{
		Tool:           tool,
		InputJson:      input,
		Timeout:        durationpb.New(executorCallTimeout),
		WorkspaceId:    c.workspaceID,
		Owner:          OwnerFrom(ctx),
		AutoBackground: tool == "bash",
		PromoteAfter:   promoteAfter(ctx, tool),
		// The call's granted secret values, applied by the executor AFTER its
		// own environment filter. Empty for every ordinary call.
		Env: tools.CallEnvFrom(ctx),
	}))
	if err != nil {
		return toolmeta.Result{}, fmt.Errorf("executor execute: %w: %w", err, ErrDialFailed)
	}
	defer stream.Close()

	var result toolmeta.Result
	sawNotice := false
	for stream.Receive() {
		switch ev := stream.Msg().Event.(type) {
		case *executorpb.ExecuteResponse_Workdir:
			sawNotice = true
			c.reportWorkdir(ctx, ev.Workdir)
		case *executorpb.ExecuteResponse_Result:
			if !sawNotice {
				c.observeDispatch(ctx)
			}
			result = c.decodeResult(ev.Result)
			observePromotedJob(ctx, tool, ev.Result, result)
		case *executorpb.ExecuteResponse_Failed:
			return toolmeta.Result{}, c.failureError(ev.Failed)
		}
	}
	if err := stream.Err(); err != nil {
		return toolmeta.Result{}, fmt.Errorf("executor stream: %w: %w", err, ErrStreamBroken)
	}
	return result, nil
}

func (c *workspaceClient) StartJob(ctx context.Context, command string) (string, error) {
	defer c.inflight.enter()()
	if err := c.callEnvRefusal(ctx); err != nil {
		return "", err
	}
	input, _ := json.Marshal(map[string]string{"command": command})
	stream, err := c.inner.Execute(ctx, connect.NewRequest(&executorpb.ExecuteRequest{
		Tool:        "bash",
		InputJson:   input,
		Background:  true,
		WorkspaceId: c.workspaceID,
		Owner:       OwnerFrom(ctx),
		// A job keeps the environment it starts with, so the values travel
		// with the request that starts it.
		Env: tools.CallEnvFrom(ctx),
	}))
	if err != nil {
		return "", fmt.Errorf("executor start job: %w: %w", err, ErrDialFailed)
	}
	defer stream.Close()
	var handle string
	sawNotice := false
	for stream.Receive() {
		if notice := stream.Msg().GetWorkdir(); notice != nil {
			sawNotice = true
			c.reportWorkdir(ctx, notice)
		}
		if h := stream.Msg().GetHandle(); h != "" {
			if !sawNotice {
				c.observeDispatch(ctx)
			}
			handle = h
		}
	}
	if err := stream.Err(); err != nil {
		return "", fmt.Errorf("executor start job: %w", err)
	}
	if handle == "" {
		return "", fmt.Errorf("executor start job: no handle returned")
	}
	return handle, nil
}

// ProjectContext returns the workspace's project instruction files, includes
// already expanded. It belongs on the workspace client rather than the shared
// executorClient because it needs a workspace id, and only a workspace-scoped
// client carries one.
//
// The text is scrubbed with the owner's set: it becomes the fundi project
// prompt, so a token an agent wrote into CLAUDE.md or AGENTS.md would otherwise
// reach the model and the captured request prefix verbatim.
func (c *workspaceClient) ProjectContext(ctx context.Context) (string, error) {
	defer c.inflight.enter()()
	resp, err := c.inner.ProjectContext(ctx, connect.NewRequest(&executorpb.ProjectContextRequest{
		WorkspaceId: c.workspaceID,
	}))
	if err != nil {
		return "", fmt.Errorf("executor project context: %w", err)
	}
	return c.scrubText(resp.Msg.ContextFiles), nil
}

// ProjectFacts gathers memory project matching inputs on the executor that
// owns the workspace, using its provisioned handle rather than a daemon path.
func (c *workspaceClient) ProjectFacts(ctx context.Context) (projectctx.Facts, error) {
	return c.projectFacts(ctx, &executorpb.ProjectFactsRequest{WorkspaceId: c.workspaceID})
}

// ProjectFactsForWorkdir gathers matching inputs without allocating a workspace.
func (c *executorClient) ProjectFactsForWorkdir(ctx context.Context, workdir string) (projectctx.Facts, error) {
	return c.projectFacts(ctx, &executorpb.ProjectFactsRequest{Workdir: workdir})
}

// Limit wire bytes (including decompressed bytes) before protobuf decoding.
// Scope the limit to this RPC: other executor procedures have different budgets.
func newProjectFactsClient(httpClient connect.HTTPClient, baseURL string) *connect.Client[executorpb.ProjectFactsRequest, executorpb.ProjectFactsResponse] {
	return connect.NewClient[executorpb.ProjectFactsRequest, executorpb.ProjectFactsResponse](
		httpClient, baseURL+executorpbconnect.ExecutorServiceProjectFactsProcedure,
		connect.WithReadMaxBytes(1<<20),
	)
}

func (c *executorClient) projectFacts(ctx context.Context, req *executorpb.ProjectFactsRequest) (projectctx.Facts, error) {
	defer c.inflight.enter()()
	resp, err := c.facts.CallUnary(ctx, connect.NewRequest(req))
	if err != nil {
		return projectctx.Facts{}, fmt.Errorf("executor project facts: %w", err)
	}
	msg := resp.Msg
	if err := projectctx.ValidateRenderFactCounts(len(msg.GetMarkers()), len(msg.GetRemotes())); err != nil {
		return projectctx.Facts{}, err
	}
	// These strings are executor-written, and the match derived from them is
	// RENDERED into the spawn-time memory block: a project's slug and detail
	// (a marker's dir/file, a remote's key, a checkout basename) reach the
	// fundi prompt and the capture. Scrub each one here, exactly as
	// ProjectContext and ProjectSkills are, so a value in a path or a remote
	// URL cannot reach the model. Matching on the scrubbed form is the
	// conservative direction: a project may fail to match, never leak.
	facts := projectctx.Facts{
		Cwd:              c.scrubText(msg.GetCwd()),
		InGit:            msg.GetInGit(),
		GitToplevel:      c.scrubText(msg.GetGitToplevel()),
		MainCheckout:     c.scrubText(msg.GetMainCheckout()),
		GitConfigProject: c.scrubText(msg.GetGitConfigProject()),
	}
	for _, remote := range msg.GetRemotes() {
		facts.Remotes = append(facts.Remotes, projectctx.Remote{
			Name: c.scrubText(remote.GetName()),
			URL:  c.scrubText(remote.GetUrl()),
		})
	}
	for _, marker := range msg.GetMarkers() {
		facts.Markers = append(facts.Markers, projectctx.Marker{
			Dir:  c.scrubText(marker.GetDir()),
			File: c.scrubText(marker.GetFile()),
			Slug: c.scrubText(marker.GetSlug()),
		})
	}
	return facts, nil
}

// ProjectSkills returns the project-tier skills discovered in the workspace.
// It belongs here for the same reason ProjectContext does: it needs a
// workspace id, and only a workspace-scoped client carries one.
//
// Every string is scrubbed with the owner's set. The name and description go
// into the model's skill inventory, and the directory is handed to the model
// as the skill's base directory, so a value in a project SKILL.md would
// otherwise reach the prompt and the conversation capture.
func (c *workspaceClient) ProjectSkills(ctx context.Context) ([]skills.SkillMeta, error) {
	defer c.inflight.enter()()
	resp, err := c.inner.ProjectSkills(ctx, connect.NewRequest(&executorpb.ProjectSkillsRequest{
		WorkspaceId: c.workspaceID,
	}))
	if err != nil {
		return nil, fmt.Errorf("executor project skills: %w", err)
	}
	out := make([]skills.SkillMeta, 0, len(resp.Msg.Skills))
	for _, s := range resp.Msg.Skills {
		out = append(out, skills.SkillMeta{
			Name:        c.scrubText(s.GetName()),
			Description: c.scrubText(s.GetDescription()),
			Dir:         c.scrubText(s.GetDir()),
			// Path is deliberately EMPTY. It names a file on the executor, and
			// nothing on the daemon may resolve it — leaving it empty makes a
			// bug that falls through to the local skills.SkillBody(s.Path)
			// fail loudly instead of quietly reading whatever the daemon has at
			// that path.
			Remote: true,
		})
	}
	return out, nil
}

// SkillBody returns one project skill's body, resolved by NAME against the
// executor's own discovery. The body becomes a tool result, so it is scrubbed
// with the owner's set; so is the directory, which the model is told to open.
func (c *workspaceClient) SkillBody(ctx context.Context, name string) (body, dir string, err error) {
	defer c.inflight.enter()()
	resp, err := c.inner.SkillBody(ctx, connect.NewRequest(&executorpb.SkillBodyRequest{
		WorkspaceId: c.workspaceID,
		Name:        name,
	}))
	if err != nil {
		return "", "", fmt.Errorf("executor skill body: %w", err)
	}
	return c.scrubText(resp.Msg.Body), c.scrubText(resp.Msg.Dir), nil
}

// MaterializeSkill writes one stored skill's supporting files onto the
// executor and returns the directory holding them, so the child reading the
// skill can open them.
//
// Keyed by treeHash, which the executor recomputes from the bytes it was sent
// and refuses on a mismatch: the directory name it returns is a proof of its
// own contents, so the daemon never has to trust the executor about WHICH
// bytes landed. Sending the files again for a tree the executor already holds
// is cheap — it bumps the directory's mtime instead of rewriting it.
func (c *workspaceClient) MaterializeSkill(ctx context.Context, treeHash string, files []skills.File) (dir string, err error) {
	defer c.inflight.enter()()
	pf := make([]*executorpb.SkillFile, 0, len(files))
	for _, f := range files {
		pf = append(pf, &executorpb.SkillFile{Path: f.Path, Mode: f.Mode, Content: f.Content})
	}
	resp, err := c.inner.MaterializeSkill(ctx, connect.NewRequest(&executorpb.MaterializeSkillRequest{
		TreeHash: treeHash,
		Files:    pf,
	}))
	if err != nil {
		return "", fmt.Errorf("executor materialize skill: %w", err)
	}
	return resp.Msg.GetDir(), nil
}

func (p *Pool) healthLoop(ctx context.Context, id string, lc *liveConn) {
	ticker := time.NewTicker(p.healthInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			if err := p.refreshRow(ctx, id, lc); err != nil {
				slog.Warn("execpool: executor revoked; removing it from the pool",
					"executorId", id, "error", err)
				p.onHealthFailure(id, lc)
				return
			}
			if err := p.healthCheck(ctx, id, lc); err != nil {
				slog.Warn("execpool: health check failed; parking executor", "executorId", id, "error", err)
				p.onHealthFailure(id, lc)
				return
			}
		case <-lc.done:
			return
		}
	}
}

// ErrExecutorRevoked reports that an executor's row says it may no longer
// serve — because it was disabled, or because the row is gone entirely.
var ErrExecutorRevoked = errors.New("execpool: executor is disabled or deleted")

// refreshRow re-reads the executor's row and applies it to the live connection.
//
// `conversations.executors` is authoritative, and the design says so — but the
// row was previously read exactly ONCE, at Authenticate during the handshake,
// and then cached in liveConn.executor for the connection's lifetime. Selection
// reads that cache through Live(). So an executor that stayed connected kept its
// enrollment-time labels for as long as it stayed connected, and
// `rafiki executor disable` did not stop it serving: revocation took effect at
// the next reconnect, which for a long-lived laptop connection may be days away
// or never. "Authoritative on every connection" is only true if connections are
// short, and these are deliberately long.
//
// A failure to READ the row is not a revocation — the A3 lesson, in a second
// place. A database blip must not take the fleet out of service, so an
// unreadable row keeps the last known one and tries again on the next tick.
// Only an answer ("this row says disabled") removes the executor.
func (p *Pool) refreshRow(ctx context.Context, id string, lc *liveConn) error {
	if lc.transient {
		// No row exists to re-read. See liveConn.transient.
		return nil
	}

	ctx, cancel := context.WithTimeout(ctx, p.healthTimeout)
	defer cancel()

	e, err := p.store.Get(ctx, id)
	if errors.Is(err, executors.ErrNotFound) {
		// Unlike a generic read failure, this is an ANSWER: the row is gone,
		// not merely unreachable. `rafiki executor delete` on a currently-
		// connected executor depends on this — without it, a deleted row
		// falls into the "could not read, keep going" branch below and the
		// connection never notices its row disappeared.
		return ErrExecutorRevoked
	}
	if err != nil {
		slog.Warn("execpool: could not re-read the executor row; keeping the last known one",
			"executorId", id, "error", err)
		return nil
	}
	if !e.Enabled {
		return ErrExecutorRevoked
	}

	// Under the write lock: Live() reads this field under RLock.
	p.mu.Lock()
	lc.executor = e
	p.mu.Unlock()
	return nil
}

// onHealthFailure drops a failed executor from the live set and parks it,
// giving it parkTimeout to reconnect before its children are declared lost.
//
// Two things are load-bearing here.
//
// First, the park is conditional on the delete having HAPPENED. removeLive
// reports false when this connection is no longer the mapped one, which means
// a reconnect has already replaced it — the executor is healthy and parking it
// would take a working machine out of service and eventually declare its
// children lost. In that case this call tears down only its own connection.
// (Park's own re-check of p.live would also catch this, but relying on it
// leaves the intent invisible at exactly the site that gets it wrong.)
//
// Second, the delete and the Park are deliberately NOT one critical section.
// Park takes p.mu itself and sync.RWMutex is not reentrant, so holding the lock
// across the call deadlocks this goroutine WHILE IT HOLDS the pool lock — every
// later Live(), ClientFor() and accept blocks behind it, and one unwell
// executor takes the whole executor plane down. The gap this opens is narrow
// and benign: a reconnect landing inside it installs a new entry, and Park sees
// it and no-ops.
func (p *Pool) onHealthFailure(id string, lc *liveConn) {
	if p.removeLive(id, lc) {
		p.counters.healthFailures.Add(1)
		p.Park(id, parkTimeout)
	}
	lc.shutdown()
}

func (p *Pool) healthCheck(ctx context.Context, id string, lc *liveConn) error {
	// A health check that can hang is not a health check. The caller's ctx is
	// the daemon's lifetime, so without this bound the one failure mode the
	// poll exists to detect -- a peer that accepts and never answers -- is
	// precisely the one it cannot report.
	callCtx, cancel := context.WithTimeout(ctx, p.healthTimeout)
	defer cancel()

	resp, err := lc.client.inner.Health(callCtx, connect.NewRequest(&executorpb.HealthRequest{}))
	if err != nil {
		return err
	}
	if resp.Msg.GetDraining() {
		// Graceful leave, learned at dispatch. Children are told by the next
		// ClientFor call, not by a polling interval.
		p.mu.Lock()
		lc.draining = true
		p.mu.Unlock()
	}
	if !lc.transient {
		_ = p.store.TouchSeen(ctx, id)
	}
	return nil
}

// ─── executorClient adapts a Connect client to tools.ExecutorClient ────────

var _ tools.ExecutorClient = (*executorClient)(nil)

type executorClient struct {
	inner executorpbconnect.ExecutorServiceClient
	facts *connect.Client[executorpb.ProjectFactsRequest, executorpb.ProjectFactsResponse]
	// inflight counts RPCs open on this executor's single connection so
	// pressure on the HTTP/2 stream limit is visible before callers start
	// waiting. Shared by every workspaceClient built off this client, and nil
	// for a client constructed without one (enter is nil-safe).
	inflight *inFlight

	// ownerUserID is the owner recorded on the executor row when this
	// connection was installed, which is whose secrets its output may carry.
	ownerUserID string
	// scrubLookup resolves the current scrubber for ownerUserID. It is a
	// function rather than a *scrub.Scrubber so a value written after the
	// connection was made is covered by the very next call.
	scrubLookup func() *scrub.Scrubber

	// callEnv is what this connection's Describe reported about
	// ExecuteRequest.env. A daemon refuses to send a call's environment to an
	// executor that does not apply it: an old executor silently drops the
	// unknown field and runs the command with whatever ambient credential the
	// machine has, which is the one outcome the secrets path exists to prevent.
	callEnv bool
	// executorID names this connection's executor in error text.
	executorID string
}

// callEnvRefusal is the check a call that carries a secret environment gets
// before it is sent: the values must belong to the owner THIS connection
// serves, and the executor must have advertised ExecuteRequest.env.
//
// It runs on the SAME connection that will carry the request, the way
// connectClientForProxy checks a provider capability. The owner check is the
// load-bearing half: the resolver verified the executor it resolved at resolve
// time, but the binding can choose a different one by the time the call is
// dispatched (a re-bind after a loss, a named target), and the values must
// never land on a machine another user owns. A call carrying values with no
// owner recorded is refused too: nothing could verify it, and the only producer
// of a call environment (the daemon's resolver) always records one.
func (c *executorClient) callEnvRefusal(ctx context.Context) error {
	if len(tools.CallEnvFrom(ctx)) == 0 {
		return nil
	}
	owner := tools.CallEnvOwnerFrom(ctx)
	if owner == "" {
		return fmt.Errorf("refusing to send secret values to executor %s: the call records no owner to verify them against", c.executorID)
	}
	if owner != c.ownerUserID {
		return fmt.Errorf("executor %s is not owned by the owner these secret values belong to; refusing to send them", c.executorID)
	}
	if !c.callEnv {
		return fmt.Errorf("executor %s does not support secrets; upgrade it", c.executorID)
	}
	return nil
}

func (c *executorClient) Execute(ctx context.Context, tool string, input json.RawMessage) (toolmeta.Result, error) {
	defer c.inflight.enter()()
	if err := c.callEnvRefusal(ctx); err != nil {
		return toolmeta.Result{}, err
	}
	stream, err := c.inner.Execute(ctx, connect.NewRequest(&executorpb.ExecuteRequest{
		Tool:           tool,
		InputJson:      input,
		Timeout:        durationpb.New(executorCallTimeout),
		Owner:          OwnerFrom(ctx),
		AutoBackground: tool == "bash",
		PromoteAfter:   promoteAfter(ctx, tool),
		// The call's granted secret values. Empty for every ordinary call, so
		// the field is absent from the wire unless a secret was used.
		Env: tools.CallEnvFrom(ctx),
	}))
	if err != nil {
		return toolmeta.Result{}, fmt.Errorf("executor execute: %w: %w", err, ErrDialFailed)
	}
	defer stream.Close()

	var result toolmeta.Result
	for stream.Receive() {
		switch ev := stream.Msg().Event.(type) {
		case *executorpb.ExecuteResponse_Result:
			result = c.decodeResult(ev.Result)
			observePromotedJob(ctx, tool, ev.Result, result)
		case *executorpb.ExecuteResponse_Failed:
			return toolmeta.Result{}, c.failureError(ev.Failed)
		}
	}
	if err := stream.Err(); err != nil {
		return toolmeta.Result{}, fmt.Errorf("executor stream: %w: %w", err, ErrStreamBroken)
	}
	return result, nil
}

func (c *executorClient) StartJob(ctx context.Context, command string) (string, error) {
	defer c.inflight.enter()()
	if err := c.callEnvRefusal(ctx); err != nil {
		return "", err
	}
	input, _ := json.Marshal(map[string]string{"command": command})
	stream, err := c.inner.Execute(ctx, connect.NewRequest(&executorpb.ExecuteRequest{
		Tool:       "bash",
		InputJson:  input,
		Background: true,
		Owner:      OwnerFrom(ctx),
		// A job keeps the environment it starts with, so the values travel
		// with the request that starts it.
		Env: tools.CallEnvFrom(ctx),
	}))
	if err != nil {
		return "", fmt.Errorf("executor start job: %w: %w", err, ErrDialFailed)
	}
	defer stream.Close()
	var handle string
	for stream.Receive() {
		if h := stream.Msg().GetHandle(); h != "" {
			handle = h
		}
	}
	if err := stream.Err(); err != nil {
		return "", fmt.Errorf("executor start job: %w", err)
	}
	if handle == "" {
		return "", fmt.Errorf("executor start job: no handle returned")
	}
	return handle, nil
}

func (c *executorClient) JobOutput(ctx context.Context, handle string, since int64) (tools.JobSnapshot, error) {
	defer c.inflight.enter()()
	resp, err := c.inner.JobOutput(ctx, connect.NewRequest(&executorpb.JobOutputRequest{
		Handle: handle, Since: since,
	}))
	if err != nil {
		return tools.JobSnapshot{}, fmt.Errorf("executor job output: %w", err)
	}
	data, total := c.scrubJobData(string(resp.Msg.Data), resp.Msg.Total, resp.Msg.Exited)
	return tools.JobSnapshot{
		Data:     data,
		Total:    total,
		Exited:   resp.Msg.Exited,
		ExitCode: int(resp.Msg.ExitCode),
		Found:    resp.Msg.Found,
	}, nil
}

func (c *executorClient) KillJob(ctx context.Context, handle string) error {
	defer c.inflight.enter()()
	if _, err := c.inner.Cancel(ctx, connect.NewRequest(&executorpb.CancelRequest{
		CallId: handle,
	})); err != nil {
		return fmt.Errorf("executor kill job: %w", err)
	}
	return nil
}

func (c *executorClient) Ping(ctx context.Context) error {
	defer c.inflight.enter()()
	_, err := c.inner.Describe(ctx, connect.NewRequest(&executorpb.DescribeRequest{}))
	if err != nil {
		return fmt.Errorf("executor ping: %w", err)
	}
	return nil
}

// Provision provisions a workspace on executorID and returns the response.
func (p *Pool) Provision(ctx context.Context, executorID string, req *executorpb.ProvisionRequest) (*executorpb.ProvisionResponse, error) {
	p.mu.RLock()
	lc, ok := p.live[executorID]
	p.mu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("execpool: executor %s not live", executorID)
	}
	resp, err := lc.client.inner.Provision(ctx, connect.NewRequest(req))
	if err != nil {
		return nil, err
	}
	return resp.Msg, nil
}

// Release releases a workspace on executorID.
func (p *Pool) Release(ctx context.Context, executorID, workspaceID string) error {
	p.mu.RLock()
	lc, ok := p.live[executorID]
	p.mu.RUnlock()
	if !ok {
		return nil // executor is gone; workspace is effectively released
	}
	_, err := lc.client.inner.Release(ctx, connect.NewRequest(&executorpb.ReleaseRequest{
		WorkspaceId: workspaceID,
	}))
	return err
}
