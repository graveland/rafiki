// SPDX-License-Identifier: Apache-2.0

package darajapool

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"connectrpc.com/connect"

	adminpb "go.graveland.dev/rafiki/pkg/adminpb"
	"go.graveland.dev/rafiki/pkg/adminpb/adminpbconnect"
	"go.graveland.dev/rafiki/pkg/darajapb"
)

// defaultLaunchTimeout bounds how long Launch waits for the daraja's reverse
// dial to land. 30s leaves headroom for a cold `docker run`-backed executor
// without leaving a caller (an RPC handler or a spawn request) hanging
// indefinitely on a machine that never dials back.
const defaultLaunchTimeout = 30 * time.Second

// statusPollInterval is how often the connect wait asks the executor's
// AdminService.Status whether the daraja has already died, alongside the
// connect signal. An exited daraja ends the wait at once instead of burning
// the whole timeout.
const statusPollInterval = time.Second

// statusCallTimeout bounds one Status call inside the wait. It exists so a
// stalled executor (it was alive when Launch was accepted; it may not be a
// second later) cannot wedge the wait's select — an arm that never returns
// would keep the connected arm from firing even though the daraja dialled in.
const statusCallTimeout = 2 * time.Second

// adminLauncher is the slice of *execpool.Pool that Launch needs — an
// interface for the same reason cmd/rafikid/executor_select.go's
// executorPool is one: testable without a listener, a database, or a
// dialling executor. *execpool.Pool satisfies this with no changes.
type adminLauncher interface {
	AdminClientFor(executorID string) (adminpbconnect.AdminServiceClient, error)
}

// LaunchParams is everything Launch needs. The executor is already CHOSEN by
// the caller — see this file's doc comment on why selection stays out of
// Launch itself.
type LaunchParams struct {
	ExecPool   adminLauncher
	Pool       *Pool
	Registry   *Registry
	DialAddr   string
	ExecutorID string
	ChildID    string
	// LaunchID is the preallocated managed Claude UUID, persisted by BeforeLaunch.
	LaunchID string
	// RequireTerminalPredecessor forbids the child-ID reap/retry on AlreadyExists.
	RequireTerminalPredecessor bool
	Cwd                        string
	Spec                       *darajapb.ChildSpec
	// Timeout overrides defaultLaunchTimeout. Zero means the default; tests
	// set this short to avoid a real 30s wait on the failure path.
	Timeout time.Duration
	// ManagedRelaunch opts into exact-generation cleanup before a wrapper owns the host.
	ManagedRelaunch bool
	// BeforeLaunch runs after preflight and before an RPC can start work.
	BeforeLaunch func(context.Context, [sha256.Size]byte) error
}

type LaunchResult struct {
	Pid      int32
	Pgid     int32
	childID  string
	launchID string
	digest   [sha256.Size]byte
	Abort    func() // non-nil for a successful managed relaunch not yet wrapped
}

// NewRunner binds the wrapper to the ticket digest accepted by Launch.
func (r LaunchResult) NewRunner(pool *Pool) *Runner {
	runner := newRunner(pool, r.childID, r.digest)
	runner.launchID = r.launchID
	return runner
}

// ErrLaunchMayHaveStarted marks uncertainty after invoking Admin.Launch.
// A refusal before invocation never carries it.
var ErrLaunchMayHaveStarted = errors.New("remote launch may have started")

// Launch mints a one-shot ticket, asks the chosen executor's AdminService to
// start a daraja, and blocks until that daraja's reverse dial lands in Pool.
// Alongside the connect signal the wait polls AdminService.Status every
// second: a daraja that exits before connecting (its reverse dial will never
// come) ends the wait at once with its exit code and stderr tail, while a
// Status RPC that fails for any reason — an old executor without the RPC
// answers Unimplemented — is logged once and the wait continues on the signal
// and the timeout as before.
//
// The executor itself is already chosen by the caller. DarajaLaunch's
// operator-facing selection (bare label match, no admission/lineage
// narrowing) and rafikid's own confinement-aware chooseLaunchExecutor pick
// executors by two genuinely different algorithms; baking either one into
// Launch would force the other caller onto the wrong one. Launch only does
// the mechanical part both callers need identically: ticket,
// AdminService.Launch, wait for the reverse dial.
func Launch(ctx context.Context, p LaunchParams) (_ LaunchResult, err error) {
	invoked := false
	defer func() {
		if err != nil && invoked && p.BeforeLaunch != nil {
			err = fmt.Errorf("%w: %w", ErrLaunchMayHaveStarted, err)
		}
	}()
	if p.ExecPool == nil || p.Pool == nil || p.Registry == nil {
		return LaunchResult{}, errors.New("darajapool: Launch requires ExecPool, Pool and Registry")
	}
	if p.DialAddr == "" {
		return LaunchResult{}, errors.New("darajapool: Launch requires a non-empty DialAddr")
	}
	if p.Spec == nil || (p.Spec.GetClaude() == nil && p.Spec.GetScript() == nil) {
		return LaunchResult{}, errors.New("darajapool: Launch requires spec.claude or spec.script")
	}

	ticket, err := p.Registry.MintTicket(p.ChildID)
	if err != nil {
		return LaunchResult{}, fmt.Errorf("mint ticket: %w", err)
	}

	digest := sha256.Sum256([]byte(ticket))
	launched := false
	defer func() {
		if !launched {
			p.Pool.abortLaunch(p.ChildID, ticket, digest)
		}
	}()
	adminCLI, err := p.ExecPool.AdminClientFor(p.ExecutorID)
	if err != nil {
		return LaunchResult{}, fmt.Errorf("no admin client for executor %s: %w", p.ExecutorID, err)
	}

	var abort func()
	if p.ManagedRelaunch || p.BeforeLaunch != nil {
		abort = sync.OnceFunc(func() {
			p.Pool.abortLaunch(p.ChildID, ticket, digest)
			cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 8*time.Second)
			defer cancel()
			res, err := adminCLI.ReapLaunch(cleanup, connect.NewRequest(&adminpb.ReapLaunchRequest{ChildId: p.ChildID, LaunchDigest: digest[:]}))
			if err != nil || !res.Msg.GetReaped() {
				slog.Warn("daraja relaunch: executor did not confirm reap", "childId", p.ChildID, "executor", p.ExecutorID, "code", connect.CodeOf(err))
			}
		})
	}
	// Register BEFORE issuing AdminService.Launch, not after: the reverse
	// dial races the RPC response's own return to this goroutine (the
	// executor starts the daraja process and answers the RPC independently
	// of when daraja actually dials back), so a callback registered after
	// the call returns can lose that race on a fast local loop and wait out
	// the full timeout despite the daraja having connected within
	// milliseconds. See TestLaunchReturnsPidPgidOnceTheReverseDialArrives,
	// which reproduced this the first time it was written with the fake
	// executor firing OnConnect from inside its own Launch stub.
	//
	// Unsubscribed unconditionally on return (defer, below every branch this
	// call can exit through): this registration is one-shot for exactly this
	// ChildID, and every claude spawn creates one, so leaving it registered
	// after Launch returns would grow Pool.onConnect by one per spawn forever
	// and cost every SUBSEQUENT daraja connect one dead call per prior spawn.
	connected := make(chan struct{}, 1)
	unsubscribe := p.Pool.OnConnect(func(cid string) {
		if cid == p.ChildID && p.Pool.hasLaunch(cid, digest) {
			select {
			case connected <- struct{}{}:
			default:
			}
		}
	})
	defer unsubscribe()

	launchReq := &adminpb.LaunchRequest{
		ChildId:  p.ChildID,
		LaunchId: p.LaunchID,
		Cwd:      p.Cwd,
		Spec:     p.Spec,
		DialAddr: p.DialAddr,
		Ticket:   ticket,
	}
	if err := ctx.Err(); err != nil {
		return LaunchResult{}, err
	}
	if p.BeforeLaunch != nil {
		if err := p.BeforeLaunch(ctx, digest); err != nil {
			return LaunchResult{}, err
		}
	}
	invoked = true
	launchResp, err := adminCLI.Launch(ctx, connect.NewRequest(launchReq))
	if connect.CodeOf(err) == connect.CodeAlreadyExists && !p.RequireTerminalPredecessor {
		// The executor still tracks a daraja for this child. If it is
		// connected to us, the child is genuinely running: refuse. Otherwise
		// it is an orphan from a lost link (its reconnect loop outlived the
		// daemon's record of it) and nothing will ever adopt it, so reap it
		// and launch once more.
		if _, lostErr := p.Pool.ClientFor(p.ChildID); lostErr == nil {
			return LaunchResult{}, fmt.Errorf("AdminService.Launch on executor %s: %w", p.ExecutorID, err)
		}
		slog.Warn("daraja launch: reaping a stale host for this child before relaunching",
			"childID", p.ChildID, "executor", p.ExecutorID)
		if _, rerr := adminCLI.Reap(ctx, connect.NewRequest(&adminpb.ReapRequest{ChildId: p.ChildID})); rerr != nil {
			return LaunchResult{}, fmt.Errorf("reap stale host on executor %s: %w (launch refused: %w)", p.ExecutorID, rerr, err)
		}
		launchResp, err = adminCLI.Launch(ctx, connect.NewRequest(launchReq))
	}
	if err != nil {
		if abort != nil {
			switch connect.CodeOf(err) {
			case connect.CodeCanceled, connect.CodeDeadlineExceeded, connect.CodeUnavailable, connect.CodeUnknown, connect.CodeInternal:
				abort()
			}
		}
		return LaunchResult{}, fmt.Errorf("AdminService.Launch on executor %s: %w", p.ExecutorID, err)
	}

	timeout := p.Timeout
	if timeout <= 0 {
		timeout = defaultLaunchTimeout
	}

	// The wait arms: the daraja's reverse dial, the overall timeout (one timer
	// created here, so it is measured from the start of the wait and is never
	// reset by the Status polling below), the caller's context, and a 1s poll
	// of the executor's AdminService.Status — a daraja that died before
	// connecting ends the wait at once with the daraja's own stderr instead of
	// burning the full timeout on a machine that will never dial back.
	timeoutC := time.After(timeout)
	ticker := time.NewTicker(statusPollInterval)
	defer ticker.Stop()

	// A Status RPC error is reported once, not once per tick: an executor that
	// predates the RPC (Unimplemented) or one that just died mid-wait must not
	// spray a warning every second for the rest of the wait.
	statusErrLogged := false

	// lastStatus is the most recent answer from the executor, carried into the
	// timeout error. Without it a timeout says only "did not connect", which is
	// the same sentence for three different faults: the daraja never started,
	// it started and died without the poller seeing it, or it is running and
	// simply never dialled back (a relay/network fault on the executor). The
	// operator cannot tell them apart from the message alone.
	var lastStatus *adminpb.StatusResponse

	for {
		select {
		case <-connected:
			// A short-lived fresh host (e.g. a script) may already have
			// disconnected; its matching install is enough to consume replay.
			if p.ManagedRelaunch && !p.Pool.hasLaunch(p.ChildID, digest) {
				continue
			}
			launched = true
			return LaunchResult{
				childID:  p.ChildID,
				launchID: p.LaunchID,
				digest:   digest,
				Pid:      int32(launchResp.Msg.GetPid()),
				Pgid:     int32(launchResp.Msg.GetPgid()),
				Abort:    abort,
			}, nil
		case <-timeoutC:
			if abort != nil {
				abort()
			}
			return LaunchResult{}, fmt.Errorf("daraja for child %s did not connect within %s%s",
				p.ChildID, timeout, describeStatus(lastStatus))
		case <-ctx.Done():
			if abort != nil {
				abort()
			}
			return LaunchResult{}, ctx.Err()
		case <-ticker.C:
			sctx, cancel := context.WithTimeout(ctx, statusCallTimeout)
			status, err := adminCLI.Status(sctx, connect.NewRequest(&adminpb.StatusRequest{ChildId: p.ChildID}))
			cancel()
			if err != nil {
				// Old executors answer Unimplemented; a just-died executor answers
				// nothing at all. Both mean "keep waiting" — the connect signal and
				// the timeout remain the authorities.
				if !statusErrLogged {
					statusErrLogged = true
					slog.Warn("daraja launch: Status poll failed; waiting on the connect signal",
						"childID", p.ChildID, "executor", p.ExecutorID, "error", err)
				}
				continue
			}
			lastStatus = status.Msg
			if st := status.Msg; st.GetKnown() && !st.GetRunning() {
				if abort != nil {
					abort()
				}
				return LaunchResult{}, fmt.Errorf("daraja for child %s exited (code %d) before connecting: %s",
					p.ChildID, st.GetExitCode(), st.GetStderrTail())
			}
			// Known and still running: keep waiting for the dial.
		}
	}
}

// describeStatus renders what the last Status poll saw, as a parenthetical for
// the timeout error. Empty when there was no usable answer (an executor that
// predates the RPC, or one that stopped answering), so the message stays as it
// was rather than asserting something it does not know.
func describeStatus(st *adminpb.StatusResponse) string {
	switch {
	case st == nil:
		return ""
	case st.GetKnown() && st.GetRunning():
		return " (the daraja process is running but never dialled back: check the executor's relay connection to this daemon)"
	case st.GetKnown():
		return fmt.Sprintf(" (the daraja process exited (code %d): %s)", st.GetExitCode(), st.GetStderrTail())
	default:
		return " (the executor never reported a daraja for this child)"
	}
}
