// SPDX-License-Identifier: Apache-2.0

package darajapool

import (
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"go.graveland.dev/rafiki/pkg/child"
	"go.graveland.dev/rafiki/pkg/darajapb"
)

// ErrInterruptNotSupported is returned by Runner.Interrupt. A daraja-hosted
// claude's turn cannot yet be aborted without corrupting the claude
// translator's per-conversation state (the ProcessRestarted boundary marker
// this needs is not consumed anywhere yet — see the 1c plan's "Why this is
// scoped the way it is"). handleClaudeAbort already surfaces a Runner error
// as a clean RPC failure, so this refuses cleanly rather than silently
// restarting into a bad state.
var ErrInterruptNotSupported = errors.New("darajapool: interrupting a daraja-hosted claude child is not yet supported")

// watchRetryBackoff bounds how often Runner re-attempts Watch after a
// disconnect. Short enough that a fast reconnect (the common case) resumes
// output almost immediately; long enough that a genuinely gone daraja does
// not spin the daemon.
const watchRetryBackoff = 500 * time.Millisecond

// darajaLostGrace is how long a Runner waits for a lost daraja to reconnect
// before declaring the child gone. It covers reconnects to the same daemon;
// restarting the daemon invalidates the in-memory credential. Without the
// bound an unreachable generation could leave the wrapper idle forever.
const darajaLostGrace = 2 * time.Minute

// darajaShutdownTimeout bounds Terminate/Kill's own Shutdown RPC call — it
// must not hang the caller (e.g. Controller.Kill) indefinitely if the daraja
// connection is wedged rather than cleanly gone.
const darajaShutdownTimeout = 10 * time.Second

type exitInfo struct {
	code   int
	signal string
}

// Runner is a child.Runner backed by a live daraja connection in Pool. It
// never forks or launches anything itself — by the time NewRunner is called,
// Launch (this package) has already put a daraja+claude on some executor and
// the reverse dial has landed in Pool, keyed by childID.
//
// A daraja connection loss must NOT look like the child process exiting:
// WireDaraja already marks the child rafiki/daraja-state=unreachable on
// Pool.OnDisconnect, generic over any childID. child.Runner's contract
// assumes stdout EOF and Wait() returning both mean the process ended, so
// this Runner's stdout pump does not close the pipe or report exit on a mere
// disconnect — it retries Watch in a loop until either a fresh connection's
// events resume (the pool's own reconnect machinery re-establishes the relay
// holder transparently) or Terminate/Kill tells it to give up for good.
type Runner struct {
	pool          *Pool
	childID       string
	launchID      string
	shutdownOnce  sync.Once
	shutdownErr   error
	terminalProof atomic.Bool
	digest        [sha256.Size]byte

	pr *io.PipeReader
	pw *io.PipeWriter

	// sr/sw are the stderr side, which every hosted kind relays: a script's
	// settle carries its tail, and a claude child's is the whole diagnosis of a
	// launch that died (claudeLaunchFailure, cmd/rafikid/claude_delivery.go).
	// Same pipe discipline as stdout: a synchronous io.Pipe the consumer must
	// drain on its own goroutine (pkg/child's readStderr does), open across a
	// reconnect so buffered bytes are never reported as an exit, and closed
	// only with the runner itself.
	sr *io.PipeReader
	sw *io.PipeWriter

	doneOnce sync.Once
	done     chan struct{} // closed by Terminate/Kill: tells the pump to stop retrying

	exitCh chan exitInfo

	// lostGrace is darajaLostGrace; a field so a test can shorten it without
	// racing other runners' pumps.
	lostGrace time.Duration

	waitOnce sync.Once
	waitInfo exitInfo

	// resetPending is set when a RelayResponse_Restarted event arrives (either
	// from daraja's own crash-respawn, or — once Controller.handleClaudeAbort
	// calls Pool.Restart directly for an interrupt — a deliberate one) and
	// cleared by TakeResetPending. child.Child polls it from the SAME
	// goroutine that owns the claude translator's state (readStdout), so the
	// reset itself never needs its own lock: it is ordered by the pipe, not by
	// a mutex. See TakeResetPending's doc comment.
	resetPending atomic.Bool
}

// NewRunner binds to an already registered launch. Launch callers use the
// result instead, so a concurrent change of the current launch cannot retarget it.
func NewRunner(pool *Pool, childID string) (*Runner, error) {
	pool.reg.mu.Lock()
	digest, ok := pool.reg.generations[childID]
	pool.reg.mu.Unlock()
	if !ok || digest == ([sha256.Size]byte{}) {
		return nil, ErrDarajaLost
	}
	return newRunner(pool, childID, digest), nil
}

func newRunner(pool *Pool, childID string, digest [sha256.Size]byte) *Runner {
	pr, pw := io.Pipe()
	sr, sw := io.Pipe()
	return &Runner{
		pool:      pool,
		childID:   childID,
		digest:    digest,
		pr:        pr,
		pw:        pw,
		sr:        sr,
		sw:        sw,
		done:      make(chan struct{}),
		exitCh:    make(chan exitInfo, 1),
		lostGrace: darajaLostGrace,
	}
}

// darajaStdin adapts Pool.Send to io.WriteCloser.
//
// Close does NOT merely close the relay stream's write side (there is no
// per-write handle to close — Send reuses the one shared stream for the
// child's whole life, see Send's own doc comment). child.Child.Shutdown
// closes stdin FIRST, before its escalation timer, on the assumption that a
// local subprocess often exits on its own once it sees stdin EOF, and only
// escalates to Terminate() after waiting out the full shutdownTimeout (which
// defaults to 180s — see Controller.Kill) if that assumption doesn't pan out.
// A no-op Close here would never reach the hosted process: the EOF a
// daraja-hosted claude answers is its own stdin at the far end, and only the
// host's Shutdown closes that (then waits eofGrace for the exit before
// signalling — pkg/daraja's stopLocked). So every kill silently sat idle for
// the full graceful window before Terminate ever ran. Close instead triggers
// the real shutdown sequence immediately — the same one Terminate itself
// uses. Later Terminate/Kill callers join it and receive the same result;
// a failed first RPC is never converted to success after the link is retired.
type darajaStdin struct {
	runner *Runner
}

func (s *darajaStdin) Write(p []byte) (int, error) {
	if err := s.runner.pool.sendForLaunch(s.runner.childID, &s.runner.digest, p); err != nil {
		return 0, err
	}
	return len(p), nil
}

func (s *darajaStdin) Close() error { return s.runner.Terminate() }

// StopsOnClose declares what Close's doc comment already says: closing this
// writer IS the stop request, not a passive EOF. pkg/child's Shutdown ladder
// consults it to attribute the exit it observes during the stdin-close wait
// to the shutdown itself (ShutdownResult.ByShutdown) rather than to the child
// dying of something else while the ladder waited — which is what makes a
// coordinator's agent_kill of a daraja-hosted claude child recognizable as
// the daemon's own kill instead of a foreign crash.
func (s *darajaStdin) StopsOnClose() bool { return true }

func (r *Runner) Start() (io.WriteCloser, io.ReadCloser, io.ReadCloser, error) {
	if r.digest == ([sha256.Size]byte{}) {
		return nil, nil, nil, ErrDarajaLost
	}
	go r.pump()
	return &darajaStdin{runner: r}, r.pr, r.sr, nil
}

// pump feeds r.pw from the child's relay events for as long as r.done is
// open, transparently re-subscribing across a disconnect/reconnect. It is
// the only writer to r.pw, r.sw and the only sender to r.exitCh.
func (r *Runner) pump() {
	defer r.pw.Close()
	defer r.sw.Close()
	var lostSince time.Time
	for {
		select {
		case <-r.done:
			return
		default:
		}

		events, unsub, err := r.pool.watchLaunch(r.childID, &r.digest)
		if err != nil {
			// No connection right now (e.g. mid-reconnect). WireDaraja's
			// OnDisconnect callback already marked the child unreachable;
			// keep trying until darajaLostGrace runs out, then report the
			// child gone so it settles instead of idling with no process.
			if lostSince.IsZero() {
				lostSince = time.Now()
			} else if time.Since(lostSince) >= r.lostGrace {
				slog.Warn("daraja: connection lost and not restored; reporting the child exited",
					"childId", r.childID, "grace", r.lostGrace)
				r.pool.fireLost(r.childID)
				r.reportExit(-1, "")
				return
			}
			select {
			case <-time.After(watchRetryBackoff):
				continue
			case <-r.done:
				return
			}
		}

		lostSince = time.Time{}
		stop := r.drain(events)
		unsub()
		if stop {
			return
		}
		// events closed (holder torn down — disconnect). Loop and re-Watch.
	}
}

// drain consumes events until the channel closes or a terminal event
// arrives. Returns true when the child has genuinely exited (or Terminate/
// Kill fired) — the pump should stop for good; false when it should re-Watch
// (disconnect, not exit).
func (r *Runner) drain(events <-chan *fanEvent) bool {
	for {
		select {
		case ev, ok := <-events:
			if !ok {
				return false // holder torn down: disconnect, not exit
			}
			if ev.Err() != nil {
				return false // stream error: treat the same as disconnect
			}
			switch e := ev.Response().GetEvent().(type) {
			case *darajapb.RelayResponse_Stdout:
				if _, err := r.pw.Write(e.Stdout); err != nil {
					return true // reader gone: Terminate/Kill closed things down
				}
			case *darajapb.RelayResponse_Stderr:
				if _, err := r.sw.Write(e.Stderr); err != nil {
					return true // reader gone: Terminate/Kill closed things down
				}
			case *darajapb.RelayResponse_Exited:
				r.reportExit(int(e.Exited.ExitCode), e.Exited.Signal)
				return true
			case *darajapb.RelayResponse_Restarted:
				// Mark a reset due. child.Child's readStdout polls
				// TakeResetPending once per frame and resets the claude
				// translator's state before handing the NEXT frame to it —
				// see TakeResetPending's doc comment for why that ordering
				// needs no lock. Reached both by a deliberate interrupt
				// (Controller.handleClaudeAbort calling Pool.Restart) and by
				// daraja's own spontaneous crash-respawn.
				r.resetPending.Store(true)
				slog.Warn("daraja: child process was replaced",
					"childId", r.childID, "newPid", e.Restarted.Pid)
			}
		case <-r.done:
			return true
		}
	}
}

func (r *Runner) reportExit(code int, signal string) {
	r.pool.retire(r.childID, r.digest)
	select {
	case r.exitCh <- exitInfo{code: code, signal: signal}:
	default:
		// Already reported (e.g. shutdown() raced an Exited event). First
		// one wins; Wait()'s sync.Once only ever reads the first.
	}
}

// Wait blocks until the child has genuinely exited (never on a mere
// disconnect) and reports the outcome. Called exactly once per Runner by
// pkg/child's supervise loop; sync.Once makes a second call return the same
// cached value rather than blocking forever on an already-drained channel.
func (r *Runner) Wait() (exitCode int, signal string) {
	r.waitOnce.Do(func() {
		r.waitInfo = <-r.exitCh
	})
	return r.waitInfo.code, r.waitInfo.signal
}

// PID reports 0: there is no OS process on this machine to name. The
// meaningful identifier — the daraja process group's pid, from the Launch
// result — is recorded as the rafiki/daraja-pgid label instead (see the 1c
// plan's Task 7).
func (r *Runner) PID() int { return 0 }

func (r *Runner) Terminate() error { return r.shutdown(child.TermGrace) }
func (r *Runner) Kill() error      { return r.shutdown(0) }

func (r *Runner) shutdown(grace time.Duration) error {
	r.shutdownOnce.Do(func() {
		r.doneOnce.Do(func() { close(r.done) })
		r.pool.retire(r.childID, r.digest)
		ctx, cancel := context.WithTimeout(context.Background(), darajaShutdownTimeout)
		defer cancel()
		resp, err := r.pool.shutdownRunner(ctx, r.childID, r.digest, grace)
		r.shutdownErr = err
		if err != nil {
			r.reportExit(-1, "")
			return
		}
		if r.launchID != "" && resp.GetLaunchId() == r.launchID && resp.GetReaped() && resp.GetExitCode() != -1 {
			r.terminalProof.Store(true)
		}
		r.reportExit(int(resp.GetExitCode()), resp.GetSignal())
	})
	return r.shutdownErr
}

// LaunchID identifies the managed launch owned by this runner.
func (r *Runner) LaunchID() string { return r.launchID }

// TerminalLaunchID returns only the exact launch proved by our Shutdown ACK.
// On a lost ACK the caller may separately query the executor by the same key.
func (r *Runner) TerminalLaunchID() string {
	if r.terminalProof.Load() {
		return r.launchID
	}
	return ""
}

func (r *Runner) Interrupt() error { return ErrInterruptNotSupported }

// TakeResetPending reports whether the child process was replaced since the
// last call and clears the flag — an atomic test-and-clear, so exactly one
// caller observes true per restart. child.Child's readStdout calls this once
// per frame, on the same goroutine that owns the claude translator's state,
// so acting on a true result there needs no additional lock: the Restarted
// event is read from the SAME ordered event stream that stdout bytes come
// from (case order in the switch above), so by the time any post-restart
// stdout reaches the pipe this flag is already set.
func (r *Runner) TakeResetPending() bool { return r.resetPending.Swap(false) }

var _ child.Runner = (*Runner)(nil)
