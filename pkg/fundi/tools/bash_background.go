package tools

import (
	"context"
	"fmt"
	"strings"
	"time"
)

// Backgrounder starts bash commands that may outlive their tool call. The
// executor provides one; the in-process executor does not, and its bash
// keeps kill-at-timeout.
type Backgrounder interface {
	// Start runs argv in dir under env as a provisional job: running, its
	// output recorded, but not yet visible as a job. The command is killed if
	// it is still running after timeout, whether or not it has been promoted
	// by then.
	Start(argv, env []string, dir, command string, owner string, timeout time.Duration) (Provisional, error)
}

// Provisional is a running command that is not yet a job.
type Provisional interface {
	// Done is closed when the process has exited.
	Done() <-chan struct{}
	// Result is valid after Done: merged output, the first 4 KiB of stderr,
	// and the error exec.Cmd.Wait reported (nil on exit 0).
	Result() (combined, stderrHead string, err error)
	// Snapshot is the merged output so far and when it was last written
	// (zero if nothing has been).
	Snapshot() (combined string, lastOutput time.Time)
	// Promote makes it a visible job and returns its handle. Promoting an
	// already-exited provisional still yields a visible, already-finished
	// job AND still delivers its exit event, so the caller is never left
	// telling the model to expect a message that never arrives.
	Promote() string
	// Discard kills it if still running and removes every trace.
	Discard()
	// TimedOut reports that the backgrounder killed it at its timeout. Valid
	// after Done.
	TimedOut() bool
}

type autoBackgroundKey struct{}
type ownerKey struct{}
type promoteAfterKey struct{}

// WithPromoteAfter overrides the promotion delay for an auto-background call.
// A non-positive value keeps the configured delay.
func WithPromoteAfter(ctx context.Context, delay time.Duration) context.Context {
	return context.WithValue(ctx, promoteAfterKey{}, delay)
}

// WithAutoBackground marks ctx's bash call as eligible for auto-background,
// on behalf of owner.
func WithAutoBackground(ctx context.Context, owner string) context.Context {
	ctx = context.WithValue(ctx, autoBackgroundKey{}, true)
	return context.WithValue(ctx, ownerKey{}, owner)
}

func autoBackground(ctx context.Context) (owner string, ok bool) {
	flag, _ := ctx.Value(autoBackgroundKey{}).(bool)
	if !flag {
		return "", false
	}
	owner, _ = ctx.Value(ownerKey{}).(string)
	return owner, true
}

// autoRun is the outcome of one auto-background-eligible execution: either the
// command finished within its timeout (out/stderr/err exactly as runSubprocess
// would report), or it was promoted to a visible background job.
type autoRun struct {
	out      string
	stderr   string
	err      error
	promoted bool
	// timedOut: the command was killed at its timeout.
	timedOut bool
	snap     string
	last     time.Time
	handle   string
}

// runAuto runs argv (the same argv run would exec: an rtk rewrite, or
// `bash -c <command>`) as a provisional job under env (this call's
// environment, see bashTool.envFor) and cwd, then waits for it to exit or for
// promoteAfter to elapse. A clean finish is returned so the caller can run it
// through the ordinary exit-code and clip handling; a command still running at
// promoteAfter becomes a visible job and its handle is returned. timeout is the
// kill deadline, owned by the backgrounder so it holds after promotion; a
// timeout at or below promoteAfter never promotes, because the command is dead
// before the timer would fire. ctx here is the CALLER's context, not a timed
// one: the timer owns the promote deadline, so a done ctx means genuine
// cancellation.
func (bt *bashTool) runAuto(ctx context.Context, timeout, promoteAfter time.Duration, argv []string, command, owner string, env []string) autoRun {
	if err := ctx.Err(); err != nil {
		return autoRun{err: err}
	}
	p, err := bt.bg.Start(argv, env, bt.cwd, command, owner, timeout)
	if err != nil {
		return autoRun{err: err}
	}
	finish := func() autoRun {
		combined, stderrHead, runErr := p.Result()
		timedOut := p.TimedOut()
		p.Discard()
		return autoRun{out: combined, stderr: stderrHead, err: runErr, timedOut: timedOut}
	}
	if timeout <= promoteAfter {
		select {
		case <-p.Done():
			return finish()
		case <-ctx.Done():
			p.Discard()
			return autoRun{err: ctx.Err()}
		}
	}
	timer := time.NewTimer(promoteAfter)
	defer timer.Stop()
	select {
	case <-p.Done():
		return finish()
	case <-timer.C:
		// Done and timer.C can both be ready (the process exited at the
		// instant of the threshold); Go's select picks at random. One
		// non-blocking check — an event test, not a poll — prefers the
		// finished result. It narrows, but cannot close, the window, which
		// is why Promote must tolerate an already-exited job.
		select {
		case <-p.Done():
			return finish()
		default:
		}
		snap, last := p.Snapshot()
		if err := ctx.Err(); err != nil {
			p.Discard()
			return autoRun{err: err}
		}
		handle := p.Promote()
		return autoRun{promoted: true, snap: snap, last: last, handle: handle}
	case <-ctx.Done():
		p.Discard()
		return autoRun{err: ctx.Err()}
	}
}

// backgroundHandoff renders the result the model sees when a bash call was
// moved to the background: what it printed so far, how fresh that is, and how
// to read more or stop it. rtkApplied adds the note that a rewritten command's
// output only appears once it exits.
func (bt *bashTool) backgroundHandoff(r autoRun, waited, timeout time.Duration, rtkApplied bool) string {
	var b strings.Builder
	fmt.Fprintf(&b, "[still running after %s; moved to the background as job %s; killed if still running after %s]\n", waited, r.handle, timeout)
	b.WriteString(bt.p.Clip(r.snap, "bash-"+r.handle))
	b.WriteString("\n")
	if r.last.IsZero() {
		fmt.Fprintf(&b, "[no output for %s]\n", waited)
	} else {
		fmt.Fprintf(&b, "[last output %s ago]\n", time.Since(r.last).Round(time.Second))
	}
	if rtkApplied {
		b.WriteString("(output is compacted by rtk and appears when it exits)\n")
	}
	fmt.Fprintf(&b, "You will get a message when it exits, so end your turn or do other work instead of polling. Read more with bash_output {\"handle\":\"%s\"}; stop it with bash_kill.\n", r.handle)
	return b.String()
}
