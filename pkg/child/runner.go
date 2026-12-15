package child

import (
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	"golang.org/x/sys/unix"

	"go.graveland.dev/rafiki/pkg/paths"
)

// Runner abstracts a child's execution context: how it starts, how its three
// streams are obtained, how it is waited on, and how it is signalled. The
// supervise and readStdout loops are written against the streams alone, so they
// are identical for a subprocess and for an in-process engine.
//
// Runner is exported and injected via SpawnSpec rather than selected inside this
// package: internal/fundi already imports internal/child, so an in-process
// implementation cannot live here without an import cycle.
type Runner interface {
	// Start begins execution and returns the child's three streams. stdin is
	// written by the supervise loop, stdout is read by readStdout, and stderr is
	// drained into the child's error buffer. An implementation with no separate
	// diagnostic stream must return a reader at EOF, never nil.
	Start() (stdin io.WriteCloser, stdout io.ReadCloser, stderr io.ReadCloser, err error)

	// Wait blocks until execution has finished and reports the outcome.
	// exitCode is -1 when it could not be determined; signal is empty when the
	// runner was not signalled.
	Wait() (exitCode int, signal string)

	// PID reports the OS process id, or 0 when there is no process.
	PID() int

	// Terminate requests a graceful stop.
	Terminate() error

	// Kill forces an immediate stop.
	Kill() error

	// Interrupt asks the runner to abort its current turn without stopping.
	Interrupt() error
}

// processRunner runs a child as a subprocess: the behaviour Child had before
// the Runner seam existed.
type processRunner struct {
	cmd   *exec.Cmd
	owned *OwnedProcessReaper

	// inheritGroup mirrors spec.InheritProcessGroup: the child did NOT get its
	// own process group, so signalGroup must target the pid rather than -pid.
	// Set once at construction and never written again.
	inheritGroup bool
}

// newProcessRunner builds a subprocess runner for spec. By default the child
// gets its own process group so subprocesses it spawns can be signalled as a
// group during shutdown — otherwise an orphan keeps a pipe write end open and
// blocks our readers. spec.InheritProcessGroup opts out, leaving the child in
// the parent's group (see SpawnSpec for when that is wanted).
func newProcessRunner(spec SpawnSpec) (*processRunner, error) {
	if spec.PiBinary == "" {
		return nil, errors.New("pi binary path required")
	}
	argv := append([]string{}, spec.Argv...)
	argv = append(argv, spec.ExtraArgs...)

	cmd := exec.Command(spec.PiBinary, argv...)
	cmd.Dir = spec.Cwd
	if !spec.InheritProcessGroup {
		cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	}
	// These subprocesses do not own the daemon database. An explicit empty
	// environment must remain empty after stripping credentials.
	cmd.Env = []string{}
	if !spec.EnvOverride || len(spec.Env) == 0 {
		cmd.Env = os.Environ()
	}
	cmd.Env = append(cmd.Env, spec.Env...)
	cmd.Env = slices.DeleteFunc(cmd.Env, func(entry string) bool {
		key, _, _ := strings.Cut(entry, "=")
		return paths.IsDaemonDBEnvKey(key)
	})
	return &processRunner{cmd: cmd, inheritGroup: spec.InheritProcessGroup}, nil
}

// NewProcessRunner exposes the subprocess runner to other packages.
//
// It exists so pkg/daraja can host a process with the SAME semantics a
// daemon-side child gets — process-group signalling and an os.Process.Wait that
// does not block on inherited pipes — rather than growing a second, subtly
// different implementation of both.
func NewProcessRunner(spec SpawnSpec) (Runner, error) { return newProcessRunner(spec) }

func (p *processRunner) Start() (io.WriteCloser, io.ReadCloser, io.ReadCloser, error) {
	if p.inheritGroup && !ownedProcessSupported {
		return nil, nil, nil, errors.New("owned process reaping unsupported")
	}
	stdin, err := p.cmd.StdinPipe()
	if err != nil {
		return nil, nil, nil, err
	}
	stdout, err := p.cmd.StdoutPipe()
	if err != nil {
		return nil, nil, nil, err
	}
	stderr, err := p.cmd.StderrPipe()
	if err != nil {
		return nil, nil, nil, err
	}
	if err := p.cmd.Start(); err != nil {
		return nil, nil, nil, fmt.Errorf("start: %w", err)
	}
	if p.inheritGroup {
		p.owned = NewOwnedProcessReaper(p.cmd.Process, false)
	}
	return stdin, stdout, stderr, nil
}

func (p *processRunner) Wait() (int, string) {
	if p.owned != nil {
		ws, err := p.owned.Wait()
		if err != nil {
			return -1, ""
		}
		if ws.Signaled() {
			return 0, ws.Signal().String()
		}
		return ws.ExitStatus(), ""
	}
	state, err := p.cmd.Process.Wait()
	if err != nil {
		return -1, ""
	}
	// -1 is reserved for the err != nil case above (Wait() itself failed, so
	// the outcome is genuinely indeterminate). A process that exited via
	// signal has state.ExitCode() == -1 too, but that is a determinate
	// outcome — the pre-seam code left ExitCode at its zero value (0) for a
	// signalled process, recording the signal separately in Signal. Preserve
	// that exact contract: 0 here means "terminated by signal, see Signal",
	// not "unknown." This is API-visible (Session.ExitCode, ChildSummary.ExitCode
	// on the wire), so do not "fix" this to -1 without a deliberate, separate
	// decision to change that contract.
	code := 0
	if state.ExitCode() >= 0 {
		code = state.ExitCode()
	}
	sig := ""
	if ws, ok := state.Sys().(syscall.WaitStatus); ok && ws.Signaled() {
		sig = ws.Signal().String()
	}
	return code, sig
}

func (p *processRunner) PID() int {
	if p.owned != nil {
		return p.owned.pid
	}
	if p.cmd.Process == nil {
		return 0
	}
	return p.cmd.Process.Pid
}

func (p *processRunner) Terminate() error { return p.signalGroup(syscall.SIGTERM) }
func (p *processRunner) Kill() error      { return p.signalGroup(syscall.SIGKILL) }
func (p *processRunner) Interrupt() error { return p.signalGroup(syscall.SIGINT) }

// signalGroup signals the whole process group (negative PID) so subprocesses the
// child spawned are signalled too. A process that exited between the caller's
// liveness check and here yields ESRCH — that is the no-op the caller asked
// for, not an error.
//
// A child that INHERITED its parent's group is the exception: no group's id is
// its pid, so -pid is always ESRCH and the signal would silently stop nothing —
// daraja's stopLocked would block forever on the exit it was waiting for. The
// group the child actually belongs to is daraja's own, and signalling that
// would kill daraja too, so the pid itself is the only target that reaches the
// child without suiciding the host. The executor's Reap remains the
// group-level backstop for the child's subprocesses.
func (p *processRunner) signalGroup(sig syscall.Signal) error {
	if p.cmd.Process == nil {
		return fmt.Errorf("signal: no process handle")
	}
	if p.owned != nil {
		return p.owned.Signal(sig)
	}
	target := -p.cmd.Process.Pid
	if err := syscall.Kill(target, sig); err != nil && !errors.Is(err, syscall.ESRCH) {
		return err
	}
	return nil
}

// OwnedProcessReaper is the sole waiter for one freshly started process. Do
// not call Cmd.Wait, Process.Wait, Release, or signal it independently. Never
// construct this from a recovered PID. The caller may defer Wait until its
// identity publication attempt finishes. Release closes the unused Go handle
// once without a second wait.
type OwnedProcessReaper struct {
	mu       sync.Mutex // owns both actual wait4 and signal admission/syscall
	once     sync.Once
	process  *os.Process
	pid      int
	group    bool
	groupErr error
	terminal bool
	status   syscall.WaitStatus
	err      error
	send     func(*os.Process, int, bool, syscall.Signal) error
}

// NewOwnedProcessReaper takes exclusive ownership of a Started child. Request
// groupLeader only for a process started with Setpgid (PGID equal to PID).
// A failed group check disables signalling, not reaping.
func NewOwnedProcessReaper(process *os.Process, groupLeader bool) *OwnedProcessReaper {
	r := &OwnedProcessReaper{process: process, group: groupLeader, send: signalOwnedProcess}
	if process == nil || process.Pid <= 1 || !ownedProcessSupported {
		r.terminal, r.err = true, errors.New("owned process unavailable")
		return r
	}
	r.pid = process.Pid
	if groupLeader {
		pgid, err := unix.Getpgid(r.pid)
		if err != nil || pgid != r.pid {
			r.groupErr = fmt.Errorf("cannot verify owned process group (pgid %d): %v", pgid, err)
		}
	}
	return r
}

// Wait caches the actual reap outcome for every caller.
func (r *OwnedProcessReaper) Wait() (syscall.WaitStatus, error) {
	r.once.Do(func() {
		for !r.poll() {
			time.Sleep(25 * time.Millisecond)
		}
	})
	return r.status, r.err
}

func (r *OwnedProcessReaper) poll() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.terminal {
		return true
	}
	var status unix.WaitStatus
	pid, err := unix.Wait4(r.pid, &status, unix.WNOHANG, nil)
	if err == syscall.EINTR || (err == nil && pid == 0) {
		return false
	}
	r.terminal = true
	if err == nil && (pid != r.pid || (!status.Exited() && !status.Signaled())) {
		err = errors.New("unexpected owned process wait result")
	}
	r.status, r.err = syscall.WaitStatus(status), err
	_ = r.process.Release()
	return true
}

// Signal admits a syscall only before the sole waiter has reaped or lost
// ownership. An exited but unreaped leader still pins its PID/PGID.
func (r *OwnedProcessReaper) Signal(sig syscall.Signal) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.terminal {
		if r.err != nil {
			return r.err
		}
		return os.ErrProcessDone
	}
	if r.groupErr != nil {
		return r.groupErr
	}
	return r.send(r.process, r.pid, r.group, sig)
}
