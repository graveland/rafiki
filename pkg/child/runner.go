package child

import (
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"slices"
	"strings"
	"syscall"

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
	cmd *exec.Cmd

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
	return stdin, stdout, stderr, nil
}

func (p *processRunner) Wait() (int, string) {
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
	target := -p.cmd.Process.Pid
	if p.inheritGroup {
		target = p.cmd.Process.Pid
	}
	if err := syscall.Kill(target, sig); err != nil && !errors.Is(err, syscall.ESRCH) {
		return err
	}
	return nil
}
