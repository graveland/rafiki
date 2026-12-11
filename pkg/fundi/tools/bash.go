package tools

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"go.graveland.dev/rafiki/pkg/toolmeta"
)

const (
	// defaultBashTimeout and maxBashTimeout bound a bash call that cannot move
	// to the background (the call did not set AutoBackground, as from a daemon
	// that predates it, or no Backgrounder was wired): it blocks, so the
	// deadline is also how long the agent waits. A model never sees these.
	defaultBashTimeout = 120 * time.Second
	maxBashTimeout     = 600 * time.Second

	// defaultJobTimeout and maxJobTimeout bound a call that CAN move to the
	// background. There the deadline is a backstop for a stuck command, not a
	// wait: the call returns at BashPromoteAfter whatever the deadline is.
	defaultJobTimeout = time.Hour
	maxJobTimeout     = 24 * time.Hour

	// BashPromoteAfter is how long a bash call blocks before a still-running
	// command is moved to the background as a job. Fixed, not an argument: the
	// agent gains nothing from tuning it, and a long wait is the opposite of
	// waiting for the exit message. 60s keeps the commands that finish in a
	// minute (all but ~3% of calls) in the foreground, where they cost no
	// extra message round trip.
	BashPromoteAfter = 60 * time.Second

	bashWaitDelay = 5 * time.Second

	// MaxBashTimeout bounds how long ONE bash call blocks: a call that cannot
	// move to the background is killed at it, and one that can is moved to the
	// background at BashPromoteAfter, well inside it. Exported because a caller
	// that imposes its OWN deadline on an executor RPC must keep that deadline
	// ABOVE this, or it pre-empts the call's own handling of its deadline. See
	// pkg/execpool's executorCallTimeout.
	MaxBashTimeout = maxBashTimeout

	bashDescription = "Run a shell command via `bash -c` in the working directory. " +
		"stdout and stderr are merged into one result. A non-zero exit code is " +
		"reported as text in the result, not as a tool error. " +
		"Run long commands (builds, test suites, deploys) directly: one still " +
		"running after 60s is moved to the background as a job, and you get its " +
		"output so far, a handle, and a message when it exits. Then end your turn " +
		"or do other work and read the message when it arrives. Waiting is " +
		"event-driven: never sleep, loop on bash_output, or schedule a wakeup to " +
		"wait for a command, because the exit message is immediate and any " +
		"polling is strictly slower. " +
		"timeout is a kill deadline for the whole command, background time " +
		"included, in milliseconds: it defaults to 1 hour and is capped at 24 " +
		"hours. It is a backstop for a stuck command, not a wait. A command " +
		"killed at it exits 124 and its output ends with a note. " +
		"Large output is clipped (head and tail kept, middle elided) with the " +
		"full output spilled to a file whose path is named in the result. " +
		"Each call is a fresh shell that starts in your working directory (named " +
		"in your environment block): a cd does NOT persist to the next call — " +
		"chain it within one command (cd X && ...) or use absolute paths. " +
		"secrets names entries from secret_list; each sets its environment " +
		"variables for this call only."

	// bashTimeoutDescription is the timeout argument's description, shared by
	// both spellings of the tool so they cannot drift.
	bashTimeoutDescription = "Kill deadline in milliseconds for the whole command, " +
		"including any time it spends moved to the background. Not a wait: a " +
		"command still running after 60s moves to the background and you are " +
		"messaged when it exits. Defaults to 3600000 (1h), capped at 86400000 " +
		"(24h)."
)

func init() { DefaultBlueprint.Register(&BashBlueprint{}) }

type BashBlueprint struct{}

func (BashBlueprint) Name() string        { return "bash" }
func (BashBlueprint) Description() string { return bashDescription }
func (BashBlueprint) InputSchema() Schema {
	return Schema{
		Type: "object",
		Properties: []SchemaProperty{
			{Name: "command", Type: "string", Description: "Shell command to run via bash -c."},
			{Name: "timeout", Type: "number", Description: bashTimeoutDescription},
			secretsArgProperty(),
		},
		Required: []string{"command"},
	}
}
func (BashBlueprint) Execute(context.Context, ToolInput) (ToolResult, error) {
	panic("blueprint: call Materialize first")
}

func (BashBlueprint) Materialize(opts ToolOpts) (Tool, error) {
	// Claude-shaped mode serves Bash instead; see read.go's Materialize.
	if opts.ClaudeShapedWorkspace {
		return nil, nil
	}
	bt := &bashTool{
		BashBlueprint: BashBlueprint{},
		p:             opts.OutputPolicy,
		cwd:           opts.Cwd,
		rtkMode:       opts.RTK,
		bg:            opts.Backgrounder,
		promoteAfter:  opts.BashPromoteAfter,
		// NonInteractiveEnv snapshots os.Environ() when opts.Env is nil, so a
		// nil env is pinned here at Materialize time, not inherited live at
		// each call.
		env: NonInteractiveEnv(opts.Env),
		// The owner's scrub set, for the text this tool logs and for the notes
		// it appends to a failed command's output.
		scrub: opts.Scrub,
	}
	// Resolve the interpreter NOW, against the environment as it stands when
	// the registry is built. exec.Command resolves a bare name against the
	// PROCESS's PATH at every call, so a pinned child environment is not
	// enough to make spawning drift-proof: the lookup itself must be pinned
	// too. Unresolvable keeps the bare name, so Execute fails with the same
	// "executable file not found in $PATH" it always has instead of failing
	// the whole registry build.
	if p, err := exec.LookPath("bash"); err == nil {
		bt.bashPath = p
	}
	return bt, nil
}

type bashTool struct {
	BashBlueprint
	p       OutputPolicy
	cwd     string
	rtkMode RTKMode
	env     []string
	bg      Backgrounder
	// promoteAfter is how long a call blocks before moving to the background;
	// zero means BashPromoteAfter. Only tests set it.
	promoteAfter time.Duration
	bashPath     string
	fallback     atomic.Int64
	// scrub hides the owner's secret values in the command text and run error
	// this tool logs, and in the note it appends to the result. Nil is identity:
	// a process with no owner has nothing to hide.
	scrub func(string) string
}

// scrubText hides the owner's secret values in one string this tool logs or
// returns. A nil scrub is identity.
func (bt *bashTool) scrubText(s string) string {
	if bt.scrub == nil {
		return s
	}
	return bt.scrub(s)
}

func (bt *bashTool) Execute(ctx context.Context, input ToolInput) (ToolResult, error) {
	var in bashInput
	if err := input.Unmarshal(&in); err != nil {
		return ToolResult{}, fmt.Errorf("bash: invalid input: %w", err)
	}
	if in.Command == "" {
		return ToolResult{}, fmt.Errorf("bash: command is required")
	}

	// Auto-background is opt-in per CALL (WithAutoBackground, set by an
	// executor that can own a job) and per TOOL (a Backgrounder was wired).
	// Without both, this is byte-for-byte the old kill-at-timeout path.
	owner, bgEligible := autoBackground(ctx)
	useAuto := bt.bg != nil && bgEligible

	// The call's extra environment is resolved ONCE, here: a background job
	// keeps the environment it was started with, so the values a later call
	// carries cannot reach a command already running.
	env := bt.envFor(ctx)

	timeout := bashTimeout(in.Timeout, useAuto)

	cctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	// Try rtk rewrite first. When applied, exec the rtk argv directly
	// instead of wrapping in bash -c.
	rtkArgv, rtkApplied := rtkRewrite(bt.rtkMode, in.Command)
	var argv0 string
	var argvRest []string
	if rtkApplied {
		argv0, argvRest = rtkArgv[0], rtkArgv[1:]
	} else {
		argv0, argvRest = bt.interpreter(), []string{"-c", in.Command}
	}

	// runArgv executes one argv either as a provisional background job (the
	// auto path) or as a plain kill-at-timeout subprocess. A non-empty
	// handoff means the command was promoted to a visible job and the caller
	// must surface that text verbatim.
	promoteAfter := bt.promoteDelay(ctx)
	var promotedJob string
	var timedOut bool
	runArgv := func(rtk bool, name string, args []string) (out, stderrText, handoff string, runErr error) {
		if useAuto {
			argv := append([]string{name}, args...)
			// The CALLER's ctx, not cctx: the timer owns the promote
			// deadline, so a done ctx means genuine cancellation (a timed
			// context would race the timer at exactly timeout).
			r := bt.runAuto(ctx, timeout, promoteAfter, argv, in.Command, owner, env)
			if r.promoted {
				promotedJob = r.handle
				return "", "", bt.backgroundHandoff(r, promoteAfter, timeout, rtk), nil
			}
			if r.timedOut {
				timedOut = true
			}
			return r.out, r.stderr, "", r.err
		}
		out, stderrText, runErr = bt.run(cctx, env, name, args)
		return out, stderrText, "", runErr
	}

	out, stderrText, handoff, runErr := runArgv(rtkApplied, argv0, argvRest)
	if handoff != "" {
		return ToolResult{Text: handoff, PromotedJob: promotedJob}, nil
	}

	// rtk's rewrite-guard design note says a REFUSAL TO REWRITE costs
	// nothing — it always falls back to plain bash. But once a command has
	// actually been rewritten, a refusal by rtk itself is a different
	// failure mode: it surfaces to the model as an opaque command failure
	// for something plain bash would have run fine. Confirmed against the
	// installed rtk (0.43.0):
	//
	//	find . -name '*.go' -not -path './vendor/*'
	//
	// has every metacharacter single-quoted, so hasShellChaining correctly
	// leaves it alone, it rewrites to `rtk find …`, and rtk exits 1 with
	// stderr "rtk: rtk find does not support compound predicates or
	// actions (e.g. -not, -exec). Use `find` directly." — a command that
	// plain bash executes without complaint.
	//
	// The fallback is deliberately narrow: only re-run when rtkRefused is
	// confident rtk itself declined, never merely because the exit code was
	// nonzero. Exit code alone cannot tell "rtk refused" from "the
	// underlying tool failed" — git outside a repo, kubectl against a
	// missing pod, and rtk's own refusals all exit nonzero, with no shared
	// code across them (128, 1, 1 respectively were observed). Re-running
	// on a genuine tool failure would execute something like a rejected
	// `git push` a second time, so this errs hard toward NOT falling back.
	if rtkApplied && isNonZeroExit(runErr) && rtkRefused(stderrText) {
		slog.Warn("agent/tools: bash: rtk refused the rewritten command, falling back to plain bash",
			"command", bt.scrubText(in.Command), "rtk_stderr", bt.scrubText(stderrText))
		out, _, handoff, runErr = runArgv(false, bt.interpreter(), []string{"-c", in.Command})
		if handoff != "" {
			return ToolResult{Text: handoff, PromotedJob: promotedJob}, nil
		}
	}

	if runErr != nil {
		switch {
		case (!useAuto && errors.Is(cctx.Err(), context.DeadlineExceeded)) || timedOut:
			// The auto path reports a kill only when the registry says it
			// killed the command (timedOut): its cctx deadline is never the
			// one that fires, and a process that exited nonzero in the shadow
			// of the deadline must not be mislabelled "killed".
			out += fmt.Sprintf("\n[bash: command timed out after %s and was killed]\n", timeout)
		case errors.Is(cctx.Err(), context.Canceled):
			out += "\n[bash: command was canceled and killed]\n"
		default:
			var exitErr *exec.ExitError
			var startErr *exec.Error
			switch {
			case errors.As(runErr, &exitErr):
				out += "\n" + exitErr.Error() + "\n"
			case errors.Is(runErr, exec.ErrWaitDelay):
				slog.Warn("agent/tools: bash: wait delay expired, background processes still hold the output pipes",
					"command", bt.scrubText(in.Command), "error", bt.scrubText(runErr.Error()))
				out += "\n[bash: command exited but left background processes holding its output pipes]\n"
			case errors.As(runErr, &startErr),
				errors.Is(runErr, exec.ErrNotFound),
				errors.Is(runErr, os.ErrPermission):
				return ToolResult{}, fmt.Errorf("bash: %w", runErr)
			default:
				// The run error is text the command's own process produced, and
				// the note below hands it to the model: scrub it once, here.
				detail := bt.scrubText(runErr.Error())
				slog.Error("agent/tools: bash: unexpected error running command",
					"command", bt.scrubText(in.Command), "error", detail)
				out += fmt.Sprintf("\n[bash: %s]\n", detail)
			}
		}
	}

	spillName := toolmeta.ToolCallID(ctx)
	if spillName == "" {
		spillName = fmt.Sprintf("bash_%d", bt.fallback.Add(1))
	}
	return NewTextResult(bt.p.Clip(out, spillName)), nil
}

// syncWriter is a mutex-guarded io.Writer. exec.Cmd services Stdout and
// Stderr from two SEPARATE goroutines unless the two fields are the exact
// same writer (that's what exec.Cmd.CombinedOutput actually relies on:
// pointing both fields at one *bytes.Buffer, which Cmd special-cases via an
// identity check to share a single pipe). run needs stderr written to two
// destinations — the merged buffer and a stderr-only copy for rtkRefused —
// so Stdout and Stderr can no longer be identical writers, and a bare
// *bytes.Buffer behind an io.MultiWriter would then be hit by both
// goroutines concurrently: not a benign interleaving question but a real
// data race, observed as stderr text simply missing from the result
// (`echo out; echo err >&2; exit 3` produced "out\n\nexit status 3\n", no
// "err" anywhere) rather than corrupted or reordered.
type syncWriter struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (w *syncWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.Write(p)
}

func (w *syncWriter) String() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.String()
}

// runSubprocess execs name(args...) under ctx with process-group
// kill-on-cancel and the given WaitDelay, in cwd. Shared between bashTool
// (which always passes bashWaitDelay and an env carrying the non-interactive
// defaults) and pymodule_run (which does the same, with an env carrying
// PYTHONPATH for the run -- named modules' code dirs plus the site-packages
// of any entry with a venv), since both are "run one process to completion
// and collect its output" with no other difference. A nil env inherits the
// process environment, the same as exec.Cmd's zero value. Returns merged
// stdout+stderr and stderr alone -- see syncWriter's doc comment for why this
// isn't just CombinedOutput plus a tee.
func runSubprocess(ctx context.Context, cwd string, waitDelay time.Duration, name string, args []string, env []string) (combined, stderrOnly string, err error) {
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Dir = cwd
	if env != nil {
		cmd.Env = env
		// exec.Cmd sets PWD=Dir itself only when Env is nil; handing it an env
		// leaves whatever PWD the pinned snapshot captured, which names the
		// executor's own directory, not this tool's.
		if cwd != "" {
			cmd.Env = MergeEnv(env, []string{"PWD=" + cwd})
		}
	}
	// Setsid rather than Setpgid (see subprocessSysProcAttr).
	cmd.SysProcAttr = subprocessSysProcAttr()
	cmd.Cancel = func() error {
		if cmd.Process == nil {
			return os.ErrProcessDone
		}
		if err := syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL); err != nil {
			if errors.Is(err, syscall.ESRCH) {
				return os.ErrProcessDone
			}
			return err
		}
		return nil
	}
	cmd.WaitDelay = waitDelay

	combinedBuf := &syncWriter{}
	var stderrBuf bytes.Buffer // written by stderr's copy goroutine only — no race
	cmd.Stdout = combinedBuf
	cmd.Stderr = io.MultiWriter(combinedBuf, &stderrBuf)
	err = cmd.Run()
	return combinedBuf.String(), stderrBuf.String(), err
}

// subprocessSysProcAttr is the process attribute every tool subprocess runs
// under: a new SESSION (Setsid), not merely a new process group. A new session
// has no controlling terminal, so a program that opens /dev/tty (sudo, ssh,
// gpg) gets ENXIO and exits rather than stopping on SIGTTIN. A session leader
// also leads its own process group, so the group kill in runSubprocess's
// cmd.Cancel (syscall.Kill(-pid, ...)) is unchanged. Extracted so a test can
// assert the session semantics directly: a /dev/tty probe cannot tell Setsid
// from Setpgid when the test process has no controlling terminal.
func subprocessSysProcAttr() *syscall.SysProcAttr {
	return &syscall.SysProcAttr{Setsid: true}
}

// interpreter is the bash binary this tool spawns: the absolute path resolved
// at Materialize time, or the bare name when that resolution failed (Execute
// then produces the same not-found error it always has).
func (bt *bashTool) interpreter() string {
	if bt.bashPath != "" {
		return bt.bashPath
	}
	return "bash"
}

// envFor is the environment this call's command runs under: the tool's pinned
// env with the call's extra env merged in LAST, so a granted name wins over a
// workspace value of the same name. It is applied here rather than folded into
// ToolOpts.Env at Materialize time because the pinned env has been through
// AgentEnv's database-credential filter, which would strip a granted
// PGPASSWORD along with the daemon's own. An empty call env returns the pinned
// slice itself, so a call without grants is byte-for-byte the call it was.
func (bt *bashTool) envFor(ctx context.Context) []string {
	return MergeEnv(bt.env, CallEnvEntries(ctx))
}

// run execs name(args...) under this tool's cwd, WaitDelay and the given env
// (envFor's answer for this call), identically regardless of whether the caller
// is running the rtk-rewritten argv or a plain `bash -c`. The child runs under
// exactly that slice, never a merge with whatever the serving process's
// environment has drifted to since the registry was built.
func (bt *bashTool) run(ctx context.Context, env []string, name string, args []string) (string, string, error) {
	return runSubprocess(ctx, bt.cwd, bashWaitDelay, name, args, env)
}

// rtkRefused reports whether stderr looks like RTK ITSELF refusing to run
// the rewritten command, as opposed to the underlying tool failing on its
// own. Verified against the installed rtk (0.43.0):
//
//	rtk find . -name '*.go' -not -path './vendor/*'
//
// exits 1 with stderr "rtk: rtk find does not support compound predicates
// or actions (e.g. -not, -exec). Use `find` directly." — rtk prefixes its
// own diagnostics with "rtk: ". A real underlying-tool failure passes the
// tool's own stderr through untouched, with no such prefix: `rtk git
// status` outside a repo exits 128 with "fatal: not a git repository…";
// `rtk docker <bogus-subcommand>` exits 1 with "docker: unknown command:
// …"; `rtk aws s3 cp` with a bad flag exits 255 with "aws: [ERROR]: …".
// Exit codes overlap across both cases (1, 128, 254, 255 were all
// observed on refusals AND on genuine failures), so they cannot be used to
// tell the two apart — only the prefix can.
func rtkRefused(stderr string) bool {
	return strings.HasPrefix(strings.TrimSpace(stderr), "rtk: ")
}

// isNonZeroExit reports whether err represents the command actually
// running and exiting nonzero, as opposed to a timeout, a cancellation, or
// a failure to start at all. Only a genuine nonzero exit is eligible for
// the rtk-refusal fallback — the other cases mean there is no real result
// to compare rtk's stderr against, and re-running under those conditions
// (e.g. an already-expired timeout) would just fail again for an unrelated
// reason.
func isNonZeroExit(err error) bool {
	var exitErr *exec.ExitError
	return errors.As(err, &exitErr)
}

// bashInput is bash's argument shape. Timeout is a pointer so an absent
// argument stays distinguishable from 0; both mean the default, but a caller
// that sends one means something else than a caller that sends the other.
type bashInput struct {
	Command string   `json:"command"`
	Timeout *float64 `json:"timeout"`
}

// bashTimeout resolves the timeout argument (milliseconds) to the kill
// deadline. A call that can move to the background gets the job defaults,
// because there the deadline is only a backstop; one that cannot keeps the
// short blocking bounds, because there it is also how long the agent waits.
func bashTimeout(ms *float64, canBackground bool) time.Duration {
	def, limit := defaultBashTimeout, maxBashTimeout
	if canBackground {
		def, limit = defaultJobTimeout, maxJobTimeout
	}
	if ms == nil || *ms <= 0 {
		return def
	}
	if *ms >= float64(limit/time.Millisecond) {
		return limit
	}
	return time.Duration(*ms * float64(time.Millisecond))
}

// promoteDelay is how long this call blocks before moving to the background.
func (bt *bashTool) promoteDelay(ctx context.Context) time.Duration {
	if d, _ := ctx.Value(promoteAfterKey{}).(time.Duration); d > 0 {
		return d
	}
	if bt.promoteAfter > 0 {
		return bt.promoteAfter
	}
	return BashPromoteAfter
}
