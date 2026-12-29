// SPDX-License-Identifier: Apache-2.0

// Package daraja hosts exactly one child process on behalf of a remote
// controller and relays its stdio.
//
// It deliberately understands nothing about the child's protocol. Parsing,
// translation and persistence live in rafikid, which is the only side that has
// the conversation state to attach them to.
package daraja

import (
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"time"

	"go.graveland.dev/rafiki/internal/launchevidence"
	"go.graveland.dev/rafiki/pkg/child"
	"go.graveland.dev/rafiki/pkg/claudeargv"
	"go.graveland.dev/rafiki/pkg/promptfile"
	"go.graveland.dev/rafiki/pkg/protocol"
)

// defaultGrace is how long Restart and Shutdown wait after the first signal
// before escalating to a hard kill.
const defaultGrace = child.TermGrace

// eofGrace is how long Shutdown waits, after closing the child's stdin, for it
// to exit on its own before SIGTERM. A claude child exits 0 on EOF; signalling
// it first costs it that clean exit (it answers SIGTERM with 143).
var eofGrace = child.TermGrace

// killReapGrace bounds the last rung. With the managed caller's 2s signal
// grace and 2s EOF grace, this leaves 3s of its 10s RPC budget for overhead.
const killReapGrace = 3 * time.Second

var (
	errHostTerminal = errors.New("daraja: host is terminal")
	errReapUnknown  = errors.New("daraja: process wait did not confirm a reap")
	errReapTimeout  = errors.New("daraja: timed out waiting for process reap after kill")
)

// defaultRespawnLimit bounds consecutive respawns after unexpected exits. A
// deterministically-failing child — a bad --resume, a binary that is gone —
// would otherwise be forked forever.
const defaultRespawnLimit = 5

// defaultRespawnBackoff paces those respawns.
const defaultRespawnBackoff = 2 * time.Second

// stdoutChunk bounds one read from the child's stdout.
const stdoutChunk = 32 * 1024

// eventBuffer is how many events may queue before the reader blocks.
//
// Blocking is the correct backpressure: dropping the child's output to keep a
// slow consumer happy would silently truncate a conversation, and the consumer
// is the only side that can persist it.
const eventBuffer = 64

// Event is one ordered thing that happened to the hosted process.
//
// Exactly one field is set. A Restarted marker precedes its replacement's
// stdout pump; it does not prove all prior-generation pipes or downstream
// buffers have drained.
type Event struct {
	Stdout    []byte
	Stderr    []byte
	Restarted *int
	Exited    *ExitInfo
}

// ExitInfo reports how the process ended. ExitCode is 0 for a signalled
// process, which reports in Signal instead; -1 means indeterminate.
type ExitInfo struct {
	ExitCode int
	Signal   string
}

// ChildSpec is the typed description of the child process, held so daraja can
// rebuild the command line without being told it again — on a caller's Restart
// that omits one, and on its own respawn after an unexpected exit.
type ChildSpec struct {
	Kind           string
	Model          string
	ResumeSession  string
	PermissionMode string

	AppendSystemPrompt string
	ExtraArgs          []string

	// WorkspaceTools is the spawn's workspace-tools mode. "rafiki" disallows
	// Claude Code's local-effect built-ins (claudeargv.RafikiWorkspaceDisallowed)
	// and joins the workspace paragraph to the coordination prompt; empty or
	// "native" leaves both alone.
	//
	// It is argv-shaped, so every Restart must carry it: a Restart that left it
	// off silently restores the built-ins on a child whose replacements are the
	// only way to reach its work.
	WorkspaceTools string

	// ToolSelection is the claude child's resolved tool selection: the built-in
	// allowlist, strict MCP config and the server and tool names to deny. Nil
	// leaves everything Claude Code loads. It is argv-shaped too, so every
	// Restart must carry it: a Restart that left it off silently regains every
	// MCP server and built-in.
	ToolSelection *protocol.ClaudeLaunchTools
}

// IsZero reports whether spec carries nothing, which Restart reads as "reuse
// the spec I already hold". A method rather than `spec == (ChildSpec{})`
// because ChildSpec carries a slice and is no longer comparable.
func (s ChildSpec) IsZero() bool {
	return s.Kind == "" && s.Model == "" && s.ResumeSession == "" &&
		s.PermissionMode == "" && s.AppendSystemPrompt == "" && len(s.ExtraArgs) == 0 &&
		s.WorkspaceTools == "" && s.ToolSelection == nil
}

// KindClaude and KindScript are the child protocols daraja hosts. The relay is
// blind to both; only the spawn path and the respawn decision consult them.
const (
	KindClaude = "claude"
	KindScript = "script"
)

// Argv builds the child's command line for this spec. mcpConfig and modelArgs
// ride in from HostOptions — they are launch-wide rather than spec state, and
// claudeargv.Params reconciles them with the spec's own Model, so there is
// exactly one producer of --model. An unknown kind returns nil, which
// startLocked reports as an error rather than launching a bare
// binary with no arguments — a claude with no --output-format runs, and emits
// something nothing downstream can parse.
//
// Exported (with SpecFromProto) because it is the last stage of the daraja
// path's argv pipeline, which test/integration's
// TestClaudeArgvIdenticalAcrossPaths drives end to end against the
// local-subprocess builder so the two cannot drift on flags again.
func (s ChildSpec) Argv(mcpConfig string, modelArgs []string) []string {
	switch s.Kind {
	case KindClaude:
		return claudeargv.Build(s.params(mcpConfig, modelArgs))
	case KindScript:
		// A script's argv is RESOLVED BY THE EXECUTOR before daraja starts: the
		// interpreter rides HostOptions.Binary, the script path and its args
		// arrive positionally and land in ExtraArgs. There is no claude-style
		// builder to reconcile — and the nil-returning unknown-kind path would
		// misreport a script with no resolved argv as an unsupported kind, so
		// the empty case returns a NON-NIL empty slice and startLocked turns
		// it into its own refusal ("resolved to an empty command line").
		out := make([]string, 0, len(s.ExtraArgs))
		return append(out, s.ExtraArgs...)
	}
	return nil
}

// params maps the spec and the launch-wide values onto claudeargv.Params.
// Both Argv and StagedArgv build from it, so there is ONE field mapping: the
// staged path cannot drift from the pure one on a flag again.
func (s ChildSpec) params(mcpConfig string, modelArgs []string) claudeargv.Params {
	return claudeargv.Params{
		Model:              s.Model,
		ResumeSession:      s.ResumeSession,
		PermissionMode:     s.PermissionMode,
		AppendSystemPrompt: s.AppendSystemPrompt,
		ExtraArgs:          s.ExtraArgs,
		MCPConfig:          mcpConfig,
		ModelArgs:          modelArgs,
		WorkspaceTools:     s.WorkspaceTools,
		ToolSelection:      s.ToolSelection,
	}
}

// StagedArgv is Argv with the system-prompt appendix and MCP config moved
// into files under dir (claudeargv.Stage), so neither rides this host's
// `ps`. Script and unknown kinds are returned exactly as Argv does.
func (s ChildSpec) StagedArgv(mcpConfig string, modelArgs []string, dir string) ([]string, error) {
	if s.Kind != KindClaude {
		return s.Argv(mcpConfig, modelArgs), nil
	}
	p, err := claudeargv.Stage(s.params(mcpConfig, modelArgs), dir)
	if err != nil {
		return nil, err
	}
	return claudeargv.Build(p), nil
}

// HostOptions describes the process to host.
type HostOptions struct {
	// LaunchKey and LaunchDir come from the executor, never from a Restart spec.
	LaunchKey launchevidence.Key
	LaunchDir string
	// BeforeStart samples the inherited lifeline without blocking. It runs
	// under mu, AFTER invalidating any prior PID and immediately before Start.
	BeforeStart func() bool

	Binary string
	Spec   ChildSpec
	Cwd    string
	Env    []string

	// EnvOverride replaces the inherited environment with Env instead of
	// appending to it.
	//
	// Explicit rather than inferred from len(Env), which is what this used to
	// be: passthrough auth is defined by the ABSENCE of ANTHROPIC_AUTH_TOKEN
	// and ANTHROPIC_API_KEY, so a caller that builds a complete environment
	// needs override, while a caller adding one variable needs the opposite —
	// and inferring it from a length silently gives the second caller the
	// first behaviour, dropping HOME, PATH and the credential store the child
	// needs.
	EnvOverride bool

	// MCPConfig and ModelArgs come from proxyenv.ClaudeEnv's Values and go
	// straight into claudeargv.Params. They are values, not argv, so there is
	// exactly one producer of --model and nothing to reconcile.
	MCPConfig string
	ModelArgs []string

	// RespawnLimit and RespawnBackoff bound recovery from unexpected exits.
	// Zero means the package default.
	RespawnLimit   int
	RespawnBackoff time.Duration
}

// Host owns one child process. Its methods are safe for concurrent use: the
// service serves Restart, Shutdown and Health on the same connection as Relay.
type Host struct {
	opts HostOptions

	// spec is the child description currently hosted, updated by every
	// successful startLocked so a spec-less Restart reuses it. Guarded by mu.
	spec ChildSpec

	mu               sync.Mutex
	evidence         launchevidence.Record // guarded by mu
	stdoutGeneration chan struct{}         // exact pump identity; guarded by mu
	runner           child.Runner          // non-nil until its one Wait result is collected
	stdin            io.WriteCloser
	exitCh           chan ExitInfo // also the identity of the current generation
	lastExit         ExitInfo      // cached outcome when runner is nil
	shutdownFailed   bool          // a failed terminal stop cannot yield a proof later
	stopAttempted    bool          // a timed-out deliberate stop must not trigger respawn

	// Closed under mu to permanently bar all starts and cancel respawn backoff.
	// Separate from done: a natural exit still has a tail to deliver, and a
	// timed-out Shutdown must not announce successful completion.
	noStart chan struct{}

	events chan Event

	// done closes when the host is finished, releasing every blocked sender
	// and telling the consumer to stop.
	//
	// events is deliberately NEVER closed. It has several senders — the stdout
	// pump, the exit watcher, and Restart's marker — and closing a channel out
	// from under a blocked sender panics the process, which is exactly what
	// happened when Shutdown closed it directly. A done channel every sender
	// and the consumer select on removes the whole class.
	done chan struct{}

	// respawns counts consecutive respawns after unexpected exits. A caller
	// driven Restart clears it — a deliberate restart is evidence the child is
	// wanted — so it tracks the crash streak, not the host's age. Guarded by mu.
	respawns int
}

func NewHost(opts HostOptions) *Host {
	return &Host{
		opts:    opts,
		spec:    opts.Spec,
		events:  make(chan Event, eventBuffer),
		done:    make(chan struct{}),
		noStart: make(chan struct{}),
	}
}

// Events returns the ordered event stream. One consumer. Never closed — select
// on Done to learn that the host has finished.
func (h *Host) Events() <-chan Event { return h.events }

// Done closes when the host has finished. The relay drains any queued tail.
func (h *Host) Done() <-chan struct{} { return h.done }

// emit publishes ev, or reports false if the host finished first.
func (h *Host) emit(ev Event) bool {
	select {
	case h.events <- ev:
		return true
	case <-h.done:
		return false
	}
}

// Start launches the process.
func (h *Host) Start() error {
	h.mu.Lock()
	stdout, stdoutDone, err := h.startLocked(h.spec)
	h.mu.Unlock()
	if err != nil {
		return err
	}
	go h.pump(stdout, stdoutDone)
	return nil
}

// startLocked launches a process and returns its stdout WITHOUT pumping it,
// plus the done channel the caller's pump must close when it finishes.
//
// The caller starts the pump, because Restart must emit its boundary marker
// before the replacement's first byte can reach the consumer — and it cannot
// emit while holding h.mu. Returning the pipe unread is what lets it do both.
// The stdout pump's done channel is threaded back the same way: watch waits
// on it (with the stderr pump's) after the process is reaped, so a hosted
// script's LAST output is emitted before Exited instead of lost — the pump
// goroutines may still hold unread pipe data when Wait returns.
// h.mu must be held.
func (h *Host) startLocked(spec ChildSpec) (io.ReadCloser, chan struct{}, error) {
	if h.sealedLocked() {
		return nil, nil, errHostTerminal
	}
	if h.runner != nil {
		return nil, nil, errors.New("daraja: already running")
	}
	argv, err := spec.StagedArgv(h.opts.MCPConfig, h.opts.ModelArgs, promptfile.Dir())
	if err != nil {
		return nil, nil, fmt.Errorf("daraja: stage launch files: %w", err)
	}
	if argv == nil {
		return nil, nil, fmt.Errorf("daraja: unsupported child kind %q", spec.Kind)
	}
	if len(argv) == 0 {
		// A resolved script with no positional argv (the executor did not hand
		// daraja a script path) would exec the interpreter into its REPL with
		// no script at all — visible as a hung child. Refuse instead.
		return nil, nil, fmt.Errorf("daraja: child kind %q resolved to an empty command line", spec.Kind)
	}
	runner, err := child.NewProcessRunner(child.SpawnSpec{
		PiBinary:    h.opts.Binary,
		Argv:        argv,
		Cwd:         h.opts.Cwd,
		Env:         h.opts.Env,
		EnvOverride: h.opts.EnvOverride,
		// claude joins DARAJA's process group rather than leading its own, so
		// the executor's single kill(-pgid) reaches both — and still reaches
		// claude if daraja is SIGKILLed and cannot clean up. See
		// SpawnSpec.InheritProcessGroup.
		InheritProcessGroup: true,
	})
	if err != nil {
		return nil, nil, fmt.Errorf("daraja: build runner: %w", err)
	}
	if err := h.admitStartLocked(); err != nil {
		return nil, nil, err
	}
	stdin, stdout, stderr, err := runner.Start()
	if err != nil {
		return nil, nil, fmt.Errorf("daraja: start: %w", err)
	}
	exitCh := make(chan ExitInfo, 1)
	h.spec = spec
	h.runner, h.stdin, h.exitCh, h.stopAttempted = runner, stdin, exitCh, false

	// Each pump closes its own done when it reaches EOF (or a read error);
	// watch drains BOTH before emitting Exited, bounded by pumpDrainGrace.
	stdoutDone := make(chan struct{})
	stderrDone := make(chan struct{})
	h.stdoutGeneration = stdoutDone
	h.publishPIDLocked(runner.PID())
	go h.watch(runner, exitCh, stdoutDone, stderrDone)
	// EVERY hosted kind relays stderr, for the same reason on both sides: it is
	// the only place the process's own words about its failure exist.
	//
	// A script's tail is what a failed run's settle carries when the script
	// never reported a result. A claude child's stderr is the entire diagnosis
	// of a launch that died — a rejected flag, a missing credential, a broken
	// config — because claude's stdout protocol says nothing about why it
	// stopped, and the daemon can neither see this machine's filesystem nor
	// read a pipe drained to Discard here. Dropping it is what left an
	// executor-hosted claude child reporting only `child_exited`, with the
	// cause visible to nobody (see claudeLaunchFailure,
	// cmd/rafikid/claude_delivery.go).
	//
	// What the daemon KEEPS stays bounded (pkg/child's readStderr ring, and
	// the launch-failure event's ≤4 KiB tail), so relaying a chatty child
	// costs wire bytes, never unbounded memory.
	go h.pumpStderr(stderr, stderrDone)
	return stdout, stdoutDone, nil
}

// pumpDrainGrace bounds how long watch waits for the stdout/stderr pumps to
// drain after the process is reaped, before emitting Exited. Without the wait
// the host emits Exited while the pumps may still hold unread pipe data — and
// a relay consumer stops reading on Exited, so a hosted script's LAST output
// (typically a failure's traceback) is lost. The bound keeps a wedged pump
// from delaying the exit forever: the same bounded-drain shape as the
// executor's stderrDrainGrace.
const pumpDrainGrace = 500 * time.Millisecond

// watch reaps the process exactly once and decides whether anybody asked for
// it. There is ONE waiter per process: os.Process.Wait is not safe to call
// twice, so stopLocked reads this outcome rather than waiting itself.
func (h *Host) watch(runner child.Runner, exitCh chan ExitInfo, stdoutDone, stderrDone <-chan struct{}) {
	code, sig := runner.Wait()
	info := ExitInfo{ExitCode: code, Signal: sig}
	exitCh <- info // buffered: a deliberate stop may or may not be reading

	h.mu.Lock()
	// A locked stop can collect the result without waiting for this lock.
	// If it did, or a replacement has already started, this watcher is done.
	if h.exitCh != exitCh || h.runner == nil {
		h.mu.Unlock()
		return
	}
	deliberate := h.stopAttempted || h.sealedLocked()
	_ = h.recordExitLocked(<-exitCh)
	if deliberate {
		h.mu.Unlock()
		return
	}
	limit := h.opts.RespawnLimit
	if limit <= 0 {
		limit = defaultRespawnLimit
	}
	respawn := h.spec.Kind == KindClaude && info.ExitCode != -1
	var exhausted int
	if respawn {
		h.respawns++
		if h.respawns > limit {
			exhausted = h.respawns
			respawn = false
		}
	}
	if !respawn {
		// Seal before draining, but don't announce Done before Exited is queued.
		h.sealLocked()
	}
	h.mu.Unlock()
	if exhausted > 0 {
		slog.Error("daraja: child kept exiting; giving up", "respawns", exhausted)
	}

	// The pipes outlive the process: give the pumps a bounded chance to
	// deliver everything they hold before Exited — the event a relay consumer
	// stops reading at. Both done channels closing (or the grace expiring)
	// releases this; a pump blocked on a FULL event channel is fine, because
	// every event it emitted is already ordered before Exited on the channel.
	timer := time.NewTimer(pumpDrainGrace)
	defer timer.Stop()
	for stdoutDone != nil || stderrDone != nil {
		select {
		case <-stdoutDone:
			stdoutDone = nil
		case <-stderrDone:
			stderrDone = nil
		case <-timer.C:
			stdoutDone, stderrDone = nil, nil
		}
	}

	if !h.emit(Event{Exited: &info}) {
		return
	}
	if !respawn {
		h.mu.Lock()
		h.finishLocked()
		h.mu.Unlock()
		return
	}
	h.respawn(exitCh)
}

// respawn waits outside mu. Even if backoff wins against cancellation, restart
// revalidates both admission and the requesting generation under mu.
func (h *Host) respawn(generation chan ExitInfo) {
	backoff := h.opts.RespawnBackoff
	if backoff <= 0 {
		backoff = defaultRespawnBackoff
	}
	select {
	case <-time.After(backoff):
	case <-h.noStart:
		return
	}
	if _, err := h.restart(ChildSpec{}, 0, generation); err != nil && !errors.Is(err, errHostTerminal) {
		slog.Error("daraja: respawn failed", "error", err)
	}
}

// pump copies stdout into the event stream until EOF or shutdown. done is
// closed on return, releasing watch's bounded drain.
func (h *Host) pump(stdout io.ReadCloser, done chan struct{}) {
	defer close(done)
	defer stdout.Close()
	buf := make([]byte, stdoutChunk)
	var observer initObserver
	observe := h.opts.LaunchKey.Valid()
	for {
		n, err := stdout.Read(buf)
		if n > 0 {
			chunk := make([]byte, n)
			copy(chunk, buf[:n])
			if observe {
				if session := observer.feed(chunk); session != "" {
					h.recordSession(done, session)
					observe = false
				}
			}
			if !h.emit(Event{Stdout: chunk}) {
				return
			}
		}
		if err != nil {
			return
		}
	}
}

// pumpStderr is pump for the stderr side, which every hosted kind relays (a
// script's settle tail, a claude launch failure's only diagnosis). Same
// chunking, same shutdown discipline, same done contract.
func (h *Host) pumpStderr(stderr io.ReadCloser, done chan struct{}) {
	defer close(done)
	defer stderr.Close()
	buf := make([]byte, stdoutChunk)
	for {
		n, err := stderr.Read(buf)
		if n > 0 {
			chunk := make([]byte, n)
			copy(chunk, buf[:n])
			if !h.emit(Event{Stderr: chunk}) {
				return
			}
		}
		if err != nil {
			return
		}
	}
}

// hostedKind reports the kind of the process the host holds (its configured
// kind before the first successful start). Restart's script refusal consults
// it — the RPC carries the "a script child is never restarted" invariant.
func (h *Host) hostedKind() string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.spec.Kind
}

// PID reports the hosted process id, or 0.
func (h *Host) PID() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.runner == nil {
		return 0
	}
	return h.runner.PID()
}

// Running reports whether a process is currently hosted.
func (h *Host) Running() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.runner != nil
}

// WriteStdin forwards bytes to the child verbatim.
func (h *Host) WriteStdin(p []byte) error {
	h.mu.Lock()
	stdin := h.stdin
	h.mu.Unlock()
	if stdin == nil {
		return errors.New("daraja: no process")
	}
	_, err := stdin.Write(p)
	return err
}

// Restart signals the process, waits for it, and launches a replacement.
//
// A zero spec means "reuse the one I am holding", which is what a caller
// restarting for any reason other than changing the child's parameters wants.
// A deliberate restart is evidence the child is wanted, so it clears the crash
// streak: the replacement must not inherit a respawn count it did nothing to
// earn.
func (h *Host) Restart(spec ChildSpec, grace time.Duration) (int, error) {
	return h.restart(spec, grace, nil)
}

// A non-nil generation is an automatic restart, valid only for the exact
// exited process that requested it. Explicit Restart has no such restriction.
func (h *Host) restart(spec ChildSpec, grace time.Duration, generation chan ExitInfo) (int, error) {
	h.mu.Lock()
	if h.sealedLocked() {
		h.mu.Unlock()
		return 0, errHostTerminal
	}
	if generation != nil && generation != h.exitCh {
		h.mu.Unlock()
		return 0, nil // superseded by a later start
	}
	if spec.IsZero() {
		spec = h.spec
	}
	if h.runner != nil {
		if err := h.stopLocked(grace, true); err != nil {
			h.mu.Unlock()
			return 0, err
		}
	}
	stdout, stdoutDone, err := h.startLocked(spec)
	if err != nil {
		if generation != nil {
			h.sealLocked()
			h.finishLocked()
		}
		h.mu.Unlock()
		return 0, err
	}
	if generation == nil {
		h.respawns = 0
	}
	pid := h.runner.PID()
	h.mu.Unlock()

	// The marker is emitted with the lock RELEASED — this send blocks until the
	// consumer drains, and blocking under h.mu wedges Health, WriteStdin and
	// Shutdown behind a slow reader. Ordering still holds because the
	// replacement's stdout is not pumped until after this returns.
	h.emit(Event{Restarted: &pid})
	go h.pump(stdout, stdoutDone)
	return pid, nil
}

// Shutdown permanently bars new starts, then stops and reaps the current
// direct process. Success (including the exit outcome) is idempotent. A retry
// after timeout can collect the same runner, never a replacement.
// No Exited event is emitted for a deliberate stop.
func (h *Host) Shutdown(grace time.Duration) (int, string, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.sealLocked()
	if err := h.stopLocked(grace, false); err != nil {
		h.shutdownFailed = true
		return -1, "", err
	}
	h.finishLocked()
	return h.lastExit.ExitCode, h.lastExit.Signal, nil
}

// TerminalStopProven is the private-pipe witness predicate, not a relay
// status. A past failed terminal stop (including timeout) withholds proof
// even if a later retry obtains an ordinary Shutdown outcome.
func (h *Host) TerminalStopProven() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.terminalStopProvenLocked()
}

func (h *Host) terminalStopProvenLocked() bool {
	return h.sealedLocked() && h.runner == nil && h.lastExit.ExitCode != -1 && !h.shutdownFailed
}

func (h *Host) sealedLocked() bool {
	select {
	case <-h.noStart:
		return true
	default:
		return false
	}
}

func (h *Host) sealLocked() {
	if !h.sealedLocked() {
		close(h.noStart)
	}
}

func (h *Host) finishLocked() {
	select {
	case <-h.done:
	default:
		close(h.done)
	}
}

func (h *Host) recordExitLocked(info ExitInfo) error {
	h.runner, h.stdin, h.lastExit = nil, nil, info
	if info.ExitCode == -1 {
		// The only Wait failed. Neither another start nor a successful
		// Shutdown is safe; signalling a possibly recycled PID isn't either.
		h.sealLocked()
		return errReapUnknown
	}
	return nil
}

// stopLocked owns the stop attempt while holding mu. Only the buffered Wait
// result is needed, not the watcher's later lock, event sends, or pipe drains.
// Restart interrupts a turn; Shutdown gives stdin EOF a chance before TERM.
func (h *Host) stopLocked(grace time.Duration, interrupt bool) error {
	if h.runner == nil {
		if h.lastExit.ExitCode == -1 {
			return errReapUnknown
		}
		return nil
	}
	h.stopAttempted = true
	if grace <= 0 {
		grace = defaultGrace
	}
	runner, exitCh := h.runner, h.exitCh
	select {
	case info := <-exitCh:
		return h.recordExitLocked(info)
	default:
	}
	if !interrupt && h.stdin != nil {
		_ = h.stdin.Close()
		h.stdin = nil
		select {
		case info := <-exitCh:
			return h.recordExitLocked(info)
		case <-time.After(eofGrace):
		}
	}
	if interrupt {
		_ = runner.Interrupt()
	} else {
		_ = runner.Terminate()
	}
	select {
	case info := <-exitCh:
		return h.recordExitLocked(info)
	case <-time.After(grace):
	}
	_ = runner.Kill()
	select {
	case info := <-exitCh:
		return h.recordExitLocked(info)
	case <-time.After(killReapGrace):
		return errReapTimeout
	}
}
