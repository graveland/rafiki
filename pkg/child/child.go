package child

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"time"
	"unicode/utf8"

	"go.graveland.dev/rafiki/pkg/bus"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/ring"
)

// SpawnSpec describes how to launch a child process.
type SpawnSpec struct {
	ChildID     string
	Cwd         string
	PiBinary    string   // resolved binary path (pi or claude, per Provider)
	Argv        []string // full argv excluding PiBinary itself
	ExtraArgs   []string // appended after Argv; useful in tests
	Env         []string // env vars for the child process; see EnvOverride
	EnvOverride bool     // if true, Env replaces the parent env entirely; if false, Env is appended to os.Environ()

	// InheritProcessGroup leaves the child in the PARENT's process group
	// instead of giving it its own.
	//
	// The default (its own group) is what lets shutdown signal a child's whole
	// subprocess tree. daraja needs the inverse: the executor makes daraja a
	// group leader and daraja's claude joins that group, so one kill(-pgid)
	// reaches both — and keeps reaching claude after a SIGKILLed daraja orphans
	// it to launchd, because a process group outlives its leader while any
	// member remains. darwin has no PR_SET_CHILD_SUBREAPER, so the group is the
	// only handle that survives that.
	InheritProcessGroup bool

	// Provider selects the wire protocol. When nil, IdentityProvider is used so
	// existing callers and tests keep pi behavior unchanged.
	Provider ProtocolProvider

	// Runner overrides how the child executes. When nil, a subprocess runner is
	// built from PiBinary/Argv/Env. Injected rather than selected inside this
	// package because internal/fundi imports it.
	Runner Runner

	// NativeSink, when non-nil, receives rafiki-native events translated from
	// this child's stdout. Only the claude provider translates native events
	// today; pi and fundi children use their own paths.
	NativeSink func(*rafikiv1.Event)
	// NativeTurnEndSink, when set with NativeSink, receives stdout TurnEnds
	// instead, with the session ID observed before they entered the gate.
	// It runs at the same publication point as NativeSink, not at enqueue.
	NativeTurnEndSink func(*rafikiv1.Event, string)
	// OnWorkerProgress receives actual stdout work events before capture gates.
	OnWorkerProgress func(*Child)
	// ShouldObserveWorkerProgress gates the optional classifier before JSON
	// decoding. Nil enables the hook whenever OnWorkerProgress is installed.
	ShouldObserveWorkerProgress func(*Child) bool

	// OnMeta, when non-nil, is called each time the sniffer learns session or
	// model metadata from a stdout frame.
	//
	// It exists because the daemon's store syncs SessionID from monitorChild,
	// which is driven by BUS frames — and claude's system/init produces none.
	// Without this hook a claude session id reaches the database only on the
	// first bus frame of the first turn, and resume depends on that column.
	//
	// Called from the readStdout goroutine with no lock held, and SYNCHRONOUSLY:
	// whatever it does delays draining the child's stdout, so a slow callback
	// stalls the pipe and eventually blocks the child's writes.
	//
	// The daemon's callback does a bounded database write (5s timeout) and is
	// deliberately synchronous — losing the session id to a crash costs the
	// child's whole conversation, which is worse than one stalled read. It is
	// affordable only because it writes at most ONCE per child: see childHooks'
	// `changed` guard in cmd/rafikid, which is load-bearing rather than an
	// optimisation, because Parse reports metadata on every claude `result`
	// frame — once per turn — not just on `system/init`.
	OnMeta func(SnifferMetadata)

	// OnSubagent fires when a stdout frame names the Task tool call that
	// spawned it. Unlike OnMeta this is called ASYNCHRONOUSLY, from a
	// goroutine: the daemon's implementation does a database join, and losing
	// one tool-call attribution to a crash costs a label, not a conversation,
	// so it does not earn the stalled-pipe risk OnMeta's comment describes.
	// May fire many times per subagent; the implementation dedupes.
	OnSubagent func(SubagentObservation)

	// OnTask fires when claude's stdout reports one of its own task lifecycle
	// frames: a Task subagent or a background Bash command starting or
	// finishing. Called SYNCHRONOUSLY from the readStdout goroutine, in frame
	// order, because the daemon keeps a set of open tasks: a start delivered
	// after its own end would hold a relaunch forever. Cheap: one map
	// operation.
	OnTask func(TaskObservation)

	// OnUserReplay fires when claude echoes back a user message the daemon sent
	// into a turn (--replay-user-messages), carrying the delivery uuid that
	// message was written with. That echo is the delivery acknowledgement.
	//
	// Called SYNCHRONOUSLY from the readStdout goroutine, outside metaMu and
	// WITHOUT the message gate: the acknowledgement arrives before the capture
	// persists anything, so holding it behind a message row would delay the very
	// signal that says the message was accepted. It is not transcript content and
	// drives no state transition, so it is never routed through the state machine
	// or the native sink either.
	//
	// The callback owns validation: the child reports every valid echo, and
	// whether a uuid belongs to this child's CURRENT launch is the daemon's
	// question (a stale replay from a previous launch must publish nothing).
	// Nil wherever a child has no acknowledgement to report.
	OnUserReplay func(deliveryUUID string)

	// OnAssistantMessage fires with the message id of every MAIN-THREAD
	// assistant frame (the provider's GatedMessageID: subagent frames and
	// Claude Code's synthetic API-error reply never fire it), once per frame.
	//
	// Called SYNCHRONOUSLY from the readStdout goroutine, like OnUserReplay, so
	// the two arrive in stdout line order: an echo's OnUserReplay always fires
	// before the OnAssistantMessage of any frame printed after it. That order is
	// the whole contract — Claude Code prints a message's echo before the first
	// assistant frame of the response to the request that carried it, so the
	// daemon binds a delivery to its response id by order alone. Nil wherever a
	// child has no acknowledgement to bind.
	OnAssistantMessage func(messageID string)

	// OnScriptOutput, when non-nil, receives one raw chunk of a SCRIPT child's
	// output: the "stdout" chunks come from handleFrame's script_output
	// ParsedEvents, the "stderr" chunks are split out of the stderr drain (a
	// stream the protocol providers never parse). terminated reports whether
	// the chunk ended at a line boundary: true for a full line (the receiver
	// adds the '\n'), false for an unterminated FRAGMENT — readStderr's
	// bounded accumulator hands off its first stderrFragmentBytes when a
	// newline-less blob exceeds that, so daemon memory stays bounded no matter
	// how much newline-free output a script produces; fragments of one blob
	// arrive in sequence and concatenate back byte-faithfully. The daemon's
	// hook feeds a per-child coalescer that publishes the output as durable
	// ScriptOutput events; set it only for kind=script — any other kind's
	// stderr must keep its existing paths. Buffering only, never a publish:
	// safe to call from the readStdout and readStderr goroutines without
	// stalling the pipes.
	OnScriptOutput func(stream, line string, terminated bool)
}

// ShutdownResult records the outcome of a graceful-shutdown sequence.
type ShutdownResult struct {
	ExitCode  int
	Signal    string
	Escalated bool // true if SIGTERM or SIGKILL was required
	// Abandoned is true when the terminal Kill() rung expired without the
	// runner ever being reaped: the child was declared dead without proof and
	// its execution context was left behind inside the daemon (see
	// abandonTimeout and Child.abandon). "Reaped" and "abandoned" are NOT
	// interchangeable outcomes — a caller, and an operator, must be able to
	// tell them apart.
	Abandoned bool
	// ByShutdown is true when the death this result records was produced by
	// the shutdown sequence itself, rather than by the child dying of
	// something else while the sequence waited. It is set for every rung
	// beyond the passive stdin close — the SIGTERM rung (including a runner
	// whose own signal handler converts it to a nonzero exit code, the way
	// claude exits 143 instead of dying by signal), the SIGKILL rung, and an
	// abandoned wait — and for a passive stdin close whose writer implements
	// StdinStopper (a Close that IS the stop request). A clean (ExitCode 0,
	// no signal) exit on a genuinely passive stdin close is NOT flagged: it
	// is indistinguishable from the child ending of its own accord, and its
	// suppression needs no causality — the shape is unambiguous. Consumers
	// use this to tell "the kill I drove did this" apart from "something else
	// killed it while my kill was in flight", which the (code, signal) pair
	// alone cannot answer: our SIGTERM and an external one are wire-identical.
	ByShutdown bool
	Duration   time.Duration
}

// StdinStopper is implemented by a Runner's stdin writer when closing it is
// itself a request to stop the child, not a passive EOF handed to the child's
// read loop.
//
// Child.Shutdown closes stdin first and waits out the full shutdown timeout on
// the assumption that a well-behaved child exits on its own once it sees EOF.
// A passive pipe meets that assumption or doesn't; either way the exit, when
// it comes, is the child's own response. An active closer — darajapool's
// relay, whose Close issues the executor-side shutdown RPC — has already
// DRIVEN the death by the time the wait returns, so any exit observed during
// that wait is the shutdown's own doing and ByShutdown must say so. Without
// this distinction every daraja-hosted claude child (which exits 143 on the
// SIGTERM that Close delivers) reads as a foreign crash and defeats any
// consumer trying to recognize "my own kill".
type StdinStopper interface {
	StopsOnClose() bool
}

// TermGrace is how long a host that owns a child's process (the executor's
// reap, a daraja host, a darajapool Terminate) waits between SIGTERM and
// SIGKILL. The daemon's own SIGTERM-to-SIGKILL window must outlast it, so the
// host's escalation lands and reports before the daemon force-kills what the
// host is already reaping (cmd/rafikid's agentKillGrace).
const TermGrace = 2 * time.Second

// abandonTimeout bounds the terminal `<-c.done` wait in Shutdown — how long we
// wait for runner.Wait() to return AFTER Kill() has already cancelled the
// child's context and closed its pipe ends.
//
// Why it must be bounded at all: for a subprocess it need not be, because
// SIGKILL always lands and the reap is immediate. For an in-process child
// (internal/inproc) Kill() cancels a context and closes two pipe ends, which
// covers the wedged-*write* case it was written for — but eng.Wait() can still
// be parked on a turn blocked in a syscall no context can interrupt (a tool
// subprocess ignoring signals, an HTTP call with no timeout). An unbounded
// wait there hangs `fundi kill` outright, makes ShutdownAllChildren return at
// its 180s global bound with the goroutine still live, and can extend
// pool.Close() at daemon exit.
//
// Why 10 seconds:
//
//   - Long enough that a genuinely-terminating child is never abandoned. Once
//     Kill() has landed, all that remains is eng.Wait() (whose counts the turn
//     worker retires before it can park), eng.Close(), and the runtime's
//     shutdown func — MCP teardown, itself running on the very context Kill
//     just cancelled. That is milliseconds in practice, so 10s is three to
//     four orders of magnitude of headroom.
//   - Short enough to keep `fundi kill` responsive: it is additive to the
//     caller's own ladder, and it is bounded rather than the alternative of
//     never returning at all.
//   - It keeps the whole per-child ladder inside the daemon's global bound:
//     2s stdin-close + 2.5s kill + 10s abandon = 14.5s < the 20s
//     globalTimeout in cmd/rafikid/main.go, so ShutdownAllChildren still
//     reports every child's outcome instead of tripping its own deadline first
//     and reporting nothing.
const abandonTimeout = 10 * time.Second

// inBufMaxFrames / inBufMaxBytes are the eviction caps for the stdin capture.
const (
	inBufMaxFrames = 1000
	inBufMaxBytes  = 16 << 20 // 16 MiB
)

// stderrFragmentBytes bounds readStderr's newline-free line accumulator: when
// pending EXCEEDS this with no '\n', its first stderrFragmentBytes (rune-cut)
// bytes are delivered as an unterminated fragment, so a script writing a huge
// newline-free blob cannot grow daemon memory without limit. It matches the
// daemon-side coalescer's own flush bound, so a fragment is never split
// again there.
const stderrFragmentBytes = 4 * 1024

// inBuffer is a bounded FIFO of raw stdin frames sent to the child. Oldest
// entries are dropped when either the frame count or the total byte size
// exceeds the configured caps. Used by log dumps (LogDumper.Dump).
type inBuffer struct {
	mu     sync.Mutex
	frames [][]byte
	total  int
}

func (b *inBuffer) append(frame []byte) {
	cp := make([]byte, len(frame))
	copy(cp, frame)
	b.mu.Lock()
	defer b.mu.Unlock()
	for len(b.frames) >= inBufMaxFrames || (len(b.frames) > 0 && b.total+len(cp) > inBufMaxBytes) {
		b.total -= len(b.frames[0])
		b.frames = b.frames[1:]
	}
	// A single frame larger than the cap would bypass the eviction loop above
	// (len(b.frames)==0 short-circuits the byte check). Drop it instead of
	// storing an unbounded frame.
	if len(cp) > inBufMaxBytes {
		return
	}
	b.frames = append(b.frames, cp)
	b.total += len(cp)
}

func (b *inBuffer) snapshot() [][]byte {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := make([][]byte, len(b.frames))
	for i, f := range b.frames {
		cp := make([]byte, len(f))
		copy(cp, f)
		out[i] = cp
	}
	return out
}

// Child manages one pi child process: its I/O pipes, an event bus, a ring
// buffer, and a graceful-shutdown sequence. All exported methods are safe to
// call concurrently. The supervise goroutine is the only writer to the child's
// stdin; callers queue frames via Send.
type Child struct {
	ID     string
	spec   SpawnSpec
	runner Runner

	stdin  io.WriteCloser
	stdout io.ReadCloser
	stderr io.ReadCloser

	cmdCh chan []byte
	ready chan struct{} // closed once supervise loop is processing
	// done is closed when the child has exited and been reaped — or, on the
	// abandon path, when Shutdown gave up waiting for a reap that is never
	// coming (see abandon). Both closers go through closeDone, because a
	// leaked supervise goroutine that later completes would otherwise
	// double-close it and panic the daemon.
	done        chan struct{}
	doneOnce    sync.Once
	processDone chan struct{} // internal: closed by readStdout after Wait()

	exit ShutdownResult

	bus  *bus.Bus[[]byte]
	ring *ring.Ring
	in   inBuffer // bounded stdin frame capture for log dumps

	// errMu guards errBuf. readStderr is its only writer and StderrSnapshot
	// its only reader, and before the abandon path existed "call it after
	// Done() is closed" was a sufficient contract: Done() implied wg.Wait(),
	// which implied readStderr had returned. Shutdown can now close Done()
	// while a leaked reader goroutine is still live, so the ordering argument
	// no longer holds and the buffer needs a real lock.
	errMu  sync.Mutex
	errBuf bytes.Buffer

	mu     sync.Mutex
	closed bool // set by readStdout after cmd.Process.Wait() returns
	// abandoned is set by abandon() and means "this child's exit has already
	// been recorded without a reap". It makes the record final: a leaked
	// readStdout whose runner.Wait() eventually returns must not overwrite the
	// abandoned outcome with a late, now-meaningless exit status.
	abandoned bool

	// abandonAfter is the bound Shutdown applies to its terminal post-Kill
	// wait. It is a field rather than a direct read of abandonTimeout purely so
	// a test can shrink it: the mechanism under test is "the wait is bounded
	// and abandonment is safe", not "ten seconds elapse". Spawn is its only
	// production writer, and Shutdown its only reader.
	abandonAfter time.Duration

	sm                          *StateMachine
	provider                    ProtocolProvider
	nativeSink                  func(*rafikiv1.Event)
	nativeTurnEndSink           func(*rafikiv1.Event, string)
	onWorkerProgress            func(*Child)
	shouldObserveWorkerProgress func(*Child) bool
	gate                        *messageGate
	onMeta                      func(SnifferMetadata)
	onSubagent                  func(SubagentObservation)
	onTask                      func(TaskObservation)
	onUserReplay                func(string)
	onAssistantMsg              func(string)
	onScriptOutput              func(stream, line string, terminated bool)
	// preShutdownStatus is the status before BeginShutdown was called, captured
	// so handleChildExit can record the child's real pre-exit state (idle,
	// streaming, etc.) rather than "shutting_down" which is an artifact of the
	// daemon's own graceful-shutdown sequence. Read via PreShutdownStatus(); set
	// by BeginShutdown under metaMu.
	preShutdownStatus protocol.Status
	// metaMu protects meta, sm and transitions to allow Status()/Metadata()
	// concurrent reads.
	metaMu               sync.Mutex
	workerWindowRevision uint64 // guarded by metaMu
	meta                 SnifferMetadata
	claudeInitSession    string // exact stdout init, guarded by metaMu
	// transitions is the queue of status changes the state machine has made but
	// nobody has consumed yet, appended under metaMu — the lock that already
	// guards the SM, so a transition and its record are one atomic step — and
	// emptied by DrainTransitions. Unbounded on purpose: the producer is our own
	// state machine, bounded by the child's event rate, and the consumer is
	// monitorChild, which lives as long as the child and is woken on every
	// record. Capping it would mean dropping transitions, which is the very bug
	// this queue exists to fix.
	transitions []Transition
	// transitionCh is a capacity-1 wake for the consumer. It carries no data —
	// the queue does. This is what makes delivery prompt as well as loss-free:
	// draining only on bus frames would strand a turn's final streaming→idle
	// transition until the NEXT frame arrived, which for a child that has gone
	// quiet is never. It also cannot be a data channel: a bounded one would
	// either block the state machine or drop transitions, and the bus already
	// demonstrates the second failure mode (Publish drops on a full subscriber
	// buffer, so a status frame ON the bus would be lossy under exactly the
	// burst this fix is about).
	transitionCh chan struct{}
	idle         chan struct{}
	idleOnce     sync.Once
}

// Spawn validates the spec, starts the pi binary, and launches the supervise
// goroutine. The returned Child is immediately usable; wait on Ready() before
// sending commands if you need the supervise loop to be processing.
func Spawn(ctx context.Context, spec SpawnSpec) (*Child, error) {
	if !filepath.IsAbs(spec.Cwd) {
		return nil, fmt.Errorf("cwd must be absolute: %q", spec.Cwd)
	}
	// Only a subprocess runner (spec.Runner == nil) actually forks a real OS
	// process rooted at Cwd (newProcessRunner sets cmd.Dir = spec.Cwd below) —
	// that is the only case where Cwd must exist on THIS machine. An injected
	// Runner (the in-process fundi engine) never touches this filesystem for
	// Cwd; its own filesystem access, if any, goes through whichever executor
	// gets bound, which validates its own root independently. Stat-ing here
	// unconditionally is the same daemon-local-fs assumption already fixed in
	// Controller.Spawn — this is the second, previously-unreached instance of
	// it, since every spawn (fundi included) still flows through this Spawn.
	if spec.Runner == nil {
		if _, err := os.Stat(spec.Cwd); err != nil {
			return nil, fmt.Errorf("cwd: %w", err)
		}
	}

	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("spawn: %w", err)
	}

	r := spec.Runner
	if r == nil {
		pr, perr := newProcessRunner(spec)
		if perr != nil {
			return nil, perr
		}
		r = pr
	}
	stdin, stdout, stderr, err := r.Start()
	if err != nil {
		return nil, err
	}

	prov := spec.Provider
	if prov == nil {
		prov = IdentityProvider{}
	}
	// Each Child gets its own provider instance so a stateful translator
	// (ClaudeProvider) never shares accumulation state across children.
	prov = prov.Fresh()

	// A script child has no turns: its status is running, set once at spawn
	// (StateMachine.ForScript) and never touched by output — only the exit
	// moves it. The machine is already running at construction, so record
	// the spawning→running transition HERE, before supervise reads any
	// stdout: the store, the rail and the event stream learn the initial
	// status through the normal drain path (activateLiveChild's
	// drainChildStatus), which a machine already at running can never produce
	// on its own — and a first output line a silent script may never print
	// must not be the thing that sets the status. Idle() still closes on the
	// first line (Parse's FirstResponse), so the liveness wait is unchanged.
	isScript := false
	if _, ok := prov.(ScriptProvider); ok {
		isScript = true
	}
	sm := NewStateMachine()
	if isScript {
		sm.ForScript()
	}

	c := &Child{
		ID:                          spec.ChildID,
		spec:                        spec,
		runner:                      r,
		stdin:                       stdin,
		stdout:                      stdout,
		stderr:                      stderr,
		cmdCh:                       make(chan []byte, 16),
		ready:                       make(chan struct{}),
		done:                        make(chan struct{}),
		processDone:                 make(chan struct{}),
		bus:                         bus.New[[]byte](bus.Options{}),
		ring:                        ring.New(ring.Options{}),
		sm:                          sm,
		provider:                    prov,
		nativeSink:                  spec.NativeSink,
		nativeTurnEndSink:           spec.NativeTurnEndSink,
		onWorkerProgress:            spec.OnWorkerProgress,
		shouldObserveWorkerProgress: spec.ShouldObserveWorkerProgress,
		onMeta:                      spec.OnMeta,
		onSubagent:                  spec.OnSubagent,
		onTask:                      spec.OnTask,
		onUserReplay:                spec.OnUserReplay,
		onAssistantMsg:              spec.OnAssistantMessage,
		onScriptOutput:              spec.OnScriptOutput,
		transitionCh:                make(chan struct{}, 1),
		idle:                        make(chan struct{}),
		abandonAfter:                abandonTimeout,
	}

	if _, ok := prov.(messageGated); ok && spec.NativeSink != nil {
		// childID rides along so the gate's backstop release can name the child
		// whose response was never reported: that warning is the only signal a
		// wedged capture leaves behind.
		c.gate = &messageGate{sink: spec.NativeSink, childID: spec.ChildID}
	}

	if isScript {
		c.metaMu.Lock()
		c.recordTransition(true, protocol.StatusSpawning)
		c.metaMu.Unlock()
	}

	go c.supervise()
	return c, nil
}

// PID returns the operating system process ID of the child. Safe to call
// after Spawn returns.
func (c *Child) PID() int { return c.runner.PID() }

// ExitResult returns the shutdown result recorded after the child exits.
// Call only after Done() is closed; before that the fields are zero-valued.
func (c *Child) ExitResult() ShutdownResult {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.exit
}

// Ready returns a channel that is closed once the supervise loop is running
// and processing commands. It does NOT guarantee pi has responded to anything.
func (c *Child) Ready() <-chan struct{} { return c.ready }

// Done returns a channel that is closed after the child process has exited and
// been reaped. Safe to select on at any time.
func (c *Child) Done() <-chan struct{} { return c.done }

// Bus returns the event bus that receives every stdout frame as it arrives.
func (c *Child) Bus() *bus.Bus[[]byte] { return c.bus }

// Ring returns the bounded ring buffer that stores recent stdout frames.
func (c *Child) Ring() *ring.Ring { return c.ring }

// Send queues a JSONL frame for delivery to pi's stdin. It returns immediately;
// the write happens in the supervise goroutine. Returns "backpressure" if the
// command channel is full, or "child shutting down" if the process has exited.
func (c *Child) Send(frame []byte) error {
	c.mu.Lock()
	closed := c.closed
	c.mu.Unlock()
	if closed {
		return errors.New("child shutting down")
	}
	select {
	case c.cmdCh <- frame:
		return nil
	default:
		return errors.New("backpressure")
	}
}

// Idle returns a channel that is closed once the kickstart get_state response
// has arrived and the state machine has transitioned out of spawning. This is
// a stronger signal than Ready(), which closes as soon as the write loop is
// processing (before pi has responded).
func (c *Child) Idle() <-chan struct{} { return c.idle }

// Status returns the current state-machine status. Safe to call concurrently.
func (c *Child) Status() protocol.Status {
	c.metaMu.Lock()
	defer c.metaMu.Unlock()
	return c.sm.Current()
}

// WorkerProgressActive excludes planned waits from a worker's observation interval.
func WorkerProgressActive(st protocol.Status) bool {
	return st == protocol.StatusRunning || st == protocol.StatusStreaming || st == protocol.StatusToolRunning
}

// WorkerObservationState fences an observer even before the daemon drains a
// wait/end followed by another working status. The pair is sampled atomically.
func (c *Child) WorkerObservationState() (protocol.Status, uint64) {
	c.metaMu.Lock()
	defer c.metaMu.Unlock()
	return c.sm.Current(), c.workerWindowRevision
}

// PreShutdownStatus returns the status the child had before BeginShutdown
// transitioned it to shutting_down. Calling this is meaningless on a child
// for which BeginShutdown was never called — it returns the zero value of
// protocol.Status (""), which is not a valid status and never matches any
// real state. This exists solely so handleChildExit can record the child's
// real pre-exit status rather than "shutting_down" when the daemon is
// gracefully shutting down.
func (c *Child) PreShutdownStatus() protocol.Status {
	c.metaMu.Lock()
	defer c.metaMu.Unlock()
	return c.preShutdownStatus
}

// recordTransition queues a status change for DrainTransitions and wakes the
// consumer. changed/prev are exactly what the StateMachine's On* methods
// return, so a no-op call (changed==false) is free and every caller can pass
// the result through without branching.
//
// Callers MUST hold metaMu, so that the transition is queued in the same
// critical section that made it: two goroutines transitioning concurrently can
// then never record their changes in the opposite order to the one the state
// machine applied them in.
func (c *Child) recordTransition(changed bool, prev protocol.Status) {
	if !changed {
		return
	}
	next := c.sm.Current()
	if WorkerProgressActive(prev) != WorkerProgressActive(next) {
		c.workerWindowRevision++
	}
	c.transitions = append(c.transitions, Transition{From: prev, To: next})
	// The select/default is DEADLOCK-critical, not merely drop-avoiding. This
	// runs with metaMu held, and the only possible receiver's drain
	// (DrainTransitions) must take metaMu to empty the queue. A blocking send on
	// a full channel would therefore park readStdout while it holds the very
	// lock the consumer needs to make room: readStdout and monitorChild
	// deadlocked against each other. Never "improve" this into a blocking send,
	// and never widen the channel to make blocking unlikely — the queue carries
	// the data, the channel is only a doorbell.
	//
	// Dropping the token is free: a wake already pending covers this record too,
	// since the consumer drains the whole queue per wake. Nothing but the
	// consumer's select ever receives from the channel — a spurious wake with an
	// empty queue is a no-op, whereas swallowing a wake would strand a
	// transition.
	select {
	case c.transitionCh <- struct{}{}:
	default:
	}
}

// StatusChanged returns a channel that receives a value whenever one or more
// status transitions have been queued. Consumers must call DrainTransitions to
// read them; the channel carries no data and may fire spuriously (an empty
// drain is harmless).
func (c *Child) StatusChanged() <-chan struct{} { return c.transitionCh }

// DrainTransitions removes and returns every queued status transition, oldest
// first. Safe to call concurrently; returns nil when there is nothing queued.
//
// Every transition the child makes on its own goroutines is queued here, so a
// consumer that drains — rather than comparing Status() against a remembered
// value — cannot miss one. The single exception is BeginShutdown; see its doc.
func (c *Child) DrainTransitions() []Transition {
	c.metaMu.Lock()
	defer c.metaMu.Unlock()
	if len(c.transitions) == 0 {
		return nil
	}
	// Hand the backing array to the caller and start a FRESH slice. `nil` here
	// is load-bearing, not tidiness: `c.transitions[:0]` would keep the same
	// backing array, so the next append would overwrite the very slots the
	// caller is still iterating — a data race the detector would only sometimes
	// catch, since it needs a record to land during the caller's loop. Dropping
	// the accumulated capacity is a side benefit, not the reason.
	out := c.transitions
	c.transitions = nil
	return out
}

// BeginShutdown transitions the state machine to shutting_down. It is called
// by the controller before invoking Shutdown() so that status-change events
// can be emitted before the graceful-shutdown sequence begins. Returns whether
// the transition occurred and the previous status. Safe to call concurrently.
//
// This transition is deliberately NOT queued for DrainTransitions. It is the
// one transition the controller makes itself rather than observes: it gets
// (changed, prev) back here and emits the status event synchronously, before
// starting the shutdown sequence, which is the ordering its callers depend on.
// Queueing it as well would deliver that one status change twice.
func (c *Child) BeginShutdown() (changed bool, prev protocol.Status) {
	c.metaMu.Lock()
	defer c.metaMu.Unlock()
	changed, prev = c.sm.OnShutdownStart()
	if changed {
		c.preShutdownStatus = prev
	}
	return
}

// InSnapshot returns a defensive copy of all stdin frames captured since spawn.
// Safe to call at any time; typically called from handleChildExit after Done().
func (c *Child) InSnapshot() [][]byte {
	return c.in.snapshot()
}

// RingSnapshot returns a copy of all events currently in the ring buffer.
// Safe to call at any time; typically called from handleChildExit after Done().
func (c *Child) RingSnapshot() [][]byte {
	events := c.ring.Recent(ring.Query{})
	out := make([][]byte, len(events))
	for i, e := range events {
		out[i] = e.Bytes // ring.Recent already returns defensive copies
	}
	return out
}

// publishBus appends a bus frame to the render-ring (when the provider
// normalizes) and publishes it. The render-ring captures the exact
// pi-vocabulary stream the bus carries — assistant turns and synthesized user
// turns — so backfill can render claude children. Safe for concurrent use: the
// once in Spawn before the readStdout and supervise goroutines start (write
// once, before publish), and ring.Ring's own mutex covers the concurrent
// Append from those two goroutines.
// publishBus publishes a bus frame. Safe for concurrent use.
func (c *Child) publishBus(f []byte, ts int64) {
	c.bus.Publish(f)
}

// Normalizes reports whether this child's provider translates stdout into a
// distinct bus stream (claude). When true, the render-ring is the renderable
// source; when false, the raw ring is already renderable.
func (c *Child) Normalizes() bool { return c.provider.Normalizes() }

// emitNative delivers a native event, through the gate when the provider
// activated one.
func (c *Child) emitNative(ev *rafikiv1.Event) {
	if c.gate != nil {
		c.gate.emit(ev)
		return
	}
	c.nativeSink(ev)
}

// MessagePersisted reports that the response with this message id has been
// stored and published, releasing the native events held behind it.
func (c *Child) MessagePersisted(messageID string) {
	if c.gate != nil {
		c.gate.markPersisted(messageID)
	}
}

// ReleaseHeldEvents releases every held native event in order; used when a
// capture failed and the awaited id will never be reported.
func (c *Child) ReleaseHeldEvents() {
	if c.gate != nil {
		c.gate.releaseAll()
	}
}

// busFramesNative translates one raw stdout line into native events via the
// provider, when it supports native translation (claudeProvider).
func (c *Child) busFramesNative(line []byte, ts int64) []*rafikiv1.Event {
	type nativeTranslator interface {
		BusFramesNative([]byte, int64) []*rafikiv1.Event
	}
	if nt, ok := c.provider.(nativeTranslator); ok {
		return nt.BusFramesNative(line, ts)
	}
	return nil
}

// outboundEchoNative translates one outbound frame into native events via the
// provider, when it supports native echo (claudeProvider). Mirrors
// busFramesNative's optional-interface discovery so identityProvider needs no
// method it would only ever answer nil from.
func (c *Child) outboundEchoNative(frame []byte, ts int64) []*rafikiv1.Event {
	type nativeEchoer interface {
		OutboundEchoNative([]byte, int64) []*rafikiv1.Event
	}
	if ne, ok := c.provider.(nativeEchoer); ok {
		return ne.OutboundEchoNative(frame, ts)
	}
	return nil
}

// resetProviderIfDue checks, once per readStdout iteration, whether the
// underlying process was silently replaced (a daraja Restart — a deliberate
// interrupt, or daraja's own crash-respawn) and if so resets the provider's
// per-process state before the frame about to be processed reaches it.
//
// This is called from readStdout, which shares c.provider's state with the
// supervise goroutine's prompt echo (see claudeState's own doc comment), so
// the reset needs a lock for the fields the supervise goroutine also touches —
// ResetState already takes it. The ordering that makes this
// safe with no additional synchronization: darajapool.Runner sets its
// pending-reset flag from the SAME goroutine, and in the SAME switch, that
// later writes any post-restart stdout bytes to the pipe readStdout reads —
// so the flag is guaranteed set before this call ever sees new bytes from
// the replacement process.
func (c *Child) resetProviderIfDue() {
	type pendingResetChecker interface {
		TakeResetPending() bool
	}
	rc, ok := c.runner.(pendingResetChecker)
	if !ok || !rc.TakeResetPending() {
		return
	}
	type stateResettable interface {
		ResetState()
	}
	if rs, ok := c.provider.(stateResettable); ok {
		rs.ResetState()
	}
}

// StderrSnapshot returns a copy of buffered stderr bytes. Safe to call at any
// time: readStderr's writes and this read share errMu, because Done() being
// closed no longer proves readStderr has finished (see abandon).
func (c *Child) StderrSnapshot() []byte {
	c.errMu.Lock()
	defer c.errMu.Unlock()
	b := make([]byte, c.errBuf.Len())
	copy(b, c.errBuf.Bytes())
	return b
}

// Metadata returns the most recently sniffed session/model metadata.
// Safe to call concurrently.
func (c *Child) Metadata() SnifferMetadata {
	c.metaMu.Lock()
	defer c.metaMu.Unlock()
	return c.meta
}

// ClaudeInitSession is the last session observed on a Claude system/init
// frame from this instance, even if the callback missed launch activation.
func (c *Child) ClaudeInitSession() string {
	c.metaMu.Lock()
	defer c.metaMu.Unlock()
	return c.claudeInitSession
}

// supervise is the goroutine that owns the child's lifecycle. It launches the
// stdout and stderr reader goroutines, then drives the stdin write loop until
// the process exits. defer close(c.done) makes Done() observable to callers.
func (c *Child) supervise() {
	defer c.closeDone()

	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); c.readStdout() }()
	go func() { defer wg.Done(); c.readStderr() }()

	// Signal that the write loop is running, then queue the provider's bootstrap
	// frame (if any). cmdCh has capacity 16 so this never blocks.
	close(c.ready)
	if boot := c.provider.BootstrapFrame(); boot != nil {
		c.cmdCh <- boot
	}

	// Process-up readiness: a ReadyOnSpawn provider (claude) emits nothing on
	// stdout until it is prompted, so there is no readiness signal to wait for —
	// the child is ready for input the instant it launches (stdin is buffered).
	// Fire spawning→idle now so subagent_send is unblocked; the first turn's
	// metadata (session id/model) is sniffed later from its stdout. Without this
	// such a child would sit in spawning until activateLiveChild's idle wait timed
	// out (stalled), and the store status would never advance.
	if c.provider.ReadyOnSpawn() {
		c.metaMu.Lock()
		c.recordTransition(c.sm.OnFirstResponse())
		c.metaMu.Unlock()
		c.idleOnce.Do(func() { close(c.idle) })
	}

	for {
		select {
		case frame := <-c.cmdCh:
			out := c.provider.EncodeOutbound(frame)
			if out == nil {
				// Provider dropped a frame unsupported by this protocol.
				// The sender already got a success response (Send only
				// checks channel acceptance), so this is the only
				// visibility into a silently-lost command.
				slog.Warn("frame dropped by provider (unsupported)", "child", c.ID,
					"frame_type", frameType(frame))
				continue
			}
			// Publish any provider-synthesized echo (e.g. the user message for a
			// claude child, which never echoes the prompt on its own stdout) so the
			// user's turn reaches the bus. Done BEFORE the stdin write: readStdout
			// publishes the child's reply concurrently, and the only happens-before
			// edge that keeps the echo ahead of the assistant frames is the echo
			// landing before the child can see the prompt on its stdin.
			echoTS := time.Now().UnixMilli()
			for _, f := range c.provider.OutboundEcho(frame, echoTS) {
				c.publishBus(f, echoTS)
			}
			if c.nativeSink != nil {
				for _, ev := range c.outboundEchoNative(frame, echoTS) {
					ev.ChildId = c.ID
					c.emitNative(ev)
				}
			}
			if _, err := c.stdin.Write(out); err != nil {
				slog.Warn("stdin write failed", "child", c.ID, "error", err)
				goto cleanup
			}
			if _, err := c.stdin.Write([]byte{'\n'}); err != nil {
				slog.Warn("stdin newline write failed", "child", c.ID, "error", err)
				goto cleanup
			}
			c.in.append(frame) // capture the original (normalized) frame for log dumps
		case <-c.processDone:
			// Process exited; drain nothing, let cleanup wait for readers.
			goto cleanup
		}
	}
cleanup:
	wg.Wait()
	if c.gate != nil {
		c.gate.releaseAll()
	}

	// Release the daemon-side ends of ALL THREE of the child's streams. Until
	// this existed, NOTHING in the daemon ever closed c.stdout or c.stderr:
	// they were reclaimed only by os.File finalizers, and FD exhaustion does not
	// trigger a GC — so a daemon churning children can hit EMFILE with a
	// perfectly small heap. In-process children make that far more than
	// theoretical, since self-exit (a failed Build, a frontend scan error, a
	// contained panic) is their common case rather than an exception.
	//
	// stdin belongs here for exactly the same reason, and the omission left the
	// same leak on the most common path of all. Child.Shutdown closes it, but
	// handleChildExit does NOT call Shutdown — its only callers are
	// Controller.Kill and ShutdownAllChildren — so a child that ends on its own
	// left its stdin write end to a finalizer. This block is the symmetric
	// home: supervise is the only writer to c.stdin and has already left the
	// write loop above, whichever way it got here.
	//
	// Safe here and nowhere earlier: wg.Wait() above means readStdout and
	// readStderr have both returned, so every read is complete, and readStdout
	// only returns after runner.Wait() has reaped the child.
	//
	// Composes with both of Shutdown's own closes (its unconditional stdin
	// close, and abandon's stdout/stderr close on the leaked path) because
	// closeStream treats os.ErrClosed as success — whichever runs second is a
	// no-op rather than a spurious warning.
	closeStream(c.ID, "stdin", c.stdin)
	closeStream(c.ID, "stdout", c.stdout)
	closeStream(c.ID, "stderr", c.stderr)
}

// closeDone closes c.done at most once. There are two closers — supervise on
// the ordinary path, and Shutdown's abandon path — and they are not mutually
// exclusive: an abandoned child's supervise goroutine can still complete
// later, if the syscall its runner was stuck in finally returns. A plain
// `close` in both places would panic the whole daemon at that moment.
func (c *Child) closeDone() {
	c.doneOnce.Do(func() { close(c.done) })
}

// closeStream closes one of the child's stream handles, logging any failure.
// An already-closed handle is not a failure: Shutdown closes stdin on its own
// path, and a runner (inproc.Runner.Kill) may have closed a read end to force
// a wedged child down.
func closeStream(childID, name string, s io.Closer) {
	if s == nil {
		return
	}
	if err := s.Close(); err != nil && !errors.Is(err, os.ErrClosed) {
		slog.Warn("close child stream", "child", childID, "stream", name, "error", err)
	}
}

// readStdout reads JSONL frames from the child's stdout, publishes them to the
// bus and ring, then reaps the process. It signals processDone when done so
// the supervise loop can exit cleanly.
func (c *Child) readStdout() {
	r := protocol.NewFrameReader(c.stdout, protocol.MaxFrameBytes)
	for {
		line, err := r.ReadFrame()
		if err == io.EOF {
			break
		}
		if errors.Is(err, protocol.ErrFrameTooLarge) {
			// Discard and keep pumping. Breaking here would leave the child's
			// stdout undrained, so its next write blocks and a live child looks
			// dead — one oversized frame (a tool result carrying a huge image)
			// must not do that. The reader has resynced on the following frame.
			slog.Warn("stdout frame too large; discarded",
				"child", c.ID, "limit", protocol.MaxFrameBytes)
			continue
		}
		if err != nil {
			slog.Warn("stdout read error", "child", c.ID, "error", err)
			break
		}
		ts := time.Now().UnixMilli()
		// The ring keeps the RAW child frame (so subagent_view raw stays
		// forensically real); the bus carries the provider's normalized pi
		// AgentSessionEvent frames. For pi these are identical (identity
		// provider); for claude the provider translates raw → pi vocabulary.
		//
		// message_update frames are excluded from the ring on purpose. At
		// streaming volume a single turn emits hundreds of them, each carrying
		// the whole accumulated message, which would evict the entire
		// conversation from the bounded ring — and attach's primeHistory skips
		// message_update anyway, so it would prime blank scrollback from them.
		// Nothing is lost: the message_end that follows carries everything the
		// deltas built up. Only delta timing is dropped. The bus is unaffected:
		// BusFrames/publishBus below still see and publish every frame, so live
		// subscribers keep getting every delta.
		c.resetProviderIfDue()
		c.observeWorkerProgress(line)

		if !isMessageUpdate(line) {
			c.ring.Append(line, ts)
		}
		// Optional provider capability: only the claude provider produces
		// subagent frames, so this is an interface assertion rather than a
		// method on Provider, which IdentityProvider would have to stub.
		if sn, ok := c.provider.(interface {
			SubagentFrame([]byte) (SubagentObservation, bool)
		}); ok && c.onSubagent != nil {
			if obs, found := sn.SubagentFrame(line); found {
				go c.onSubagent(obs)
			}
		}
		// Task lifecycle frames (a Task subagent or a background Bash command
		// starting or finishing) are delivered in frame order: the daemon
		// keeps a set of open tasks, so a start delivered after its end would
		// hold a relaunch forever.
		if tf, ok := c.provider.(interface {
			TaskFrame([]byte) (TaskObservation, bool)
		}); ok && c.onTask != nil {
			if obs, found := tf.TaskFrame(line); found {
				c.onTask(obs)
			}
		}
		for _, f := range c.provider.BusFrames(line, ts) {
			c.publishBus(f, ts)
		}
		var gatedID string
		if mg, ok := c.provider.(messageGated); ok && (c.onAssistantMsg != nil || (c.nativeSink != nil && c.gate != nil)) {
			gatedID = mg.GatedMessageID(line)
		}
		if gatedID != "" && c.onAssistantMsg != nil {
			c.onAssistantMsg(gatedID)
		}
		if c.nativeSink != nil {
			if c.gate != nil {
				c.gate.await(gatedID)
			}
			for _, ev := range c.busFramesNative(line, ts) {
				ev.ChildId = c.ID
				if c.nativeTurnEndSink != nil && ev.GetTurnEnd() != nil {
					// Take the stamp on stdout, not when the capture goroutine
					// (or a failure/backstop) eventually publishes the event.
					sessionID := c.Metadata().SessionID
					deliver := func() { c.nativeTurnEndSink(ev, sessionID) }
					if c.gate != nil {
						c.gate.emitWith(ev, deliver)
					} else {
						deliver()
					}
				} else {
					c.emitNative(ev)
				}
			}
		}
		c.handleFrame(line)
	}

	// Reap the process and record its exit status.
	code, sig := c.runner.Wait()
	c.mu.Lock()
	if c.abandoned {
		// Shutdown gave up on this reap and already published an outcome; the
		// daemon has moved on (the store record is written, the log dump
		// taken, the exited event delivered). Overwriting c.exit now would
		// silently contradict what everyone was told, so keep the record and
		// just note that the straggler did eventually land.
		c.mu.Unlock()
		slog.Info("abandoned child was reaped after all; keeping the abandoned exit record",
			"child", c.ID, "late_exit_code", code, "late_signal", sig)
	} else {
		c.exit.ExitCode = code
		c.exit.Signal = sig
		c.closed = true
		c.mu.Unlock()
	}

	close(c.processDone)
}

// isMessageUpdate reports whether line is a message_update frame. It runs on
// every frame from every child, so it decodes only the type field via a
// minimal struct — the same cheap-extraction approach cmd/rafikid's
// eventPassesFilter uses for subscriber filtering — rather than fully
// unmarshaling the (potentially multi-KB) message payload. An unparseable
// frame returns false so it is still appended to the ring: a parse failure is
// not grounds for silently dropping a child's output.
func isMessageUpdate(line []byte) bool {
	var hdr struct {
		Type string `json:"type"`
	}
	if err := json.Unmarshal(line, &hdr); err != nil {
		return false
	}
	return hdr.Type == "message_update"
}

// frameType extracts the "type" field from a JSON-encoded outbound frame for
// logging.  Returns "?" on parse failure; the caller must handle the nil-output
// path, not this helper.
func frameType(line []byte) string {
	var hdr struct {
		Type string `json:"type"`
	}
	if err := json.Unmarshal(line, &hdr); err != nil {
		return "?"
	}
	if hdr.Type == "" {
		return "?"
	}
	return hdr.Type
}

// handleFrame routes one stdout line through the child's ProtocolProvider and
// applies the normalized result to the state machine + sniffed metadata. Called
// exclusively from the readStdout goroutine.
//
// A user_replay event is the one thing here that is NOT applied to the state
// machine: it is a delivery acknowledgement, handed straight to OnUserReplay
// after metaMu is dropped.
func (c *Child) handleFrame(line []byte) {
	var res ParseResult
	if p, ok := c.provider.(*claudeProvider); ok {
		res = p.parse(line, func(f claudeFrame) { p.guard.observe(c.ID, f) })
	} else {
		res = c.provider.Parse(line)
	}

	var sniffed *SnifferMetadata

	c.metaMu.Lock()

	if res.FirstResponse {
		c.recordTransition(c.sm.OnFirstResponse())
	}

	if res.HasMeta {
		md := res.Meta
		if md.ClaudeInit {
			c.claudeInitSession = md.SessionID
		}
		if md.SessionID != "" {
			c.meta.SessionID = md.SessionID
		}
		if md.SessionFile != "" {
			c.meta.SessionFile = md.SessionFile
		}
		if md.SessionName != "" {
			c.meta.SessionName = md.SessionName
		}
		if md.Model != "" {
			c.meta.Model = md.Model
		}
		if len(md.SlashCommands) > 0 {
			c.meta.SlashCommands = md.SlashCommands
		}
		md2 := md
		sniffed = &md2
	}

	var scriptLines []string
	var replayUUIDs []string
	for _, e := range res.Events {
		if e.Type == "script_output" {
			// A script child's raw stdout line: not a state-machine event (the
			// machine is inert for scripts) — it rides out through the
			// per-line hook, which feeds the daemon's coalescer. Collected and
			// fired after metaMu is dropped: the hook must never run under a
			// lock the coalescer's publish path could wait on.
			scriptLines = append(scriptLines, e.Text)
			continue
		}
		if e.Type == "user_replay" {
			// A delivery acknowledgement: claude accepted a message we sent into
			// a turn and echoed its uuid back. It is neither a state transition
			// (the machine would ignore it, but routing it there at all would
			// make an acknowledgement look like lifecycle) nor native content —
			// it leaves by the replay hook below, outside metaMu.
			replayUUIDs = append(replayUUIDs, e.DeliveryUUID)
			continue
		}
		switch e.Type {
		case "auto_retry_start":
			// Informational only; OnAutoRetryStart makes no transition.
			c.sm.OnAutoRetryStart(e.RetryError)
		default:
			c.recordTransition(c.sm.OnPiEvent(e.Type))
		}
	}

	c.metaMu.Unlock()

	if len(replayUUIDs) > 0 && c.onUserReplay != nil {
		// Fired here, on the stdout goroutine and outside every lock: the
		// acknowledgement must not wait on metaMu (a session-id write), on the
		// native sink's message gate (which is holding events behind a row the
		// capture has not persisted yet) or on a goroutine of its own (which
		// could reorder it against the lifecycle events of the same frame).
		for _, uuid := range replayUUIDs {
			c.onUserReplay(uuid)
		}
	}

	if len(scriptLines) > 0 && c.onScriptOutput != nil {
		for _, line := range scriptLines {
			c.onScriptOutput("stdout", line, true)
		}
	}

	if res.FirstResponse {
		c.idleOnce.Do(func() { close(c.idle) })
	}

	if sniffed != nil && c.onMeta != nil {
		c.onMeta(*sniffed)
	}
}

// readStderr drains stderr into a bounded in-memory buffer. Oldest bytes are
// dropped when the buffer would exceed 4 MiB.
//
// When the child carries a per-line script-output hook (script children
// only), the drain ALSO splits what it reads into lines and hands each one to
// the hook, so a script's stderr publishes through the same coalesced
// ScriptOutput events its stdout does. The buffer is untouched: the settle's
// stderr tail (≤ 4 KiB) and the log dumps still read StderrSnapshot. Lines
// split across reads are accumulated until their '\n' arrives; a trailing
// fragment at EOF is delivered as a final line, mirroring FrameReader's
// partial-frame-at-EOF behavior.
//
// The accumulator is BOUNDED at stderrFragmentBytes: a script writing a
// newline-free blob (a \r-only progress bar, a binary dump) would otherwise
// grow daemon memory without limit. When pending EXCEEDS the bound with no
// '\n' in sight, its first bound bytes — cut back to a rune boundary — are
// delivered as an unterminated FRAGMENT (terminated=false) and the rest stays
// pending; consecutive fragments of one blob arrive in sequence and
// concatenate back byte-faithfully on the receiving side.
func (c *Child) readStderr() {
	br := bufio.NewReader(c.stderr)
	buf := make([]byte, 4096)
	const maxErr = 4 << 20
	var pending []byte // bounded line accumulator; used only when the hook is set
	deliver := func(text []byte, terminated bool) {
		// trimCR only a TERMINATED line: a fragment's bytes are raw and must
		// arrive byte-faithful (a '\r' at a fragment boundary stays literal;
		// the next chunk starting with '\n' yields the empty terminated line,
		// so the CRLF case still round-trips).
		line := text
		if terminated {
			line = trimCR(text)
		}
		c.onScriptOutput("stderr", string(line), terminated)
	}
	for {
		n, err := br.Read(buf)
		if n > 0 {
			c.errMu.Lock()
			if c.errBuf.Len()+n > maxErr {
				// Drop oldest to stay within the cap.
				trim := c.errBuf.Len() + n - maxErr
				if trim >= c.errBuf.Len() {
					c.errBuf.Reset()
				} else {
					c.errBuf.Next(trim)
				}
			}
			c.errBuf.Write(buf[:n])
			c.errMu.Unlock()

			if c.onScriptOutput != nil {
				pending = append(pending, buf[:n]...)
				for {
					i := bytes.IndexByte(pending, '\n')
					if i < 0 {
						break
					}
					// An empty line is still a line: the coalescer's
					// terminator handling turns it back into the blank line
					// the child printed.
					deliver(pending[:i], true)
					pending = pending[i+1:]
				}
				// Bound the accumulator: a newline-free blob longer than the
				// flush bound hands its first bound bytes off as an
				// unterminated fragment, keeping pending below the bound.
				for len(pending) > stderrFragmentBytes {
					// Cut at a rune boundary: the byte AT the cut must start a
					// rune, so the delivered prefix never ends mid-rune — the
					// coalescer's own rule. Looping only while pending EXCEEDS
					// the bound guarantees a byte at pending[cut] exists to
					// inspect, so this rule is complete on its own; an
					// exactly-full pending waits for the next read (or EOF,
					// which delivers it terminated). The step-back is capped at
					// 3 bytes (a rune is at most 4); the input here is RAW, so a
					// run of ≥4096 continuation bytes has no boundary within
					// reach — cut at bound−3 (the cut ends at 4093 when no rune
					// start is within 3 bytes) and let the coalescer's
					// sanitize handle the invalid bytes rather than spinning
					// with an empty cut.
					cut := stderrFragmentBytes
					for i := 0; i < 3; i++ {
						if !utf8.RuneStart(pending[cut]) {
							// The byte at the cut continues a rune started
							// earlier: cut would land mid-rune.
							cut--
							continue
						}
						break
					}
					deliver(pending[:cut], false)
					pending = append(pending[:0], pending[cut:]...)
				}
			}
		}
		if err != nil {
			// EOF (or a read error): a trailing fragment without a newline is
			// still a line.
			if c.onScriptOutput != nil && len(pending) > 0 {
				deliver(pending, true)
			}
			return
		}
	}
}

// trimCR strips one trailing carriage return, so a stderr line from a child
// writing CRLF joins the coalesced output the same way FrameReader strips a
// frame's trailing '\r' on the stdout side.
func trimCR(line []byte) []byte {
	if n := len(line); n > 0 && line[n-1] == '\r' {
		return line[:n-1]
	}
	return line
}

// Shutdown attempts a graceful shutdown:
//  1. Close stdin. Wait up to shutdownTimeout.
//  2. SIGTERM. Wait up to killTimeout.
//  3. SIGKILL. Wait up to abandonTimeout, then abandon (see abandon).
//
// Escalated is true if SIGTERM (or SIGKILL) was required; Abandoned is true if
// rung 3 expired without a reap.
func (c *Child) Shutdown(shutdownTimeout, killTimeout time.Duration) (ShutdownResult, error) {
	start := time.Now()

	c.mu.Lock()
	alreadyClosed := c.closed
	c.mu.Unlock()

	// Close stdin unconditionally, INCLUDING on the already-exited path. The
	// early return below used to skip it, which left the daemon-side write end
	// of an exited child's stdin open until an os.File finalizer happened to
	// run — and FD exhaustion does not trigger a GC, so that is a real EMFILE
	// path for a daemon churning children, not a tidiness point. Closing the
	// write end of a pipe whose reader is gone is harmless.
	//
	// Before closing: is this closer passive or active? An active one (a
	// StdinStopper) is itself the stop request, so the death the wait below
	// observes is the shutdown's own doing — see ByShutdown. The flag goes on
	// the record before the close, for the same reason as the rung write
	// below: handleChildExit can read the record the moment the close ends
	// the child. Skipped when the child already exited — that death was not
	// this call's doing, and the early return below copies it untouched.
	stdinStops := false
	if s, ok := c.stdin.(StdinStopper); ok {
		stdinStops = s.StopsOnClose()
	}
	if !alreadyClosed && stdinStops {
		c.mu.Lock()
		c.exit.ByShutdown = true
		c.mu.Unlock()
	}
	var stopErr error
	if stdinStops {
		// For a managed runner, closing stdin sends the actual Shutdown RPC.
		// A lost acknowledgement can still close the wrapper's Done channel.
		if err := c.stdin.Close(); err != nil && !errors.Is(err, os.ErrClosed) {
			stopErr = err
		}
	} else {
		closeStream(c.ID, "stdin", c.stdin)
	}

	if alreadyClosed {
		// Process already exited; copy the stored result.
		c.mu.Lock()
		res := c.exit
		c.mu.Unlock()
		res.Duration = time.Since(start)
		return res, stopErr
	}

	// escalated is local state; only readStdout writes to c.exit (under c.mu)
	// while the child is live, and this function writes ByShutdown once, BEFORE
	// the rung whose deaths it attributes — handleChildExit reads ExitResult on
	// a different goroutine the instant done closes, so a post-hoc write would
	// race the read.
	escalated := false
	select {
	case <-c.done:
	case <-time.After(shutdownTimeout):
		// stdin close didn't cause a timely exit; escalate to SIGTERM.
		escalated = true
		// Any death from here on is the ladder's doing. The flag goes on the
		// record before Terminate, so a reap racing the signal still reads it.
		c.mu.Lock()
		c.exit.ByShutdown = true
		c.mu.Unlock()
		if terr := c.ignoreOwnedProcessDone(c.runner.Terminate()); terr != nil {
			stopErr = errors.Join(stopErr, terr)
		}
		select {
		case <-c.done:
		case <-time.After(killTimeout):
			if kerr := c.ignoreOwnedProcessDone(c.runner.Kill()); kerr != nil {
				stopErr = errors.Join(stopErr, kerr)
			}
			// Kill() is the last thing we can do TO the child; it is not proof
			// the child stopped. Bound the wait rather than hanging the caller
			// forever on a reap that may never come.
			select {
			case <-c.done:
			case <-time.After(c.abandonAfter):
				c.abandon() // records Abandoned on c.exit, read back below
			}
		}
	}

	c.mu.Lock()
	res := c.exit
	c.mu.Unlock()
	res.Escalated = escalated
	res.Duration = time.Since(start)
	return res, stopErr
}

// abandon gives up on a reap that is not coming and puts the child into a state
// where the still-running execution context cannot do damage when the syscall
// it is stuck in finally returns. Called only from Shutdown, only after Kill()
// has already run, and only once per child (Shutdown's already-exited early
// return catches every subsequent call).
//
// Leaking a goroutine is acceptable ONLY because of what this function
// guarantees first:
//
//  1. Everything the child could write to is closed. Kill() has already closed
//     the read ends of both pipes (inproc.Runner.Kill), which is what makes a
//     late Frontend.Emit fail with a broken pipe rather than succeed into a
//     structure the daemon has moved on from; Shutdown closed the daemon-side
//     stdin write end at its top. The two remaining daemon-side handles are
//     c.stdout and c.stderr, normally closed by supervise's cleanup block —
//     which is exactly what a leaked supervise (parked in wg.Wait()) will never
//     reach. Close them here. closeStream tolerates the already-closed case,
//     so supervise's own close is still correct if it ever gets there.
//  2. The context is cancelled, so no NEW work can start after the syscall
//     returns: Kill() calls Terminate() first, which cancels it.
//  3. The child is recorded as exited before this returns, so the daemon stops
//     treating it as live. closed=true makes Send reject frames, the exit
//     result is published as the forced-stop shape a reaped kill would have
//     produced, and closing done releases monitorChild into handleChildExit —
//     which is also what unblocks ShutdownAllChildren's post-Shutdown wait for
//     cm.Remove. abandoned=true makes the record final against a late reap
//     (see readStdout).
//  4. Nothing waits on the leaked goroutine again. done is closed here rather
//     than by supervise, so no future Shutdown, Done() select, or
//     handleChildExit blocks on it.
func (c *Child) abandon() {
	closeStream(c.ID, "stdout", c.stdout)
	closeStream(c.ID, "stderr", c.stderr)

	c.mu.Lock()
	c.abandoned = true
	c.closed = true
	// Report the same shape a reaped forced stop reports — exit code 0 with
	// signal "killed", the contract processRunner.Wait and inproc.Runner.Wait
	// both honour — so the wire answer to "I killed this child" does not change
	// depending on whether the reap happened to land. ShutdownResult.Abandoned
	// is what carries the difference.
	c.exit.ExitCode = 0
	c.exit.Signal = "killed"
	// Stored on the record itself, not just on the ShutdownResult this call
	// returns, so ExitResult() (what handleChildExit persists and what a second
	// Shutdown's already-exited early return copies) reports it too.
	c.exit.Abandoned = true
	c.mu.Unlock()

	c.closeDone()

	// Error level, with the child id: a goroutine leaked inside a long-lived
	// daemon is something an operator needs to see, not a debug detail. If the
	// child was an in-process agent, this leaks its engine goroutine (and
	// whatever it is blocked in) for the daemon's remaining lifetime.
	slog.Error("child never reaped after kill; abandoning the wait and leaking its execution context",
		"child", c.ID, "waited", c.abandonAfter)
}

// ManagedLaunch exposes identities of the actual wrapped managed runner, not
// a snapshot label or a wrapper exit status.
func (c *Child) ManagedLaunch() (launch, terminal string) {
	if r, ok := c.runner.(interface {
		LaunchID() string
		TerminalLaunchID() string
	}); ok {
		return r.LaunchID(), r.TerminalLaunchID()
	}
	return "", ""
}

func (c *Child) IsManagedClaudeRunner() bool {
	_, ok := c.runner.(interface{ RelaunchMCPConfigured() bool })
	return ok
}

// WaitedForLocalProcess requires the owned processRunner's Wait result, not
// Done (which also closes on abandonment) or a remote runner's Wait surrogate.
func (c *Child) WaitedForLocalProcess() bool {
	if _, ok := c.runner.(*processRunner); !ok {
		return false
	}
	select {
	case <-c.processDone:
		res := c.ExitResult()
		return !res.Abandoned && res.ExitCode != -1
	default:
		return false
	}
}

// StopRunner immediately cancels a runner that must not drain its input queue.
func (c *Child) StopRunner() error { return c.ignoreOwnedProcessDone(c.runner.Kill()) }

// A remote runner may also return ErrProcessDone. Only the local owned
// reaper's successful OS wait makes this particular signal error benign.
func (c *Child) ignoreOwnedProcessDone(err error) error {
	if !errors.Is(err, os.ErrProcessDone) {
		return err
	}
	if c.WaitedForLocalProcess() {
		return nil
	}
	if r, ok := c.runner.(*processRunner); ok && r.owned != nil {
		r.owned.mu.Lock()
		reaped := r.owned.terminal && r.owned.err == nil
		r.owned.mu.Unlock()
		if reaped {
			return nil
		}
	}
	return err
}

// Interrupt sends SIGINT to the child's process group. For a claude child this
// makes claude flush a "[Request interrupted by user]" frame plus a
// result:error_during_execution, persist the (possibly partial) turn to its
// session store, and exit. It does NOT wait for exit — the caller observes the
// transition to StatusExited. A no-op if the process has already exited.
func (c *Child) Interrupt() error {
	c.mu.Lock()
	closed := c.closed
	c.mu.Unlock()
	if closed {
		return nil
	}
	return c.runner.Interrupt()
}

// RenderRecent returns nil; the render-ring was removed in B4.
func (c *Child) RenderRecent(q ring.Query) []ring.Event { return nil }

// RenderStats returns (0, 0); the render-ring was removed in B4.
func (c *Child) RenderStats() (events int, oldestTimestamp int64) { return 0, 0 }

// RelaunchMCPConfigured reports the fixed MCP configuration of a runner that
// can restart its process without rebuilding the launch environment.
func (c *Child) RelaunchMCPConfigured() bool {
	r, ok := c.runner.(interface{ RelaunchMCPConfigured() bool })
	return ok && r.RelaunchMCPConfigured()
}
