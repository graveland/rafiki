// SPDX-License-Identifier: Apache-2.0

package executor

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/exec"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"unicode/utf8"

	"connectrpc.com/connect"

	"go.graveland.dev/rafiki/internal/launchevidence"
	"go.graveland.dev/rafiki/pkg/adminpb"
	"go.graveland.dev/rafiki/pkg/adminpb/adminpbconnect"
	"go.graveland.dev/rafiki/pkg/child"
	"go.graveland.dev/rafiki/pkg/claudetools"
	"go.graveland.dev/rafiki/pkg/daraja"
	"go.graveland.dev/rafiki/pkg/darajapb"
	"go.graveland.dev/rafiki/pkg/promptfile"
	"go.graveland.dev/rafiki/pkg/proxyenv"
)

// defaultReapGrace is the window between SIGTERM and SIGKILL, matching
// daraja's own stopLocked.
const defaultReapGrace = child.TermGrace

// truncateMarker is appended to an oversized stderr line's kept first
// fragment, marking what the relay discarded.
const truncateMarker = " [truncated]"

// stderrTailMax caps the stderr tail a launch record keeps for Status:
// the daraja's own connection-failure diagnostics, never the whole pipe.
const stderrTailMax = 4 * 1024

// stderrDrainGrace bounds how long supervise waits for the stderr relay to
// finish draining the pipe after the daraja's process exits, before the
// record is stamped exited. The bound exists because the daraja's claude
// inherits the stderr write end and can hold EOF off past the daraja's own
// death; without it, an orphaned claude would hold up the exit stamp that
// the daemon's fail-fast launch wait is polling for.
const stderrDrainGrace = 500 * time.Millisecond

// AdminOptions configures the machine-admin surface.
type AdminOptions struct {
	// SelfBinary is the path to this `rafiki` binary, which is re-executed as
	// `rafiki daraja serve`. daraja is a subcommand rather than a third
	// artifact, so the executor already has it.
	SelfBinary string
	// ChildBinary is the hosted child's binary, e.g. claude.
	ChildBinary string
	// LaunchKinds is the operator's declaration, from --launch.
	LaunchKinds []string
	// SocketDir is where daraja's unix sockets are created.
	SocketDir string
	// LaunchDir is the instance-owned private recovery directory (not the tools root).
	// Empty disables the startup sweep; a caller supplying it must hold the instance flock.
	LaunchDir string

	// Env is the pinned environment the launched child runs under — the
	// executor's startup snapshot (Options.Env), NOT the process environment
	// at launch time: a child spawned hours into the executor's life must not
	// inherit whatever has drifted in since. nil means os.Environ() (a test
	// or a caller that did not pin).
	Env []string
	// ConnectAddr/ConnectSocket are THIS executor's own, already-working
	// reverse-dial target — exactly what it resolved from --connect/
	// --connect-socket to reach the daemon currently issuing this Launch.
	// Launch tells the daraja it spawns to dial the SAME address, in
	// preference to the request's dial_addr field.
	//
	// The daemon's dial_addr is its own best guess at an address reachable
	// FROM this machine, computed from whatever it binds its control
	// listener on (RAFIKI_CONTROL_LISTEN) — which is a BIND address, not
	// necessarily a reachable one. Behind a reverse proxy, a Service, or any
	// setup where the daemon's public address differs from what it binds
	// (the common case in k8s), that guess is wrong: a daemon bound on bare
	// ":8036" would tell daraja to dial ":8036" too, which resolves to
	// daraja's OWN machine, not the daemon's. This executor is, at this exact
	// moment, successfully connected to the daemon — it has already solved
	// the reachability problem once, correctly, with an operator-supplied or
	// $RAFIKI_URL-derived address. Reusing it needs no new configuration and
	// cannot be wrong in a way dial_addr can.
	//
	// Exactly one is non-empty, mirroring resolveExecutorConnectFlags'
	// mutual exclusion. dial_addr remains the fallback for an executor built
	// before this field existed.
	ConnectAddr   string
	ConnectSocket string

	// ProxyURL is THIS executor's own resolved LLM proxy address (from its
	// configured profile's profile.EffectiveProxy(), when --launch claude was
	// given — see cmd/rafiki's executorProfileProxy). Launch tells the daraja
	// it spawns to use this address in preference to the request's proxy_url
	// field, for the same reason ConnectAddr overrides dial_addr above: the
	// daemon's proxy_url is derived from its own bind address, which is not
	// necessarily reachable from this executor's machine. Empty means no
	// profile was configured (or resolution failed) — Launch then falls back
	// to the request's value, exactly as before this field existed.
	ProxyURL string

	// PinCert and ServerName are THIS executor's own TLS posture toward the
	// daemon (from --pin-cert/--server-name). They ride every launch so the
	// daraja it spawns — and the per-child socket that daraja serves for a
	// script child — verifies the SAME listener the executor itself does, by
	// pinned fingerprint rather than system roots. Empty means the executor
	// verifies against system roots (or dials a unix socket, where neither
	// applies), and Launch passes nothing on.
	PinCert    string
	ServerName string
}

// launched is one daraja this executor started and is responsible for.
//
// A zero value (nil cmd) is a LAUNCH CLAIM in flight: Launch inserts it under
// the dup-check lock before cmd.Start and swaps in the real entry afterwards.
// Every reader must treat nil cmd as "nothing to signal yet" — the pgid field
// is still zero, and kill(-0, ...) targets the caller's own group.
//
// The status pointer is set when the entry is built and never re-pointed; the
// pointee it names is mutable and guarded by AdminServer.mu.
type launched struct {
	hostExited   atomic.Bool // stop claiming the PGID as soon as Wait returns
	key          launchevidence.Key
	lifeline     *os.File
	proof        *os.File
	launchDigest [sha256.Size]byte
	cmd          *exec.Cmd
	pgid         int
	supDone      chan struct{} // closed when supervise exits
	// stderrDone is closed by the stderr relay once it has finished reading
	// the pipe; supervise waits on it (bounded by stderrDrainGrace) before
	// stamping the record exited, so the tail Status carries is complete at
	// the first running=false the daemon's launch wait acts on.
	stderrDone chan struct{}
	status     *launchRecord
}

// launchRecord is what Status answers from: whether the daraja is still
// running and, once it has exited, its exit code and the last stderrTailMax
// bytes of its stderr. It is created at Launch and OUTLIVES the process —
// unlike the launched entry, which supervise deletes so a recycled pgid is
// never signalled — because the daemon's connect wait polls Status precisely
// when the daraja has died before connecting. A later Launch of the same
// child id replaces the record.
type launchRecord struct {
	running    bool
	exited     bool
	exitCode   int32
	stderrTail []byte
}

// appendStderrLine folds one stderr line into the tail, keeping only the LAST
// stderrTailMax bytes so the tail is bounded no matter how chatty the process.
// The line is sanitised HERE, not at Status read time: ToValidUTF8's
// replacement rune is three bytes where an invalid run may have been one, so
// sanitising only after the byte-offset cut could push the tail past
// stderrTailMax. Caller holds the server lock.
func (r *launchRecord) appendStderrLine(line string) {
	b := append(r.stderrTail, strings.ToValidUTF8(line, "")...)
	b = append(b, '\n')
	if len(b) > stderrTailMax {
		b = b[len(b)-stderrTailMax:]
		// The byte-offset cut can land mid-rune and leave the tail starting
		// on a continuation byte. Skip to the next rune start: at most three
		// bytes are dropped, and the tail stays valid UTF-8 without growing.
		for len(b) > 0 && !utf8.RuneStart(b[0]) {
			b = b[1:]
		}
	}
	r.stderrTail = b
}

// AdminServer launches, supervises and reaps darajas.
//
// It tracks what it launched because a process group id is RECYCLED once its
// group empties: signalling a number a peer handed us could reach an unrelated
// group. Reap therefore takes a child_id and resolves the pgid here.
type AdminServer struct {
	opts AdminOptions

	mu            sync.Mutex
	m             map[string]*launched
	closing       bool
	closeTimedOut bool
	starting      sync.WaitGroup
	// records answers Status: one per child id ever launched here, keyed by
	// child id, surviving the process's exit (see launchRecord). Only Launch
	// writes a key; supervise and the stderr relay mutate a record's fields.
	records        map[string]*launchRecord
	reapedLaunches map[launchevidence.Key]struct{}
	// supDoneChannels is every LIVE supervise goroutine's done channel,
	// appended at launch. The a.m entry is deleted by supervise right after
	// Wait, so the map can no longer serve the join that Close needs; this
	// slice can. supervise removes its own entry when it closes its channel,
	// so the slice holds only channels still worth waiting on.
	supDoneChannels []chan struct{}
	// listSem bounds the claude tool listings running on this machine at
	// once: each one starts a Claude Code process, and listing several
	// children must not fork a tree of them.
	listSem chan struct{}
}

// maxClaudeListings is how many ListClaudeTools runs may overlap on one
// executor. A wider one waits for a slot rather than being refused: the
// listing is read-only and the daemon asked for it.
const maxClaudeListings = 2

func NewAdminServer(o AdminOptions) *AdminServer {
	reaped := make(map[launchevidence.Key]struct{})
	if o.LaunchDir != "" {
		reaped = sweepLaunches(o.LaunchDir)
	}
	return &AdminServer{opts: o, m: map[string]*launched{}, records: map[string]*launchRecord{}, reapedLaunches: reaped, listSem: make(chan struct{}, maxClaudeListings)}
}

// environBase is the environment a launched child inherits from this process
// (before the per-child scrub and additions): the pinned snapshot when
// AdminOptions.Env carries one, else the process environment at launch time.
func (o AdminOptions) environBase() []string {
	if o.Env != nil {
		return o.Env
	}
	return os.Environ()
}

func (a *AdminServer) Routes() (string, http.Handler) {
	return adminpbconnect.NewAdminServiceHandler(a)
}

// Close seals admission, gives admitted Launch handlers a bounded time to
// register supervise, then reaps the Hosts. A slow pre-Start claim cannot
// leave a live lifeline behind when executor serve releases its flock.
func (a *AdminServer) Close() { a.closeWithStartGrace(2 * time.Second) }

func (a *AdminServer) closeWithStartGrace(grace time.Duration) {
	a.mu.Lock()
	a.closing = true
	a.mu.Unlock()
	joined := make(chan struct{})
	go func() { a.starting.Wait(); close(joined) }()
	timer := time.NewTimer(grace)
	defer timer.Stop()
	timedOut := false
	select {
	case <-joined:
	case <-timer.C:
		timedOut = true
		slog.Warn("admin: in-flight daraja launch did not settle before close")
	}
	a.mu.Lock()
	a.closeTimedOut = timedOut
	ids := make([]string, 0, len(a.m))
	for id, l := range a.m {
		if l.cmd != nil {
			ids = append(ids, id)
		} else if l.lifeline != nil {
			// It cannot be inherited or reopened by the pending Start. The Host
			// will see EOF even if Start eventually succeeds.
			_ = l.lifeline.Close()
		}
	}
	a.mu.Unlock()
	for _, id := range ids {
		a.reap(id, defaultReapGrace)
	}
	a.waitSupervise()
}

func (a *AdminServer) Launch(
	ctx context.Context, req *connect.Request[adminpb.LaunchRequest],
) (*connect.Response[adminpb.LaunchResponse], error) {
	childID := req.Msg.GetChildId()
	if childID == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("child_id is required"))
	}
	kind, err := a.kindFor(req.Msg.GetSpec())
	if err != nil {
		return nil, err
	}

	// A script launch is resolved BEFORE the claim is taken: the executor
	// reads its own synced cache here (interpreter, script path, PYTHONPATH),
	// and a name the cache does not hold is refused with nothing started and
	// no claim left behind — the same "a refusal must leave nothing running"
	// ordering the daemon-side spawn path enforces.
	var script scriptLaunch
	if sp := req.Msg.GetSpec().GetScript(); kind == "script" {
		script, err = resolveScriptLaunch(sp)
		if err != nil {
			return nil, connect.NewError(connect.CodeFailedPrecondition,
				fmt.Errorf("cannot host script child %s: %w", childID, err))
		}
	}
	// A script resolved out of a repo checkout holds that commit's flock. The
	// CHILD inherits it (ExtraFiles, below) and the parent's copy is closed as
	// soon as the child holds one; every refusal between here and the start
	// releases it, so a failed launch leaves no lock behind.
	if script.hold != nil {
		defer script.hold.Close()
	}

	a.mu.Lock()
	if a.closing {
		a.mu.Unlock()
		return nil, connect.NewError(connect.CodeUnavailable, errors.New("executor is closing"))
	}
	if _, dup := a.m[childID]; dup {
		a.mu.Unlock()
		return nil, connect.NewError(connect.CodeAlreadyExists,
			fmt.Errorf("child %s is already hosted here", childID))
	}
	// Claim the slot BEFORE starting the process. The dup check and the insert
	// used to be two separate lock acquisitions, so two concurrent Launches of
	// one child could both pass, both start a daraja, and the second's insert
	// would overwrite the first — leaving the first daraja running untracked
	// (Close would never signal it) while its supervise unlinked the second's
	// live socket. The claim makes the second Launch see AlreadyExists.
	digest := sha256.Sum256([]byte(req.Msg.GetTicket()))
	var key launchevidence.Key
	if kind == "claude" {
		key = launchevidence.Key{ChildID: childID, LaunchID: req.Msg.GetLaunchId()}
		if key.Valid() {
			delete(a.reapedLaunches, key)
		}
	}
	claim := &launched{launchDigest: digest, key: key}
	a.m[childID] = claim
	a.starting.Add(1)
	a.mu.Unlock()
	defer a.starting.Done()

	c := req.Msg.GetSpec().GetClaude()
	argv := []string{
		"daraja", "serve",
	}
	// Prefer THIS executor's own, already-working connect target over the
	// request's dial_addr — see AdminOptions.ConnectAddr's doc comment for
	// why the daemon's guess can be wrong (a bind address, not necessarily a
	// reachable one) while this executor's is proven, right now, to work.
	switch {
	case a.opts.ConnectSocket != "":
		argv = append(argv, "--connect-socket", a.opts.ConnectSocket)
	case a.opts.ConnectAddr != "":
		argv = append(argv, "--connect", a.opts.ConnectAddr)
	default:
		// Fallback for an executor built before ConnectAddr/ConnectSocket
		// existed: trust the daemon's dial_addr, path-shaped or not.
		if addr := req.Msg.GetDialAddr(); addr != "" {
			if len(addr) > 0 && addr[0] == '/' {
				argv = append(argv, "--connect-socket", addr)
			} else {
				argv = append(argv, "--connect", addr)
			}
		}
	}
	// The pinned certificate rides to daraja, for BOTH of its outbound
	// channels: its own reverse dial and the per-child socket's proxy to the
	// daemon's face. An executor that pins its own connection must not launch
	// children that verify the same listener against the system roots instead
	// — a self-signed or internal-CA daemon would fail exactly the children
	// whose host was configured to trust it.
	if a.opts.PinCert != "" {
		argv = append(argv, "--pin-cert", a.opts.PinCert)
	}
	if a.opts.ServerName != "" {
		argv = append(argv, "--server-name", a.opts.ServerName)
	}
	argv = append(argv, "--child-id", childID)
	argv = append(argv, "--cwd", req.Msg.GetCwd())
	argv = append(argv, "--kind", kind)
	switch kind {
	case "claude":
		argv = append(argv, "--binary", a.opts.ChildBinary)
		if c.GetModel() != "" {
			argv = append(argv, "--model", c.GetModel())
		}
		if c.GetResumeSession() != "" {
			argv = append(argv, "--resume", c.GetResumeSession())
		}
		if c.GetPermissionMode() != "" {
			argv = append(argv, "--permission-mode", c.GetPermissionMode())
		}
		// Prefer THIS executor's own resolved proxy URL over the request's
		// proxy_url — same rationale as ConnectAddr: the daemon's proxy_url is
		// derived from its own bind address, which is not necessarily reachable
		// from this executor's machine. Empty means no profile was configured
		// (or resolution failed) — then fall back to the request's value.
		proxyURL := c.GetProxyUrl()
		if a.opts.ProxyURL != "" {
			proxyURL = a.opts.ProxyURL
		}
		if proxyURL != "" {
			argv = append(argv, "--proxy-url", proxyURL)
		}
		if c.GetPassthroughAuth() {
			argv = append(argv, "--passthrough")
		}
		if c.GetAutoCompactWindow() > 0 {
			argv = append(argv, "--auto-compact-window", strconv.Itoa(int(c.GetAutoCompactWindow())))
		}
		if c.GetRecordRequests() {
			argv = append(argv, "--record-requests")
		}
		// The workspace-tools mode shapes the grandchild's argv (the disallow list
		// and the coordination paragraph), so it must cross this hop: daraja serve
		// rebuilds that argv on every Restart. Not a secret, so argv is fine —
		// unlike the proxy and MCP credentials below.
		if w := c.GetWorkspaceTools(); w != "" {
			argv = append(argv, "--workspace-tools", w)
		}
		// The resolved claude tool selection is argv-shaped for the grandchild
		// (--tools=, --strict-mcp-config and the disallowed names) and crosses
		// this hop as one JSON flag, absent when nothing was resolved.
		if ts := c.GetToolSelection(); ts != nil {
			raw, jerr := json.Marshal(daraja.ToolSelectionFromProto(ts))
			if jerr != nil {
				a.mu.Lock()
				if a.m[childID] == claim {
					delete(a.m, childID)
				}
				a.mu.Unlock()
				return nil, connect.NewError(connect.CodeInternal,
					fmt.Errorf("executor: encode claude tool selection: %w", jerr))
			}
			argv = append(argv, "--tool-selection", string(raw))
		}
		// The user MCP server names the child's injected config points at. Only
		// the normalized names cross this hop; nothing else about a server
		// (URL, headers, argv) may, and names are not secrets, so argv is fine.
		for _, name := range c.GetMcpServers() {
			argv = append(argv, "--mcp-server", name)
		}
		if c.GetAppendSystemPrompt() != "" {
			// The appendix must never ride THIS host process's argv, which ps on
			// the executor machine exposes world-readable: stage it to a
			// content-addressed file and hand daraja serve the path. daraja serve
			// reads the file back into its ChildSpec (cmd/rafiki/cmd_daraja.go)
			// and the host restages the same bytes to the identical path for the
			// claude grandchild, so the text stays off every argv here.
			path, werr := promptfile.Write(promptfile.Dir(), ".md", c.GetAppendSystemPrompt())
			if werr != nil {
				// Release the claim taken above: a failed stage must not leave a
				// slot that refuses every later Launch of this child with
				// AlreadyExists.
				a.mu.Lock()
				if a.m[childID] == claim {
					delete(a.m, childID)
				}
				a.mu.Unlock()
				return nil, connect.NewError(connect.CodeInternal,
					fmt.Errorf("executor: stage launch prompt: %w", werr))
			}
			argv = append(argv, "--append-system-prompt-file", path)
		}
		// ExtraArgs are the operator escape hatch and carry no serve-side flag of
		// their own: they are appended verbatim after a bare "--" separator, which
		// pflag treats as the end of flags — runDarajaServe receives them as
		// positional args and they land in HostOptions.Spec.ExtraArgs
		// (claudeargv.Params.ExtraArgs, appended last so they can override
		// anything). Without the separator a flag-shaped extra ("--model", "x")
		// would be parsed as a SERVE flag — mangling the mapped --model above or
		// dying on an unknown flag — instead of surviving into the child's argv.
		if len(c.GetExtraArgs()) > 0 {
			argv = append(argv, "--")
			argv = append(argv, c.GetExtraArgs()...)
		}
	case "script":
		// The RESOLVED script: the interpreter is the binary daraja runs; the
		// script path and the spec's own args are positionals, so a flag-shaped
		// script argument cannot be eaten by pflag. PYTHONPATH and the forwarded
		// environment ride the daraja process's environment (below), never argv.
		argv = append(argv, "--binary", script.interpreter)
		argv = append(argv, "--")
		argv = append(argv, script.argv...)
	}

	// The ticket is one-shot auth for the daraja's reverse dial. It must not
	// travel in argv because every process on the machine can read it via ps —
	// set it in the child's environment instead. Replaced by a credential on
	// first successful connection. The proxy token gets the SAME treatment and for
	// the same reason: it authenticates this child's traffic to rafiki's
	// proxy, and ps is world-readable. The per-child MCP secret gets the same
	// treatment too: runDarajaServe reads it back out of this process's
	// environment and proxyenv renders it as the child's RAFIKI_MCP_TOKEN,
	// where the injected --mcp-config's ${RAFIKI_MCP_TOKEN} placeholder
	// expands — never argv.
	envVars := []string{
		"RAFIKI_DARAJA_TICKET=" + req.Msg.GetTicket(),
	}
	// The script's launch environment: the per-child secret (env, never argv
	// — same treatment as every other rafiki credential), then the forwarded
	// environment in a deterministic order, then the resolved PYTHONPATH.
	// Each name is scrubbed from the inherited environ below, so every one of
	// them appears AT MOST ONCE with THIS spec's value, independent of
	// os/exec's duplicate handling.
	var scrubNames []string
	if sp := req.Msg.GetSpec().GetScript(); kind == "script" && sp != nil {
		if sec := sp.GetChildSecret(); sec != "" {
			envVars = append(envVars, "RAFIKI_CHILD_SECRET="+sec)
		}
		// Same strip rule the daemon applied before sending (a forwarded
		// credential must not resurrect what the strip removed) and the
		// script child's env build applies a third time. Sorted for a
		// deterministic environ: the launch payload is a map.
		keys := make([]string, 0, len(sp.GetEnv()))
		for k := range sp.GetEnv() {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			if k == "" || child.ScriptEnvStripped(k) {
				continue
			}
			envVars = append(envVars, k+"="+sp.GetEnv()[k])
			scrubNames = append(scrubNames, k)
		}
		if script.pythonPath != "" {
			envVars = append(envVars, "PYTHONPATH="+script.pythonPath)
			scrubNames = append(scrubNames, "PYTHONPATH")
		}
	}
	if kind == "claude" {
		// Unconditional for claude, exactly as before this wave: a spec without
		// a token yields one EMPTY-valued entry (never a stale inherited copy),
		// and ClaudeEnv reads the empty as "no proxy credential".
		envVars = append(envVars, "RAFIKI_DARAJA_PROXY_TOKEN="+c.GetProxyToken())
		if mcpToken := c.GetMcpToken(); mcpToken != "" {
			envVars = append(envVars, "RAFIKI_MCP_TOKEN="+mcpToken)
		}
		// The claude child's own id, for `rafikid agent --ref` and anything
		// else in its shells that wants to correlate. Scrubbed from the
		// inherited environ so the executor's own copy never shadows it.
		envVars = append(envVars, "RAFIKI_CHILD_ID="+childID)
		scrubNames = append(scrubNames, "RAFIKI_CHILD_ID")
	}

	cmd := exec.Command(a.opts.SelfBinary, argv...)
	// A script child runs out of a per-commit repo checkout, and the hold it
	// was resolved under must outlive this launch: handing the descriptor to
	// the child (ExtraFiles starts at fd 3) keeps the shared lock held for as
	// long as the child runs, even if this executor is killed in between. The
	// sweeper's exclusive probe then fails, so the commit directory — and the
	// venv the child is running from — stays on disk.
	if script.hold != nil {
		cmd.ExtraFiles = []*os.File{script.hold}
	}
	// Scrub inherited copies of every credential name this Launch manages
	// (plus PYTHONPATH and the forwarded names, which must also appear exactly
	// once with THIS launch's value) BEFORE the fresh values are appended, so
	// the launched environ carries each name AT MOST ONCE and always with
	// THIS spec's value. Note this is an explicit invariant, not a shadowing
	// fix: os/exec dedups the child environ keeping the LAST duplicate
	// (exec.environs), so the appended fresh value would win even without the
	// scrub — but that is an accident of Cmd internals and append order, not a
	// contract; the scrub makes the single-entry/fresh property hold
	// regardless of how the child environ is built or which environ reader
	// (Go os.Getenv, libc getenv) runs, and it is what makes the
	// spec-without-a-token case safe: a stale inherited copy is DROPPED, not
	// overridden, so a spec without a token yields no entry at all rather than
	// leaking the executor's own stale copy as if it had been minted. All the
	// rafiki credentials are credentials whose inherited copies are stale by
	// definition — this executor's copy belongs to whatever process launched
	// IT. Everything else (PATH, HOME, ...) passes through unchanged.
	cmd.Env = scrubEnvNames(append(scrubEnvNames(scrubRafikiCredentialEnv(a.opts.environBase()), scrubNames...), envVars...),
		launchevidence.ControlEnv, launchevidence.IDEnv, launchevidence.DirEnv)
	var pipes launchControlPipes
	if kind == "claude" && key.Valid() {
		if err := pipes.open(); err != nil {
			// Never hand a Host a durable PID path unless it also has a lifeline.
			slog.Warn("admin: cannot attach Claude launch control", "launchID", key.LaunchID, "error", err)
		} else {
			defer pipes.closeHostEnds()
			cmd.ExtraFiles = []*os.File{pipes.lifeR, pipes.proofW}
			cmd.Env = append(cmd.Env, launchevidence.ControlEnv+"=3,4", launchevidence.IDEnv+"="+key.LaunchID,
				launchevidence.DirEnv+"="+a.opts.LaunchDir)
		}
	}
	// daraja LEADS a new group and its claude joins it, so this pgid is the one
	// handle that reaches the whole child — and keeps reaching claude after a
	// SIGKILLed daraja orphans it to launchd. Without Setpgid, daraja would sit
	// in the EXECUTOR's group and a reap would signal the executor itself.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}

	// Unset Stdout/Stderr route to /dev/null, which silently swallowed daraja's
	// own diagnostic output — including the connection-failure reason it logs
	// on exit — leaving an operator with no way to tell why a launch failed.
	//
	// The pipe is built by hand rather than via cmd.StderrPipe: os/exec's Wait
	// closes a StderrPipe's reader once the process exits, which can discard
	// unread final lines and makes the exit stamp race the relay. With an
	// explicit pipe the parent closes its write end right after Start (the
	// child holds its own), Wait never touches the read end, and supervise
	// decides when the tail has drained — see stderrDrainGrace.
	stderrR, stderrW, err := os.Pipe()
	if err != nil {
		pipes.closeSupervisorEnds()
		a.mu.Lock()
		if a.m[childID] == claim {
			delete(a.m, childID)
		}
		a.mu.Unlock()
		return nil, connect.NewError(connect.CodeInternal, fmt.Errorf("daraja stderr pipe: %w", err))
	}
	cmd.Stderr = stderrW

	a.mu.Lock()
	if a.closing {
		delete(a.m, childID)
		a.mu.Unlock()
		pipes.closeSupervisorEnds()
		stderrR.Close()
		stderrW.Close()
		return nil, connect.NewError(connect.CodeUnavailable, errors.New("executor is closing"))
	}
	claim.lifeline = pipes.lifeW
	a.mu.Unlock()

	if err := cmd.Start(); err != nil {
		pipes.closeSupervisorEnds()
		// Release the claim: the slot must not outlive a failed start, or every
		// later Launch of this child is refused with AlreadyExists forever.
		stderrR.Close()
		stderrW.Close()
		a.mu.Lock()
		if a.m[childID] == claim {
			delete(a.m, childID)
		}
		a.mu.Unlock()
		return nil, connect.NewError(connect.CodeInternal, fmt.Errorf("start daraja: %w", err))
	}
	// The child now holds its own copy of the write end — and so does anything
	// IT spawns, stderr being inherited, which is why EOF can lag the daraja's
	// death. The parent's copy must go now: held open, it would keep the read
	// end from ever reaching EOF.
	stderrW.Close()
	pipes.closeHostEnds()
	// Same for the repo hold: the child inherited it at Start, so the
	// parent's copy goes now and the lock lasts exactly as long as the child
	// does.
	if script.hold != nil {
		script.hold.Close()
	}

	pid := cmd.Process.Pid
	rec := &launchRecord{running: true}
	stderrDone := make(chan struct{})
	go a.logDarajaStderr(rec, childID, stderrR, stderrDone)

	// Swap the claim for the real entry. The entry is fully built BEFORE it
	// enters the map and is never mutated after, so reap's read of l.pgid
	// outside the lock is race-free; overwriting is safe because the claim
	// itself is what blocked any other claimant to this childID. The record
	// replaces any left by an earlier daraja of this child id: Status must
	// describe the daraja that is alive NOW.
	done := make(chan struct{})
	l := &launched{key: key, lifeline: pipes.lifeW, proof: pipes.proofR, launchDigest: digest, cmd: cmd, pgid: pid, supDone: done, status: rec, stderrDone: stderrDone}
	a.mu.Lock()
	closing := a.closeTimedOut
	a.m[childID] = l
	a.records[childID] = rec
	a.supDoneChannels = append(a.supDoneChannels, done)
	a.mu.Unlock()

	go a.supervise(childID, l)
	if closing {
		// A close whose bounded join already elapsed might not have seen the
		// real Host entry. Stop this exact launch even without a lifeline.
		a.reapMatching(childID, defaultReapGrace, digest[:])
		return nil, connect.NewError(connect.CodeUnavailable, errors.New("executor closed during launch"))
	}

	slog.Info("admin: launched daraja", "childID", childID, "pid", pid, "pgid", pid)
	return connect.NewResponse(&adminpb.LaunchResponse{
		Pid:  int32(pid),
		Pgid: int32(pid),
	}), nil
}

// rafikiCredentialEnvNames are the environment variables Launch itself
// manages for the daraja it spawns. Any copy inherited from the executor's
// own environment is stale by definition — it belongs to whatever process
// launched this executor — and, because environ lookups take the first
// match, would shadow the fresh per-child value.
var rafikiCredentialEnvNames = []string{
	"RAFIKI_DARAJA_TICKET",
	"RAFIKI_DARAJA_PROXY_TOKEN",
	"RAFIKI_MCP_TOKEN",
	// The per-child Connect secret a script launch carries (the executor's
	// childsock proxy injects it; the script itself never sees it). Same
	// rule as the three above: env only, one entry, never a stale copy.
	"RAFIKI_CHILD_SECRET",
}

// scrubEnvNames returns environ without any entry whose key is one of names,
// passing everything else through unchanged. The generalization of
// scrubRafikiCredentialEnv, for the launch-managed names beyond the
// credential set: PYTHONPATH and the forwarded environment, which must
// appear exactly once with THIS launch's value.
func scrubEnvNames(environ []string, names ...string) []string {
	if len(names) == 0 {
		return environ
	}
	kept := make([]string, 0, len(environ))
	for _, kv := range environ {
		if key, _, _ := strings.Cut(kv, "="); slices.Contains(names, key) {
			continue
		}
		kept = append(kept, kv)
	}
	return kept
}

// scrubRafikiCredentialEnv drops every rafikiCredentialEnvNames entry, passing
// everything else (PATH, HOME, ...) through unchanged.
func scrubRafikiCredentialEnv(environ []string) []string {
	return scrubEnvNames(environ, rafikiCredentialEnvNames...)
}

// scriptEnvNameStripped reports whether a variable name carries one of the
// prefixes a script child's environment is stripped of. The single definition
// lives in pkg/child (ScriptEnvStripPrefixes) — the daemon-side build, this
// launch payload check, and the daraja host's own env build all apply the
// same rule, and a credential that survives any one plane is out. The daemon
// already applied it before sending; this check is defense in depth.

// Reap ends one launched daraja and its child, on demand.
func (a *AdminServer) Reap(
	ctx context.Context, req *connect.Request[adminpb.ReapRequest],
) (*connect.Response[adminpb.ReapResponse], error) {
	if g := req.Msg.GetGrace(); g != nil {
		if err := g.CheckValid(); err != nil {
			return nil, connect.NewError(connect.CodeInvalidArgument, err)
		}
	}
	grace := req.Msg.GetGrace().AsDuration()
	if grace <= 0 {
		grace = defaultReapGrace
	}
	return connect.NewResponse(&adminpb.ReapResponse{
		Reaped: a.reap(req.Msg.GetChildId(), grace),
	}), nil
}

// ReapLaunch never falls back to child-ID-only reaping: a replacement may
// already own that ID by the time the request reaches the executor.
func (a *AdminServer) ReapLaunch(ctx context.Context, req *connect.Request[adminpb.ReapLaunchRequest]) (*connect.Response[adminpb.ReapResponse], error) {
	if len(req.Msg.GetLaunchDigest()) != sha256.Size {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("launch_digest must be a SHA-256 digest"))
	}
	return connect.NewResponse(&adminpb.ReapResponse{Reaped: a.reapMatching(req.Msg.GetChildId(), defaultReapGrace, req.Msg.GetLaunchDigest())}), nil
}

// reap signals the child's process group: SIGTERM, wait out grace, then
// SIGKILL. It mirrors daraja's own stopLocked rather than inventing a second
// escalation policy.
//
// It resolves the pgid from this executor's own launch table and never from the
// request, because a pgid is recycled once its group empties — signalling a
// number a peer supplied could reach an unrelated group. An unknown child_id is
// not an error: reaping something already gone is the normal case.
func (a *AdminServer) reap(childID string, grace time.Duration) bool {
	return a.reapMatching(childID, grace, nil)
}

func (a *AdminServer) reapMatching(childID string, grace time.Duration, digest []byte) bool {
	a.mu.Lock()
	l := a.m[childID]
	a.mu.Unlock()
	if l == nil || l.hostExited.Load() || (digest != nil && !slices.Equal(digest, l.launchDigest[:])) {
		return false
	}
	// A nil cmd is a launch claim still in flight (see Launch): its pgid is
	// the zero value, and kill(-0, ...) would signal this process's OWN group —
	// never signal it. Close and Reap both arrive here; refusing is the honest
	// answer (nothing has been signalled) and the in-flight launch either
	// fills its entry moments later or fails and releases the claim.
	if l.cmd == nil {
		slog.Warn("admin: reap arrived while the launch was still in flight; nothing signalled",
			"childID", childID)
		return false
	}
	// Return only once supervise has released the slot, so a Launch of the
	// same child issued right after Reap is not refused with AlreadyExists.
	defer func() {
		select {
		case <-l.supDone:
		case <-time.After(grace):
		}
	}()

	if err := syscall.Kill(-l.pgid, syscall.SIGTERM); err != nil && !errors.Is(err, syscall.ESRCH) {
		slog.Warn("admin: SIGTERM to child group failed", "childID", childID, "pgid", l.pgid, "error", err)
	}

	deadline := time.Now().Add(grace)
	for time.Now().Before(deadline) {
		if err := syscall.Kill(-l.pgid, 0); errors.Is(err, syscall.ESRCH) {
			slog.Info("admin: child group ended on SIGTERM", "childID", childID, "pgid", l.pgid)
			return true
		}
		time.Sleep(20 * time.Millisecond)
	}

	slog.Warn("admin: child group outlived its grace; escalating", "childID", childID, "pgid", l.pgid)
	if err := syscall.Kill(-l.pgid, syscall.SIGKILL); err != nil && !errors.Is(err, syscall.ESRCH) {
		slog.Error("admin: SIGKILL to child group failed", "childID", childID, "pgid", l.pgid, "error", err)
	}
	return true
}

// supervise waits on daraja, which is this process's DIRECT child, so it never
// zombies and its exit is logged. The exit is also recorded on the launch
// record, where Status reads it.
//
// It cannot wait on claude: darwin has no PR_SET_CHILD_SUBREAPER, so a claude
// orphaned by a SIGKILLed daraja reparents to launchd rather than here. The
// process group is what covers that case, not this goroutine.
func (a *AdminServer) supervise(childID string, l *launched) {
	err := l.cmd.Wait()
	l.hostExited.Store(true)
	code := l.cmd.ProcessState.ExitCode()
	slog.Info("admin: daraja exited", "childID", childID, "pid", l.pgid, "exitCode", code, "error", err)

	// Stop claiming the PGID immediately, but reserve the launch slot until
	// its private proof (if any) is published. Do not hold the global mutex
	// over the read or file removal. The later Status stamp targets this
	// launch's record pointer, never a successor's record.
	if l.collectTerminalWitness() {
		a.mu.Lock()
		a.reapedLaunches[l.key] = struct{}{}
		a.mu.Unlock()
		forgetRecord(a.opts.LaunchDir, l.key)
	}
	a.mu.Lock()
	if a.m[childID] == l {
		delete(a.m, childID)
	}
	a.mu.Unlock()

	// Let the stderr relay drain before stamping. The daemon's launch wait
	// fails fast on the FIRST Status that reports running=false, so a record
	// stamped while the relay still has the daraja's last lines unread makes
	// the fail-fast error carry an empty or truncated tail — exactly the
	// diagnostics the tail exists to carry. stderrDone closes at the relay's
	// EOF; the bound covers the daraja's claude inheriting the write end and
	// holding EOF off past the daraja's own death (stderrDrainGrace).
	select {
	case <-l.stderrDone:
	case <-time.After(stderrDrainGrace):
	}

	a.mu.Lock()
	if rec := l.status; rec != nil {
		rec.running = false
		rec.exited = true
		rec.exitCode = int32(code)
	}
	// Close this goroutine's done before dropping the lock, so the prune and
	// the close are atomic with respect to waitSupervise's copy: nothing
	// observes a closed channel that is still in the join slice, and the
	// slice holds only channels a joiner could still be waiting on rather
	// than one entry per launch for the executor's lifetime.
	for i, d := range a.supDoneChannels {
		if d == l.supDone {
			a.supDoneChannels = append(a.supDoneChannels[:i], a.supDoneChannels[i+1:]...)
			break
		}
	}
	close(l.supDone)
	a.mu.Unlock()
}

// waitSupervise blocks until every supervise goroutine has exited.
// Called by Close after all reaps have been issued; joins goroutines that hold
// no locks, so they complete promptly. The channels are snapshotted under the
// lock and waited on outside it: a supervise draining stderr may take up to
// stderrDrainGrace, and holding the lock that long would block a concurrent
// Launch or Status for the whole wait.
func (a *AdminServer) waitSupervise() {
	a.mu.Lock()
	dones := append([]chan struct{}(nil), a.supDoneChannels...)
	a.mu.Unlock()
	for _, done := range dones {
		if done != nil {
			<-done
		}
	}
}

// kindFor validates the requested kind against the operator's declaration.
// The kind names what daraja hosts, and the operator's --launch list is the
// whole declaration: a machine that never volunteered to host children must
// refuse even a well-formed request.
func (a *AdminServer) kindFor(spec *darajapb.ChildSpec) (string, error) {
	var kind string
	switch spec.GetKind() {
	case darajapb.Kind_KIND_CLAUDE:
		kind = "claude"
	case darajapb.Kind_KIND_SCRIPT:
		kind = "script"
	default:
		return "", connect.NewError(connect.CodeInvalidArgument,
			fmt.Errorf("unsupported child kind %v", spec.GetKind()))
	}
	if !slices.Contains(a.opts.LaunchKinds, kind) {
		return "", connect.NewError(connect.CodeFailedPrecondition,
			fmt.Errorf("this executor does not host %q; start it with --launch %s", kind, kind))
	}
	return kind, nil
}

// logDarajaStderr relays a launched daraja's stderr into the executor's own
// log, line by line, so its connection-failure diagnostics reach an operator
// instead of /dev/null, and folds each line into the launch record's tail so
// Status can carry the same diagnostics back to the daemon. Ends at EOF —
// the process exited and nothing in its group still holds the write end — or
// on a read error, closing done either way so supervise stops waiting on the
// drain.
func (a *AdminServer) logDarajaStderr(rec *launchRecord, childID string, stderr io.ReadCloser, done chan<- struct{}) {
	defer close(done)
	defer stderr.Close()
	// ReadLine rather than Scanner: a Scanner stops unrecoverably at a line
	// longer than its cap (64 KiB by default) and then nothing drains the
	// pipe — a chatty daraja would block on stderr and neither connect nor
	// exit. ReadLine has no line cap; it hands an oversized line back in
	// buffer-sized fragments, of which the first is kept (truncated) and the
	// rest are discarded so the pipe keeps draining.
	br := bufio.NewReaderSize(stderr, 64<<10)
	for {
		line, isPrefix, err := br.ReadLine()
		if isPrefix {
			// ReadLine's returned buffer is only valid until the NEXT call, and
			// the drain below refills the same buffer — copying the first
			// fragment before draining, capped at the tail bound, is what keeps
			// the kept text the oversized line's actual prefix rather than an
			// aliased mix of later fragments.
			// Capped below stderrTailMax by the marker's own length, so the
			// folded line (" [truncated]" appended below) fits the tail cap
			// whole — appendStderrLine keeps the LAST bytes, and a copy at the
			// full cap would evict the prefix the copy exists to preserve.
			first := append([]byte(nil), line[:min(len(line), stderrTailMax-len(truncateMarker))]...)
			for isPrefix && err == nil {
				_, isPrefix, err = br.ReadLine()
			}
			line = append(first, truncateMarker...)
		}
		if len(line) > 0 {
			slog.Warn("daraja stderr", "childID", childID, "line", string(line))
			a.mu.Lock()
			rec.appendStderrLine(string(line))
			a.mu.Unlock()
		}
		if err != nil {
			if !errors.Is(err, io.EOF) {
				slog.Warn("admin: daraja stderr relay ended", "childID", childID, "error", err)
			}
			return
		}
	}
}

// Status reports whether this executor launched a daraja for a child id and,
// once it has exited, how: the exit code and the tail of its stderr. The
// daemon's launch wait polls it every second so a daraja that dies before its
// reverse dial lands fails the launch at once with the daraja's own
// diagnostics instead of the full timeout.
func (a *AdminServer) Status(
	ctx context.Context, req *connect.Request[adminpb.StatusRequest],
) (*connect.Response[adminpb.StatusResponse], error) {
	a.mu.Lock()
	rec := a.records[req.Msg.GetChildId()]
	resp := &adminpb.StatusResponse{}
	if rec == nil {
		a.mu.Unlock()
		return connect.NewResponse(resp), nil
	}
	resp.Known = true
	resp.Running = rec.running
	if rec.exited {
		code := rec.exitCode
		resp.ExitCode = &code
	}
	// Valid UTF-8 only: the tail rides a proto string. appendStderrLine
	// sanitises at append time, so this is defense in depth for a tail that
	// reached the record any other way.
	resp.StderrTail = strings.ToValidUTF8(string(rec.stderrTail), "\uFFFD")
	a.mu.Unlock()
	return connect.NewResponse(resp), nil
}

// ListClaudeTools lists what Claude Code would load for a claude child on the
// machine it runs on. No model is called: the listing runs Claude Code as a
// managed child against a stand-in API that refuses every request, and only
// tool names, sizes and statuses come back, never a request header or body.
// It refuses FailedPrecondition when this machine does not launch claude, and
// InvalidArgument when the directory does not exist.
func (a *AdminServer) ListClaudeTools(
	ctx context.Context, req *connect.Request[adminpb.ListClaudeToolsRequest],
) (*connect.Response[adminpb.ListClaudeToolsResponse], error) {
	if !slices.Contains(a.opts.LaunchKinds, "claude") {
		return nil, connect.NewError(connect.CodeFailedPrecondition,
			errors.New("this executor does not launch claude; start it with --launch claude"))
	}
	cwd := req.Msg.GetCwd()
	if fi, err := os.Stat(cwd); err != nil || !fi.IsDir() {
		return nil, connect.NewError(connect.CodeInvalidArgument,
			fmt.Errorf("cwd %q is not a directory this executor can list", cwd))
	}
	select {
	case a.listSem <- struct{}{}:
		defer func() { <-a.listSem }()
	case <-ctx.Done():
		// A plain select over ctx.Done() cannot tell a deadline from a cancel;
		// the caller's code must, so a timeout is not reported as a cancel.
		code := connect.CodeCanceled
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			code = connect.CodeDeadlineExceeded
		}
		return nil, connect.NewError(code, ctx.Err())
	}

	// The listing runs with the executor's own base environment minus the
	// credential names a Launch removes, and nothing else: the child's PATH
	// and credential store stay, so a passthrough listing uses the same
	// subscription credential a real child would. ClaudeEnv strips the
	// Anthropic and OpenRouter keys and sets the proxy base URL.
	environ := scrubRafikiCredentialEnv(a.opts.environBase())
	model := req.Msg.GetModel()
	inv, err := claudetools.List(ctx, claudetools.ListOptions{
		Binary: a.opts.ChildBinary,
		Cwd:    cwd,
		Model:  model,
		Env: func(baseURL string) []string {
			env, _ := proxyenv.ClaudeEnv(environ, proxyenv.ClaudeOptions{
				ManagedChild:    true,
				URL:             baseURL,
				Token:           "listing",
				PassthroughAuth: req.Msg.GetPassthroughAuth(),
				Model:           model,
				EagerTools:      true,
			})
			return env
		},
	})
	if err != nil {
		// claudetools.List already prefixes every error with "claude tool
		// listing: "; pass it through rather than doubling the prefix.
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	resp := &adminpb.ListClaudeToolsResponse{
		Servers:  make([]*adminpb.ClaudeMcpServer, 0, len(inv.Servers)),
		Builtins: make([]*adminpb.ClaudeTool, 0, len(inv.Builtins)),
	}
	for _, s := range inv.Servers {
		srv := &adminpb.ClaudeMcpServer{
			Name:   s.Name,
			Status: s.Status,
			Tools:  make([]*adminpb.ClaudeTool, 0, len(s.Tools)),
		}
		for _, t := range s.Tools {
			srv.Tools = append(srv.Tools, &adminpb.ClaudeTool{Name: t.Name, Bytes: t.Bytes})
		}
		resp.Servers = append(resp.Servers, srv)
	}
	for _, t := range inv.Builtins {
		resp.Builtins = append(resp.Builtins, &adminpb.ClaudeTool{Name: t.Name, Bytes: t.Bytes})
	}
	return connect.NewResponse(resp), nil
}
