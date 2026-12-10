//go:build darwin

package main

import (
	"bytes"
	"encoding/xml"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"syscall"
	"text/template"
	"time"

	"go.graveland.dev/rafiki/pkg/paths"
)

// launchdLabel is the service identity: it names the plist, and `launchctl`
// addresses the service by it. It is a constant rather than a literal in each
// call site so the plist path, the load/unload commands and the status query
// cannot drift apart.
const launchdLabel = "dev.graveland.rafiki"

// executorLaunchdLabel names the EXECUTOR's unit. A second label rather than a
// second field on the first: the two are independent services with independent
// lifecycles — an executor is expected to run on machines that host no daemon at
// all — and sharing an identity would make `stop` ambiguous.
const executorLaunchdLabel = "dev.graveland.rafiki-executor"

// executorLaunchdLabelFor is the executor's launchd label for one instance: the
// base label for the default instance (every install that predates instances),
// and "<base>-<instance>" otherwise. Same reasoning as executorUnitName in
// service_linux.go — two instances are two services, and launchctl addresses a
// service by its label.
func executorLaunchdLabelFor(instance string) string {
	if instance == "" || instance == paths.DefaultInstance {
		return executorLaunchdLabel
	}
	return executorLaunchdLabel + "-" + instance
}

// plistTemplate is the launchd property list for the rafiki daemon.
const plistTemplate = `<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
	<key>Label</key>
	<string>{{.Label}}</string>
	<key>ProgramArguments</key>
	<array>
		<string>{{xml .DaemonBinary}}</string>
{{- range .Args}}
		<string>{{xml .}}</string>
{{- end}}
	</array>
	<key>RunAtLoad</key>
	<true/>
	<key>KeepAlive</key>
	<true/>
	<!-- launchd default ExitTimeOut is 20s.  the daemon stops agents in a few
	     seconds; this covers its worst case (20s drain, then pool close). -->
	<key>ExitTimeOut</key>
	<integer>45</integer>
	<key>StandardOutPath</key>
	<string>{{.LogPath}}</string>
	<key>StandardErrorPath</key>
	<string>{{.LogPath}}</string>
	<key>EnvironmentVariables</key>
	<dict>
		<key>HOME</key>
		<string>{{xml .HomeEnv}}</string>
		<key>PATH</key>
		<string>{{xml .PathEnv}}</string>
{{- range .Extra}}
		<key>{{xml .Key}}</key>
		<string>{{xml .Value}}</string>
{{- end}}
	</dict>
</dict>
</plist>
`

type plistData struct {
	serviceSpec
	Label string
	// Extra is ExtraEnv in deterministic order; see sortedEnv.
	Extra []envKV
}

// xmlEscape escapes a value for a plist <string>. text/template does no
// context-aware escaping, and these values are not tame: a postgres DSN
// routinely carries a query string, so "?sslmode=disable&application_name=x"
// would emit a bare ampersand and produce a plist launchd refuses to parse —
// leaving the service uninstallable over the very variable this mechanism
// exists to carry.
func xmlEscape(s string) (string, error) {
	var buf bytes.Buffer
	if err := xml.EscapeText(&buf, []byte(s)); err != nil {
		return "", err
	}
	return buf.String(), nil
}

// renderServiceConfig renders the launchd plist content for the given spec.
func renderServiceConfig(spec serviceSpec, label string) (string, error) {
	tmpl, err := template.New("plist").Funcs(template.FuncMap{"xml": xmlEscape}).Parse(plistTemplate)
	if err != nil {
		return "", err
	}
	var buf bytes.Buffer
	data := plistData{serviceSpec: spec, Label: label, Extra: sortedEnv(spec.ExtraEnv)}
	if err := tmpl.Execute(&buf, data); err != nil {
		return "", err
	}
	return buf.String(), nil
}

type darwinBackend struct {
	// label is the launchd identity: it names the plist and every launchctl
	// target. Held on the backend so the daemon's unit and the executor's are
	// managed by the same code with different identities.
	label string
	// logPath is where this unit's stdout/stderr go. Held per backend so the
	// daemon's log and the executor's do not interleave.
	logPath string
	// restartGrace bounds how long Restart waits after SIGTERM before
	// escalating to SIGKILL. Per-backend rather than one shared constant: the
	// daemon and the executor have very different graceful-shutdown budgets
	// (see the values below), and a grace short enough for one would either
	// truncate the other's in-flight work or make a hung restart wait far
	// longer than it needs to.
	restartGrace time.Duration
}

// daemonRestartGrace matches the plist's own ExitTimeOut. rafikid's drain is
// bounded at 20s (cmd/rafikid/main.go's globalTimeout) and a typical stop takes
// a few seconds; the pool close and broadcast shutdown after it keep the worst
// case under this. Restart owns this timeout directly instead of leaning on
// launchd's enforcement of it, so it must match that number, not a smaller one
// that would SIGKILL a daemon still closing its pool.
const daemonRestartGrace = 45 * time.Second

// executorRestartGrace is far shorter: the executor's own shutdown is bounded
// by AdminServer.Close's sequential per-hosted-child reap (defaultReapGrace,
// 3s each — see pkg/executor/admin.go) plus connection teardown, so a real
// shutdown lands in the single-digit seconds for the common case of a
// handful of hosted children. 30s is a generous margin over that, not an
// attempt to match it exactly.
const executorRestartGrace = 30 * time.Second

func newServiceBackend() serviceBackend {
	return &darwinBackend{label: launchdLabel, logPath: paths.ServiceLogPath(), restartGrace: daemonRestartGrace}
}

// newExecutorServiceBackend manages the executor's unit rather than the daemon's.
func newExecutorServiceBackend() serviceBackend {
	return &darwinBackend{label: executorLaunchdLabelFor(paths.Instance()), logPath: paths.ExecutorServiceLogPath(), restartGrace: executorRestartGrace}
}

func (b *darwinBackend) plistPath() (string, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return "", fmt.Errorf("cannot determine home directory: %w", err)
	}
	return filepath.Join(home, "Library", "LaunchAgents", b.label+".plist"), nil
}

// serviceTarget returns the launchctl service target string (gui/UID/label).
func (b *darwinBackend) serviceTarget() string {
	return fmt.Sprintf("gui/%d/%s", os.Getuid(), b.label)
}

// domainTarget returns the launchctl domain target string (gui/UID).
func (b *darwinBackend) domainTarget() string {
	return fmt.Sprintf("gui/%d", os.Getuid())
}

func (b *darwinBackend) LogPath() string { return b.logPath }

func (b *darwinBackend) Install(spec serviceSpec) error {
	plistPath, err := b.plistPath()
	if err != nil {
		return err
	}

	// Ensure the log directory exists before the daemon tries to write.
	logDir := filepath.Dir(spec.LogPath)
	if err := os.MkdirAll(logDir, 0755); err != nil {
		return fmt.Errorf("create log directory %s: %w", logDir, err)
	}

	content, err := renderServiceConfig(spec, b.label)
	if err != nil {
		return fmt.Errorf("render plist: %w", err)
	}
	if err := os.MkdirAll(filepath.Dir(plistPath), 0755); err != nil {
		return fmt.Errorf("create LaunchAgents directory: %w", err)
	}
	if err := os.WriteFile(plistPath, []byte(content), 0644); err != nil {
		return fmt.Errorf("write plist %s: %w", plistPath, err)
	}

	return b.reload(plistPath)
}

// Repoint swaps the program in the installed plist and reloads the job.
func (b *darwinBackend) Repoint(binary string) error {
	plistPath, err := b.plistPath()
	if err != nil {
		return err
	}
	data, err := os.ReadFile(plistPath)
	if err != nil {
		return fmt.Errorf("read plist %s: %w", plistPath, err)
	}
	updated, ok := replacePlistProgram(data, binary)
	if !ok {
		return fmt.Errorf("plist %s has no ProgramArguments to repoint", plistPath)
	}
	if err := os.WriteFile(plistPath, updated, 0644); err != nil {
		return fmt.Errorf("write plist %s: %w", plistPath, err)
	}
	return b.reload(plistPath)
}

// reload replaces the loaded job with the plist on disk.
func (b *darwinBackend) reload(plistPath string) error {
	// Best-effort bootout before bootstrap. `launchctl bootstrap` fails with
	// "service already loaded" against a job that is already bootstrapped —
	// which is exactly the case on a reinstall — and in that failure it does
	// NOT replace the running job's definition. The subsequent legacy `load`
	// fallback below is also a no-op against an already-loaded job. Without
	// this bootout, `service install` can write a fresh plist to disk while
	// the live launchd job (and every env var it holds — this mechanism
	// exists because RAFIKI_DB used to be one of them) keeps running under
	// the stale one, and `service restart` only kickstarts *within* that
	// stale definition rather than picking up the new one.
	//
	// bootout is ASYNCHRONOUS: it returns before the job is actually gone
	// (the daemon takes ~250ms to shut down its DB pool). A bootstrap issued
	// immediately after can therefore race the still-departing old job and
	// fail — and the legacy `load` fallback below returns exit 0 without
	// having loaded anything, which used to make Install return nil while
	// the service sat completely unloaded. So: if bootout succeeded (or
	// failed ambiguously — anything other than a clean "wasn't loaded"), the
	// job may still be draining and we poll `launchctl print` until it is
	// gone, capped at installPollCap. Skip the poll only on the fast path where bootout
	// itself reports the job was never loaded (a clean machine). Whether or
	// not the cap expires, we always fall through to bootstrap below — never
	// give up and leave the machine unloaded. The real gate is the
	// post-bootstrap verification, not this poll.
	bootoutOut, bootoutErr := runOSCmd("launchctl", "bootout", b.serviceTarget())
	unloadConfirmed := bootoutErr != nil && isServiceNotFoundOutput(bootoutOut) // fast path: never loaded
	if !unloadConfirmed {
		unloadConfirmed = b.waitForUnload()
	}

	// Modern macOS: bootstrap. Fall back to legacy load on older versions.
	bootstrapOut, err := runOSCmd("launchctl", "bootstrap", b.domainTarget(), plistPath)
	bootstrapFailed := err != nil
	if bootstrapFailed {
		bootstrapOut, err = runOSCmd("launchctl", "load", plistPath)
		if err != nil {
			return fmt.Errorf("launchctl bootstrap and legacy load both failed: %s", strings.TrimSpace(bootstrapOut))
		}
	}

	// VERIFY the service is actually loaded. Neither bootstrap's nor the
	// legacy load's exit code is proof: the legacy fallback in particular
	// returns exit 0 without loading anything against a job that failed to
	// bootout in time. Trust launchctl print instead — the exact same
	// not-found detection Status() uses.
	verifyOut, verifyErr := runOSCmd("launchctl", "print", b.serviceTarget())
	if verifyErr != nil && isServiceNotFoundOutput(verifyOut) {
		return fmt.Errorf("service install did not take effect: launchctl print reports the job is not loaded after bootstrap/load (bootstrap output: %s); the rafiki daemon is NOT running — check `launchctl print %s` and retry `rafiki service install`",
			strings.TrimSpace(bootstrapOut), b.serviceTarget())
	}

	// launchctl print reporting "loaded" here is NOT proof the new plist
	// took effect: if the old job was never confirmed unloaded (the poll
	// gave up before seeing it gone) and bootstrap itself failed — meaning
	// we're relying on the legacy load fallback, which lies with exit 0
	// whether or not it loaded anything — what's now "loaded" could equally
	// be the stale job bootout was trying to replace, still running under
	// its old environment. This is gated on the poll result, not on
	// bootstrap failure alone, because a bootstrap failure is also what an
	// older macOS lacking the subcommand looks like, and there the legacy
	// `load` genuinely does the work.
	//
	// That gate is not airtight on such a machine: `bootout`, `bootstrap`
	// and `print` all arrived together in the macOS 10.10 launchctl
	// rewrite, so a launchctl without `bootstrap` has no `print` either —
	// the poll can never confirm anything, and a reinstall there would take
	// this branch and report a false failure. Accepted: Status() already
	// hard-depends on `launchctl print` and is degraded on those machines
	// regardless, so the legacy `load` path is vestigial. If it ever stops
	// being vestigial, gate on a real launchctl-generation probe rather
	// than widening this condition.
	if !unloadConfirmed && bootstrapFailed {
		return fmt.Errorf("service install may not have taken effect: launchctl print now reports the service loaded, but the previous job was never confirmed unloaded within %s and bootstrap failed — this may be the STALE job still running under its old environment, not the plist just written; run `launchctl bootout %s` by hand, confirm with `launchctl print %s` that it is gone, then retry `rafiki service install` (legacy load output: %s)",
			installPollCap, b.serviceTarget(), b.serviceTarget(), strings.TrimSpace(bootstrapOut))
	}
	return nil
}

// sleepFn is time.Sleep, stubbed in tests so the poll below runs instantly.
var sleepFn = time.Sleep

const (
	installPollInterval = 50 * time.Millisecond
	// installPollCap must cover the daemon's whole drain: launchd keeps the old
	// job listed until it exits, up to the plist's ExitTimeOut. A shorter cap
	// bootstraps against the still-departing job and fails with EIO. The poll
	// returns the moment the job is gone, so the common case costs nothing.
	installPollCap = daemonRestartGrace + 5*time.Second
)

// waitForUnload polls `launchctl print` for the service target until it
// reports not-found (the job is gone), or until installPollCap worth of
// attempts is exhausted — whichever comes first. It reports whether the
// unload was confirmed; giving up without confirming is not itself an
// error, since Install always proceeds to bootstrap afterward regardless —
// but the caller uses the confirmation to decide whether a bootstrap
// failure afterward can be trusted to mean anything benign.
func (b *darwinBackend) waitForUnload() (confirmedGone bool) {
	attempts := int(installPollCap / installPollInterval)
	for i := 0; i < attempts; i++ {
		out, err := runOSCmd("launchctl", "print", b.serviceTarget())
		if err != nil && isServiceNotFoundOutput(out) {
			return true
		}
		sleepFn(installPollInterval)
	}
	return false
}

// isServiceNotFoundOutput reports whether launchctl output indicates "no
// such service is loaded", across the various phrasings launchctl uses
// depending on macOS version and which subcommand produced it. Shared by
// Status (interpreting a `print` failure) and Install (polling for a
// bootout to complete) so both trust exactly the same detection.
func isServiceNotFoundOutput(out string) bool {
	outLower := strings.ToLower(out)
	return strings.Contains(outLower, "could not find service") ||
		strings.Contains(outLower, "no such process") ||
		strings.Contains(outLower, "domain does not contain")
}

// Uninstall stops the service and removes its plist, but only once the job
// is CONFIRMED gone — bootout returning is not the same as the process having
// exited (it may be mid-shutdown, draining connections), and deleting the
// plist while the process still runs orphans it entirely: launchd no longer
// tracks it, so it survives with no way to manage it short of finding the PID
// by hand. This is what made `rafiki executor service stop` followed by
// `uninstall` both report success while the executor process outlived both by
// several minutes. If unload can't be confirmed within the poll cap, Uninstall
// returns an error and deliberately leaves the plist in place — a stray
// process with no plist at all is strictly worse than one still nominally
// launchd-managed.
func (b *darwinBackend) Uninstall() error {
	plistPath, err := b.plistPath()
	if err != nil {
		return err
	}

	bootoutOut, bootoutErr := runOSCmd("launchctl", "bootout", b.serviceTarget())
	unloadConfirmed := bootoutErr != nil && isServiceNotFoundOutput(bootoutOut) // fast path: never loaded
	if !unloadConfirmed {
		unloadConfirmed = b.waitForUnload()
	}
	if !unloadConfirmed {
		// Legacy fallback, then give it one more chance to confirm — bootout
		// can fail on older macOS while unload still works.
		_, _ = runOSCmd("launchctl", "unload", plistPath)
		unloadConfirmed = b.waitForUnload()
	}
	if !unloadConfirmed {
		return fmt.Errorf("uninstall: could not confirm %s unloaded within %s — the process may still be running; leaving its plist in place so it stays launchd-managed. Check with `rafiki executor service status` (or `ps`) and retry",
			b.serviceTarget(), installPollCap)
	}

	if err := os.Remove(plistPath); err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("remove plist %s: %w", plistPath, err)
	}
	return nil
}

func (b *darwinBackend) Start() error {
	st, err := b.Status()
	if err != nil {
		return err
	}
	return b.startInstalled(st)
}

func (b *darwinBackend) startInstalled(st serviceStatus) error {
	if !st.Installed {
		return fmt.Errorf("start: %s is not installed", b.label)
	}
	if st.Unloaded {
		plistPath, err := b.plistPath()
		if err != nil {
			return err
		}
		return b.reload(plistPath)
	}
	out, err := runOSCmd("launchctl", "kickstart", b.serviceTarget())
	if err != nil {
		return fmt.Errorf("launchctl kickstart: %s", strings.TrimSpace(out))
	}
	return nil
}

func (b *darwinBackend) Stop() error {
	// A signal alone lets KeepAlive respawn the process. Leave the plist on
	// disk so Start and service refresh still recognize the installation.
	out, err := runOSCmd("launchctl", "bootout", b.serviceTarget())
	if err != nil {
		if isServiceNotFoundOutput(out) {
			return nil
		}
		return fmt.Errorf("launchctl bootout: %w: %s", err, strings.TrimSpace(out))
	}
	if !b.waitForUnload() {
		return fmt.Errorf("stop: could not confirm %s unloaded within %s", b.serviceTarget(), installPollCap)
	}
	return nil
}

// Restart used to go through bootout+bootstrap — unload the job, poll to
// confirm it gone, reload it — replacing an even older `kickstart -k`, which
// sent SIGKILL with no chance to drain. That dance is what Install/Uninstall
// still need, because THEY change the loaded plist and must swap it. A plain
// restart changes no config: the plist's own KeepAlive already means launchd
// relaunches this job whenever its process ends, for any reason, so all
// Restart has to do is end the CURRENT process.
//
// Doing that by unloading and reloading (the old approach) carried a real
// bug: waitForUnload's poll cap (2s) is a confirmation timeout for Install's
// benefit and is unrelated to — and far shorter than — how long a real
// shutdown can take (an executor teardown was observed taking ~10s in
// practice). Restart could give up on that poll, race a bootstrap against
// the still-departing old job, hit "already loaded", fall back to a legacy
// `load` that can report success (exit 0) without loading anything, and end
// up with the job fully unregistered once the original bootout finished on
// its own moments later — exactly what happened once in the field.
//
// Signalling the pid directly sidesteps that class of bug entirely: there is
// no "was it *really* unloaded" ambiguity to race, because Restart never
// unloads the job's registration at all. It owns its own SIGTERM-then-SIGKILL
// grace window (b.restartGrace) instead of leaning on launchd's ExitTimeOut,
// which governs a different actor (bootout/stop) and was never Restart's to
// rely on in the first place.
func (b *darwinBackend) Restart() error {
	before, err := b.Status()
	if err != nil {
		return err
	}
	if !before.Installed {
		return fmt.Errorf("restart: %s is not installed", b.label)
	}
	if before.Unloaded || !before.Running || before.PID <= 0 {
		return b.startInstalled(before)
	}
	if err := terminateGracefully(before.PID, b.restartGrace); err != nil {
		return fmt.Errorf("restart: %w", err)
	}
	return b.waitForRespawn(before.PID)
}

// restartRespawnWait bounds how long Restart waits for launchd's KeepAlive to
// relaunch the job after the old process ends. launchd notices a dead child
// and relaunches near-instantly; the cap only matters if something is
// actually wrong (KeepAlive disabled by hand, a crash-loop throttle, …).
const restartRespawnWait = 10 * time.Second

// waitForRespawn polls Status until a RUNNING instance with a pid different
// from the one Restart just ended appears — proof launchd relaunched the
// job, not just that the old process happens to linger in the process table
// as a not-yet-reaped zombie.
//
// Counts attempts (like waitForUnload) rather than comparing against a
// wall-clock deadline: a deadline check ignores sleepFn's test stub entirely,
// so a test exercising the cap would burn a real 10 seconds spinning instead
// of finishing instantly like every other poll loop in this file.
func (b *darwinBackend) waitForRespawn(oldPID int) error {
	attempts := int(restartRespawnWait / installPollInterval)
	for i := 0; i < attempts; i++ {
		st, err := b.Status()
		if err == nil && st.Running && st.PID > 0 && st.PID != oldPID {
			return nil
		}
		sleepFn(installPollInterval)
	}
	return fmt.Errorf("restart: launchd did not respawn %s within %s; check `launchctl kickstart %s`",
		b.label, restartRespawnWait, b.serviceTarget())
}

// signalProcess sends sig to pid. A package variable — like runOSCmd — so
// tests can fake process liveness (including sig 0, the standard
// does-this-pid-exist probe) without actually spawning and signalling a real
// process.
var signalProcess = func(pid int, sig syscall.Signal) error {
	return syscall.Kill(pid, sig)
}

// pidAlive reports whether pid still exists and is signalable by us. Signal
// 0 sends nothing; the kernel only validates the target.
func pidAlive(pid int) bool {
	return signalProcess(pid, 0) == nil
}

// terminateGracefully sends SIGTERM to pid and waits up to grace for it to
// exit, escalating to SIGKILL — printing a warning, since that means the
// process did not drain in time — if it hasn't. This is exactly the
// SIGTERM-then-SIGKILL policy launchd's own ExitTimeOut enforces for a
// bootout, just owned directly by the caller instead of implied by an
// unrelated action.
//
// Counts attempts rather than comparing against a wall-clock deadline, same
// reasoning as waitForRespawn: it keeps this loop obedient to sleepFn's test
// stub instead of spinning for the real duration of grace.
func terminateGracefully(pid int, grace time.Duration) error {
	if err := signalProcess(pid, syscall.SIGTERM); err != nil && err != syscall.ESRCH {
		return fmt.Errorf("signal pid %d: %w", pid, err)
	}
	attempts := int(grace / installPollInterval)
	for i := 0; i < attempts; i++ {
		if !pidAlive(pid) {
			return nil
		}
		sleepFn(installPollInterval)
	}
	if pidAlive(pid) {
		fmt.Fprintf(os.Stderr, "warning: pid %d did not exit within %s of SIGTERM; sending SIGKILL\n", pid, grace)
		if err := signalProcess(pid, syscall.SIGKILL); err != nil && err != syscall.ESRCH {
			return fmt.Errorf("force-kill pid %d: %w", pid, err)
		}
	}
	return nil
}

// installedBinary reads the program out of the plist on disk, "" if unreadable.
func (b *darwinBackend) installedBinary() string {
	plistPath, err := b.plistPath()
	if err != nil {
		return ""
	}
	data, err := os.ReadFile(plistPath)
	if err != nil {
		return ""
	}
	return plistProgram(data)
}

var launchdPIDRe = regexp.MustCompile(`\bpid\s*=\s*(\d+)`)

func (b *darwinBackend) Status() (serviceStatus, error) {
	out, err := runOSCmd("launchctl", "print", b.serviceTarget())
	if err != nil {
		if isServiceNotFoundOutput(out) {
			if plistPath, perr := b.plistPath(); perr == nil {
				if _, serr := os.Stat(plistPath); serr == nil {
					return serviceStatus{Installed: true, Unloaded: true, Detail: "plist on disk, job not loaded", Binary: b.installedBinary()}, nil
				}
			}
			return serviceStatus{Installed: false}, nil
		}
		// Ambiguous error. Check if the plist file exists to distinguish
		// "installed but not running" from "not installed".
		plistPath, _ := b.plistPath()
		if _, serr := os.Stat(plistPath); serr == nil {
			return serviceStatus{Installed: true, Running: false, Detail: strings.TrimSpace(out), Binary: b.installedBinary()}, nil
		}
		return serviceStatus{}, fmt.Errorf("launchctl print: %w: %s", err, strings.TrimSpace(out))
	}

	st := serviceStatus{Installed: true, Binary: b.installedBinary()}
	if m := launchdPIDRe.FindStringSubmatch(out); m != nil {
		pid, _ := strconv.Atoi(m[1])
		if pid > 0 {
			st.Running = true
			st.PID = pid
		}
	}
	// Trim the detail to a single line summary for the status display.
	for _, line := range strings.Split(out, "\n") {
		line = strings.TrimSpace(line)
		if strings.HasPrefix(line, "state") || strings.HasPrefix(line, "pid") {
			st.Detail += line + " "
		}
	}
	st.Detail = strings.TrimSpace(st.Detail)
	return st, nil
}
