package main

import (
	"context"
	"errors"
	"fmt"
	"html"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"go.graveland.dev/rafiki/pkg/paths"
	"go.graveland.dev/rafiki/pkg/rafikidconfig"
)

// serviceBackend abstracts per-OS service management operations.
type serviceBackend interface {
	Install(spec serviceSpec) error
	Uninstall() error
	Start() error
	Stop() error
	Restart() error
	// Repoint rewrites the installed unit to launch binary instead, keeping its
	// arguments and environment, and reloads it so the running job follows.
	Repoint(binary string) error
	Status() (serviceStatus, error)
	LogPath() string
}

// serviceBackendFor returns the per-OS backend. A var, not a direct call to
// newServiceBackend (which is defined per OS in service_darwin.go /
// service_linux.go / service_unsupported.go), so tests can substitute a stub.
var serviceBackendFor = newServiceBackend

// serviceSpec carries the information needed to write the service unit.
type serviceSpec struct {
	DaemonBinary string
	// Args are the arguments the unit passes to DaemonBinary. Empty for the
	// daemon, which takes none; the executor unit uses them to run
	// `rafiki executor serve --connect …`.
	Args    []string
	PathEnv string
	HomeEnv string
	// LogPath is where the unit sends the daemon's stdout/stderr. Resolved at
	// install time and baked in as an absolute path: launchd and systemd do not
	// inherit the interactive shell's XDG_* variables, so a unit that referenced
	// them would resolve differently from every CLI invocation.
	LogPath string
	// ExtraEnv are the rafiki variables baked into the unit so the daemon sees
	// them. See unitEnvVars.
	ExtraEnv map[string]string
	// SecretEnv are the credentials that must not go in a world-readable unit.
	// `service install` merges them into paths.ServiceEnvFile. See secretEnvVars.
	SecretEnv map[string]string
	// SkippedEnv names variables that were set but could not be represented in
	// a unit file. Reported at install time so they are not lost silently.
	SkippedEnv []string
}

// unitEnvVars are daemon settings safe to bake into a service definition.
// Registered database and proxy settings are installed in rafikid.toml.
// ChildID is not captured: the daemon sets it separately for each child.
var unitEnvVars = []string{
	paths.Socket,
	paths.Instructions,
	paths.SkillsDirsEnv,
	paths.MCPConfig,
	paths.DefaultPreset,
	paths.DefaultLabels,
	paths.EnvFile,
}

// The two third-party credential names. They stay literals rather than moving
// into pkg/paths/envvar.go, whose header states it names the variables rafiki
// owns — these belong to Anthropic and OpenRouter.
const (
	anthropicAPIKeyEnv  = "ANTHROPIC_API_KEY"
	openrouterAPIKeyEnv = "OPENROUTER_API_KEY"
)

// secretEnvVars lists credentials merged into the private service.env, never
// embedded in the world-readable unit. RAFIKI_DB goes in rafikid.toml, with
// any password in service.env as PGPASSWORD.
var secretEnvVars = []string{
	paths.Token,
	anthropicAPIKeyEnv,
	openrouterAPIKeyEnv,
}

// captureDaemonEnv sorts the variables set in environ (in os.Environ "K=V"
// form) into the ones that belong in the unit, the ones that belong in the
// environment file, and the ones it had to skip.
//
// Unset and empty variables are omitted rather than written through.
//
// A unit value containing a newline is skipped, because no unit file can hold
// one: systemd's Environment= is line-based, and a launchd plist would carry it
// but only the systemd side would then be broken — a difference that shows up
// as a service that installs on one platform and not the other. Secrets carry
// no such restriction: MergeEnvFile quotes and escapes, which is what lets a
// newline-bearing value live in service.env at all.
//
// ANTHROPIC_CUSTOM_HEADERS is neither a unitEnvVars nor a secretEnvVars entry
// — install never captures it, from the caller's shell or anywhere else. An
// operator who needs it sets it directly in service.env by hand; see
// .env.example.
func captureDaemonEnv(environ []string) (unit, secret map[string]string, skipped []string) {
	wantUnit := make(map[string]bool, len(unitEnvVars))
	for _, k := range unitEnvVars {
		wantUnit[k] = true
	}
	wantSecret := make(map[string]bool, len(secretEnvVars))
	for _, k := range secretEnvVars {
		wantSecret[k] = true
	}

	unit = make(map[string]string)
	secret = make(map[string]string)
	for _, e := range environ {
		k, v, ok := strings.Cut(e, "=")
		if !ok || v == "" {
			continue
		}
		switch {
		case wantSecret[k]:
			secret[k] = v
		case wantUnit[k]:
			if strings.ContainsAny(v, "\n\r") {
				skipped = append(skipped, k)
				continue
			}
			unit[k] = v
		}
	}
	sort.Strings(skipped)
	return unit, secret, skipped
}

// envKV is one captured variable. Templates render a sorted slice rather than
// ranging a map so that reinstalling with an unchanged environment produces a
// byte-identical unit file instead of one with randomly reordered keys.
type envKV struct{ Key, Value string }

func sortedEnv(m map[string]string) []envKV {
	out := make([]envKV, 0, len(m))
	for k, v := range m {
		out = append(out, envKV{Key: k, Value: v})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key < out[j].Key })
	return out
}

// serviceStatus describes the current state of the installed service.
type serviceStatus struct {
	Installed bool
	Running   bool
	PID       int
	Detail    string
	// Unloaded marks a unit whose definition is on disk but which the service
	// manager has no job for (a reload that failed after the bootout).
	Unloaded bool
	// Binary is the program the installed unit launches ("" when unknown).
	Binary string
}

func newServiceCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:     "service",
		Aliases: []string{"svc"},
		Short:   "Manage the rafiki daemon as a system service",
		Long: `Install, start, stop, and inspect the rafiki daemon as a per-user system service.

On macOS this uses launchd (launchctl); on Linux it uses systemd --user.`,
	}
	cmd.AddCommand(
		newServiceInstallCmd(),
		newServiceUninstallCmd(),
		newServiceStartCmd(),
		newServiceStopCmd(),
		newServiceRestartCmd(),
		newServiceRefreshCmd(),
		newServiceStatusCmd(),
		newServiceLogsCmd(),
		newServiceTailCmd(),
	)
	return cmd
}

func newServiceInstallCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "install",
		Short: "Install and start the rafiki service",
		Args:  cobra.NoArgs,
		RunE:  runServiceInstall,
	}
	cmd.Flags().String("daemon-binary", "", "Path to the rafiki daemon binary (default: auto-detect next to rafiki, then PATH)")
	cmd.Flags().String("path-env", "", "PATH value for the service environment (default: auto-detect)")
	return cmd
}

func newServiceUninstallCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "uninstall",
		Short: "Stop and remove the rafiki service",
		Args:  cobra.NoArgs,
		RunE:  runServiceUninstall,
	}
}

func newServiceStartCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "start",
		Short: "Start the rafiki service",
		Args:  cobra.NoArgs,
		RunE:  runServiceStart,
	}
}

func newServiceStopCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "stop",
		Short: "Stop the rafiki service",
		Args:  cobra.NoArgs,
		RunE:  runServiceStop,
	}
}

func newServiceRestartCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "restart",
		Short: "Restart the rafiki service",
		Args:  cobra.NoArgs,
		RunE:  runServiceRestart,
	}
}

func newServiceStatusCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "status",
		Short: "Show installation and running state of the rafiki service",
		Args:  cobra.NoArgs,
		RunE:  runServiceStatus,
	}
}

func newServiceLogsCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:     "logs",
		Aliases: []string{"log"},
		Short:   "Print the rafiki daemon log and exit",
		Long:    "Print the rafiki daemon log and exit. Use --follow (or `rafiki service tail`) to keep streaming.",
		Args:    cobra.NoArgs,
		RunE:    runServiceLogs,
	}
	cmd.Flags().BoolP("follow", "f", false, "Keep streaming new log output instead of exiting at EOF")
	return cmd
}

func newServiceTailCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "tail",
		Short: "Follow the rafiki daemon log",
		Long:  "Print the rafiki daemon log and keep streaming new output. Equivalent to `rafiki service logs --follow`.",
		Args:  cobra.NoArgs,
		RunE:  runServiceTail,
	}
}

// --- run functions ---

func runServiceInstall(cmd *cobra.Command, _ []string) error {
	daemonBinary, _ := cmd.Flags().GetString("daemon-binary")
	pathEnv, _ := cmd.Flags().GetString("path-env")
	return installDaemonService(daemonServiceOptions{
		DaemonBinary:    daemonBinary,
		PathEnv:         pathEnv,
		CaptureShellEnv: true,
	}, os.Stdout)
}

// daemonServiceOptions controls which shell settings reach the service.
type daemonServiceOptions struct {
	DaemonBinary         string // "" = findDaemonBinary()
	PathEnv              string // "" = buildPathEnv()
	CaptureShellEnv      bool
	SetupOwnsDBAndListen bool // Setup's explicit answers outrank shell defaults.
}

// installDaemonService persists config before installing the unit, which can
// start the daemon immediately.
func installDaemonService(opts daemonServiceOptions, out io.Writer) error {
	spec, err := buildServiceSpec(opts)
	if err != nil {
		return err
	}

	envFile := paths.ServiceEnvFile()
	var res paths.MergeResult
	var mergeErr error
	if opts.CaptureShellEnv {
		if err := installDaemonTOMLEnv(opts.SetupOwnsDBAndListen, out); err != nil {
			return err
		}
		res, mergeErr = paths.MergeEnvFile(envFile, spec.SecretEnv, "added by rafiki service install on "+time.Now().Format("2006-01-02"))
	}

	b := serviceBackendFor()
	installErr := b.Install(spec)
	if installErr == nil {
		fmt.Fprintf(out, "rafiki service installed.\nLog: %s\n", b.LogPath())
	}

	// Print the report even when Install failed: the unit file and secret
	// writes above already happened on disk regardless of what Install did
	// (including a service.env chmod tightening — a real, already-applied
	// permission change) and the operator must not lose that record just
	// because the reload itself came back with an error.
	fmt.Fprint(out, installReport(spec, envFile, res, mergeErr))
	if installErr != nil {
		return fmt.Errorf("install service: %w", installErr)
	}
	return nil
}

// installDaemonTOMLEnv checks all conflicts before writing any shell values.
func installDaemonTOMLEnv(setupOwnsDBAndListen bool, out io.Writer) error {
	var names []string
	for _, setting := range rafikidconfig.Registry {
		if setting.Key != "database.dsn" && rafikidconfig.ServiceInstallCaptures(setting.Env) &&
			(!setupOwnsDBAndListen || (setting.Env != paths.DB && setting.Env != paths.ProxyListen)) {
			names = append(names, setting.Env)
		}
	}
	shell := make(map[string]string, len(names))
	for _, name := range names {
		if value := os.Getenv(name); value != "" {
			shell[name] = value
		}
	}
	if len(shell) == 0 {
		return nil
	}
	envFile := paths.ServiceEnvFile()
	file, err := paths.DaemonConfigFileWithServiceEnv(envFile)
	if err != nil {
		return err
	}
	if err := paths.CheckEnvFileRewrite(envFile); err != nil {
		return err
	}
	active, err := paths.ReadEnvFile(envFile)
	if err != nil {
		return err
	}
	configured, err := readDaemonTOMLEnv(file, names...)
	if err != nil {
		return err
	}
	var edits []rafikidconfig.SectionEdit
	var moved []string
	var password rafikidconfig.PasswordUpdate
	for _, name := range names {
		value, set := shell[name]
		if !set {
			continue
		}
		if saved, exists := active[name]; exists && !sameCapturedDaemonEnv(name, saved, value) {
			return fmt.Errorf("%s: active %s conflicts with the installing shell; reconcile it in service.env or unset %s", envFile, name, name)
		}
		key := "database.mode"
		current, exists := configured[name]
		if name == paths.DB {
			if value != embeddedDSN {
				stripped, pw, hasPassword, err := splitDaemonDB(value)
				if err != nil {
					return err
				}
				if saved, exists := active["PGPASSWORD"]; hasPassword && exists && pw != saved {
					return fmt.Errorf("%s: active PGPASSWORD conflicts with the password in the shell's RAFIKI_DB; reconcile PGPASSWORD in service.env or unset RAFIKI_DB", envFile)
				}
				value = stripped
			}
			switch {
			case value != embeddedDSN && current != embeddedDSN:
				key = "database.dsn"
			case exists && value != current:
				if value != embeddedDSN {
					value = "external"
				} else {
					current = "external"
				}
			}
		} else {
			setting, err := daemonSettingByEnv(name)
			if err != nil {
				return err
			}
			key = setting.Key
			if _, err := daemonSettingValue(setting, value); err != nil {
				return fmt.Errorf("%s: %w", name, err)
			}
			if name == paths.ProxyKinds {
				value = strings.Join(rafikidconfig.ParseProxyKinds(value), ",")
			}
		}
		if exists && current != value {
			return fmt.Errorf("%s: %s is %q in TOML but %s supplies %q; edit rafikid.toml or unset %s", file, key, current, name, value, name)
		}
		if name == paths.DB {
			var keys []rafikidconfig.KV
			keys, password, err = daemonDBEdit(file, shell[name])
			if err != nil {
				return err
			}
			edits = append(edits, rafikidconfig.SectionEdit{Section: "database", Keys: keys})
		} else {
			setting, _ := daemonSettingByKey(key)
			v, err := daemonSettingValue(setting, value)
			if err != nil {
				return err
			}
			literal, err := rafikidconfig.RenderTOML(v)
			if err != nil {
				return err
			}
			section, field, _ := strings.Cut(key, ".")
			edits = append(edits, rafikidconfig.SectionEdit{Section: section, Keys: []rafikidconfig.KV{{Key: field, Value: literal}}})
		}
		moved = append(moved, name)
	}
	if _, err := rafikidconfig.SetSections(file, edits); err != nil {
		return err
	}
	if _, err := password.Save(out, envFile, "rafiki daemon credentials"); err != nil {
		return err
	}
	_, err = paths.CommentOutEnvKeys(envFile, moved, func(key string) string {
		return key + " is configured in rafikid.toml"
	})
	return err
}

// Compare full assignments before stripping credentials from a DSN. Equal
// database targets alone do not make two credentials interchangeable.
func sameCapturedDaemonEnv(name, saved, shell string) bool {
	if name == paths.ProxyKinds {
		return slices.Equal(rafikidconfig.ParseProxyKinds(saved), rafikidconfig.ParseProxyKinds(shell))
	}
	return saved == shell
}

// restartDaemonService restarts the installed daemon service. A thin wrapper
// over the backend so `rafiki setup` can restart without touching the per-OS
// constructors directly.
func restartDaemonService() error {
	return serviceBackendFor().Restart()
}

// daemonServiceStatus reports the daemon service's state. `rafiki setup` uses
// it to decide whether to install, restart, or repoint the unit.
func daemonServiceStatus() (serviceStatus, error) {
	return serviceBackendFor().Status()
}

var plistProgramRe = regexp.MustCompile(`(?s)<key>ProgramArguments</key>\s*<array>\s*<string>([^<]*)</string>`)

// plistProgram returns the program a launchd plist launches, or "".
func plistProgram(plist []byte) string {
	m := plistProgramRe.FindSubmatch(plist)
	if m == nil {
		return ""
	}
	return html.UnescapeString(string(m[1]))
}

// replacePlistProgram returns plist with its program swapped for binary, and
// whether it found one to swap.
func replacePlistProgram(plist []byte, binary string) ([]byte, bool) {
	loc := plistProgramRe.FindSubmatchIndex(plist)
	if loc == nil {
		return nil, false
	}
	out := append([]byte{}, plist[:loc[2]]...)
	out = append(out, html.EscapeString(binary)...)
	return append(out, plist[loc[3]:]...), true
}

// replaceUnitExecStart returns unit with its ExecStart program swapped for
// binary, and whether it found one to swap.
func replaceUnitExecStart(unit []byte, binary string) ([]byte, bool) {
	lines := strings.Split(string(unit), "\n")
	for i, line := range lines {
		rest, ok := strings.CutPrefix(line, "ExecStart=")
		if !ok {
			continue
		}
		f := strings.Fields(rest)
		if len(f) == 0 {
			return nil, false
		}
		lines[i] = "ExecStart=" + binary + strings.TrimPrefix(rest, f[0])
		return []byte(strings.Join(lines, "\n")), true
	}
	return nil, false
}

// unitExecStart returns the program a systemd unit's ExecStart launches, or "".
func unitExecStart(unit []byte) string {
	for _, line := range strings.Split(string(unit), "\n") {
		if rest, ok := strings.CutPrefix(strings.TrimSpace(line), "ExecStart="); ok {
			if f := strings.Fields(rest); len(f) > 0 {
				return f[0]
			}
		}
	}
	return ""
}

// sameBinary reports whether two program paths name the same file. A path that
// no longer resolves is compared as written, so a unit pointing at a deleted
// install reads as different from the live one.
func sameBinary(a, b string) bool {
	if ra, err := filepath.EvalSymlinks(a); err == nil {
		a = ra
	}
	if rb, err := filepath.EvalSymlinks(b); err == nil {
		b = rb
	}
	return filepath.Clean(a) == filepath.Clean(b)
}

// installReport renders what `service install` tells the operator: where each
// captured variable went, and what is still missing.
//
// Pure, and separate from the install itself, so the wording can be tested
// without writing a unit file. Only variable names are printed, never their values. The
// whole point of routing these to a 0600 file is that they do not end up
// somewhere readable, and a terminal scrollback is readable.
func installReport(spec serviceSpec, envFile string, res paths.MergeResult, mergeErr error) string {
	var b strings.Builder

	if unit := sortedEnv(spec.ExtraEnv); len(unit) > 0 {
		b.WriteString("\nBaked into the unit (not secret):\n")
		for _, kv := range unit {
			fmt.Fprintf(&b, "  %s\n", kv.Key)
		}
	}
	if res.Tightened != 0 {
		fmt.Fprintf(&b, "\nTightened %s from %04o to 0600 — it now holds credentials.\n", envFile, res.Tightened)
	}
	if len(res.Added) > 0 {
		fmt.Fprintf(&b, "\nWritten to %s (0600):\n", envFile)
		for _, k := range res.Added {
			fmt.Fprintf(&b, "  %s\n", k)
		}
	}
	if len(res.Existing) > 0 {
		b.WriteString("\nAlready set there, left alone:\n")
		for _, k := range res.Existing {
			fmt.Fprintf(&b, "  %s\n", k)
		}
	}
	if len(res.Conflict) > 0 {
		b.WriteString("\nAlready set there and left alone, but differs from this shell's value:\n")
		for _, k := range res.Conflict {
			fmt.Fprintf(&b, "  %s\n", k)
		}
		fmt.Fprintf(&b, "The file wins. Edit %s if the shell's value is the one you want.\n", envFile)
	}
	for _, w := range res.Warnings {
		fmt.Fprintf(&b, "\nWarning: %s\n", w)
	}
	if mergeErr != nil {
		// The unit is already written and the service already running, so this
		// is not an install failure — but it is the difference between a daemon
		// that persists conversations and one that silently does not.
		//
		// MergeEnvFile categorizes into Added/Existing/Conflict BEFORE it ever
		// attempts the write (pkg/paths/envfile.go), so a write failure only
		// ever costs the keys in Added — Existing and Conflict were already
		// correctly persisted from a prior run. Naming them here as failed
		// would be false, and would send an operator hand-editing a file that
		// is already correct. Fall back to every captured secret only when the
		// failure happened before categorization ran at all (e.g. the existing
		// file could not even be read).
		failed := res.Added
		if len(res.Added) == 0 && len(res.Existing) == 0 && len(res.Conflict) == 0 {
			failed = sortedKeys(spec.SecretEnv)
		}
		fmt.Fprintf(&b, "\nCould not write %s: %v\n"+
			"These did NOT reach the daemon's environment: %s\n"+
			"Add them by hand and `chmod 600` the file.\n",
			envFile, mergeErr, strings.Join(failed, ", "))
	}

	// Legacy environment files can still supply the database when the
	// installer did not write a TOML database setting.
	fileVars, envErr := paths.ReadEnvFile(envFile)
	configPath, configErr := paths.DaemonConfigFileWithServiceEnv(envFile)
	var cfg map[string]string
	if configErr == nil {
		cfg, configErr = readDaemonTOMLEnv(configPath, paths.DB)
	}
	if envErr != nil {
		fmt.Fprintf(&b, "\nWarning: could not read %s to check the daemon's database configuration.\n", envFile)
	}
	if configErr != nil && envErr == nil {
		fmt.Fprintf(&b, "\nWarning: could not read %s to check the daemon's database configuration.\n", configPath)
	}
	if envErr == nil && configErr == nil && !slices.Contains(res.Defined, paths.DB) && fileVars[paths.DB] == "" && cfg[paths.DB] == "" {
		fmt.Fprintf(&b, "\nNo database configured in %s or %s. The daemon needs a database to start.\n"+
			"Set database.mode in rafikid.toml or export %s and re-run `rafiki service install`.\n",
			configPath, envFile, paths.DB)
	}

	if len(spec.SkippedEnv) > 0 {
		fmt.Fprintf(&b, "\nNot baked in (a unit file cannot hold a newline): %s\n"+
			"Put these in %s instead — the daemon reads it at startup.\n",
			strings.Join(spec.SkippedEnv, ", "), envFile)
	}
	return b.String()
}

// sortedKeys returns m's keys in a deterministic order, for messages.
func sortedKeys(m map[string]string) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func runServiceUninstall(_ *cobra.Command, _ []string) error {
	b := newServiceBackend()
	if err := b.Uninstall(); err != nil {
		return fmt.Errorf("uninstall service: %w", err)
	}
	fmt.Println("rafiki service uninstalled.")
	return nil
}

func runServiceStart(_ *cobra.Command, _ []string) error {
	b := newServiceBackend()
	if err := b.Start(); err != nil {
		return fmt.Errorf("start service: %w", err)
	}
	fmt.Println("rafiki service started.")
	return nil
}

func runServiceStop(_ *cobra.Command, _ []string) error {
	b := newServiceBackend()
	if err := b.Stop(); err != nil {
		return fmt.Errorf("stop service: %w", err)
	}
	fmt.Println("rafiki service stopped.")
	return nil
}

func runServiceRestart(_ *cobra.Command, _ []string) error {
	b := newServiceBackend()
	if err := b.Restart(); err != nil {
		return fmt.Errorf("restart service: %w", err)
	}
	fmt.Println("rafiki service restarted.")
	return nil
}

func runServiceStatus(_ *cobra.Command, _ []string) error {
	b := newServiceBackend()
	st, err := b.Status()
	if err != nil {
		return fmt.Errorf("service status: %w", err)
	}

	installed := "no"
	if st.Installed {
		installed = "yes"
	}
	running := "no"
	if st.Running {
		if st.PID > 0 {
			running = fmt.Sprintf("yes (pid %d)", st.PID)
		} else {
			running = "yes"
		}
	}

	fmt.Println("rafiki service:")
	fmt.Printf("  Installed: %s\n", installed)
	fmt.Printf("  Running:   %s\n", running)
	fmt.Printf("  Log:       %s\n", b.LogPath())
	if st.Detail != "" {
		fmt.Printf("  Detail:    %s\n", st.Detail)
	}
	return nil
}

func runServiceLogs(cmd *cobra.Command, _ []string) error {
	follow, _ := cmd.Flags().GetBool("follow")
	return streamServiceLog(cmdCtx(cmd), follow)
}

func runServiceTail(cmd *cobra.Command, _ []string) error {
	return streamServiceLog(cmdCtx(cmd), true)
}

// streamServiceLog copies the daemon log to stdout. When follow is false it
// stops at EOF; when true it keeps polling for new writes until ctx is done.
func streamServiceLog(ctx context.Context, follow bool) error {
	return streamLogFile(ctx, newServiceBackend().LogPath(), follow)
}

// streamLogFile is streamServiceLog over an explicit path, so the executor
// service can reuse it without pretending to be the daemon.
func streamLogFile(ctx context.Context, logPath string, follow bool) error {

	f, err := os.Open(logPath)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("log file not found: %s (has the service ever run?)", logPath)
		}
		return err
	}
	defer f.Close()

	if !follow {
		_, err = io.Copy(os.Stdout, f)
		return err
	}

	// Follow mode: stream existing content then poll for new writes.
	buf := make([]byte, 4096)
	for {
		select {
		case <-ctx.Done():
			return nil
		default:
		}

		n, readErr := f.Read(buf)
		if n > 0 {
			if _, werr := os.Stdout.Write(buf[:n]); werr != nil {
				return werr
			}
		}
		if readErr == io.EOF {
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(200 * time.Millisecond):
			}
			continue
		}
		if readErr != nil {
			return readErr
		}
	}
}

// --- spec helpers ---

// buildServiceSpec constructs a serviceSpec from the install options and
// defaults.
func buildServiceSpec(opts daemonServiceOptions) (serviceSpec, error) {
	spec := serviceSpec{}

	if opts.DaemonBinary != "" {
		spec.DaemonBinary = opts.DaemonBinary
	} else {
		bin, err := findDaemonBinary()
		if err != nil {
			return spec, err
		}
		spec.DaemonBinary = bin
	}

	home, err := os.UserHomeDir()
	if err != nil {
		return spec, fmt.Errorf("cannot determine home directory: %w", err)
	}
	spec.HomeEnv = home
	spec.LogPath = paths.ServiceLogPath()

	if opts.CaptureShellEnv {
		var skipped []string
		spec.ExtraEnv, spec.SecretEnv, skipped = captureDaemonEnv(os.Environ())
		spec.SkippedEnv = skipped
	} else {
		spec.ExtraEnv = make(map[string]string)
	}
	// Service managers do not inherit the installing shell's config paths.
	// Preserve the overrides so the daemon opens the files we just wrote.
	for _, name := range []string{paths.EnvFile, paths.DaemonConfig, "XDG_CONFIG_HOME"} {
		if value := os.Getenv(name); value != "" {
			if strings.ContainsAny(value, "\r\n") {
				return spec, fmt.Errorf("%s contains a newline and cannot be written to a service unit", name)
			}
			spec.ExtraEnv[name] = value
		}
	}

	if opts.PathEnv != "" {
		spec.PathEnv = opts.PathEnv
	} else {
		spec.PathEnv = buildPathEnv()
	}

	return spec, nil
}

// daemonBinaryName is the daemon's executable name. It must NOT be the client's
// own name: the client is `rafiki` and the daemon is `rafikid`, and both normally
// sit in the same directory, so a sibling lookup for "rafiki" finds the client
// and happily installs a service unit pointing at it. That fails at launch, not
// at install, which is the worst place for it to fail.
const daemonBinaryName = "rafikid"

// findDaemonBinary locates the rafiki daemon binary. It first looks for a
// sibling next to the running client executable, then falls back to PATH.
func findDaemonBinary() (string, error) {
	self, _ := os.Executable()
	return findDaemonBinaryFrom(self)
}

// findDaemonBinaryFrom is the testable inner function; self is the
// path of the running executable (typically the client binary).
func findDaemonBinaryFrom(self string) (string, error) {
	if self != "" {
		sibling := filepath.Join(filepath.Dir(self), daemonBinaryName)
		if _, err := os.Stat(sibling); err == nil {
			return sibling, nil
		}
	}
	path, err := exec.LookPath(daemonBinaryName)
	if err == nil {
		return path, nil
	}
	return "", fmt.Errorf("%s binary not found: not next to the client, and not on PATH; use --daemon-binary to specify a path", daemonBinaryName)
}

// buildPathEnv builds the PATH string for the service environment. It
// prepends the directory containing `claude`, the child backend the daemon
// spawns by name, and appends a set of standard directories.
//
// claude is here because it is commonly installed under ~/.local/bin (as a
// symlink into a versioned directory), which is on nobody's default service
// PATH. Worse, in an interactive shell `claude` is often a shell function, so
// it appears to be "on PATH" when checked by hand while launchd has no
// equivalent and cannot find it at all — --kind claude children then fail to
// spawn under the service while working perfectly when rafikid is run from a
// terminal. exec.LookPath resolves the real executable, which is exactly what
// the daemon needs.
func buildPathEnv() string {
	standard := []string{
		"/usr/local/bin",
		"/opt/homebrew/bin",
		"/usr/bin",
		"/bin",
	}

	var dirs []string
	if claudePath, err := exec.LookPath("claude"); err == nil {
		dirs = append(dirs, filepath.Dir(claudePath))
	}
	dirs = append(dirs, standard...)

	// Deduplicate while preserving order.
	seen := make(map[string]bool, len(dirs))
	result := make([]string, 0, len(dirs))
	for _, d := range dirs {
		if d != "" && !seen[d] {
			seen[d] = true
			result = append(result, d)
		}
	}
	return strings.Join(result, ":")
}

// runOSCmd runs an OS command and returns combined output and any error.
// Used by the platform-specific backends. A var, not a func, so tests can
// stub it out to assert on the args a backend constructs (e.g. that the
// systemd/launchd unit name a call embeds matches the constant) without
// actually invoking systemctl/launchctl.
var runOSCmd = func(name string, args ...string) (string, error) {
	cmd := exec.Command(name, args...)
	out, err := cmd.CombinedOutput()
	return string(out), err
}
