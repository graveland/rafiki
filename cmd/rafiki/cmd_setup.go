// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"connectrpc.com/connect"
	"github.com/spf13/cobra"
	"golang.org/x/term"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/installstate"
	"go.graveland.dev/rafiki/pkg/paths"
	"go.graveland.dev/rafiki/pkg/profile"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/rafikidconfig"
	"go.graveland.dev/rafiki/pkg/secretbox"
	"go.graveland.dev/rafiki/pkg/vault"
	"go.graveland.dev/rafiki/pkg/version"
)

// The steps `rafiki setup` walks, in order. Each one that succeeds records its
// name in install.toml's last_step, so a failure leaves a resumable record and
// a re-run knows how far it got.
const (
	stepLoad      = "load"
	stepPrereq    = "prerequisites"
	stepDatabase  = "database"
	stepMigrate   = "migrate"
	stepProviders = "providers"
	stepDaemon    = "daemon"
	stepIdentity  = "identity"
	stepExecutor  = "executor"
)

// exposeWarning is printed when the proxy face is bound to every interface, and
// is folded into the prompt title so it is read before the question is answered.
const exposeWarning = "the proxy face is plain HTTP — every token (CLI, MCP, claude children) crosses the network in cleartext; only expose on networks you trust"

// setupSocketTimeout bounds the wait for the daemon's socket to accept a
// connection. A package var so tests can shorten it.
var setupSocketTimeout = 30 * time.Second

// setupProxyListenLoopback and setupProxyListenAll are the two bind addresses
// setup writes to RAFIKI_PROXY_LISTEN.
const (
	setupProxyListenLoopback = "127.0.0.1:8035"
	setupProxyListenAll      = ":8035"
)

func newSetupCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "setup",
		Short: "Set up rafiki on this machine",
		Long: `Set up rafiki on this machine: prerequisites, a database, LLM providers (providers.toml), the daemon service, your identity, and a local executor.

It is safe to re-run. Every answer is saved to ` + installstate.FileName + ` and
every secret (the database DSN, your API keys, and the key that encrypts
provider logins) to ` + filepath.Base(paths.ServiceEnvFile()) + ` (0600),
so a re-run resumes from where it got to and only asks for what changed.

With --non-interactive no question is asked: every answer comes from a flag, a
saved answer, or the default — the path a script, a reinstall, or a config
upgrade uses. Without a terminal, setup refuses to run unless --non-interactive
is given.`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if err := requireTerminalOrNonInteractive(cmd, term.IsTerminal(int(os.Stdin.Fd()))); err != nil {
				return err
			}
			return runSetup(cmdCtx(cmd), cmd, newWizard(cmd), execRunner{}, cmdOut(cmd))
		},
	}
	cmd.Flags().Bool("non-interactive", false, "Never prompt; use flags, saved answers, then defaults")
	cmd.Flags().String("dsn", "", "Database DSN (postgres://...) instead of rafikid's own PostgreSQL or a managed container")
	cmd.Flags().String("db-mode", "", "Database mode: embedded (rafikid runs its own PostgreSQL), managed (a docker container) or dsn")
	cmd.Flags().String("user", "", "Your rafiki user name")
	cmd.Flags().String(keyOpenRouterFlag, "", "OpenRouter API key")
	cmd.Flags().String(keyAnthropicFlag, "", "Anthropic API key")
	cmd.Flags().Bool("expose", false, "Make the daemon reachable from other machines on your network")
	cmd.Flags().StringSlice("with", nil, "Optional tools to install if missing (docker, claude, uv, ollama, rtk)")

	// The local executor-setup flags, registered under the same names as
	// newExecutorSetupCmd's so runExecutorSetup reads them from this command's
	// flags. The remote-daemon flags (--connect, --pin-cert, --server-name,
	// --enroll-token) are only on `rafiki executor setup`: this command sets up
	// the executor for the daemon it just installed.
	cmd.Flags().String("root", "", "default working directory for agents on this machine (not a sandbox; default: your home directory)")
	cmd.Flags().StringSlice("launch", nil, "agent kinds this machine hosts: claude, script (repeatable; default: whichever of claude and python3 are on PATH)")
	cmd.Flags().StringSlice("env", nil, "environment variable names the executor's tools inherit (repeatable)")
	cmd.Flags().String("rtk", "", "rewrite known commands through rtk: auto|on|off")
	return cmd
}

// cmdOut returns the command's stdout, falling back to os.Stdout.
func cmdOut(cmd *cobra.Command) io.Writer {
	if cmd != nil {
		return cmd.OutOrStdout()
	}
	return os.Stdout
}

func setupOwnsProxyListen(value string) bool {
	return value == "" || value == setupProxyListenLoopback || value == setupProxyListenAll
}

// runSetup is the whole `rafiki setup` flow. r is the subprocess seam (tests
// inject a fake), and out is where the step log is written.
func runSetup(ctx context.Context, cmd *cobra.Command, w *wizard, r runner, out io.Writer) error {
	// FIRST: the executor INSTANCE this command acts on is the DECLARED one,
	// pinned before any step resolves a service or an instance-scoped path. Step
	// 8 repoints an installed executor unit and then runs `executor setup`, which
	// writes the credential, the environment files and the unit name — all per
	// instance — so the current-profile pointer must not decide which system
	// service setup touches, and the repoint and the install must agree. STRICT:
	// a setup that fell back to the default instance would touch the wrong unit.
	if err := requireExecutorInstance(w.cmd); err != nil {
		return err
	}

	// ── 1. load ─────────────────────────────────────────────────────────────
	step(out, stepLoad)
	st, _, err := installstate.Load()
	if err != nil {
		return fmt.Errorf("%s: %w", installstate.Path(), err)
	}
	if st.Channel == installstate.ChannelUnset {
		exe, _ := os.Executable()
		if resolved, lerr := filepath.EvalSymlinks(exe); lerr == nil {
			exe = resolved
		}
		st.Channel = installstate.DetectChannel(exe, version.Version)
	}
	savedEnv, err := paths.ReadEnvFile(paths.ServiceEnvFile())
	if err != nil {
		return err
	}
	configPath, err := paths.DaemonConfigFileWithServiceEnv(paths.ServiceEnvFile())
	if err != nil {
		return err
	}
	tomlEnv, err := readDaemonTOMLEnv(configPath, paths.DB, paths.ProxyListen)
	if err != nil {
		return err
	}
	for key, value := range tomlEnv {
		if _, exists := savedEnv[key]; !exists {
			savedEnv[key] = value
		}
	}
	mode, err := setupDatabaseMode(w, st.DB, savedEnv[paths.DB])
	if err != nil {
		return err
	}
	rafikidPath, err := findDaemonBinary()
	if err != nil {
		return err
	}
	var managed *managedDatabasePlan
	if mode == installstate.DBModeManaged {
		if setupOwnsProxyListen(savedEnv[paths.ProxyListen]) {
			// Both setup listener choices make the same kind of TOML edit.
			if err := rafikidconfig.CheckKeys(configPath, "proxy", []rafikidconfig.KV{{Key: "listen", Value: `"` + setupProxyListenLoopback + `"`}}); err != nil {
				return err
			}
		}
		managed, err = preflightManagedSetup(ctx, r, st.DB, savedEnv[paths.DB])
		if err != nil {
			return err
		}
	}
	fmt.Fprintf(out, "    ok (channel %s)\n", st.Channel)

	// ── 2. prerequisites ────────────────────────────────────────────────────
	step(out, stepPrereq)
	optional, err := checkPrereqs(ctx, r, w, runtime.GOOS, st.Optional)
	if err != nil {
		return err
	}
	st.Optional = optional
	fmt.Fprintf(out, "    ok (optional: %s)\n", joinOrNone(optional))

	// envChanged accumulates across steps 3, 5 and 6: an already-installed
	// daemon is restarted only when one of them actually rewrote a config
	// file the daemon reads at startup.
	envChanged := false
	track := func(res paths.SetResult) {
		if len(res.Added) > 0 || len(res.Replaced) > 0 {
			envChanged = true
		}
	}

	// ── 3. database ─────────────────────────────────────────────────────────
	step(out, stepDatabase)
	var dbRes dbResult
	if managed != nil {
		st.DB, dbRes, err = managed.apply(ctx, r, w)
	} else {
		st.DB, dbRes, err = setupDatabase(ctx, r, w, st.DB, savedEnv[paths.DB])
	}
	if err != nil {
		return err
	}
	dbChanged, err := writeDaemonDB(dbRes.DSN, out)
	if err != nil {
		return err
	}
	envChanged = envChanged || dbChanged || dbRes.ConfigChanged
	keyRes, err := ensureSecretsKey(out)
	if err != nil {
		return err
	}
	track(keyRes)
	vaultKeyRes, err := ensureVaultJWTKey(out)
	if err != nil {
		return err
	}
	track(vaultKeyRes)
	if err := saveStep(st, stepDatabase); err != nil {
		return err
	}
	fmt.Fprintf(out, "    ok (mode %s)\n", dbRes.Describe())

	// ── 4. migrate ──────────────────────────────────────────────────────────
	step(out, stepMigrate)
	if err := migrateDatabase(ctx, r, rafikidPath, dbRes.DSN, dbRes.Mode, out); err != nil {
		return err
	}
	if err := saveStep(st, stepMigrate); err != nil {
		return err
	}
	fmt.Fprintln(out, "    ok (schema up to date)")

	// ── 5. providers ────────────────────────────────────────────────────────
	step(out, stepProviders)
	prov, err := runProvidersStep(ctx, w, r, out, &st, savedEnv)
	if err != nil {
		return err
	}
	if prov.Changed {
		envChanged = true
	}
	if err := saveStep(st, stepProviders); err != nil {
		return err
	}
	if len(prov.Providers) == 0 {
		fmt.Fprintln(out, "    ok (no providers; claude agents use your Claude login)")
	} else {
		fmt.Fprintf(out, "    ok (%s; default %s)\n", strings.Join(prov.Providers, ", "), prov.Default)
	}

	// ── 6. daemon ───────────────────────────────────────────────────────────
	step(out, stepDaemon)
	// askConfirm carries no description, so the cleartext warning rides the
	// title — the point is that it is seen BEFORE the question is answered.
	expose, err := w.askConfirm("Reachable from other machines on your network? ("+exposeWarning+")", "expose", st.Daemon.Expose, false)
	if err != nil {
		return err
	}
	listen := setupProxyListenLoopback
	if expose {
		listen = setupProxyListenAll
	}
	// An operator may have hand-set RAFIKI_PROXY_LISTEN to something of their
	// own (a non-loopback interface, a different port). Setup owns only its two
	// canonical values, so it writes only when the file is silent or already
	// carries one of them — never silently repointing a deliberate choice.
	if cur := savedEnv[paths.ProxyListen]; !setupOwnsProxyListen(cur) {
		fmt.Fprintf(out, "    note: keeping RAFIKI_PROXY_LISTEN=%s\n", cur)
	} else {
		changed, err := writeDaemonSetting(paths.ProxyListen, listen)
		if err != nil {
			return err
		}
		envChanged = envChanged || changed
	}
	st.Daemon.Expose = &expose
	if expose {
		fmt.Fprintf(out, "    warning: %s\n", exposeWarning)
	}

	svc, err := daemonServiceStatus()
	if err != nil {
		return err
	}
	switch {
	case svc.Installed && svc.Binary != "" && !sameBinary(svc.Binary, rafikidPath):
		fmt.Fprintf(out, "    the installed service runs %s, not %s\n", svc.Binary, rafikidPath)
		reinstall, err := confirmRestart(ctx, w, out)
		if err != nil {
			return err
		}
		if !reinstall {
			fmt.Fprintln(out, "    ok (service left on the old binary)")
			break
		}
		if err := installDaemonService(daemonServiceOptions{DaemonBinary: rafikidPath, CaptureShellEnv: true, SetupOwnsDBAndListen: true}, out); err != nil {
			return err
		}
		fmt.Fprintln(out, "    ok (service reinstalled)")
	case !svc.Installed:
		if err := installDaemonService(daemonServiceOptions{CaptureShellEnv: true, SetupOwnsDBAndListen: true}, out); err != nil {
			return err
		}
		fmt.Fprintln(out, "    ok (service installed)")
	case envChanged:
		restart, err := confirmRestart(ctx, w, out)
		if err != nil {
			return err
		}
		if restart {
			if err := restartDaemonService(); err != nil {
				return err
			}
			fmt.Fprintln(out, "    ok (service restarted)")
		} else {
			fmt.Fprintln(out, "    ok (restart declined)")
		}
	default:
		fmt.Fprintln(out, "    ok (service already installed)")
	}

	if err := awaitSocket(ctx, out); err != nil {
		return err
	}
	if err := saveStep(st, stepDaemon); err != nil {
		return err
	}

	// ── 7. identity ─────────────────────────────────────────────────────────
	step(out, stepIdentity)
	profileName, err := runIdentityStep(ctx, w, r, out, &st, dbRes.DSN, rafikidPath)
	if err != nil {
		return err
	}

	// ── 8. executor ─────────────────────────────────────────────────────────
	step(out, stepExecutor)
	if err := repointExecutorService(w, out); err != nil {
		return err
	}
	ref, lerr := resolveLaunchExecutor(ctx, cmd, profileName, protocol.KindClaude)
	if lerr != nil {
		// A real lookup failure (daemon down, auth) must not read as "no
		// executor exists": say so before falling back to setup.
		fmt.Fprintf(out, "    note: could not check for a live executor (%v); continuing to executor setup\n", lerr)
	}
	if lerr == nil && ref != "" {
		fmt.Fprintf(out, "    ok (executor %s is live)\n", ref)
	} else {
		if err := runExecutorSetup(ctx, w, out); err != nil {
			return err
		}
		// runExecutorSetup saved its own state; pick it back up so the step
		// record and the executor fields stay in sync. A failed reload must not
		// be swallowed: writing the stale pre-executor `st` would clobber the
		// answers the executor step just saved.
		s, _, lerr := installstate.Load()
		if lerr != nil {
			return lerr
		}
		st = s
	}
	if err := saveStep(st, stepExecutor); err != nil {
		return err
	}

	fmt.Fprintln(out, "")
	fmt.Fprintln(out, "rafiki is ready. Try: rafiki create")
	switch {
	case prov.OllamaModel != "":
		fmt.Fprintf(out, "  (or a local model: rafiki create --kind fundi --model ollama/%s)\n", prov.OllamaModel)
	case len(prov.Providers) > 0:
		fmt.Fprintln(out, "  (or: rafiki create --kind fundi --model <model>)")
	}
	return nil
}

// ensureSecretsKey carries RAFIKI_SECRETS_KEY into service.env and reports the
// write so an installed daemon gets restarted onto it.
//
// The daemon's precedence is real environment first, then service.env, so a key
// EXPORTED in the shell wins over the file. A key set there is therefore the one
// the daemon may already be sealing logins under (a daemon started by hand), and
// setup ADOPTS it into the file rather than generating a second key that would
// leave those logins unopenable; only when neither the file nor the environment
// has one does it generate one.
//
// It never replaces a value the file already holds, and never rotates: the key
// is the only way to open a stored provider login, so a new key does not
// re-encrypt them, it orphans them, and every user logs in to the
// ChatGPT-subscription providers again.
func ensureSecretsKey(out io.Writer) (paths.SetResult, error) {
	path := paths.ServiceEnvFile()
	cur, err := paths.ReadEnvFile(path)
	if err != nil {
		return paths.SetResult{}, err
	}
	if cur[secretbox.EnvKey] != "" {
		return paths.SetResult{}, nil
	}

	key := os.Getenv(secretbox.EnvKey)
	adopted := key != ""
	if !adopted {
		if key, err = secretbox.GenerateKey(); err != nil {
			return paths.SetResult{}, err
		}
	}
	res, err := paths.SetEnvFile(path, map[string]string{secretbox.EnvKey: key}, "rafiki setup")
	if err != nil {
		return paths.SetResult{}, err
	}
	if adopted {
		fmt.Fprintf(out, "    adopted %s from the environment into %s; back it up: losing it logs every user out of ChatGPT providers\n", secretbox.EnvKey, path)
	} else {
		fmt.Fprintf(out, "    generated %s in %s; back it up: losing it logs every user out of ChatGPT providers\n", secretbox.EnvKey, path)
	}
	return res, nil
}

// vaultJWTKeyEnv is the environment variable holding the Ed25519 seed rafikid
// signs Vault login JWTs with. It is a secret, never a rafikid.toml key.
const vaultJWTKeyEnv = "RAFIKI_VAULT_JWT_KEY"

// ensureVaultJWTKey carries RAFIKI_VAULT_JWT_KEY into service.env and reports
// the write so an installed daemon gets restarted onto it.
//
// The rules are ensureSecretsKey's, for the same reason: the environment
// outranks service.env, so a seed exported in the shell is ADOPTED into the
// file rather than replaced, and a seed the file already holds is never
// rotated. Rotating would invalidate the public key an operator installed in
// Vault, so every Vault-sourced value would fail to resolve until they
// installed the new key.
func ensureVaultJWTKey(out io.Writer) (paths.SetResult, error) {
	path := paths.ServiceEnvFile()
	cur, err := paths.ReadEnvFile(path)
	if err != nil {
		return paths.SetResult{}, err
	}
	if cur[vaultJWTKeyEnv] != "" {
		return paths.SetResult{}, nil
	}

	seed := os.Getenv(vaultJWTKeyEnv)
	adopted := seed != ""
	if adopted {
		// Write nothing for a seed that cannot sign: an invalid value in
		// service.env would fail every Vault login at use, and adopting it
		// silently would report a working install that never resolves a Vault
		// secret. SignerFromSeed's error never echoes the seed.
		if _, err := vault.SignerFromSeed(seed); err != nil {
			return paths.SetResult{}, fmt.Errorf("%s is exported in the environment but is not a Vault signing seed (base64 of 32 bytes): %w", vaultJWTKeyEnv, err)
		}
	} else {
		if seed, err = vault.GenerateSeed(); err != nil {
			return paths.SetResult{}, err
		}
	}
	res, err := paths.SetEnvFile(path, map[string]string{vaultJWTKeyEnv: seed}, "rafiki setup")
	if err != nil {
		return paths.SetResult{}, err
	}
	if adopted {
		fmt.Fprintf(out, "    adopted %s from the environment into %s; install its public key in Vault with `rafikid vault pubkey`\n", vaultJWTKeyEnv, path)
	} else {
		fmt.Fprintf(out, "    generated %s in %s; install its public key in Vault with `rafikid vault pubkey`\n", vaultJWTKeyEnv, path)
	}
	return res, nil
}

// repointExecutorService moves an installed executor unit onto this binary when
// it launches a different one (a source install replaced by a release). The
// unit's arguments and environment are kept: the root, launch kinds and
// credential file cannot be rebuilt from here, so only the program changes.
func repointExecutorService(w *wizard, out io.Writer) error {
	b := executorServiceBackendFor()
	svc, err := b.Status()
	if err != nil {
		return err
	}
	if !svc.Installed || svc.Binary == "" {
		return nil
	}
	self, err := os.Executable()
	if err != nil {
		return fmt.Errorf("cannot determine this binary's path: %w", err)
	}
	if sameBinary(svc.Binary, self) {
		return nil
	}
	fmt.Fprintf(out, "    the installed executor service runs %s, not %s\n", svc.Binary, self)
	ok, err := w.confirmRun(instanceHint("rafiki", "executor", "service", "restart"))
	if err != nil {
		return err
	}
	if !ok {
		fmt.Fprintln(out, "    ok (executor service left on the old binary)")
		return nil
	}
	if err := b.Repoint(self); err != nil {
		return err
	}
	fmt.Fprintln(out, "    ok (executor service repointed)")
	return nil
}

// step prints one step header.
func step(out io.Writer, name string) {
	fmt.Fprintf(out, "==> %s\n", name)
}

// saveStep records the last completed step and persists the state.
func saveStep(st installstate.State, name string) error {
	st.LastStep = name
	return installstate.Save(st)
}

// awaitSocket waits for the daemon to accept connections on its socket. A
// daemon that never comes up is a FAILURE, not a warning: marking the daemon
// step done would send the operator into the next step's opaque "did not
// accept the new token" instead of at the daemon they need to look at. The
// service log tail and the log path are printed so the cause is visible.
func awaitSocket(ctx context.Context, out io.Writer) error {
	wctx, cancel := context.WithTimeout(ctx, setupSocketTimeout)
	defer cancel()
	if err := waitForSocket(wctx, paths.SocketPath()); err != nil {
		if tail := lastServiceLogLines(20); tail != "" {
			fmt.Fprintln(out, tail)
		}
		return fmt.Errorf("the daemon did not answer on %s within %s: %w\ncheck its log at %s",
			paths.SocketPath(), setupSocketTimeout, err, paths.ServiceLogPath())
	}
	fmt.Fprintln(out, "    ok (daemon socket is up)")
	return nil
}

// lastServiceLogLines returns the last n lines of the daemon's service log, or
// "" when there is no log to read.
func lastServiceLogLines(n int) string {
	b, err := os.ReadFile(paths.ServiceLogPath())
	if err != nil {
		return ""
	}
	lines := strings.Split(strings.TrimRight(string(b), "\n"), "\n")
	if len(lines) > n {
		lines = lines[len(lines)-n:]
	}
	return strings.Join(lines, "\n")
}

// confirmRestart reports whether the daemon should be restarted. When the
// daemon answers Status with live children it warns first (restarting kills
// running agents) and, interactively, asks to confirm. A daemon that does not
// answer, or has no live children, restarts without a prompt.
func confirmRestart(ctx context.Context, w *wizard, out io.Writer) (bool, error) {
	n, err := liveChildCount(ctx)
	if err == nil && n > 0 {
		fmt.Fprintf(out, "    restarting rafikid will interrupt %d running agent(s)\n", n)
		if w.interactive {
			return w.confirmRun([]string{"rafiki", "service", "restart"})
		}
	}
	return true, nil
}

// liveChildCount asks the local daemon (anonymous, over its own socket — the
// identity step has not run yet) how many children are live.
func liveChildCount(ctx context.Context) (int, error) {
	ep, err := connectEndpointFor(profile.Resolved{Profile: profile.Profile{Socket: paths.SocketPath()}})
	if err != nil {
		return 0, err
	}
	cctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	resp, err := ep.control().Status(cctx, connect.NewRequest(&rafikiv1.StatusRequest{}))
	if err != nil {
		return 0, err
	}
	return int(resp.Msg.GetChildren().GetLive()), nil
}

// setupEndpoint resolves the Connect endpoint for a NAMED profile, without
// going through newConnectEndpoint's process-global selection: `rafiki setup`
// must target the profile it is creating even before that profile is the
// selected one. It reuses connectEndpointFor, the same core newConnectEndpoint
// calls, so the endpoint a verb would dial is the endpoint setup checks.
func setupEndpoint(profileName string) (connectEndpoint, error) {
	set, err := profile.Load()
	if err != nil {
		return connectEndpoint{}, err
	}
	p, ok := set.Get(profileName)
	if !ok {
		return connectEndpoint{}, fmt.Errorf("profile %q is not configured yet", profileName)
	}
	return connectEndpointFor(profile.Resolved{Profile: p, Token: profile.ReadToken(profileName)})
}
