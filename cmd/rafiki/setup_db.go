// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"runtime"
	"strconv"
	"strings"
	"time"

	"go.graveland.dev/rafiki/pkg/installstate"
	"go.graveland.dev/rafiki/pkg/paths"
)

const (
	managedPGContainer = "rafiki-pg"
	managedPGVolume    = "rafiki-pgdata"
	// managedPGUser is the role a rafiki-owned container is initialised with:
	// the same name embedded's initdb bootstrap superuser gets, so the role a
	// client connects as does not depend on which mode the install uses.
	// POSTGRES_USER only applies to a FRESH volume — a container rebuilt over
	// an already-initialised data dir keeps the role that dir was created with.
	managedPGUser = "rafiki"
	// managedPGImage is pinned to an exact tag so a release that bumps it is how
	// `rafiki update` learns the container needs replacing.
	managedPGImage = "timescale/timescaledb-ha:pg18.6-ts2.30.2"
	// initCompleteMarker is printed by the docker-entrypoint after its TEMPORARY
	// init server stops and before the real server starts. Waiting for it is what
	// closes the first-run race: pg_isready reports healthy during the temp phase,
	// so a health wait alone lets migrate race the entrypoint's restart.
	initCompleteMarker = "PostgreSQL init process complete"
	// readyMarker is postgres's own "accepting" line. The temporary init server
	// prints it too, so only the first one AFTER initCompleteMarker means the
	// real server is up — the container's health status is already "healthy"
	// from the temporary phase and cannot tell the two apart.
	readyMarker = "database system is ready to accept connections"
	// embeddedDSN is the RAFIKI_DB value that means "run your own PostgreSQL":
	// rafikid recognises it and starts a private server under the data dir. It is
	// not a connection string, so nothing here parses it — the client only ever
	// hands it to rafikid (in the subprocess environment) and to rafikid.toml. The
	// sentinel is the MODE's own value (installstate.DBModeEmbedded), not a second
	// literal, so the client and the daemon cannot drift apart on its spelling.
	embeddedDSN = string(installstate.DBModeEmbedded)
)

// dbResult is the resolved database connection.
type dbResult struct {
	DSN           string
	Mode          installstate.DBMode
	Port          int
	ConfigChanged bool
}

// Describe is the summary line's rendering of the resolved mode. The embedded
// mode has no port and no container, so it says who runs the server rather than
// leaving a bare `embedded` next to the other modes' details.
func (r dbResult) Describe() string {
	if r.Mode == installstate.DBModeEmbedded {
		return "embedded (rafikid-managed PostgreSQL)"
	}
	return string(r.Mode)
}

// setupDatabaseMode resolves flags before saved state and configuration.
func setupDatabaseMode(w *wizard, st installstate.DB, savedDSN string) (installstate.DBMode, error) {
	mode := st.Mode
	if w.cmd.Flags().Changed("db-mode") {
		v, err := w.cmd.Flags().GetString("db-mode")
		if err != nil {
			return installstate.DBModeUnset, err
		}
		// The value is validated whenever the flag was given, BEFORE the
		// precedence chain: a typo must fail even when --dsn outranks it, rather
		// than be silently ignored.
		switch installstate.DBMode(v) {
		case installstate.DBModeEmbedded, installstate.DBModeManaged, installstate.DBModeDSN:
			if !w.cmd.Flags().Changed("dsn") {
				mode = installstate.DBMode(v)
			}
		default:
			return installstate.DBModeUnset, fmt.Errorf("--db-mode must be embedded, managed or dsn")
		}
	}
	if w.cmd.Flags().Changed("dsn") {
		mode = installstate.DBModeDSN
	}
	if mode == installstate.DBModeUnset {
		// If install.toml does not name a mode, adopt a saved external DSN
		// rather than switching an established database to embedded.
		if savedDSN != "" && savedDSN != embeddedDSN {
			mode = installstate.DBModeDSN
		} else {
			mode = installstate.DBModeEmbedded
		}
	}

	return mode, nil
}

// setupDatabase configures the selected mode. DSN mode leaves the connection
// probe to rafikid migrate: the client must not link pgx.
func setupDatabase(ctx context.Context, r runner, w *wizard, st installstate.DB, savedDSN string) (installstate.DB, dbResult, error) {
	mode, err := setupDatabaseMode(w, st, savedDSN)
	if err != nil {
		return st, dbResult{}, err
	}

	if mode == installstate.DBModeDSN {
		dsn, err := w.askSecret("Database DSN", "dsn", savedDSN, "", true)
		if err != nil {
			return st, dbResult{}, err
		}
		st.Mode = installstate.DBModeDSN
		return st, dbResult{DSN: dsn, Mode: installstate.DBModeDSN}, nil
	}
	if mode == installstate.DBModeEmbedded {
		// No docker, no probe: rafikid downloads and initialises the server on
		// the first `migrate` below, which is where a failure surfaces.
		st.Mode = installstate.DBModeEmbedded
		changed, err := writeDaemonDB(embeddedDSN, w.out)
		if err != nil {
			return st, dbResult{}, err
		}
		return st, dbResult{DSN: embeddedDSN, Mode: installstate.DBModeEmbedded, ConfigChanged: changed}, nil
	}
	if err := ensureDocker(ctx, r, w, runtime.GOOS); err != nil {
		return st, dbResult{}, err
	}
	return setupManagedDatabase(ctx, r, w, st, savedDSN)
}

// preflightManagedSetup checks the edits possible in every Docker state, then
// plans against the actual state when Docker is already reachable. No installer
// may run before the checks that can be completed without one.
func preflightManagedSetup(ctx context.Context, r runner, st installstate.DB, savedDSN string) (*managedDatabasePlan, error) {
	if st.Port < 0 || st.Port > 65535 {
		return nil, fmt.Errorf("invalid managed database port %d", st.Port)
	}
	// A password-free representative DSN checks both database assignments
	// without requiring credentials, an allocated port, or a Docker daemon.
	if err := checkDaemonDB("postgres://rafiki@127.0.0.1/rafiki"); err != nil {
		return nil, err
	}
	available, _, err := dockerPresent(ctx, r)
	if err != nil {
		return nil, err
	}
	if !available {
		if _, inherited := os.LookupEnv("PGPASSWORD"); inherited {
			if savedDSN == "" || savedDSN == embeddedDSN {
				return nil, fmt.Errorf("unset the process environment's PGPASSWORD before creating a managed database with a generated password")
			}
			// A fresh database cannot use an inherited password. Without
			// Docker, check that the saved DSN is at least usable for reuse.
			if err := checkDaemonDB(savedDSN); err != nil {
				return nil, err
			}
		}
		return nil, nil
	}
	plan, err := planManagedDatabase(ctx, r, st, savedDSN)
	if err != nil {
		return nil, err
	}
	return &plan, nil
}

// setupManagedDatabase never removes the data volume. A missing saved
// connection beside an existing volume is a refusal, not a reset.
func setupManagedDatabase(ctx context.Context, r runner, w *wizard, st installstate.DB, savedDSN string) (installstate.DB, dbResult, error) {
	plan, err := planManagedDatabase(ctx, r, st, savedDSN)
	if err != nil {
		return st, dbResult{}, err
	}
	return plan.apply(ctx, r, w)
}

type managedDatabasePlan struct {
	state                 installstate.DB
	dsn, password, status string
	create, fresh         bool
}

func planManagedDatabase(ctx context.Context, r runner, st installstate.DB, savedDSN string) (managedDatabasePlan, error) {
	st.Mode = installstate.DBModeManaged
	st.Container = managedPGContainer
	st.Volume = managedPGVolume
	st.Image = managedPGImage

	out, _, inspectErr := r.Run(ctx, nil, "docker", "inspect", "-f", "{{.State.Status}}", managedPGContainer)
	status := strings.TrimSpace(string(out))

	if inspectErr != nil {
		// No such container. An existing volume means a prior install's data.
		// A volume inspect error is only "absent" when docker says so; any
		// other error must not be read as absence, or setup would run a fresh
		// container against existing data with a wrong password.
		_, vstderr, verr := r.Run(ctx, nil, "docker", "volume", "inspect", managedPGVolume)
		volumeExists := verr == nil
		if verr != nil && !isNoSuchVolume(string(vstderr)) {
			return managedDatabasePlan{}, fmt.Errorf("docker volume inspect %s: %w: %s", managedPGVolume, verr, strings.TrimSpace(string(vstderr)))
		}
		if volumeExists && (savedDSN == "" || savedDSN == embeddedDSN) {
			return managedDatabasePlan{}, fmt.Errorf("volume %s exists but no database connection is saved; configure database.dsn in rafikid.toml and PGPASSWORD in service.env, or pass --dsn", managedPGVolume)
		}

		port := st.Port
		if port < 0 || port > 65535 {
			return managedDatabasePlan{}, fmt.Errorf("invalid managed database port %d", port)
		}
		if port == 0 {
			p, err := freePort()
			if err != nil {
				return managedDatabasePlan{}, err
			}
			port = p
		}

		// A fresh volume is initialised by this run, so it gets managedPGUser.
		// A volume being re-adopted was initialised by an earlier container:
		// POSTGRES_USER is ignored against an existing data dir, so the role
		// there is whatever its saved DSN names (an install predating
		// managedPGUser connects as `postgres`).
		role := managedPGUser
		var pw string
		if volumeExists {
			stripped, password, explicit, err := splitDaemonDB(savedDSN)
			if err != nil {
				return managedDatabasePlan{}, err
			}
			savedRole := managedDSNRole(stripped)
			pw = password
			if !explicit {
				fileEnv, err := paths.ReadEnvFile(paths.ServiceEnvFile())
				if err != nil {
					return managedDatabasePlan{}, err
				}
				pw = fileEnv["PGPASSWORD"]
			}
			if pw == "" && !explicit {
				return managedDatabasePlan{}, fmt.Errorf("volume %s exists but no database password is saved; restore PGPASSWORD in service.env or pass --dsn", managedPGVolume)
			}
			if savedRole != "" {
				role = savedRole
			}
		} else {
			p, err := randomPassword()
			if err != nil {
				return managedDatabasePlan{}, err
			}
			pw = p
		}

		dsn := managedDSN(role, pw, port)
		if err := checkDaemonDB(dsn); err != nil {
			return managedDatabasePlan{}, err
		}
		st.Port = port
		return managedDatabasePlan{state: st, dsn: dsn, password: pw, create: true, fresh: !volumeExists}, nil
	}

	if status == "running" || status == "exited" || status == "created" {
		if savedDSN == "" || savedDSN == embeddedDSN {
			return managedDatabasePlan{}, fmt.Errorf("%s exists but no database connection is saved; configure database.dsn in rafikid.toml or remove the container (its data is in volume %s)", managedPGContainer, managedPGVolume)
		}
		if err := checkDaemonDB(savedDSN); err != nil {
			return managedDatabasePlan{}, err
		}
	}
	switch status {
	case "running", "exited", "created":
		return managedDatabasePlan{state: st, dsn: savedDSN, status: status}, nil
	default:
		return managedDatabasePlan{}, fmt.Errorf("container %s is in unexpected state %q", managedPGContainer, status)
	}
}

func (plan managedDatabasePlan) apply(ctx context.Context, r runner, w *wizard) (installstate.DB, dbResult, error) {
	st := plan.state
	// Recheck the actual edit after any prerequisite installer has run.
	if err := checkDaemonDB(plan.dsn); err != nil {
		return st, dbResult{}, err
	}
	if plan.create {
		env := []string{"POSTGRES_USER=" + managedPGUser, "POSTGRES_PASSWORD=" + plan.password}
		if _, stderr, rerr := r.Run(ctx, env, dockerRunArgs(st.Port)...); rerr != nil {
			return st, dbResult{}, fmt.Errorf("docker run %s: %s", managedPGContainer, strings.TrimSpace(string(stderr)))
		}
		// Only a fresh volume runs initdb; the entrypoint's temp server stops and
		// restarts before the real one is ready, so wait for its marker before the
		// health wait (which the temp server already satisfies).
		if plan.fresh {
			if err := waitForInitComplete(ctx, r); err != nil {
				return st, dbResult{}, err
			}
		}
		if err := waitForHealthy(ctx, r); err != nil {
			return st, dbResult{}, err
		}
		changed, err := writeDaemonDB(plan.dsn, w.out)
		if err != nil {
			return st, dbResult{}, err
		}
		return st, dbResult{DSN: plan.dsn, Mode: installstate.DBModeManaged, Port: st.Port, ConfigChanged: changed}, nil
	}

	if plan.status == "exited" || plan.status == "created" {
		if _, stderr, err := r.Run(ctx, nil, "docker", "start", managedPGContainer); err != nil {
			return st, dbResult{}, fmt.Errorf("docker start %s: %s", managedPGContainer, strings.TrimSpace(string(stderr)))
		}
		if err := waitForHealthy(ctx, r); err != nil {
			return st, dbResult{}, err
		}
	}
	return st, dbResult{DSN: plan.dsn, Mode: installstate.DBModeManaged, Port: st.Port}, nil
}

// dockerRunArgs is the `docker run` argv. POSTGRES_USER and POSTGRES_PASSWORD
// are bare -e flags so no credential lands in argv; the caller passes both
// values through the runner's env.
func dockerRunArgs(port int) []string {
	return []string{
		"docker", "run", "-d",
		"--name", managedPGContainer,
		"--restart", "unless-stopped",
		"-p", fmt.Sprintf("127.0.0.1:%d:5432", port),
		"-v", managedPGVolume + ":/home/postgres/pgdata",
		"-e", "POSTGRES_USER",
		"-e", "POSTGRES_PASSWORD",
		"-e", "POSTGRES_DB=rafiki",
		"--health-cmd", "pg_isready -U " + managedPGUser + " -d rafiki",
		"--health-interval", "1s",
		"--health-retries", "120",
		managedPGImage,
		"postgres",
		// The managed image keeps preloading timescaledb even though rafiki no
		// longer uses it: the image's own initdb runs CREATE EXTENSION
		// timescaledb, and that extension cannot be created without its library
		// loaded — the server FATALs and the container exits. Telemetry stays
		// off because the library is loaded again.
		"-c", "shared_preload_libraries=timescaledb,pg_textsearch",
		"-c", "timescaledb.telemetry_level=off",
	}
}

// waitForHealthy subscribes to docker's health events before inspecting, so a
// transition that happens between the inspect and the first event is not lost.
// It blocks, via the stream, rather than polling.
func waitForHealthy(ctx context.Context, r runner) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()

	reader, err := r.Stream(ctx,
		"docker", "events",
		"--filter", "container="+managedPGContainer,
		"--filter", "event=health_status",
		"--format", "{{.Status}}",
	)
	if err != nil {
		return fmt.Errorf("docker events: %w", err)
	}
	defer func() { _ = reader.Close() }()

	out, _, _ := r.Run(ctx, nil, "docker", "inspect", "-f", "{{.State.Health.Status}}", managedPGContainer)
	if strings.TrimSpace(string(out)) == "healthy" {
		return nil
	}

	scanner := bufio.NewScanner(reader)
	for scanner.Scan() {
		if strings.TrimSpace(scanner.Text()) == "health_status: healthy" {
			return nil
		}
	}
	if ctx.Err() != nil {
		return fmt.Errorf("timed out waiting for %s to become healthy: %w\n%s", managedPGContainer, ctx.Err(), lastDockerLogs(ctx, r))
	}
	return fmt.Errorf("docker events stream ended before %s became healthy\n%s", managedPGContainer, lastDockerLogs(ctx, r))
}

// waitForInitComplete blocks until the postgres entrypoint's TEMPORARY init
// server has stopped and the real one accepts connections: initCompleteMarker,
// then the next readyMarker. On a fresh volume the temp server satisfies
// pg_isready (and so the container's health check), so waiting for health —
// or for the init marker alone — returns while the real server is still
// starting and migrate fails with "the database system is starting up". The
// stream is `docker logs -f` (never a poll): the lines arrive as postgres
// prints them, and the stream is otherwise killed by the context.
func waitForInitComplete(ctx context.Context, r runner) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()

	reader, err := r.Stream(ctx, "docker", "logs", "-f", managedPGContainer)
	if err != nil {
		return fmt.Errorf("docker logs -f %s: %w", managedPGContainer, err)
	}
	defer func() { _ = reader.Close() }()

	scanner := bufio.NewScanner(reader)
	initDone := false
	for scanner.Scan() {
		line := scanner.Text()
		switch {
		case strings.Contains(line, initCompleteMarker):
			initDone = true
		case initDone && strings.Contains(line, readyMarker):
			return nil
		}
	}
	if ctx.Err() != nil {
		return fmt.Errorf("timed out waiting for %s to finish initdb: %w\n%s", managedPGContainer, ctx.Err(), lastDockerLogs(ctx, r))
	}
	return fmt.Errorf("docker logs stream ended before %s finished initdb\n%s", managedPGContainer, lastDockerLogs(ctx, r))
}

// lastDockerLogs returns the tail of the container's logs for a failure
// message. It uses a fresh context: the caller's may already be expired, and a
// cancelled exec would return nothing.
func lastDockerLogs(ctx context.Context, r runner) string {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	out, _, err := r.Run(ctx, nil, "docker", "logs", "--tail", "20", managedPGContainer)
	if err != nil {
		return ""
	}
	return string(out)
}

// migrateDatabase runs rafikid migrate against dsn. The DSN travels in the
// environment (RAFIKI_DB), never in argv.
//
// live is where the embedded migrate's own progress lines go as they are
// written; setup passes its own output writer, so every line an operator reads
// during `rafiki setup` comes out of one stream (and a test captures the same
// stream instead of the process's stderr).
//
// The failure hint depends on the mode. On an embedded install the whole
// download, checksum verification and initdb happen inside this exec, so
// telling the operator about server extensions would point them at the wrong
// thing entirely — the first thing they read on the most likely failure.
func migrateDatabase(ctx context.Context, r runner, rafikidPath, dsn string, mode installstate.DBMode, live io.Writer) error {
	env := []string{"RAFIKI_DB=" + dsn}
	var stderr []byte
	var err error
	if mode == installstate.DBModeEmbedded {
		// The first embedded migrate downloads tens of megabytes and runs initdb,
		// so rafikid's own progress lines are shown as they are written.
		_, stderr, err = r.RunLive(ctx, env, live, rafikidPath, "migrate")
	} else {
		_, stderr, err = r.Run(ctx, env, rafikidPath, "migrate")
	}
	if err != nil {
		hint := "hint: a bring-your-own database needs vector and pg_textsearch (with shared_preload_libraries=pg_textsearch) for recall search"
		if mode == installstate.DBModeEmbedded {
			hint = fmt.Sprintf("hint: rafikid runs this PostgreSQL itself, so a failure here is usually the binary download, its checksum, or an unwritable data directory. It keeps its data under %s and the server's own log under %s", paths.DataDir(), paths.StateDir())
		}
		return fmt.Errorf("%w\n%s\n%s", err, strings.TrimSpace(string(stderr)), hint)
	}
	return nil
}

// managedDSN builds the connection string for the rafiki-owned container. The
// role is a parameter rather than managedPGUser because a container rebuilt
// over an existing volume keeps the role that volume was initialised with, and
// its saved DSN is the only record of which role that is.
func managedDSN(role, password string, port int) string {
	return (&url.URL{Scheme: "postgres", User: url.UserPassword(role, password), Host: net.JoinHostPort("127.0.0.1", strconv.Itoa(port)), Path: "/rafiki", RawQuery: "sslmode=disable"}).String()
}

// managedDSNRole reads the role from the same URL form managedDSN writes.
func managedDSNRole(dsn string) string {
	u, err := url.Parse(dsn)
	if err != nil {
		return ""
	}
	return u.User.Username()
}

// isNoSuchVolume reports whether a docker volume inspect stderr means the
// volume does not exist. Any other failure (e.g. the daemon is unreachable)
// must not be treated as absence.
func isNoSuchVolume(stderr string) bool {
	lower := strings.ToLower(stderr)
	return strings.Contains(lower, "no such volume")
}

// randomPassword returns 24 random bytes hex-encoded.
func randomPassword() (string, error) {
	b := make([]byte, 24)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}

// freePort returns the first port in 5432..5499 that can be listened on.
func freePort() (int, error) {
	for p := 5432; p <= 5499; p++ {
		l, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", p))
		if err != nil {
			continue
		}
		_ = l.Close()
		return p, nil
	}
	return 0, fmt.Errorf("no free port in 5432..5499")
}
