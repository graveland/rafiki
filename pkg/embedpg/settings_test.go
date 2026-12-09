package embedpg

import (
	"bytes"
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/multigres/testkit/assert"
)

func TestRafikiConfWritesSettingsInOrder(t *testing.T) {
	c := assert.NewAborting(t)
	s := Server{DataDir: t.TempDir(), Settings: []Setting{
		{Name: "work_mem", Value: "24MB"},
		{Name: "cluster_name", Value: "test's \\ cluster\nnext line"},
	}}
	c.NoError(s.writeRafikiConf())
	body := readSettingsFile(t, s, rafikiConfName)
	c.Eq(s.rafikiConfBody(), body)
	c.True(strings.HasSuffix(body, "shared_preload_libraries = 'pg_textsearch'\n"+
		"work_mem = '24MB'\n"+`cluster_name = 'test''s \\ cluster\nnext line'`+"\n"), "rafiki.conf: %s", body)
}

func TestRafikiConfRefusesReservedAndInvalidSettings(t *testing.T) {
	for _, name := range []string{
		"listen_addresses", "port", "unix_socket_directories", "unix_socket_permissions", "shared_preload_libraries",
		"include", "include_if_exists", "include_dir",
		"", "Work_mem", "work.mem", "work-mem", "work_mem2", "work_mem\nport",
	} {
		t.Run(name, func(t *testing.T) {
			c := assert.NewAborting(t)
			s := Server{DataDir: t.TempDir()}
			c.NoError(s.writeRafikiConf())
			before := readSettingsFile(t, s, rafikiConfName)
			s.Settings = []Setting{{Name: name, Value: "1"}}
			err := s.writeRafikiConf()
			c.Error(err)
			c.StrContains(err.Error(), strconv.Quote(name))
			c.Eq(before, readSettingsFile(t, s, rafikiConfName), "invalid setting leaves config untouched")
		})
	}
}

func TestRollbackRejectsIncompatibleStartedCopy(t *testing.T) {
	c := assert.NewAborting(t)
	s := Server{DataDir: "/tmp/new-install", Settings: []Setting{{Name: "cluster_name", Value: "test's \\ name\n"}}}
	body := s.rafikiConfBody()
	c.True(s.canRestoreConf(body), "generated config with escapes can be restored")
	foreign := s
	foreign.DataDir = "/tmp/old-install"
	c.False(s.canRestoreConf(foreign.rafikiConfBody()), "cannot restore another install's socket path")
	c.False(s.canRestoreConf(body+"listen_addresses = '*'\n"), "cannot override fixed settings")
	c.False(s.canRestoreConf(body+"work_mem = '8MB' port = '5433'\n"), "cannot restore a non-generated tuning line")
	for _, name := range []string{"include", "include_if_exists", "include_dir"} {
		c.False(s.canRestoreConf(body+name+" = 'other'\n"), "cannot restore %s directive", name)
	}
}

func writeStartedConf(t *testing.T, s Server, body string) {
	t.Helper()
	assert.NewAborting(t).NoError(os.WriteFile(filepath.Join(s.DataDir, startedConfName), []byte(body), 0o600))
}

func readSettingsFile(t *testing.T, s Server, name string) string {
	t.Helper()
	body, err := os.ReadFile(filepath.Join(s.DataDir, name))
	assert.NewAborting(t).NoError(err, "read %s", name)
	return string(body)
}

func TestRollbackJoinsStartFailures(t *testing.T) {
	s, _ := fakePgCtl(t, `case "$1" in
status) exit 3 ;;
start) cat "$6/rafiki.conf" >&2; exit 1 ;;
esac`)
	c := assert.NewAborting(t)
	c.NoError(os.MkdirAll(s.DataDir, 0o700))
	s.Settings = []Setting{{Name: "work_mem", Value: "8MB"}}
	previous := s.rafikiConfBody()
	writeStartedConf(t, s, previous)
	s.Settings = []Setting{{Name: "work_mem", Value: "24MB"}}
	c.NoError(s.writeRafikiConf())
	err := s.startWithRollback(context.Background(), false, []byte(previous))
	c.Error(err)
	c.StrContains(err.Error(), "work_mem = '24MB'")
	c.StrContains(err.Error(), "work_mem = '8MB'")
	c.Eq(previous, readSettingsFile(t, s, startedConfName), "failed attempts never change the started copy")
}

// Drive the rollback decision with pg_ctl exit codes, without a server or DSN.
func TestRollbackAfterFailedStart(t *testing.T) {
	for _, tc := range []struct {
		name       string
		sameConf   bool
		replacing  bool
		running    bool
		foreign    bool
		wantRetry  bool
		wantStatus bool
		message    string
	}{
		{name: "restore previous settings after restart", replacing: true, wantRetry: true, wantStatus: true,
			message: "the server did not start with the new settings (work_mem); restored the previous rafiki.conf and started on it"},
		{name: "restore previous settings from stopped", wantRetry: true, wantStatus: true,
			message: "the server did not start with the new settings (work_mem); restored the previous rafiki.conf and started on it"},
		{name: "stopped with same settings", sameConf: true},
		{name: "postmaster already running", running: true, wantStatus: true},
		{name: "incompatible saved copy", foreign: true,
			message: "previous rafiki.conf is not a generated config for this data directory; not restoring it"},
		{name: "binary-only retry", sameConf: true, replacing: true, wantRetry: true, wantStatus: true,
			message: "the first start failed; started again with the same rafiki.conf"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			status := "exit 3"
			if tc.running {
				status = "exit 0"
			}
			s, log := fakePgCtl(t, `case "$1" in
	status) `+status+` ;;
	start)
		if [ ! -e "$6/first.conf" ]; then
			cp "$6/rafiki.conf" "$6/first.conf" || exit 99
			echo 'first start diagnostic' >&2
			exit 42
		fi
		cp "$6/rafiki.conf" "$6/retry.conf" ;;
	*) exit 99 ;;
	esac`)
			c := assert.NewAborting(t)
			c.NoError(os.MkdirAll(s.DataDir, 0o700))
			s.Settings = []Setting{{Name: "work_mem", Value: "24MB"}}
			c.NoError(s.writeRafikiConf())
			desired := readSettingsFile(t, s, rafikiConfName)
			previous := desired
			if !tc.sameConf {
				old := s
				old.Settings = []Setting{{Name: "work_mem", Value: "8MB"}}
				if tc.foreign {
					old.DataDir += "-elsewhere"
				}
				previous = old.rafikiConfBody()
			}
			writeStartedConf(t, s, previous)
			confPath := filepath.Join(s.DataDir, rafikiConfName)
			before, err := os.Stat(confPath)
			c.NoError(err)

			err = s.startWithRollback(context.Background(), tc.replacing, []byte(previous))

			c.ErrorContains(err, "first start diagnostic")
			var exitErr *exec.ExitError
			c.True(errors.As(err, &exitErr), "the initial pg_ctl exit error must remain wrapped")
			c.Eq(42, exitErr.ExitCode())
			if tc.message != "" {
				c.ErrorContains(err, tc.message)
			}
			c.Eq(desired, readSettingsFile(t, s, "first.conf"))
			c.Eq(previous, readSettingsFile(t, s, startedConfName))
			wantConfig := desired
			wantVerbs := []string{"start"}
			if tc.wantStatus {
				wantVerbs = append(wantVerbs, "status")
			}
			if tc.wantRetry {
				wantVerbs = append(wantVerbs, "start")
				wantConfig = previous
				c.Eq(previous, readSettingsFile(t, s, "retry.conf"))
			}
			assertPgCtlVerbs(t, log, wantVerbs...)
			c.Eq(wantConfig, readSettingsFile(t, s, rafikiConfName))
			if wantConfig == desired {
				after, err := os.Stat(confPath)
				c.NoError(err)
				c.True(os.SameFile(before, after), "an unchanged config is not rewritten")
			}
		})
	}
}

func assertPgCtlVerbs(t *testing.T, log string, want ...string) {
	t.Helper()
	var verbs []string
	for _, call := range pgCtlCalls(t, log) {
		verb, _, _ := strings.Cut(call, " ")
		verbs = append(verbs, verb)
	}
	assert.NewAborting(t).EqDeep(want, verbs, "pg_ctl verb sequence")
}

func TestRollbackRecoversAfterStartCancellation(t *testing.T) {
	s, log := fakePgCtl(t, `case "$1" in
	status) exit 3 ;;
	start)
		if [ ! -e "$6/first-start" ]; then
			: > "$6/first-start" || exit 99
			exec /bin/sleep 60
		fi
		cp "$6/rafiki.conf" "$6/retry.conf" ;;
	*) exit 99 ;;
	esac`)
	c := assert.NewAborting(t)
	c.NoError(os.MkdirAll(s.DataDir, 0o700))
	previous := s.rafikiConfBody()
	writeStartedConf(t, s, previous)
	s.Settings = []Setting{{Name: "work_mem", Value: "24MB"}}
	c.NoError(s.writeRafikiConf())

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	// Cancel only once the first pg_ctl is in flight. exec sleep gives the Go
	// subprocess cancellation a single process to kill, with no child holding pipes.
	go func() {
		ticker := time.NewTicker(time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if _, err := os.Stat(filepath.Join(s.DataDir, "first-start")); err == nil {
					cancel()
					return
				}
			}
		}
	}()
	err := s.startWithRollback(ctx, false, []byte(previous))

	c.ErrorIs(err, context.Canceled)
	var exitErr *exec.ExitError
	c.True(errors.As(err, &exitErr), "the interrupted pg_ctl exit error must remain wrapped")
	c.ErrorContains(err, "the first start was interrupted; restored the previous rafiki.conf and started on it")
	c.NotStrContains(err.Error(), "did not start with the new settings")
	assertPgCtlVerbs(t, log, "start", "status", "start")
	c.Eq(previous, readSettingsFile(t, s, "retry.conf"))
	c.Eq(previous, readSettingsFile(t, s, rafikiConfName))
	c.Eq(previous, readSettingsFile(t, s, startedConfName))
}

func TestRealServerRestartsOntoChangedSettings(t *testing.T) {
	s := realServer(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	c := assert.NewAborting(t)
	s.Settings = []Setting{{Name: "work_mem", Value: "8MB"}}
	var progress bytes.Buffer
	s.Progress = &progress
	_, err := s.Ensure(ctx)
	c.NoError(err)
	pid := postmasterPID(t, s)
	info, err := os.Stat(filepath.Join(s.DataDir, startedConfName))
	c.NoError(err)
	c.Eq(os.FileMode(0o600), info.Mode().Perm())

	s.Settings = []Setting{{Name: "work_mem", Value: "24MB"}}
	s.RestartStale = func() bool { return true }
	_, err = s.Ensure(ctx)
	c.NoError(err)
	c.True(pid != postmasterPID(t, s), "postmaster PID must change")
	c.StrContains(progress.String(), "embedded PostgreSQL settings changed; restarting it")
	c.Eq(s.rafikiConfBody(), readSettingsFile(t, s, startedConfName))
	psql := filepath.Join(s.BinDir, "bin", "psql")
	out, err := command(ctx, psql, "-XAt", "-d", s.MaintenanceDSN(), "-c", "SHOW work_mem").CombinedOutput()
	c.NoError(err, "psql: %s", out)
	c.Eq("24MB", strings.TrimSpace(string(out)))
}

func TestRealServerRestoresSettingsAfterFailedStart(t *testing.T) {
	requireRealServer(t)
	for _, wasRunning := range []bool{true, false} {
		name := "stopped"
		if wasRunning {
			name = "running"
		}
		t.Run(name, func(t *testing.T) {
			s := realServer(t)
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
			defer cancel()
			c := assert.NewAborting(t)
			_, err := s.Ensure(ctx)
			c.NoError(err)
			previous := readSettingsFile(t, s, startedConfName)
			if !wasRunning {
				c.NoError(s.Stop(ctx))
			}

			s.Settings = []Setting{{Name: "shared_buffers", Value: "999TB"}}
			s.RestartStale = func() bool { return true }
			_, err = s.Ensure(ctx)
			c.Error(err)
			c.StrContains(err.Error(), "the server did not start with the new settings (shared_buffers); restored the previous rafiki.conf and started on it")
			running, err := s.Status(ctx)
			c.NoError(err)
			c.True(running, "server is running after rollback")
			c.Eq(previous, readSettingsFile(t, s, rafikiConfName))
			c.Eq(previous, readSettingsFile(t, s, startedConfName))
		})
	}
}

func TestRealServerKeepsRunningWhenRestartRefused(t *testing.T) {
	s := realServer(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	c := assert.NewAborting(t)
	s.Settings = []Setting{{Name: "work_mem", Value: "8MB"}}
	var progress bytes.Buffer
	s.Progress = &progress
	_, err := s.Ensure(ctx)
	c.NoError(err)
	pid := postmasterPID(t, s)
	previous := readSettingsFile(t, s, startedConfName)

	s.Settings = []Setting{{Name: "work_mem", Value: "24MB"}}
	s.RestartStale = func() bool { return false }
	_, err = s.Ensure(ctx)
	c.NoError(err)
	c.Eq(pid, postmasterPID(t, s), "same postmaster must still be running")
	c.Eq(previous, readSettingsFile(t, s, startedConfName))
	c.Eq(s.rafikiConfBody(), readSettingsFile(t, s, rafikiConfName))
	c.StrContains(progress.String(), "embedded PostgreSQL is running with settings other than rafiki.conf; restart the rafiki service (or stop the server) to apply them")
}

// The PID is the first line of postmaster.pid. postmaster.opts holds argv.
func postmasterPID(t *testing.T, s Server) string {
	t.Helper()
	pid, _, _ := strings.Cut(readSettingsFile(t, s, "postmaster.pid"), "\n")
	return pid
}

func TestEnsureKeepsRunningWithoutSafeRollbackConfig(t *testing.T) {
	for _, tc := range []struct {
		name       string
		setup      func(*testing.T, Server)
		want       string
		wantRemedy bool
	}{
		{"marker-directory", func(t *testing.T, s Server) {
			assert.NewAborting(t).NoError(os.Mkdir(filepath.Join(s.DataDir, startedConfName), 0o700))
		}, "reading previous settings:", false},
		{"marker-fifo", func(t *testing.T, s Server) {
			assert.NewAborting(t).NoError(syscall.Mkfifo(filepath.Join(s.DataDir, startedConfName), 0o600))
		}, "reading previous settings:", false},
		{"marker-incompatible", func(t *testing.T, s Server) {
			writeStartedConf(t, s, s.fixedRafikiConfBody()+"listen_addresses = 'unsafe-marker-value'\n")
		}, "is not a generated config for this data directory", true},
		{"legacy-not-fixed", func(t *testing.T, s Server) {
			s.Settings = []Setting{{Name: "cluster_name", Value: "unsafe-legacy-value"}}
			assert.NewAborting(t).NoError(s.writeRafikiConf())
		}, "does not match the generated fixed config", true},
		{"legacy-not-included", func(t *testing.T, s Server) {
			assert.NewAborting(t).NoError(os.WriteFile(filepath.Join(s.DataDir, "postgresql.conf"), nil, 0o600))
		}, "does not include rafiki.conf", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, log := fakeRunningServer(t)
			c := assert.NewAborting(t)
			c.NoError(os.WriteFile(filepath.Join(s.DataDir, "postmaster.opts"), []byte(filepath.Join(s.BinDir, "bin", "postgres")+"\n"), 0o600))
			tc.setup(t, s)
			conf := readSettingsFile(t, s, rafikiConfName)
			mainConf := readSettingsFile(t, s, "postgresql.conf")
			s.Settings = []Setting{{Name: "work_mem", Value: "24MB"}}
			s.RestartStale = func() bool { return true }
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_, err := s.Ensure(ctx)
			c.ErrorContains(err, tc.want)
			if tc.wantRemedy {
				c.ErrorContains(err, "leaving the server running")
				c.ErrorContains(err, "stop the Rafiki daemon (rafiki service stop if installed as a service)")
				c.ErrorContains(err, "wait for other database commands to finish")
				c.ErrorContains(err, "If PostgreSQL is still running, run as its owner:")
				c.ErrorContains(err, shellQuote(filepath.Join(s.BinDir, "bin", "pg_ctl"))+" -D "+shellQuote(s.DataDir)+" stop -m fast -w -t 60")
				c.ErrorContains(err, "Then retry after PostgreSQL has stopped.")
			}
			c.NotStrContains(err.Error(), "unsafe-marker-value")
			c.NotStrContains(err.Error(), "unsafe-legacy-value")
			c.NotStrContains(err.Error(), "24MB")
			assertPgCtlVerbs(t, log, "status")
			c.Eq(conf, readSettingsFile(t, s, rafikiConfName))
			c.Eq(mainConf, readSettingsFile(t, s, "postgresql.conf"))
		})
	}
}

func TestRealServerAdoptsLegacyConfigBeforeFailedRestart(t *testing.T) {
	requireRealServer(t)
	for _, refusedFirst := range []bool{false, true} {
		name := "restart-allowed"
		if refusedFirst {
			name = "restart-refused-first"
		}
		t.Run(name, func(t *testing.T) {
			s := realServer(t)
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
			defer cancel()
			c := assert.NewAborting(t)
			c.NoError(s.ensureBinaries(ctx))
			c.NoError(s.initIfNeeded(ctx))
			c.NoError(s.prepareDataDir())
			c.NoError(os.MkdirAll(filepath.Dir(s.LogPath), 0o700))
			previous := readSettingsFile(t, s, rafikiConfName)
			pgctl := filepath.Join(s.BinDir, "bin", "pg_ctl")
			out, err := command(ctx, pgctl, "start", "-w", "-t", "60", "-D", s.DataDir, "-l", s.LogPath).CombinedOutput()
			c.NoError(err, "legacy start: %s", out)
			pid := postmasterPID(t, s)
			marker := filepath.Join(s.DataDir, startedConfName)
			_, err = os.Stat(marker)
			c.ErrorIs(err, os.ErrNotExist)

			s.Settings = []Setting{{Name: "shared_buffers", Value: "999TB"}}
			if refusedFirst {
				var progress bytes.Buffer
				s.Progress = &progress
				s.RestartStale = func() bool { return false }
				_, err := s.Ensure(ctx)
				c.NoError(err)
				c.Eq(pid, postmasterPID(t, s))
				c.StrContains(progress.String(), "embedded PostgreSQL is running with settings other than rafiki.conf")
				c.Eq(previous, readSettingsFile(t, s, startedConfName))
				c.Eq(s.rafikiConfBody(), readSettingsFile(t, s, rafikiConfName))
			}

			s.RestartStale = func() bool { return true }
			_, err = s.Ensure(ctx)
			c.ErrorContains(err, "the server did not start with the new settings (shared_buffers); restored the previous rafiki.conf and started on it")
			c.True(pid != postmasterPID(t, s), "recovery must start a new postmaster")
			c.Eq(previous, readSettingsFile(t, s, rafikiConfName))
			c.Eq(previous, readSettingsFile(t, s, startedConfName))
			psql := filepath.Join(s.BinDir, "bin", "psql")
			out, err = command(ctx, psql, "-XAt", "-d", s.MaintenanceDSN(), "-c", "SELECT 1").CombinedOutput()
			c.NoError(err, "psql after recovery: %s", out)
			c.Eq("1", strings.TrimSpace(string(out)))
		})
	}
}
