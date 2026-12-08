package embedpg

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strconv"

	"strings"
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
}

func TestSettingsStaleComparesStartedCopy(t *testing.T) {
	c := assert.NewAborting(t)
	tree := t.TempDir()
	s := staleServer(t, filepath.Join(tree, "bin", "postgres"), tree)
	s.Settings = []Setting{{Name: "work_mem", Value: "8MB"}}
	c.True(s.stale(), "missing started copy is stale")
	writeStartedConf(t, s, s.rafikiConfBody())
	c.False(s.stale(), "matching started copy is current")
	s.Settings = []Setting{{Name: "work_mem", Value: "24MB"}}
	c.NoError(s.writeRafikiConf())
	c.True(s.stale(), "rewriting rafiki.conf does not make a running server current")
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
	err := s.startWithRollback(context.Background(), false)
	c.Error(err)
	c.StrContains(err.Error(), "work_mem = '24MB'")
	c.StrContains(err.Error(), "work_mem = '8MB'")
	c.Eq(previous, readSettingsFile(t, s, startedConfName), "failed attempts never change the started copy")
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
