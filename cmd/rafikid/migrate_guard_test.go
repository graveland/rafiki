// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/multigres/testkit/assert"
)

func stubDaemonListening(t *testing.T, listening bool) {
	t.Helper()
	orig := daemonListening
	t.Cleanup(func() { daemonListening = orig })
	daemonListening = func() (bool, string) { return listening, "/run/rafiki/controller.sock" }
}

func TestMigrateRefusesTheEmbeddedDatabaseUnderALocalDaemon(t *testing.T) {
	c := assert.NewAborting(t)
	stubDaemonListening(t, true)

	cmd := newMigrateCmd()
	cmd.SetArgs([]string{"--db", embeddedDSN})
	err := cmd.Execute()

	c.Error(err, "migrate must refuse the embedded database while the local daemon listens")
	c.StrContains(err.Error(), "/run/rafiki/controller.sock")
	c.StrContains(err.Error(), "--force")
}

func TestMigrateLocalDaemonCheckCoversOnlyTheEmbeddedDatabase(t *testing.T) {
	c := assert.NewAborting(t)
	stubDaemonListening(t, true)
	c.NoError(refuseMigrateUnderLocalDaemon("postgres://u@db.example/other"),
		"a local daemon says nothing about an external database")

	stubDaemonListening(t, false)
	c.NoError(refuseMigrateUnderLocalDaemon(embeddedDSN), "no daemon listening")
}

// migrateGuardScratch creates an empty scratch database and returns its DSN.
func migrateGuardScratch(t *testing.T) string {
	t.Helper()
	c := assert.NewAborting(t)
	dsn := os.Getenv("RAFIKI_TEST_DSN")
	if dsn == "" {
		t.Skip("RAFIKI_TEST_DSN not set; skipping integration test")
	}
	ctx := context.Background()
	admin, err := pgxpool.New(ctx, dsn)
	c.NoError(err, "connect admin")
	t.Cleanup(admin.Close)
	name := fmt.Sprintf("rafiki_migrate_guard_%d", time.Now().UnixNano())
	_, err = admin.Exec(ctx, "CREATE DATABASE "+name)
	c.NoError(err, "create scratch db")
	t.Cleanup(func() { _, _ = admin.Exec(context.Background(), "DROP DATABASE "+name+" WITH (FORCE)") })
	u, err := url.Parse(dsn)
	if err != nil || (u.Scheme != "postgres" && u.Scheme != "postgresql") {
		// Keyword/value form: the last dbname wins.
		return dsn + " dbname=" + name
	}
	u.Path = "/" + name
	return u.String()
}

func TestMigrateRefusesADatabaseADaemonIsConnectedTo(t *testing.T) {
	c := assert.NewAborting(t)
	stubDaemonListening(t, false)
	dsn := migrateGuardScratch(t)
	ctx := context.Background()

	cfg, err := pgx.ParseConfig(dsn)
	c.NoError(err, "parse scratch dsn")
	cfg.RuntimeParams["application_name"] = daemonApplicationName
	daemonConn, err := pgx.ConnectConfig(ctx, cfg)
	c.NoError(err, "connect as a daemon")
	daemonPID := daemonConn.PgConn().PID()

	cmd := newMigrateCmd()
	cmd.SetArgs([]string{"--db", dsn})
	err = cmd.Execute()
	c.Error(err, "migrate must refuse a database a daemon is connected to")
	c.StrContains(err.Error(), fmt.Sprintf("backend pid %d", daemonPID))

	var applied bool
	c.NoError(daemonConn.QueryRow(ctx,
		`SELECT to_regclass('public.rafiki_schema_migrations') IS NOT NULL`).Scan(&applied), "read schema")
	c.False(applied, "a refused migrate must change nothing")

	cmd = newMigrateCmd()
	cmd.SetArgs([]string{"--db", dsn, "--force"})
	c.NoError(cmd.Execute(), "--force migrates under the daemon")

	c.NoError(daemonConn.Close(ctx), "disconnect the daemon")
	cmd = newMigrateCmd()
	cmd.SetArgs([]string{"--db", dsn})
	c.NoError(cmd.Execute(), "with no daemon connected migrate proceeds")
}
