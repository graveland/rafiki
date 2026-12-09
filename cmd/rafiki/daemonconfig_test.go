package main

import (
	"io"
	"os"
	"reflect"
	"strings"
	"testing"

	"go.graveland.dev/rafiki/pkg/paths"
	"go.graveland.dev/rafiki/pkg/rafikidconfig"
)

func daemonConfigValues(t *testing.T, names ...string) map[string]string {
	t.Helper()
	got, err := readDaemonTOMLEnv(paths.DaemonConfigFile(), names...)
	if err != nil {
		t.Fatal(err)
	}
	return got
}

func TestDaemonConfigDatabase(t *testing.T) {
	for _, tc := range []struct{ name, input, mode, dsn, password string }{
		{"embedded", "embedded", "embedded", "", ""},
		{"external", "postgres://u@host/db", "external", "postgres://u@host/db", ""},
		{"external password", "postgres://u:hunter2@host/db", "external", "postgres://u@host/db", "hunter2"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, envFile := serviceEnvFixture(t)
			if _, err := paths.SetEnvFile(envFile, map[string]string{paths.DB: tc.input}, "legacy database"); err != nil {
				t.Fatal(err)
			}
			if err := setDaemonDB(tc.input); err != nil {
				t.Fatal(err)
			}
			cfg, err := rafikidconfig.Load(paths.DaemonConfigFile())
			if err != nil {
				t.Fatal(err)
			}
			if cfg.Database.Mode == nil || *cfg.Database.Mode != tc.mode {
				t.Fatal("unexpected database mode")
			}
			if (tc.dsn == "" && cfg.Database.DSN != nil) || (tc.dsn != "" && (cfg.Database.DSN == nil || *cfg.Database.DSN != tc.dsn)) {
				t.Fatal("unexpected stored DSN")
			}
			env, err := paths.ReadEnvFile(envFile)
			if err != nil {
				t.Fatal(err)
			}
			if _, exists := env[paths.DB]; exists || env["PGPASSWORD"] != tc.password {
				t.Fatal("unexpected active database environment")
			}
			body, err := os.ReadFile(envFile)
			if err != nil || !strings.Contains(string(body), "# RAFIKI_DB=") {
				t.Fatal("legacy setting was not commented out")
			}
			if changed, err := writeDaemonDB(tc.input, io.Discard); err != nil || changed {
				t.Fatalf("repeat write: changed=%t err=%v", changed, err)
			}
		})
	}
}

func TestDaemonConfigEmbeddedRefusesExistingDSN(t *testing.T) {
	serviceEnvFixture(t)
	dsn := "user=test dbname=rafiki"
	if err := setDaemonDB(dsn); err != nil {
		t.Fatal(err)
	}
	if err := setDaemonDB(embeddedDSN); err == nil || !strings.Contains(err.Error(), "database.dsn") {
		t.Fatalf("unexpected error: %v", err)
	}
	if got := daemonConfigValues(t, paths.DB)[paths.DB]; got != dsn {
		t.Fatalf("database changed to %q", got)
	}
}

func TestDaemonConfigProxySettings(t *testing.T) {
	_, envFile := serviceEnvFixture(t)
	if _, err := paths.SetEnvFile(envFile, map[string]string{paths.ProxyListen: ":9000"}, "legacy listener"); err != nil {
		t.Fatal(err)
	}
	if err := setDaemonSetting(paths.ProxyListen, "127.0.0.1:8035"); err != nil {
		t.Fatal(err)
	}
	if err := setDaemonSetting(paths.ProxyKinds, "claude,fundi"); err != nil {
		t.Fatal(err)
	}
	if err := setDaemonSetting("UNKNOWN", "value"); err == nil {
		t.Fatal("unregistered setting was accepted")
	}
	cfg, err := rafikidconfig.Load(paths.DaemonConfigFile())
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Proxy.Listen == nil || *cfg.Proxy.Listen != "127.0.0.1:8035" || cfg.Proxy.Kinds == nil || !reflect.DeepEqual(*cfg.Proxy.Kinds, []string{"claude", "fundi"}) {
		t.Fatal("unexpected proxy config")
	}
	env, err := paths.ReadEnvFile(envFile)
	if err != nil || len(env) != 0 {
		t.Fatal("legacy listener still overrides TOML")
	}
}

func setDaemonDB(dsn string) error {
	_, err := writeDaemonDB(dsn, io.Discard)
	return err
}

func setDaemonSetting(env, value string) error {
	_, err := writeDaemonSetting(env, value)
	return err
}
