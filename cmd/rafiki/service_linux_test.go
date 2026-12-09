//go:build linux

package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"go.graveland.dev/rafiki/pkg/paths"
)

// testSpec returns a minimal serviceSpec for template rendering tests.
func testSpec() serviceSpec {
	return serviceSpec{
		DaemonBinary: "/usr/local/bin/rafikid",
		HomeEnv:      "/home/testuser",
		LogPath:      "/home/testuser/.local/state/rafiki/controller.log",
		PathEnv:      "/usr/local/bin:/usr/bin:/bin",
	}
}

func TestRenderUnit_ContainsSpecFields(t *testing.T) {
	content, err := renderServiceConfig(testSpec(), "rafiki daemon")
	if err != nil {
		t.Fatalf("renderServiceConfig: %v", err)
	}

	for _, want := range []string{
		"/usr/local/bin/rafikid",
		"/home/testuser",
		"/usr/local/bin:/usr/bin:/bin",
		"controller.log",
	} {
		if !strings.Contains(content, want) {
			t.Errorf("unit file missing %q\ngot:\n%s", want, content)
		}
	}
}

func TestRenderUnit_Format(t *testing.T) {
	content, err := renderServiceConfig(testSpec(), "rafiki daemon")
	if err != nil {
		t.Fatalf("renderServiceConfig: %v", err)
	}

	checks := []string{
		"[Unit]",
		"[Service]",
		"[Install]",
		"Description=rafiki daemon",
		"After=default.target",
		"Restart=on-failure",
		"WantedBy=default.target",
		"Environment=HOME=",
		"Environment=PATH=",
	}
	for _, c := range checks {
		if !strings.Contains(content, c) {
			t.Errorf("unit file missing %q", c)
		}
	}
}

func TestRenderUnit_IncludesCapturedEnv(t *testing.T) {
	spec := testSpec()
	spec.ExtraEnv = map[string]string{
		"RAFIKI_URL": "postgres://postgres@localhost:5432/rafiki?sslmode=disable",
	}
	out, err := renderServiceConfig(spec, "rafiki daemon")
	if err != nil {
		t.Fatalf("renderServiceConfig: %v", err)
	}
	want := "Environment=RAFIKI_URL=postgres://postgres@localhost:5432/rafiki?sslmode=disable"
	if !strings.Contains(out, want) {
		t.Errorf("unit missing %q\n---\n%s", want, out)
	}
}

// systemd splits an unquoted Environment= assignment on whitespace, so a value
// containing a space would truncate at the first one and the remainder would be
// parsed as a second malformed assignment.
func TestRenderUnit_QuotesValuesWithSpaces(t *testing.T) {
	spec := testSpec()
	spec.ExtraEnv = map[string]string{"RAFIKI_INSTRUCTIONS": "/home/u/My Docs/instructions.md"}
	out, err := renderServiceConfig(spec, "rafiki daemon")
	if err != nil {
		t.Fatalf("renderServiceConfig: %v", err)
	}
	want := `Environment="RAFIKI_INSTRUCTIONS=/home/u/My Docs/instructions.md"`
	if !strings.Contains(out, want) {
		t.Errorf("unit missing quoted assignment %q\n---\n%s", want, out)
	}
}

func TestUnitQuote(t *testing.T) {
	for _, tc := range []struct{ in, want string }{
		{"K=simple", "K=simple"},
		{"K=with space", `"K=with space"`},
		{`K=has"quote`, `"K=has\"quote"`},
		{`K=has\backslash`, `"K=has\\backslash"`},
	} {
		if got := unitQuote(tc.in); got != tc.want {
			t.Errorf("unitQuote(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

// TestUnitPath_UsesSystemdUnitName is the regression test for the one hole a
// reviewer found: nothing checked that unitPath() or the systemctl commands
// actually key off systemdUnitName. Reverting the constant used to fail no
// test at all — the daemon-facing unit file could drift from what
// `systemctl` targets with nothing catching it.
func TestUnitPath_UsesSystemdUnitName(t *testing.T) {
	b := &linuxBackend{unit: systemdUnitName + ".service", logPath: paths.ServiceLogPath()}
	got, err := b.unitPath()
	if err != nil {
		t.Fatalf("unitPath: %v", err)
	}
	want := systemdUnitName + ".service"
	if filepath.Base(got) != want {
		t.Errorf("unitPath() = %q, want a path ending in %q", got, want)
	}
}

// TestSystemctlCommands_UseTheBackendsUnit asserts every systemctl call a
// backend issues names THAT backend's unit — the executor's backend once ran
// `enable --now`, stop, restart, disable and status against the daemon's
// unit, so installing the executor never enabled it and restarting it
// restarted the daemon. Install, Status, Start, Stop, Restart and Uninstall are all
// driven against a temporary HOME.
func TestSystemctlCommands_UseTheBackendsUnit(t *testing.T) {
	for _, tc := range []struct {
		name    string
		backend func() serviceBackend
		unit    string
		desc    string
	}{
		{"daemon", newServiceBackend, systemdUnitName + ".service", "Description=rafiki daemon"},
		{"executor", newExecutorServiceBackend, systemdExecutorUnitName + ".service", "Description=rafiki executor"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			home := t.TempDir()
			t.Setenv("HOME", home)
			orig := runOSCmd
			defer func() { runOSCmd = orig }()
			var calls [][]string
			runOSCmd = func(name string, args ...string) (string, error) {
				calls = append(calls, append([]string{name}, args...))
				return "", nil
			}

			b := tc.backend()
			spec := testSpec()
			spec.LogPath = filepath.Join(home, "svc.log")
			if err := b.Install(spec); err != nil {
				t.Fatalf("Install: %v", err)
			}
			unit, err := os.ReadFile(filepath.Join(home, ".config", "systemd", "user", tc.unit))
			if err != nil {
				t.Fatalf("read installed unit: %v", err)
			}
			if !strings.Contains(string(unit), tc.desc) {
				t.Errorf("installed unit lacks %q:\n%s", tc.desc, unit)
			}
			_, _ = b.Status()
			_ = b.Start()
			_ = b.Stop()
			_ = b.Restart()
			_ = b.Uninstall()

			enabled := false
			for _, call := range calls {
				if len(call) == 3 && call[2] == "daemon-reload" {
					continue
				}
				last := call[len(call)-1]
				if last != tc.unit {
					t.Errorf("systemctl call %v does not target %q", call, tc.unit)
				}
				if len(call) >= 4 && call[2] == "enable" {
					enabled = true
				}
			}
			if !enabled {
				t.Errorf("Install never enabled %s; calls: %v", tc.unit, calls)
			}
		})
	}
}

// The unit is 0644. Whatever else changes, a DSN must never appear in it.
func TestRenderUnit_NeverContainsADSN(t *testing.T) {
	unit, secret, _ := captureDaemonEnv([]string{
		"RAFIKI_DB=postgres://u:hunter2@localhost/rafiki",
		"PGSSLPASSWORD=tls-unit-marker",
		"RAFIKI_DEFAULT_MODEL=anthropic/opus-latest",
		"RAFIKI_PROXY_LISTEN=:8035",
		"RAFIKI_PROXY_KINDS=claude,fundi",
		"RAFIKI_URL=https://example.test",
		"RAFIKI_SOCKET=/tmp/test.sock",
	})
	out, err := renderServiceConfig(serviceSpec{
		DaemonBinary: "/usr/local/bin/rafikid",
		PathEnv:      "/usr/bin",
		HomeEnv:      "/Users/test",
		LogPath:      "/tmp/rafiki.log",
		ExtraEnv:     unit,
		SecretEnv:    secret,
	}, "rafiki daemon")
	if err != nil {
		t.Fatalf("renderServiceConfig: %v", err)
	}
	for _, forbidden := range []string{"hunter2", "tls-unit-marker", "PGSSLPASSWORD", "postgres://", "RAFIKI_DB", "RAFIKI_DEFAULT_MODEL", "RAFIKI_PROXY_LISTEN", "RAFIKI_PROXY_KINDS", "RAFIKI_URL"} {
		if strings.Contains(out, forbidden) {
			t.Errorf("rendered unit contains %q:\n%s", forbidden, out)
		}
	}
	if !strings.Contains(out, "RAFIKI_SOCKET") {
		t.Error("a non-secret variable stopped being baked into the unit")
	}
}

func TestRenderUnit_Deterministic(t *testing.T) {
	spec := testSpec()
	spec.ExtraEnv = map[string]string{"RAFIKI_URL": "url", "RAFIKI_SOCKET": "/s", "RAFIKI_PI_BINARY": "/pi"}
	first, err := renderServiceConfig(spec, "rafiki daemon")
	if err != nil {
		t.Fatalf("renderServiceConfig: %v", err)
	}
	for range 20 {
		again, err := renderServiceConfig(spec, "rafiki daemon")
		if err != nil {
			t.Fatalf("renderServiceConfig: %v", err)
		}
		if again != first {
			t.Fatal("unit rendering is not deterministic")
		}
	}
}
