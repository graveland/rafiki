// SPDX-License-Identifier: Apache-2.0

package integration_test

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/multigres/testkit/assert"

	pb "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/paths"
)

func writeDaemonTOML(t *testing.T, configHome, body string) {
	t.Helper()
	c := assert.NewAborting(t)
	dir := filepath.Join(configHome, "rafiki")
	c.NoError(os.MkdirAll(dir, 0o700), "create config directory")
	c.NoError(os.WriteFile(filepath.Join(dir, "rafikid.toml"), []byte(body), 0o600), "write daemon config")
}

func TestDaemonConfigInjectsTOML(t *testing.T) {
	if os.Getenv("RAFIKI_TEST_DSN") == "" {
		t.Skip("RAFIKI_TEST_DSN not set")
	}
	t.Setenv("RAFIKI_MAX_DEPTH", "") // restore any ambient value on cleanup
	assert.NewAborting(t).NoError(os.Unsetenv("RAFIKI_MAX_DEPTH"), "unset depth to allow injection")
	for _, name := range []string{"TOML", "environment wins"} {
		t.Run(name, func(t *testing.T) {
			c := assert.NewAborting(t)
			config := t.TempDir()
			writeDaemonTOML(t, config, "[agents]\nmax_depth = 1\n")
			env := []string{"XDG_CONFIG_HOME=" + config, "RAFIKI_ENV_FILE="}
			if name != "TOML" {
				env = append(env, "RAFIKI_MAX_DEPTH=2")
			}
			d := bootDaemonDB(t, nextDaemonID(), env...)
			foundEnvWarning := false
			for line := range strings.SplitSeq(d.stderr.tail(16_000), "\n") {
				if strings.Contains(line, "settings from the daemon process environment") && strings.Contains(line, "RAFIKI_MAX_DEPTH") {
					foundEnvWarning = true
				}
			}
			c.Eq(name != "TOML", foundEnvWarning, "startup warns for process environment sources only")
			// This harness leaves the work directory behind for restart tests.
			t.Cleanup(d.stopDaemon)
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			client := d.control(t)
			spawn := func(parent string) (string, error) {
				r, err := client.Spawn(ctx, connect.NewRequest(&pb.SpawnRequest{
					ParentChildId: parent, Cwd: d.homeDir, NoSession: true,
					Kind: "fundi", Model: "anthropic/sonnet-latest", MaxDepth: new(int32(2)),
				}))
				if err != nil {
					return "", err
				}
				return r.Msg.GetChildId(), nil
			}
			root, err := spawn("")
			c.NoError(err, "spawn depth 0")
			parent, err := spawn(root)
			c.NoError(err, "spawn depth 1")
			child, err := spawn(parent)
			if name == "TOML" {
				// The absolute ceiling first clamps the depth-1 parent's
				// grant to zero, so admission refuses on that grant.
				c.Error(err, "refuse depth 2")
				c.StrContains(err.Error(), "was granted depth 0 and may not spawn", "max-depth refusal")
			} else {
				c.NoError(err, "environment ceiling admits depth 2")
				c.NotEq("", child, "spawn returned a child id")
			}
		})
	}
}

func TestDaemonConfigInvalidFileDoesNotStopFundiSubprocess(t *testing.T) {
	c := assert.NewAborting(t)
	home := t.TempDir()
	writeDaemonTOML(t, home, "[agents]\nmax_depth = 'invalid-type'\n")
	env := append(subprocessEnv(), daemonFixtureEnv(t, home)...)
	env = append(env, "HOME="+home, "RAFIKI_ENV_FILE=", "RAFIKI_DB=", "RAFIKI_CHILD_ID=c_config-test", "OTEL_SDK_DISABLED=true")
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	// Exercise the re-exec CLI and stdio protocol, not the in-process runner.
	cmd := exec.CommandContext(ctx, daemonBinary(), "fundi", "--model=anthropic/claude-sonnet-4.6", "--fake-turns="+telemetryFakeTurns(t), "--no-skills", "--no-context-files")
	cmd.Env, cmd.Dir = env, home
	cmd.Stdin = strings.NewReader(`{"type":"get_state","id":"fundi-config-test"}` + "\n")
	output, err := cmd.CombinedOutput()
	c.NoError(err, "fundi must start with invalid TOML: %s", output)
	c.StrContains(string(output), "fundi is using environment and defaults without rafikid.toml")
	c.StrContains(string(output), `"id":"fundi-config-test"`)
	c.StrContains(string(output), `"success":true`)
	cmd = exec.CommandContext(ctx, daemonBinary())
	cmd.Env, cmd.Dir = env, home
	output, err = cmd.CombinedOutput()
	c.Error(err, "normal daemon must still refuse invalid TOML")
	c.StrContains(string(output), "rafikid.toml")
	c.StrContains(string(output), "max_depth")
}

// A present-but-invalid oidc.toml refuses daemon startup like every other
// config file: running with login silently disabled hides the misconfiguration.
func TestDaemonConfigInvalidOIDCFileRefusesStartup(t *testing.T) {
	dsn := os.Getenv("RAFIKI_TEST_DSN")
	if dsn == "" {
		t.Skip("RAFIKI_TEST_DSN not set")
	}
	c := assert.NewAborting(t)
	home := t.TempDir()
	configDir := filepath.Join(home, "rafiki")
	c.NoError(os.MkdirAll(configDir, 0o700), "make config dir")
	// A valid TOML document whose contents fail validation: an https or
	// loopback issuer is required.
	const broken = "issuer = \"ftp://not-https.example\"\n" +
		"client_id = \"test-client\"\n" +
		"client_secret_env = \"RAFIKI_TEST_OIDC_CLIENT_SECRET\"\n" +
		"email_domains = [\"example.test\"]\n"
	c.NoError(os.WriteFile(filepath.Join(configDir, "oidc.toml"), []byte(broken), 0o600), "write broken oidc.toml")
	env := append(subprocessEnv(), daemonFixtureEnv(t, home)...)
	env = append(env, "HOME="+home, "RAFIKI_ENV_FILE=", "RAFIKI_DB="+dsn,
		"OTEL_SDK_DISABLED=true", "RAFIKI_DAEMON_ID="+nextDaemonID())
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, daemonBinary())
	cmd.Env, cmd.Dir = env, home
	output, err := cmd.CombinedOutput()
	c.Error(err, "daemon must refuse a broken oidc.toml")
	c.StrContains(string(output), "oidc.toml", "names the config file")
	c.StrContains(string(output), "must be an https URL", "validation error")
	c.NotStrContains(string(output), "listening", "no listen announcement")
}

func TestDaemonConfigMigrationChecksInheritedPGPasswordBeforeFold(t *testing.T) {
	const (
		migratedPassword = "synthetic-password-from-dsn"
		savedPassword    = "older-saved-password"
		unrelatedToken   = "unrelated-fixture-token"
	)
	for _, tc := range []struct {
		name, external string
		wantError      bool
	}{
		{"different", "other-synthetic-password", true},
		{"empty override", "", true},
		{"same", migratedPassword, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewAborting(t)
			home := t.TempDir()
			const toml = "[agents]\nmax_depth = 2\n"
			const original = "RAFIKI_DB=postgres://alice:" + migratedPassword + "@localhost/db\n" +
				"PGPASSWORD=" + savedPassword + "\nRAFIKI_TOKEN=" + unrelatedToken + "\n"
			writeDaemonTOML(t, home, toml)
			config := filepath.Join(home, "rafiki", "rafikid.toml")
			envPath := filepath.Join(home, "rafiki", "service.env")
			c.NoError(os.WriteFile(envPath, []byte(original), 0600))
			env := append(subprocessEnv(), daemonFixtureEnv(t, home)...)
			env = slices.DeleteFunc(env, func(s string) bool { return strings.HasPrefix(s, "RAFIKI_DB=") })
			env = append(env, "RAFIKI_ENV_FILE="+envPath, "PGPASSWORD="+tc.external)
			output, err := runRafikid(env, "config", "migrate")
			// Do not include captured subprocess output in failure diagnostics.
			for _, secret := range []string{migratedPassword, savedPassword, unrelatedToken, tc.external} {
				if secret != "" && strings.Contains(output, secret) {
					t.Fatal("migration output exposed a fixture credential")
				}
			}
			if tc.wantError {
				c.Error(err)
				c.StrContains(output, "process environment supplies a different PGPASSWORD")
				body, readErr := os.ReadFile(envPath)
				c.NoError(readErr)
				c.True(string(body) == original, "service.env unchanged")
				body, readErr = os.ReadFile(config)
				c.NoError(readErr)
				c.Eq(toml, string(body), "TOML unchanged")
			} else {
				c.NoError(err, "equal inherited value is compatible with migration")
				c.StrContains(output, "replacing a different PGPASSWORD in service.env")
				c.StrContains(output, "RAFIKI_DB -> database.mode, database.dsn")

				body, readErr := os.ReadFile(config)
				c.NoError(readErr)
				const wantTOML = toml + "\n[database]\nmode = \"external\"\ndsn = \"postgres://alice@localhost/db\"\n"
				c.True(string(body) == wantTOML, "TOML preserves the original settings and adds only the password-free database configuration")

				body, readErr = os.ReadFile(envPath)
				c.NoError(readErr)
				c.True(strings.Contains(string(body), "\n# RAFIKI_DB="), "legacy DSN assignment is retired")
				c.True(strings.Contains(string(body), "\nRAFIKI_TOKEN="+unrelatedToken+"\n"), "unrelated token assignment is unchanged")
				active, readErr := paths.ReadEnvFile(envPath)
				c.NoError(readErr)
				c.True(len(active) == 2 && active["PGPASSWORD"] == migratedPassword && active["RAFIKI_TOKEN"] == unrelatedToken,
					"only the migrated password and original token remain active in service.env")
			}
		})
	}
}

func TestDaemonConfigAppliesPrivatePGPasswordToSelectedPsqlDSN(t *testing.T) {
	const fallbackPassword = "synthetic @:/'\\ value"
	const passwdDSN = "postgres://rafiki@selected.invalid/fixture"
	for _, tc := range []struct{ name, flag, db, testDB, want string }{
		{"RAFIKI_DB", "", passwdDSN, "unused", fallbackPassword},
		{"RAFIKI_TEST_DSN", "", "", passwdDSN, fallbackPassword},
		{"keyword flag", "host=selected.invalid user=rafiki dbname=fixture", "unused", "unused", fallbackPassword},
		{"explicit URL password", "postgres://rafiki:synthetic-explicit@selected.invalid/fixture", "unused", "unused", "synthetic-explicit"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewAborting(t)
			home := t.TempDir()
			client := `#!/bin/sh
set -eu
test "$PGPASSWORD" = "$FIXTURE_EXPECTED_PASSWORD"
test "$PGHOST" = selected.invalid
test "$PGDATABASE" = fixture
test "$#" = 0
printf '%s\n' 'fake psql verified'
`
			c.NoError(os.WriteFile(filepath.Join(home, "psql"), []byte(client), 0o700))
			args := []string{"db", "psql"}
			if tc.flag != "" {
				args = append(args, "--db", tc.flag)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, daemonBinary(), args...)
			cmd.Env = []string{"PATH=" + home, "HOME=" + home, "XDG_CONFIG_HOME=" + home,
				"RAFIKI_DB=" + tc.db, "RAFIKI_TEST_DSN=" + tc.testDB,
				"PGPASSWORD=" + fallbackPassword, "FIXTURE_EXPECTED_PASSWORD=" + tc.want}
			output, err := cmd.CombinedOutput()
			c.NoError(err)
			c.True(strings.Contains(string(output), "fake psql verified"))
			c.False(strings.Contains(string(output), "synthetic"), "the password must not be printed")
		})
	}
}
