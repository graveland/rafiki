// SPDX-License-Identifier: Apache-2.0

package main

import (
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"testing"

	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/paths"
	"go.graveland.dev/rafiki/pkg/providers"
)

// Exercise Cobra's production preflight with inert runtime callbacks. Even if
// preflight erroneously permits a missing registry, no runtime is started.
func TestProviderRegistryBeforeRuntime(t *testing.T) {
	logger := slog.Default()
	t.Cleanup(func() { slog.SetDefault(logger) })
	for _, entry := range []struct {
		name string
		args []string
	}{
		{"daemon", nil},
		{"standalone fundi", []string{"fundi", "--model", "local/test"}},
	} {
		t.Run(entry.name, func(t *testing.T) {
			c := assert.NewAborting(t)
			dir := t.TempDir()
			registry := filepath.Join(dir, "providers.toml")
			socketDir := filepath.Join(dir, "run")
			t.Setenv("XDG_CONFIG_HOME", dir)
			t.Setenv("XDG_DATA_HOME", filepath.Join(dir, "data"))
			t.Setenv("XDG_STATE_HOME", filepath.Join(dir, "state"))
			t.Setenv(paths.Socket, filepath.Join(socketDir, "control.sock"))
			t.Setenv(paths.Providers, registry)
			t.Setenv("RAFIKI_CONFIG", filepath.Join(dir, "rafikid.toml"))
			t.Setenv("RAFIKI_LOG_LEVEL", "info")
			var called int
			var got *providers.Set
			execute := func() error {
				cmd := newRootCmdWithRuntimes(
					func(_ runDaemonOpts, set *providers.Set) error { called++; got = set; return nil },
					func(_ agentFlags, set *providers.Set, _ string, _ int64) int { called++; got = set; return 0 },
				)
				cmd.SetArgs(append([]string{}, entry.args...))
				return cmd.Execute()
			}
			err := execute()
			c.Eq(true, errors.Is(err, os.ErrNotExist), "required file must be rejected")
			c.StrContains(err.Error(), "RAFIKI_PROVIDERS=", "registry error")
			c.Eq(0, called, "runtime must not be reached")
			for _, path := range []string{socketDir, paths.RecordsDir(), paths.LogsDir()} {
				_, err := os.Stat(path)
				c.Eq(true, errors.Is(err, os.ErrNotExist), "state directory must not exist: %s", path)
			}

			const bad = "default_provider = 'local'\n[providers.local]\nkind = 'openai'\n"
			c.NoError(os.WriteFile(registry, []byte(bad), 0o600), "invalid fixture")
			err = execute()
			c.Error(err, "strict endpoint validation")
			c.StrContains(err.Error(), "requires base_url", "endpoint error")
			c.Eq(0, called, "unusable registry must not start runtime")

			const endpoint = "http://127.0.0.1:1/v1"
			c.NoError(os.WriteFile(registry, []byte(bad+"base_url = '"+endpoint+"'\n"), 0o600), "valid fixture")
			c.NoError(execute(), "valid registry reaches the runtime")
			c.Eq(1, called, "one handoff")
			c.Eq(true, got != nil, "runtime receives the loaded snapshot")
			c.Eq("local", got.DefaultProvider, "explicit default")
			c.Eq(endpoint, got.Providers["local"].BaseURL, "explicit endpoint")
		})
	}
}

// The implicit XDG registry gets the same preflight as the explicit one: a
// file that exists and fails to load refuses startup before any state is
// created, while a missing file means the built-in registry. Continuing with
// the built-ins on a bad file hid every configured provider behind a daemon
// that came up healthy.
func TestImplicitProviderRegistryBeforeRuntime(t *testing.T) {
	logger := slog.Default()
	t.Cleanup(func() { slog.SetDefault(logger) })
	for _, entry := range []struct {
		name string
		args []string
	}{
		{"daemon", nil},
		{"standalone fundi", []string{"fundi", "--model", "local/test"}},
	} {
		t.Run(entry.name, func(t *testing.T) {
			c := assert.NewAborting(t)
			dir := t.TempDir()
			registry := filepath.Join(dir, "rafiki", "providers.toml")
			socketDir := filepath.Join(dir, "run")
			t.Setenv("XDG_CONFIG_HOME", dir)
			t.Setenv("XDG_DATA_HOME", filepath.Join(dir, "data"))
			t.Setenv("XDG_STATE_HOME", filepath.Join(dir, "state"))
			t.Setenv(paths.Socket, filepath.Join(socketDir, "control.sock"))
			t.Setenv(paths.Providers, "")
			t.Setenv("RAFIKI_CONFIG", filepath.Join(dir, "rafikid.toml"))
			t.Setenv("RAFIKI_LOG_LEVEL", "info")
			var called int
			var got *providers.Set
			execute := func() error {
				cmd := newRootCmdWithRuntimes(
					func(_ runDaemonOpts, set *providers.Set) error { called++; got = set; return nil },
					func(_ agentFlags, set *providers.Set, _ string, _ int64) int { called++; got = set; return 0 },
				)
				cmd.SetArgs(append([]string{}, entry.args...))
				return cmd.Execute()
			}

			// A missing file means the built-in registry.
			c.NoError(execute(), "missing implicit registry uses the built-ins")
			c.Eq(1, called, "runtime reached once")
			c.Require().NotNil(got, "runtime receives the built-in set")
			_, openrouter := got.Get("openrouter")
			c.Eq(true, openrouter, "built-in registry includes openrouter")

			// A malformed file refuses startup, redacting its contents.
			called, got = 0, nil
			c.NoError(os.MkdirAll(filepath.Dir(registry), 0o700), "make config directory")
			const secret = "synthetic-implicit-registry-canary"
			c.NoError(os.WriteFile(registry, []byte("default_provider = [\""+secret), 0o600), "malformed fixture")
			err := execute()
			c.Error(err, "malformed implicit registry must refuse startup")
			c.StrContains(err.Error(), "invalid TOML", "parse error")
			c.StrContains(err.Error(), registry, "names the file")
			c.NotStrContains(err.Error(), secret, "diagnostic must redact registry contents")
			c.Eq(0, called, "runtime must not be reached")
			for _, path := range []string{socketDir, paths.RecordsDir(), paths.LogsDir()} {
				_, statErr := os.Stat(path)
				c.Eq(true, errors.Is(statErr, os.ErrNotExist), "state directory must not exist: %s", path)
			}

			// A file that parses but does not validate refuses the same way.
			const bad = "default_provider = 'local'\n[providers.local]\nkind = '" + secret + "'\n"
			c.NoError(os.WriteFile(registry, []byte(bad), 0o600), "invalid fixture")
			err = execute()
			c.Error(err, "invalid implicit registry must refuse startup")
			c.StrContains(err.Error(), "unknown kind", "validation error")
			c.NotStrContains(err.Error(), secret, "diagnostic must redact registry contents")
			c.Eq(0, called, "runtime must not be reached")
		})
	}
}
