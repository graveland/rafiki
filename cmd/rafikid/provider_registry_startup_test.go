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
