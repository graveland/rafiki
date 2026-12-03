// SPDX-License-Identifier: Apache-2.0

package providers_test

import (
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/paths"
	"go.graveland.dev/rafiki/pkg/providers"
)

const registryValid = "default_provider = 'local'\n[providers.local]\nkind = 'openai'\nbase_url = 'http://127.0.0.1:1/v1'\n"
const registryCanary = "synthetic-registry-secret-3xk"

func TestLoadExplicit(t *testing.T) {
	for _, tc := range []struct {
		name, toml, want string
	}{
		{"valid", registryValid, ""},
		{"missing", "", "file not found"},
		{"malformed", "default_provider = [\"" + registryCanary, "invalid TOML at line 1"},
		{"unusable missing endpoint", "default_provider = 'local'\n[providers.local]\nkind = 'openai'\n", "requires base_url"},
		{"unusable relative endpoint", "default_provider = 'local'\n[providers.local]\nkind = 'anthropic'\nbase_url = '/" + registryCanary + "'\n", "base_url must be an absolute HTTP(S) URL"},
		{"unusable hostless endpoint", "default_provider = 'local'\n[providers.local]\nkind = 'anthropic'\nbase_url = 'https://:443'\n", "base_url must be an absolute HTTP(S) URL"},
		{"unusable scheme", "default_provider = 'local'\n[providers.local]\nkind = 'anthropic'\nbase_url = 'file://" + registryCanary + "'\n", "base_url must be an absolute HTTP(S) URL"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewAborting(t)
			path := filepath.Join(t.TempDir(), "registry.toml")
			if tc.toml != "" {
				c.NoError(os.WriteFile(path, []byte(tc.toml), 0o600), "fixture")
			}
			set, err := providers.LoadExplicit(path)
			if tc.want == "" {
				c.NoError(err, "load")
				c.Eq("local", set.DefaultProvider, "default provider")
				c.Eq("http://127.0.0.1:1/v1", set.Providers["local"].BaseURL, "endpoint")
				return
			}
			c.Eq((*providers.Set)(nil), set, "no fallback")
			c.Error(err, "refusal")
			c.StrContains(err.Error(), tc.want, "reason")
			c.NotStrContains(err.Error(), registryCanary, "contents must not leak")
		})
	}
}

func TestLoadExplicitFileKinds(t *testing.T) {
	t.Run("directory", func(t *testing.T) {
		c := assert.NewAborting(t)
		_, err := providers.LoadExplicit(t.TempDir())
		c.Error(err, "directory must be refused")
		c.StrContains(err.Error(), "not a regular file", "reason")
	})
	t.Run("fifo", func(t *testing.T) {
		c := assert.NewAborting(t)
		fifo := filepath.Join(t.TempDir(), "fifo")
		link := filepath.Join(t.TempDir(), "registry.toml")
		c.NoError(syscall.Mkfifo(fifo, 0o600), "make fifo")
		c.NoError(os.Symlink(fifo, link), "link to fifo")
		done := make(chan error, 1)
		go func() {
			_, err := providers.LoadExplicit(link)
			done <- err
		}()
		select {
		case err := <-done:
			c.Error(err, "symlink to FIFO must be refused")
			c.StrContains(err.Error(), "not a regular file", "reason")
		case <-time.After(2 * time.Second):
			t.Fatal("FIFO open blocked waiting for a writer")
		}
	})
	t.Run("symlink loop", func(t *testing.T) {
		c := assert.NewAborting(t)
		path := filepath.Join(t.TempDir(), "loop")
		c.NoError(os.Symlink(path, path), "loop")
		_, err := providers.LoadExplicit(path)
		c.Eq(true, errors.Is(err, syscall.ELOOP), "symlink-loop errno")
		c.StrContains(err.Error(), "cannot open file for reading", "category")
	})
	t.Run("unreadable", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("mode 000 requires a non-root test user")
		}
		c := assert.NewAborting(t)
		path := filepath.Join(t.TempDir(), "registry.toml")
		c.NoError(os.WriteFile(path, []byte(registryValid), 0), "mode 000 fixture")
		_, err := providers.LoadExplicit(path)
		c.Eq(true, errors.Is(err, os.ErrPermission), "permission errno")
		c.StrContains(err.Error(), "cannot open file for reading", "category")
	})
}

func TestRegistryDiagnosticsRedactFileContents(t *testing.T) {
	for _, tc := range []struct{ name, toml, want string }{
		{"syntax key", "[" + registryCanary + "\n", "invalid TOML at line 2"},
		{"syntax number", "x = 1_" + registryCanary + "\n", "invalid TOML"},
		{"field type", "default_provider = 'local'\n[providers." + registryCanary + "]\nkind = true\n", "invalid TOML"},
		{"unknown key", registryValid + "'" + registryCanary + "' = 'typo'\n", "unknown key(s)"},
		{"unknown kind", "default_provider = 'local'\n[providers.local]\nkind = '" + registryCanary + "'\n", "unknown kind"},
		{"invalid name", "default_provider = 'local'\n[providers.'" + registryCanary + "/bad']\nkind = 'anthropic'\n", "invalid provider name"},
		{"fallback target", registryValid + "fallback = ['" + registryCanary + "']\n", "fallback target is not a defined provider"},
		{"embedding URL", registryValid + "[embeddings]\nurl = '/" + registryCanary + "'\n", "[embeddings] url must be an absolute"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewAborting(t)
			path := filepath.Join(t.TempDir(), "registry.toml")
			c.NoError(os.WriteFile(path, []byte(tc.toml), 0o600), "fixture")
			for _, load := range []func(string) (*providers.Set, error){providers.Load, providers.LoadExplicit} {
				_, err := load(path)
				c.Error(err, "invalid registry")
				c.StrContains(err.Error(), tc.want, "actionable reason")
				c.NotStrContains(err.Error(), registryCanary, "input is not diagnostic data")
			}
		})
	}
}

func TestLoadConfiguredSelectsRegistryMode(t *testing.T) {
	c := assert.NewAborting(t)
	t.Setenv("XDG_CONFIG_HOME", t.TempDir())
	t.Setenv(paths.Providers, "")
	implicit := paths.ProvidersFile()
	set, err := providers.LoadConfigured()
	c.NoError(err, "implicit missing falls back")
	c.Eq("anthropic", set.DefaultProvider, "built-in registry")
	c.NoError(os.MkdirAll(filepath.Dir(implicit), 0o700), "fixture directory")
	c.NoError(os.WriteFile(implicit, []byte("[broken"), 0o600), "invalid implicit fixture")
	_, err = providers.LoadConfigured()
	c.Error(err, "implicit malformed is still an error to the caller")
	legacy := "default_provider = 'local'\n[providers.local]\nkind = 'openai'\n"
	c.NoError(os.WriteFile(implicit, []byte(legacy), 0o600), "legacy implicit fixture")
	set, err = providers.LoadConfigured()
	c.NoError(err, "implicit endpoint behavior is unchanged")
	c.Eq("local", set.DefaultProvider, "implicit registry was loaded")
	explicit := filepath.Join(t.TempDir(), "registry.toml")
	t.Setenv(paths.Providers, explicit)
	_, err = providers.LoadConfigured()
	c.Eq(true, errors.Is(err, os.ErrNotExist), "explicit missing cannot fall back")
	c.NoError(os.WriteFile(explicit, []byte(legacy), 0o600), "same explicit fixture")
	_, err = providers.LoadConfigured()
	c.Error(err, "explicit selection requires the endpoint")
	c.StrContains(err.Error(), "requires base_url", "explicit validation")
	c.NoError(os.WriteFile(explicit, []byte(registryValid), 0o600), "usable explicit fixture")
	set, err = providers.LoadConfigured()
	c.NoError(err, "valid explicit")
	c.Eq("http://127.0.0.1:1/v1", set.Providers["local"].BaseURL, "override won")
}
