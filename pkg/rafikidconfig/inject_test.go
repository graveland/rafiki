// SPDX-License-Identifier: Apache-2.0

package rafikidconfig_test

import (
	"errors"
	"os"

	"strings"
	"testing"

	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/paths"
	"go.graveland.dev/rafiki/pkg/rafikidconfig"
)

func TestInjectEverySetting(t *testing.T) {
	for _, sample := range registrySamples {
		t.Run(sample.key, func(t *testing.T) {
			body := sampleTOML(t, sample)
			if sample.key == "database.dsn" {
				body += "mode = \"external\"\n"
			}
			c := assert.NewAborting(t)
			f, err := rafikidconfig.Load(write(t, body))
			c.NoError(err)
			var values []string
			names, err := rafikidconfig.Inject(f, unsetEnv, func(_, value string) error {
				values = append(values, value)
				return nil
			})
			c.NoError(err)
			c.EqDeep([]string{sample.env}, names)
			c.EqDeep([]string{sample.want}, values)
		})
	}
}

func unsetEnv(string) (string, bool) { return "", false }

func TestInjectPrecedenceAndOrder(t *testing.T) {
	c := assert.NewAborting(t)
	f, err := rafikidconfig.Load(write(t, `
[agents]
max_depth = 1
heartbeat_interval = "30s"
disable_memory_autoload = false
[database]
mode = "embedded"
[proxy]
listen = ":9999"
default_model = "local"
record_requests = false
[tools]
web = false
lsp_disable = false
[log]
level = "warn"
`))
	c.NoError(err)
	// A real environment value wins over service.env, even when empty. Both
	// sources then win over TOML; the first unconfigured reader gets TOML.
	t.Setenv("RAFIKI_PROXY_LISTEN", "")
	t.Setenv("RAFIKI_DB", "postgres://u@real/db")
	t.Setenv("RAFIKI_DEFAULT_MODEL", "")
	c.NoError(os.Unsetenv("RAFIKI_DEFAULT_MODEL"))
	_, _, err = paths.LoadEnvFile(write(t, "RAFIKI_DB=embedded\nRAFIKI_PROXY_LISTEN=:7000\nRAFIKI_DEFAULT_MODEL=service\n"))
	c.NoError(err)
	values := map[string]string{}
	set, err := rafikidconfig.Inject(f, func(k string) (string, bool) {
		switch k {
		case "RAFIKI_PROXY_LISTEN", "RAFIKI_DB", "RAFIKI_DEFAULT_MODEL":
			return os.LookupEnv(k)
		default:
			return unsetEnv(k)
		}
	}, func(k, v string) error { values[k] = v; return nil })
	c.NoError(err)
	c.EqDeep([]string{"RAFIKI_LOG_LEVEL", "RAFIKI_HEARTBEAT_INTERVAL", "RAFIKI_MAX_DEPTH"}, set)
	c.EqDeep(map[string]string{"RAFIKI_LOG_LEVEL": "warn", "RAFIKI_HEARTBEAT_INTERVAL": "30s", "RAFIKI_MAX_DEPTH": "1"}, values)
}

func TestInjectRenderFailureWritesNothing(t *testing.T) {
	c := assert.NewAborting(t)
	f, err := rafikidconfig.Load(write(t, "[log]\nlevel = \"debug\"\n[eventbuf]\nmax_wait = \"1500us\"\n"))
	c.NoError(err)
	names, err := rafikidconfig.Inject(f, unsetEnv, func(_, _ string) error {
		t.Fatal("render error allowed a write")
		return nil
	})
	c.True(err != nil && strings.Contains(err.Error(), "rafikid.toml: eventbuf.max_wait:"))
	c.Eq(0, len(names))
}

func TestInjectSetenvErrorReturnsAppliedPrefix(t *testing.T) {
	c := assert.NewAborting(t)
	f, err := rafikidconfig.Load(write(t, "[log]\nlevel = \"debug\"\n[proxy]\nlisten = \":8011\"\n"))
	c.NoError(err)
	stop := errors.New("not writable")
	set, err := rafikidconfig.Inject(f, unsetEnv, func(k, _ string) error {
		if k == "RAFIKI_PROXY_LISTEN" {
			return stop
		}
		return nil
	})
	c.True(errors.Is(err, stop))
	c.EqDeep([]string{"RAFIKI_LOG_LEVEL"}, set)
}
