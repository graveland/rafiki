// SPDX-License-Identifier: Apache-2.0

package rafikidconfig_test

import (
	"strings"
	"testing"
	"time"

	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/rafikidconfig"
)

type registrySample struct {
	key, env string
	v        any
	want     string
}

var registrySamples = []registrySample{
	{"database.mode", "RAFIKI_DB", "embedded", "embedded"},
	{"database.dsn", "RAFIKI_DB", "postgres://user@db/mydb", "postgres://user@db/mydb"},
	{"database.shared_buffers", "RAFIKI_PG_SHARED_BUFFERS", "256MB", "256MB"},
	{"database.effective_cache_size", "RAFIKI_PG_EFFECTIVE_CACHE_SIZE", "8GB", "8GB"},
	{"database.work_mem", "RAFIKI_PG_WORK_MEM", "32MB", "32MB"},
	{"database.maintenance_work_mem", "RAFIKI_PG_MAINTENANCE_WORK_MEM", "512MB", "512MB"},
	{"database.random_page_cost", "RAFIKI_PG_RANDOM_PAGE_COST", 1.75, "1.75"},
	{"log.level", "RAFIKI_LOG_LEVEL", "warn", "warn"},
	{"proxy.listen", "RAFIKI_PROXY_LISTEN", ":8765", ":8765"},
	{"proxy.broadcast_listen", "RAFIKI_BROADCAST_LISTEN", "localhost:8777", "localhost:8777"},
	{"proxy.provider_guard", "RAFIKI_PROVIDER_GUARD", false, "off"},
	{"proxy.default_model", "RAFIKI_DEFAULT_MODEL", "anthropic/test", "anthropic/test"},
	{"proxy.kinds", "RAFIKI_PROXY_KINDS", []string{"claude", "fundi"}, "claude,fundi"},
	{"proxy.external_url", "RAFIKI_URL", "https://proxy.example", "https://proxy.example"},
	{"proxy.record_requests", "RAFIKI_RECORD_REQUESTS", true, "1"},
	{"control.listen", "RAFIKI_CONTROL_LISTEN", "tcp:localhost:8888", "tcp:localhost:8888"},
	{"control.tls_cert", "RAFIKI_CONTROL_TLS_CERT", "/root/site.crt", "/root/site.crt"},
	{"control.tls_key", "RAFIKI_CONTROL_TLS_KEY", "/root/site.key", "/root/site.key"},
	{"executors.enabled", "RAFIKI_EXECUTORS_ENABLED", false, "0"},
	{"executors.startup_wait", "RAFIKI_EXECUTOR_STARTUP_WAIT", 15 * time.Second, "15s"},
	{"executors.binaries_dir", "RAFIKI_EXECUTOR_BINARIES", "/srv/releases", "/srv/releases"},
	{"debug.pprof_listen", "RAFIKI_PPROF_LISTEN", "off", "off"},
	{"agents.heartbeat_interval", "RAFIKI_HEARTBEAT_INTERVAL", time.Duration(0), "0s"},
	{"agents.max_depth", "RAFIKI_MAX_DEPTH", int64(0), "0"},
	{"agents.disable_memory_autoload", "RAFIKI_DISABLE_MEMORY_AUTOLOAD", true, "1"},
	{"agents.context_warning", "RAFIKI_CONTEXT_WARNING", float64(0), "0"},
	{"agents.context_warning_min_tokens", "RAFIKI_CONTEXT_WARNING_MIN_TOKENS", int64(400000), "400000"},
	{"agents.context_overhead_warning", "RAFIKI_CONTEXT_OVERHEAD_WARNING", 0.15, "0.15"},
	{"tools.bash_rtk", "RAFIKI_BASH_RTK", "on", "on"},
	{"tools.web", "RAFIKI_TOOLS_WEB", true, "1"},
	{"tools.lsp_disable", "RAFIKI_LSP_DISABLE", true, "1"},
	{"sandbox.image", "RAFIKI_SANDBOX_IMAGE", "image:v1", "image:v1"},
	{"sandbox.network", "RAFIKI_SANDBOX_NETWORK", "none", "none"},
	{"sandbox.ttl", "RAFIKI_SANDBOX_TTL", 24 * time.Hour, "24h0m0s"},
	{"sandbox.max_ttl", "RAFIKI_SANDBOX_MAX_TTL", 48 * time.Hour, "48h0m0s"},
	{"sandbox.max_per_owner", "RAFIKI_SANDBOX_MAX_PER_OWNER", int64(4), "4"},
	{"sandbox.sweep_interval", "RAFIKI_SANDBOX_SWEEP_INTERVAL", 45 * time.Second, "45s"},
	{"sandbox.child_max_memory_bytes", "RAFIKI_SANDBOX_CHILD_MAX_MEMORY_BYTES", int64(5 << 30), "5368709120"},
	{"sandbox.child_max_cpus", "RAFIKI_SANDBOX_CHILD_MAX_CPUS", 1.5, "1.5"},
	{"sandbox.child_max_pids", "RAFIKI_SANDBOX_CHILD_MAX_PIDS", int64(10), "10"},
	{"eventbuf.debounce", "RAFIKI_EVENTBUF_DEBOUNCE_MS", 1500 * time.Millisecond, "1500"},
	{"eventbuf.max_wait", "RAFIKI_EVENTBUF_MAX_WAIT_MS", time.Minute, "60000"},
	{"eventbuf.max_bytes_per_fragment", "RAFIKI_EVENTBUF_MAX_BYTES_PER_FRAGMENT", int64(768), "768"},
	{"eventbuf.max_fragments", "RAFIKI_EVENTBUF_MAX_FRAGMENTS", int64(16), "16"},
	{"eventbuf.max_bytes_per_flush", "RAFIKI_EVENTBUF_MAX_BYTES_PER_FLUSH", int64(1024), "1024"},
	{"events.retention", "RAFIKI_EVENT_RETENTION", 36 * time.Hour, "36h"},
	{"review.model", "RAFIKI_REVIEW_MODEL", "gpt-test", "gpt-test"},
	{"review.profile", "RAFIKI_REVIEW_PROFILE", "rank", "rank"},
	{"review.budget_usd", "RAFIKI_REVIEW_BUDGET_USD", 0.025, "0.025"},
	{"review.max_budget_usd", "RAFIKI_REVIEW_MAX_BUDGET_USD", 2.5, "2.5"},
	{"review.min_turns", "RAFIKI_REVIEW_MIN_TURNS", int64(3), "3"},
	{"review.analyzer_dir", "RAFIKI_ANALYZER_DIR", "/srv/profiles", "/srv/profiles"},
	{"pymodule.sync_timeout", "RAFIKI_PYMODULE_SYNC_TIMEOUT", 30 * time.Second, "30s"},
	{"pymodule.uv", "RAFIKI_PYMODULE_UV", "/usr/bin/uv", "/usr/bin/uv"},
	{"pymodule.python", "RAFIKI_PYMODULE_PYTHON", "python3.12", "python3.12"},
	{"conversations.cache_bytes", "RAFIKI_CONV_CACHE_BYTES", int64(8192), "8192"},
	{"providers.chatgpt_client_version", "RAFIKI_CHATGPT_CLIENT_VERSION", "1.2.3", "1.2.3"},
	{"push.relays", "RAFIKI_PUSH_RELAYS", []string{"https://a.example", "https://b.example"}, "https://a.example,https://b.example"},
	{"vault.addr", "RAFIKI_VAULT_ADDR", "https://vault.example:8200", "https://vault.example:8200"},
	{"vault.auth_mount", "RAFIKI_VAULT_AUTH_MOUNT", "jwt-rafiki", "jwt-rafiki"},
	{"vault.role", "RAFIKI_VAULT_ROLE", "rafiki-agents", "rafiki-agents"},
	{"vault.audience", "RAFIKI_VAULT_AUDIENCE", "rafiki-aud", "rafiki-aud"},
	{"vault.issuer", "RAFIKI_VAULT_ISSUER", "rafiki-iss", "rafiki-iss"},
	{"vault.kv_mount", "RAFIKI_VAULT_KV_MOUNT", "team-secrets", "team-secrets"},
	{"vault.ca_cert", "RAFIKI_VAULT_CACERT", "/etc/rafiki/vault-ca.pem", "/etc/rafiki/vault-ca.pem"},
}

func TestRegistryRender(t *testing.T) {
	assert.NewAborting(t).Eq(len(registrySamples), len(rafikidconfig.Registry))
	for i, setting := range rafikidconfig.Registry {
		t.Run(setting.Key, func(t *testing.T) {
			c := assert.NewCollecting(t)
			sample := registrySamples[i]
			c.Eq(sample.key, setting.Key)
			c.Eq(sample.env, setting.Env)
			c.True(setting.Default != "" && setting.Doc != "")
			for _, secret := range rafikidconfig.Secrets {
				c.True(secret != setting.Env)
			}
			value, err := setting.Render(sample.v)
			c.NoError(err)
			c.Eq(sample.want, value)
			_, err = setting.Render(struct{}{})
			c.True(err != nil)
		})
	}
}

func sampleTOML(t *testing.T, sample registrySample) string {
	t.Helper()
	section, key, _ := strings.Cut(sample.key, ".")
	v := sample.v
	if d, ok := v.(time.Duration); ok {
		v = d.String()
		if sample.key == "events.retention" {
			v = "36h"
		}
	}
	lit, err := rafikidconfig.RenderTOML(v)
	assert.NewAborting(t).NoError(err)
	return "[" + section + "]\n" + key + " = " + lit + "\n"
}
