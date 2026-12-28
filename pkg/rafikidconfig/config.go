// SPDX-License-Identifier: Apache-2.0

// Package rafikidconfig loads rafikid.toml, the daemon's single config file.
package rafikidconfig

import (
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/BurntSushi/toml"

	"go.graveland.dev/rafiki/pkg/mcpoauthconfig"
	"go.graveland.dev/rafiki/pkg/telemetry"
)

// File is rafikid.toml.
type File struct {
	Telemetry     telemetry.Config      `toml:"telemetry"`
	MCPOAuth      mcpoauthconfig.Config `toml:"mcp_oauth"`
	Database      DatabaseConfig        `toml:"database"`
	Log           LogConfig             `toml:"log"`
	Proxy         ProxyConfig           `toml:"proxy"`
	Control       ControlConfig         `toml:"control"`
	Executors     ExecutorsConfig       `toml:"executors"`
	Debug         DebugConfig           `toml:"debug"`
	Agents        AgentsConfig          `toml:"agents"`
	Tools         ToolsConfig           `toml:"tools"`
	Sandbox       SandboxConfig         `toml:"sandbox"`
	Eventbuf      EventbufConfig        `toml:"eventbuf"`
	Events        EventsConfig          `toml:"events"`
	Review        ReviewConfig          `toml:"review"`
	Pymodule      PymoduleConfig        `toml:"pymodule"`
	Conversations ConversationsConfig   `toml:"conversations"`
	Providers     ProvidersConfig       `toml:"providers"`
	Push          PushConfig            `toml:"push"`
	Vault         VaultConfig           `toml:"vault"`
}

type DatabaseConfig struct {
	Mode               *string  `toml:"mode"`
	DSN                *string  `toml:"dsn"`
	SharedBuffers      *string  `toml:"shared_buffers"`
	EffectiveCacheSize *string  `toml:"effective_cache_size"`
	WorkMem            *string  `toml:"work_mem"`
	MaintenanceWorkMem *string  `toml:"maintenance_work_mem"`
	RandomPageCost     *float64 `toml:"random_page_cost"`
}

type LogConfig struct {
	Level *string `toml:"level"`
}

type ProxyConfig struct {
	Listen          *string   `toml:"listen"`
	BroadcastListen *string   `toml:"broadcast_listen"`
	ProviderGuard   *bool     `toml:"provider_guard"`
	DefaultModel    *string   `toml:"default_model"`
	Kinds           *[]string `toml:"kinds"`
	ExternalURL     *string   `toml:"external_url"`
	RecordRequests  *bool     `toml:"record_requests"`
}

type ControlConfig struct {
	Listen  *string `toml:"listen"`
	TLSCert *string `toml:"tls_cert"`
	TLSKey  *string `toml:"tls_key"`
}

type ExecutorsConfig struct {
	Enabled     *bool     `toml:"enabled"`
	StartupWait *Duration `toml:"startup_wait"`
	BinariesDir *string   `toml:"binaries_dir"`
}

type DebugConfig struct {
	PprofListen *string `toml:"pprof_listen"`
}

// Duration is a time.Duration that decodes only from a TOML string.
type Duration time.Duration

// UnmarshalTOML parses a duration string using Go duration syntax.
func (d *Duration) UnmarshalTOML(value any) error {
	s, ok := value.(string)
	if !ok {
		return fmt.Errorf("expected a TOML duration string, got %T", value)
	}
	parsed, err := time.ParseDuration(s)
	if err != nil {
		return err
	}
	*d = Duration(parsed)
	return nil
}

type AgentsConfig struct {
	ContextWarning          *float64  `toml:"context_warning"`
	ContextWarningMinTokens *int64    `toml:"context_warning_min_tokens"`
	ContextOverheadWarning  *float64  `toml:"context_overhead_warning"`
	HeartbeatInterval       *Duration `toml:"heartbeat_interval"`
	MaxDepth                *int64    `toml:"max_depth"`
	DisableMemoryAutoload   *bool     `toml:"disable_memory_autoload"`
}

type ToolsConfig struct {
	BashRTK    *string `toml:"bash_rtk"`
	Web        *bool   `toml:"web"`
	LSPDisable *bool   `toml:"lsp_disable"`
}

type SandboxConfig struct {
	Image               *string   `toml:"image"`
	Network             *string   `toml:"network"`
	TTL                 *Duration `toml:"ttl"`
	MaxTTL              *Duration `toml:"max_ttl"`
	MaxPerOwner         *int64    `toml:"max_per_owner"`
	SweepInterval       *Duration `toml:"sweep_interval"`
	ChildMaxMemoryBytes *int64    `toml:"child_max_memory_bytes"`
	ChildMaxCPUs        *float64  `toml:"child_max_cpus"`
	ChildMaxPIDs        *int64    `toml:"child_max_pids"`
}

type EventbufConfig struct {
	Debounce            *Duration `toml:"debounce"`
	MaxWait             *Duration `toml:"max_wait"`
	MaxBytesPerFragment *int64    `toml:"max_bytes_per_fragment"`
	MaxFragments        *int64    `toml:"max_fragments"`
	MaxBytesPerFlush    *int64    `toml:"max_bytes_per_flush"`
}

type EventsConfig struct {
	Retention *Duration `toml:"retention"`
}

type ReviewConfig struct {
	Model        *string  `toml:"model"`
	Profile      *string  `toml:"profile"`
	BudgetUSD    *float64 `toml:"budget_usd"`
	MaxBudgetUSD *float64 `toml:"max_budget_usd"`
	MinTurns     *int64   `toml:"min_turns"`
	AnalyzerDir  *string  `toml:"analyzer_dir"`
}

type PymoduleConfig struct {
	SyncTimeout *Duration `toml:"sync_timeout"`
	UV          *string   `toml:"uv"`
	Python      *string   `toml:"python"`
}

type ConversationsConfig struct {
	CacheBytes *int64 `toml:"cache_bytes"`
}

type ProvidersConfig struct {
	ChatGPTClientVersion *string `toml:"chatgpt_client_version"`
}

type PushConfig struct {
	Relays *[]string `toml:"relays"`
}

type VaultConfig struct {
	Addr      *string `toml:"addr"`
	AuthMount *string `toml:"auth_mount"`
	Role      *string `toml:"role"`
	Audience  *string `toml:"audience"`
	Issuer    *string `toml:"issuer"`
	KVMount   *string `toml:"kv_mount"`
	CACert    *string `toml:"ca_cert"`
}

// Validate checks the database configuration and compiles the MCP OAuth policy.
func (f File) Validate() error {
	if f.Proxy.ExternalURL != nil {
		if _, err := renderProxyURL(*f.Proxy.ExternalURL); err != nil {
			return fmt.Errorf("proxy.external_url: %w", err)
		}
	}
	if _, err := f.Database.envValue(); err != nil {
		return err
	}
	if _, err := f.MCPOAuth.Compile(); err != nil {
		return err
	}
	return nil
}

// Load reads path. A missing file is not an error: it yields the zero File.
// Any key the File does not declare is an error, so a typo fails startup, and
// database and MCP OAuth constraints are checked through Validate.
func Load(path string) (File, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return File{}, nil
		}
		return File{}, err
	}
	return decodeFile(path, string(b))
}

func decodeFile(path, body string) (File, error) {
	var f File
	md, err := toml.Decode(body, &f)
	if err != nil {
		return File{}, fmt.Errorf("%s: %w", path, err)
	}
	if und := md.Undecoded(); len(und) > 0 {
		keys := make([]string, len(und))
		for i, k := range und {
			keys[i] = k.String()
		}
		return File{}, fmt.Errorf("%s: unknown key(s): %s", path, strings.Join(keys, ", "))
	}
	if err := f.Validate(); err != nil {
		return File{}, fmt.Errorf("%s: %w", path, err)
	}
	return f, nil
}
