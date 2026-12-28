// SPDX-License-Identifier: Apache-2.0

package rafikidconfig

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// Kind identifies the value a setting expects.
type Kind int

const (
	KindString Kind = iota
	KindBool
	KindInt
	KindFloat
	KindDuration
	KindStringList
)

// Setting describes a daemon setting and how to render it for its env reader.
type Setting struct {
	Key     string
	Env     string
	Kind    Kind
	Default string // Documentation only. The reader owns the default.
	Doc     string
	Render  func(v any) (string, error)
}

// Secrets are daemon variables that never appear in rafikid.toml.
var Secrets = []string{"RAFIKI_SECRETS_KEY", "RAFIKI_VAULT_JWT_KEY", "RAFIKI_TOKEN", "RAFIKI_BRAVE_API_KEY", "PGPASSWORD", "PGSSLPASSWORD"}

// Registry lists env-backed settings in injection order.
var Registry = []Setting{
	{"database.mode", "RAFIKI_DB", KindString, "none: the daemon refuses to start", "Select embedded or external PostgreSQL.", renderDBMode},
	{"database.dsn", "RAFIKI_DB", KindString, "none", "Connection string for external PostgreSQL, without a password.", renderDSN},
	{"database.shared_buffers", "RAFIKI_PG_SHARED_BUFFERS", KindString, "15% of RAM, at most 2GB", "Shared buffer memory for embedded PostgreSQL.", renderString},
	{"database.effective_cache_size", "RAFIKI_PG_EFFECTIVE_CACHE_SIZE", KindString, "50% of RAM", "Planner estimate of cached data for embedded PostgreSQL.", renderString},
	{"database.work_mem", "RAFIKI_PG_WORK_MEM", KindString, "16MB", "Working memory per sort or hash operation.", renderString},
	{"database.maintenance_work_mem", "RAFIKI_PG_MAINTENANCE_WORK_MEM", KindString, "256MB", "Working memory for maintenance operations.", renderString},
	{"database.random_page_cost", "RAFIKI_PG_RANDOM_PAGE_COST", KindFloat, "1.1", "Planner cost of a random page read.", renderFloat},
	{"log.level", "RAFIKI_LOG_LEVEL", KindString, "info", "Daemon log level: debug, info, warn, or error.", renderString},
	{"proxy.listen", "RAFIKI_PROXY_LISTEN", KindString, ":8035", "HTTP proxy bind address.", renderString},
	{"proxy.broadcast_listen", "RAFIKI_BROADCAST_LISTEN", KindString, "disabled", "OpenRouter broadcast webhook bind address; this listener does not authenticate callers.", renderString},
	{"proxy.provider_guard", "RAFIKI_PROVIDER_GUARD", KindBool, "on", "Enable automated provider cache protection.", renderOnOff},
	{"proxy.default_model", "RAFIKI_DEFAULT_MODEL", KindString, "none", "Fallback model for requests that do not name one.", renderString},
	{"proxy.kinds", "RAFIKI_PROXY_KINDS", KindStringList, "claude", "Agent kinds routed through the proxy.", renderList},
	{"proxy.external_url", "RAFIKI_URL", KindString, "the daemon's own proxy face", "External proxy URL for daemon-managed children.", renderProxyURL},
	{"proxy.record_requests", "RAFIKI_RECORD_REQUESTS", KindBool, "off", "Capture raw request and response bodies for all sessions.", renderEnable},
	{"control.listen", "RAFIKI_CONTROL_LISTEN", KindString, "unix socket only", "Optional TCP control bind address.", renderString},
	{"control.tls_cert", "RAFIKI_CONTROL_TLS_CERT", KindString, "none (required with control.listen)", "Path to the control listener's TLS certificate.", renderString},
	{"control.tls_key", "RAFIKI_CONTROL_TLS_KEY", KindString, "none (required with control.listen)", "Path to the control listener's TLS private key file.", renderString},
	{"executors.enabled", "RAFIKI_EXECUTORS_ENABLED", KindBool, "on unless control.listen is set", "Enable the executor plane when a database is configured.", renderBool},
	{"executors.startup_wait", "RAFIKI_EXECUTOR_STARTUP_WAIT", KindDuration, "40s (0 disables)", "Longest time a starting daemon holds control calls for its executors to reconnect.", renderDuration},
	{"executors.binaries_dir", "RAFIKI_EXECUTOR_BINARIES", KindString, "release download cache", "Directory supplying executor binaries.", renderString},
	{"debug.pprof_listen", "RAFIKI_PPROF_LISTEN", KindString, "127.0.0.1:6060 (`off` disables)", "Loopback pprof bind address, or off.", renderString},
	{"agents.heartbeat_interval", "RAFIKI_HEARTBEAT_INTERVAL", KindDuration, "4m (0 disables)", "Time before an agent heartbeat; zero disables it.", renderDuration},
	{"agents.max_depth", "RAFIKI_MAX_DEPTH", KindInt, "3", "Absolute spawn depth ceiling.", renderInt},
	{"agents.disable_memory_autoload", "RAFIKI_DISABLE_MEMORY_AUTOLOAD", KindBool, "off", "Disable memory autoload for agent sessions.", renderEnable},
	{"agents.context_warning", "RAFIKI_CONTEXT_WARNING", KindFloat, "adaptive (0 disables)", "Override the adaptive context warning with a fixed fraction of the model window.", renderFloat},
	{"agents.context_warning_min_tokens", "RAFIKI_CONTEXT_WARNING_MIN_TOKENS", KindInt, "400000", "Minimum prompt tokens for the adaptive warning, subject to the 80% backstop.", renderInt},
	{"agents.context_overhead_warning", "RAFIKI_CONTEXT_OVERHEAD_WARNING", KindFloat, "0.15 (0 disables)", "Fraction of the model window above which request overhead raises a warning; 0 turns both overhead warnings off.", renderFloat},
	{"tools.bash_rtk", "RAFIKI_BASH_RTK", KindString, "auto", "Shell output compression: auto, on, or off.", renderString},
	{"tools.web", "RAFIKI_TOOLS_WEB", KindBool, "off", "Enable web search and fetch tools.", renderEnable},
	{"tools.lsp_disable", "RAFIKI_LSP_DISABLE", KindBool, "off", "Disable language-server tools.", renderEnable},
	{"sandbox.image", "RAFIKI_SANDBOX_IMAGE", KindString, "ghcr.io/graveland/rafiki-sandbox:latest", "Default sandbox container image.", renderString},
	{"sandbox.network", "RAFIKI_SANDBOX_NETWORK", KindString, "egress", "Default sandbox network mode: egress or none.", renderString},
	{"sandbox.ttl", "RAFIKI_SANDBOX_TTL", KindDuration, "168h", "Default sandbox lifetime.", renderDuration},
	{"sandbox.max_ttl", "RAFIKI_SANDBOX_MAX_TTL", KindDuration, "720h", "Maximum sandbox lifetime.", renderDuration},
	{"sandbox.max_per_owner", "RAFIKI_SANDBOX_MAX_PER_OWNER", KindInt, "8", "Limit on sandboxes per owner.", renderInt},
	{"sandbox.sweep_interval", "RAFIKI_SANDBOX_SWEEP_INTERVAL", KindDuration, "60s", "Interval between sandbox expiry sweeps.", renderDuration},
	{"sandbox.child_max_memory_bytes", "RAFIKI_SANDBOX_CHILD_MAX_MEMORY_BYTES", KindInt, "0 (no clamp)", "Upper bound on child sandbox memory in bytes.", renderInt},
	{"sandbox.child_max_cpus", "RAFIKI_SANDBOX_CHILD_MAX_CPUS", KindFloat, "0 (no clamp)", "Upper bound on child sandbox CPU cores.", renderFloat},
	{"sandbox.child_max_pids", "RAFIKI_SANDBOX_CHILD_MAX_PIDS", KindInt, "0 (no clamp)", "Upper bound on child sandbox process count.", renderInt},
	{"eventbuf.debounce", "RAFIKI_EVENTBUF_DEBOUNCE_MS", KindDuration, "5s", "Quiet interval before flushing a fragment; whole milliseconds only.", renderMillis},
	{"eventbuf.max_wait", "RAFIKI_EVENTBUF_MAX_WAIT_MS", KindDuration, "60s", "Maximum delay before flushing a fragment; whole milliseconds only.", renderMillis},
	{"eventbuf.max_bytes_per_fragment", "RAFIKI_EVENTBUF_MAX_BYTES_PER_FRAGMENT", KindInt, "8192", "Maximum bytes in an event fragment.", renderInt},
	{"eventbuf.max_fragments", "RAFIKI_EVENTBUF_MAX_FRAGMENTS", KindInt, "30", "Maximum fragments in a delivered batch.", renderInt},
	{"eventbuf.max_bytes_per_flush", "RAFIKI_EVENTBUF_MAX_BYTES_PER_FLUSH", KindInt, "65536", "Maximum bytes in a delivered batch.", renderInt},
	{"events.retention", "RAFIKI_EVENT_RETENTION", KindDuration, "24h (0 keeps events until close)", "Age after which live non-script events are swept, keeping the ordinal head, latest fork-fit witness, and latest close event. Script history does not expire.", renderRetentionDuration},
	{"review.model", "RAFIKI_REVIEW_MODEL", KindString, "none", "Default model for conversation review.", renderString},
	{"review.profile", "RAFIKI_REVIEW_PROFILE", KindString, "none", "Default analyzer profile for review.", renderString},
	{"review.budget_usd", "RAFIKI_REVIEW_BUDGET_USD", KindFloat, "0 (no cap)", "Default review budget in USD.", renderFloat},
	{"review.max_budget_usd", "RAFIKI_REVIEW_MAX_BUDGET_USD", KindFloat, "no clamp", "Operator ceiling on review budgets in USD.", renderFloat},
	{"review.min_turns", "RAFIKI_REVIEW_MIN_TURNS", KindInt, "0", "Minimum conversation length in turns for review.", renderInt},
	{"review.analyzer_dir", "RAFIKI_ANALYZER_DIR", KindString, "none", "Directory searched for analyzer profiles.", renderString},
	{"pymodule.sync_timeout", "RAFIKI_PYMODULE_SYNC_TIMEOUT", KindDuration, "5m", "Timeout for a pymodule sync to one executor.", renderDuration},
	{"pymodule.uv", "RAFIKI_PYMODULE_UV", KindString, "uv", "Command for running uv.", renderString},
	{"pymodule.python", "RAFIKI_PYMODULE_PYTHON", KindString, "python3", "Command for running Python.", renderString},
	{"conversations.cache_bytes", "RAFIKI_CONV_CACHE_BYTES", KindInt, "268435456", "Conversation node cache budget in bytes.", renderInt},
	{"providers.chatgpt_client_version", "RAFIKI_CHATGPT_CLIENT_VERSION", KindString, "0.165.0", "Client version sent when fetching ChatGPT model entitlements.", renderString},
	{"push.relays", "RAFIKI_PUSH_RELAYS", KindStringList, "https://rafiki-relay.graveland.dev", "Relays that phones may use for push notifications; an empty list turns push off.", renderList},
	{"vault.addr", "RAFIKI_VAULT_ADDR", KindString, "none: Vault disabled", "Vault server URL; unset disables the Vault secret source.", renderString},
	{"vault.auth_mount", "RAFIKI_VAULT_AUTH_MOUNT", KindString, "jwt", "Mount path of Vault's JWT auth method.", renderString},
	{"vault.role", "RAFIKI_VAULT_ROLE", KindString, "rafiki", "JWT auth role rafikid logs in with.", renderString},
	{"vault.audience", "RAFIKI_VAULT_AUDIENCE", KindString, "rafiki", "aud claim of the JWTs rafikid signs.", renderString},
	{"vault.issuer", "RAFIKI_VAULT_ISSUER", KindString, "rafiki", "iss claim of the JWTs rafikid signs.", renderString},
	{"vault.kv_mount", "RAFIKI_VAULT_KV_MOUNT", KindString, "rafiki", "KV v2 mount a bare `rafiki secret import vault` searches, under <mount>/data/<owner>/ and <mount>/data/shared/.", renderString},
	{"vault.ca_cert", "RAFIKI_VAULT_CACERT", KindString, "system roots", "Path to a PEM CA bundle for the Vault server.", renderString},
}

var errSkip = errors.New("setting does not inject an environment value")

func renderString(v any) (string, error) {
	s, ok := v.(string)
	if !ok {
		return "", fmt.Errorf("expected string, got %T", v)
	}
	if strings.ContainsRune(s, 0) {
		return "", errors.New("environment value contains a NUL byte")
	}
	return s, nil
}

func renderSwitch(v any, yes, no string) (string, error) {
	b, ok := v.(bool)
	if !ok {
		return "", fmt.Errorf("expected boolean, got %T", v)
	}
	if b {
		return yes, nil
	}
	if no == "" {
		return "", errSkip
	}
	return no, nil
}

func renderBool(v any) (string, error)   { return renderSwitch(v, "1", "0") }
func renderOnOff(v any) (string, error)  { return renderSwitch(v, "on", "off") }
func renderEnable(v any) (string, error) { return renderSwitch(v, "1", "") }

func renderInt(v any) (string, error) {
	n, ok := v.(int64)
	if !ok {
		return "", fmt.Errorf("expected int64, got %T", v)
	}
	return strconv.FormatInt(n, 10), nil
}

func renderFloat(v any) (string, error) {
	n, ok := v.(float64)
	if !ok {
		return "", fmt.Errorf("expected float64, got %T", v)
	}
	return strconv.FormatFloat(n, 'g', -1, 64), nil
}

func renderDuration(v any) (string, error) {
	d, ok := v.(time.Duration)
	if !ok {
		return "", fmt.Errorf("expected duration, got %T", v)
	}
	return d.String(), nil
}

func renderRetentionDuration(v any) (string, error) {
	value, err := renderDuration(v)
	if hours, ok := strings.CutSuffix(value, "h0m0s"); ok {
		return hours + "h", err
	}
	return value, err
}

func renderMillis(v any) (string, error) {
	d, ok := v.(time.Duration)
	if !ok {
		return "", fmt.Errorf("expected duration, got %T", v)
	}
	if d%time.Millisecond != 0 {
		return "", errors.New("expected a whole number of milliseconds")
	}
	return strconv.FormatInt(d.Milliseconds(), 10), nil
}

// ParseProxyKinds matches the daemon's comma-list reader, dropping blank entries.
func ParseProxyKinds(s string) []string {
	kinds := []string{}
	for part := range strings.SplitSeq(s, ",") {
		if kind := strings.TrimSpace(part); kind != "" {
			kinds = append(kinds, kind)
		}
	}
	return kinds
}

func renderList(v any) (string, error) {
	ss, ok := v.([]string)
	if !ok {
		return "", fmt.Errorf("expected string list, got %T", v)
	}
	return renderString(strings.Join(ParseProxyKinds(strings.Join(ss, ",")), ","))
}

func renderDBMode(v any) (string, error) {
	mode, _ := v.(string)
	switch mode {
	case "embedded":
		return "embedded", nil
	case "external":
		return "", errSkip // The DSN row supplies the value.
	default:
		return "", errors.New(`expected "embedded" or "external"`)
	}
}

func renderDSN(v any) (string, error) {
	s, ok := v.(string)
	if !ok {
		return "", fmt.Errorf("expected DSN string, got %T", v)
	}
	if strings.TrimSpace(s) == "" {
		return "", errors.New("external mode requires a non-empty DSN")
	}
	_, _, hasPassword, err := SplitDSNPassword(s)
	if err != nil {
		return "", err
	}
	if hasPassword {
		return "", errors.New("remove the password from the DSN and set PGPASSWORD instead")
	}
	_, _, hasSSLPassword, err := splitDSNParameter(s, "sslpassword")
	if err != nil {
		return "", err
	}
	if hasSSLPassword {
		return "", errors.New("remove the TLS key password from the DSN and set PGSSLPASSWORD instead")
	}
	return s, nil
}

// ServiceInstallCaptures reports which registry variables can be imported from
// the installing shell. Empty values are not captured.
func ServiceInstallCaptures(env string) bool {
	switch env {
	case "RAFIKI_DB", "RAFIKI_PROXY_LISTEN", "RAFIKI_PROXY_KINDS", "RAFIKI_URL", "RAFIKI_DEFAULT_MODEL":
		return true
	}
	return false
}
