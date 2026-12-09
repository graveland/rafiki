// SPDX-License-Identifier: Apache-2.0

package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"go.graveland.dev/rafiki/pkg/paths"
	"go.graveland.dev/rafiki/pkg/rafikidconfig"
)

// Startup records the env file actually read, even if it changes XDG_CONFIG_HOME.
var (
	serviceEnvPath      string
	serviceEnvKeys      map[string]bool
	tomlEnvKeys         map[string]bool
	pgPasswordSource    string
	pgPassword          string
	pgSSLPassword       string
	pgSSLPasswordSource string
	inheritedPGPassword rafikidconfig.PasswordOverride
)

func configEnvSet(keys []string) map[string]bool {
	set := make(map[string]bool, len(keys))
	for _, key := range keys {
		set[key] = true
	}
	return set
}

func injectDaemonConfig() error {
	f, err := rafikidconfig.Load(paths.DaemonConfigFile())
	if err != nil {
		return err
	}
	keys, err := rafikidconfig.Inject(f, os.LookupEnv, os.Setenv)
	if err != nil {
		return err
	}
	tomlEnvKeys = configEnvSet(keys)
	return nil
}

// consumePGCredentials keeps libpq fallbacks out of the inherited environment.
func consumePGCredentials() error {
	if err := consumePGCredential("PGPASSWORD", &pgPassword, &pgPasswordSource); err != nil {
		return err
	}
	return consumePGCredential("PGSSLPASSWORD", &pgSSLPassword, &pgSSLPasswordSource)
}

func consumePGCredential(name string, value, source *string) error {
	password, set := os.LookupEnv(name)
	if !set {
		return nil
	}
	if err := os.Unsetenv(name); err != nil {
		return fmt.Errorf("could not remove %s from the environment: %w", name, err)
	}
	*source = daemonConfigSource(name, true)
	*value = password
	return nil
}

func warnDaemonConfig() {
	path := paths.DaemonConfigFile()
	if warning, err := rafikidconfig.CheckPermissions(path); err != nil {
		slog.Warn("could not check rafikid.toml permissions", "path", path, "error", err)
	} else if warning != "" {
		slog.Warn(warning)
	}
	vars := daemonConfigNames(sourceService)
	if len(vars) > 0 {
		slog.Warn("settings in service.env have a home in rafikid.toml; run `rafikid config migrate` to move them", "vars", vars)
	}
	if names := daemonConfigNames(sourceEnv); len(names) > 0 {
		slog.Warn("settings from the daemon process environment override rafikid.toml; persist any unit-only settings before reinstalling the service", "vars", names)
	}
}

func daemonConfigNames(source string) []string {
	seen := make(map[string]bool)
	var vars []string
	for _, setting := range rafikidconfig.Registry {
		name := setting.Env
		_, set := os.LookupEnv(name)
		if daemonConfigSource(name, set) == source && !seen[name] {
			vars = append(vars, name)
			seen[name] = true
		}
	}
	sort.Strings(vars)
	return vars
}

const (
	sourceEnv     = "environment"
	sourceService = "service.env"
	sourceTOML    = "rafikid.toml"
	sourceDefault = "default"
)

type daemonConfigRow struct {
	Key    string `json:"key"`
	Env    string `json:"env"`
	Value  string `json:"value"`
	Source string `json:"source"`
}

func daemonConfigSource(name string, set bool) string {
	switch {
	case !set:
		return sourceDefault
	case serviceEnvKeys[name]:
		return sourceService
	case tomlEnvKeys[name]:
		return sourceTOML
	default:
		return sourceEnv
	}
}

func daemonConfigRows() []daemonConfigRow {
	rows := make([]daemonConfigRow, 0, len(rafikidconfig.Registry)+len(rafikidconfig.Secrets))
	for _, setting := range rafikidconfig.Registry {
		v, set := os.LookupEnv(setting.Env)
		switch setting.Key {
		case "database.mode", "database.dsn":
			switch {
			case !set:
				// The reader default is displayed below.
			case v == "":
				v = "(empty)"
			case isEmbedded(v):
				set = setting.Key == "database.mode"
			case setting.Key == "database.mode":
				v = "external"
			default:
				v = redactConfigDSN(v, setting)
			}
		case "proxy.external_url":
			if set {
				if _, err := setting.Render(v); err != nil {
					v = "***"
				}
			}
		}
		if !set {
			v = "(" + setting.Default + ")"
		}
		rows = append(rows, daemonConfigRow{setting.Key, setting.Env, v, daemonConfigSource(setting.Env, set)})
	}
	secrets := append([]string(nil), rafikidconfig.Secrets...)
	var providerKeys []string
	for _, entry := range os.Environ() {
		name, _, _ := strings.Cut(entry, "=")
		if strings.HasPrefix(name, "RAFIKI_PROVIDER_") && strings.HasSuffix(name, "_API_KEY") {
			providerKeys = append(providerKeys, name)
		}
	}
	sort.Strings(providerKeys)
	for _, name := range append(secrets, providerKeys...) {
		_, set := os.LookupEnv(name)
		v := "unset"
		if set {
			v = "set"
		}
		source := daemonConfigSource(name, set)
		if !set {
			switch {
			case name == "PGPASSWORD" && pgPasswordSource != "":
				v, source = "set", pgPasswordSource
			case name == "PGSSLPASSWORD" && pgSSLPasswordSource != "":
				v, source = "set", pgSSLPasswordSource
			}
		}
		rows = append(rows, daemonConfigRow{name, name, v, source})
	}
	return rows
}

func redactConfigDSN(dsn string, setting rafikidconfig.Setting) string {
	stripped, _, hadPassword, err := rafikidconfig.SplitDSNPassword(dsn)
	if err != nil {
		return "***" // A malformed DSN might still contain a password.
	}
	if _, err := setting.Render(stripped); err != nil {
		return "***" // Also withhold DSNs containing an SSL key password.
	}
	if !hadPassword {
		return stripped
	}
	// Display the marker separately from the stripped DSN regardless of where
	// the password occurred (userinfo, query, or keyword assignment).
	return stripped + " [password=***]"
}

func newConfigCmd() *cobra.Command {
	config := &cobra.Command{Use: "config", Short: "Inspect and migrate daemon configuration"}
	var jsonOutput bool
	show := &cobra.Command{
		Use: "show", Short: "Show settings resolved by this invocation, not a running daemon", Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			out := cmd.OutOrStdout()
			rows := daemonConfigRows()
			if jsonOutput {
				enc := json.NewEncoder(out)
				enc.SetIndent("", "  ")
				return enc.Encode(rows)
			}
			for _, row := range rows {
				// Escape controls in multiline values without adding lines or
				// emitting terminal control sequences.
				v := row.Value
				if strings.ContainsFunc(v, func(r rune) bool { return r < ' ' || r == 0x7f }) {
					v = strconv.Quote(v)
				}
				if _, err := fmt.Fprintf(out, "%s  %s  %s\n", row.Key, v, row.Source); err != nil {
					return err
				}
			}
			return nil
		},
	}
	show.Flags().BoolVarP(&jsonOutput, "json", "j", false, "print JSON")
	config.AddCommand(show, &cobra.Command{
		Use: "migrate", Short: "Move registered settings from service.env to rafikid.toml", Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			path := serviceEnvPath
			if path == "" {
				path = paths.ServiceEnvFile()
			}
			return migrateDaemonConfig(cmd.OutOrStdout(), path, paths.DaemonConfigFile())
		},
	})
	return config
}

func envTOMLLiteral(s rafikidconfig.Setting, v string) (string, error) {
	var value any
	switch s.Kind {
	case rafikidconfig.KindString:
		if _, err := s.Render(v); err != nil {
			return "", err
		}
		value = v
	case rafikidconfig.KindStringList:
		value = rafikidconfig.ParseProxyKinds(v)
	case rafikidconfig.KindBool:
		// Preserve the readers' actual switch semantics, not ParseBool's.
		switch s.Env {
		case paths.ProviderGuard:
			value = providerGuardEnabled(v)
		case paths.ExecutorsEnabled:
			if v == "" {
				return "", errors.New("empty value uses the listener-dependent default; remove the assignment or choose an explicit value")
			}
			value = v != "0" && v != "false"
		default:
			value = v == "1"
		}
	case rafikidconfig.KindInt:
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			return "", errors.New("expected an integer")
		}
		value = n
	case rafikidconfig.KindFloat:
		n, err := strconv.ParseFloat(v, 64)
		if err != nil {
			return "", errors.New("expected a number")
		}
		value = n
	case rafikidconfig.KindDuration:
		if strings.HasSuffix(s.Env, "_MS") {
			ms, err := strconv.ParseInt(v, 10, 64)
			if err != nil {
				return "", errors.New("expected whole milliseconds")
			}
			v = strconv.FormatInt(ms, 10) + "ms"
		}
		if _, err := time.ParseDuration(v); err != nil {
			return "", errors.New("expected a duration")
		}
		value = v
	default:
		return "", errors.New("unsupported setting kind")
	}
	return rafikidconfig.RenderTOML(value)
}

type configMove struct {
	env, section string
	kvs          []rafikidconfig.KV
}

func (m configMove) target() string {
	keys := make([]string, 0, len(m.kvs))
	for _, kv := range m.kvs {
		keys = append(keys, m.section+"."+kv.Key)
	}
	return strings.Join(keys, ", ")
}

func printConfigEnvMigrationHints(out io.Writer) error {
	// Print names only; the environment can contain credentials in RAFIKI_DB.
	seen := make(map[string]bool)
	for _, s := range rafikidconfig.Registry {
		value, set := os.LookupEnv(s.Env)
		if seen[s.Env] || daemonConfigSource(s.Env, set) != sourceEnv {
			continue
		}
		seen[s.Env] = true
		remedy := "Move it to rafikid.toml manually if wanted and remove the environment override."
		if value == "" {
			remedy = "It is empty and service install will not copy it; check the reader's empty-value behavior before moving it manually."
		} else if rafikidconfig.ServiceInstallCaptures(s.Env) {
			remedy = "Run `rafiki service install` from this environment to copy it to rafikid.toml. Persist any settings that exist only in the old unit before reinstalling."
		}
		if _, err := fmt.Fprintf(out, "%s is set in this process environment and overrides rafikid.toml. %s\n", s.Env, remedy); err != nil {
			return err
		}
	}
	return nil
}

func migrateDaemonConfig(out io.Writer, envPath, configPath string) error {
	if err := printConfigEnvMigrationHints(out); err != nil {
		return err
	}
	vars, err := paths.ReadEnvFile(envPath)
	if err != nil {
		return err
	}
	var (
		moves    []configMove
		problems []error
		password rafikidconfig.PasswordUpdate
	)
	for _, s := range rafikidconfig.Registry {
		v, exists := vars[s.Env]
		if !exists || s.Key == "database.dsn" {
			continue
		}
		section, key, _ := strings.Cut(s.Key, ".")
		move := configMove{env: s.Env, section: section}
		if s.Key == "database.mode" {
			move.kvs = []rafikidconfig.KV{{Key: key, Value: `"embedded"`}}
			if !isEmbedded(v) {
				dsn, pw, hasPassword, err := rafikidconfig.SplitDSNPassword(v)
				if err != nil {
					problems = append(problems, fmt.Errorf("%s: %w", s.Env, err))
					continue
				}
				// Validate before writing any settings or printing DSN literals.
				candidate := rafikidconfig.File{Database: rafikidconfig.DatabaseConfig{Mode: new("external"), DSN: &dsn}}
				if err := candidate.Validate(); err != nil {
					problems = append(problems, fmt.Errorf("%s: %w", s.Env, err))
					continue
				}
				literal, err := rafikidconfig.RenderTOML(dsn)
				if err != nil {
					problems = append(problems, errors.New("RAFIKI_DB cannot be represented as a TOML string"))
					continue
				}
				move.kvs = []rafikidconfig.KV{{Key: key, Value: `"external"`}, {Key: "dsn", Value: literal}}
				if hasPassword {
					password, err = rafikidconfig.PlanPasswordUpdate(pw, inheritedPGPassword)
					if err != nil {
						problems = append(problems, err)
					}
				}
			}
		} else {
			literal, err := envTOMLLiteral(s, v)
			if err != nil {
				problems = append(problems, fmt.Errorf("%s: %w", s.Env, err))
				continue
			}
			move.kvs = []rafikidconfig.KV{{Key: key, Value: literal}}
		}
		for _, kv := range move.kvs {
			existing, found, err := rafikidconfig.GetKey(configPath, move.section, kv.Key)
			if err != nil {
				problems = append(problems, err)
			} else if found && existing != kv.Value {
				problems = append(problems, fmt.Errorf("%s.%s conflict: rafikid.toml has %s; service.env has %s", move.section, kv.Key, existing, kv.Value))
			}
		}
		moves = append(moves, move)
	}
	if err := errors.Join(problems...); err != nil {
		return err
	}
	if len(moves) == 0 {
		_, err := fmt.Fprintln(out, "nothing to migrate")
		return err
	}

	// Leave the old assignments active until both the TOML and any separate
	// password have been saved. If a write fails, the next run can retry.
	notes := make(map[string]string, len(moves))
	keys := make([]string, 0, len(moves))
	edits := make([]rafikidconfig.SectionEdit, 0, len(moves))
	for _, move := range moves {
		edits = append(edits, rafikidconfig.SectionEdit{Section: move.section, Keys: move.kvs})
		keys = append(keys, move.env)
		notes[move.env] = move.target()
	}
	if err := paths.CheckEnvFileRewrite(envPath); err != nil {
		return err
	}
	if _, err := rafikidconfig.SetSections(configPath, edits); err != nil {
		return err
	}
	if _, err := password.Save(out, envPath, "rafikid config migrate"); err != nil {
		return err
	}
	moved, err := paths.CommentOutEnvKeys(envPath, keys, func(k string) string {
		return "moved to rafikid.toml " + notes[k]
	})
	if err != nil {
		return fmt.Errorf("comment out migrated settings in service.env: %w", err)
	}
	for _, name := range moved {
		if _, err := fmt.Fprintf(out, "%s -> %s\n", name, notes[name]); err != nil {
			return err
		}
	}
	return nil
}
