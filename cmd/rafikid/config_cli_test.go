// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/paths"
	"go.graveland.dev/rafiki/pkg/rafikidconfig"
)

func configFixture(t *testing.T, env, toml string) {
	t.Helper()
	c := assert.NewAborting(t)
	t.Setenv("XDG_CONFIG_HOME", t.TempDir())
	t.Setenv(paths.EnvFile, "")
	t.Setenv(paths.DaemonConfig, "")
	oldPath, oldService, oldTOML := serviceEnvPath, serviceEnvKeys, tomlEnvKeys
	oldPasswordSource, oldInherited := pgPasswordSource, inheritedPGPassword
	pgPasswordSource, inheritedPGPassword = "", rafikidconfig.PasswordOverride{}
	t.Cleanup(func() { pgPasswordSource, inheritedPGPassword = oldPasswordSource, oldInherited })
	t.Cleanup(func() { serviceEnvPath, serviceEnvKeys, tomlEnvKeys = oldPath, oldService, oldTOML })
	serviceEnvPath, serviceEnvKeys, tomlEnvKeys = "", nil, nil
	c.NoError(os.MkdirAll(filepath.Dir(paths.DaemonConfigFile()), 0o700), "mkdir")
	c.NoError(os.WriteFile(paths.ServiceEnvFile(), []byte(env), 0o600), "write service.env")
	if toml != "" {
		c.NoError(os.WriteFile(paths.DaemonConfigFile(), []byte(toml), 0o600), "write rafikid.toml")
	}
}

func unsetConfigEnv(t *testing.T, names ...string) {
	t.Helper()
	for _, name := range names {
		t.Setenv(name, "") // register restoration of the original value
		if err := os.Unsetenv(name); err != nil {
			t.Fatal(err)
		}
	}
}

func runConfigCmd(args ...string) (string, error) {
	cmd := newConfigCmd()
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	cmd.SetArgs(args)
	err := cmd.Execute()
	return out.String(), err
}

func TestConfigShowSources(t *testing.T) {
	c := assert.NewAborting(t)
	configFixture(t, "RAFIKI_LOG_LEVEL=warn\nRAFIKI_PROXY_LISTEN=:7777\nRAFIKI_TOKEN=token-never-printed\n", `[log]
level = "debug"
[proxy]
listen = ":9999"
[agents]
max_depth = 1
`)
	unsetConfigEnv(t, "RAFIKI_PROXY_LISTEN", "RAFIKI_MAX_DEPTH", "RAFIKI_PG_WORK_MEM", "RAFIKI_TOKEN", "PGPASSWORD")
	t.Setenv("RAFIKI_LOG_LEVEL", "error")
	t.Setenv("RAFIKI_DB", "postgres://dbuser:userinfo-hidden@localhost/db?password=query-hidden")
	t.Setenv("RAFIKI_PROVIDER_FIXTURE_API_KEY", "provider-never-printed")
	serviceEnvKeys = configEnvSet(loadServiceEnv(paths.ServiceEnvFile()))
	c.NoError(injectDaemonConfig(), "inject config")

	text, err := runConfigCmd("show")
	c.NoError(err, "show text")
	for _, line := range []string{
		"database.mode  external  environment",
		"database.dsn  postgres://dbuser@localhost/db [password=***]  environment",
		"log.level  error  environment",
		"proxy.listen  :7777  service.env",
		"agents.max_depth  1  rafikid.toml",
		"database.work_mem  (16MB)  default",
		"RAFIKI_TOKEN  set  service.env",
		"PGPASSWORD  unset  default",
		"RAFIKI_PROVIDER_FIXTURE_API_KEY  set  environment",
	} {
		c.StrContains(text, line+"\n", "missing config text")
	}
	jsonOut, err := runConfigCmd("show", "-j")
	c.NoError(err, "show JSON")
	var rows []daemonConfigRow
	c.NoError(json.Unmarshal([]byte(jsonOut), &rows), "decode show JSON")
	for i, setting := range rafikidconfig.Registry {
		c.Eq(setting.Key, rows[i].Key, "registry order")
		c.Eq(setting.Env, rows[i].Env, "registry env")
	}
	c.Eq(daemonConfigRow{"database.mode", "RAFIKI_DB", "external", sourceEnv}, rows[0], "database mode row")
	c.Eq(daemonConfigRow{"database.dsn", "RAFIKI_DB", "postgres://dbuser@localhost/db [password=***]", sourceEnv}, rows[1], "database DSN row")
	for _, output := range []string{text, jsonOut} {
		for _, secret := range []string{"userinfo-hidden", "query-hidden", "token-never-printed", "provider-never-printed"} {
			c.False(strings.Contains(output, secret), "printed a secret")
		}
	}
}

func TestConfigShowExplicitEmptyDatabasePreservesSource(t *testing.T) {
	for _, tc := range []struct {
		source, env string
	}{
		{sourceEnv, "RAFIKI_DB=postgres://u:unused-db-secret@localhost/db\n"},
		{sourceService, "RAFIKI_DB=\n"},
	} {
		t.Run(tc.source, func(t *testing.T) {
			c := assert.NewAborting(t)
			configFixture(t, tc.env+"RAFIKI_TOKEN=unused-token-secret\n", "[database]\nmode = 'embedded'\n")
			unsetConfigEnv(t, paths.DB, paths.Token)
			if tc.source == sourceEnv {
				t.Setenv(paths.DB, "")
			}
			serviceEnvKeys = configEnvSet(loadServiceEnv(paths.ServiceEnvFile()))
			c.NoError(injectDaemonConfig())
			v, set := os.LookupEnv(paths.DB)
			c.True(set)
			c.Eq("", v, "the empty assignment must block lower-precedence values")

			text, err := runConfigCmd("show")
			c.NoError(err)
			jsonOut, err := runConfigCmd("show", "--json")
			c.NoError(err)
			var rows []daemonConfigRow
			c.NoError(json.Unmarshal([]byte(jsonOut), &rows))
			for i, key := range []string{"database.mode", "database.dsn"} {
				c.StrContains(text, key+"  (empty)  "+tc.source+"\n")
				c.Eq(daemonConfigRow{key, paths.DB, "(empty)", tc.source}, rows[i])
			}
			for _, output := range []string{text, jsonOut} {
				c.NotStrContains(output, "unused-db-secret")
				c.NotStrContains(output, "unused-token-secret")
			}
		})
	}
}

func TestConfigShowWithholdsUnsafeDSN(t *testing.T) {
	c := assert.NewAborting(t)
	for _, dsn := range []string{
		"postgres://u:secret@localhost/db?password=%ZZ",
		"postgres://u@localhost/db?ssl%70assword=secret",
		"host=localhost sslpassword=secret",
		"POSTGRES://u:secret@localhost/db?x=y",
		"postgres:/u:secret@localhost/db?x=y",
		"host=localhost PASSWORD=secret",
		"postgres://localhost/db?PASSWORD=secret",
	} {
		t.Setenv("RAFIKI_DB", dsn)
		out, err := runConfigCmd("show", "-j")
		c.NoError(err, "show")
		var rows []daemonConfigRow
		c.NoError(json.Unmarshal([]byte(out), &rows), "decode show JSON")
		c.Eq("***", rows[1].Value, "withhold DSN")
	}
}

func TestInjectDaemonConfigRejectsInvalidFile(t *testing.T) {
	for _, config := range []string{"[agents]\nmax_dept = 1\n", "[agents]\nmax_depth = 'one'\n"} {
		configFixture(t, "", config)
		assert.NewAborting(t).Error(injectDaemonConfig(), "reject invalid config")
	}
}

func TestConfigMigrateEmbeddedAndScalars(t *testing.T) {
	c := assert.NewAborting(t)
	configFixture(t, `# operator note
RAFIKI_DB=embedded
RAFIKI_MAX_DEPTH=1
RAFIKI_MAX_DEPTH=2
RAFIKI_EVENTBUF_DEBOUNCE_MS=1200
RAFIKI_PROVIDER_GUARD=No
RAFIKI_TOOLS_WEB=1
RAFIKI_PG_RANDOM_PAGE_COST=1.25
RAFIKI_PROXY_KINDS=claude,fundi
RAFIKI_LOG_LEVEL=warn
RAFIKI_TOKEN=keep-this
`, "[log]\nlevel = \"warn\" # keep this comment\n")
	// Migration reads the file, not the values applied to the process.
	t.Setenv("RAFIKI_MAX_DEPTH", "9")
	out, err := runConfigCmd("migrate")
	c.NoError(err, "migrate")
	c.StrContains(out, "RAFIKI_DB -> database.mode", "reports moved key")
	c.False(strings.Contains(out, "keep-this"), "printed a secret")
	f, err := rafikidconfig.Load(paths.DaemonConfigFile())
	c.NoError(err, "load migrated TOML")
	got := map[string]string{}
	_, err = rafikidconfig.Inject(f, func(string) (string, bool) { return "", false }, func(k, v string) error { got[k] = v; return nil })
	c.NoError(err, "inject migrated TOML")
	for k, want := range map[string]string{
		"RAFIKI_DB": "embedded", "RAFIKI_MAX_DEPTH": "1", "RAFIKI_EVENTBUF_DEBOUNCE_MS": "1200", "RAFIKI_PROVIDER_GUARD": "off",
		"RAFIKI_TOOLS_WEB": "1", "RAFIKI_PG_RANDOM_PAGE_COST": "1.25", "RAFIKI_PROXY_KINDS": "claude,fundi", "RAFIKI_LOG_LEVEL": "warn",
	} {
		c.Eq(want, got[k], "injected %s", k)
	}
	vars, err := paths.ReadEnvFile(paths.ServiceEnvFile())
	c.NoError(err, "read migrated env")
	c.EqDeep(map[string]string{"RAFIKI_TOKEN": "keep-this"}, vars, "only the secret stays active")
	c.StrContains(readConfigBytes(t, paths.ServiceEnvFile()), "# RAFIKI_MAX_DEPTH=2\n", "duplicate assignment commented out")
	c.StrContains(readConfigBytes(t, paths.DaemonConfigFile()), `level = "warn" # keep this comment`, "matching TOML left alone")
	out, err = runConfigCmd("migrate")
	c.NoError(err, "second migration")
	c.True(strings.HasSuffix(out, "nothing to migrate\n"), "idempotent even when an environment hint remains")
}

func TestConfigMigrateRefusesBeforePublishingEitherFile(t *testing.T) {
	for _, tc := range []struct{ name, extraEnv, extraTOML, diagnostic string }{
		{"NUL in migrated list", "RAFIKI_PROXY_KINDS=claude,fun\x00di\n", "", "proxy.kinds"},
		{"NUL in preexisting shadowed list", "", "[proxy]\nkinds = [\"fun\\u0000di\"]\n", "proxy.kinds"},
		{"uneditable environment tail", "EXAMPLE=\"unfinished\n", "", "unterminated double-quoted value"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewAborting(t)
			env := "RAFIKI_MAX_DEPTH=2\nRAFIKI_TOKEN=test-secret\n" + tc.extraEnv
			toml := "# keep TOML bytes\n" + tc.extraTOML
			configFixture(t, env, toml)
			t.Setenv(paths.ProxyKinds, "claude")
			out, err := runConfigCmd("migrate")
			c.Error(err)
			c.StrContains(err.Error(), tc.diagnostic)
			c.NotStrContains(out+err.Error(), "test-secret")
			c.Eq(env, readConfigBytes(t, paths.ServiceEnvFile()))
			c.Eq(toml, readConfigBytes(t, paths.DaemonConfigFile()))
		})
	}
}

func TestConfigMigrateReportsProcessEnvironmentOnly(t *testing.T) {
	c := assert.NewAborting(t)
	configFixture(t, "RAFIKI_MAX_DEPTH=1\n", "[database]\nwork_mem = \"24MB\"\n")
	for _, s := range rafikidconfig.Registry {
		unsetConfigEnv(t, s.Env)
	}
	t.Setenv("RAFIKI_DB", "postgres://u:env-password@localhost/db")
	t.Setenv("RAFIKI_PROXY_LISTEN", "") // a present but empty environment value still wins
	t.Setenv("RAFIKI_TOKEN", "env-secret")
	t.Setenv("RAFIKI_CONTROL_LISTEN", ":9981")
	serviceEnvKeys = configEnvSet(loadServiceEnv(paths.ServiceEnvFile()))
	c.NoError(injectDaemonConfig(), "inject config")

	out, err := runConfigCmd("migrate")
	c.NoError(err, "migrate")
	c.Eq("RAFIKI_DB is set in this process environment and overrides rafikid.toml. Run `rafiki service install` from this environment to copy it to rafikid.toml. Persist any settings that exist only in the old unit before reinstalling.\n"+
		"RAFIKI_PROXY_LISTEN is set in this process environment and overrides rafikid.toml. It is empty and service install will not copy it; check the reader's empty-value behavior before moving it manually.\n"+
		"RAFIKI_CONTROL_LISTEN is set in this process environment and overrides rafikid.toml. Move it to rafikid.toml manually if wanted and remove the environment override.\n"+
		"RAFIKI_MAX_DEPTH -> agents.max_depth\n", out, "report each real environment name once and give the appropriate remedy")
	c.False(strings.Contains(readConfigBytes(t, paths.DaemonConfigFile()), "dsn"), "advice does not migrate the process DSN")
}

func TestConfigMigrateExternal(t *testing.T) {
	c := assert.NewAborting(t)
	configFixture(t, "RAFIKI_DB=postgres://u:move-this@localhost/db\n", "")
	out, err := runConfigCmd("migrate")
	c.NoError(err, "migrate external")
	c.StrContains(out, "database.mode, database.dsn", "reports both keys")
	c.False(strings.Contains(out, "move-this"), "printed password")
	f, err := rafikidconfig.Load(paths.DaemonConfigFile())
	c.NoError(err, "load external config")
	c.Eq("external", *f.Database.Mode, "mode")
	c.Eq("postgres://u@localhost/db", *f.Database.DSN, "stripped DSN")
	c.False(strings.Contains(readConfigBytes(t, paths.DaemonConfigFile()), "move-this"), "password in TOML")
	vars, err := paths.ReadEnvFile(paths.ServiceEnvFile())
	c.NoError(err, "read migrated env")
	c.EqDeep(map[string]string{"PGPASSWORD": "move-this"}, vars, "password stays active in service.env")
}

func TestConfigMigrateConflictsLeaveBothFilesUntouched(t *testing.T) {
	c := assert.NewAborting(t)
	const env = "RAFIKI_DB=postgres://u:new-password@localhost/other\nRAFIKI_LOG_LEVEL=warn\nRAFIKI_MAX_DEPTH=2\nPGPASSWORD=retained-password\n"
	const toml = "[database]\nmode = \"external\"\ndsn = \"postgres://u@localhost/db\"\n[agents]\nmax_depth = 1\n"
	configFixture(t, env, toml)
	out, err := runConfigCmd("migrate")
	c.Error(err, "migration must refuse")
	for _, line := range []string{
		`database.dsn conflict: rafikid.toml has "postgres://u@localhost/db"; service.env has "postgres://u@localhost/other"`,
		"agents.max_depth conflict: rafikid.toml has 1; service.env has 2",
	} {
		c.StrContains(err.Error(), line, "conflict diagnostic")
	}
	c.False(strings.Contains(out+err.Error(), "new-password"), "printed new password")
	c.False(strings.Contains(out+err.Error(), "retained-password"), "printed existing password")
	c.Eq(env, readConfigBytes(t, paths.ServiceEnvFile()), "service.env unchanged")
	c.Eq(toml, readConfigBytes(t, paths.DaemonConfigFile()), "TOML unchanged")
}

func readConfigBytes(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	assert.NewAborting(t).NoError(err, "read %s", path)
	return string(b)
}

func TestInjectDaemonConfigWarnsAboutPermissionsAndLegacySettings(t *testing.T) {
	c := assert.NewAborting(t)
	configFixture(t, "", "[agents]\nmax_depth = 1\n")
	c.NoError(os.Chmod(paths.DaemonConfigFile(), 0o660), "make config group writable")
	unsetConfigEnv(t, "RAFIKI_MAX_DEPTH")
	c.NoError(injectDaemonConfig(), "permissions are advisory")
	c.Eq("1", os.Getenv("RAFIKI_MAX_DEPTH"), "inject from an insecurely permissioned file")
	serviceEnvKeys = configEnvSet([]string{"RAFIKI_PROXY_LISTEN", "RAFIKI_LOG_LEVEL", "RAFIKI_DB", "PGPASSWORD", "RAFIKI_TOKEN"})
	for key := range serviceEnvKeys {
		t.Setenv(key, "synthetic")
	}
	t.Setenv("RAFIKI_CONTROL_LISTEN", "unit-value-never-printed")
	var out bytes.Buffer
	original := slog.Default()
	defer slog.SetDefault(original)
	slog.SetDefault(slog.New(slog.NewTextHandler(&out, nil)))
	warnDaemonConfig()
	log := out.String()
	c.StrContains(log, "group or world writable (mode 0660)", "permissions warning")
	c.StrContains(log, `vars="[RAFIKI_DB RAFIKI_LOG_LEVEL RAFIKI_PROXY_LISTEN]"`, "only registered non-secret names, sorted and deduplicated")
	c.Eq(1, strings.Count(log, "settings in service.env have a home in rafikid.toml"), "one migration warning")
	c.StrContains(log, "persist any unit-only settings before reinstalling the service")
	c.StrContains(log, "RAFIKI_CONTROL_LISTEN")
	c.NotStrContains(log, "unit-value-never-printed")
}

func TestResolveDSNConsumesPrivatePGPassword(t *testing.T) {
	const password = "synthetic @:/'\\\n b"
	for _, tc := range []struct{ name, source, dsn, want string }{
		{"URL from RAFIKI_DB", "env", "postgres://alice@localhost/app?sslmode=disable", password},
		{"URL fallback without userinfo", "fallback", "postgres://localhost/app?user=alice&sslmode=disable", password},
		{"keyword from flag", "flag", "host=localhost user=alice dbname=app sslmode=disable", password},
		{"explicit URL password from flag", "flag", "postgres://alice:already@localhost/app?sslmode=disable", "already"},
		{"query password from fallback", "fallback", "postgres://alice@localhost/app?sslmode=disable&password=already", "already"},
		{"keyword password", "env", "host=localhost user=alice dbname=app sslmode=disable password='already'", "already"},
		{"explicit empty keyword password", "flag", "host=localhost user=alice dbname=app sslmode=disable password=''", ""},
		{"explicit empty URL password", "env", "postgres://alice:@localhost/app?sslmode=disable", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewAborting(t)
			old, oldPassword := pgPasswordSource, pgPassword
			t.Cleanup(func() { pgPasswordSource, pgPassword = old, oldPassword })
			t.Setenv(paths.DB, "ignored-env-dsn")
			t.Setenv("RAFIKI_TEST_DSN", "ignored-test-dsn")
			switch tc.source {
			case "env":
				t.Setenv(paths.DB, tc.dsn)
			case "fallback":
				t.Setenv(paths.DB, "")
				t.Setenv("RAFIKI_TEST_DSN", tc.dsn)
			}
			oldDB, oldTestDSN := os.Getenv(paths.DB), os.Getenv("RAFIKI_TEST_DSN")
			t.Setenv("PGPASSWORD", password)
			c.NoError(consumePGCredentials())
			_, set := os.LookupEnv("PGPASSWORD")
			c.False(set)
			c.Eq(oldDB, os.Getenv(paths.DB))
			c.Eq(oldTestDSN, os.Getenv("RAFIKI_TEST_DSN"))

			// Daemon startup and subcommand flags select their raw values before resolution.
			flag := ""
			if tc.source == "flag" {
				flag = tc.dsn
			}
			db := dbDSNDefault()
			if flag != "" || tc.source == "env" {
				var err error
				db, err = requireDSN(flag)
				c.NoError(err)
			}
			c.Eq(tc.dsn, db)
			dsn, _, err := resolveDSN(context.Background(), db)
			c.NoError(err)
			if tc.want != password {
				c.Eq(tc.dsn, dsn, "preserve explicit password byte for byte")
			}
			cfg, err := pgconn.ParseConfig(dsn)
			c.NoError(err, "pgx parses folded DSN")
			c.True(cfg.Password == tc.want, "pgx gets the expected password")
			kw, err := parseConninfo(dsn)
			c.NoError(err, "libpq tools parse folded DSN")
			c.True(kw["password"] == tc.want, "libpq tools get the expected password")
			root := newRootCmd()
			root.SetArgs([]string{"db", "psql", "--help"})
			var help bytes.Buffer
			root.SetOut(&help)
			c.NoError(root.Execute())
			c.False(strings.Contains(help.String(), dsn), "help does not reveal the resolved DSN")
		})
	}
}

func TestDatabaseConfigErrorDoesNotRevealPassword(t *testing.T) {
	c := assert.NewAborting(t)
	old := pgPassword
	t.Cleanup(func() { pgPassword = old })
	pgPassword = "' synthetic-secret suffix"
	dsn, _, err := resolveDSN(context.Background(), "host=localhost port=not-a-port")
	c.NoError(err)
	_, err = openDatabasePool(context.Background(), dsn)
	c.Error(err)
	c.NotStrContains(err.Error(), "synthetic-secret")
}

func TestConfigMigratePGPasswordRule(t *testing.T) {
	for _, tc := range []struct{ name, userinfo, existing, want string }{
		{"different", "u:replacement-value", "original-value", "replacement-value"},
		{"same", "u:original-value", "original-value", "original-value"},
		{"empty", "u:", "original-value", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewAborting(t)
			const toml = "[proxy]\nlisten = ':9999'\n"
			env := "RAFIKI_DB=postgres://" + tc.userinfo + "@localhost/db\nPGPASSWORD=" + tc.existing + "\n"
			configFixture(t, env, toml)
			out, err := runConfigCmd("migrate")
			if tc.want == "" {
				c.Error(err)
				c.StrContains(err.Error(), "empty DSN password")
				c.Eq(env, readConfigBytes(t, paths.ServiceEnvFile()))
				c.Eq(toml, readConfigBytes(t, paths.DaemonConfigFile()))
				return
			}
			c.NoError(err)
			c.Eq(tc.name == "different", strings.Contains(out, "replacing a different PGPASSWORD"))
			c.NotStrContains(out, tc.existing)
			c.NotStrContains(out, tc.want)
			vars, err := paths.ReadEnvFile(paths.ServiceEnvFile())
			c.NoError(err)
			c.EqDeep(map[string]string{"PGPASSWORD": tc.want}, vars)
		})
	}
}

func TestConfigDoesNotDisplayOrMigrateProxyUserinfo(t *testing.T) {
	c := assert.NewAborting(t)
	const url = "https://hidden-user:hidden-password@proxy.example"
	const env = "RAFIKI_URL=" + url + "\n"
	const toml = "[agents]\nmax_depth = 2\n"
	configFixture(t, env, toml)
	t.Setenv("RAFIKI_URL", url)
	for _, args := range [][]string{{"show"}, {"show", "-j"}, {"migrate"}} {
		out, err := runConfigCmd(args...)
		if args[0] == "migrate" {
			c.Error(err)
			out += err.Error()
			c.StrContains(out, "remove userinfo from the proxy URL")
		} else {
			c.NoError(err)
			c.StrContains(out, "***")
		}
		c.NotStrContains(out, "hidden-user")
		c.NotStrContains(out, "hidden-password")
	}
	c.Eq(env, readConfigBytes(t, paths.ServiceEnvFile()))
	c.Eq(toml, readConfigBytes(t, paths.DaemonConfigFile()))
	t.Setenv("RAFIKI_URL", "https://proxy.example/path")
	out, err := runConfigCmd("show")
	c.NoError(err)
	c.StrContains(out, "https://proxy.example/path")
}
