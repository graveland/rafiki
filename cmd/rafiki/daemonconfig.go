package main

import (
	"fmt"
	"io"
	"strings"

	"go.graveland.dev/rafiki/pkg/paths"
	"go.graveland.dev/rafiki/pkg/rafikidconfig"
)

// writeDaemonDB records the database in rafikid.toml and moves an external
// DSN's password to service.env as PGPASSWORD.
func writeDaemonDB(dsn string, out io.Writer) (bool, error) {
	envFile := paths.ServiceEnvFile()
	cfg, err := paths.DaemonConfigFileWithServiceEnv(envFile)
	if err != nil {
		return false, err
	}
	if err := paths.CheckEnvFileRewrite(envFile); err != nil {
		return false, err
	}
	keys, password, err := daemonDBEdit(cfg, dsn)
	if err != nil {
		return false, err
	}
	changed, err := rafikidconfig.SetKeys(cfg, "database", keys)
	if err != nil {
		return changed, err
	}
	secretChanged, err := password.Save(out, envFile, "rafiki daemon credentials")
	changed = changed || secretChanged
	if err != nil {
		return changed, err
	}
	moved, err := commentMovedDaemonEnv(envFile, paths.DB)
	return changed || len(moved) > 0, err
}

// checkDaemonDB preflights the on-disk edit without leaving any files behind.
func checkDaemonDB(dsn string) error {
	cfg, err := paths.DaemonConfigFileWithServiceEnv(paths.ServiceEnvFile())
	if err != nil {
		return err
	}
	keys, _, err := daemonDBEdit(cfg, dsn)
	if err != nil {
		return err
	}
	if err := rafikidconfig.CheckKeys(cfg, "database", keys); err != nil {
		return err
	}
	return paths.CheckEnvFileRewrite(paths.ServiceEnvFile())
}

func daemonDBEdit(cfg, dsn string) ([]rafikidconfig.KV, rafikidconfig.PasswordUpdate, error) {
	var update rafikidconfig.PasswordUpdate
	if dsn == embeddedDSN {
		if _, exists, err := rafikidconfig.GetKey(cfg, "database", "dsn"); err != nil {
			return nil, update, err
		} else if exists {
			return nil, update, fmt.Errorf("%s: remove the database.dsn assignment and set database.mode to embedded before retrying", cfg)
		}
		return []rafikidconfig.KV{{Key: "mode", Value: `"embedded"`}}, update, nil
	}
	stripped, password, hasPassword, err := splitDaemonDB(dsn)
	if err != nil {
		return nil, update, err
	}
	if hasPassword {
		update, err = rafikidconfig.PlanPasswordUpdate(password, rafikidconfig.InheritedPasswordOverride())
		if err != nil {
			return nil, update, err
		}
	}
	literal, err := rafikidconfig.RenderTOML(stripped)
	if err != nil {
		return nil, update, err
	}
	return []rafikidconfig.KV{{Key: "mode", Value: `"external"`}, {Key: "dsn", Value: literal}}, update, nil
}

// Validate the stripped DSN before it can appear in a conflict diagnostic.
// In particular the registry rejects TLS key passwords as well.
func splitDaemonDB(dsn string) (stripped, password string, hasPassword bool, err error) {
	stripped, password, hasPassword, err = rafikidconfig.SplitDSNPassword(dsn)
	if err == nil {
		setting, _ := daemonSettingByKey("database.dsn")
		_, err = setting.Render(stripped)
	}
	if err != nil {
		return "", "", false, fmt.Errorf("database.dsn: %w", err)
	}
	return stripped, password, hasPassword, nil
}

func daemonSettingByKey(key string) (rafikidconfig.Setting, bool) {
	for _, setting := range rafikidconfig.Registry {
		if setting.Key == key {
			return setting, true
		}
	}
	return rafikidconfig.Setting{}, false
}

func daemonSettingByEnv(env string) (rafikidconfig.Setting, error) {
	if env == paths.DB {
		return rafikidconfig.Setting{}, fmt.Errorf("use writeDaemonDB to write %s", env)
	}
	for _, setting := range rafikidconfig.Registry {
		if setting.Env == env {
			return setting, nil
		}
	}
	return rafikidconfig.Setting{}, fmt.Errorf("unregistered daemon setting %s", env)
}

func daemonSettingValue(setting rafikidconfig.Setting, value string) (any, error) {
	switch setting.Kind {
	case rafikidconfig.KindString:
		return setting.Render(value)
	case rafikidconfig.KindStringList:
		return rafikidconfig.ParseProxyKinds(value), nil
	default:
		return nil, fmt.Errorf("unsupported daemon setting kind for %s", setting.Key)
	}
}

func writeDaemonSetting(env, value string) (bool, error) {
	setting, err := daemonSettingByEnv(env)
	if err != nil {
		return false, err
	}
	v, err := daemonSettingValue(setting, value)
	if err != nil {
		return false, err
	}
	literal, err := rafikidconfig.RenderTOML(v)
	if err != nil {
		return false, err
	}
	section, key, _ := strings.Cut(setting.Key, ".")
	envFile := paths.ServiceEnvFile()
	cfg, err := paths.DaemonConfigFileWithServiceEnv(envFile)
	if err != nil {
		return false, err
	}
	if err := paths.CheckEnvFileRewrite(envFile); err != nil {
		return false, err
	}
	changed, err := rafikidconfig.SetKey(cfg, section, key, literal)
	if err != nil {
		return changed, err
	}
	keys, err := commentMovedDaemonEnv(envFile, env)
	return changed || len(keys) > 0, err
}

func commentMovedDaemonEnv(path, env string) ([]string, error) {
	return paths.CommentOutEnvKeys(path, []string{env}, func(key string) string {
		return key + " is configured in rafikid.toml"
	})
}

// readDaemonTOMLEnv uses the same rendering as the daemon, without touching
// the CLI process environment. Only the requested settings are rendered.
func readDaemonTOMLEnv(path string, names ...string) (map[string]string, error) {
	cfg, err := rafikidconfig.Load(path)
	if err != nil {
		return nil, err
	}
	wanted := make(map[string]bool, len(names))
	for _, name := range names {
		wanted[name] = true
	}
	out := make(map[string]string, len(names))
	_, err = rafikidconfig.Inject(cfg, func(key string) (string, bool) {
		return "", !wanted[key]
	}, func(key, value string) error {
		out[key] = value
		return nil
	})
	return out, err
}
