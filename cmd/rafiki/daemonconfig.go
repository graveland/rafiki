package main

import (
	"fmt"
	"strings"

	"go.graveland.dev/rafiki/pkg/paths"
	"go.graveland.dev/rafiki/pkg/rafikidconfig"
)

// setDaemonDB records the database in rafikid.toml and moves an external
// DSN's password to service.env as PGPASSWORD.
func setDaemonDB(dsn string) error {
	_, err := writeDaemonDB(dsn)
	return err
}

func writeDaemonDB(dsn string) (bool, error) {
	cfg, envFile := paths.DaemonConfigFile(), paths.ServiceEnvFile()
	var changed bool
	if dsn == embeddedDSN {
		if _, exists, err := rafikidconfig.GetKey(cfg, "database", "dsn"); err != nil {
			return false, err
		} else if exists {
			return false, fmt.Errorf("%s: remove the database.dsn assignment and set database.mode to embedded before retrying", cfg)
		}
		var err error
		changed, err = rafikidconfig.SetKey(cfg, "database", "mode", `"embedded"`)
		if err != nil {
			return changed, err
		}
	} else {
		stripped, password, hasPassword, err := splitDaemonDB(dsn)
		if err != nil {
			return false, err
		}
		value, err := rafikidconfig.RenderTOML(stripped)
		if err != nil {
			return false, err
		}
		changed, err = rafikidconfig.SetKeys(cfg, "database", []rafikidconfig.KV{
			{Key: "mode", Value: `"external"`},
			{Key: "dsn", Value: value},
		})
		if err != nil {
			return changed, err
		}
		if hasPassword {
			res, err := paths.SetEnvFile(envFile, map[string]string{"PGPASSWORD": password}, "rafiki daemon credentials")
			changed = changed || len(res.Added)+len(res.Replaced) > 0
			if err != nil {
				return changed, fmt.Errorf("save PGPASSWORD in %s: %w", envFile, err)
			}
		}
	}
	keys, err := commentMovedDaemonEnv(envFile, paths.DB)
	return changed || len(keys) > 0, err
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
		return rafikidconfig.Setting{}, fmt.Errorf("use setDaemonDB to write %s", env)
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
		return value, nil
	case rafikidconfig.KindStringList:
		return strings.Split(value, ","), nil
	default:
		return nil, fmt.Errorf("unsupported daemon setting kind for %s", setting.Key)
	}
}

// setDaemonSetting records one registered setting and comments out the old
// service.env assignments so they cannot override the TOML.
func setDaemonSetting(env, value string) error {
	_, err := writeDaemonSetting(env, value)
	return err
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
	changed, err := rafikidconfig.SetKey(paths.DaemonConfigFile(), section, key, literal)
	if err != nil {
		return changed, err
	}
	keys, err := commentMovedDaemonEnv(paths.ServiceEnvFile(), env)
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
