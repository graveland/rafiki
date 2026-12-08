// SPDX-License-Identifier: Apache-2.0

package rafikidconfig

import (
	"errors"
	"fmt"
	"reflect"
	"strings"
	"time"
)

// Inject sets the present settings whose environment variables are unset. It
// renders all eligible settings before setting any of them and returns the
// environment names it set in Registry order. An empty env value still wins.
func Inject(f File, lookup func(string) (string, bool), setenv func(k, v string) error) ([]string, error) {
	type assignment struct{ env, value string }
	var pending []assignment
	for _, s := range Registry {
		if _, exists := lookup(s.Env); exists {
			continue
		}
		if s.Env == "RAFIKI_DB" {
			if s.Key == "database.mode" {
				v, err := f.Database.envValue()
				if err != nil {
					return nil, fmt.Errorf("rafikid.toml: %w", err)
				}
				if v != "" {
					pending = append(pending, assignment{s.Env, v})
				}
			}
			continue
		}
		section, key, _ := strings.Cut(s.Key, ".")
		field := tomlField(tomlField(reflect.ValueOf(f), section), key)
		if !field.IsValid() || field.Kind() != reflect.Pointer {
			return nil, fmt.Errorf("rafikid.toml: %s: no matching config field", s.Key)
		}
		if field.IsNil() {
			continue
		}
		value := field.Elem().Interface()
		if d, ok := value.(Duration); ok {
			value = time.Duration(d)
		}
		v, err := s.Render(value)
		if errors.Is(err, errSkip) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("rafikid.toml: %s: %w", s.Key, err)
		}
		pending = append(pending, assignment{s.Env, v})
	}

	var applied []string
	for _, a := range pending {
		if err := setenv(a.env, a.value); err != nil {
			return applied, fmt.Errorf("set %s: %w", a.env, err)
		}
		applied = append(applied, a.env)
	}
	return applied, nil
}

// Bind registry keys to the same TOML tags Load uses, rather than relying on
// Go field names or keeping a second list of bindings in injection order.
func tomlField(v reflect.Value, key string) reflect.Value {
	if v.IsValid() && v.Kind() == reflect.Struct {
		for i := range v.NumField() {
			if v.Type().Field(i).Tag.Get("toml") == key {
				return v.Field(i)
			}
		}
	}
	return reflect.Value{}
}
