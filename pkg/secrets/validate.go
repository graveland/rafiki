// SPDX-License-Identifier: Apache-2.0

package secrets

import (
	"fmt"
	"regexp"
	"strings"
	"unicode"
	"unicode/utf8"
)

// MinValueLen is the shortest value a scrub:true field may carry. A shorter
// value is refused at write because scrubbing it would mangle ordinary output
// (a two-character password matches inside every word).
const MinValueLen = 8

var (
	nameRE = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,63}$`)
	envRE  = regexp.MustCompile(`^[A-Z_][A-Z0-9_]*$`)
)

// reservedEnvNames are refused exactly; reservedEnvPrefixes are refused by
// prefix. Together they are the names that change how a shell executes, or
// that collide with rafiki's and Claude Code's own configuration.
var reservedEnvNames = map[string]bool{
	"PATH":     true,
	"IFS":      true,
	"BASH_ENV": true,
	"ENV":      true,
	"AI_AGENT": true,
}

var reservedEnvPrefixes = []string{
	"LD_",
	"DYLD_",
	"RAFIKI_",
	"ANTHROPIC_",
}

// maxDescriptionRunes is the description cap. Descriptions reach the model
// through secret_list and error messages, so a long one is prompt-injection
// budget as well as noise.
const maxDescriptionRunes = 200

// reservedNames are the settings literals. A definition with one of these
// names would be creatable but unreachable: `all` as a pattern means every
// definition, and `none` is the empty-set keyword on every client, so neither
// ever selects a definition by name. The value is the glob that does select it.
var reservedNames = map[string]string{
	"all":  "al?",
	"none": "non?",
}

// ValidName reports whether name is a valid definition name:
// [a-z0-9][a-z0-9._-]{0,63}, and not one of the settings literals.
func ValidName(name string) error {
	if !nameRE.MatchString(name) {
		return fmt.Errorf("invalid secret name %q: must match ^[a-z0-9][a-z0-9._-]{0,63}$", name)
	}
	if glob, reserved := reservedNames[name]; reserved {
		return fmt.Errorf("invalid secret name %q: it is a settings literal, so a definition with that name could never be selected; use a glob such as %q to select it", name, glob)
	}
	return nil
}

// ValidEnvName reports whether env is a valid, non-reserved environment
// variable name. The error names the rule that refused it.
func ValidEnvName(env string) error {
	if !envRE.MatchString(env) {
		return fmt.Errorf("invalid env name %q: must match ^[A-Z_][A-Z0-9_]*$", env)
	}
	if reservedEnvNames[env] {
		return fmt.Errorf("invalid env name %q: it is reserved because it changes how commands execute or collides with rafiki", env)
	}
	for _, prefix := range reservedEnvPrefixes {
		if strings.HasPrefix(env, prefix) {
			return fmt.Errorf("invalid env name %q: the %s prefix is reserved", env, prefix)
		}
	}
	return nil
}

// CleanDescription strips every rune in Unicode category Cc (newlines, tabs
// and the rest) and refuses a description longer than 200 runes. It returns
// the cleaned text so a caller can store it.
func CleanDescription(description string) (string, error) {
	cleaned := strings.Map(func(r rune) rune {
		if unicode.Is(unicode.Cc, r) {
			return -1
		}
		return r
	}, description)
	if n := utf8.RuneCountInString(cleaned); n > maxDescriptionRunes {
		return "", fmt.Errorf("description is %d characters; the limit is %d", n, maxDescriptionRunes)
	}
	return cleaned, nil
}

// Validate checks a definition before it is stored. Descriptions must already
// be clean: Validate refuses control characters rather than stripping them, so
// a caller that forgot CleanDescription learns about it at the write.
func (d Definition) Validate() error {
	if err := ValidName(d.Name); err != nil {
		return err
	}
	cleaned, err := CleanDescription(d.Description)
	if err != nil {
		return fmt.Errorf("secret %q: %w", d.Name, err)
	}
	if cleaned != d.Description {
		return fmt.Errorf("secret %q: description contains control characters; clean it before storing", d.Name)
	}

	switch d.Source {
	case SourceRafiki:
		if len(d.Fields) == 0 {
			return fmt.Errorf("secret %q: source %q requires at least one field", d.Name, SourceRafiki)
		}
		if d.Path != "" {
			return fmt.Errorf("secret %q: source %q takes no path", d.Name, SourceRafiki)
		}
		if d.AllFields {
			return fmt.Errorf("secret %q: source %q cannot expose all fields", d.Name, SourceRafiki)
		}
	case SourceVault:
		if d.Path == "" {
			return fmt.Errorf("secret %q: source %q requires a path", d.Name, SourceVault)
		}
	default:
		return fmt.Errorf("secret %q: source must be %q or %q", d.Name, SourceRafiki, SourceVault)
	}

	seenKeys := make(map[string]bool, len(d.Fields))
	seenEnvs := make(map[string]string, len(d.Fields))
	for _, f := range d.Fields {
		if f.Key == "" {
			return fmt.Errorf("secret %q: field keys must not be empty", d.Name)
		}
		if seenKeys[f.Key] {
			return fmt.Errorf("secret %q: duplicate field key %q", d.Name, f.Key)
		}
		seenKeys[f.Key] = true
		if err := ValidEnvName(f.Env); err != nil {
			return fmt.Errorf("secret %q field %q: %w", d.Name, f.Key, err)
		}
		if prev, ok := seenEnvs[f.Env]; ok {
			return fmt.Errorf("secret %q: fields %q and %q both map env %s", d.Name, prev, f.Key, f.Env)
		}
		seenEnvs[f.Env] = f.Key
	}
	return nil
}

// GeneratedEnv is the env name an unlisted Vault field is exposed as:
// SECRET_<NAME>_<KEY>, uppercased, with every byte outside [A-Z0-9] replaced
// by an underscore.
func GeneratedEnv(name, key string) string {
	return "SECRET_" + envPart(name) + "_" + envPart(key)
}

func envPart(s string) string {
	b := []byte(strings.ToUpper(s))
	for i, c := range b {
		if (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') {
			continue
		}
		b[i] = '_'
	}
	return string(b)
}

// CheckValue applies the minimum-length rule to one field value. A scrub:false
// field carries a declared non-secret value such as a username and is exempt.
func CheckValue(f Field, value []byte) error {
	if f.Scrub && len(value) < MinValueLen {
		return fmt.Errorf("field %q: a secret value must be at least %d bytes", f.Key, MinValueLen)
	}
	return nil
}

// EnvConflicts refuses a set of definitions in which two of them map the same
// env name, naming both definitions and the name.
func EnvConflicts(defs []Definition) error {
	mapped := make(map[string]string)
	for _, d := range defs {
		for _, f := range d.Fields {
			if prev, ok := mapped[f.Env]; ok {
				return fmt.Errorf("env %s is mapped by both %q and %q", f.Env, prev, d.Name)
			}
			mapped[f.Env] = d.Name
		}
	}
	return nil
}
