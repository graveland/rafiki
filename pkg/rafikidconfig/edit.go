// SPDX-License-Identifier: Apache-2.0

package rafikidconfig

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/BurntSushi/toml"
)

// RenderTOML renders a string, bool, int64, float64 or []string as a TOML literal.
func RenderTOML(v any) (string, error) {
	switch v.(type) {
	case string, bool, int64, float64, []string:
	default:
		return "", fmt.Errorf("unsupported TOML value type %T", v)
	}
	var b strings.Builder
	if err := toml.NewEncoder(&b).Encode(map[string]any{"v": v}); err != nil {
		return "", err
	}
	literal := strings.TrimSuffix(strings.TrimPrefix(b.String(), "v = "), "\n")
	if err := checkLiteral(literal); err != nil {
		return "", err
	}
	return literal, nil
}

func checkLiteral(value string) error {
	if strings.ContainsAny(value, "\r\n") || strings.HasPrefix(strings.TrimSpace(value), `"""`) || strings.HasPrefix(strings.TrimSpace(value), `'''`) {
		return errors.New("expected a single-line TOML literal")
	}
	body := "v = " + value
	var decoded map[string]any
	if _, err := toml.Decode(body, &decoded); err != nil {
		return fmt.Errorf("invalid TOML literal: %w", err)
	}
	if _, table := decoded["v"].(map[string]any); table || tomlStatements(body)[0].comment >= 0 {
		return errors.New("expected a TOML value without an inline table or comment")
	}
	return nil
}

// GetKey reports the literal assigned to section.key. It returns an error
// when the key exists in a form SetKey cannot safely edit.
func GetKey(path, section, key string) (value string, ok bool, err error) {
	body, _, err := readEditFile(path)
	if err != nil {
		return "", false, err
	}
	loc, err := locateKey(path, body, section, key)
	if err != nil || !loc.found {
		return "", false, err
	}
	return strings.TrimSpace(body[loc.valueStart:loc.valueEnd]), true, nil
}

// SetKey writes one key in a section, preserving every other line byte for
// byte. The candidate must pass decoding and injection before the file
// is atomically replaced. Only a bare, single-line assignment is editable.
func SetKey(path, section, key, value string) (bool, error) {
	return SetKeys(path, section, []KV{{Key: key, Value: value}})
}

// KV is a bare TOML key and its single-line TOML literal.
type KV struct{ Key, Value string }

// SetKeys applies edits to one section in order and validates the complete
// candidate by decoding and rendering it before publishing with a single rename.
// A symlink is preserved and the target is updated. If the directory sync
// fails after the rename, changed is true and err reports the durability error.
func SetKeys(path, section string, kvs []KV) (changed bool, err error) {
	if len(kvs) == 0 {
		return false, nil
	}
	return SetSections(path, []SectionEdit{{Section: section, Keys: kvs}})
}

// SectionEdit groups single-line edits to a TOML section.
type SectionEdit struct {
	Section string
	Keys    []KV
}

// SetSections validates and publishes a batch of edits with one atomic rename.
// An edit refusal leaves every section untouched.
func SetSections(path string, edits []SectionEdit) (changed bool, err error) {
	if len(edits) == 0 {
		return false, nil
	}
	target, body, out, mode, err := planSections(path, edits)
	if err != nil || out == body {
		return false, err
	}
	return replaceTOMLFile(target, out, mode)
}

// CheckKeys validates the same edit as SetKeys without writing it.
func CheckKeys(path, section string, kvs []KV) error {
	_, _, _, _, err := planSections(path, []SectionEdit{{Section: section, Keys: kvs}})
	return err
}

func planSections(path string, edits []SectionEdit) (target, body, out string, mode os.FileMode, err error) {
	target, err = resolveEditPath(path)
	if err != nil {
		return
	}
	body, mode, err = readEditFile(target)
	if err != nil {
		return
	}
	out = body
	for _, edit := range edits {
		for _, kv := range edit.Keys {
			out, err = editKey(path, out, edit.Section, kv.Key, kv.Value)
			if err != nil {
				return
			}
		}
	}
	var candidate File
	candidate, err = decodeFile(path, out)
	if err == nil {
		// Validate every setting, even those shadowed in this process. An env
		// assignment may be retired after publishing this file.
		_, err = Inject(candidate, func(string) (string, bool) { return "", false }, func(string, string) error { return nil })
	}
	return
}

func editKey(path, body, section, key, value string) (string, error) {
	if err := checkLiteral(value); err != nil {
		return "", fmt.Errorf("%s: %s.%s: %w", path, section, key, err)
	}
	loc, err := locateKey(path, body, section, key)
	if err != nil {
		return "", err
	}
	line := key + " = " + value
	if loc.found {
		return body[:loc.start] + line + body[loc.valueEnd:], nil
	}
	eol := lineEnding(body)
	if loc.insert >= 0 {
		return terminateLine(body[:loc.insert], eol) + line + eol + body[loc.insert:], nil
	}
	prefix := terminateLine(body, eol)
	if body != "" && !strings.HasSuffix(prefix, eol+eol) {
		prefix += eol
	}
	return prefix + "[" + section + "]" + eol + line + eol, nil
}

func resolveEditPath(path string) (string, error) {
	// EvalSymlinks handles existing paths, including symlinked directories.
	// Follow dangling final links too, since the config may not exist yet.
	for range 40 {
		resolved, err := filepath.EvalSymlinks(path)
		if !os.IsNotExist(err) {
			return resolved, err
		}
		fi, err := os.Lstat(path)
		if os.IsNotExist(err) {
			return path, nil
		}
		if err != nil {
			return "", err
		}
		if fi.Mode()&os.ModeSymlink == 0 {
			return path, nil
		}
		target, err := os.Readlink(path)
		if err != nil {
			return "", err
		}
		if !filepath.IsAbs(target) {
			dir, err := filepath.EvalSymlinks(filepath.Dir(path))
			if err != nil {
				return "", err
			}
			target = dir + string(filepath.Separator) + target
		}
		path = target
	}
	return "", fmt.Errorf("%s: too many symlinks", path)
}

func replaceTOMLFile(path, out string, mode os.FileMode) (bool, error) {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return false, err
	}
	d, err := os.Open(dir) //nolint:gosec // operator-supplied config path
	if err != nil {
		return false, err
	}
	defer d.Close() //nolint:errcheck // directory opened for sync only
	f, err := os.CreateTemp(dir, ".rafikid-toml-*")
	if err != nil {
		return false, err
	}
	defer os.Remove(f.Name()) //nolint:errcheck // rename removes this name on success
	defer f.Close()           //nolint:errcheck // ensure cleanup on write failure
	if _, err := f.WriteString(out); err != nil {
		return false, err
	}
	if err := f.Chmod(mode); err != nil {
		return false, err
	}
	if err := f.Sync(); err != nil {
		return false, err
	}
	if err := f.Close(); err != nil {
		return false, err
	}
	if err := os.Rename(f.Name(), path); err != nil {
		return false, err
	}
	if err := d.Sync(); err != nil {
		return true, fmt.Errorf("%s: config replaced but directory sync failed: %w", dir, err)
	}
	return true, nil
}

func readEditFile(path string) (string, os.FileMode, error) {
	b, err := os.ReadFile(path) //nolint:gosec // operator-supplied config path
	if os.IsNotExist(err) {
		return "", 0o600, nil
	}
	if err != nil {
		return "", 0, err
	}
	fi, err := os.Stat(path)
	if err != nil {
		return "", 0, err
	}
	return string(b), fi.Mode().Perm(), nil
}

func lineEnding(body string) string {
	if i := strings.IndexByte(body, '\n'); i > 0 && body[i-1] == '\r' {
		return "\r\n"
	}
	return "\n"
}

func terminateLine(s, eol string) string {
	if s != "" && !strings.HasSuffix(s, "\n") {
		return s + eol
	}
	return s
}

type keyLocation struct {
	found                       bool
	start, valueStart, valueEnd int
	insert                      int // -1 if the section has no explicit header
}

func locateKey(path, body, section, key string) (keyLocation, error) {
	if !bareTOMLKey(section) || !bareTOMLKey(key) {
		return keyLocation{}, errors.New("section and key must be bare TOML names")
	}
	// Parse first. The scanner below is only for byte ranges, not validation.
	var decoded map[string]any
	md, err := toml.Decode(body, &decoded)
	if err != nil {
		return keyLocation{}, fmt.Errorf("%s: %w", path, err)
	}
	unsupported := fmt.Errorf("%s: %s.%s is not a single bare key assignment in a table", path, section, key)
	loc := keyLocation{insert: -1}
	inSection := false
	for _, stmt := range tomlStatements(body) {
		end := stmt.end
		if stmt.comment >= 0 {
			end = stmt.comment
		}
		text := strings.TrimSpace(body[stmt.start:end])
		if strings.HasPrefix(text, "[") {
			inSection = false
			if !strings.HasPrefix(text, "[[") {
				var header map[string]any
				if h, err := toml.Decode(text, &header); err == nil && h.IsDefined(section) && len(h.Keys()) == 1 && len(h.Keys()[0]) == 1 {
					inSection = true
					loc.insert = min(stmt.end+1, len(body))
				}
			}
			continue
		}
		if !inSection || text == "" {
			continue
		}
		loc.insert = min(stmt.end+1, len(body))
		eq := strings.IndexByte(body[stmt.start:end], '=')
		if eq < 0 || strings.TrimSpace(body[stmt.start:stmt.start+eq]) != key {
			continue
		}
		raw := body[stmt.start+eq+1 : end]
		if err := checkLiteral(strings.TrimSpace(raw)); err != nil || strings.ContainsRune(raw, '\n') {
			return keyLocation{}, unsupported
		}
		loc.found = true
		lhs := body[stmt.start : stmt.start+eq]
		loc.start = stmt.start + len(lhs) - len(strings.TrimLeft(lhs, " \t"))
		loc.valueStart = stmt.start + eq + 1
		loc.valueEnd = end - (len(raw) - len(strings.TrimRight(raw, " \t\r")))
	}
	// The metadata sees forms the scoped editor does not edit, including a
	// dotted key, a quoted key, an inline table, and a key defined as a table.
	if !loc.found && (md.IsDefined(section, key) || (loc.insert < 0 && md.IsDefined(section))) {
		return keyLocation{}, unsupported
	}
	// The typed decoder matches fields case-insensitively as a fallback;
	// never create a second spelling of an existing setting.
	for _, k := range md.Keys() {
		if len(k) == 0 || !strings.EqualFold(k[0], section) {
			continue
		}
		if k[0] != section || (len(k) >= 2 && k[1] != key && strings.EqualFold(k[1], key)) {
			return keyLocation{}, unsupported
		}
	}
	return loc, nil
}

func bareTOMLKey(key string) bool {
	return key != "" && strings.IndexFunc(key, func(r rune) bool {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '-', r == '_':
			return false
		default:
			return true
		}
	}) == -1
}

type tomlStatement struct{ start, end, comment int }

// tomlStatements locates logical lines in validated TOML. Newlines in arrays
// or multiline strings do not start a new assignment or table header.
func tomlStatements(body string) []tomlStatement {
	var out []tomlStatement
	start, depth, comment := 0, 0, -1
	var quote byte
	multi := false
	for i := 0; i < len(body); i++ {
		c := body[i]
		if quote != 0 {
			if c == '\\' && quote == '"' {
				i++
			} else if c == quote {
				if !multi {
					quote = 0
				} else if len(body)-i >= 3 && body[i+1] == quote && body[i+2] == quote {
					for i+1 < len(body) && body[i+1] == quote {
						i++
					}
					quote = 0
				}
			}
			continue
		}
		switch c {
		case '"', '\'':
			quote = c
			multi = len(body)-i >= 3 && body[i+1] == c && body[i+2] == c
			if multi {
				i += 2
			}
		case '[', '{':
			depth++
		case ']', '}':
			depth--
		case '#':
			if comment < 0 {
				comment = i
			}
			n := strings.IndexByte(body[i:], '\n')
			if n < 0 {
				i = len(body)
			} else {
				i += n - 1 // let the next iteration handle the newline
			}
		case '\n':
			if depth == 0 {
				out = append(out, tomlStatement{start, i, comment})
				start, comment = i+1, -1
			}
		}
	}
	if start < len(body) {
		out = append(out, tomlStatement{start, len(body), comment})
	}
	return out
}
