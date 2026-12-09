package paths

import (
	"bufio"
	"bytes"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

// EnvFile names an override for the daemon's environment file.
const EnvFile = "RAFIKI_ENV_FILE"

// ServiceEnvFile is the daemon's environment file: $RAFIKI_ENV_FILE if set,
// else <config dir>/service.env.
//
// This exists because neither init system can carry what the daemon needs. A
// launchd plist and a systemd unit are both world-readable, so credentials must
// not be written into them — but agent children resolve their API key from the
// daemon's own environment first (see cmd/rafikid/agent_runtime.go: daemon env <
// forwarded env < explicit key), so a child spawned with no caller has nothing
// else to fall back on. And systemd's Environment= is line-based, which cannot
// represent ANTHROPIC_CUSTOM_HEADERS at all: that variable accepts a literal
// newline and nothing else as its separator, so any multi-header value breaks
// the unit file.
//
// systemd has EnvironmentFile= for exactly this; launchd has no equivalent, and
// the usual workaround — running the daemon under `sh -c '. file; exec rafikid'`
// — makes ProgramArguments unreadable and the service harder to introspect.
// Reading the file in the daemon is one implementation that behaves identically
// on both platforms.
func ServiceEnvFile() string {
	if v := os.Getenv(EnvFile); v != "" {
		return v
	}
	return filepath.Join(ConfigDir(), "service.env")
}

// ExecutorEnvFile is the EXECUTOR's environment file: $RAFIKI_EXECUTOR_ENV_FILE
// if set, else <config dir>/executor.env.
//
// The executor's service unit has the same constraints the daemon's does — a
// world-readable plist, a line-based systemd Environment=, and no login shell
// to inherit — plus one more: the executor runs the operator's local toolchain
// directly (bash, git, language servers), so what it needs from launchd is not
// just rafiki's own configuration but the operator's ordinary working
// environment. Baking all of that into a world-readable unit is out of the
// question, and there is no way to classify an arbitrary variable as secret,
// so the whole captured environment goes into this 0600 file instead and
// `rafiki executor serve` applies it at startup.
//
// It is deliberately a separate file from ServiceEnvFile even though both may
// exist on one machine: the daemon's file holds RAFIKI_DB and provider API
// keys, and nothing on the executor side reads postgres or resolves API keys
// — merging the two would hand every bash tool child a DSN it has no use for.
//
// The file is per executor instance — executor.env / executor-<name>.env —
// while ConfigDir stays shared; an explicit override still wins over both.
func ExecutorEnvFile() string {
	if v := os.Getenv(ExecutorEnvFileEnv); v != "" {
		return v
	}
	return filepath.Join(ConfigDir(), instanceFileName("executor", ".env"))
}

// ExecutorOverridesFile is the EXECUTOR's environment-OVERRIDE file:
// $RAFIKI_EXECUTOR_OVERRIDES_FILE if set, else <config dir>/executor-overrides.env.
//
// Every variable this file names is applied UNCONDITIONALLY (see
// LoadEnvFileOverrides), defeating the fill-gaps precedence that governs
// ExecutorEnvFile. It exists for the variables the service manager seeds
// itself and gets wrong: launchd injects SSH_AUTH_SOCK — its own per-session
// agent socket — into every LaunchAgent, so a captured value in executor.env
// is inert under "the unit wins", and only a file that overrides can point
// the executor at the agent that actually holds the keys. Hand-maintained
// (0600); install never writes it, because force semantics make an
// auto-captured value harmful where an inert one was merely useless.
//
// Per executor instance, like ExecutorEnvFile:
// executor-overrides.env / executor-overrides-<name>.env.
func ExecutorOverridesFile() string {
	if v := os.Getenv(ExecutorOverridesFileEnv); v != "" {
		return v
	}
	return filepath.Join(ConfigDir(), instanceFileName("executor-overrides", ".env"))
}

// envAssignment is one KEY=VALUE parsed out of an environment file, in file
// order.
type envAssignment struct{ Key, Value string }

// parseEnvFile parses the environment-file format from r. It is the pure half
// of LoadEnvFile: it reports what the file says and changes nothing. name
// appears in warnings only, so a caller with a path can produce the same
// "path:line: ..." messages LoadEnvFile always has.
func parseEnvFile(r io.Reader, name string) (vars []envAssignment, warnings []string, err error) {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	var (
		lineNo  int
		pending strings.Builder // accumulates a double-quoted value spanning lines
		key     string
		inMulti bool
	)
	for sc.Scan() {
		lineNo++
		line := sc.Text()

		if inMulti {
			// Inside a double-quoted value: a line ending the quote closes it,
			// everything else is literal content including the newline.
			if rest, closed := closeQuoted(line); closed {
				pending.WriteString(rest)
				vars = append(vars, envAssignment{key, unescape(pending.String())})
				inMulti = false
				pending.Reset()
			} else {
				pending.WriteString(line)
				pending.WriteByte('\n')
			}
			continue
		}

		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		trimmed = strings.TrimPrefix(trimmed, "export ")

		k, v, ok := strings.Cut(trimmed, "=")
		if !ok {
			warnings = append(warnings, fmt.Sprintf("%s:%d: not a KEY=VALUE assignment", name, lineNo))
			continue
		}
		k = strings.TrimSpace(k)
		if k == "" {
			warnings = append(warnings, fmt.Sprintf("%s:%d: empty variable name", name, lineNo))
			continue
		}

		switch {
		case strings.HasPrefix(v, `"`):
			if rest, closed := closeQuoted(v[1:]); closed {
				vars = append(vars, envAssignment{k, unescape(rest)})
			} else {
				// Opens a multi-line value: this is how a literal newline gets
				// into ANTHROPIC_CUSTOM_HEADERS, which is the one variable that
				// demands one and cannot be expressed in a unit file at all.
				key, inMulti = k, true
				pending.WriteString(v[1:])
				pending.WriteByte('\n')
			}
		case strings.HasPrefix(v, `'`):
			// Single quotes are literal, shell-style: no escape processing.
			if end := strings.LastIndex(v, `'`); end > 0 {
				vars = append(vars, envAssignment{k, v[1:end]})
			} else {
				warnings = append(warnings, fmt.Sprintf("%s:%d: unterminated single quote", name, lineNo))
			}
		default:
			vars = append(vars, envAssignment{k, strings.TrimSpace(v)})
		}
	}
	if inMulti {
		warnings = append(warnings, fmt.Sprintf("%s: unterminated quoted value for %s", name, key))
	}
	return vars, warnings, sc.Err()
}

// readEnvFile opens path, warns on loose permissions (the file holds
// credentials and should be 0600) and parses it. ok is false when the file is
// absent, which is not an error: environment files are optional configuration,
// and a daemon that refuses to start because an optional file is missing is
// worse than one that starts without it. A non-IsNotExist open failure is an
// error. parseEnvFile's warnings ride along.
func readEnvFile(path string) (vars []envAssignment, warnings []string, ok bool, err error) {
	f, err := os.Open(path) //nolint:gosec // operator-supplied path, by design
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil, false, nil
		}
		return nil, nil, false, err
	}
	defer f.Close() //nolint:errcheck // read-only close is not actionable

	if fi, statErr := f.Stat(); statErr == nil {
		// Warn rather than refuse. This file holds credentials and ought to be
		// 0600, but declining to boot over a permission bit is a worse outcome
		// than the exposure it prevents — and an operator who sees the warning
		// can fix it in one command.
		if perm := fi.Mode().Perm(); perm&0o077 != 0 {
			warnings = append(warnings, fmt.Sprintf(
				"%s is mode %04o; it holds credentials and should be 0600 (chmod 600 %s)", path, perm, path))
		}
	}

	vars, parseWarnings, parseErr := parseEnvFile(f, path)
	warnings = append(warnings, parseWarnings...)
	return vars, warnings, true, parseErr
}

// LoadEnvFile parses path and applies each assignment to the process
// environment, and returns the names it set.
//
// A name already present in the environment is left alone and not returned:
// the real environment wins, so `RAFIKI_DB=... rafikid` still overrides the
// file, and a service manager's own settings are not silently replaced by a
// file the operator forgot about.
//
// A missing file is not an error — this is optional configuration, and a daemon
// that refuses to start because an optional file is absent is worse than one
// that starts without it. Malformed lines are returned as warnings rather than
// failing the load, for the same reason: one bad line should not cost the
// operator every good one. (Contrast pkg/models, where a malformed models.json
// silently yields nothing at all; that is the behaviour this avoids.)
func LoadEnvFile(path string) (applied []string, warnings []string, err error) {
	vars, warnings, ok, err := readEnvFile(path)
	if err != nil || !ok {
		return applied, warnings, err
	}
	for _, v := range vars {
		applyEnv(v.Key, v.Value, false, &applied)
	}
	return applied, warnings, err
}

// LoadEnvFileOverrides parses path and applies each assignment to the process
// environment UNCONDITIONALLY — the opposite of LoadEnvFile's "the real
// environment wins". Every variable the file names replaces the process's
// value outright, whether or not it was already present.
//
// This is the executor's escape hatch, and it is load-bearing for exactly one
// class of variable: ones the service manager seeds itself and gets wrong.
// launchd injects SSH_AUTH_SOCK (its own per-session agent socket) into every
// LaunchAgent's environment, so a value captured into executor.env at install
// is silently skipped under fill-gaps precedence — only a file that OVERRIDES
// can beat the unit. Same missing-file and malformed-line handling as
// LoadEnvFile: optional config, fail soft.
func LoadEnvFileOverrides(path string) (applied []string, warnings []string, err error) {
	vars, warnings, ok, err := readEnvFile(path)
	if err != nil || !ok {
		return applied, warnings, err
	}
	for _, v := range vars {
		applyEnv(v.Key, v.Value, true, &applied)
	}
	return applied, warnings, err
}

// closeQuoted reports whether s contains the closing double quote of a value,
// returning the content before it. A quote preceded by a backslash is escaped
// and does not close.
func closeQuoted(s string) (content string, closed bool) {
	for i := range len(s) {
		if s[i] != '"' {
			continue
		}
		back := 0
		for j := i - 1; j >= 0 && s[j] == '\\'; j-- {
			back++
		}
		if back%2 == 0 {
			return s[:i], true
		}
	}
	return s, false
}

var envUnescaper = strings.NewReplacer(`\n`, "\n", `\r`, "\r", `\t`, "\t", `\"`, `"`, `\\`, `\`)

func unescape(s string) string { return envUnescaper.Replace(s) }

// applyEnv sets k unless force is false and the variable is already present.
// force=true is the overrides semantic: the file wins over everything. With
// force=false the real environment wins — a service manager's own settings are
// not silently replaced by a file the operator forgot about.
func applyEnv(k, v string, force bool, applied *[]string) {
	if !force {
		if _, ok := os.LookupEnv(k); ok {
			return
		}
	}
	if err := os.Setenv(k, v); err == nil {
		*applied = append(*applied, k)
	}
}

// envEscaper is the inverse of envUnescaper. Backslash comes first so its own
// doubling is not re-scanned: strings.Replacer makes one pass and never
// rewrites what it just wrote.
var envEscaper = strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`, "\r", `\r`, "\t", `\t`)

// escapeEnvValue renders v as a double-quoted assignment value that
// parseEnvFile reads back unchanged. Everything is quoted, unconditionally:
// deciding per value which characters need it is how a writer and a parser
// drift apart, and an unnecessary pair of quotes costs nothing.
func escapeEnvValue(v string) string { return `"` + envEscaper.Replace(v) + `"` }

// MergeResult reports what a MergeEnvFile call did. Added, Existing and
// Conflict are disjoint and cover every key passed in.
type MergeResult struct {
	Added     []string // appended to the file, sorted
	Existing  []string // already in the file with the same value, sorted
	Conflict  []string // already in the file with a DIFFERENT value, sorted
	Defined   []string // every key the file defined BEFORE the merge, in file order
	Warnings  []string
	Tightened os.FileMode // the file's permission bits before MergeEnvFile chmod'ed it to 0600, or 0 if untouched
}

// MergeEnvFile appends to the environment file at path every assignment in
// vars whose key the file does not already define, creating it 0600 if absent.
// comment labels the appended block.
//
// Append-only, deliberately. This file is hand-maintained — it is where an
// operator puts an API key, a DSN, and the one multi-line
// ANTHROPIC_CUSTOM_HEADERS value no unit file can express — and a writer that
// rewrote it would have to reproduce every one of those faithfully to avoid
// destroying work it did not create. Appending needs to be correct only about
// what it adds. A key already present is therefore never touched: if its value
// differs from the one offered, that is reported as a Conflict for the caller
// to surface, because silently keeping either one loses information the
// operator has.
//
// If the file already exists with looser-than-0600 permissions, what happens
// depends on whether there is anything to append. When there is nothing new
// (every key is already Existing or Conflict), this call only OBSERVES the
// file, and observing does not justify touching its permissions — that is
// reported as a warning and left alone, same as LoadEnvFile's read-side
// warning. But when there IS something to append, this call is about to ADD a
// credential to that file, and appending a secret into a file left readable by
// everyone would defeat the reason this file exists at all — so the loose
// permissions are tightened to 0600 first, and that is reported via
// MergeResult.Tightened rather than done silently.
func MergeEnvFile(path string, vars map[string]string, comment string) (MergeResult, error) {
	var res MergeResult

	defined := make(map[string]string)
	var loosePerm os.FileMode
	existing, err := os.ReadFile(path) //nolint:gosec // operator-supplied path, by design
	switch {
	case err == nil:
		if fi, statErr := os.Stat(path); statErr == nil {
			if perm := fi.Mode().Perm(); perm&0o077 != 0 {
				loosePerm = perm
			}
		}
		parsed, warnings, parseErr := parseEnvFile(bytes.NewReader(existing), path)
		res.Warnings = append(res.Warnings, warnings...)
		if parseErr != nil {
			return res, parseErr
		}
		for _, v := range parsed {
			if _, seen := defined[v.Key]; !seen {
				res.Defined = append(res.Defined, v.Key)
			}
			defined[v.Key] = v.Value
		}
	case os.IsNotExist(err):
		existing = nil
	default:
		return res, err
	}

	for k, v := range vars {
		switch old, present := defined[k]; {
		case !present:
			res.Added = append(res.Added, k)
		case old == v:
			res.Existing = append(res.Existing, k)
		default:
			res.Conflict = append(res.Conflict, k)
		}
	}
	sort.Strings(res.Added)
	sort.Strings(res.Existing)
	sort.Strings(res.Conflict)

	if len(res.Added) == 0 {
		// Nothing to write: this call only observed the file, so leave its
		// permissions alone too — just warn, the same way LoadEnvFile does on
		// its read path.
		if loosePerm != 0 {
			res.Warnings = append(res.Warnings, fmt.Sprintf(
				"%s is mode %04o; it holds credentials and should be 0600 (chmod 600 %s)", path, loosePerm, path))
		}
		return res, nil // nothing to write; leave the file byte-identical
	}

	if loosePerm != 0 {
		if err := os.Chmod(path, 0o600); err != nil {
			return res, fmt.Errorf("tighten permissions on %s from %04o to 0600: %w", path, loosePerm, err)
		}
		res.Tightened = loosePerm
	}

	var b strings.Builder
	if len(existing) > 0 {
		// Unconditional blank line rather than a trailing-newline check: it
		// separates blocks readably and makes appending to a file whose last
		// line has no newline correct without inspecting it.
		b.WriteString("\n")
	}
	b.WriteString("# " + comment + "\n")
	for _, k := range res.Added {
		b.WriteString(k + "=" + escapeEnvValue(vars[k]) + "\n")
	}

	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return res, err
	}
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600) //nolint:gosec // operator-supplied path, by design
	if err != nil {
		return res, err
	}
	if _, err := f.WriteString(b.String()); err != nil {
		_ = f.Close()
		return res, err
	}
	return res, f.Close()
}

// SetResult reports what a SetEnvFile call did. Key names only, never values.
type SetResult struct {
	Added     []string // keys appended, sorted
	Replaced  []string // keys whose line was rewritten with a new value, sorted
	Unchanged []string // keys already present with the same value, sorted
	Warnings  []string
	Tightened os.FileMode // the file's permission bits before SetEnvFile chmod'ed it to 0600, or 0 if untouched
}

// envLineDef locates one assignment within a file's lines: the key, the value
// parseEnvFile would read for it, and the [start,end] line indices it spans.
// A multi-line double-quoted value spans more than one line; everything else
// spans exactly one. end is only meaningful once the value has closed.
type envLineDef struct {
	key        string
	value      string
	start, end int
}

// scanEnvDefs walks lines and reports every assignment it defines, in file
// order, using the exact grammar parseEnvFile uses (comments, blank lines,
// `export `, double/single quotes, and multi-line double-quoted values), so
// the positions it returns line up with what LoadEnvFile reads. It is the
// position-aware sibling of parseEnvFile — parseEnvFile yields values but no
// line numbers, and SetEnvFile needs both.
//
// The second result is true when a double-quoted value was opened but never
// closed (the condition parseEnvFile warns about). SetEnvFile refuses such a
// file: the open quote swallows every following line, so rewriting it would
// report keys "inside" the open quote that are not really defined.
func scanEnvDefs(lines []string) (defs []envLineDef, unterminated bool) {
	var (
		pending strings.Builder
		inMulti bool
	)
	for i, line := range lines {
		if inMulti {
			if rest, closed := closeQuoted(line); closed {
				pending.WriteString(rest)
				defs[len(defs)-1].value = unescape(pending.String())
				defs[len(defs)-1].end = i
				inMulti = false
				pending.Reset()
			} else {
				pending.WriteString(line)
				pending.WriteByte('\n')
			}
			continue
		}

		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		trimmed = strings.TrimPrefix(trimmed, "export ")

		k, v, ok := strings.Cut(trimmed, "=")
		if !ok {
			continue
		}
		k = strings.TrimSpace(k)
		if k == "" {
			continue
		}

		switch {
		case strings.HasPrefix(v, `"`):
			if rest, closed := closeQuoted(v[1:]); closed {
				defs = append(defs, envLineDef{key: k, value: unescape(rest), start: i, end: i})
			} else {
				inMulti = true
				pending.WriteString(v[1:])
				pending.WriteByte('\n')
				// end is filled in when the multi-line value closes.
				defs = append(defs, envLineDef{key: k, start: i, end: i})
			}
		case strings.HasPrefix(v, `'`):
			if end := strings.LastIndex(v, `'`); end > 0 {
				defs = append(defs, envLineDef{key: k, value: v[1:end], start: i, end: i})
			}
			// Unterminated single quote: parseEnvFile drops the assignment, so
			// we do too — no def to rewrite.
		default:
			defs = append(defs, envLineDef{key: k, value: strings.TrimSpace(v), start: i, end: i})
		}
	}
	return defs, inMulti
}

// SetEnvFile makes path define exactly vars' values for vars' keys, and
// touches nothing else: every other line (comments, blank lines, keys not in
// vars, malformed lines) is preserved byte for byte, in order. A key in vars
// that the file already defines has its FIRST definition rewritten in place;
// a key defined more than once keeps its later duplicates verbatim (deleting
// lines is out of scope), because LoadEnvFile applies assignments with
// fill-gaps precedence, so the FIRST definition is the one that lands in the
// process environment. New keys are appended after a "# <comment>" line. The
// file is created 0600 if absent, and tightened to 0600 before any write if it
// is looser. The write is atomic (temp file in the same directory, fsync,
// rename).
//
// This is the SETUP writer, the counterpart to MergeEnvFile's append-only one:
// MergeEnvFile refuses to touch a key that already exists, which is right for a
// hand-maintained operator file and wrong for the keys install owns (a rotated
// API key, a changed bind address). Those keys are re-derived on every run, so
// the fresh value must replace the stale one rather than sit beside it.
//
// An empty value is an error: to the daemon an empty value means "configured
// but broken" (see captureDaemonEnv's doc), and deleting a key is out of scope
// here, so there is nothing sensible to do with one. When every key is already
// present with the value asked for, nothing is written and the file's
// permissions are only observed — with the same loose-permission warning
// MergeEnvFile's observe-only path emits.
func SetEnvFile(path string, vars map[string]string, comment string) (SetResult, error) {
	var res SetResult

	keys := make([]string, 0, len(vars))
	for k := range vars {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		if vars[k] == "" {
			return res, fmt.Errorf("SetEnvFile: empty value for %s", k)
		}
	}

	var existing []byte
	var loosePerm os.FileMode
	existing, err := os.ReadFile(path) //nolint:gosec // operator-supplied path, by design
	switch {
	case err == nil:
		if fi, statErr := os.Stat(path); statErr == nil {
			if perm := fi.Mode().Perm(); perm&0o077 != 0 {
				loosePerm = perm
			}
		}
		_, warnings, parseErr := parseEnvFile(bytes.NewReader(existing), path)
		res.Warnings = append(res.Warnings, warnings...)
		if parseErr != nil {
			return res, parseErr
		}
	case os.IsNotExist(err):
		existing = nil
	default:
		return res, err
	}

	lines, defs, err := envRewriteLines(path, existing)
	if err != nil {
		return res, err
	}

	// firstIdx keeps the EARLIEST line defining each key: LoadEnvFile fills gaps
	// (applyEnv skips a key already present), so for a duplicated key the first
	// definition is the one that lands in the environment.
	firstIdx := make(map[string]int, len(defs))
	for i, d := range defs {
		if _, seen := firstIdx[d.key]; !seen {
			firstIdx[d.key] = i
		}
	}

	// repl maps a line index to its replacement; skip marks continuation lines
	// of a rewritten multi-line value that should be dropped.
	repl := make(map[int]string)
	skip := make(map[int]bool)
	for _, k := range keys {
		i, present := firstIdx[k]
		if !present {
			res.Added = append(res.Added, k)
			continue
		}
		d := defs[i]
		if d.value == vars[k] {
			res.Unchanged = append(res.Unchanged, k)
			continue
		}
		res.Replaced = append(res.Replaced, k)
		repl[d.start] = k + "=" + escapeEnvValue(vars[k])
		for j := d.start + 1; j <= d.end; j++ {
			skip[j] = true
		}
	}
	sort.Strings(res.Added)
	sort.Strings(res.Replaced)
	sort.Strings(res.Unchanged)

	if len(res.Added) == 0 && len(res.Replaced) == 0 {
		// Nothing to write: this call only observed the file, so leave its
		// permissions alone too — just warn, the same way MergeEnvFile does.
		if loosePerm != 0 {
			res.Warnings = append(res.Warnings, fmt.Sprintf(
				"%s is mode %04o; it holds credentials and should be 0600 (chmod 600 %s)", path, loosePerm, path))
		}
		return res, nil
	}

	outLines := make([]string, 0, len(lines))
	for i, line := range lines {
		if skip[i] {
			continue
		}
		if nl, ok := repl[i]; ok {
			outLines = append(outLines, nl)
			continue
		}
		outLines = append(outLines, line)
	}
	out := strings.Join(outLines, "\n")
	if len(res.Added) > 0 {
		var ab strings.Builder
		if len(existing) > 0 {
			// Unconditional blank line, matching MergeEnvFile: it separates
			// blocks readably and tolerates a file whose last line has no
			// trailing newline.
			ab.WriteString("\n")
		}
		ab.WriteString("# " + comment + "\n")
		for _, k := range res.Added {
			ab.WriteString(k + "=" + escapeEnvValue(vars[k]) + "\n")
		}
		out += ab.String()
	}

	// Tightening is reported whenever the incoming file was loose and we wrote:
	// the atomic rename installs a fresh 0600 file regardless of the old mode.
	if loosePerm != 0 {
		res.Tightened = loosePerm
	}

	return res, replaceEnvFile(path, out, 0o600)
}

// ReadEnvFile parses assignments without applying them. The first assignment
// wins for duplicate keys, as in LoadEnvFile. A missing file returns an empty map.
func ReadEnvFile(path string) (map[string]string, error) {
	vars, _, _, err := readEnvFile(path)
	if err != nil {
		return nil, err
	}
	out := make(map[string]string, len(vars))
	for _, v := range vars {
		if _, exists := out[v.Key]; !exists {
			out[v.Key] = v.Value
		}
	}
	return out, nil
}

// DaemonConfigFileWithServiceEnv resolves the same path as DaemonConfigFile
// after LoadEnvFile, without changing the process environment. envPath must be
// selected before applying service.env, as it is at daemon startup.
func DaemonConfigFileWithServiceEnv(envPath string) (string, error) {
	vars, _, _, err := readEnvFile(envPath)
	if err != nil {
		return "", err
	}
	return daemonConfigFile(func(key string) string {
		if value, ok := os.LookupEnv(key); ok {
			return value
		}
		for _, v := range vars {
			// LoadEnvFile skips assignments that os.Setenv cannot apply.
			if v.Key == key && !strings.ContainsRune(v.Value, 0) {
				return v.Value
			}
		}
		return ""
	}), nil
}

// CheckEnvFileRewrite checks that the environment file can be parsed and edited.
// A missing file is allowed; no file or directory is created.
func CheckEnvFileRewrite(path string) error {
	existing, err := os.ReadFile(path) //nolint:gosec // operator-supplied path
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if _, _, err := parseEnvFile(bytes.NewReader(existing), path); err != nil {
		return err
	}
	_, _, err = envRewriteLines(path, existing)
	return err
}

func envRewriteLines(path string, existing []byte) ([]string, []envLineDef, error) {
	lines := strings.Split(string(existing), "\n")
	defs, unterminated := scanEnvDefs(lines)
	if unterminated {
		return nil, nil, fmt.Errorf("%s: unterminated double-quoted value; refusing to rewrite", path)
	}
	return lines, defs, nil
}

// CommentOutEnvKeys comments out each matching assignment, including every
// line of a multiline value. It returns each distinct key in first-match order.
func CommentOutEnvKeys(path string, keys []string, note func(key string) string) ([]string, error) {
	if len(keys) == 0 {
		return nil, nil
	}
	existing, err := os.ReadFile(path) //nolint:gosec // operator-supplied path
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if _, _, err := parseEnvFile(bytes.NewReader(existing), path); err != nil {
		return nil, err
	}
	lines, defs, err := envRewriteLines(path, existing)
	if err != nil {
		return nil, err
	}

	wanted := make(map[string]bool, len(keys))
	for _, k := range keys {
		wanted[k] = true
	}
	var changed []string
	seen := make(map[string]bool, len(keys))
	var out strings.Builder
	next := 0
	for _, d := range defs {
		if !wanted[d.key] {
			continue
		}
		msg := note(d.key)
		if strings.ContainsAny(msg, "\r\n") {
			return nil, fmt.Errorf("%s: comment for %s must be one line", path, d.key)
		}
		if !seen[d.key] {
			changed = append(changed, d.key)
			seen[d.key] = true
		}
		for ; next < d.start; next++ {
			out.WriteString(lines[next] + "\n")
		}
		eol := "\n"
		if strings.HasSuffix(lines[d.start], "\r") {
			eol = "\r\n"
		}
		out.WriteString("# " + msg + eol)
		for ; next <= d.end; next++ {
			out.WriteString("# " + lines[next])
			if next < len(lines)-1 {
				out.WriteByte('\n')
			}
		}
	}
	if len(changed) == 0 {
		return nil, nil
	}
	out.WriteString(strings.Join(lines[next:], "\n"))
	fi, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	if err := replaceEnvFile(path, out.String(), fi.Mode().Perm()); err != nil {
		return nil, err
	}
	return changed, nil
}

func replaceEnvFile(path, out string, mode os.FileMode) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	// The temp name must not look like an env file.
	tmp, err := os.CreateTemp(dir, ".envfile-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name()) //nolint:errcheck // rename removes this name on success
	defer tmp.Close()           //nolint:errcheck // ensure cleanup on write failure
	if _, err := tmp.WriteString(out); err != nil {
		return err
	}
	if err := tmp.Chmod(mode); err != nil {
		return err
	}
	if err := tmp.Sync(); err != nil {
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), path)
}
