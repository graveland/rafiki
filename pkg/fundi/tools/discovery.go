package tools

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"

	"github.com/bmatcuk/doublestar/v4"
)

// rgPath resolves ripgrep once. ripgrep is a required runtime dependency
// (see BuildRuntime, which fails at startup when it is missing); the
// empty string here means "not installed" and is only reachable in tests.
var rgPath = sync.OnceValue(func() string {
	p, err := exec.LookPath("rg")
	if err != nil {
		return ""
	}
	return p
})

// errRipgrepMissing is what every search and listing answers when rg is not
// installed. The binary is named so the model and the operator know what to
// install; there is no fallback walker, so the Grep type filter and every
// other parameter fail the same way.
var errRipgrepMissing = errors.New("ripgrep (rg) not found on PATH")

// RipgrepAvailable reports whether ripgrep is installed. BuildRuntime
// calls this once at startup so a missing dependency fails loudly there
// rather than once per tool call.
func RipgrepAvailable() bool { return rgPath() != "" }

// FileQuery locates files by path pattern, scoped to Root.
type FileQuery struct {
	Root string
	Glob string
	// Exclude drops matching paths. It is applied here rather than by the
	// caller because Limit counts *kept* files: a caller that filters the
	// returned slice can only ever remove entries, never reach the ones
	// that the limit already excluded. ls hit exactly that — in a
	// directory of 1100 logs plus one .go file, all 1001 discovered paths
	// were logs, so `ignore: ["*.log"]` yielded an empty listing instead
	// of the one file the user was looking for.
	Exclude []string
	Limit   int
}

// ContentQuery searches file contents under Root.
type ContentQuery struct {
	Root    string
	Pattern string
	Glob    string
	Limit   int

	CaseInsensitive bool
	// Multiline lets a pattern span lines and `.` match a newline.
	Multiline bool
	// Type is a ripgrep file type name ("go", "py"); empty means every type.
	Type string
	// Before and After are the context lines kept around each match.
	Before, After int
	// OnlyMatching reports each matched part of a line as its own entry, as
	// rg -o does, instead of the whole line.
	OnlyMatching bool
}

// Match is one content-search hit, or one context line around a hit.
type Match struct {
	Path string
	Line int
	Text string
	// Context marks a line that surrounds a match without matching itself.
	Context bool
}

// searchArgs builds the ripgrep flags shared by the content, file-list and
// count searches. sorted adds --sort path, which makes the output order
// reproducible, which offset paging depends on: without it ripgrep's parallel
// walk interleaves files differently on every call. It costs the parallelism,
// so the file-list search, whose result is re-ordered by modification time
// anyway, leaves it off.
func searchArgs(q ContentQuery, sorted bool, mode ...string) []string {
	args := append([]string{}, baseArgs...)
	args = append(args, mode...)
	if sorted {
		args = append(args, "--sort", "path")
	}
	if q.CaseInsensitive {
		args = append(args, "-i")
	}
	if q.Multiline {
		args = append(args, "-U", "--multiline-dotall")
	}
	if q.Type != "" {
		args = append(args, "--type", q.Type)
	}
	// -e and -- are load-bearing: without them a pattern that starts with
	// a dash ("--force", "-race", "-v") is parsed by rg as a flag and the
	// search dies with "unrecognized flag" instead of matching.
	return append(args, "-e", q.Pattern, "--", q.Root)
}

// globSet is a parsed Grep glob filter: a whitespace- or comma-separated list
// of globs in which a "!" prefix excludes. A path is admitted when it matches
// at least one include glob (or there are none) and no exclude glob.
type globSet struct {
	include, exclude []string
}

// parseGlobSet splits spec the way Claude Code's Grep does: on whitespace, and
// on commas that are not inside a {} alternation. A pattern doublestar rejects
// is an error, not a silently empty result.
func parseGlobSet(spec string) (globSet, error) {
	var gs globSet
	for _, field := range strings.Fields(spec) {
		for _, piece := range splitOutsideBraces(field) {
			neg := strings.HasPrefix(piece, "!")
			pat := strings.TrimPrefix(piece, "!")
			if pat == "" {
				continue
			}
			if !doublestar.ValidatePattern(pat) {
				return globSet{}, fmt.Errorf("invalid glob %q", pat)
			}
			if neg {
				gs.exclude = append(gs.exclude, pat)
			} else {
				gs.include = append(gs.include, pat)
			}
		}
	}
	return gs, nil
}

// splitOutsideBraces splits s on commas at brace depth zero, so "*.{go,txt}"
// stays whole while "*.go,*.txt" becomes two globs.
func splitOutsideBraces(s string) []string {
	var out []string
	depth, start := 0, 0
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '{':
			depth++
		case '}':
			if depth > 0 {
				depth--
			}
		case ',':
			if depth == 0 {
				out = append(out, s[start:i])
				start = i + 1
			}
		}
	}
	return append(out, s[start:])
}

// admits applies the set to one result path. ripgrep's --glob is not used
// because it overrides .gitignore (documented ripgrep behaviour), so filtering
// happens here. rootIsFile: when Root is a single file, filepath.Rel returns
// "." and no glob can match it, so every hit was discarded and the search
// answered "no matches" for a file that plainly contained the pattern. Naming
// one file is already narrower than any glob.
func (gs globSet) admits(root string, rootIsFile bool, path string) bool {
	if rootIsFile || (len(gs.include) == 0 && len(gs.exclude) == 0) {
		return true
	}
	rel, err := filepath.Rel(root, path)
	if err != nil {
		return false
	}
	for _, pat := range gs.exclude {
		if ok, err := globMatch(pat, rel); err == nil && ok {
			return false
		}
	}
	if len(gs.include) == 0 {
		return true
	}
	for _, pat := range gs.include {
		if ok, err := globMatch(pat, rel); err == nil && ok {
			return true
		}
	}
	return false
}

func rootIsFile(root string) bool {
	info, err := os.Stat(root)
	return err == nil && !info.IsDir()
}

// rgError turns a ripgrep failure into a useful message. rg exits 1 when
// it simply found nothing, which is not an error.
func rgError(err error, stderr string) error {
	if ee, ok := err.(*exec.ExitError); ok && ee.ExitCode() == 1 {
		return nil
	}
	if stderr != "" {
		return fmt.Errorf("ripgrep: %s", strings.TrimSpace(stderr))
	}
	return fmt.Errorf("ripgrep: %w", err)
}

// baseArgs are shared by every invocation. --no-require-git makes rg
// honour .gitignore even when Root is not itself inside a git working
// tree (e.g. a plain checkout with the .git directory stripped, or a
// test fixture) — by default ripgrep only applies gitignore rules when
// it detects a .git directory, which is not the property this package
// exists to provide.
//
// --hidden is required, not optional: without it rg skips every dotfile,
// so .env.example, .github/, and .gitignore itself are invisible to
// glob/grep/ls. A tool that silently cannot see a file the user can see
// answers "no matches" for things that exist, which is worse than being
// slow. --hidden alone would then walk .git/objects, so it is paired
// with a *negative* glob.
//
// The "--glob overrides gitignore" hazard (ripgrep docs: "This always
// overrides any other ignore logic") applies to *inclusion* globs, which
// can re-admit an ignored path. A negation glob can only ever subtract,
// so `!.git/` is safe here — verified: with a .gitignore of "ignored/",
// `--hidden -g '!.git/'` still excludes ignored/. Positive glob filtering
// is nonetheless applied in Go (see globMatch), never via --glob.
//
// Never add -L: following symlinks lets rg escape Root into module
// caches or the nix store, chase cycles, and pin every core. Never add
// --no-ignore: it defeats the entire purpose of this helper.
var baseArgs = []string{"--no-require-git", "--hidden", "--glob", "!.git/"}

// globMatch reports whether path (relative to root) matches pattern.
// A pattern without a path separator (e.g. "*.go") matches the basename
// at any depth, mirroring ripgrep's -g behaviour.
func globMatch(pattern, rel string) (bool, error) {
	ok, err := doublestar.Match(pattern, rel)
	if err != nil {
		return false, err
	}
	if !ok && !strings.ContainsRune(pattern, '/') {
		return doublestar.Match(pattern, filepath.Base(rel))
	}
	return ok, nil
}

// excludedByAny reports whether rel matches any of the patterns, using the
// same semantics as an include glob (a pattern without a separator matches
// the basename at any depth). A malformed pattern is treated as
// non-matching rather than failing the whole listing.
func excludedByAny(patterns []string, rel string) bool {
	for _, pattern := range patterns {
		if ok, err := globMatch(pattern, rel); err == nil && ok {
			return true
		}
	}
	return false
}

// DiscoverFiles lists files under q.Root, honouring .gitignore. It never
// follows symlinks: -L lets rg escape the root into module caches or the
// nix store, chase cycles, and pin every core. Glob filtering is applied
// in Go rather than via ripgrep's --glob, because --glob overrides
// .gitignore (documented ripgrep behaviour).
func DiscoverFiles(ctx context.Context, q FileQuery) ([]string, bool, error) {
	if rgPath() == "" {
		return nil, false, errRipgrepMissing
	}
	args := append([]string{}, baseArgs...)
	args = append(args, "--files", "--null")
	// --glob is deliberately not used: it overrides .gitignore.
	args = append(args, "--", q.Root)

	cmd := exec.CommandContext(ctx, rgPath(), args...)
	var stderr strings.Builder
	cmd.Stderr = &stderr
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, false, err
	}
	if err := cmd.Start(); err != nil {
		return nil, false, err
	}

	// Stream and stop at Limit rather than buffering the whole tree and
	// slicing (design §0.1 forbids the latter): cmd.Output() on a 400k-file
	// monorepo materialises every path and a 400k-element slice to return
	// the 101 that glob asked for, and blocks until the full walk finishes.
	var paths []string
	truncated := false
	scanner := bufio.NewScanner(stdout)
	scanner.Buffer(make([]byte, 64*1024), maxPathScanBytes)
	scanner.Split(scanNullTerminated)
	for scanner.Scan() {
		p := scanner.Text()
		if p == "" {
			continue
		}
		if q.Glob != "" || len(q.Exclude) > 0 {
			rel, relErr := filepath.Rel(q.Root, p)
			if relErr != nil {
				continue
			}
			if q.Glob != "" {
				ok, mErr := globMatch(q.Glob, rel)
				if mErr != nil || !ok {
					continue
				}
			}
			if excludedByAny(q.Exclude, rel) {
				continue
			}
		}
		if q.Limit > 0 && len(paths) == q.Limit {
			truncated = true
			break
		}
		paths = append(paths, p)
	}
	scanErr := scanner.Err()

	// See SearchContent for why the early-close errors are swallowed when
	// we are the reason the stream stopped.
	closeErr := stdout.Close()
	waitErr := cmd.Wait()
	if truncated {
		return paths, truncated, nil
	}
	if scanErr != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, false, ctxErr
		}
		return nil, false, fmt.Errorf("ripgrep: reading file list: %w", scanErr)
	}
	if closeErr != nil {
		return nil, false, fmt.Errorf("ripgrep: closing stdout: %w", closeErr)
	}
	if waitErr != nil {
		if rerr := rgError(waitErr, stderr.String()); rerr != nil {
			return nil, false, rerr
		}
	}
	return paths, truncated, nil
}

// maxPathScanBytes bounds a single NUL-delimited path. PATH_MAX is 4096 on
// Linux and 1024 on Darwin; 64 KiB is slack enough that hitting it means
// the stream is corrupt, not that someone has a deep directory.
const maxPathScanBytes = 64 * 1024

// scanNullTerminated is a bufio.SplitFunc for rg --null output.
func scanNullTerminated(data []byte, atEOF bool) (advance int, token []byte, err error) {
	if atEOF && len(data) == 0 {
		return 0, nil, nil
	}
	if i := bytes.IndexByte(data, 0); i >= 0 {
		return i + 1, data[:i], nil
	}
	if atEOF {
		return len(data), data, nil
	}
	return 0, nil, nil
}

// clampMatchText bounds one search hit's line text. rg embeds the entire
// matched line in the event, so an unclamped match against a minified
// bundle drops megabytes into the model's context for one grep call.
func clampMatchText(s string) string { return truncateLine(s, maxLineChars) }

// rgText is ripgrep's "arbitrary data" JSON encoding: valid UTF-8 is sent
// as {"text": "..."}, anything else as {"bytes": "<base64>"}. Decoding
// only Text silently yields "" for a Latin-1 source file or a path with a
// stray byte — an empty match that still consumes a slot against Limit.
type rgText struct {
	Text  string `json:"text"`
	Bytes []byte `json:"bytes"`
}

// String prefers the UTF-8 form and falls back to the raw bytes.
func (t rgText) String() string {
	if t.Text != "" {
		return t.Text
	}
	return string(t.Bytes)
}

// rgEvent is the subset of ripgrep's --json event stream we consume.
type rgEvent struct {
	Type string `json:"type"`
	Data struct {
		Path       rgText `json:"path"`
		Lines      rgText `json:"lines"`
		LineNumber int    `json:"line_number"`
		Submatches []struct {
			Match rgText `json:"match"`
			// Start is the byte offset of the submatch within Lines.
			Start int `json:"start"`
		} `json:"submatches"`
	} `json:"data"`
}

// SearchContent runs a content search under q.Root, honouring .gitignore.
// It uses --json because plain output is ambiguous on paths containing a
// colon. Glob filtering is applied in Go rather than via ripgrep's --glob,
// because --glob overrides .gitignore (documented ripgrep behaviour).
func SearchContent(ctx context.Context, q ContentQuery) ([]Match, bool, error) {
	if rgPath() == "" {
		return nil, false, errRipgrepMissing
	}
	gs, err := parseGlobSet(q.Glob)
	if err != nil {
		return nil, false, err
	}
	args := searchArgs(q, true, "--json", "-H", "-n")
	if q.Before > 0 {
		args = append([]string{"-B", strconv.Itoa(q.Before)}, args...)
	}
	if q.After > 0 {
		args = append([]string{"-A", strconv.Itoa(q.After)}, args...)
	}

	cmd := exec.CommandContext(ctx, rgPath(), args...)
	var stderr strings.Builder
	cmd.Stderr = &stderr
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, false, err
	}
	if err := cmd.Start(); err != nil {
		return nil, false, err
	}

	isFile := rootIsFile(q.Root)

	var matches []Match
	truncated := false
	// A json.Decoder, not a bufio.Scanner: rg embeds the whole matched line
	// in each match event, so a single >10MB line (a minified bundle, a
	// one-line JSON fixture) overflows Scanner's token limit. Scanner then
	// stops with ErrTooLong, and because Err() is cheap to forget, the loop
	// used to exit as if the stream had ended cleanly, returning zero
	// matches, truncated=false, and a nil error for the entire search.
	// Decoder has no per-token cap, so the cliff is gone; the per-match
	// text clamp below keeps a huge line out of the model's context.
	dec := json.NewDecoder(stdout)
	var decErr error
	for {
		var ev rgEvent
		if err := dec.Decode(&ev); err != nil {
			if !errors.Is(err, io.EOF) {
				decErr = err
			}
			break
		}
		if ev.Type != "match" && ev.Type != "context" {
			continue
		}
		path := ev.Data.Path.String()
		if !gs.admits(q.Root, isFile, path) {
			continue
		}
		// --json ignores -o, so only-matching is rebuilt from the match
		// event's submatches: one entry per matched part, as rg -o prints. A
		// multiline match event carries several lines, so each submatch's own
		// line is the event's first line plus the newlines before its start.
		type piece struct {
			text string
			line int
		}
		lines := ev.Data.Lines.String()
		pieces := []piece{{strings.TrimRight(lines, "\n"), ev.Data.LineNumber}}
		if q.OnlyMatching && ev.Type == "match" {
			pieces = pieces[:0]
			for _, sm := range ev.Data.Submatches {
				t := sm.Match.String()
				if t == "" {
					continue
				}
				line := ev.Data.LineNumber
				if sm.Start > 0 && sm.Start <= len(lines) {
					line += strings.Count(lines[:sm.Start], "\n")
				}
				pieces = append(pieces, piece{t, line})
			}
		}
		for _, pc := range pieces {
			if q.Limit > 0 && len(matches) == q.Limit {
				truncated = true
				break
			}
			matches = append(matches, Match{
				Path:    path,
				Line:    pc.line,
				Text:    clampMatchText(pc.text),
				Context: ev.Type == "context",
			})
		}
		if truncated {
			break
		}
	}
	// Stop rg as soon as the limit is hit rather than draining the stream.
	// Closing our end of the pipe makes the next write in the still-running
	// rg process fail (EPIPE); ripgrep exits on that rather than hanging,
	// and the exit/wait error it produces is expected here, so it is
	// swallowed below whenever we are the reason the stream stopped early.
	closeErr := stdout.Close()
	waitErr := cmd.Wait()
	if truncated {
		return matches, truncated, nil
	}
	// A decode failure means the event stream was cut short, so `matches`
	// is a silent partial. Report it rather than passing off a truncated
	// search as a complete one.
	if decErr != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, false, ctxErr
		}
		return nil, false, fmt.Errorf("ripgrep: decoding --json stream: %w", decErr)
	}
	if closeErr != nil {
		return nil, false, fmt.Errorf("ripgrep: closing stdout: %w", closeErr)
	}
	if waitErr != nil {
		if rerr := rgError(waitErr, stderr.String()); rerr != nil {
			return nil, false, rerr
		}
	}
	return matches, truncated, nil
}

// FileMatch is one file with its number of matching lines. Count is zero for
// a file-list search, which does not count.
type FileMatch struct {
	Path  string
	Count int
}

// SearchFiles lists the files under q.Root that contain a match. With counts
// it also reports each file's matching-line count (ripgrep --count, in path
// order); without, it is ripgrep -l, unsorted, which is what the
// modification-time ordering wants. Limit caps the files returned as a safety
// bound; truncated reports that more existed. Every record is NUL-terminated
// so a path containing a newline round-trips.
func SearchFiles(ctx context.Context, q ContentQuery, counts bool) ([]FileMatch, bool, error) {
	if rgPath() == "" {
		return nil, false, errRipgrepMissing
	}
	gs, err := parseGlobSet(q.Glob)
	if err != nil {
		return nil, false, err
	}
	var args []string
	if counts {
		args = searchArgs(q, true, "--count", "--with-filename", "--null")
	} else {
		args = searchArgs(q, false, "-l", "--null")
	}
	cmd := exec.CommandContext(ctx, rgPath(), args...)
	var stderr strings.Builder
	cmd.Stderr = &stderr
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, false, err
	}
	if err := cmd.Start(); err != nil {
		return nil, false, err
	}

	isFile := rootIsFile(q.Root)
	var files []FileMatch
	truncated := false
	var scanErr error
	r := bufio.NewReaderSize(stdout, 64*1024)
	for {
		// -l --null prints "path\0"; --count --null prints "path\0count\n".
		rec, rerr := r.ReadBytes(0)
		if rerr != nil {
			if !errors.Is(rerr, io.EOF) {
				scanErr = rerr
			}
			break
		}
		if len(rec) > maxPathScanBytes {
			scanErr = errors.New("path longer than the scan limit")
			break
		}
		path := string(rec[:len(rec)-1])
		n := 0
		if counts {
			num, rerr := r.ReadBytes('\n')
			if rerr != nil && !errors.Is(rerr, io.EOF) {
				scanErr = rerr
				break
			}
			var convErr error
			n, convErr = strconv.Atoi(strings.TrimSpace(string(num)))
			if convErr != nil {
				continue
			}
		}
		if path == "" || !gs.admits(q.Root, isFile, path) {
			continue
		}
		if q.Limit > 0 && len(files) == q.Limit {
			truncated = true
			break
		}
		files = append(files, FileMatch{Path: path, Count: n})
	}

	closeErr := stdout.Close()
	waitErr := cmd.Wait()
	if truncated {
		return files, truncated, nil
	}
	if scanErr != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, false, ctxErr
		}
		return nil, false, fmt.Errorf("ripgrep: reading file records: %w", scanErr)
	}
	if closeErr != nil {
		return nil, false, fmt.Errorf("ripgrep: closing stdout: %w", closeErr)
	}
	if waitErr != nil {
		if rerr := rgError(waitErr, stderr.String()); rerr != nil {
			return nil, false, rerr
		}
	}
	return files, truncated, nil
}
