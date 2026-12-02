package projectctx

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"time"
)

// LoadFacts gathers project matching inputs on the host that holds cwd.
func LoadFacts(ctx context.Context, cwd string) (Facts, error) {
	if !filepath.IsAbs(cwd) {
		return Facts{}, fmt.Errorf("project facts require an absolute cwd: %q", cwd)
	}
	info, err := os.Stat(cwd)
	if err != nil {
		return Facts{}, err
	}
	if !info.IsDir() {
		return Facts{}, fmt.Errorf("project facts cwd is not a directory: %q", cwd)
	}

	f := Facts{Cwd: cwd}
	if err := loadGitFacts(ctx, &f); err != nil {
		return Facts{}, err
	}
	f.Markers = loadMarkers(ctx, cwd, nil)
	if f.InGit && f.GitToplevel != "" && !sameDir(cwd, f.GitToplevel) {
		f.Markers = loadMarkers(ctx, f.GitToplevel, f.Markers)
	}
	if err := ctx.Err(); err != nil {
		return Facts{}, err
	}
	return f, nil
}

func loadGitFacts(ctx context.Context, f *Facts) error {
	top, stderr, err := factsGit(ctx, f.Cwd, "rev-parse", "--show-toplevel")
	if err != nil {
		switch {
		case gitExitCode(err, 128) && strings.HasPrefix(stderr, "fatal: not a git repository"):
			return nil
		case gitExitCode(err, 128) && stderr == "fatal: this operation must be run in a work tree\n":
			// A bare repository has a common directory but no work tree.
			bare, _, bareErr := factsGit(ctx, f.Cwd, "rev-parse", "--is-bare-repository")
			if bareErr != nil {
				return bareErr
			}
			if bare != "true" {
				return err
			}
		default:
			return err
		}
	}
	f.InGit, f.GitToplevel = true, top
	common, _, err := factsGit(ctx, f.Cwd, "rev-parse", "--path-format=absolute", "--git-common-dir")
	if err != nil {
		return err
	}
	f.MainCheckout = common
	if filepath.Base(common) == ".git" {
		f.MainCheckout = filepath.Dir(common)
	}

	project, _, err := factsGit(ctx, f.Cwd, "config", "--get", "rafiki.project")
	if err != nil && !gitExitCode(err, 1) {
		return err
	}
	f.GitConfigProject = project
	remotes, _, err := factsGit(ctx, f.Cwd, "config", "--null", "--get-regexp", `^remote\..*\.url$`)
	if err != nil && !gitExitCode(err, 1) {
		return err
	}
	for record := range strings.SplitSeq(remotes, "\x00") {
		key, rawURL, ok := strings.Cut(record, "\n")
		if ok {
			name := strings.TrimSuffix(strings.TrimPrefix(key, "remote."), ".url")
			if clean := sanitizeRemoteURL(rawURL); clean != "" {
				f.Remotes = append(f.Remotes, Remote{Name: name, URL: clean})
			}
		}
	}
	slices.SortStableFunc(f.Remotes, func(a, b Remote) int { return strings.Compare(a.Name, b.Name) })
	return nil
}

func factsGit(ctx context.Context, cwd string, args ...string) (out, stderr string, err error) {
	if err := ctx.Err(); err != nil {
		return "", "", err
	}
	gitCtx, stopGit := context.WithCancel(ctx)
	defer stopGit()
	cmd := exec.CommandContext(gitCtx, "git", append([]string{"-C", cwd}, args...)...)
	// A descendant can keep the output pipes open after Git exits or is killed.
	cmd.WaitDelay = 250 * time.Millisecond
	cmd.Env = slices.DeleteFunc(os.Environ(), skipFactsGitEnv)
	cmd.Env = append(cmd.Env, "GIT_TERMINAL_PROMPT=0", "GIT_OPTIONAL_LOCKS=0", "LC_ALL=C")
	stdout, diagnostics := factsGitOutput{stop: stopGit}, factsGitOutput{stop: stopGit}
	cmd.Stdout, cmd.Stderr = &stdout, &diagnostics
	// Keep Run (including Wait) on this worker: overflow requests cancellation
	// during the copy, but we still reap Git and join the pipe readers.
	err = cmd.Run()
	if stdout.overflow || diagnostics.overflow {
		return "", "", ErrFactsGitOutputLimit
	}
	if ctx.Err() != nil {
		err = ctx.Err()
	}
	if err == nil {
		return strings.TrimSuffix(stdout.buffer.String(), "\n"), "", nil
	}
	// Stderr is only for internal exit classification. Git's diagnostics can
	// contain config values; do not put them in the returned error.
	return "", diagnostics.buffer.String(), fmt.Errorf("gather project facts: git %s: %w", strings.Join(args, " "), err)
}

const factsGitStreamLimit = 64 << 10 // per command, per stream

// ErrFactsGitOutputLimit is safe to show without raw Git output.
var ErrFactsGitOutputLimit = errors.New("gather project facts: git output exceeds project facts limit")

type factsGitOutput struct {
	buffer   bytes.Buffer
	stop     context.CancelFunc
	overflow bool
}

func (o *factsGitOutput) Write(p []byte) (int, error) {
	if len(p) > factsGitStreamLimit-o.buffer.Len() {
		o.overflow = true
		o.stop()
		return 0, ErrFactsGitOutputLimit
	}
	return o.buffer.Write(p)
}

// Cwd selects the repository, and ordinary config files supply its settings.
// The launching shell's repository and command-level overrides do neither.
func skipFactsGitEnv(entry string) bool {
	key, _, _ := strings.Cut(entry, "=")
	switch key {
	case "GIT_DIR", "GIT_WORK_TREE", "GIT_COMMON_DIR", "GIT_CEILING_DIRECTORIES",
		"GIT_CONFIG_PARAMETERS", "GIT_CONFIG_COUNT":
		return true
	default:
		return strings.HasPrefix(key, "GIT_CONFIG_KEY_") || strings.HasPrefix(key, "GIT_CONFIG_VALUE_")
	}
}

func gitExitCode(err error, code int) bool {
	var exit *exec.ExitError
	return errors.As(err, &exit) && exit.ExitCode() == code
}

func sanitizeRemoteURL(raw string) string {
	if scheme, rest, ok := strings.Cut(raw, "://"); ok {
		end := strings.IndexAny(rest, "/?#")
		if end < 0 {
			end = len(rest)
		}
		// A raw @ after the authority is ambiguous: a malformed password may
		// have ended the authority early. Do not forward any part of that URL.
		if strings.ContainsRune(rest[end:], '@') {
			return ""
		}
		if at := strings.LastIndexByte(rest[:end], '@'); at >= 0 {
			raw = scheme + "://" + rest[at+1:]
		}
		if u, err := url.Parse(raw); err != nil || u.Host == "" && !strings.EqualFold(scheme, "file") {
			return ""
		}
		// Matching needs the repository path, not URL metadata that may hold
		// tokens. Keep the escaped path verbatim.
		if end := strings.IndexAny(raw, "?#"); end >= 0 {
			return raw[:end]
		}
	} else if strings.ContainsRune(raw, ':') && strings.ContainsAny(raw, "?#") {
		// SCP paths treat these as literal characters, but they can also hide
		// credentials. Omit ambiguous remotes rather than forwarding a secret.
		return ""
	} else if colon, at := strings.IndexByte(raw, ':'), strings.IndexByte(raw, '@'); colon >= 0 && colon < at &&
		!strings.ContainsRune(raw[:colon], '/') {
		// This can be a password before the host in scp-like syntax. A slash
		// before the last @ makes the host boundary ambiguous.
		lastAt := strings.LastIndexByte(raw, '@')
		if strings.ContainsRune(raw[:lastAt], '/') {
			return ""
		}
		return raw[lastAt+1:]
	}
	return raw
}

const markerByteLimit = 64 << 10

type markerReader struct {
	ctx context.Context
	io.Reader
}

func (r markerReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.Reader.Read(p)
}

func readMarkerFile(ctx context.Context, path string) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// Avoid opening devices. Use nonblocking open and check the opened file
	// too, in case a path or its symlink target changed after Stat.
	info, err := os.Stat(path)
	if err != nil || !info.Mode().IsRegular() {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	info, err = f.Stat()
	if err != nil || !info.Mode().IsRegular() {
		return nil, err
	}
	return io.ReadAll(io.LimitReader(markerReader{ctx, f}, markerByteLimit+1))
}

func loadMarkers(ctx context.Context, dir string, markers []Marker) []Marker {
	for _, file := range []string{"CLAUDE.md", "AGENTS.md"} {
		path := filepath.Join(dir, file)
		if ctx.Err() != nil {
			break
		}
		content, err := readMarkerFile(ctx, path)
		if err != nil {
			if ctx.Err() == nil && !errors.Is(err, os.ErrNotExist) {
				slog.Warn("failed to read project marker file", "path", path, "error", err)
			}
			continue
		}
		text := string(content)
		if len(text) > markerByteLimit {
			// Do not interpret a partial line as a different, valid marker.
			text = text[:strings.LastIndexByte(text[:markerByteLimit], '\n')+1]
		}
		for line := range strings.SplitSeq(text, "\n") {
			if slug, ok := strings.CutPrefix(strings.TrimSpace(line), "rafiki-project:"); ok {
				markers = append(markers, Marker{Dir: dir, File: file, Slug: strings.TrimSpace(slug)})
				break
			}
		}
	}
	return markers
}
