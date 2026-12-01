package projectctx

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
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
	f.Markers = loadMarkers(cwd, nil)
	if f.InGit && f.GitToplevel != "" && !sameDir(cwd, f.GitToplevel) {
		f.Markers = loadMarkers(f.GitToplevel, f.Markers)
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
			f.Remotes = append(f.Remotes, Remote{Name: name, URL: redactRemoteUserinfo(rawURL)})
		}
	}
	slices.SortStableFunc(f.Remotes, func(a, b Remote) int { return strings.Compare(a.Name, b.Name) })
	return nil
}

func factsGit(ctx context.Context, cwd string, args ...string) (out, stderr string, err error) {
	cmd := exec.CommandContext(ctx, "git", append([]string{"-C", cwd}, args...)...)
	cmd.Env = append(os.Environ(), "GIT_TERMINAL_PROMPT=0", "GIT_OPTIONAL_LOCKS=0", "LC_ALL=C")
	data, err := cmd.Output()
	if err == nil {
		return strings.TrimSuffix(string(data), "\n"), "", nil
	}
	if ctx.Err() != nil {
		err = ctx.Err()
	}
	var exit *exec.ExitError
	if errors.As(err, &exit) {
		stderr = string(exit.Stderr)
	}
	// Git's diagnostics can contain config values; do not surface stderr.
	return "", stderr, fmt.Errorf("gather project facts: git %s: %w", strings.Join(args, " "), err)
}

func gitExitCode(err error, code int) bool {
	var exit *exec.ExitError
	return errors.As(err, &exit) && exit.ExitCode() == code
}

func redactRemoteUserinfo(raw string) string {
	if scheme, rest, ok := strings.Cut(raw, "://"); ok {
		end := strings.IndexAny(rest, "/?#")
		if end < 0 {
			end = len(rest)
		}
		if at := strings.LastIndexByte(rest[:end], '@'); at >= 0 {
			return scheme + "://" + rest[at+1:]
		}
	} else if at := strings.IndexByte(raw, '@'); at >= 0 &&
		!strings.ContainsRune(raw[:at], '/') && strings.ContainsRune(raw[:at], ':') {
		return raw[at+1:]
	}
	return raw
}

func loadMarkers(dir string, markers []Marker) []Marker {
	for _, file := range []string{"CLAUDE.md", "AGENTS.md"} {
		path := filepath.Join(dir, file)
		content, err := os.ReadFile(path)
		if err != nil {
			if !errors.Is(err, os.ErrNotExist) {
				slog.Warn("failed to read project marker file", "path", path, "error", err)
			}
			continue
		}
		for line := range strings.SplitSeq(string(content), "\n") {
			if slug, ok := strings.CutPrefix(strings.TrimSpace(line), "rafiki-project:"); ok {
				markers = append(markers, Marker{Dir: dir, File: file, Slug: strings.TrimSpace(slug)})
				break
			}
		}
	}
	return markers
}
