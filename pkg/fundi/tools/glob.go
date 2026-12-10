package tools

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

const (
	// maxGlobResults is how many matches Glob lists, as in Claude Code's
	// Glob. Beyond it a trailer reports the total and how many were left out.
	maxGlobResults = 100

	// maxGlobCollect bounds how many matches are collected before the
	// modification-time sort. The sort needs every match: ordering only the
	// first N paths ripgrep happened to walk would present an arbitrary prefix
	// as the oldest or newest files. The bound is far above any real result
	// set and is stated in the output when hit.
	maxGlobCollect = 100000

	globDescription = "Find files by glob pattern (doublestar syntax: * ? [...] and ** for " +
		"recursive matching), rooted at path, which defaults to the working directory. " +
		"Same parameters and output format as Claude Code's Glob, plus executor. Results are " +
		"sorted by modification time, oldest first, and capped at 100 matches with a trailer " +
		"giving the total. Paths are relative to the working directory when inside it, " +
		"absolute otherwise. Honours .gitignore; hidden files are included, but .git itself " +
		"is not searched."
)

func init() { DefaultBlueprint.Register(&GlobBlueprint{}) }

// GlobBlueprint is the static metadata for the Glob tool.
type GlobBlueprint struct{}

func (GlobBlueprint) Name() string        { return "Glob" }
func (GlobBlueprint) Description() string { return globDescription }
func (GlobBlueprint) InputSchema() Schema {
	return Schema{
		Type: "object",
		Properties: []SchemaProperty{
			{Name: "pattern", Type: "string", Description: "Glob pattern (doublestar syntax, supports **) to match file paths against. Relative to path — use \"**/*.go\", not an absolute path."},
			{Name: "path", Type: "string", Description: "Base directory to search from (absolute or relative to the working directory). Defaults to the working directory; must not be the filesystem root (\"/\")."},
		},
		Required: []string{"pattern"},
	}
}
func (GlobBlueprint) Execute(context.Context, ToolInput) (ToolResult, error) {
	panic("blueprint: call Materialize first")
}

func (GlobBlueprint) Materialize(opts ToolOpts) (Tool, error) {
	return &globTool{GlobBlueprint: GlobBlueprint{}, cwd: opts.Cwd}, nil
}

type globTool struct {
	GlobBlueprint
	cwd string
}

// Execute finds files matching a glob pattern rooted at the given path.
func (gt *globTool) Execute(ctx context.Context, input ToolInput) (ToolResult, error) {
	var in globInput
	if err := input.Unmarshal(&in); err != nil {
		return ToolResult{}, fmt.Errorf("glob: invalid input: %w", err)
	}
	if in.Pattern == "" {
		return ToolResult{}, fmt.Errorf("glob: pattern is required")
	}
	if err := ctx.Err(); err != nil {
		return ToolResult{}, err
	}

	// resolveToolPath, not filepath.Abs: Abs joins a relative path against
	// the *daemon's* process cwd, but the agent's cwd comes from the spawn
	// request, so the two are routinely different directories. Every other
	// file tool resolves through this helper.
	path := in.Path
	if path == "" {
		path = "."
	}
	base, err := resolveToolPath(path, "", gt.cwd)
	if err != nil {
		return ToolResult{}, fmt.Errorf("glob: %w", err)
	}
	if base == string(filepath.Separator) {
		return ToolResult{}, fmt.Errorf("glob: refusing to scan the filesystem root (%s); pass a narrower path", base)
	}
	baseInfo, err := os.Stat(base)
	if err != nil {
		return ToolResult{}, fmt.Errorf("glob: %w", err)
	}
	if !baseInfo.IsDir() {
		return ToolResult{}, fmt.Errorf("glob: %q is not a directory", base)
	}

	// The pattern is matched against an fs rooted at base, so an absolute
	// pattern matches nothing and would return a cheerful "no files
	// matched". read/write/edit all *require* absolute paths, so the tool
	// surface actively trains the model to pass one here: rebase it onto
	// base when it lands inside, and say so plainly when it doesn't.
	pattern := in.Pattern
	if filepath.IsAbs(pattern) {
		rel, relErr := filepath.Rel(base, filepath.Clean(pattern))
		if relErr != nil {
			return ToolResult{}, fmt.Errorf("glob: pattern %q is absolute and could not be interpreted relative to path %s: %w; pattern is relative to path", in.Pattern, base, relErr)
		}
		if rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
			return ToolResult{}, fmt.Errorf("glob: pattern %q is absolute and falls outside path %s; pattern is relative to path — pass the containing directory as path and a relative pattern such as \"**/*.go\"", in.Pattern, base)
		}
		pattern = rel
	}

	// Collect every match so the mtime sort is meaningful; see maxGlobCollect.
	paths, poolFull, err := DiscoverFiles(ctx, FileQuery{Root: base, Glob: pattern, Limit: maxGlobCollect})
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ToolResult{}, ctxErr
		}
		return ToolResult{}, fmt.Errorf("glob: invalid pattern %q: %w", in.Pattern, err)
	}

	type entry struct {
		path  string
		mtime time.Time
	}
	entries := make([]entry, 0, len(paths))
	for _, p := range paths {
		info, err := os.Stat(p)
		if err != nil {
			slog.Debug("agent/tools: glob: skipping match that could not be stat'd", "path", p, "error", err)
			continue
		}
		entries = append(entries, entry{path: p, mtime: info.ModTime()})
	}
	if len(entries) == 0 {
		return NewTextResult("No files found"), nil
	}
	// Oldest first, as Claude Code's Glob lists them, with the path as
	// tie-break so equal mtimes (a fresh checkout) come out in a stable order.
	sort.Slice(entries, func(i, j int) bool {
		if !entries[i].mtime.Equal(entries[j].mtime) {
			return entries[i].mtime.Before(entries[j].mtime)
		}
		return entries[i].path < entries[j].path
	})

	total := len(entries)
	shown := entries
	if total > maxGlobResults {
		shown = entries[:maxGlobResults]
	}
	lines := make([]string, 0, len(shown)+1)
	for _, e := range shown {
		lines = append(lines, displayPath(gt.cwd, e.path))
	}
	switch {
	case poolFull:
		lines = append(lines, fmt.Sprintf("(Showing %d of at least %d matching files; the search stopped after %d files, so the order covers only those. Narrow the pattern or path to see the rest.)", len(shown), total, maxGlobCollect))
	case total > len(shown):
		lines = append(lines, fmt.Sprintf("(Showing %d of %d matching files; %d more are not listed. Narrow the pattern or path to see the rest.)", len(shown), total, total-len(shown)))
	}
	return NewTextResult(strings.Join(lines, "\n")), nil
}

type globInput struct {
	Pattern string `json:"pattern"`
	Path    string `json:"path"`
}
