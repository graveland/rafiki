package tools

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

const (
	// defaultGrepHeadLimit caps the entries Grep returns when head_limit is
	// absent, matching Claude Code's built-in Grep. An explicit head_limit of
	// 0 asks for everything, bounded by maxGrepEntries.
	defaultGrepHeadLimit = 250

	// maxGrepEntries bounds how much content one call reads from ripgrep when
	// head_limit is 0, so "unlimited" cannot stream a whole monorepo into the
	// daemon's memory. A paged call (head_limit above 0) reads exactly
	// offset+head_limit+1 entries and is not bounded by it. Hitting the bound
	// is stated in the output.
	maxGrepEntries = 20000

	// maxGrepFiles is a safety bound on the files one files_with_matches or
	// count call collects. Ordering needs every match, so the bound is far
	// above any real result set; hitting it is stated in the output.
	maxGrepFiles = 100000

	grepOutputContent = "content"
	grepOutputFiles   = "files_with_matches"
	grepOutputCount   = "count"

	grepDescription = "Search file contents for a regular expression (ripgrep syntax) under " +
		"path, which may be a directory or a single file and defaults to the working " +
		"directory. Same parameters and output format as Claude Code's Grep, plus " +
		"executor. Honours .gitignore, so ignored files are not searched; hidden files " +
		"are included, but .git itself is not. Paths are relative to the working " +
		"directory when inside it, absolute otherwise. output_mode " +
		"\"files_with_matches\" (default) lists files newest first under a \"Found N " +
		"files\" header, \"content\" prints path:line:text (context lines use " +
		"path-line-text, groups are separated by --; a single-file path prints " +
		"line:text), \"count\" prints path:count and a total. glob takes a " +
		"whitespace- or comma-separated list of globs, \"!\" excludes. head_limit " +
		"(default 250, 0 for all) and offset page the output; a trailer or header " +
		"names the limit and offset to continue from. type is a ripgrep file type " +
		"such as go or py."
)

func init() { DefaultBlueprint.Register(&GrepBlueprint{}) }

// GrepBlueprint is the static metadata for the Grep tool.
type GrepBlueprint struct{}

func (GrepBlueprint) Name() string        { return "Grep" }
func (GrepBlueprint) Description() string { return grepDescription }
func (GrepBlueprint) InputSchema() Schema {
	return Schema{
		Type: "object",
		Properties: []SchemaProperty{
			{Name: "pattern", Type: "string", Description: "Regular expression to search for."},
			{Name: "path", Type: "string", Description: "File or directory to search (absolute or relative to the working directory). Defaults to the working directory; must not be the filesystem root (\"/\")."},
			{Name: "glob", Type: "string", Description: "Glob filter on the files searched, matched against each file's path relative to path. A pattern with no / (e.g. \"*.go\") matches the file name at any depth. Accepts a whitespace- or comma-separated list (\"*.go *.txt\", \"*.{ts,tsx}\"); a ! prefix excludes (\"!*_test.go\")."},
			{Name: "type", Type: "string", Description: "ripgrep file type to search (e.g. \"go\", \"py\", \"js\"). Needs rg on the executor's PATH."},
			{Name: "output_mode", Type: "string", Enum: []string{grepOutputContent, grepOutputFiles, grepOutputCount}, Description: "\"content\" shows matching lines, \"files_with_matches\" shows file paths (default), \"count\" shows match counts per file."},
			{Name: "-A", Type: "integer", Description: "Lines to show after each match. Content mode only."},
			{Name: "-B", Type: "integer", Description: "Lines to show before each match. Content mode only."},
			{Name: "-C", Type: "integer", Description: "Lines to show before and after each match. Content mode only."},
			{Name: "context", Type: "integer", Description: "Alias of -C."},
			{Name: "-i", Type: "boolean", Description: "Case-insensitive search."},
			{Name: "-n", Type: "boolean", Description: "Show line numbers. Content mode only; defaults to true."},
			{Name: "-o", Type: "boolean", Description: "Print only the matched (non-empty) parts of each matching line, one match per output line. Content mode only, ignored otherwise; defaults to false."},
			{Name: "multiline", Type: "boolean", Description: "Let the pattern span lines and . match newlines. Defaults to false."},
			{Name: "head_limit", Type: "integer", Description: "Return at most this many output entries (lines in content mode, files in the other modes). Defaults to 250; 0 means no limit."},
			{Name: "offset", Type: "integer", Description: "Skip this many output entries before applying head_limit. Defaults to 0."},
		},
		Required: []string{"pattern"},
	}
}
func (GrepBlueprint) Execute(context.Context, ToolInput) (ToolResult, error) {
	panic("blueprint: call Materialize first")
}

func (GrepBlueprint) Materialize(opts ToolOpts) (Tool, error) {
	return &grepTool{GrepBlueprint: GrepBlueprint{}, cwd: opts.Cwd}, nil
}

type grepTool struct {
	GrepBlueprint
	cwd string
}

type grepInput struct {
	Pattern     string `json:"pattern"`
	Path        string `json:"path"`
	Glob        string `json:"glob"`
	Type        string `json:"type"`
	OutputMode  string `json:"output_mode"`
	After       *int   `json:"-A"`
	Before      *int   `json:"-B"`
	ContextC    *int   `json:"-C"`
	Context     *int   `json:"context"`
	Insensitive bool   `json:"-i"`
	LineNums    *bool  `json:"-n"`
	OnlyMatch   bool   `json:"-o"`
	Multiline   bool   `json:"multiline"`
	HeadLimit   *int   `json:"head_limit"`
	Offset      int    `json:"offset"`
}

// Execute searches file contents for a regular expression.
func (gt *grepTool) Execute(ctx context.Context, input ToolInput) (ToolResult, error) {
	var in grepInput
	if err := input.Unmarshal(&in); err != nil {
		return ToolResult{}, fmt.Errorf("grep: invalid input: %w", err)
	}
	if in.Pattern == "" {
		return ToolResult{}, fmt.Errorf("grep: pattern is required")
	}
	mode := in.OutputMode
	if mode == "" {
		mode = grepOutputFiles
	}
	switch mode {
	case grepOutputContent, grepOutputFiles, grepOutputCount:
	default:
		return ToolResult{}, fmt.Errorf("grep: output_mode %q is not one of content, files_with_matches, count", in.OutputMode)
	}
	if in.Offset < 0 {
		return ToolResult{}, fmt.Errorf("grep: offset must not be negative")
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
		return ToolResult{}, fmt.Errorf("grep: %w", err)
	}
	if base == string(filepath.Separator) {
		return ToolResult{}, fmt.Errorf("grep: refusing to search the filesystem root (%s); pass a narrower path", base)
	}
	if _, err := os.Stat(base); err != nil {
		return ToolResult{}, fmt.Errorf("grep: %w", err)
	}

	limit := defaultGrepHeadLimit
	if in.HeadLimit != nil {
		limit = *in.HeadLimit
	}
	if limit < 0 {
		return ToolResult{}, fmt.Errorf("grep: head_limit must not be negative")
	}

	q := ContentQuery{
		Root:            base,
		Pattern:         in.Pattern,
		Glob:            in.Glob,
		Type:            in.Type,
		CaseInsensitive: in.Insensitive,
		Multiline:       in.Multiline,
	}
	view := grepView{cwd: gt.cwd, offset: in.Offset, limit: limit}

	switch mode {
	case grepOutputContent:
		// -o is meaningful only here; elsewhere it is ignored, as in Claude
		// Code's Grep.
		q.OnlyMatching = in.OnlyMatch
		// -C and context are the same flag; -A and -B override it per side.
		around := firstInt(in.ContextC, in.Context)
		q.After, q.Before = around, around
		if in.After != nil {
			q.After = max(*in.After, 0)
		}
		if in.Before != nil {
			q.Before = max(*in.Before, 0)
		}
		// Enough entries to skip offset, fill the page and see one more, so
		// the page is known not to be the end. Only an unlimited page needs a
		// bound of its own.
		q.Limit = maxGrepEntries
		if limit > 0 {
			q.Limit = in.Offset + limit + 1
		}
		matches, more, err := SearchContent(ctx, q)
		if err != nil {
			return ToolResult{}, fmt.Errorf("grep: %w", err)
		}
		entries := contentEntries(matches, view.display, rootIsFile(base), in.LineNums == nil || *in.LineNums, q.After > 0 || q.Before > 0)
		return NewTextResult(view.renderContent(entries, limit == 0 && more)), nil

	case grepOutputFiles:
		q.Limit = maxGrepFiles
		files, capped, err := SearchFiles(ctx, q, false)
		if err != nil {
			return ToolResult{}, fmt.Errorf("grep: %w", err)
		}
		sortNewestFirst(files)
		return NewTextResult(view.renderFiles(files, capped)), nil

	default:
		q.Limit = maxGrepFiles
		files, capped, err := SearchFiles(ctx, q, true)
		if err != nil {
			return ToolResult{}, fmt.Errorf("grep: %w", err)
		}
		return NewTextResult(view.renderCounts(files, capped)), nil
	}
}

// grepView renders one call's results in Claude Code's Grep format: the
// header, summary and trailer strings are the built-in's own, so a model that
// learned them there reads them the same here.
type grepView struct {
	cwd           string
	offset, limit int
}

// display renders a result path relative to the working directory when it
// lies inside it, absolute otherwise.
func (v grepView) display(p string) string { return displayPath(v.cwd, p) }

// page applies offset and head_limit to n entries and reports the half-open
// window to show and whether head_limit cut the page short.
func (v grepView) page(n int) (lo, hi int, limited bool) {
	lo = min(v.offset, n)
	hi = n
	if v.limit > 0 && hi-lo > v.limit {
		hi = lo + v.limit
		limited = true
	}
	return lo, hi, limited
}

// pagination is the "limit: L, offset: O" fragment. Claude Code names the
// limit only when it cut the output short, and the offset only when it is
// above zero; an empty result means the page was the whole result.
func (v grepView) pagination(limited bool) string {
	var parts []string
	if limited {
		parts = append(parts, fmt.Sprintf("limit: %d", v.limit))
	}
	if v.offset > 0 {
		parts = append(parts, fmt.Sprintf("offset: %d", v.offset))
	}
	return strings.Join(parts, ", ")
}

func (v grepView) renderContent(entries []string, capped bool) string {
	lo, hi, limited := v.page(len(entries))
	if lo >= hi {
		return "No matches found"
	}
	out := strings.Join(entries[lo:hi], "\n")
	if p := v.pagination(limited); p != "" {
		out += "\n\n[Showing results with pagination = " + p + "]"
	}
	if capped {
		out += fmt.Sprintf("\n[Output stopped at %d entries; narrow the search or set head_limit to page]", maxGrepEntries)
	}
	return out
}

func (v grepView) renderFiles(files []FileMatch, capped bool) string {
	lo, hi, limited := v.page(len(files))
	if lo >= hi {
		return "No files found"
	}
	header := fmt.Sprintf("Found %d %s", hi-lo, plural(hi-lo, "file", "files"))
	if p := v.pagination(limited); p != "" {
		header += " " + p
	}
	lines := make([]string, 0, hi-lo+2)
	lines = append(lines, header)
	for _, f := range files[lo:hi] {
		lines = append(lines, v.display(f.Path))
	}
	if capped {
		lines = append(lines, fmt.Sprintf("[Collected %d files and stopped; the newest-first order covers only those. Narrow the search.]", maxGrepFiles))
	}
	return strings.Join(lines, "\n")
}

func (v grepView) renderCounts(files []FileMatch, capped bool) string {
	total := 0
	for _, f := range files {
		total += f.Count
	}
	summary := fmt.Sprintf("Found %d total %s across %d %s.", total, plural(total, "occurrence", "occurrences"), len(files), plural(len(files), "file", "files"))
	lo, hi, limited := v.page(len(files))
	if len(files) == 0 {
		return "No matches found\n\n" + summary
	}
	if p := v.pagination(limited); p != "" {
		summary += " with pagination = " + p
	}
	lines := make([]string, 0, hi-lo)
	for _, f := range files[lo:hi] {
		lines = append(lines, fmt.Sprintf("%s:%d", v.display(f.Path), f.Count))
	}
	out := strings.Join(lines, "\n") + "\n\n" + summary
	if capped {
		out += fmt.Sprintf("\n[Collected %d files and stopped; the totals cover only those. Narrow the search.]", maxGrepFiles)
	}
	return out
}

func plural(n int, one, many string) string {
	if n == 1 {
		return one
	}
	return many
}

// displayPath renders p relative to cwd when it lies inside it, as Claude
// Code's built-ins do, and unchanged otherwise. Read and the other file tools
// resolve a relative path against the same cwd.
func displayPath(cwd, p string) string {
	if cwd == "" {
		return p
	}
	rel, err := filepath.Rel(cwd, p)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return p
	}
	return rel
}

func firstInt(vals ...*int) int {
	for _, v := range vals {
		if v != nil {
			return max(*v, 0)
		}
	}
	return 0
}

// contentEntries renders matches as ripgrep does: "path:line:text" for a
// match, "path-line-text" for a context line, and "--" between groups that
// are not adjacent when context is on. A single-file search drops the path, as
// Claude Code's Grep does. A multiline match spans several lines; each is
// numbered from the match's first line.
func contentEntries(matches []Match, display func(string) string, singleFile, lineNums, withContext bool) []string {
	var out []string
	var prevPath string
	prevEnd := 0
	for _, m := range matches {
		lines := strings.Split(m.Text, "\n")
		if withContext && prevPath != "" && (m.Path != prevPath || m.Line > prevEnd+1) {
			out = append(out, "--")
		}
		sep := ":"
		if m.Context {
			sep = "-"
		}
		prefix := ""
		if !singleFile {
			prefix = display(m.Path) + sep
		}
		for i, text := range lines {
			if lineNums {
				out = append(out, fmt.Sprintf("%s%d%s%s", prefix, m.Line+i, sep, text))
			} else {
				out = append(out, prefix+text)
			}
		}
		prevPath, prevEnd = m.Path, m.Line+len(lines)-1
	}
	return out
}

// sortNewestFirst orders files by modification time, newest first, with the
// path as tie-break so a page boundary is stable. A file that vanished
// between the search and its stat sorts last.
func sortNewestFirst(files []FileMatch) {
	mtimes := make(map[string]time.Time, len(files))
	for _, f := range files {
		if info, err := os.Stat(f.Path); err == nil {
			mtimes[f.Path] = info.ModTime()
		}
	}
	sort.SliceStable(files, func(i, j int) bool {
		ti, tj := mtimes[files[i].Path], mtimes[files[j].Path]
		if !ti.Equal(tj) {
			return ti.After(tj)
		}
		return files[i].Path < files[j].Path
	})
}
