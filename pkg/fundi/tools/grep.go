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

	// maxGrepEntries bounds how much one call reads from ripgrep even when
	// head_limit is 0, so "unlimited" cannot stream a whole monorepo into
	// the daemon's memory.
	maxGrepEntries = 20000

	grepOutputContent = "content"
	grepOutputFiles   = "files_with_matches"
	grepOutputCount   = "count"

	grepDescription = "Search file contents for a regular expression (ripgrep syntax) under " +
		"path, which may be a directory or a single file and defaults to the working " +
		"directory. Same parameters as Claude Code's Grep, plus executor. Honours " +
		".gitignore, so ignored files are not searched; hidden files are included, " +
		"but .git itself is not. output_mode \"files_with_matches\" (default) lists " +
		"files newest first, \"content\" prints path:line:text (context lines use " +
		"path-line-text), \"count\" prints path:count. head_limit (default 250, 0 for " +
		"all) and offset page the output. type is a ripgrep file type such as go or py."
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
			{Name: "glob", Type: "string", Description: "Glob pattern restricting which files are searched, matched against each file's path relative to path. A pattern with no / (e.g. \"*.go\") matches the file name at any depth."},
			{Name: "type", Type: "string", Description: "ripgrep file type to search (e.g. \"go\", \"py\", \"js\"). Needs rg on the executor's PATH."},
			{Name: "output_mode", Type: "string", Enum: []string{grepOutputContent, grepOutputFiles, grepOutputCount}, Description: "\"content\" shows matching lines, \"files_with_matches\" shows file paths (default), \"count\" shows match counts per file."},
			{Name: "-A", Type: "integer", Description: "Lines to show after each match. Content mode only."},
			{Name: "-B", Type: "integer", Description: "Lines to show before each match. Content mode only."},
			{Name: "-C", Type: "integer", Description: "Lines to show before and after each match. Content mode only."},
			{Name: "context", Type: "integer", Description: "Alias of -C."},
			{Name: "-i", Type: "boolean", Description: "Case-insensitive search."},
			{Name: "-n", Type: "boolean", Description: "Show line numbers. Content mode only; defaults to true."},
			{Name: "-o", Type: "boolean", Description: "Print only the matched (non-empty) parts of each matching line, one match per output line. Content mode only; defaults to false."},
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
	// window is how many entries are read: enough to skip offset, fill the
	// page, and see one more to know the page is not the end.
	window := maxGrepEntries
	if limit > 0 && in.Offset+limit+1 < window {
		window = in.Offset + limit + 1
	}

	q := ContentQuery{
		Root:            base,
		Pattern:         in.Pattern,
		Glob:            in.Glob,
		Type:            in.Type,
		CaseInsensitive: in.Insensitive,
		Multiline:       in.Multiline,
	}
	if in.OnlyMatch && mode != grepOutputContent {
		return ToolResult{}, fmt.Errorf("grep: -o requires output_mode \"content\"")
	}
	q.OnlyMatching = in.OnlyMatch

	var entries []string
	truncated := false
	switch mode {
	case grepOutputContent:
		// -C and context are the same flag; -A and -B override it per side.
		around := firstInt(in.ContextC, in.Context)
		q.After, q.Before = around, around
		if in.After != nil {
			q.After = max(*in.After, 0)
		}
		if in.Before != nil {
			q.Before = max(*in.Before, 0)
		}
		q.Limit = window
		matches, more, err := SearchContent(ctx, q)
		if err != nil {
			return ToolResult{}, fmt.Errorf("grep: %w", err)
		}
		entries = contentEntries(matches, in.LineNums == nil || *in.LineNums, q.After > 0 || q.Before > 0)
		truncated = more
	default:
		// Sorting by mtime needs every file, so the walk is bounded by the
		// pool rather than the page.
		q.Limit = globSortPool
		files, more, err := SearchFiles(ctx, q)
		if err != nil {
			return ToolResult{}, fmt.Errorf("grep: %w", err)
		}
		truncated = more
		if mode == grepOutputFiles {
			sortNewestFirst(files)
		}
		entries = make([]string, 0, len(files))
		for _, f := range files {
			if mode == grepOutputCount {
				entries = append(entries, fmt.Sprintf("%s:%d", f.Path, f.Count))
			} else {
				entries = append(entries, f.Path)
			}
		}
	}

	if in.Offset >= len(entries) {
		if len(entries) == 0 {
			return NewTextResult("no matches"), nil
		}
		return NewTextResult(fmt.Sprintf("no entries at offset %d (%d available)", in.Offset, len(entries))), nil
	}
	entries = entries[in.Offset:]
	if limit > 0 && len(entries) > limit {
		entries = entries[:limit]
		truncated = true
	}

	var out strings.Builder
	for _, e := range entries {
		out.WriteString(e)
		out.WriteByte('\n')
	}
	if truncated {
		out.WriteString("[more matches omitted]\n")
	}
	return NewTextResult(out.String()), nil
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
// are not adjacent when context is on. A multiline match spans several lines;
// each is numbered from the match's first line.
func contentEntries(matches []Match, lineNums, withContext bool) []string {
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
		for i, text := range lines {
			if lineNums {
				out = append(out, fmt.Sprintf("%s%s%d%s%s", m.Path, sep, m.Line+i, sep, text))
			} else {
				out = append(out, m.Path+sep+text)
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
