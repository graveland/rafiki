package tools

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/multigres/testkit/assert"
)

func TestGlobToolMatchesAndSortsOldestFirst(t *testing.T) {
	c := assert.NewAborting(t)
	dir := t.TempDir()
	older := filepath.Join(dir, "older.go")
	newer := filepath.Join(dir, "newer.go")
	other := filepath.Join(dir, "ignored.txt")
	c.NoError(os.WriteFile(older, []byte("x"), 0o644))
	c.NoError(os.WriteFile(newer, []byte("x"), 0o644))
	c.NoError(os.WriteFile(other, []byte("x"), 0o644))
	base := time.Now()
	c.NoError(os.Chtimes(older, base, base))
	c.NoError(os.Chtimes(newer, base.Add(time.Hour), base.Add(time.Hour)))

	tool := testGlobTool(t, "")
	res, err := tool.Execute(context.Background(), ToolInput(fmt.Sprintf(`{"pattern":"*.go","path":%q}`, dir)))
	c.NoError(err)
	out := res.Text
	lines := strings.Split(strings.TrimRight(out, "\n"), "\n")
	c.Len(lines, 2, "expected 2 matches, got")
	c.Eq(older+"\n"+newer, strings.Join(lines, "\n"), "Claude Code's Glob lists the oldest match first")
	c.NotStrContains(out, "ignored.txt", "pattern should not have matched ignored.txt")
}

func TestGlobToolNoMatches(t *testing.T) {
	c := assert.NewAborting(t)
	dir := t.TempDir()
	tool := testGlobTool(t, "")
	res, err := tool.Execute(context.Background(), ToolInput(fmt.Sprintf(`{"pattern":"*.nope","path":%q}`, dir)))
	c.NoError(err)
	out := res.Text
	c.Eq("No files found", out)
}

func TestGlobToolCapsAt100WithTotal(t *testing.T) {
	c := assert.NewAborting(t)
	dir := t.TempDir()
	for i := 0; i < 250; i++ {
		p := filepath.Join(dir, fmt.Sprintf("f%03d.txt", i))
		c.NoError(os.WriteFile(p, []byte("x"), 0o644))
	}
	tool := testGlobTool(t, dir)
	res, err := tool.Execute(context.Background(), ToolInput(`{"pattern":"*.txt"}`))
	c.NoError(err)
	lines := strings.Split(res.Text, "\n")
	c.Len(lines, 101, "100 matches and the trailer")
	c.Eq("(Showing 100 of 250 matching files; 150 more are not listed. Narrow the pattern or path to see the rest.)", lines[100])
}

// TestGlobToolCapKeepsTheOldestOfEveryMatch: the cut is made after sorting
// every match, so the 100 listed are the oldest of all 150, not the first 100
// in path order.
func TestGlobToolCapKeepsTheOldestOfEveryMatch(t *testing.T) {
	c := assert.NewAborting(t)
	dir := t.TempDir()
	base := time.Now().Add(-48 * time.Hour)
	for i := 0; i < 150; i++ {
		p := filepath.Join(dir, fmt.Sprintf("f%03d.txt", i))
		c.NoError(os.WriteFile(p, []byte("x"), 0o644))
		// Path order is the reverse of age: f149 is the oldest.
		ts := base.Add(time.Duration(150-i) * time.Minute)
		c.NoError(os.Chtimes(p, ts, ts))
	}
	res, err := testGlobTool(t, dir).Execute(context.Background(), ToolInput(`{"pattern":"*.txt"}`))
	c.NoError(err)
	lines := strings.Split(res.Text, "\n")
	c.Eq("f149.txt", lines[0])
	c.Eq("f050.txt", lines[99])
}

// TestGlobToolTieBreaksByPath: equal modification times order by path.
func TestGlobToolTieBreaksByPath(t *testing.T) {
	c := assert.NewAborting(t)
	dir := t.TempDir()
	ts := time.Now().Add(-time.Hour)
	for _, name := range []string{"c.go", "a.go", "b.go"} {
		p := filepath.Join(dir, name)
		c.NoError(os.WriteFile(p, []byte("x"), 0o644))
		c.NoError(os.Chtimes(p, ts, ts))
	}
	res, err := testGlobTool(t, dir).Execute(context.Background(), ToolInput(`{"pattern":"*.go"}`))
	c.NoError(err)
	c.Eq("a.go\nb.go\nc.go", res.Text)
}

func TestGlobToolRecursivePattern(t *testing.T) {
	c := assert.NewAborting(t)
	dir := t.TempDir()
	nested := filepath.Join(dir, "a", "b")
	c.NoError(os.MkdirAll(nested, 0o755))
	p := filepath.Join(nested, "deep.go")
	c.NoError(os.WriteFile(p, []byte("x"), 0o644))
	tool := testGlobTool(t, "")
	res, err := tool.Execute(context.Background(), ToolInput(fmt.Sprintf(`{"pattern":"**/*.go","path":%q}`, dir)))
	c.NoError(err)
	out := res.Text
	c.StrContains(out, p, "expected recursive match to include")
}

// TestGlobToolAbsolutePatternInsideBase guards the "confident wrong answer"
// bug: read/write/edit all require absolute paths, so the tool surface trains
// the model to pass one here too. An absolute pattern used to match nothing
// against the base-rooted fs and return a cheerful "no files matched".
func TestGlobToolAbsolutePatternInsideBase(t *testing.T) {
	c := assert.NewAborting(t)
	dir := t.TempDir()
	nested := filepath.Join(dir, "sub")
	c.NoError(os.MkdirAll(nested, 0o755))
	p := filepath.Join(nested, "a.go")
	c.NoError(os.WriteFile(p, []byte("x"), 0o644))

	tool := testGlobTool(t, "")
	res, err := tool.Execute(context.Background(), ToolInput(
		fmt.Sprintf(`{"pattern":%q,"path":%q}`, filepath.Join(dir, "**", "*.go"), dir)))
	c.NoError(err)
	out := res.Text
	c.StrContains(out, p, "expected an absolute pattern inside path to be rebased and match")
}

// TestGlobToolAbsolutePatternOutsideBase: when the pattern can't be rebased,
// say so explicitly rather than reporting "no files matched".
func TestGlobToolAbsolutePatternOutsideBase(t *testing.T) {
	c := assert.NewAborting(t)
	dir := t.TempDir()
	other := t.TempDir()

	tool := testGlobTool(t, "")
	_, err := tool.Execute(context.Background(), ToolInput(
		fmt.Sprintf(`{"pattern":%q,"path":%q}`, filepath.Join(other, "*.go"), dir)))
	c.Error(err, "expected an explicit error for an absolute pattern outside path, got nil")
	c.StrContains(err.Error(), "relative to path", "expected the error to name the relative-to-path contract, got %v", err)
}

// TestGlobToolRespectsCanceledContext guards against a slow or huge glob
// walk continuing after the caller (agentloop's in-band abort) has given up
// on it.
func TestGlobToolRespectsCanceledContext(t *testing.T) {
	c := assert.NewAborting(t)
	dir := t.TempDir()
	c.NoError(os.WriteFile(filepath.Join(dir, "a.go"), []byte("x"), 0o644))

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	tool := testGlobTool(t, "")
	_, err := tool.Execute(ctx, ToolInput(fmt.Sprintf(`{"pattern":"*.go","path":%q}`, dir)))
	c.Error(err, "expected an error for an already-canceled context")
	c.StrContains(err.Error(), "context canceled", "expected a context-canceled error, got %v", err)
}

// TestGlobToolExcludesGitignoredFiles verifies that .gitignore is honoured
// via DiscoverFiles' ripgrep backend (--no-require-git).
func TestGlobToolExcludesGitignoredFiles(t *testing.T) {
	c := assert.NewAborting(t)
	dir := t.TempDir()
	c.NoError(os.WriteFile(filepath.Join(dir, ".gitignore"), []byte("ignored.txt\n"), 0o644))
	c.NoError(os.WriteFile(filepath.Join(dir, "kept.txt"), []byte("x"), 0o644))
	c.NoError(os.WriteFile(filepath.Join(dir, "ignored.txt"), []byte("x"), 0o644))

	tool := testGlobTool(t, "")
	res, err := tool.Execute(context.Background(), ToolInput(fmt.Sprintf(`{"pattern":"*.txt","path":%q}`, dir)))
	c.NoError(err)
	out := res.Text
	c.StrContains(out, "kept.txt", "expected kept.txt to be included, got")
	c.NotStrContains(out, "ignored.txt", "expected ignored.txt to be excluded by .gitignore, got")
}

// TestGlobToolResolvesRelativePathAgainstCwd pins the fix for resolving a
// relative base against the agent's materialized working directory rather
// than the daemon's process cwd, which filepath.Abs used to do — and which
// is a different directory whenever fundi runs in-process in the daemon.
func TestGlobToolResolvesRelativePathAgainstCwd(t *testing.T) {
	c := assert.NewAborting(t)
	dir := t.TempDir()
	c.NoError(os.WriteFile(filepath.Join(dir, "a.go"), []byte("x"), 0o644))

	tool := testGlobTool(t, dir)
	res, err := tool.Execute(context.Background(), ToolInput(`{"pattern":"*.go","path":"."}`))
	c.NoError(err)
	c.Eq("a.go", res.Text, "relative path \".\" should resolve against cwd and find a.go, printed relative to it")
}

// TestGlobToolPathDefaultsToCwd: Claude Code's Glob takes no required path.
func TestGlobToolPathDefaultsToCwd(t *testing.T) {
	c := assert.NewAborting(t)
	dir := t.TempDir()
	p := filepath.Join(dir, "a.go")
	c.NoError(os.WriteFile(p, []byte("x"), 0o644))
	res, err := testGlobTool(t, dir).Execute(context.Background(), ToolInput(`{"pattern":"*.go"}`))
	c.NoError(err)
	c.Eq("a.go", res.Text)
}

// TestGlobToolKeepsAbsolutePathsOutsideCwd: a match outside the working
// directory has no relative spelling without "..", so it stays absolute.
func TestGlobToolKeepsAbsolutePathsOutsideCwd(t *testing.T) {
	c := assert.NewAborting(t)
	cwd, other := t.TempDir(), t.TempDir()
	p := filepath.Join(other, "a.go")
	c.NoError(os.WriteFile(p, []byte("x"), 0o644))
	res, err := testGlobTool(t, cwd).Execute(context.Background(), ToolInput(fmt.Sprintf(`{"pattern":"*.go","path":%q}`, other)))
	c.NoError(err)
	c.Eq(p, res.Text)
}

func TestGlobAndGrepAreNamedLikeClaudeCode(t *testing.T) {
	c := assert.NewAborting(t)
	c.Eq("Glob", GlobBlueprint{}.Name())
	c.Eq("Grep", GrepBlueprint{}.Name())
	_, tierOK := TierOf("grep")
	c.False(tierOK, "the lowercase grep is gone")
	_, tierOK = TierOf("glob")
	c.False(tierOK, "the lowercase glob is gone")
}
