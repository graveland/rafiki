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

// grepRun runs Grep with dir as the working directory, so paths in the output
// are relative to dir.
func grepRun(t *testing.T, dir, args string) string {
	t.Helper()
	res, err := testGrepTool(t, dir).Execute(context.Background(), ToolInput(args))
	assert.NewAborting(t).NoError(err)
	return res.Text
}

func writeFiles(t *testing.T, dir string, files map[string]string) {
	t.Helper()
	for name, body := range files {
		p := filepath.Join(dir, name)
		assert.NewAborting(t).NoError(os.MkdirAll(filepath.Dir(p), 0o755))
		assert.NewAborting(t).NoError(os.WriteFile(p, []byte(body), 0o644))
	}
}

// setMtimes stamps each named file with base plus its offset.
func setMtimes(t *testing.T, dir string, base time.Time, offsets map[string]time.Duration) {
	t.Helper()
	for name, off := range offsets {
		ts := base.Add(off)
		assert.NewAborting(t).NoError(os.Chtimes(filepath.Join(dir, name), ts, ts))
	}
}

func TestGrepDefaultsToFilesWithMatchesNewestFirst(t *testing.T) {
	c := assert.NewAborting(t)
	dir := t.TempDir()
	writeFiles(t, dir, map[string]string{"old.txt": "needle\n", "new.txt": "needle\nneedle\n", "none.txt": "x\n"})
	setMtimes(t, dir, time.Now(), map[string]time.Duration{"old.txt": -time.Hour, "new.txt": 0})
	c.Eq("Found 2 files\nnew.txt\nold.txt", grepRun(t, dir, `{"pattern":"needle"}`))
}

// TestGrepFilesModeTieBreaksByPath: equal modification times (a fresh
// checkout) must order by path so a page boundary is stable between calls.
func TestGrepFilesModeTieBreaksByPath(t *testing.T) {
	c := assert.NewAborting(t)
	dir := t.TempDir()
	writeFiles(t, dir, map[string]string{"c.txt": "n\n", "a.txt": "n\n", "b.txt": "n\n"})
	same := map[string]time.Duration{"a.txt": 0, "b.txt": 0, "c.txt": 0}
	setMtimes(t, dir, time.Now(), same)
	c.Eq("Found 3 files\na.txt\nb.txt\nc.txt", grepRun(t, dir, `{"pattern":"n"}`))
	c.Eq("Found 1 file limit: 1, offset: 1\nb.txt", grepRun(t, dir, `{"pattern":"n","head_limit":1,"offset":1}`))
}

// TestGrepFilesModeSortsEveryMatch: the newest file sorts last in path order,
// past the 5000-file pool an earlier design collected, and must still lead the
// list.
func TestGrepFilesModeSortsEveryMatch(t *testing.T) {
	c := assert.NewAborting(t)
	dir := t.TempDir()
	const n = 6000
	for i := range n {
		c.NoError(os.WriteFile(filepath.Join(dir, fmt.Sprintf("f%05d.txt", i)), []byte("needle\n"), 0o644))
	}
	c.NoError(os.WriteFile(filepath.Join(dir, "zz.txt"), []byte("needle\n"), 0o644))
	old := time.Now().Add(-time.Hour)
	for i := range n {
		c.NoError(os.Chtimes(filepath.Join(dir, fmt.Sprintf("f%05d.txt", i)), old, old))
	}
	out := grepRun(t, dir, `{"pattern":"needle"}`)
	lines := strings.Split(out, "\n")
	c.Eq("Found 250 files limit: 250", lines[0])
	c.Eq("zz.txt", lines[1], "the newest file leads even though it is last in path order")
}

func TestGrepFilesModeHeaderNamesLimitAndOffset(t *testing.T) {
	c := assert.NewAborting(t)
	dir := t.TempDir()
	files := map[string]string{}
	for _, name := range []string{"a", "b", "c", "d", "e", "f"} {
		files[name+".txt"] = "n\n"
	}
	writeFiles(t, dir, files)
	setMtimes(t, dir, time.Now(), map[string]time.Duration{"a.txt": 0, "b.txt": 0, "c.txt": 0, "d.txt": 0, "e.txt": 0, "f.txt": 0})
	c.Eq("Found 3 files limit: 3, offset: 2\nc.txt\nd.txt\ne.txt", grepRun(t, dir, `{"pattern":"n","head_limit":3,"offset":2}`))
	c.Eq("Found 2 files offset: 4\ne.txt\nf.txt", grepRun(t, dir, `{"pattern":"n","head_limit":3,"offset":4}`))
	c.Eq("Found 3 files limit: 3\na.txt\nb.txt\nc.txt", grepRun(t, dir, `{"pattern":"n","head_limit":3}`))
	c.Eq("No files found", grepRun(t, dir, `{"pattern":"n","offset":6}`))
}

func TestGrepNoMatchTexts(t *testing.T) {
	c := assert.NewAborting(t)
	dir := t.TempDir()
	writeFiles(t, dir, map[string]string{"a.txt": "x\n"})
	c.Eq("No files found", grepRun(t, dir, `{"pattern":"needle"}`))
	c.Eq("No matches found", grepRun(t, dir, `{"pattern":"needle","output_mode":"content"}`))
	c.Eq("No matches found\n\nFound 0 total occurrences across 0 files.", grepRun(t, dir, `{"pattern":"needle","output_mode":"count"}`))
}

func TestGrepCountMode(t *testing.T) {
	c := assert.NewAborting(t)
	dir := t.TempDir()
	writeFiles(t, dir, map[string]string{"a.txt": "needle\nneedle\nx\n", "b.txt": "needle\n"})
	c.Eq("a.txt:2\nb.txt:1\n\nFound 3 total occurrences across 2 files.",
		grepRun(t, dir, `{"pattern":"needle","output_mode":"count"}`))
	c.Eq("b.txt:1\n\nFound 1 total occurrence across 1 file.",
		grepRun(t, dir, `{"pattern":"needle","output_mode":"count","glob":"b.txt"}`))
}

// TestGrepCountModePagination: the summary covers every file, the page only
// some, and the pagination fragment follows the summary sentence.
func TestGrepCountModePagination(t *testing.T) {
	c := assert.NewAborting(t)
	dir := t.TempDir()
	writeFiles(t, dir, map[string]string{"a.txt": "n\nn\n", "b.txt": "n\n", "c.txt": "n\n"})
	c.Eq("a.txt:2\n\nFound 4 total occurrences across 3 files. with pagination = limit: 1",
		grepRun(t, dir, `{"pattern":"n","output_mode":"count","head_limit":1}`))
	c.Eq("c.txt:1\n\nFound 4 total occurrences across 3 files. with pagination = offset: 2",
		grepRun(t, dir, `{"pattern":"n","output_mode":"count","offset":2}`))
}

func TestGrepContentLineNumbersToggle(t *testing.T) {
	c := assert.NewAborting(t)
	dir := t.TempDir()
	writeFiles(t, dir, map[string]string{"a.txt": "x\nneedle\n"})
	c.Eq("a.txt:2:needle", grepRun(t, dir, `{"pattern":"needle","output_mode":"content"}`))
	c.Eq("a.txt:needle", grepRun(t, dir, `{"pattern":"needle","output_mode":"content","-n":false}`))
}

func TestGrepContextLines(t *testing.T) {
	c := assert.NewAborting(t)
	dir := t.TempDir()
	writeFiles(t, dir, map[string]string{"a.txt": "l1\nl2\nneedle\nl4\nl5\nl6\nl7\nl8\nneedle\n"})

	c.Eq("a.txt-2-l2\na.txt:3:needle\na.txt-4-l4\na.txt-5-l5\n--\na.txt-8-l8\na.txt:9:needle",
		grepRun(t, dir, `{"pattern":"needle","output_mode":"content","-B":1,"-A":2}`))

	// -C and context are the same flag and set both sides.
	both := grepRun(t, dir, `{"pattern":"needle","output_mode":"content","-C":1}`)
	c.Eq(both, grepRun(t, dir, `{"pattern":"needle","output_mode":"content","context":1}`))
	c.StrContains(both, "a.txt-2-l2\n")
	c.StrContains(both, "a.txt-4-l4\n")
	c.StrContains(both, "\n--\n", "non-adjacent groups are separated")
	c.NotStrContains(both, "a.txt-5-l5")

	// -A overrides the after side of -C.
	over := grepRun(t, dir, `{"pattern":"needle","output_mode":"content","-C":1,"-A":0}`)
	c.NotStrContains(over, "a.txt-4-l4")
	c.StrContains(over, "a.txt-2-l2")
}

// TestGrepContextPageCutsInsideAGroup: head_limit counts context lines and the
// "--" separator as entries, so a page can end mid-group, and the next offset
// page resumes at the very next entry.
func TestGrepContextPageCutsInsideAGroup(t *testing.T) {
	c := assert.NewAborting(t)
	dir := t.TempDir()
	writeFiles(t, dir, map[string]string{"a.txt": "l1\nneedle\nl3\nl4\nl5\nneedle\nl7\n"})
	// Entries: 1-l1, 2:needle, 3-l3, --, 5-l5, 6:needle, 7-l7.
	args := func(extra string) string {
		return `{"pattern":"needle","output_mode":"content","-C":1` + extra + `}`
	}
	c.Eq("a.txt-1-l1\na.txt:2:needle\n\n[Showing results with pagination = limit: 2]", grepRun(t, dir, args(`,"head_limit":2`)))
	c.Eq("a.txt-3-l3\n--\n\n[Showing results with pagination = limit: 2, offset: 2]", grepRun(t, dir, args(`,"head_limit":2,"offset":2`)))
	c.Eq("a.txt-5-l5\na.txt:6:needle\n\n[Showing results with pagination = limit: 2, offset: 4]", grepRun(t, dir, args(`,"head_limit":2,"offset":4`)))
	c.Eq("a.txt-7-l7\n\n[Showing results with pagination = offset: 6]", grepRun(t, dir, args(`,"head_limit":2,"offset":6`)))
}

func TestGrepCaseInsensitive(t *testing.T) {
	c := assert.NewAborting(t)
	dir := t.TempDir()
	writeFiles(t, dir, map[string]string{"a.txt": "NeEdLe\n"})
	c.Eq("No files found", grepRun(t, dir, `{"pattern":"needle"}`))
	c.StrContains(grepRun(t, dir, `{"pattern":"needle","-i":true}`), "a.txt")
}

func TestGrepMultiline(t *testing.T) {
	c := assert.NewAborting(t)
	dir := t.TempDir()
	writeFiles(t, dir, map[string]string{"a.txt": "start\nmiddle\nend\n"})
	c.Eq("No files found", grepRun(t, dir, `{"pattern":"start.*end"}`))
	c.Eq("Found 1 file\na.txt", grepRun(t, dir, `{"pattern":"start.*end","multiline":true}`))
	c.Eq("a.txt:1:start\na.txt:2:middle\na.txt:3:end",
		grepRun(t, dir, `{"pattern":"start.*end","multiline":true,"output_mode":"content"}`))
}

func TestGrepHeadLimitAndOffset(t *testing.T) {
	c := assert.NewAborting(t)
	dir := t.TempDir()
	writeFiles(t, dir, map[string]string{"a.txt": "n1\nn2\nn3\nn4\nn5\n"})
	args := func(extra string) string {
		return `{"pattern":"n","output_mode":"content"` + extra + `}`
	}
	c.Eq("a.txt:1:n1\na.txt:2:n2\n\n[Showing results with pagination = limit: 2]", grepRun(t, dir, args(`,"head_limit":2`)))
	c.Eq("a.txt:3:n3\na.txt:4:n4\n\n[Showing results with pagination = limit: 2, offset: 2]", grepRun(t, dir, args(`,"head_limit":2,"offset":2`)))
	c.Eq("a.txt:4:n4\na.txt:5:n5\n\n[Showing results with pagination = offset: 3]", grepRun(t, dir, args(`,"head_limit":2,"offset":3`)))
	c.Eq("a.txt:4:n4\na.txt:5:n5\n\n[Showing results with pagination = offset: 3]", grepRun(t, dir, args(`,"offset":3`)))
	c.Eq("No matches found", grepRun(t, dir, args(`,"offset":9`)))
	c.Eq("a.txt:1:n1\na.txt:2:n2\na.txt:3:n3\na.txt:4:n4\na.txt:5:n5", grepRun(t, dir, args(`,"head_limit":10`)))
}

func TestGrepHeadLimitZeroIsUnlimited(t *testing.T) {
	c := assert.NewAborting(t)
	dir := t.TempDir()
	var b strings.Builder
	for i := 0; i < 300; i++ {
		b.WriteString("needle\n")
	}
	writeFiles(t, dir, map[string]string{"a.txt": b.String()})
	def := grepRun(t, dir, `{"pattern":"needle","output_mode":"content"}`)
	c.Eq(250, strings.Count(def, "needle"))
	c.StrContains(def, "[Showing results with pagination = limit: 250]")
	all := grepRun(t, dir, `{"pattern":"needle","output_mode":"content","head_limit":0}`)
	c.Eq(300, strings.Count(all, "needle"))
	c.NotStrContains(all, "pagination")
}

// TestGrepDeepOffsetAndUnlimitedBound: a paged call reads exactly
// offset+head_limit+1 entries, so an offset past the unlimited-output bound is
// still reachable, while head_limit 0 stops at the bound and says so.
func TestGrepDeepOffsetAndUnlimitedBound(t *testing.T) {
	c := assert.NewAborting(t)
	dir := t.TempDir()
	var b strings.Builder
	total := maxGrepEntries + 100
	for i := 1; i <= total; i++ {
		fmt.Fprintf(&b, "n%d\n", i)
	}
	writeFiles(t, dir, map[string]string{"a.txt": b.String()})

	deep := grepRun(t, dir, fmt.Sprintf(`{"pattern":"n","output_mode":"content","head_limit":2,"offset":%d}`, maxGrepEntries+5))
	want := fmt.Sprintf("a.txt:%d:n%d\na.txt:%d:n%d\n\n[Showing results with pagination = limit: 2, offset: %d]",
		maxGrepEntries+6, maxGrepEntries+6, maxGrepEntries+7, maxGrepEntries+7, maxGrepEntries+5)
	c.Eq(want, deep)

	all := grepRun(t, dir, `{"pattern":"n","output_mode":"content","head_limit":0}`)
	c.Eq(maxGrepEntries, strings.Count(all, "\na.txt:")+1)
	c.StrContains(all, fmt.Sprintf("[Output stopped at %d entries", maxGrepEntries))
}

func TestGrepTypeFilter(t *testing.T) {
	c := assert.NewAborting(t)
	dir := t.TempDir()
	writeFiles(t, dir, map[string]string{"a.go": "needle\n", "b.py": "needle\n"})
	c.Eq("Found 1 file\na.go", grepRun(t, dir, `{"pattern":"needle","type":"go"}`))
	_, err := testGrepTool(t, dir).Execute(context.Background(), ToolInput(`{"pattern":"needle","type":"nosuchtype"}`))
	c.Error(err, "an unknown rg type is refused")
}

func TestGrepWithoutRipgrepNamesTheBinary(t *testing.T) {
	c := assert.NewAborting(t)
	orig := rgPath
	rgPath = func() string { return "" }
	t.Cleanup(func() { rgPath = orig })
	dir := t.TempDir()
	writeFiles(t, dir, map[string]string{"a.go": "needle\n"})
	for _, args := range []string{`{"pattern":"needle","type":"go"}`, `{"pattern":"needle","output_mode":"content"}`} {
		_, err := testGrepTool(t, dir).Execute(context.Background(), ToolInput(args))
		c.Error(err)
		c.StrContains(err.Error(), "rg", "the error names the missing binary")
	}
}

func TestGrepRejectsBadModeAndNegatives(t *testing.T) {
	c := assert.NewAborting(t)
	dir := t.TempDir()
	for _, args := range []string{
		`{"pattern":"x","output_mode":"lines"}`,
		`{"pattern":"x","offset":-1}`,
		`{"pattern":"x","head_limit":-1}`,
		`{"output_mode":"content"}`,
	} {
		_, err := testGrepTool(t, dir).Execute(context.Background(), ToolInput(args))
		c.Error(err, args)
	}
}

func TestGrepOnlyMatching(t *testing.T) {
	c := assert.NewAborting(t)
	dir := t.TempDir()
	writeFiles(t, dir, map[string]string{"a.txt": "x\nfoo bar foo\nfoobar\n"})
	c.Eq("a.txt:2:foo\na.txt:2:foo\na.txt:3:foo", grepRun(t, dir, `{"pattern":"foo","output_mode":"content","-o":true}`))
	c.Eq("a.txt:2:foo\n\n[Showing results with pagination = limit: 1]", grepRun(t, dir, `{"pattern":"foo","output_mode":"content","-o":true,"head_limit":1}`))
}

// TestGrepOnlyMatchingIgnoredOutsideContentMode: Claude Code documents -o as
// "ignored otherwise", so the other modes answer as if it were absent.
func TestGrepOnlyMatchingIgnoredOutsideContentMode(t *testing.T) {
	c := assert.NewAborting(t)
	dir := t.TempDir()
	writeFiles(t, dir, map[string]string{"a.txt": "foo\n"})
	c.Eq("Found 1 file\na.txt", grepRun(t, dir, `{"pattern":"foo","-o":true}`))
	c.Eq("a.txt:1\n\nFound 1 total occurrence across 1 file.", grepRun(t, dir, `{"pattern":"foo","-o":true,"output_mode":"count"}`))
}

// TestGrepOnlyMatchingMultilineLineNumbers: each submatch is numbered from its
// own first line, not from the first line of the match event that carries it.
func TestGrepOnlyMatchingMultilineLineNumbers(t *testing.T) {
	c := assert.NewAborting(t)
	dir := t.TempDir()
	writeFiles(t, dir, map[string]string{"a.txt": "foo\nfoo\nfoo\n"})
	c.Eq("a.txt:1:o\na.txt:2:f\na.txt:2:o\na.txt:3:f",
		grepRun(t, dir, `{"pattern":"o\\nf","multiline":true,"output_mode":"content","-o":true}`))
}

// TestGrepGlobFilterAllModes: the glob filter is applied in Go, so each output
// mode needs its own proof that it still reaches the filter. files_with_matches
// is the default mode and a search of a whole tree.
func TestGrepGlobFilterAllModes(t *testing.T) {
	c := assert.NewAborting(t)
	dir := t.TempDir()
	writeFiles(t, dir, map[string]string{"a.go": "needle\n", "b.txt": "needle\n", "sub/c.go": "needle\n"})
	setMtimes(t, dir, time.Now(), map[string]time.Duration{"a.go": 0, "b.txt": 0, "sub/c.go": 0})
	c.Eq("Found 2 files\na.go\nsub/c.go", grepRun(t, dir, `{"pattern":"needle","glob":"*.go"}`))
	c.Eq("a.go:1\nsub/c.go:1\n\nFound 2 total occurrences across 2 files.",
		grepRun(t, dir, `{"pattern":"needle","glob":"*.go","output_mode":"count"}`))
	c.Eq("a.go:1:needle\nsub/c.go:1:needle", grepRun(t, dir, `{"pattern":"needle","glob":"*.go","output_mode":"content"}`))
}

// TestGrepGlobNegationAndLists: "!" excludes, and whitespace or commas outside
// braces separate globs, as in Claude Code's Grep. A silent "no matches" for
// either would read as "the code does not exist".
func TestGrepGlobNegationAndLists(t *testing.T) {
	dir := t.TempDir()
	writeFiles(t, dir, map[string]string{"a.go": "needle\n", "a_test.go": "needle\n", "b.txt": "needle\n", "c.md": "needle\n"})
	same := map[string]time.Duration{"a.go": 0, "a_test.go": 0, "b.txt": 0, "c.md": 0}
	setMtimes(t, dir, time.Now(), same)

	for _, mode := range []string{"files_with_matches", "count", "content"} {
		t.Run(mode, func(t *testing.T) {
			c := assert.NewAborting(t)
			run := func(glob string) string {
				out := grepRun(t, dir, fmt.Sprintf(`{"pattern":"needle","output_mode":%q,"glob":%q}`, mode, glob))
				var names []string
				for _, line := range strings.Split(out, "\n") {
					if f, _, _ := strings.Cut(line, ":"); strings.Contains(f, ".") && !strings.HasPrefix(line, "Found") {
						names = append(names, f)
					}
				}
				return strings.Join(names, " ")
			}
			c.Eq("a.go b.txt c.md", run("!*_test.go"))
			c.Eq("a.go b.txt", run("*.go *.txt !*_test.go"))
			c.Eq("a_test.go b.txt", run("a_test.go,b.txt"))
			c.Eq("a.go a_test.go b.txt", run("*.{go,txt}"))
			c.Eq("a.go a_test.go b.txt", run("*.go   *.txt"))
		})
	}
}

func TestGrepRefusesAMalformedGlob(t *testing.T) {
	c := assert.NewAborting(t)
	dir := t.TempDir()
	writeFiles(t, dir, map[string]string{"a.go": "needle\n"})
	for _, mode := range []string{"files_with_matches", "count", "content"} {
		_, err := testGrepTool(t, dir).Execute(context.Background(),
			ToolInput(fmt.Sprintf(`{"pattern":"needle","output_mode":%q,"glob":"[a-"}`, mode)))
		c.ErrorContains(err, "invalid glob", mode)
	}
}

// TestGrepPathWithNewlineRoundTrips: files and count records are
// NUL-terminated, so a newline inside a file name is part of the name.
func TestGrepPathWithNewlineRoundTrips(t *testing.T) {
	c := assert.NewAborting(t)
	dir := t.TempDir()
	name := "a\nb.txt"
	if err := os.WriteFile(filepath.Join(dir, name), []byte("needle\nneedle\n"), 0o644); err != nil {
		t.Skipf("file system refuses a newline in a name: %v", err)
	}
	c.Eq("Found 1 file\n"+name, grepRun(t, dir, `{"pattern":"needle"}`))
	c.Eq(name+":2\n\nFound 2 total occurrences across 1 file.", grepRun(t, dir, `{"pattern":"needle","output_mode":"count"}`))
}
