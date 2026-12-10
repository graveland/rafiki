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

func TestGrepDefaultsToFilesWithMatchesNewestFirst(t *testing.T) {
	c := assert.NewAborting(t)
	dir := t.TempDir()
	writeFiles(t, dir, map[string]string{"old.txt": "needle\n", "new.txt": "needle\nneedle\n", "none.txt": "x\n"})
	now := time.Now()
	c.NoError(os.Chtimes(filepath.Join(dir, "old.txt"), now.Add(-time.Hour), now.Add(-time.Hour)))
	c.NoError(os.Chtimes(filepath.Join(dir, "new.txt"), now, now))
	out := grepRun(t, dir, `{"pattern":"needle"}`)
	c.Eq(filepath.Join(dir, "new.txt")+"\n"+filepath.Join(dir, "old.txt")+"\n", out)
}

func TestGrepCountMode(t *testing.T) {
	c := assert.NewAborting(t)
	dir := t.TempDir()
	writeFiles(t, dir, map[string]string{"a.txt": "needle\nneedle\nx\n", "b.txt": "needle\n"})
	out := grepRun(t, dir, `{"pattern":"needle","output_mode":"count"}`)
	c.Eq(fmt.Sprintf("%s:2\n%s:1\n", filepath.Join(dir, "a.txt"), filepath.Join(dir, "b.txt")), out)
}

func TestGrepContentLineNumbersToggle(t *testing.T) {
	c := assert.NewAborting(t)
	dir := t.TempDir()
	writeFiles(t, dir, map[string]string{"a.txt": "x\nneedle\n"})
	p := filepath.Join(dir, "a.txt")
	c.Eq(p+":2:needle\n", grepRun(t, dir, `{"pattern":"needle","output_mode":"content"}`))
	c.Eq(p+":needle\n", grepRun(t, dir, `{"pattern":"needle","output_mode":"content","-n":false}`))
}

func TestGrepContextLines(t *testing.T) {
	c := assert.NewAborting(t)
	dir := t.TempDir()
	writeFiles(t, dir, map[string]string{"a.txt": "l1\nl2\nneedle\nl4\nl5\nl6\nl7\nl8\nneedle\n"})
	p := filepath.Join(dir, "a.txt")

	c.Eq(p+"-2-l2\n"+p+":3:needle\n"+p+"-4-l4\n"+p+"-5-l5\n--\n"+p+"-8-l8\n"+p+":9:needle\n",
		grepRun(t, dir, `{"pattern":"needle","output_mode":"content","-B":1,"-A":2}`))

	// -C and context are the same flag and set both sides.
	both := grepRun(t, dir, `{"pattern":"needle","output_mode":"content","-C":1}`)
	c.Eq(both, grepRun(t, dir, `{"pattern":"needle","output_mode":"content","context":1}`))
	c.StrContains(both, p+"-2-l2\n")
	c.StrContains(both, p+"-4-l4\n")
	c.StrContains(both, "\n--\n", "non-adjacent groups are separated")
	c.NotStrContains(both, p+"-5-l5")

	// -A overrides the after side of -C.
	over := grepRun(t, dir, `{"pattern":"needle","output_mode":"content","-C":1,"-A":0}`)
	c.NotStrContains(over, p+"-4-l4")
	c.StrContains(over, p+"-2-l2")
}

func TestGrepCaseInsensitive(t *testing.T) {
	c := assert.NewAborting(t)
	dir := t.TempDir()
	writeFiles(t, dir, map[string]string{"a.txt": "NeEdLe\n"})
	c.Eq("no matches", grepRun(t, dir, `{"pattern":"needle"}`))
	c.StrContains(grepRun(t, dir, `{"pattern":"needle","-i":true}`), "a.txt")
}

func TestGrepMultiline(t *testing.T) {
	c := assert.NewAborting(t)
	dir := t.TempDir()
	writeFiles(t, dir, map[string]string{"a.txt": "start\nmiddle\nend\n"})
	p := filepath.Join(dir, "a.txt")
	c.Eq("no matches", grepRun(t, dir, `{"pattern":"start.*end"}`))
	c.Eq(p+"\n", grepRun(t, dir, `{"pattern":"start.*end","multiline":true}`))
	c.Eq(p+":1:start\n"+p+":2:middle\n"+p+":3:end\n",
		grepRun(t, dir, `{"pattern":"start.*end","multiline":true,"output_mode":"content"}`))
}

func TestGrepHeadLimitAndOffset(t *testing.T) {
	c := assert.NewAborting(t)
	dir := t.TempDir()
	writeFiles(t, dir, map[string]string{"a.txt": "n1\nn2\nn3\nn4\nn5\n"})
	p := filepath.Join(dir, "a.txt")
	args := func(extra string) string {
		return `{"pattern":"n","output_mode":"content"` + extra + `}`
	}
	c.Eq(p+":1:n1\n"+p+":2:n2\n[more matches omitted]\n", grepRun(t, dir, args(`,"head_limit":2`)))
	c.Eq(p+":3:n3\n"+p+":4:n4\n[more matches omitted]\n", grepRun(t, dir, args(`,"head_limit":2,"offset":2`)))
	c.Eq(p+":4:n4\n"+p+":5:n5\n", grepRun(t, dir, args(`,"head_limit":2,"offset":3`)))
	c.Eq(p+":4:n4\n"+p+":5:n5\n", grepRun(t, dir, args(`,"offset":3`)))
	c.StrContains(grepRun(t, dir, args(`,"offset":9`)), "no entries at offset 9")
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
	c.StrContains(def, "[more matches omitted]")
	all := grepRun(t, dir, `{"pattern":"needle","output_mode":"content","head_limit":0}`)
	c.Eq(300, strings.Count(all, "needle"))
	c.NotStrContains(all, "omitted")
}

func TestGrepHeadLimitInFilesMode(t *testing.T) {
	c := assert.NewAborting(t)
	dir := t.TempDir()
	writeFiles(t, dir, map[string]string{"a.txt": "n\n", "b.txt": "n\n", "c.txt": "n\n"})
	out := grepRun(t, dir, `{"pattern":"n","head_limit":1,"offset":1}`)
	c.Eq(2, strings.Count(out, "\n"), "one path plus the trailer: %q", out)
	c.StrContains(out, "[more matches omitted]")
}

func TestGrepTypeFilter(t *testing.T) {
	c := assert.NewAborting(t)
	dir := t.TempDir()
	writeFiles(t, dir, map[string]string{"a.go": "needle\n", "b.py": "needle\n"})
	out := grepRun(t, dir, `{"pattern":"needle","type":"go"}`)
	c.Eq(filepath.Join(dir, "a.go")+"\n", out)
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
	p := filepath.Join(dir, "a.txt")
	c.Eq(p+":2:foo\n"+p+":2:foo\n"+p+":3:foo\n", grepRun(t, dir, `{"pattern":"foo","output_mode":"content","-o":true}`))
	c.Eq(p+":2:foo\n[more matches omitted]\n", grepRun(t, dir, `{"pattern":"foo","output_mode":"content","-o":true,"head_limit":1}`))
}

func TestGrepOnlyMatchingRequiresContentMode(t *testing.T) {
	c := assert.NewAborting(t)
	dir := t.TempDir()
	writeFiles(t, dir, map[string]string{"a.txt": "foo\n"})
	_, err := testGrepTool(t, dir).Execute(context.Background(), ToolInput(`{"pattern":"foo","-o":true}`))
	c.ErrorContains(err, "-o requires output_mode")
}
