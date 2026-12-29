// SPDX-License-Identifier: Apache-2.0

package tui

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/multigres/testkit/assert"
)

// textEditorScript installs a fake editor that runs script, through EDITOR
// (VISUAL cleared).
func textEditorScript(t *testing.T, script string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "editor")
	assert.NewAborting(t).NoError(os.WriteFile(path, []byte("#!/bin/sh\n"+script+"\n"), 0700), "write editor")
	t.Setenv("VISUAL", "")
	t.Setenv("EDITOR", path)
}

// runTextEditor prepares the editor for body, runs it and returns the result,
// checking the private file and that the directory is removed.
func runTextEditor(t *testing.T, body string) textEditorResult {
	t.Helper()
	ck := assert.NewAborting(t)
	cmd, done, err := prepareTextEditor("rafiki-test-*", body)
	ck.NoError(err, "prepare the text editor")
	file := cmd.Args[len(cmd.Args)-1]
	ck.True(strings.HasSuffix(file, ".md"), "the temp file has the .md suffix: %s", file)
	info, err := os.Stat(file)
	ck.NoError(err, "the temp file exists before editing")
	ck.Eq(os.FileMode(0600), info.Mode().Perm(), "the temp file is private")
	dinfo, err := os.Stat(filepath.Dir(file))
	ck.NoError(err, "the temp directory exists")
	ck.Eq(os.FileMode(0700), dinfo.Mode().Perm(), "the temp directory is private")
	result := done(cmd.Run()).(textEditorResult)
	_, err = os.Stat(filepath.Dir(file))
	ck.True(os.IsNotExist(err), "the temp directory is removed after reading")
	return result
}

// The editor hands the file to $EDITOR/$VISUAL and reads what it wrote back;
// the file is a private .md in a private directory that is then removed.
func TestTextEditorWritesPrivateFileAndReadsItBack(t *testing.T) {
	ck := assert.NewAborting(t)
	textEditorScript(t, `printf 'edited\nbody\n' > "$1"`)
	result := runTextEditor(t, "old")
	ck.NoError(result.err, "editor callback")
	ck.Eq("edited\nbody\n", result.body, "the edited body")
}

// One final newline the editor added on its own is not a change; two are, and
// no other bytes are normalised.
func TestTextEditorIgnoresExactlyOneAddedFinalNewline(t *testing.T) {
	ck := assert.NewAborting(t)
	textEditorScript(t, `printf '\n' >> "$1"`)
	result := runTextEditor(t, "old")
	ck.NoError(result.err, "editor callback")
	ck.Eq("old", result.body, "one added newline is ignored")

	textEditorScript(t, `printf '\n\n' >> "$1"`)
	result = runTextEditor(t, "old")
	ck.NoError(result.err, "editor callback")
	ck.Eq("old\n\n", result.body, "two added newlines are kept")
}

// An unreadable edited file keeps the private directory for recovery and
// names it in the error.
func TestTextEditorUnreadableFileKeepsRecoveryDirectory(t *testing.T) {
	ck := assert.NewAborting(t)
	textEditorScript(t, `printf 'unread text\n' > "$1.recovery"; rm "$1"`)
	cmd, done, err := prepareTextEditor("rafiki-test-*", "old")
	ck.NoError(err, "prepare the text editor")
	file := cmd.Args[len(cmd.Args)-1]
	dir := filepath.Dir(file)
	t.Cleanup(func() { ck.NoError(os.RemoveAll(dir), "remove test recovery directory") })
	result := done(cmd.Run()).(textEditorResult)
	ck.True(result.err != nil, "an unreadable file is an error")
	if result.err != nil {
		ck.StrContains(result.err.Error(), dir, "the error names the recovery directory")
	}
	contents, err := os.ReadFile(file + ".recovery")
	ck.NoError(err, "the private editor directory was kept")
	ck.Eq("unread text\n", string(contents), "the editor's bytes stay recoverable")
}

// $VISUAL outranks $EDITOR; when neither names an executable, $EDITOR's words
// are split into argv, and a bare vi is the last resort.
func TestTextEditorPrefersVisualAndSplitsAnEditorCommand(t *testing.T) {
	ck := assert.NewAborting(t)
	textEditorScript(t, `printf 'from EDITOR' > "$1"`)
	visual := filepath.Join(t.TempDir(), "visual")
	ck.NoError(os.WriteFile(visual, []byte("#!/bin/sh\nprintf 'from VISUAL' > \"$1\"\n"), 0700), "write visual editor")
	t.Setenv("VISUAL", visual)
	result := runTextEditor(t, "old")
	ck.NoError(result.err, "editor callback")
	ck.Eq("from VISUAL", result.body, "$VISUAL outranks $EDITOR")

	t.Setenv("VISUAL", "")
	editor := filepath.Join(t.TempDir(), "editor")
	ck.NoError(os.WriteFile(editor, []byte("#!/bin/sh\nfor a in \"$@\"; do last=\"$a\"; done\nprintf 'from EDITOR' > \"$last\"\n"), 0700), "write editor")
	t.Setenv("EDITOR", editor+" --wait")
	result = runTextEditor(t, "old")
	ck.NoError(result.err, "editor callback")
	ck.Eq("from EDITOR", result.body, "an editor command with arguments is split")
}
