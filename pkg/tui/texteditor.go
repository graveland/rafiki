// SPDX-License-Identifier: Apache-2.0

package tui

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	tea "charm.land/bubbletea/v2"
)

// A text editor is the operator's own: the cockpit writes the text to a
// private file, hands the terminal to $VISUAL/$EDITOR/vi and reads the file
// back. The memory editor and the preset form's prompts, labels and pins all
// go through this one path, so the private directory, the mode, the editor
// choice, the tolerated final newline and the recovery text cannot drift
// apart.

// textEditorResult is what one editor run read back from its file.
type textEditorResult struct {
	// body is the file's text, or the text handed in when the editor added
	// exactly one final newline (some editors do that without an edit).
	body string
	// err is the editor's exit error joined with a read failure, if any.
	err error
}

// textEditorLaunch hands the prepared editor command to Bubble Tea's exec
// runner.
type textEditorLaunch struct {
	cmd  *exec.Cmd
	done tea.ExecCallback
}

// prepareTextEditor writes body to a private .md file under a private
// temporary directory and returns the editor command plus the callback that
// reads the result. The file holds mode 0600. The directory is removed once the
// body is read back; when the file cannot be read, it is left for recovery and
// the error names it.
func prepareTextEditor(prefix, body string) (*exec.Cmd, tea.ExecCallback, error) {
	dir, err := os.MkdirTemp("", prefix)
	if err != nil {
		return nil, nil, err
	}
	// Editors pick their syntax from the suffix, so the text file reads as
	// markdown.
	file := filepath.Join(dir, "text.md")
	if err := os.WriteFile(file, []byte(body), 0600); err != nil {
		return nil, nil, errors.Join(err, os.RemoveAll(dir))
	}
	editor := strings.TrimSpace(os.Getenv("VISUAL"))
	if editor == "" {
		editor = strings.TrimSpace(os.Getenv("EDITOR"))
	}
	if editor == "" {
		editor = "vi"
	}
	argv := []string{editor}
	if _, err := exec.LookPath(editor); err != nil {
		argv = strings.Fields(editor)
	}
	cmd := exec.Command(argv[0], append(argv[1:], file)...)
	return cmd, func(runErr error) tea.Msg {
		result := textEditorResult{body: body, err: runErr}
		text, readErr := os.ReadFile(file)
		if readErr != nil {
			// Without a readable copy in memory, leave the directory for recovery.
			result.err = errors.Join(runErr, fmt.Errorf("could not read the edited text; recover files in %s: %w", dir, readErr))
		} else {
			// Some editors append one final newline even without an edit. Do
			// not normalize any other bytes, including a second added newline.
			if got := string(text); got != body+"\n" {
				result.body = got
			}
			result.err = errors.Join(runErr, os.RemoveAll(dir))
		}
		return result
	}, nil
}
