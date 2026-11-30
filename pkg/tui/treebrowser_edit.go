// SPDX-License-Identifier: Apache-2.0

package tui

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	tea "charm.land/bubbletea/v2"
	"connectrpc.com/connect"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
)

type treeEdit struct {
	base *rafikiv1.MemoryRow
	body string
}

type treeEditorLaunch struct {
	cmd  *exec.Cmd
	done tea.ExecCallback
}

type treeEditorResult struct {
	browser *treeBrowser
	edit    treeEdit
	changed bool
	err     error
}

type treeConflict struct {
	edit treeEdit
}

// prepareTreeEditor owns the file until the editor's completion callback.
func prepareTreeEditor(b *treeBrowser, edit treeEdit) (*exec.Cmd, tea.ExecCallback, error) {
	dir, err := os.MkdirTemp("", "rafiki-memory-*")
	if err != nil {
		return nil, nil, err
	}
	file := filepath.Join(dir, "memory.txt")
	if err := os.WriteFile(file, []byte(edit.body), 0600); err != nil {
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
		result := treeEditorResult{browser: b, edit: edit, err: runErr}
		if runErr == nil {
			var body []byte
			body, result.err = os.ReadFile(file)
			if result.err == nil {
				result.edit.body = string(body)
				result.changed = result.edit.body != edit.body
			}
		}
		result.err = errors.Join(result.err, os.RemoveAll(dir))
		return result
	}, nil
}

func (c *Cockpit) startTreeEditor(edit treeEdit) tea.Cmd {
	cmd, callback, err := prepareTreeEditor(c.tree, edit)
	if err != nil {
		c.setNotice("memory editor: " + err.Error())
		return nil
	}
	c.treeBusy = true
	return func() tea.Msg { return treeEditorLaunch{cmd: cmd, done: callback} }
}

func (c *Cockpit) applyTreeEditor(msg treeEditorResult) tea.Cmd {
	redraw := c.redrawScreen()
	if c.tree != msg.browser {
		return redraw
	}
	c.treeBusy = false
	if msg.err != nil {
		c.setNotice("memory editor: " + msg.err.Error())
		return redraw
	}
	if !msg.changed {
		return redraw
	}
	return tea.Batch(redraw, c.saveTreeEdit(msg.edit))
}

func (c *Cockpit) saveTreeEdit(edit treeEdit) tea.Cmd {
	base := edit.base
	version := base.GetVersion()
	client := c.client
	return c.treeMutation(func(ctx context.Context) treeMutationResult {
		_, err := client.PutMemory(ctx, connect.NewRequest(&rafikiv1.PutMemoryRequest{
			Path: base.GetPath(), Name: base.GetName(), Body: edit.body,
			MetaJson: base.GetMetaJson(), ValidUntil: base.GetValidUntil(), ExpectVersion: &version,
		}))
		if connect.CodeOf(err) == connect.CodeFailedPrecondition {
			fresh, readErr := client.GetMemory(ctx, connect.NewRequest(&rafikiv1.GetMemoryRequest{Path: base.GetPath(), Name: base.GetName()}))
			if readErr != nil {
				return treeMutationResult{err: fmt.Errorf("%s; reload failed: %s", trimRPCError(err), trimRPCError(readErr))}
			}
			return treeMutationResult{conflict: &treeConflict{edit: treeEdit{base: fresh.Msg.GetMemory(), body: edit.body}}}
		}
		return treeMutationResult{err: err, notice: "memory saved"}
	})
}

func (c *Cockpit) answerTreeConflict(answer string) tea.Cmd {
	conflict := c.treeConflict
	switch answer {
	case "o", "r", "e", "esc":
		c.treeConflict = nil
	default:
		return nil
	}

	switch answer {
	case "o":
		return c.saveTreeEdit(conflict.edit)
	case "e":
		return c.startTreeEditor(conflict.edit)
	default:
		// Show the freshly loaded row without another write or a second Get.
		c.tree.opened = conflict.edit.base
		c.tree.detailTop = 0
		return nil
	}
}
