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
	"time"

	tea "charm.land/bubbletea/v2"
	"connectrpc.com/connect"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/paths"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/rpcreason"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type treeEdit struct {
	base   *rafikiv1.MemoryRow
	body   string
	expiry *treeExpiry
	create bool
}

// A nil value inside an expiry edit explicitly clears the timestamp.
type treeExpiry struct{ value *timestamppb.Timestamp }

func (e *treeExpiry) text() string {
	if e.value == nil {
		return ""
	}
	return e.value.AsTime().Format(time.RFC3339Nano)
}

// The draft and its in-flight operation belong to the cockpit, not a browser
// instance. Closing the overlay must not lose a result or its recovery text.
type treeDraftState struct {
	edit       *treeEdit
	fresh      *rafikiv1.MemoryRow
	failure    string
	attempt    uint64
	busy       bool
	discardAsk bool
}

func (d *treeDraftState) clear() {
	d.edit, d.fresh, d.failure = nil, nil, ""
	d.discardAsk = false
}

// RecoverMemoryDraft copies a retained draft out of the model after the
// terminal program returns. An explicit cockpit quit cannot have a draft.
// The caller reports the recovery path outside the alternate screen.
func (c *Cockpit) RecoverMemoryDraft() (string, error) {
	edit := c.treeDraft.edit
	if edit == nil {
		return "", nil
	}
	body := edit.body
	if edit.expiry != nil {
		value := edit.expiry.text()
		if value == "" {
			value = "(clear)"
		}
		body = fmt.Sprintf("Memory: %s/%s\nExpected ID: %s\nExpected version: %d\nValid until: %s\n", edit.base.GetPath(), edit.base.GetName(), edit.base.GetId(), edit.base.GetVersion(), value)
	}
	state := paths.StateDir()
	if err := os.MkdirAll(state, 0700); err == nil {
		if path, err := writeDraftRecovery(state, body); err == nil {
			return path, nil
		}
	}
	return writeDraftRecovery("", body)
}

func writeDraftRecovery(parent, body string) (string, error) {
	dir, err := os.MkdirTemp(parent, "rafiki-memory-recovery-*")
	if err != nil {
		return "", err
	}
	file := filepath.Join(dir, "memory.txt")
	if err := os.WriteFile(file, []byte(body), 0600); err != nil {
		return "", errors.Join(err, os.RemoveAll(dir))
	}
	return file, nil
}

type treeEditorLaunch struct {
	cmd  *exec.Cmd
	done tea.ExecCallback
}

type treeEditorResult struct {
	attempt uint64
	edit    treeEdit
	changed bool
	err     error
}

type treeSaveResult struct {
	locked  bool
	attempt uint64
	fresh   *rafikiv1.MemoryRow
	failure string
}

// prepareTreeEditor owns the file until the editor's completion callback.
func prepareTreeEditor(attempt uint64, edit treeEdit) (*exec.Cmd, tea.ExecCallback, error) {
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
		result := treeEditorResult{attempt: attempt, edit: edit, err: runErr}
		body, readErr := os.ReadFile(file)
		if readErr != nil {
			// Without a readable copy in memory, leave the directory for recovery.
			result.err = errors.Join(runErr, fmt.Errorf("could not read edited body; recover files in %s: %w", dir, readErr))
		} else {
			// Some editors append one final newline even without an edit. Do
			// not normalize any other bytes, including a second added newline.
			if text := string(body); text != edit.body+"\n" {
				result.edit.body = text
			}
			result.err = errors.Join(runErr, os.RemoveAll(dir))
		}
		// Compare to the saved base, not the text handed to the editor: an
		// unchanged recovered draft can still be a change to the server row.
		result.changed = result.edit.body != edit.base.GetBody()
		return result
	}, nil
}

func (c *Cockpit) startTreeEditor(edit treeEdit) tea.Cmd {
	d := &c.treeDraft
	attempt := d.attempt + 1
	cmd, callback, err := prepareTreeEditor(attempt, edit)
	if err != nil {
		c.failTreeEdit("memory editor: " + err.Error())
		return nil
	}
	d.attempt, d.busy = attempt, true
	return func() tea.Msg { return treeEditorLaunch{cmd: cmd, done: callback} }
}

func (c *Cockpit) failTreeEdit(message string) {
	c.setNotice(message)
	if c.treeDraft.edit != nil {
		c.treeDraft.failure = message
	}
}

func (c *Cockpit) applyTreeEditor(msg treeEditorResult) tea.Cmd {
	d := &c.treeDraft
	if !d.busy || d.attempt != msg.attempt {
		return nil
	}
	d.busy = false
	redraw := c.redrawScreen()
	if msg.changed || d.edit != nil {
		d.edit = &msg.edit
	}
	if msg.err != nil {
		c.failTreeEdit("memory editor: " + msg.err.Error())
		return redraw
	}
	if !msg.changed {
		if d.edit != nil {
			c.failTreeEdit("body matches the saved version; draft retained")
		}
		return redraw
	}
	return tea.Batch(redraw, c.saveTreeEdit(msg.edit))
}

func (c *Cockpit) saveTreeEdit(edit treeEdit) tea.Cmd {
	d := &c.treeDraft
	d.edit, d.fresh, d.failure = &edit, nil, ""
	base := edit.base
	version := base.GetVersion()
	if !edit.create && (base.GetId() == "" || version <= 0) {
		c.failTreeEdit("cannot save an existing memory without its row ID and version; draft retained")
		return nil
	}
	d.attempt++
	d.busy = true
	attempt := d.attempt
	if c.tree != nil {
		c.tree.clearDetail()
	}
	var id *string
	if !edit.create {
		baseID := base.GetId()
		id = &baseID
	}
	validUntil := base.GetValidUntil()
	if edit.expiry != nil {
		validUntil = edit.expiry.value
	}
	client := c.client
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		r := treeSaveResult{attempt: attempt}
		_, err := client.PutMemoryGuarded(ctx, connect.NewRequest(&rafikiv1.PutMemoryRequest{
			Path: base.GetPath(), Name: base.GetName(), Body: edit.body,
			MetaJson: base.GetMetaJson(), ValidUntil: validUntil, ExpectVersion: &version, ExpectMemoryId: id,
		}))
		if err == nil {
			return r
		}
		if connect.CodeOf(err) == connect.CodeUnimplemented {
			r.failure = "upgrade the daemon to save this memory safely; draft retained"
			return r
		}
		if rpcreason.Reason(err) == protocol.ErrMemoryPendingLocked {
			r.locked = true
			r.failure = "memory has a pending change; review it with P before saving again; draft retained"
			return r
		}
		r.failure = trimRPCError(err)
		if connect.CodeOf(err) == connect.CodeFailedPrecondition {
			fresh, readErr := client.GetMemory(ctx, connect.NewRequest(&rafikiv1.GetMemoryRequest{Path: base.GetPath(), Name: base.GetName()}))
			if readErr != nil {
				r.failure += "; reload failed: " + trimRPCError(readErr)
			} else if r.fresh = fresh.Msg.GetMemory(); r.fresh == nil {
				r.failure += "; reload returned no memory"
			}
		}
		return r
	}
}

func (c *Cockpit) applyTreeSave(msg treeSaveResult) tea.Cmd {
	d := &c.treeDraft
	if !d.busy || d.attempt != msg.attempt {
		return nil
	}
	d.busy = false
	if msg.failure != "" {
		d.fresh = msg.fresh
		c.failTreeEdit(msg.failure)
		if msg.locked && c.tree != nil && (c.tree.panel == nil || !c.tree.panel.writing) {
			return c.refreshMemoryPending(false)
		}
		return nil
	}
	d.clear()
	c.setNotice("memory saved")
	if c.tree != nil {
		return c.treeReadCmd(c.tree.refresh())
	}
	return nil
}

func (c *Cockpit) answerTreeConflict(answer string) tea.Cmd {
	d := &c.treeDraft
	fresh := d.fresh
	switch answer {
	case "o", "e":
		edit := treeEdit{base: fresh, body: d.edit.body, expiry: d.edit.expiry}
		if edit.expiry != nil {
			edit.body = fresh.GetBody()
		}
		d.edit, d.fresh = &edit, nil
		if answer == "o" {
			return c.saveTreeEdit(edit)
		}
		return c.reopenTreeEdit(edit)
	case "r":
		d.clear()
		// Show the already loaded row without another write or GetMemory.
		c.tree.opened = fresh
		c.tree.detailTop = 0
	case "esc":
		d.fresh = nil
		c.setNotice("conflict dismissed; draft retained")
	}
	return nil
}

func (c *Cockpit) reopenTreeEdit(edit treeEdit) tea.Cmd {
	if edit.expiry != nil {
		return c.promptTreeExpiry(edit.base, edit.expiry.text())
	}
	return c.startTreeEditor(edit)
}

func (c *Cockpit) promptTreeExpiry(base *rafikiv1.MemoryRow, value string) tea.Cmd {
	cmd := c.promptTree("expiry", "Expiry RFC3339 (blank clears): ", value)
	c.treePrompt.base = base
	return cmd
}

func (c *Cockpit) submitTreeExpiry(p *treePrompt) tea.Cmd {
	expiry := &treeExpiry{}
	if input := strings.TrimSpace(p.input.Value()); input != "" {
		at, err := time.Parse(time.RFC3339Nano, input)
		if err != nil {
			c.treePrompt = p
			c.setNotice("enter an RFC3339 timestamp with a time zone, or leave it blank to clear")
			return nil
		}
		expiry.value = timestamppb.New(at)
		if err := expiry.value.CheckValid(); err != nil {
			c.treePrompt = p
			c.setNotice("expiry is outside the supported timestamp range")
			return nil
		}
	}
	return c.saveTreeEdit(treeEdit{base: p.base, body: p.base.GetBody(), expiry: expiry})
}
