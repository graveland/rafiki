// SPDX-License-Identifier: Apache-2.0

package tui

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	tea "charm.land/bubbletea/v2"
	"connectrpc.com/connect"
	"github.com/multigres/testkit/assert"
	"google.golang.org/protobuf/types/known/timestamppb"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
)

func (s *treeTestControl) PutMemoryGuarded(_ context.Context, req *connect.Request[rafikiv1.PutMemoryRequest]) (*connect.Response[rafikiv1.PutMemoryResponse], error) {
	return s.saveMemory(req.Msg)
}

func (s *treeTestControl) CreateMemory(_ context.Context, req *connect.Request[rafikiv1.PutMemoryRequest]) (*connect.Response[rafikiv1.PutMemoryResponse], error) {
	return s.saveMemory(req.Msg)
}

func (s *treeTestControl) saveMemory(req *rafikiv1.PutMemoryRequest) (*connect.Response[rafikiv1.PutMemoryResponse], error) {
	s.put = append(s.put, req)
	if s.cas && s.fresh != nil {
		if req.GetExpectVersion() != s.fresh.GetVersion() || (req.ExpectMemoryId != nil && req.GetExpectMemoryId() != s.fresh.GetId()) {
			return nil, connect.NewError(connect.CodeFailedPrecondition, errors.New("memory changed"))
		}
		s.fresh.Body, s.fresh.MetaJson, s.fresh.ValidUntil = req.GetBody(), req.GetMetaJson(), req.GetValidUntil()
	}
	if s.putErr != nil {
		return nil, s.putErr
	}
	if s.conflict && len(s.put) == 1 {
		return nil, connect.NewError(connect.CodeFailedPrecondition, errors.New("version changed"))
	}
	return connect.NewResponse(&rafikiv1.PutMemoryResponse{}), nil
}

func (s *treeTestControl) GetMemory(context.Context, *connect.Request[rafikiv1.GetMemoryRequest]) (*connect.Response[rafikiv1.GetMemoryResponse], error) {
	s.gets++
	if s.getErr != nil {
		return nil, s.getErr
	}
	return connect.NewResponse(&rafikiv1.GetMemoryResponse{Memory: s.fresh}), nil
}

func treeEditorScript(t *testing.T) {
	t.Helper()
	writeTreeEditorScript(t, `printf 'edited\n' > "$1"`)
}

func writeTreeEditorScript(t *testing.T, script string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "editor")
	assert.NewAborting(t).NoError(os.WriteFile(path, []byte("#!/bin/sh\n"+script+"\n"), 0700), "write editor")
	t.Setenv("VISUAL", "")
	t.Setenv("EDITOR", path)
}

func runTestTreeEditor(t *testing.T, base *rafikiv1.MemoryRow, body string) treeEditorResult {
	t.Helper()
	ck := assert.NewAborting(t)
	cmd, callback, err := prepareTreeEditor(1, treeEdit{base: base, body: body})
	ck.NoError(err, "prepare local editor")
	return completeTestTreeEditor(t, treeEditorLaunch{cmd: cmd, done: callback})
}

func completeTestTreeEditor(t *testing.T, launch treeEditorLaunch) treeEditorResult {
	t.Helper()
	ck := assert.NewAborting(t)
	cmd := launch.cmd
	file := cmd.Args[len(cmd.Args)-1]
	info, err := os.Stat(file)
	ck.NoError(err, "body file exists before editing")
	ck.Eq(os.FileMode(0600), info.Mode().Perm(), "private body file")
	result := launch.done(cmd.Run()).(treeEditorResult)
	_, err = os.Stat(filepath.Dir(file))
	ck.True(os.IsNotExist(err), "temporary directory removed by callback")
	return result
}

func TestTreeBrowserEditorTempFileRemoved(t *testing.T) {
	treeEditorScript(t)
	result := runTestTreeEditor(t, &rafikiv1.MemoryRow{}, "old")
	ck := assert.NewCollecting(t)
	ck.NoError(result.err, "editor callback")
	ck.Eq("edited\n", result.edit.body, "callback returned file contents")
}

func treeEditFixture(t *testing.T, conflict bool) (*Cockpit, *treeTestControl, *rafikiv1.MemoryRow) {
	t.Helper()
	row := &rafikiv1.MemoryRow{Id: "a", Path: "work", Name: "a", Version: 4, Body: "old", MetaJson: `{"key":true}`, ValidUntil: timestamppb.New(time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC))}
	s := &treeTestControl{conflict: conflict, paths: []*rafikiv1.MemoryPath{{Path: "work", Memories: 1}}, rows: []*rafikiv1.MemoryRow{row}, fresh: row}
	c := openTreeTestCockpit(t, s)
	c.Update(treeKey(c, 'l')())
	treeKey(c, 'j')
	c.Update(treeKey(c, tea.KeyEnter)())
	return c, s, row
}

func TestTreeBrowserEditSendsExpectVersion(t *testing.T) {
	ck := assert.NewCollecting(t)
	treeEditorScript(t)
	c, s, row := treeEditFixture(t, false)
	ck.StrContains(c.View().Content, "Version: 4", "version was displayed before editing")
	launch := treeKey(c, 'e')
	ck.Require().NotNil(launch, "editor command starts")
	ck.True(c.treeDraft.busy, "editor owns the screen until its callback")
	completed := completeTestTreeEditor(t, launch().(treeEditorLaunch))
	_, cmd := c.Update(completed)
	batch, ok := cmd().(tea.BatchMsg)
	ck.Require().True(ok, "editor return batches redraw and save")
	ck.Require().Eq(2, len(batch), "both redraw and write are scheduled")
	ck.EqDeep(tea.ClearScreen(), batch[0](), "uses full redraw on editor return")
	c.Update(batch[1]())
	ck.Require().Eq(1, len(s.put), "one PutMemory")
	p := s.put[0]
	ck.Require().NotNil(p.ExpectVersion, "version explicitly present")
	ck.Eq(int64(4), p.GetExpectVersion(), "uses displayed version")
	ck.Eq("edited\n", p.GetBody(), "edited text sent")
	ck.Eq(row.GetMetaJson(), p.GetMetaJson(), "metadata preserved")
	ck.Eq(row.GetValidUntil().AsTime(), p.GetValidUntil().AsTime(), "expiry preserved")
}

func TestTreeBrowserEditConflictOffersChoices(t *testing.T) {
	for _, answer := range []rune{'o', 'r', 'e'} {
		t.Run(string(answer), func(t *testing.T) {
			ck := assert.NewCollecting(t)
			writeTreeEditorScript(t, "exit 0")
			c, s, row := treeEditFixture(t, true)
			s.fresh = &rafikiv1.MemoryRow{Id: "a", Path: "work", Name: "a", Version: 5, Body: "newer", MetaJson: `{"new":true}`}
			c.Update(c.saveTreeEdit(treeEdit{base: row, body: "draft"})())
			ck.StrContains(c.View().Content, "o overwrite / r reload / e edit again", "stale version asks for a choice")
			ck.Eq(1, len(s.put), "only the first write before answering")
			cmd := treeKey(c, answer)
			switch answer {
			case 'o':
				ck.Require().NotNil(cmd, "overwrite issues request")
				c.Update(cmd())
				ck.Require().Eq(2, len(s.put), "one overwrite")
				ck.Eq(int64(5), s.put[1].GetExpectVersion(), "fresh version")
				ck.Eq("draft", s.put[1].GetBody(), "operator edits preserved")
				ck.Eq(s.fresh.GetMetaJson(), s.put[1].GetMetaJson(), "fresh meta preserved")
			case 'r':
				ck.Nil(cmd, "reload writes nothing")
				ck.StrContains(c.View().Content, "newer", "fresh body displayed")
				ck.Eq(1, len(s.put), "no write after reload")
				ck.Eq(2, s.gets, "one open and one conflict read; reload does not read again")
				ck.Nil(c.treeDraft.edit, "reload explicitly discards the draft")
			case 'e':
				ck.Require().NotNil(cmd, "edit again opens editor")
				ck.True(c.treeDraft.busy, "editor takes ownership")
				ck.Eq(1, len(s.put), "no write before editing again")
				launch := cmd().(treeEditorLaunch)
				contents, err := os.ReadFile(launch.cmd.Args[len(launch.cmd.Args)-1])
				ck.NoError(err, "read editor input")
				ck.Eq("draft", string(contents), "editor reopens on the unsaved draft")
				completed := completeTestTreeEditor(t, launch)
				ck.Eq(int64(5), completed.edit.base.GetVersion(), "edit again uses fresh version")
				_, cmd := c.Update(completed)
				batch, ok := cmd().(tea.BatchMsg)
				ck.Require().True(ok, "unchanged editor buffer still differs from server body")
				c.Update(batch[1]())
				ck.Require().Eq(2, len(s.put), "unchanged draft is saved")
				ck.Eq(int64(5), s.put[1].GetExpectVersion(), "edit-again save carries fresh guard")
				ck.Eq("draft", s.put[1].GetBody(), "original draft sent")
				ck.Nil(c.treeDraft.edit, "success clears the draft")
			}
		})
	}
}

func TestTreeBrowserNewSendsExplicitZeroVersion(t *testing.T) {
	ck := assert.NewCollecting(t)
	treeEditorScript(t)
	s := &treeTestControl{paths: []*rafikiv1.MemoryPath{{Path: "work"}}}
	c := openTreeTestCockpit(t, s)
	treeKey(c, 'n')
	c.Update(tea.PasteMsg{Content: "new-name"})
	launch := treeKey(c, tea.KeyEnter)
	ck.Require().NotNil(launch, "new memory opens an editor")
	completed := completeTestTreeEditor(t, launch().(treeEditorLaunch))
	_, cmd := c.Update(completed)
	batch := cmd().(tea.BatchMsg)
	c.Update(batch[1]())
	ck.Require().Eq(1, len(s.put), "one PutMemory")
	ck.Require().NotNil(s.put[0].ExpectVersion, "create-only guard is present")
	ck.Eq(int64(0), *s.put[0].ExpectVersion, "new memory requires absence")
	ck.Nil(s.put[0].ExpectMemoryId, "new memory has no prior incarnation")
	ck.Eq("work", s.put[0].GetPath(), "selected path")
	ck.Eq("new-name", s.put[0].GetName(), "name from modal paste")
	ck.Eq("", c.ta.Value(), "modal paste never reaches agent input")
}

func assertTreeDraftReopens(t *testing.T, c *Cockpit, body string, version int64) treeEditorResult {
	t.Helper()
	ck := assert.NewAborting(t)
	writeTreeEditorScript(t, "exit 0")
	cmd := treeKey(c, 'e')
	ck.NotNil(cmd, "e reopens the retained draft")
	launch := cmd().(treeEditorLaunch)
	text, err := os.ReadFile(launch.cmd.Args[len(launch.cmd.Args)-1])
	ck.NoError(err, "read editor buffer")
	ck.Eq(body, string(text), "original typed bytes in the editor")
	result := completeTestTreeEditor(t, launch)
	ck.Eq(version, result.edit.base.GetVersion(), "draft keeps its CAS base")
	return result
}

func TestTreeBrowserSaveFailuresRetainDraft(t *testing.T) {
	for _, tt := range []struct {
		name            string
		code            connect.Code
		message         string
		create, deleted bool
	}{
		{"name already exists", connect.CodeAlreadyExists, "memory already exists", true, false},
		{"body too large", connect.CodeInvalidArgument, "memory body exceeds 16 KiB", false, false},
		{"invalid write path", connect.CodeInvalidArgument, "invalid write path", false, false},
		{"timeout", connect.CodeDeadlineExceeded, "deadline exceeded", false, false},
		{"daemon unavailable", connect.CodeUnavailable, "daemon unavailable", false, false},
		{"deleted since edit", connect.CodeFailedPrecondition, "version changed", false, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ck := assert.NewCollecting(t)
			c, s, base := treeEditFixture(t, false)
			body := "user's unsaved text\n"
			if tt.message == "memory body exceeds 16 KiB" {
				body = strings.Repeat("x", 16385)
			}
			if tt.create {
				base = &rafikiv1.MemoryRow{Path: "work", Name: "a"}
			}
			s.putErr = connect.NewError(tt.code, errors.New(tt.message))
			if tt.deleted {
				s.getErr = connect.NewError(connect.CodeNotFound, errors.New("memory missing"))
			}
			_, next := c.Update(c.saveTreeEdit(treeEdit{base: base, body: body, create: tt.create})())
			ck.Nil(next, "no automatic save retry")
			ck.False(c.treeDraft.busy, "save error releases busy state")
			ck.StrContains(c.View().Content, tt.message, "server error shown")
			if tt.deleted {
				ck.StrContains(c.View().Content, "reload failed: memory missing", "conflict read error shown")
			}
			ck.StrContains(c.View().Content, "Unsaved draft: e reopen", "recovery offered")
			ck.Nil(treeKey(c, 'n'), "cannot replace a retained draft with a new edit")
			assertTreeDraftReopens(t, c, body, base.GetVersion())
			ck.Eq(1, len(s.put), "no write before handling the second editor result")
		})
	}
}

func TestTreeBrowserEscapeConflictKeepsDraft(t *testing.T) {
	ck := assert.NewCollecting(t)
	c, s, base := treeEditFixture(t, true)
	s.fresh = &rafikiv1.MemoryRow{Id: "a", Path: "work", Name: "a", Version: 5, Body: "newer"}
	c.Update(c.saveTreeEdit(treeEdit{base: base, body: "draft"})())
	ck.Nil(treeKey(c, tea.KeyEscape), "esc dismisses conflict without saving")
	ck.NotNil(c.tree, "esc stays in browser while dismissing conflict")
	ck.Nil(c.treeDraft.fresh, "conflict ask dismissed")
	ck.Eq(1, len(s.put), "no overwrite without consent")
	assertTreeDraftReopens(t, c, "draft", 4)
}

func TestTreeBrowserEditorFailuresKeepDraftAndCleanUp(t *testing.T) {
	for _, missing := range []bool{false, true} {
		name := "nonzero after writing"
		if missing {
			name = "missing executable"
		}
		t.Run(name, func(t *testing.T) {
			ck := assert.NewCollecting(t)
			c, s, base := treeEditFixture(t, false)
			body := "edited before error\n"
			if missing {
				t.Setenv("VISUAL", "")
				t.Setenv("EDITOR", filepath.Join(t.TempDir(), "missing"))
				c.treeDraft.edit = &treeEdit{base: base, body: body}
			} else {
				writeTreeEditorScript(t, `printf 'edited before error\n' > "$1"; exit 7`)
			}
			launch := treeKey(c, 'e')().(treeEditorLaunch)
			result := completeTestTreeEditor(t, launch)
			ck.NotNil(result.err, "editor error delivered to callback")
			_, redraw := c.Update(result)
			ck.EqDeep(tea.ClearScreen(), redraw(), "redraw even on editor error")
			ck.StrContains(c.View().Content, "memory editor:", "editor error shown")
			ck.False(c.treeDraft.busy, "failure releases busy state")
			ck.Eq(0, len(s.put), "failed editor never writes to server")
			assertTreeDraftReopens(t, c, body, 4)
		})
	}
}

func TestTreeBrowserExactTrailingNewline(t *testing.T) {
	for _, tt := range []struct {
		label, suffix string
		wantWrites    int
	}{
		{"one", `\n`, 0}, {"two", `\n\n`, 1}, {"text and newline", `more\n`, 1},
	} {
		t.Run(tt.label, func(t *testing.T) {
			ck := assert.NewCollecting(t)
			writeTreeEditorScript(t, `printf '`+tt.suffix+`' >> "$1"`)
			c, s, _ := treeEditFixture(t, false)
			_, cmd := c.Update(completeTestTreeEditor(t, treeKey(c, 'e')().(treeEditorLaunch)))
			if batch, ok := cmd().(tea.BatchMsg); ok {
				c.Update(batch[1]())
			}
			ck.Eq(tt.wantWrites, len(s.put), "only one added newline is unchanged")
			if tt.wantWrites != 0 {
				ck.Require().Eq(1, len(s.put), "one write")
				ck.Eq("old"+strings.ReplaceAll(tt.suffix, `\n`, "\n"), s.put[0].GetBody(), "other edits are byte-exact")
			}
		})
	}
}

func TestTreeBrowserCloseDuringEditAndFailedSaveRetainsDraft(t *testing.T) {
	ck := assert.NewCollecting(t)
	treeEditorScript(t)
	c, s, _ := treeEditFixture(t, false)
	launch := treeKey(c, 'e')().(treeEditorLaunch)
	treeKey(c, tea.KeyEscape)
	ck.Nil(c.tree, "can close while editor is starting")
	_, cmd := c.Update(completeTestTreeEditor(t, launch))
	batch, ok := cmd().(tea.BatchMsg)
	ck.Require().True(ok, "editor result survives close and schedules one save")
	s.putErr = connect.NewError(connect.CodeUnavailable, errors.New("offline"))
	c.Update(batch[1]())
	ck.Nil(c.tree, "failure does not reopen the browser")
	ck.Require().NotNil(c.treeDraft.edit, "draft retained while closed")
	ck.Eq("edited\n", c.treeDraft.edit.body, "closed browser retains typed bytes")
	for range 2 {
		_, cmd := c.Update(tea.KeyPressMsg{Code: 'c', Mod: tea.ModCtrl})
		ck.Nil(cmd, "quit cannot drop a draft")
	}
	ck.False(c.quitting, "quit blocked while a draft is retained")
	_, open := c.Update(tea.KeyPressMsg{Code: 'z', Mod: tea.ModCtrl})
	c.Update(treeOpenRead(open))
	ck.StrContains(c.View().Content, "Unsaved draft: e reopen", "reopen shows how to recover")
	result := assertTreeDraftReopens(t, c, "edited\n", 4)
	_, cmd = c.Update(result)
	batch = cmd().(tea.BatchMsg)
	c.Update(batch[1]()) // Fail again, then explicitly discard.
	treeKey(c, 'q')
	ck.StrContains(c.View().Content, "Discard the unsaved memory draft? y/n", "discard asks")
	treeKey(c, 'n')
	ck.NotNil(c.treeDraft.edit, "declining discard keeps the draft")
	treeKey(c, 'q')
	treeKey(c, 'y')
	ck.Nil(c.treeDraft.edit, "confirmed discard drops draft")
}

func TestTreeBrowserDropsStaleEditorAndSaveResults(t *testing.T) {
	ck := assert.NewCollecting(t)
	c, _, base := treeEditFixture(t, false)
	_ = c.saveTreeEdit(treeEdit{base: base, body: "current"})
	stale := c.treeDraft.attempt - 1
	_, cmd := c.Update(treeEditorResult{attempt: stale, edit: treeEdit{base: base, body: "stale"}, changed: true})
	ck.Nil(cmd, "stale editor cannot schedule a write")
	_, cmd = c.Update(treeSaveResult{attempt: stale})
	ck.Nil(cmd, "stale success cannot schedule a refresh")
	ck.True(c.treeDraft.busy, "stale replies cannot release the active attempt")
	ck.Require().NotNil(c.treeDraft.edit, "no stale success may clear current draft")
	ck.Eq("current", c.treeDraft.edit.body, "no stale editor may replace current draft")
}

func TestTreeBrowserEventFeedCloseKeepsDraft(t *testing.T) {
	for _, rail := range []bool{false, true} {
		ck := assert.NewCollecting(t)
		c, _, base := treeEditFixture(t, false)
		c.treeDraft.edit = &treeEdit{base: base, body: "unsaved"}
		ch, wait := c.focusCh, waitForEvent
		if rail {
			ch, wait = c.railCh, waitForRailEvent
		}
		close(ch)
		msg := wait(ch)()
		closed, ok := msg.(eventFeedClosedMsg)
		ck.Require().True(ok, "waiter returns no Bubble Tea QuitMsg")
		ck.Eq(rail, closed.rail, "closed feed named correctly")
		_, next := c.Update(msg)
		ck.Nil(next, "closed channel is not rearmed")
		ck.False(c.quitting, "no cockpit shutdown")
		ck.Require().NotNil(c.treeDraft.edit, "draft retained")
		ck.Eq("unsaved", c.treeDraft.edit.body, "no draft bytes lost")
		ck.StrContains(c.View().Content, "event feed closed", "feed notice visible")
	}
}

func TestTreeBrowserRecoversDraftOnProgramReturn(t *testing.T) {
	ck := assert.NewCollecting(t)
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	c, _, base := treeEditFixture(t, false)
	c.treeDraft.edit = &treeEdit{base: base, body: "retain exact bytes\n\n"}
	treeKey(c, tea.KeyEscape)
	path, err := c.RecoverMemoryDraft()
	ck.Require().NoError(err, "persist a draft after the browser is closed")
	data, err := os.ReadFile(path)
	ck.NoError(err, "read the recovery file")
	ck.Eq("retain exact bytes\n\n", string(data), "byte-exact draft")
	file, err := os.Stat(path)
	ck.Require().NoError(err, "stat file")
	ck.Eq(os.FileMode(0600), file.Mode().Perm(), "private file")
	dir, err := os.Stat(filepath.Dir(path))
	ck.Require().NoError(err, "stat directory")
	ck.Eq(os.FileMode(0700), dir.Mode().Perm(), "private directory")
	ck.NotNil(c.treeDraft.edit, "copy does not discard retained draft")
}

func TestTreeBrowserUnreadableEditorBodyKeepsRecoveryDirectory(t *testing.T) {
	ck := assert.NewCollecting(t)
	writeTreeEditorScript(t, `printf 'unread body\n' > "$1.recovery"; rm "$1"`)
	c, s, base := treeEditFixture(t, false)
	c.treeDraft.edit = &treeEdit{base: base, body: "previous draft"}
	launch := treeKey(c, 'e')().(treeEditorLaunch)
	file := launch.cmd.Args[len(launch.cmd.Args)-1]
	dir := filepath.Dir(file)
	t.Cleanup(func() { ck.NoError(os.RemoveAll(dir), "remove test recovery directory") })
	_, redraw := c.Update(launch.done(launch.cmd.Run()))
	ck.NotNil(redraw, "failed recovery still redraws")
	contents, err := os.ReadFile(file + ".recovery")
	ck.NoError(err, "private editor directory was kept for recovery")
	ck.Eq("unread body\n", string(contents), "editor bytes still recoverable")
	ck.StrContains(c.notice, dir, "notice names recovery directory")
	ck.Eq(0, len(s.put), "read error did not submit a save")
	ck.False(c.treeDraft.busy, "released editor busy state")
	assertTreeDraftReopens(t, c, "previous draft", 4)
}

func TestTreeBrowserEditAgainIgnoresOneAddedNewline(t *testing.T) {
	ck := assert.NewCollecting(t)
	writeTreeEditorScript(t, `printf '\n' >> "$1"`)
	c, s, base := treeEditFixture(t, true)
	s.fresh = &rafikiv1.MemoryRow{Id: "a", Path: "work", Name: "a", Version: 5, Body: "newer"}
	c.Update(c.saveTreeEdit(treeEdit{base: base, body: "draft"})())
	_, cmd := c.Update(completeTestTreeEditor(t, treeKey(c, 'e')().(treeEditorLaunch)))
	batch, ok := cmd().(tea.BatchMsg)
	ck.Require().True(ok, "draft still differs from the new server base")
	c.Update(batch[1]())
	ck.Require().Eq(2, len(s.put), "one retry after the explicit edit-again choice")
	ck.Eq("draft", s.put[1].GetBody(), "ignore exactly the newline added to the editor input")
	ck.Eq(int64(5), s.put[1].GetExpectVersion(), "fresh base guard")
}

func TestTreeBrowserDraftFooterKeepsRegularKeyHints(t *testing.T) {
	ck := assert.NewCollecting(t)
	c, _, base := treeEditFixture(t, false)
	c.treeDraft.edit = &treeEdit{base: base, body: "draft"}
	view := c.View().Content
	for _, hint := range []string{"e reopen / q discard", "work/a", "Enter open", "d delete", "D subtree", "X delete marked", "f filter"} {
		ck.StrContains(view, hint, "initial view names the available controls")
	}
}
