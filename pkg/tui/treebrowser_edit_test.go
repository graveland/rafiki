// SPDX-License-Identifier: Apache-2.0

package tui

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	tea "charm.land/bubbletea/v2"
	"connectrpc.com/connect"
	"github.com/multigres/testkit/assert"
	"google.golang.org/protobuf/types/known/timestamppb"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
)

func (s *treeTestControl) PutMemory(_ context.Context, req *connect.Request[rafikiv1.PutMemoryRequest]) (*connect.Response[rafikiv1.PutMemoryResponse], error) {
	s.put = append(s.put, req.Msg)
	if s.conflict && len(s.put) == 1 {
		return nil, connect.NewError(connect.CodeFailedPrecondition, errors.New("version changed"))
	}
	return connect.NewResponse(&rafikiv1.PutMemoryResponse{}), nil
}

func (s *treeTestControl) GetMemory(context.Context, *connect.Request[rafikiv1.GetMemoryRequest]) (*connect.Response[rafikiv1.GetMemoryResponse], error) {
	return connect.NewResponse(&rafikiv1.GetMemoryResponse{Memory: s.fresh}), nil
}

func treeEditorScript(t *testing.T) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "editor")
	assert.NewAborting(t).NoError(os.WriteFile(path, []byte("#!/bin/sh\nprintf 'edited\\n' > \"$1\"\n"), 0700), "write editor")
	t.Setenv("VISUAL", "")
	t.Setenv("EDITOR", path)
}

func runTestTreeEditor(t *testing.T, b *treeBrowser, base *rafikiv1.MemoryRow, body string) treeEditorResult {
	t.Helper()
	ck := assert.NewAborting(t)
	cmd, callback, err := prepareTreeEditor(b, treeEdit{base: base, body: body})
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
	ck.NoError(result.err, "edit callback")
	ck.True(result.changed, "callback detected edited body")
	ck.Eq("edited\n", result.edit.body, "callback returned file contents")
	_, err = os.Stat(filepath.Dir(file))
	ck.True(os.IsNotExist(err), "temporary directory removed by callback")
	return result
}

func TestTreeBrowserEditorTempFileRemoved(t *testing.T) {
	treeEditorScript(t)
	runTestTreeEditor(t, newTreeBrowser(), &rafikiv1.MemoryRow{}, "old")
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
	ck.True(c.treeBusy, "editor owns the screen until its callback")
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
			treeEditorScript(t)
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
			case 'e':
				ck.Require().NotNil(cmd, "edit again opens editor")
				ck.True(c.treeBusy, "editor takes ownership")
				ck.Eq(1, len(s.put), "no write before editing again")
				launch := cmd().(treeEditorLaunch)
				contents, err := os.ReadFile(launch.cmd.Args[len(launch.cmd.Args)-1])
				ck.NoError(err, "read editor input")
				ck.Eq("draft", string(contents), "editor reopens on the unsaved draft")
				completed := completeTestTreeEditor(t, launch)
				ck.Eq(int64(5), completed.edit.base.GetVersion(), "edit again uses fresh version")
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
	ck.Eq("work", s.put[0].GetPath(), "selected path")
	ck.Eq("new-name", s.put[0].GetName(), "name from modal paste")
	ck.Eq("", c.ta.Value(), "modal paste never reaches agent input")
}
