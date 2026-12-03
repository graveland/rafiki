// SPDX-License-Identifier: Apache-2.0

package tui

import (
	"context"
	"fmt"
	"strings"
	"testing"

	tea "charm.land/bubbletea/v2"
	"connectrpc.com/connect"
	"github.com/multigres/testkit/assert"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
)

type treeTaskTestControl struct {
	treeTestControl
	listCalls               []*rafikiv1.ListTasksRequest
	dropCalls               []*rafikiv1.DropTaskRequest
	releaseCalls            []*rafikiv1.ReleaseTaskRequest
	first, second, frontier []*rafikiv1.TaskRow
}

const treeTestLedger = "project.deep.ledger"

func treeTaskRow(ref, status string) *rafikiv1.TaskRow {
	return &rafikiv1.TaskRow{Scope: treeTestLedger, Handle: ref, Name: "task-" + ref, Status: status}
}

func (s *treeTaskTestControl) ListLedgers(context.Context, *connect.Request[rafikiv1.ListLedgersRequest]) (*connect.Response[rafikiv1.ListLedgersResponse], error) {
	return connect.NewResponse(&rafikiv1.ListLedgersResponse{Ledgers: []*rafikiv1.LedgerRow{{Scope: treeTestLedger, Counts: map[string]int32{"in_progress": 3, "blocked": 2, "completed": 41}}}}), nil
}

func (s *treeTaskTestControl) ListTasks(_ context.Context, req *connect.Request[rafikiv1.ListTasksRequest]) (*connect.Response[rafikiv1.ListTasksResponse], error) {
	s.listCalls = append(s.listCalls, req.Msg)
	r := &rafikiv1.ListTasksResponse{Tasks: s.second}
	if req.Msg.GetPageToken() == "" {
		r.Tasks = s.first
		if s.second != nil {
			r.NextPageToken = "after-first"
		}
	}
	return connect.NewResponse(r), nil
}

func (s *treeTaskTestControl) TaskFrontier(context.Context, *connect.Request[rafikiv1.TaskFrontierRequest]) (*connect.Response[rafikiv1.TaskFrontierResponse], error) {
	return connect.NewResponse(&rafikiv1.TaskFrontierResponse{Tasks: s.frontier}), nil
}

func (s *treeTaskTestControl) DropTask(_ context.Context, req *connect.Request[rafikiv1.DropTaskRequest]) (*connect.Response[rafikiv1.DropTaskResponse], error) {
	s.dropCalls = append(s.dropCalls, req.Msg)
	return connect.NewResponse(&rafikiv1.DropTaskResponse{}), nil
}

func (s *treeTaskTestControl) ReleaseTask(_ context.Context, req *connect.Request[rafikiv1.ReleaseTaskRequest]) (*connect.Response[rafikiv1.ReleaseTaskResponse], error) {
	s.releaseCalls = append(s.releaseCalls, req.Msg)
	return connect.NewResponse(&rafikiv1.ReleaseTaskResponse{}), nil
}

func openTreeTaskTest(t *testing.T, s *treeTaskTestControl) *Cockpit {
	t.Helper()
	s.paths = []*rafikiv1.MemoryPath{{Path: "project", Tasks: 46}, {Path: "project.deep", Tasks: 46}, {Path: treeTestLedger, Tasks: 46}}
	c := newTreeTestCockpit(t, s)
	_, open := c.Update(tea.KeyPressMsg{Code: 'z', Mod: tea.ModCtrl})
	runTreeTestCmd(c, func() tea.Msg { return treeOpenRead(open) })
	ck := assert.NewAborting(t)
	for _, path := range []string{"project", "project.deep", treeTestLedger} {
		ck.Eq(path, c.tree.current().path)
		runTreeTestCmd(c, treeKey(c, 'l'))
		if path != treeTestLedger {
			ck.Nil(treeKey(c, 'j'))
		}
	}
	ck.Len(s.pathCalls, 4, "one composite request per root and path open")
	ck.Len(s.listCalls, 1, "subtree aggregates do not make intermediate paths exact ledgers")
	ck.Eq(treeTestLedger, s.listCalls[0].GetLedger())
	ck.Eq(int32(200), s.listCalls[0].GetLimit())
	return c
}

func runTreeTestCmd(c *Cockpit, cmd tea.Cmd) {
	if cmd == nil {
		return
	}
	switch msg := cmd().(type) {
	case tea.BatchMsg:
		for _, part := range msg {
			runTreeTestCmd(c, part)
		}
	default:
		_, next := c.Update(msg)
		runTreeTestCmd(c, next)
	}
}

func TestTreeBrowserLedgerRollup(t *testing.T) {
	ck := assert.NewAborting(t)
	c := openTreeTaskTest(t, &treeTaskTestControl{})
	ck.StrContains(c.tree.rowText(c.tree.current()), "46 tasks")
	ck.StrContains(c.tree.rowText(c.tree.current()), "▶3 ⊘2 ✓41")
	ck.Eq(int64(0), c.tree.current().node.total, "task-only path has zero memories")
}

func TestTreeBrowserFrontierFirst(t *testing.T) {
	ck := assert.NewAborting(t)
	first, second := treeTaskRow("1", "pending"), treeTaskRow("2", "pending")
	s := &treeTaskTestControl{first: []*rafikiv1.TaskRow{first, second}, frontier: []*rafikiv1.TaskRow{second}}
	s.rows = []*rafikiv1.MemoryRow{{Id: "note", Path: treeTestLedger + ".tasks.2" + "." + "resolution", Body: "not a preview"}}
	c := openTreeTaskTest(t, s)
	runTreeTestCmd(c, treeKey(c, 'j'))
	ck.Eq("2", c.tree.current().taskRef)
	ck.True(c.tree.current().frontier)
	ck.StrContains(c.tree.rowText(c.tree.current()), "* ○ 2")
	ck.Len(s.outlines, 1)
	ck.Eq(treeTestLedger+".tasks.2", s.outlines[0].GetPath())
	ck.True(s.outlines[0].GetOmitBody())
	ck.StrContains(c.tree.detailView(80, 30), "resolution")
	ck.False(strings.Contains(c.tree.detailView(80, 30), "not a preview"))
	runTreeTestCmd(c, treeKey(c, 'j'))
	ck.Eq("1", c.tree.current().taskRef, "ordinary task tree starts in handle order")
}

func TestTreeBrowserHidesCompletedByDefault(t *testing.T) {
	ck := assert.NewAborting(t)
	complete, descendant, dropped, pending := treeTaskRow("1", "completed"), treeTaskRow("1.1", "pending"), treeTaskRow("2", "dropped"), treeTaskRow("3", "pending")
	c := openTreeTaskTest(t, &treeTaskTestControl{first: []*rafikiv1.TaskRow{complete, descendant, dropped, pending}, frontier: []*rafikiv1.TaskRow{descendant}})
	ck.Len(c.tree.rows, 4, "completed branch, frontier shortcut under it and dropped task hidden")
	ck.Eq("3", c.tree.rows[3].taskRef)
	ck.Nil(treeKey(c, 'a'))
	ck.Len(c.tree.rows, 8, "a reveals terminal subtrees and their frontier shortcuts")
}

func TestTreeBrowserDropNeedsReason(t *testing.T) {
	ck := assert.NewAborting(t)
	s := &treeTaskTestControl{first: []*rafikiv1.TaskRow{treeTaskRow("1", "pending")}}
	c := openTreeTaskTest(t, s)
	runTreeTestCmd(c, treeKey(c, 'j'))
	treeKey(c, 'x')
	c.Update(tea.PasteMsg{Content: "   "})
	ck.Nil(treeKey(c, tea.KeyEnter), "blank reason sends nothing")
	ck.Len(s.dropCalls, 0)
	treeKey(c, 'x')
	c.Update(tea.PasteMsg{Content: "obsolete"})
	cmd := treeKey(c, tea.KeyEnter)
	ck.NotNil(cmd)
	_ = cmd()
	ck.Len(s.dropCalls, 1)
	ck.Eq("obsolete", s.dropCalls[0].GetReason())
	ck.Eq("1", s.dropCalls[0].GetRef())
}

func TestTreeBrowserReleaseAsksWithAssignee(t *testing.T) {
	ck := assert.NewAborting(t)
	task := treeTaskRow("1", "in_progress")
	task.Assignee = "c_worker"
	s := &treeTaskTestControl{first: []*rafikiv1.TaskRow{task}}
	c := openTreeTaskTest(t, s)
	runTreeTestCmd(c, treeKey(c, 'j'))
	ck.Nil(treeKey(c, 'c'), "ask does not send a request")
	ck.StrContains(c.View().Content, "c_worker? y/n")
	ck.Nil(treeKey(c, 'n'))
	ck.Len(s.releaseCalls, 0)
	treeKey(c, 'c')
	changed := treeTaskRow("1", "in_progress")
	changed.Assignee = "c_replacement"
	c.tree.current().tasks.rows[0] = changed
	c.tree.rebuild()
	ck.Nil(treeKey(c, 'y'), "a changed displayed assignee requires fresh confirmation")
	ck.Len(s.releaseCalls, 0)
	treeKey(c, 'c')
	cmd := treeKey(c, 'y')
	ck.NotNil(cmd)
	_ = cmd()
	ck.Len(s.releaseCalls, 1)
	ck.Eq(treeTestLedger, s.releaseCalls[0].GetLedger())
	ck.Eq("1", s.releaseCalls[0].GetRef())
}

func TestTreeBrowserTasksUseSharedPrefetchWithoutDraining(t *testing.T) {
	ck := assert.NewAborting(t)
	s := &treeTaskTestControl{second: []*rafikiv1.TaskRow{treeTaskRow("201", "pending")}}
	for i := range 200 {
		s.first = append(s.first, treeTaskRow(fmt.Sprint(i+1), "pending"))
	}
	c := openTreeTaskTest(t, s)
	ck.Len(c.tree.rows, 203, "no load-more row")
	runTreeTestCmd(c, treeKey(c, 'j'))
	ck.Len(s.listCalls, 1, "outside shared lookahead")
	c.tree.selectLine(treeSelection{path: treeTestLedger, taskRef: "200"})
	cmd := treeKey(c, 'j')
	ck.NotNil(cmd, "clamped edge movement reads one page")
	ck.Nil(treeKey(c, 'j'), "in-flight page blocks duplicate request")
	_, next := c.Update(cmd())
	ck.Nil(next, "page completion never drains")
	ck.Len(s.listCalls, 2)
	ck.Eq("after-first", s.listCalls[1].GetPageToken())
	ck.Eq("201", c.tree.rows[203].taskRef)
}
