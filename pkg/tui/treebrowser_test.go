// SPDX-License-Identifier: Apache-2.0

package tui

import (
	"context"
	"errors"
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	tea "charm.land/bubbletea/v2"
	"connectrpc.com/connect"
	"github.com/multigres/testkit/assert"
	"google.golang.org/protobuf/types/known/timestamppb"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/gen/rafiki/v1/rafikiv1connect"
	"go.graveland.dev/rafiki/pkg/recall"
)

type treeTestControl struct {
	rafikiv1connect.UnimplementedControlHandler
	paths         []*rafikiv1.MemoryPath
	pathsErr      error
	pathErrors    map[string]error
	pathCalls     []*rafikiv1.MemoryPathsRequest
	pathPage      func(*rafikiv1.MemoryPathsRequest) *rafikiv1.MemoryPathsResponse
	rows          []*rafikiv1.MemoryRow
	actual        int64
	expected      []*int32
	deletions     int64
	bulk          [][]string
	bulkMissing   bool
	moves         []*rafikiv1.MoveMemoryRequest
	moveSource    string
	moved         int
	page          func(*rafikiv1.MemoryTreeRequest) (*rafikiv1.MemoryTreeResponse, error)
	verifies      []*rafikiv1.VerifyMemoryRequest
	outlines      []*rafikiv1.MemoryTreeRequest
	put           []*rafikiv1.PutMemoryRequest
	fresh         *rafikiv1.MemoryRow
	conflict      bool
	putErr        error
	getErr        error
	gets          int
	cas           bool
	writerHistory []*rafikiv1.GetHistoryRequest
	writerDenied  bool
	addTasks      []*rafikiv1.AddTasksRequest
	editTasks     []*rafikiv1.SetTaskContentRequest
}

func (s *treeTestControl) MemoryPaths(_ context.Context, req *connect.Request[rafikiv1.MemoryPathsRequest]) (*connect.Response[rafikiv1.MemoryPathsResponse], error) {
	s.pathCalls = append(s.pathCalls, req.Msg)
	if !req.Msg.GetChildren() || req.Msg.GetLimit() != 200 || req.Msg.GetDepth() != 0 {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("expected bounded child-node request"))
	}
	if s.pathsErr != nil {
		return nil, s.pathsErr
	}
	if err := s.pathErrors[req.Msg.GetPageToken()]; err != nil {
		return nil, err
	}
	if s.pathPage != nil {
		return connect.NewResponse(s.pathPage(req.Msg)), nil
	}
	resp := &rafikiv1.MemoryPathsResponse{}
	for _, path := range s.paths {
		if treeParent(path.GetPath()) == req.Msg.GetPrefix() {
			resp.Paths = append(resp.Paths, path)
		}
	}
	for _, row := range s.rows {
		if treeParent(row.GetPath()) == req.Msg.GetPrefix() {
			resp.Paths = append(resp.Paths, &rafikiv1.MemoryPath{Path: row.GetPath(), Memory: true, Memories: 1})
		}
	}
	return connect.NewResponse(resp), nil
}

func (s *treeTestControl) MemoryTree(_ context.Context, req *connect.Request[rafikiv1.MemoryTreeRequest]) (*connect.Response[rafikiv1.MemoryTreeResponse], error) {
	s.outlines = append(s.outlines, req.Msg)
	if s.page != nil {
		page, err := s.page(req.Msg)
		if err != nil {
			return nil, err
		}
		return connect.NewResponse(page), nil
	}
	return connect.NewResponse(&rafikiv1.MemoryTreeResponse{Memories: s.rows, FiltersApplied: req.Msg.GetExpiredOnly() || req.Msg.GetUnverifiedSince() != nil || req.Msg.GetUnreadSince() != nil || req.Msg.GetMetaJson() != ""}), nil
}

func (s *treeTestControl) DeleteMemoryTree(_ context.Context, req *connect.Request[rafikiv1.DeleteMemoryTreeRequest]) (*connect.Response[rafikiv1.DeleteMemoryTreeResponse], error) {
	s.expected = append(s.expected, req.Msg.ExpectCount)
	if req.Msg.ExpectCount == nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("expect_count required"))
	}
	if int64(*req.Msg.ExpectCount) != s.actual {
		actual := s.actual
		return connect.NewResponse(&rafikiv1.DeleteMemoryTreeResponse{ActualCount: &actual}), nil
	}
	s.deletions += s.actual
	return connect.NewResponse(&rafikiv1.DeleteMemoryTreeResponse{Deleted: *req.Msg.ExpectCount}), nil
}

func (s *treeTestControl) DeleteMemories(_ context.Context, req *connect.Request[rafikiv1.DeleteMemoriesRequest]) (*connect.Response[rafikiv1.DeleteMemoriesResponse], error) {
	s.bulk = append(s.bulk, req.Msg.GetIds())
	count := int32(len(req.Msg.GetIds()))
	if s.bulkMissing {
		count = 0
	}
	return connect.NewResponse(&rafikiv1.DeleteMemoriesResponse{Deleted: count}), nil
}

func openTreeTestCockpit(t *testing.T, control *treeTestControl) *Cockpit {
	t.Helper()
	c := newTreeTestCockpit(t, control)
	_, cmd := c.Update(tea.KeyPressMsg{Code: 'z', Mod: tea.ModCtrl})
	assert.NewAborting(t).NotNil(cmd, "memory toggle requests paths")
	c.Update(treeOpenRead(cmd))
	assert.NewAborting(t).NotNil(c.tree, "memory toggle opens the browser")
	return c
}

func newTreeTestCockpit(t *testing.T, control rafikiv1connect.ControlHandler) *Cockpit {
	t.Helper()
	_, handler := rafikiv1connect.NewControlHandler(control)
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	c := NewCockpit(Options{BaseURL: server.URL})
	t.Cleanup(c.StopTreeWatch)
	c.Update(tea.WindowSizeMsg{Width: 100, Height: 28})
	return c
}

// Existing snapshot tests execute only the root read. The live tests drive
// the second command through the real server stream.
func treeOpenRead(cmd tea.Cmd) tea.Msg { return cmd().(tea.BatchMsg)[0]() }

func treeKey(c *Cockpit, code rune) tea.Cmd {
	msg := tea.KeyPressMsg{Code: code}
	if code >= ' ' && code <= '~' {
		msg.Text = string(code)
	}
	_, cmd := c.Update(msg)
	return cmd
}

func TestTreeBrowserBuildsNodesFromPaths(t *testing.T) {
	ck := assert.NewCollecting(t)
	updated := timestamppb.Now()
	s := &treeTestControl{paths: []*rafikiv1.MemoryPath{{Path: "work", Memories: 3, UpdatedAt: updated}, {Path: "work.api", Memories: 3}, {Path: "work.api.notes", Memories: 2}}, rows: []*rafikiv1.MemoryRow{{Id: "api", Path: "work.api.details"}, {Id: "notes", Path: "work.api.notes"}}}
	c := openTreeTestCockpit(t, s)
	ck.Eq("work", c.tree.current().path, "virtual parent returned by server")
	ck.Eq(int64(3), c.tree.current().node.total, "authoritative whole-subtree count")
	ck.Eq(updated.AsTime(), c.tree.current().node.updated.AsTime(), "last update")
	ck.Eq(1, len(c.tree.rows), "only root page installed")
	for _, path := range []string{"work", "work.api"} {
		cmd := treeKey(c, 'l')
		ck.Require().NotNil(cmd, "expand %s", path)
		ck.Nil(treeKey(c, 'l'), "expand again while loading does not duplicate")
		_, next := c.Update(cmd())
		ck.Nil(next, "a page reply does not fetch another page")
		q := s.pathCalls[len(s.pathCalls)-1]
		ck.Eq(path, q.GetPrefix(), "correct expanded prefix")
		ck.Eq("", q.GetPageToken(), "each level starts at page one")
		treeKey(c, 'j')
	}
	ck.Eq(3, len(s.pathCalls), "one root and two expansion calls")
	ck.Eq(0, len(s.outlines), "no separate MemoryTree calls in all mode")
	ck.Require().Eq(4, len(c.tree.rows), "three paths and direct leaf")
	ck.Eq("work.api.details", c.tree.rows[3].path, "direct leaf follows child path")
	ck.StrContains(c.View().Content, "Memory tree", "full-screen view")
	ck.False(c.viewing() != "", "no hidden agent is the displayed child")
	ck.Eq("", c.ta.Value(), "browser keys do not enter the prompt")
}

func TestTreeBrowserIgnoresStaleReplies(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := openTreeTestCockpit(t, &treeTestControl{paths: []*rafikiv1.MemoryPath{{Path: "current"}}})
	old := c.tree.refresh()
	newer := c.tree.refresh()
	c.Update(treeReadMsg{c.tree, treeReadResult{request: newer, paths: []*rafikiv1.MemoryPath{{Path: "newer"}}}})
	c.Update(treeReadMsg{c.tree, treeReadResult{request: old, paths: []*rafikiv1.MemoryPath{{Path: "old"}}}})
	c.Update(treeReadMsg{c.tree, treeReadResult{request: old, err: errors.New("stale error")}})
	ck.Eq("newer", c.tree.current().path, "older success cannot replace newer listing")
	ck.Eq("", c.notice, "older error is ignored too")
}

func TestTreeBrowserDeleteSubtreeAsksWithCount(t *testing.T) {
	ck := assert.NewCollecting(t)
	s := &treeTestControl{paths: []*rafikiv1.MemoryPath{{Path: "work", Memories: 3}, {Path: "work.api", Memories: 2}}, actual: 3}
	c := openTreeTestCockpit(t, s)
	ck.Nil(treeKey(c, 'D'), "ask does not issue an RPC")
	ck.StrContains(c.View().Content, "delete 3 memories under work? y/n", "prompt counts hidden descendants")
	ck.Eq(0, len(s.expected), "no call before confirming")
	ck.Nil(treeKey(c, 'n'), "declining does not dispatch")
	ck.Eq(0, len(s.expected), "no call after declining")
	treeKey(c, 'D')
	cmd := treeKey(c, 'y')
	ck.Require().NotNil(cmd, "confirmation dispatches")
	c.Update(cmd())
	ck.Require().Eq(1, len(s.expected), "one subtree request")
	ck.Require().NotNil(s.expected[0], "expect_count is present")
	ck.Eq(int32(3), *s.expected[0], "sends displayed count")
	ck.Eq(int64(3), s.deletions, "deleted on match")
	ck.Eq(1, len(s.pathCalls), "no extra read to prepare confirmation")
}

func TestTreeBrowserDeleteSubtreeStaleCount(t *testing.T) {
	for _, actual := range []int64{0, 5} {
		label := "nonzero"
		if actual == 0 {
			label = "zero"
		}
		t.Run(label, func(t *testing.T) {
			ck := assert.NewCollecting(t)
			s := &treeTestControl{paths: []*rafikiv1.MemoryPath{{Path: "work", Memories: 2}}, actual: actual}
			c := openTreeTestCockpit(t, s)
			treeKey(c, 'D')
			cmd := treeKey(c, 'y')
			ck.Require().NotNil(cmd, "first explicit confirmation")
			_, next := c.Update(cmd())
			ck.Nil(next, "mismatch does not automatically retry")
			ck.Require().Eq(1, len(s.expected), "only one call on mismatch")
			ck.Require().NotNil(s.expected[0], "first count explicitly present")
			ck.Eq(int32(2), *s.expected[0], "first call sent stale displayed count")
			ck.Eq(int64(0), s.deletions, "mismatch did not delete")
			ck.StrContains(c.View().Content, "delete "+itoa(actual)+" memories under work? y/n", "reconfirmation displays actual count, including zero")
			cmd = treeKey(c, 'y')
			ck.Require().NotNil(cmd, "second explicit confirmation")
			c.Update(cmd())
			ck.Require().Eq(2, len(s.expected), "one new call after explicit y")
			ck.Require().NotNil(s.expected[1], "new count explicitly present, including zero")
			ck.Eq(int32(actual), *s.expected[1], "second call sent actual displayed count")
			ck.Eq(actual, s.deletions, "only confirmed actual count deleted")
		})
	}
}

func TestTreeBrowserDeleteMarkedSendsOneRequest(t *testing.T) {
	ck := assert.NewCollecting(t)
	s := &treeTestControl{paths: []*rafikiv1.MemoryPath{{Path: "work", Memories: 2}}, rows: []*rafikiv1.MemoryRow{{Path: "work.a", Id: "a"}, {Path: "work.b", Id: "b"}}}
	c := openTreeTestCockpit(t, s)
	c.Update(treeKey(c, 'l')())
	treeKey(c, 'j')
	runTreeTestCmd(c, treeKey(c, tea.KeySpace))
	treeKey(c, 'j')
	runTreeTestCmd(c, treeKey(c, tea.KeySpace))
	ck.Nil(treeKey(c, 'X'), "no RPC to open confirmation")
	ck.StrContains(c.View().Content, "delete 2 marked memories? y/n", "count shown")
	treeKey(c, 'n')
	treeKey(c, 'h') // Move to the parent, then fold and hide both marks.
	treeKey(c, 'h')
	treeKey(c, 'X')
	ck.StrContains(c.View().Content, "delete 2 marked memories (2 not shown)? y/n", "hidden marks disclosed")
	cmd := treeKey(c, 'y')
	ck.Require().NotNil(cmd, "confirmed bulk delete")
	c.Update(cmd())
	ck.EqDeep([][]string{{"a", "b"}}, s.bulk, "one DeleteMemories request with both marked ids")
}

func TestTreeBrowserShowsOwnerError(t *testing.T) {
	c := openTreeTestCockpit(t, &treeTestControl{pathsErr: connect.NewError(connect.CodeInvalidArgument, errors.New("memory requires an owner"))})
	assert.NewCollecting(t).StrContains(c.View().Content, "memory requires an owner", "daemon error is shown")
}

func (s *treeTestControl) MoveMemory(_ context.Context, req *connect.Request[rafikiv1.MoveMemoryRequest]) (*connect.Response[rafikiv1.MoveMemoryResponse], error) {
	s.moves = append(s.moves, req.Msg)
	if req.Msg.ExpectSourceId != nil && req.Msg.GetExpectSourceId() != s.moveSource {
		return nil, connect.NewError(connect.CodeFailedPrecondition, errors.New("source replaced"))
	}
	s.moved++
	return connect.NewResponse(&rafikiv1.MoveMemoryResponse{}), nil
}

func (s *treeTestControl) VerifyMemory(_ context.Context, req *connect.Request[rafikiv1.VerifyMemoryRequest]) (*connect.Response[rafikiv1.VerifyMemoryResponse], error) {
	s.verifies = append(s.verifies, req.Msg)
	return connect.NewResponse(&rafikiv1.VerifyMemoryResponse{}), nil
}

func TestTreeBrowserSingleDeleteAsksAndUsesDisplayedID(t *testing.T) {
	for _, missing := range []bool{false, true} {
		label := "live ID"
		if missing {
			label = "replaced ID"
		}
		t.Run(label, func(t *testing.T) {
			ck := assert.NewCollecting(t)
			c, s, _ := treeEditFixture(t, false)
			s.bulkMissing = missing
			ck.Nil(treeKey(c, 'd'), "d only asks")
			ck.Require().NotNil(c.treeAsk, "d raises a standing question")
			ck.StrContains(c.treeView(), "d or y = yes", "the question stays on screen")
			ck.Nil(treeKey(c, 'b'), "any other key cancels")
			ck.Nil(c.treeAsk, "cancel clears the question")
			ck.Eq(0, len(s.bulk), "a cancelled question dispatched nothing")
			ck.Nil(treeKey(c, 'd'), "d asks again")
			confirm := 'd'
			if missing {
				confirm = 'y'
			}
			cmd := treeKey(c, confirm)
			ck.Require().NotNil(cmd, "d or y confirms")
			c.Update(cmd())
			ck.EqDeep([][]string{{"a"}}, s.bulk, "only the displayed ID can be deleted")
			if missing {
				ck.StrContains(c.notice, "memory changed; press r", "zero deleted reports replacement")
			}
		})
	}
}

func TestTreeBrowserDeclinesStaleSubtreeCount(t *testing.T) {
	for _, decline := range []rune{'n', tea.KeyEscape} {
		ck := assert.NewCollecting(t)
		s := &treeTestControl{paths: []*rafikiv1.MemoryPath{{Path: "work", Memories: 2}}, actual: 3}
		c := openTreeTestCockpit(t, s)
		treeKey(c, 'D')
		c.Update(treeKey(c, 'y')())
		ck.Require().NotNil(c.treeAsk, "mismatch offers a new confirmation")
		ck.Nil(treeKey(c, decline), "declining stale count sends nothing")
		ck.Nil(c.treeAsk, "ask dismissed")
		ck.Nil(treeKey(c, 'y'), "later y does not act on canceled request")
		ck.Eq(1, len(s.expected), "only stale request reached server")
		ck.Eq(int64(0), s.deletions, "nothing deleted")
	}
}

func TestTreeBrowserDropsStaleLeafAndDetail(t *testing.T) {
	ck := assert.NewCollecting(t)
	c, s, _ := treeEditFixture(t, false)
	detail := treeKey(c, tea.KeyEnter)()
	treeKey(c, 'h')
	_, next := c.Update(detail)
	ck.Nil(next, "moved detail reply produces no command")
	ck.Nil(c.tree.opened, "cannot show a stale body on another row")

	treeKey(c, 'h') // Collapse the cached level and refresh to a fresh fold state.
	c.Update(treeOpenRead(treeKey(c, 'r')))
	old := treeKey(c, 'l')().(treeReadMsg)
	old.result.err = errors.New("old child page failure")
	treeKey(c, 'h')
	fresh := treeKey(c, 'l')
	_, next = c.Update(old)
	ck.Nil(next, "old failure schedules nothing")
	ck.True(c.tree.nodes["work"].level.pending != 0, "old failure cannot release replacement load")
	ck.Eq("", c.notice, "stale error not displayed")
	c.Update(fresh())
	ck.True(c.tree.nodes["work"].level.loaded, "fresh reply loads leaves")
	ck.Eq(5, len(s.pathCalls), "two root pages and three branch pages")
}

func TestTreeBrowserBusyDropsEditReadAndCloseDropsMutationReply(t *testing.T) {
	ck := assert.NewCollecting(t)
	c, s, _ := treeEditFixture(t, false)
	treeKey(c, 'h')
	treeKey(c, 'j')
	editRead := treeKey(c, 'e')()
	verify := treeKey(c, 'v')
	ck.Require().NotNil(verify, "verify schedules mutation")
	_, next := c.Update(editRead)
	ck.Nil(next, "edit read cannot launch while busy")
	ck.False(c.treeDraft.busy, "no editor opened")
	_, _ = c.Update(tea.KeyPressMsg{Code: 'c', Mod: tea.ModCtrl})
	ck.Nil(c.tree, "quit chord closes busy overlay instead of quitting")
	ck.False(c.treeBusy, "ordinary browser busy state reset on close")
	ck.False(c.quitting, "cockpit stays running")
	_, open := c.Update(tea.KeyPressMsg{Code: 'z', Mod: tea.ModCtrl})
	c.Update(treeOpenRead(open))
	verifyResult := verify()
	_, next = c.Update(verifyResult)
	ck.Nil(next, "old mutation reply cannot refresh reopened browser")
	ck.Require().Eq(1, len(s.verifies), "one verify RPC")
	ck.Eq("work.a", s.verifies[0].GetPath(), "selected path verified")

}

func TestTreeBrowserMoveFilterAndCloseKeys(t *testing.T) {
	ck := assert.NewCollecting(t)
	c, s, _ := treeEditFixture(t, false)
	s.moveSource = "a"
	treeKey(c, 'm')
	ck.Require().NotNil(c.treePrompt, "move asks for destination")
	c.treePrompt.input.SetValue("archive.item")
	cmd := treeKey(c, tea.KeyEnter)
	ck.Require().NotNil(cmd, "move issued")
	_, refresh := c.Update(cmd())
	c.Update(refresh())
	ck.Require().Eq(1, len(s.moves), "one move submitted")
	move := s.moves[0]
	ck.Eq("work.a", move.GetFromPath(), "selected source path")

	ck.Eq("archive.item", move.GetToPath(), "typed destination path")

	ck.Require().NotNil(move.ExpectSourceId, "move guard explicitly present")
	ck.Eq("a", move.GetExpectSourceId(), "move guard from selected memory")
	ck.Eq(1, s.moved, "guarded move succeeds when identity matches")

	treeKey(c, 'f')
	ck.Eq(treeExpired, c.tree.mode, "f cycles through modes")
	ck.Require().Eq(1, len(c.tree.rows), "client does not display cached unfiltered leaves while lookup runs")
	treeKey(c, '/')
	c.Update(tea.PasteMsg{Content: "Other"})
	treeKey(c, tea.KeyEnter)
	ck.Eq("other", c.tree.query, "accepts typed path filter")
	ck.Eq(0, len(c.tree.rows), "unmatched paths hidden")
	ck.Eq("", c.ta.Value(), "keys and paste never entered cockpit input")

	for _, keyCode := range []rune{'z', tea.KeyEscape} {
		if c.tree == nil {
			_, open := c.Update(tea.KeyPressMsg{Code: 'z', Mod: tea.ModCtrl})
			c.Update(treeOpenRead(open))
		}
		c.focus = focusRail
		msg := tea.KeyPressMsg{Code: keyCode}
		if keyCode == 'z' {
			msg.Mod = tea.ModCtrl
		}
		c.Update(msg)
		ck.Nil(c.tree, "close key leaves browser")
		ck.Eq(focusRail, c.focus, "previous focus remains selected")
	}
}

func treeMemoryIDs(b *treeBrowser) []string {
	var ids []string
	for _, row := range b.rows {
		if row.hasMemory() {
			id := row.id
			if id == "" {
				id = recall.Leaf(row.path)
			}
			ids = append(ids, id)
		}
	}
	return ids
}

func TestTreeBrowserPagesCompositeLevelsOnMovement(t *testing.T) {
	for _, size := range []int{searchPrefetch + 4, memoryTreePageSize} {
		t.Run(itoa(int64(size)), func(t *testing.T) {
			ck := assert.NewCollecting(t)
			const first, second = "opaque:transition/+=", "opaque:empty/#="
			paths := make([]*rafikiv1.MemoryPath, size)
			for i := range paths {
				paths[i] = &rafikiv1.MemoryPath{Path: fmt.Sprintf("p%03d", i), Memories: 7}
			}
			full := make([]*rafikiv1.MemoryPath, memoryTreePageSize)
			for i := range full {
				full[i] = &rafikiv1.MemoryPath{Path: fmt.Sprintf("m%03d", i), Memory: true, Memories: 1}
			}
			s := &treeTestControl{pathPage: func(q *rafikiv1.MemoryPathsRequest) *rafikiv1.MemoryPathsResponse {
				if q.GetPrefix() == "p000" {
					return &rafikiv1.MemoryPathsResponse{Paths: []*rafikiv1.MemoryPath{{Path: "p000." + "child", Memory: true, Memories: 1}}}
				}
				switch q.GetPageToken() {
				case "":
					return &rafikiv1.MemoryPathsResponse{Paths: paths, NextPageToken: first}
				case first:
					return &rafikiv1.MemoryPathsResponse{NextPageToken: second}
				default:
					return &rafikiv1.MemoryPathsResponse{Paths: full}
				}
			}}
			c := openTreeTestCockpit(t, s)
			ck.Eq(1, len(s.pathCalls), "one root open")
			c.Update(treeKey(c, 'l')())
			ck.Nil(treeKey(c, 'j'), "navigate into the expanded branch before walking root siblings")
			ck.Eq("p000.child", c.tree.current().path, "move reaches nested leaf")
			for range size - searchPrefetch - 2 {
				ck.Nil(treeKey(c, 'j'), "outside root prefetch window")
			}
			more := treeKey(c, 'j')
			ck.Require().NotNil(more, "movement exactly at threshold requests one page")
			ck.Nil(treeKey(c, 'j'), "movement while in flight cannot duplicate")
			_, next := c.Update(more())
			ck.Nil(next, "empty continuation with a token never chains")
			more = treeKey(c, 'k')
			ck.Require().NotNil(more, "new movement continues past the empty page")
			_, next = c.Update(more())
			ck.Nil(next, "full final leaf page never chains")
			ck.Require().Eq(4, len(s.pathCalls), "exact wire budget")
			ck.EqDeep([]string{"", "p000", "", ""}, []string{s.pathCalls[0].GetPrefix(), s.pathCalls[1].GetPrefix(), s.pathCalls[2].GetPrefix(), s.pathCalls[3].GetPrefix()}, "continuations stay on root")
			ck.Eq(first, s.pathCalls[2].GetPageToken(), "transition token sent verbatim")
			ck.Eq(second, s.pathCalls[3].GetPageToken(), "empty page's token sent verbatim")
			ck.Eq(201, len(treeMemoryIDs(c.tree)), "child plus full root leaf page")
			for range searchPrefetch + memoryTreePageSize + 2 {
				ck.Nil(treeKey(c, 'j'), "terminal token prevents further request")
			}
			ck.Eq("m199", c.tree.current().path, "cursor reaches last leaf")
			ck.False(strings.Contains(c.View().Content, " more"), "no N-more rows, even when scrolled")
		})
	}
}

func TestTreeBrowserFilterModes(t *testing.T) {
	ck := assert.NewCollecting(t)
	// The fake daemon selects each mode's rows without client timestamp hints.
	// A client-side age predicate would wrongly drop these matching rows.
	s := &treeTestControl{
		paths: []*rafikiv1.MemoryPath{{Path: "work", Memories: 5}},
		page: func(q *rafikiv1.MemoryTreeRequest) (*rafikiv1.MemoryTreeResponse, error) {
			var mode string
			switch {
			case q.GetExpiredOnly():
				mode = "expired"
			case q.GetUnverifiedSince() != nil:
				mode = "unverified"
			case q.GetUnreadSince() != nil:
				mode = "unread"
			default:
				return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("filter missing"))
			}
			if q.GetPageToken() == "" {
				return &rafikiv1.MemoryTreeResponse{FiltersApplied: true, Memories: []*rafikiv1.MemoryRow{{Id: mode, Path: "work" + "." + mode}}, NextPageToken: "next:" + mode}, nil
			}
			if q.GetPageToken() != "next:"+mode {
				return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("wrong continuation"))
			}
			return &rafikiv1.MemoryTreeResponse{FiltersApplied: true, Memories: []*rafikiv1.MemoryRow{{Id: mode + "-deep", Path: "work.folded.deep" + "." + mode + "-deep", VerifiedAt: timestamppb.Now(), ReadAt: timestamppb.Now()}}}, nil
		},
	}
	c := openTreeTestCockpit(t, s)
	for i, mode := range []treeFilter{treeExpired, treeUnverified, treeUnread} {
		before := time.Now()
		cmd := treeKey(c, 'f')
		after := time.Now()
		ck.Eq(mode, c.tree.mode, "filter mode cycles")
		ck.Require().NotNil(cmd, "filter queries server")
		_, next := c.Update(cmd())
		ck.Nil(next, "short first page never auto-continues")
		ck.EqDeep([]string{mode.String()}, treeMemoryIDs(c.tree), "first filter page is visible")
		next = treeKey(c, 'j')
		ck.Require().NotNil(next, "moving to result starts continuation")
		_, done := c.Update(next())
		ck.Nil(done, "no extra call at terminal page")
		ck.EqDeep([]string{mode.String(), mode.String() + "-deep"}, treeMemoryIDs(c.tree), "includes folded deep descendant")
		ck.False(c.tree.nodes["work"].expanded, "filter does not expand path")
		for _, q := range s.outlines[2*i : 2*i+2] {
			ck.Eq("work", q.GetPath(), "selected subtree")
			ck.Eq(int32(0), q.GetDepth(), "entire subtree, not depth one")
			ck.Eq(int32(200), q.GetLimit(), "each filter page explicitly bounded")
			ck.True(q.GetOmitBody(), "filters return previews")
			ck.Eq(mode == treeExpired, q.GetExpiredOnly(), "expiry predicate")
			ck.Eq(mode == treeUnverified, q.GetUnverifiedSince() != nil, "verification predicate")
			ck.Eq(mode == treeUnread, q.GetUnreadSince() != nil, "read predicate")
		}
		first, nextPage := s.outlines[2*i], s.outlines[2*i+1]
		ck.Eq("", first.GetPageToken(), "new mode starts without a token")
		ck.Eq("next:"+mode.String(), nextPage.GetPageToken(), "opaque page token used verbatim")
		for _, cutoff := range []struct {
			days     int
			one, two *timestamppb.Timestamp
		}{{30, first.GetUnverifiedSince(), nextPage.GetUnverifiedSince()}, {90, first.GetUnreadSince(), nextPage.GetUnreadSince()}} {
			if cutoff.one != nil {
				stamp := cutoff.one.AsTime()
				ck.Eq(stamp, cutoff.two.AsTime(), "fixed cutoff across pages")
				ck.True(!stamp.Before(before.UTC().AddDate(0, 0, -cutoff.days)) && !stamp.After(after.UTC().AddDate(0, 0, -cutoff.days)), "correct cutoff")
			}
		}
		ck.Nil(treeKey(c, 'h'), "return to scope")
	}
	ck.Nil(treeKey(c, 'D'), "filtered delete still asks first")
	ck.StrContains(c.View().Content, "delete 5 memories under work? y/n", "destructive count comes from unfiltered MemoryPaths")
	ck.Nil(treeKey(c, 'n'), "decline does not send a command")
	ck.Nil(treeKey(c, 'y'), "cannot accept a canceled prompt")
	ck.Eq(0, len(s.expected), "loading and navigating never delete anything")
	ck.Nil(treeKey(c, 'f'), "return to all does not load folded paths")
	ck.Eq(treeAll, c.tree.mode, "filter cycles back to all")
	ck.Eq(0, len(treeMemoryIDs(c.tree)), "old matches are cleared")
}

func TestTreeBrowserFilterTransitionsDropSupersededPages(t *testing.T) {
	ck := assert.NewCollecting(t)
	s := &treeTestControl{
		paths: []*rafikiv1.MemoryPath{{Path: "a", Memories: 1}, {Path: "z", Memories: 1}},
		page: func(q *rafikiv1.MemoryTreeRequest) (*rafikiv1.MemoryTreeResponse, error) {
			if q.GetPath() == "a" && q.GetPageToken() != "" {
				return nil, connect.NewError(connect.CodeUnavailable, errors.New("old page failed"))
			}
			if q.GetExpiredOnly() {
				return &rafikiv1.MemoryTreeResponse{FiltersApplied: true, Memories: []*rafikiv1.MemoryRow{{Id: "old", Path: q.GetPath()}}, NextPageToken: "old-" + q.GetPath()}, nil
			}
			return &rafikiv1.MemoryTreeResponse{FiltersApplied: true, Memories: []*rafikiv1.MemoryRow{{Id: q.GetPath() + "-result", Path: q.GetPath() + ".folded" + "." + "match"}}}, nil
		},
	}
	c := openTreeTestCockpit(t, s)
	c.Update(treeKey(c, 'f')())
	aNext := treeKey(c, 'j')
	ck.Require().NotNil(aNext, "a has a second page")
	aFailure := aNext()
	ck.Nil(treeKey(c, 'j'), "moving to z does not query")
	ck.Nil(treeKey(c, 'k'), "moving back to a does not query")
	ck.Nil(treeKey(c, 'j'), "repeated cursor motion does not query")
	ck.Eq(2, len(s.outlines), "only the original two pages were requested")
	expiredZ := treeKey(c, tea.KeyEnter)
	ck.Require().NotNil(expiredZ, "explicitly opening z starts a new walk")
	oldMode := expiredZ()
	_, next := c.Update(aFailure)
	ck.Nil(next, "stale path error cannot continue or replace z")
	ck.Eq("", c.notice, "stale path error ignored")

	unverifiedZ := treeKey(c, 'f')
	ck.Require().NotNil(unverifiedZ, "new mode starts a clean walk")
	_, next = c.Update(oldMode)
	ck.Nil(next, "stale mode success cannot enqueue its token")
	c.Update(unverifiedZ())
	ck.EqDeep([]string{"z-result"}, treeMemoryIDs(c.tree), "only active mode and path displayed")
	ck.Nil(treeKey(c, 'j'), "selecting a matching leaf does not retarget the filter")
	ck.Eq("z-result", c.tree.current().id, "filtered match selectable")
	ck.Nil(treeKey(c, 'h'), "left returns to filter scope without a new request")
	ck.Eq("z", c.tree.current().path, "back to selected subtree")

	afterRefresh := treeKey(c, 'r')
	ck.Require().NotNil(afterRefresh, "refresh reloads active subtree")
	refreshReply := treeOpenRead(afterRefresh)
	treeKey(c, '/')
	c.Update(tea.PasteMsg{Content: "a"})
	ck.Nil(treeKey(c, tea.KeyEnter), "path substring only updates navigation")
	newPath := treeKey(c, tea.KeyEnter)
	ck.Require().NotNil(newPath, "explicitly opening the new path queries its subtree")
	_, next = c.Update(refreshReply)
	ck.Nil(next, "old refresh result discarded after path filter changed")
	c.Update(newPath())
	ck.EqDeep([]string{"a-result"}, treeMemoryIDs(c.tree), "newly selected prefix owns results")
	last := s.outlines[len(s.outlines)-1]
	ck.Eq("a", last.GetPath(), "wire uses newly selected path")
	ck.Eq("", last.GetPageToken(), "selection and refresh start at first page")
	ck.Eq(0, len(s.expected)+len(s.bulk)+len(s.moves), "no read navigation issues mutations")
}

func TestTreeBrowserMemoryNodeFetchesFullDetailSeparately(t *testing.T) {
	ck := assert.NewCollecting(t)
	body := "actual complete legacy body\n" + strings.Repeat("x", 20000)
	s := &treeTestControl{
		paths: []*rafikiv1.MemoryPath{{Path: "work", Memories: 1}},
		rows:  []*rafikiv1.MemoryRow{{Id: "a", Path: "work.legacy", Body: "preview only", Truncated: true, Size: int32(len(body))}},
		fresh: &rafikiv1.MemoryRow{Id: "a", Path: "work.legacy", Body: body, Size: int32(len(body))},
	}
	c := openTreeTestCockpit(t, s)
	c.Update(treeKey(c, 'l')())
	treeKey(c, 'j')
	ck.StrContains(c.View().Content, "work.legacy", "selection shows the key before loading detail")
	ck.Eq(0, s.gets, "selection alone does not fetch detail")
	c.Update(treeKey(c, tea.KeyEnter)())
	ck.Eq(1, s.gets, "explicit open uses GetMemory")
	ck.Eq(body, c.tree.opened.GetBody(), "full detail installed")
	ck.False(strings.Contains(c.View().Content, "Truncated preview"), "full detail uses no preview label")
	ck.Nil(c.tree.current().memory, "full body is not cached in the node listing")
}

func TestTreeBrowserMoveRejectsReplacementWithoutRetry(t *testing.T) {
	ck := assert.NewCollecting(t)
	c, s, _ := treeEditFixture(t, false)
	s.moveSource = "a"
	treeKey(c, 'm')
	ck.Require().NotNil(c.treePrompt, "move captures selected row")
	c.treePrompt.input.SetValue("archive.item")
	s.moveSource = "replacement"
	cmd := treeKey(c, tea.KeyEnter)
	ck.Require().NotNil(cmd, "submit move")
	_, next := c.Update(cmd())
	ck.Nil(next, "failed precondition never retries unguarded")
	ck.Require().Eq(1, len(s.moves), "only one attempt")
	ck.Require().NotNil(s.moves[0].ExpectSourceId, "source ID explicitly present")
	ck.Eq("a", s.moves[0].GetExpectSourceId(), "guard is the captured ID, not the replacement")
	ck.Eq(1, s.gets, "no fresh lookup for a different move source")
	ck.Eq(0, s.moved, "replacement preserved")
	ck.StrContains(c.View().Content, "source changed; press r", "stale source notice")
}

func TestTreeBrowserFailedFilterWalkIsNotACompleteListing(t *testing.T) {
	ck := assert.NewCollecting(t)
	s := &treeTestControl{
		paths: []*rafikiv1.MemoryPath{{Path: "work", Memories: 2}},
		page: func(q *rafikiv1.MemoryTreeRequest) (*rafikiv1.MemoryTreeResponse, error) {
			if q.GetPageToken() == "" {
				return &rafikiv1.MemoryTreeResponse{FiltersApplied: true, Memories: []*rafikiv1.MemoryRow{{Id: "partial", Path: "work"}}, NextPageToken: "continue"}, nil
			}
			return nil, connect.NewError(connect.CodeUnavailable, errors.New("page unavailable"))
		},
	}
	c := openTreeTestCockpit(t, s)
	c.Update(treeKey(c, 'f')())
	more := treeKey(c, 'j')
	ck.Require().NotNil(more, "continuation exists")
	_, cmd := c.Update(more())
	ck.Nil(cmd, "failed listing does not retry automatically")
	ck.EqDeep([]string{"partial"}, treeMemoryIDs(c.tree), "keeps already visible page")
	treeKey(c, 'h')
	ck.StrContains(c.View().Content, "Subtree listing incomplete", "failure distinct from zero matches")
	ck.StrContains(c.notice, "page unavailable", "RPC error shown")
	ck.Eq(0, len(s.expected)+len(s.bulk), "failure triggers no deletion")
	fresh := treeKey(c, 'r')
	ck.Require().NotNil(fresh, "explicit refresh starts a new filter walk")
	c.Update(treeOpenRead(fresh))
	ck.Require().Eq(3, len(s.outlines), "only explicit refresh sends a third request")
	ck.Eq("", s.outlines[2].GetPageToken(), "refresh discards failed walk's cursor")
}

func TestTreeBrowserRepeatedPageTokenStops(t *testing.T) {
	ck := assert.NewCollecting(t)
	s := &treeTestControl{pathPage: func(q *rafikiv1.MemoryPathsRequest) *rafikiv1.MemoryPathsResponse {
		if q.GetPrefix() == "" {
			return &rafikiv1.MemoryPathsResponse{Paths: []*rafikiv1.MemoryPath{{Path: "work", Memories: 2}}}
		}
		return &rafikiv1.MemoryPathsResponse{Paths: []*rafikiv1.MemoryPath{{Path: "work." + "partial", Memory: true, Memories: 1}}, NextPageToken: "cycle"}
	}}
	c := openTreeTestCockpit(t, s)
	c.Update(treeKey(c, tea.KeyEnter)())
	more := treeKey(c, 'j')
	ck.Require().NotNil(more, "first token can be followed")
	_, next := c.Update(more())
	ck.Nil(next, "a repeated token does not dispatch further")
	ck.Nil(treeKey(c, 'j'), "movement cannot restart a rejected token")
	ck.Eq(3, len(s.pathCalls), "root plus two child-level requests only")
	ck.EqDeep([]string{"partial"}, treeMemoryIDs(c.tree), "repeated page contributes no duplicate rows")
	ck.StrContains(c.notice, "repeated a page token", "operator sees why pagination stopped")
	c.noticeUntil = time.Now().Add(-time.Minute)
	c.Update(tickMsg{})
	ck.Eq("", c.notice, "transient notice expired")
	ck.StrContains(c.View().Content, "!- work", "owning row remains marked while browsing its leaves")
	treeKey(c, 'h')
	ck.StrContains(c.View().Content, "Memory listing incomplete", "owning node detail explains incomplete listing")
}

func TestTreeBrowserChildLevelContinuesFromPathsThroughLeaves(t *testing.T) {
	ck := assert.NewCollecting(t)
	s := &treeTestControl{pathPage: func(q *rafikiv1.MemoryPathsRequest) *rafikiv1.MemoryPathsResponse {
		if q.GetPrefix() == "" {
			return &rafikiv1.MemoryPathsResponse{Paths: []*rafikiv1.MemoryPath{{Path: "work", Memories: 53}, {Path: "workshop", Memories: 1}}}
		}
		switch q.GetPageToken() {
		case "":
			return &rafikiv1.MemoryPathsResponse{
				Paths: []*rafikiv1.MemoryPath{{Path: "work.virtual", Memories: 49}, {Path: "work.deep.invalid"}, {Path: "workshop.foreign"}, {Path: "work.one", Memory: true, Memories: 1}, {Path: "wrong-parent", Memory: true, Memories: 1}}, NextPageToken: "leaf-phase",
			}
		case "leaf-phase":
			return &rafikiv1.MemoryPathsResponse{Paths: []*rafikiv1.MemoryPath{{Path: "work." + "two", Memory: true, Memories: 1}}, NextPageToken: "tail"}
		default:
			return &rafikiv1.MemoryPathsResponse{Paths: []*rafikiv1.MemoryPath{{Path: "work." + "three", Memory: true, Memories: 1}}}
		}
	}}
	c := openTreeTestCockpit(t, s)
	_, next := c.Update(treeKey(c, 'l')())
	ck.Nil(next, "composite first page does not auto-continue")
	ck.EqDeep([]string{"one"}, treeMemoryIDs(c.tree), "only direct previews at this level")
	ck.Nil(c.tree.nodes["work.deep.invalid"], "reject non-immediate path rows")
	ck.Nil(c.tree.nodes["workshop.foreign"], "reject sibling subtree rows")
	more := treeKey(c, 'j')
	ck.Require().NotNil(more, "moving onto child path prefetches its containing level")
	ck.Eq("work.virtual", c.tree.current().path, "deep-only node appears without its descendants")
	ck.Eq(int64(49), c.tree.current().node.total, "deep-only count is not inferred")
	ck.Nil(treeKey(c, 'j'), "same level's leaf cannot duplicate the pending RPC")
	_, next = c.Update(more())
	ck.Nil(next, "leaf continuation with another token does not chain")
	ck.Eq("work.one", c.tree.current().path, "append preserves selected path")
	more = treeKey(c, 'j')
	ck.Require().NotNil(more, "moving onto a leaf at the end continues the same level")
	ck.Eq("work.two", c.tree.current().path, "selection remains in child level")
	_, next = c.Update(more())
	ck.Nil(next, "terminal page dispatches nothing")
	ck.EqDeep([]string{"one", "two", "three"}, treeMemoryIDs(c.tree), "leaf pages append in wire order")
	ck.Require().Eq(4, len(s.pathCalls), "one root and three child requests")
	for i, token := range []string{"", "leaf-phase", "tail"} {
		ck.Eq("work", s.pathCalls[i+1].GetPrefix(), "same child scope")
		ck.Eq(token, s.pathCalls[i+1].GetPageToken(), "same level's opaque token")
	}
}

func TestTreeBrowserDropsContinuationAfterCollapseAndReopen(t *testing.T) {
	ck := assert.NewCollecting(t)
	var continuations int
	s := &treeTestControl{pathPage: func(q *rafikiv1.MemoryPathsRequest) *rafikiv1.MemoryPathsResponse {
		if q.GetPrefix() == "" {
			return &rafikiv1.MemoryPathsResponse{Paths: []*rafikiv1.MemoryPath{{Path: "work", Memories: 2}}}
		}
		if q.GetPageToken() == "" {
			return &rafikiv1.MemoryPathsResponse{Paths: []*rafikiv1.MemoryPath{{Path: "work." + "first", Memory: true, Memories: 1}}, NextPageToken: "next"}
		}
		continuations++
		return &rafikiv1.MemoryPathsResponse{Paths: []*rafikiv1.MemoryPath{{Path: "work." + fmt.Sprintf("reply-%d", continuations), Memory: true, Memories: 1}}}
	}}
	c := openTreeTestCockpit(t, s)
	c.Update(treeKey(c, 'l')())
	stale := treeKey(c, 'j')()
	treeKey(c, 'h')
	treeKey(c, 'h')
	ck.Nil(treeKey(c, 'l'), "re-expand uses installed page without calling the server")
	fresh := treeKey(c, 'j')
	ck.Require().NotNil(fresh, "new movement can reissue the same continuation")
	_, next := c.Update(stale)
	ck.Nil(next, "old success produces no command")
	ck.EqDeep([]string{"first"}, treeMemoryIDs(c.tree), "old success cannot append after re-expand")
	ck.Nil(treeKey(c, 'j'), "old success cannot release the new in-flight request")
	c.Update(fresh())
	ck.EqDeep([]string{"first", "reply-2"}, treeMemoryIDs(c.tree), "only current continuation is installed")

	c.Update(treeOpenRead(treeKey(c, 'r')))
	c.Update(treeKey(c, 'l')())
	stale = treeKey(c, 'j')()
	treeKey(c, tea.KeyEscape)
	_, next = c.Update(stale)
	ck.Nil(next, "late reply on closed browser is ignored")
	_, fresh = c.Update(tea.KeyPressMsg{Code: 'z', Mod: tea.ModCtrl})
	_, next = c.Update(stale)
	ck.Nil(next, "late reply on reopened browser is ignored")
	c.Update(treeOpenRead(fresh))
	ck.Eq(0, len(treeMemoryIDs(c.tree)), "reopen only installs the fresh root page")
}

func TestTreeBrowserEmptyRootDoesNotDrainOrOfferDelete(t *testing.T) {
	ck := assert.NewCollecting(t)
	s := &treeTestControl{}
	c := openTreeTestCockpit(t, s)
	ck.Nil(treeKey(c, 'j'), "without a row movement has no level to page")
	ck.Nil(treeKey(c, 'D'), "empty root is not deletable")
	ck.Nil(c.treeAsk, "no subtree ask for the owner root")
	ck.Eq(1, len(s.pathCalls), "empty terminal open issues only one request")
}

func TestTreeBrowserRootFailureStaysVisibleWithLoadedRows(t *testing.T) {
	ck := assert.NewCollecting(t)
	s := &treeTestControl{
		pathErrors: map[string]error{"root-next": connect.NewError(connect.CodeUnavailable, errors.New("paths unavailable"))},
		pathPage: func(*rafikiv1.MemoryPathsRequest) *rafikiv1.MemoryPathsResponse {
			return &rafikiv1.MemoryPathsResponse{Paths: []*rafikiv1.MemoryPath{{Path: "work"}}, NextPageToken: "root-next"}
		},
	}
	c := openTreeTestCockpit(t, s)
	more := treeKey(c, 'j')
	ck.Require().NotNil(more, "edge key requests next page without moving, per F3")
	_, after := c.Update(more())
	ck.Nil(after, "failure never auto-retries")
	ck.StrContains(c.notice, "paths unavailable", "real handler error surfaced")
	c.noticeUntil = time.Now().Add(-time.Minute)
	c.Update(tickMsg{})
	ck.Eq("", c.notice, "notice expired")
	ck.StrContains(c.View().Content, "Root listing incomplete", "root remains visibly incomplete with loaded rows")
	ck.Eq("work", c.tree.current().path, "accepted first page remains visible")
	ck.Nil(treeKey(c, 'j'), "failed token cannot be retried by another edge key")
	ck.Eq(2, len(s.pathCalls), "only root open and one failed continuation")
	c.Update(treeOpenRead(treeKey(c, 'r')))
	ck.False(strings.Contains(c.View().Content, "Root listing incomplete"), "fresh listing clears warning")
}

func TestTreeBrowserFilteredModeKeepsNodeContinuation(t *testing.T) {
	ck := assert.NewAborting(t)
	s := &treeTestControl{pathPage: func(q *rafikiv1.MemoryPathsRequest) *rafikiv1.MemoryPathsResponse {
		if q.GetPageToken() == "" {
			return &rafikiv1.MemoryPathsResponse{Paths: []*rafikiv1.MemoryPath{{Path: "work", Memories: 1}}, NextPageToken: "next-node"}
		}
		return &rafikiv1.MemoryPathsResponse{Paths: []*rafikiv1.MemoryPath{{Path: "user", Memories: 1}}}
	}}
	c := openTreeTestCockpit(t, s)
	runTreeTestCmd(c, treeKey(c, 'f'))
	cmd := treeKey(c, 'j')
	ck.NotNil(cmd)
	runTreeTestCmd(c, cmd)
	ck.Len(s.pathCalls, 2)
	ck.Eq("next-node", s.pathCalls[1].GetPageToken())
	ck.Len(c.tree.rows, 2)
}

func TestTreeBrowserPrefetchUsesOnlyCursorLevelSiblings(t *testing.T) {
	for _, childToken := range []string{"", "child-next"} {
		t.Run("child-token="+childToken, func(t *testing.T) {
			ck := assert.NewCollecting(t)
			// With a terminal child, the last root sibling is close enough
			// that treating this leaf as a root row would cause a request.
			// With a tokened child, unrelated root rows exceed the threshold
			// and must not push the child outside its prefetch window.
			count := 2
			if childToken != "" {
				count = searchPrefetch + 2
			}
			paths := make([]*rafikiv1.MemoryPath, count)
			for i := range paths {
				paths[i] = &rafikiv1.MemoryPath{Path: fmt.Sprintf("p%02d", i), Memories: 1}
			}
			s := &treeTestControl{pathPage: func(q *rafikiv1.MemoryPathsRequest) *rafikiv1.MemoryPathsResponse {
				if q.GetPageToken() != "" {
					return &rafikiv1.MemoryPathsResponse{}
				}
				if q.GetPrefix() == "" {
					return &rafikiv1.MemoryPathsResponse{Paths: paths, NextPageToken: "root-next"}
				}
				return &rafikiv1.MemoryPathsResponse{Paths: []*rafikiv1.MemoryPath{{Path: "p00.child-leaf", Memory: true, Memories: 1}}, NextPageToken: childToken}
			}}
			c := openTreeTestCockpit(t, s)
			c.Update(treeKey(c, 'l')())
			more := treeKey(c, 'j')
			ck.Eq("p00.child-leaf", c.tree.current().path, "cursor on leaf")
			if childToken == "" {
				ck.Nil(more, "terminal child cannot borrow the nearby root token")
			} else {
				ck.Require().NotNil(more, "distant root siblings do not block the child token")
				_, after := c.Update(more())
				ck.Nil(after, "child reply cannot advance root")
				ck.Eq("p00", s.pathCalls[2].GetPrefix(), "addressed child level")
				ck.Eq(childToken, s.pathCalls[2].GetPageToken(), "child token")
			}
			// Move until root qualifies, asserting the request is addressed
			// to root even though the previous cursor was in the child.
			more = nil
			for range count - 1 {
				if more = treeKey(c, 'j'); more != nil {
					break
				}
			}
			ck.Require().NotNil(more, "movement on root level consumes root token")
			c.Update(more())
			last := s.pathCalls[len(s.pathCalls)-1]
			ck.Eq("", last.GetPrefix(), "root prefix")
			ck.Eq("root-next", last.GetPageToken(), "root token")
		})
	}
}

func TestTreeBrowserDropsAllContinuationAcrossFilterSwitch(t *testing.T) {
	ck := assert.NewCollecting(t)
	var continuations int
	s := &treeTestControl{pathPage: func(q *rafikiv1.MemoryPathsRequest) *rafikiv1.MemoryPathsResponse {
		if q.GetPageToken() == "" {
			return &rafikiv1.MemoryPathsResponse{Paths: []*rafikiv1.MemoryPath{{Path: "work"}}, NextPageToken: "root-next"}
		}
		continuations++
		return &rafikiv1.MemoryPathsResponse{Paths: []*rafikiv1.MemoryPath{{Path: fmt.Sprintf("reply%d", continuations)}}}
	}}
	c := openTreeTestCockpit(t, s)
	old := treeKey(c, 'j')
	ck.Require().NotNil(old, "All continuation was in flight")
	reply := old()
	c.Update(treeKey(c, 'f')())
	_, after := c.Update(reply)
	ck.Nil(after, "late All reply cannot schedule anything")
	ck.Nil(c.tree.nodes["reply1"], "late path page cannot append rows in filter mode")
	for range 2 {
		c.Update(treeKey(c, 'f')())
	}
	ck.Nil(treeKey(c, 'f'), "return to All without fetching")
	more := treeKey(c, 'j')
	ck.Require().NotNil(more, "original token remains available in All")
	_, after = c.Update(reply)
	ck.Nil(after, "older serial cannot release the reissued request")
	ck.Nil(treeKey(c, 'j'), "reissued request remains reserved")
	c.Update(more())
	ck.NotNil(c.tree.nodes["reply2"], "current All continuation reaches the tree")
	ck.Require().Eq(3, len(s.pathCalls), "only root and the two explicit continuations")
	ck.Eq("root-next", s.pathCalls[2].GetPageToken(), "retry uses original opaque token")
}

func TestTreeBrowserNodeBothMemoryAndPrefix(t *testing.T) {
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	t.Setenv("XDG_CONFIG_HOME", t.TempDir())
	a := assert.NewAborting(t)
	s := &treeTestControl{
		paths: []*rafikiv1.MemoryPath{
			{Path: "work", Memories: 3}, {Path: "work.notes", Memory: true, Memories: 3},
			{Path: "work.notes.one", Memory: true, Memories: 1}, {Path: "work.notes.two", Memory: true, Memories: 1},
		},
		fresh: &rafikiv1.MemoryRow{Path: "work.notes", Id: "parent", Body: "parent memory"},
	}
	c := openTreeTestCockpit(t, s)
	runTreeTestCmd(c, treeKey(c, tea.KeyRight))
	treeKey(c, 'j')
	a.Eq("work.notes", c.tree.current().path)
	a.Len(c.tree.rows, 2)
	runTreeTestCmd(c, treeKey(c, tea.KeyEnter))
	a.Eq("parent memory", c.tree.opened.GetBody())
	a.Len(s.pathCalls, 2, "opening did not expand")
	runTreeTestCmd(c, treeKey(c, tea.KeyRight))
	a.Eq("work.notes", s.pathCalls[2].GetPrefix())
	a.Eq("parent memory", c.tree.opened.GetBody(), "expanding keeps the selected memory open")
	a.Len(c.tree.rows, 4, "one row for the parent plus two descendants")
	treeKey(c, 'D')
	a.Eq(int64(3), c.treeAsk.count, "subtree guard includes the node's own memory")
}

func TestTreeBrowserNoSlashInRows(t *testing.T) {
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	t.Setenv("XDG_CONFIG_HOME", t.TempDir())
	a := assert.NewAborting(t)
	const key = "child.noncanonical.x"
	s := &treeTestControl{
		paths: []*rafikiv1.MemoryPath{{Path: "child", Memories: 1}, {Path: "child.noncanonical", Memories: 1}},
		rows:  []*rafikiv1.MemoryRow{{Id: "legacy", Path: key, Body: "legacy body"}},
	}
	c := openTreeTestCockpit(t, s)
	for range 2 {
		runTreeTestCmd(c, treeKey(c, tea.KeyRight))
		treeKey(c, 'j')
	}
	a.Eq(key, c.tree.current().path)
	a.StrContains(c.tree.rowText(c.tree.current()), "x")
	a.NotStrContains(c.tree.rowText(c.tree.current()), "/")
	a.StrContains(c.tree.detailView(80, 20), key)
	runTreeTestCmd(c, treeKey(c, tea.KeyEnter))
	a.Eq("legacy body", c.tree.opened.GetBody())
	treeKey(c, 'd')
	a.StrContains(c.treeAsk.prompt(), key)
	runTreeTestCmd(c, treeKey(c, 'y'))
	a.EqDeep([][]string{{"legacy"}}, s.bulk)
}

func TestNewMemoryPromptRefusesSlash(t *testing.T) {
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	t.Setenv("XDG_CONFIG_HOME", t.TempDir())
	a := assert.NewAborting(t)
	s := &treeTestControl{}
	c := openTreeTestCockpit(t, s)
	treeKey(c, 'n')
	c.treePrompt.input.SetValue("projects.rafiki/note")
	a.Nil(treeKey(c, tea.KeyEnter))
	a.StrContains(c.notice, "dots, not slashes")
	a.NotNil(c.treePrompt)
	c.treePrompt.input.SetValue("projects.rafiki")
	a.Nil(treeKey(c, tea.KeyEnter))
	a.StrContains(c.notice, "namespace")
	a.Len(s.put, 0)
}
