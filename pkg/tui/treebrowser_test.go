// SPDX-License-Identifier: Apache-2.0

package tui

import (
	"context"
	"errors"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	tea "charm.land/bubbletea/v2"
	"connectrpc.com/connect"
	"github.com/multigres/testkit/assert"
	"google.golang.org/protobuf/types/known/timestamppb"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/gen/rafiki/v1/rafikiv1connect"
)

type treeTestControl struct {
	rafikiv1connect.UnimplementedControlHandler
	paths       []*rafikiv1.MemoryPath
	pathsErr    error
	rows        []*rafikiv1.MemoryRow
	actual      int64
	expected    []*int32
	deletions   int64
	bulk        [][]string
	bulkMissing bool
	moves       []*rafikiv1.MoveMemoryRequest
	verifies    []*rafikiv1.VerifyMemoryRequest
	outlines    []*rafikiv1.MemoryTreeRequest
	put         []*rafikiv1.PutMemoryRequest
	fresh       *rafikiv1.MemoryRow
	conflict    bool
	putErr      error
	getErr      error
	gets        int
}

func (s *treeTestControl) MemoryPaths(context.Context, *connect.Request[rafikiv1.MemoryPathsRequest]) (*connect.Response[rafikiv1.MemoryPathsResponse], error) {
	if s.pathsErr != nil {
		return nil, s.pathsErr
	}
	return connect.NewResponse(&rafikiv1.MemoryPathsResponse{Paths: s.paths}), nil
}

func (s *treeTestControl) MemoryTree(_ context.Context, req *connect.Request[rafikiv1.MemoryTreeRequest]) (*connect.Response[rafikiv1.MemoryTreeResponse], error) {
	s.outlines = append(s.outlines, req.Msg)
	return connect.NewResponse(&rafikiv1.MemoryTreeResponse{Memories: s.rows}), nil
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
	_, handler := rafikiv1connect.NewControlHandler(control)
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	c := NewCockpit(Options{BaseURL: server.URL})
	c.Update(tea.WindowSizeMsg{Width: 100, Height: 28})
	_, cmd := c.Update(tea.KeyPressMsg{Code: 'z', Mod: tea.ModCtrl})
	assert.NewAborting(t).NotNil(cmd, "memory toggle requests paths")
	c.Update(cmd())
	assert.NewAborting(t).NotNil(c.tree, "memory toggle opens the browser")
	return c
}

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
	s := &treeTestControl{paths: []*rafikiv1.MemoryPath{{Path: "work.api", Memories: 1, UpdatedAt: updated}, {Path: "work.api.notes", Memories: 2}}, rows: []*rafikiv1.MemoryRow{{Id: "api", Path: "work.api", Name: "details"}, {Id: "notes", Path: "work.api.notes"}}}
	c := openTreeTestCockpit(t, s)
	ck.Eq("work", c.tree.current().path, "synthetic parent")
	ck.Eq(int64(3), c.tree.current().node.total, "subtree count")
	ck.Eq(updated.AsTime(), c.tree.current().node.updated.AsTime(), "last update")
	ck.Nil(treeKey(c, 'l'), "synthetic parent has no leaf RPC")
	treeKey(c, 'j')
	cmd := treeKey(c, 'l')
	ck.Require().NotNil(cmd, "expand with bodies omitted")
	c.Update(cmd())
	ck.Require().Eq(1, len(s.outlines), "one outline call")
	ck.True(s.outlines[0].GetOmitBody(), "uses outline mode")
	ck.Eq(int32(1), s.outlines[0].GetDepth(), "bounded depth")
	ck.Eq("work.api", s.outlines[0].GetPath(), "correct path")
	ck.Require().Eq(4, len(c.tree.rows), "three paths and exact-path leaf only")
	ck.Eq("api", c.tree.rows[2].id, "outline leaf")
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

func TestTreeBrowserFilterModes(t *testing.T) {
	ck := assert.NewCollecting(t)
	now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	stamp := func(d int) *timestamppb.Timestamp { return timestamppb.New(now.AddDate(0, 0, d)) }
	b := newTreeBrowser()
	b.applyPaths([]*rafikiv1.MemoryPath{{Path: "work.api", Memories: 3}, {Path: "other", Memories: 1}}, now)
	b.nodes["work"].expanded = true
	b.nodes["work.api"].expanded = true
	b.nodes["work.api"].leaves = []*rafikiv1.MemoryRow{
		{Id: "expired", ValidUntil: stamp(-1), VerifiedAt: stamp(-31), ReadAt: stamp(-1)},
		{Id: "fresh", ValidUntil: stamp(1), VerifiedAt: stamp(-30), ReadAt: stamp(-90)},
		{Id: "unset"}, {Id: "read-old", VerifiedAt: stamp(-2), ReadAt: stamp(-91)},
	}
	for _, tt := range []struct {
		mode treeFilter
		want []string
	}{
		{treeAll, []string{"expired", "fresh", "unset", "read-old"}},
		{treeExpired, []string{"expired"}}, {treeUnverified, []string{"expired", "unset"}}, {treeUnread, []string{"unset", "read-old"}},
	} {
		b.mode = tt.mode
		b.rebuild(now)
		var ids []string
		for _, row := range b.rows {
			if row.id != "" {
				ids = append(ids, row.id)
			}
		}
		ck.EqDeep(tt.want, ids, tt.mode.String())
	}
	b.query = "api"
	b.rebuild(now)
	ck.Eq("work", b.rows[0].path, "matching path keeps ancestors")
	ck.False(slices.ContainsFunc(b.rows, func(row treeLine) bool { return row.path == "other" }), "unmatched path hidden")
}

func TestTreeBrowserDeleteSubtreeAsksWithCount(t *testing.T) {
	ck := assert.NewCollecting(t)
	s := &treeTestControl{paths: []*rafikiv1.MemoryPath{{Path: "work", Memories: 1}, {Path: "work.api", Memories: 2}}, actual: 3}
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
	s := &treeTestControl{paths: []*rafikiv1.MemoryPath{{Path: "work", Memories: 2}}, rows: []*rafikiv1.MemoryRow{{Path: "work", Name: "a", Id: "a"}, {Path: "work", Name: "b", Id: "b"}}}
	c := openTreeTestCockpit(t, s)
	c.Update(treeKey(c, 'l')())
	treeKey(c, 'j')
	treeKey(c, tea.KeySpace)
	treeKey(c, 'j')
	treeKey(c, tea.KeySpace)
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
	return connect.NewResponse(&rafikiv1.MoveMemoryResponse{}), nil
}

func (s *treeTestControl) VerifyMemory(_ context.Context, req *connect.Request[rafikiv1.VerifyMemoryRequest]) (*connect.Response[rafikiv1.VerifyMemoryResponse], error) {
	s.verifies = append(s.verifies, req.Msg)
	return connect.NewResponse(&rafikiv1.VerifyMemoryResponse{}), nil
}

func TestTreeBrowserSingleDeleteArmsAndUsesDisplayedID(t *testing.T) {
	for _, missing := range []bool{false, true} {
		label := "live ID"
		if missing {
			label = "replaced ID"
		}
		t.Run(label, func(t *testing.T) {
			ck := assert.NewCollecting(t)
			c, s, _ := treeEditFixture(t, false)
			s.bulkMissing = missing
			ck.Nil(treeKey(c, 'd'), "first d only arms")
			ck.StrContains(c.notice, "press d again", "arming notice")
			treeKey(c, 'b')
			ck.Nil(treeKey(c, 'd'), "other key disarms")
			c.tree.armedUntil = time.Now().Add(-time.Second)
			ck.Nil(treeKey(c, 'd'), "expired arm cannot delete")
			ck.Eq(0, len(s.bulk), "none of the arming presses dispatched")
			cmd := treeKey(c, 'd')
			ck.Require().NotNil(cmd, "repeat within window dispatches")
			ck.Nil(treeKey(c, 'd'), "busy repeat cannot send another delete")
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

	old := c.tree.refresh()
	oldPaths := treeReadMsg{c.tree, treeReadResult{request: old, paths: s.paths}}
	_, leaves := c.Update(oldPaths)
	ck.Require().NotNil(leaves, "expanded path reloads leaves")
	oldLeaves := leaves().(treeReadMsg)
	oldLeaves.result.err = errors.New("old leaf failure")
	fresh := c.tree.refresh()
	_, currentLeaves := c.Update(treeReadMsg{c.tree, treeReadResult{request: fresh, paths: s.paths}})
	c.Update(oldLeaves)
	ck.True(c.tree.nodes["work"].loading, "old failure cannot cancel replacement load")
	ck.Eq("", c.notice, "stale error not displayed")
	c.Update(currentLeaves())
	ck.True(c.tree.nodes["work"].loaded, "current reply loads leaves")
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
	c.Update(open())
	verifyResult := verify()
	_, next = c.Update(verifyResult)
	ck.Nil(next, "old mutation reply cannot refresh reopened browser")
	ck.Require().Eq(1, len(s.verifies), "one verify RPC")
	ck.Eq("work", s.verifies[0].GetPath(), "selected path verified")
	ck.Eq("a", s.verifies[0].GetName(), "selected name verified")
}

func TestTreeBrowserMoveFilterAndCloseKeys(t *testing.T) {
	ck := assert.NewCollecting(t)
	c, s, _ := treeEditFixture(t, false)
	treeKey(c, 'm')
	ck.Require().NotNil(c.treePrompt, "move asks for destination")
	c.treePrompt.input.SetValue("archive/item")
	cmd := treeKey(c, tea.KeyEnter)
	ck.Require().NotNil(cmd, "move issued")
	c.Update(cmd())
	ck.Require().Eq(1, len(s.moves), "one move submitted")
	move := s.moves[0]
	ck.Eq("work", move.GetFromPath(), "selected source path")
	ck.Eq("a", move.GetFromName(), "selected source name")
	ck.Eq("archive", move.GetToPath(), "typed destination path")
	ck.Eq("item", move.GetToName(), "typed destination name")

	treeKey(c, 'f')
	ck.Eq(treeExpired, c.tree.mode, "f cycles through modes")
	ck.Require().Eq(1, len(c.tree.rows), "filter hides nonexpired leaf loaded through Connect")
	treeKey(c, '/')
	c.Update(tea.PasteMsg{Content: "Other"})
	treeKey(c, tea.KeyEnter)
	ck.Eq("other", c.tree.query, "accepts typed path filter")
	ck.Eq(0, len(c.tree.rows), "unmatched paths hidden")
	ck.Eq("", c.ta.Value(), "keys and paste never entered cockpit input")

	for _, keyCode := range []rune{'z', tea.KeyEscape} {
		if c.tree == nil {
			_, open := c.Update(tea.KeyPressMsg{Code: 'z', Mod: tea.ModCtrl})
			c.Update(open())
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
