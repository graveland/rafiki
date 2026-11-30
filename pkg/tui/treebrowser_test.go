// SPDX-License-Identifier: Apache-2.0

package tui

import (
	"context"
	"errors"
	"fmt"
	"net/http/httptest"
	"slices"
	"strings"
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
	moveSource  string
	moved       int
	page        func(*rafikiv1.MemoryTreeRequest) (*rafikiv1.MemoryTreeResponse, error)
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
	if s.page != nil {
		page, err := s.page(req.Msg)
		if err != nil {
			return nil, err
		}
		return connect.NewResponse(page), nil
	}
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
	ck.True(c.tree.nodes["work"].walk != nil, "old failure cannot cancel replacement load")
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
	s.moveSource = "a"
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

func treeMemoryIDs(b *treeBrowser) []string {
	var ids []string
	for _, row := range b.rows {
		if row.memory != nil {
			ids = append(ids, row.id)
		}
	}
	return ids
}

func TestTreeBrowserExactPathFollowsEveryPageToken(t *testing.T) {
	ck := assert.NewCollecting(t)
	const first, second = "opaque:short/+=", "opaque:empty/#="
	fullPage := make([]*rafikiv1.MemoryRow, memoryTreePageSize)
	for i := range fullPage {
		id := fmt.Sprintf("%03d", i)
		fullPage[i] = &rafikiv1.MemoryRow{Id: id, Path: "work", Name: id}
	}
	s := &treeTestControl{
		paths: []*rafikiv1.MemoryPath{{Path: "work", Memories: 201}, {Path: "work.branch", Memories: 1}},
		page: func(q *rafikiv1.MemoryTreeRequest) (*rafikiv1.MemoryTreeResponse, error) {
			switch q.GetPageToken() {
			case "":
				return &rafikiv1.MemoryTreeResponse{Memories: []*rafikiv1.MemoryRow{{Id: "first", Path: "work", Name: "first"}}, NextPageToken: first}, nil
			case first:
				return &rafikiv1.MemoryTreeResponse{Memories: []*rafikiv1.MemoryRow{{Id: "exclude", Path: "work.branch"}}, NextPageToken: second}, nil
			case second:
				return &rafikiv1.MemoryTreeResponse{Memories: fullPage}, nil
			default:
				return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("unexpected token"))
			}
		},
	}
	c := openTreeTestCockpit(t, s)
	cmd := treeKey(c, 'l')
	for i := range 3 {
		ck.Require().NotNil(cmd, "continuation for page %d", i)
		_, cmd = c.Update(cmd())
		if i < 2 {
			ck.Eq(0, len(treeMemoryIDs(c.tree)), "no incomplete outline published")
		}
	}
	ck.Nil(cmd, "empty token ends the walk even on a full page")
	ck.Require().Eq(3, len(s.outlines), "three bounded requests")
	for i, q := range s.outlines {
		ck.Eq([]string{"", first, second}[i], q.GetPageToken(), "opaque token unchanged")
		ck.Eq(int32(200), q.GetLimit(), "limit explicitly set on every page")
		ck.Eq("work", q.GetPath(), "unchanged prefix")
		ck.Eq(int32(1), q.GetDepth(), "exact-path projection uses depth one")
		ck.True(q.GetOmitBody(), "walk requests previews only")
	}
	ids := treeMemoryIDs(c.tree)
	ck.Require().Eq(201, len(ids), "exact path includes every matching row")
	ck.Eq("first", ids[0], "short first page retained")
	ck.Eq("199", ids[len(ids)-1], "last exact-path row retained")
	ck.False(slices.Contains(ids, "exclude"), "descendant excluded without stopping its continuation")
}

func TestTreeBrowserFilterModes(t *testing.T) {
	ck := assert.NewCollecting(t)
	// The fake daemon selects each mode's rows without client timestamp hints.
	// A client-side age predicate would wrongly drop these matching rows.
	s := &treeTestControl{
		paths: []*rafikiv1.MemoryPath{{Path: "work", Memories: 2}, {Path: "work.folded.deep", Memories: 3}},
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
				return &rafikiv1.MemoryTreeResponse{Memories: []*rafikiv1.MemoryRow{{Id: mode, Path: "work", Name: mode}}, NextPageToken: "next:" + mode}, nil
			}
			if q.GetPageToken() != "next:"+mode {
				return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("wrong continuation"))
			}
			return &rafikiv1.MemoryTreeResponse{Memories: []*rafikiv1.MemoryRow{{Id: mode + "-deep", Path: "work.folded.deep", Name: mode + "-deep", VerifiedAt: timestamppb.Now(), ReadAt: timestamppb.Now()}}}, nil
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
		ck.Require().NotNil(next, "short first page has continuation")
		ck.Eq(0, len(treeMemoryIDs(c.tree)), "no partial filter results")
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
				return &rafikiv1.MemoryTreeResponse{NextPageToken: "old-" + q.GetPath()}, nil
			}
			return &rafikiv1.MemoryTreeResponse{Memories: []*rafikiv1.MemoryRow{{Id: q.GetPath() + "-result", Path: q.GetPath() + ".folded", Name: "match"}}}, nil
		},
	}
	c := openTreeTestCockpit(t, s)
	_, aNext := c.Update(treeKey(c, 'f')())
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

	_, afterRefresh := c.Update(treeKey(c, 'r')())
	ck.Require().NotNil(afterRefresh, "refresh reloads active subtree")
	refreshReply := afterRefresh()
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

func TestTreeBrowserTruncatedPreviewFetchesFullDetailSeparately(t *testing.T) {
	ck := assert.NewCollecting(t)
	body := "actual complete legacy body\n" + strings.Repeat("x", 20000)
	s := &treeTestControl{
		paths: []*rafikiv1.MemoryPath{{Path: "work", Memories: 1}},
		rows:  []*rafikiv1.MemoryRow{{Id: "a", Path: "work", Name: "legacy", Body: "preview only", Truncated: true, Size: int32(len(body))}},
		fresh: &rafikiv1.MemoryRow{Id: "a", Path: "work", Name: "legacy", Body: body, Size: int32(len(body))},
	}
	c := openTreeTestCockpit(t, s)
	c.Update(treeKey(c, 'l')())
	treeKey(c, 'j')
	ck.StrContains(c.View().Content, "Truncated preview", "legacy outline labeled as truncated")
	ck.StrContains(c.View().Content, fmt.Sprintf("Size: %d bytes", len(body)), "reports full byte size")
	ck.Eq(0, s.gets, "selection alone does not fetch detail")
	c.Update(treeKey(c, tea.KeyEnter)())
	ck.Eq(1, s.gets, "explicit open uses GetMemory")
	ck.Eq(body, c.tree.opened.GetBody(), "full detail installed")
	ck.False(strings.Contains(c.View().Content, "Truncated preview"), "full detail uses no preview label")
	ck.True(c.tree.current().memory.GetTruncated(), "full body never replaces cached outline")
}

func TestTreeBrowserMoveRejectsReplacementWithoutRetry(t *testing.T) {
	ck := assert.NewCollecting(t)
	c, s, _ := treeEditFixture(t, false)
	s.moveSource = "a"
	treeKey(c, 'm')
	ck.Require().NotNil(c.treePrompt, "move captures selected row")
	c.treePrompt.input.SetValue("archive/item")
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
				return &rafikiv1.MemoryTreeResponse{Memories: []*rafikiv1.MemoryRow{{Id: "partial", Path: "work"}}, NextPageToken: "continue"}, nil
			}
			return nil, connect.NewError(connect.CodeUnavailable, errors.New("page unavailable"))
		},
	}
	c := openTreeTestCockpit(t, s)
	_, more := c.Update(treeKey(c, 'f')())
	ck.Require().NotNil(more, "continuation exists")
	_, cmd := c.Update(more())
	ck.Nil(cmd, "failed listing does not retry automatically")
	ck.Eq(0, len(treeMemoryIDs(c.tree)), "no misleading partial results")
	ck.StrContains(c.View().Content, "Subtree listing incomplete", "failure distinct from zero matches")
	ck.StrContains(c.notice, "page unavailable", "RPC error shown")
	ck.Eq(0, len(s.expected)+len(s.bulk), "failure triggers no deletion")
	_, fresh := c.Update(treeKey(c, 'r')())
	ck.Require().NotNil(fresh, "explicit refresh starts a new filter walk")
	c.Update(fresh())
	ck.Require().Eq(3, len(s.outlines), "only explicit refresh sends a third request")
	ck.Eq("", s.outlines[2].GetPageToken(), "refresh discards failed walk's cursor")
}

func TestTreeBrowserRepeatedPageTokenStops(t *testing.T) {
	ck := assert.NewCollecting(t)
	s := &treeTestControl{
		paths: []*rafikiv1.MemoryPath{{Path: "work", Memories: 2}},
		page: func(*rafikiv1.MemoryTreeRequest) (*rafikiv1.MemoryTreeResponse, error) {
			return &rafikiv1.MemoryTreeResponse{Memories: []*rafikiv1.MemoryRow{{Id: "partial", Path: "work"}}, NextPageToken: "cycle"}, nil
		},
	}
	c := openTreeTestCockpit(t, s)
	_, more := c.Update(treeKey(c, tea.KeyEnter)())
	ck.Require().NotNil(more, "first token can be followed")
	_, next := c.Update(more())
	ck.Nil(next, "a repeated token does not dispatch further")
	ck.Eq(2, len(s.outlines), "two requests only")
	ck.False(c.tree.current().node.expanded, "failed exact-path walk can be re-opened")
	ck.Eq(0, len(treeMemoryIDs(c.tree)), "incomplete listing is not shown as complete")
	ck.StrContains(c.notice, "repeated a page token", "operator sees why pagination stopped")
}
