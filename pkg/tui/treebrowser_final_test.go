// SPDX-License-Identifier: Apache-2.0

package tui

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	tea "charm.land/bubbletea/v2"
	"connectrpc.com/connect"
	"github.com/multigres/testkit/assert"
	pb "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/gen/rafiki/v1/rafikiv1connect"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func submitBrowserTestPrompt(c *Cockpit, text string) tea.Cmd {
	c.Update(tea.PasteMsg{Content: text})
	return treeKey(c, tea.KeyEnter)
}

func TestTreeBrowserReplacementRetainsDraft(t *testing.T) {
	ck := assert.NewAborting(t)
	treeEditorScript(t)
	c, s, base := treeEditFixture(t, false)
	s.fresh = proto.CloneOf(base)
	s.fresh.Id, s.fresh.Body = "replacement", "new body"
	s.cas = true
	_, save := c.Update(completeTestTreeEditor(t, treeKey(c, 'e')().(treeEditorLaunch)))
	c.Update(save().(tea.BatchMsg)[1]())
	ck.Eq("new body", s.fresh.GetBody(), "same-version replacement untouched")
	ck.NotNil(c.treeDraft.fresh, "incarnation mismatch prompts for a decision")
	ck.Eq("edited\n", c.treeDraft.edit.body)
	ck.Eq(2, s.gets, "no write preflight, only the original detail and conflict read")
}

func TestTreeBrowserExpiry(t *testing.T) {
	ck := assert.NewAborting(t)
	c, s, base := treeEditFixture(t, false)
	s.fresh = proto.CloneOf(base)
	s.cas = true
	date := "2031-02-03T05:00:00+01:00"
	treeKey(c, 'u')
	ck.NotNil(c.treePrompt, "expiry action opens a prompt")
	ck.Nil(submitBrowserTestPrompt(c, "tomorrow"), "invalid time does not write")
	ck.StrContains(c.notice, "RFC3339")
	treeKey(c, tea.KeyEscape)
	for _, value := range []string{date, "", date} {
		if len(s.put) == 2 {
			s.fresh = proto.CloneOf(base)
			s.fresh.Id = "replacement"
		}
		treeKey(c, 'u')
		ck.NotNil(c.treePrompt, "expiry action opens a prompt")
		cmd := submitBrowserTestPrompt(c, value)
		ck.NotNil(cmd, "valid expiry submits a save")
		_, refresh := c.Update(cmd())
		p := s.put[len(s.put)-1]
		ck.Eq(base.GetId(), p.GetExpectMemoryId())
		ck.Eq(base.GetVersion(), p.GetExpectVersion())
		ck.Eq(base.GetBody(), p.GetBody())
		ck.Eq(base.GetMetaJson(), p.GetMetaJson())
		if value == "" {
			ck.Nil(p.ValidUntil, "clear sends no timestamp")
		} else {
			parsed, _ := time.Parse(time.RFC3339, date)
			ck.Eq(parsed.UTC(), p.GetValidUntil().AsTime())
		}
		if len(s.put) < 3 {
			c.Update(refresh())
			c.Update(treeKey(c, 'l')())
			treeKey(c, 'j')
			c.Update(treeKey(c, tea.KeyEnter)())
		}
	}
	ck.NotNil(c.treeDraft.fresh, "stale expiry change conflicts")
	ck.Eq(base.GetValidUntil().AsTime(), s.fresh.GetValidUntil().AsTime(), "replacement expiry unchanged")
}

func TestTreeBrowserMetadataPrune(t *testing.T) {
	for _, legacy := range []string{"", "first", "continuation"} {
		t.Run("legacy="+legacy, func(t *testing.T) {
			ck := assert.NewAborting(t)
			match := &pb.MemoryRow{Id: "match", Name: "match", Path: "work.folded"}
			other := &pb.MemoryRow{Id: "other", Name: "other", Path: "work"}
			const predicate = `{"tag":"prune"}`
			s := &treeTestControl{paths: []*pb.MemoryPath{{Path: "work", Memories: 2}}, rows: []*pb.MemoryRow{other}}
			s.page = func(q *pb.MemoryTreeRequest) (*pb.MemoryTreeResponse, error) {
				if q.GetMetaJson() != predicate || q.GetPath() != "work" || (legacy == "first" && q.GetPageToken() == "") || (legacy == "continuation" && q.GetPageToken() != "") {
					return &pb.MemoryTreeResponse{Memories: []*pb.MemoryRow{other}}, nil
				}
				if q.GetPageToken() == "" {
					return &pb.MemoryTreeResponse{FiltersApplied: true, Memories: []*pb.MemoryRow{match}, NextPageToken: "after"}, nil
				}
				return &pb.MemoryTreeResponse{FiltersApplied: true}, nil
			}
			c := openTreeTestCockpit(t, s)
			c.Update(treeKey(c, 'l')())
			treeKey(c, 'j')
			treeKey(c, ' ')
			treeKey(c, 'k') // preexisting nonmatching mark
			treeKey(c, 'F')
			ck.NotNil(c.treePrompt, "metadata predicate prompt")
			ck.Nil(submitBrowserTestPrompt(c, "null"), "non-object predicate is not sent")
			ck.Empty(s.outlines)
			c.Update(tea.KeyPressMsg{Code: 'u', Mod: tea.ModCtrl})
			first := submitBrowserTestPrompt(c, predicate)
			ck.NotNil(first, "predicate is sent to Control")
			c.Update(first())
			if legacy != "first" {
				next := treeKey(c, 'j')
				ck.NotNil(next, "movement prefetches a single continuation")
				treeKey(c, ' ')
				c.Update(next())
			}
			ck.False(c.tree.selectLine(treeSelection{path: "work", id: "other"}), "unfiltered row never shown")
			treeKey(c, 'X')
			if legacy != "" {
				ck.Nil(c.treeAsk, "missing marker blocks pruning")
				ck.StrContains(c.notice, "did not acknowledge")
				return
			}
			ck.NotNil(c.treeAsk, "prune asks for confirmation")
			ck.Len(s.outlines, 2, "one read per page, no auto-drain")
			ck.Empty(s.bulk, "nothing deleted before confirmation")
			ck.EqDeep([]string{"match"}, c.treeAsk.ids)
			c.Update(treeKey(c, 'y')())
			ck.EqDeep([][]string{{"match"}}, s.bulk)
		})
	}
}

func (s *treeTestControl) GetHistory(_ context.Context, req *connect.Request[pb.GetHistoryRequest]) (*connect.Response[pb.GetHistoryResponse], error) {
	s.writerHistory = append(s.writerHistory, req.Msg)
	if s.writerDenied {
		return nil, connect.NewError(connect.CodeNotFound, errors.New("conversation not found"))
	}
	return connect.NewResponse(&pb.GetHistoryResponse{Events: []*pb.Event{{ChildId: req.Msg.GetChildId(), Payload: &pb.Event_UserMessage{UserMessage: &pb.UserMessage{Content: []*pb.ContentBlock{{Block: &pb.ContentBlock_Text{Text: &pb.TextBlock{Text: "writer transcript witness"}}}}}}}}}), nil
}

func TestTreeBrowserWriterTranscript(t *testing.T) {
	for _, tc := range []struct {
		child, conv string
		denied      bool
	}{{"c_writer", "closed-conversation", false}, {"c_writer", "", false}, {"", "private-conversation", true}, {"", "", false}} {
		t.Run(tc.child+"/"+tc.conv, func(t *testing.T) {
			ck := assert.NewAborting(t)
			c, s, row := treeEditFixture(t, false)
			row.UpdatedByChildId, row.UpdatedByConversationId = tc.child, tc.conv
			c.Update(treeKey(c, tea.KeyEnter)())
			s.writerDenied = tc.denied
			cmd := treeKey(c, 'w')
			if tc.child == "" && tc.conv == "" {
				ck.Nil(cmd)
				ck.StrContains(c.notice, "no writer attribution")
				return
			}
			ck.NotNil(cmd, "writer action reads authorized history")
			c.Update(cmd())
			ck.Len(s.writerHistory, 1)
			ck.Eq(tc.conv, s.writerHistory[0].GetConversationId())
			if tc.conv == "" {
				ck.Eq(tc.child, s.writerHistory[0].GetChildId())
			} else {
				ck.Eq("", s.writerHistory[0].GetChildId())
			}
			if tc.denied {
				ck.StrContains(c.notice, "history unavailable")
				return
			}
			ck.StrContains(c.View().Content, "writer transcript witness")
			treeKey(c, tea.KeyEscape)
			ck.StrContains(c.View().Content, "Last writer:", "esc returns to memory detail")
		})
	}
}

func TestTreeBrowserWriterDoesNotStrandDetailRefresh(t *testing.T) {
	ck := assert.NewAborting(t)
	c, s, row := treeEditFixture(t, false)
	c.tree.opened.UpdatedByConversationId = "writer-conversation"
	fresh := proto.CloneOf(row)
	fresh.Body = "refreshed while reading history"
	s.fresh = fresh
	refresh := c.refreshTreeDetail()
	ck.NotNil(refresh)
	held := refresh()
	history := treeKey(c, 'w')
	ck.NotNil(history)
	c.Update(history())
	ck.StrContains(c.View().Content, "writer transcript witness")
	treeKey(c, tea.KeyEscape)
	c.Update(held)
	ck.NotNil(c.refreshTreeDetail(), "a later live refresh must be able to start")
	ck.Eq(fresh.Body, c.tree.opened.GetBody(), "held detail reply was accepted")
}

func (s *treeTestControl) AddTasks(_ context.Context, req *connect.Request[pb.AddTasksRequest]) (*connect.Response[pb.AddTasksResponse], error) {
	s.addTasks = append(s.addTasks, req.Msg)
	return connect.NewResponse(&pb.AddTasksResponse{}), nil
}

func (s *treeTestControl) SetTaskContent(_ context.Context, req *connect.Request[pb.SetTaskContentRequest]) (*connect.Response[pb.SetTaskContentResponse], error) {
	s.editTasks = append(s.editTasks, req.Msg)
	return connect.NewResponse(&pb.SetTaskContentResponse{}), nil
}

func TestTreeBrowserRootTasks(t *testing.T) {
	for _, mode := range []string{"first on path", "root sibling", "new path"} {
		t.Run(mode, func(t *testing.T) {
			ck := assert.NewAborting(t)
			s := &treeTestControl{}
			if mode != "new path" {
				s.paths = []*pb.MemoryPath{{Path: "project"}}
			}
			c := openTreeTestCockpit(t, s)
			if mode == "root sibling" {
				c.tree.rows = append(c.tree.rows, treeLine{treeSelection: treeSelection{path: "project", taskRef: "1.2"}, task: &pb.TaskRow{Scope: "project", Handle: "1.2"}})
				c.tree.cursor = 1
			}
			treeKey(c, 'A')
			ck.NotNil(c.treePrompt, "root task action opens a prompt")
			if mode == "new path" {
				submitBrowserTestPrompt(c, "project")
				ck.NotNil(c.treePrompt, "scope leads to content prompt")
			}
			cmd := submitBrowserTestPrompt(c, "new root")
			ck.NotNil(cmd)
			c.Update(cmd())
			ck.Len(s.addTasks, 1)
			ck.Eq("project", s.addTasks[0].GetLedger())
			ck.Eq("", s.addTasks[0].GetParent())
			ck.Eq("new root", s.addTasks[0].GetItems()[0].GetContent())
		})
	}
}

func TestTreeBrowserEditTaskContent(t *testing.T) {
	ck := assert.NewAborting(t)
	s := &treeTestControl{}
	c := openTreeTestCockpit(t, s)
	c.tree.rows = append(c.tree.rows, treeLine{treeSelection: treeSelection{path: "project", taskRef: "1.2"}, task: &pb.TaskRow{Scope: "project", Handle: "1.2", Content: "before"}})
	treeKey(c, 'e')
	ck.NotNil(c.treePrompt, "task edit opens content prompt")
	c.Update(tea.KeyPressMsg{Code: 'u', Mod: tea.ModCtrl})
	c.Update(tea.PasteMsg{Content: "after\nnext"})
	_, cmd := c.Update(tea.KeyPressMsg{Code: 's', Mod: tea.ModCtrl})
	ck.NotNil(cmd)
	c.Update(cmd())
	ck.Len(s.editTasks, 1)
	ck.Eq("project", s.editTasks[0].GetLedger())
	ck.Eq("1.2", s.editTasks[0].GetRef())
	ck.Eq("after\nnext", s.editTasks[0].GetContent())
}

func TestTreeBrowserTaskEditorRefusesLossySeed(t *testing.T) {
	ck := assert.NewAborting(t)
	s := &treeTestControl{}
	c := openTreeTestCockpit(t, s)
	task := &pb.TaskRow{Scope: "project", Handle: "1.2", Content: "keep\tthis tab"}
	c.tree.rows = append(c.tree.rows, treeLine{treeSelection: treeSelection{path: task.Scope, taskRef: task.Handle}, task: task})
	treeKey(c, 'e')
	_, save := c.Update(tea.KeyPressMsg{Code: 's', Mod: tea.ModCtrl})
	if save != nil {
		c.Update(save())
	}
	ck.Len(s.editTasks, 0, "immediate save must not rewrite the original task")
	ck.Nil(c.treePrompt, "lossy editor never opens")
	ck.StrContains(c.notice, "cannot preserve")
}

// This server registers only the legacy write URL and treats the new fields
// as unknown. The original route would successfully overwrite a live row.
type legacyTreeMemoryServer struct {
	rafikiv1connect.UnimplementedControlHandler
	writes int
	live   *pb.MemoryRow
}

func (s *legacyTreeMemoryServer) PutMemory(_ context.Context, req *connect.Request[pb.PutMemoryRequest]) (*connect.Response[pb.PutMemoryResponse], error) {
	s.writes++
	s.live.Body = req.Msg.GetBody()
	s.live.ValidUntil = req.Msg.GetValidUntil()
	return connect.NewResponse(&pb.PutMemoryResponse{Memory: s.live}), nil
}

func TestTreeBrowserGuardedWritesRefuseLegacyDaemon(t *testing.T) {
	for _, kind := range []string{"body", "expiry", "create"} {
		t.Run(kind, func(t *testing.T) {
			ck := assert.NewAborting(t)
			base := &pb.MemoryRow{Id: "original", Version: 1, Path: "work", Name: "note", Body: "original"}
			s := &legacyTreeMemoryServer{live: &pb.MemoryRow{Id: "replacement", Version: 1, Body: "replacement"}}
			_, handler := rafikiv1connect.NewControlHandler(s)
			mux := http.NewServeMux()
			mux.Handle(rafikiv1connect.ControlPutMemoryProcedure, handler)
			server := httptest.NewServer(mux)
			t.Cleanup(server.Close)
			c := NewCockpit(Options{BaseURL: server.URL})
			edit := treeEdit{base: base, body: "unsaved"}
			switch kind {
			case "expiry":
				edit.body = base.GetBody()
				edit.expiry = &treeExpiry{value: timestamppb.New(time.Unix(2000000000, 0))}
			case "create":
				edit.base = &pb.MemoryRow{Path: base.Path, Name: base.Name}
				edit.create = true
			}
			c.Update(c.saveTreeEdit(edit)())
			ck.Eq(0, s.writes, "no unsafe legacy mutation or fallback")
			ck.Eq("replacement", s.live.GetBody())
			ck.StrContains(c.notice, "upgrade the daemon")
			ck.NotNil(c.treeDraft.edit, "draft remains recoverable")
			ck.Eq(edit.body, c.treeDraft.edit.body)
			ck.Eq(edit.expiry, c.treeDraft.edit.expiry, "expiry intent is retained")
		})
	}
}

func TestTreeBrowserEditRefusesMissingBaseID(t *testing.T) {
	ck := assert.NewAborting(t)
	c, s, base := treeEditFixture(t, false)
	withoutID := proto.CloneOf(base)
	withoutID.Id = ""
	cmd := c.saveTreeEdit(treeEdit{base: withoutID, body: "draft"})
	if cmd != nil {
		c.Update(cmd())
	}
	ck.Len(s.put, 0, "a browser edit without a base ID must not send any write")
	ck.NotNil(c.treeDraft.edit)
	ck.Eq("draft", c.treeDraft.edit.body)
}
