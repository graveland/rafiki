// SPDX-License-Identifier: Apache-2.0

package connectapi

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"connectrpc.com/connect"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/recall"
	"go.graveland.dev/rafiki/pkg/tasks"

	"github.com/multigres/testkit/assert"
)

type fakeTaskLister struct {
	got  protocol.TaskListRequest
	rows []tasks.Task
	err  error
}

func (f *fakeTaskLister) TaskList(_ context.Context, r protocol.TaskListRequest) ([]tasks.Task, error) {
	f.got = r
	return f.rows, f.err
}

func TestListTasksMapsRowsOntoTheWire(t *testing.T) {
	c := assert.NewCollecting(t)
	f := &fakeTaskLister{rows: []tasks.Task{
		{Handle: "1", Content: "read the design", Status: tasks.StatusCompleted},
		{Handle: "2.1", Content: "wire the rollup", ActiveForm: "wiring the rollup",
			Status: tasks.StatusInProgress, Assignee: "c9", ConversationID: "conv-9"},
	}}
	s := NewServer(nil)
	s.SetTaskLister(f)

	resp, err := s.ListTasks(context.Background(),
		connect.NewRequest(&rafikiv1.ListTasksRequest{ConversationId: "conv-1"}))
	c.Require().NoError(err, "ListTasks")
	c.Eq("conv-1", f.got.ConversationID, "conversation id not forwarded")
	rows := resp.Msg.GetTasks()
	c.Require().Len(rows, 2, "got %d rows, want 2", len(rows))
	if rows[1].GetHandle() != "2.1" || rows[1].GetAssignee() != "c9" {
		t.Errorf("row 1 mapped wrong: %+v", rows[1])
	}
	c.Eq(string(tasks.StatusCompleted), rows[0].GetStatus(), "status not carried")
}

// TestTaskRowCarriesConversationID pins the framed row's conversation id on
// the Connect wire. The task row serialized tasks.Task
// untagged, so ConversationID rode every response, and `rafiki tasks`' CHILD
// column rendered it -- the Connect TaskRow dropped it and Task 4.1's CLI
// conversion lost the column as a result. It is a conversation id, not a
// child id (the child working the row is assignee), so it lands under its own
// name rather than a child-shaped one.
func TestTaskRowCarriesConversationID(t *testing.T) {
	c := assert.NewCollecting(t)
	f := &fakeTaskLister{rows: []tasks.Task{
		{Handle: "2.1", Content: "wire the rollup", Status: tasks.StatusInProgress,
			Assignee: "c9", ConversationID: "conv-9"},
	}}
	s := NewServer(nil)
	s.SetTaskLister(f)

	resp, err := s.ListTasks(context.Background(),
		connect.NewRequest(&rafikiv1.ListTasksRequest{}))
	c.Require().NoError(err, "ListTasks")
	rows := resp.Msg.GetTasks()
	c.Require().Len(rows, 1, "got %d rows, want 1", len(rows))
	c.Eq("conv-9", rows[0].GetConversationId(), "ConversationId")
}

// No lister configured is not an error the cockpit should render as a failure:
// a daemon with no database has no ledger and the box simply stays hidden.
func TestListTasksWithNoListerIsEmpty(t *testing.T) {
	c := assert.NewCollecting(t)
	s := NewServer(nil)
	resp, err := s.ListTasks(context.Background(),
		connect.NewRequest(&rafikiv1.ListTasksRequest{}))
	c.Require().NoError(err, "ListTasks")
	c.Empty(resp.Msg.GetTasks(), "got rows from a server with no lister")
}

// tasks.ListFilter.Limit == 0 means UNLIMITED, and conversation_id empty means
// every conversation -- so an unclamped call can materialise the whole ledger.
// The frame verb has clamped to 2000 all along.
func TestListTasksClampsRowCount(t *testing.T) {
	c := assert.NewCollecting(t)
	f := &fakeTaskLister{}
	s := NewServer(nil)
	s.SetTaskLister(f)

	_, err := s.ListTasks(context.Background(),
		connect.NewRequest(&rafikiv1.ListTasksRequest{}))
	c.Require().NoError(err, "ListTasks")
	c.Eq(taskListMaxRows, f.got.Limit, "Limit")
}

// TestListTasksForwardsChildIDStatusAndLimit pins the framed TaskListRequest
// parity fields: child_id maps to Assignee (Controller.TaskList's own
// mapping), status forwards verbatim, and an explicit limit under the
// ceiling survives instead of being replaced by taskListMaxRows.
func TestListTasksForwardsChildIDStatusAndLimit(t *testing.T) {
	c := assert.NewCollecting(t)
	f := &fakeTaskLister{}
	s := NewServer(nil)
	s.SetTaskLister(f)

	_, err := s.ListTasks(context.Background(), connect.NewRequest(&rafikiv1.ListTasksRequest{
		ConversationId: "conv-1", ChildId: "c9", Status: "in_progress", Limit: 5,
	}))
	c.Require().NoError(err, "ListTasks")
	c.Eq("c9", f.got.ChildID, "ChildID")
	c.Eq("in_progress", f.got.Status, "Status")
	c.Eq(5, f.got.Limit, "Limit")
}

// TestListTasksOverLimitStillClamps mirrors TestListTasksClampsRowCount for an
// explicit, too-large wire limit: the ceiling applies to a caller-supplied
// value too, not only to the unset (zero) case.
func TestListTasksOverLimitStillClamps(t *testing.T) {
	c := assert.NewCollecting(t)
	f := &fakeTaskLister{}
	s := NewServer(nil)
	s.SetTaskLister(f)

	_, err := s.ListTasks(context.Background(), connect.NewRequest(&rafikiv1.ListTasksRequest{
		Limit: taskListMaxRows + 500,
	}))
	c.Require().NoError(err, "ListTasks")
	c.Eq(taskListMaxRows, f.got.Limit, "Limit")
}

// TestListTasksAllOrIncludeDroppedBothMeanIncludeDropped pins ruling 3: the
// handler treats include_dropped OR all set as include-dropped, and both
// spellings stay on the wire (control.proto's comment on ListTasksRequest).
func TestListTasksAllOrIncludeDroppedBothMeanIncludeDropped(t *testing.T) {
	cases := []struct {
		name           string
		includeDropped bool
		all            bool
	}{
		{"neither", false, false},
		{"include_dropped only", true, false},
		{"all only", false, true},
		{"both", true, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewCollecting(t)
			f := &fakeTaskLister{}
			s := NewServer(nil)
			s.SetTaskLister(f)

			_, err := s.ListTasks(context.Background(), connect.NewRequest(&rafikiv1.ListTasksRequest{
				IncludeDropped: tc.includeDropped, All: tc.all,
			}))
			c.Require().NoError(err, "ListTasks")
			want := tc.includeDropped || tc.all
			c.Eq(want, f.got.All, "All (include-dropped)")
		})
	}
}

// rafiki requires a database, so a ledger that cannot answer is a real
// failure. Disguising it as an empty list hides a broken daemon behind a
// cockpit that simply shows no tasks.
func TestListTasksSurfacesAStoreError(t *testing.T) {
	f := &fakeTaskLister{err: errors.New("task ledger unavailable")}
	s := NewServer(nil)
	s.SetTaskLister(f)

	_, err := s.ListTasks(context.Background(),
		connect.NewRequest(&rafikiv1.ListTasksRequest{}))
	assert.NewCollecting(t).Error(err, "a store error must not be reported as an empty list")
}

func TestTaskRPCErrorMapping(t *testing.T) {
	for _, tc := range []struct {
		err  error
		code connect.Code
	}{
		{tasks.ErrNotFound, connect.CodeNotFound},
		{tasks.ErrAssigned, connect.CodeFailedPrecondition},
		{tasks.ErrClaimed, connect.CodeFailedPrecondition},
		{tasks.ErrNotClaimable, connect.CodeFailedPrecondition},
		{tasks.ErrNameTaken, connect.CodeAlreadyExists},
		{tasks.ErrInvalidStatus, connect.CodeInvalidArgument},
		{tasks.ErrDropReason, connect.CodeInvalidArgument},
		{tasks.ErrCycle, connect.CodeInvalidArgument},
		{tasks.ErrBadName, connect.CodeInvalidArgument},
		{tasks.ErrCrossLedger, connect.CodeInvalidArgument},
		{tasks.ErrEmptyAssignee, connect.CodeInvalidArgument},
		{errors.New("private backend failure"), connect.CodeInternal},
	} {
		t.Run(tc.err.Error(), func(t *testing.T) {
			err := taskRPCError(fmt.Errorf("wrapped: %w", tc.err))
			assert.NewAborting(t).Eq(tc.code, connect.CodeOf(err))
		})
	}
}

func TestListTasksLedgerExclusive(t *testing.T) {
	for _, req := range []*rafikiv1.ListTasksRequest{
		{Ledger: "project", ConversationId: "conv"},
		{Ledger: "project", OwnerChildId: "c_child"},
		{Ledger: "project", ScopeUnder: "root"},
		{ConversationId: "conv", OwnerChildId: "c_child"},
		{ScopeUnder: "root", OwnerChildId: "c_child"},
	} {
		var s Server
		_, err := s.ListTasks(t.Context(), connect.NewRequest(req))
		assert.NewAborting(t).Eq(connect.CodeInvalidArgument, connect.CodeOf(err), "%v", req)
	}
}

func TestTaskLegacyChildScopeRemainsReadable(t *testing.T) {
	ck := assert.NewAborting(t)
	store := tasks.NewMemoryStore()
	ledger := tasks.Ledger{OwnerUserID: "owner", Scope: "child.legacy"}
	_, err := store.Add(t.Context(), ledger, "", []tasks.NewTask{{Content: "legacy"}})
	ck.NoError(err)
	var s Server
	s.SetTaskLedgerSource(func(context.Context) TaskLedgerBinding {
		return TaskLedgerBinding{Store: store, OwnerUserID: ledger.OwnerUserID}
	})
	resp, err := s.ListTasks(t.Context(), connect.NewRequest(&rafikiv1.ListTasksRequest{Ledger: ledger.Scope}))
	ck.NoError(err)
	ck.Len(resp.Msg.GetTasks(), 1)
	_, err = s.AddTasks(t.Context(), connect.NewRequest(&rafikiv1.AddTasksRequest{
		Ledger: ledger.Scope, Items: []*rafikiv1.NewTaskItem{{Content: "new"}},
	}))
	ck.Eq(connect.CodeInvalidArgument, connect.CodeOf(err))
}

func TestTaskLedgerScopeRefusesAutoLoad(t *testing.T) {
	c := assert.NewAborting(t)
	store := tasks.NewMemoryStore()
	var s Server
	s.SetTaskLedgerSource(func(context.Context) TaskLedgerBinding {
		return TaskLedgerBinding{Store: store, OwnerUserID: "owner"}
	})
	for _, tc := range []struct {
		scope string
		want  error
	}{
		{"projects.x.auto-load", recall.ErrInvalidPath},
		{"shared.x", recall.ErrReservedPath},
	} {
		_, err := s.AddTasks(t.Context(), connect.NewRequest(&rafikiv1.AddTasksRequest{
			Ledger: tc.scope, Items: []*rafikiv1.NewTaskItem{{Content: "new"}},
		}))
		c.Eq(connect.CodeInvalidArgument, connect.CodeOf(err), "ledger %q", tc.scope)
		c.ErrorIs(err, tc.want, "ledger %q", tc.scope)
	}
}

func TestLedgerListingsRefuseSharedPrefixes(t *testing.T) {
	c := assert.NewAborting(t)
	var s Server
	s.SetTaskLedgerSource(func(context.Context) TaskLedgerBinding {
		t.Fatal("invalid scope reached the ledger binding")
		return TaskLedgerBinding{}
	})
	for _, scope := range []string{"shared", "shared.x"} {
		_, err := s.ListLedgers(t.Context(), connect.NewRequest(&rafikiv1.ListLedgersRequest{Under: scope}))
		c.Eq(connect.CodeInvalidArgument, connect.CodeOf(err))
		c.ErrorIs(err, recall.ErrReservedPath)
		_, err = s.ListTasks(t.Context(), connect.NewRequest(&rafikiv1.ListTasksRequest{ScopeUnder: scope}))
		c.Eq(connect.CodeInvalidArgument, connect.CodeOf(err))
		c.ErrorIs(err, recall.ErrReservedPath)
	}
}
