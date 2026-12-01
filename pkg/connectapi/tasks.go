// SPDX-License-Identifier: Apache-2.0

package connectapi

import (
	"cmp"
	"context"
	"errors"

	"connectrpc.com/connect"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/recall"
	"go.graveland.dev/rafiki/pkg/tasks"
)

// TaskLister is the narrow slice of the daemon's Controller this package needs
// to answer ListTasks. It mirrors ChildLister: the Controller already serves
// this shape for ListTasks, so there is one implementation
// behind both faces rather than two that can disagree.
type TaskLister interface {
	TaskList(ctx context.Context, req protocol.TaskListRequest) ([]tasks.Task, error)
}

// SetTaskLister attaches the ledger source. Post-construction setter for the
// same reason as SetChildLister: the Controller is built after this Server.
func (s *Server) SetTaskLister(l TaskLister) {
	if l != nil {
		s.taskLister.Store(&l)
	}
}

// taskListMaxRows mirrors pkg/control/dispatch.go's clamp: an unset or
// too-large wire limit becomes this ceiling, never tasks.ListFilter's own
// Limit == 0 meaning UNLIMITED. Without it, one call with an empty
// conversation_id -- which means every conversation -- materialises the whole
// ledger into memory and onto the wire, past protocol.MaxFrameBytes' worth of
// rows.
const taskListMaxRows = 2000

// ListTasks accepts an owner-bound scope or the legacy conversation and child
// selectors. The legacy selectors retain their original child and owner guards.
func (s *Server) ListTasks(
	ctx context.Context, req *connect.Request[rafikiv1.ListTasksRequest],
) (*connect.Response[rafikiv1.ListTasksResponse], error) {
	m := req.Msg
	convID, ownerID, scope, under := m.GetConversationId(), m.GetOwnerChildId(), m.GetLedger(), m.GetScopeUnder()
	selectors := 0
	for _, selector := range []string{convID, ownerID, scope, under} {
		if selector != "" {
			selectors++
		}
	}
	if selectors > 1 {
		return nil, taskRPCError(errTaskSelectors)
	}
	if m.GetPageToken() != "" && scope == "" && under == "" {
		return nil, taskRPCError(errTaskCursor)
	}
	limit := taskListLimit(m.GetLimit())
	all := m.GetIncludeDropped() || m.GetAll()
	if scope != "" || under != "" {
		return withTaskLedger(ctx, s, cmp.Or(scope, under), false, func(ctx context.Context, binding TaskLedgerBinding, l tasks.Ledger) (*rafikiv1.ListTasksResponse, error) {
			f := tasks.ListFilter{Assignee: m.GetChildId(), Status: tasks.Status(m.GetStatus()), IncludeDropped: all, Limit: limit + 1}
			if binding.OnlyScope != "" {
				if (scope != "" && scope != binding.OnlyScope) || (under != "" && !tasks.ScopeContains(under, binding.OnlyScope)) {
					return nil, errOwnerlessTaskScope
				}
				l.Scope = binding.OnlyScope // Do not prefix-scan even under the child's own scope.
				f.Ledger = &l
			} else if scope != "" {
				f.Ledger = &l
			} else {
				f.ScopeUnder, f.OwnerUserID = under, &l.OwnerUserID
			}
			cursor := taskListCursorScope(binding, scope, under, f)
			var err error
			if f.After, err = cursor.decode(m.GetPageToken()); err != nil {
				return nil, err
			}
			rows, err := binding.Store.List(ctx, f)
			if err != nil {
				return nil, err
			}
			out := &rafikiv1.ListTasksResponse{}
			if len(rows) > limit {
				rows = rows[:limit]
				last := rows[limit-1]
				out.NextPageToken = cursor.encode(tasks.ListKey{Scope: last.Scope, Handle: last.Handle})
			}
			out.Tasks = taskRows(rows)
			return out, nil
		})
	}
	if sc := s.childScope(ctx); sc != nil {
		switch {
		case ownerID != "":
			if ownerID != sc.ChildID() && sc.Authorize(ownerID) != nil {
				return nil, refuseChildScope(errors.New(
					"list the task ledger you own or one a descendant owns; another child's ledger is out of scope"))
			}
		case convID == "" || !sc.ConversationInScope(convID):
			return nil, refuseChildScope(errors.New(
				"list the task ledger of one conversation inside your own subtree; every conversation is the operator's view"))
		}
	}
	// ownerGuard: a non-admin user must name a ledger it owns — a
	// conversation of one of its children, or owner_child_id it owns. Both
	// empty means every conversation, the operator's view; refuse with the
	// same shape the childScoped refusal uses rather than a silently empty
	// list, which reads exactly like "you have no tasks".
	if g := s.ownerGuard(ctx); g != nil {
		switch {
		case ownerID != "":
			if err := g.Authorize(ownerID); err != nil {
				return nil, err
			}
		case convID == "" || !g.OwnsConversation(convID):
			return nil, connect.NewError(connect.CodePermissionDenied, errors.New(
				"list the task ledger of one conversation or child you own; every conversation is the operator's view"))
		}
	}
	lp := s.taskLister.Load()
	if lp == nil {
		return connect.NewResponse(&rafikiv1.ListTasksResponse{}), nil
	}
	rows, err := (*lp).TaskList(ctx, protocol.TaskListRequest{
		ConversationID: convID,
		OwnerChildID:   ownerID,
		ChildID:        m.GetChildId(),
		Status:         m.GetStatus(),
		All:            all,
		Limit:          limit,
	})
	if err != nil {
		return nil, unmappedErr(err, "rpc", "ListTasks")
	}
	return connect.NewResponse(&rafikiv1.ListTasksResponse{Tasks: taskRows(rows)}), nil
}

// TaskLedgerBinding contains only server-derived identity and its task backend.
type TaskLedgerBinding struct {
	Store       tasks.Store
	OwnerUserID string
	Assignee    string
	OnlyScope   string // Nonempty for an ownerless child; never an operator grant.
}

type TaskLedgerSource func(context.Context) TaskLedgerBinding

func (s *Server) SetTaskLedgerSource(source TaskLedgerSource) {
	if source != nil {
		s.taskLedgers.Store(&source)
	}
}

func (s *Server) taskLedgerBinding(ctx context.Context) (TaskLedgerBinding, error) {
	if source := s.taskLedgers.Load(); source != nil {
		if binding := (*source)(ctx); binding.Store != nil {
			return binding, nil
		}
	}
	return TaskLedgerBinding{}, connect.NewError(connect.CodeUnavailable, errors.New("task ledger unavailable"))
}

func taskListLimit(n int32) int {
	if n <= 0 || n > taskListMaxRows {
		return taskListMaxRows
	}
	return int(n)
}

var (
	errTaskSelectors      = errors.New("set only one of conversation_id, owner_child_id, ledger, and scope_under")
	errOwnerlessTaskScope = errors.New("an ownerless child may select only its own task ledger by scope")
)

func taskRPCError(err error) error {
	switch {
	case errors.Is(err, errOwnerlessTaskScope):
		return refuseChildScope(err)
	case errors.Is(err, tasks.ErrNotFound):
		// Do not expose which lookup path produced the miss.
		return connect.NewError(connect.CodeNotFound, tasks.ErrNotFound)
	case errors.Is(err, tasks.ErrClaimed), errors.Is(err, tasks.ErrNotClaimable), errors.Is(err, tasks.ErrAssigned):
		return connect.NewError(connect.CodeFailedPrecondition, err)
	case errors.Is(err, tasks.ErrNameTaken):
		return connect.NewError(connect.CodeAlreadyExists, err)
	case errors.Is(err, tasks.ErrInvalidStatus), errors.Is(err, tasks.ErrDropReason), errors.Is(err, tasks.ErrCycle),
		errors.Is(err, tasks.ErrCrossLedger), errors.Is(err, tasks.ErrBadName), errors.Is(err, tasks.ErrEmptyAssignee),
		errors.Is(err, recall.ErrInvalidPath), errors.Is(err, recall.ErrReservedPath), errors.Is(err, errTaskSelectors), errors.Is(err, errTaskCursor):
		return connect.NewError(connect.CodeInvalidArgument, err)
	default:
		return unmappedErr(err, "surface", "task ledger")
	}
}

func taskRow(t tasks.Task) *rafikiv1.TaskRow {
	return &rafikiv1.TaskRow{
		Handle: t.Handle, Content: t.Content, ActiveForm: t.ActiveForm,
		Status: string(t.Status), Assignee: t.Assignee, DropReason: t.DropReason,
		ConversationId: t.ConversationID, Scope: t.Scope, Name: t.Name,
		BlockedBy: t.BlockedBy, Metadata: t.Metadata,
	}
}

func taskRows(rows []tasks.Task) []*rafikiv1.TaskRow {
	out := make([]*rafikiv1.TaskRow, 0, len(rows))
	for _, row := range rows {
		out = append(out, taskRow(row))
	}
	return out
}

// Only AddTasks creates rows at a scope. Other verbs must be able to address
// legacy ledgers, including under the child root.
func withTaskLedger[T any](ctx context.Context, s *Server, scope string, writePath bool, run func(context.Context, TaskLedgerBinding, tasks.Ledger) (*T, error)) (*connect.Response[T], error) {
	validate := recall.ValidPath
	if writePath {
		validate = recall.ValidLedgerScope
	}
	if err := validate(scope); err != nil {
		return nil, taskRPCError(err)
	}
	binding, err := s.taskLedgerBinding(ctx)
	if err != nil {
		return nil, err
	}
	out, err := run(ctx, binding, tasks.Ledger{OwnerUserID: binding.OwnerUserID, Scope: scope})
	if err != nil {
		return nil, taskRPCError(err)
	}
	return connect.NewResponse(out), nil
}

func (s *Server) AddTasks(ctx context.Context, req *connect.Request[rafikiv1.AddTasksRequest]) (*connect.Response[rafikiv1.AddTasksResponse], error) {
	m := req.Msg
	return withTaskLedger(ctx, s, m.GetLedger(), true, func(ctx context.Context, binding TaskLedgerBinding, l tasks.Ledger) (*rafikiv1.AddTasksResponse, error) {
		items := make([]tasks.NewTask, 0, len(m.GetItems()))
		for _, item := range m.GetItems() {
			items = append(items, tasks.NewTask{Content: item.GetContent(), ActiveForm: item.GetActiveForm(), Name: item.GetName(), Metadata: item.GetMetadata()})
		}
		rows, err := binding.Store.Add(ctx, l, m.GetParent(), items)
		return &rafikiv1.AddTasksResponse{Tasks: taskRows(rows)}, err
	})
}

func (s *Server) UpdateTasks(ctx context.Context, req *connect.Request[rafikiv1.UpdateTasksRequest]) (*connect.Response[rafikiv1.UpdateTasksResponse], error) {
	m := req.Msg
	return withTaskLedger(ctx, s, m.GetLedger(), false, func(ctx context.Context, binding TaskLedgerBinding, l tasks.Ledger) (*rafikiv1.UpdateTasksResponse, error) {
		changes := make([]tasks.Change, 0, len(m.GetChanges()))
		for _, ch := range m.GetChanges() {
			changes = append(changes, tasks.Change{Handle: ch.GetRef(), Status: tasks.Status(ch.GetStatus())})
		}
		rows, err := binding.Store.Update(ctx, l, changes)
		return &rafikiv1.UpdateTasksResponse{Tasks: taskRows(rows)}, err
	})
}

func (s *Server) DropTask(ctx context.Context, req *connect.Request[rafikiv1.DropTaskRequest]) (*connect.Response[rafikiv1.DropTaskResponse], error) {
	m := req.Msg
	return withTaskLedger(ctx, s, m.GetLedger(), false, func(ctx context.Context, binding TaskLedgerBinding, l tasks.Ledger) (*rafikiv1.DropTaskResponse, error) {
		rows, err := binding.Store.Drop(ctx, l, m.GetRef(), m.GetReason())
		return &rafikiv1.DropTaskResponse{Tasks: taskRows(rows)}, err
	})
}

func (s *Server) ClaimTask(ctx context.Context, req *connect.Request[rafikiv1.ClaimTaskRequest]) (*connect.Response[rafikiv1.ClaimTaskResponse], error) {
	m := req.Msg
	return withTaskLedger(ctx, s, m.GetLedger(), false, func(ctx context.Context, binding TaskLedgerBinding, l tasks.Ledger) (*rafikiv1.ClaimTaskResponse, error) {
		row, err := binding.Store.Claim(ctx, l, m.GetRef(), binding.Assignee)
		return &rafikiv1.ClaimTaskResponse{Task: taskRow(row)}, err
	})
}

func (s *Server) ReleaseTask(ctx context.Context, req *connect.Request[rafikiv1.ReleaseTaskRequest]) (*connect.Response[rafikiv1.ReleaseTaskResponse], error) {
	m := req.Msg
	return withTaskLedger(ctx, s, m.GetLedger(), false, func(ctx context.Context, binding TaskLedgerBinding, l tasks.Ledger) (*rafikiv1.ReleaseTaskResponse, error) {
		row, err := binding.Store.Release(ctx, l, m.GetRef())
		return &rafikiv1.ReleaseTaskResponse{Task: taskRow(row)}, err
	})
}

func (s *Server) SetTaskBlockedBy(ctx context.Context, req *connect.Request[rafikiv1.SetTaskBlockedByRequest]) (*connect.Response[rafikiv1.SetTaskBlockedByResponse], error) {
	m := req.Msg
	return withTaskLedger(ctx, s, m.GetLedger(), false, func(ctx context.Context, binding TaskLedgerBinding, l tasks.Ledger) (*rafikiv1.SetTaskBlockedByResponse, error) {
		row, err := binding.Store.SetBlockedBy(ctx, l, m.GetRef(), m.GetBlockers())
		return &rafikiv1.SetTaskBlockedByResponse{Task: taskRow(row)}, err
	})
}

func (s *Server) SetTaskContent(ctx context.Context, req *connect.Request[rafikiv1.SetTaskContentRequest]) (*connect.Response[rafikiv1.SetTaskContentResponse], error) {
	m := req.Msg
	return withTaskLedger(ctx, s, m.GetLedger(), false, func(ctx context.Context, binding TaskLedgerBinding, l tasks.Ledger) (*rafikiv1.SetTaskContentResponse, error) {
		row, err := binding.Store.SetContent(ctx, l, m.GetRef(), m.GetContent())
		return &rafikiv1.SetTaskContentResponse{Task: taskRow(row)}, err
	})
}

func (s *Server) SetTaskName(ctx context.Context, req *connect.Request[rafikiv1.SetTaskNameRequest]) (*connect.Response[rafikiv1.SetTaskNameResponse], error) {
	m := req.Msg
	return withTaskLedger(ctx, s, m.GetLedger(), false, func(ctx context.Context, binding TaskLedgerBinding, l tasks.Ledger) (*rafikiv1.SetTaskNameResponse, error) {
		row, err := binding.Store.SetName(ctx, l, m.GetRef(), m.GetName())
		return &rafikiv1.SetTaskNameResponse{Task: taskRow(row)}, err
	})
}

func (s *Server) TaskFrontier(ctx context.Context, req *connect.Request[rafikiv1.TaskFrontierRequest]) (*connect.Response[rafikiv1.TaskFrontierResponse], error) {
	m := req.Msg
	return withTaskLedger(ctx, s, m.GetLedger(), false, func(ctx context.Context, binding TaskLedgerBinding, l tasks.Ledger) (*rafikiv1.TaskFrontierResponse, error) {
		limit := int(m.GetLimit())
		limit = min(limit, tasks.FrontierMaxRows)
		rows, err := binding.Store.Frontier(ctx, l, m.GetMetadata(), limit)
		return &rafikiv1.TaskFrontierResponse{Tasks: taskRows(rows)}, err
	})
}

func (s *Server) ListLedgers(ctx context.Context, req *connect.Request[rafikiv1.ListLedgersRequest]) (*connect.Response[rafikiv1.ListLedgersResponse], error) {
	under := req.Msg.GetUnder()
	if under != "" {
		if err := recall.ValidPath(under); err != nil {
			return nil, taskRPCError(err)
		}
	}
	binding, err := s.taskLedgerBinding(ctx)
	if err != nil {
		return nil, err
	}
	rows, err := binding.Store.Ledgers(ctx, binding.OwnerUserID, under)
	if err != nil {
		return nil, taskRPCError(err)
	}
	out := &rafikiv1.ListLedgersResponse{}
	for _, row := range rows {
		counts := make(map[string]int32, len(row.Counts))
		for status, count := range row.Counts {
			counts[string(status)] = int32(count)
		}
		out.Ledgers = append(out.Ledgers, &rafikiv1.LedgerRow{Scope: row.Ledger.Scope, Counts: counts})
	}
	return connect.NewResponse(out), nil
}
