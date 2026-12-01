// SPDX-License-Identifier: Apache-2.0

package connectapi

import (
	"context"
	"errors"

	"connectrpc.com/connect"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/protocol"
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

// ListTasks answers the task ledger through a conversation, or for the ledger
// OWNED by one child (owner_child_id; child_id stays the ASSIGNEE filter).
//
// conversation_id and owner_child_id are mutually exclusive for every caller:
// together they name two different ledgers, and silently picking one would
// answer a question nobody asked.
//
// childScoped: a per-child credential must NAME a conversation inside its own
// subtree (its own ledger or a descendant's — ConversationInScope resolves
// both from the childstore), because an empty conversation_id means "every
// conversation", which is the operator's cross-fleet view. Naming
// owner_child_id instead admits the caller's own id and any descendant —
// Authorize refuses the caller itself, because a child is not a descendant of
// its own id, so the self arm is not redundant. The refusal is
// PermissionDenied, not a scoped empty list: a silently empty ledger reads
// exactly like "you have no tasks".
//
// A Server with no lister attached answers an EMPTY list: that is a wiring
// state, not a runtime one, and it keeps the zero value usable in tests.
// A STORE error is returned AS an error -- rafiki requires a database, so a
// ledger that cannot answer is a real failure and must not be disguised as an
// empty list. The cockpit chooses to hide the box rather than surface it,
// which is the caller's decision and not this handler's.
func (s *Server) ListTasks(
	ctx context.Context, req *connect.Request[rafikiv1.ListTasksRequest],
) (*connect.Response[rafikiv1.ListTasksResponse], error) {
	out := &rafikiv1.ListTasksResponse{}
	convID := req.Msg.GetConversationId()
	ownerID := req.Msg.GetOwnerChildId()
	if convID != "" && ownerID != "" {
		return nil, connect.NewError(connect.CodeInvalidArgument,
			errors.New("set conversation_id or owner_child_id, not both"))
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
	if lp == nil || *lp == nil {
		return connect.NewResponse(out), nil
	}
	limit := int(req.Msg.GetLimit())
	if limit <= 0 || limit > taskListMaxRows {
		limit = taskListMaxRows
	}
	rows, err := (*lp).TaskList(ctx, protocol.TaskListRequest{
		ConversationID: convID,
		OwnerChildID:   ownerID,
		ChildID:        req.Msg.GetChildId(),
		Status:         req.Msg.GetStatus(),
		// Both spellings stay on the wire (control.proto's comment on
		// ListTasksRequest.all); either one set means include dropped rows.
		All:   req.Msg.GetIncludeDropped() || req.Msg.GetAll(),
		Limit: limit,
	})
	if err != nil {
		return nil, unmappedErr(err, "rpc", "ListTasks")
	}
	for _, t := range rows {
		out.Tasks = append(out.Tasks, &rafikiv1.TaskRow{
			Handle:         t.Handle,
			Content:        t.Content,
			ActiveForm:     t.ActiveForm,
			Status:         string(t.Status),
			Assignee:       t.Assignee,
			DropReason:     t.DropReason,
			ConversationId: t.ConversationID,
		})
	}
	return connect.NewResponse(out), nil
}
