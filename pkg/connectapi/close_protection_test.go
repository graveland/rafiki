// SPDX-License-Identifier: Apache-2.0

package connectapi_test

import (
	"context"
	"testing"

	"connectrpc.com/connect"
	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/connectapi"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/rpcreason"
)

func protectedErr() error {
	return &connectapi.ControllerError{Code: protocol.ErrCloseProtected, Message: "protected"}
}

// protectingLifecycle adds the protection check to closableLifecycle.
type protectingLifecycle struct {
	closableLifecycle
	protected string
}

func (l *protectingLifecycle) CloseProtected(id string) bool { return id == l.protected }

func TestCloseCascadesKeepProtectedDescendants(t *testing.T) {
	for name, tc := range map[string]struct {
		scope rafikiv1.DescendantScope
		want  []string
	}{
		"with the target": {
			rafikiv1.DescendantScope_DESCENDANT_SCOPE_TARGET_AND_DESCENDANTS,
			[]string{"close:c_3", "close:c_2", "close:c_1"},
		},
		"descendants only": {
			rafikiv1.DescendantScope_DESCENDANT_SCOPE_DESCENDANTS_ONLY,
			[]string{"close:c_3", "close:c_2"},
		},
		"exited descendants only": {
			rafikiv1.DescendantScope_DESCENDANT_SCOPE_EXITED_DESCENDANTS_ONLY,
			[]string{"close:c_3", "close:c_2"},
		},
	} {
		t.Run(name, func(t *testing.T) {
			c := assert.NewCollecting(t)
			l := &protectingLifecycle{closableLifecycle: closableLifecycle{
				treeLifecycle: treeLifecycle{
					descendants: []string{"c_3", "c_2"}, errFor: map[string]error{"c_3": protectedErr()},
				},
				closable: []string{"c_3", "c_2"},
			}}
			resp, err := cascadeServer(l).Close(context.Background(), connect.NewRequest(
				&rafikiv1.CloseRequest{ChildId: "c_1", Scope: tc.scope}))
			c.Require().NoError(err, "a protected descendant is not an error")
			c.EqDeep(tc.want, l.order, "the rest still closes")
			c.EqDeep([]string{"c_2"}, resp.Msg.GetDescendantIds(), "closed")
			c.EqDeep([]string{"c_3"}, resp.Msg.GetKeptDescendantIds(), "kept")
		})
	}
}

// The descendants go before the target, so a target whose refusal came from
// Close alone would already have lost them.
func TestCloseOfAProtectedTargetTouchesNoDescendant(t *testing.T) {
	c := assert.NewCollecting(t)
	l := &protectingLifecycle{protected: "c_1", closableLifecycle: closableLifecycle{
		treeLifecycle: treeLifecycle{
			descendants: []string{"c_2"}, errFor: map[string]error{"c_1": protectedErr()},
		},
	}}
	_, err := cascadeServer(l).Close(context.Background(), connect.NewRequest(&rafikiv1.CloseRequest{
		ChildId: "c_1", Scope: rafikiv1.DescendantScope_DESCENDANT_SCOPE_TARGET_AND_DESCENDANTS,
	}))
	c.Eq(protocol.ErrCloseProtected, rpcreason.Reason(err), "reason")
	c.Eq(connect.CodeFailedPrecondition, connect.CodeOf(err), "code")
	c.EqDeep([]string{"close:c_1"}, l.order, "no descendant is closed")

	l.order = nil
	resp, err := cascadeServer(l).Close(context.Background(), connect.NewRequest(&rafikiv1.CloseRequest{
		ChildId: "c_1", Scope: rafikiv1.DescendantScope_DESCENDANT_SCOPE_DESCENDANTS_ONLY,
	}))
	c.NoError(err, "a scope without the target is not refused")
	c.EqDeep([]string{"c_2"}, resp.Msg.GetDescendantIds(), "closed")
}

func TestCloseAllExitedReportsWhatItKept(t *testing.T) {
	c := assert.NewCollecting(t)
	f := &fakeChildOps{exitedIDs: []string{"c_1"}, exitedKept: []string{"c_2"}}
	resp, err := newChildOpsServer(f).CloseAllExited(context.Background(), connect.NewRequest(&rafikiv1.CloseAllExitedRequest{}))
	c.Require().NoError(err, "CloseAllExited")
	c.EqDeep([]string{"c_1"}, resp.Msg.GetChildIds(), "closed")
	c.EqDeep([]string{"c_2"}, resp.Msg.GetKeptChildIds(), "kept")
}

func TestListBuiltinToolsIsUnavailableUntilWired(t *testing.T) {
	c := assert.NewCollecting(t)
	s := newChildOpsServer(&fakeChildOps{})
	s.SetBuiltinTools(nil)
	_, err := s.ListBuiltinTools(context.Background(), connect.NewRequest(&rafikiv1.ListBuiltinToolsRequest{}))
	c.Eq(connect.CodeUnavailable, connect.CodeOf(err), "before it is wired")
	s.SetBuiltinTools([]*rafikiv1.BuiltinTool{{Name: "read"}})
	resp, err := s.ListBuiltinTools(context.Background(), connect.NewRequest(&rafikiv1.ListBuiltinToolsRequest{}))
	c.Require().NoError(err, "after")
	c.Eq("read", resp.Msg.GetTools()[0].GetName(), "the list")
}
