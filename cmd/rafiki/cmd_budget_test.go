// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"connectrpc.com/connect"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/gen/rafiki/v1/rafikiv1connect"
	"go.graveland.dev/rafiki/pkg/profile"

	"github.com/multigres/testkit/assert"
)

// budgetStubControl serves the two RPCs `budget set` reaches (GetChild for the
// id pre-flight, SetBudget for the change) and records every SetBudget
// request verbatim, so a test can assert on what reached the wire. Its response
// echoes the requested fields, matching the daemon's contract that a field is
// present only when the request carried it.
type budgetStubControl struct {
	rafikiv1connect.UnimplementedControlHandler

	mu       sync.Mutex
	requests []*rafikiv1.SetBudgetRequest
}

func (s *budgetStubControl) GetChild(
	_ context.Context,
	req *connect.Request[rafikiv1.GetChildRequest],
) (*connect.Response[rafikiv1.GetChildResponse], error) {
	return connect.NewResponse(&rafikiv1.GetChildResponse{
		Child: &rafikiv1.ChildSummary{ChildId: req.Msg.GetChildId(), Status: "idle"},
	}), nil
}

func (s *budgetStubControl) SetBudget(
	_ context.Context,
	req *connect.Request[rafikiv1.SetBudgetRequest],
) (*connect.Response[rafikiv1.SetBudgetResponse], error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.requests = append(s.requests, req.Msg)
	return connect.NewResponse(&rafikiv1.SetBudgetResponse{
		ChildId:     req.Msg.GetChildId(),
		MaxCost:     req.Msg.MaxCost,
		MaxChildren: req.Msg.MaxChildren,
	}), nil
}

func (s *budgetStubControl) setBudgetRequests() []*rafikiv1.SetBudgetRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]*rafikiv1.SetBudgetRequest(nil), s.requests...)
}

// newBudgetHarness wires an isolated profile at a Connect stub served on the
// profile's own socket, the one path `rafiki budget set` dials.
func newBudgetHarness(t *testing.T) *budgetStubControl {
	t.Helper()
	c := assert.NewAborting(t)
	isolateProfiles(t)
	resetProfileCache()

	// A short directory, not t.TempDir(): a unix socket path is capped near 104
	// bytes and t.TempDir() nests under the full test name.
	dir, err := os.MkdirTemp("", "bud")
	c.NoError(err, "MkdirTemp")
	t.Cleanup(func() { os.RemoveAll(dir) })
	sock := filepath.Join(dir, "controller.sock")

	stub := &budgetStubControl{}
	routePath, handler := rafikiv1connect.NewControlHandler(stub)
	serveConnectOnUnixSocket(t, sock, routePath, handler)

	c.NoError(profile.Save(profile.Set{Profiles: map[string]profile.Profile{
		"scratch": {Name: "scratch", Socket: sock},
	}}), "Save")
	c.NoError(profile.SavePointer("scratch"), "SavePointer")
	return stub
}

// runBudgetSetCmd executes `budget set <args...>` against the harness's stub.
func runBudgetSetCmd(t *testing.T, args ...string) error {
	t.Helper()
	cmd := newBudgetSetCmd()
	cmd.SetArgs(args)
	return cmd.Execute()
}

// A children-only change omits max_cost entirely: sending a zero there would
// clear the cost cap instead of leaving it untouched.
func TestBudgetSetChildrenOnlyOmitsCost(t *testing.T) {
	c := assert.NewCollecting(t)
	stub := newBudgetHarness(t)

	c.Require().NoError(runBudgetSetCmd(t, "c_kid", "--max-children", "7"), "budget set --max-children")
	reqs := stub.setBudgetRequests()
	c.Require().Len(reqs, 1, "SetBudget requests")
	c.Nil(reqs[0].MaxCost, "max_cost must stay unset on a children-only change")
	c.NotNil(reqs[0].MaxChildren, "max_children")
	c.Eq(int32(7), reqs[0].GetMaxChildren(), "max_children")
	c.Eq("c_kid", reqs[0].GetChildId(), "child_id")
}

// 0 is a valid cap ("may not spawn"), so the flag must reach the wire as a
// non-nil zero rather than being read as "unset".
func TestBudgetSetZeroChildrenIsSent(t *testing.T) {
	c := assert.NewCollecting(t)
	stub := newBudgetHarness(t)

	c.Require().NoError(runBudgetSetCmd(t, "c_kid", "--max-children", "0"), "budget set --max-children 0")
	reqs := stub.setBudgetRequests()
	c.Require().Len(reqs, 1, "SetBudget requests")
	c.NotNil(reqs[0].MaxChildren, "an explicit 0 must be present")
	c.Eq(int32(0), reqs[0].GetMaxChildren(), "max_children")
}

// An amount-only change omits max_children, leaving the cap untouched.
func TestBudgetSetAmountOnlyOmitsChildren(t *testing.T) {
	c := assert.NewCollecting(t)
	stub := newBudgetHarness(t)

	c.Require().NoError(runBudgetSetCmd(t, "c_kid", "5"), "budget set 5")
	reqs := stub.setBudgetRequests()
	c.Require().Len(reqs, 1, "SetBudget requests")
	c.NotNil(reqs[0].MaxCost, "max_cost")
	c.Nil(reqs[0].MaxChildren, "max_children must stay unset on an amount-only change")
}

// --unlimited sends an explicit zero cost (0 means unlimited) and never a
// zero max_children.
func TestBudgetSetUnlimitedSendsExplicitZeroCost(t *testing.T) {
	c := assert.NewCollecting(t)
	stub := newBudgetHarness(t)

	c.Require().NoError(runBudgetSetCmd(t, "c_kid", "--unlimited"), "budget set --unlimited")
	reqs := stub.setBudgetRequests()
	c.Require().Len(reqs, 1, "SetBudget requests")
	c.NotNil(reqs[0].MaxCost, "max_cost must be an explicit pointer to 0")
	c.Eq(float64(0), reqs[0].GetMaxCost(), "max_cost")
	c.Nil(reqs[0].MaxChildren, "max_children")
}

// Neither an amount nor a flag is refused before any network call.
func TestBudgetSetNeedsSomething(t *testing.T) {
	c := assert.NewCollecting(t)
	stub := newBudgetHarness(t)

	err := runBudgetSetCmd(t, "c_kid")
	c.Error(err, "budget set with no amount and no flag")
	c.StrContains(err.Error(), "pass an amount", "error")
	c.Empty(stub.setBudgetRequests(), "SetBudget reached the daemon")
}

// A negative cap is refused before any network call: it has no meaning on the
// wire (0 is "may not spawn") and the daemon would reject it.
func TestBudgetSetRejectsNegativeChildren(t *testing.T) {
	c := assert.NewCollecting(t)
	stub := newBudgetHarness(t)

	err := runBudgetSetCmd(t, "c_kid", "--max-children", "-1")
	c.Error(err, "a negative --max-children")
	c.StrContains(err.Error(), "--max-children cannot be negative", "error")
	c.Empty(stub.setBudgetRequests(), "SetBudget reached the daemon")
}

// --unlimited and an amount are two spellings of the same field.
func TestBudgetSetUnlimitedWithAmountIsRefused(t *testing.T) {
	c := assert.NewCollecting(t)
	stub := newBudgetHarness(t)

	err := runBudgetSetCmd(t, "c_kid", "5", "--unlimited")
	c.Error(err, "--unlimited with an amount")
	c.StrContains(err.Error(), "--unlimited and an amount are exclusive", "error")
	c.Empty(stub.setBudgetRequests(), "SetBudget reached the daemon")
}

// A cap above the stored 32-bit column would wrap on the narrowing cast
// (4294967296 would become 0, a valid "may not spawn"), so it is refused before
// any network call. The largest in-bound value still reaches the wire.
func TestBudgetSetRejectsChildrenBeyondInt32(t *testing.T) {
	c := assert.NewCollecting(t)
	stub := newBudgetHarness(t)

	err := runBudgetSetCmd(t, "c_kid", "--max-children", "4294967296")
	c.Error(err, "a --max-children above MaxInt32")
	c.StrContains(err.Error(), "2147483647", "error must name the limit")
	c.Empty(stub.setBudgetRequests(), "SetBudget reached the daemon")

	// Positive control: the boundary itself is accepted and sent verbatim.
	c.Require().NoError(runBudgetSetCmd(t, "c_kid", "--max-children", "2147483647"), "budget set at MaxInt32")
	reqs := stub.setBudgetRequests()
	c.Require().Len(reqs, 1, "SetBudget requests")
	c.NotNil(reqs[0].MaxChildren, "max_children")
	c.Eq(int32(2147483647), reqs[0].GetMaxChildren(), "max_children")
}
