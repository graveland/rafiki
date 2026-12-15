// SPDX-License-Identifier: Apache-2.0

package connectapi_test

import (
	"context"
	"testing"
	"time"

	"connectrpc.com/connect"

	"go.graveland.dev/rafiki/pkg/connectapi"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/inbox"
	"go.graveland.dev/rafiki/pkg/protocol"

	"github.com/multigres/testkit/assert"
)

// emptyChildScope is what a per-child credential whose resolve names the
// provenance but NO child must behave as: everything refused. It pins the
// handler branches' fail-closed half against the one shape — ChildID == "" —
// where a bug would fall through to the operator path, most dangerously on
// Spawn, where a forced empty ParentChildID is the TOP-LEVEL spawn shape.
type emptyChildScope struct{}

func (emptyChildScope) ChildID() string { return "" }

func (emptyChildScope) Authorize(target string) error {
	return connect.NewError(connect.CodePermissionDenied, errTestNotDescendant(target))
}

// AuthorizeRead delegates to Authorize: this scope is the empty-id shape, where
// "no child" means "nothing readable", so the read check must refuse exactly
// what the act check refuses.
func (s emptyChildScope) AuthorizeRead(target string) error { return s.Authorize(target) }

func (emptyChildScope) Subtree([]string) []protocol.ChildSummary { return nil }

func (emptyChildScope) OwnedChildren([]string) []protocol.ChildSummary { return nil }

func (emptyChildScope) ConversationInScope(string) bool { return false }

func errTestNotDescendant(target string) error {
	return &testDeniedError{target}
}

type testDeniedError struct{ target string }

func (e *testDeniedError) Error() string {
	return "agent " + e.target + " is not a descendant of yours"
}

// emptyScopeServer wires a Server whose child scope always resolves to the
// empty one.
func emptyScopeServer(t *testing.T) *connectapi.Server {
	t.Helper()
	s := connectapi.NewServer(nil)
	s.SetChildScopeSource(func(context.Context) connectapi.ChildScope { return emptyChildScope{} })
	s.SetChildLifecycle(emptyLifecycle{})
	return s
}

type emptyLifecycle struct{}

func (emptyLifecycle) Spawn(context.Context, connectapi.SpawnParams) (connectapi.SpawnResult, error) {
	return connectapi.SpawnResult{ChildID: "c_spawned"}, nil
}

func (emptyLifecycle) Rename(context.Context, string, string) error { return nil }

func (emptyLifecycle) Kill(context.Context, string, time.Duration, time.Duration) (connectapi.KillOutcome, error) {
	return connectapi.KillOutcome{}, nil
}

func (emptyLifecycle) Close(context.Context, string) error { return nil }

func (emptyLifecycle) SetBudget(context.Context, string, protocol.BudgetChange) error { return nil }

func (emptyLifecycle) SetRouting(context.Context, string, string) (string, error) { return "", nil }

func (emptyLifecycle) SetSettings(context.Context, string, protocol.SettingsChange) (protocol.SettingsResult, error) {
	return protocol.SettingsResult{}, nil
}

// TestSpawnWithEmptyChildIDRefused proves an unnamed-child credential cannot
// spawn — not even top-level, which is what forcing ParentChildID "" would
// mean.
func TestSpawnWithEmptyChildIDRefused(t *testing.T) {
	c := assert.NewAborting(t)
	s := emptyScopeServer(t)
	resp, err := s.Spawn(context.Background(),
		connect.NewRequest(&rafikiv1.SpawnRequest{Cwd: "/tmp", Name: "w"}))
	c.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "Spawn with an empty-ChildID child scope = %v, want", err)
	c.Nil(resp, "refused spawn produced a response")

	// Even with a parent id on the wire — the child scope overrides it, and
	// the override of an empty id is the refusal above, never a pass-through.
	resp, err = s.Spawn(context.Background(),
		connect.NewRequest(&rafikiv1.SpawnRequest{Cwd: "/tmp", Name: "w", ParentChildId: "c_root"}))
	c.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "Spawn with parent on the wire = %v, want", err)
	c.Nil(resp, "refused spawn produced a response")
}

func (s emptyChildScope) AuthorizeSend(target string, _ inbox.Mode, _ []protocol.SendStep) (bool, error) {
	return false, s.Authorize(target)
}

func (emptyChildScope) AgentMessage(text string) (string, error) { return text, nil }
