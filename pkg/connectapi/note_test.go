// SPDX-License-Identifier: Apache-2.0

package connectapi_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"connectrpc.com/connect"

	"go.graveland.dev/rafiki/pkg/connectapi"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/gen/rafiki/v1/rafikiv1connect"
	"go.graveland.dev/rafiki/pkg/inbox"
	"go.graveland.dev/rafiki/pkg/protocol"

	"github.com/multigres/testkit/assert"
)

// noteChildScope is the per-child credential shape Note resolves against. It
// records WHICH authority the handler consulted, because that is the whole
// difference between a note (the READ boundary) and the act verbs (the spawn
// tree): a caller that reached Authorize would be able to note only its
// descendants.
type noteChildScope struct {
	id       string
	readErr  error
	read     []string
	steerAsk []string
}

func (s *noteChildScope) ChildID() string { return s.id }

func (s *noteChildScope) Authorize(target string) error {
	s.steerAsk = append(s.steerAsk, target)
	return connect.NewError(connect.CodePermissionDenied, errors.New("not a descendant: "+target))
}

func (s *noteChildScope) AuthorizeRead(target string) error {
	s.read = append(s.read, target)
	return s.readErr
}

func (s *noteChildScope) Subtree([]string) []protocol.ChildSummary       { return nil }
func (s *noteChildScope) OwnedChildren([]string) []protocol.ChildSummary { return nil }
func (s *noteChildScope) ConversationInScope(string) bool                { return false }

// noteServer wires a Server whose child scope always resolves to sc (nil means
// a caller with no child position, i.e. a user credential) and whose lifecycle
// is f, and returns a client for it.
func noteServer(t *testing.T, sc connectapi.ChildScope, f connectapi.ChildLifecycle) rafikiv1connect.ControlClient {
	t.Helper()
	s := connectapi.NewServer(nil)
	s.SetChildScopeSource(func(context.Context) connectapi.ChildScope { return sc })
	if f != nil {
		s.SetChildLifecycle(f)
	}
	path, h := s.Routes()
	mux := http.NewServeMux()
	mux.Handle(path, h)
	srv := httptest.NewUnstartedServer(mux)
	srv.EnableHTTP2 = true
	srv.StartTLS()
	t.Cleanup(srv.Close)
	return rafikiv1connect.NewControlClient(srv.Client(), srv.URL)
}

// TestNoteForwardsToTheLifecycleAndTheReadBoundary is the happy path: the
// sender comes from the credential (never the request), the text is forwarded
// trimmed, and the target is cleared through AuthorizeRead, not Authorize,
// which would confine a note to the caller's own descendants.
func TestNoteForwardsToTheLifecycleAndTheReadBoundary(t *testing.T) {
	c := assert.NewAborting(t)
	sc := &noteChildScope{id: "c_sender"}
	f := &fakeLifecycle{}
	client := noteServer(t, sc, f)

	_, err := client.Note(context.Background(), connect.NewRequest(&rafikiv1.NoteRequest{
		ChildId: "c_sibling", Text: "  rebased main, re-read your plan\n",
	}))
	c.NoError(err, "Note")
	c.Eq(1, f.noteCalls, "lifecycle calls; want exactly one")
	c.Eq("c_sender", f.noteSenderID, "sender resolved from the credential")
	c.Eq("c_sibling", f.noteTargetID, "target")
	c.Eq("rebased main, re-read your plan", f.noteText, "text; want the trimmed value")
	c.EqDeep([]string{"c_sibling"}, sc.read, "AuthorizeRead targets")
	c.Empty(sc.steerAsk, "a note consulted Authorize; it must use AuthorizeRead")
}

// TestNoteRefusesBeforeTheLifecycle pins every refusal that must persist
// nothing: an empty address, empty or whitespace-only text, an oversize note,
// and a note addressed to the caller itself.
func TestNoteRefusesBeforeTheLifecycle(t *testing.T) {
	c := assert.NewAborting(t)
	cases := []struct {
		name string
		req  rafikiv1.NoteRequest
	}{
		{"empty child_id", rafikiv1.NoteRequest{Text: "hi"}},
		{"empty text", rafikiv1.NoteRequest{ChildId: "c_other"}},
		{"whitespace text", rafikiv1.NoteRequest{ChildId: "c_other", Text: " \n\t "}},
		{"oversized text", rafikiv1.NoteRequest{ChildId: "c_other", Text: strings.Repeat("x", connectapi.MaxNoteBytes+1)}},
	}
	for i := range cases {
		tc := &cases[i]
		sc := &noteChildScope{id: "c_sender"}
		f := &fakeLifecycle{}
		client := noteServer(t, sc, f)
		_, err := client.Note(context.Background(), connect.NewRequest(&tc.req))
		c.Eq(connect.CodeInvalidArgument, connect.CodeOf(err), "%s: Note as a child = %v, want", tc.name, err)
		c.Eq(0, f.noteCalls, "%s: refused note reached the lifecycle", tc.name)
		c.Empty(sc.read, "%s: refused note consulted the read boundary", tc.name)
	}

	// A self address is the caller's own position, not a malformed request: it
	// is refused as a permission denial, the same boundary that would refuse it
	// for anyone else.
	sc := &noteChildScope{id: "c_sender"}
	f := &fakeLifecycle{}
	client := noteServer(t, sc, f)
	_, err := client.Note(context.Background(), connect.NewRequest(&rafikiv1.NoteRequest{
		ChildId: "c_sender", Text: "hi",
	}))
	c.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "note to self = %v, want", err)
	c.Eq(0, f.noteCalls, "a note to self reached the lifecycle")
}

// TestNoteAtTheSizeCapIsAccepted pins the boundary as inclusive on the trimmed
// text, not on the request bytes.
func TestNoteAtTheSizeCapIsAccepted(t *testing.T) {
	c := assert.NewAborting(t)
	sc := &noteChildScope{id: "c_sender"}
	f := &fakeLifecycle{}
	client := noteServer(t, sc, f)

	atCap := strings.Repeat("x", connectapi.MaxNoteBytes)
	_, err := client.Note(context.Background(), connect.NewRequest(&rafikiv1.NoteRequest{
		ChildId: "c_other", Text: "  " + atCap + "\n",
	}))
	c.NoError(err, "a note at exactly the cap was refused")
	c.Eq(1, f.noteCalls, "lifecycle calls at the cap")
	c.Eq(atCap, f.noteText, "text at the cap")
}

// TestNoteForwardsTheReadRefusalUnchanged proves the read boundary is the
// answer: whatever ChildScope refuses with is what the caller sees, and the
// lifecycle is never reached. One refusal covers a foreign owner, an unknown id
// and an ownerless lineage, which is the point of not re-deriving it here.
func TestNoteForwardsTheReadRefusalUnchanged(t *testing.T) {
	c := assert.NewAborting(t)
	want := connect.NewError(connect.CodePermissionDenied, errors.New("agent c_foreign is not one you can read"))
	sc := &noteChildScope{id: "c_sender", readErr: want}
	f := &fakeLifecycle{}
	client := noteServer(t, sc, f)

	_, err := client.Note(context.Background(), connect.NewRequest(&rafikiv1.NoteRequest{
		ChildId: "c_foreign", Text: "hi",
	}))
	c.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "unreadable target = %v, want", err)
	c.StrContains(err.Error(), "not one you can read", "the boundary's own wording")
	c.Eq(0, f.noteCalls, "an unreadable target reached the lifecycle")
}

// TestNoteLifecycleRefusalsKeepTheirCode pins the classification of the two
// refusals the Controller owns: an undelivered previous note and an exited
// target are both FailedPrecondition, and the authored message survives so the
// sender knows what to wait for.
func TestNoteLifecycleRefusalsKeepTheirCode(t *testing.T) {
	c := assert.NewAborting(t)
	for _, tc := range []struct {
		name string
		code string
		text string
	}{
		{"note pending", protocol.ErrNotePending, "your previous note to this agent has not been delivered yet"},
		{"target exited", protocol.ErrChildExited, "child has exited; a note does not resume it"},
	} {
		sc := &noteChildScope{id: "c_sender"}
		f := &fakeLifecycle{noteErr: &connectapi.ControllerError{Code: tc.code, Message: tc.text}}
		client := noteServer(t, sc, f)
		_, err := client.Note(context.Background(), connect.NewRequest(&rafikiv1.NoteRequest{
			ChildId: "c_other", Text: "hi",
		}))
		c.Eq(connect.CodeFailedPrecondition, connect.CodeOf(err), "%s: Note = %v, want", tc.name, err)
		c.StrContains(err.Error(), tc.text, "%s: the authored message", tc.name)
	}
}

// TestNoteRequiresAChildCredential proves the operator path does not exist: a
// caller that resolves to no child scope (a user credential, or the unix
// socket's anonymous local trust) has no position to send a note FROM, and an
// operator already has Send.
func TestNoteRequiresAChildCredential(t *testing.T) {
	c := assert.NewAborting(t)
	f := &fakeLifecycle{}
	client := noteServer(t, nil, f)

	_, err := client.Note(context.Background(), connect.NewRequest(&rafikiv1.NoteRequest{
		ChildId: "c_other", Text: "hi",
	}))
	c.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "Note as a user = %v, want", err)
	c.Eq(0, f.noteCalls, "a user credential reached the lifecycle")
}

// TestNoteWithoutALifecycleFailsClosed proves an unwired lifecycle degrades to
// Unavailable rather than reporting success for a note that reached nothing.
func TestNoteWithoutALifecycleFailsClosed(t *testing.T) {
	c := assert.NewAborting(t)
	client := noteServer(t, &noteChildScope{id: "c_sender"}, nil)

	_, err := client.Note(context.Background(), connect.NewRequest(&rafikiv1.NoteRequest{
		ChildId: "c_other", Text: "hi",
	}))
	c.Eq(connect.CodeUnavailable, connect.CodeOf(err), "Note without a lifecycle = %v, want", err)
}

func (s *noteChildScope) AuthorizeSend(target string, _ inbox.Mode, _ []protocol.SendStep) (bool, error) {
	return false, s.Authorize(target)
}

func (*noteChildScope) AgentMessage(text string) (string, error) { return text, nil }
