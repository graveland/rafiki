// SPDX-License-Identifier: Apache-2.0

package connectapi

import (
	"context"
	"errors"
	"log/slog"
	"strings"

	"connectrpc.com/connect"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
)

// MaxNoteBytes caps Note's text after trimming surrounding whitespace. It is a
// REFUSAL, not a truncation, for the same reason the report and result caps
// are: a note cut mid-sentence reaches the recipient as something the sender
// never wrote. The proto comment on NoteRequest.text names this constant.
const MaxNoteBytes = 4096

// Note serves the Note verb: a non-steering message from the calling child to
// another agent it may read. The caller is resolved from the credential, so a
// user credential is refused here exactly as Report refuses it: a note has no
// operator flavour, and an operator already has Send.
//
// Everything is checked before the lifecycle is reached, so a refused note
// persists nothing: the recipient address, the trimmed text and its cap, the
// self address, and the READ boundary. AuthorizeRead, never Authorize: a note
// reaches what the caller may read (its subtree or its owner's agents), while
// the act verbs stay on the spawn tree.
func (s *Server) Note(
	ctx context.Context,
	req *connect.Request[rafikiv1.NoteRequest],
) (*connect.Response[rafikiv1.NoteResponse], error) {
	callerID, err := s.scriptCaller(ctx)
	if err != nil {
		return nil, err
	}
	target := req.Msg.GetChildId()
	if target == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument,
			errors.New("child_id is required"))
	}
	text := strings.TrimSpace(req.Msg.GetText())
	if text == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument,
			errors.New("text is required"))
	}
	if len(text) > MaxNoteBytes {
		return nil, connect.NewError(connect.CodeInvalidArgument,
			errors.New("note exceeds the size cap"))
	}
	// A note is addressed to ANOTHER agent: the caller's own id is the one
	// readable target a note must never reach, and AuthorizeRead would admit it.
	if target == callerID {
		return nil, refuseChildScope(errors.New("a note must name another agent"))
	}
	// childScoped: the READ boundary runs before the lifecycle, so a caller
	// cannot even confirm an agent it may not read exists.
	if sc := s.childScope(ctx); sc != nil {
		if err := sc.AuthorizeRead(target); err != nil {
			return nil, err
		}
	}
	p := s.lifecycle.Load()
	if p == nil {
		return nil, connect.NewError(connect.CodeUnavailable,
			errors.New("child lifecycle not yet wired"))
	}
	if err := (*p).Note(ctx, callerID, target, text); err != nil {
		var ce *ControllerError
		if !errors.As(err, &ce) {
			// ConnectErr redacts this below; log the cause here or lose it.
			slog.Error("connect: note failed", "child_id", target, "error", err)
		}
		return nil, ConnectErr(err)
	}
	return connect.NewResponse(&rafikiv1.NoteResponse{}), nil
}
