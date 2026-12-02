// SPDX-License-Identifier: Apache-2.0

package connectapi

import (
	"context"
	"errors"
	"fmt"

	"connectrpc.com/connect"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/projectctx"
	"go.graveland.dev/rafiki/pkg/recall"
)

const (
	maxRenderMarkers         = 4 // native collection reads two files at up to two roots
	maxRenderRemotes         = 1024
	maxRenderFactBytes       = 512 << 10
	maxRenderFactsErrorBytes = 1024
)

func (s *Server) RenderMemory(ctx context.Context, req *connect.Request[rafikiv1.RenderMemoryRequest]) (*connect.Response[rafikiv1.RenderMemoryResponse], error) {
	section := req.Msg.GetSection()
	if section != "" && section != "all" && section != "index" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("section must be all or index"))
	}
	if err := validateMemoryRenderFacts(req.Msg); err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, err)
	}
	m, err := s.recallManager()
	if err != nil {
		return nil, err
	}
	var factsErr error
	if msg := req.Msg.GetFactsError(); msg != "" {
		factsErr = errors.New(msg)
	}
	result, match, err := m.RenderMemory(ctx, memoryProjectFacts(req.Msg.GetFacts()), factsErr)
	if err != nil {
		switch {
		case errors.Is(err, recall.ErrNoOwner):
			return nil, recallError(err)
		case errors.Is(err, context.DeadlineExceeded):
			return nil, connect.NewError(connect.CodeDeadlineExceeded, context.DeadlineExceeded)
		case errors.Is(err, context.Canceled):
			return nil, connect.NewError(connect.CodeCanceled, context.Canceled)
		default:
			// A backend failure can contain connection information.
			return nil, ConnectErr(err)
		}
	}
	text := result.Text
	if section == "index" {
		text = result.IndexText
	}
	return connect.NewResponse(&rafikiv1.RenderMemoryResponse{
		Text: text, Project: match.Slug, Rule: string(match.Rule), Problems: match.Problems,
		Stats: &rafikiv1.MemoryRenderStats{
			TotalBytes: int64(result.Stats.TotalBytes), BudgetBytes: recall.BlockBudgetBytes,
			IndexBytes: int64(result.Stats.IndexBytes), IndexBudgetBytes: recall.IndexBudgetBytes,
			DirectoryBytes: int64(result.Stats.DirectoryBytes), IndexEntries: int64(result.Stats.IndexEntries),
			IndexOmitted: int64(result.Stats.IndexOmitted), EstimatedTokens: int64(result.Stats.EstimatedTokens),
		},
	}), nil
}

// Bound resolver work before converting the facts or opening a snapshot; in
// particular, context cancellation cannot interrupt in-memory marker matching.
func validateMemoryRenderFacts(req *rafikiv1.RenderMemoryRequest) error {
	f := req.GetFacts()
	if len(f.GetMarkers()) > maxRenderMarkers {
		return fmt.Errorf("facts may contain at most %d markers", maxRenderMarkers)
	}
	if len(f.GetRemotes()) > maxRenderRemotes {
		return fmt.Errorf("facts may contain at most %d remotes", maxRenderRemotes)
	}
	if len(req.GetFactsError()) > maxRenderFactsErrorBytes {
		return fmt.Errorf("facts_error may contain at most %d bytes", maxRenderFactsErrorBytes)
	}
	n := len(f.GetCwd()) + len(f.GetGitToplevel()) + len(f.GetMainCheckout()) + len(f.GetGitConfigProject())
	for _, r := range f.GetRemotes() {
		n += len(r.GetName()) + len(r.GetUrl())
	}
	for _, m := range f.GetMarkers() {
		n += len(m.GetDir()) + len(m.GetFile()) + len(m.GetSlug())
	}
	if n > maxRenderFactBytes {
		return fmt.Errorf("facts may contain at most %d bytes of string data", maxRenderFactBytes)
	}
	return nil
}

func memoryProjectFacts(f *rafikiv1.MemoryProjectFacts) projectctx.Facts {
	facts := projectctx.Facts{
		Cwd: f.GetCwd(), InGit: f.GetInGit(), GitToplevel: f.GetGitToplevel(),
		MainCheckout: f.GetMainCheckout(), GitConfigProject: f.GetGitConfigProject(),
	}
	for _, remote := range f.GetRemotes() {
		facts.Remotes = append(facts.Remotes, projectctx.Remote{Name: remote.GetName(), URL: remote.GetUrl()})
	}
	for _, marker := range f.GetMarkers() {
		facts.Markers = append(facts.Markers, projectctx.Marker{Dir: marker.GetDir(), File: marker.GetFile(), Slug: marker.GetSlug()})
	}
	return facts
}
