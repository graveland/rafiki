// SPDX-License-Identifier: Apache-2.0

package connectapi

import (
	"context"
	"errors"
	"strings"

	"connectrpc.com/connect"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/projectctx"
	"go.graveland.dev/rafiki/pkg/recall"
)

const maxRenderFactsErrorBytes = 1024

func (s *Server) RenderMemory(ctx context.Context, req *connect.Request[rafikiv1.RenderMemoryRequest]) (*connect.Response[rafikiv1.RenderMemoryResponse], error) {
	section := req.Msg.GetSection()
	if section != "" && section != "all" && section != "index" && section != "auto-load" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("section must be all, index, or auto-load"))
	}
	if req.Msg.GetIncludePending() {
		if _, err := namedMemoryHuman(ctx); err != nil {
			return nil, err
		}
	}
	// Phase 1a renderer cannot answer an opted-in preview truthfully.
	if req.Msg.GetIncludePending() || section == "auto-load" || req.Msg.GetPreviewProfile() != nil {
		return nil, memoryLifecycleUnavailable()
	}
	wireFacts := req.Msg.GetFacts()
	if err := projectctx.ValidateRenderFactCounts(len(wireFacts.GetMarkers()), len(wireFacts.GetRemotes())); err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, err)
	}
	facts := memoryProjectFacts(wireFacts)
	if err := projectctx.ValidateRenderFacts(facts); err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, err)
	}
	m, err := s.recallManager()
	if err != nil {
		return nil, err
	}
	var factsErr error
	if msg := req.Msg.GetFactsError(); msg != "" {
		// Slice before repairing UTF-8 to bound work even for a huge diagnostic.
		factsErr = errors.New(strings.ToValidUTF8(msg[:min(len(msg), maxRenderFactsErrorBytes)], ""))
	}
	result, match, err := m.RenderMemory(ctx, facts, factsErr)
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
