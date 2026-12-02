// SPDX-License-Identifier: Apache-2.0

package connectapi

import (
	"context"
	"errors"
	"slices"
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
	var err error
	opts := recall.RenderOptions{TopLevel: true, MemoryTools: true, TaskTools: true, IncludePending: req.Msg.GetIncludePending()}
	if opts.IncludePending {
		ctx, err = namedMemoryHuman(ctx)
		if err != nil {
			return nil, err
		}
	}
	if profile := req.Msg.GetPreviewProfile(); profile != nil {
		switch profile.GetKind() {
		case rafikiv1.MemoryPreviewKind_MEMORY_PREVIEW_KIND_UNSPECIFIED, rafikiv1.MemoryPreviewKind_MEMORY_PREVIEW_KIND_INTERACTIVE:
		case rafikiv1.MemoryPreviewKind_MEMORY_PREVIEW_KIND_CHILD:
			opts.TopLevel = false
		default:
			return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("unknown memory preview kind"))
		}
		if subset := profile.GetToolSubset(); subset != nil {
			names := subset.GetNames()
			if len(names) > 512 {
				return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("too many preview tools"))
			}
			opts.MemoryTools = slices.Contains(names, "memory_get") && slices.Contains(names, "memory_put")
			opts.TaskTools = slices.Contains(names, "task_list")
		}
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
	var result recall.RenderResult
	var match recall.ProjectMatch
	if advanced, ok := m.(MemoryPreviewRenderer); ok {
		result, match, err = advanced.RenderMemoryPreview(ctx, facts, factsErr, opts)
	} else if opts.IncludePending || section == "auto-load" || req.Msg.GetPreviewProfile() != nil {
		return nil, memoryLifecycleUnavailable()
	} else {
		result, match, err = m.RenderMemory(ctx, facts, factsErr)
	}
	if err != nil {
		var serviceErr *connect.Error
		switch {
		case errors.As(err, &serviceErr):
			return nil, serviceErr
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
	switch section {
	case "index":
		text = result.IndexText
	case "auto-load":
		text = result.AutoLoadText
	}
	response := &rafikiv1.RenderMemoryResponse{
		Text: text, Project: match.Slug, Rule: string(match.Rule), Problems: match.Problems,
		Stats: &rafikiv1.MemoryRenderStats{
			TotalBytes: int64(result.Stats.TotalBytes), BudgetBytes: recall.BlockBudgetBytes,
			IndexBytes: int64(result.Stats.IndexBytes), IndexBudgetBytes: recall.IndexBudgetBytes,
			DirectoryBytes: int64(result.Stats.DirectoryBytes), IndexEntries: int64(result.Stats.IndexEntries),
			IndexOmitted: int64(result.Stats.IndexOmitted), EstimatedTokens: int64(result.Stats.EstimatedTokens),
			AutoLoadBytes: int64(result.Stats.AutoLoadBytes), AutoLoadBudgetBytes: recall.AutoLoadBudgetBytes,
			AutoLoadOmitted: int64(result.Stats.AutoLoadOmitted), OmittedCount: int64(result.Stats.OmittedCount),
		},
	}
	for _, c := range result.Candidates {
		response.Candidates = append(response.Candidates, &rafikiv1.MemoryProjectCandidate{Rule: string(c.Rule), Slug: c.Slug, Detail: c.Detail})
	}
	for _, e := range result.Entries {
		response.Entries = append(response.Entries, &rafikiv1.MemoryRenderEntry{Path: e.Path, Name: e.Name, Id: e.ID, Section: e.Section, Bytes: int64(e.Bytes), Omitted: e.Omitted})
	}
	if opts.IncludePending {
		response.Pending = pendingMemoryRows(result.Pending)
	}
	return connect.NewResponse(response), nil
}

// MemoryPreviewRenderer is the advanced, owner-bound render port.
type MemoryPreviewRenderer interface {
	RenderMemoryPreview(context.Context, projectctx.Facts, error, recall.RenderOptions) (recall.RenderResult, recall.ProjectMatch, error)
}

func memoryProjectFacts(f *rafikiv1.MemoryProjectFacts) projectctx.Facts {
	facts := projectctx.Facts{
		MachineName: f.GetMachineName(), Cwd: f.GetCwd(), InGit: f.GetInGit(), GitToplevel: f.GetGitToplevel(),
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
