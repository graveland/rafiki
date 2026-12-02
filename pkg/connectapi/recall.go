// SPDX-License-Identifier: Apache-2.0

package connectapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/types/known/timestamppb"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/projectctx"
	"go.graveland.dev/rafiki/pkg/recall"
)

// RecallManager serves recall and memories for the calling identity; the
// adapter resolves scope/owner from the request context. SearchQuery arrives
// with Scope and MemoryOwner unset for exactly that reason - filling them is
// the implementation's job, and its failure to do so reads back as
// ErrInvalidScope / ErrNoOwner, not as a handler bug.
type RecallManager interface {
	RenderMemory(ctx context.Context, facts projectctx.Facts, factsErr error) (recall.RenderResult, recall.ProjectMatch, error)
	Recall(ctx context.Context, q recall.SearchQuery, limit int) ([]recall.Hit, error)
	RecallContext(ctx context.Context, id string, before, after, maxChars int) (string, error)
	GetMemory(ctx context.Context, path, name string) (recall.Memory, error)
	MemoryTree(ctx context.Context, path string, opts recall.TreeOpts) (recall.TreePage, error)
	PutMemory(ctx context.Context, m recall.Memory, opts recall.PutOpts) (recall.Memory, error)
	DeleteMemory(ctx context.Context, path, name string) error
	EditMemory(ctx context.Context, path, name, oldString, newString string) (recall.Memory, error)
	AppendMemory(ctx context.Context, path, name, text string) (recall.Memory, error)
	VerifyMemory(ctx context.Context, path, name string) (recall.Memory, error)
	MemoryPaths(ctx context.Context, prefix string, opts recall.PathsOpts) (recall.PathsPage, error)
	MoveMemory(ctx context.Context, fromPath, fromName, toPath, toName string, expectSourceID *string) (recall.Memory, error)
	CopyMemory(ctx context.Context, fromPath, fromName, toPath, toName string) (recall.Memory, error)
	DeleteMemoryTree(ctx context.Context, path string, expectCount *int32) (recall.DeleteTreeResult, error)
	DeleteMemories(ctx context.Context, ids []string) (int, error)
	Backfill(ctx context.Context, since time.Time, maxCostUSD float64) error
	Status(ctx context.Context) (RecallStatus, error)
}

// RecallDeleteReviewer reports the committed outcome of a single delete.
// The legacy RecallManager signature cannot carry a proposal receipt.
type RecallDeleteReviewer interface {
	DeleteMemoryWithReview(context.Context, string, string) (recall.ReviewDisposition, error)
}

func memoryProposalDisposition(m recall.Memory) *rafikiv1.MemoryReviewDisposition {
	if receipt, ok := any(m).(interface {
		WriteReviewDisposition() recall.ReviewDisposition
	}); ok {
		return reviewDisposition(receipt.WriteReviewDisposition())
	}
	return nil
}

func reviewDisposition(d recall.ReviewDisposition) *rafikiv1.MemoryReviewDisposition {
	if d == recall.ReviewPending {
		v := rafikiv1.MemoryReviewDisposition_MEMORY_REVIEW_DISPOSITION_PENDING
		return &v
	}
	return nil
}

// RecallStatus is the store's Status plus the summarizer's model, which the
// store does not know (it only persists what the summarizer used per call).
type RecallStatus struct {
	recall.Status
	SummaryModel string
}

// SetRecallManager attaches the recall backend. A nil manager is refused
// rather than stored (see SetPresetManager): storing &m for a nil interface
// would defeat recallManager's Unavailable path and nil-panic the first
// handler call instead.
func (s *Server) SetRecallManager(m RecallManager) {
	if m == nil {
		return
	}
	s.recall.Store(&m)
}

func (s *Server) recallManager() (RecallManager, error) {
	r := s.recall.Load()
	if r == nil {
		return nil, connect.NewError(connect.CodeUnavailable,
			errors.New("recall backend not yet wired"))
	}
	return *r, nil
}

// ErrNoBackfillBudget is a Backfill refused because max_cost_usd is not
// positive. The wire field's zero default must never read as "unlimited" - a
// wire RecallBackfillRequest{} carries BOTH fields zero, and a budgetless
// all-history backfill is exactly the spend footgun this refusal prevents -
// so only an explicitly positive budget arms a backfill. recallError maps it
// to CodeInvalidArgument.
var ErrNoBackfillBudget = errors.New("recall backfill: a positive max_cost_usd is required")

// ErrMemoryGuardUnavailable means the guarded store is not installed.
var ErrMemoryGuardUnavailable = errors.New("protected memory backend not wired")

// recallError maps a manager failure onto a Connect code: an unknown row is
// CodeNotFound, a bad memory path, oversized body or missing owner is the caller's fault
// (CodeInvalidArgument), a scope that admits nothing is CodePermissionDenied,
// a database without the pg_textsearch extension is CodeUnavailable (the
// deployment's gap, not the caller's), and everything else - a store failure -
// is CodeInternal rather than something that reads as the caller's fault.
func recallError(err error) error {
	if refusal := memoryRefusal(err); refusal != nil {
		return refusal
	}
	switch {
	case errors.Is(err, context.Canceled):
		return connect.NewError(connect.CodeCanceled, context.Canceled)
	case errors.Is(err, context.DeadlineExceeded):
		return connect.NewError(connect.CodeDeadlineExceeded, context.DeadlineExceeded)
	case errors.Is(err, recall.ErrMemoryWriteTimeout):
		return connect.NewError(connect.CodeUnavailable, recall.ErrMemoryWriteTimeout)
	case errors.Is(err, recall.ErrProtectedMemory):
		return connect.NewError(connect.CodePermissionDenied, recall.ErrProtectedMemory)
	case errors.Is(err, recall.ErrInvalidInstruction):
		return connect.NewError(connect.CodeInvalidArgument, recall.ErrInvalidInstruction)
	case errors.Is(err, recall.ErrNotFound):
		return connect.NewError(connect.CodeNotFound, err)
	case errors.Is(err, recall.ErrVersionMismatch), errors.Is(err, recall.ErrSourceMismatch), errors.Is(err, recall.ErrMemoryIDMismatch):
		return connect.NewError(connect.CodeFailedPrecondition, err)
	case errors.Is(err, recall.ErrExists):
		return connect.NewError(connect.CodeAlreadyExists, err)
	case errors.Is(err, recall.ErrTreePage), errors.Is(err, recall.ErrSourceID), errors.Is(err, recall.ErrMemoryID), errors.Is(err, recall.ErrExpectedCount), errors.Is(err, recall.ErrInvalidPath), errors.Is(err, recall.ErrReservedPath), errors.Is(err, recall.ErrNoOwner), errors.Is(err, recall.ErrBodyTooLarge),
		errors.Is(err, recall.ErrEditNoMatch), errors.Is(err, recall.ErrEditAmbiguous),
		errors.Is(err, recall.ErrEditNoop), errors.Is(err, recall.ErrEditEmptyMatch):
		return connect.NewError(connect.CodeInvalidArgument, err)
	case errors.Is(err, recall.ErrInvalidScope):
		return connect.NewError(connect.CodePermissionDenied, err)
	case errors.Is(err, recall.ErrSearchUnavailable), errors.Is(err, ErrMemoryGuardUnavailable):
		return connect.NewError(connect.CodeUnavailable, err)
	case errors.Is(err, ErrNoBackfillBudget):
		return connect.NewError(connect.CodeInvalidArgument, err)
	}
	return unmappedErr(err, "mapper", "recallError")
}

func (s *Server) Recall(
	ctx context.Context, req *connect.Request[rafikiv1.RecallRequest],
) (*connect.Response[rafikiv1.RecallResponse], error) {
	m, err := s.recallManager()
	if err != nil {
		return nil, err
	}
	if req.Msg.GetQuery() == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("query is required"))
	}
	sources, err := recallSources(req.Msg.GetSources())
	if err != nil {
		return nil, err
	}
	since, err := recallBound(req.Msg.GetSince(), "since")
	if err != nil {
		return nil, err
	}
	until, err := recallBound(req.Msg.GetUntil(), "until")
	if err != nil {
		return nil, err
	}
	verifiedSince, err := optionalRecallTime(req.Msg.GetVerifiedSince(), "verified_since")
	if err != nil {
		return nil, err
	}
	meta, err := recall.OptionalMeta(json.RawMessage(req.Msg.GetMetaJson()))
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, err)
	}
	q := recall.SearchQuery{
		Meta: meta, VerifiedSince: verifiedSince, ExcludeExpired: req.Msg.GetExcludeExpired(),
		Text:    req.Msg.GetQuery(),
		Sources: sources,
		Under:   req.Msg.GetUnder(),
		Repo:    req.Msg.GetRepo(),
		Since:   since,
		Until:   until,
	}
	hits, err := m.Recall(ctx, q, clampRecallLimit(int(req.Msg.GetLimit())))
	if err != nil {
		return nil, recallError(err)
	}
	out := make([]*rafikiv1.RecallHit, 0, len(hits))
	for _, h := range hits {
		out = append(out, recallHit(h))
	}
	return connect.NewResponse(&rafikiv1.RecallResponse{Hits: out}), nil
}

// recallSources validates the request's source filter. An unrecognized name
// is rejected here rather than passed on, where it would either error deep in
// the store or silently match nothing depending on the source.
func recallSources(names []string) ([]recall.Source, error) {
	if len(names) == 0 {
		return nil, nil
	}
	sources := make([]recall.Source, 0, len(names))
	for _, n := range names {
		switch src := recall.Source(n); src {
		case recall.SourceMemory, recall.SourceSummary, recall.SourceWindow:
			sources = append(sources, src)
		default:
			return nil, connect.NewError(connect.CodeInvalidArgument,
				fmt.Errorf("unknown source %q", n))
		}
	}
	return sources, nil
}

// clampRecallLimit forces the wire limit into [1, RecallMaxLimit], mapping 0
// to the default.
func clampRecallLimit(limit int) int {
	switch {
	case limit <= 0:
		return recall.RecallDefaultLimit
	case limit > recall.RecallMaxLimit:
		return recall.RecallMaxLimit
	}
	return limit
}

// recallBound converts a recall time bound: unset OR the epoch is unbounded
// (the old unix field's 0), and an out-of-range timestamp is refused.
func recallBound(ts *timestamppb.Timestamp, field string) (*time.Time, error) {
	if ts != nil && ts.Seconds == 0 && ts.Nanos == 0 {
		return nil, nil
	}
	return optionalRecallTime(ts, field)
}

func optionalRecallTime(ts *timestamppb.Timestamp, field string) (*time.Time, error) {
	if ts == nil {
		return nil, nil
	}
	if err := ts.CheckValid(); err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument,
			fmt.Errorf("%s: %w", field, err))
	}
	t := ts.AsTime()
	return &t, nil
}

func (s *Server) RecallContext(
	ctx context.Context, req *connect.Request[rafikiv1.RecallContextRequest],
) (*connect.Response[rafikiv1.RecallContextResponse], error) {
	m, err := s.recallManager()
	if err != nil {
		return nil, err
	}
	if req.Msg.GetId() == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("id is required"))
	}
	text, err := m.RecallContext(ctx, req.Msg.GetId(),
		int(req.Msg.GetBefore()), int(req.Msg.GetAfter()), int(req.Msg.GetMaxChars()))
	if err != nil {
		return nil, recallError(err)
	}
	return connect.NewResponse(&rafikiv1.RecallContextResponse{Text: text}), nil
}

func (s *Server) GetMemory(
	ctx context.Context, req *connect.Request[rafikiv1.GetMemoryRequest],
) (*connect.Response[rafikiv1.GetMemoryResponse], error) {
	m, err := s.recallManager()
	if err != nil {
		return nil, err
	}
	mem, err := m.GetMemory(ctx, req.Msg.GetPath(), req.Msg.GetName())
	if err != nil {
		return nil, recallError(err)
	}
	return connect.NewResponse(&rafikiv1.GetMemoryResponse{Memory: memoryRow(mem)}), nil
}

func (s *Server) MemoryTree(
	ctx context.Context, req *connect.Request[rafikiv1.MemoryTreeRequest],
) (*connect.Response[rafikiv1.MemoryTreeResponse], error) {
	m, err := s.recallManager()
	if err != nil {
		return nil, err
	}
	unverified, err := optionalRecallTime(req.Msg.GetUnverifiedSince(), "unverified_since")
	if err != nil {
		return nil, err
	}
	unread, err := optionalRecallTime(req.Msg.GetUnreadSince(), "unread_since")
	if err != nil {
		return nil, err
	}
	opts := recall.TreeOpts{
		Depth: int(req.Msg.GetDepth()), OmitBody: req.Msg.GetOmitBody(),
		Limit: int(req.Msg.GetLimit()), PageToken: req.Msg.GetPageToken(),
		ExpiredOnly: req.Msg.GetExpiredOnly(), UnverifiedSince: unverified, UnreadSince: unread, MetaJSON: req.Msg.GetMetaJson(),
	}
	filtered := opts.HasFilters()
	opts.LegacyUnpaged = opts.Limit == 0 && opts.PageToken == "" && !filtered
	page, err := m.MemoryTree(ctx, req.Msg.GetPath(), opts)
	if err != nil {
		return nil, recallError(err)
	}
	out := make([]*rafikiv1.MemoryRow, 0, len(page.Rows))
	for _, r := range page.Rows {
		out = append(out, memoryRow(r))
	}
	return connect.NewResponse(&rafikiv1.MemoryTreeResponse{Memories: out, NextPageToken: page.NextPageToken, FiltersApplied: filtered}), nil
}

func (s *Server) PutMemory(
	ctx context.Context, req *connect.Request[rafikiv1.PutMemoryRequest],
) (*connect.Response[rafikiv1.PutMemoryResponse], error) {
	m, err := s.recallManager()
	if err != nil {
		return nil, err
	}
	meta, err := recall.OptionalMeta(json.RawMessage(req.Msg.GetMetaJson()))
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, err)
	}
	if meta == nil && recall.ClassifyKey(req.Msg.GetPath(), req.Msg.GetName()) != recall.KeyInstruction {
		meta = json.RawMessage("{}")
	}
	validUntil, err := optionalRecallTime(req.Msg.GetValidUntil(), "valid_until")
	if err != nil {
		return nil, err
	}
	mem, err := m.PutMemory(ctx, recall.Memory{
		Path: req.Msg.GetPath(),
		Name: req.Msg.GetName(),
		Body: req.Msg.GetBody(),
		Meta: meta, ValidUntil: validUntil,
	}, recall.PutOpts{ExpectVersion: req.Msg.ExpectVersion, ExpectMemoryID: req.Msg.ExpectMemoryId})
	if err != nil {
		return nil, recallError(err)
	}
	return connect.NewResponse(&rafikiv1.PutMemoryResponse{Memory: memoryRow(mem), ReviewDisposition: memoryProposalDisposition(mem)}), nil
}

// A separate route lets old daemons refuse rather than ignore guard fields.
func (s *Server) PutMemoryGuarded(ctx context.Context, req *connect.Request[rafikiv1.PutMemoryRequest]) (*connect.Response[rafikiv1.PutMemoryResponse], error) {
	m := req.Msg
	switch {
	case m.ExpectVersion == nil || m.GetExpectVersion() < 0:
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("guarded memory put requires a nonnegative expect_version"))
	case m.GetExpectVersion() == 0 && m.ExpectMemoryId != nil:
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("create-only memory put requires no expect_memory_id"))
	}
	return s.PutMemory(ctx, req)
}

func (s *Server) DeleteMemory(
	ctx context.Context, req *connect.Request[rafikiv1.DeleteMemoryRequest],
) (*connect.Response[rafikiv1.DeleteMemoryResponse], error) {
	m, err := s.recallManager()
	if err != nil {
		return nil, err
	}
	path, name := req.Msg.GetPath(), req.Msg.GetName()
	var disposition recall.ReviewDisposition
	if reviewer, ok := m.(RecallDeleteReviewer); ok {
		disposition, err = reviewer.DeleteMemoryWithReview(ctx, path, name)
	} else if recall.ClassifyKey(path, name) != recall.KeyOrdinary {
		err = ErrMemoryGuardUnavailable
	} else {
		err = m.DeleteMemory(ctx, path, name)
	}
	if err != nil {
		return nil, recallError(err)
	}
	return connect.NewResponse(&rafikiv1.DeleteMemoryResponse{ReviewDisposition: reviewDisposition(disposition)}), nil
}

func (s *Server) RecallBackfill(
	ctx context.Context, req *connect.Request[rafikiv1.RecallBackfillRequest],
) (*connect.Response[rafikiv1.RecallBackfillResponse], error) {
	m, err := s.recallManager()
	if err != nil {
		return nil, err
	}
	since, err := backfillSince(req.Msg.GetSince())
	if err != nil {
		return nil, err
	}
	if err := m.Backfill(ctx, since,
		req.Msg.GetMaxCostUsd()); err != nil {
		return nil, recallError(err)
	}
	return connect.NewResponse(&rafikiv1.RecallBackfillResponse{}), nil
}

// backfillSince maps the wire bound to the manager's since: an unset bound is
// the epoch, the deliberate "from the beginning" spelling, and an
// out-of-range timestamp is refused.
func backfillSince(ts *timestamppb.Timestamp) (time.Time, error) {
	base := time.Unix(0, 0).UTC()
	if ts == nil {
		return base, nil
	}
	if err := ts.CheckValid(); err != nil {
		return time.Time{}, connect.NewError(connect.CodeInvalidArgument,
			fmt.Errorf("since: %w", err))
	}
	return ts.AsTime(), nil
}

func (s *Server) RecallStatus(
	ctx context.Context, req *connect.Request[rafikiv1.RecallStatusRequest],
) (*connect.Response[rafikiv1.RecallStatusResponse], error) {
	m, err := s.recallManager()
	if err != nil {
		return nil, err
	}
	st, err := m.Status(ctx)
	if err != nil {
		return nil, recallError(err)
	}
	resp := &rafikiv1.RecallStatusResponse{
		Conversations:     st.Conversations,
		Windows:           st.Windows,
		WindowsUnembedded: st.WindowsUnembedded,
		Summaries:         st.Summaries,
		SummariesPending:  st.SummariesPending,
		Memories:          st.Memories,
		SummaryCostUsd:    st.SummaryCostUSD,
		BackfillBudgetUsd: st.BackfillBudgetUSD,
		BackfillSpentUsd:  st.BackfillSpentUSD,
		EmbeddingModel:    st.EmbeddingModel,
		SummaryModel:      st.SummaryModel,
	}
	if st.BackfillSince != nil {
		resp.BackfillSince = timestamppb.New(*st.BackfillSince)
	}
	return connect.NewResponse(resp), nil
}

// recallHit converts one fused hit for the wire.
func recallHit(h recall.Hit) *rafikiv1.RecallHit {
	var updatedAt *timestamppb.Timestamp
	if !h.UpdatedAt.IsZero() {
		updatedAt = timestamppb.New(h.UpdatedAt)
	}
	return &rafikiv1.RecallHit{
		UpdatedAt: updatedAt, VerifiedAt: recallTimestamp(h.VerifiedAt), ValidUntil: recallTimestamp(h.ValidUntil),
		Id:               h.ID,
		Source:           string(h.Source),
		Snippet:          h.Snippet,
		When:             timestamppb.New(h.When),
		ConversationId:   h.ConversationID,
		ConversationName: h.ConversationName,
		Repo:             h.Repo,
		Kind:             h.Kind,
		OrdinalFrom:      int32(h.OrdinalFrom),
		OrdinalTo:        int32(h.OrdinalTo),
		Path:             h.Path,
		Name:             h.Name,
		Title:            h.Title,
		Score:            h.Score,
	}
}

// memoryRow converts one memory for the wire. Meta is stored as JSON and is
// "{}" when absent; the fallback covers a manager that hands back nil.
func memoryRow(m recall.Memory) *rafikiv1.MemoryRow {
	meta := m.Meta
	if len(meta) == 0 {
		meta = json.RawMessage("{}")
	}
	hint := ""
	if m.Truncated {
		hint = "Open this memory with GetMemory for the full row."
	}
	return &rafikiv1.MemoryRow{
		Truncated: m.Truncated, TruncationHint: hint,
		Version: m.Version, VerifiedAt: recallTimestamp(m.VerifiedAt), ValidUntil: recallTimestamp(m.ValidUntil),
		ReadAt: recallTimestamp(m.ReadAt), UpdatedByChildId: m.UpdatedByChildID,
		UpdatedByConversationId: m.UpdatedByConversationID, Size: int32(m.Size),
		Id:        m.ID,
		Path:      m.Path,
		Name:      m.Name,
		Body:      m.Body,
		MetaJson:  string(meta),
		CreatedAt: timestamppb.New(m.CreatedAt),
		UpdatedAt: timestamppb.New(m.UpdatedAt),
	}
}

func (s *Server) EditMemory(ctx context.Context, req *connect.Request[rafikiv1.EditMemoryRequest]) (*connect.Response[rafikiv1.EditMemoryResponse], error) {
	m, err := s.recallManager()
	if err != nil {
		return nil, err
	}
	result, err := m.EditMemory(ctx, req.Msg.GetPath(), req.Msg.GetName(), req.Msg.GetOldString(), req.Msg.GetNewString())
	if err != nil {
		return nil, recallError(err)
	}
	return connect.NewResponse(&rafikiv1.EditMemoryResponse{Memory: memoryRow(result), ReviewDisposition: memoryProposalDisposition(result)}), nil
}

func (s *Server) AppendMemory(ctx context.Context, req *connect.Request[rafikiv1.AppendMemoryRequest]) (*connect.Response[rafikiv1.AppendMemoryResponse], error) {
	m, err := s.recallManager()
	if err != nil {
		return nil, err
	}
	result, err := m.AppendMemory(ctx, req.Msg.GetPath(), req.Msg.GetName(), req.Msg.GetText())
	if err != nil {
		return nil, recallError(err)
	}
	return connect.NewResponse(&rafikiv1.AppendMemoryResponse{Memory: memoryRow(result), ReviewDisposition: memoryProposalDisposition(result)}), nil
}

func (s *Server) VerifyMemory(ctx context.Context, req *connect.Request[rafikiv1.VerifyMemoryRequest]) (*connect.Response[rafikiv1.VerifyMemoryResponse], error) {
	m, err := s.recallManager()
	if err != nil {
		return nil, err
	}
	result, err := m.VerifyMemory(ctx, req.Msg.GetPath(), req.Msg.GetName())
	if err != nil {
		return nil, recallError(err)
	}
	return connect.NewResponse(&rafikiv1.VerifyMemoryResponse{Memory: memoryRow(result)}), nil
}

func (s *Server) MemoryPaths(ctx context.Context, req *connect.Request[rafikiv1.MemoryPathsRequest]) (*connect.Response[rafikiv1.MemoryPathsResponse], error) {
	m, err := s.recallManager()
	if err != nil {
		return nil, err
	}
	opts := recall.PathsOpts{
		Depth: int(req.Msg.GetDepth()), Children: req.Msg.GetChildren(), IncludeMemories: req.Msg.GetIncludeMemories(),
		Limit: int(req.Msg.GetLimit()), PageToken: req.Msg.GetPageToken(),
	}
	page, err := m.MemoryPaths(ctx, req.Msg.GetPrefix(), opts)
	if err != nil {
		switch {
		case errors.Is(ctx.Err(), context.Canceled), errors.Is(err, context.Canceled):
			return nil, connect.NewError(connect.CodeCanceled, context.Canceled)
		case errors.Is(err, recall.ErrPathsPageTimeout), errors.Is(err, context.DeadlineExceeded):
			if opts.Paged() {
				return nil, connect.NewError(connect.CodeDeadlineExceeded, recall.ErrPathsPageTimeout)
			}
			return nil, connect.NewError(connect.CodeDeadlineExceeded, context.DeadlineExceeded)
		default:
			return nil, recallError(err)
		}
	}
	memories := make([]*rafikiv1.MemoryRow, 0, len(page.Memories))
	for _, row := range page.Memories {
		memories = append(memories, memoryRow(row))
	}
	return connect.NewResponse(&rafikiv1.MemoryPathsResponse{
		Paths: memoryPathRows(page.Paths), Memories: memories,
		NextPageToken: page.NextPageToken,
	}), nil
}

func (s *Server) MoveMemory(ctx context.Context, req *connect.Request[rafikiv1.MoveMemoryRequest]) (*connect.Response[rafikiv1.MoveMemoryResponse], error) {
	m, err := s.recallManager()
	if err != nil {
		return nil, err
	}
	result, err := m.MoveMemory(ctx, req.Msg.GetFromPath(), req.Msg.GetFromName(), req.Msg.GetToPath(), req.Msg.GetToName(), req.Msg.ExpectSourceId)
	if err != nil {
		return nil, recallError(err)
	}
	return connect.NewResponse(&rafikiv1.MoveMemoryResponse{Memory: memoryRow(result), ReviewDisposition: memoryProposalDisposition(result)}), nil
}

func (s *Server) CopyMemory(ctx context.Context, req *connect.Request[rafikiv1.CopyMemoryRequest]) (*connect.Response[rafikiv1.CopyMemoryResponse], error) {
	m, err := s.recallManager()
	if err != nil {
		return nil, err
	}
	result, err := m.CopyMemory(ctx, req.Msg.GetFromPath(), req.Msg.GetFromName(), req.Msg.GetToPath(), req.Msg.GetToName())
	if err != nil {
		return nil, recallError(err)
	}
	return connect.NewResponse(&rafikiv1.CopyMemoryResponse{Memory: memoryRow(result), ReviewDisposition: memoryProposalDisposition(result)}), nil
}

func (s *Server) DeleteMemoryTree(ctx context.Context, req *connect.Request[rafikiv1.DeleteMemoryTreeRequest]) (*connect.Response[rafikiv1.DeleteMemoryTreeResponse], error) {
	lift := req.Msg.GetLiftCaps()
	if lift {
		if _, err := authorizeNamedMemoryHuman(ctx); err != nil {
			return nil, err
		}
	}
	if req.Msg.ExpectCount == nil || req.Msg.GetExpectCount() < 0 {
		return nil, recallError(recall.ErrExpectedCount)
	}
	if h := s.memoryLifecycle.Load(); h != nil {
		result, err := (*h).DeleteMemoryTree(ctx, req.Msg.GetPath(), req.Msg.ExpectCount, lift)
		if err != nil {
			return nil, memoryLifecycleError(err)
		}
		deleted, err := memoryDeleteCount(result.Memories)
		if err != nil {
			return nil, err
		}
		return connect.NewResponse(&rafikiv1.DeleteMemoryTreeResponse{Deleted: deleted, BatchId: result.BatchID, Conflicts: memoryConflicts(result.Conflicts), ActualCount: result.ActualCount}), nil
	}
	if lift {
		return nil, memoryLifecycleUnavailable()
	}
	m, err := s.recallManager()
	if err != nil {
		return nil, err
	}
	result, err := m.DeleteMemoryTree(ctx, req.Msg.GetPath(), req.Msg.ExpectCount)
	if err != nil {
		return nil, recallError(err)
	}
	return connect.NewResponse(&rafikiv1.DeleteMemoryTreeResponse{Deleted: result.Deleted, ActualCount: result.ActualCount}), nil
}

func (s *Server) DeleteMemories(ctx context.Context, req *connect.Request[rafikiv1.DeleteMemoriesRequest]) (*connect.Response[rafikiv1.DeleteMemoriesResponse], error) {
	lift := req.Msg.GetLiftCaps()
	if lift {
		if _, err := authorizeNamedMemoryHuman(ctx); err != nil {
			return nil, err
		}
	}
	if h := s.memoryLifecycle.Load(); h != nil {
		result, err := (*h).DeleteMemories(ctx, req.Msg.GetIds(), lift)
		if err != nil {
			return nil, memoryLifecycleError(err)
		}
		deleted, err := memoryDeleteCount(result.Memories)
		if err != nil {
			return nil, err
		}
		return connect.NewResponse(&rafikiv1.DeleteMemoriesResponse{Deleted: deleted, BatchId: result.BatchID, Conflicts: memoryConflicts(result.Conflicts)}), nil
	}
	if lift {
		return nil, memoryLifecycleUnavailable()
	}
	m, err := s.recallManager()
	if err != nil {
		return nil, err
	}
	result, err := m.DeleteMemories(ctx, req.Msg.GetIds())
	if err != nil {
		return nil, recallError(err)
	}
	deleted, err := memoryDeleteCount(int64(result))
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&rafikiv1.DeleteMemoriesResponse{Deleted: deleted}), nil
}

func recallTimestamp(t *time.Time) *timestamppb.Timestamp {
	if t == nil {
		return nil
	}
	return timestamppb.New(*t)
}

func memoryPathRows(paths []recall.PathCount) []*rafikiv1.MemoryPath {
	out := make([]*rafikiv1.MemoryPath, 0, len(paths))
	for _, p := range paths {
		out = append(out, &rafikiv1.MemoryPath{Path: p.Path, Memories: int32(p.Memories), Tasks: int32(p.Tasks), UpdatedAt: timestamppb.New(p.UpdatedAt)})
	}
	return out
}
