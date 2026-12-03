// SPDX-License-Identifier: Apache-2.0

package connectapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/types/known/timestamppb"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/recall"

	"github.com/multigres/testkit/assert"
)

type fakeRecall struct {
	RecallManager    // Unused operations fail if called unexpectedly.
	gotExpectVersion *int64
	hits             []recall.Hit
	text             string
	mem              recall.Memory
	tree             []recall.Memory
	status           RecallStatus

	recallErr   error
	getErr      error
	treeErr     error
	putErr      error
	delErr      error
	backfillErr error
	statusErr   error

	gotQuery recall.SearchQuery
	gotLimit int
	gotPut   recall.Memory
	recalls  int
	puts     int

	gotBackfillSince time.Time
}

func (f *fakeRecall) Recall(_ context.Context, q recall.SearchQuery, limit int) ([]recall.Hit, error) {
	f.recalls++
	f.gotQuery, f.gotLimit = q, limit
	if f.recallErr != nil {
		return nil, f.recallErr
	}
	return f.hits, nil
}

func (f *fakeRecall) RecallContext(_ context.Context, _ string, _, _, _ int) (string, error) {
	return f.text, nil
}

func (f *fakeRecall) GetMemory(_ context.Context, _ string) (recall.Memory, error) {
	if f.getErr != nil {
		return recall.Memory{}, f.getErr
	}
	return f.mem, nil
}

func (f *fakeRecall) MemoryTree(_ context.Context, _ string, _ recall.TreeOpts) (recall.TreePage, error) {
	if f.treeErr != nil {
		return recall.TreePage{}, f.treeErr
	}
	return recall.TreePage{Rows: f.tree}, nil
}

func (f *fakeRecall) PutMemory(_ context.Context, m recall.Memory, opts recall.PutOpts) (recall.Memory, error) {
	f.gotExpectVersion = opts.ExpectVersion
	f.puts++
	f.gotPut = m
	if f.putErr != nil {
		return recall.Memory{}, f.putErr
	}
	return f.mem, nil
}

func (f *fakeRecall) DeleteMemory(_ context.Context, _ string) error { return f.delErr }

func (f *fakeRecall) Backfill(_ context.Context, since time.Time, _ float64) error {
	f.gotBackfillSince = since
	return f.backfillErr
}

func (f *fakeRecall) Status(_ context.Context) (RecallStatus, error) {
	if f.statusErr != nil {
		return RecallStatus{}, f.statusErr
	}
	return f.status, nil
}

// TestSetRecallManagerNilIsRefused pins the nil-refusal rule: SetRecallManager(nil)
// stores nothing, so the next call fails closed with Unavailable instead of
// nil-panicking inside the handler.
func TestSetRecallManagerNilIsRefused(t *testing.T) {
	s := &Server{}
	s.SetRecallManager(nil)
	_, err := s.Recall(context.Background(), connect.NewRequest(&rafikiv1.RecallRequest{Query: "q"}))
	assert.NewAborting(t).Eq(connect.CodeUnavailable, connect.CodeOf(err), "after SetRecallManager(nil): got code")
}

func TestRecallUnavailableWhenUnwired(t *testing.T) {
	s := &Server{}
	for _, call := range []struct {
		name string
		fn   func() error
	}{
		{"Recall", func() error {
			_, err := s.Recall(context.Background(), connect.NewRequest(&rafikiv1.RecallRequest{Query: "q"}))
			return err
		}},
		{"RecallContext", func() error {
			_, err := s.RecallContext(context.Background(), connect.NewRequest(&rafikiv1.RecallContextRequest{Id: "s:x"}))
			return err
		}},
		{"GetMemory", func() error {
			_, err := s.GetMemory(context.Background(), connect.NewRequest(&rafikiv1.GetMemoryRequest{Path: "a.b"}))
			return err
		}},
		{"MemoryTree", func() error {
			_, err := s.MemoryTree(context.Background(), connect.NewRequest(&rafikiv1.MemoryTreeRequest{Path: "a"}))
			return err
		}},
		{"PutMemory", func() error {
			_, err := s.PutMemory(context.Background(), connect.NewRequest(&rafikiv1.PutMemoryRequest{Path: "a.b"}))
			return err
		}},
		{"DeleteMemory", func() error {
			_, err := s.DeleteMemory(context.Background(), connect.NewRequest(&rafikiv1.DeleteMemoryRequest{Path: "a.b"}))
			return err
		}},
		{"RecallBackfill", func() error {
			_, err := s.RecallBackfill(context.Background(), connect.NewRequest(&rafikiv1.RecallBackfillRequest{}))
			return err
		}},
		{"RecallStatus", func() error {
			_, err := s.RecallStatus(context.Background(), connect.NewRequest(&rafikiv1.RecallStatusRequest{}))
			return err
		}},
	} {
		err := call.fn()
		if err == nil {
			t.Errorf("%s with no manager: accepted", call.name)
			continue
		}
		assert.NewCollecting(t).Eq(connect.CodeUnavailable, connect.CodeOf(err), "%s with no manager: got code %v, want Unavailable", call.name, connect.CodeOf(err))
	}
}

// TestRecallErrorMapping pins recallError over the store's sentinels
// (wrapped, so errors.Is is what carries the mapping) plus the fallback: an
// unknown error is a store failure, CodeInternal.
func TestRecallErrorMapping(t *testing.T) {
	for _, tc := range []struct {
		name    string
		err     error
		fn      func(*Server, *fakeRecall, error) error
		want    connect.Code
		wantErr error
	}{
		{
			name:    "not found",
			err:     fmt.Errorf("get: %w", recall.ErrNotFound),
			want:    connect.CodeNotFound,
			wantErr: recall.ErrNotFound,
			fn: func(s *Server, f *fakeRecall, mgrErr error) error {
				f.getErr = mgrErr
				_, err := s.GetMemory(context.Background(),
					connect.NewRequest(&rafikiv1.GetMemoryRequest{Path: "a.b"}))
				return err
			},
		},
		{
			name:    "reserved memory path",
			err:     fmt.Errorf("put: %w", recall.ErrReservedPath),
			want:    connect.CodeInvalidArgument,
			wantErr: recall.ErrReservedPath,
			fn: func(s *Server, f *fakeRecall, mgrErr error) error {
				f.putErr = mgrErr
				_, err := s.PutMemory(context.Background(), connect.NewRequest(&rafikiv1.PutMemoryRequest{Path: "a.b"}))
				return err
			},
		},
		{
			name:    "reserved recall prefix",
			err:     fmt.Errorf("search: %w", recall.ErrReservedPath),
			want:    connect.CodeInvalidArgument,
			wantErr: recall.ErrReservedPath,
			fn: func(s *Server, f *fakeRecall, mgrErr error) error {
				f.recallErr = mgrErr
				_, err := s.Recall(context.Background(), connect.NewRequest(&rafikiv1.RecallRequest{Query: "term", Under: "shared.x"}))
				return err
			},
		},
		{
			name:    "invalid path",
			err:     fmt.Errorf("put: %w", recall.ErrInvalidPath),
			want:    connect.CodeInvalidArgument,
			wantErr: recall.ErrInvalidPath,
			fn: func(s *Server, f *fakeRecall, mgrErr error) error {
				f.putErr = mgrErr
				_, err := s.PutMemory(context.Background(),
					connect.NewRequest(&rafikiv1.PutMemoryRequest{Path: "a.b"}))
				return err
			},
		},
		{
			name:    "oversized body",
			err:     fmt.Errorf("put: %w; use meta.ref", recall.ErrBodyTooLarge),
			want:    connect.CodeInvalidArgument,
			wantErr: recall.ErrBodyTooLarge,
			fn: func(s *Server, f *fakeRecall, mgrErr error) error {
				f.putErr = mgrErr
				_, err := s.PutMemory(context.Background(),
					connect.NewRequest(&rafikiv1.PutMemoryRequest{Path: "a.b"}))
				return err
			},
		},
		{
			name:    "no owner",
			err:     fmt.Errorf("put: %w", recall.ErrNoOwner),
			want:    connect.CodeInvalidArgument,
			wantErr: recall.ErrNoOwner,
			fn: func(s *Server, f *fakeRecall, mgrErr error) error {
				f.putErr = mgrErr
				_, err := s.PutMemory(context.Background(),
					connect.NewRequest(&rafikiv1.PutMemoryRequest{Path: "a.b"}))
				return err
			},
		},
		{
			name:    "invalid scope",
			err:     fmt.Errorf("search: %w", recall.ErrInvalidScope),
			want:    connect.CodePermissionDenied,
			wantErr: recall.ErrInvalidScope,
			fn: func(s *Server, f *fakeRecall, mgrErr error) error {
				f.recallErr = mgrErr
				_, err := s.Recall(context.Background(),
					connect.NewRequest(&rafikiv1.RecallRequest{Query: "q"}))
				return err
			},
		},
		{
			name: "store failure",
			err:  errors.New("connection refused"),
			want: connect.CodeInternal,
			fn: func(s *Server, f *fakeRecall, mgrErr error) error {
				f.getErr = mgrErr
				_, err := s.GetMemory(context.Background(),
					connect.NewRequest(&rafikiv1.GetMemoryRequest{Path: "a.b"}))
				return err
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewCollecting(t)
			s := &Server{}
			f := &fakeRecall{}
			s.SetRecallManager(f)
			err := tc.fn(s, f, tc.err)
			c.Require().Error(err, "accepted")
			c.Eq(tc.want, connect.CodeOf(err), "got code")
			c.False(tc.wantErr != nil && !errors.Is(err, tc.wantErr), "error does not wrap %v: %v", tc.wantErr, err)
		})
	}
}

// TestRecallErrorMapsSearchUnavailable pins the degradation's wire code: a
// database without pg_textsearch makes the manager answer
// recall.ErrSearchUnavailable, which is the DEPLOYMENT's gap — CodeUnavailable,
// never CodeInternal (a bug) and never CodePermissionDenied (the caller's
// fault). It goes through the Recall handler rather than recallError directly
// because routing the manager's error through the mapper is half of what this
// pins: a handler returning the raw error would surface as Unknown.
func TestRecallErrorMapsSearchUnavailable(t *testing.T) {
	c := assert.NewAborting(t)
	s := &Server{}
	f := &fakeRecall{recallErr: fmt.Errorf("search: %w", recall.ErrSearchUnavailable)}
	s.SetRecallManager(f)
	_, err := s.Recall(context.Background(), connect.NewRequest(&rafikiv1.RecallRequest{Query: "q"}))
	c.Require().Error(err, "recall on a search-less database")
	c.Eq(connect.CodeUnavailable, connect.CodeOf(err), "got code")
	c.True(errors.Is(err, recall.ErrSearchUnavailable), "error does not wrap recall.ErrSearchUnavailable: %v", err)
}

func TestRecallLimitClamp(t *testing.T) {
	c := assert.NewCollecting(t)
	for _, tc := range []struct{ wire, want int }{
		{0, recall.RecallDefaultLimit},
		{1, 1},
		{30, 30},
		{recall.RecallMaxLimit, recall.RecallMaxLimit},
		{51, recall.RecallMaxLimit},
		{500, recall.RecallMaxLimit},
	} {
		s := &Server{}
		f := &fakeRecall{}
		s.SetRecallManager(f)
		_, err := s.Recall(context.Background(),
			connect.NewRequest(&rafikiv1.RecallRequest{Query: "q", Limit: int32(tc.wire)}))
		c.Require().NoError(err, "limit %d", tc.wire)
		c.Eq(tc.want, f.gotLimit, "limit %d arrived as %d, want", tc.wire, f.gotLimit)
	}
}

// TestRecallMapsRequestToSearchQuery pins the wire conversion: query, source
// filter, path/repo filters and time bounds land on the SearchQuery the
// manager receives (Scope/MemoryOwner left for the adapter), and hits come
// back with Timestamp whens.
func TestRecallMapsRequestToSearchQuery(t *testing.T) {
	c := assert.NewCollecting(t)
	s := &Server{}
	f := &fakeRecall{hits: []recall.Hit{{
		ID: "s:abc", Source: recall.SourceSummary, Snippet: "snip",
		When:             time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC),
		ConversationID:   "conv",
		ConversationName: "name",
		Repo:             "rafiki",
		Kind:             "fundi",
		OrdinalFrom:      3,
		OrdinalTo:        9,
		Title:            "t",
		Score:            0.42,
	}}}
	s.SetRecallManager(f)

	since := time.Unix(1700000000, 0).UTC()
	until := time.Unix(1700001000, 0).UTC()
	resp, err := s.Recall(context.Background(), connect.NewRequest(&rafikiv1.RecallRequest{
		Query:   "needle",
		Sources: []string{"memory", "window"},
		Under:   "projects",
		Repo:    "rafiki",
		Since:   timestamppb.New(since),
		Until:   timestamppb.New(until),
	}))
	c.Require().NoError(err, "recall")

	q := f.gotQuery
	c.False(q.Text != "needle" || q.Under != "projects" || q.Repo != "rafiki", "search query text/under/repo = %q/%q/%q", q.Text, q.Under, q.Repo)
	c.False(len(q.Sources) != 2 || q.Sources[0] != recall.SourceMemory || q.Sources[1] != recall.SourceWindow, "sources = %v, want [memory window]", q.Sources)
	c.False(q.Scope != (recall.Scope{}) || q.MemoryOwner != "", "scope/owner resolved by handler: %+v/%q, want zero (adapter's job)", q.Scope, q.MemoryOwner)
	c.False(q.Since == nil || !q.Since.Equal(since), "since = %v, want %v", q.Since, since)
	c.False(q.Until == nil || !q.Until.Equal(until), "until = %v, want %v", q.Until, until)

	c.Require().Len(resp.Msg.Hits, 1, "got %d hits, want 1", len(resp.Msg.Hits))
	h := resp.Msg.Hits[0]
	if h.GetId() != "s:abc" || h.GetSource() != "summary" || h.GetSnippet() != "snip" {
		t.Errorf("hit id/source/snippet = %q/%q/%q", h.GetId(), h.GetSource(), h.GetSnippet())
	}
	c.Eq(time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC), h.GetWhen().AsTime(), "when")
	c.False(h.GetConversationId() != "conv" || h.GetConversationName() != "name" ||
		h.GetRepo() != "rafiki" || h.GetKind() != "fundi" ||
		h.GetOrdinalFrom() != 3 || h.GetOrdinalTo() != 9 ||
		h.GetTitle() != "t" || h.GetScore() != 0.42, "hit fields drifted: %+v", h)
}

// TestRecallBoundsUnsetOrEpochAreUnbounded pins the old unix field's zero
// semantics surviving the type change: an absent since/until, and an explicit
// epoch, both mean unbounded.
func TestRecallBoundsUnsetOrEpochAreUnbounded(t *testing.T) {
	for _, tc := range []struct {
		name string
		req  *rafikiv1.RecallRequest
	}{
		{"unset", &rafikiv1.RecallRequest{Query: "q"}},
		{"epoch", &rafikiv1.RecallRequest{Query: "q", Since: &timestamppb.Timestamp{}, Until: &timestamppb.Timestamp{}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewCollecting(t)
			f := &fakeRecall{}
			s := &Server{}
			s.SetRecallManager(f)
			if _, err := s.Recall(context.Background(), connect.NewRequest(tc.req)); err != nil {
				t.Fatalf("Recall: %v", err)
			}
			c.False(f.gotQuery.Since != nil || f.gotQuery.Until != nil,
				"since/until = %v/%v, want both nil (unbounded)", f.gotQuery.Since, f.gotQuery.Until)
		})
	}
}

// TestRecallOutOfRangeBoundsRefused pins CheckValid: an out-of-range Timestamp
// is the caller's fault, refused InvalidArgument before the manager runs.
func TestRecallOutOfRangeBoundsRefused(t *testing.T) {
	out := &timestamppb.Timestamp{Seconds: 253402300800} // year 10000, past the valid range
	for _, tc := range []struct {
		name string
		req  *rafikiv1.RecallRequest
	}{
		{"since", &rafikiv1.RecallRequest{Query: "q", Since: out}},
		{"until", &rafikiv1.RecallRequest{Query: "q", Until: out}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewCollecting(t)
			f := &fakeRecall{}
			s := &Server{}
			s.SetRecallManager(f)
			_, err := s.Recall(context.Background(), connect.NewRequest(tc.req))
			c.Eq(connect.CodeInvalidArgument, connect.CodeOf(err), "%s: code", tc.name)
			c.Eq(0, f.recalls, "%s: manager reached", tc.name)
		})
	}
}

// TestRecallBackfillSinceUnsetIsFromTheBeginning pins this message's OWN zero
// meaning: unlike Recall's unbounded, an unset backfill since is the epoch
// ("from the beginning"), exactly what the old since_unix 0 spelled.
func TestRecallBackfillSinceUnsetIsFromTheBeginning(t *testing.T) {
	c := assert.NewCollecting(t)
	f := &fakeRecall{}
	s := &Server{}
	s.SetRecallManager(f)
	if _, err := s.RecallBackfill(context.Background(), connect.NewRequest(&rafikiv1.RecallBackfillRequest{MaxCostUsd: 1})); err != nil {
		t.Fatalf("RecallBackfill: %v", err)
	}
	c.Eq(time.Unix(0, 0).UTC(), f.gotBackfillSince, "backfill since")
}

// TestRecallBackfillOutOfRangeSinceRefused pins CheckValid on the backfill's
// received Timestamp.
func TestRecallBackfillOutOfRangeSinceRefused(t *testing.T) {
	c := assert.NewCollecting(t)
	f := &fakeRecall{}
	s := &Server{}
	s.SetRecallManager(f)
	_, err := s.RecallBackfill(context.Background(), connect.NewRequest(&rafikiv1.RecallBackfillRequest{
		Since: &timestamppb.Timestamp{Seconds: 253402300800}, MaxCostUsd: 1,
	}))
	c.Eq(connect.CodeInvalidArgument, connect.CodeOf(err), "code")
}

// TestRecallUnknownSourceRejected pins the source filter validation: an
// unrecognized name is a bad request, not a silent no-match.
func TestRecallUnknownSourceRejected(t *testing.T) {
	c := assert.NewCollecting(t)
	s := &Server{}
	f := &fakeRecall{}
	s.SetRecallManager(f)
	_, err := s.Recall(context.Background(), connect.NewRequest(&rafikiv1.RecallRequest{
		Query:   "q",
		Sources: []string{"memory", "bogus"},
	}))
	c.Require().Eq(connect.CodeInvalidArgument, connect.CodeOf(err), "unknown source: got code")
	c.Eq(0, f.recalls, "manager reached despite the rejection")
}

// TestRecallPutMemoryMetaJson pins meta_json handling: absent means "{}",
// invalid JSON is a bad request that never reaches the manager, valid JSON is
// passed through byte-for-byte.
func TestRecallPutMemoryMetaJson(t *testing.T) {
	c := assert.NewCollecting(t)
	s := &Server{}
	f := &fakeRecall{mem: recall.Memory{Path: "a.b", Meta: json.RawMessage(`{"k":1}`)}}
	s.SetRecallManager(f)

	if _, err := s.PutMemory(context.Background(),
		connect.NewRequest(&rafikiv1.PutMemoryRequest{Path: "a.b", Body: "x"})); err != nil {
		t.Fatalf("put without meta_json: %v", err)
	}
	c.Eq("{}", string(f.gotPut.Meta), "absent meta_json arrived as")

	if _, err := s.PutMemory(context.Background(),
		connect.NewRequest(&rafikiv1.PutMemoryRequest{Path: "a.b", MetaJson: "{oops"})); err == nil {
		t.Fatalf("put with invalid meta_json: accepted")
	} else if connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Errorf("invalid meta_json: got code %v, want InvalidArgument", connect.CodeOf(err))
	}
	c.Eq(1, f.puts, "manager reached")

	resp, err := s.PutMemory(context.Background(),
		connect.NewRequest(&rafikiv1.PutMemoryRequest{Path: "a.b", MetaJson: `{"k":1}`}))
	c.Require().NoError(err, "put with meta_json")
	c.Eq(`{"k":1}`, string(f.gotPut.Meta), "meta_json drifted")
	c.Eq(`{"k":1}`, resp.Msg.GetMemory().GetMetaJson(), "response meta_json =")
}

// TestRecallStatusMapsFields pins the status conversion, including the two
// shapes of backfill_since: RFC3339 UTC when backfill is on, empty when off.
func TestRecallStatusMapsFields(t *testing.T) {
	c := assert.NewCollecting(t)
	since := time.Unix(1700000000, 0).UTC()
	s := &Server{}
	s.SetRecallManager(&fakeRecall{status: RecallStatus{
		Status: recall.Status{
			Conversations:     3,
			Windows:           7,
			WindowsUnembedded: 2,
			Summaries:         5,
			SummariesPending:  1,
			Memories:          9,
			SummaryCostUSD:    0.25,
			BackfillSince:     &since,
			BackfillBudgetUSD: 2,
			BackfillSpentUSD:  0.5,
			EmbeddingModel:    "emb",
		},
		SummaryModel: "sum",
	}})
	resp, err := s.RecallStatus(context.Background(), connect.NewRequest(&rafikiv1.RecallStatusRequest{}))
	c.Require().NoError(err, "status")
	m := resp.Msg
	c.False(m.GetConversations() != 3 || m.GetWindows() != 7 || m.GetWindowsUnembedded() != 2 ||
		m.GetSummaries() != 5 || m.GetSummariesPending() != 1 || m.GetMemories() != 9, "counts drifted: %+v", m)
	c.False(m.GetSummaryCostUsd() != 0.25 || m.GetBackfillBudgetUsd() != 2 || m.GetBackfillSpentUsd() != 0.5, "costs drifted: %+v", m)
	c.Eq(since, m.GetBackfillSince().AsTime(), "backfill_since")
	if m.GetEmbeddingModel() != "emb" || m.GetSummaryModel() != "sum" {
		t.Errorf("models drifted: %q/%q", m.GetEmbeddingModel(), m.GetSummaryModel())
	}

	s = &Server{}
	s.SetRecallManager(&fakeRecall{})
	resp, err = s.RecallStatus(context.Background(), connect.NewRequest(&rafikiv1.RecallStatusRequest{}))
	c.Require().NoError(err, "status without backfill")
	c.Nil(resp.Msg.GetBackfillSince(), "backfill_since with no backfill")
}

func TestRecallErrorMapsMemoryErrors(t *testing.T) {
	for _, tc := range []struct {
		err  error
		code connect.Code
	}{
		{recall.ErrVersionMismatch, connect.CodeFailedPrecondition},
		{recall.ErrExists, connect.CodeAlreadyExists},
		{recall.ErrBodyTooLarge, connect.CodeInvalidArgument},
		{recall.ErrEditNoMatch, connect.CodeInvalidArgument},
		{recall.ErrEditAmbiguous, connect.CodeInvalidArgument},
		{recall.ErrEditNoop, connect.CodeInvalidArgument},
		{recall.ErrEditEmptyMatch, connect.CodeInvalidArgument},
	} {
		t.Run(tc.err.Error(), func(t *testing.T) {
			assert.NewAborting(t).Eq(tc.code, connect.CodeOf(recallError(fmt.Errorf("wrapped: %w", tc.err))))
		})
	}
}

func TestPutMemoryExpectVersionPresence(t *testing.T) {
	ck := assert.NewAborting(t)
	s := &Server{}
	f := &fakeRecall{}
	s.SetRecallManager(f)
	ctx := context.Background()
	_, err := s.PutMemory(ctx, connect.NewRequest(&rafikiv1.PutMemoryRequest{Path: "a.b"}))
	ck.NoError(err)
	ck.Eq((*int64)(nil), f.gotExpectVersion)
	zero := int64(0)
	_, err = s.PutMemory(ctx, connect.NewRequest(&rafikiv1.PutMemoryRequest{Path: "a.b", ExpectVersion: &zero}))
	ck.NoError(err)
	ck.NotNil(f.gotExpectVersion)
	ck.Eq(int64(0), *f.gotExpectVersion)
}

func TestMemoryRecallFilters(t *testing.T) {
	ck := assert.NewAborting(t)
	s := &Server{}
	f := &fakeRecall{}
	s.SetRecallManager(f)
	epoch := time.Unix(0, 0).UTC()
	f.hits = []recall.Hit{{When: epoch, UpdatedAt: epoch, VerifiedAt: &epoch, ValidUntil: &epoch}}
	req := &rafikiv1.RecallRequest{Query: "test", Under: "child.legacy", MetaJson: `{"tag":"x"}`, VerifiedSince: timestamppb.New(epoch), ExcludeExpired: true}
	resp, err := s.Recall(context.Background(), connect.NewRequest(req))
	ck.NoError(err)
	ck.Eq(req.GetUnder(), f.gotQuery.Under)
	ck.Eq(req.GetMetaJson(), string(f.gotQuery.Meta))
	ck.Eq(epoch, *f.gotQuery.VerifiedSince)
	ck.Eq(true, f.gotQuery.ExcludeExpired)
	ck.Eq(epoch, resp.Msg.GetHits()[0].GetUpdatedAt().AsTime())
	ck.Eq(epoch, resp.Msg.GetHits()[0].GetVerifiedAt().AsTime())
	ck.Eq(epoch, resp.Msg.GetHits()[0].GetValidUntil().AsTime())
}

// memoryPathsFailure returns the error produced by a path read.
type memoryPathsFailure struct {
	RecallManager
	err error
}

func (f memoryPathsFailure) MemoryPaths(context.Context, string, recall.PathsOpts) (recall.PathsPage, error) {
	return recall.PathsPage{}, f.err
}

func TestMemoryPathsMapsUnpagedLimit(t *testing.T) {
	ck := assert.NewAborting(t)
	s := new(Server)
	s.SetRecallManager(memoryPathsFailure{err: &recall.MemoryPathsLimitError{MaxNodes: recall.TreePageLimit, MaxBytes: 16 << 20}})
	res, err := s.MemoryPaths(t.Context(), connect.NewRequest(&rafikiv1.MemoryPathsRequest{Prefix: "p", Depth: 1}))
	ck.Nil(res)
	ck.Eq(connect.CodeInvalidArgument, connect.CodeOf(err))
	ck.StrContains(err.Error(), "narrow the prefix, lower depth, or use the paged listing")
}

func TestMemoryPathsDeadlineAndCancellationCodes(t *testing.T) {
	for _, tt := range []struct {
		name      string
		paged     bool
		err       error
		callerErr error
		code      connect.Code
		message   string
	}{
		{"page timeout", true, recall.ErrPathsPageTimeout, nil, connect.CodeDeadlineExceeded, "memory path page timed out"},
		{"paged caller deadline", true, context.DeadlineExceeded, context.DeadlineExceeded, connect.CodeDeadlineExceeded, "memory path page timed out"},
		{"legacy caller deadline", false, context.DeadlineExceeded, context.DeadlineExceeded, connect.CodeDeadlineExceeded, "context deadline exceeded"},
		{"paged cancellation", true, context.Canceled, nil, connect.CodeCanceled, "context canceled"},
		{"legacy cancellation", false, context.Canceled, context.Canceled, connect.CodeCanceled, "context canceled"},
		{"caller canceled during page timeout", true, recall.ErrPathsPageTimeout, context.Canceled, connect.CodeCanceled, "context canceled"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ck := assert.NewAborting(t)
			s := new(Server)
			s.SetRecallManager(memoryPathsFailure{err: fmt.Errorf("read memory paths: %w", tt.err)})
			ctx := t.Context()
			switch tt.callerErr {
			case context.Canceled:
				canceled, cancel := context.WithCancel(ctx)
				cancel()
				ctx = canceled
			case context.DeadlineExceeded:
				expired, cancel := context.WithDeadline(ctx, time.Now().Add(-time.Second))
				defer cancel()
				ctx = expired
			}
			res, err := s.MemoryPaths(ctx, connect.NewRequest(&rafikiv1.MemoryPathsRequest{Children: tt.paged}))
			ck.Nil(res)
			ck.Eq(tt.code, connect.CodeOf(err))
			ck.Eq(tt.message, ck.ErrorAs[*connect.Error](err).Message())
		})
	}
}

func TestMemoryTreeAcknowledgesFiltersOnEveryPage(t *testing.T) {
	s := &Server{}
	s.SetRecallManager(&fakeRecall{}) // Empty results still require acknowledgment.
	epoch := timestamppb.New(time.Unix(0, 0))
	for _, tc := range []struct {
		name string
		req  *rafikiv1.MemoryTreeRequest
		want bool
	}{
		{"legacy", &rafikiv1.MemoryTreeRequest{Path: "notes"}, false},
		{"unfiltered page", &rafikiv1.MemoryTreeRequest{Limit: 1, PageToken: "next"}, false},
		{"expired", &rafikiv1.MemoryTreeRequest{ExpiredOnly: true}, true},
		{"unverified", &rafikiv1.MemoryTreeRequest{UnverifiedSince: epoch}, true},
		{"unread", &rafikiv1.MemoryTreeRequest{UnreadSince: epoch}, true},
		{"metadata", &rafikiv1.MemoryTreeRequest{MetaJson: `{"tag":"prune"}`}, true},
		{"filtered continuation", &rafikiv1.MemoryTreeRequest{MetaJson: `{"tag":"prune"}`, PageToken: "next"}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ck := assert.NewAborting(t)
			resp, err := s.MemoryTree(t.Context(), connect.NewRequest(tc.req))
			ck.NoError(err)
			ck.Eq(tc.want, resp.Msg.GetFiltersApplied())
			msg := resp.Msg.ProtoReflect()
			ck.Eq(tc.want, msg.Has(msg.Descriptor().Fields().ByName("filters_applied")), "default false is absent on the wire")
		})
	}
}

func TestRecallProtectedErrorsRedactWrappedText(t *testing.T) {
	ck := assert.NewAborting(t)
	for _, tc := range []struct {
		cause error
		code  connect.Code
	}{
		{recall.ErrProtectedMemory, connect.CodePermissionDenied},
		{recall.ErrInvalidInstruction, connect.CodeInvalidArgument},
	} {
		err := recallError(fmt.Errorf("private text and key: %w", tc.cause))
		var reply *connect.Error
		ck.True(errors.As(err, &reply))
		ck.Eq(tc.code, reply.Code())
		ck.Eq(tc.cause.Error(), reply.Message())
		ck.Eq(0, len(reply.Details()), "no new reason or private metadata for these codes")
	}
}

func TestRecallWriteTimeoutWireErrorsAreCanonical(t *testing.T) {
	ck := assert.NewAborting(t)
	for _, tc := range []struct {
		cause error
		code  connect.Code
	}{
		{recall.ErrMemoryWriteTimeout, connect.CodeUnavailable},
		{context.Canceled, connect.CodeCanceled},
		{context.DeadlineExceeded, connect.CodeDeadlineExceeded},
	} {
		err := recallError(fmt.Errorf("private SQL at private.host: %w", tc.cause))
		var wire *connect.Error
		ck.True(errors.As(err, &wire))
		ck.Eq(tc.code, wire.Code())
		ck.Eq(tc.cause.Error(), wire.Message())
		ck.Len(wire.Details(), 0)
	}
}

func TestPutMemoryRefusesNamespaceKey(t *testing.T) {
	ck := assert.NewAborting(t)
	const key = "projects.rafiki.auto-load"
	s := NewServer(nil)
	storeErr := recall.ValidWritePath(key)
	ck.ErrorIs(storeErr, recall.ErrInvalidPath)
	f := &fakeRecall{putErr: storeErr}
	s.SetRecallManager(f)
	_, err := s.PutMemory(t.Context(), connect.NewRequest(&rafikiv1.PutMemoryRequest{Path: key, Body: "text"}))
	ck.Eq(connect.CodeInvalidArgument, connect.CodeOf(err))
	ck.Eq(0, f.puts, "reject a namespace before falling through to an ordinary write")

	_, err = s.PutMemory(t.Context(), connect.NewRequest(&rafikiv1.PutMemoryRequest{Path: key + ".entry", Body: "text"}))
	ck.Eq(1, f.puts, "valid keys reach the store")
	ck.Eq(key+".entry", f.gotPut.Path)
	ck.Nil(f.gotPut.Meta, "an instruction does not receive default metadata")
	ck.Eq(connect.CodeInvalidArgument, connect.CodeOf(err), "store validation errors map to InvalidArgument too")
}

type memoryPathsManager struct {
	RecallManager
	paths []recall.PathCount
}

func (m memoryPathsManager) MemoryPaths(context.Context, string, recall.PathsOpts) (recall.PathsPage, error) {
	return recall.PathsPage{Paths: m.paths}, nil
}

func TestMemoryPathsHandlerMapsMemoryFlag(t *testing.T) {
	ck := assert.NewAborting(t)
	s := NewServer(nil)
	s.SetRecallManager(memoryPathsManager{paths: []recall.PathCount{
		{Path: "p.a", Memory: true, Memories: 2},
		{Path: "p.c", Memories: 1, Tasks: 3},
	}})
	resp, err := s.MemoryPaths(t.Context(), connect.NewRequest(&rafikiv1.MemoryPathsRequest{Prefix: "p"}))
	ck.NoError(err)
	ck.Len(resp.Msg.Paths, 2)
	ck.Eq("p.a", resp.Msg.Paths[0].GetPath())
	ck.True(resp.Msg.Paths[0].GetMemory())
	ck.Eq(int32(2), resp.Msg.Paths[0].GetMemories())
	ck.Eq("p.c", resp.Msg.Paths[1].GetPath())
	ck.False(resp.Msg.Paths[1].GetMemory())
	ck.Eq(int32(3), resp.Msg.Paths[1].GetTasks())
}

type existingMemoryManager struct {
	RecallManager
	path string
}

func (m *existingMemoryManager) access(path string) (recall.Memory, error) {
	m.path = path
	if path == "child.old.fact" {
		return recall.Memory{Path: path, Version: 2}, nil
	}
	return recall.Memory{}, recall.ValidWritePath(path)
}

func (m *existingMemoryManager) DeleteMemory(_ context.Context, path string) error {
	_, err := m.access(path)
	return err
}

func (m *existingMemoryManager) EditMemory(_ context.Context, path, _, _ string) (recall.Memory, error) {
	return m.access(path)
}

func (m *existingMemoryManager) AppendMemory(_ context.Context, path, _ string) (recall.Memory, error) {
	return m.access(path)
}

func (m *existingMemoryManager) VerifyMemory(_ context.Context, path string) (recall.Memory, error) {
	return m.access(path)
}

func TestMemoryHandlersDelegateExistingKeyValidation(t *testing.T) {
	s := NewServer(nil)
	fake := &existingMemoryManager{}
	s.SetRecallManager(fake)
	ctx := t.Context()
	for _, tc := range []struct {
		name string
		run  func(path string) error
	}{
		{"delete", func(path string) error {
			_, err := s.DeleteMemory(ctx, connect.NewRequest(&rafikiv1.DeleteMemoryRequest{Path: path}))
			return err
		}},
		{"edit", func(path string) error {
			_, err := s.EditMemory(ctx, connect.NewRequest(&rafikiv1.EditMemoryRequest{Path: path, OldString: "before", NewString: "after"}))
			return err
		}},
		{"append", func(path string) error {
			_, err := s.AppendMemory(ctx, connect.NewRequest(&rafikiv1.AppendMemoryRequest{Path: path, Text: "more"}))
			return err
		}},
		{"verify", func(path string) error {
			_, err := s.VerifyMemory(ctx, connect.NewRequest(&rafikiv1.VerifyMemoryRequest{Path: path}))
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ck := assert.NewAborting(t)
			ck.NoError(tc.run("child.old.fact"))
			ck.Eq("child.old.fact", fake.path)

			err := tc.run("user.auto-load")
			ck.Eq(connect.CodeInvalidArgument, connect.CodeOf(err))
			ck.ErrorContains(err, "namespace")
			ck.Eq("user.auto-load", fake.path, "the backend validates namespace keys")
		})
	}
}

func TestDeleteMemoryRequiresReviewAwareManagerForProtectedKeys(t *testing.T) {
	ck := assert.NewAborting(t)
	s := NewServer(nil)
	fake := &existingMemoryManager{}
	s.SetRecallManager(fake)
	for _, path := range []string{"user.auto-load.entry", "projects.demo.identity"} {
		_, err := s.DeleteMemory(t.Context(), connect.NewRequest(&rafikiv1.DeleteMemoryRequest{Path: path}))
		ck.Eq(connect.CodeUnavailable, connect.CodeOf(err))
		ck.ErrorIs(err, ErrMemoryGuardUnavailable)
		ck.Eq("", fake.path)
	}
}
