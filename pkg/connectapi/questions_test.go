// SPDX-License-Identifier: Apache-2.0

package connectapi

import (
	"context"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/multigres/testkit/assert"
	"google.golang.org/protobuf/types/known/timestamppb"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/questions"
)

// fakeQuestions is a QuestionManager that records what it was asked and answers
// from the two hooks a test sets.
type fakeQuestions struct {
	mu      sync.Mutex
	calls   []string
	filters []questions.ListFilter
	list    func(questions.ListFilter) ([]QuestionRow, string, error)
	watch   func(ledger string) (QuestionSubscription, error)
	row     QuestionRow
}

func (f *fakeQuestions) note(name string) {
	f.mu.Lock()
	f.calls = append(f.calls, name)
	f.mu.Unlock()
}

func (f *fakeQuestions) callsSeen() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.calls...)
}

func (f *fakeQuestions) ListQuestions(_ context.Context, in questions.ListFilter) ([]QuestionRow, string, error) {
	f.note("ListQuestions")
	f.mu.Lock()
	f.filters = append(f.filters, in)
	f.mu.Unlock()
	if f.list != nil {
		return f.list(in)
	}
	return nil, "", nil
}

func (f *fakeQuestions) GetQuestion(context.Context, string) (QuestionRow, error) {
	f.note("GetQuestion")
	return f.row, nil
}

func (f *fakeQuestions) CreateQuestion(context.Context, questions.CreateInput) (QuestionRow, error) {
	f.note("CreateQuestion")
	return f.row, nil
}

func (f *fakeQuestions) UpdateQuestion(context.Context, string, int64, questions.UpdateInput) (QuestionRow, error) {
	f.note("UpdateQuestion")
	return f.row, nil
}

func (f *fakeQuestions) WithdrawQuestion(context.Context, string, int64) (QuestionRow, error) {
	f.note("WithdrawQuestion")
	return f.row, nil
}

func (f *fakeQuestions) ReplyQuestion(context.Context, string, int64, string) (QuestionRow, error) {
	f.note("ReplyQuestion")
	return f.row, nil
}

func (f *fakeQuestions) AnswerQuestion(context.Context, string, int64, string, string) (QuestionRow, error) {
	f.note("AnswerQuestion")
	return f.row, nil
}

func (f *fakeQuestions) AnswerGroup(context.Context, string, []questions.GroupItem) ([]QuestionRow, error) {
	f.note("AnswerGroup")
	return []QuestionRow{f.row}, nil
}

func (f *fakeQuestions) WatchQuestions(_ context.Context, ledger string) (QuestionSubscription, error) {
	f.note("WatchQuestions")
	if f.watch != nil {
		return f.watch(ledger)
	}
	return QuestionSubscription{
		Changes: make(chan QuestionChange),
		Dropped: make(chan struct{}),
		Cancel:  func() {},
	}, nil
}

func openQuestion(id string, seq int64) QuestionRow {
	return QuestionRow{Question: questions.Question{
		ID: id, Owner: "u1", Ledger: "p", State: questions.StateOpen,
		Rev: 1, Seq: seq, Turn: questions.TurnOperator,
		Title: "which way", CreatedAt: time.Unix(100, 0), UpdatedAt: time.Unix(100, 0),
	}}
}

// TestSetQuestionManagerNilIsRefused pins the nil rule every manager setter
// follows: storing &m for a nil interface would defeat the Unavailable path and
// nil-panic the first handler call.
func TestSetQuestionManagerNilIsRefused(t *testing.T) {
	ck := assert.NewAborting(t)
	s := NewServer(nil)
	s.SetQuestionManager(nil)
	_, err := s.GetQuestion(t.Context(), connect.NewRequest(&rafikiv1.GetQuestionRequest{Id: "q_1"}))
	ck.Eq(connect.CodeUnavailable, connect.CodeOf(err), "a nil manager must leave the verb unwired")

	s.SetQuestionManager(&fakeQuestions{row: openQuestion("q_1", 1)})
	resp, err := s.GetQuestion(t.Context(), connect.NewRequest(&rafikiv1.GetQuestionRequest{Id: "q_1"}))
	ck.NoError(err, "GetQuestion after wiring")
	ck.Eq("q_1", resp.Msg.GetQuestion().GetId())
}

// TestQuestionVerbsUnwiredAreUnavailable pins that an unwired backend fails
// closed on every verb rather than answering a zero value.
func TestQuestionVerbsUnwiredAreUnavailable(t *testing.T) {
	ck := assert.NewAborting(t)
	s := NewServer(nil)
	ctx := t.Context()
	_, err := s.ListQuestions(ctx, connect.NewRequest(&rafikiv1.ListQuestionsRequest{}))
	ck.Eq(connect.CodeUnavailable, connect.CodeOf(err), "ListQuestions")
	_, err = s.CreateQuestion(ctx, connect.NewRequest(&rafikiv1.CreateQuestionRequest{}))
	ck.Eq(connect.CodeUnavailable, connect.CodeOf(err), "CreateQuestion")
	_, err = s.UpdateQuestion(ctx, connect.NewRequest(&rafikiv1.UpdateQuestionRequest{}))
	ck.Eq(connect.CodeUnavailable, connect.CodeOf(err), "UpdateQuestion")
	_, err = s.WithdrawQuestion(ctx, connect.NewRequest(&rafikiv1.WithdrawQuestionRequest{}))
	ck.Eq(connect.CodeUnavailable, connect.CodeOf(err), "WithdrawQuestion")
	_, err = s.ReplyQuestion(ctx, connect.NewRequest(&rafikiv1.ReplyQuestionRequest{}))
	ck.Eq(connect.CodeUnavailable, connect.CodeOf(err), "ReplyQuestion")
	_, err = s.AnswerQuestion(ctx, connect.NewRequest(&rafikiv1.AnswerQuestionRequest{}))
	ck.Eq(connect.CodeUnavailable, connect.CodeOf(err), "AnswerQuestion")
	_, err = s.AnswerGroup(ctx, connect.NewRequest(&rafikiv1.AnswerGroupRequest{}))
	ck.Eq(connect.CodeUnavailable, connect.CodeOf(err), "AnswerGroup")

	stream, err := watchClient(t, s).WatchQuestions(ctx, connect.NewRequest(&rafikiv1.WatchQuestionsRequest{}))
	if err == nil {
		stream.Receive()
		err = stream.Err()
		_ = stream.Close()
	}
	ck.Eq(connect.CodeUnavailable, connect.CodeOf(err), "WatchQuestions")
}

// TestListQuestionsForwardsEveryFilter pins the request mapping: a filter the
// handler drops reads as "no filter", which would show an operator every
// question instead of the ones asked.
func TestListQuestionsForwardsEveryFilter(t *testing.T) {
	ck := assert.NewAborting(t)
	s := NewServer(nil)
	fake := &fakeQuestions{}
	s.SetQuestionManager(fake)
	since := time.Unix(1700000000, 0)
	_, err := s.ListQuestions(t.Context(), connect.NewRequest(&rafikiv1.ListQuestionsRequest{
		State:     "open",
		Turn:      "operator",
		Ledger:    "proj",
		GroupId:   "g_1",
		AskedBy:   "c_1",
		Since:     timestamppb.New(since),
		PageToken: "tok",
		Limit:     7,
	}))
	ck.NoError(err, "ListQuestions")
	ck.True(len(fake.filters) == 1, "want one List call, got %d", len(fake.filters))
	got := fake.filters[0]
	ck.Eq(questions.StateOpen, got.State)
	ck.Eq(questions.TurnOperator, got.Turn)
	ck.Eq("proj", got.Ledger)
	ck.Eq("g_1", got.GroupID)
	ck.Eq("c_1", got.AskedBy)
	ck.True(since.Equal(got.Since), "since = %v", got.Since)
	ck.Eq("tok", got.PageToken)
	ck.Eq(7, got.Limit)
}

// TestWatchQuestionsSubscribesBeforeTheSnapshot pins the ordering the design
// requires: a change committed between the subscribe and the snapshot read is
// buffered, forwarded AFTER the snapshot, and reaches the client exactly once
// with its higher seq.
func TestWatchQuestionsSubscribesBeforeTheSnapshot(t *testing.T) {
	ck := assert.NewAborting(t)
	s := NewServer(nil)
	fake := &fakeQuestions{}
	snapshot := openQuestion("q_1", 3)
	newer := openQuestion("q_1", 5)
	newer.Title = "which way, revised"
	changes := make(chan QuestionChange, 4)
	changes <- QuestionChange{Seq: 5, Question: &newer}
	fake.watch = func(ledger string) (QuestionSubscription, error) {
		ck.Eq("proj", ledger, "the ledger filter must reach the watcher")
		return QuestionSubscription{Changes: changes, Dropped: make(chan struct{}), Cancel: func() {}}, nil
	}
	fake.list = func(questions.ListFilter) ([]QuestionRow, string, error) {
		return []QuestionRow{snapshot}, "", nil
	}
	s.SetQuestionManager(fake)

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	stream, err := watchClient(t, s).WatchQuestions(ctx, connect.NewRequest(&rafikiv1.WatchQuestionsRequest{Ledger: "proj"}))
	ck.NoError(err, "WatchQuestions")
	defer func() { _ = stream.Close() }()

	var got []*rafikiv1.QuestionChange
	for len(got) < 3 && stream.Receive() {
		got = append(got, stream.Msg())
	}
	ck.True(len(got) == 3, "want 3 messages (upsert, snapshot_end, upsert), got %d: %v", len(got), stream.Err())

	ck.Eq("q_1", got[0].GetUpsert().GetId(), "the snapshot question comes first")
	ck.Eq(int64(3), got[0].GetSeq())
	ck.True(got[1].GetSnapshotEnd(), "the second message is the snapshot-end marker")
	ck.Eq("q_1", got[2].GetUpsert().GetId(), "the buffered change follows the marker")
	ck.Eq(int64(5), got[2].GetSeq(), "the buffered change carries the higher seq")
	ck.Eq("which way, revised", got[2].GetUpsert().GetTitle())

	calls := fake.callsSeen()
	ck.True(len(calls) >= 2, "want a subscribe and a list, got %v", calls)
	ck.Eq("WatchQuestions", calls[0], "the subscription must be taken before the snapshot is read")
	ck.Eq("ListQuestions", calls[1])

	// The snapshot is read with the open filter, so a final question is not in
	// the client's initial view.
	ck.Eq(questions.StateOpen, fake.filters[0].State)
}

// TestWatchQuestionsEmptySnapshotStillSendsTheMarker pins that an owner with no
// open question gets the marker: without it a client cannot tell "nothing yet"
// from "the snapshot is still coming".
func TestWatchQuestionsEmptySnapshotStillSendsTheMarker(t *testing.T) {
	ck := assert.NewAborting(t)
	s := NewServer(nil)
	s.SetQuestionManager(&fakeQuestions{list: func(questions.ListFilter) ([]QuestionRow, string, error) {
		return nil, "", nil
	}})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	stream, err := watchClient(t, s).WatchQuestions(ctx, connect.NewRequest(&rafikiv1.WatchQuestionsRequest{}))
	ck.NoError(err, "WatchQuestions")
	defer func() { _ = stream.Close() }()
	ck.True(stream.Receive(), "want the snapshot-end marker, got %v", stream.Err())
	ck.True(stream.Msg().GetSnapshotEnd(), "the only message on an empty snapshot is the marker")
}

// TestWatchQuestionsOverflowEndsTheStream pins the slow-client rule: the
// producer drops the subscriber and the stream ends ResourceExhausted, which is
// what tells the client to reconnect and resnapshot.
func TestWatchQuestionsOverflowEndsTheStream(t *testing.T) {
	ck := assert.NewAborting(t)
	s := NewServer(nil)
	dropped := make(chan struct{})
	close(dropped)
	s.SetQuestionManager(&fakeQuestions{watch: func(string) (QuestionSubscription, error) {
		return QuestionSubscription{Changes: make(chan QuestionChange), Dropped: dropped, Cancel: func() {}}, nil
	}})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	stream, err := watchClient(t, s).WatchQuestions(ctx, connect.NewRequest(&rafikiv1.WatchQuestionsRequest{}))
	ck.NoError(err, "WatchQuestions")
	defer func() { _ = stream.Close() }()
	// The marker is sent before the forward loop, so the drop surfaces on the
	// message after it.
	for stream.Receive() {
	}
	ck.Eq(connect.CodeResourceExhausted, connect.CodeOf(stream.Err()), "a dropped watcher ends the stream")
}

// TestQuestionChangeProtoCarriesOneArm pins the wire shape of a change: exactly
// one of upsert, removed_id and snapshot_end, with the seq that orders it.
func TestQuestionChangeProtoCarriesOneArm(t *testing.T) {
	ck := assert.NewAborting(t)
	row := openQuestion("q_1", 4)
	up := questionChangeProto(QuestionChange{Seq: 4, Question: &row})
	ck.Eq("q_1", up.GetUpsert().GetId())
	ck.Eq(int64(4), up.GetSeq())

	removed := questionChangeProto(QuestionChange{Seq: 9, RemovedID: "q_2"})
	ck.Eq("q_2", removed.GetRemovedId())
	ck.Eq(int64(9), removed.GetSeq())
	ck.True(removed.GetUpsert() == nil, "a removal carries no upsert")

	end := questionChangeProto(QuestionChange{SnapshotEnd: true})
	ck.True(end.GetSnapshotEnd())
	ck.True(end.GetUpsert() == nil && end.GetRemovedId() == "")
}

// TestWatchQuestionsSendsHeartbeatsWhileQuiet pins the liveness signal: once
// the snapshot has ended and nothing changes, the stream still sends a
// heartbeat, so a client's idle window measures the daemon rather than quiet.
// Without the ticker arm the read below blocks until the test's own timeout.
func TestWatchQuestionsSendsHeartbeatsWhileQuiet(t *testing.T) {
	ck := assert.NewAborting(t)
	prev := questionHeartbeatInterval
	questionHeartbeatInterval = 20 * time.Millisecond
	t.Cleanup(func() { questionHeartbeatInterval = prev })

	s := NewServer(nil)
	s.SetQuestionManager(&fakeQuestions{list: func(questions.ListFilter) ([]QuestionRow, string, error) {
		return nil, "", nil
	}})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	stream, err := watchClient(t, s).WatchQuestions(ctx, connect.NewRequest(&rafikiv1.WatchQuestionsRequest{}))
	ck.NoError(err, "WatchQuestions")
	defer func() { _ = stream.Close() }()

	ck.True(stream.Receive(), "want the snapshot-end marker, got %v", stream.Err())
	ck.True(stream.Msg().GetSnapshotEnd(), "the first message on an empty snapshot is the marker")

	type received struct {
		msg *rafikiv1.QuestionChange
		ok  bool
	}
	got := make(chan received, 1)
	go func() {
		ok := stream.Receive()
		got <- received{msg: stream.Msg(), ok: ok}
	}()
	select {
	case r := <-got:
		ck.True(r.ok, "want a heartbeat, got %v", stream.Err())
		ck.True(r.msg.GetHeartbeat(), "a quiet stream sends a heartbeat")
		ck.Eq(int64(0), r.msg.GetSeq(), "a heartbeat carries seq 0")
	case <-time.After(2 * time.Second):
		ck.True(false, "no heartbeat within 2s: a quiet stream must not go silent")
	}
}
