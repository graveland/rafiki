// SPDX-License-Identifier: Apache-2.0

package connectapi

import (
	"context"
	"errors"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/types/known/timestamppb"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/questions"
)

// questionHeartbeatInterval is how often a live WatchQuestions stream sends a
// heartbeat. It is a var so a test can shorten it.
var questionHeartbeatInterval = 15 * time.Second

// QuestionRow is one question as a face sees it: the stored record, plus the
// one fact the store does not carry, whether the asking child can still be
// reached. The record is EMBEDDED rather than mirrored: every field of
// questions.Question is the wire's business, and a parallel struct would drift.
type QuestionRow struct {
	questions.Question
	// AskerClosed reports that the asking child's row is DURABLY closed
	// (conversations.child.closed_at set). A row that does not exist, or exists
	// and is not closed, is NOT closed: an asker owned by another daemon and
	// absent from this daemon's live store is still reachable. The operator can
	// still answer (the record keeps the decision) or withdraw, but not reply.
	AskerClosed bool
}

// QuestionChange is one change on the question watch stream. Exactly one arm is
// set:
//
//   - Question, a question as it now stands (with the one fact the store does
//     not carry, whether the asker can still be reached);
//   - RemovedID, a question that reached a final state and leaves the open view;
//   - SnapshotEnd, the end of the initial snapshot (sent even when empty).
//
// Seq is the question's event sequence and is zero only on SnapshotEnd. A client
// applies a change only when its Seq is higher than the one it holds, which is
// what makes a change committed between the subscribe and the snapshot safe.
type QuestionChange struct {
	Question    *QuestionRow
	RemovedID   string
	SnapshotEnd bool
	Seq         int64
}

// QuestionSubscription receives matching changes until Cancel or backpressure.
// Dropped closes when the producer evicts this subscriber for falling behind.
type QuestionSubscription struct {
	Changes <-chan QuestionChange
	Dropped <-chan struct{}
	Cancel  func()
}

// QuestionManager is the narrow slice of the daemon needed to serve the question
// RPCs.
//
// The caller is resolved by the IMPLEMENTATION from the request context, never
// from a request field: which owner the call reads and writes, and whether the
// caller may act at all, is a property of the credential. That is also why the
// implementation, not this package, chooses the Connect code for a refusal: it
// is the only place that can see the identity and the store's sentinels.
type QuestionManager interface {
	ListQuestions(ctx context.Context, f questions.ListFilter) ([]QuestionRow, string, error)
	GetQuestion(ctx context.Context, id string) (QuestionRow, error)
	CreateQuestion(ctx context.Context, in questions.CreateInput) (QuestionRow, error)
	UpdateQuestion(ctx context.Context, id string, expectRev int64, in questions.UpdateInput) (QuestionRow, error)
	WithdrawQuestion(ctx context.Context, id string, expectRev int64) (QuestionRow, error)
	ReplyQuestion(ctx context.Context, id string, rev int64, text string) (QuestionRow, error)
	AnswerQuestion(ctx context.Context, id string, rev int64, key, text string) (QuestionRow, error)
	AnswerGroup(ctx context.Context, groupID string, items []questions.GroupItem) ([]QuestionRow, error)
	WatchQuestions(ctx context.Context, ledger string) (QuestionSubscription, error)
}

// SetQuestionManager attaches the question backend. Post-construction setter for
// the same reason as SetSkillManager: the Controller is built after this Server.
// A nil manager is refused rather than stored, because storing &m for a nil
// interface would defeat questionManager's Unavailable path and nil-panic the
// first handler call.
func (s *Server) SetQuestionManager(m QuestionManager) {
	if m == nil {
		return
	}
	s.questions.Store(&m)
}

func (s *Server) questionManager() (QuestionManager, error) {
	p := s.questions.Load()
	if p == nil {
		return nil, connect.NewError(connect.CodeUnavailable,
			errors.New("question backend not yet wired"))
	}
	return *p, nil
}

// questionError maps a manager failure onto a Connect code. An already-coded
// *connect.Error passes through untouched: the daemon's question service chooses
// the code for every refusal deliberately (InvalidArgument naming a field,
// FailedPrecondition for a stale revision or a final question, NotFound for a
// foreign id), and re-wrapping it would report every refusal as internal.
func questionError(err error) error {
	var ce *connect.Error
	if errors.As(err, &ce) {
		return err
	}
	return unmappedErr(err, "mapper", "questionError")
}

func toProtoQuestion(r QuestionRow) *rafikiv1.Question {
	q := r.Question
	out := &rafikiv1.Question{
		Id:           q.ID,
		Owner:        q.Owner,
		Ledger:       q.Ledger,
		GroupId:      q.GroupID,
		AskedBy:      q.AskedBy,
		AskedByName:  q.AskedByName,
		Title:        q.Title,
		Body:         q.Body,
		Recommended:  q.Recommended,
		Reason:       q.Reason,
		Rev:          q.Rev,
		Seq:          q.Seq,
		DeliveredSeq: q.DeliveredSeq,
		State:        string(q.State),
		AnswerKey:    q.AnswerKey,
		AnswerText:   q.AnswerText,
		AnsweredRev:  q.AnsweredRev,
		AnsweredBy:   q.AnsweredBy,
		CreatedAt:    timestamppb.New(q.CreatedAt),
		UpdatedAt:    timestamppb.New(q.UpdatedAt),
		Turn:         string(q.Turn),
		AskerClosed:  r.AskerClosed,
	}
	if q.AnsweredAt != nil {
		out.AnsweredAt = timestamppb.New(*q.AnsweredAt)
	}
	for _, o := range q.Options {
		out.Options = append(out.Options, &rafikiv1.QuestionOption{
			Key: o.Key, Label: o.Label, Detail: o.Detail,
		})
	}
	for _, e := range q.Events {
		out.Events = append(out.Events, &rafikiv1.QuestionEvent{
			Seq:        e.Seq,
			AuthorKind: string(e.AuthorKind),
			Author:     e.Author,
			Kind:       string(e.Kind),
			Rev:        e.Rev,
			Text:       e.Text,
			CreatedAt:  timestamppb.New(e.CreatedAt),
		})
	}
	return out
}

// fromProtoOptions converts the wire's options into the store's.
func fromProtoOptions(in []*rafikiv1.QuestionOption) []questions.Option {
	if len(in) == 0 {
		return nil
	}
	out := make([]questions.Option, 0, len(in))
	for _, o := range in {
		out = append(out, questions.Option{Key: o.GetKey(), Label: o.GetLabel(), Detail: o.GetDetail()})
	}
	return out
}

func (s *Server) ListQuestions(
	ctx context.Context, req *connect.Request[rafikiv1.ListQuestionsRequest],
) (*connect.Response[rafikiv1.ListQuestionsResponse], error) {
	m, err := s.questionManager()
	if err != nil {
		return nil, err
	}
	f := questions.ListFilter{
		State:     questions.State(req.Msg.GetState()),
		Turn:      questions.Turn(req.Msg.GetTurn()),
		Ledger:    req.Msg.GetLedger(),
		GroupID:   req.Msg.GetGroupId(),
		AskedBy:   req.Msg.GetAskedBy(),
		PageToken: req.Msg.GetPageToken(),
		Limit:     int(req.Msg.GetLimit()),
	}
	if since := req.Msg.GetSince(); since != nil {
		f.Since = since.AsTime()
	}
	rows, next, err := m.ListQuestions(ctx, f)
	if err != nil {
		return nil, questionError(err)
	}
	out := make([]*rafikiv1.Question, 0, len(rows))
	for _, r := range rows {
		out = append(out, toProtoQuestion(r))
	}
	return connect.NewResponse(&rafikiv1.ListQuestionsResponse{
		Questions:     out,
		NextPageToken: next,
	}), nil
}

func (s *Server) GetQuestion(
	ctx context.Context, req *connect.Request[rafikiv1.GetQuestionRequest],
) (*connect.Response[rafikiv1.GetQuestionResponse], error) {
	m, err := s.questionManager()
	if err != nil {
		return nil, err
	}
	row, err := m.GetQuestion(ctx, req.Msg.GetId())
	if err != nil {
		return nil, questionError(err)
	}
	return connect.NewResponse(&rafikiv1.GetQuestionResponse{Question: toProtoQuestion(row)}), nil
}

func (s *Server) CreateQuestion(
	ctx context.Context, req *connect.Request[rafikiv1.CreateQuestionRequest],
) (*connect.Response[rafikiv1.CreateQuestionResponse], error) {
	m, err := s.questionManager()
	if err != nil {
		return nil, err
	}
	row, err := m.CreateQuestion(ctx, questions.CreateInput{
		Ledger:      req.Msg.GetLedger(),
		Title:       req.Msg.GetTitle(),
		Body:        req.Msg.GetBody(),
		Options:     fromProtoOptions(req.Msg.GetOptions()),
		Recommended: req.Msg.GetRecommended(),
		Reason:      req.Msg.GetReason(),
		GroupID:     req.Msg.GetGroupId(),
		NewGroup:    req.Msg.GetNewGroup(),
	})
	if err != nil {
		return nil, questionError(err)
	}
	return connect.NewResponse(&rafikiv1.CreateQuestionResponse{Question: toProtoQuestion(row)}), nil
}

func (s *Server) UpdateQuestion(
	ctx context.Context, req *connect.Request[rafikiv1.UpdateQuestionRequest],
) (*connect.Response[rafikiv1.UpdateQuestionResponse], error) {
	m, err := s.questionManager()
	if err != nil {
		return nil, err
	}
	row, err := m.UpdateQuestion(ctx, req.Msg.GetId(), req.Msg.GetExpectRev(), questions.UpdateInput{
		Title:       req.Msg.GetTitle(),
		Body:        req.Msg.GetBody(),
		Options:     fromProtoOptions(req.Msg.GetOptions()),
		Recommended: req.Msg.GetRecommended(),
		Reason:      req.Msg.GetReason(),
	})
	if err != nil {
		return nil, questionError(err)
	}
	return connect.NewResponse(&rafikiv1.UpdateQuestionResponse{Question: toProtoQuestion(row)}), nil
}

func (s *Server) WithdrawQuestion(
	ctx context.Context, req *connect.Request[rafikiv1.WithdrawQuestionRequest],
) (*connect.Response[rafikiv1.WithdrawQuestionResponse], error) {
	m, err := s.questionManager()
	if err != nil {
		return nil, err
	}
	row, err := m.WithdrawQuestion(ctx, req.Msg.GetId(), req.Msg.GetExpectRev())
	if err != nil {
		return nil, questionError(err)
	}
	return connect.NewResponse(&rafikiv1.WithdrawQuestionResponse{Question: toProtoQuestion(row)}), nil
}

func (s *Server) ReplyQuestion(
	ctx context.Context, req *connect.Request[rafikiv1.ReplyQuestionRequest],
) (*connect.Response[rafikiv1.ReplyQuestionResponse], error) {
	m, err := s.questionManager()
	if err != nil {
		return nil, err
	}
	row, err := m.ReplyQuestion(ctx, req.Msg.GetId(), req.Msg.GetRev(), req.Msg.GetText())
	if err != nil {
		return nil, questionError(err)
	}
	return connect.NewResponse(&rafikiv1.ReplyQuestionResponse{Question: toProtoQuestion(row)}), nil
}

func (s *Server) AnswerQuestion(
	ctx context.Context, req *connect.Request[rafikiv1.AnswerQuestionRequest],
) (*connect.Response[rafikiv1.AnswerQuestionResponse], error) {
	m, err := s.questionManager()
	if err != nil {
		return nil, err
	}
	row, err := m.AnswerQuestion(ctx, req.Msg.GetId(), req.Msg.GetRev(),
		req.Msg.GetKey(), req.Msg.GetText())
	if err != nil {
		return nil, questionError(err)
	}
	return connect.NewResponse(&rafikiv1.AnswerQuestionResponse{Question: toProtoQuestion(row)}), nil
}

func (s *Server) AnswerGroup(
	ctx context.Context, req *connect.Request[rafikiv1.AnswerGroupRequest],
) (*connect.Response[rafikiv1.AnswerGroupResponse], error) {
	m, err := s.questionManager()
	if err != nil {
		return nil, err
	}
	items := make([]questions.GroupItem, 0, len(req.Msg.GetItems()))
	for _, it := range req.Msg.GetItems() {
		items = append(items, questions.GroupItem{ID: it.GetId(), Rev: it.GetRev()})
	}
	rows, err := m.AnswerGroup(ctx, req.Msg.GetGroupId(), items)
	if err != nil {
		return nil, questionError(err)
	}
	out := make([]*rafikiv1.Question, 0, len(rows))
	for _, r := range rows {
		out = append(out, toProtoQuestion(r))
	}
	return connect.NewResponse(&rafikiv1.AnswerGroupResponse{Questions: out}), nil
}

// WatchQuestions streams the caller's open questions: the initial snapshot, a
// snapshot-end marker, then live changes.
//
// The subscription is taken BEFORE the snapshot is read, so a change committed
// between the two is buffered and forwarded after it rather than lost; it
// carries a seq at least as high as the snapshot's copy, and the client applies
// a change only when its seq is higher, so it is never applied twice. The
// marker is sent even when the snapshot is empty, which is how a client knows
// the snapshot it has is complete.
//
// A slow client is bounded by the producer's buffer; on overflow the stream ends
// ResourceExhausted and every reconnect starts again at the snapshot.
//
// After the snapshot the live loop also sends a heartbeat every
// questionHeartbeatInterval. It carries nothing: it is what proves the daemon
// and the path to it are alive, so a client's idle window measures liveness
// rather than quiet.
func (s *Server) WatchQuestions(
	ctx context.Context,
	req *connect.Request[rafikiv1.WatchQuestionsRequest],
	stream *connect.ServerStream[rafikiv1.QuestionChange],
) error {
	m, err := s.questionManager()
	if err != nil {
		return err
	}
	ledger := req.Msg.GetLedger()
	sub, err := m.WatchQuestions(ctx, ledger)
	if err != nil {
		return questionError(err)
	}
	defer sub.Cancel()

	filter := questions.ListFilter{State: questions.StateOpen, Ledger: ledger}
	for {
		rows, next, err := m.ListQuestions(ctx, filter)
		if err != nil {
			return questionError(err)
		}
		for _, r := range rows {
			if err := stream.Send(&rafikiv1.QuestionChange{
				Seq:    r.Seq,
				Change: &rafikiv1.QuestionChange_Upsert{Upsert: toProtoQuestion(r)},
			}); err != nil {
				return err
			}
		}
		if next == "" {
			break
		}
		filter.PageToken = next
	}
	if err := stream.Send(&rafikiv1.QuestionChange{
		Change: &rafikiv1.QuestionChange_SnapshotEnd{SnapshotEnd: true},
	}); err != nil {
		return err
	}

	overflow := func() error {
		return connect.NewError(connect.CodeResourceExhausted,
			errors.New("watch fell behind; reconnect"))
	}
	// A heartbeat proves the stream and the path to it are alive while nothing
	// changes.
	heartbeat := time.NewTicker(questionHeartbeatInterval)
	defer heartbeat.Stop()
	for {
		select {
		case <-sub.Dropped:
			return overflow()
		default:
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-sub.Dropped:
			return overflow()
		case <-heartbeat.C:
			if err := stream.Send(&rafikiv1.QuestionChange{
				Change: &rafikiv1.QuestionChange_Heartbeat{Heartbeat: true},
			}); err != nil {
				return err
			}
		case ch, ok := <-sub.Changes:
			if !ok {
				return nil
			}
			msg := questionChangeProto(ch)
			if msg == nil {
				continue
			}
			if err := stream.Send(msg); err != nil {
				return err
			}
		}
	}
}

func questionChangeProto(ch QuestionChange) *rafikiv1.QuestionChange {
	switch {
	case ch.SnapshotEnd:
		return &rafikiv1.QuestionChange{
			Change: &rafikiv1.QuestionChange_SnapshotEnd{SnapshotEnd: true},
		}
	case ch.RemovedID != "":
		return &rafikiv1.QuestionChange{
			Seq:    ch.Seq,
			Change: &rafikiv1.QuestionChange_RemovedId{RemovedId: ch.RemovedID},
		}
	case ch.Question != nil:
		return &rafikiv1.QuestionChange{
			Seq:    ch.Seq,
			Change: &rafikiv1.QuestionChange_Upsert{Upsert: toProtoQuestion(*ch.Question)},
		}
	}
	// No arm at all is not a change the wire can express, so it is dropped
	// rather than sent as an empty message a client would have to guess at.
	return nil
}
