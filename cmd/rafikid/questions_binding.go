// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"fmt"
	"time"

	"connectrpc.com/connect"

	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/fundi/tools"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/questions"
)

// childQuestionBinding is the question tools' view of one asking child: the
// same questionService the Connect verbs run, carrying the CHILD ID and nothing
// else.
//
// It carries the id rather than a resolved caller because the capability is
// re-evaluated on EVERY call, from one current snapshot of the child's row
// (questionService.callerForChild). Design §4 makes asking-capable a per-call
// property, and a fundi runtime outlives a lot: a child that gains a parent
// label, changes kind or loses its owner must be refused at its next call, not
// keep a capability it was granted at spawn. The id is the only thing a tool
// argument could never influence, so binding it at construction is what keeps
// an argument from naming a different asker or owner.
//
// Every other authority check runs per call inside questionService as well (the
// exact asked_by, the revision checks, the field caps, the secret refusal), so
// the two faces are one rule: a child credential gets exactly what the MCP face
// and the fundi tools give it.
type childQuestionBinding struct {
	svc     *questionService
	childID string
}

var _ tools.QuestionService = childQuestionBinding{}

// caller re-resolves the bound child through the one-snapshot helper, so every
// tool call is evaluated against the child row as it stands NOW.
func (b childQuestionBinding) caller() (questionCaller, error) {
	return b.svc.callerForChild(b.childID)
}

// questionServiceForChild is the question binding for a child whose stored row
// exists (the MCP face and every resumed or recovered child). It returns a nil
// INTERFACE when the child is not asking-capable, so the tools' nil-means-decline
// rule fires and no question tool is offered at all.
//
// The check here decides only whether the tools are OFFERED; the binding it
// returns re-checks on every call, so a later change to the row is honoured.
func (c *Controller) questionServiceForChild(childID string) tools.QuestionService {
	if c.questionStore == nil || childID == "" {
		return nil
	}
	svc := &questionService{c: c, store: c.questionStore}
	if _, err := svc.callerForChild(childID); err != nil {
		return nil
	}
	return childQuestionBinding{svc: svc, childID: childID}
}

// questionServiceForSpawn is questionServiceForChild for a fresh SPAWN, where
// the child's row may not be stored yet (the same problem Presets has, see
// agent_runtime.go): the request decides there, and the stored row decides on
// every later resume.
//
// A spawn with a parent is never asking-capable: design §4 makes a question the
// top-level agent's way to reach the operator, and a parented child asks its
// coordinator with agent_report instead. A RESUME's request carries no parent
// (resumeRequestFromSnapshot does not rebuild it), so the stored label decides
// there too, exactly as the preset binding does.
func (c *Controller) questionServiceForSpawn(req protocol.SpawnRequest, childID, ownerUserID string) tools.QuestionService {
	if c.questionStore == nil || childID == "" || ownerUserID == "" || req.ParentChildID != "" {
		return nil
	}
	if parent, parented := c.st.ParentOf(childID); parented && parent != "" {
		return nil
	}
	if req.Kind != protocol.KindFundi && req.Kind != protocol.KindClaude {
		return nil
	}
	// The OFFER is decided from the request; every later call re-resolves the
	// child from the store (the session is registered before the runtime starts,
	// so the row is there by the first tool call).
	return childQuestionBinding{
		svc:     &questionService{c: c, store: c.questionStore},
		childID: childID,
	}
}

// questionToolError turns the service's Connect-coded refusal into the plain
// error an agent tool reports: the code is the Connect face's business, and the
// tool only carries the sentence to the model. A store error that is not one of
// the coded refusals passes through unchanged, exactly as it does on the wire.
func questionToolError(err error) error {
	var ce *connect.Error
	if errors.As(err, &ce) {
		return errors.New(ce.Message())
	}
	return err
}

func (b childQuestionBinding) Create(ctx context.Context, in tools.QuestionCreate) (tools.QuestionView, error) {
	caller, err := b.caller()
	if err != nil {
		return tools.QuestionView{}, questionToolError(err)
	}
	row, err := b.svc.createQuestion(ctx, caller, questions.CreateInput{
		Ledger:      in.Ledger,
		Title:       in.Title,
		Body:        in.Body,
		Options:     optionInputs(in.Options),
		Recommended: in.Recommended,
		Reason:      in.Reason,
		GroupID:     in.GroupID,
		NewGroup:    in.NewGroup,
	})
	if err != nil {
		return tools.QuestionView{}, questionToolError(err)
	}
	return questionView(row), nil
}

// Update carries only the content fields, because an update rewrites the
// question whole: question_update's argument set has no ledger, group_id or
// new_group, and an empty one of those is the ABSENCE of a field rather than a
// request to clear it (an update cannot move a question between ledgers or
// groups).
func (b childQuestionBinding) Update(ctx context.Context, id string, expectRev int64, in tools.QuestionCreate) (tools.QuestionView, error) {
	caller, err := b.caller()
	if err != nil {
		return tools.QuestionView{}, questionToolError(err)
	}
	row, err := b.svc.updateQuestion(ctx, caller, id, expectRev, questions.UpdateInput{
		Title:       in.Title,
		Body:        in.Body,
		Options:     optionInputs(in.Options),
		Recommended: in.Recommended,
		Reason:      in.Reason,
	})
	if err != nil {
		return tools.QuestionView{}, questionToolError(err)
	}
	return questionView(row), nil
}

func (b childQuestionBinding) Withdraw(ctx context.Context, id string, expectRev int64) (tools.QuestionView, error) {
	caller, err := b.caller()
	if err != nil {
		return tools.QuestionView{}, questionToolError(err)
	}
	row, err := b.svc.withdrawQuestion(ctx, caller, id, expectRev)
	if err != nil {
		return tools.QuestionView{}, questionToolError(err)
	}
	return questionView(row), nil
}

func (b childQuestionBinding) Reply(ctx context.Context, id string, rev int64, text string) (tools.QuestionView, error) {
	caller, err := b.caller()
	if err != nil {
		return tools.QuestionView{}, questionToolError(err)
	}
	row, err := b.svc.replyQuestion(ctx, caller, id, rev, text)
	if err != nil {
		return tools.QuestionView{}, questionToolError(err)
	}
	return questionView(row), nil
}

// List passes the filter through with the tool's own conventions: an empty
// State is NO filter (question_list sends "" for state=all), and an empty Turn,
// Ledger, GroupID or Since is unfiltered too. AskedBy is the BINDING's child,
// not a tool argument: design §4 makes question_list "the caller's open
// questions", so an agent never reads another top-level agent's questions of the
// same owner. The Connect ListQuestions stays owner-wide (its caller table says
// so); only the tool face narrows. The store refuses an unrecognised state or
// turn, so a bad value is still the caller's error.
func (b childQuestionBinding) List(ctx context.Context, f tools.QuestionFilter) ([]tools.QuestionView, error) {
	var since time.Time
	if f.Since != "" {
		at, err := time.Parse(time.RFC3339, f.Since)
		if err != nil {
			return nil, fmt.Errorf("since must be an RFC3339 time: %w", err)
		}
		since = at
	}
	caller, err := b.caller()
	if err != nil {
		return nil, questionToolError(err)
	}
	rows, _, err := b.svc.listQuestions(ctx, caller, questions.ListFilter{
		State:   questions.State(f.State),
		Turn:    questions.Turn(f.Turn),
		Ledger:  f.Ledger,
		GroupID: f.GroupID,
		AskedBy: caller.child,
		Since:   since,
		Limit:   f.Limit,
	})
	if err != nil {
		return nil, questionToolError(err)
	}
	out := make([]tools.QuestionView, 0, len(rows))
	for _, r := range rows {
		out = append(out, questionView(r))
	}
	return out, nil
}

func (b childQuestionBinding) Get(ctx context.Context, id string) (tools.QuestionView, error) {
	caller, err := b.caller()
	if err != nil {
		return tools.QuestionView{}, questionToolError(err)
	}
	row, err := b.svc.getQuestion(ctx, caller, id)
	if err != nil {
		return tools.QuestionView{}, questionToolError(err)
	}
	return questionView(row), nil
}

// optionInputs converts the tool-facing options to the store's. They are the
// same three fields, so this is a type change and nothing else.
func optionInputs(options []tools.QuestionOption) []questions.Option {
	if len(options) == 0 {
		return nil
	}
	out := make([]questions.Option, 0, len(options))
	for _, o := range options {
		out = append(out, questions.Option{Key: o.Key, Label: o.Label, Detail: o.Detail})
	}
	return out
}

// questionView renders one question for an agent tool: the record plus the
// thread, and the one fact the store does not carry (whether the asker can
// still be reached, which the service resolves from the live store).
func questionView(r connectapi.QuestionRow) tools.QuestionView {
	q := r.Question
	view := tools.QuestionView{
		ID:          q.ID,
		Ledger:      q.Ledger,
		GroupID:     q.GroupID,
		Title:       q.Title,
		Body:        q.Body,
		Recommended: q.Recommended,
		Reason:      q.Reason,
		Rev:         q.Rev,
		Seq:         q.Seq,
		State:       string(q.State),
		Turn:        string(q.Turn),
		AnswerKey:   q.AnswerKey,
		AnswerText:  q.AnswerText,
		AnsweredRev: q.AnsweredRev,
		AskerClosed: r.AskerClosed,
	}
	if len(q.Options) > 0 {
		view.Options = make([]tools.QuestionOption, 0, len(q.Options))
		for _, o := range q.Options {
			view.Options = append(view.Options, tools.QuestionOption{Key: o.Key, Label: o.Label, Detail: o.Detail})
		}
	}
	if len(q.Events) > 0 {
		view.Events = make([]tools.QuestionEvent, 0, len(q.Events))
		for _, e := range q.Events {
			view.Events = append(view.Events, tools.QuestionEvent{
				Seq:        e.Seq,
				AuthorKind: string(e.AuthorKind),
				Author:     e.Author,
				Kind:       string(e.Kind),
				Rev:        e.Rev,
				Text:       e.Text,
				Time:       e.CreatedAt,
			})
		}
	}
	return view
}
