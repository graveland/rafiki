// SPDX-License-Identifier: Apache-2.0

package tools

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/multigres/testkit/assert"
)

// fakeQuestionService records exactly what each tool handed the daemon and
// returns canned records and errors. Pointer fields distinguish "not called"
// from "called with the zero value", which is the whole point for the
// revision arguments: an absent expect_rev must not reach the store as 0.
type fakeQuestionService struct {
	createIn  *QuestionCreate
	createRet QuestionView
	createErr error

	updateID  string
	updateRev int64
	updateIn  *QuestionCreate
	updateRet QuestionView
	updateErr error

	withdrawID  string
	withdrawRev int64
	withdrawRet QuestionView
	withdrawErr error

	replyID   string
	replyRev  int64
	replyText string
	replyRet  QuestionView
	replyErr  error

	listF   *QuestionFilter
	listRet []QuestionView
	listErr error

	getID  string
	getRet QuestionView
	getErr error
}

func (s *fakeQuestionService) Create(_ context.Context, in QuestionCreate) (QuestionView, error) {
	s.createIn = &in
	return s.createRet, s.createErr
}

func (s *fakeQuestionService) Update(_ context.Context, id string, expectRev int64, in QuestionCreate) (QuestionView, error) {
	s.updateID, s.updateRev, s.updateIn = id, expectRev, &in
	return s.updateRet, s.updateErr
}

func (s *fakeQuestionService) Withdraw(_ context.Context, id string, expectRev int64) (QuestionView, error) {
	s.withdrawID, s.withdrawRev = id, expectRev
	return s.withdrawRet, s.withdrawErr
}

func (s *fakeQuestionService) Reply(_ context.Context, id string, rev int64, text string) (QuestionView, error) {
	s.replyID, s.replyRev, s.replyText = id, rev, text
	return s.replyRet, s.replyErr
}

func (s *fakeQuestionService) List(_ context.Context, f QuestionFilter) ([]QuestionView, error) {
	s.listF = &f
	return s.listRet, s.listErr
}

func (s *fakeQuestionService) Get(_ context.Context, id string) (QuestionView, error) {
	s.getID = id
	return s.getRet, s.getErr
}

// questionBlueprints is every blueprint the question tools register, in the
// order the init() adds them.
var questionBlueprints = []struct {
	name string
	bp   Materializer
}{
	{"question_create", QuestionCreateBlueprint{}},
	{"question_update", QuestionUpdateBlueprint{}},
	{"question_withdraw", QuestionWithdrawBlueprint{}},
	{"question_reply", QuestionReplyBlueprint{}},
	{"question_list", QuestionListBlueprint{}},
	{"question_get", QuestionGetBlueprint{}},
}

// A child that may not ask gets no question tool at all: an advertised verb
// that can only answer "not allowed" costs a turn to learn nothing.
func TestQuestionToolsDeclineWithoutAService(t *testing.T) {
	c := assert.NewCollecting(t)
	for _, qb := range questionBlueprints {
		tool, err := qb.bp.Materialize(ToolOpts{})
		c.False(tool != nil || err != nil, "%s.Materialize with nil Questions = (%v, %v), want (nil, nil)", qb.name, tool, err)
	}
}

// With a service bound all six are present, and each one names itself; with
// none they are absent from a materialized registry rather than failing later.
func TestQuestionToolsMaterializeOnlyWithAService(t *testing.T) {
	c := assert.NewCollecting(t)
	svc := &fakeQuestionService{}
	for _, qb := range questionBlueprints {
		tool, err := qb.bp.Materialize(ToolOpts{Questions: svc})
		c.Require().NoError(err, "%s.Materialize", qb.name)
		c.Require().NotNil(tool, "%s.Materialize declined with a service bound", qb.name)
		c.Eq(qb.name, tool.Name(), "%s tool name", qb.name)
	}

	off := registryNames(DefaultBlueprint.MaterializeAll(ToolOpts{}))
	on := registryNames(DefaultBlueprint.MaterializeAll(ToolOpts{Questions: svc}))
	for _, qb := range questionBlueprints {
		c.False(off[qb.name], "%s is served with no question service bound", qb.name)
		c.True(on[qb.name], "%s is not served with a question service bound", qb.name)
	}
}

// question_create must hand the daemon every argument unchanged, options
// included: a dropped option detail is a question the operator cannot answer.
func TestQuestionCreatePassesInputThrough(t *testing.T) {
	c := assert.NewCollecting(t)
	svc := &fakeQuestionService{createRet: QuestionView{ID: "q_1", Rev: 1, State: "open", Turn: "operator", Title: "t", Body: "b"}}
	tool := mustQuestionTool(t, QuestionCreateBlueprint{}, svc)

	_, err := tool.Execute(context.Background(), ToolInput(`{
		"ledger":"projects.rafiki.memory_v2",
		"title":"template removed mid-create",
		"body":"The create path writes a template condition nobody can meet.",
		"options":[{"key":"a","label":"Drop it","detail":"remove the condition"},{"key":"b","label":"Keep it"}],
		"recommended":"a",
		"reason":"no path can satisfy it",
		"new_group":true
	}`))
	c.Require().NoError(err, "Execute")
	c.Require().NotNil(svc.createIn, "service Create was not called")
	c.EqDeep(QuestionCreate{
		Ledger:      "projects.rafiki.memory_v2",
		Title:       "template removed mid-create",
		Body:        "The create path writes a template condition nobody can meet.",
		Options:     []QuestionOption{{Key: "a", Label: "Drop it", Detail: "remove the condition"}, {Key: "b", Label: "Keep it"}},
		Recommended: "a",
		Reason:      "no path can satisfy it",
		NewGroup:    true,
	}, *svc.createIn, "QuestionCreate handed to the service")

	// The other way into a round: join the group the first question minted.
	_, err = tool.Execute(context.Background(), ToolInput(`{"title":"t","body":"b","group_id":"g_1"}`))
	c.Require().NoError(err, "Execute(group_id)")
	c.Eq("g_1", svc.createIn.GroupID, "group_id")
	c.False(svc.createIn.NewGroup, "new_group arrived set on a group_id call")
}

// question_update carries the revision the caller saw, and the content it
// rewrites: an update is the question whole, not a patch.
func TestQuestionUpdatePassesInputThrough(t *testing.T) {
	c := assert.NewCollecting(t)
	svc := &fakeQuestionService{updateRet: QuestionView{ID: "q_1", Rev: 4, State: "open", Turn: "operator", Title: "t", Body: "b"}}
	tool := mustQuestionTool(t, QuestionUpdateBlueprint{}, svc)

	_, err := tool.Execute(context.Background(), ToolInput(`{
		"id":"q_1","expect_rev":3,
		"title":"revised","body":"revised body",
		"options":[{"key":"a","label":"A","detail":"detail a"}],
		"recommended":"a","reason":"because"
	}`))
	c.Require().NoError(err, "Execute")
	c.Eq("q_1", svc.updateID, "id")
	c.Eq(int64(3), svc.updateRev, "expect_rev")
	c.Require().NotNil(svc.updateIn, "service Update was not called")
	c.EqDeep(QuestionCreate{
		Title:       "revised",
		Body:        "revised body",
		Options:     []QuestionOption{{Key: "a", Label: "A", Detail: "detail a"}},
		Recommended: "a",
		Reason:      "because",
	}, *svc.updateIn, "QuestionCreate handed to the service")
}

func TestQuestionWithdrawPassesInputThrough(t *testing.T) {
	c := assert.NewCollecting(t)
	svc := &fakeQuestionService{withdrawRet: QuestionView{ID: "q_1", Rev: 2, State: "withdrawn"}}
	tool := mustQuestionTool(t, QuestionWithdrawBlueprint{}, svc)

	_, err := tool.Execute(context.Background(), ToolInput(`{"id":"q_1","expect_rev":2}`))
	c.Require().NoError(err, "Execute")
	c.Eq("q_1", svc.withdrawID, "id")
	c.Eq(int64(2), svc.withdrawRev, "expect_rev")
}

func TestQuestionReplyPassesInputThrough(t *testing.T) {
	c := assert.NewCollecting(t)
	svc := &fakeQuestionService{replyRet: QuestionView{ID: "q_1", Rev: 3, State: "open"}}
	tool := mustQuestionTool(t, QuestionReplyBlueprint{}, svc)

	_, err := tool.Execute(context.Background(), ToolInput(`{"id":"q_1","rev":2,"text":"the detail you asked for"}`))
	c.Require().NoError(err, "Execute")
	c.Eq("q_1", svc.replyID, "id")
	c.Eq(int64(2), svc.replyRev, "rev")
	c.Eq("the detail you asked for", svc.replyText, "text")
}

// The queue's default is the open questions an agent still has to act on,
// both turns; "all" is the tool's word for no state filter at all.
func TestQuestionListDefaultsToOpen(t *testing.T) {
	c := assert.NewCollecting(t)
	svc := &fakeQuestionService{}
	tool := mustQuestionTool(t, QuestionListBlueprint{}, svc)

	_, err := tool.Execute(context.Background(), ToolInput(`{}`))
	c.Require().NoError(err, "Execute")
	c.Require().NotNil(svc.listF, "service List was not called")
	c.Eq("open", svc.listF.State, "default state")
	c.Eq("", svc.listF.Turn, "default turn (both)")

	_, err = tool.Execute(context.Background(), ToolInput(`{"state":"all"}`))
	c.Require().NoError(err, "Execute(state=all)")
	c.Eq("", svc.listF.State, "state=all must reach the service as no filter")
}

// Every explicit filter reaches the service unchanged.
func TestQuestionListPassesFiltersThrough(t *testing.T) {
	c := assert.NewCollecting(t)
	svc := &fakeQuestionService{}
	tool := mustQuestionTool(t, QuestionListBlueprint{}, svc)

	_, err := tool.Execute(context.Background(), ToolInput(`{
		"state":"answered","turn":"operator","ledger":"projects.rafiki",
		"group_id":"g_1","since":"2026-12-12T00:00:00Z","limit":25
	}`))
	c.Require().NoError(err, "Execute")
	c.EqDeep(QuestionFilter{
		State:   "answered",
		Turn:    "operator",
		Ledger:  "projects.rafiki",
		GroupID: "g_1",
		Since:   "2026-12-12T00:00:00Z",
		Limit:   25,
	}, *svc.listF, "QuestionFilter handed to the service")
}

// One line per question, in the daemon's order: id, revision, state, turn and
// the title the operator reads.
func TestQuestionListRendersOneLinePerQuestion(t *testing.T) {
	c := assert.NewCollecting(t)
	svc := &fakeQuestionService{listRet: []QuestionView{
		{ID: "q_1", Rev: 2, State: "open", Turn: "operator", Title: "template removed mid-create"},
		{ID: "q_2", Rev: 1, State: "answered", Turn: "asker", Title: "found volume to metad"},
	}}
	tool := mustQuestionTool(t, QuestionListBlueprint{}, svc)

	res, err := tool.Execute(context.Background(), ToolInput(`{}`))
	c.Require().NoError(err, "Execute")
	want := "q_1 rev 2 open operator \"template removed mid-create\"\n" +
		"q_2 rev 1 answered asker \"found volume to metad\""
	c.Eq(want, res.Text, "list output")

	empty := mustQuestionTool(t, QuestionListBlueprint{}, &fakeQuestionService{})
	res, err = empty.Execute(context.Background(), ToolInput(`{}`))
	c.Require().NoError(err, "Execute on an empty queue")
	c.Eq("No questions.", res.Text, "empty queue output")
}

// question_get is the authoritative record: the answer, its revision, the
// recommendation and the whole thread in seq order even when the daemon
// hands the events back out of order.
func TestQuestionGetRendersTheRecordAndThreadInSeqOrder(t *testing.T) {
	c := assert.NewCollecting(t)
	answeredRev := int64(2)
	svc := &fakeQuestionService{getRet: QuestionView{
		ID:          "q_01J",
		Ledger:      "projects.rafiki.memory_v2",
		GroupID:     "g_01J",
		Title:       "template removed mid-create",
		Body:        "The create path writes a template condition nobody can meet.\nIt fails on the first create.",
		Options:     []QuestionOption{{Key: "a", Label: "Drop it", Detail: "remove the condition"}, {Key: "b", Label: "Keep it"}},
		Recommended: "a",
		Reason:      "no path can satisfy it",
		Rev:         2,
		Seq:         3,
		State:       "answered",
		Turn:        "asker",
		AnswerKey:   "a",
		AnswerText:  "yes, and send a found volume to its cluster's metad",
		AnsweredRev: &answeredRev,
		AskerClosed: true,
		Events: []QuestionEvent{
			{Seq: 3, AuthorKind: "operator", Author: "u_1", Kind: "answer", Rev: 2, Text: "yes", Time: time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)},
			{Seq: 1, AuthorKind: "asker", Author: "c_1", Kind: "create", Rev: 1, Text: "the question", Time: time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC)},
			{Seq: 2, AuthorKind: "asker", Author: "c_1", Kind: "reply", Rev: 1, Text: "more detail", Time: time.Date(2026, 12, 12, 11, 0, 0, 0, time.UTC)},
		},
	}}
	tool := mustQuestionTool(t, QuestionGetBlueprint{}, svc)

	res, err := tool.Execute(context.Background(), ToolInput(`{"id":"q_01J"}`))
	c.Require().NoError(err, "Execute")
	c.Eq("q_01J", svc.getID, "id")

	out := res.Text
	for _, want := range []string{
		"q_01J rev 2 seq 3 state answered turn asker",
		"ledger: projects.rafiki.memory_v2",
		"group: g_01J",
		"title: template removed mid-create",
		"  a Drop it",
		"    remove the condition",
		"recommended: a",
		"reason: no path can satisfy it",
		"answer_key: a",
		"answer_text:",
		"yes, and send a found volume to its cluster's metad",
		"answered_rev: 2",
		"asker_closed: true",
		"body:",
		"It fails on the first create.",
		"thread:",
		"  1 asker c_1 create rev 1 2026-12-12T10:00:00Z",
		"    the question",
		"  2 asker c_1 reply rev 1 2026-12-12T11:00:00Z",
		"    more detail",
		"  3 operator u_1 answer rev 2 2026-12-12T12:00:00Z",
	} {
		c.StrContains(out, want, "question_get output is missing a field:\n")
	}
	// The thread is rendered in seq order, not in the daemon's slice order.
	i1 := strings.Index(out, "  1 asker c_1 create")
	i2 := strings.Index(out, "  2 asker c_1 reply")
	i3 := strings.Index(out, "  3 operator u_1 answer")
	c.True(i1 >= 0 && i1 < i2 && i2 < i3, "thread out of seq order:\n%s", out)
}

// A write renders the record it produced, so the agent sees the revision the
// next call must carry.
func TestQuestionWritesRenderTheResultingRecord(t *testing.T) {
	c := assert.NewCollecting(t)
	svc := &fakeQuestionService{
		createRet:   QuestionView{ID: "q_1", Rev: 1, Seq: 1, State: "open", Turn: "operator", Title: "asked", Body: "body"},
		updateRet:   QuestionView{ID: "q_1", Rev: 2, Seq: 2, State: "open", Turn: "operator", Title: "revised", Body: "body"},
		withdrawRet: QuestionView{ID: "q_1", Rev: 2, Seq: 3, State: "withdrawn", Turn: "operator", Title: "revised", Body: "body"},
		replyRet:    QuestionView{ID: "q_1", Rev: 3, Seq: 4, State: "open", Turn: "operator", Title: "revised", Body: "body"},
	}
	for _, tc := range []struct {
		name  string
		tool  Tool
		input string
		want  string
	}{
		{"question_create", mustQuestionTool(t, QuestionCreateBlueprint{}, svc), `{"title":"asked","body":"body"}`, "q_1 rev 1 seq 1 state open turn operator"},
		{"question_update", mustQuestionTool(t, QuestionUpdateBlueprint{}, svc), `{"id":"q_1","expect_rev":1,"title":"revised","body":"body"}`, "q_1 rev 2 seq 2 state open turn operator"},
		{"question_withdraw", mustQuestionTool(t, QuestionWithdrawBlueprint{}, svc), `{"id":"q_1","expect_rev":2}`, "q_1 rev 2 seq 3 state withdrawn turn operator"},
		{"question_reply", mustQuestionTool(t, QuestionReplyBlueprint{}, svc), `{"id":"q_1","rev":2,"text":"more"}`, "q_1 rev 3 seq 4 state open turn operator"},
	} {
		res, err := tc.tool.Execute(context.Background(), ToolInput(tc.input))
		if err != nil {
			t.Errorf("%s: Execute: %v", tc.name, err)
			continue
		}
		c.StrContains(res.Text, tc.want, tc.name+" did not render the resulting record:\n")
	}
}

// Each tool wraps a service error exactly once, under its own verb prefix.
func TestQuestionToolsWrapServiceErrors(t *testing.T) {
	boom := errors.New("boom")
	for _, tc := range []struct {
		verb  string
		bp    Materializer
		input string
		svc   *fakeQuestionService
	}{
		{"question_create", QuestionCreateBlueprint{}, `{"title":"t","body":"b"}`, &fakeQuestionService{createErr: boom}},
		{"question_update", QuestionUpdateBlueprint{}, `{"id":"q_1","expect_rev":1,"title":"t","body":"b"}`, &fakeQuestionService{updateErr: boom}},
		{"question_withdraw", QuestionWithdrawBlueprint{}, `{"id":"q_1","expect_rev":1}`, &fakeQuestionService{withdrawErr: boom}},
		{"question_reply", QuestionReplyBlueprint{}, `{"id":"q_1","rev":1,"text":"t"}`, &fakeQuestionService{replyErr: boom}},
		{"question_list", QuestionListBlueprint{}, `{}`, &fakeQuestionService{listErr: boom}},
		{"question_get", QuestionGetBlueprint{}, `{"id":"q_1"}`, &fakeQuestionService{getErr: boom}},
	} {
		tool := mustQuestionTool(t, tc.bp, tc.svc)
		_, err := tool.Execute(context.Background(), ToolInput(tc.input))
		if err == nil {
			t.Errorf("%s: nil error, want the service error wrapped through", tc.verb)
			continue
		}
		if !strings.HasPrefix(err.Error(), tc.verb+": ") || !strings.Contains(err.Error(), "boom") {
			t.Errorf("%s: error = %q, want it prefixed %q and carrying the service error", tc.verb, err.Error(), tc.verb+": ")
		}
		if !errors.Is(err, boom) {
			t.Errorf("%s: error does not wrap the service error: %v", tc.verb, err)
		}
	}
}

// Malformed calls are refused here, before a round trip, and never reach the
// service: a blank id is not a stale revision, and an absent revision is not
// revision 0.
func TestQuestionToolInputRefusals(t *testing.T) {
	for _, tc := range []struct {
		name  string
		bp    Materializer
		input string
		want  string
	}{
		{"create needs a title", QuestionCreateBlueprint{}, `{"body":"b"}`, "title is required"},
		{"create needs a body", QuestionCreateBlueprint{}, `{"title":"t"}`, "body is required"},
		{"create refuses both group forms", QuestionCreateBlueprint{}, `{"title":"t","body":"b","new_group":true,"group_id":"g_1"}`, "either new_group or group_id"},
		{"update needs an id", QuestionUpdateBlueprint{}, `{"expect_rev":1,"title":"t","body":"b"}`, "id is required"},
		{"update needs expect_rev", QuestionUpdateBlueprint{}, `{"id":"q_1","title":"t","body":"b"}`, "expect_rev is required"},
		{"update needs a title", QuestionUpdateBlueprint{}, `{"id":"q_1","expect_rev":1,"body":"b"}`, "title is required"},
		{"update needs a body", QuestionUpdateBlueprint{}, `{"id":"q_1","expect_rev":1,"title":"t"}`, "body is required"},
		{"withdraw needs an id", QuestionWithdrawBlueprint{}, `{"expect_rev":1}`, "id is required"},
		{"withdraw needs expect_rev", QuestionWithdrawBlueprint{}, `{"id":"q_1"}`, "expect_rev is required"},
		{"reply needs an id", QuestionReplyBlueprint{}, `{"rev":1,"text":"t"}`, "id is required"},
		{"reply needs rev", QuestionReplyBlueprint{}, `{"id":"q_1","text":"t"}`, "rev is required"},
		{"reply needs text", QuestionReplyBlueprint{}, `{"id":"q_1","rev":1}`, "text is required"},
		{"list validates since", QuestionListBlueprint{}, `{"since":"yesterday"}`, "since must be an RFC3339 time"},
		{"get needs an id", QuestionGetBlueprint{}, `{}`, "id is required"},
	} {
		svc := &fakeQuestionService{}
		tool := mustQuestionTool(t, tc.bp, svc)
		_, err := tool.Execute(context.Background(), ToolInput(tc.input))
		if err == nil {
			t.Errorf("%s: nil error, want a refusal", tc.name)
			continue
		}
		if !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: error = %q, want it to name %q", tc.name, err.Error(), tc.want)
		}
		if svc.createIn != nil || svc.updateIn != nil || svc.listF != nil || svc.replyText != "" || svc.getID != "" || svc.withdrawID != "" {
			t.Errorf("%s: a refused call reached the service", tc.name)
		}
	}
}

// Every question tool has a daemon tier: nothing it does touches a workspace,
// and a workspace tier would have it proxied to an executor that cannot
// answer it.
func TestQuestionToolsAreDaemonTier(t *testing.T) {
	c := assert.NewCollecting(t)
	for _, qb := range questionBlueprints {
		tier, ok := TierOf(qb.name)
		c.True(ok, "%s has no tier", qb.name)
		c.Eq(TierDaemon, tier, "%s tier", qb.name)
	}
}

func mustQuestionTool(t *testing.T, bp Materializer, svc QuestionService) Tool {
	t.Helper()
	c := assert.NewAborting(t)
	tool, err := bp.Materialize(ToolOpts{Questions: svc})
	c.NoError(err, "%T.Materialize", bp)
	c.NotNil(tool, "%T.Materialize declined with a service bound", bp)
	return tool
}
