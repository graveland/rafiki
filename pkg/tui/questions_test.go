// SPDX-License-Identifier: Apache-2.0

package tui

import (
	"context"
	"errors"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	tea "charm.land/bubbletea/v2"
	"connectrpc.com/connect"
	"github.com/charmbracelet/x/ansi"
	"github.com/multigres/testkit/assert"
	"google.golang.org/protobuf/types/known/timestamppb"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/gen/rafiki/v1/rafikiv1connect"
)

// questionsTestControl is the daemon side of the questions RPCs. It records
// every write so a test can assert the EXACT payload, which is the property
// the frozen drafts exist for.
type questionsTestControl struct {
	rafikiv1connect.UnimplementedControlHandler

	watched chan struct{}
	changes chan *rafikiv1.QuestionChange
	// done closes when the handler returns, which is how a test sees that the
	// client's context ended the subscription.
	done chan struct{}
	once sync.Once
}

func newQuestionsTestControl() *questionsTestControl {
	return &questionsTestControl{
		watched: make(chan struct{}, 1),
		// Buffered so a test can queue the snapshot BEFORE the client connects:
		// the first message is what flushes the response headers, so the open
		// call cannot return until the server has one to send.
		changes: make(chan *rafikiv1.QuestionChange, 8),
		done:    make(chan struct{}),
	}
}

func (s *questionsTestControl) WatchQuestions(ctx context.Context, _ *connect.Request[rafikiv1.WatchQuestionsRequest], stream *connect.ServerStream[rafikiv1.QuestionChange]) error {
	defer s.once.Do(func() { close(s.done) })
	select {
	case s.watched <- struct{}{}:
	default:
	}
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case ch, ok := <-s.changes:
			if !ok {
				return nil
			}
			if err := stream.Send(ch); err != nil {
				return err
			}
		}
	}
}

// questionsTestClient is the client side of the questions RPCs. It records
// every write so a test can assert the EXACT payload, which is the property
// the frozen drafts exist for.
type questionsTestClient struct {
	rafikiv1connect.ControlClient

	mu          sync.Mutex
	listCalls   []*rafikiv1.ListQuestionsRequest
	replies     []*rafikiv1.ReplyQuestionRequest
	answers     []*rafikiv1.AnswerQuestionRequest
	withdrawals []*rafikiv1.WithdrawQuestionRequest
	groups      []*rafikiv1.AnswerGroupRequest
	answered    [][]*rafikiv1.Question
	answerErr   error
	groupErr    error
	// reply, when set, is the record ReplyQuestion answers with.
	reply *rafikiv1.Question
}

func (f *questionsTestClient) ListQuestions(_ context.Context, req *connect.Request[rafikiv1.ListQuestionsRequest]) (*connect.Response[rafikiv1.ListQuestionsResponse], error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.listCalls = append(f.listCalls, req.Msg)
	if req.Msg.GetState() != "answered" {
		return connect.NewResponse(&rafikiv1.ListQuestionsResponse{}), nil
	}
	page := 0
	if req.Msg.GetPageToken() != "" {
		page = 1
	}
	if page >= len(f.answered) {
		return connect.NewResponse(&rafikiv1.ListQuestionsResponse{}), nil
	}
	resp := &rafikiv1.ListQuestionsResponse{Questions: f.answered[page]}
	if page+1 < len(f.answered) {
		resp.NextPageToken = "p" + strconv.Itoa(page+1)
	}
	return connect.NewResponse(resp), nil
}

func (f *questionsTestClient) ReplyQuestion(_ context.Context, req *connect.Request[rafikiv1.ReplyQuestionRequest]) (*connect.Response[rafikiv1.ReplyQuestionResponse], error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.replies = append(f.replies, req.Msg)
	q := f.reply
	if q == nil {
		q = &rafikiv1.Question{Id: req.Msg.GetId(), Rev: req.Msg.GetRev(), State: "open", Turn: "asker", Seq: 9}
	}
	return connect.NewResponse(&rafikiv1.ReplyQuestionResponse{Question: q}), nil
}

func (f *questionsTestClient) AnswerQuestion(_ context.Context, req *connect.Request[rafikiv1.AnswerQuestionRequest]) (*connect.Response[rafikiv1.AnswerQuestionResponse], error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.answers = append(f.answers, req.Msg)
	if f.answerErr != nil {
		return nil, f.answerErr
	}
	return connect.NewResponse(&rafikiv1.AnswerQuestionResponse{Question: &rafikiv1.Question{
		Id: req.Msg.GetId(), Rev: req.Msg.GetRev(), State: "answered", AnswerKey: req.Msg.GetKey(),
	}}), nil
}

func (f *questionsTestClient) WithdrawQuestion(_ context.Context, req *connect.Request[rafikiv1.WithdrawQuestionRequest]) (*connect.Response[rafikiv1.WithdrawQuestionResponse], error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.withdrawals = append(f.withdrawals, req.Msg)
	return connect.NewResponse(&rafikiv1.WithdrawQuestionResponse{}), nil
}

func (f *questionsTestClient) AnswerGroup(_ context.Context, req *connect.Request[rafikiv1.AnswerGroupRequest]) (*connect.Response[rafikiv1.AnswerGroupResponse], error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.groups = append(f.groups, req.Msg)
	if f.groupErr != nil {
		return nil, f.groupErr
	}
	resp := &rafikiv1.AnswerGroupResponse{}
	for _, item := range req.Msg.GetItems() {
		resp.Questions = append(resp.Questions, &rafikiv1.Question{Id: item.GetId(), State: "answered"})
	}
	return connect.NewResponse(resp), nil
}

// questionsOverlayCockpit is the in-process cockpit every non-stream test
// uses: no HTTP, the held view seeded directly, the overlay opened.
func questionsOverlayCockpit(t *testing.T, qs ...*rafikiv1.Question) *Cockpit {
	t.Helper()
	c := newTestCockpit("")
	c.Update(tea.WindowSizeMsg{Width: 120, Height: 32})
	for _, q := range qs {
		c.questionView.apply(&rafikiv1.QuestionChange{Seq: q.GetSeq(), Change: &rafikiv1.QuestionChange_Upsert{Upsert: q}})
	}
	c.openQuestions()
	t.Cleanup(c.questionView.cancel)
	return c
}

func questionRowFor(id, ledger string, rev, seq int64, mutate ...func(*rafikiv1.Question)) *rafikiv1.Question {
	q := &rafikiv1.Question{
		Id:        id,
		Ledger:    ledger,
		Title:     "title of " + id,
		Body:      "body of " + id,
		Rev:       rev,
		Seq:       seq,
		State:     "open",
		Turn:      "operator",
		CreatedAt: timestamppb.New(time.Unix(1000+seq, 0)),
	}
	for _, f := range mutate {
		f(q)
	}
	return q
}

// questionsKey is a keystroke the way the overlay sees it. The command it
// starts is the caller's to run (runQuestionsCmd), exactly as the runtime
// would: a textarea's blink tick is not a round trip and must not be waited on.
func questionsKey(c *Cockpit, code rune) tea.Cmd {
	msg := tea.KeyPressMsg{Code: code}
	if code >= ' ' && code <= '~' {
		msg.Text = string(code)
	}
	_, cmd := c.Update(msg)
	return cmd
}

func questionsSpecial(c *Cockpit, code rune) tea.Cmd {
	_, cmd := c.Update(tea.KeyPressMsg{Code: code})
	return cmd
}

func runQuestionsCmd(c *Cockpit, cmd tea.Cmd) {
	if cmd == nil {
		return
	}
	if msg := cmd(); msg != nil {
		c.Update(msg)
	}
}

func questionsType(c *Cockpit, text string) {
	for _, r := range text {
		_ = questionsKey(c, r)
	}
}

// ── the overlay's key ────────────────────────────────────────────────────────

func TestCtrlQOpensAndClosesTheQuestionsOverlay(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestCockpit("")
	c.Update(tea.WindowSizeMsg{Width: 120, Height: 32})
	t.Cleanup(c.questionView.cancel)

	_, cmd := c.Update(tea.KeyPressMsg{Code: 'q', Mod: tea.ModCtrl})
	ck.Nil(cmd, "opening the overlay costs no round trip; the feed is already running")
	ck.Require().NotNil(c.questions, "ctrl+q opens the questions overlay")
	ck.StrContains(ansi.Strip(c.View().Content), "Questions", "the overlay is on screen")

	_, _ = c.Update(tea.KeyPressMsg{Code: 'q', Mod: tea.ModCtrl})
	ck.Nil(c.questions, "ctrl+q closes it")

	c.Update(tea.KeyPressMsg{Code: 'q', Mod: tea.ModCtrl})
	ck.Require().NotNil(c.questions)
	_, _ = c.Update(tea.KeyPressMsg{Code: tea.KeyEscape})
	ck.Nil(c.questions, "esc closes it too")
}

// ── navigation and typing are separate modes ─────────────────────────────────

func TestQuestionTypingSwallowsTheShortcutKeys(t *testing.T) {
	ck := assert.NewCollecting(t)
	q := questionRowFor("q_01", "work", 1, 1)
	c := questionsOverlayCockpit(t, q)
	client := &questionsTestClient{}
	c.client = client

	runQuestionsCmd(c, questionsKey(c, 'r'))
	ck.Eq(questionsTyping, c.questions.step, "r opens the reply input")

	// "a" would answer, "w" would withdraw, "A" would accept the group and "h"
	// would toggle history. While typing they are just characters.
	questionsType(c, "aAw h")
	ck.Eq(questionsTyping, c.questions.step, "a shortcut key ended the input")
	ck.Eq("aAw h", c.questions.input.Value(), "the characters reached the reply")

	runQuestionsCmd(c, questionsSpecial(c, tea.KeyEnter))
	ck.Require().Len(client.replies, 1, "⏎ submits the reply")
	ck.Eq("aAw h", client.replies[0].GetText(), "the reply carries what was typed")
	ck.Eq(int64(1), client.replies[0].GetRev(), "at the frozen rev")
}

// ── answer: the frozen payload ───────────────────────────────────────────────

func TestFreeTextAnswerSendsAnEmptyKeyAtTheFrozenRev(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := questionsOverlayCockpit(t, questionRowFor("q_01", "work", 1, 1))
	client := &questionsTestClient{}
	c.client = client

	runQuestionsCmd(c, questionsKey(c, 'a'))
	ck.Eq(questionsTyping, c.questions.step, "a question with no options goes straight to text")
	questionsType(c, "yes, send it to the metad volume")
	runQuestionsCmd(c, questionsSpecial(c, tea.KeyEnter))
	ck.Eq(questionsConfirming, c.questions.step, "the payload is shown before it is sent")
	ck.Len(client.answers, 0, "⏎ does not send; y does")
	ck.StrContains(ansi.Strip(c.View().Content), "key (none)", "the frozen payload is on screen")

	runQuestionsCmd(c, questionsKey(c, 'y'))
	ck.Require().Len(client.answers, 1, "y sends")
	ck.Eq("", client.answers[0].GetKey(), "a free-text answer names no key")
	ck.Eq("yes, send it to the metad volume", client.answers[0].GetText(), "the typed text")
	ck.Eq(int64(1), client.answers[0].GetRev(), "at the frozen rev")
	ck.Eq("q_01", client.answers[0].GetId(), "for the selected question")
}

func TestAnswerPicksAnOptionThenOptionalText(t *testing.T) {
	ck := assert.NewCollecting(t)
	q := questionRowFor("q_01", "work", 2, 4, func(q *rafikiv1.Question) {
		q.Recommended = "b"
		q.Options = []*rafikiv1.QuestionOption{
			{Key: "a", Label: "drop it", Detail: "**drop** the template condition"},
			{Key: "b", Label: "keep it"},
		}
	})
	c := questionsOverlayCockpit(t, q)
	client := &questionsTestClient{}
	c.client = client

	runQuestionsCmd(c, questionsKey(c, 'a'))
	ck.Eq(questionsPicking, c.questions.step, "options means pick a key first")
	ck.Eq(1, c.questions.draft.option, "the recommendation is preselected")
	runQuestionsCmd(c, questionsKey(c, 'a'))
	ck.Eq(questionsTyping, c.questions.step, "the option's own key picks it")
	ck.Eq("a", c.questions.draft.key, "picked key")
	runQuestionsCmd(c, questionsSpecial(c, tea.KeyEnter))
	runQuestionsCmd(c, questionsKey(c, 'y'))

	ck.Require().Len(client.answers, 1)
	ck.Eq("a", client.answers[0].GetKey(), "the chosen key")
	ck.Eq("", client.answers[0].GetText(), "text stays optional")
	ck.Eq(int64(2), client.answers[0].GetRev(), "frozen rev")
}

// A watch change arriving after the answer opened must not move the rev the
// operator selected: the answer binds to the revision they read.
func TestQuestionWatchChangeCannotMoveAFrozenAnswerRev(t *testing.T) {
	ck := assert.NewCollecting(t)
	q := questionRowFor("q_01", "work", 1, 1)
	c := questionsOverlayCockpit(t, q)
	client := &questionsTestClient{}
	c.client = client

	runQuestionsCmd(c, questionsKey(c, 'a'))
	ck.Eq(int64(1), c.questions.draft.rev, "frozen at open")

	newer := questionRowFor("q_01", "work", 2, 5)
	c.questionView.apply(&rafikiv1.QuestionChange{Seq: 5, Change: &rafikiv1.QuestionChange_Upsert{Upsert: newer}})
	ck.Eq(int64(1), c.questions.draft.rev, "a watch upsert does not move the frozen rev")
	ck.Eq(int64(2), c.questionView.get("q_01").GetRev(), "the view itself follows the change")

	questionsType(c, "yes")
	runQuestionsCmd(c, questionsSpecial(c, tea.KeyEnter))
	runQuestionsCmd(c, questionsKey(c, 'y'))
	ck.Require().Len(client.answers, 1)
	ck.Eq(int64(1), client.answers[0].GetRev(), "sent at the frozen rev, not the newest")
}

func TestStaleAnswerRefusalKeepsTheDraftAndNeverRetries(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := questionsOverlayCockpit(t, questionRowFor("q_01", "work", 1, 1))
	client := &questionsTestClient{answerErr: connect.NewError(connect.CodeFailedPrecondition, errors.New("question changed"))}
	c.client = client

	runQuestionsCmd(c, questionsKey(c, 'a'))
	questionsType(c, "the answer I typed")
	runQuestionsCmd(c, questionsSpecial(c, tea.KeyEnter))
	runQuestionsCmd(c, questionsKey(c, 'y'))
	ck.Len(client.answers, 1, "one attempt")

	ck.Eq(questionsIdle, c.questions.step, "a stale refusal drops back to navigation")
	ck.Nil(c.questions.draft, "no automatic retry holds the draft open")
	ck.StrContains(ansi.Strip(c.View().Content), "this question changed; read it again", "the refusal is stated")
	ck.Eq("the answer I typed", c.questions.drafts["q_01"].text, "what was typed is kept")

	// Reopening the draft restores the text, at a fresh revision.
	c.questionView.apply(&rafikiv1.QuestionChange{Seq: 6, Change: &rafikiv1.QuestionChange_Upsert{Upsert: questionRowFor("q_01", "work", 2, 6)}})
	runQuestionsCmd(c, questionsKey(c, 'a'))
	ck.Eq("the answer I typed", c.questions.input.Value(), "the draft text comes back")
	ck.Eq(int64(2), c.questions.draft.rev, "against the revision now held")
	ck.Len(client.answers, 1, "nothing was retried behind the operator's back")
}

// ── group accept ─────────────────────────────────────────────────────────────

func TestGroupAcceptSendsExactlyThePreviewedList(t *testing.T) {
	ck := assert.NewCollecting(t)
	group := func(id string, rev, seq int64, turn, rec string) *rafikiv1.Question {
		return questionRowFor(id, "work", rev, seq, func(q *rafikiv1.Question) {
			q.GroupId = "g_01"
			q.Turn = turn
			q.Recommended = rec
			q.Options = []*rafikiv1.QuestionOption{{Key: "b", Label: "keep " + id}}
		})
	}
	c := questionsOverlayCockpit(t,
		group("q_01", 1, 1, "operator", "b"),
		group("q_02", 1, 2, "asker", "b"), // the asker's move: not ours to answer
		group("q_03", 1, 3, "operator", "b"),
		group("q_04", 1, 4, "operator", ""), // no recommendation
	)
	client := &questionsTestClient{}
	c.client = client

	runQuestionsCmd(c, questionsKey(c, 'A'))
	ck.Eq(questionsConfirming, c.questions.step, "A freezes the list and asks")
	d := c.questions.draft
	ck.Require().NotNil(d)
	ck.Len(d.items, 2, "only operator-turn questions with a recommendation")
	ck.Eq("q_01", d.items[0].GetId())
	ck.Eq("q_03", d.items[1].GetId())

	screen := ansi.Strip(c.View().Content)
	for _, want := range []string{"q_01 rev 1 · b: keep q_01", "q_03 rev 1 · b: keep q_03"} {
		ck.StrContains(screen, want, "the preview shows the exact payload")
	}
	ck.NotStrContains(screen, "q_02 rev 1", "a question the asker still owns is not previewed")

	// The held view moves while the preview is up: q_01 is edited to a new
	// revision and a fifth recommended question joins the group. A payload
	// recomputed at send would answer the new revision and the question the
	// operator never saw; the frozen list must not move.
	c.questionView.apply(&rafikiv1.QuestionChange{Seq: 20, Change: &rafikiv1.QuestionChange_Upsert{Upsert: group("q_01", 2, 20, "operator", "b")}})
	c.questionView.apply(&rafikiv1.QuestionChange{Seq: 21, Change: &rafikiv1.QuestionChange_Upsert{Upsert: group("q_05", 1, 21, "operator", "b")}})

	runQuestionsCmd(c, questionsKey(c, 'y'))
	ck.Require().Len(client.groups, 1, "y sends")
	ck.Eq("g_01", client.groups[0].GetGroupId(), "the group")
	ck.Require().Len(client.groups[0].GetItems(), 2, "exactly the previewed list")
	ck.Eq("q_01", client.groups[0].GetItems()[0].GetId())
	ck.Eq(int64(1), client.groups[0].GetItems()[0].GetRev(), "the revision that was previewed, not the newer one")
	ck.Eq("q_03", client.groups[0].GetItems()[1].GetId())
	ck.Eq(int64(1), client.groups[0].GetItems()[1].GetRev())
}

func TestGroupAcceptRefusesAQuestionWithNoGroup(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := questionsOverlayCockpit(t, questionRowFor("q_01", "work", 1, 1))
	c.client = &questionsTestClient{}

	runQuestionsCmd(c, questionsKey(c, 'A'))
	ck.Eq(questionsIdle, c.questions.step, "nothing to freeze")
	ck.StrContains(c.questions.notice, "not part of a group")
}

// ── seq ordering and reconnect ───────────────────────────────────────────────

func TestQuestionChangeWithALowerSeqIsIgnored(t *testing.T) {
	ck := assert.NewCollecting(t)
	v := newQuestionsView()
	defer v.cancel()

	newer := questionRowFor("q_01", "work", 2, 5)
	older := questionRowFor("q_01", "work", 1, 4)
	v.apply(&rafikiv1.QuestionChange{Seq: 5, Change: &rafikiv1.QuestionChange_Upsert{Upsert: newer}})
	v.apply(&rafikiv1.QuestionChange{Seq: 4, Change: &rafikiv1.QuestionChange_Upsert{Upsert: older}})
	ck.Eq(int64(2), v.get("q_01").GetRev(), "the lower-seq change was ignored")

	// The same rule for a removal: one ordered below what is held changes
	// nothing.
	v.apply(&rafikiv1.QuestionChange{Seq: 4, Change: &rafikiv1.QuestionChange_RemovedId{RemovedId: "q_01"}})
	ck.NotNil(v.get("q_01"), "a stale removal is ignored")
	v.apply(&rafikiv1.QuestionChange{Seq: 6, Change: &rafikiv1.QuestionChange_RemovedId{RemovedId: "q_01"}})
	ck.Nil(v.get("q_01"), "a newer removal drops it from the open view")
}

// TestQuestionsViewIgnoresHeartbeat pins the heartbeat's contract on the TUI: it
// changes nothing, and it never ends a snapshot in progress.
func TestQuestionsViewIgnoresHeartbeat(t *testing.T) {
	ck := assert.NewCollecting(t)

	// The same two upserts, one stream carrying a heartbeat between them and one
	// without, must leave the same view.
	quiet := newQuestionsView()
	defer quiet.cancel()
	noisy := newQuestionsView()
	defer noisy.cancel()
	for _, v := range []*questionsView{&quiet, &noisy} {
		v.beginSnapshot()
		v.apply(&rafikiv1.QuestionChange{Seq: 1, Change: &rafikiv1.QuestionChange_Upsert{Upsert: questionRowFor("q_01", "work", 1, 1)}})
	}
	noisy.apply(&rafikiv1.QuestionChange{Change: &rafikiv1.QuestionChange_Heartbeat{Heartbeat: true}})
	for _, v := range []*questionsView{&quiet, &noisy} {
		v.apply(&rafikiv1.QuestionChange{Change: &rafikiv1.QuestionChange_SnapshotEnd{SnapshotEnd: true}})
		v.apply(&rafikiv1.QuestionChange{Seq: 2, Change: &rafikiv1.QuestionChange_Upsert{Upsert: questionRowFor("q_02", "work", 1, 2)}})
	}
	ck.Len(noisy.open, len(quiet.open), "a heartbeat changes nothing")
	for id, held := range quiet.open {
		got := noisy.get(id)
		ck.NotNil(got, "the heartbeat did not drop %s", id)
		if got != nil {
			ck.Eq(held.GetRev(), got.GetRev(), "the heartbeat did not change %s", id)
			ck.Eq(held.GetSeq(), got.GetSeq(), "the heartbeat did not change %s", id)
		}
	}

	// During a snapshot a heartbeat is not the end marker: the snapshot keeps
	// building into pending and nothing is published yet.
	v := newQuestionsView()
	defer v.cancel()
	v.beginSnapshot()
	v.apply(&rafikiv1.QuestionChange{Change: &rafikiv1.QuestionChange_Heartbeat{Heartbeat: true}})
	ck.True(v.snapshotting, "a heartbeat does not end the snapshot")
	v.apply(&rafikiv1.QuestionChange{Seq: 3, Change: &rafikiv1.QuestionChange_Upsert{Upsert: questionRowFor("q_03", "work", 1, 3)}})
	ck.Len(v.open, 0, "nothing is published before the snapshot ends")
	ck.Len(v.pending, 1, "the snapshot still builds into pending")
}

func TestQuestionSnapshotAfterReconnectReplacesTheView(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := questionsOverlayCockpit(t)

	// The first subscription: a consistent snapshot of two questions.
	c.applyQuestionsWatchOpen(questionsWatchOpened{})
	c.questionView.apply(&rafikiv1.QuestionChange{Seq: 1, Change: &rafikiv1.QuestionChange_Upsert{Upsert: questionRowFor("q_01", "work", 1, 1)}})
	c.questionView.apply(&rafikiv1.QuestionChange{Seq: 1, Change: &rafikiv1.QuestionChange_Upsert{Upsert: questionRowFor("q_02", "work", 1, 1)}})
	c.questionView.apply(&rafikiv1.QuestionChange{Change: &rafikiv1.QuestionChange_SnapshotEnd{SnapshotEnd: true}})
	ck.Eq(2, len(c.questionView.open), "both questions held")

	// A reconnect starts a fresh snapshot. q_02 was answered while the stream
	// was down, so the daemon no longer sends it and the view must lose it.
	c.applyQuestionsWatchOpen(questionsWatchOpened{})
	c.questionView.apply(&rafikiv1.QuestionChange{Seq: 2, Change: &rafikiv1.QuestionChange_Upsert{Upsert: questionRowFor("q_01", "work", 1, 2)}})
	c.questionView.apply(&rafikiv1.QuestionChange{Change: &rafikiv1.QuestionChange_SnapshotEnd{SnapshotEnd: true}})
	ck.Len(c.questionView.open, 1, "the snapshot replaces the view")
	ck.Nil(c.questionView.get("q_02"), "a question no longer present is gone")
	ck.NotNil(c.questionView.get("q_01"))
}

// ── the live feed, end to end ────────────────────────────────────────────────

func TestQuestionsWatchFillsTheHeldView(t *testing.T) {
	ck := assert.NewCollecting(t)
	s := newQuestionsTestControl()
	_, handler := rafikiv1connect.NewControlHandler(s)
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	c := NewCockpit(Options{BaseURL: server.URL})
	c.Update(tea.WindowSizeMsg{Width: 120, Height: 32})
	t.Cleanup(c.questionView.cancel)

	// The snapshot is queued first: a server stream's headers go out with its
	// first message, and the client call does not return until they do.
	s.changes <- &rafikiv1.QuestionChange{Seq: 1, Change: &rafikiv1.QuestionChange_Upsert{Upsert: questionRowFor("q_01", "work", 1, 1)}}
	s.changes <- &rafikiv1.QuestionChange{Change: &rafikiv1.QuestionChange_SnapshotEnd{SnapshotEnd: true}}

	opened, ok := c.openQuestionsWatch(0)().(questionsWatchOpened)
	ck.Require().True(ok, "opening the watch returns the opened stream")
	ck.Require().Nil(opened.err, "the fake daemon accepts it")
	receive := c.applyQuestionsWatchOpen(opened)
	ck.Require().NotNil(receive, "a receive is armed")

	select {
	case <-s.watched:
	case <-time.After(3 * time.Second):
		ck.True(false, "no WatchQuestions subscription")
	}
	_, receive = c.Update(receive())
	ck.Len(c.questionView.open, 0, "the snapshot is not published before its marker")
	_, receive = c.Update(receive())
	ck.Len(c.questionView.open, 1, "the snapshot landed")

	s.changes <- &rafikiv1.QuestionChange{Seq: 2, Change: &rafikiv1.QuestionChange_Upsert{Upsert: questionRowFor("q_01", "work", 2, 2)}}
	_, next := c.Update(receive())
	ck.NotNil(next, "the receive continues")
	ck.Eq(int64(2), c.questionView.get("q_01").GetRev(), "the live change applied")
}

// ── status line and rail ─────────────────────────────────────────────────────

func TestStatusLineCountsOpenOperatorTurnQuestions(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := questionsOverlayCockpit(t,
		questionRowFor("q_01", "work", 1, 1),
		questionRowFor("q_02", "work", 1, 2),
		questionRowFor("q_03", "work", 1, 3, func(q *rafikiv1.Question) { q.Turn = "asker" }),
	)
	c.closeQuestions()
	ck.Eq("2 questions · ^Q", c.questionStatus(), "two are the operator's to answer")
	ck.StrContains(ansi.Strip(c.View().Content), "2 questions · ^Q", "the count is on the status line")

	c.questionView.remove("q_02")
	ck.Eq("1 question · ^Q", c.questionStatus(), "one reads singular")
	c.questionView.remove("q_01")
	ck.Eq("", c.questionStatus(), "hidden at zero")
	ck.NotStrContains(ansi.Strip(c.View().Content), "question · ^Q", "nothing is drawn at zero")
}

// ── the overlay's record view ────────────────────────────────────────────────

func TestQuestionDetailShowsTheRecordAndItsThread(t *testing.T) {
	ck := assert.NewCollecting(t)
	q := questionRowFor("q_01", "work", 3, 7, func(q *rafikiv1.Question) {
		q.Recommended = "b"
		q.Reason = "the template is the only blocker"
		q.Options = []*rafikiv1.QuestionOption{
			{Key: "a", Label: "drop it", Detail: "removes the template condition"},
			{Key: "b", Label: "keep it"},
		}
		q.Events = []*rafikiv1.QuestionEvent{
			{Seq: 2, Kind: "reply", AuthorKind: "asker", Author: "c_12", Text: "it fails on found volumes"},
			{Seq: 1, Kind: "create", AuthorKind: "asker", Author: "c_12"},
		}
	})
	c := questionsOverlayCockpit(t, q)

	before := ansi.Strip(c.View().Content)
	ck.StrContains(before, "title of q_01")
	ck.StrContains(before, "b  keep it", "options show key and label")
	ck.StrContains(before, "Recommended: b keep it")
	ck.StrContains(before, "the template is the only blocker", "the reason is shown")
	ck.NotStrContains(before, "removes the template condition", "option detail starts collapsed")
	ck.StrContains(before, "it fails on found volumes", "the thread is shown")
	ck.True(strings.Index(before, "1 create") < strings.Index(before, "2 reply"),
		"the thread is in seq order, whatever order it arrived in")

	runQuestionsCmd(c, questionsSpecial(c, tea.KeyEnter))
	ck.StrContains(ansi.Strip(c.View().Content), "removes the template condition", "⏎ expands the option detail")
}

func TestQuestionHistoryTogglesAndPages(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := questionsOverlayCockpit(t, questionRowFor("q_01", "work", 1, 1))
	client := &questionsTestClient{}
	client.answered = [][]*rafikiv1.Question{
		{questionRowFor("q_10", "work", 1, 1, func(q *rafikiv1.Question) { q.State = "answered" })},
		{questionRowFor("q_11", "work", 1, 2, func(q *rafikiv1.Question) { q.State = "answered" })},
	}
	c.client = client

	runQuestionsCmd(c, questionsKey(c, 'h'))
	ck.Require().Len(client.listCalls, 1, "h fetches the answered page")
	ck.Eq("answered", client.listCalls[0].GetState(), "the answered history")
	ck.StrContains(ansi.Strip(c.View().Content), "title of q_10", "the answered question is listed")

	// Reaching the last row fetches the next page.
	runQuestionsCmd(c, questionsKey(c, 'j'))
	ck.Require().Len(client.listCalls, 2, "the next page was requested")
	ck.Eq("p1", client.listCalls[1].GetPageToken(), "the token from the first page")
	ck.StrContains(ansi.Strip(c.View().Content), "title of q_11", "the second page landed")

	runQuestionsCmd(c, questionsKey(c, 'h'))
	ck.False(c.questions.showHistory, "h toggles back")
	ck.StrContains(ansi.Strip(c.View().Content), "title of q_01", "the open view is back")
}

// A reply's response is a record the client asked for, and a watch change that
// landed while the call was in flight is newer: the response must not overwrite
// it, or the overlay shows older text and freezes an older revision.
func TestReplyResponseCannotOverwriteANewerWatchChange(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := questionsOverlayCockpit(t, questionRowFor("q_01", "work", 1, 1))
	client := &questionsTestClient{reply: &rafikiv1.Question{
		Id: "q_01", Rev: 1, Seq: 9, State: "open", Turn: "asker", Title: "the older copy",
	}}
	c.client = client

	runQuestionsCmd(c, questionsKey(c, 'r'))
	questionsType(c, "a reply")
	send := questionsSpecial(c, tea.KeyEnter)
	ck.Require().NotNil(send, "the reply is on its way")

	// The asker edits while the call is in flight.
	c.questionView.apply(&rafikiv1.QuestionChange{Seq: 12, Change: &rafikiv1.QuestionChange_Upsert{Upsert: questionRowFor("q_01", "work", 3, 12, func(q *rafikiv1.Question) {
		q.Title = "the newer copy"
	})}})

	runQuestionsCmd(c, send)
	held := c.questionView.get("q_01")
	ck.Require().NotNil(held)
	ck.Eq(int64(3), held.GetRev(), "the newer record survives the older response")
	ck.Eq("the newer copy", held.GetTitle(), "and so does its text")
	ck.StrContains(ansi.Strip(c.View().Content), "the newer copy", "the pane shows the newest text")
}

// A stale refusal keeps the WHOLE draft: the picked option key is offered again
// as the starting selection, not silently reset to the recommendation.
func TestStaleAnswerRefusalKeepsThePickedOptionKey(t *testing.T) {
	ck := assert.NewCollecting(t)
	q := questionRowFor("q_01", "work", 1, 1, func(q *rafikiv1.Question) {
		q.Recommended = "b"
		q.Options = []*rafikiv1.QuestionOption{{Key: "a", Label: "drop it"}, {Key: "b", Label: "keep it"}}
	})
	c := questionsOverlayCockpit(t, q)
	client := &questionsTestClient{answerErr: connect.NewError(connect.CodeFailedPrecondition, errors.New("question changed"))}
	c.client = client

	runQuestionsCmd(c, questionsKey(c, 'a'))
	ck.Eq(questionsPicking, c.questions.step)
	runQuestionsCmd(c, questionsKey(c, 'a')) // pick the option that is NOT recommended
	questionsType(c, "and some words")
	runQuestionsCmd(c, questionsSpecial(c, tea.KeyEnter))
	runQuestionsCmd(c, questionsKey(c, 'y'))
	ck.Len(client.answers, 1, "one attempt")

	ck.Eq(questionsIdle, c.questions.step, "the stale refusal drops to navigation")
	ck.Eq("a", c.questions.drafts["q_01"].key, "the picked key is kept")
	ck.Eq("and some words", c.questions.drafts["q_01"].text, "and so is the text")

	c.questionView.apply(&rafikiv1.QuestionChange{Seq: 7, Change: &rafikiv1.QuestionChange_Upsert{Upsert: questionRowFor("q_01", "work", 2, 7, func(q *rafikiv1.Question) {
		q.Recommended = "b"
		q.Options = []*rafikiv1.QuestionOption{{Key: "a", Label: "drop it"}, {Key: "b", Label: "keep it"}}
	})}})
	runQuestionsCmd(c, questionsKey(c, 'a'))
	ck.Eq(questionsPicking, c.questions.step)
	ck.Eq("a", c.questions.draft.key, "the kept key comes back")
	ck.Eq(0, c.questions.draft.option, "and it is the starting selection, not the recommendation")
	runQuestionsCmd(c, questionsSpecial(c, tea.KeyEnter))
	ck.Eq("and some words", c.questions.input.Value(), "the text comes back too")
	ck.Eq(int64(2), c.questions.draft.rev, "against the revision now held")
}

// A group accept needs an OPEN question that is the operator's turn: a final
// question has no decision left, and an asker-turn one is not the operator's to
// answer yet.
func TestGroupAcceptNeedsAnOpenOperatorTurnQuestion(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := questionsOverlayCockpit(t)
	c.client = &questionsTestClient{}
	c.questions.history = []*rafikiv1.Question{questionRowFor("q_10", "work", 1, 1, func(q *rafikiv1.Question) {
		q.State = "answered"
		q.GroupId = "g_01"
		q.Recommended = "b"
		q.Options = []*rafikiv1.QuestionOption{{Key: "b", Label: "keep it"}}
	})}
	c.questions.historyLoaded = true
	runQuestionsCmd(c, questionsKey(c, 'h'))
	ck.Require().True(c.questions.showHistory, "the history is up")

	runQuestionsCmd(c, questionsKey(c, 'A'))
	ck.Eq(questionsIdle, c.questions.step, "a final question cannot accept a group")
	ck.StrContains(c.questions.notice, "only an open question can be accepted")

	c2 := questionsOverlayCockpit(t, questionRowFor("q_01", "work", 1, 1, func(q *rafikiv1.Question) {
		q.Turn = "asker"
		q.GroupId = "g_01"
		q.Recommended = "b"
	}))
	c2.client = &questionsTestClient{}
	runQuestionsCmd(c2, questionsKey(c2, 'A'))
	ck.Eq(questionsIdle, c2.questions.step, "the asker's move is not the operator's to accept")
	ck.StrContains(c2.questions.notice, "asker's move")
}

// ── the feed's lifetime ──────────────────────────────────────────────────────

func TestQuestionsWatchIsCancelledWithTheCockpit(t *testing.T) {
	ck := assert.NewCollecting(t)
	s := newQuestionsTestControl()
	_, handler := rafikiv1connect.NewControlHandler(s)
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	c := NewCockpit(Options{BaseURL: server.URL})
	// Registered after server.Close, so it runs first: a failing run must not
	// leave the handler's stream open, which would block the server's shutdown
	// and turn one failed assertion into a hung suite.
	t.Cleanup(c.questionView.cancel)
	c.Update(tea.WindowSizeMsg{Width: 120, Height: 32})

	// The first message is what flushes the headers, so the open call returns.
	s.changes <- &rafikiv1.QuestionChange{Seq: 1, Change: &rafikiv1.QuestionChange_Upsert{Upsert: questionRowFor("q_01", "work", 1, 1)}}
	opened, ok := c.openQuestionsWatch(0)().(questionsWatchOpened)
	ck.Require().True(ok)
	ck.Require().Nil(opened.err)
	_ = c.applyQuestionsWatchOpen(opened)
	select {
	case <-s.watched:
	case <-time.After(3 * time.Second):
		ck.True(false, "no WatchQuestions subscription")
	}

	c.shutdown()
	select {
	case <-s.done:
	case <-time.After(3 * time.Second):
		ck.True(false, "shutdown did not cancel the watch")
	}
}

func TestQuestionsWatchRetriesWhatCanSucceedAndStopsOnATerminalError(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestCockpit("")
	t.Cleanup(c.questionView.cancel)
	c.client = &questionsTestClient{}

	// A refused subscription, a dropped connection and an unclassified failure
	// are all worth another attempt, on the same capped schedule the event
	// streams use.
	for i, want := range []time.Duration{time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second, 16 * time.Second, 30 * time.Second, 30 * time.Second} {
		cmd := c.applyQuestionsWatchOpen(questionsWatchOpened{err: connect.NewError(connect.CodeUnavailable, errors.New("daemon down"))})
		ck.Require().NotNil(cmd, "attempt %d arms a retry", i)
		ck.Eq(want, c.questionView.retry, "backoff after attempt %d", i)
	}
	ck.StrContains(c.notice, "Questions disconnected; retrying")
	cmd := c.applyQuestionsWatchEvent(questionsWatchEvent{questionsWatchOpened: questionsWatchOpened{err: errors.New("stream ended")}})
	ck.NotNil(cmd, "a dropped stream retries too")
	ck.Eq(30*time.Second, c.questionView.retry, "capped")

	// A bad credential or a daemon that does not serve the stream can never
	// succeed: the feed stops and says why, instead of dialling every 30s.
	for _, code := range []connect.Code{connect.CodeUnauthenticated, connect.CodeUnimplemented} {
		c.questionView.retry, c.questionView.stopped, c.notice = 5*time.Second, "", ""
		cmd := c.applyQuestionsWatchOpen(questionsWatchOpened{err: connect.NewError(code, errors.New("refused"))})
		ck.Nil(cmd, "%v must not retry", code)
		ck.Eq(time.Duration(0), c.questionView.retry, "%v clears the backoff", code)
		ck.StrContains(c.questionView.stopped, "refused", "%v is reported", code)
		ck.StrContains(c.notice, "Questions unavailable", "%v is reported on the status line", code)
	}
	cmd = c.applyQuestionsWatchEvent(questionsWatchEvent{questionsWatchOpened: questionsWatchOpened{err: connect.NewError(connect.CodePermissionDenied, errors.New("no"))}})
	ck.Nil(cmd, "the event path stops on a terminal error too")

	// A successful open is recovery: the reason is cleared.
	c.applyQuestionsWatchOpen(questionsWatchOpened{})
	ck.Eq("", c.questionView.stopped, "a live feed clears the terminal reason")
}

// ── the switch warning ───────────────────────────────────────────────────────

// A model switch closes the source child, so a question it still has open can
// never reach the asker. The form asks first, and its affirmative runs exactly
// the submit the operator pressed.
func TestSwitchWarnsBeforeClosingAChildWithOpenQuestions(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := switchFormFor(t, "scout")
	c.questionView.apply(&rafikiv1.QuestionChange{Seq: 1, Change: &rafikiv1.QuestionChange_Upsert{Upsert: questionRowFor("q_01", "work", 1, 1, func(q *rafikiv1.Question) {
		q.AskedBy = "c_src"
		q.Turn = "asker"
	})}})

	_, cmd := c.Update(tea.KeyPressMsg{Code: tea.KeyEnter})
	ck.Nil(cmd, "nothing is spawned until the warning is answered")
	ck.Require().NotNil(c.questionsAsk, "the switch asks first")
	ck.Eq(1, c.questionsAsk.count, "one open question")
	ck.Require().NotNil(c.form, "the form stays open behind the warning")
	ck.False(c.form.busy, "nothing was submitted")
	ck.StrContains(c.askPrompt(), "scout has 1 open question", "the warning names the child and the count")

	// Any other key cancels, and the form is left exactly as it was.
	_, cmd = c.Update(tea.KeyPressMsg{Code: 'n'})
	ck.Nil(cmd)
	ck.Nil(c.questionsAsk, "the warning is answered")
	ck.Require().NotNil(c.form, "a cancel keeps the form")
	ck.False(c.form.busy)

	// y goes ahead with the submit the operator pressed.
	_, _ = c.Update(tea.KeyPressMsg{Code: tea.KeyEnter})
	ck.Require().NotNil(c.questionsAsk)
	_, _ = c.Update(tea.KeyPressMsg{Code: 'y'})
	ck.Nil(c.questionsAsk, "the warning is answered")
	ck.Require().NotNil(c.form, "the form stays up until the outcome lands")
	ck.True(c.form.busy, "the switch was submitted")
}

// A CLONE keeps the source running, so its questions still reach their asker:
// no warning.
func TestCloneDoesNotWarnAboutTheSourcesQuestions(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := switchFormFor(t, "scout")
	c.form.inputs[fieldName].SetValue("scout-2")
	c.questionView.apply(&rafikiv1.QuestionChange{Seq: 1, Change: &rafikiv1.QuestionChange_Upsert{Upsert: questionRowFor("q_01", "work", 1, 1, func(q *rafikiv1.Question) {
		q.AskedBy = "c_src"
	})}})

	_, _ = c.Update(tea.KeyPressMsg{Code: tea.KeyEnter})
	ck.Nil(c.questionsAsk, "a clone closes nothing")
}

// ── refusals the clients own ─────────────────────────────────────────────────

func TestReplyIsRefusedOnAnAskerClosedQuestion(t *testing.T) {
	ck := assert.NewCollecting(t)
	q := questionRowFor("q_01", "work", 1, 1, func(q *rafikiv1.Question) { q.AskerClosed = true })
	c := questionsOverlayCockpit(t, q)
	c.client = &questionsTestClient{}

	runQuestionsCmd(c, questionsKey(c, 'r'))
	ck.Eq(questionsIdle, c.questions.step, "no reply box for a dead asker")
	ck.StrContains(c.questions.notice, "delivered to nobody")

	// Answer and withdraw still work: the record keeps the decision.
	runQuestionsCmd(c, questionsKey(c, 'w'))
	ck.Eq(questionsConfirming, c.questions.step, "withdraw stays available")
	runQuestionsCmd(c, questionsKey(c, 'y'))
	ck.Require().Len(c.questions.view.open, 0, "the question left the open view")
}

func TestWithdrawSendsTheFrozenRevision(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := questionsOverlayCockpit(t, questionRowFor("q_01", "work", 4, 1))
	client := &questionsTestClient{}
	c.client = client

	runQuestionsCmd(c, questionsKey(c, 'w'))
	ck.Eq(questionsConfirming, c.questions.step, "w asks first")
	runQuestionsCmd(c, questionsKey(c, 'y'))
	ck.Require().Len(client.withdrawals, 1)
	ck.Eq("q_01", client.withdrawals[0].GetId())
	ck.Eq(int64(4), client.withdrawals[0].GetExpectRev())
}
