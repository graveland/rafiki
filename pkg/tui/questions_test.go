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
	"go.graveland.dev/rafiki/pkg/tui/rail"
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
	withdrawErr error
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
	if f.withdrawErr != nil {
		return nil, f.withdrawErr
	}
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
	// A live feed has delivered its snapshot before an overlay holds anything.
	c.questionView.synced = true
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

// openQuestionView presses Enter on the list's selection.
func openQuestionView(t *testing.T, c *Cockpit) {
	t.Helper()
	runQuestionsCmd(c, questionsSpecial(c, tea.KeyEnter))
}

// questionCursorLine is the one screen row carrying the drawn option cursor.
func questionCursorLine(screen string) string {
	for _, line := range strings.Split(screen, "\n") {
		if strings.Contains(line, "▸") {
			return line
		}
	}
	return ""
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

// ── the list view ────────────────────────────────────────────────────────────

// Enter opens the full-width question view on the selected question.
func TestEnterOpensTheQuestionView(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := questionsOverlayCockpit(t, questionRowFor("q_01", "work", 1, 1))
	ck.Eq(questionsModeList, c.questions.mode, "the overlay opens on the list")

	openQuestionView(t, c)
	ck.Eq(questionsModeQuestion, c.questions.mode, "⏎ opens the question view")
	ck.Eq("q_01", c.questions.openID, "on the selected question")
	ck.StrContains(ansi.Strip(c.View().Content), "0. Other (your own answer)", "the Other row is drawn")
}

// ── the drawn cursor ─────────────────────────────────────────────────────────

// The cursor is rendered, and a down key moves the rendered line: the
// selection is never invisible.
func TestQuestionCursorIsRenderedAndMoves(t *testing.T) {
	ck := assert.NewCollecting(t)
	q := questionRowFor("q_01", "work", 1, 1, func(q *rafikiv1.Question) {
		q.Recommended = "b"
		q.Options = []*rafikiv1.QuestionOption{{Key: "a", Label: "drop it"}, {Key: "b", Label: "keep it"}}
	})
	c := questionsOverlayCockpit(t, q)
	openQuestionView(t, c)

	before := questionCursorLine(ansi.Strip(c.View().Content))
	ck.StrContains(before, "▸ 2. keep it", "the cursor starts on the recommended option and is drawn")

	runQuestionsCmd(c, questionsSpecial(c, tea.KeyDown))
	after := questionCursorLine(ansi.Strip(c.View().Content))
	ck.NotEq(before, after, "a down key moved the drawn cursor")
	ck.StrContains(after, "▸ 0. Other", "the cursor moved onto the Other row")
}

// questionLongRecord is a question taller than a short terminal's window: a
// body that folds over many lines, and a detail under every option. The drawn
// cursor therefore starts below the fold, which is the case the window has to
// scroll for.
func questionLongRecord() *rafikiv1.Question {
	return questionRowFor("q_01", "work", 1, 1, func(q *rafikiv1.Question) {
		q.Body = strings.Repeat("The volume has to be recreated before the template can be applied again. ", 12)
		q.Recommended = "a"
		q.Options = []*rafikiv1.QuestionOption{
			{Key: "a", Label: "keep the template", Detail: "nothing is recreated and the volume keeps its data"},
			{Key: "b", Label: "drop the template", Detail: "the volume is recreated from the last snapshot"},
			{Key: "c", Label: "rewrite the template", Detail: "the condition is narrowed to the found volumes"},
			{Key: "d", Label: "ask again later", Detail: "the question is withdrawn and reopened by the asker"},
		}
	})
}

// The option cursor is never moved out of the window: on a short terminal a
// long record would otherwise leave the operator answering with an option they
// cannot see. Every down key, and the reset after a stale refusal, brings the
// cursor's line back on screen.
func TestQuestionCursorStaysInViewOnAShortTerminal(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := questionsOverlayCockpit(t, questionLongRecord())
	client := &questionsTestClient{answerErr: connect.NewError(connect.CodeFailedPrecondition, errors.New("question changed"))}
	c.client = client
	c.Update(tea.WindowSizeMsg{Width: 60, Height: 14})
	openQuestionView(t, c)

	ck.StrContains(questionCursorLine(ansi.Strip(c.View().Content)), "▸ 1. keep the template",
		"the cursor's line is scrolled into view, not parked below the fold")

	for i := 0; i < 3; i++ {
		runQuestionsCmd(c, questionsSpecial(c, tea.KeyDown))
	}
	ck.Eq(3, c.questions.optionCursor, "three down keys moved the cursor to the last option")
	ck.StrContains(questionCursorLine(ansi.Strip(c.View().Content)), "▸ 4. ask again later",
		"the cursor is still drawn after several down keys")

	// A comment on the last option, sent against a revision the asker has
	// already moved past, resets the cursor onto the new recommended option at
	// the top of the list: the window must scroll back up to it.
	runQuestionsCmd(c, questionsKey(c, 'c'))
	send := questionsSpecial(c, tea.KeyEnter)
	ck.Require().NotNil(send, "the comment is on its way")
	c.questionView.apply(&rafikiv1.QuestionChange{Seq: 20, Change: &rafikiv1.QuestionChange_Upsert{Upsert: questionRowFor("q_01", "work", 2, 20, func(q *rafikiv1.Question) {
		q.Body = strings.Repeat("The volume has to be recreated before the template can be applied again. ", 12)
		q.Recommended = "x"
		q.Options = []*rafikiv1.QuestionOption{
			{Key: "x", Label: "recreate it now", Detail: "the volume is recreated from the last snapshot"},
			{Key: "y", Label: "wait for the asker", Detail: "the question is reopened once the asker answers"},
		}
	})}})
	runQuestionsCmd(c, send)
	ck.Require().Len(client.answers, 1, "one attempt")
	ck.Eq(0, c.questions.optionCursor, "the reset put the cursor on the new recommendation")
	ck.StrContains(questionCursorLine(ansi.Strip(c.View().Content)), "▸ 1. recreate it now",
		"the reset cursor is drawn, so the window scrolled back to it")
}

// Home, End and PgUp/PgDn park o.detailTop itself inside the rows, so a PgUp
// after End scrolls back instead of looking dead for many presses.
func TestQuestionPageKeysClampTheScroll(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := questionsOverlayCockpit(t, questionLongRecord())
	c.Update(tea.WindowSizeMsg{Width: 60, Height: 14})
	openQuestionView(t, c)
	_ = c.View()

	// A manual scroll is the operator's, not the cursor's: PgUp moves the
	// window off the cursor and the next frame leaves it there.
	openTop := c.questions.detailTop
	ck.True(openTop > 0, "the open scrolled to the cursor")
	runQuestionsCmd(c, questionsSpecial(c, tea.KeyPgUp))
	_ = c.View()
	ck.True(c.questions.detailTop < openTop, "PgUp is not undone by the cursor")
	runQuestionsCmd(c, questionsSpecial(c, tea.KeyHome))
	_ = c.View()
	ck.Eq(0, c.questions.detailTop, "Home returns to the top")

	runQuestionsCmd(c, questionsSpecial(c, tea.KeyEnd))
	_ = c.View()
	endTop := c.questions.detailTop
	ck.True(endTop > 0, "End scrolled to the bottom")
	ck.True(endTop < 1<<20, "End parks a real offset, not 1<<20")

	runQuestionsCmd(c, questionsSpecial(c, tea.KeyPgUp))
	_ = c.View()
	ck.True(c.questions.detailTop < endTop, "PgUp scrolls back after End")

	// PgDown past the bottom cannot accumulate either.
	runQuestionsCmd(c, questionsSpecial(c, tea.KeyEnd))
	_ = c.View()
	for i := 0; i < 3; i++ {
		runQuestionsCmd(c, questionsSpecial(c, tea.KeyPgDown))
		_ = c.View()
	}
	ck.True(c.questions.detailTop <= endTop, "PgDown past the end does not accumulate")
}

// ── answering ────────────────────────────────────────────────────────────────

// Enter on an option answers with the cursor's key immediately: no confirm
// step stands between the keystroke and the send.
func TestQuestionEnterAnswersWithTheCursorKeyImmediately(t *testing.T) {
	ck := assert.NewCollecting(t)
	q := questionRowFor("q_01", "work", 3, 1, func(q *rafikiv1.Question) {
		q.Recommended = "b"
		q.Options = []*rafikiv1.QuestionOption{{Key: "a", Label: "drop it"}, {Key: "b", Label: "keep it"}}
	})
	c := questionsOverlayCockpit(t, q)
	client := &questionsTestClient{}
	c.client = client
	openQuestionView(t, c)

	runQuestionsCmd(c, questionsSpecial(c, tea.KeyEnter))
	ck.Require().Len(client.answers, 1, "the first ⏎ sends; there is no confirm step")
	ck.Eq("b", client.answers[0].GetKey(), "the cursor's option key")
	ck.Eq("", client.answers[0].GetText(), "no comment was typed")
	ck.Eq(int64(3), client.answers[0].GetRev(), "at the frozen rev")
	// The only question was answered, so the overlay is gone with nothing left.
	ck.Nil(c.questions, "answering the last question closes the pane")
}

// A digit answers the list's selected question by number.
func TestQuestionDigitAnswersFromTheListView(t *testing.T) {
	ck := assert.NewCollecting(t)
	q := questionRowFor("q_01", "work", 1, 1, func(q *rafikiv1.Question) {
		q.Options = []*rafikiv1.QuestionOption{{Key: "a", Label: "drop it"}, {Key: "b", Label: "keep it"}}
	})
	c := questionsOverlayCockpit(t, q)
	client := &questionsTestClient{}
	c.client = client

	runQuestionsCmd(c, questionsKey(c, '2'))
	ck.Require().Len(client.answers, 1, "2 answers the selected question")
	ck.Eq("b", client.answers[0].GetKey(), "with the second option's key")
}

// A digit answers the open question by number too.
func TestDigitAnswersFromTheQuestionView(t *testing.T) {
	ck := assert.NewCollecting(t)
	q := questionRowFor("q_01", "work", 1, 1, func(q *rafikiv1.Question) {
		q.Options = []*rafikiv1.QuestionOption{{Key: "a", Label: "drop it"}, {Key: "b", Label: "keep it"}}
	})
	c := questionsOverlayCockpit(t, q)
	client := &questionsTestClient{}
	c.client = client
	openQuestionView(t, c)

	runQuestionsCmd(c, questionsKey(c, '1'))
	ck.Require().Len(client.answers, 1, "1 answers with the first option")
	ck.Eq("a", client.answers[0].GetKey())
}

// While an input is open every digit is a character, never a shortcut.
func TestQuestionDigitIsInertWhileAnInputIsOpen(t *testing.T) {
	ck := assert.NewCollecting(t)
	q := questionRowFor("q_01", "work", 1, 1, func(q *rafikiv1.Question) {
		q.Options = []*rafikiv1.QuestionOption{{Key: "a", Label: "drop it"}}
	})
	c := questionsOverlayCockpit(t, q)
	client := &questionsTestClient{}
	c.client = client
	openQuestionView(t, c)

	runQuestionsCmd(c, questionsKey(c, 'c'))
	ck.Eq(questionsTyping, c.questions.step, "c opens the comment input")
	questionsType(c, "10")
	ck.Eq("10", c.questions.input.Value(), "the digits reached the input")
	ck.Len(client.answers, 0, "a digit never answered while the input was open")
}

// 0 opens the Other input, whose text is the answer, sent with no key.
func TestQuestionZeroOpensOtherAndSendsTheTypedAnswer(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := questionsOverlayCockpit(t, questionRowFor("q_01", "work", 1, 1))
	client := &questionsTestClient{}
	c.client = client
	openQuestionView(t, c)

	runQuestionsCmd(c, questionsKey(c, '0'))
	ck.Eq(questionsTyping, c.questions.step, "0 opens the Other input")
	ck.Eq(questionOtherInput, c.questions.draft.input, "the Other input is focused")

	questionsType(c, "yes, the metad volume")
	runQuestionsCmd(c, questionsSpecial(c, tea.KeyEnter))
	ck.Require().Len(client.answers, 1, "⏎ sends the answer")
	ck.Eq("", client.answers[0].GetKey(), "Other names no key")
	ck.Eq("yes, the metad volume", client.answers[0].GetText(), "its text IS the answer")
}

// Other is required: an empty ⏎ says so and sends nothing.
func TestQuestionEmptyOtherSendsNothing(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := questionsOverlayCockpit(t, questionRowFor("q_01", "work", 1, 1))
	client := &questionsTestClient{}
	c.client = client
	openQuestionView(t, c)

	runQuestionsCmd(c, questionsKey(c, '0'))
	runQuestionsCmd(c, questionsSpecial(c, tea.KeyEnter))
	ck.Len(client.answers, 0, "an empty Other sent nothing")
	ck.Eq(questionsTyping, c.questions.step, "the input stays open")
	ck.StrContains(c.questions.notice, "type your answer")
}

// c on an option opens a comment input whose ⏎ answers with the option and the
// comment.
func TestQuestionCommentSendsTheOptionAndTheComment(t *testing.T) {
	ck := assert.NewCollecting(t)
	q := questionRowFor("q_01", "work", 2, 1, func(q *rafikiv1.Question) {
		q.Options = []*rafikiv1.QuestionOption{{Key: "a", Label: "drop it"}, {Key: "b", Label: "keep it"}}
	})
	c := questionsOverlayCockpit(t, q)
	client := &questionsTestClient{}
	c.client = client
	openQuestionView(t, c)

	runQuestionsCmd(c, questionsSpecial(c, tea.KeyDown)) // cursor to b
	runQuestionsCmd(c, questionsKey(c, 'c'))
	ck.Eq(questionsTyping, c.questions.step, "c opens the comment input")
	ck.StrContains(c.View().Content, "comment for 2:", "the input names the option by number")
	questionsType(c, "keep the template")
	runQuestionsCmd(c, questionsSpecial(c, tea.KeyEnter))

	ck.Require().Len(client.answers, 1, "⏎ sends")
	ck.Eq("b", client.answers[0].GetKey(), "the option key")
	ck.Eq("keep the template", client.answers[0].GetText(), "the comment")
	ck.Eq(int64(2), client.answers[0].GetRev(), "at the frozen rev")
}

// A reply is append-only: sending it keeps the question view open and clears
// the composer.
func TestReplyKeepsTheQuestionViewOpen(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := questionsOverlayCockpit(t, questionRowFor("q_01", "work", 1, 1))
	client := &questionsTestClient{}
	c.client = client
	openQuestionView(t, c)

	runQuestionsCmd(c, questionsKey(c, 'r'))
	ck.Eq(questionsTyping, c.questions.step, "r opens the reply composer")
	questionsType(c, "one more detail")
	runQuestionsCmd(c, questionsSpecial(c, tea.KeyEnter))

	ck.Require().Len(client.replies, 1, "⏎ sends the reply")
	ck.Eq("one more detail", client.replies[0].GetText())
	ck.Eq(questionsModeQuestion, c.questions.mode, "the question view stays open")
	ck.Eq(questionsIdle, c.questions.step, "the composer is closed")
	ck.Eq("", c.questions.input.Value(), "and cleared")
	ck.Eq("q_01", c.questions.openID, "on the same question")
}

// A reply consumes only the text it sent: an Other answer typed earlier, its
// cursor position and the comment beside it are still kept, so reopening them
// costs the operator nothing.
func TestQuestionReplyKeepsTheEarlierOtherAnswer(t *testing.T) {
	ck := assert.NewCollecting(t)
	q := questionRowFor("q_01", "work", 1, 1, func(q *rafikiv1.Question) {
		q.Options = []*rafikiv1.QuestionOption{{Key: "a", Label: "drop it"}}
	})
	c := questionsOverlayCockpit(t, q)
	client := &questionsTestClient{}
	c.client = client
	openQuestionView(t, c)

	runQuestionsCmd(c, questionsKey(c, '0'))
	questionsType(c, "my own answer")
	runQuestionsCmd(c, questionsSpecial(c, tea.KeyEscape))
	runQuestionsCmd(c, questionsKey(c, 'r'))
	questionsType(c, "one more detail")
	runQuestionsCmd(c, questionsSpecial(c, tea.KeyEnter))
	ck.Require().Len(client.replies, 1, "the reply was sent")

	kept, ok := c.questions.drafts["q_01"]
	ck.Require().True(ok, "the draft entry survives the reply")
	ck.Eq("my own answer", kept.otherText, "the Other answer typed earlier is still kept")
	ck.Eq("", kept.replyText, "only the reply text it sent is cleared")
	ck.True(kept.cursorSet, "the cursor position is still kept")

	runQuestionsCmd(c, questionsKey(c, '0'))
	ck.Eq("my own answer", c.questions.input.Value(), "and it comes back when Other opens again")
}

// Answering moves to the next open operator-turn question, and back to the
// list when none follows.
func TestQuestionAnswerAdvancesToTheNextOperatorQuestionThenList(t *testing.T) {
	ck := assert.NewCollecting(t)
	opts := func(q *rafikiv1.Question) {
		q.Options = []*rafikiv1.QuestionOption{{Key: "a", Label: "yes"}, {Key: "b", Label: "no"}}
	}
	c := questionsOverlayCockpit(t,
		questionRowFor("q_01", "work", 1, 1, opts),
		questionRowFor("q_02", "work", 1, 2, opts),
	)
	client := &questionsTestClient{}
	c.client = client
	openQuestionView(t, c)
	ck.Eq("q_01", c.questions.openID)

	runQuestionsCmd(c, questionsSpecial(c, tea.KeyEnter))
	ck.Require().Len(client.answers, 1)
	ck.Eq(questionsModeQuestion, c.questions.mode, "the next question opens in the question view")
	ck.Eq("q_02", c.questions.openID, "the next operator-turn question")

	runQuestionsCmd(c, questionsSpecial(c, tea.KeyEnter))
	ck.Require().Len(client.answers, 2)
	ck.Nil(c.questions, "with none left the overlay closes instead of showing an empty list")
	ck.StrContains(c.notice, "answered q_02", "the outcome survives the pane")
	ck.StrContains(c.notice, "no open questions")
}

// The last question answered from the list view closes the pane too, not only
// the question view's advance path.
func TestQuestionsOverlayClosesWhenTheLastQuestionIsAnsweredFromTheList(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := questionsOverlayCockpit(t, questionRowFor("q_01", "work", 1, 1, func(q *rafikiv1.Question) {
		q.Options = []*rafikiv1.QuestionOption{{Key: "a", Label: "yes"}}
	}))
	c.client = &questionsTestClient{}
	runQuestionsCmd(c, questionsKey(c, '1'))
	ck.Nil(c.questions, "answering the only question closes the overlay")
}

// A question answered or withdrawn elsewhere empties the feed under an open
// overlay: it closes rather than drawing an empty list.
func TestQuestionsOverlayClosesWhenTheWatchEmptiesIt(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := questionsOverlayCockpit(t, questionRowFor("q_01", "work", 1, 1))
	ck.Require().NotNil(c.questions)

	c.questionView.apply(&rafikiv1.QuestionChange{Seq: 2, Change: &rafikiv1.QuestionChange_RemovedId{RemovedId: "q_01"}})
	c.refreshQuestions()
	ck.Nil(c.questions, "the last open question left the view")
}

// With one still open the overlay stays, so the operator keeps working.
func TestQuestionsOverlayStaysOpenWhileAnyQuestionRemains(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := questionsOverlayCockpit(t,
		questionRowFor("q_01", "work", 1, 1),
		questionRowFor("q_02", "work", 1, 2))
	c.questionView.apply(&rafikiv1.QuestionChange{Seq: 3, Change: &rafikiv1.QuestionChange_RemovedId{RemovedId: "q_01"}})
	c.refreshQuestions()
	ck.NotNil(c.questions)
}

// The answered history is a view the operator chose; an empty open set does not
// take it away, and leaving it then closes the pane.
func TestQuestionsOverlayKeepsTheHistoryUpAndClosesWhenItIsLeft(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := questionsOverlayCockpit(t, questionRowFor("q_01", "work", 1, 1))
	c.client = &questionsTestClient{}
	c.questions.showHistory = true
	c.questions.historyLoaded = true
	c.questionView.apply(&rafikiv1.QuestionChange{Seq: 2, Change: &rafikiv1.QuestionChange_RemovedId{RemovedId: "q_01"}})
	c.refreshQuestions()
	ck.Require().NotNil(c.questions, "history stays open with nothing open")

	c.toggleQuestionHistory()
	ck.Nil(c.questions, "back to an empty open list closes it")
}

// ^Q with nothing open says so and opens nothing; before the first snapshot the
// view proves nothing, so it still opens.
func TestCtrlQDoesNotOpenAnEmptyQuestionsPane(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestCockpit("")
	c.Update(tea.WindowSizeMsg{Width: 120, Height: 32})
	t.Cleanup(c.questionView.cancel)

	c.Update(tea.KeyPressMsg{Code: 'q', Mod: tea.ModCtrl})
	ck.NotNil(c.questions, "no snapshot yet: an empty view is not evidence")
	c.closeQuestions()

	c.questionView.synced = true
	c.Update(tea.KeyPressMsg{Code: 'q', Mod: tea.ModCtrl})
	ck.Nil(c.questions, "a synced, empty queue opens nothing")
	ck.StrContains(c.notice, "No open questions")
}

// D dismisses the open question: WithdrawQuestion at the shown rev, no confirm.
func TestQuestionDismissSendsWithdrawWithoutConfirm(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := questionsOverlayCockpit(t, questionRowFor("q_01", "work", 4, 1))
	client := &questionsTestClient{}
	c.client = client
	openQuestionView(t, c)

	runQuestionsCmd(c, questionsKey(c, 'D'))
	ck.Require().Len(client.withdrawals, 1, "D sends the withdrawal on the first key")
	ck.Eq("q_01", client.withdrawals[0].GetId())
	ck.Eq(int64(4), client.withdrawals[0].GetExpectRev(), "at the shown rev")
	ck.Nil(c.questions, "the dismissed question was the last, so the pane closes")
	ck.StrContains(c.notice, "dismissed q_01")
}

// A failed withdrawal is reported with the operator's verb, not the RPC's: the
// wire keeps WithdrawQuestion, the message says dismiss.
func TestQuestionWithdrawFailureSaysDismiss(t *testing.T) {
	ck := assert.NewCollecting(t)
	down := connect.NewError(connect.CodeInternal, errors.New("store is down"))
	c := questionsOverlayCockpit(t, questionRowFor("q_01", "work", 1, 1))
	client := &questionsTestClient{withdrawErr: down}
	c.client = client
	openQuestionView(t, c)

	runQuestionsCmd(c, questionsKey(c, 'D'))
	ck.Require().Len(client.withdrawals, 1, "the dismissal was sent")
	ck.StrContains(c.questions.notice, "dismiss failed", "the failure names the operator's verb")
	ck.NotStrContains(c.questions.notice, "withdraw", "and never the RPC's")

	// The overlay can close while the call is in flight; the failure then goes
	// to the status line, with the same verb.
	c2 := questionsOverlayCockpit(t, questionRowFor("q_02", "work", 1, 1))
	c2.client = &questionsTestClient{withdrawErr: down}
	openQuestionView(t, c2)
	send := questionsKey(c2, 'D')
	c2.closeQuestions()
	runQuestionsCmd(c2, send)
	ck.StrContains(c2.notice, "dismiss failed", "the status line names it too")
}

// ── frozen revisions ─────────────────────────────────────────────────────────

// A watch change arriving after an input opened must not move the rev the
// operator selected: the answer binds to the revision they read.
func TestQuestionWatchChangeCannotMoveAFrozenAnswerRev(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := questionsOverlayCockpit(t, questionRowFor("q_01", "work", 1, 1))
	client := &questionsTestClient{}
	c.client = client
	openQuestionView(t, c)

	runQuestionsCmd(c, questionsKey(c, '0'))
	ck.Eq(int64(1), c.questions.draft.rev, "frozen at open")

	c.questionView.apply(&rafikiv1.QuestionChange{Seq: 5, Change: &rafikiv1.QuestionChange_Upsert{Upsert: questionRowFor("q_01", "work", 2, 5)}})
	ck.Eq(int64(1), c.questions.draft.rev, "a watch upsert does not move the frozen rev")

	questionsType(c, "yes")
	runQuestionsCmd(c, questionsSpecial(c, tea.KeyEnter))
	ck.Require().Len(client.answers, 1)
	ck.Eq(int64(1), client.answers[0].GetRev(), "sent at the frozen rev, not the newest")
}

// A stale refusal keeps the cursor's option, the comment, the Other text and
// the reply text, and says what changed.
func TestQuestionStaleRefusalKeepsTheCursorCommentOtherAndReply(t *testing.T) {
	ck := assert.NewCollecting(t)
	q := questionRowFor("q_01", "work", 1, 1, func(q *rafikiv1.Question) {
		q.Recommended = "b"
		q.Options = []*rafikiv1.QuestionOption{{Key: "a", Label: "drop it"}, {Key: "b", Label: "keep it"}}
	})
	c := questionsOverlayCockpit(t, q)
	client := &questionsTestClient{answerErr: connect.NewError(connect.CodeFailedPrecondition, errors.New("question changed"))}
	c.client = client
	openQuestionView(t, c)

	// A comment on the recommended option, cancelled: kept.
	runQuestionsCmd(c, questionsKey(c, 'c'))
	questionsType(c, "why not")
	runQuestionsCmd(c, questionsSpecial(c, tea.KeyEscape))
	// Other text, cancelled: kept.
	runQuestionsCmd(c, questionsKey(c, '0'))
	questionsType(c, "my own answer")
	runQuestionsCmd(c, questionsSpecial(c, tea.KeyEscape))
	// Reply text, cancelled: kept.
	runQuestionsCmd(c, questionsKey(c, 'r'))
	questionsType(c, "a reply")
	runQuestionsCmd(c, questionsSpecial(c, tea.KeyEscape))

	// Back onto the recommended option, open the comment again and send it
	// against a revision the watch has already moved past.
	runQuestionsCmd(c, questionsSpecial(c, tea.KeyUp))
	runQuestionsCmd(c, questionsKey(c, 'c'))
	c.questionView.apply(&rafikiv1.QuestionChange{Seq: 9, Change: &rafikiv1.QuestionChange_Upsert{Upsert: questionRowFor("q_01", "work", 2, 9, func(q *rafikiv1.Question) {
		q.Recommended = "b"
		q.Options = []*rafikiv1.QuestionOption{{Key: "a", Label: "drop it"}, {Key: "b", Label: "keep it"}}
	})}})
	runQuestionsCmd(c, questionsSpecial(c, tea.KeyEnter))
	ck.Require().Len(client.answers, 1, "one attempt")

	ck.Eq(questionsIdle, c.questions.step, "a stale refusal drops back to the question view")
	ck.Nil(c.questions.draft, "no automatic retry holds the draft open")
	kept := c.questions.drafts["q_01"]
	ck.Eq("b", kept.cursorKey, "the cursor's option is kept")
	ck.Eq("why not", kept.commentText, "the comment is kept")
	ck.Eq("my own answer", kept.otherText, "the Other text is kept")
	ck.Eq("a reply", kept.replyText, "the reply is kept")
	ck.StrContains(c.questions.notice, "question changed (rev 1 → 2)", "the refusal names both revisions")
	ck.Eq(1, c.questions.optionCursor, "the cursor returns to the kept option")

	// Reopening the comment restores its text.
	runQuestionsCmd(c, questionsKey(c, 'c'))
	ck.Eq("why not", c.questions.input.Value(), "the comment comes back")
	ck.Len(client.answers, 1, "nothing was retried behind the operator's back")
}

// A refusal can beat the watch update, leaving the shown and the current
// revision the same: the notice then says the question changed without naming a
// change that has not been seen.
func TestQuestionStaleNoticeOmitsEqualRevisions(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := questionsOverlayCockpit(t, questionRowFor("q_01", "work", 2, 1))
	client := &questionsTestClient{answerErr: connect.NewError(connect.CodeFailedPrecondition, errors.New("question changed"))}
	c.client = client
	openQuestionView(t, c)

	runQuestionsCmd(c, questionsKey(c, '0'))
	questionsType(c, "my own answer")
	runQuestionsCmd(c, questionsSpecial(c, tea.KeyEnter))
	ck.Require().Len(client.answers, 1, "one attempt")
	ck.Eq("question changed", c.questions.notice, "no revisions are named when they are the same")
}

// A reply's response is a record the client asked for, and a watch change that
// landed while the call was in flight is newer: the response must not overwrite
// it, or the overlay shows older text and freezes an older revision.
func TestQuestionReplyResponseCannotOverwriteANewerWatchChange(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := questionsOverlayCockpit(t, questionRowFor("q_01", "work", 1, 1))
	client := &questionsTestClient{reply: &rafikiv1.Question{
		Id: "q_01", Rev: 1, Seq: 9, State: "open", Turn: "asker", Title: "the older copy",
	}}
	c.client = client
	openQuestionView(t, c)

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

// ── group accept ─────────────────────────────────────────────────────────────

// A sends immediately, exactly the frozen list: a question edited while the
// call is in flight is answered at the revision the operator saw.
func TestQuestionGroupAcceptSendsExactlyTheFrozenList(t *testing.T) {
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

	send := questionsKey(c, 'A')
	ck.Require().NotNil(send, "A sends on the first key; there is no preview to confirm")
	d := c.questions.draft
	ck.Require().NotNil(d)
	ck.Len(d.items, 2, "only operator-turn questions with a recommendation")
	ck.Eq("q_01", d.items[0].GetId())
	ck.Eq("q_03", d.items[1].GetId())

	// The held view moves while the call is in flight: the frozen list must not
	// answer the new revision or the question the operator never saw.
	c.questionView.apply(&rafikiv1.QuestionChange{Seq: 20, Change: &rafikiv1.QuestionChange_Upsert{Upsert: group("q_01", 2, 20, "operator", "b")}})
	c.questionView.apply(&rafikiv1.QuestionChange{Seq: 21, Change: &rafikiv1.QuestionChange_Upsert{Upsert: group("q_05", 1, 21, "operator", "b")}})

	runQuestionsCmd(c, send)
	ck.Require().Len(client.groups, 1, "A sent")
	ck.Eq("g_01", client.groups[0].GetGroupId(), "the group")
	ck.Require().Len(client.groups[0].GetItems(), 2, "exactly the frozen list")
	ck.Eq("q_01", client.groups[0].GetItems()[0].GetId())
	ck.Eq(int64(1), client.groups[0].GetItems()[0].GetRev(), "the revision that was frozen, not the newer one")
	ck.Eq("q_03", client.groups[0].GetItems()[1].GetId())
	ck.Eq(int64(1), client.groups[0].GetItems()[1].GetRev())
}

// A group draft freezes no revision of its own, so a refused accept names no
// revision at all: "rev 0 -> 5" would invent a change the operator never saw.
func TestQuestionGroupRefusalNamesNoRevision(t *testing.T) {
	ck := assert.NewCollecting(t)
	group := func(rev, seq int64) *rafikiv1.Question {
		return questionRowFor("q_01", "work", rev, seq, func(q *rafikiv1.Question) {
			q.GroupId = "g_01"
			q.Recommended = "b"
			q.Options = []*rafikiv1.QuestionOption{{Key: "b", Label: "keep it"}}
		})
	}
	c := questionsOverlayCockpit(t, group(1, 1))
	client := &questionsTestClient{groupErr: connect.NewError(connect.CodeFailedPrecondition, errors.New("question changed"))}
	c.client = client

	send := questionsKey(c, 'A')
	ck.Require().NotNil(send, "A sends on the first key")
	// The round moved on while the accept was in flight.
	c.questionView.apply(&rafikiv1.QuestionChange{Seq: 5, Change: &rafikiv1.QuestionChange_Upsert{Upsert: group(5, 5)}})
	runQuestionsCmd(c, send)
	ck.Require().Len(client.groups, 1, "one attempt")
	ck.Eq("question changed", c.questions.notice, "no revision is named for a group accept")
}

func TestQuestionGroupAcceptRefusesAQuestionWithNoGroup(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := questionsOverlayCockpit(t, questionRowFor("q_01", "work", 1, 1))
	c.client = &questionsTestClient{}

	runQuestionsCmd(c, questionsKey(c, 'A'))
	ck.Eq(questionsIdle, c.questions.step, "nothing to freeze")
	ck.StrContains(c.questions.notice, "not part of a group")
}

// A group accept needs an OPEN question that is the operator's turn: a final
// question has no decision left, and an asker-turn one is not the operator's to
// answer yet.
func TestQuestionGroupAcceptNeedsAnOpenOperatorTurnQuestion(t *testing.T) {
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

// ── rendering ────────────────────────────────────────────────────────────────

// The question view shows the whole record: numbered options with their
// details expanded, the recommendation and reason, Other, and the thread.
func TestQuestionViewShowsTheRecordAndItsThread(t *testing.T) {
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
			{Seq: 1, Kind: "create", AuthorKind: "asker", Author: "c_12", Rev: 1},
		}
	})
	c := questionsOverlayCockpit(t, q)
	c.Update(tea.WindowSizeMsg{Width: 120, Height: 80})
	openQuestionView(t, c)

	screen := ansi.Strip(c.View().Content)
	ck.StrContains(screen, "title of q_01")
	ck.StrContains(screen, "1. drop it", "options are numbered in the agent's order")
	ck.StrContains(screen, "2. keep it (recommended)", "the recommendation is marked")
	ck.StrContains(screen, "removes the template condition", "option detail is shown without expanding")
	ck.StrContains(screen, "the template is the only blocker", "the reason is shown")
	ck.StrContains(screen, "0. Other (your own answer)", "Other is the final numbered row")
	ck.StrContains(screen, "it fails on found volumes", "the thread is shown")
	ck.True(strings.Index(screen, "agent › asked (rev 1)") < strings.Index(screen, "agent › it fails on found volumes"),
		"the thread is in seq order, whatever order it arrived in")
}

// A question that is the asker's move says so in the question view, and the
// answer form stays usable: an answer is accepted on either turn.
func TestQuestionViewShowsTheAskerTurnHint(t *testing.T) {
	ck := assert.NewCollecting(t)
	q := questionRowFor("q_01", "work", 1, 1, func(q *rafikiv1.Question) {
		q.Turn = "asker"
		q.Options = []*rafikiv1.QuestionOption{{Key: "a", Label: "drop it"}}
	})
	c := questionsOverlayCockpit(t, q)
	client := &questionsTestClient{}
	c.client = client
	openQuestionView(t, c)

	ck.StrContains(ansi.Strip(c.View().Content), "waiting on agent", "the question view says who the ball is with")

	runQuestionsCmd(c, questionsSpecial(c, tea.KeyEnter))
	ck.Require().Len(client.answers, 1, "the answer form is still usable on the asker's turn")
	ck.Eq("a", client.answers[0].GetKey())

	// The operator's own turn is not waiting on anyone.
	c2 := questionsOverlayCockpit(t, questionRowFor("q_02", "work", 1, 1))
	openQuestionView(t, c2)
	ck.NotStrContains(ansi.Strip(c2.View().Content), "waiting on agent", "an operator-turn question shows no hint")
}

// Each event kind renders as the conversation line the design names.
func TestQuestionConversationRendersEachEventKind(t *testing.T) {
	ck := assert.NewCollecting(t)
	q := questionRowFor("q_01", "work", 2, 1, func(q *rafikiv1.Question) {
		q.Events = []*rafikiv1.QuestionEvent{
			{Seq: 1, Kind: "create", AuthorKind: "asker", Rev: 1},
			{Seq: 2, Kind: "reply", AuthorKind: "operator", Text: "first note"},
			{Seq: 3, Kind: "reply", AuthorKind: "asker", Text: "second note"},
			{Seq: 4, Kind: "edit", AuthorKind: "asker", Rev: 2},
			{Seq: 5, Kind: "withdraw", AuthorKind: "asker", Rev: 2},
			{Seq: 6, Kind: "withdraw", AuthorKind: "operator", Rev: 2},
			{Seq: 7, Kind: "answer", AuthorKind: "operator", Text: "done", Rev: 2},
		}
	})
	c := questionsOverlayCockpit(t, q)
	c.Update(tea.WindowSizeMsg{Width: 120, Height: 80})
	openQuestionView(t, c)

	screen := ansi.Strip(c.View().Content)
	for _, want := range []string{
		"agent › asked (rev 1)",
		"you › first note",
		"agent › second note",
		"· agent updated the question (rev 3)",
		"· agent withdrew the question",
		"· you dismissed the question",
		"· answered: done",
	} {
		ck.StrContains(screen, want)
	}
}

// The edit event stores the revision it REPLACED (pkg/questionsdb/write.go
// records expectRev), so the thread names the revision the edit produced, the
// same number the web and the app show.
func TestQuestionEditLineNamesTheRevisionTheEditProduced(t *testing.T) {
	ck := assert.NewCollecting(t)
	q := questionRowFor("q_01", "work", 3, 1)
	ck.Eq("· agent updated the question (rev 3)", conversationLine(q, &rafikiv1.QuestionEvent{Kind: "edit", AuthorKind: "asker", Rev: 2}),
		"the stored revision is the one replaced, so the line names the next one")
	ck.Eq("· agent updated the question (rev 2)", conversationLine(q, &rafikiv1.QuestionEvent{Kind: "edit", AuthorKind: "asker", Rev: 1}),
		"and the same for the first edit")
}

// ── free text and refusals the clients own ───────────────────────────────────

func TestQuestionFreeTextAnswerSendsAnEmptyKeyAtTheFrozenRev(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := questionsOverlayCockpit(t, questionRowFor("q_01", "work", 1, 1))
	client := &questionsTestClient{}
	c.client = client
	openQuestionView(t, c)

	runQuestionsCmd(c, questionsKey(c, '0'))
	questionsType(c, "yes, send it to the metad volume")
	runQuestionsCmd(c, questionsSpecial(c, tea.KeyEnter))
	ck.Require().Len(client.answers, 1, "the first ⏎ sends; there is no confirm step")
	ck.Eq("", client.answers[0].GetKey(), "a free-text answer names no key")
	ck.Eq("yes, send it to the metad volume", client.answers[0].GetText(), "the typed text")
	ck.Eq(int64(1), client.answers[0].GetRev(), "at the frozen rev")
	ck.Eq("q_01", client.answers[0].GetId(), "for the selected question")
}

func TestQuestionReplyIsRefusedOnAnAskerClosedQuestion(t *testing.T) {
	ck := assert.NewCollecting(t)
	q := questionRowFor("q_01", "work", 1, 1, func(q *rafikiv1.Question) { q.AskerClosed = true })
	c := questionsOverlayCockpit(t, q)
	client := &questionsTestClient{}
	c.client = client
	openQuestionView(t, c)

	runQuestionsCmd(c, questionsKey(c, 'r'))
	ck.Eq(questionsIdle, c.questions.step, "no reply box for a dead asker")
	ck.StrContains(c.questions.notice, "delivered to nobody")

	// Dismiss still works: the record keeps the decision.
	runQuestionsCmd(c, questionsKey(c, 'D'))
	ck.Require().Len(client.withdrawals, 1, "dismiss stays available")
	ck.Len(c.questionView.open, 0, "the question left the open view")
	ck.Nil(c.questions, "and with nothing else open the pane closes")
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

// A connection can die without either end reporting it. The daemon's heartbeat
// is what makes silence mean that, so a stream that says nothing is abandoned.
func TestQuestionsWatchAbandonsASilentStream(t *testing.T) {
	ck := assert.NewCollecting(t)
	setQuestionsTiming(t, &questionsWatchIdle, 100*time.Millisecond)
	_, c, receive := openFakeQuestionsWatch(t)

	done := make(chan tea.Msg, 1)
	go func() { done <- receive() }()
	select {
	case msg := <-done:
		ev, ok := msg.(questionsWatchEvent)
		ck.Require().True(ok)
		ck.Require().NotNil(ev.err, "silence ends the stream")
		_, retry := c.Update(ev)
		ck.NotNil(retry, "and a reconnect is armed")
	case <-time.After(3 * time.Second):
		ck.True(false, "the receive never gave up on a silent stream")
	}
}

// A live stream can still have lost a change, so an old one is replaced: the
// new snapshot is the reconcile.
func TestQuestionsWatchResnapshotsAnOldStream(t *testing.T) {
	ck := assert.NewCollecting(t)
	setQuestionsTiming(t, &questionsResyncEvery, time.Nanosecond)
	s, c, receive := openFakeQuestionsWatch(t)

	s.changes <- &rafikiv1.QuestionChange{Change: &rafikiv1.QuestionChange_Heartbeat{Heartbeat: true}}
	_, reopen := c.Update(receive())
	ck.Require().NotNil(reopen)

	// The abandoned handler reads the same channel: it must be gone first.
	select {
	case <-s.done:
	case <-time.After(3 * time.Second):
		ck.Require().True(false, "the old stream was not cancelled")
	}
	s.changes <- &rafikiv1.QuestionChange{Change: &rafikiv1.QuestionChange_SnapshotEnd{SnapshotEnd: true}}
	opened, ok := reopen().(questionsWatchOpened)
	ck.Require().True(ok, "the reconcile opens a new stream")
	ck.Require().Nil(opened.err)
	_, receive = c.Update(opened)
	ck.Len(c.questionView.open, 1, "the old view stays up until the new snapshot ends")
	c.Update(receive())
	ck.Len(c.questionView.open, 0, "the new snapshot drops what is no longer open")
	ck.Eq("", c.notice, "a reconcile is not a disconnection")
}

// openFakeQuestionsWatch brings a cockpit to the live part of a watch holding
// one question, and returns the armed receive.
func openFakeQuestionsWatch(t *testing.T) (*questionsTestControl, *Cockpit, tea.Cmd) {
	t.Helper()
	s := newQuestionsTestControl()
	_, handler := rafikiv1connect.NewControlHandler(s)
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	c := NewCockpit(Options{BaseURL: server.URL})
	c.Update(tea.WindowSizeMsg{Width: 120, Height: 32})
	t.Cleanup(c.questionView.cancel)

	s.changes <- &rafikiv1.QuestionChange{Seq: 1, Change: &rafikiv1.QuestionChange_Upsert{Upsert: questionRowFor("q_01", "work", 1, 1)}}
	s.changes <- &rafikiv1.QuestionChange{Change: &rafikiv1.QuestionChange_SnapshotEnd{SnapshotEnd: true}}
	opened, ok := c.openQuestionsWatch(0)().(questionsWatchOpened)
	if !ok || opened.err != nil {
		t.Fatalf("open the watch: %v", opened.err)
	}
	receive := c.applyQuestionsWatchOpen(opened)
	_, receive = c.Update(receive())
	_, receive = c.Update(receive())
	return s, c, receive
}

func setQuestionsTiming(t *testing.T, v *time.Duration, d time.Duration) {
	t.Helper()
	old := *v
	*v = d
	t.Cleanup(func() { *v = old })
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
	view := c.View().Content
	ck.StrContains(ansi.Strip(view), "2 questions · ^Q", "the count is on the status line")
	// The count is a reversed warning chip -- the ask banner's own look -- so
	// it is not grey status text and cannot be mistaken for one.
	badge := styleAskBanner.Render(" ‼ 2 questions · ^Q ")
	ck.StrContains(view, badge, "the count carries the ask banner's styling")
	// It sits at the LEFT EDGE, ahead of the status text, so its position is a
	// stable anchor rather than trailing whatever the line happens to say.
	statusLine := statusLineContaining(t, view, "2 questions · ^Q")
	ck.True(strings.HasPrefix(ansi.Strip(statusLine), " ‼ 2 questions · ^Q "),
		"badge must be leftmost on the status line: %q", ansi.Strip(statusLine))
	ck.StrContains(ansi.Strip(statusLine), "connecting", "the status text follows the badge")

	c.questionView.remove("q_02")
	ck.Eq("1 question · ^Q", c.questionStatus(), "one reads singular")
	ck.StrContains(c.View().Content, styleAskBanner.Render(" ‼ 1 question · ^Q "), "the singular badge is styled too")
	c.questionView.remove("q_01")
	ck.Eq("", c.questionStatus(), "hidden at zero")
	ck.NotStrContains(ansi.Strip(c.View().Content), "question · ^Q", "nothing is drawn at zero")
	ck.NotStrContains(c.View().Content, "‼", "no badge survives at zero")
}

// The badge keeps its own reversed style beside an alert notice's red bold, and
// the status text is clipped to make room for it rather than the badge wrapping.
func TestQuestionBadgeSurvivesAlertNoticeAndClipsStatusText(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := questionsOverlayCockpit(t, questionRowFor("q_01", "work", 1, 1))
	c.closeQuestions()
	c.Update(tea.WindowSizeMsg{Width: 44, Height: 32})
	long := strings.Repeat("x", 200)
	c.setAlert(long)

	view := c.View().Content
	statusLine := statusLineContaining(t, view, "1 question · ^Q")
	badge := styleAskBanner.Render(" ‼ 1 question · ^Q ")
	room := 44 - ansi.StringWidth(badge) - 1
	ck.StrContains(statusLine, badge, "the chip keeps its own style beside an alert")
	ck.StrContains(statusLine, styleError.Bold(true).Render(clip(long, room)),
		"the alert text is clipped to the room left, keeping its red bold style")
	ck.LessOrEqual(ansi.StringWidth(ansi.Strip(statusLine)), 44,
		"status line must not exceed the window: %q", ansi.Strip(statusLine))
}

// At a width narrower than the badge itself the badge clips rather than wrapping
// or shoving the line past the window; the status text is dropped.
func TestQuestionBadgeClipsWhenNarrowerThanTheWindow(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := questionsOverlayCockpit(t, questionRowFor("q_01", "work", 1, 1))
	c.closeQuestions()
	c.Update(tea.WindowSizeMsg{Width: 12, Height: 32})

	view := c.View().Content
	statusLine := statusLineContaining(t, view, "‼")
	ck.LessOrEqual(ansi.StringWidth(ansi.Strip(statusLine)), 12,
		"narrow status line must stay within 12 columns: %q", ansi.Strip(statusLine))
	ck.StrContains(ansi.Strip(statusLine), "‼", "the badge still leads the line")
}

// statusLineContaining returns the rendered row (still carrying its styles)
// whose visible text holds needle.
func statusLineContaining(t *testing.T, view, needle string) string {
	t.Helper()
	for _, line := range strings.Split(view, "\n") {
		if strings.Contains(ansi.Strip(line), needle) {
			return line
		}
	}
	t.Fatalf("no rendered line contains %q:\n%s", needle, ansi.Strip(view))
	return ""
}

// ── answered history ─────────────────────────────────────────────────────────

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

// The question view is reachable from the answered history, and there it is
// still the question view: it carries its own help line, not the history's.
func TestQuestionHistoryKeepsTheQuestionViewHelpLine(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := questionsOverlayCockpit(t)
	client := &questionsTestClient{}
	client.answered = [][]*rafikiv1.Question{
		{questionRowFor("q_10", "work", 1, 1, func(q *rafikiv1.Question) { q.State = "answered" })},
	}
	c.client = client

	runQuestionsCmd(c, questionsKey(c, 'h'))
	ck.Require().True(c.questions.showHistory, "the history is up")
	ck.StrContains(ansi.Strip(c.View().Content), "h open questions", "the history list keeps the history help line")

	openQuestionView(t, c)
	ck.Eq(questionsModeQuestion, c.questions.mode, "a history row opens in the question view")
	screen := ansi.Strip(c.View().Content)
	ck.StrContains(screen, "D dismiss", "the question view's own help line")
	ck.NotStrContains(screen, "h open questions", "not the history's")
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

// The list heading and the preview's head name the asking agent, not the child
// id: nothing in the cockpit lets the operator look a child id up, so an id
// names nothing. A ledger that is not a child ledger is already a name and is
// shown as it stands.
func TestQuestionHeadsNameTheAskingChildNotItsID(t *testing.T) {
	ck := assert.NewCollecting(t)
	asked := questionRowFor("q_01", "child.c_child", 1, 1, func(q *rafikiv1.Question) {
		q.AskedBy = "c_child"
		q.AskedByName = "reviewer"
	})
	project := questionRowFor("q_02", "projects.rafiki", 1, 2)
	c := questionsOverlayCockpit(t, asked, project)
	c.rail.Seed([]*rafikiv1.ChildSummary{
		{ChildId: "c_root", Name: "Sentinel", Labels: map[string]string{}},
		{ChildId: "c_child", Name: "reviewer", Labels: map[string]string{rail.ParentLabel: "c_root"}},
	})
	c.questions.rebuild()

	screen := ansi.Strip(c.View().Content)
	ck.StrContains(screen, "Sentinel/reviewer", "the heading and the head name the asker's path")
	ck.NotStrContains(screen, "child.c_child", "the child ledger id is not shown")
	ck.StrContains(screen, "projects.rafiki", "a project ledger is already a name")
}

// A child the rail does not hold (another client's, or one that has left) has
// no path, so the name the question itself reports is used instead.
func TestQuestionHeadFallsBackToTheReportedName(t *testing.T) {
	ck := assert.NewCollecting(t)
	q := questionRowFor("q_01", "child.c_gone", 1, 1, func(q *rafikiv1.Question) {
		q.AskedBy = "c_gone"
		q.AskedByName = "worker"
	})
	c := questionsOverlayCockpit(t, q)

	screen := ansi.Strip(c.View().Content)
	ck.StrContains(screen, "worker", "the name the daemon reported is the fallback")
}
