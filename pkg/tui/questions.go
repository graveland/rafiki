// SPDX-License-Identifier: Apache-2.0

package tui

import (
	"context"
	"fmt"
	"io"
	"sort"
	"strings"
	"sync"
	"time"

	"charm.land/bubbles/v2/key"
	"charm.land/bubbles/v2/textinput"
	tea "charm.land/bubbletea/v2"
	"charm.land/glamour/v2"
	"connectrpc.com/connect"
	"github.com/charmbracelet/x/ansi"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
)

// The questions overlay (^Q) is the operator's inbox of asker questions. The
// list view groups the open questions by ledger and previews the selected one;
// Enter opens the question view, which is the record full width: title, body,
// the options numbered in the agent's order with their details shown, the
// Other row, and the thread below. The option list carries a drawn cursor, and
// answering is one keystroke: nothing is confirmed.
//
// The held state and the drawn overlay are separate on purpose. The
// WatchQuestions feed lives as long as the cockpit, because the status line
// counts open operator-turn questions while the overlay is closed, and a
// reconnect must never cost the count. Only the cursor, the drafts and the
// answered-history page belong to the overlay, and closing it throws those
// away.
const (
	questionsWriteTimeout    = 30 * time.Second
	questionsHistoryPage     = 50
	questionsWatchMaxBackoff = 30 * time.Second
)

// Vars so a test can shorten them.
var (
	// questionsWatchIdle is how long the watch may say nothing before it is
	// abandoned. The daemon sends a heartbeat every 15s, so silence this long
	// means the stream or the path to it is dead, which a connection does not
	// always report.
	questionsWatchIdle = 45 * time.Second
	// questionsResyncEvery is how old a stream may get before it is replaced.
	// The new snapshot is what reconciles a view that lost a change: the daemon
	// pushes only what was written through it, and only if the publish after the
	// commit succeeded.
	questionsResyncEvery = time.Minute
)

// questionsView is what the watch holds: the open questions by id, plus the
// snapshot being built and the reconnect backoff.
type questionsView struct {
	open    map[string]*rafikiv1.Question
	pending map[string]*rafikiv1.Question
	// snapshotting says the changes being applied belong to a snapshot that
	// has not ended yet, so they land in pending and replace the view whole
	// when the marker arrives. A reconnect therefore replaces what is held
	// rather than merging into it.
	snapshotting bool
	// synced says a snapshot has completed at least once, so an empty view
	// means "nothing is open" rather than "nothing has arrived yet". Only then
	// may the overlay refuse to open or close itself for being empty.
	synced bool
	retry  time.Duration
	// stopped is the terminal refusal that ended the feed (a bad credential, a
	// daemon that does not serve the stream). Empty while the feed is live or
	// retrying: a terminal error is not worth another attempt.
	stopped string
	ctx     context.Context
	cancel  context.CancelFunc
}

func newQuestionsView() questionsView {
	ctx, cancel := context.WithCancel(context.Background())
	return questionsView{open: make(map[string]*rafikiv1.Question), ctx: ctx, cancel: cancel}
}

// beginSnapshot starts a fresh view. The old one is kept until snapshot_end so
// a reconnect that fails mid-snapshot leaves the reader something true.
func (v *questionsView) beginSnapshot() {
	v.pending = make(map[string]*rafikiv1.Question)
	v.snapshotting = true
}

// apply folds one change, honouring the wire's ordering rule: a change is
// applied only when its seq is higher than the one held for that question.
// A heartbeat carries nothing and changes nothing; it only proves the stream is
// alive.
func (v *questionsView) apply(ch *rafikiv1.QuestionChange) {
	if ch == nil {
		return
	}
	if ch.GetHeartbeat() {
		return
	}
	if ch.GetSnapshotEnd() {
		if v.snapshotting {
			v.open, v.pending = v.pending, nil
			v.snapshotting = false
			v.synced = true
		}
		return
	}
	target := v.open
	if v.snapshotting {
		target = v.pending
	}
	if id := ch.GetRemovedId(); id != "" {
		held, ok := target[id]
		if !ok || ch.GetSeq() <= held.GetSeq() {
			return
		}
		delete(target, id)
		return
	}
	foldInto(target, ch.GetUpsert(), ch.GetSeq())
}

// foldInto installs q into target unless target already holds something at
// least as new. It is the ONE seq rule: the stream applies changes with it, and
// a response the client asked for (a reply's record) folds in with it too, so
// an older record can never overwrite a newer one whichever path it took.
func foldInto(target map[string]*rafikiv1.Question, q *rafikiv1.Question, seq int64) {
	if q == nil || q.GetId() == "" {
		return
	}
	if held, ok := target[q.GetId()]; ok && seq <= held.GetSeq() {
		return
	}
	if q.GetState() != "" && q.GetState() != "open" {
		// Only an open question belongs in the open view. The daemon sends a
		// final one as a removal, so this is the belt to that braces.
		delete(target, q.GetId())
		return
	}
	target[q.GetId()] = q
}

// fold installs a record the client already has in hand under the same rule.
func (v *questionsView) fold(q *rafikiv1.Question) {
	foldInto(v.open, q, q.GetSeq())
}

// sorted returns the open questions oldest first: the order an inbox is read
// in, and the order the group-accept list is built in.
func (v *questionsView) sorted() []*rafikiv1.Question {
	out := make([]*rafikiv1.Question, 0, len(v.open))
	for _, q := range v.open {
		out = append(out, q)
	}
	sortQuestions(out)
	return out
}

// awaitingOperator reports whether a question is the operator's to answer. It is
// the one waiting predicate in this overlay, and every queue, badge and
// accept-the-round check reads it: turn alone is not a waiting signal, because a
// final question still reads "operator" (it is nobody's move).
func awaitingOperator(q *rafikiv1.Question) bool {
	return q.GetState() == "open" && q.GetTurn() == "operator"
}

// operatorCount is the status line's number: open questions it is the
// operator's turn to answer.
func (v *questionsView) operatorCount() int {
	n := 0
	for _, q := range v.open {
		if awaitingOperator(q) {
			n++
		}
	}
	return n
}

func (v *questionsView) get(id string) *rafikiv1.Question { return v.open[id] }

// nothingOpen reports that the feed has delivered its snapshot and no question
// is open. Before the first snapshot an empty view proves nothing.
func (v *questionsView) nothingOpen() bool { return v.synced && len(v.open) == 0 }

func (v *questionsView) remove(id string) { delete(v.open, id) }

// groupQuestions is the frozen group-accept candidate set: open, the
// operator's turn, and carrying a recommendation.
func (v *questionsView) groupQuestions(group string) []*rafikiv1.Question {
	var out []*rafikiv1.Question
	for _, q := range v.open {
		if q.GetGroupId() != group || !awaitingOperator(q) {
			continue
		}
		if q.GetRecommended() == "" {
			continue
		}
		out = append(out, q)
	}
	sortQuestions(out)
	return out
}

func sortQuestions(qs []*rafikiv1.Question) {
	sort.SliceStable(qs, func(i, j int) bool {
		a, b := qs[i], qs[j]
		if at, bt := a.GetCreatedAt().AsTime(), b.GetCreatedAt().AsTime(); !at.Equal(bt) {
			return at.Before(bt)
		}
		return a.GetId() < b.GetId()
	})
}

// ── the drawn overlay ────────────────────────────────────────────────────────

type questionAction int

const (
	questionReply questionAction = iota
	questionAnswer
	questionWithdraw
	questionGroup
)

// String is the verb the operator reads in a failure line, not the RPC name:
// the withdrawal is the operator's DISMISS, so a failed one says so.
func (a questionAction) String() string {
	return [...]string{"reply", "answer", "dismiss", "group"}[a]
}

// questionsStep is whether an input owns the keys. Typing owns every key
// except the two that end it, which is what "shortcuts are inactive while
// typing" means.
type questionsStep int

const (
	questionsIdle questionsStep = iota
	questionsTyping
)

// questionsMode is which of the overlay's two screens is drawn: the grouped
// list, or one question full width.
type questionsMode int

const (
	questionsModeList questionsMode = iota
	questionsModeQuestion
)

// questionInput names the input a typing step belongs to, because Enter means
// something different for each: a reply appends, a comment answers with its
// option, Other is the answer itself.
type questionInput int

const (
	questionNoInput questionInput = iota
	questionCommentInput
	questionOtherInput
	questionReplyInput
)

// questionDraft is the payload an answer, reply, withdrawal or group accept
// will send. id and rev are frozen when the draft opens and never follow a
// watch change: an answer binds to the revision the operator selected it on.
type questionDraft struct {
	action questionAction
	id     string
	rev    int64
	group  string
	key    string
	text   string
	input  questionInput
	// items is the group accept's frozen list.
	items []*rafikiv1.QuestionRev

	// The rest is what a stale refusal keeps per question, so reopening costs
	// the operator nothing they typed or selected.
	cursorSet   bool
	cursorKey   string
	commentText string
	otherText   string
	replyText   string
}

type questionRow struct {
	group string
	// label is what the group heading shows. It is the ledger, except when the
	// ledger names a child (child.<id>), where it is that child's display path:
	// a child id is not something the operator can look up anywhere in the
	// cockpit, so it names nothing.
	label  string
	q      *rafikiv1.Question
	header bool
}

type questionsOverlay struct {
	view *questionsView

	// childPath names a child for display (parent/child/...), supplied by the
	// cockpit's rail. Nil when the overlay is built without one; empty when the
	// rail does not hold that child, in which case the name the question itself
	// reports is used instead.
	childPath func(string) string

	mode   questionsMode
	openID string

	rows   []questionRow
	cursor int
	top    int
	// detailTop scrolls the question view and the list preview.
	detailTop int
	// scrollToCursor asks the next question-view render to bring the drawn
	// cursor's line into the window. Only a cursor MOVE sets it, so a manual
	// PgUp/PgDn (which moves the window, not the cursor) is never undone.
	scrollToCursor bool
	// optionCursor is the drawn cursor over the option list: 0..len(options)-1
	// name the options, len(options) is the Other row.
	optionCursor int

	showHistory   bool
	history       []*rafikiv1.Question
	historyNext   string
	historyLoaded bool
	historyBusy   bool
	historyErr    string

	draft *questionDraft
	step  questionsStep
	input textinput.Model
	// drafts keeps the payload of a cancelled or stale draft per question, so a
	// refusal costs the operator a keystroke and not what they wrote: the
	// option under the cursor, the comment, the Other text and the reply all
	// come back, at a fresh revision.
	drafts map[string]questionDraft
	notice string
	busy   bool
}

func newQuestionsOverlay(v *questionsView) *questionsOverlay {
	in := textinput.New()
	in.Prompt = ""
	in.CharLimit = 8192
	in.Focus()
	return &questionsOverlay{
		view:   v,
		drafts: map[string]questionDraft{},
		input:  in,
	}
}

// current is the selected list question as it NOW stands. The row is only a
// handle: a watch change replaces the record, and the reader must see the
// newest text (and freeze the newest revision) rather than the copy the list
// was built from. A history row is final and never in the open view, so it
// falls back to the row's own record.
func (o *questionsOverlay) current() *rafikiv1.Question {
	if o.cursor < 0 || o.cursor >= len(o.rows) {
		return nil
	}
	q := o.rows[o.cursor].q
	if q == nil {
		return nil
	}
	if held := o.view.get(q.GetId()); held != nil {
		return held
	}
	return q
}

// viewed is the question the question view draws, as it now stands.
func (o *questionsOverlay) viewed() *rafikiv1.Question {
	if o.openID == "" {
		return nil
	}
	if held := o.view.get(o.openID); held != nil {
		return held
	}
	for _, row := range o.rows {
		if row.q != nil && row.q.GetId() == o.openID {
			return row.q
		}
	}
	return nil
}

// activeQuestion is the question a verb acts on: the one open in the question
// view, or the list selection.
func (o *questionsOverlay) activeQuestion() *rafikiv1.Question {
	if o.mode == questionsModeQuestion {
		return o.viewed()
	}
	return o.current()
}

// source is the list the left column draws: the held open questions, or the
// answered history when it is toggled on.
func (o *questionsOverlay) source() []*rafikiv1.Question {
	if o.showHistory {
		return o.history
	}
	return o.view.sorted()
}

// rowIndex finds the question's row, or -1.
func (o *questionsOverlay) rowIndex(id string) int {
	for i, row := range o.rows {
		if row.q != nil && row.q.GetId() == id {
			return i
		}
	}
	return -1
}

// rebuild recomputes the row list from the source, grouping by ledger and
// keeping the cursor on the question it was on whenever that question is
// still there. In the question view the open question wins, and a question
// that left the view drops back to the list rather than drawing a ghost.
func (o *questionsOverlay) rebuild() {
	prev := ""
	if o.mode == questionsModeQuestion && o.openID != "" {
		prev = o.openID
	} else if q := o.current(); q != nil {
		prev = q.GetId()
	}
	groups := map[string][]*rafikiv1.Question{}
	var names []string
	for _, q := range o.source() {
		ledger := q.GetLedger()
		if _, ok := groups[ledger]; !ok {
			names = append(names, ledger)
		}
		groups[ledger] = append(groups[ledger], q)
	}
	sort.Strings(names)
	rows := make([]questionRow, 0, len(o.rows))
	for _, name := range names {
		rows = append(rows, questionRow{group: name, label: o.groupLabel(name), header: true})
		for _, q := range groups[name] {
			rows = append(rows, questionRow{group: name, q: q})
		}
	}
	o.rows = rows
	o.cursor = 0
	if prev != "" {
		for i, r := range o.rows {
			if r.q != nil && r.q.GetId() == prev {
				o.cursor = i
				break
			}
		}
	}
	if o.cursor >= len(o.rows) || o.rows[o.cursor].header {
		o.selectFirst()
	}
	if o.mode == questionsModeQuestion {
		if i := o.rowIndex(o.openID); i >= 0 {
			o.cursor = i
		} else {
			o.mode = questionsModeList
			o.openID = ""
			o.selectFirst()
		}
	}
}

func (o *questionsOverlay) selectFirst() {
	for i, r := range o.rows {
		if r.q != nil {
			o.cursor = i
			return
		}
	}
	o.cursor = 0
}

// move steps the cursor by delta over question rows, never resting on a group
// header.
func (o *questionsOverlay) move(delta int) {
	for i := o.cursor + delta; i >= 0 && i < len(o.rows); i += delta {
		if o.rows[i].q != nil {
			o.cursor = i
			o.detailTop = 0
			return
		}
	}
}

// ── the feed ─────────────────────────────────────────────────────────────────

type questionsWatchOpened struct {
	stream *connect.ServerStreamForClient[rafikiv1.QuestionChange]
	err    error
	// cancel ends this stream alone, not the feed.
	cancel context.CancelFunc
	since  time.Time
}

// close releases the stream. A receive must not be in flight.
func (o questionsWatchOpened) close() {
	if o.cancel != nil {
		o.cancel()
	}
	if o.stream != nil {
		_ = o.stream.Close()
	}
}

type questionsWatchEvent struct {
	questionsWatchOpened
	change *rafikiv1.QuestionChange
}

func (c *Cockpit) openQuestionsWatch(delay time.Duration) tea.Cmd {
	v, client := &c.questionView, c.client
	ctx := v.ctx
	return func() tea.Msg {
		if delay != 0 {
			timer := time.NewTimer(delay)
			defer timer.Stop()
			select {
			case <-ctx.Done():
				return nil
			case <-timer.C:
			}
		}
		if ctx.Err() != nil {
			return nil
		}
		streamCtx, cancel := context.WithCancel(ctx)
		// The call returns only once the daemon has sent something, so it is
		// under the same idle window as a receive.
		idle := time.AfterFunc(questionsWatchIdle, cancel)
		stream, err := client.WatchQuestions(streamCtx, connect.NewRequest(&rafikiv1.WatchQuestionsRequest{}))
		idle.Stop()
		open := questionsWatchOpened{stream: stream, err: err, cancel: cancel, since: time.Now()}
		if ctx.Err() != nil {
			open.close()
			return nil
		}
		if err != nil {
			cancel()
		}
		return open
	}
}

func waitQuestionChange(open questionsWatchOpened) tea.Cmd {
	return func() tea.Msg {
		// Armed only while waiting on the wire, so a busy UI is not mistaken for
		// a silent daemon.
		var idle *time.Timer
		if open.cancel != nil {
			idle = time.AfterFunc(questionsWatchIdle, open.cancel)
		}
		received := open.stream.Receive()
		if idle != nil {
			idle.Stop()
		}
		if received {
			return questionsWatchEvent{questionsWatchOpened: open, change: open.stream.Msg()}
		}
		open.err = open.stream.Err()
		if open.err == nil {
			open.err = io.EOF
		}
		open.close()
		return questionsWatchEvent{questionsWatchOpened: open}
	}
}

func (c *Cockpit) applyQuestionsWatchOpen(msg questionsWatchOpened) tea.Cmd {
	if c.questionView.ctx.Err() != nil {
		msg.close()
		return nil
	}
	if msg.err != nil {
		return c.handleQuestionsWatchErr(msg.err)
	}
	c.questionView.retry = 0
	c.questionView.stopped = ""
	c.questionView.beginSnapshot()
	return waitQuestionChange(msg)
}

func (c *Cockpit) applyQuestionsWatchEvent(msg questionsWatchEvent) tea.Cmd {
	if c.questionView.ctx.Err() != nil {
		if msg.err == nil {
			msg.close()
		}
		return nil
	}
	if msg.err != nil {
		return c.handleQuestionsWatchErr(msg.err)
	}
	c.questionView.apply(msg.change)
	c.refreshQuestions()
	// A heartbeat only follows a completed snapshot, so replacing the stream on
	// one never cuts a snapshot short.
	if msg.change.GetHeartbeat() && time.Since(msg.since) >= questionsResyncEvery {
		msg.close()
		return c.openQuestionsWatch(0)
	}
	return waitQuestionChange(msg.questionsWatchOpened)
}

// questionsWatchTerminal reports a refusal a retry cannot fix: the credential
// is wrong, or the daemon does not serve the stream at all. Everything else (a
// refused subscription, a connection that dropped, a slow client the hub
// dropped) is worth another attempt with backoff.
func questionsWatchTerminal(err error) bool {
	switch connect.CodeOf(err) {
	case connect.CodeUnauthenticated, connect.CodePermissionDenied,
		connect.CodeUnimplemented, connect.CodeInvalidArgument:
		return true
	}
	return false
}

// handleQuestionsWatchErr either stops the feed on a terminal refusal or arms
// the next attempt.
func (c *Cockpit) handleQuestionsWatchErr(err error) tea.Cmd {
	if questionsWatchTerminal(err) {
		v := &c.questionView
		v.retry, v.stopped = 0, trimRPCError(err)
		c.setAlert("Questions unavailable: " + v.stopped)
		return nil
	}
	return c.retryQuestionsWatch(err)
}

func (c *Cockpit) retryQuestionsWatch(err error) tea.Cmd {
	v := &c.questionView
	if v.retry == 0 {
		c.setNotice("Questions disconnected; retrying: " + trimRPCError(err))
		v.retry = time.Second
	} else {
		v.retry = min(v.retry*2, questionsWatchMaxBackoff)
	}
	return c.openQuestionsWatch(v.retry)
}

// refreshQuestions rebuilds the drawn overlay, if it is up, after the held
// view moved underneath it.
func (c *Cockpit) refreshQuestions() {
	if c.questions != nil {
		c.questions.rebuild()
		c.closeQuestionsIfEmpty()
	}
}

// closeQuestionsIfEmpty drops the overlay once no question is open: an empty
// list is a dead end the operator would only have to dismiss. The answered
// history is a deliberate view of its own and stays up. It is the one place the
// overlay closes itself, called after every change that can empty the view (a
// watch change, or the operator's own answer, dismissal or round accept).
func (c *Cockpit) closeQuestionsIfEmpty() {
	o := c.questions
	if o == nil || o.showHistory || !o.view.nothingOpen() {
		return
	}
	c.questions = nil
}

// ── history ──────────────────────────────────────────────────────────────────

type questionsHistoryMsg struct {
	overlay   *questionsOverlay
	questions []*rafikiv1.Question
	next      string
	append    bool
	err       error
}

func (c *Cockpit) questionsHistoryCmd(o *questionsOverlay, page string, appendRows bool) tea.Cmd {
	client := c.client
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(context.Background(), questionsWriteTimeout)
		defer cancel()
		resp, err := client.ListQuestions(ctx, connect.NewRequest(&rafikiv1.ListQuestionsRequest{
			State:     "answered",
			PageToken: page,
			Limit:     questionsHistoryPage,
		}))
		if err != nil {
			return questionsHistoryMsg{overlay: o, append: appendRows, err: err}
		}
		return questionsHistoryMsg{
			overlay:   o,
			questions: resp.Msg.GetQuestions(),
			next:      resp.Msg.GetNextPageToken(),
			append:    appendRows,
		}
	}
}

func (c *Cockpit) applyQuestionsHistory(m questionsHistoryMsg) {
	o := c.questions
	if o == nil || o != m.overlay {
		return
	}
	o.historyBusy = false
	if m.err != nil {
		o.historyErr = "history unavailable: " + trimRPCError(m.err)
		o.rebuild()
		return
	}
	o.historyErr = ""
	if !m.append {
		o.history = nil
	}
	o.history = append(o.history, m.questions...)
	sortQuestions(o.history)
	o.historyNext = m.next
	o.historyLoaded = true
	o.rebuild()
}

// maybePageHistory fetches the next answered page when the cursor rests on the
// last row the list holds.
func (c *Cockpit) maybePageHistory() tea.Cmd {
	o := c.questions
	if o == nil || !o.showHistory || o.historyBusy || o.historyNext == "" {
		return nil
	}
	if o.cursor < len(o.rows)-1 {
		return nil
	}
	o.historyBusy = true
	return c.questionsHistoryCmd(o, o.historyNext, true)
}

// ── writes ───────────────────────────────────────────────────────────────────

type questionDoneMsg struct {
	overlay  *questionsOverlay
	action   questionAction
	id       string
	group    string
	answered int
	q        *rafikiv1.Question
	err      error
}

func (c *Cockpit) questionSendCmd(o *questionsOverlay, d questionDraft) tea.Cmd {
	client := c.client
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(context.Background(), questionsWriteTimeout)
		defer cancel()
		msg := questionDoneMsg{overlay: o, action: d.action, id: d.id, group: d.group}
		switch d.action {
		case questionReply:
			resp, err := client.ReplyQuestion(ctx, connect.NewRequest(&rafikiv1.ReplyQuestionRequest{
				Id: d.id, Rev: d.rev, Text: d.text,
			}))
			msg.err = err
			if err == nil {
				msg.q = resp.Msg.GetQuestion()
			}
		case questionAnswer:
			resp, err := client.AnswerQuestion(ctx, connect.NewRequest(&rafikiv1.AnswerQuestionRequest{
				Id: d.id, Rev: d.rev, Key: d.key, Text: d.text,
			}))
			msg.err = err
			if err == nil {
				msg.q = resp.Msg.GetQuestion()
			}
		case questionWithdraw:
			_, err := client.WithdrawQuestion(ctx, connect.NewRequest(&rafikiv1.WithdrawQuestionRequest{
				Id: d.id, ExpectRev: d.rev,
			}))
			msg.err = err
		case questionGroup:
			// Exactly the frozen list, never a question the caller did not
			// list: the daemon refuses the whole call unless every one of
			// these is still open, operator-turn, at this rev and recommended.
			resp, err := client.AnswerGroup(ctx, connect.NewRequest(&rafikiv1.AnswerGroupRequest{
				GroupId: d.group, Items: d.items,
			}))
			msg.err = err
			if err == nil {
				msg.answered = len(resp.Msg.GetQuestions())
			}
		}
		return msg
	}
}

func (c *Cockpit) applyQuestionDone(m questionDoneMsg) tea.Cmd {
	o := c.questions
	if o == nil || o != m.overlay {
		// The overlay closed while the call was in flight. The write still
		// happened, so say so rather than dropping it silently.
		if m.err != nil {
			c.setAlert(m.action.String() + " failed: " + trimRPCError(m.err))
		}
		return nil
	}
	o.busy = false
	if m.err != nil {
		if connect.CodeOf(m.err) == connect.CodeFailedPrecondition {
			// The question changed under the frozen revision. Never retry:
			// the operator has to read the new text first. The whole draft is
			// kept, so reopening it does not cost them the words, the option
			// they picked or where the cursor was.
			frozen := o.draft
			o.keepDraft()
			o.draft = nil
			o.step = questionsIdle
			if q := o.activeQuestion(); q != nil {
				if o.mode == questionsModeQuestion {
					o.resetOptionCursor(q)
				}
				rev := int64(0)
				if frozen != nil {
					rev = frozen.rev
				}
				// The refusal can beat the watch update, leaving the shown and
				// the current revision the same: naming them twice would read
				// as a change that never happened. A group accept freezes no
				// revision at all, so naming rev 0 would invent one.
				if rev == 0 || rev == q.GetRev() {
					o.notice = "question changed"
				} else {
					o.notice = fmt.Sprintf("question changed (rev %d → %d)", rev, q.GetRev())
				}
			} else {
				o.notice = "question changed"
			}
			return nil
		}
		o.notice = m.action.String() + " failed: " + trimRPCError(m.err)
		return nil
	}
	answered := o.draft.itemIDs()
	// A reply consumes only the text it sent: the Other answer typed earlier,
	// its comment and the cursor it was typed beside stay kept. An answer, a
	// dismissal and a group accept settle the question, so their drafts go.
	switch m.action {
	case questionReply:
		if kept, ok := o.drafts[m.id]; ok {
			kept.replyText = ""
			o.drafts[m.id] = kept
		}
	case questionGroup:
		for _, id := range answered {
			delete(o.drafts, id)
		}
	case questionAnswer, questionWithdraw:
		delete(o.drafts, m.id)
	}
	o.draft = nil
	o.step = questionsIdle
	o.input.SetValue("")
	o.notice = ""
	// The next operator-turn question in list order, computed before this one
	// leaves the view so "next" means the one after it.
	var next string
	if m.action == questionAnswer {
		next = o.nextOperatorAfter(m.id)
	}
	switch m.action {
	case questionReply:
		// A reply is append-only and changes neither the decision nor a turn,
		// so the question stays in the open view and the view stays open. The
		// returned record is folded under the same seq rule as the stream: a
		// watch change that arrived while this call was in flight is newer,
		// and must not be overwritten by the older copy the response carries.
		o.view.fold(m.q)
		o.notice = "replied to " + m.id
	case questionAnswer:
		o.view.remove(m.id)
		o.notice = "answered " + m.id
	case questionWithdraw:
		o.view.remove(m.id)
		o.notice = "dismissed " + m.id
	case questionGroup:
		for _, id := range answered {
			o.view.remove(id)
		}
		o.notice = fmt.Sprintf("answered %d questions in the round", m.answered)
	}
	if o.showHistory {
		// The answered set just changed, and the page is a snapshot: refetch
		// it rather than appending a record whose position in the paging we
		// cannot know.
		o.historyLoaded = false
		o.historyNext = ""
		o.history = nil
	}
	o.rebuild()
	if m.action == questionAnswer {
		if next != "" {
			if q := o.view.get(next); q != nil {
				o.openQuestion(q)
				return nil
			}
		}
		o.mode = questionsModeList
		o.openID = ""
		o.detailTop = 0
		o.rebuild()
	}
	if o.view.nothingOpen() && !o.showHistory {
		// Keep the outcome the overlay was about to show: it is the only
		// confirmation the operator gets once the pane is gone.
		notice := o.notice
		c.closeQuestionsIfEmpty()
		if notice != "" {
			c.setNotice(notice + " (no open questions)")
		}
	}
	return nil
}

// nextOperatorAfter names the next open operator-turn question after id in the
// list order, or "" when none follows. It is read before id leaves the view.
func (o *questionsOverlay) nextOperatorAfter(id string) string {
	qs := o.view.sorted()
	start := -1
	for i, q := range qs {
		if q.GetId() == id {
			start = i
			break
		}
	}
	for i := start + 1; i < len(qs); i++ {
		if awaitingOperator(qs[i]) {
			return qs[i].GetId()
		}
	}
	return ""
}

// itemIDs names every question a frozen group list will answer, so the local
// view drops them all rather than waiting for the removals.
func (d *questionDraft) itemIDs() []string {
	if d == nil {
		return nil
	}
	out := make([]string, 0, len(d.items))
	for _, item := range d.items {
		out = append(out, item.GetId())
	}
	return out
}

// keepDraft stores what a cancelled or stale draft had, under the question it
// was built for. A withdrawal and a group accept carry nothing the operator
// typed, so only the reply and answer drafts are kept.
func (o *questionsOverlay) keepDraft() {
	d := o.draft
	if d == nil || d.id == "" {
		return
	}
	kept := o.drafts[d.id]
	switch d.action {
	case questionReply:
		kept.replyText = d.text
	case questionAnswer:
		kept.cursorSet = true
		kept.cursorKey = d.key
		switch d.input {
		case questionOtherInput:
			kept.otherText = d.text
		case questionCommentInput:
			kept.commentText = d.text
		}
	default:
		return
	}
	o.drafts[d.id] = kept
}

// ── keys ─────────────────────────────────────────────────────────────────────

// openQuestions raises the overlay over the two panes, the way the memory
// browser does: it owns every key while it is up.
func (c *Cockpit) openQuestions() tea.Cmd {
	o := newQuestionsOverlay(&c.questionView)
	o.childPath = c.childPath
	c.questions = o
	o.rebuild()
	return nil
}

// childPath is the overlay's name for a child: the rail's display path
// (parent/child/...), empty when the rail does not hold it.
func (c *Cockpit) childPath(childID string) string {
	if c.rail == nil {
		return ""
	}
	return c.rail.NamePath(childID)
}

func (c *Cockpit) closeQuestions() tea.Cmd {
	c.questions = nil
	return nil
}

func (c *Cockpit) handleQuestionsKey(msg tea.KeyPressMsg) tea.Cmd {
	o := c.questions
	if o == nil {
		return nil
	}
	if key.Matches(msg, c.keys.Quit) {
		return c.closeQuestions()
	}
	// A write is in flight. Nothing else may start a second one; esc still
	// closes, because the outcome is reported on the status line either way.
	if o.busy {
		if msg.String() == "esc" {
			return c.closeQuestions()
		}
		return nil
	}
	if o.step == questionsTyping {
		return c.handleQuestionTyping(msg)
	}
	if key.Matches(msg, c.keys.QuestionsToggle) {
		return c.closeQuestions()
	}
	if o.mode == questionsModeQuestion {
		return c.handleQuestionViewKey(msg)
	}
	return c.handleQuestionListKey(msg)
}

// handleQuestionListKey is the grouped list: j/k move, Enter opens the question
// view, a digit acts on the selected question.
func (c *Cockpit) handleQuestionListKey(msg tea.KeyPressMsg) tea.Cmd {
	o := c.questions
	switch msg.String() {
	case "esc":
		return c.closeQuestions()
	case "j", "down":
		o.move(1)
		return c.maybePageHistory()
	case "k", "up":
		o.move(-1)
	case "enter":
		if q := o.current(); q != nil {
			o.openQuestion(q)
		}
	case "h":
		return c.toggleQuestionHistory()
	case "A":
		return c.acceptGroup()
	default:
		return c.handleQuestionDigit(msg)
	}
	return nil
}

// handleQuestionViewKey is one question full width: the option cursor moves,
// Enter answers, digits answer by number, c comments, r replies, D dismisses.
func (c *Cockpit) handleQuestionViewKey(msg tea.KeyPressMsg) tea.Cmd {
	o := c.questions
	q := o.viewed()
	if q == nil {
		o.mode = questionsModeList
		o.openID = ""
		o.rebuild()
		return nil
	}
	opts := q.GetOptions()
	switch k := msg.String(); k {
	case "esc":
		o.mode = questionsModeList
		o.openID = ""
		o.detailTop = 0
		o.notice = ""
		o.rebuild()
	case "j", "down":
		o.moveOption(1)
	case "k", "up":
		o.moveOption(-1)
	case "pgdown":
		o.detailTop += max(1, c.height-6)
	case "pgup":
		o.detailTop -= max(1, c.height-6)
	case "home":
		o.detailTop = 0
	case "end":
		o.detailTop = 1 << 20
	case "enter":
		if o.optionCursor < len(opts) {
			return c.answerOption(q, o.optionCursor)
		}
		c.openOtherInput(q)
	case "0":
		c.openOtherInput(q)
	case "c":
		if o.optionCursor < len(opts) {
			c.openCommentInput(q, o.optionCursor)
		}
	case "r", "shift+enter":
		c.startReply(q)
	case "A":
		return c.acceptGroup()
	case "D":
		return c.dismissQuestion(q)
	default:
		if len(k) == 1 && k[0] >= '1' && k[0] <= '9' {
			return c.answerOption(q, int(k[0]-'1'))
		}
	}
	return nil
}

// handleQuestionDigit answers the list's selected question by number: 1..9 pick
// an option, 0 opens Other.
func (c *Cockpit) handleQuestionDigit(msg tea.KeyPressMsg) tea.Cmd {
	s := msg.String()
	if len(s) != 1 || s[0] < '0' || s[0] > '9' {
		return nil
	}
	o := c.questions
	q := o.current()
	if q == nil {
		return nil
	}
	if s == "0" {
		o.openQuestion(q)
		c.openOtherInput(q)
		return nil
	}
	return c.answerOption(q, int(s[0]-'1'))
}

// answerOption sends an answer naming the option at index, with no comment.
func (c *Cockpit) answerOption(q *rafikiv1.Question, index int) tea.Cmd {
	o := c.questions
	opts := q.GetOptions()
	if index < 0 || index >= len(opts) {
		return nil
	}
	if q.GetState() != "open" {
		o.notice = "this question is final; only a reply can still be added"
		return nil
	}
	d := &questionDraft{
		action: questionAnswer, id: q.GetId(), rev: q.GetRev(), key: opts[index].GetKey(),
		input: questionNoInput, cursorSet: true, cursorKey: opts[index].GetKey(),
	}
	o.draft = d
	o.notice = ""
	o.busy = true
	return c.questionSendCmd(o, *d)
}

// openOtherInput focuses the Other text area. Its text is required and IS the
// answer, sent with no key.
func (c *Cockpit) openOtherInput(q *rafikiv1.Question) {
	o := c.questions
	if q.GetState() != "open" {
		o.notice = "this question is final; only a reply can still be added"
		return
	}
	kept := o.drafts[q.GetId()]
	o.draft = &questionDraft{
		action: questionAnswer, id: q.GetId(), rev: q.GetRev(), text: kept.otherText,
		input: questionOtherInput, cursorSet: true, cursorKey: "",
	}
	o.step = questionsTyping
	o.optionCursor = len(q.GetOptions())
	o.input.Placeholder = "your answer"
	o.input.SetValue(o.draft.text)
	o.input.Focus()
	o.notice = ""
}

// openCommentInput focuses the one-line comment for the option at index. Its
// Enter answers with that option and the comment.
func (c *Cockpit) openCommentInput(q *rafikiv1.Question, index int) {
	o := c.questions
	opts := q.GetOptions()
	if index < 0 || index >= len(opts) {
		return
	}
	if q.GetState() != "open" {
		o.notice = "this question is final; only a reply can still be added"
		return
	}
	kept := o.drafts[q.GetId()]
	o.draft = &questionDraft{
		action: questionAnswer, id: q.GetId(), rev: q.GetRev(), key: opts[index].GetKey(),
		text: kept.commentText, input: questionCommentInput,
	}
	o.step = questionsTyping
	o.optionCursor = index
	o.input.Placeholder = "comment"
	o.input.SetValue(o.draft.text)
	o.input.Focus()
	o.notice = ""
}

// startReply opens the reply composer, keeping the view where it is.
func (c *Cockpit) startReply(q *rafikiv1.Question) {
	o := c.questions
	if q == nil {
		return
	}
	if q.GetAskerClosed() {
		// The store accepts it, but it is delivered to nobody; the design's
		// "cannot reply" lives in the clients.
		o.notice = "the asker is closed; a reply would be delivered to nobody"
		return
	}
	kept := o.drafts[q.GetId()]
	o.draft = &questionDraft{
		action: questionReply, id: q.GetId(), rev: q.GetRev(), text: kept.replyText,
		input: questionReplyInput,
	}
	o.step = questionsTyping
	o.input.Placeholder = "reply"
	o.input.SetValue(o.draft.text)
	o.input.Focus()
	o.notice = ""
}

// dismissQuestion is the operator's withdrawal: WithdrawQuestion at the shown
// revision, sent without confirmation.
func (c *Cockpit) dismissQuestion(q *rafikiv1.Question) tea.Cmd {
	o := c.questions
	if q == nil {
		return nil
	}
	if q.GetState() != "open" {
		o.notice = "only an open question can be dismissed"
		return nil
	}
	d := &questionDraft{action: questionWithdraw, id: q.GetId(), rev: q.GetRev()}
	o.draft = d
	o.notice = ""
	o.busy = true
	return c.questionSendCmd(o, *d)
}

// acceptGroup freezes the group accept: exactly the open operator-turn
// questions in the selected question's group that carry a recommendation, at
// the revisions held right now. It sends immediately.
func (c *Cockpit) acceptGroup() tea.Cmd {
	o := c.questions
	q := o.activeQuestion()
	if q == nil {
		return nil
	}
	if q.GetState() != "open" {
		o.notice = "only an open question can be accepted"
		return nil
	}
	if !awaitingOperator(q) {
		o.notice = "this question is the asker's move; there is nothing to accept"
		return nil
	}
	group := q.GetGroupId()
	if group == "" {
		o.notice = "this question is not part of a group"
		return nil
	}
	var items []*rafikiv1.QuestionRev
	for _, g := range o.view.groupQuestions(group) {
		items = append(items, &rafikiv1.QuestionRev{Id: g.GetId(), Rev: g.GetRev()})
	}
	if len(items) == 0 {
		o.notice = "no question in this group has a recommendation"
		return nil
	}
	d := &questionDraft{action: questionGroup, group: group, items: items}
	o.draft = d
	o.notice = ""
	o.busy = true
	return c.questionSendCmd(o, *d)
}

// handleQuestionTyping routes keys while a comment, Other answer or reply is
// being typed. Shortcuts are inactive here: every key belongs to the input
// except the two that end it.
func (c *Cockpit) handleQuestionTyping(msg tea.KeyPressMsg) tea.Cmd {
	o := c.questions
	switch msg.String() {
	case "esc":
		o.keepDraft()
		o.draft = nil
		o.step = questionsIdle
		o.notice = ""
		return nil
	case "enter":
		d := o.draft
		if d == nil {
			o.step = questionsIdle
			return nil
		}
		d.text = o.input.Value()
		switch d.input {
		case questionReplyInput:
			if strings.TrimSpace(d.text) == "" {
				o.notice = "a reply needs some text"
				return nil
			}
			o.busy = true
			return c.questionSendCmd(o, *d)
		case questionOtherInput:
			if strings.TrimSpace(d.text) == "" {
				o.notice = "type your answer"
				return nil
			}
			o.busy = true
			return c.questionSendCmd(o, *d)
		case questionCommentInput:
			// A comment is optional; Enter answers with the option either way.
			o.busy = true
			return c.questionSendCmd(o, *d)
		}
		return nil
	}
	var cmd tea.Cmd
	o.input, cmd = o.input.Update(msg)
	if o.draft != nil {
		o.draft.text = o.input.Value()
	}
	return cmd
}

func (c *Cockpit) toggleQuestionHistory() tea.Cmd {
	o := c.questions
	o.notice = ""
	o.showHistory = !o.showHistory
	if !o.showHistory {
		o.mode = questionsModeList
		o.openID = ""
		o.detailTop = 0
		o.rebuild()
		// Leaving the history of an emptied queue lands on nothing.
		c.closeQuestionsIfEmpty()
		return nil
	}
	if o.historyLoaded || o.historyBusy {
		o.rebuild()
		return nil
	}
	o.historyBusy = true
	// The list switches to the (still empty) answered set now, so it reads
	// "loading" rather than leaving the open questions under a history header.
	o.rebuild()
	return c.questionsHistoryCmd(o, "", false)
}

// openQuestion switches to the full-width question view on q, putting the
// option cursor where the operator left it (or on the recommendation).
func (o *questionsOverlay) openQuestion(q *rafikiv1.Question) {
	if q == nil {
		return
	}
	o.mode = questionsModeQuestion
	o.openID = q.GetId()
	o.detailTop = 0
	o.notice = ""
	o.rebuild()
	o.resetOptionCursor(o.viewed())
}

// resetOptionCursor puts the option cursor on the kept option key, else on the
// recommended option, else on the first option (the Other row when there are
// no options).
func (o *questionsOverlay) resetOptionCursor(q *rafikiv1.Question) {
	// The cursor is about to land somewhere new, which may be far from the
	// window a previous move scrolled to.
	o.scrollToCursor = true
	if q == nil {
		o.optionCursor = 0
		return
	}
	opts := q.GetOptions()
	if kept, ok := o.drafts[q.GetId()]; ok && kept.cursorSet {
		if kept.cursorKey == "" {
			o.optionCursor = len(opts)
			return
		}
		for i, opt := range opts {
			if opt.GetKey() == kept.cursorKey {
				o.optionCursor = i
				return
			}
		}
	}
	if rec := q.GetRecommended(); rec != "" {
		for i, opt := range opts {
			if opt.GetKey() == rec {
				o.optionCursor = i
				return
			}
		}
	}
	o.optionCursor = 0
}

// moveOption steps the option cursor over the options and the Other row. The
// new line is scrolled into view at the next render: on a short terminal the
// cursor would otherwise move off screen and Enter would answer with an option
// the operator cannot see.
func (o *questionsOverlay) moveOption(delta int) {
	q := o.viewed()
	if q == nil {
		return
	}
	n := len(q.GetOptions()) + 1
	o.optionCursor = max(0, min(o.optionCursor+delta, n-1))
	o.scrollToCursor = true
}

// optionLabel names an option's label, or the key itself when it is unknown.
func optionLabel(q *rafikiv1.Question, key string) string {
	for _, opt := range q.GetOptions() {
		if opt.GetKey() == key {
			return opt.GetLabel()
		}
	}
	return key
}

// ── rendering ────────────────────────────────────────────────────────────────

// questionsProse is the transcript's own markdown renderer, so a question's
// body reads the way an assistant's prose does.
var questionsProse = sync.OnceValue(func() *glamour.TermRenderer {
	r, _ := glamour.NewTermRenderer(glamour.WithStyles(proseStyle()), glamour.WithWordWrap(0))
	return r
})

// proseLines renders markdown the way the transcript does, falling back to the
// sanitized text raw when glamour fails.
func proseLines(text string, width int) []string {
	text = sanitizeControlChars(strings.TrimSpace(text))
	if text == "" {
		return nil
	}
	rendered := text
	if r := questionsProse(); r != nil {
		if out, err := r.Render(text); err == nil {
			rendered = strings.TrimSpace(out)
		}
	}
	var rows []string
	for _, line := range strings.Split(rendered, "\n") {
		rows = append(rows, foldToWidth(line, max(8, width))...)
	}
	return rows
}

func (c *Cockpit) questionsViewText() string {
	width, height := max(1, c.width), max(1, c.height)
	o := c.questions
	header := "Questions"
	if n := o.view.operatorCount(); n > 0 {
		header += fmt.Sprintf(" | %d waiting on you", n)
	}
	if o.showHistory {
		header += " | answered history"
	}
	if o.view.retry != 0 {
		header += " | reconnecting"
	}
	if o.view.stopped != "" {
		header += " | unavailable"
	}
	footer := c.questionsFooter()
	bodyHeight := max(0, height-1-len(footer))
	lines := []string{styleFocusBadge.Render(clip(sanitizeControlChars(header), width))}
	if bodyHeight > 0 {
		if o.mode == questionsModeQuestion {
			lines = append(lines, o.questionView(width, bodyHeight))
		} else {
			listWidth := o.listWidth(width)
			right := o.previewView(max(1, width-listWidth-1), bodyHeight)
			left := o.listView(listWidth, bodyHeight)
			if listWidth == 0 {
				right = left
			}
			lines = append(lines, joinColumns(left, right, listWidth, max(1, width-listWidth-1), bodyHeight, true))
		}
	}
	for _, line := range footer[:min(len(footer), max(0, height-1))] {
		lines = append(lines, clip(line, width))
	}
	return strings.Join(lines, "\n")
}

// childLedgerPrefix is how a ledger names a child: child.<child id>. The
// daemon derives it from the asker, so the id in it is the same one the rail
// keys its rows by.
const childLedgerPrefix = "child."

// askerPath names the agent that asked a question. The rail's path
// (parent/child/...) is preferred, because it says where in the tree this agent
// sits and every part of it is a name; the name the daemon reported is the
// fallback for a child the rail does not hold (another client's, or one that has
// left), and a question with neither gets no label rather than a bare id.
func (o *questionsOverlay) askerPath(q *rafikiv1.Question) string {
	id := q.GetAskedBy()
	if id == "" {
		id, _ = strings.CutPrefix(q.GetLedger(), childLedgerPrefix)
	}
	if id != "" && o.childPath != nil {
		if path := o.childPath(id); path != "" {
			return sanitizeControlChars(path)
		}
	}
	return sanitizeControlChars(q.GetAskedByName())
}

// groupLabel is the list's heading for one ledger. A ledger that names a child
// is shown as that child's display path, since a child id is not something the
// operator can look up; any other ledger is already a name and is shown as is.
func (o *questionsOverlay) groupLabel(ledger string) string {
	if id, ok := strings.CutPrefix(ledger, childLedgerPrefix); ok && o.childPath != nil {
		if path := o.childPath(id); path != "" {
			return sanitizeControlChars(path)
		}
	}
	return sanitizeControlChars(ledger)
}

func (o *questionsOverlay) listWidth(width int) int {
	if width < 5 {
		return 0
	}
	longest := railMin
	for _, row := range o.rows {
		if row.header {
			longest = max(longest, 2+ansi.StringWidth(row.label)+2)
			continue
		}
		longest = max(longest, 4+ansi.StringWidth(row.q.GetTitle()))
	}
	return min(longest, max(1, width*railMaxPct/100), width-2)
}

func (o *questionsOverlay) rowText(row questionRow) string {
	q := row.q
	mark := "operator"
	switch {
	case q.GetAskerClosed():
		mark = "asker closed"
	case q.GetTurn() == "asker":
		mark = "asker"
	}
	return sanitizeControlChars(q.GetTitle()) + "  [" + mark + "]"
}

func (o *questionsOverlay) listView(width, height int) string {
	if len(o.rows) == 0 {
		switch {
		case o.showHistory && o.historyBusy:
			return "Loading answered questions…"
		case o.showHistory && o.historyErr != "":
			return sanitizeControlChars(o.historyErr)
		case o.showHistory:
			return "No answered questions"
		case o.view.stopped != "" && len(o.view.open) == 0:
			return sanitizeControlChars("Questions unavailable: " + o.view.stopped)
		case !o.view.snapshotting && len(o.view.open) == 0:
			return "No open questions"
		default:
			return "Loading questions…"
		}
	}
	top, visible := railWindow(len(o.rows), o.cursor, o.top, height)
	o.top = top
	var rows []string
	markers := visible < len(o.rows) && height >= 3
	if markers {
		rows = append(rows, treeScrollMarker("↑", top))
	}
	for i, row := range o.rows[top : top+visible] {
		var text string
		if row.header {
			text = styleMeta.Render(clip(row.label, max(1, width)))
			if top+i == o.cursor {
				text = styleFocusBadge.Render(clip("> "+row.label, max(1, width)))
			}
		} else {
			text = clip("  "+o.rowText(row), max(1, width))
			if top+i == o.cursor {
				text = styleFocusBadge.Render(clip("> "+o.rowText(row), max(1, width)))
			}
		}
		rows = append(rows, text)
	}
	if markers {
		rows = append(rows, treeScrollMarker("↓", len(o.rows)-top-visible))
	}
	return strings.Join(rows, "\n")
}

// previewView is the list's right column: the selected question whole, with
// the thread, so the operator can tell which one to open.
func (o *questionsOverlay) previewView(width, height int) string {
	q := o.current()
	if q == nil {
		switch {
		case o.showHistory:
			return "Select an answered question."
		case len(o.view.open) == 0:
			return "No open questions. An agent's question appears here when it asks."
		default:
			return "Select a question."
		}
	}
	var rows []string
	// The head names the asker, not the question: a question id is not
	// something the operator can act on anywhere in the cockpit.
	head := o.askerPath(q)
	if head == "" {
		head = sanitizeControlChars(q.GetLedger())
	}
	if head != "" {
		rows = append(rows, clip(head, max(1, width)))
	}
	meta := fmt.Sprintf("rev %d · %s · %s turn", q.GetRev(), q.GetState(), q.GetTurn())
	if q.GetGroupId() != "" {
		meta += " · group " + q.GetGroupId()
	}
	if o.askerPath(q) == "" && q.GetAskedByName() != "" {
		meta += " · asked by " + q.GetAskedByName()
	}
	if q.GetAskerClosed() {
		meta += " · asker closed"
	}
	rows = append(rows, clip(styleMeta.Render(sanitizeControlChars(meta)), max(1, width)), "")
	rows = append(rows, sanitizeControlChars(q.GetTitle()))
	rows = append(rows, proseLines(q.GetBody(), width)...)
	if opts := q.GetOptions(); len(opts) > 0 {
		rows = append(rows, "", "Options")
		for i, opt := range opts {
			rec := ""
			if opt.GetKey() == q.GetRecommended() {
				rec = " (recommended)"
			}
			rows = append(rows, clip(fmt.Sprintf(" %d. %s%s", i+1, sanitizeControlChars(opt.GetLabel()), rec), max(1, width)))
		}
	}
	if reason := q.GetReason(); reason != "" {
		rows = append(rows, "", "Reason:")
		rows = append(rows, proseLines(reason, width)...)
	}
	if answer := q.GetAnswerKey(); answer != "" || q.GetAnswerText() != "" {
		line := "Answered: " + answer
		if text := strings.TrimSpace(q.GetAnswerText()); text != "" {
			if line != "Answered: " {
				line += " · "
			}
			line += text
		}
		rows = append(rows, "", sanitizeControlChars(line))
	}
	rows = append(rows, o.conversationLines(q, width)...)
	return clampTo(rows, o.detailTop, height)
}

// questionView is the full-width record: title, body, the numbered options
// with their details, the drawn option cursor, the Other row, and the thread.
func (o *questionsOverlay) questionView(width, height int) string {
	q := o.viewed()
	if q == nil {
		return "Select a question."
	}
	opts := q.GetOptions()
	var rows []string
	// cursorLine is the rendered row the drawn cursor sits on: an option's
	// line, or the Other row's when the cursor is on it. The detail window is
	// scrolled to keep it on screen.
	cursorLine := -1
	head := q.GetTitle()
	if path := o.askerPath(q); path != "" {
		head = path + " · " + head
	}
	rows = append(rows, clip(sanitizeControlChars(head), max(1, width)))
	meta := fmt.Sprintf("rev %d · %s · %s turn", q.GetRev(), q.GetState(), q.GetTurn())
	if o.askerPath(q) == "" && q.GetAskedByName() != "" {
		meta += " · asked by " + q.GetAskedByName()
	}
	if q.GetAskerClosed() {
		meta += " · asker closed"
	}
	rows = append(rows, clip(styleMeta.Render(sanitizeControlChars(meta)), max(1, width)))
	if q.GetTurn() == "asker" {
		// The answer form below stays usable: an answer is accepted on either
		// turn, and the line only says who the ball is with.
		rows = append(rows, clip(styleMeta.Render("waiting on agent"), max(1, width)))
	}
	rows = append(rows, "")
	rows = append(rows, proseLines(q.GetBody(), width)...)
	rows = append(rows, "")
	for i, opt := range opts {
		marker := "  "
		if i == o.optionCursor {
			marker = "▸ "
			cursorLine = len(rows)
		}
		rec := ""
		if opt.GetKey() == q.GetRecommended() {
			rec = " (recommended)"
		}
		rows = append(rows, clip(marker+fmt.Sprintf("%d. ", i+1)+sanitizeControlChars(opt.GetLabel())+rec, width))
		if detail := opt.GetDetail(); detail != "" {
			for _, line := range proseLines(detail, max(8, width-4)) {
				rows = append(rows, "    "+line)
			}
		}
		if opt.GetKey() == q.GetRecommended() {
			if reason := q.GetReason(); reason != "" {
				for _, line := range proseLines(reason, max(8, width-4)) {
					rows = append(rows, "    "+styleMeta.Render(line))
				}
			}
		}
	}
	marker := "  "
	if o.optionCursor >= len(opts) {
		marker = "▸ "
		cursorLine = len(rows)
	}
	rows = append(rows, clip(marker+"0. Other (your own answer)", width))
	if len(opts) == 0 {
		if reason := q.GetReason(); reason != "" {
			rows = append(rows, "")
			rows = append(rows, proseLines("Reason: "+reason, width)...)
		}
	}
	if q.GetState() != "open" && (q.GetAnswerKey() != "" || q.GetAnswerText() != "") {
		line := "Answered: " + q.GetAnswerKey()
		if text := strings.TrimSpace(q.GetAnswerText()); text != "" {
			if line != "Answered: " {
				line += " · "
			}
			line += text
		}
		rows = append(rows, "", sanitizeControlChars(line))
	}
	rows = append(rows, o.conversationLines(q, width)...)
	o.scrollCursorIntoView(len(rows), height, cursorLine)
	return clampTo(rows, o.detailTop, height)
}

// scrollCursorIntoView clamps the detail window to the rows just built and,
// when the option cursor moved since the last frame, scrolls the least
// distance that puts its line back inside the window. Clamping o.detailTop
// itself is what keeps Home/End and repeated PgUp/PgDn honest: a huge value
// parked by End would otherwise make PgUp look dead for many presses.
func (o *questionsOverlay) scrollCursorIntoView(rowCount, height, cursorLine int) {
	maxTop := max(0, rowCount-height)
	top := max(0, min(o.detailTop, maxTop))
	if o.scrollToCursor && cursorLine >= 0 {
		if cursorLine < top {
			top = cursorLine
		} else if cursorLine >= top+height {
			top = cursorLine - height + 1
		}
		top = max(0, min(top, maxTop))
	}
	o.scrollToCursor = false
	o.detailTop = top
}

// conversationLines renders the question's thread as chat lines, oldest first.
func (o *questionsOverlay) conversationLines(q *rafikiv1.Question, width int) []string {
	events := q.GetEvents()
	if len(events) == 0 {
		return nil
	}
	sorted := make([]*rafikiv1.QuestionEvent, len(events))
	copy(sorted, events)
	sort.SliceStable(sorted, func(i, j int) bool { return sorted[i].GetSeq() < sorted[j].GetSeq() })
	rows := []string{"", "Conversation"}
	for _, e := range sorted {
		line := conversationLine(q, e)
		if line == "" {
			continue
		}
		rows = append(rows, wrapTo("  ", sanitizeControlChars(line), max(8, width))...)
	}
	return rows
}

// conversationLine is one thread entry as the operator reads it: the operator's
// replies on one side, the asker's on the other, and every state change as a
// system line.
func conversationLine(q *rafikiv1.Question, e *rafikiv1.QuestionEvent) string {
	switch e.GetKind() {
	case "create":
		return fmt.Sprintf("agent › asked (rev %d)", e.GetRev())
	case "reply":
		text := strings.TrimSpace(e.GetText())
		if e.GetAuthorKind() == "operator" {
			return "you › " + text
		}
		return "agent › " + text
	case "edit":
		// The edit event records the revision it REPLACED (pkg/questionsdb/write.go
		// stores expectRev), so the revision the edit produced is one higher.
		return fmt.Sprintf("· agent updated the question (rev %d)", e.GetRev()+1)
	case "withdraw":
		if e.GetAuthorKind() == "operator" {
			return "· you dismissed the question"
		}
		return "· agent withdrew the question"
	case "answer":
		text := strings.TrimSpace(e.GetText())
		if text == "" {
			if key := q.GetAnswerKey(); key != "" {
				text = optionLabel(q, key)
			} else {
				text = strings.TrimSpace(q.GetAnswerText())
			}
		}
		return "· answered: " + text
	}
	return ""
}

// clampTo scrolls rows to the detail window and pads to height.
func clampTo(rows []string, top, height int) string {
	top = max(0, min(top, len(rows)-height))
	out := rows[top:min(top+height, len(rows))]
	for len(out) < height {
		out = append(out, "")
	}
	return strings.Join(out, "\n")
}

func (c *Cockpit) questionsFooter() []string {
	o := c.questions
	var lines []string
	status := o.notice
	if status == "" {
		status = c.notice
	}
	if o.historyErr != "" && o.showHistory {
		status = o.historyErr
	}
	if o.step == questionsTyping && o.draft != nil {
		label := o.draft.inputLabel(o.activeQuestion())
		o.input.SetWidth(max(20, min(c.width-2-len(label), 100)))
		lines = append(lines, styleWarn.Render(label)+o.input.View())
		lines = append(lines, styleMeta.Render("⏎ send · esc cancel (the draft is kept)"))
	}
	if o.busy {
		lines = append(lines, styleMeta.Render("Working…"))
	}
	// The screen decides the help line, not the source: the question view can be
	// reached from the answered history too, and there it still answers.
	switch {
	case o.step == questionsTyping:
	case o.mode == questionsModeQuestion:
		lines = append(lines, "↑/↓ choose  ⏎ answer  c comment  0 other  r/⇧⏎ reply  1-9 answer  D dismiss  esc back")
	case o.showHistory:
		lines = append(lines, "j/k move  ⏎ open  h open questions  esc close")
	default:
		lines = append(lines, "j/k move  ⏎ open  1-9 answer  0 other  A accept round  h history  esc close")
	}
	for _, text := range strings.Split(sanitizeControlChars(status), "\n") {
		if text == "" {
			continue
		}
		for _, row := range foldToWidth(text, max(1, c.width)) {
			lines = append(lines, styleMeta.Render(row))
		}
	}
	return lines
}

// inputLabel names the input being typed, so a comment says which option it is
// for.
func (d *questionDraft) inputLabel(q *rafikiv1.Question) string {
	switch d.input {
	case questionCommentInput:
		if q != nil {
			for i, opt := range q.GetOptions() {
				if opt.GetKey() == d.key {
					return fmt.Sprintf("comment for %d: ", i+1)
				}
			}
		}
		return "comment: "
	case questionOtherInput:
		return "your answer: "
	case questionReplyInput:
		return "reply: "
	}
	return ""
}
