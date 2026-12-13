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

// The questions overlay (^Q) is the operator's inbox of asker questions: a
// left column of open questions grouped by ledger and a right column showing
// the selected record whole, with its thread.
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
	retry        time.Duration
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

// operatorCount is the status line's number: open questions it is the
// operator's turn to answer.
func (v *questionsView) operatorCount() int {
	n := 0
	for _, q := range v.open {
		if q.GetTurn() == "operator" {
			n++
		}
	}
	return n
}

func (v *questionsView) get(id string) *rafikiv1.Question { return v.open[id] }

func (v *questionsView) remove(id string) { delete(v.open, id) }

// groupQuestions is the frozen group-accept candidate set: open, the
// operator's turn, and carrying a recommendation.
func (v *questionsView) groupQuestions(group string) []*rafikiv1.Question {
	var out []*rafikiv1.Question
	for _, q := range v.open {
		if q.GetGroupId() != group || q.GetState() != "open" || q.GetTurn() != "operator" {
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

func (a questionAction) String() string {
	return [...]string{"reply", "answer", "withdraw", "group"}[a]
}

// questionsStep is where the active draft is in its flow. Typing and picking
// own every key except the ones named here, which is what "shortcuts are
// inactive while typing" means.
type questionsStep int

const (
	questionsIdle questionsStep = iota
	questionsTyping
	questionsPicking
	questionsConfirming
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
	// items is the group accept's frozen list and previews is the exact
	// rendering shown for it, one per item, so the preview cannot drift from
	// what is sent.
	items    []*rafikiv1.QuestionRev
	previews []string
	// option is the option cursor while a key is being picked.
	option int
}

type questionRow struct {
	group  string
	q      *rafikiv1.Question
	header bool
}

type questionsOverlay struct {
	view *questionsView

	rows      []questionRow
	cursor    int
	top       int
	detailTop int
	// expanded holds the questions whose option details are open. Enter is a
	// toggle per question, so reading one option's detail does not hide the
	// rest of the record.
	expanded map[string]bool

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
	// picked option key and the typed text both come back, at a fresh revision.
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
		view:     v,
		expanded: map[string]bool{},
		drafts:   map[string]questionDraft{},
		input:    in,
	}
}

// current is the selected question as it NOW stands. The row is only a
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

// source is the list the left column draws: the held open questions, or the
// answered history when it is toggled on.
func (o *questionsOverlay) source() []*rafikiv1.Question {
	if o.showHistory {
		return o.history
	}
	return o.view.sorted()
}

// rebuild recomputes the row list from the source, grouping by ledger and
// keeping the cursor on the question it was on whenever that question is
// still there.
func (o *questionsOverlay) rebuild() {
	prev := ""
	if q := o.current(); q != nil {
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
		rows = append(rows, questionRow{group: name, header: true})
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
		stream, err := client.WatchQuestions(ctx, connect.NewRequest(&rafikiv1.WatchQuestionsRequest{}))
		if ctx.Err() != nil {
			if stream != nil {
				_ = stream.Close()
			}
			return nil
		}
		return questionsWatchOpened{stream: stream, err: err}
	}
}

func waitQuestionChange(open questionsWatchOpened) tea.Cmd {
	return func() tea.Msg {
		if open.stream.Receive() {
			return questionsWatchEvent{questionsWatchOpened: open, change: open.stream.Msg()}
		}
		open.err = open.stream.Err()
		if open.err == nil {
			open.err = io.EOF
		}
		_ = open.stream.Close()
		return questionsWatchEvent{questionsWatchOpened: open}
	}
}

func (c *Cockpit) applyQuestionsWatchOpen(msg questionsWatchOpened) tea.Cmd {
	if c.questionView.ctx.Err() != nil {
		if msg.stream != nil {
			_ = msg.stream.Close()
		}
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
		if msg.err == nil && msg.stream != nil {
			_ = msg.stream.Close()
		}
		return nil
	}
	if msg.err != nil {
		return c.handleQuestionsWatchErr(msg.err)
	}
	c.questionView.apply(msg.change)
	c.refreshQuestions()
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
	}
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
			// kept, so reopening it does not cost them the words or the option
			// they picked.
			o.keepDraft()
			o.draft = nil
			o.step = questionsIdle
			o.notice = "this question changed; read it again"
			return nil
		}
		o.notice = m.action.String() + " failed: " + trimRPCError(m.err)
		return nil
	}
	answered := o.draft.itemIDs()
	delete(o.drafts, m.id)
	o.draft = nil
	o.step = questionsIdle
	o.notice = ""
	switch m.action {
	case questionReply:
		// A reply is append-only and changes neither the decision nor a turn,
		// so the question stays in the open view. The returned record is folded
		// under the same seq rule as the stream: a watch change that arrived
		// while this call was in flight is newer, and must not be overwritten
		// by the older copy the response carries.
		o.view.fold(m.q)
		o.notice = "replied to " + m.id
	case questionAnswer:
		o.view.remove(m.id)
		o.notice = "answered " + m.id
	case questionWithdraw:
		o.view.remove(m.id)
		o.notice = "withdrew " + m.id
	case questionGroup:
		for _, id := range answered {
			o.view.remove(id)
		}
		o.notice = fmt.Sprintf("answered %d questions in the group", m.answered)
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
	return nil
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

// keepDraft stores the payload under the question it was built for. A
// withdrawal and a group accept carry nothing the operator typed, so only the
// reply and answer drafts are kept.
func (o *questionsOverlay) keepDraft() {
	d := o.draft
	if d == nil || d.id == "" || (d.action != questionReply && d.action != questionAnswer) {
		return
	}
	o.drafts[d.id] = *d
}

// ── keys ─────────────────────────────────────────────────────────────────────

// openQuestions raises the overlay over the two panes, the way the memory
// browser does: it owns every key while it is up.
func (c *Cockpit) openQuestions() tea.Cmd {
	o := newQuestionsOverlay(&c.questionView)
	c.questions = o
	o.rebuild()
	return nil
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
	switch o.step {
	case questionsTyping:
		return c.handleQuestionTyping(msg)
	case questionsPicking:
		return c.handleQuestionPick(msg)
	case questionsConfirming:
		return c.handleQuestionConfirm(msg)
	}
	if key.Matches(msg, c.keys.QuestionsToggle) {
		return c.closeQuestions()
	}
	switch msg.String() {
	case "esc":
		return c.closeQuestions()
	case "j", "down":
		o.move(1)
		return c.maybePageHistory()
	case "k", "up":
		o.move(-1)
	case "pgdown":
		o.detailTop += max(1, c.height-6)
	case "pgup":
		o.detailTop -= max(1, c.height-6)
	case "home":
		o.detailTop = 0
	case "end":
		o.detailTop = 1 << 20
	case "enter":
		if q := o.current(); q != nil {
			o.expanded[q.GetId()] = !o.expanded[q.GetId()]
		}
	case "h":
		return c.toggleQuestionHistory()
	case "r":
		o.startReply()
	case "a":
		o.startAnswer()
	case "w":
		o.startWithdraw()
	case "A":
		o.startGroup()
	}
	return nil
}

func (c *Cockpit) toggleQuestionHistory() tea.Cmd {
	o := c.questions
	o.notice = ""
	o.showHistory = !o.showHistory
	if !o.showHistory {
		o.rebuild()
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

// handleQuestionTyping routes keys while a reply or answer text is being
// typed. Shortcuts are inactive here: every key belongs to the input except
// the two that end it.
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
		switch d.action {
		case questionReply:
			if strings.TrimSpace(d.text) == "" {
				o.notice = "a reply needs some text"
				return nil
			}
			o.busy = true
			return c.questionSendCmd(o, *d)
		case questionAnswer:
			if d.key == "" && strings.TrimSpace(d.text) == "" {
				o.notice = "an answer needs a key or some text"
				return nil
			}
			// The frozen payload is shown for confirmation; y is what sends.
			o.step = questionsConfirming
			return nil
		}
		return nil
	}
	var cmd tea.Cmd
	o.input, cmd = o.input.Update(msg)
	// The payload line tracks the text as it is typed; only id, rev and the
	// chosen key are frozen.
	if o.draft != nil {
		o.draft.text = o.input.Value()
	}
	return cmd
}

func (c *Cockpit) handleQuestionPick(msg tea.KeyPressMsg) tea.Cmd {
	o := c.questions
	d := o.draft
	if d == nil {
		o.step = questionsIdle
		return nil
	}
	q := o.view.get(d.id)
	if q == nil {
		o.step = questionsIdle
		return nil
	}
	opts := q.GetOptions()
	switch k := msg.String(); k {
	case "esc":
		o.draft = nil
		o.step = questionsIdle
	case "j", "down":
		d.option = min(d.option+1, len(opts)-1)
	case "k", "up":
		d.option = max(d.option-1, 0)
	case "enter":
		if d.option >= 0 && d.option < len(opts) {
			o.pickQuestionKey(opts[d.option].GetKey())
		}
	default:
		// Pressing the option's own key is the fast path.
		for _, opt := range opts {
			if k == opt.GetKey() {
				o.pickQuestionKey(k)
				break
			}
		}
	}
	return nil
}

// pickQuestionKey freezes the chosen option and moves to the optional text.
func (o *questionsOverlay) pickQuestionKey(key string) {
	o.draft.key = key
	o.step = questionsTyping
	o.input.Placeholder = "answer text (optional; ⏎ for the payload)"
	o.input.SetValue(o.draft.text)
	o.input.Focus()
}

func (c *Cockpit) handleQuestionConfirm(msg tea.KeyPressMsg) tea.Cmd {
	o := c.questions
	d := o.draft
	if d == nil {
		o.step = questionsIdle
		return nil
	}
	switch msg.String() {
	case "y":
		o.busy = true
		return c.questionSendCmd(o, *d)
	case "n", "esc":
		// Backing out keeps what was typed: the draft is not the commitment,
		// the y is.
		o.keepDraft()
		o.draft = nil
		o.step = questionsIdle
	}
	return nil
}

func (o *questionsOverlay) startReply() {
	q := o.current()
	if q == nil {
		return
	}
	if q.GetAskerClosed() {
		// The store accepts it, but it is delivered to nobody; the design's
		// "cannot reply" lives in the clients.
		o.notice = "the asker is closed; a reply would be delivered to nobody"
		return
	}
	o.notice = ""
	kept := o.drafts[q.GetId()]
	o.draft = &questionDraft{action: questionReply, id: q.GetId(), rev: q.GetRev(), text: kept.text}
	o.step = questionsTyping
	o.input.Placeholder = "reply"
	o.input.SetValue(o.draft.text)
	o.input.Focus()
}

func (o *questionsOverlay) startAnswer() {
	q := o.current()
	if q == nil {
		return
	}
	if q.GetState() != "open" {
		o.notice = "this question is final; only a reply can still be added"
		return
	}
	o.notice = ""
	// A stale refusal kept the whole payload, so the option the operator
	// picked is the starting selection rather than the recommendation.
	kept := o.drafts[q.GetId()]
	d := &questionDraft{action: questionAnswer, id: q.GetId(), rev: q.GetRev(), key: kept.key, text: kept.text}
	o.draft = d
	if opts := q.GetOptions(); len(opts) > 0 {
		for i, opt := range opts {
			if opt.GetKey() == q.GetRecommended() {
				d.option = i
			}
		}
		for i, opt := range opts {
			if kept.key != "" && opt.GetKey() == kept.key {
				d.option = i
			}
		}
		o.step = questionsPicking
		return
	}
	o.step = questionsTyping
	o.input.Placeholder = "answer"
	o.input.SetValue(d.text)
	o.input.Focus()
}

func (o *questionsOverlay) startWithdraw() {
	q := o.current()
	if q == nil {
		return
	}
	if q.GetState() != "open" {
		o.notice = "only an open question can be withdrawn"
		return
	}
	o.notice = ""
	o.draft = &questionDraft{action: questionWithdraw, id: q.GetId(), rev: q.GetRev()}
	o.step = questionsConfirming
}

// startGroup freezes the group accept: exactly the open operator-turn
// questions in the selected question's group that carry a recommendation, at
// the revisions held right now.
func (o *questionsOverlay) startGroup() {
	q := o.current()
	if q == nil {
		return
	}
	if q.GetState() != "open" {
		o.notice = "only an open question can be accepted"
		return
	}
	if q.GetTurn() != "operator" {
		o.notice = "this question is the asker's move; there is nothing to accept"
		return
	}
	group := q.GetGroupId()
	if group == "" {
		o.notice = "this question is not part of a group"
		return
	}
	var items []*rafikiv1.QuestionRev
	var previews []string
	for _, g := range o.view.groupQuestions(group) {
		key := g.GetRecommended()
		items = append(items, &rafikiv1.QuestionRev{Id: g.GetId(), Rev: g.GetRev()})
		previews = append(previews, fmt.Sprintf("%s rev %d · %s: %s", g.GetId(), g.GetRev(), key, optionLabel(g, key)))
	}
	if len(items) == 0 {
		o.notice = "no question in this group has a recommendation"
		return
	}
	o.notice = ""
	o.draft = &questionDraft{action: questionGroup, group: group, items: items, previews: previews}
	o.step = questionsConfirming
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
		listWidth := o.listWidth(width)
		right := o.detailView(max(1, width-listWidth-1), bodyHeight)
		left := o.listView(listWidth, bodyHeight)
		if listWidth == 0 {
			right = left
		}
		lines = append(lines, joinColumns(left, right, listWidth, max(1, width-listWidth-1), bodyHeight, true))
	}
	for _, line := range footer[:min(len(footer), max(0, height-1))] {
		lines = append(lines, clip(line, width))
	}
	return strings.Join(lines, "\n")
}

func (o *questionsOverlay) listWidth(width int) int {
	if width < 5 {
		return 0
	}
	longest := railMin
	for _, row := range o.rows {
		if row.header {
			longest = max(longest, 2+ansi.StringWidth(row.group)+2)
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
			text = styleMeta.Render(clip(sanitizeControlChars(row.group), max(1, width)))
			if top+i == o.cursor {
				text = styleFocusBadge.Render(clip("> "+sanitizeControlChars(row.group), max(1, width)))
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

func (o *questionsOverlay) detailView(width, height int) string {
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
	expanded := o.expanded[q.GetId()]
	var rows []string
	head := q.GetId()
	if ledger := q.GetLedger(); ledger != "" {
		head = ledger + " · " + head
	}
	rows = append(rows, head)
	meta := fmt.Sprintf("rev %d · %s · %s turn", q.GetRev(), q.GetState(), q.GetTurn())
	if q.GetGroupId() != "" {
		meta += " · group " + q.GetGroupId()
	}
	if q.GetAskedByName() != "" {
		meta += " · asked by " + q.GetAskedByName()
	}
	if q.GetAskerClosed() {
		meta += " · asker closed"
	}
	rows = append(rows, meta, "")
	rows = append(rows, sanitizeControlChars(q.GetTitle()))
	rows = append(rows, proseLines(q.GetBody(), width)...)

	if opts := q.GetOptions(); len(opts) > 0 {
		rows = append(rows, "", "Options")
		for _, opt := range opts {
			mark := " "
			if opt.GetKey() == q.GetRecommended() {
				mark = "*"
			}
			rows = append(rows, fmt.Sprintf(" %s %s  %s", mark, opt.GetKey(), sanitizeControlChars(opt.GetLabel())))
			if expanded && opt.GetDetail() != "" {
				for _, line := range proseLines(opt.GetDetail(), max(8, width-6)) {
					rows = append(rows, "     "+line)
				}
			}
		}
		if !expanded {
			rows = append(rows, styleMeta.Render(" ⏎ shows each option's detail"))
		}
	}
	if rec := q.GetRecommended(); rec != "" {
		rows = append(rows, "", "Recommended: "+rec+" "+sanitizeControlChars(optionLabel(q, rec)))
	}
	if reason := q.GetReason(); reason != "" {
		rows = append(rows, "Reason:")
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
	if events := q.GetEvents(); len(events) > 0 {
		rows = append(rows, "", "Thread")
		// Seq order, oldest first: the thread reads the way it was written.
		// The daemon sends it sorted; sorting again costs one question's
		// thread and makes the order true whatever arrived.
		sorted := make([]*rafikiv1.QuestionEvent, len(events))
		copy(sorted, events)
		sort.SliceStable(sorted, func(i, j int) bool { return sorted[i].GetSeq() < sorted[j].GetSeq() })
		for _, e := range sorted {
			head := fmt.Sprintf(" %d %s · %s", e.GetSeq(), e.GetKind(), e.GetAuthorKind())
			if author := e.GetAuthor(); author != "" {
				head += " " + author
			}
			rows = append(rows, sanitizeControlChars(head))
			if text := strings.TrimSpace(e.GetText()); text != "" {
				rows = append(rows, wrapTo("    ", sanitizeControlChars(text), width)...)
			}
		}
	}
	o.detailTop = max(0, min(o.detailTop, len(rows)-height))
	out := rows[o.detailTop:min(o.detailTop+height, len(rows))]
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
	if d := o.draft; d != nil {
		lines = append(lines, styleWarn.Render(sanitizeControlChars(d.payload())))
	}
	switch o.step {
	case questionsTyping:
		o.input.SetWidth(max(20, min(c.width-2, 100)))
		lines = append(lines, o.input.View())
		verb := "show the payload"
		if o.draft != nil && o.draft.action == questionReply {
			verb = "send"
		}
		lines = append(lines, styleMeta.Render("⏎ "+verb+" · esc cancel (the draft is kept)"))
	case questionsPicking:
		lines = append(lines, styleMeta.Render("pick an option: its key or ↑/↓ then ⏎ · esc cancel"))
	case questionsConfirming:
		lines = append(lines, styleWarn.Render("y sends · n/esc goes back (the draft is kept)"))
	}
	if o.busy {
		lines = append(lines, styleMeta.Render("Working…"))
	}
	switch {
	case o.showHistory:
		lines = append(lines, "j/k move  ⏎ detail  r reply  h open questions  PgUp/PgDn read  esc/"+c.keys.QuestionsToggle.Help().Key+" close")
	case o.draft != nil || o.busy:
	default:
		lines = append(lines, "j/k move  ⏎ detail  r reply  a answer  w withdraw  A accept group  h history")
		lines = append(lines, "PgUp/PgDn read  esc/"+c.keys.QuestionsToggle.Help().Key+" close")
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

// payload is the frozen thing the operator is about to send, shown verbatim so
// the confirmation is of the bytes and not of a memory of them.
func (d *questionDraft) payload() string {
	switch d.action {
	case questionGroup:
		var b strings.Builder
		fmt.Fprintf(&b, "accept recommended for %d questions in %s:", len(d.items), d.group)
		for _, p := range d.previews {
			b.WriteString("\n  " + p)
		}
		return b.String()
	case questionWithdraw:
		return fmt.Sprintf("withdraw %s (rev %d)", d.id, d.rev)
	case questionReply:
		return fmt.Sprintf("reply to %s (rev %d): %s", d.id, d.rev, oneLine(d.text))
	default:
		text := oneLine(d.text)
		if text == "" {
			text = "(no text)"
		}
		key := d.key
		if key == "" {
			key = "(none)"
		}
		return fmt.Sprintf("answer %s (rev %d): key %s · %s", d.id, d.rev, key, text)
	}
}

func oneLine(s string) string {
	return strings.ReplaceAll(strings.TrimSpace(s), "\n", " ")
}
