// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"connectrpc.com/connect"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/questions"
	"go.graveland.dev/rafiki/pkg/recall"
	"go.graveland.dev/rafiki/pkg/rpcreason"
	"go.graveland.dev/rafiki/pkg/server"
)

// questionService is the Connect question verbs' backend: it resolves the
// caller, refuses a secret-bearing input, calls the store, and publishes the
// committed change to the watch hub.
//
// Every verb resolves the caller itself rather than trusting the gate. The
// policy table (connect_policy.go) decides which CREDENTIAL may reach a
// procedure; what that credential may DO (which owner, which child, whether the
// child is asking-capable) is only knowable here, where the request body and
// the child store are both visible. A later face (the MCP question tools) calls
// this same service, so the authority rules hold whatever face a call arrives
// on.
type questionService struct {
	c     *Controller
	store questions.Store
}

var _ connectapi.QuestionManager = (*questionService)(nil)

// questionCaller is the resolved caller of one question RPC.
type questionCaller struct {
	// owner is the owner every read and write is scoped to: the named user's own
	// user id, or the asking child's owner. Never widened for admin.
	owner string
	// actor is who acts on the thread: the named user (AuthorOperator) or the
	// asking child (AuthorAsker).
	actor questions.Actor
	// child is the caller's child id, empty for a named user. It is the asker
	// a write is attributed to, and the store refuses any other.
	child string
	// childName is the child's name at the moment of the call, recorded on a
	// question it creates.
	childName string
}

// caller resolves the request's identity into a question caller.
//
// A named user is the caller's own user id, with no admin widening: an admin
// reads and answers only its own questions. A per-child secret is evaluated
// from ONE snapshot of the caller's child row: registered, not native, kind
// fundi or claude, no parent, with an owner. Every other credential (the
// anonymous socket, the per-boot secret with or without a session header, a
// notify-scoped token) is refused, which is what the gate already does for
// these procedures; resolving it here as well keeps the rule true for any
// other face that calls this service.
func (s *questionService) caller(ctx context.Context) (questionCaller, error) {
	id := server.IdentityFromContext(ctx)
	if id != nil && id.IsUserCredential() && id.UserID != "" {
		return questionCaller{
			owner: id.UserID,
			actor: questions.Actor{Kind: questions.AuthorOperator, ID: id.UserID},
		}, nil
	}
	if id == nil || id.Via != server.ProvenanceChildToken || id.ChildID == "" {
		return questionCaller{}, connect.NewError(connect.CodePermissionDenied,
			errors.New("questions require a named user credential or a top-level agent's credential"))
	}
	return s.callerForChild(id.ChildID)
}

// callerForChild resolves a child id into a question caller from ONE current
// snapshot of its row, refusing a child that is not asking-capable.
//
// It is the PER-CALL entry point for the agent tools as well as the Connect
// verbs: a tool binding carries only the child id, and the capability is
// re-evaluated here on every call, so a child that stops being asking-capable
// (it gains a parent label, its kind changes, its owner is cleared, its row is
// gone) is refused at the CALL rather than at the spawn. That is design §4's
// "evaluated per call from ONE current snapshot of the caller's child row".
func (s *questionService) callerForChild(childID string) (questionCaller, error) {
	snap, ok := s.c.st.Get(childID)
	if childID == "" || !ok || !askingCapable(snap) {
		return questionCaller{}, connect.NewError(connect.CodePermissionDenied,
			errors.New("questions are for top-level agents with an owner"))
	}
	return questionCaller{
		owner:     snap.OwnerUserID,
		actor:     questions.Actor{Kind: questions.AuthorAsker, ID: childID},
		child:     childID,
		childName: snap.Name,
	}, nil
}

// askingCapable is the one asking-capable rule, applied to ONE snapshot of a
// child row: registered, non-native, kind fundi or claude, top-level (no
// rafiki/parent label) and owned. Every face that asks evaluates it here: the
// Connect verbs and the agent tools both through callerForChild (the tools on
// every call), agent_report through the snapshot it already holds, and the
// tool OFFER through questionServiceForChild / questionServiceForSpawn. No face
// has its own copy.
//
// It is deliberately a snapshot test and not a live-state walk: the design
// makes it per call, from the caller's current row, because a child that gains
// a parent or loses its owner must lose the ability on its next call.
func askingCapable(snap childstore.Snapshot) bool {
	return !snap.Native && snap.OwnerUserID != "" &&
		(snap.Kind == protocol.KindFundi || snap.Kind == protocol.KindClaude) &&
		snap.Labels[childstore.LabelParent] == ""
}

// requireAsker refuses a named user on the two verbs only the asking child owns:
// a question is asked and revised by an agent, and a user has no asker to
// attribute it to. The policy table admits a named user to these procedures (the
// same rows carry the verbs a user really does own), so the refusal has to live
// here.
func (s *questionService) requireAsker(c questionCaller) error {
	if c.child != "" {
		return nil
	}
	return connect.NewError(connect.CodePermissionDenied,
		errors.New("only an agent asks or revises a question; a named user reads, replies to, withdraws and answers them"))
}

// requireOperator refuses a child on a verb only a named user owns. The gate
// already refuses a child credential on these procedures; the check is repeated
// so a second face cannot widen it.
func (s *questionService) requireOperator(c questionCaller) error {
	if c.child == "" {
		return nil
	}
	return connect.NewError(connect.CodePermissionDenied,
		errors.New("only a named user can answer or watch a question"))
}

func (s *questionService) ListQuestions(ctx context.Context, f questions.ListFilter) ([]connectapi.QuestionRow, string, error) {
	caller, err := s.caller(ctx)
	if err != nil {
		return nil, "", err
	}
	return s.listQuestions(ctx, caller, f)
}

func (s *questionService) listQuestions(ctx context.Context, caller questionCaller, f questions.ListFilter) ([]connectapi.QuestionRow, string, error) {
	qs, next, err := s.store.List(ctx, caller.owner, f)
	if err != nil {
		return nil, "", questionStoreError(err)
	}
	rows, err := s.rows(ctx, qs)
	if err != nil {
		return nil, "", err
	}
	return rows, next, nil
}

func (s *questionService) GetQuestion(ctx context.Context, id string) (connectapi.QuestionRow, error) {
	caller, err := s.caller(ctx)
	if err != nil {
		return connectapi.QuestionRow{}, err
	}
	return s.getQuestion(ctx, caller, id)
}

func (s *questionService) getQuestion(ctx context.Context, caller questionCaller, id string) (connectapi.QuestionRow, error) {
	q, err := s.store.Get(ctx, caller.owner, id)
	if err != nil {
		return connectapi.QuestionRow{}, questionStoreError(err)
	}
	return s.row(ctx, q)
}

func (s *questionService) CreateQuestion(ctx context.Context, in questions.CreateInput) (connectapi.QuestionRow, error) {
	caller, err := s.caller(ctx)
	if err != nil {
		return connectapi.QuestionRow{}, err
	}
	return s.createQuestion(ctx, caller, in)
}

// createQuestion is CreateQuestion for an ALREADY-RESOLVED caller. The agent
// tool face binds its own caller (questionServiceForChild), because a tool
// argument can never name a different asker or owner and there is no request
// context to resolve one from. Every authority and secret check runs here, so
// both faces are one rule.
func (s *questionService) createQuestion(ctx context.Context, caller questionCaller, in questions.CreateInput) (connectapi.QuestionRow, error) {
	if err := s.requireAsker(caller); err != nil {
		return connectapi.QuestionRow{}, err
	}
	// The secret check runs BEFORE the ledger check: ValidLedgerScope echoes the
	// refused label, and a ledger carrying a secret value must be refused by the
	// secret rule (which names no value) rather than echoed back.
	if err := s.refuseSecretInputs(caller.owner, createQuestionTexts(in)...); err != nil {
		return connectapi.QuestionRow{}, err
	}
	// A question shares the task ledger's path namespace (design §3: a
	// project's tasks and questions sit under one path), so a ledger no task
	// could be added to is refused here, before anything is written. An empty
	// ledger is the store's default, the asker's own child ledger, the way
	// task_add defaults.
	if in.Ledger != "" {
		if err := recall.ValidLedgerScope(in.Ledger); err != nil {
			return connectapi.QuestionRow{}, connect.NewError(connect.CodeInvalidArgument,
				fmt.Errorf("questions: invalid ledger: %v", err))
		}
	}
	q, err := s.store.Create(ctx, caller.owner, caller.child, caller.childName, in)
	if err != nil {
		return connectapi.QuestionRow{}, questionStoreError(err)
	}
	s.c.noteQuestionAsked(q.AskedBy)
	return s.committed(ctx, q)
}

func (s *questionService) UpdateQuestion(ctx context.Context, id string, expectRev int64, in questions.UpdateInput) (connectapi.QuestionRow, error) {
	caller, err := s.caller(ctx)
	if err != nil {
		return connectapi.QuestionRow{}, err
	}
	return s.updateQuestion(ctx, caller, id, expectRev, in)
}

// updateQuestion is UpdateQuestion for an already-resolved caller; see
// createQuestion.
func (s *questionService) updateQuestion(ctx context.Context, caller questionCaller, id string, expectRev int64, in questions.UpdateInput) (connectapi.QuestionRow, error) {
	if err := s.requireAsker(caller); err != nil {
		return connectapi.QuestionRow{}, err
	}
	if err := s.refuseSecretInputs(caller.owner, updateQuestionTexts(in)...); err != nil {
		return connectapi.QuestionRow{}, err
	}
	q, err := s.store.Update(ctx, caller.owner, caller.child, id, expectRev, in)
	if err != nil {
		return connectapi.QuestionRow{}, questionStoreError(err)
	}
	s.c.noteQuestionAsked(q.AskedBy)
	return s.committed(ctx, q)
}

func (s *questionService) WithdrawQuestion(ctx context.Context, id string, expectRev int64) (connectapi.QuestionRow, error) {
	caller, err := s.caller(ctx)
	if err != nil {
		return connectapi.QuestionRow{}, err
	}
	return s.withdrawQuestion(ctx, caller, id, expectRev)
}

func (s *questionService) withdrawQuestion(ctx context.Context, caller questionCaller, id string, expectRev int64) (connectapi.QuestionRow, error) {
	q, inserted, err := s.store.Withdraw(ctx, caller.owner, caller.actor, id, expectRev)
	if err != nil {
		return connectapi.QuestionRow{}, questionStoreError(err)
	}
	return s.committedWithDelivery(ctx, q, inserted)
}

func (s *questionService) ReplyQuestion(ctx context.Context, id string, rev int64, text string) (connectapi.QuestionRow, error) {
	caller, err := s.caller(ctx)
	if err != nil {
		return connectapi.QuestionRow{}, err
	}
	return s.replyQuestion(ctx, caller, id, rev, text)
}

func (s *questionService) replyQuestion(ctx context.Context, caller questionCaller, id string, rev int64, text string) (connectapi.QuestionRow, error) {
	if err := s.refuseSecretInputs(caller.owner, text); err != nil {
		return connectapi.QuestionRow{}, err
	}
	q, inserted, err := s.store.Reply(ctx, caller.owner, caller.actor, id, rev, text)
	if err != nil {
		return connectapi.QuestionRow{}, questionStoreError(err)
	}
	// An ASKER's reply bumps the revision and usually flips the question back to
	// the operator's turn, so it is a NEW actionable revision: it marks the
	// asker exactly as a create or an edit does (design §7 wakes a quiet
	// spawner on a new revision, not on every settle). An operator's reply is
	// the operator's own act and wakes nobody.
	if caller.child != "" {
		s.c.noteQuestionAsked(q.AskedBy)
	}
	return s.committedWithDelivery(ctx, q, inserted)
}

func (s *questionService) AnswerQuestion(ctx context.Context, id string, rev int64, key, text string) (connectapi.QuestionRow, error) {
	caller, err := s.caller(ctx)
	if err != nil {
		return connectapi.QuestionRow{}, err
	}
	if err := s.requireOperator(caller); err != nil {
		return connectapi.QuestionRow{}, err
	}
	if err := s.refuseSecretInputs(caller.owner, key, text); err != nil {
		return connectapi.QuestionRow{}, err
	}
	q, inserted, err := s.store.Answer(ctx, caller.owner, caller.actor.ID, id, rev, key, text)
	if err != nil {
		return connectapi.QuestionRow{}, questionStoreError(err)
	}
	return s.committedWithDelivery(ctx, q, inserted)
}

func (s *questionService) AnswerGroup(ctx context.Context, groupID string, items []questions.GroupItem) ([]connectapi.QuestionRow, error) {
	caller, err := s.caller(ctx)
	if err != nil {
		return nil, err
	}
	if err := s.requireOperator(caller); err != nil {
		return nil, err
	}
	qs, inserted, err := s.store.AnswerGroup(ctx, caller.owner, caller.actor.ID, groupID, items)
	if err != nil {
		return nil, questionStoreError(err)
	}
	rows, err := s.rows(context.WithoutCancel(ctx), qs)
	if err != nil {
		return nil, err
	}
	// A group's questions share one owner, ledger and asker (resolveGroup
	// refuses a group_id from anywhere else), so one delivery kick covers the
	// whole answer.
	for _, row := range rows {
		s.publishRow(row)
	}
	if len(qs) > 0 {
		if inserted {
			s.kickDelivery(qs[0].AskedBy)
		}
		s.c.refreshDisplayState(qs[0].AskedBy)
	}
	return rows, nil
}

func (s *questionService) WatchQuestions(ctx context.Context, ledger string) (connectapi.QuestionSubscription, error) {
	caller, err := s.caller(ctx)
	if err != nil {
		return connectapi.QuestionSubscription{}, err
	}
	if err := s.requireOperator(caller); err != nil {
		return connectapi.QuestionSubscription{}, err
	}
	if s.c.questionWatch == nil {
		// Only a fixture reaches this: NewController builds the hub. Failing
		// closed beats a nil dereference inside a handler.
		return connectapi.QuestionSubscription{}, connect.NewError(connect.CodeUnavailable,
			errors.New("question watch not wired"))
	}
	return s.c.questionWatch.subscribe(caller.owner, ledger), nil
}

// committed publishes one committed write and returns the row a face answers
// with. The closure fact is read once, so the change a watcher receives and the
// row the caller receives cannot disagree about whether the asker is reachable.
func (s *questionService) committed(ctx context.Context, q questions.Question) (connectapi.QuestionRow, error) {
	// The write is stored: a caller that hangs up now must not cost the watchers
	// the change.
	row, err := s.row(context.WithoutCancel(ctx), q)
	if err != nil {
		return connectapi.QuestionRow{}, err
	}
	s.publishRow(row)
	s.c.refreshDisplayState(q.AskedBy)
	return row, nil
}

// committedWithDelivery is committed plus the delivery kick, for the writes that
// can insert the asker's inbox row.
func (s *questionService) committedWithDelivery(ctx context.Context, q questions.Question, inserted bool) (connectapi.QuestionRow, error) {
	row, err := s.committed(ctx, q)
	if err != nil {
		return connectapi.QuestionRow{}, err
	}
	if inserted {
		s.kickDelivery(q.AskedBy)
	}
	return row, nil
}

// publishRow fans a committed row out to the owner's watchers. A question in a
// final state is published as a removal: it leaves the open view, and a client
// holding a later seq still ignores it.
func (s *questionService) publishRow(row connectapi.QuestionRow) {
	s.c.push.kick()
	if s.c.questionWatch == nil || row.Owner == "" {
		return
	}
	s.c.questionWatch.publish(row)
}

// kickDelivery is the service's entry point to the Controller's delivery kick;
// see kickQuestionDelivery.
func (s *questionService) kickDelivery(askedBy string) {
	s.c.kickQuestionDelivery(askedBy)
}

// kickQuestionDelivery delivers the inbox row a committed question write
// inserted, when the asker is live. It is the Controller method because boot
// catch-up kicks it too, with no questionService in hand.
//
// It runs DeliverAll SYNCHRONOUSLY, on a context detached from the request with
// a 15s bound, and its error is logged rather than returned: the record has
// already committed, so a delivery failure must not tell the caller its write
// did not happen, and the row stays queued for the child's next drain or resume.
// The bound is what keeps a wedged child from holding the RPC open: the answer
// has been answered, and waiting longer would only delay the reply.
//
// An exited asker is skipped because its row is delivered by replayInbox on
// resume; a closed one never got a row at all.
func (c *Controller) kickQuestionDelivery(askedBy string) {
	if askedBy == "" || c.inbox == nil {
		return
	}
	if snap, ok := c.st.Get(askedBy); !ok || snap.Status == protocol.StatusExited {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := c.inbox.DeliverAll(ctx, askedBy); err != nil {
		slog.Warn("questions: delivery kick failed; the row stays queued",
			"childId", askedBy, "error", err)
	}
}

// refuseSecretInputs runs refuseSecretInput over every string a request carries
// that will be stored or delivered. It runs BEFORE any store call, so a refusal
// writes no row, delivers nothing and publishes nothing.
func (s *questionService) refuseSecretInputs(owner string, texts ...string) error {
	for _, text := range texts {
		if err := s.c.refuseSecretInput(owner, text); err != nil {
			return err
		}
	}
	return nil
}

// createQuestionTexts is every string a new question STORES or DELIVERS, for the
// secret check: the ledger and group id it is filed under (both are stored and
// shown to the operator), the title, the body, the recommendation and its
// reason, and each option's key, label and detail.
func createQuestionTexts(in questions.CreateInput) []string {
	out := make([]string, 0, 6+3*len(in.Options))
	out = append(out, in.Ledger, in.GroupID, in.Title, in.Body, in.Recommended, in.Reason)
	return append(out, optionTexts(in.Options)...)
}

// updateQuestionTexts is the same set for an update. An update cannot move a
// question between ledgers or groups, so those two are not carried here.
func updateQuestionTexts(in questions.UpdateInput) []string {
	out := make([]string, 0, 4+3*len(in.Options))
	out = append(out, in.Title, in.Body, in.Recommended, in.Reason)
	return append(out, optionTexts(in.Options)...)
}

// optionTexts is every string an option carries.
func optionTexts(options []questions.Option) []string {
	out := make([]string, 0, 3*len(options))
	for _, o := range options {
		out = append(out, o.Key, o.Label, o.Detail)
	}
	return out
}

// row is one question as a face sees it: the record plus whether the asker is
// DURABLY closed. Closure comes from the child row, never from this daemon's
// in-memory store: a child spawned later by another daemon is absent from this
// daemon's memory but open, and showing it closed would disable reply for a
// question the owning daemon still delivers. A row that does not exist, or
// exists and is not closed, is not closed.
func (s *questionService) row(ctx context.Context, q questions.Question) (connectapi.QuestionRow, error) {
	rows, err := s.rows(ctx, []questions.Question{q})
	if err != nil {
		return connectapi.QuestionRow{}, err
	}
	return rows[0], nil
}

// rows is row for a page: one closure read names every asker, so a page costs
// one query rather than one per question.
func (s *questionService) rows(ctx context.Context, qs []questions.Question) ([]connectapi.QuestionRow, error) {
	if len(qs) == 0 {
		return nil, nil
	}
	ids := make([]string, 0, len(qs))
	seen := make(map[string]bool, len(qs))
	for _, q := range qs {
		if q.AskedBy == "" || seen[q.AskedBy] {
			continue
		}
		seen[q.AskedBy] = true
		ids = append(ids, q.AskedBy)
	}
	closed, err := s.store.ClosedAskers(ctx, ids)
	if err != nil {
		return nil, questionStoreError(err)
	}
	out := make([]connectapi.QuestionRow, 0, len(qs))
	for _, q := range qs {
		out = append(out, connectapi.QuestionRow{Question: q, AskerClosed: closed[q.AskedBy]})
	}
	return out, nil
}

// questionStoreError maps the store's refusals onto the codes a caller can act
// on. A foreign id and a missing one answer the same NotFound, and a caller who
// is not the asker answers it too: which of the three it was is not the
// caller's business.
//
// The three FailedPrecondition refusals also carry an ErrorInfo reason
// (pkg/rpcreason), because the code alone cannot say which precondition failed
// and a client chooses a different recovery for each.
func questionStoreError(err error) error {
	var ve *questions.ValidationError
	switch {
	case errors.As(err, &ve):
		return connect.NewError(connect.CodeInvalidArgument, errors.New(ve.Error()))
	case errors.Is(err, questions.ErrStale):
		return rpcreason.Attach(connect.NewError(connect.CodeFailedPrecondition,
			errors.New("question changed; reload it")), protocol.ErrQuestionStale)
	case errors.Is(err, questions.ErrNotOpen):
		return rpcreason.Attach(connect.NewError(connect.CodeFailedPrecondition,
			errors.New("question is not open")), protocol.ErrQuestionNotOpen)
	case errors.Is(err, questions.ErrNotFound), errors.Is(err, questions.ErrNotAsker):
		return connect.NewError(connect.CodeNotFound, errors.New("question not found"))
	case errors.Is(err, questions.ErrGroup):
		return rpcreason.Attach(connect.NewError(connect.CodeFailedPrecondition, err),
			protocol.ErrQuestionGroup)
	}
	return err
}

// catchUpQuestions delivers every question this daemon's children have not been
// given yet. It runs at boot, after the recovery walk decided which rows this
// daemon owns: a question answered while another daemon owned the asker, or
// while this one was down, is inserted as a pending inbox row here and delivered
// by replayInbox when the child resumes.
//
// The set is c.st.List(): design §5 says "at boot for every child this daemon
// owns", and the live store holds exactly the rows this daemon spawned, recovered
// or adopted, EXITED ones included. Including them is deliberate: a row inserted
// for a killed asker waits in the queue and replayInbox delivers it on resume,
// which is the same path an answer written while the child was down takes. A row
// that belongs to another daemon cannot leak in even so, because the store's
// insert is fenced on the child row's daemon (AcceptQuestionTx): a foreign child
// commits no row and no cursor movement (pkg/questionsdb's
// TestDeliveryIsFencedToTheOwningDaemon).
//
// It is cheap by construction (a read per child, and a transaction only for a
// question actually behind), and it is never fatal: a boot that cannot read the
// question table must still serve its children.
//
// A catch-up that INSERTED a row kicks delivery for that child: a child the walk
// resumed runs its own replayInbox (CatchUp, then DeliverAll), and this insert
// can land after that drain, leaving the row pending for a live, idle child
// until some unrelated delivery happens. The kick skips an exited child, whose
// row waits for its next resume.
func (c *Controller) catchUpQuestions(ctx context.Context) {
	if c.questionStore == nil {
		return
	}
	for _, snap := range c.st.List() {
		inserted, err := c.questionStore.CatchUp(ctx, snap.ChildID)
		if err != nil {
			slog.Warn("questions: boot catch-up failed; the rows are delivered on the next resume",
				"childId", snap.ChildID, "error", err)
			continue
		}
		if inserted {
			c.kickQuestionDelivery(snap.ChildID)
		}
	}
}

// publishClosedAskerQuestions republishes each of a just-closed child's open
// questions under a new seq, so a watcher receives asker_closed=true and drops
// the reply box.
// The close tombstone has already committed when this runs, which is what the
// durable closure read sees; the publish is best-effort and never fails a close.
func (c *Controller) publishClosedAskerQuestions(childID string) {
	if c.questionStore == nil || c.questionWatch == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	qs, err := c.questionStore.ReseqOpenForAsker(ctx, childID)
	if err != nil {
		slog.Warn("close: read the child's open questions", "childId", childID, "error", err)
		return
	}
	svc := &questionService{c: c, store: c.questionStore}
	rows, err := svc.rows(ctx, qs)
	if err != nil {
		slog.Warn("close: resolve asker_closed", "childId", childID, "error", err)
		return
	}
	for _, row := range rows {
		svc.publishRow(row)
	}
}
