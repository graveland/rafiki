// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/inbox"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/questions"
	"go.graveland.dev/rafiki/pkg/server"
)

// fakeQuestionStore is a questions.Store that records what it was asked, so a
// test can assert that a refused call reached the store at all. A refused input
// must reach nothing: that is the difference between "the value was refused"
// and "the value was written and then reported".
type fakeQuestionStore struct {
	mu       sync.Mutex
	calls    []string
	question questions.Question
	err      error
	inserted bool
	caughtUp []string
}

func (f *fakeQuestionStore) record(name string) {
	f.mu.Lock()
	f.calls = append(f.calls, name)
	f.mu.Unlock()
}

func (f *fakeQuestionStore) called() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.calls...)
}

func (f *fakeQuestionStore) Create(context.Context, string, string, string, questions.CreateInput) (questions.Question, error) {
	f.record("Create")
	return f.question, f.err
}

func (f *fakeQuestionStore) Update(context.Context, string, string, string, int64, questions.UpdateInput) (questions.Question, error) {
	f.record("Update")
	return f.question, f.err
}

func (f *fakeQuestionStore) Reply(context.Context, string, questions.Actor, string, int64, string) (questions.Question, bool, error) {
	f.record("Reply")
	return f.question, f.inserted, f.err
}

func (f *fakeQuestionStore) Answer(context.Context, string, string, string, int64, string, string) (questions.Question, bool, error) {
	f.record("Answer")
	return f.question, f.inserted, f.err
}

func (f *fakeQuestionStore) AnswerGroup(context.Context, string, string, string, []questions.GroupItem) ([]questions.Question, bool, error) {
	f.record("AnswerGroup")
	if f.err != nil {
		return nil, false, f.err
	}
	return []questions.Question{f.question}, f.inserted, nil
}

func (f *fakeQuestionStore) Withdraw(context.Context, string, questions.Actor, string, int64) (questions.Question, bool, error) {
	f.record("Withdraw")
	return f.question, f.inserted, f.err
}

func (f *fakeQuestionStore) Get(context.Context, string, string) (questions.Question, error) {
	f.record("Get")
	return f.question, f.err
}

func (f *fakeQuestionStore) List(context.Context, string, questions.ListFilter) ([]questions.Question, string, error) {
	f.record("List")
	if f.err != nil {
		return nil, "", f.err
	}
	return []questions.Question{f.question}, "next", nil
}

func (f *fakeQuestionStore) OpenForAsker(context.Context, string) ([]questions.Question, error) {
	f.record("OpenForAsker")
	return nil, f.err
}

func (f *fakeQuestionStore) HasOpenOperatorTurn(context.Context, string) (bool, string, error) {
	f.record("HasOpenOperatorTurn")
	return false, "", f.err
}

func (f *fakeQuestionStore) CatchUp(_ context.Context, askedBy string) (bool, error) {
	f.record("CatchUp")
	f.mu.Lock()
	f.caughtUp = append(f.caughtUp, askedBy)
	f.mu.Unlock()
	return f.inserted, f.err
}

// insertQuestionChild adds one child row to c's live store.
func insertQuestionChild(c *Controller, id, kind, owner, parent string, native bool) {
	labels := map[string]string{}
	if parent != "" {
		labels[childstore.LabelParent] = parent
	}
	c.st.Insert(&childstore.Session{
		ChildID: id, Name: id + "-name", Kind: kind, OwnerUserID: owner,
		Native: native, Status: protocol.StatusIdle, StartedAt: time.Now(), Labels: labels,
	})
}

// questionCallerFixture is a Controller holding every child shape the
// asking-capable rule has to tell apart.
func questionCallerFixture(t *testing.T) *Controller {
	t.Helper()
	c := &Controller{st: childstore.New(), cm: newChildManager(), questionWatch: newQuestionHub()}
	insertQuestionChild(c, "c_root", protocol.KindFundi, "u1", "", false)
	insertQuestionChild(c, "c_fundi", protocol.KindFundi, "u1", "", false)
	insertQuestionChild(c, "c_claude", protocol.KindClaude, "u1", "", false)
	insertQuestionChild(c, "c_parented", protocol.KindFundi, "u1", "c_root", false)
	insertQuestionChild(c, "c_native", protocol.KindClaude, "u1", "", true)
	insertQuestionChild(c, "c_script", protocol.KindScript, "u1", "", false)
	insertQuestionChild(c, "c_ownerless", protocol.KindFundi, "", "", false)
	return c
}

func callerContext(id *server.Identity) context.Context {
	return server.WithIdentity(context.Background(), id)
}

// TestQuestionCallerResolution pins the authority rule from ONE snapshot of the
// caller's child row: a named user is its own owner with no admin widening, and
// a child credential is asking-capable only when the stored row says registered,
// non-native, kind fundi or claude, top-level and owned.
func TestQuestionCallerResolution(t *testing.T) {
	c := assert.NewCollecting(t)
	svc := &questionService{c: questionCallerFixture(t)}

	// A named user, admin or not: the owner is its own user id.
	for _, id := range []*server.Identity{
		{Via: server.ProvenanceUser, UserID: "u1"},
		{Via: server.ProvenanceUser, UserID: "u1", IsAdmin: true},
	} {
		caller, err := svc.caller(callerContext(id))
		c.NoError(err, "a named user must resolve")
		c.Eq("u1", caller.owner, "a named user's owner is its own user id, admin included")
		c.Eq(questions.AuthorOperator, caller.actor.Kind)
		c.Eq("u1", caller.actor.ID)
		c.Eq("", caller.child, "a named user names no child")
	}

	// A top-level fundi or claude child with an owner.
	for _, child := range []string{"c_fundi", "c_claude"} {
		caller, err := svc.caller(callerContext(&server.Identity{
			Via: server.ProvenanceChildToken, ChildID: child,
			// The credential's own UserID is not the authority: the STORED row
			// is. A stale or forged owner on the credential must not widen it.
			UserID: "u_other",
		}))
		c.NoError(err, "%s must be asking-capable", child)
		c.Eq("u1", caller.owner, "%s's owner comes from its child row, not the credential", child)
		c.Eq(child, caller.child)
		c.Eq(child+"-name", caller.childName, "the asker's name is recorded at creation")
		c.Eq(questions.AuthorAsker, caller.actor.Kind)
		c.Eq(child, caller.actor.ID)
	}

	// Every shape that must be refused. Each answers PermissionDenied, and the
	// reason never says which shape it was.
	for _, tc := range []struct {
		name string
		id   *server.Identity
	}{
		{"anonymous socket", nil},
		{"named user with no user id", &server.Identity{Via: server.ProvenanceUser}},
		{"per-boot secret", &server.Identity{}},
		{"attributed per-boot secret", &server.Identity{Via: server.ProvenanceChildAttributed, ChildID: "c_fundi"}},
		{"notify-scoped token", &server.Identity{Via: server.ProvenanceNotify}},
		{"child token naming no child", &server.Identity{Via: server.ProvenanceChildToken}},
		{"parented child", &server.Identity{Via: server.ProvenanceChildToken, ChildID: "c_parented"}},
		{"native child", &server.Identity{Via: server.ProvenanceChildToken, ChildID: "c_native"}},
		{"script child", &server.Identity{Via: server.ProvenanceChildToken, ChildID: "c_script"}},
		{"ownerless child", &server.Identity{Via: server.ProvenanceChildToken, ChildID: "c_ownerless"}},
		{"unknown child", &server.Identity{Via: server.ProvenanceChildToken, ChildID: "c_gone"}},
	} {
		_, err := svc.caller(callerContext(tc.id))
		c.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "%s must be refused", tc.name)
	}
}

// TestQuestionServiceRefusesTheAskerOnlyVerbsToANamedUser pins the half of the
// authority rule the policy table cannot express: it admits a named user to
// CreateQuestion and UpdateQuestion because the same rows carry the verbs a user
// really does own, so the service refuses a user with no asker.
func TestQuestionServiceRefusesTheAskerOnlyVerbsToANamedUser(t *testing.T) {
	ck := assert.NewAborting(t)
	c := questionCallerFixture(t)
	store := &fakeQuestionStore{}
	svc := &questionService{c: c, store: store}
	user := callerContext(&server.Identity{Via: server.ProvenanceUser, UserID: "u1"})

	_, err := svc.CreateQuestion(user, questions.CreateInput{Title: "t", Body: "b"})
	ck.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "a named user cannot ask")
	_, err = svc.UpdateQuestion(user, "q_1", 1, questions.UpdateInput{Title: "t", Body: "b"})
	ck.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "a named user cannot revise")
	ck.Eq(0, len(store.called()), "a refused caller reaches no store, got %v", store.called())

	// A named user's own verbs do reach the store.
	if _, err := svc.WithdrawQuestion(user, "q_1", 1); err != nil {
		t.Fatalf("WithdrawQuestion as a named user = %v, want it admitted", err)
	}
	if _, err := svc.ReplyQuestion(user, "q_1", 1, "hello"); err != nil {
		t.Fatalf("ReplyQuestion as a named user = %v, want it admitted", err)
	}
}

// TestQuestionServiceRefusesAChildTheOperatorVerbs pins the other half: the gate
// already refuses a child credential on Answer/AnswerGroup/Watch, and the
// service repeats it so a second face (the agent tools) cannot widen it.
func TestQuestionServiceRefusesAChildTheOperatorVerbs(t *testing.T) {
	ck := assert.NewAborting(t)
	c := questionCallerFixture(t)
	store := &fakeQuestionStore{}
	svc := &questionService{c: c, store: store}
	child := callerContext(&server.Identity{Via: server.ProvenanceChildToken, ChildID: "c_fundi"})

	_, err := svc.AnswerQuestion(child, "q_1", 1, "yes", "")
	ck.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "a child cannot answer")
	_, err = svc.AnswerGroup(child, "g_1", []questions.GroupItem{{ID: "q_1", Rev: 1}})
	ck.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "a child cannot answer a group")
	_, err = svc.WatchQuestions(child, "")
	ck.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "a child cannot watch")
	ck.Eq(0, len(store.called()), "a refused caller reaches no store, got %v", store.called())
}

// TestQuestionWritesRefuseASecretInEveryField pins the secret rule per field:
// every string a question stores or delivers is checked before the store is
// touched, so a refusal writes no row, delivers nothing, publishes nothing and
// never echoes the value.
func TestQuestionWritesRefuseASecretInEveryField(t *testing.T) {
	c := assert.NewCollecting(t)
	ctrl := scrubOwnerController(t)
	ctrl.questionWatch = newQuestionHub()
	insertQuestionChild(ctrl, "c_fundi", protocol.KindFundi, "u1", "", false)
	store := &fakeQuestionStore{}
	svc := &questionService{c: ctrl, store: store}
	child := callerContext(&server.Identity{Via: server.ProvenanceChildToken, ChildID: "c_fundi"})
	user := callerContext(&server.Identity{Via: server.ProvenanceUser, UserID: "u1"})

	leak := "the token is " + scrubSecret
	options := []questions.Option{{Key: "yes", Label: "ok", Detail: "fine"}}

	check := func(where string, err error) {
		// The refusal is the daemon's authored ControllerError (InvalidArgument
		// on the wire), returned unchanged so the handler's shared mapper
		// answers the code. What matters here is that it is that refusal, that
		// it names no value, and that nothing was written.
		var ce *connectapi.ControllerError
		c.True(errors.As(err, &ce), "%s must be refused with the daemon's refusal, got %v", where, err)
		if ce != nil {
			c.Eq(protocol.ErrInvalidArgs, ce.Code, "%s", where)
		}
		if err != nil && strings.Contains(err.Error(), scrubSecret) {
			c.True(false, "%s echoed the secret value: %v", where, err)
		}
		c.Eq(0, len(store.called()), "%s reached the store, got %v", where, store.called())
	}

	_, err := svc.CreateQuestion(child, questions.CreateInput{Title: leak, Body: "b", Options: options})
	check("a create with the value in the title", err)
	_, err = svc.CreateQuestion(child, questions.CreateInput{Title: "t", Body: leak, Options: options})
	check("a create with the value in the body", err)
	_, err = svc.CreateQuestion(child, questions.CreateInput{Title: "t", Body: "b", Options: options, Reason: leak})
	check("a create with the value in the reason", err)
	_, err = svc.CreateQuestion(child, questions.CreateInput{Title: "t", Body: "b",
		Options: []questions.Option{{Key: "yes", Label: leak}}})
	check("a create with the value in an option label", err)
	_, err = svc.CreateQuestion(child, questions.CreateInput{Title: "t", Body: "b",
		Options: []questions.Option{{Key: "yes", Label: "ok", Detail: leak}}})
	check("a create with the value in an option detail", err)

	_, err = svc.UpdateQuestion(child, "q_1", 1, questions.UpdateInput{Title: leak, Body: "b"})
	check("an update with the value in the title", err)
	_, err = svc.UpdateQuestion(child, "q_1", 1, questions.UpdateInput{Title: "t", Body: "b",
		Options: []questions.Option{{Key: "yes", Label: "ok", Detail: leak}}})
	check("an update with the value in an option detail", err)

	_, err = svc.ReplyQuestion(user, "q_1", 1, leak)
	check("a reply carrying the value", err)
	_, err = svc.AnswerQuestion(user, "q_1", 1, "", leak)
	check("an answer carrying the value", err)

	// The encoded form is caught too: the check goes through the scrubber, not
	// a string comparison.
	encoded := base64.StdEncoding.EncodeToString([]byte(scrubSecret))
	_, err = svc.ReplyQuestion(user, "q_1", 1, encoded)
	check("a reply carrying the base64 value", err)
}

// TestQuestionStoreErrorMapping pins the code and the sentence each store
// refusal becomes. A foreign id, a missing id and a non-asker answer the same
// NotFound: which one it was is not the caller's business.
func TestQuestionStoreErrorMapping(t *testing.T) {
	c := assert.NewCollecting(t)
	msgOf := func(err error) string {
		var ce *connect.Error
		if errors.As(err, &ce) {
			return ce.Message()
		}
		return err.Error()
	}
	for _, tc := range []struct {
		err  error
		code connect.Code
		msg  string
	}{
		{fmt.Errorf("%w: q_1 is at rev 3", questions.ErrStale), connect.CodeFailedPrecondition, "question changed; reload it"},
		{fmt.Errorf("%w: q_1", questions.ErrNotOpen), connect.CodeFailedPrecondition, "question is not open"},
		{fmt.Errorf("%w: q_1", questions.ErrNotFound), connect.CodeNotFound, "question not found"},
		{fmt.Errorf("%w: question q_1", questions.ErrNotAsker), connect.CodeNotFound, "question not found"},
		{fmt.Errorf("%w: question q_1 is not in group g_1", questions.ErrGroup), connect.CodeFailedPrecondition,
			"questions: group precondition failed: question q_1 is not in group g_1"},
		{&questions.ValidationError{Field: "title", Msg: "1..200 characters"}, connect.CodeInvalidArgument,
			"questions: invalid title: 1..200 characters"},
	} {
		err := questionStoreError(tc.err)
		c.Eq(tc.code, connect.CodeOf(err), "%v", tc.err)
		c.Eq(tc.msg, msgOf(err), "%v", tc.err)
	}
	// Anything unrecognised is left for the handler's fallthrough, which logs
	// it and answers internal.
	other := errors.New("connection reset by peer")
	c.Eq(other, questionStoreError(other), "an unknown error must not be rewritten")
}

// TestQuestionServicePublishesOnlyACommittedWrite pins the ordering rule from
// the other side: a write that failed publishes nothing, so a watcher never sees
// a question that was not stored.
func TestQuestionServicePublishesOnlyACommittedWrite(t *testing.T) {
	ck := assert.NewAborting(t)
	c := questionCallerFixture(t)
	q := questions.Question{ID: "q_1", Owner: "u1", Ledger: "p", State: questions.StateOpen, Seq: 1, Rev: 1}
	store := &fakeQuestionStore{question: q, err: questions.ErrStale}
	svc := &questionService{c: c, store: store}
	sub := c.questionWatch.subscribe("u1", "")
	defer sub.Cancel()
	child := callerContext(&server.Identity{Via: server.ProvenanceChildToken, ChildID: "c_fundi"})

	if _, err := svc.UpdateQuestion(child, "q_1", 1, questions.UpdateInput{Title: "t", Body: "b"}); err == nil {
		t.Fatal("a stale update must be refused")
	}
	select {
	case ch := <-sub.Changes:
		t.Fatalf("a failed write published a change: %+v", ch)
	default:
	}

	store.err = nil
	if _, err := svc.UpdateQuestion(child, "q_1", 1, questions.UpdateInput{Title: "t", Body: "b"}); err != nil {
		t.Fatalf("UpdateQuestion = %v", err)
	}
	select {
	case ch := <-sub.Changes:
		ck.True(ch.Question != nil, "a committed open question publishes an upsert")
		ck.Eq(int64(1), ch.Seq)
	case <-time.After(2 * time.Second):
		t.Fatal("a committed write published no change")
	}
}

// TestQuestionRowReportsAClosedAsker pins asker_closed: a question whose asker
// this daemon holds no live row for is closed or unknown, and both mean nothing
// delivered will reach it.
func TestQuestionRowReportsAClosedAsker(t *testing.T) {
	ck := assert.NewAborting(t)
	c := questionCallerFixture(t)
	svc := &questionService{c: c}
	ck.False(svc.row(questions.Question{ID: "q_1", AskedBy: "c_fundi"}).AskerClosed,
		"a live asker is not closed")
	ck.True(svc.row(questions.Question{ID: "q_1", AskedBy: "c_gone"}).AskerClosed,
		"an unknown asker is closed")
}

// TestQuestionHubPublishesPerOwnerAndLedger pins the fan-out: only the owner's
// watchers hear a change, a ledger filter narrows it, and a final state is
// published as a removal.
func TestQuestionHubPublishesPerOwnerAndLedger(t *testing.T) {
	ck := assert.NewAborting(t)
	h := newQuestionHub()
	all := h.subscribe("u1", "")
	defer all.Cancel()
	oneLedger := h.subscribe("u1", "proj")
	defer oneLedger.Cancel()
	otherOwner := h.subscribe("u2", "")
	defer otherOwner.Cancel()

	q := questions.Question{ID: "q_1", Owner: "u1", Ledger: "proj", State: questions.StateOpen, Seq: 4, Rev: 1}
	h.publish(connectapi.QuestionRow{Question: q})

	for _, sub := range []connectapi.QuestionSubscription{all, oneLedger} {
		select {
		case ch := <-sub.Changes:
			ck.Eq(int64(4), ch.Seq)
			ck.True(ch.Question != nil, "an open question is an upsert")
			ck.Eq("q_1", ch.Question.ID)
		case <-time.After(2 * time.Second):
			t.Fatal("a matching watcher heard nothing")
		}
	}
	select {
	case ch := <-otherOwner.Changes:
		t.Fatalf("another owner's watcher heard a change: %+v", ch)
	default:
	}

	// A question in another ledger does not reach the narrowed watcher.
	other := questions.Question{ID: "q_2", Owner: "u1", Ledger: "elsewhere", State: questions.StateOpen, Seq: 1}
	h.publish(connectapi.QuestionRow{Question: other})
	select {
	case ch := <-oneLedger.Changes:
		t.Fatalf("a ledger-narrowed watcher heard another ledger: %+v", ch)
	default:
	}
	select {
	case ch := <-all.Changes:
		ck.Eq("q_2", ch.Question.ID, "an unfiltered watcher hears every ledger")
	case <-time.After(2 * time.Second):
		t.Fatal("the unfiltered watcher heard nothing")
	}

	// A final state is a removal, carrying the seq that ordered it.
	answered := q
	answered.State = questions.StateAnswered
	answered.Seq = 6
	h.publish(connectapi.QuestionRow{Question: answered})
	select {
	case ch := <-all.Changes:
		ck.Eq("q_1", ch.RemovedID, "a final question is published as a removal")
		ck.Eq(int64(6), ch.Seq)
		ck.True(ch.Question == nil)
	case <-time.After(2 * time.Second):
		t.Fatal("the removal was not published")
	}
}

// TestQuestionHubDropsASlowWatcher pins the backpressure rule: a watcher that
// cannot keep up is dropped rather than blocking the writer, which is what makes
// its stream end and reconnect into a fresh snapshot.
func TestQuestionHubDropsASlowWatcher(t *testing.T) {
	h := newQuestionHub()
	sub := h.subscribe("u1", "")
	defer sub.Cancel()
	q := questions.Question{ID: "q_1", Owner: "u1", Ledger: "p", State: questions.StateOpen, Rev: 1}
	for i := 0; i < questionWatchBuffer; i++ {
		q.Seq = int64(i + 1)
		h.publish(connectapi.QuestionRow{Question: q})
	}
	select {
	case <-sub.Dropped:
		t.Fatal("the watcher was dropped before its buffer filled")
	default:
	}
	q.Seq = int64(questionWatchBuffer + 1)
	h.publish(connectapi.QuestionRow{Question: q})
	select {
	case <-sub.Dropped:
	case <-time.After(2 * time.Second):
		t.Fatal("a full watcher was not dropped")
	}
	// Dropping removes it: a later publish neither blocks nor panics.
	h.publish(connectapi.QuestionRow{Question: q})
}

// TestQuestionHubCancelRemovesTheSubscription pins that a cancelled watcher
// hears nothing more and that a second cancel is harmless.
func TestQuestionHubCancelRemovesTheSubscription(t *testing.T) {
	h := newQuestionHub()
	sub := h.subscribe("u1", "")
	sub.Cancel()
	sub.Cancel()
	h.publish(connectapi.QuestionRow{Question: questions.Question{
		ID: "q_1", Owner: "u1", State: questions.StateOpen, Seq: 1,
	}})
	select {
	case ch := <-sub.Changes:
		t.Fatalf("a cancelled watcher heard a change: %+v", ch)
	default:
	}
}

// TestCatchUpQuestionsCoversEveryOwnedChild pins the boot half: after the
// recovery walk, every child this daemon holds gets its catch-up read, so a
// question answered while this daemon was down is inserted before anything
// resumes. A daemon with no database has no store and must simply do nothing.
func TestCatchUpQuestionsCoversEveryOwnedChild(t *testing.T) {
	ck := assert.NewAborting(t)
	c := questionCallerFixture(t)
	store := &fakeQuestionStore{}
	c.questionStore = store
	c.catchUpQuestions(context.Background())
	ck.Eq(len(c.st.List()), len(store.caughtUp), "one catch-up per child this daemon holds: %v", store.caughtUp)
	seen := map[string]bool{}
	for _, id := range store.caughtUp {
		seen[id] = true
	}
	ck.True(seen["c_fundi"] && seen["c_ownerless"], "every child is covered, eligible or not: %v", store.caughtUp)

	(&Controller{}).catchUpQuestions(context.Background())
}

// TestReplayInboxCatchesUpQuestions pins the resume half of delivery: a question
// answered while the child was down is inserted into the inbox before the
// delivery, so the replay that follows picks it up.
func TestReplayInboxCatchesUpQuestions(t *testing.T) {
	ck := assert.NewAborting(t)
	c := newTestController(t)
	c.inbox = c.newInboxQueue(inbox.NewMemory())
	store := &fakeQuestionStore{}
	c.questionStore = store

	c.replayInbox(context.Background(), "c_1")
	ck.Eq(1, len(store.caughtUp), "replayInbox must catch up questions for the child")
	ck.Eq("c_1", store.caughtUp[0])
}
