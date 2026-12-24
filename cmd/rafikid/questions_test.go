// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/connectapi"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/gen/rafiki/v1/rafikiv1connect"
	"go.graveland.dev/rafiki/pkg/inbox"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/questions"
	"go.graveland.dev/rafiki/pkg/rpcreason"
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
	// listed and nextPage are List's answer, so a test can serve a snapshot
	// (and stop at the last page) rather than paging forever.
	listed   []questions.Question
	nextPage string
	// openTurn and openTitle are HasOpenOperatorTurn's answer, so a display
	// test can drive the derived waiting_on=question fact without a database.
	openTurn  bool
	openTitle string
	// openForAsker is what ReseqOpenForAsker advances and returns, so a close test can drive the
	// republish of the closed asker's questions.
	openForAsker []questions.Question
	// closedAskers is ClosedAskers' answer: the askers whose DURABLE child row
	// is closed. An asker absent from it is open, whatever this daemon's live
	// store holds.
	closedAskers map[string]bool
	// The arguments of the last write/read, so a binding test can assert that
	// the caller the adapter carries is the one the store was called with (and
	// that no tool argument widened it).
	gotOwner   string
	gotAsker   string
	gotAskedBy string
	gotFilter  questions.ListFilter
	gotCreate  questions.CreateInput
	gotUpdate  questions.UpdateInput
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

func (f *fakeQuestionStore) Create(_ context.Context, owner, asker, _ string, in questions.CreateInput) (questions.Question, error) {
	f.record("Create")
	f.mu.Lock()
	f.gotOwner, f.gotAsker, f.gotCreate = owner, asker, in
	f.mu.Unlock()
	return f.question, f.err
}

func (f *fakeQuestionStore) Update(_ context.Context, owner, asker, _ string, _ int64, in questions.UpdateInput) (questions.Question, error) {
	f.record("Update")
	f.mu.Lock()
	f.gotOwner, f.gotAsker, f.gotUpdate = owner, asker, in
	f.mu.Unlock()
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

func (f *fakeQuestionStore) List(_ context.Context, owner string, filter questions.ListFilter) ([]questions.Question, string, error) {
	f.record("List")
	f.mu.Lock()
	f.gotOwner, f.gotFilter = owner, filter
	f.mu.Unlock()
	if f.err != nil {
		return nil, "", f.err
	}
	return f.listed, f.nextPage, nil
}

func (f *fakeQuestionStore) ReseqOpenForAsker(_ context.Context, askedBy string) ([]questions.Question, error) {
	f.record("ReseqOpenForAsker")
	f.mu.Lock()
	f.gotAskedBy = askedBy
	defer f.mu.Unlock()
	for i := range f.openForAsker {
		f.openForAsker[i].Seq++
	}
	return slices.Clone(f.openForAsker), f.err
}

func (f *fakeQuestionStore) ClosedAskers(_ context.Context, askedBy []string) (map[string]bool, error) {
	f.record("ClosedAskers")
	if f.err != nil {
		return nil, f.err
	}
	out := make(map[string]bool, len(askedBy))
	for _, id := range askedBy {
		if f.closedAskers[id] {
			out[id] = true
		}
	}
	return out, nil
}

func (f *fakeQuestionStore) HasOpenOperatorTurn(_ context.Context, askedBy string) (bool, string, error) {
	f.record("HasOpenOperatorTurn")
	f.mu.Lock()
	f.gotAskedBy = askedBy
	f.mu.Unlock()
	return f.openTurn, f.openTitle, f.err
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
	_, err = svc.CreateQuestion(child, questions.CreateInput{Title: "t", Body: "b",
		Options: []questions.Option{{Key: leak, Label: "ok"}}})
	check("a create with the value in an option key", err)
	_, err = svc.CreateQuestion(child, questions.CreateInput{Title: "t", Body: "b", Recommended: leak})
	check("a create with the value in the recommendation", err)
	// The ledger and the group id are stored and shown to the operator, so they
	// are checked like any other string even though neither has a charset.
	_, err = svc.CreateQuestion(child, questions.CreateInput{Ledger: leak, Title: "t", Body: "b"})
	check("a create with the value in the ledger", err)
	_, err = svc.CreateQuestion(child, questions.CreateInput{GroupID: leak, Title: "t", Body: "b"})
	check("a create with the value in the group id", err)

	_, err = svc.UpdateQuestion(child, "q_1", 1, questions.UpdateInput{Title: leak, Body: "b"})
	check("an update with the value in the title", err)
	_, err = svc.UpdateQuestion(child, "q_1", 1, questions.UpdateInput{Title: "t", Body: "b",
		Options: []questions.Option{{Key: "yes", Label: "ok", Detail: leak}}})
	check("an update with the value in an option detail", err)
	_, err = svc.UpdateQuestion(child, "q_1", 1, questions.UpdateInput{Title: "t", Body: "b",
		Options: []questions.Option{{Key: leak, Label: "ok"}}})
	check("an update with the value in an option key", err)
	_, err = svc.UpdateQuestion(child, "q_1", 1, questions.UpdateInput{
		Title: "t", Body: "b", Recommended: leak})
	check("an update with the value in the recommendation", err)

	_, err = svc.ReplyQuestion(user, "q_1", 1, leak)
	check("a reply carrying the value", err)
	_, err = svc.AnswerQuestion(user, "q_1", 1, "", leak)
	check("an answer carrying the value in its text", err)
	_, err = svc.AnswerQuestion(user, "q_1", 1, leak, "")
	check("an answer carrying the value in its key", err)

	// The encoded form is caught too: the check goes through the scrubber, not
	// a string comparison.
	encoded := base64.StdEncoding.EncodeToString([]byte(scrubSecret))
	_, err = svc.ReplyQuestion(user, "q_1", 1, encoded)
	check("a reply carrying the base64 value", err)
}

// TestQuestionCreateRefusesAnInvalidLedger pins design §3's "explicit and
// validated, defaulting the way task_add defaults": a ledger no task could use
// is refused before any row is written, naming the field, so a question never
// sits under a path the task ledger cannot.
func TestQuestionCreateRefusesAnInvalidLedger(t *testing.T) {
	ck := assert.NewAborting(t)
	c := questionCallerFixture(t)
	store := &fakeQuestionStore{}
	c.questionStore = store
	svc := &questionService{c: c, store: store}
	child := callerContext(&server.Identity{Via: server.ProvenanceChildToken, ChildID: "c_fundi"})

	for _, ledger := range []string{
		"projects.rafiki.auto-load",            // auto-load is for memories only
		"shared.projects",                      // the reserved shared prefix
		"projects." + strings.Repeat("a", 257), // a label over the 256-character cap
	} {
		_, err := svc.CreateQuestion(child, questions.CreateInput{Ledger: ledger, Title: "t", Body: "b"})
		ck.Eq(connect.CodeInvalidArgument, connect.CodeOf(err), "ledger %q must be refused", ledger)
		ck.StrContains(err.Error(), "ledger", "the refusal names the field")
	}
	ck.Eq(0, len(store.called()), "a refused ledger writes no row, got %v", store.called())

	// An empty ledger is not refused here: the store defaults it to the asker's
	// own child ledger, the way task_add defaults.
	store.question = questions.Question{ID: "q_1", AskedBy: "c_fundi"}
	_, err := svc.CreateQuestion(child, questions.CreateInput{Title: "t", Body: "b"})
	ck.Require().NoError(err, "an empty ledger must reach the store and default there")
}

// TestQuestionCloseRepublishesTheAskerClosedState pins the close path's half of
// design §5.4: when the asker closes, every watching client must be told, or it
// keeps the reply box and an operator reply is delivered to nobody. The close
// republishes each of the child's open questions with the new state.
func TestQuestionCloseRepublishesTheAskerClosedState(t *testing.T) {
	ck := assert.NewAborting(t)
	ctrl := newTestController(t)
	ctrl.st.Insert(&childstore.Session{
		ChildID: "c_asker", Kind: protocol.KindFundi, Status: protocol.StatusExited,
		Cwd: t.TempDir(), StartedAt: time.Now(), LastActivity: time.Now(),
	})
	q := questions.Question{ID: "q_1", Owner: "u1", Ledger: "p", AskedBy: "c_asker",
		State: questions.StateOpen, Rev: 1, Seq: 3}
	ctrl.questionStore = &fakeQuestionStore{
		openForAsker: []questions.Question{q},
		closedAskers: map[string]bool{"c_asker": true},
	}
	sub := ctrl.questionWatch.subscribe("u1", "")
	defer sub.Cancel()
	// The hub has already published this question, as it has any real one.
	ctrl.questionWatch.publish(connectapi.QuestionRow{Question: q})
	<-sub.Changes

	ck.Require().NoError(ctrl.Close("c_asker"), "Close")

	select {
	case ch := <-sub.Changes:
		ck.Require().NotNil(ch.Question, "the open question is republished as an upsert")
		ck.Eq("q_1", ch.Question.ID)
		ck.True(ch.Question.AskerClosed, "the republished state says the asker is closed")
		ck.Eq(q.Seq+1, ch.Seq, "under a seq a client will apply")
	case <-time.After(2 * time.Second):
		t.Fatal("closing the asker published nothing: every watcher would keep the reply box")
	}
}

// TestQuestionStoreErrorMapping pins the code, the sentence and the ErrorInfo
// reason each store refusal becomes. A foreign id, a missing id and a non-asker
// answer the same NotFound: which one it was is not the caller's business. The
// three FailedPrecondition refusals share one code, so the reason is the only
// thing that tells a client which recovery to take.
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
		err    error
		code   connect.Code
		msg    string
		reason string
	}{
		{fmt.Errorf("%w: q_1 is at rev 3", questions.ErrStale), connect.CodeFailedPrecondition, "question changed; reload it", protocol.ErrQuestionStale},
		{fmt.Errorf("%w: q_1", questions.ErrNotOpen), connect.CodeFailedPrecondition, "question is not open", protocol.ErrQuestionNotOpen},
		{fmt.Errorf("%w: q_1", questions.ErrNotFound), connect.CodeNotFound, "question not found", ""},
		{fmt.Errorf("%w: question q_1", questions.ErrNotAsker), connect.CodeNotFound, "question not found", ""},
		{fmt.Errorf("%w: question q_1 is not in group g_1", questions.ErrGroup), connect.CodeFailedPrecondition,
			"questions: group precondition failed: question q_1 is not in group g_1", protocol.ErrQuestionGroup},
		{&questions.ValidationError{Field: "title", Msg: "1..200 characters"}, connect.CodeInvalidArgument,
			"questions: invalid title: 1..200 characters", ""},
	} {
		err := questionStoreError(tc.err)
		c.Eq(tc.code, connect.CodeOf(err), "%v", tc.err)
		c.Eq(tc.msg, msgOf(err), "%v", tc.err)
		c.Eq(tc.reason, rpcreason.Reason(err), "%v", tc.err)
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

// ctxQuestionStore fails the closure read on a dead context, as a database does.
type ctxQuestionStore struct{ *fakeQuestionStore }

func (s ctxQuestionStore) ClosedAskers(ctx context.Context, ids []string) (map[string]bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return s.fakeQuestionStore.ClosedAskers(ctx, ids)
}

// A write that committed must reach the watchers even when its caller has hung
// up by the time it is published.
func TestQuestionServicePublishesAfterTheCallerHangsUp(t *testing.T) {
	ck := assert.NewAborting(t)
	c := questionCallerFixture(t)
	q := questions.Question{ID: "q_1", Owner: "u1", Ledger: "p", AskedBy: "c_fundi", State: questions.StateOpen, Seq: 1, Rev: 1}
	svc := &questionService{c: c, store: ctxQuestionStore{&fakeQuestionStore{question: q}}}
	sub := c.questionWatch.subscribe("u1", "")
	defer sub.Cancel()
	ctx, cancel := context.WithCancel(callerContext(&server.Identity{Via: server.ProvenanceChildToken, ChildID: "c_fundi"}))
	cancel()

	_, err := svc.UpdateQuestion(ctx, "q_1", 1, questions.UpdateInput{Title: "t", Body: "b"})
	ck.NoError(err, "UpdateQuestion")
	ck.Eq(1, len(sub.Changes), "the committed change was published")
}

// TestQuestionRowReportsAClosedAsker pins asker_closed to DURABLE closure: a
// row that does not exist, or exists and is not closed, is not closed. An asker
// owned by another daemon is absent from this daemon's live store and is still
// reachable; a closed row is closed even while this daemon still holds it.
func TestQuestionRowReportsAClosedAsker(t *testing.T) {
	ck := assert.NewAborting(t)
	c := questionCallerFixture(t)
	store := &fakeQuestionStore{}
	svc := &questionService{c: c, store: store}

	row, err := svc.row(context.Background(), questions.Question{ID: "q_1", AskedBy: "c_elsewhere"})
	ck.Require().NoError(err, "row")
	ck.False(row.AskerClosed,
		"an asker this daemon does not hold but whose row is open is reachable")

	store.closedAskers = map[string]bool{"c_fundi": true}
	row, err = svc.row(context.Background(), questions.Question{ID: "q_1", AskedBy: "c_fundi"})
	ck.Require().NoError(err, "row")
	ck.True(row.AskerClosed, "a durably closed asker reads closed")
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

// TestQuestionHubDropsAnOlderChange pins the hub's per-question ordering: a row
// lock orders the commits by seq, but each writer publishes after its own
// commit, so a removal at seq 5 can reach the hub before an older upsert at seq
// 4. The clients cannot recover from that (the removal deletes the held copy,
// and the late upsert then inserts a ghost open question), so the hub drops a
// change whose seq is not higher.
func TestQuestionHubDropsAnOlderChange(t *testing.T) {
	ck := assert.NewAborting(t)
	h := newQuestionHub()
	sub := h.subscribe("u1", "")
	defer sub.Cancel()

	removal := questions.Question{ID: "q_1", Owner: "u1", Ledger: "p", State: questions.StateAnswered, Seq: 5}
	h.publish(connectapi.QuestionRow{Question: removal})
	late := questions.Question{ID: "q_1", Owner: "u1", Ledger: "p", State: questions.StateOpen, Seq: 4}
	h.publish(connectapi.QuestionRow{Question: late})

	select {
	case ch := <-sub.Changes:
		ck.Eq("q_1", ch.RemovedID, "the removal is the change that arrives")
		ck.Eq(int64(5), ch.Seq)
		ck.True(ch.Question == nil, "a removal carries no question")
	case <-time.After(2 * time.Second):
		t.Fatal("the removal was not published")
	}
	select {
	case ch := <-sub.Changes:
		t.Fatalf("an older seq was published after a newer one, so a client would re-insert a ghost: %+v", ch)
	default:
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

// TestCatchUpQuestionsKicksDeliveryWhenItInserts pins the boot half of design
// §5's "after commit, if the asker is live, the daemon calls its ordinary inbox
// delivery": a row boot catch-up inserts for a child already live must be
// delivered now, not wait for an unrelated delivery. A catch-up that inserted
// nothing kicks nothing.
func TestCatchUpQuestionsKicksDeliveryWhenItInserts(t *testing.T) {
	ck := assert.NewAborting(t)
	c := questionCallerFixture(t)
	mem := inbox.NewMemory()
	_, err := mem.Accept(context.Background(), inbox.Inbound{
		ChildID: "c_fundi", Mode: inbox.ModeSteer, Text: "the operator's answer",
	})
	ck.Require().NoError(err, "seed a pending inbox row")
	deliveries := 0
	c.inbox = inbox.NewQueue(inbox.QueueConfig{
		Store: mem,
		Deliver: func(context.Context, inbox.Batch) (bool, error) {
			deliveries++
			return true, nil
		},
	})
	store := &fakeQuestionStore{inserted: false}
	c.questionStore = store

	c.catchUpQuestions(context.Background())
	ck.Eq(0, deliveries, "a catch-up that inserted no row kicks no delivery")

	store.inserted = true
	c.catchUpQuestions(context.Background())
	ck.Eq(1, deliveries, "an inserted catch-up row must be delivered to its live asker")
}

// TestQuestionProceduresPolicyGate pins the GATE and the TABLE, not the
// handler.
//
// This is the test the mounted-route one cannot be: questionService.caller,
// requireOperator and requireAsker refuse the same credentials one layer down
// and answer the same code, so an integration test that only sees
// PermissionDenied cannot tell a correct table from a gate that admits
// everyone. Every assertion here is on authorizeControlProcedure itself, so
// retargeting a row (AnswerQuestion to the mixed policy) or admitting every
// caller in the mixed branch fails.
func TestQuestionProceduresPolicyGate(t *testing.T) {
	c := assert.NewCollecting(t)
	mixed := []string{"ListQuestions", "GetQuestion", "CreateQuestion", "UpdateQuestion",
		"WithdrawQuestion", "ReplyQuestion"}
	operatorOnly := []string{"AnswerQuestion", "AnswerGroup", "WatchQuestions"}

	// The classification itself: a retargeted row fails here even where the two
	// policies would answer some credential the same way.
	for _, name := range mixed {
		c.Eq(policyNamedUserOrChildToken, policyFor(controlProcedurePrefix+name),
			"Control.%s must be the mixed policy", name)
	}
	for _, name := range operatorOnly {
		c.Eq(policyNamedUser, policyFor(controlProcedurePrefix+name),
			"Control.%s must be namedUser: a child credential can never answer or watch", name)
	}

	// Every credential shape the gate can be handed, and whether the two
	// policies admit it. named is "a user credential with a user id"; child is
	// "the per-child secret that names a child".
	identities := []struct {
		name  string
		id    *server.Identity
		named bool
		child bool
	}{
		{"anonymous unix socket", nil, false, false},
		{"bare per-boot secret", &server.Identity{}, false, false},
		{"per-boot secret naming no child", &server.Identity{Via: server.ProvenanceUnknown}, false, false},
		{"per-boot secret attributed to a session", &server.Identity{
			Via: server.ProvenanceChildAttributed, ChildID: "c_1", UserID: "u1"}, false, false},
		{"notify-scoped token", &server.Identity{Via: server.ProvenanceNotify, UserID: "u1"}, false, false},
		{"user credential with no user id", &server.Identity{Via: server.ProvenanceUser}, false, false},
		{"user credential", &server.Identity{Via: server.ProvenanceUser, UserID: "u1"}, true, false},
		{"admin user credential", &server.Identity{
			Via: server.ProvenanceUser, UserID: "u1", IsAdmin: true}, true, false},
		{"per-child secret", &server.Identity{Via: server.ProvenanceChildToken, ChildID: "c_1"}, false, true},
		{"per-child secret naming no child", &server.Identity{Via: server.ProvenanceChildToken}, false, false},
	}

	for _, group := range []struct {
		policy controlPolicy
		names  []string
	}{
		{policyNamedUserOrChildToken, mixed},
		{policyNamedUser, operatorOnly},
	} {
		for _, name := range group.names {
			procedure := controlProcedurePrefix + name
			for _, tc := range identities {
				ctx := server.WithIdentity(context.Background(), tc.id)
				err := authorizeControlProcedure(ctx, procedure)
				admitted := tc.named || (group.policy == policyNamedUserOrChildToken && tc.child)
				if admitted {
					c.NoError(err, "Control.%s must admit the %s, got %v", name, tc.name, err)
					continue
				}
				c.Eq(connect.CodePermissionDenied, connect.CodeOf(err),
					"Control.%s must refuse the %s (err = %v)", name, tc.name, err)
			}
		}
	}

	// The three refusing branches are distinguishable by their message, so a
	// mixed procedure answered by the namedUser branch (or a notify token
	// reaching the table at all) is visible rather than merely a right code.
	anonymous := server.WithIdentity(context.Background(), nil)
	mixedErr := authorizeControlProcedure(anonymous, controlProcedurePrefix+"ListQuestions")
	c.Require().NotNil(mixedErr, "ListQuestions must refuse the anonymous socket")
	c.StrContains(mixedErr.Error(), controlProcedurePrefix+"ListQuestions",
		"the mixed branch must name the procedure it refused")
	c.True(strings.Contains(mixedErr.Error(), "top-level agent's credential"),
		"the mixed branch's refusal must name what it admits, got %q", mixedErr.Error())

	namedErr := authorizeControlProcedure(anonymous, controlProcedurePrefix+"AnswerQuestion")
	c.Require().NotNil(namedErr, "AnswerQuestion must refuse the anonymous socket")
	c.False(strings.Contains(namedErr.Error(), "top-level agent's credential"),
		"AnswerQuestion was refused by the mixed branch: %q", namedErr.Error())

	notifyErr := authorizeControlProcedure(
		server.WithIdentity(context.Background(), &server.Identity{Via: server.ProvenanceNotify}),
		controlProcedurePrefix+"ListQuestions")
	c.Require().NotNil(notifyErr, "a notify token must be refused ListQuestions")
	c.StrContains(notifyErr.Error(), "notify-scoped token",
		"a notify token must be refused by its own branch, before the table")
}

// TestLoadChildrenCatchesUpQuestions pins the CALL SITE, not the function: the
// boot walk is where design §5's "at boot for every child this daemon owns"
// happens, and deleting the call must fail here. catchUpQuestions itself is
// covered by TestCatchUpQuestionsCoversEveryOwnedChild.
func TestLoadChildrenCatchesUpQuestions(t *testing.T) {
	ck := assert.NewAborting(t)
	c, _, _ := settleFixture(t)
	store := &fakeQuestionStore{}
	c.questionStore = store
	// One row the walk recovers as exited: it becomes part of this daemon's
	// live set without any resume machinery in a unit test.
	c.children = &seedChildStore{recs: []childstore.ChildRecord{{
		ChildID: "c_recovered", Kind: protocol.KindFundi,
		Status:    string(protocol.StatusExited),
		SpawnedAt: time.Now(),
	}}}

	c.loadChildren(context.Background())

	caught := map[string]bool{}
	for _, id := range store.caughtUp {
		caught[id] = true
	}
	ck.True(caught["c_recovered"],
		"loadChildren must catch up the recovered child's questions, got %v", store.caughtUp)
	ck.Eq(len(c.st.List()), len(store.caughtUp),
		"one catch-up per child this daemon holds: caught up %v of %d", store.caughtUp, len(c.st.List()))
}

// TestWatchQuestionsHubOverflowEndsTheStream joins the REAL hub to the REAL
// handler and the REAL wire. The two halves were pinned separately (the hub
// drops a watcher that fills its buffer; a closed Dropped ends the stream), so
// this is the one test that proves they are wired to each other: publishing
// past the buffer to a watcher nobody is draining must end the stream
// ResourceExhausted, which is what tells the client to reconnect into a fresh
// snapshot.
//
// Each change is large on purpose. The handler parks inside the Send of the
// first change it takes (the client is not reading), so it cannot drain the
// channel while the loop publishes: the buffer fills at its bound and the next
// publish drops the watcher, deterministically rather than racing a reader.
func TestWatchQuestionsHubOverflowEndsTheStream(t *testing.T) {
	ck := assert.NewAborting(t)
	c := &Controller{st: childstore.New(), questionWatch: newQuestionHub()}
	// An empty snapshot, so the handler reaches its forward loop and the
	// marker arrives before anything is published.
	srv := connectapi.NewServer(nil)
	srv.SetQuestionManager(&questionService{c: c, store: &fakeQuestionStore{}})
	_, handler := srv.Routes()
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// The identity the gate would have resolved. This test is about the
		// hub-to-stream join, not admission.
		handler.ServeHTTP(w, r.WithContext(server.WithIdentity(r.Context(),
			&server.Identity{Via: server.ProvenanceUser, UserID: "u1"})))
	}))
	defer ts.Close()
	client := rafikiv1connect.NewControlClient(ts.Client(), ts.URL)

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	stream, err := client.WatchQuestions(ctx, connect.NewRequest(&rafikiv1.WatchQuestionsRequest{}))
	ck.NoError(err, "WatchQuestions")
	defer func() { _ = stream.Close() }()
	ck.True(stream.Receive(), "want the snapshot-end marker, got %v", stream.Err())
	ck.True(stream.Msg().GetSnapshotEnd(), "an empty snapshot still sends the marker")

	// Nothing reads the stream until every publish has happened. One body is
	// shared by every change, so the test costs one large allocation.
	body := strings.Repeat("x", 2<<20)
	for i := 0; i <= questionWatchBuffer+8; i++ {
		c.questionWatch.publish(connectapi.QuestionRow{Question: questions.Question{
			ID: fmt.Sprintf("q_%03d", i), Owner: "u1", Ledger: "p", State: questions.StateOpen,
			Seq: int64(i + 2), Rev: 1, Title: "change", Body: body,
		}})
	}

	for stream.Receive() {
	}
	ck.Eq(connect.CodeResourceExhausted, connect.CodeOf(stream.Err()),
		"a watcher the hub dropped must end the stream ResourceExhausted, got %v", stream.Err())
	ck.StrContains(stream.Err().Error(), "watch fell behind; reconnect", "the stream's reason")
}

// questionKickFixture is a controller whose asker has one row waiting in a real
// inbox queue, so a delivery kick is observable through the queue's own Deliver.
// deliverErr is what Deliver answers with, which is how a test drives the
// failure path.
func questionKickFixture(t *testing.T, deliverErr error) (*Controller, *fakeQuestionStore, *int) {
	t.Helper()
	ck := assert.NewAborting(t)
	c := questionCallerFixture(t)
	mem := inbox.NewMemory()
	_, err := mem.Accept(context.Background(), inbox.Inbound{
		ChildID: "c_fundi", Mode: inbox.ModeSteer, Text: "the operator's answer",
	})
	ck.NoError(err, "seed a pending inbox row")
	deliveries := 0
	c.inbox = inbox.NewQueue(inbox.QueueConfig{
		Store: mem,
		Deliver: func(context.Context, inbox.Batch) (bool, error) {
			deliveries++
			return true, deliverErr
		},
	})
	q := questions.Question{ID: "q_1", Owner: "u1", Ledger: "p", AskedBy: "c_fundi",
		State: questions.StateOpen, Rev: 2, Seq: 3}
	return c, &fakeQuestionStore{question: q, inserted: true}, &deliveries
}

// TestQuestionKickRunsOnEveryDeliveringVerb pins the three verbs whose write can
// insert the asker's row: each one must reach DeliverAll after its commit, not
// just AnswerQuestion (which the mounted-route test covers end to end).
func TestQuestionKickRunsOnEveryDeliveringVerb(t *testing.T) {
	for _, verb := range []struct {
		name string
		call func(*questionService, context.Context) error
	}{
		{"ReplyQuestion", func(s *questionService, ctx context.Context) error {
			_, err := s.ReplyQuestion(ctx, "q_1", 2, "a note")
			return err
		}},
		{"WithdrawQuestion", func(s *questionService, ctx context.Context) error {
			_, err := s.WithdrawQuestion(ctx, "q_1", 2)
			return err
		}},
		{"AnswerQuestion", func(s *questionService, ctx context.Context) error {
			_, err := s.AnswerQuestion(ctx, "q_1", 2, "yes", "")
			return err
		}},
		{"AnswerGroup", func(s *questionService, ctx context.Context) error {
			_, err := s.AnswerGroup(ctx, "g_1", []questions.GroupItem{{ID: "q_1", Rev: 2}})
			return err
		}},
	} {
		t.Run(verb.name, func(t *testing.T) {
			ck := assert.NewAborting(t)
			c, store, deliveries := questionKickFixture(t, nil)
			svc := &questionService{c: c, store: store}
			ck.NoError(verb.call(svc, callerContext(&server.Identity{
				Via: server.ProvenanceUser, UserID: "u1"})), "%s", verb.name)
			ck.Eq(1, *deliveries, "%s must kick delivery of the row it inserted", verb.name)
		})
	}

	// A write that inserted no row kicks nothing: a closed asker, or one owned
	// by another daemon, has nothing to deliver.
	t.Run("no row inserted", func(t *testing.T) {
		ck := assert.NewAborting(t)
		c, store, deliveries := questionKickFixture(t, nil)
		store.inserted = false
		svc := &questionService{c: c, store: store}
		_, err := svc.AnswerQuestion(callerContext(&server.Identity{
			Via: server.ProvenanceUser, UserID: "u1"}), "q_1", 2, "yes", "")
		ck.NoError(err, "AnswerQuestion")
		ck.Eq(0, *deliveries, "a write that inserted no row must not kick delivery")
	})
}

// TestQuestionKickFailureStillAnswers pins the failure posture: the record has
// committed, so a delivery that fails is logged and the RPC still succeeds with
// the committed question. The row stays queued for the next drain.
func TestQuestionKickFailureStillAnswers(t *testing.T) {
	ck := assert.NewAborting(t)
	c, store, deliveries := questionKickFixture(t, errors.New("child went away"))
	svc := &questionService{c: c, store: store}
	row, err := svc.AnswerQuestion(callerContext(&server.Identity{
		Via: server.ProvenanceUser, UserID: "u1"}), "q_1", 2, "yes", "")
	ck.NoError(err, "a failed delivery must not fail the answer: the record committed")
	ck.Eq("q_1", row.ID, "the committed question is still returned")
	ck.Eq(1, *deliveries, "the kick must have been attempted")
}
