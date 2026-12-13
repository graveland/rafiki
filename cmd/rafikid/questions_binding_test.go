// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/fundi/tools"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/questions"

	"github.com/multigres/testkit/assert"
)

// questionToolNames is the six tools the binding materializes.
var questionToolNames = []string{
	"question_create", "question_update", "question_withdraw",
	"question_reply", "question_list", "question_get",
}

// materializedQuestionTools returns the question tool names the blueprint set
// materializes for opts. It is the same MaterializeAll the fundi runtime and the
// MCP face run, so a nil Questions really means "no question tool", not "a tool
// that refuses".
func materializedQuestionTools(opts tools.ToolOpts) []string {
	reg := tools.DefaultBlueprint.MaterializeAll(opts)
	var out []string
	for _, name := range questionToolNames {
		if reg.Retains(name) {
			out = append(out, name)
		}
	}
	return out
}

// TestQuestionBindingPresentOnlyForAskingCapableChildren pins the one-snapshot
// rule on the binding the FUNDI tools use: a top-level owned fundi or claude
// child gets all six tools; a parented, native, script or ownerless child gets
// none. "None" is the point: a child that may not ask is offered no way to ask,
// which is the blueprints' nil-means-decline rule.
func TestQuestionBindingPresentOnlyForAskingCapableChildren(t *testing.T) {
	ck := assert.NewAborting(t)
	c := questionCallerFixture(t)
	c.questionStore = &fakeQuestionStore{}

	for _, child := range []string{"c_fundi", "c_claude"} {
		svc := c.questionServiceForChild(child)
		ck.NotNil(svc, "%s is asking-capable and must get a binding", child)
		ck.EqDeep(questionToolNames, materializedQuestionTools(tools.ToolOpts{Questions: svc}),
			"%s must materialize every question tool", child)
	}

	for _, child := range []string{"c_parented", "c_native", "c_script", "c_ownerless", "c_gone", ""} {
		svc := c.questionServiceForChild(child)
		ck.True(svc == nil, "%q must get no binding at all", child)
		ck.Empty(materializedQuestionTools(tools.ToolOpts{Questions: svc}),
			"%q must materialize no question tool", child)
	}
}

// TestQuestionBindingNeedsAStore: a daemon with no question store (no database)
// offers no question tools, the same nil-means-decline family as the other
// store-backed tools.
func TestQuestionBindingNeedsAStore(t *testing.T) {
	ck := assert.NewAborting(t)
	c := questionCallerFixture(t)
	ck.True(c.questionServiceForChild("c_fundi") == nil, "no store, no question tools")
}

// TestQuestionBindingForSpawnUsesTheRequestNotTheRow pins the spawn path: the
// child's row may not exist yet, so the REQUEST decides, and a spawn with a
// parent never gets the tools even though no row says so. The stored label
// decides on a resume, whose rebuilt request carries no parent.
func TestQuestionBindingForSpawnUsesTheRequestNotTheRow(t *testing.T) {
	ck := assert.NewAborting(t)
	c := questionCallerFixture(t)
	c.questionStore = &fakeQuestionStore{}
	req := protocol.SpawnRequest{Kind: protocol.KindFundi, Name: "fresh"}

	svc := c.questionServiceForSpawn(req, "c_brand_new", "u1")
	ck.NotNil(svc, "a fresh top-level owned spawn is asking-capable")
	ck.EqDeep(questionToolNames, materializedQuestionTools(tools.ToolOpts{Questions: svc}),
		"a fresh spawn must materialize every question tool")

	parented := req
	parented.ParentChildID = "c_root"
	ck.True(c.questionServiceForSpawn(parented, "c_brand_new", "u1") == nil,
		"a spawn with a parent is never asking-capable")

	ck.True(c.questionServiceForSpawn(req, "c_brand_new", "") == nil,
		"an ownerless spawn is never asking-capable")
	ck.True(c.questionServiceForSpawn(protocol.SpawnRequest{Kind: protocol.KindScript}, "c_s", "u1") == nil,
		"a script spawn is never asking-capable")

	// A RESUME: the rebuilt request carries no parent, so the stored row does.
	ck.True(c.questionServiceForSpawn(req, "c_parented", "u1") == nil,
		"a parented child's stored label must refuse it on a resume")
	ck.NotNil(c.questionServiceForSpawn(req, "c_fundi", "u1"),
		"a top-level child's stored row admits it on a resume")
}

// TestQuestionBindingCarriesTheResolvedCaller pins the property that makes the
// tools safe: the caller is fixed at construction, so no tool argument can name
// a different owner or asker. The store is called with the binding's child and
// its stored owner, whatever the input says.
func TestQuestionBindingCarriesTheResolvedCaller(t *testing.T) {
	ck := assert.NewAborting(t)
	c := questionCallerFixture(t)
	store := &fakeQuestionStore{question: questions.Question{ID: "q_1", AskedBy: "c_fundi"}}
	c.questionStore = store
	svc := c.questionServiceForChild("c_fundi")

	if _, err := svc.Create(context.Background(), tools.QuestionCreate{Title: "t", Body: "b"}); err != nil {
		t.Fatalf("Create: %v", err)
	}
	ck.Eq("u1", store.gotOwner, "the owner comes from the child's stored row")
	ck.Eq("c_fundi", store.gotAsker, "the asker is the bound child")

	if _, err := svc.Update(context.Background(), "q_1", 2, tools.QuestionCreate{Title: "t2", Body: "b2"}); err != nil {
		t.Fatalf("Update: %v", err)
	}
	ck.Eq("u1", store.gotOwner, "an update is scoped to the same owner")
	ck.Eq("c_fundi", store.gotAsker, "an update is attributed to the same asker")
}

// TestQuestionBindingListIsTheCallersOwn pins the adapter's half of the tool
// conventions: question_list sends State="" for state=all, empty Turn, Ledger,
// GroupID and Since are unfiltered, and AskedBy is the BINDING's child. Design
// §4 makes question_list "the caller's open questions", so an agent never reads
// another top-level agent's questions (or its answers) of the same owner.
func TestQuestionBindingListIsTheCallersOwn(t *testing.T) {
	ck := assert.NewAborting(t)
	c := questionCallerFixture(t)
	store := &fakeQuestionStore{}
	c.questionStore = store
	svc := c.questionServiceForChild("c_fundi")

	if _, err := svc.List(context.Background(), tools.QuestionFilter{}); err != nil {
		t.Fatalf("List: %v", err)
	}
	ck.EqDeep(questions.ListFilter{AskedBy: "c_fundi"}, store.gotFilter,
		"empty tool fields reach the store as no filter except the caller's own asker")
	ck.Eq("u1", store.gotOwner, "a list is scoped to the child's owner")

	// A named filter survives the conversion, Since included, and the asker
	// stays the caller's.
	if _, err := svc.List(context.Background(), tools.QuestionFilter{
		State: "answered", Turn: "operator", Ledger: "proj", GroupID: "g_1",
		Since: "2026-12-12T00:00:00Z", Limit: 7,
	}); err != nil {
		t.Fatalf("List with filters: %v", err)
	}
	f := store.gotFilter
	ck.Eq(questions.StateAnswered, f.State)
	ck.Eq(questions.TurnOperator, f.Turn)
	ck.Eq("proj", f.Ledger)
	ck.Eq("g_1", f.GroupID)
	ck.Eq("c_fundi", f.AskedBy, "question_list is the caller's own questions")
	ck.Eq(7, f.Limit)
	ck.False(f.Since.IsZero(), "Since must be parsed from the tool's RFC3339 string")

	if _, err := svc.List(context.Background(), tools.QuestionFilter{Since: "yesterday"}); err == nil {
		t.Fatal("an unparseable Since must be refused, not silently unfiltered")
	}
}

// TestQuestionBindingUpdateIgnoresTheCreateOnlyFields pins the other half:
// question_update carries only Title/Body/Options/Recommended/Reason, so an
// empty Ledger, GroupID or NewGroup is the ABSENCE of a field rather than a
// request to clear it, and an update cannot move a question between ledgers or
// groups.
func TestQuestionBindingUpdateIgnoresTheCreateOnlyFields(t *testing.T) {
	ck := assert.NewAborting(t)
	c := questionCallerFixture(t)
	store := &fakeQuestionStore{question: questions.Question{ID: "q_1", AskedBy: "c_fundi"}}
	c.questionStore = store
	svc := c.questionServiceForChild("c_fundi")

	if _, err := svc.Update(context.Background(), "q_1", 1, tools.QuestionCreate{
		Title: "t", Body: "b", Options: []tools.QuestionOption{{Key: "yes", Label: "ok"}},
		Recommended: "yes", Reason: "why",
	}); err != nil {
		t.Fatalf("Update: %v", err)
	}
	ck.EqDeep(questions.UpdateInput{
		Title: "t", Body: "b",
		Options:     []questions.Option{{Key: "yes", Label: "ok"}},
		Recommended: "yes", Reason: "why",
	}, store.gotUpdate, "an update carries only the content fields")
}

// TestQuestionBindingErrorsArePlainSentences: a store refusal reaches the model
// as the sentence the Connect face uses, with no code prefix. The code is the
// Connect face's business; the tool's reader is the model.
func TestQuestionBindingErrorsArePlainSentences(t *testing.T) {
	ck := assert.NewAborting(t)
	c := questionCallerFixture(t)
	c.questionStore = &fakeQuestionStore{err: questions.ErrStale}
	svc := c.questionServiceForChild("c_fundi")

	_, err := svc.Update(context.Background(), "q_1", 1, tools.QuestionCreate{Title: "t", Body: "b"})
	ck.Require().Error(err, "a stale revision must be refused")
	ck.Eq("question changed; reload it", err.Error(), "the model reads the sentence, not a Connect code")
	ck.False(strings.Contains(err.Error(), "failed_precondition"), "no code prefix on a tool error")
}

// TestQuestionBindingRefusesASecretBeforeTheStore pins that the secret rule
// holds on the tool face too: the binding calls the same service, so a value in
// the body is refused before any row is written.
func TestQuestionBindingRefusesASecretBeforeTheStore(t *testing.T) {
	ck := assert.NewAborting(t)
	ctrl := scrubOwnerController(t)
	ctrl.questionWatch = newQuestionHub()
	insertQuestionChild(ctrl, "c_fundi", protocol.KindFundi, "u1", "", false)
	store := &fakeQuestionStore{}
	ctrl.questionStore = store
	svc := ctrl.questionServiceForChild("c_fundi")

	_, err := svc.Create(context.Background(), tools.QuestionCreate{
		Title: "t", Body: "the token is " + scrubSecret,
	})
	ck.Require().Error(err, "a secret in the body must be refused")
	ck.Empty(store.called(), "a refused input reaches no store, got %v", store.called())
	ck.False(strings.Contains(err.Error(), scrubSecret), "the refusal must not echo the value")
}

// TestChildQuestionBindingSatisfiesTheToolsInterface keeps the adapter's
// contract checked at compile time in a test file too, so a future change to
// tools.QuestionService fails here rather than at the wiring.
func TestChildQuestionBindingSatisfiesTheToolsInterface(t *testing.T) {
	ck := assert.NewAborting(t)
	c := questionCallerFixture(t)
	c.questionStore = &fakeQuestionStore{}
	svc := c.questionServiceForChild("c_fundi")
	ck.NotNil(svc)
}

// TestQuestionBindingAskerClosedComesFromTheDurableRow pins the one field the
// record does not carry: whether the asker is DURABLY closed. Local presence is
// not closure, so a child spawned later by another daemon (absent from this
// daemon's store, its row open) stays reply-capable, and a closed row reads
// closed even while this daemon still holds it.
func TestQuestionBindingAskerClosedComesFromTheDurableRow(t *testing.T) {
	ck := assert.NewAborting(t)
	c := questionCallerFixture(t)
	store := &fakeQuestionStore{question: questions.Question{ID: "q_1", AskedBy: "c_elsewhere"}}
	c.questionStore = store
	svc := c.questionServiceForChild("c_fundi")

	view, err := svc.Get(context.Background(), "q_1")
	ck.Require().NoError(err, "Get")
	ck.False(view.AskerClosed,
		"an asker absent from this daemon's store but open in the database is reachable")

	// The same question whose asker row is durably closed, even though this
	// daemon still holds a live snapshot for it.
	store.question.AskedBy = "c_fundi"
	store.closedAskers = map[string]bool{"c_fundi": true}
	view, err = svc.Get(context.Background(), "q_1")
	ck.Require().NoError(err, "Get")
	ck.True(view.AskerClosed, "a durably closed asker reads closed")
}

// TestCommittedQuestionMarksTheAskerForWake pins the other end of the notify
// policy: a committed create or update by the child marks it as having asked
// since its last settle, which is what notifyTurnEnd consumes. An update by a
// child is a new revision of an existing question, so it marks too.
func TestCommittedQuestionMarksTheAskerForWake(t *testing.T) {
	ck := assert.NewAborting(t)
	c := questionCallerFixture(t)
	store := &fakeQuestionStore{question: questions.Question{ID: "q_1", AskedBy: "c_fundi"}}
	c.questionStore = store
	svc := c.questionServiceForChild("c_fundi")

	if _, err := svc.Create(context.Background(), tools.QuestionCreate{Title: "t", Body: "b"}); err != nil {
		t.Fatalf("Create: %v", err)
	}
	ck.True(c.takeQuestionAsked("c_fundi"), "a committed create marks the asker")

	if _, err := svc.Update(context.Background(), "q_1", 2, tools.QuestionCreate{Title: "t2", Body: "b2"}); err != nil {
		t.Fatalf("Update: %v", err)
	}
	ck.True(c.takeQuestionAsked("c_fundi"), "a committed update marks the asker")
	ck.False(c.takeQuestionAsked("c_fundi"), "taking the mark clears it")
}

// TestMCPFaceQuestionToolsMatchTheConnectRule pins the MCP face's half of "a
// child credential on Connect gets exactly what the MCP face gives it": the
// tools a child caller is offered come from the SAME one-snapshot check the
// Connect verbs run (questionServiceForChild), so the shapes that cannot ask
// are offered no tool at all. The user credential is checked too, since a user may
// answer questions, never ask one.
func TestMCPFaceQuestionToolsMatchTheConnectRule(t *testing.T) {
	ck := assert.NewAborting(t)
	face, _ := mcpFaceFixture(t)
	ctrl := face.controller()
	ctrl.questionStore = &fakeQuestionStore{}
	insertQuestionChild(ctrl, "c_fundi", protocol.KindFundi, "u1", "", false)
	insertQuestionChild(ctrl, "c_parented", protocol.KindFundi, "u1", "c_fundi", false)
	insertQuestionChild(ctrl, "c_native", protocol.KindClaude, "u1", "", true)
	insertQuestionChild(ctrl, "c_script", protocol.KindScript, "u1", "", false)
	insertQuestionChild(ctrl, "c_ownerless", protocol.KindFundi, "", "", false)

	offered := func(req *http.Request) []string {
		sess := mcpConnect(t, face.getServer(req))
		return materializedQuestionToolsFromSession(t, sess)
	}

	ck.EqDeep(questionToolNames, offered(mcpChildRequestFor("u1", "c_fundi")),
		"a top-level owned child must be offered every question tool")
	for _, child := range []string{"c_parented", "c_native", "c_script", "c_ownerless"} {
		ck.Empty(offered(mcpChildRequestFor("u1", child)),
			"%s must be offered no question tool on the MCP face", child)
	}
	ck.Empty(offered(mcpRequestFor("u1")), "a user credential asks no questions")
}

// materializedQuestionToolsFromSession lists the question tools an MCP session
// actually serves.
func materializedQuestionToolsFromSession(t *testing.T, sess *mcp.ClientSession) []string {
	t.Helper()
	res, err := sess.ListTools(context.Background(), nil)
	if err != nil {
		t.Fatalf("tools/list: %v", err)
	}
	present := make(map[string]bool, len(res.Tools))
	for _, tool := range res.Tools {
		present[tool.Name] = true
	}
	var out []string
	for _, name := range questionToolNames {
		if present[name] {
			out = append(out, name)
		}
	}
	return out
}

// TestQuestionBindingReChecksEligibilityOnEveryCall pins design §4's per-call
// rule on the tool face: asking-capable is evaluated from ONE CURRENT snapshot
// of the child row on EVERY call, so a child that stops being eligible after its
// binding was built is refused at the next call, not left holding a capability
// it was granted at spawn. A fundi runtime can outlive a lot; this is what keeps
// the rule from freezing at spawn time.
//
// Every one of the six methods is driven against every ineligibility shape: the
// guard lives in caller(), which each method calls, so a method that resolved a
// caller once (or skipped the call) would keep working here while the other five
// refused, and that is exactly what this test exists to catch.
func TestQuestionBindingReChecksEligibilityOnEveryCall(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(*childstore.Session)
	}{
		{"gains a parent label", func(s *childstore.Session) {
			s.Labels = map[string]string{childstore.LabelParent: "c_root"}
		}},
		{"changes kind", func(s *childstore.Session) { s.Kind = protocol.KindScript }},
		{"loses its owner", func(s *childstore.Session) { s.OwnerUserID = "" }},
		{"is tombstoned as native", func(s *childstore.Session) { s.Native = true }},
	}
	// One call per binding method, so the loop below covers the whole surface.
	calls := []struct {
		name string
		call func(tools.QuestionService) error
	}{
		{"Create", func(svc tools.QuestionService) error {
			_, err := svc.Create(context.Background(), tools.QuestionCreate{Title: "t", Body: "b"})
			return err
		}},
		{"Update", func(svc tools.QuestionService) error {
			_, err := svc.Update(context.Background(), "q_1", 2, tools.QuestionCreate{Title: "t", Body: "b"})
			return err
		}},
		{"Withdraw", func(svc tools.QuestionService) error {
			_, err := svc.Withdraw(context.Background(), "q_1", 2)
			return err
		}},
		{"Reply", func(svc tools.QuestionService) error {
			_, err := svc.Reply(context.Background(), "q_1", 2, "one more detail")
			return err
		}},
		{"List", func(svc tools.QuestionService) error {
			_, err := svc.List(context.Background(), tools.QuestionFilter{})
			return err
		}},
		{"Get", func(svc tools.QuestionService) error {
			_, err := svc.Get(context.Background(), "q_1")
			return err
		}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for _, call := range calls {
				t.Run(call.name, func(t *testing.T) {
					ck := assert.NewAborting(t)
					c := questionCallerFixture(t)
					store := &fakeQuestionStore{question: questions.Question{ID: "q_1", AskedBy: "c_fundi"}}
					c.questionStore = store
					// The binding is built while the child IS asking-capable.
					svc := c.questionServiceForChild("c_fundi")
					ck.NotNil(svc, "the fixture child is asking-capable at binding time")
					ck.Require().NoError(call.call(svc), "%s before the change", call.name)

					reached := len(store.called())
					ck.Require().NoError(c.st.Update("c_fundi", tc.mutate), "mutate the row")

					err := call.call(svc)
					ck.Require().Error(err, "%s must be refused once the child stopped being asking-capable", call.name)
					ck.Eq("questions are for top-level agents with an owner", err.Error())
					ck.Eq(reached, len(store.called()), "a refused %s reaches no store, got %v", call.name, store.called())
				})
			}
		})
	}
}
