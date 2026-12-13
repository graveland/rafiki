package tools

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"go.graveland.dev/rafiki/pkg/recall"
	"go.graveland.dev/rafiki/pkg/tasks"

	"github.com/multigres/testkit/assert"
)

func newTaskTools(t *testing.T) (*Registry, context.Context) {
	t.Helper()
	reg := DefaultBlueprint.MaterializeAll(ToolOpts{
		Tasks:   tasks.NewMemoryStore(),
		ChildID: "c_self",
		Cwd:     t.TempDir(),
	})
	ctx := context.WithValue(context.Background(), ConversationIDKey{}, "conv-1")
	return reg, ctx
}

func TestTaskAddReturnsHandles(t *testing.T) {
	c := assert.NewAborting(t)
	reg, ctx := newTaskTools(t)
	outRes, err := reg.Execute(ctx, "task_add", json.RawMessage(
		`{"items":[{"content":"one","active_form":"doing one"},{"content":"two","active_form":"doing two"}]}`))
	out := outRes.Text
	c.NoError(err, "task_add")
	c.False(!strings.Contains(out, "1 ☐ one") || !strings.Contains(out, "2 ☐ two"), "result must echo handles; got:\n%s", out)
}

// A write returns the rows it touched and the ledger's counts, never the
// rest of the ledger: a coordinator's ledger runs to hundreds of rows.
func TestTaskWritesReturnOnlyTouchedRows(t *testing.T) {
	c := assert.NewCollecting(t)
	reg, ctx := newTaskTools(t)
	if _, err := reg.Execute(ctx, "task_add", json.RawMessage(
		`{"items":[{"content":"one"},{"content":"two"},{"content":"three"}]}`)); err != nil {
		t.Fatal(err)
	}

	addRes, err := reg.Execute(ctx, "task_add", json.RawMessage(`{"parent":"2","items":[{"content":"child"}]}`))
	c.Require().NoError(err, "task_add")
	c.StrContains(addRes.Text, "added 1 task(s):\n2.1 ☐ child\n", "added row with its full handle")
	c.NotStrContains(addRes.Text, "one", "untouched rows must not be echoed")
	c.StrContains(addRes.Text, "[ledger: 4 pending,", "ledger counts")

	upRes, err := reg.Execute(ctx, "task_update", json.RawMessage(
		`{"changes":[{"handle":"1","status":"completed"},{"handle":"3","name":"third"}]}`))
	c.Require().NoError(err, "task_update")
	c.StrContains(upRes.Text, "updated 2 task(s):\n1 ☑ one\n3 ☐ three [third]\n", "named rows")
	c.NotStrContains(upRes.Text, "two", "untouched rows must not be echoed")
	c.StrContains(upRes.Text, "[ledger: 3 pending, 0 in_progress, 0 blocked, 1 completed,", "ledger counts")

	// A rename by name is found again under the new name.
	renRes, err := reg.Execute(ctx, "task_update", json.RawMessage(`{"changes":[{"handle":"third","name":"last"}]}`))
	c.Require().NoError(err, "task_update rename")
	c.StrContains(renRes.Text, "updated 1 task(s):\n3 ☐ three [last]\n", "renamed row")

	dropRes, err := reg.Execute(ctx, "task_drop", json.RawMessage(`{"handle":"2","reason":"not needed"}`))
	c.Require().NoError(err, "task_drop")
	c.StrContains(dropRes.Text, "dropped 2 task(s):\n2 – two (dropped: not needed)\n2.1 – child (dropped: not needed)\n", "dropped subtree")
	c.NotStrContains(dropRes.Text, "one", "untouched rows must not be echoed")
	c.StrContains(dropRes.Text, "2 dropped]", "ledger counts include dropped rows")
}

func TestTaskUpdateRejectsBadStatus(t *testing.T) {
	c := assert.NewCollecting(t)
	reg, ctx := newTaskTools(t)
	if _, err := reg.Execute(ctx, "task_add", json.RawMessage(`{"items":[{"content":"one"}]}`)); err != nil {
		t.Fatal(err)
	}
	_, err := reg.Execute(ctx, "task_update", json.RawMessage(
		`{"changes":[{"handle":"1","status":"almost_done"}]}`))
	c.Require().Error(err, "an invalid status must be an error the model can see")
	c.StrContains(err.Error(), "almost_done", "error must name the offending value; got %v", err)
}

func TestTaskDropRequiresReason(t *testing.T) {
	reg, ctx := newTaskTools(t)
	if _, err := reg.Execute(ctx, "task_add", json.RawMessage(`{"items":[{"content":"one"}]}`)); err != nil {
		t.Fatal(err)
	}
	_, err := reg.Execute(ctx, "task_drop", json.RawMessage(`{"handle":"1"}`))
	assert.NewAborting(t).Error(err, "task_drop without a reason must fail")
}

func TestTaskListEmptyIsNotAnError(t *testing.T) {
	c := assert.NewAborting(t)
	reg, ctx := newTaskTools(t)
	outRes, err := reg.Execute(ctx, "task_list", json.RawMessage(`{}`))
	out := outRes.Text
	c.NoError(err, "task_list on an empty ledger must succeed")
	c.StrContains(out, "0 task(s)", "got:\n")
}

// Isolation: two materialized registries must not share state. todo.go's
// comment records that this exact guarantee was once asserted by a test that
// could not fail, because the tool echoed its own input instead of reading
// stored state. Read through the store.
func TestTaskToolsAreIsolatedPerAgent(t *testing.T) {
	c := assert.NewAborting(t)
	regA, ctxA := newTaskTools(t)
	regB, ctxB := newTaskTools(t)
	if _, err := regA.Execute(ctxA, "task_add", json.RawMessage(`{"items":[{"content":"only-A"}]}`)); err != nil {
		t.Fatal(err)
	}
	outRes, err := regB.Execute(ctxB, "task_list", json.RawMessage(`{}`))
	out := outRes.Text
	c.NoError(err)
	c.NotStrContains(out, "only-A", "agent B can see agent A's tasks")
}

func TestTaskToolsRefuseWithoutChildID(t *testing.T) {
	a := assert.NewAborting(t)
	store := tasks.NewMemoryStore()
	reg := DefaultBlueprint.MaterializeAll(ToolOpts{Tasks: store, OwnerUserID: "user", Cwd: t.TempDir()})
	ctx := context.WithValue(t.Context(), ConversationIDKey{}, "not-a-ledger")
	for verb, body := range map[string]string{"task_add": `{"items":[{"content":"no"}]}`, "task_list": `{}`, "task_update": `{"changes":[{"handle":"1","status":"completed"}]}`, "task_drop": `{"handle":"1","reason":"no"}`} {
		_, err := reg.Execute(ctx, verb, json.RawMessage(body))
		a.Error(err)
		a.StrContains(err.Error(), verb+": no default ledger for a caller without a child id; pass ledger")
	}
	rows, err := store.List(ctx, tasks.ListFilter{})
	a.NoError(err)
	a.Len(rows, 0)
}

func TestTaskAddRecordsProvenanceWithoutScopingByIt(t *testing.T) {
	a := assert.NewAborting(t)
	store := tasks.NewMemoryStore()
	reg := DefaultBlueprint.MaterializeAll(ToolOpts{Tasks: store, OwnerUserID: "owner", ChildID: "c_test", Cwd: t.TempDir()})
	for _, id := range []string{"first", "second", ""} {
		ctx := context.WithValue(t.Context(), ConversationIDKey{}, id)
		_, err := reg.Execute(ctx, "task_add", json.RawMessage(`{"items":[{"content":"work"}]}`))
		a.NoError(err)
	}
	l := tasks.ChildLedger("owner", "c_test")
	rows, err := store.List(t.Context(), tasks.ListFilter{Ledger: &l})
	a.NoError(err)
	a.Len(rows, 3)
	a.Eq("first", rows[0].ConversationID)
	a.Eq("second", rows[1].ConversationID)
	a.Eq("", rows[2].ConversationID)
	a.Eq("3", rows[2].Handle)
}

func TestTaskToolsDefaultToChildLedger(t *testing.T) {
	a := assert.NewAborting(t)
	store := tasks.NewMemoryStore()
	reg := DefaultBlueprint.MaterializeAll(ToolOpts{Tasks: store, OwnerUserID: "owner", ChildID: "c_self"})
	_, err := reg.Execute(t.Context(), "task_add", json.RawMessage(`{"items":[{"content":"work","name":"work-item"}]}`))
	a.NoError(err)
	ledger := tasks.ChildLedger("owner", "c_self")
	rows, err := store.List(t.Context(), tasks.ListFilter{Ledger: &ledger})
	a.NoError(err)
	a.Len(rows, 1)
	a.Eq("work-item", rows[0].Name)
}

func TestTaskToolsAcceptLedgerWithoutChildID(t *testing.T) {
	a := assert.NewAborting(t)
	reg := DefaultBlueprint.MaterializeAll(ToolOpts{Tasks: tasks.NewMemoryStore(), OwnerUserID: "owner"})
	for _, call := range []struct{ verb, args, want string }{
		{"task_add", `{"ledger":"projects.demo","items":[{"content":"work"}]}`, "1 ☐ work"},
		{"task_update", `{"ledger":"projects.demo","changes":[{"handle":"1","name":"named"}]}`, "[named]"},
		{"task_list", `{"ledger":"projects.demo"}`, "1 ☐ work [named]"},
		{"task_drop", `{"ledger":"projects.demo","handle":"1","reason":"cancel"}`, "dropped: cancel"},
	} {
		out, err := reg.Execute(t.Context(), call.verb, json.RawMessage(call.args))
		a.NoError(err, call.verb)
		a.StrContains(out.Text, call.want)
	}
}

func TestTaskUpdateResolutionWritesMemory(t *testing.T) {
	a := assert.NewAborting(t)
	store := tasks.NewMemoryStore()
	ledger := tasks.Ledger{OwnerUserID: "owner", Scope: "projects.demo"}
	_, err := store.Add(t.Context(), ledger, "", []tasks.NewTask{{Content: "parent"}})
	a.NoError(err)
	_, err = store.Add(t.Context(), ledger, "1", []tasks.NewTask{{Name: "decision", Content: "child work"}})
	a.NoError(err)
	opts := ToolOpts{Tasks: store, OwnerUserID: ledger.OwnerUserID}
	reg := DefaultBlueprint.MaterializeAll(opts)
	body := json.RawMessage(`{"ledger":"projects.demo","changes":[{"handle":"decision","status":"completed","resolution":"First line\nDetails"}]}`)
	_, err = reg.Execute(t.Context(), "task_update", body)
	a.Error(err)
	a.Eq("task_update: resolution needs the memory store", err.Error())
	binding := &fakeRecallBinding{}
	opts.Recall = binding
	reg = DefaultBlueprint.MaterializeAll(opts)
	out, err := reg.Execute(t.Context(), "task_update", body)
	a.NoError(err)
	a.StrContains(out.Text, "1.1 ☑ child work")
	a.Eq("projects.demo.tasks.1.1.resolution", binding.putPath)
	a.Eq("First line\nDetails", binding.putBody)
	out, err = reg.Execute(t.Context(), "task_update", json.RawMessage(`{"ledger":"projects.demo","changes":[{"handle":"1","resolution":"Parent note"}]}`))
	a.NoError(err)
	a.StrContains(out.Text, "1 ☐ parent")
	a.Eq("projects.demo.tasks.1.resolution", binding.putPath)
	a.Eq("Parent note", binding.putBody)
}

func TestTaskLedgerScopeRefusesAutoLoad(t *testing.T) {
	reg := DefaultBlueprint.MaterializeAll(ToolOpts{Tasks: tasks.NewMemoryStore(), OwnerUserID: "owner"})
	c := assert.NewAborting(t)
	for _, tc := range []struct {
		scope string
		want  error
	}{
		{"projects.x.auto-load", recall.ErrInvalidPath},
		{"shared.x", recall.ErrReservedPath},
	} {
		_, err := reg.Execute(t.Context(), "task_add", json.RawMessage(
			`{"ledger":"`+tc.scope+`","items":[{"content":"new"}]}`))
		c.ErrorIs(err, tc.want, "ledger %q", tc.scope)
	}
}

func TestTaskUpdateRefusesLegacyAutoLoadResolutionBeforeEffects(t *testing.T) {
	c := assert.NewAborting(t)
	store := tasks.NewMemoryStore()
	ledger := tasks.Ledger{OwnerUserID: "owner", Scope: "projects.demo.auto-load.legacy"}
	_, err := store.Add(t.Context(), ledger, "", []tasks.NewTask{{Content: "keep"}, {Content: "decide"}})
	c.NoError(err)
	binding := &fakeRecallBinding{}
	reg := DefaultBlueprint.MaterializeAll(ToolOpts{Tasks: store, OwnerUserID: ledger.OwnerUserID, Recall: binding})
	_, err = reg.Execute(t.Context(), "task_update", json.RawMessage(`{"ledger":"projects.demo.auto-load.legacy","changes":[{"handle":"1","name":"changed"},{"handle":"2","status":"completed","resolution":"decision"}]}`))
	c.ErrorIs(err, recall.ErrInvalidPath)
	c.Eq("", binding.putPath)
	rows, err := store.List(t.Context(), tasks.ListFilter{Ledger: &ledger})
	c.NoError(err)
	c.Eq("", rows[0].Name)
	c.Eq(tasks.StatusPending, rows[1].Status)
	out, err := reg.Execute(t.Context(), "task_list", json.RawMessage(`{"ledger":"projects.demo.auto-load.legacy"}`))
	c.NoError(err)
	c.StrContains(out.Text, "decide")
	_, err = reg.Execute(t.Context(), "task_update", json.RawMessage(`{"ledger":"projects.demo.auto-load.legacy","changes":[{"handle":"1","status":"completed"}]}`))
	c.NoError(err)
}
