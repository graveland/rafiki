package tools

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	"go.graveland.dev/rafiki/pkg/protocol"

	"github.com/multigres/testkit/assert"
)

// fakeSpawner is an in-memory AgentSpawner. It records calls so a test can
// assert on what the daemon adapter would have been asked to do, and it
// enforces nothing — every authority rule lives on the daemon side and is
// tested there (cmd/rafikid/agent_spawner_test.go), not here.
type fakeSpawner struct {
	children []AgentInfo
	models   []ModelInfo
	view     string

	spawned   []SpawnSpec
	sent      []SendSpec
	killed    []string
	nextID    string
	budgetSet []struct {
		ChildID string
		Change  protocol.BudgetChange
	}
	spawnErr     error
	sendErr      error
	sendResult   SendResult
	killErr      error
	setBudgetErr error
	routed       []struct {
		ChildID string
		Spec    string
	}
	setRoutingErr error
	// routingResult is what SetRouting reports as the canonical spec; empty
	// means "echo the delta back", which is what a real spawner does when the
	// delta simply replaces an unset spec.
	routingResult string
	viewErr       error
	listErr       error
	// listOpts is every ListOpts that reached List, in call order, so a test
	// can pin which scope the TOOL resolved (the fake never widens it itself).
	listOpts []ListOpts
	// viewSpecs is every ViewSpec that reached View, in call order. A refused
	// argument combination must leave this empty: Validate runs in the tool,
	// before any spawner sees the spec.
	viewSpecs []ViewSpec
}

func (f *fakeSpawner) List(_ context.Context, opts ListOpts) ([]AgentInfo, error) {
	f.listOpts = append(f.listOpts, opts)
	return f.children, f.listErr
}

func (f *fakeSpawner) Models(context.Context, ModelQuery) ([]ModelInfo, error) {
	return f.models, nil
}

func (f *fakeSpawner) Spawn(_ context.Context, spec SpawnSpec) (AgentInfo, error) {
	if f.spawnErr != nil {
		return AgentInfo{}, f.spawnErr
	}
	f.spawned = append(f.spawned, spec)
	id := f.nextID
	if id == "" {
		id = "c_fake"
	}
	info := AgentInfo{ChildID: id, Name: spec.Name, Model: spec.Model, Status: "idle", Cwd: spec.Cwd, Kind: spec.Kind}
	f.children = append(f.children, info)
	return info, nil
}

func (f *fakeSpawner) View(_ context.Context, spec ViewSpec) (string, error) {
	f.viewSpecs = append(f.viewSpecs, spec)
	if f.viewErr != nil {
		return "", f.viewErr
	}
	return f.view, nil
}

func (f *fakeSpawner) Send(_ context.Context, spec SendSpec) (SendResult, error) {
	if f.sendErr != nil {
		return SendResult{}, f.sendErr
	}
	f.sent = append(f.sent, spec)
	return f.sendResult, nil
}

func (f *fakeSpawner) Kill(_ context.Context, childID string) error {
	if f.killErr != nil {
		return f.killErr
	}
	f.killed = append(f.killed, childID)
	return nil
}

func (f *fakeSpawner) SetBudget(_ context.Context, childID string, change protocol.BudgetChange) error {
	if f.setBudgetErr != nil {
		return f.setBudgetErr
	}
	f.budgetSet = append(f.budgetSet, struct {
		ChildID string
		Change  protocol.BudgetChange
	}{childID, change})
	return nil
}

func (f *fakeSpawner) SetRouting(_ context.Context, childID, spec string) (string, error) {
	if f.setRoutingErr != nil {
		return "", f.setRoutingErr
	}
	f.routed = append(f.routed, struct {
		ChildID string
		Spec    string
	}{childID, spec})
	if f.routingResult != "" {
		return f.routingResult, nil
	}
	return spec, nil
}

func newAgentTools(t *testing.T, sp AgentSpawner) (*Registry, context.Context) {
	t.Helper()
	reg := DefaultBlueprint.MaterializeAll(ToolOpts{
		Cwd:     t.TempDir(),
		Agents:  sp,
		ChildID: "c_self",
	})
	ctx := context.WithValue(context.Background(), ConversationIDKey{}, "conv-1")
	return reg, ctx
}

// A nil spawner must remove all the agent tools, not register ones that can
// only answer "not configured". Same rule SkillBlueprint follows for zero skills.
func TestAgentToolsDeclineWithoutSpawner(t *testing.T) {
	reg := DefaultBlueprint.MaterializeAll(ToolOpts{Cwd: t.TempDir()})
	for _, name := range []string{
		"agent_spawn", "agent_list", "agent_view", "agent_send", "agent_kill", "agent_models", "agent_set_budget", "agent_route",
	} {
		if _, err := reg.Execute(context.Background(), name, json.RawMessage(`{}`)); err == nil {
			t.Errorf("%s must not be registered without a spawner", name)
		} else if !strings.Contains(err.Error(), "unknown tool") {
			t.Errorf("%s: want unknown tool, got %v", name, err)
		}
	}
}

func TestAgentListRendersDescendants(t *testing.T) {
	c := assert.NewCollecting(t)
	sp := &fakeSpawner{children: []AgentInfo{
		{ChildID: "c_a", Name: "reviewer", Model: "anthropic/claude-opus-4", Status: "idle", Cwd: "/w", Depth: 1},
		{ChildID: "c_b", Name: "impl", Model: "anthropic/claude-sonnet-4", Status: "streaming", Cwd: "/w", Depth: 1},
	}}
	reg, ctx := newAgentTools(t, sp)
	outRes, err := reg.Execute(ctx, "agent_list", json.RawMessage(`{}`))
	out := outRes.Text
	c.Require().NoError(err, "agent_list")
	for _, want := range []string{"c_a", "reviewer", "idle", "c_b", "impl", "streaming"} {
		c.StrContains(out, want, "agent_list output missing")
	}
}

func TestAgentListEmptyIsNotAnError(t *testing.T) {
	c := assert.NewAborting(t)
	reg, ctx := newAgentTools(t, &fakeSpawner{})
	outRes, err := reg.Execute(ctx, "agent_list", json.RawMessage(`{}`))
	out := outRes.Text
	c.NoError(err, "an empty subtree must not be an error")
	c.StrContains(out, "0 agent(s)", "got:\n")
}

func TestAgentListSurfacesStoreErrors(t *testing.T) {
	reg, ctx := newAgentTools(t, &fakeSpawner{listErr: errors.New("boom")})
	_, err := reg.Execute(ctx, "agent_list", json.RawMessage(`{}`))
	assert.NewAborting(t).Error(err, "a spawner error must reach the model, not be swallowed")
}

// listBoolPtr marks a row's InSubtree in a fixture. Nil (unset) and a
// pointer-to-false mean different things to RenderAgents, so a fixture cannot
// get away with a bare bool.
func listBoolPtr(v bool) *bool { return &v }

// lineOf returns the one rendered line containing needle, so an assertion can
// be about THAT row rather than the whole list.
func lineOf(t *testing.T, out, needle string) string {
	t.Helper()
	for _, line := range strings.Split(out, "\n") {
		if strings.Contains(line, needle) {
			return line
		}
	}
	t.Fatalf("no rendered line contains %q; got:\n%s", needle, out)
	return ""
}

// agentListRows builds n rows with distinct ids, for the page-cap tests.
func agentListRows(n int) []AgentInfo {
	rows := make([]AgentInfo, 0, n)
	for i := 0; i < n; i++ {
		rows = append(rows, AgentInfo{ChildID: fmt.Sprintf("c_%02d", i), Status: "idle"})
	}
	return rows
}

// A bare call is the SUBTREE scope: the empty string resolves to the narrow
// default at the tool, so the spawner never sees an unset scope, and nothing is
// marked read-only because a subtree list has nothing outside the subtree.
func TestAgentListDefaultIsSubtree(t *testing.T) {
	c := assert.NewCollecting(t)
	sp := &fakeSpawner{children: []AgentInfo{{ChildID: "c_a", Name: "worker", Status: "idle"}}}
	reg, ctx := newAgentTools(t, sp)
	outRes, err := reg.Execute(ctx, "agent_list", json.RawMessage(`{}`))
	c.Require().NoError(err, "agent_list")
	c.Require().Len(sp.listOpts, 1, "want 1 List call, got %d", len(sp.listOpts))
	c.Eq(ListScopeSubtree, sp.listOpts[0].Scope, "a bare call must resolve to the subtree scope, got")
	c.NotStrContains(outRes.Text, "read-only", "a subtree list marks nothing read-only; got:\n%s", outRes.Text)

	// The explicit spelling is the same request, and must not be mistaken for
	// an unknown value.
	_, err = reg.Execute(ctx, "agent_list", json.RawMessage(`{"scope":"subtree"}`))
	c.Require().NoError(err, `agent_list scope="subtree"`)
	c.Eq(ListScopeSubtree, sp.listOpts[1].Scope, `scope="subtree" must resolve to the subtree scope, got`)
}

// An owner-scope list renders the rows in the order the spawner gave them —
// subtree first, the owner's other agents after — and marks exactly the rows
// outside the caller's subtree read-only.
func TestAgentListOwnerScopeMarksReadOnlyAndOrdersSubtreeFirst(t *testing.T) {
	c := assert.NewCollecting(t)
	sp := &fakeSpawner{children: []AgentInfo{
		{ChildID: "c_worker", Name: "worker", Status: "idle", Depth: 1, InSubtree: listBoolPtr(true)},
		{ChildID: "c_peer", Name: "peer", Status: "idle", InSubtree: listBoolPtr(false)},
	}}
	reg, ctx := newAgentTools(t, sp)
	outRes, err := reg.Execute(ctx, "agent_list", json.RawMessage(`{"scope":"owner"}`))
	c.Require().NoError(err, "agent_list scope=owner")
	c.Require().Len(sp.listOpts, 1, "want 1 List call, got %d", len(sp.listOpts))
	c.Eq(ListScopeOwner, sp.listOpts[0].Scope, `scope="owner" must reach the spawner, got`)

	out := outRes.Text
	workerAt := strings.Index(out, "c_worker")
	peerAt := strings.Index(out, "c_peer")
	c.Require().True(workerAt >= 0 && peerAt >= 0, "both rows must render; got:\n%s", out)
	c.True(workerAt < peerAt, "the subtree row must render before the owner's others; got:\n%s", out)
	c.Eq(1, strings.Count(out, "read-only"), "exactly the out-of-subtree row is marked; got:\n%s", out)
	c.NotStrContains(lineOf(t, out, "c_worker"), "read-only", "the caller's own subtree row must not be marked; got")
	c.StrContains(lineOf(t, out, "c_peer"), "read-only", "the owner's other agent must be marked read-only; got")
}

// An unrecognised scope is refused at the tool, naming both values, and never
// reaches the spawner: silently treating it as the default would widen or
// narrow a caller's view without telling it.
func TestAgentListInvalidScopeIsRefused(t *testing.T) {
	c := assert.NewCollecting(t)
	sp := &fakeSpawner{}
	reg, ctx := newAgentTools(t, sp)
	_, err := reg.Execute(ctx, "agent_list", json.RawMessage(`{"scope":"everything"}`))
	c.Require().Error(err, "an unknown scope must be refused")
	c.StrContains(err.Error(), `scope must be "subtree" or "owner"`, "the refusal must name both values; got %v", err)
	c.Len(sp.listOpts, 0, "a refused scope must not reach the spawner; got %d call(s)", len(sp.listOpts))
}

// The status filter is an exact match on the row's status, applied before the
// page cap so the header counts what survived it.
func TestAgentListStatusFilter(t *testing.T) {
	c := assert.NewCollecting(t)
	sp := &fakeSpawner{children: []AgentInfo{
		{ChildID: "c_idle", Status: "idle"},
		{ChildID: "c_busy", Status: "streaming"},
		{ChildID: "c_busy2", Status: "streaming"},
	}}
	reg, ctx := newAgentTools(t, sp)
	outRes, err := reg.Execute(ctx, "agent_list", json.RawMessage(`{"status":"streaming"}`))
	c.Require().NoError(err, "agent_list status filter")
	out := outRes.Text
	c.NotStrContains(out, "c_idle", "a filtered-out agent must not render; got:\n%s", out)
	c.StrContains(out, "c_busy", "a matching agent must render; got:\n%s", out)
	c.StrContains(out, "c_busy2", "a matching agent must render; got:\n%s", out)
	c.Eq("2 agent(s)", strings.SplitN(out, "\n", 2)[0], "the header counts the filtered rows, got")
}

// The default hides exited agents and counts them, before the page cap, so a
// coordinator's live workers are never pushed off the page by finished ones;
// status=exited and status=all bring them back.
func TestAgentListHidesExitedByDefault(t *testing.T) {
	c := assert.NewCollecting(t)
	rows := []AgentInfo{{ChildID: "c_live", Status: "idle"}}
	for i := range 60 {
		rows = append(rows, AgentInfo{ChildID: fmt.Sprintf("c_dead%d", i), Status: "exited"})
	}
	rows = append(rows, AgentInfo{ChildID: "c_busy", Status: "streaming"})
	reg, ctx := newAgentTools(t, &fakeSpawner{children: rows})

	out, err := reg.Execute(ctx, "agent_list", json.RawMessage(`{}`))
	c.Require().NoError(err, "agent_list")
	c.Eq("2 agent(s)", strings.SplitN(out.Text, "\n", 2)[0], "default header counts live agents, got")
	c.StrContains(out.Text, "c_live")
	c.StrContains(out.Text, "c_busy")
	c.NotStrContains(out.Text, "c_dead", "exited agents must not render by default")
	c.StrContains(out.Text, "(60 exited agent(s) hidden; status=exited lists them)")

	out, err = reg.Execute(ctx, "agent_list", json.RawMessage(`{"status":"exited"}`))
	c.Require().NoError(err, "agent_list exited")
	c.Eq("50 of 60 agent(s)", strings.SplitN(out.Text, "\n", 2)[0], "status=exited lists exited agents, got")
	c.NotStrContains(out.Text, "c_live")
	c.NotStrContains(out.Text, "hidden;", "an explicit filter hides nothing silently")

	out, err = reg.Execute(ctx, "agent_list", json.RawMessage(`{"status":"all"}`))
	c.Require().NoError(err, "agent_list all")
	c.Eq("50 of 62 agent(s)", strings.SplitN(out.Text, "\n", 2)[0], "status=all keeps every agent, got")
	c.StrContains(out.Text, "c_live")
}

// A page past the cap says how many rows it hid, exactly, and heads itself
// with the page and the total: a model must never mistake a truncated list for
// the whole set.
func TestAgentListCapTrailerCountsHiddenRows(t *testing.T) {
	c := assert.NewCollecting(t)
	reg, ctx := newAgentTools(t, &fakeSpawner{children: agentListRows(51)})
	outRes, err := reg.Execute(ctx, "agent_list", json.RawMessage(`{}`))
	c.Require().NoError(err, "agent_list")
	out := outRes.Text
	c.Eq("50 of 51 agent(s)", strings.SplitN(out, "\n", 2)[0], "the truncated header names the page and the total, got")
	c.StrContains(out, "... 1 more agents not shown; narrow with status=<state>", "the trailer must count the hidden rows exactly; got:\n%s", out)
	c.NotStrContains(out, "c_50", "the row past the cap must not render; got:\n%s", out)
	c.Eq(50, strings.Count(out, "c_"), "exactly the capped rows render; got:\n%s", out)
}

// At exactly the cap nothing is hidden, so there is no trailer and the header
// stays the plain count.
func TestAgentListNoTrailerAtExactlyTheCap(t *testing.T) {
	c := assert.NewCollecting(t)
	reg, ctx := newAgentTools(t, &fakeSpawner{children: agentListRows(50)})
	outRes, err := reg.Execute(ctx, "agent_list", json.RawMessage(`{}`))
	c.Require().NoError(err, "agent_list")
	out := outRes.Text
	c.Eq("50 agent(s)", strings.SplitN(out, "\n", 2)[0], "an untruncated page keeps the plain header, got")
	c.NotStrContains(out, "more agents not shown", "nothing is hidden at the cap, so there is no trailer; got:\n%s", out)
}

// The read-only marker exists for exactly one value: a pointer to false. Nil
// means "this caller has no position in the tree", which is what every other
// RenderAgents caller passes, so it must render nothing extra.
func TestRenderAgentsReadOnlyMarkerOnlyWhenInSubtreeIsFalse(t *testing.T) {
	c := assert.NewCollecting(t)
	out := RenderAgents([]AgentInfo{
		{ChildID: "c_nil", Status: "idle"},
		{ChildID: "c_mine", Status: "idle", InSubtree: listBoolPtr(true)},
		{ChildID: "c_peer", Status: "idle", InSubtree: listBoolPtr(false)},
	})
	c.NotStrContains(lineOf(t, out, "c_nil"), "read-only", "an unset InSubtree must not mark the row; got")
	c.NotStrContains(lineOf(t, out, "c_mine"), "read-only", "a row inside the subtree must not be marked; got")
	c.StrContains(lineOf(t, out, "c_peer"), "read-only", "a row outside the subtree must be marked; got")

	// The spawn and pymodule_start results render one row with InSubtree unset.
	c.NotStrContains(RenderAgents([]AgentInfo{{ChildID: "c_spawned", Status: "idle"}}), "read-only",
		"a spawn result must render exactly as before")
}

// TestAgentModelsRendersCatalog: a NARROWED call renders rows. A bare call
// deliberately does not -- it answers with a summary, because the live catalog
// is several hundred models and dumping it fills the agent's context. See
// TestNoArgsReturnsASummaryNotAList.
func TestAgentModelsRendersCatalog(t *testing.T) {
	c := assert.NewAborting(t)
	sp := &fakeSpawner{models: []ModelInfo{
		{ID: "anthropic/claude-opus-4", Provider: "anthropic"},
		{ID: "openai/gpt-5", Provider: "openai"},
	}}
	reg, ctx := newAgentTools(t, sp)
	outRes, err := reg.Execute(ctx, "agent_models", json.RawMessage(`{"limit":10}`))
	out := outRes.Text
	c.NoError(err, "agent_models")
	c.False(!strings.Contains(out, "anthropic/claude-opus-4") || !strings.Contains(out, "openai/gpt-5"), "got:\n%s", out)
}

func TestAgentSpawnPassesSpecThrough(t *testing.T) {
	c := assert.NewAborting(t)
	sp := &fakeSpawner{nextID: "c_worker"}
	reg, ctx := newAgentTools(t, sp)
	outRes, err := reg.Execute(ctx, "agent_spawn", json.RawMessage(
		`{"name":"impl","model":"anthropic/claude-sonnet-4","prompt":"do the thing","cwd":"/w","task":"2.1"}`))
	out := outRes.Text
	c.NoError(err, "agent_spawn")
	c.Len(sp.spawned, 1, "want 1 spawn, got %d", len(sp.spawned))
	got := sp.spawned[0]
	c.False(got.Name != "impl" || got.Model != "anthropic/claude-sonnet-4" ||
		got.Prompt != "do the thing" || got.Cwd != "/w" || got.Task != "2.1", "spec not passed through: %+v", got)
	c.StrContains(out, "c_worker", "result must return the handle; got:\n")
}

// The tool must not accept a parent: a coordinator that can name its own
// parent can spawn into a sibling's subtree. The schema has no such property,
// and an unknown JSON key must not smuggle one in.
func TestAgentSpawnIgnoresForgedParent(t *testing.T) {
	c := assert.NewAborting(t)
	sp := &fakeSpawner{}
	reg, ctx := newAgentTools(t, sp)
	_, err := reg.Execute(ctx, "agent_spawn", json.RawMessage(
		`{"prompt":"x","parent":"c_stranger","parentChildId":"c_stranger"}`))
	c.NoError(err)
	// SpawnSpec has no parent field at all, so this is a compile-time
	// guarantee reinforced by an observable one: nothing the tool produces
	// can name a parent.
	c.Len(sp.spawned, 1, "want 1 spawn, got %d", len(sp.spawned))
}

func TestAgentSpawnRequiresPrompt(t *testing.T) {
	reg, ctx := newAgentTools(t, &fakeSpawner{})
	_, err := reg.Execute(ctx, "agent_spawn", json.RawMessage(`{"name":"x"}`))
	assert.NewAborting(t).Error(err, "a spawn with nothing to do must be refused")
}

func TestAgentSpawnSurfacesRefusal(t *testing.T) {
	sp := &fakeSpawner{spawnErr: errors.New("depth limit: absolute depth 3 exceeds RAFIKI_MAX_DEPTH")}
	reg, ctx := newAgentTools(t, sp)
	_, err := reg.Execute(ctx, "agent_spawn", json.RawMessage(`{"prompt":"x"}`))
	assert.NewAborting(t).False(err == nil || !strings.Contains(err.Error(), "depth limit"), "a controller refusal must reach the model verbatim; got %v", err)
}

func TestAgentViewReturnsTranscript(t *testing.T) {
	c := assert.NewAborting(t)
	sp := &fakeSpawner{view: "user: do the thing\nassistant: done\n"}
	reg, ctx := newAgentTools(t, sp)
	outRes, err := reg.Execute(ctx, "agent_view", json.RawMessage(`{"agent":"c_a"}`))
	out := outRes.Text
	c.NoError(err, "agent_view")
	c.StrContains(out, "do the thing", "got:\n")
}

// Conflicting paging arguments are refused rather than resolved by
// precedence, and refused BEFORE the spawner is reached: a spec the view
// cannot honour is the caller's mistake, not something to guess at. The
// viewSpecs assertion is the one that dies if Validate ever moves behind View.
func TestAgentViewRejectsConflictingArguments(t *testing.T) {
	c := assert.NewCollecting(t)
	sp := &fakeSpawner{}
	reg, ctx := newAgentTools(t, sp)
	for _, tc := range []struct {
		name string
		args string
		want string
	}{
		{"before+after", `{"agent":"c_a","before":"m:9.0","after":"m:3.0"}`, "cannot be combined"},
		{"before+find", `{"agent":"c_a","before":"m:9.0","find":"x"}`, "cannot be combined"},
		{"before+entry", `{"agent":"c_a","before":"m:9.0","entry":"m:3.1"}`, "cannot be combined"},
		{"after+entry", `{"agent":"c_a","after":"m:3.0","entry":"m:3.1"}`, "cannot be combined"},
		{"entry+find", `{"agent":"c_a","entry":"m:3.1","find":"x"}`, "cannot be combined"},
		{"entry+limit", `{"agent":"c_a","entry":"m:3.1","limit":5}`, "does not apply"},
	} {
		_, err := reg.Execute(ctx, "agent_view", json.RawMessage(tc.args))
		c.Error(err, "%s: conflicting arguments must be refused", tc.name)
		if err != nil {
			c.StrContains(err.Error(), tc.want, "%s: refusal does not say why; got", tc.name)
		}
		c.Eq(0, len(sp.viewSpecs), "%s: the refusal must happen before the spawner sees the spec", tc.name)
	}
}

// find with after is the one combination that means something: it continues a
// search from a hit the last call printed.
func TestAgentViewAcceptsFindWithAfter(t *testing.T) {
	c := assert.NewAborting(t)
	sp := &fakeSpawner{}
	reg, ctx := newAgentTools(t, sp)
	_, err := reg.Execute(ctx, "agent_view", json.RawMessage(`{"agent":"c_a","find":"x","after":"m:3.0"}`))
	c.NoError(err, "agent_view find+after")
	c.Eq(1, len(sp.viewSpecs), "the spawner must be reached exactly once")
	if len(sp.viewSpecs) == 1 {
		c.Eq("x", sp.viewSpecs[0].Find, "find text")
		c.Eq("m:3.0", sp.viewSpecs[0].After, "after cursor")
	}
}

// Every argument the caller gave reaches the spawner intact — nothing is
// defaulted, dropped or re-derived on the way.
func TestAgentViewPassesSpecThrough(t *testing.T) {
	c := assert.NewAborting(t)
	sp := &fakeSpawner{}
	reg, ctx := newAgentTools(t, sp)
	_, err := reg.Execute(ctx, "agent_view", json.RawMessage(`{"agent":"c_a","before":"m:9.1","limit":5}`))
	c.NoError(err, "agent_view")
	c.Eq(1, len(sp.viewSpecs), "the spawner must be reached exactly once")
	if len(sp.viewSpecs) == 1 {
		c.EqDeep(ViewSpec{ChildID: "c_a", Before: "m:9.1", Limit: 5}, sp.viewSpecs[0], "spec reached the spawner changed")
	}
}

func TestAgentSendDeliversMessage(t *testing.T) {
	sp := &fakeSpawner{}
	reg, ctx := newAgentTools(t, sp)
	_, err := reg.Execute(ctx, "agent_send", json.RawMessage(
		`{"agent":"c_a","message":"also update the docs"}`))
	assert.NewAborting(t).NoError(err, "agent_send")
	if len(sp.sent) != 1 || sp.sent[0].ChildID != "c_a" || sp.sent[0].Message != "also update the docs" {
		t.Fatalf("got %+v", sp.sent)
	}
}

func TestAgentKillStopsNamedAgent(t *testing.T) {
	sp := &fakeSpawner{}
	reg, ctx := newAgentTools(t, sp)
	_, err := reg.Execute(ctx, "agent_kill", json.RawMessage(`{"agent":"c_a"}`))
	assert.NewAborting(t).NoError(err, "agent_kill")
	if len(sp.killed) != 1 || sp.killed[0] != "c_a" {
		t.Fatalf("got %v", sp.killed)
	}
}

// A refusal from the daemon must reach the model as an error it can act on,
// naming the offending id — not be flattened into a generic failure.
func TestSteeringRefusalsReachTheModel(t *testing.T) {
	sp := &fakeSpawner{
		viewErr: errors.New("agent c_stranger is not a descendant of yours"),
		sendErr: errors.New("agent c_stranger is not a descendant of yours"),
		killErr: errors.New("agent c_stranger is not a descendant of yours"),
	}
	reg, ctx := newAgentTools(t, sp)
	for name, args := range map[string]string{
		"agent_view": `{"agent":"c_stranger"}`,
		"agent_send": `{"agent":"c_stranger","message":"x"}`,
		"agent_kill": `{"agent":"c_stranger"}`,
	} {
		_, err := reg.Execute(ctx, name, json.RawMessage(args))
		assert.NewCollecting(t).False(err == nil || !strings.Contains(err.Error(), "c_stranger"), "%s: want a refusal naming c_stranger, got %v", name, err)
	}
}

func TestAgentSetBudgetPassesArgsThrough(t *testing.T) {
	sp := &fakeSpawner{}
	reg, ctx := newAgentTools(t, sp)
	_, err := reg.Execute(ctx, "agent_set_budget", json.RawMessage(
		`{"agent":"c_a","max_cost":25.5}`))
	assert.NewAborting(t).NoError(err, "agent_set_budget")
	if len(sp.budgetSet) != 1 || sp.budgetSet[0].ChildID != "c_a" || sp.budgetSet[0].Change.MaxCost == nil || *sp.budgetSet[0].Change.MaxCost != 25.5 {
		t.Fatalf("got %+v", sp.budgetSet)
	}
	if sp.budgetSet[0].Change.MaxChildren != nil {
		t.Fatalf("an omitted max_children must stay nil, got %d", *sp.budgetSet[0].Change.MaxChildren)
	}
}

// An omitted max_cost must reach the spawner as nil, never as 0: 0 is an
// explicit "make unlimited", so collapsing the two would silently clear a cap
// on every max_children-only call.
func TestAgentSetBudgetOmittedCostIsNil(t *testing.T) {
	sp := &fakeSpawner{}
	reg, ctx := newAgentTools(t, sp)
	_, err := reg.Execute(ctx, "agent_set_budget", json.RawMessage(`{"agent":"c_a","max_children":3}`))
	assert.NewAborting(t).NoError(err, "agent_set_budget")
	if len(sp.budgetSet) != 1 {
		t.Fatalf("got %+v", sp.budgetSet)
	}
	if sp.budgetSet[0].Change.MaxCost != nil {
		t.Fatalf("omitted max_cost must be nil, got %v", *sp.budgetSet[0].Change.MaxCost)
	}
}

func TestAgentSetBudgetMaxChildrenOnly(t *testing.T) {
	sp := &fakeSpawner{}
	reg, ctx := newAgentTools(t, sp)
	res, err := reg.Execute(ctx, "agent_set_budget", json.RawMessage(`{"agent":"c_a","max_children":3}`))
	assert.NewAborting(t).NoError(err, "agent_set_budget")
	if len(sp.budgetSet) != 1 || sp.budgetSet[0].Change.MaxChildren == nil || *sp.budgetSet[0].Change.MaxChildren != 3 {
		t.Fatalf("got %+v", sp.budgetSet)
	}
	if !strings.Contains(res.Text, "c_a may now have up to 3 live descendants") {
		t.Fatalf("result must report the new cap, got %q", res.Text)
	}
}

// An explicit 0 max_cost is a real request (unlimited), so it must reach the
// spawner as a non-nil pointer to 0 rather than being dropped as absent.
func TestAgentSetBudgetExplicitZeroCostIsUnlimited(t *testing.T) {
	sp := &fakeSpawner{}
	reg, ctx := newAgentTools(t, sp)
	res, err := reg.Execute(ctx, "agent_set_budget", json.RawMessage(`{"agent":"c_a","max_cost":0}`))
	assert.NewAborting(t).NoError(err, "agent_set_budget")
	if len(sp.budgetSet) != 1 || sp.budgetSet[0].Change.MaxCost == nil || *sp.budgetSet[0].Change.MaxCost != 0 {
		t.Fatalf("got %+v", sp.budgetSet)
	}
	if !strings.Contains(res.Text, "c_a's budget is now unlimited") {
		t.Fatalf("result must report unlimited, got %q", res.Text)
	}
}

func TestAgentSetBudgetNeedsAtLeastOneField(t *testing.T) {
	sp := &fakeSpawner{}
	reg, ctx := newAgentTools(t, sp)
	_, err := reg.Execute(ctx, "agent_set_budget", json.RawMessage(`{"agent":"c_a"}`))
	assert.NewAborting(t).False(err == nil || !strings.Contains(err.Error(), "set at least one of max_cost, max_children"), "want the at-least-one refusal, got %v", err)
	if len(sp.budgetSet) != 0 {
		t.Fatalf("a refused call must not reach the spawner, got %+v", sp.budgetSet)
	}
}

// Only agent is required: max_cost and max_children are both optional, so
// either may be omitted and neither is demanded by the schema.
func TestAgentSetBudgetSchemaRequiresOnlyAgent(t *testing.T) {
	ck := assert.NewAborting(t)
	schema := AgentSetBudgetBlueprint{}.InputSchema()
	ck.EqDeep([]string{"agent"}, schema.Required, "Required")
	props := map[string]bool{}
	for _, p := range schema.Properties {
		props[p.Name] = true
	}
	ck.True(props["max_cost"], "schema must offer max_cost")
	ck.True(props["max_children"], "schema must offer max_children")
}

func TestAgentSetBudgetRequiresAnAgentID(t *testing.T) {
	reg, ctx := newAgentTools(t, &fakeSpawner{})
	_, err := reg.Execute(ctx, "agent_set_budget", json.RawMessage(`{"max_cost":5}`))
	assert.NewAborting(t).Error(err, "agent_set_budget with no agent id must fail")
}

func TestAgentSetBudgetSurfacesRefusal(t *testing.T) {
	sp := &fakeSpawner{setBudgetErr: errors.New("agent c_grandchild is not a child you spawned directly")}
	reg, ctx := newAgentTools(t, sp)
	_, err := reg.Execute(ctx, "agent_set_budget", json.RawMessage(`{"agent":"c_grandchild","max_cost":5}`))
	assert.NewAborting(t).False(err == nil || !strings.Contains(err.Error(), "c_grandchild"), "want a refusal naming c_grandchild, got %v", err)
}

func TestSteeringVerbsRequireAnAgentID(t *testing.T) {
	reg, ctx := newAgentTools(t, &fakeSpawner{})
	for name, args := range map[string]string{
		"agent_view": `{}`,
		"agent_send": `{"message":"x"}`,
		"agent_kill": `{}`,
	} {
		_, err := reg.Execute(ctx, name, json.RawMessage(args))
		assert.NewCollecting(t).Error(err, "%s with no agent id must fail", name)
	}
}

func TestAgentSpawnPassesTheExecutorGrantThrough(t *testing.T) {
	c := assert.NewCollecting(t)
	sp := &fakeSpawner{nextID: "c_worker"}
	reg, ctx := newAgentTools(t, sp)
	_, err := reg.Execute(ctx, "agent_spawn", json.RawMessage(
		`{"prompt":"build it","executor":"env=work,os=linux","workspace":"ephemeral"}`))
	c.Require().NoError(err, "agent_spawn")
	got := sp.spawned[0]
	c.Eq("env=work,os=linux", got.ExecutorSelector, "selector =")
	c.Eq("ephemeral", got.WorkspaceMode, "workspace =")
}

// The entire model-facing grant is a selector and a mode. Nothing path-shaped
// survives on the model-facing side — a coordinator choosing labels cannot
// make the subtle mistakes a coordinator composing path allowlists would, and
// that property is what makes grants safe to author without human review.
func TestAgentSpawnHasNoPathShapedParameter(t *testing.T) {
	schema := AgentSpawnBlueprint{}.InputSchema()
	for _, p := range schema.Properties {
		switch p.Name {
		case "mount", "mounts", "roots", "path", "paths", "volume", "allow", "deny":
			t.Errorf("agent_spawn grew a path-shaped parameter %q; the grant is a selector and a mode", p.Name)
		}
	}
}

// An unknown workspace mode is refused at the tool, not silently defaulted.
// "ephemeral" and "pinned" mean genuinely different things about whether the
// worker's uncommitted work can survive a machine going away.
func TestUnknownWorkspaceModeIsRefused(t *testing.T) {
	c := assert.NewCollecting(t)
	reg, ctx := newAgentTools(t, &fakeSpawner{})
	_, err := reg.Execute(ctx, "agent_spawn", json.RawMessage(
		`{"prompt":"x","workspace":"whatever"}`))
	c.Require().Error(err, "an unrecognised workspace mode must be refused")
	c.False(!strings.Contains(err.Error(), "ephemeral") || !strings.Contains(err.Error(), "pinned"), "the refusal must name the valid values: %v", err)
}

// A malformed selector must fail at spawn with a message about the selector —
// not later, as a mysterious no-match.
func TestMalformedSelectorIsRefusedWithItsOwnMessage(t *testing.T) {
	sp := &fakeSpawner{spawnErr: errors.New(`invalid executor selector "os in": ...`)}
	reg, ctx := newAgentTools(t, sp)
	_, err := reg.Execute(ctx, "agent_spawn", json.RawMessage(`{"prompt":"x","executor":"os in"}`))
	assert.NewAborting(t).False(err == nil || !strings.Contains(err.Error(), "selector"), "got %v", err)
}

func TestRenderAgentsIncludesKind(t *testing.T) {
	c := assert.NewAborting(t)
	out := RenderAgents([]AgentInfo{
		{ChildID: "c_claude1", Name: "reviewer", Status: "idle", Kind: "claude"},
		{ChildID: "c_fundi1", Name: "worker", Status: "idle", Kind: ""},
	})
	c.StrContains(out, "claude", "output missing the claude child's kind:\n")
	c.StrContains(out, "fundi", "output missing the default \"fundi\" kind for an empty Kind field:\n")
}
