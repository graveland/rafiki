// SPDX-License-Identifier: Apache-2.0

package tui

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	tea "charm.land/bubbletea/v2"
	"connectrpc.com/connect"
	"github.com/multigres/testkit/assert"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/gen/rafiki/v1/rafikiv1connect"
)

// recordingControl records the scope every Kill and Close arrives with.
type recordingControl struct {
	rafikiv1connect.UnimplementedControlHandler
	mu           sync.Mutex
	calls        []string
	scope        map[string]rafikiv1.DescendantScope
	stopWarnings []string
	closeAll     []string // ids CloseAllExited reports closed
	kept         []string // ids Close and CloseAllExited report kept
	labels       []*rafikiv1.SetLabelsRequest
	labelsErr    error
}

func (r *recordingControl) SetLabels(_ context.Context, req *connect.Request[rafikiv1.SetLabelsRequest]) (*connect.Response[rafikiv1.SetLabelsResponse], error) {
	r.labels = append(r.labels, req.Msg)
	return connect.NewResponse(&rafikiv1.SetLabelsResponse{}), r.labelsErr
}

func (r *recordingControl) note(verb string, scope rafikiv1.DescendantScope) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = append(r.calls, verb)
	if r.scope == nil {
		r.scope = map[string]rafikiv1.DescendantScope{}
	}
	r.scope[verb] = scope
}

func (r *recordingControl) CloseAllExited(_ context.Context, _ *connect.Request[rafikiv1.CloseAllExitedRequest]) (*connect.Response[rafikiv1.CloseAllExitedResponse], error) {
	r.note("close-all", rafikiv1.DescendantScope_DESCENDANT_SCOPE_UNSPECIFIED)
	return connect.NewResponse(&rafikiv1.CloseAllExitedResponse{ChildIds: r.closeAll, KeptChildIds: r.kept}), nil
}

func (r *recordingControl) Kill(_ context.Context, req *connect.Request[rafikiv1.KillRequest]) (*connect.Response[rafikiv1.KillResponse], error) {
	r.note("kill", req.Msg.GetScope())
	return connect.NewResponse(&rafikiv1.KillResponse{ChildId: req.Msg.GetChildId(), StopUnconfirmedIds: r.stopWarnings}), nil
}

func (r *recordingControl) Close(_ context.Context, req *connect.Request[rafikiv1.CloseRequest]) (*connect.Response[rafikiv1.CloseResponse], error) {
	r.note("close", req.Msg.GetScope())
	return connect.NewResponse(&rafikiv1.CloseResponse{ChildId: req.Msg.GetChildId(), KeptDescendantIds: r.kept}), nil
}

func endScopeCockpit(t *testing.T, summaries ...*rafikiv1.ChildSummary) (*Cockpit, *recordingControl) {
	t.Helper()
	rc := &recordingControl{}
	mux := http.NewServeMux()
	mux.Handle(rafikiv1connect.NewControlHandler(rc))
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	c := NewCockpit(Options{BaseURL: srv.URL, ChildID: "c_a"})
	c.rail.Seed(summaries)
	c.focus = focusRail
	c.selected = "c_a"
	return c, rc
}

func exitedSummary(s *rafikiv1.ChildSummary) *rafikiv1.ChildSummary {
	s.Status = "exited"
	return s
}

func pressKey(c *Cockpit, key string) tea.Cmd {
	_, cmd := c.Update(tea.KeyPressMsg{Code: rune(key[0]), Text: key})
	return cmd
}

// askEnd drives x once: an agent with subagents poses its scope question
// straight away.
func askEnd(t *testing.T, c *Cockpit) {
	t.Helper()
	pressX(c)
	assert.NewAborting(t).True(c.endAsk != nil, "the end question is pending")
}

func TestEndAskKeysSelectTheScope(t *testing.T) {
	for key, want := range map[string]rafikiv1.DescendantScope{
		"a": rafikiv1.DescendantScope_DESCENDANT_SCOPE_TARGET_AND_DESCENDANTS,
		"o": rafikiv1.DescendantScope_DESCENDANT_SCOPE_TARGET_ONLY,
		"x": rafikiv1.DescendantScope_DESCENDANT_SCOPE_TARGET_ONLY,
		"k": rafikiv1.DescendantScope_DESCENDANT_SCOPE_DESCENDANTS_ONLY,
	} {
		t.Run("stop "+key, func(t *testing.T) {
			ck := assert.NewCollecting(t)
			c, rc := endScopeCockpit(t, summaryFor("c_a", "alpha", 0), childOf("c_b", "bravo", "c_a"))
			askEnd(t, c)
			cmd := pressKey(c, key)
			ck.Require().True(cmd != nil, "the answer acts")
			cmd()
			ck.EqDeep([]string{"kill"}, rc.calls, "calls")
			ck.Eq(want, rc.scope["kill"], "scope sent")
		})
	}
}

func TestEndAskCloseOffersExitedOnlyWhenThereAreExitedSubagents(t *testing.T) {
	ck := assert.NewCollecting(t)
	c, _ := endScopeCockpit(t,
		exitedSummary(summaryFor("c_a", "alpha", 0)),
		exitedSummary(childOf("c_b", "bravo", "c_a")),
		childOf("c_c", "charlie", "c_a"))
	askEnd(t, c)
	ck.Eq(1, c.endAsk.exitedKids, "one exited subagent counted")
	ck.StrContains(c.askPrompt(), "e = close only its exited ones", "prompt offers it")
	ck.StrContains(c.askPrompt(), "k = stop and close only its subagents", "prompt offers kids-only")
	ck.StrContains(c.askPrompt(), "x or o = close only alpha", "the target answer names its verb")

	live, _ := endScopeCockpit(t, summaryFor("c_a", "alpha", 0), childOf("c_b", "bravo", "c_a"))
	askEnd(t, live)
	ck.False(strings.Contains(live.notice, "exited ones"), "a stop never offers exited-only")
}

func TestEndAskExitedAnswerClosesWithoutStoppingAnything(t *testing.T) {
	ck := assert.NewCollecting(t)
	c, rc := endScopeCockpit(t,
		exitedSummary(summaryFor("c_a", "alpha", 0)),
		exitedSummary(childOf("c_b", "bravo", "c_a")),
		childOf("c_c", "charlie", "c_a"))
	askEnd(t, c)
	cmd := pressKey(c, "e")
	ck.Require().True(cmd != nil, "the answer acts")
	msg := cmd()
	ck.EqDeep([]string{"close"}, rc.calls, "exited-only close stops nothing")
	ck.Eq(rafikiv1.DescendantScope_DESCENDANT_SCOPE_EXITED_DESCENDANTS_ONLY, rc.scope["close"], "scope sent")
	cm, ok := msg.(closedMsg)
	ck.Require().True(ok, "a closedMsg comes back")
	ck.True(cm.keptTarget, "the target is kept")
}

func TestEndAskExitedAnswerIsIgnoredWithoutExitedSubagents(t *testing.T) {
	ck := assert.NewCollecting(t)
	c, rc := endScopeCockpit(t, summaryFor("c_a", "alpha", 0), childOf("c_b", "bravo", "c_a"))
	askEnd(t, c)
	ck.True(pressKey(c, "e") == nil, "e is not an answer for a stop")
	ck.Nil(c.endAsk, "the question is gone")
	ck.Eq(0, len(rc.calls), "nothing was sent")
}

func TestEndAskKidsOnCloseStopsLiveSubagentsThenClosesThemOnly(t *testing.T) {
	ck := assert.NewCollecting(t)
	c, rc := endScopeCockpit(t,
		exitedSummary(summaryFor("c_a", "alpha", 0)),
		childOf("c_b", "bravo", "c_a"))
	askEnd(t, c)
	cmd := pressKey(c, "k")
	ck.Require().True(cmd != nil, "the answer acts")
	cmd()
	ck.EqDeep([]string{"kill", "close"}, rc.calls, "live subagents are stopped before the close")
	ck.Eq(rafikiv1.DescendantScope_DESCENDANT_SCOPE_DESCENDANTS_ONLY, rc.scope["kill"], "kill scope")
	ck.Eq(rafikiv1.DescendantScope_DESCENDANT_SCOPE_DESCENDANTS_ONLY, rc.scope["close"], "close scope")
}

func TestApplyClosedKeepsTheTargetWhenOnlySubagentsWereClosed(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestCockpit("c_a")
	c.rail.Seed([]*rafikiv1.ChildSummary{summaryFor("c_a", "alpha", 0), childOf("c_b", "bravo", "c_a")})
	c.applyClosed(closedMsg{childID: "c_a", name: "alpha", descendants: []string{"c_b"}, keptTarget: true})
	_, hasTarget := c.rail.Get("c_a")
	_, hasKid := c.rail.Get("c_b")
	ck.True(hasTarget, "the target row stays")
	ck.False(hasKid, "the closed subagent row goes")
	ck.StrContains(c.notice, "closed 1 subagent of alpha", "notice")
}

// A LIVE target with only exited subagents must still ask, and must offer the
// exited-only close: the target itself is the thing the user wants to keep, so
// a stop-scope answer cannot express "tidy up the dead rows underneath it".
func TestEndAskLiveTargetOffersExitedOnlyForItsExitedSubagents(t *testing.T) {
	ck := assert.NewCollecting(t)
	c, _ := endScopeCockpit(t,
		summaryFor("c_a", "alpha", 0),
		exitedSummary(childOf("c_b", "bravo", "c_a")),
		exitedSummary(childOf("c_c", "charlie", "c_a")))

	askEnd(t, c)
	ck.Eq(2, c.endAsk.kids, "every subagent counted")
	ck.Eq(0, c.endAsk.liveKids, "none are live")
	ck.Eq(2, c.endAsk.exitedKids, "both are exited")
	ck.StrContains(c.askPrompt(), "e = close only its exited ones", "the exited-only answer is offered")
	ck.False(strings.Contains(c.askPrompt(), "k = "),
		"a stop has no live subagents to take, so that answer is not offered")
	ck.StrContains(c.askPrompt(), "x or o = stop only alpha", "the target answer names its verb")
}

func TestEndAskExitedAnswerOnALiveTargetClosesTheKidsAndKeepsIt(t *testing.T) {
	ck := assert.NewCollecting(t)
	c, rc := endScopeCockpit(t,
		summaryFor("c_a", "alpha", 0),
		exitedSummary(childOf("c_b", "bravo", "c_a")),
		exitedSummary(childOf("c_c", "charlie", "c_b")))

	askEnd(t, c)
	cmd := pressKey(c, "e")
	ck.Require().True(cmd != nil, "the answer acts")
	msg := cmd()
	ck.EqDeep([]string{"close"}, rc.calls, "a live target is never killed by the exited-only answer")
	ck.Eq(rafikiv1.DescendantScope_DESCENDANT_SCOPE_EXITED_DESCENDANTS_ONLY, rc.scope["close"], "scope sent")
	cm, ok := msg.(closedMsg)
	ck.Require().True(ok, "a closedMsg comes back")
	ck.True(cm.keptTarget, "the live target is kept")
	ck.True(cm.exitedOnly, "the result is marked exited-only")
}

// A live target with no live subagents offers only "keep the target" and the
// exited-only close; the take-them-along keys are not answers.
func TestEndAskLiveTargetWithoutLiveKidsRejectsTheStopScopes(t *testing.T) {
	ck := assert.NewCollecting(t)
	c, rc := endScopeCockpit(t,
		summaryFor("c_a", "alpha", 0),
		exitedSummary(childOf("c_b", "bravo", "c_a")))

	askEnd(t, c)
	ck.True(pressKey(c, "k") == nil, "k is not an answer when nothing live is beneath the target")
	ck.Nil(c.endAsk, "the question is gone")
	ck.Eq(0, len(rc.calls), "nothing was sent")
}

func TestApplyClosedWordsAnExitedOnlyCloseWithNoRows(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestCockpit("c_a")
	c.rail.Seed([]*rafikiv1.ChildSummary{summaryFor("c_a", "alpha", 0), childOf("c_b", "bravo", "c_a")})
	c.applyClosed(closedMsg{childID: "c_a", name: "alpha", keptTarget: true, exitedOnly: true})
	ck.StrContains(c.notice, "alpha has no exited subagents to close", "notice")
}

// A mixed tree names every answer's verb: "only alpha" alone leaves the user
// guessing whether it stops or closes it, and a stop that says "only its
// subagents" hides that the exited ones are not touched.
func TestEndAskPromptNamesEveryVerb(t *testing.T) {
	ck := assert.NewCollecting(t)
	c, _ := endScopeCockpit(t,
		summaryFor("c_a", "alpha", 0),
		childOf("c_b", "bravo", "c_a"),
		exitedSummary(childOf("c_c", "charlie", "c_a")))
	askEnd(t, c)
	prompt := c.askPrompt()
	ck.StrContains(prompt, "a = stop them too", "take-them-along names the verb")
	ck.StrContains(prompt, "x or o = stop only alpha", "the target answer names the verb")
	ck.StrContains(prompt, "k = stop only its live subagents", "a mixed stop says live")
	ck.StrContains(prompt, "e = close only its exited ones", "the exited-only answer")
}

// X asks before it closes anything, and any key but the confirmation cancels.
func TestCloseAllExitedAsksFirst(t *testing.T) {
	ck := assert.NewCollecting(t)
	c, rc := endScopeCockpit(t, summaryFor("c_a", "alpha", 0))
	rc.closeAll = []string{"c_a"}

	ck.Nil(pressKey(c, "X"), "X must only ask")
	ck.Require().NotNil(c.confirmAsk, "no question was raised")
	ck.StrContains(c.askPrompt(), "close every exited agent", "the question says what it will do")
	ck.Nil(pressKey(c, "j"), "an unrelated key cancels")
	ck.Nil(c.confirmAsk, "the question is gone")
	ck.Eq(0, len(rc.calls), "nothing was sent")
}

func TestCloseAllExitedClosesAndForgetsTheRows(t *testing.T) {
	ck := assert.NewCollecting(t)
	c, rc := endScopeCockpit(t,
		exitedSummary(summaryFor("c_a", "alpha", 0)),
		exitedSummary(summaryFor("c_b", "bravo", 0)),
		summaryFor("c_c", "charlie", 0))
	rc.closeAll = []string{"c_a", "c_b"}

	pressKey(c, "X")
	cmd := pressKey(c, "X")
	ck.Require().True(cmd != nil, "the confirmation acts")
	msg := cmd()
	ck.EqDeep([]string{"close-all"}, rc.calls, "the sweep is one RPC")
	cm, ok := msg.(closedAllMsg)
	ck.Require().True(ok, "a closedAllMsg comes back")
	ck.EqDeep([]string{"c_a", "c_b"}, cm.ids, "the daemon's ids come back")

	c.applyClosedAll(cm)
	_, hasA := c.rail.Get("c_a")
	_, hasB := c.rail.Get("c_b")
	_, hasC := c.rail.Get("c_c")
	ck.False(hasA, "a closed row stays")
	ck.False(hasB, "a closed row stays")
	ck.True(hasC, "a live row was forgotten")
	ck.StrContains(c.notice, "closed 2 exited agents", "notice")
}

func TestCloseAllExitedSaysWhenThereIsNothingToClose(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestCockpit("c_a")
	c.applyClosedAll(closedAllMsg{})
	ck.StrContains(c.notice, "no exited agents to close", "notice")
}

func TestCloseRecursiveKeepsUnconfirmedStopWarning(t *testing.T) {
	ck := assert.NewAborting(t)
	c, rc := endScopeCockpit(t)
	rc.stopWarnings = []string{"c_unconfirmed"}
	msg := c.closeCmd("c_a", "agent", rafikiv1.DescendantScope_DESCENDANT_SCOPE_TARGET_AND_DESCENDANTS)().(closedMsg)
	ck.NoError(msg.err)
	_ = c.applyClosed(msg)
	ck.EqDeep([]string{"kill", "close"}, rc.calls)
	ck.StrContains(c.notice, "stop unconfirmed: c_unconfirmed")
}

func TestKillSweepOnlyWarnsForUnconfirmedTarget(t *testing.T) {
	ck := assert.NewAborting(t)
	c, rc := endScopeCockpit(t)
	rc.stopWarnings = []string{"c_a"}
	msg := c.killCmd("c_a", "alpha", false, rafikiv1.DescendantScope_DESCENDANT_SCOPE_TARGET_AND_DESCENDANTS)().(killedMsg)
	ck.NoError(msg.err)
	c.applyKilled(msg)
	ck.EqDeep([]string{"kill"}, rc.calls)
	ck.Eq("stop unconfirmed: c_a", c.notice)
}
