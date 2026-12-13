// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/encoding/protojson"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/eventlog"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/protocol"

	"github.com/multigres/testkit/assert"
)

// questionOperatorSentence is the exact sentence the agent_report description
// carries on BOTH faces (the fundi blueprint and the MCP surface, which is
// composed from it). It is the wording that tells a top-level agent its
// question goes to question_create now.
const questionOperatorSentence = ` With no parent, your note still reaches the operator, but kind "question" from a TOP-LEVEL agent is refused`

// logReports reads the durable script_report events stored for childID.
func logReports(t *testing.T, elog eventlog.Store, childID string) []*rafikiv1.ScriptReport {
	t.Helper()
	recs, err := elog.Read(context.Background(), childID, -1, 100)
	assert.NewAborting(t).NoError(err, "event log read")
	out := make([]*rafikiv1.ScriptReport, 0, len(recs))
	for _, rec := range recs {
		var ev rafikiv1.Event
		if err := protojson.Unmarshal(rec.Payload, &ev); err != nil {
			t.Fatalf("unmarshal payload: %v", err)
		}
		if sr := ev.GetScriptReport(); sr != nil {
			out = append(out, sr)
		}
	}
	return out
}

// TestReportQuestionTopLevelAskingChildRefused pins the design's §4 rule at its
// strictest: a top-level, non-script child that COULD ask with the tools is
// refused `InvalidArgument` naming question_create, and the refusal happens
// BEFORE the script_report event is published, so a refused question leaves no
// trace on the child's log and no display change.
func TestReportQuestionTopLevelAskingChildRefused(t *testing.T) {
	ck := assert.NewAborting(t)
	c, _, elog, _ := scriptHubFixture(t)
	// Owned and top-level: exactly the shape that has the question tools.
	c.st.Insert(&childstore.Session{
		ChildID: "c_top", Name: "top", Status: protocol.StatusStreaming,
		Kind: protocol.KindFundi, OwnerUserID: "u1", StartedAt: time.Now(),
	})

	hub := c.connectScriptHub()
	err := hub.Report(context.Background(), "c_top", "question", `"should I proceed?"`)
	ck.Eq(connect.CodeInvalidArgument, connect.CodeOf(err), "a top-level question must be refused")
	ck.StrContains(err.Error(), "question_create", "the refusal must name the tool that asks")

	ck.Len(logReports(t, elog, "c_top"), 0,
		"the refusal must come before the script_report is published")
}

// TestReportQuestionTopLevelOwnerlessChildRefused: an ownerless top-level child
// has no question tools (design §4: a question needs a named profile), so the
// refusal tells it to put the question in its reply instead. Nothing is
// published either way.
func TestReportQuestionTopLevelOwnerlessChildRefused(t *testing.T) {
	ck := assert.NewAborting(t)
	c, _, elog, _ := scriptHubFixture(t)
	c.st.Insert(&childstore.Session{
		ChildID: "c_top", Name: "top", Status: protocol.StatusStreaming,
		Kind: protocol.KindFundi, StartedAt: time.Now(),
	})

	hub := c.connectScriptHub()
	err := hub.Report(context.Background(), "c_top", "question", `"should I proceed?"`)
	ck.Eq(connect.CodeInvalidArgument, connect.CodeOf(err), "a top-level question must be refused")
	ck.StrContains(err.Error(), "state the question in your reply", "an ownerless child has no question tools")

	ck.Len(logReports(t, elog, "c_top"), 0, "the refusal publishes nothing")
}

// TestReportQuestionParentedChildStillReachesTheParent: a child WITH a parent
// is unchanged: its question goes to the parent's event buffer, which decides
// whether the operator needs to see it.
func TestReportQuestionParentedChildStillReachesTheParent(t *testing.T) {
	ck := assert.NewAborting(t)
	c, cap, _, clk := scriptHubFixture(t)
	c.st.Insert(&childstore.Session{
		ChildID: "c_coord", Name: "coord", Status: protocol.StatusIdle,
		Kind: protocol.KindFundi, StartedAt: time.Now(),
	})
	c.st.Insert(&childstore.Session{
		ChildID: "c_kid", Name: "kid", Status: protocol.StatusStreaming,
		Kind: protocol.KindFundi, StartedAt: time.Now(),
		Labels: map[string]string{
			childstore.LabelParent: "c_coord",
			childstore.LabelRoot:   "c_coord",
		},
	})

	hub := c.connectScriptHub()
	ck.NoError(hub.Report(context.Background(), "c_kid", "question", `"help?"`), "Report")

	clk.Advance(6 * time.Second)
	batches := cap.batches()
	ck.False(len(batches) != 1 || len(batches[0].fragments) != 1, "want 1 batch of 1 fragment, got %+v", batches)
	ck.StrContains(batches[0].fragments[0], "help?", "the parent's fragment carries the question")
	ck.StrContains(batches[0].fragments[0], "question", "the parent's fragment names the kind")
}

// TestReportQuestionScriptChildUnchanged: a top-level SCRIPT child keeps its
// current behaviour: the script_report event only. A script has no turns and
// no question tools, so the operator-facing refusal would strand it.
func TestReportQuestionScriptChildUnchanged(t *testing.T) {
	ck := assert.NewAborting(t)
	c, _, elog, _ := scriptHubFixture(t)
	c.st.Insert(&childstore.Session{
		ChildID: "c_script", Name: "gen", Status: protocol.StatusStreaming,
		Kind: protocol.KindScript, StartedAt: time.Now(),
	})

	hub := c.connectScriptHub()
	ck.NoError(hub.Report(context.Background(), "c_script", "question", `"which branch?"`), "Report")

	reports := logReports(t, elog, "c_script")
	ck.Len(reports, 1, "the script_report is still published")
	ck.Eq("question", reports[0].GetKind(), "script_report kind")
	ck.Eq(`"which branch?"`, reports[0].GetDataJson(), "script_report carries the raw JSON")
}

// TestReportOtherKindsFromATopLevelChildStillPublish: only `question` is
// refused; a top-level child's other kinds are the same durable script_report
// they always were.
func TestReportOtherKindsFromATopLevelChildStillPublish(t *testing.T) {
	ck := assert.NewAborting(t)
	c, _, elog, _ := scriptHubFixture(t)
	c.st.Insert(&childstore.Session{
		ChildID: "c_top", Name: "top", Status: protocol.StatusStreaming,
		Kind: protocol.KindFundi, OwnerUserID: "u1", StartedAt: time.Now(),
	})

	hub := c.connectScriptHub()
	ctx := context.Background()
	for _, kind := range []string{"warning", "message", "progress"} {
		ck.NoError(hub.Report(ctx, "c_top", kind, `"a note"`), "Report(%s)", kind)
	}
	reports := logReports(t, elog, "c_top")
	ck.Len(reports, 3, "every non-question kind still publishes")
}

// TestReportQuestionParentedChildWithoutBufferStillPublishes pins the nil-buffer
// fallback: a parented child whose controller has no event buffer publishes its
// question durably rather than dropping it, and the parent clause of the
// refusal is what keeps it out of the top-level branch.
func TestReportQuestionParentedChildWithoutBufferStillPublishes(t *testing.T) {
	ck := assert.NewAborting(t)
	elog := eventlog.NewMemory()
	c := &Controller{st: childstore.New(), cm: newChildManager(), evlog: elog}
	c.st.Insert(&childstore.Session{
		ChildID: "c_coord", Name: "coord", Status: protocol.StatusIdle,
		Kind: protocol.KindFundi, StartedAt: time.Now(),
	})
	c.st.Insert(&childstore.Session{
		ChildID: "c_kid", Name: "kid", Status: protocol.StatusStreaming,
		Kind: protocol.KindFundi, StartedAt: time.Now(),
		Labels: map[string]string{
			childstore.LabelParent: "c_coord",
			childstore.LabelRoot:   "c_coord",
		},
	})

	hub := c.connectScriptHub()
	ck.NoError(hub.Report(context.Background(), "c_kid", "question", `"help?"`), "Report")

	ck.Len(logReports(t, elog, "c_kid"), 1, "the script_report is still published")
}

// TestAgentReportDescriptionMentionsQuestionTools: the MCP surface text for
// agent_report is built from the fundi blueprint, so it inherits the exact
// sentence, so both faces agree that a top-level question is refused.
func TestAgentReportDescriptionMentionsQuestionTools(t *testing.T) {
	ck := assert.NewAborting(t)
	desc := mcpToolDescriptions["agent_report"]
	ck.True(desc != "", "the MCP surface overrides agent_report")
	ck.True(strings.Contains(desc, questionOperatorSentence),
		"the MCP agent_report text must carry the top-level question sentence; got %q", desc)
}
