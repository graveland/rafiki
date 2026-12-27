// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/multigres/testkit/assert"
	"google.golang.org/protobuf/types/known/timestamppb"

	"go.graveland.dev/rafiki/pkg/anthropicreq"
	"go.graveland.dev/rafiki/pkg/capture"
	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/conv"
	"go.graveland.dev/rafiki/pkg/eventconv"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/store"
)

func toolStartEvent(toolUseID string, at time.Time) *rafikiv1.Event {
	return &rafikiv1.Event{
		Ts: timestamppb.New(at),
		Payload: &rafikiv1.Event_ToolExecutionStart{ToolExecutionStart: &rafikiv1.ToolExecutionStart{
			ToolUseId: toolUseID, Name: "bash",
		}},
	}
}

func toolEndEvent(toolUseID string, at time.Time) *rafikiv1.Event {
	return &rafikiv1.Event{
		Ts: timestamppb.New(at),
		Payload: &rafikiv1.Event_ToolExecutionEnd{ToolExecutionEnd: &rafikiv1.ToolExecutionEnd{
			ToolUseId: toolUseID,
		}},
	}
}

// The registry is fed from the one publication path, the first end wins, and
// two children with the same tool_use id never share an entry.
func TestToolTimesPublishedEventsRecordTheFirstEnd(t *testing.T) {
	c := assert.NewAborting(t)
	ctrl := newTestController(t)
	start := time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC)
	end := start.Add(1200 * time.Millisecond)

	ctrl.publishEvent("c_tt_a", toolStartEvent("toolu_1", start))
	ctrl.publishEvent("c_tt_a", toolStartEvent("toolu_1", start.Add(time.Minute))) // second start ignored
	ctrl.publishEvent("c_tt_a", toolEndEvent("toolu_1", end))
	// An MCP call's end is published twice; the second must not move it.
	ctrl.publishEvent("c_tt_a", toolEndEvent("toolu_1", end.Add(time.Hour)))
	ctrl.publishEvent("c_tt_b", toolStartEvent("toolu_1", start.Add(2*time.Hour)))

	got := ctrl.toolTimes.lookup("c_tt_a", []string{"toolu_1", "toolu_absent"})
	c.Len(got, 1, "only the recorded id is answered")
	c.True(got["toolu_1"].StartedAt.Equal(start), "started_at = %v, want %v", got["toolu_1"].StartedAt, start)
	c.True(got["toolu_1"].EndedAt.Equal(end), "the first end wins: ended_at = %v, want %v", got["toolu_1"].EndedAt, end)

	other := ctrl.toolTimes.lookup("c_tt_b", []string{"toolu_1"})
	c.Len(other, 1, "the other child's entry")
	c.True(other["toolu_1"].StartedAt.Equal(start.Add(2*time.Hour)), "another child's start")
	c.True(other["toolu_1"].EndedAt.IsZero(), "another child's end is not known yet")
}

// The registry is bounded per child: the oldest entry is evicted at the cap.
func TestToolTimesCapDropsTheOldestEntry(t *testing.T) {
	c := assert.NewAborting(t)
	ctrl := newTestController(t)
	start := time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC)
	for i := range maxToolTimesPerChild + 5 {
		ctrl.publishEvent("c_tt_cap", toolStartEvent(fmt.Sprintf("toolu_%d", i), start.Add(time.Duration(i)*time.Millisecond)))
	}
	c.Nil(ctrl.toolTimes.lookup("c_tt_cap", []string{"toolu_0"}), "the oldest entry was evicted")
	kept := ctrl.toolTimes.lookup("c_tt_cap", []string{fmt.Sprintf("toolu_%d", maxToolTimesPerChild+4)})
	c.Len(kept, 1, "the newest entry survives")
}

// A child's entries are dropped when it exits or closes: no conversation can
// be captured for it afterwards.
func TestToolTimesAreDroppedOnExitAndClose(t *testing.T) {
	c := assert.NewAborting(t)
	start := time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC)

	ctrl := newTestController(t)
	ctrl.st.Insert(&childstore.Session{
		ChildID: "c_tt_exit", Kind: protocol.KindClaude, Status: protocol.StatusStreaming, StartedAt: time.Now(),
	})
	ctrl.publishEvent("c_tt_exit", toolStartEvent("toolu_exit", start))
	c.Len(ctrl.toolTimes.lookup("c_tt_exit", []string{"toolu_exit"}), 1, "recorded before exit")
	ch := spawnExitingChild(t, "c_tt_exit", "exit 0")
	ctrl.cm.Add("c_tt_exit", ch)
	ctrl.handleChildExit("c_tt_exit", ch)
	c.Nil(ctrl.toolTimes.lookup("c_tt_exit", []string{"toolu_exit"}), "the child's entries are gone after exit")

	closed := newTestController(t)
	closed.st.Insert(&childstore.Session{
		ChildID: "c_tt_close", Kind: protocol.KindFundi, Status: protocol.StatusExited,
		Cwd: t.TempDir(), StartedAt: time.Now(), LastActivity: time.Now(),
	})
	closed.publishEvent("c_tt_close", toolStartEvent("toolu_close", start))
	c.Len(closed.toolTimes.lookup("c_tt_close", []string{"toolu_close"}), 1, "recorded before close")
	c.NoError(closed.Close("c_tt_close"), "Close")
	c.Nil(closed.toolTimes.lookup("c_tt_close", []string{"toolu_close"}), "the child's entries are gone after close")
}

// toolResultRequest builds a /v1/messages request whose messages are one
// tool_result block each, in the given order.
func toolResultRequest(t *testing.T, ids ...string) *anthropicreq.Request {
	t.Helper()
	body := `{"model":"m","messages":[`
	for i, id := range ids {
		if i > 0 {
			body += ","
		}
		body += fmt.Sprintf(`{"role":"user","content":[{"type":"tool_result","tool_use_id":%q,"content":"out"}]}`, id)
	}
	body += `]}`
	req, err := anthropicreq.Parse([]byte(body))
	assert.NewAborting(t).Require().NoError(err, "Parse request")
	return req
}

func ensureToolTimeConversation(t *testing.T, cs *capture.CaptureStore, session string) string {
	t.Helper()
	c := assert.NewAborting(t)
	convID, err := cs.EnsureConversationByExternalRef(t.Context(), capture.ConversationRef{
		OriginEntrypoint: "claude", DrivenBy: "client", ExternalRef: session})
	c.Require().NoError(err, "EnsureConversationByExternalRef")
	return convID
}

// A captured turn stores the times the registry holds for the conversation's
// child: ids it never saw store nothing, an unknown end stays unknown, and two
// children sharing a tool_use id never see each other's times.
func TestCapturedToolResultStoresRegistryToolTimes(t *testing.T) {
	c := assert.NewAborting(t)
	pool := openTestPool(t)
	ctx := t.Context()
	ctrl := newTestController(t)
	ctrl.pool = pool
	cs := capture.NewCaptureStore(pool).WithToolTimes(ctrl.toolTimes.lookup)

	start := time.Date(2026, 3, 4, 5, 6, 7, 123456789, time.UTC)
	end := start.Add(1500 * time.Millisecond)
	startB := start.Add(2 * time.Hour)
	endB := startB.Add(time.Second)

	base := fmt.Sprintf("c_tooltimes_%d", time.Now().UnixNano())
	childA, childB := base+"_a", base+"_b"

	ctrl.publishEvent(childA, toolStartEvent("toolu_both", start))
	ctrl.publishEvent(childA, toolEndEvent("toolu_both", end))
	ctrl.publishEvent(childA, toolEndEvent("toolu_both", end.Add(time.Hour))) // second end ignored
	ctrl.publishEvent(childA, toolStartEvent("toolu_started_only", start))
	ctrl.publishEvent(childB, toolStartEvent("toolu_both", startB))
	ctrl.publishEvent(childB, toolEndEvent("toolu_both", endB))
	// An MCP call measured by the endpoint under the parent child.
	mcpStart, mcpEnd := start.Add(3*time.Hour), start.Add(3*time.Hour+250*time.Millisecond)
	ctrl.toolTimes.mcpStart(childA, "toolu_mcp", mcpStart)
	ctrl.toolTimes.mcpEnd(childA, "toolu_mcp", mcpEnd)

	convA := ensureToolTimeConversation(t, cs, childA)
	convB := ensureToolTimeConversation(t, cs, childB)
	// A native subagent thread's branch carries its own "<childID>:<threadID>"
	// session: it borrows the parent's ENDPOINT-measured entries (an MCP call
	// arrives on the parent's credential) and never the parent's event times.
	convThread := ensureToolTimeConversation(t, cs, childA+":th")

	nodesA := storeToolTimeTurn(t, cs, pool, convA, "toolu_both", "toolu_started_only", "toolu_absent", "toolu_mcp")
	c.Require().Len(nodesA, 4, "four stored tool_result rows")
	both := nodesA[0].ToolTimes["toolu_both"]
	c.True(both.StartedAt.Equal(start), "started_at = %v, want %v", both.StartedAt, start)
	c.True(both.EndedAt.Equal(end), "the first end is stored: ended_at = %v, want %v", both.EndedAt, end)
	startedOnly := nodesA[1].ToolTimes["toolu_started_only"]
	c.True(startedOnly.StartedAt.Equal(start), "a known start is stored")
	c.True(startedOnly.EndedAt.IsZero(), "an unknown end stays absent")
	c.Empty(nodesA[2].ToolTimes, "an id the registry never saw stores nothing")
	mcpTimes := nodesA[3].ToolTimes["toolu_mcp"]
	c.True(mcpTimes.StartedAt.Equal(mcpStart), "the endpoint start is stored")
	c.True(mcpTimes.EndedAt.Equal(mcpEnd), "the endpoint end is stored")

	// The history event carries them on the tool_result block.
	events := eventconv.EventsFromNodes("c_1", nodesA)
	c.Require().Len(events, 4, "four events")
	tr := events[0].GetUserMessage().GetContent()[0].GetToolResult()
	c.Require().NotNil(tr, "the block is a tool_result")
	c.Require().NotNil(tr.StartedAt, "started_at on the event")
	c.Require().NotNil(tr.EndedAt, "ended_at on the event")
	c.True(tr.StartedAt.AsTime().Equal(start), "event started_at")
	c.True(tr.EndedAt.AsTime().Equal(end), "event ended_at")

	nodesB := storeToolTimeTurn(t, cs, pool, convB, "toolu_both")
	c.Require().Len(nodesB, 1, "one stored tool_result row")
	bTimes := nodesB[0].ToolTimes["toolu_both"]
	c.True(bTimes.StartedAt.Equal(startB), "the second child's start = %v, want %v", bTimes.StartedAt, startB)
	c.True(bTimes.EndedAt.Equal(endB), "the second child's end = %v, want %v", bTimes.EndedAt, endB)

	nodesThread := storeToolTimeTurn(t, cs, pool, convThread, "toolu_both", "toolu_mcp")
	c.Require().Len(nodesThread, 2, "two stored tool_result rows in the thread")
	c.Empty(nodesThread[0].ToolTimes, "a subagent thread never borrows the parent's event times")
	threadTimes := nodesThread[1].ToolTimes["toolu_mcp"]
	c.True(threadTimes.StartedAt.Equal(mcpStart), "the thread borrows the parent's endpoint start")
	c.True(threadTimes.EndedAt.Equal(mcpEnd), "the thread borrows the parent's endpoint end")

	// A conversation with no session (no external_ref) stores nothing either.
	noSession, err := cs.EnsureConversation(ctx, capture.ConversationRef{
		OriginEntrypoint: "claude", DrivenBy: "client"})
	c.Require().NoError(err, "EnsureConversation")
	nodesNoSession := storeToolTimeTurn(t, cs, pool, noSession, "toolu_both")
	c.Require().Len(nodesNoSession, 1, "one stored row")
	c.Empty(nodesNoSession[0].ToolTimes, "a conversation with no session stores no times")
}

// storeToolTimeTurn writes one decompose-path request whose tool_result blocks
// name ids and returns the conversation's stored nodes.
func storeToolTimeTurn(t *testing.T, cs *capture.CaptureStore, pool *pgxpool.Pool, convID string, ids ...string) []*conv.Node {
	t.Helper()
	c := assert.NewAborting(t)
	ctx := t.Context()
	turnID, createdAt, err := cs.InsertTurnIntent(ctx, capture.TurnIntent{
		ConversationID: convID, Model: "m", Source: "claude"})
	c.Require().NoError(err, "InsertTurnIntent")
	_, err = cs.DecomposeRequest(ctx, convID, turnID, createdAt, "", toolResultRequest(t, ids...), "")
	c.Require().NoError(err, "DecomposeRequest")
	nodes, err := conv.NewStore(store.NewConvBackend(pool), conv.Options{}).Transcript(ctx, convID)
	c.Require().NoError(err, "Transcript")
	return nodes
}

// toolTimesEntryCount is how many tool-call entries the registry holds for one
// child.
func toolTimesEntryCount(t *toolTimes, childID string) int {
	t.mu.Lock()
	defer t.mu.Unlock()
	if c := t.children[childID]; c != nil {
		return len(c.entries)
	}
	return 0
}

// permutations returns every ordering of items.
func permutations(items []string) [][]string {
	if len(items) <= 1 {
		return [][]string{append([]string(nil), items...)}
	}
	var out [][]string
	for i := range items {
		rest := make([]string, 0, len(items)-1)
		rest = append(rest, items[:i]...)
		rest = append(rest, items[i+1:]...)
		for _, p := range permutations(rest) {
			out = append(out, append([]string{items[i]}, p...))
		}
	}
	return out
}

func mcpCallRequest(meta mcp.Meta) *mcp.CallToolRequest {
	return &mcp.CallToolRequest{Params: &mcp.CallToolParamsRaw{Meta: meta}}
}

// Endpoint-measured times are authoritative over published event times in
// every arrival order: they replace an event time, an event never overwrites
// them, and an event end never pairs with an endpoint start.
func TestToolTimesEndpointTimesAreAuthoritativeInEveryArrivalOrder(t *testing.T) {
	c := assert.NewAborting(t)
	ctrl := newTestController(t)
	base := time.Date(2026, 4, 5, 6, 7, 8, 0, time.UTC)
	evStart := base
	evEnd := base.Add(10 * time.Second)
	epStart := base.Add(2 * time.Second)
	epEnd := base.Add(3 * time.Second)

	cases := 0
	for _, order := range permutations([]string{"Es", "Ee", "Vs", "Ve"}) {
		pos := map[string]int{}
		for i, op := range order {
			pos[op] = i
		}
		if pos["Es"] > pos["Ee"] {
			// The endpoint records its start at arrival and its end on return.
			continue
		}
		cases++
		child := fmt.Sprintf("c_order_%d", cases)
		for _, op := range order {
			switch op {
			case "Es":
				ctrl.toolTimes.mcpStart(child, "toolu_1", epStart)
			case "Ee":
				ctrl.toolTimes.mcpEnd(child, "toolu_1", epEnd)
			case "Vs":
				ctrl.publishEvent(child, toolStartEvent("toolu_1", evStart))
			case "Ve":
				ctrl.publishEvent(child, toolEndEvent("toolu_1", evEnd))
			}
		}
		var wantStart, wantEnd time.Time
		if _, ok := pos["Es"]; ok {
			wantStart = epStart
			if _, hasEnd := pos["Ee"]; hasEnd {
				wantEnd = epEnd
			}
		} else {
			if _, ok := pos["Vs"]; ok {
				wantStart = evStart
			}
			if _, ok := pos["Ve"]; ok {
				wantEnd = evEnd
			}
		}
		got := ctrl.toolTimes.lookup(child, []string{"toolu_1"})
		if wantStart.IsZero() && wantEnd.IsZero() {
			c.Nil(got, "order %v: expected no entry", order)
			continue
		}
		c.Require().Len(got, 1, "order %v: entry", order)
		v := got["toolu_1"]
		c.True(v.StartedAt.Equal(wantStart), "order %v: started = %v, want %v", order, v.StartedAt, wantStart)
		c.True(v.EndedAt.Equal(wantEnd), "order %v: ended = %v, want %v", order, v.EndedAt, wantEnd)
	}
	c.Eq(12, cases, "all 12 arrival orders of the endpoint and event times")
}

// The shared MCP receiving middleware records a tools/call's arrival before the
// handler runs and its return after, whatever the handler returns, and only for
// an accepted tool use id on a child's server.
func TestMCPToolTimeMiddlewareBracketsTheCall(t *testing.T) {
	c := assert.NewAborting(t)
	ctrl := newTestController(t)
	ctx := context.Background()
	child := "c_mw"
	mw := ctrl.mcpToolTimeMiddleware(child)

	const wait = 20 * time.Millisecond
	var duringStart, duringEnd time.Time
	handler := mw(func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
		during := ctrl.toolTimes.lookup(child, []string{"toolu_mw"})
		c.Require().Len(during, 1, "the start is recorded before the handler runs")
		duringStart, duringEnd = during["toolu_mw"].StartedAt, during["toolu_mw"].EndedAt
		time.Sleep(wait)
		return &mcp.CallToolResult{}, nil
	})
	_, err := handler(ctx, "tools/call", mcpCallRequest(mcp.Meta{mcpToolUseIDMetaKey: "toolu_mw"}))
	c.NoError(err, "handler")
	c.False(duringStart.IsZero(), "start recorded on arrival")
	c.True(duringEnd.IsZero(), "no end while the call is running")
	got := ctrl.toolTimes.lookup(child, []string{"toolu_mw"})["toolu_mw"]
	c.False(got.EndedAt.IsZero(), "end recorded on return")
	c.True(got.EndedAt.Sub(got.StartedAt) >= wait,
		"measured %v, want it to cover the %v handler wait inside it", got.EndedAt.Sub(got.StartedAt), wait)

	// A Go error and a cancellation still record the return.
	for i, retErr := range []error{errors.New("boom"), context.Canceled} {
		id := fmt.Sprintf("toolu_err_%d", i)
		returning := mw(func(context.Context, string, mcp.Request) (mcp.Result, error) {
			return nil, retErr
		})
		_, err := returning(ctx, "tools/call", mcpCallRequest(mcp.Meta{mcpToolUseIDMetaKey: id}))
		c.ErrorIs(err, retErr, "the handler's error is returned unchanged")
		v := ctrl.toolTimes.lookup(child, []string{id})[id]
		c.False(v.StartedAt.IsZero() || v.EndedAt.IsZero(), "%v: both times recorded", retErr)
	}

	// An id the middleware does not accept records nothing; the handler still runs.
	before := toolTimesEntryCount(&ctrl.toolTimes, child)
	for i, meta := range []mcp.Meta{
		nil,
		{},
		{mcpToolUseIDMetaKey: ""},
		{mcpToolUseIDMetaKey: 42},
		{mcpToolUseIDMetaKey: strings.Repeat("x", maxMCPToolUseIDBytes+1)},
	} {
		ran := false
		noop := mw(func(context.Context, string, mcp.Request) (mcp.Result, error) {
			ran = true
			return &mcp.CallToolResult{}, nil
		})
		_, err := noop(ctx, "tools/call", mcpCallRequest(meta))
		c.NoError(err, "meta %d", i)
		c.True(ran, "meta %d: the handler still ran", i)
	}
	c.Eq(before, toolTimesEntryCount(&ctrl.toolTimes, child), "no entry for an unaccepted id")

	// A non-tools/call method and a server with no child record nothing.
	ran := false
	noop := mw(func(context.Context, string, mcp.Request) (mcp.Result, error) {
		ran = true
		return &mcp.ListToolsResult{}, nil
	})
	_, _ = noop(ctx, "tools/list", mcpCallRequest(mcp.Meta{mcpToolUseIDMetaKey: "toolu_list"}))
	childless := ctrl.mcpToolTimeMiddleware("")
	_, _ = childless(func(context.Context, string, mcp.Request) (mcp.Result, error) {
		return &mcp.CallToolResult{}, nil
	})(ctx, "tools/call", mcpCallRequest(mcp.Meta{mcpToolUseIDMetaKey: "toolu_nochild"}))
	c.True(ran, "non-call method reached the handler")
	c.Eq(before, toolTimesEntryCount(&ctrl.toolTimes, child), "non-call method recorded nothing")
	c.Eq(0, toolTimesEntryCount(&ctrl.toolTimes, ""), "a childless server recorded nothing")
	c.Nil(ctrl.toolTimes.lookup(child, []string{"toolu_list", "toolu_nochild"}), "nothing recorded")

	// The longest accepted id is 128 bytes.
	maxID := strings.Repeat("y", maxMCPToolUseIDBytes)
	ok := mw(func(context.Context, string, mcp.Request) (mcp.Result, error) { return &mcp.CallToolResult{}, nil })
	_, err = ok(ctx, "tools/call", mcpCallRequest(mcp.Meta{mcpToolUseIDMetaKey: maxID}))
	c.NoError(err, "max-length id")
	c.Len(ctrl.toolTimes.lookup(child, []string{maxID}), 1, "a 128-byte id is accepted")
}

// Three batched MCP calls whose published events share one start store their
// individual durations: the endpoint's times replace the batch pair.
func TestBatchedMCPCallsStoreIndividualDurations(t *testing.T) {
	c := assert.NewAborting(t)
	pool := openTestPool(t)
	ctrl := newTestController(t)
	ctrl.pool = pool
	cs := capture.NewCaptureStore(pool).WithToolTimes(ctrl.toolTimes.lookup)

	base := time.Date(2026, 5, 6, 7, 8, 9, 0, time.UTC)
	child := fmt.Sprintf("c_batch_%d", time.Now().UnixNano())
	convID := ensureToolTimeConversation(t, cs, child)

	ids := []string{"toolu_mcp_1", "toolu_mcp_2", "toolu_mcp_3"}
	starts := []time.Time{base.Add(time.Second), base.Add(1500 * time.Millisecond), base.Add(2200 * time.Millisecond)}
	durations := []time.Duration{300 * time.Millisecond, 500 * time.Millisecond, 700 * time.Millisecond}

	// Claude Code's events: every call of the message shares one start, and
	// the batch end is published for each after they all finished.
	for _, id := range ids {
		ctrl.publishEvent(child, toolStartEvent(id, base))
	}
	batchEnd := starts[2].Add(durations[2]).Add(2 * time.Second)
	for _, id := range ids {
		ctrl.publishEvent(child, toolEndEvent(id, batchEnd))
	}
	// The MCP endpoint sees each call arrive and return in sequence.
	for i, id := range ids {
		ctrl.toolTimes.mcpStart(child, id, starts[i])
		ctrl.toolTimes.mcpEnd(child, id, starts[i].Add(durations[i]))
	}

	nodes := storeToolTimeTurn(t, cs, pool, convID, ids...)
	c.Require().Len(nodes, 3, "three stored tool_result rows")
	for i, id := range ids {
		tt := nodes[i].ToolTimes[id]
		c.True(tt.StartedAt.Equal(starts[i]), "%s started = %v, want %v", id, tt.StartedAt, starts[i])
		c.True(tt.EndedAt.Equal(starts[i].Add(durations[i])), "%s ended = %v, want %v", id, tt.EndedAt, starts[i].Add(durations[i]))
		c.Eq(durations[i], tt.EndedAt.Sub(tt.StartedAt), "%s duration", id)
	}
}

// The lookup for a subagent thread session searches the parent child, but only
// endpoint-measured entries; the parent's own lookup never sees the thread.
func TestToolTimesThreadLookupBorrowsOnlyEndpointTimes(t *testing.T) {
	c := assert.NewAborting(t)
	ctrl := newTestController(t)
	base := time.Date(2026, 6, 7, 8, 9, 10, 0, time.UTC)
	parent, thread := "c_parent_lk", "c_parent_lk:th"

	ctrl.publishEvent(parent, toolStartEvent("toolu_event", base))
	ctrl.publishEvent(parent, toolEndEvent("toolu_event", base.Add(time.Second)))
	epStart, epEnd := base.Add(2*time.Second), base.Add(2500*time.Millisecond)
	ctrl.toolTimes.mcpStart(parent, "toolu_mcp", epStart)
	ctrl.toolTimes.mcpEnd(parent, "toolu_mcp", epEnd)
	runStart := base.Add(3 * time.Second)
	ctrl.toolTimes.mcpStart(parent, "toolu_mcp_running", runStart)
	ctrl.publishEvent(thread, toolStartEvent("toolu_thread", base))
	ctrl.publishEvent(thread, toolEndEvent("toolu_thread", base.Add(time.Second)))

	got := ctrl.toolTimes.lookup(thread, []string{"toolu_event", "toolu_mcp", "toolu_mcp_running", "toolu_thread"})
	c.Len(got, 3, "three entries for the thread")
	_, borrowedEvent := got["toolu_event"]
	c.False(borrowedEvent, "the parent's event-only entry is not borrowed")
	c.True(got["toolu_mcp"].StartedAt.Equal(epStart), "endpoint start borrowed")
	c.True(got["toolu_mcp"].EndedAt.Equal(epEnd), "endpoint end borrowed")
	c.True(got["toolu_mcp_running"].StartedAt.Equal(runStart), "a running endpoint call's start is borrowed")
	c.True(got["toolu_mcp_running"].EndedAt.IsZero(), "its end is still unknown")
	c.True(got["toolu_thread"].StartedAt.Equal(base), "the thread's own entry applies")
	c.Nil(ctrl.toolTimes.lookup(parent, []string{"toolu_thread"}), "the parent never sees the thread's entries")
}
