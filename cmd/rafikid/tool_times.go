// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"strings"
	"sync"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"go.graveland.dev/rafiki/pkg/conv"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
)

// maxToolTimesPerChild bounds the tool-call times kept for one child. The
// oldest entries are dropped first; a dropped call simply stores no times.
const maxToolTimesPerChild = 256

// mcpToolUseIDMetaKey is the per-request _meta key Claude Code puts the tool
// use id of an MCP tools/call under. Verified against Claude Code 2.1.357:
// every tools/call carries the issuing tool_use id there, and the next call of
// a batch is sent only after the previous one returned.
const mcpToolUseIDMetaKey = "claudecode/toolUseId"

// maxMCPToolUseIDBytes bounds the client-supplied tool use id taken from an
// MCP request's _meta. A longer value is not an id this daemon records.
const maxMCPToolUseIDBytes = 128

// toolTimes remembers when each tool call ran, keyed by child and tool_use id.
// A claude child's conversation rows are written when the NEXT API call
// completes, long after the call ran, so the times wait here until
// pkg/capture's lookup asks for them. In memory only: a daemon restart loses
// them and the rows store no times.
//
// Two sources feed it, with different authority:
//
//   - the MCP endpoint (mcpStart and mcpEnd, from mcpToolTimeMiddleware)
//     measures a tools/call's own arrival and return, so every time it gives
//     is that call's real time;
//   - the published ToolExecutionStart and ToolExecutionEnd events
//     (noteToolTimes) carry Claude Code's stream times, where every call of a
//     message batch starts together even though its MCP calls run one after
//     the other.
//
// An endpoint measurement is authoritative: it replaces an event time, and no
// event overwrites it whether it arrives before or after. An event end never
// pairs with an endpoint start, because a batch end published by an event is
// not the call's own. Among events the first start and first end win.
//
// An entry is never consumed by a lookup, because a commit can be retried and
// must still find it. The zero value is ready to use.
type toolTimes struct {
	mu       sync.Mutex
	children map[string]*childToolTimes
}

type childToolTimes struct {
	entries map[string]*toolTimeEntry
	order   []string // insertion order, for eviction at the cap
}

// toolTimeStamp is one recorded time and whether the MCP endpoint measured it.
type toolTimeStamp struct {
	at       time.Time
	endpoint bool
}

type toolTimeEntry struct {
	started toolTimeStamp
	ended   toolTimeStamp
}

func (e toolTimeEntry) empty() bool {
	return e.started.at.IsZero() && e.ended.at.IsZero()
}

func (e toolTimeEntry) value() conv.ToolTime {
	return conv.ToolTime{StartedAt: e.started.at, EndedAt: e.ended.at}
}

// endpointMeasured reports whether the MCP endpoint measured this call's
// start. Every time in such an entry is the call's own, never a published
// batch time.
func (e toolTimeEntry) endpointMeasured() bool { return e.started.endpoint }

// mcpToolTimeMiddleware records the arrival and return of every MCP tools/call
// for the authenticated child, keyed by the tool_use id Claude Code puts in
// params._meta["claudecode/toolUseId"]. It must be the OUTERMOST receiving
// middleware, so a tool-list wait or a progress park is inside the measured
// window rather than ahead of it. AddReceivingMiddleware wraps what is already
// there, so outermost means added last.
//
// A request with no accepted id, or a server built for no child, records
// nothing. The end is recorded however the handler returns: success, a tool
// error, a Go error or a cancellation.
func (c *Controller) mcpToolTimeMiddleware(childID string) mcp.Middleware {
	return func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			if childID == "" || method != "tools/call" {
				return next(ctx, method, req)
			}
			id := mcpToolUseID(req)
			if id == "" {
				return next(ctx, method, req)
			}
			start := time.Now()
			c.toolTimes.mcpStart(childID, id, start)
			defer func() { c.toolTimes.mcpEnd(childID, id, time.Now()) }()
			return next(ctx, method, req)
		}
	}
}

// mcpToolUseID returns the tool_use id an MCP tools/call names in its _meta,
// or "" when the request carries none this daemon accepts. The value is client
// input: only a non-empty string of at most maxMCPToolUseIDBytes is accepted.
func mcpToolUseID(req mcp.Request) string {
	call, ok := req.(*mcp.CallToolRequest)
	if !ok || call == nil || call.Params == nil {
		return ""
	}
	meta := call.Params.GetMeta()
	if meta == nil {
		return ""
	}
	id, ok := meta[mcpToolUseIDMetaKey].(string)
	if !ok || id == "" || len(id) > maxMCPToolUseIDBytes {
		return ""
	}
	return id
}

// noteToolTimes records a published event's tool time. Any other event, an
// event with no timestamp, or an empty child or tool_use id records nothing.
func (c *Controller) noteToolTimes(childID string, ev *rafikiv1.Event) {
	ts := ev.GetTs()
	if ts == nil {
		return
	}
	at := ts.AsTime()
	if start := ev.GetToolExecutionStart(); start != nil {
		c.toolTimes.eventStart(childID, start.GetToolUseId(), at)
	}
	if end := ev.GetToolExecutionEnd(); end != nil {
		c.toolTimes.eventEnd(childID, end.GetToolUseId(), at)
	}
}

// eventStart records when a published event says a call began. The first event
// start wins and a time the MCP endpoint measured is never replaced.
func (t *toolTimes) eventStart(childID, toolUseID string, at time.Time) {
	if childID == "" || toolUseID == "" || at.IsZero() {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	e := t.entryLocked(childID, toolUseID)
	if e == nil || !e.started.at.IsZero() {
		return
	}
	e.started = toolTimeStamp{at: at}
}

// eventEnd records when a published event says a call finished. Among events
// the first end wins; an end the MCP endpoint measured is never replaced; and
// an end this event carries is never paired with an endpoint-measured start,
// because that event is the batch end, not the call's own.
func (t *toolTimes) eventEnd(childID, toolUseID string, at time.Time) {
	if childID == "" || toolUseID == "" || at.IsZero() {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	e := t.entryLocked(childID, toolUseID)
	if e == nil || !e.ended.at.IsZero() || e.started.endpoint {
		return
	}
	e.ended = toolTimeStamp{at: at}
}

// mcpStart records the MCP endpoint's arrival time for a call, which is
// authoritative: it replaces any start taken from a published event, and an
// event end already recorded is dropped so it can never pair with this start.
func (t *toolTimes) mcpStart(childID, toolUseID string, at time.Time) {
	if childID == "" || toolUseID == "" || at.IsZero() {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	e := t.entryLocked(childID, toolUseID)
	if e == nil || e.started.endpoint {
		return // the first endpoint measurement wins
	}
	e.started = toolTimeStamp{at: at, endpoint: true}
	if !e.ended.endpoint {
		e.ended = toolTimeStamp{}
	}
}

// mcpEnd records the MCP endpoint's return time for a call, which is
// authoritative: it replaces an end taken from a published event.
func (t *toolTimes) mcpEnd(childID, toolUseID string, at time.Time) {
	if childID == "" || toolUseID == "" || at.IsZero() {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	e := t.entryLocked(childID, toolUseID)
	if e == nil || e.ended.endpoint {
		return // the first endpoint measurement wins
	}
	e.ended = toolTimeStamp{at: at, endpoint: true}
}

// entryLocked returns the call's entry, creating it and evicting the oldest
// entry when the child is at its cap. Nil when nothing can be recorded.
func (t *toolTimes) entryLocked(childID, toolUseID string) *toolTimeEntry {
	if t.children == nil {
		t.children = make(map[string]*childToolTimes)
	}
	c := t.children[childID]
	if c == nil {
		c = &childToolTimes{entries: make(map[string]*toolTimeEntry)}
		t.children[childID] = c
	}
	if e, ok := c.entries[toolUseID]; ok {
		return e
	}
	if len(c.entries) >= maxToolTimesPerChild {
		if len(c.order) == 0 {
			return nil
		}
		delete(c.entries, c.order[0])
		c.order = c.order[1:]
	}
	e := &toolTimeEntry{}
	c.entries[toolUseID] = e
	c.order = append(c.order, toolUseID)
	return e
}

// lookup answers the recorded times for toolUseIDs under session. Unknown ids
// are absent, a nil receiver or empty key answers nothing, and entries stay
// for a later lookup.
//
// A native subagent's MCP calls arrive with its parent child's credential, so
// the endpoint records them under the parent; a session of the form
// "<childID>:<threadID>" therefore also searches "<childID>", taking only the
// entries the MCP endpoint measured. A published event for the parent is the
// parent's own stream and is never borrowed by a thread.
func (t *toolTimes) lookup(session string, toolUseIDs []string) map[string]conv.ToolTime {
	if t == nil || session == "" || len(toolUseIDs) == 0 {
		return nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	c := t.children[session]
	var parent *childToolTimes
	if i := strings.IndexByte(session, ':'); i > 0 {
		parent = t.children[session[:i]]
	}
	if c == nil && parent == nil {
		return nil
	}
	var out map[string]conv.ToolTime
	for _, id := range toolUseIDs {
		if c != nil {
			if e, ok := c.entries[id]; ok && !e.empty() {
				out = putToolTime(out, id, e.value())
				continue
			}
		}
		if parent != nil {
			if e, ok := parent.entries[id]; ok && !e.empty() && e.endpointMeasured() {
				out = putToolTime(out, id, e.value())
			}
		}
	}
	return out
}

func putToolTime(out map[string]conv.ToolTime, id string, v conv.ToolTime) map[string]conv.ToolTime {
	if out == nil {
		out = make(map[string]conv.ToolTime)
	}
	out[id] = v
	return out
}

// dropChild forgets everything recorded for one child: its conversation
// cannot be captured once the child has exited or closed.
func (t *toolTimes) dropChild(childID string) {
	if childID == "" {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.children, childID)
}
