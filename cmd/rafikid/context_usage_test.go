// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/child"
	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/eventlogdb"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/inbox"
	"go.graveland.dev/rafiki/pkg/inboxdb"
	"go.graveland.dev/rafiki/pkg/inject"

	"go.graveland.dev/rafiki/pkg/paths"
	"go.graveland.dev/rafiki/pkg/protocol"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func usageFixture(t *testing.T) (*forkFixture, string) {
	t.Helper()
	f := newForkFixture(t)
	id := uniqueForkName("context")
	f.ctrl.daemonID = uniqueForkName("daemon")
	f.ctrl.evlog = eventlogdb.New(f.pool)
	f.ctrl.SetCatalog(seedTestCatalog(t, map[string]int{"anthropic/claude-opus-5": 100}))
	f.ctrl.st.Insert(&childstore.Session{ChildID: id, OwnerUserID: f.owner, Kind: protocol.KindClaude, Provider: "anthropic", Model: "claude-opus-5", StartedAt: time.Now(), Status: protocol.StatusIdle, Labels: map[string]string{"rafiki/daemon": f.ctrl.daemonID}})
	assert.NewAborting(t).NoError(f.ctrl.writeRecord(id))
	return f, id
}

func usageTurn(id string, n int64) *rafikiv1.Event {
	cache := int64(30)
	return &rafikiv1.Event{ChildId: id, Ts: timestamppb.Now(), Payload: &rafikiv1.Event_TurnEnd{TurnEnd: &rafikiv1.TurnEnd{Usage: &rafikiv1.Usage{InputTokens: &n, CacheReadTokens: &cache}}}}
}
func usageBoundary(id string) *rafikiv1.Event {
	return &rafikiv1.Event{ChildId: id, Ts: timestamppb.Now(), Payload: &rafikiv1.Event_CompactionBoundary{CompactionBoundary: &rafikiv1.CompactionBoundary{}}}
}

func usageTokensEvent(id string, n int64) *rafikiv1.Event {
	return &rafikiv1.Event{ChildId: id, Ts: timestamppb.Now(), Payload: &rafikiv1.Event_TurnEnd{TurnEnd: &rafikiv1.TurnEnd{Usage: &rafikiv1.Usage{InputTokens: &n}}}}
}

func TestContextUsageLastTurnAndBoundary(t *testing.T) {
	a := assert.NewAborting(t)
	f, id := usageFixture(t)
	svc := contextService{f.ctrl, id}
	check := func(want string) { text, err := svc.Usage(t.Context()); a.NoError(err); a.StrContains(text, want) }
	check("prompt: unknown")
	f.ctrl.publishEvent(id, usageTurn(id, 50))
	check("prompt: 80 tokens (last call, anthropic/claude-opus-5,")
	check("used: 80.0%")
	f.ctrl.publishEvent(id, usageBoundary(id))
	check("unknown since the last compaction")
}

func TestContextWarningThresholdResetAndDisabled(t *testing.T) {
	a := assert.NewAborting(t)
	f, id := usageFixture(t)
	c := f.ctrl
	c.contextWarning = 0.8
	source := c.toolNoticesFor(id)
	deliver := func(warn bool) {
		text, finish := source(t.Context(), 2048)
		a.Eq(warn, strings.Contains(text, "Your context is 80.0% full"))
		if warn {
			a.StrContains(text, "Use compact with a handover at the first safe checkpoint")
			a.StrContains(text, "do not start another step or wait for a higher threshold")
			a.StrContains(text, "Record pending workers, jobs, and questions in the handover instead of waiting for them")
			a.StrContains(text, "Long-lived coordinators should assume work remains")
		}
		if finish != nil {
			finish(true)
		}
	}
	c.publishEvent(id, usageTurn(id, 49))
	deliver(false)
	c.publishEvent(id, usageTurn(id, 50))
	deliver(true)
	c.publishEvent(id, usageTurn(id, 50))
	deliver(false)
	c.publishEvent(id, usageBoundary(id))
	c.publishEvent(id, usageTurn(id, 50))
	deliver(true)
	c.publishEvent(id, usageBoundary(id))
	c.contextWarning = 0
	c.publishEvent(id, usageTurn(id, 50))
	deliver(false)
	pending, err := inboxdb.New(f.pool).Pending(t.Context(), id)
	a.NoError(err)
	a.Len(pending, 0)
}

// An agent that keeps working past a warning is told again after each further
// tenth of the window, and a compaction starts the count over.
func TestContextWarningRepeatsAsThePromptGrows(t *testing.T) {
	a := assert.NewAborting(t)
	f, id := usageFixture(t)
	c := f.ctrl
	c.contextWarning = 0.5
	source := c.toolNoticesFor(id)
	// usageTurn's prompt is 30 tokens above its input, in a window of 100.
	step := func(input int64, want string, repeat bool) {
		t.Helper()
		c.publishEvent(id, usageTurn(id, input))
		text, finish := source(t.Context(), 2048)
		if finish != nil {
			finish(true)
		}
		if want == "" {
			a.Eq("", text)
			return
		}
		a.StrContains(text, "Your context is "+want+"% full")
		a.Eq(repeat, strings.Contains(text, "You were already warned at"))
	}
	step(20, "50.0", false)
	step(29, "", false)
	step(32, "62.0", true)
	step(41, "", false) // ten points past the first warning, nine past the second
	step(42, "72.0", true)
	c.publishEvent(id, usageBoundary(id))
	step(25, "55.0", false)
	step(34, "", false)
}

func TestContextWarningClearDropsQueuedUsage(t *testing.T) {
	a := assert.NewAborting(t)
	f, id := usageFixture(t)
	c := f.ctrl
	c.contextWarning = 0.8
	source := c.toolNoticesFor(id)
	deliver := func() string {
		text, finish := source(t.Context(), 2048)
		if finish != nil {
			finish(true)
		}
		return text
	}
	c.queueToolNotice(id, inject.KindPins, "pin-before")
	c.publishEvent(id, usageTurn(id, 55))
	var warned bool
	a.NoError(f.pool.QueryRow(t.Context(), `SELECT context_warned FROM conversations.child WHERE child_id=$1`, id).Scan(&warned))
	a.True(warned, "old-root sample must have crossed the threshold")
	c.queueToolNotice(id, inject.KindPins, "pin-after")
	boundary := usageBoundary(id)
	boundary.GetCompactionBoundary().Trigger = "clear"
	c.publishEvent(id, boundary)
	a.True(boundary.Ordinal != nil, "clear boundary must have been appended")
	text := deliver()
	a.False(strings.Contains(text, "Your context is"), "stale old-root warning: %s", text)
	a.True(strings.Contains(text, "pin-before") && strings.Index(text, "pin-before") < strings.Index(text, "pin-after"), "pins must survive in order: %s", text)
	c.publishEvent(id, usageTurn(id, 60))
	c.publishEvent(id, usageTurn(id, 61))
	text = deliver()
	a.StrContains(text, "Your context is 90.0% full")
	a.Eq(1, strings.Count(text, "Your context is"))
	a.Eq("", deliver())
}

func TestContextWarningBoundaryPreservesDurableFence(t *testing.T) {
	for _, name := range []string{"already-clear", "foreign-owner", "update-error"} {
		t.Run(name, func(t *testing.T) {
			a := assert.NewAborting(t)
			f, id := usageFixture(t)
			c := f.ctrl
			c.contextWarning = 0.8
			c.publishEvent(id, usageTurn(id, 55))
			warned := func() bool {
				var bit bool
				a.NoError(f.pool.QueryRow(t.Context(), `SELECT context_warned FROM conversations.child WHERE child_id=$1`, id).Scan(&bit))
				return bit
			}
			a.True(warned())
			switch name {
			case "already-clear":
				_, err := f.pool.Exec(t.Context(), `UPDATE conversations.child SET context_warned=false WHERE child_id=$1`, id)
				a.NoError(err)
			case "foreign-owner":
				_, err := f.pool.Exec(t.Context(), `UPDATE conversations.child SET daemon_id='another-daemon' WHERE child_id=$1`, id)
				a.NoError(err)
			case "update-error":
				// Reject only the flag write; the disposable fixture can still append a boundary.
				_, err := f.pool.Exec(t.Context(), `ALTER TABLE conversations.child ADD CHECK (context_warned) NOT VALID`)
				a.NoError(err)
			}
			boundary := usageBoundary(id)
			c.publishEvent(id, boundary)
			a.True(boundary.Ordinal != nil)
			a.Eq(name != "already-clear", warned())
			source := c.toolNoticesFor(id)
			check := func(want bool) {
				text, finish := source(t.Context(), 2048)
				if finish != nil {
					finish(true)
				}
				a.Eq(want, strings.Contains(text, "Your context is 90.0% full"))
				if !want {
					a.Eq("", text)
				}
			}
			check(false) // local stale text is dropped even when no flag write landed
			c.publishEvent(id, usageTurn(id, 60))
			check(name == "already-clear") // no bypass of the durable conditional write
		})
	}
}

func TestClaudeClearResetsContextWarning(t *testing.T) {
	a := assert.NewAborting(t)
	f, id := usageFixture(t)
	c := f.ctrl
	c.contextWarning = 0.8
	const oldID = "7bd6b824-5b45-455f-95f7-36f7b34fc7aa"
	const newID = "ec3af0b5-dc54-49e9-8b61-addfeb680cbb"
	sink, onMeta, _ := c.childHooks(id)
	onMeta(child.SnifferMetadata{SessionID: oldID})
	readRow := func() (string, bool) {
		var sid string
		var warned bool
		a.NoError(f.pool.QueryRow(t.Context(), `SELECT session_id,context_warned FROM conversations.child WHERE child_id=$1`, id).Scan(&sid, &warned))
		return sid, warned
	}
	// Run the real MCP decoration and SSE settlement without starting a server
	// or making the next result race the stdout hook.
	nextTool := func() string {
		var posts mcpBashPosts
		decorate := posts.noticeDecorator(id, c.toolNoticesFor(id), nil)
		recorder := httptest.NewRecorder()
		posts.serve(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			result := &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "ordinary result"}}}
			decorate(t.Context(), &mcp.CallToolRequest{Extra: &mcp.RequestExtra{Header: r.Header}}, result)
			payload, err := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": 1, "result": result})
			a.NoError(err)
			_, err = w.Write([]byte("data: " + string(payload) + "\n\n"))
			a.NoError(err)
			a.NoError(http.NewResponseController(w).Flush())
		}), recorder, httptest.NewRequest(http.MethodPost, "/", nil), id, time.Now(), true)
		return recorder.Body.String()
	}
	c.queueToolNotice(id, inject.KindPins, "pin-before")
	sink(usageTurn(id, 55))
	c.queueToolNotice(id, inject.KindPins, "pin-after")
	sid, warned := readRow()
	a.Eq(oldID, sid)
	a.True(warned, "old-root sample must set the durable bit")
	handled, err := c.handleSlashCommand(t.Context(), inbox.Inbound{ChildID: id, Mode: inbox.ModePrompt, Text: "/clear"})
	a.NoError(err)
	a.False(handled, "Claude clear is forwarded as a prompt")
	onMeta(child.SnifferMetadata{SessionID: oldID})
	sid, warned = readRow()
	a.Eq(oldID, sid)
	a.True(warned, "admission or an unchanged ID must not reset the warning")
	text, finish := c.toolNoticesFor(id)(t.Context(), 2048)
	if finish != nil {
		finish(false) // leave the old notice pending, as if delivery failed
	}
	a.StrContains(text, "Your context is 85.0% full", "admission alone must not discard the local warning")
	onMeta(child.SnifferMetadata{SessionID: newID}) // trusted stdout hook for system/init
	sid, warned = readRow()
	a.Eq(newID, sid)
	if warned {
		t.Error("clear adoption left context_warned set")
	}
	result := nextTool()
	if strings.Contains(result, "Your context is") {
		t.Errorf("stale old-root warning reached the next MCP result: %s", result)
	}
	a.True(strings.Contains(result, "pin-before") && strings.Index(result, "pin-before") < strings.Index(result, "pin-after"), "pins must survive in order: %s", result)
	sink(usageTurn(id, 60))
	onMeta(child.SnifferMetadata{SessionID: newID}) // duplicate init must not rearm dedup
	sink(usageTurn(id, 61))
	result = nextTool()
	if !strings.Contains(result, "Your context is 90.0% full") || strings.Count(result, "Your context is") != 1 {
		t.Errorf("want exactly one fresh warning on the new root: %s", result)
	}
	a.False(strings.Contains(nextTool(), "Your context is"))
	var boundaries int
	a.NoError(f.pool.QueryRow(t.Context(), `SELECT count(*) FROM conversations.event_log WHERE child_id=$1 AND type='compaction_boundary'`, id).Scan(&boundaries))
	a.Eq(0, boundaries, "Claude clear must not manufacture a compaction boundary")
}

func TestClaudeClearPreservesDurableFence(t *testing.T) {
	for _, name := range []string{"adoption-error", "foreign-daemon", "foreign-owner", "other-launch", "closed"} {
		t.Run(name, func(t *testing.T) {
			a := assert.NewAborting(t)
			f, id := usageFixture(t)
			c := f.ctrl
			c.contextWarning = 0.8
			const oldID, newID = "old-claude-session", "new-claude-session"
			sink, onMeta, _ := c.childHooks(id)
			onMeta(child.SnifferMetadata{SessionID: oldID})
			sink(usageTurn(id, 55))
			var err error
			switch name {
			case "adoption-error":
				// Reject the session change but allow a standalone bit update: a failed
				// adoption must not make the old durable dedup cycle look reset.
				_, err = f.pool.Exec(t.Context(), `ALTER TABLE conversations.child ADD CHECK (session_id <> 'new-claude-session')`)
			case "foreign-daemon":
				_, err = f.pool.Exec(t.Context(), `UPDATE conversations.child SET daemon_id='another-daemon' WHERE child_id=$1`, id)
			case "foreign-owner":
				_, err = f.pool.Exec(t.Context(), `UPDATE conversations.child SET owner_user_id=NULL WHERE child_id=$1`, id)
			case "other-launch":
				_, err = f.pool.Exec(t.Context(), `UPDATE conversations.child SET labels=labels || '{"rafiki/daraja-notice-launch":"another-launch"}'::jsonb WHERE child_id=$1`, id)
			case "closed":
				_, err = f.pool.Exec(t.Context(), `UPDATE conversations.child SET closed_at=now() WHERE child_id=$1`, id)
			}
			a.NoError(err)
			handled, err := c.handleSlashCommand(t.Context(), inbox.Inbound{ChildID: id, Mode: inbox.ModePrompt, Text: "/clear"})
			a.NoError(err)
			a.False(handled)
			onMeta(child.SnifferMetadata{SessionID: newID})
			a.Eq(newID, mustSnapshot(t, c, id).SessionID, "a rejected write does not undo the runtime clear")
			var sid string
			var warned bool
			a.NoError(f.pool.QueryRow(t.Context(), `SELECT session_id,context_warned FROM conversations.child WHERE child_id=$1`, id).Scan(&sid, &warned))
			a.Eq(oldID, sid)
			a.True(warned)
			sink(usageTurn(id, 60))
			text, finish := c.toolNoticesFor(id)(t.Context(), 2048)
			if finish != nil {
				finish(true)
			}
			a.Eq("", text, "discard old local text without synthesizing a new durable dedup cycle")
		})
	}
}

func TestAdaptiveContextWarning(t *testing.T) {
	c := assert.NewCollecting(t)
	t.Setenv(paths.ContextWarning, "")
	t.Setenv(paths.ContextWarningMinTokens, "")
	warning, floor := resolveContextWarning(), resolveContextWarningMinTokens()
	c.Eq(400_000, floor)
	for _, tt := range []struct {
		window int
		want   float64
	}{
		{128_000, 102_400}, {256_000, 204_800}, {512_000, 400_000}, {768_000, 400_000}, {1_000_000, 500_000},
	} {
		c.Eq(tt.want, contextWarningThreshold(warning, tt.window, floor), "window %d", tt.window)
	}
	t.Setenv(paths.ContextWarningMinTokens, "300000")
	c.Eq(300_000.0, contextWarningThreshold(warning, 512_000, resolveContextWarningMinTokens()))
	t.Setenv(paths.ContextWarningMinTokens, "-10")
	c.Eq(400_000, resolveContextWarningMinTokens())
	t.Setenv(paths.ContextWarning, "0.65")
	c.Eq(166_400.0, contextWarningThreshold(resolveContextWarning(), 256_000, floor))
	t.Setenv(paths.ContextWarning, "0")
	c.Eq(0.0, resolveContextWarning())
}

// TestContextWarningLevelShared pins the one level calculation that both
// contextWarningSample and ContextBreakdown use.
func TestContextWarningLevelShared(t *testing.T) {
	a := assert.NewAborting(t)
	t.Run("adaptive default", func(t *testing.T) {
		f := newFloorFixture(t)
		id, _ := f.addChild(t, nil)
		f.ctrl.contextWarning = adaptiveContextWarning
		snap := f.snapshot(t, id)
		level, window, ok := f.ctrl.contextWarningLevel(t.Context(), snap, id, -1)
		a.True(ok, "adaptive warning must be enabled")
		a.Eq(floorTestWindow, window, "window")
		a.Eq(500_000.0, level, "adaptive default level")
	})
	t.Run("child-set level", func(t *testing.T) {
		f := newFloorFixture(t)
		id, _ := f.addChild(t, func(s *childstore.Session) { s.ContextWarning = 0.6 })
		f.ctrl.contextWarning = adaptiveContextWarning
		snap := f.snapshot(t, id)
		level, window, ok := f.ctrl.contextWarningLevel(t.Context(), snap, id, -1)
		a.True(ok, "child-level warning must be enabled")
		a.Eq(floorTestWindow, window, "window")
		a.Eq(600_000.0, level, "the child's own level")
	})
	t.Run("off even with a child level", func(t *testing.T) {
		f := newFloorFixture(t)
		id, _ := f.addChild(t, func(s *childstore.Session) { s.ContextWarning = 0.6 })
		f.ctrl.contextWarning = 0
		snap := f.snapshot(t, id)
		level, window, ok := f.ctrl.contextWarningLevel(t.Context(), snap, id, -1)
		a.False(ok, "c.contextWarning == 0 must turn the warning off even with a child level")
		a.Eq(0.0, level, "off level")
		a.Eq(0, window, "off window")
	})
	t.Run("unknown window", func(t *testing.T) {
		f := newFloorFixture(t)
		id, _ := f.addChild(t, func(s *childstore.Session) {
			s.Provider = "anthropic"
			s.Model = "no-such-model"
		})
		f.ctrl.contextWarning = adaptiveContextWarning
		snap := f.snapshot(t, id)
		level, window, ok := f.ctrl.contextWarningLevel(t.Context(), snap, id, -1)
		a.False(ok, "an unknown window has no warning level")
		a.Eq(0.0, level, "unknown window level")
		a.Eq(0, window, "unknown window")
	})
	t.Run("raised after compaction", func(t *testing.T) {
		f := newFloorFixture(t)
		id, convID := f.addChild(t, nil)
		f.ctrl.contextWarning = adaptiveContextWarning
		at := time.Now().Add(-time.Hour)
		f.insertOp(t, id, "done", "handover", at)
		insertFloorTurn(t, f.pool, convID, "complete", int64Ptr(560_000), int64Ptr(0), int64Ptr(0), at.Add(time.Minute))
		snap := f.snapshot(t, id)
		level, window, ok := f.ctrl.contextWarningLevel(t.Context(), snap, id, -1)
		a.True(ok, "raised warning must be enabled")
		a.Eq(floorTestWindow, window, "window")
		a.Eq(710_000.0, level, "compaction floor raises the level")
		below, _, ok := f.ctrl.contextWarningLevel(t.Context(), snap, id, 499_999)
		a.True(ok, "below base remains enabled")
		a.Eq(500_000.0, below, "a prompt below the base level does not query the floor")
	})
}

func TestContextWarningSampleUsesTheChildLevel(t *testing.T) {
	a := assert.NewAborting(t)
	f := newFloorFixture(t)
	id, _ := f.addChild(t, func(s *childstore.Session) { s.ContextWarning = 0.6 })
	f.ctrl.contextWarning = adaptiveContextWarning
	n, w := f.ctrl.contextWarningSample(id, usageTokensEvent(id, 599_999))
	a.Eq(int64(0), n)
	a.Eq(0, w)
	n, w = f.ctrl.contextWarningSample(id, usageTokensEvent(id, 600_000))
	a.Eq(int64(600_000), n)
	a.Eq(floorTestWindow, w)
}

func TestContextWarningSampleRaisesPastTheFloor(t *testing.T) {
	a := assert.NewAborting(t)
	f := newFloorFixture(t)
	id, convID := f.addChild(t, nil)
	f.ctrl.contextWarning = adaptiveContextWarning
	at := time.Now().Add(-time.Hour)
	f.insertOp(t, id, "done", "handover", at)
	insertFloorTurn(t, f.pool, convID, "complete", int64Ptr(560_000), int64Ptr(0), int64Ptr(0), at.Add(time.Minute))
	n, w := f.ctrl.contextWarningSample(id, usageTokensEvent(id, 700_000))
	a.Eq(int64(0), n)
	a.Eq(0, w)
	n, w = f.ctrl.contextWarningSample(id, usageTokensEvent(id, 710_000))
	a.Eq(int64(710_000), n)
	a.Eq(floorTestWindow, w)
}

func TestContextWarningSampleDaemonSwitchWins(t *testing.T) {
	a := assert.NewAborting(t)
	f := newFloorFixture(t)
	id, _ := f.addChild(t, func(s *childstore.Session) { s.ContextWarning = 0.6 })
	f.ctrl.contextWarning = 0
	n, w := f.ctrl.contextWarningSample(id, usageTokensEvent(id, 600_000))
	a.Eq(int64(0), n)
	a.Eq(0, w)
}

func TestContextWarningSampleLookupErrorStillWarns(t *testing.T) {
	a := assert.NewAborting(t)
	f := newFloorFixture(t)
	id, _ := f.addChild(t, func(s *childstore.Session) { s.ContextWarning = 0.6 })
	f.ctrl.contextWarning = adaptiveContextWarning
	f.ctrl.pool = closedPool(t)
	n, w := f.ctrl.contextWarningSample(id, usageTokensEvent(id, 700_000))
	a.Eq(int64(700_000), n)
	a.Eq(floorTestWindow, w)
}

func TestContextWarningSampleOperationWithNoCallsUsesTheBaseLevel(t *testing.T) {
	a := assert.NewAborting(t)
	f := newFloorFixture(t)
	id, _ := f.addChild(t, func(s *childstore.Session) { s.ContextWarning = 0.6 })
	f.ctrl.contextWarning = adaptiveContextWarning
	f.insertOp(t, id, "done", "handover", time.Now().Add(-time.Hour))
	n, w := f.ctrl.contextWarningSample(id, usageTokensEvent(id, 599_999))
	a.Eq(int64(0), n)
	a.Eq(0, w)
	n, w = f.ctrl.contextWarningSample(id, usageTokensEvent(id, 600_000))
	a.Eq(int64(600_000), n)
	a.Eq(floorTestWindow, w)
}

func TestContextWarningSampleLevelBelowTheFloorDoesNotLoop(t *testing.T) {
	a := assert.NewAborting(t)
	f := newFloorFixture(t)
	id, convID := f.addChild(t, func(s *childstore.Session) { s.ContextWarning = 0.3 })
	f.ctrl.contextWarning = adaptiveContextWarning
	at := time.Now().Add(-time.Hour)
	f.insertOp(t, id, "done", "handover", at)
	insertFloorTurn(t, f.pool, convID, "complete", int64Ptr(500_000), int64Ptr(0), int64Ptr(0), at.Add(time.Minute))
	n, w := f.ctrl.contextWarningSample(id, usageTokensEvent(id, 550_000))
	a.Eq(int64(0), n)
	a.Eq(0, w)
	n, w = f.ctrl.contextWarningSample(id, usageTokensEvent(id, 650_000))
	a.Eq(int64(650_000), n)
	a.Eq(floorTestWindow, w)
}

func TestContextWarningLevelSurvivesResume(t *testing.T) {
	a := assert.NewAborting(t)
	ctrl := newTestController(t)
	const childID = "c_context_warning_resume"
	seedExitedFundiChild(t, ctrl, childID, "", nil)
	a.NoError(ctrl.st.Update(childID, func(s *childstore.Session) { s.ContextWarning = 0.7 }))
	a.Eq(0.7, mustSnapshot(t, ctrl, childID).ContextWarning, "stored level")
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	_, err := ctrl.Resume(ctx, childID, "")
	a.NoError(err, "resume")
	a.Eq(0.7, mustSnapshot(t, ctrl, childID).ContextWarning, "the resumed live snapshot must keep the stored context warning level")
}

func TestContextWarningAfterAppendUsesTheFloorNotice(t *testing.T) {
	a := assert.NewAborting(t)
	f := newFloorFixture(t)
	id, convID := f.addChild(t, nil)
	at := time.Now().Add(-time.Hour)
	f.insertOp(t, id, "done", strings.Repeat("h", 8_000), at)
	insertFloorTurn(t, f.pool, convID, "complete", int64Ptr(100_000), int64Ptr(0), int64Ptr(0), at.Add(time.Minute))
	insertFloorTurn(t, f.pool, convID, "complete", int64Ptr(110_000), int64Ptr(0), int64Ptr(0), at.Add(2*time.Minute))
	f.ctrl.contextWarningAfterAppend(id, &rafikiv1.Event{ChildId: id, Ts: timestamppb.Now()}, 150_000, floorTestWindow, nil)
	text, finish := f.ctrl.toolNoticesFor(id)(t.Context(), 4096)
	if finish != nil {
		finish(true)
	}
	a.StrContains(text, "Your context is 15.0% full (150000 of 1000000 tokens). ")
	a.StrContains(text, "Your last compaction left you at 10% (100000 tokens). After it your prompt grew 50000 tokens over 2 calls; the hand-over was about 2000 tokens. Compacting again frees at most 50000 tokens. Write the next hand-over for the current step only and begin from it without re-reading. Compact again only if it will free meaningful space.")
	a.False(strings.Contains(text, "Use compact with a handover at the first safe checkpoint"), "standard notice leaked: %s", text)
}

func TestContextWarningAfterAppendFallsBackToTheStandardNotice(t *testing.T) {
	a := assert.NewAborting(t)
	f := newFloorFixture(t)
	id, _ := f.addChild(t, nil)
	_, err := f.pool.Exec(t.Context(), `ALTER TABLE conversations.child_compaction RENAME TO child_compaction_lookup_failure`)
	a.NoError(err)
	defer func() {
		_, _ = f.pool.Exec(context.Background(), `ALTER TABLE conversations.child_compaction_lookup_failure RENAME TO child_compaction`)
	}()
	f.ctrl.contextWarningAfterAppend(id, &rafikiv1.Event{ChildId: id, Ts: timestamppb.Now()}, 500_000, floorTestWindow, nil)
	text, finish := f.ctrl.toolNoticesFor(id)(t.Context(), 4096)
	if finish != nil {
		finish(true)
	}
	a.StrContains(text, "Your context is 50.0% full (500000 of 1000000 tokens). ")
	a.StrContains(text, "Use compact with a handover at the first safe checkpoint")
	a.False(strings.Contains(text, "Your last compaction left you at"), "floor notice leaked: %s", text)
}

// TestContextUsageAfterAppendFallsBackToTheStandardNotice runs the pinned
// fallback body under the verify pattern, which its own name does not match.
func TestContextUsageAfterAppendFallsBackToTheStandardNotice(t *testing.T) {
	t.Run("standard-notice", TestContextWarningAfterAppendFallsBackToTheStandardNotice)
}

func TestTopLevelAgentLaunch(t *testing.T) {
	c := assert.NewCollecting(t)
	root := protocol.SpawnRequest{}
	nested := protocol.SpawnRequest{ParentChildID: "c_parent"}
	c.True(topLevelAgentLaunch(root, nil), "new root")
	c.False(topLevelAgentLaunch(nested, nil), "new descendant")
	c.True(topLevelAgentLaunch(root, &childstore.Snapshot{}), "resumed root")
	c.False(topLevelAgentLaunch(root, &childstore.Snapshot{Labels: map[string]string{childstore.LabelParent: "c_parent"}}), "resumed descendant must not be promoted when the rebuilt request lacks the parent")
}
