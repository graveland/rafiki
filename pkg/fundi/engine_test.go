package fundi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/protobuf/proto"

	"go.graveland.dev/rafiki/pkg/compactops"
	"go.graveland.dev/rafiki/pkg/conv"
	"go.graveland.dev/rafiki/pkg/eventconv"
	"go.graveland.dev/rafiki/pkg/fundi/tools"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/inject"
	"go.graveland.dev/rafiki/pkg/llm"
	"go.graveland.dev/rafiki/pkg/msg"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/routing"

	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/toolmeta"
)

// sampleEndTurn is the plain end_turn companion to emit_test.go's sampleResp:
// together they script a two-iteration tool-use loop (tool_use, then done).
const sampleEndTurn = `{
 "id":"msg_2","type":"message","role":"assistant","model":"claude-x",
 "stop_reason":"end_turn",
 "content":[{"type":"text","text":"done"}],
 "usage":{"input_tokens":4,"output_tokens":2,"cache_read_input_tokens":0,"cache_creation_input_tokens":0}}`

// syncBuffer is a bytes.Buffer safe for the cross-goroutine writes Frontend.Emit
// performs from the engine's turn goroutine while the test reads the output.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// scriptedSender writes bodies (pretty-printed JSON anthropic.Message values)
// as one ndjson file and loads it through LoadFakeSender, so the production
// replay seam is exercised by every engine test.
func scriptedSender(t *testing.T, bodies ...string) llm.Sender {
	t.Helper()
	c := assert.NewAborting(t)
	var lines []string
	for _, b := range bodies {
		var compact bytes.Buffer
		c.NoError(json.Compact(&compact, []byte(b)), "compact scripted body")
		lines = append(lines, compact.String())
	}
	path := filepath.Join(t.TempDir(), "turns.ndjson")
	c.NoError(os.WriteFile(path, []byte(strings.Join(lines, "\n")+"\n"), 0o600), "write scripted turns")
	s, err := LoadFakeSender(path)
	c.NoError(err, "LoadFakeSender")
	return s
}

// fakeToolSet is a minimal agentloop.ToolSet standing in for the real registry
// (Task 8): one no-schema definition per key, name-sorted for cache stability.
type fakeToolSet map[string]func(ctx context.Context, in json.RawMessage) (string, error)

func (ts fakeToolSet) Definitions() []msg.ToolDef {
	names := make([]string, 0, len(ts))
	for n := range ts {
		names = append(names, n)
	}
	sort.Strings(names)
	defs := make([]msg.ToolDef, 0, len(names))
	for _, n := range names {
		defs = append(defs, msg.ToolDef{Name: n, InputSchema: json.RawMessage(`{"type":"object"}`)})
	}
	return defs
}

func (ts fakeToolSet) Execute(ctx context.Context, name string, in json.RawMessage) (toolmeta.Result, error) {
	fn, ok := ts[name]
	if !ok {
		return toolmeta.Result{}, fmt.Errorf("unknown tool %q", name)
	}
	out, err := fn(ctx, in)
	return toolmeta.Result{Text: out}, err
}

// frameTypes parses ndjson frames and returns their "type" fields in order.
func frameTypes(t *testing.T, out string) []string {
	t.Helper()
	var types []string
	for _, l := range strings.Split(strings.TrimSpace(out), "\n") {
		if l == "" {
			continue
		}
		var f struct {
			Type string `json:"type"`
		}
		assert.NewAborting(t).NoError(json.Unmarshal([]byte(l), &f), "bad frame %q", l)
		types = append(types, f.Type)
	}
	return types
}

// assertFrameTypesCollapsed compares frame types with consecutive duplicates
// collapsed, for a sequence whose repeat count is a flush cadence rather than a
// property of the turn.
func assertFrameTypesCollapsed(t *testing.T, out string, want []string) {
	t.Helper()
	got := collapseRepeats(frameTypes(t, out))
	assert.NewAborting(t).Eq(strings.Join(want, ","), strings.Join(got, ","), "frame sequence (repeats collapsed):\n got %v\nwant %v", got, want)
}

func collapseRepeats(types []string) []string {
	out := make([]string, 0, len(types))
	for i, typ := range types {
		if i > 0 && typ == types[i-1] {
			continue
		}
		out = append(out, typ)
	}
	return out
}

func assertFrameTypes(t *testing.T, out string, want []string) {
	t.Helper()
	got := frameTypes(t, out)
	assert.NewAborting(t).Eq(strings.Join(want, ","), strings.Join(got, ","), "frame sequence:\n got %v\nwant %v", got, want)
}

// assertFrameTypesUpdatesCollapsed compares frame types with consecutive
// message_update entries collapsed to one, for a streamed turn whose update
// count is a flush cadence (streamFlushInterval plus StreamEnd's final flush)
// rather than a property of the turn. Every other frame type is asserted
// exactly, so a duplicated message_start or message_end still fails, and a turn
// that emitted NO message_update still fails.
func assertFrameTypesUpdatesCollapsed(t *testing.T, out string, want []string) {
	t.Helper()
	got := collapseStreamUpdates(frameTypes(t, out))
	assert.NewAborting(t).Eq(strings.Join(want, ","), strings.Join(got, ","), "frame sequence (message_update repeats collapsed):\n got %v\nwant %v", got, want)
}

// collapseStreamUpdates collapses ONLY consecutive message_update entries,
// leaving every other frame type exactly as it was emitted.
func collapseStreamUpdates(types []string) []string {
	out := make([]string, 0, len(types))
	for i, typ := range types {
		if i > 0 && typ == "message_update" && types[i-1] == "message_update" {
			continue
		}
		out = append(out, typ)
	}
	return out
}

// newTestEngine builds an engine over a store-less (in-memory) rafiki
// conversation driven by a scripted sender.
func newTestEngine(t *testing.T, ts fakeToolSet, bodies ...string) (*Engine, *syncBuffer) {
	t.Helper()
	return newTestEngineWithSender(t, ts, scriptedSender(t, bodies...))
}

// newTestEngineWithSender is newTestEngine's building block for tests that
// need a Sender other than a plain scripted replay — e.g. one that pauses a
// specific call to pin down timing that a scripted-body-only test can't
// control deterministically.
func newTestEngineWithSender(t *testing.T, ts fakeToolSet, sender llm.Sender) (*Engine, *syncBuffer) {
	t.Helper()
	c := assert.NewAborting(t)
	silenceSlog(t) // the engine logs turn lifecycle at info; keep test output pristine
	client, err := llm.NewClient(
		llm.WithProviderSender("anthropic", sender),
		llm.WithDefaultModel("claude-x"))
	c.NoError(err)
	out := &syncBuffer{}
	fe := NewFrontend(strings.NewReader(""), out, nil)
	eng, err := NewEngine(EngineConfig{
		Client:   client,
		Tools:    ts,
		Provider: "anthropic",
		ModelID:  "claude-x",
		Name:     "w1",
		ConvOpts: []llm.ConvOption{llm.NewConversation("", "agent")},
	}, fe)
	c.NoError(err)
	eng.Start() // open the worker gate; the harness has no boot-time work
	fe.handler = eng
	return eng, out
}

// newTestEngineWithConfig is newTestEngineWithSender's building block for
// tests that need an EngineConfig field neither of the other two helpers
// expose (OnTurnEnded, MaxCost). extra is applied to the config after every
// other field is set, so it can only add, never has to fight a default.
func newTestEngineWithConfig(t *testing.T, ts fakeToolSet, sender llm.Sender, extra func(*EngineConfig)) (*Engine, *syncBuffer) {
	t.Helper()
	eng, out := newUnstartedTestEngine(t, ts, sender, extra)
	eng.Start() // open the worker gate; the harness has no boot-time work
	return eng, out
}

// newUnstartedTestEngine is for a test that inspects the queue: the worker
// takes nothing from it until Start.
func newUnstartedTestEngine(t *testing.T, ts fakeToolSet, sender llm.Sender, extra func(*EngineConfig)) (*Engine, *syncBuffer) {
	t.Helper()
	c := assert.NewAborting(t)
	silenceSlog(t)
	client, err := llm.NewClient(
		llm.WithProviderSender("anthropic", sender),
		llm.WithDefaultModel("claude-x"))
	c.NoError(err)
	out := &syncBuffer{}
	fe := NewFrontend(strings.NewReader(""), out, nil)
	cfg := EngineConfig{
		Client:   client,
		Tools:    ts,
		Provider: "anthropic",
		ModelID:  "claude-x",
		Name:     "w1",
		ConvOpts: []llm.ConvOption{llm.NewConversation("", "agent")},
	}
	if extra != nil {
		extra(&cfg)
	}
	eng, err := NewEngine(cfg, fe)
	c.NoError(err)
	fe.handler = eng
	return eng, out
}

func TestOnTurnEndedReportsCleanCompletion(t *testing.T) {
	var got []TurnOutcome
	ts := fakeToolSet{"bash": func(ctx context.Context, in json.RawMessage) (string, error) {
		return "file.txt", nil
	}}
	eng, _ := newTestEngineWithConfig(t, ts, scriptedSender(t, sampleResp, sampleEndTurn), func(cfg *EngineConfig) {
		cfg.OnTurnEnded = func(o TurnOutcome) { got = append(got, o) }
	})

	eng.HandlePrompt("go")
	eng.Wait()

	assert.NewAborting(t).Len(got, 1, "OnTurnEnded fired %d times, want 1", len(got))
	if !got[0].Clean || got[0].LimitReason != "" || got[0].Err != nil {
		t.Errorf("outcome = %+v, want Clean with nothing else set", got[0])
	}
}

func TestOnTurnEndedReportsGuardrailReason(t *testing.T) {
	var got []TurnOutcome
	ts := fakeToolSet{"bash": func(ctx context.Context, in json.RawMessage) (string, error) {
		return "file.txt", nil
	}}
	eng, _ := newTestEngineWithConfig(t, ts, scriptedSender(t, sampleResp, sampleEndTurn), func(cfg *EngineConfig) {
		cfg.MaxCost = 0.0001
		cfg.OnTurnEnded = func(o TurnOutcome) { got = append(got, o) }
	})

	eng.HandlePrompt("go")
	eng.Wait()

	// The fake client prices every reply at zero (no catalog), so a real
	// MaxCost cannot fire here — this only confirms the field survives
	// construction and a clean turn still reports Clean. The actual
	// threshold decision is TestCostGuardrailFiresAtOrOverBudget, below.
	assert.NewAborting(t).False(len(got) != 1 || !got[0].Clean, "outcome = %+v, want a clean completion (fake client prices at zero)", got)
}

func TestCostGuardrailFiresAtOrOverBudget(t *testing.T) {
	for _, tc := range []struct {
		name         string
		runningTotal float64
		maxCost      float64
		wantStop     bool
	}{
		{"under budget", 1.0, 5.0, false},
		{"exactly at budget", 5.0, 5.0, true},
		{"over budget", 6.0, 5.0, true},
		{"unlimited (zero)", 1000.0, 0, false},
		{"unlimited (negative)", 1000.0, -1, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewCollecting(t)
			stop, reason := costGuardrail(tc.runningTotal, tc.maxCost)
			c.Eq(tc.wantStop, stop, "costGuardrail(%v, %v) stop = %v, want", tc.runningTotal, tc.maxCost, stop)
			c.False(stop && !strings.Contains(reason, "cost budget"), "reason = %q, want it to name the cost budget", reason)
		})
	}
}

func TestEventsShouldStopIsWiredFromMaxCost(t *testing.T) {
	c := assert.NewCollecting(t)
	ts := fakeToolSet{}
	eng, _ := newTestEngineWithConfig(t, ts, scriptedSender(t, sampleEndTurn), func(cfg *EngineConfig) {
		cfg.MaxCost = 5.0
	})
	ev, sendOpts := eng.events()
	_ = sendOpts
	c.Require().NotNil(ev.ShouldStop, "ShouldStop is nil; MaxCost can never be enforced")
	// No OnTurn has fired yet, so the running total is 0 — under any positive budget.
	stop, reason := ev.ShouldStop()
	c.False(stop, "ShouldStop fired with no usage recorded yet: stop=%v reason=%q", stop, reason)
}

func TestOnTurnEndedReportsRealError(t *testing.T) {
	var got []TurnOutcome
	ts := fakeToolSet{"bash": func(ctx context.Context, in json.RawMessage) (string, error) {
		return "file.txt", nil
	}}
	// Only one scripted body: the loop's second Continue call finds the fake
	// sender exhausted and fails the turn outright — the same pattern
	// TestEngineEmitsAgentErrorOnLoopFailure already uses for a real (not
	// aborted) turn failure.
	eng, _ := newTestEngineWithConfig(t, ts, scriptedSender(t, sampleResp), func(cfg *EngineConfig) {
		cfg.OnTurnEnded = func(o TurnOutcome) { got = append(got, o) }
	})

	eng.HandlePrompt("go")
	eng.Wait()

	assert.NewAborting(t).False(len(got) != 1 || got[0].Clean, "outcome = %+v, want a non-clean error outcome", got)
	if got[0].Err == nil || !strings.Contains(got[0].Err.Error(), "scripted turns exhausted") {
		t.Errorf("Err = %v, want it to wrap the fake sender's exhaustion error", got[0].Err)
	}
}

// blockingSender wraps a Sender and pauses its Nth call until the test
// releases it. It exists to land a steer strictly after the agent loop's
// FINAL PendingUser poll but before agentloop.Run returns — a window a
// blocked tool can't reach, because PendingUser drains whatever is in
// steerBuf at call time, so anything buffered before it fires is captured
// in-turn (via drainSteers), never orphaned. The last PendingUser poll of a
// turn runs synchronously immediately before the Continue call that follows
// it, so pausing that Continue call (here, via the underlying Sender) is the
// only deterministic way to hold the loop open in the "late" window.
type blockingSender struct {
	inner llm.Sender

	mu      sync.Mutex
	n       int
	blockAt int
	started chan struct{}
	release chan struct{}
}

func (s *blockingSender) Send(ctx context.Context, req *msg.Request, opts msg.EncodeOptions) (*msg.Response, error) {
	s.gate()
	return s.inner.Send(ctx, req, opts)
}

func (s *blockingSender) Stream(ctx context.Context, req *msg.Request, opts msg.EncodeOptions) (msg.StreamDecoder, error) {
	s.gate()
	return s.inner.Stream(ctx, req, opts)
}

// gate parks the call it is asked about. A test drives one path at a time
// (fundi always attaches a stream handler, so that path is Stream), which is
// what keeps the counter meaning "the n-th request".
func (s *blockingSender) gate() {
	s.mu.Lock()
	s.n++
	hit := s.n == s.blockAt
	s.mu.Unlock()
	if hit {
		close(s.started)
		<-s.release
	}
}

// userMessageTexts returns, in order, the Content of every user-role
// message_start frame — the prompts/steers a run actually echoed to the TUI.
func userMessageTexts(t *testing.T, out string) []string {
	t.Helper()
	c := assert.NewAborting(t)
	var texts []string
	for _, l := range strings.Split(strings.TrimSpace(out), "\n") {
		if l == "" {
			continue
		}
		var f struct {
			Type    string `json:"type"`
			Message struct {
				Role    string          `json:"role"`
				Content json.RawMessage `json:"content"`
			} `json:"message"`
		}
		c.NoError(json.Unmarshal([]byte(l), &f), "bad frame %q", l)
		if f.Type != "message_start" || f.Message.Role != "user" {
			continue
		}
		var text string
		c.NoError(json.Unmarshal(f.Message.Content, &text), "user message_start content not a string: %q", l)
		texts = append(texts, text)
	}
	return texts
}

func TestEngineRunsScriptedTurn(t *testing.T) {
	c := assert.NewAborting(t)
	ts := fakeToolSet{"bash": func(ctx context.Context, in json.RawMessage) (string, error) {
		return "file.txt", nil
	}}
	eng, out := newTestEngine(t, ts, sampleResp, sampleEndTurn)

	eng.HandlePrompt("go")
	eng.Wait()

	assertFrameTypesUpdatesCollapsed(t, out.String(), []string{
		"message_start", "message_end", // user echo, before agent_start
		"agent_start",
		"message_start", "message_update", "message_end", // assistant turn 1 (tool_use)
		"tool_execution_start", "tool_execution_end",
		"message_start", "message_update", "message_end", // assistant turn 2 (end_turn)
		"agent_end", "agent_settled"})

	c.NotEq("", eng.State().SessionID, "State().SessionID is empty; the daemon sniffs it from get_state")
	c.Eq("claude-x", eng.State().ModelID, "State().ModelID")
	c.Eq("anthropic", eng.State().Provider, "State().Provider")
	c.Eq("w1", eng.State().SessionName, "State().SessionName")
}

// TestHandlePromptReturnsWhileTurnInFlight guards the single most important
// property of the Handler contract: Frontend.Run dispatches inbound frames
// synchronously in its reader loop, so a HandlePrompt that blocked for the
// duration of a turn would stop the loop from ever reading an "abort" frame.
func TestHandlePromptReturnsWhileTurnInFlight(t *testing.T) {
	c := assert.NewAborting(t)
	started := make(chan struct{})
	release := make(chan struct{})
	ts := fakeToolSet{"bash": func(ctx context.Context, in json.RawMessage) (string, error) {
		close(started)
		<-release
		return "file.txt", nil
	}}
	eng, out := newTestEngine(t, ts, sampleResp, sampleEndTurn, sampleEndTurn)

	eng.HandlePrompt("go")
	<-started // turn 1 is now parked inside the tool

	returned := make(chan struct{})
	go func() {
		eng.HandlePrompt("second")
		close(returned)
	}()
	select {
	case <-returned:
	case <-time.After(5 * time.Second):
		t.Fatal("HandlePrompt blocked while a turn was in flight; in-band abort would be broken")
	}

	close(release)
	eng.Wait()

	// Both turns ran, in order, each fully bracketed by agent_start/agent_settled.
	types := frameTypes(t, out.String())
	var settled, starts int
	for _, ty := range types {
		switch ty {
		case "agent_settled":
			settled++
		case "agent_start":
			starts++
		}
	}
	c.False(starts != 2 || settled != 2, "got %d agent_start / %d agent_settled, want 2/2: %v", starts, settled, types)
	c.Eq("agent_settled", types[len(types)-1], "last frame = %q, want agent_settled: %v", types[len(types)-1], types)
}

// TestEngineFoldsSteersArrivingDuringTheFinalCallIntoTheSameTurn covers the
// gap that used to make runTurn's orphaned-steer requeue reachable on every
// ordinary end_turn: agentloop.drive's end_turn branch did not poll
// PendingUser at all, so a steer buffered while the turn's LAST Continue call
// was already in flight had no boundary left to land on inside that turn —
// runTurn's tail could only requeue it as an entirely separate, later
// agent_start/agent_end bracket. Confirmed live against a real fundi
// conversation: a steer sent mid-reply (no further tool call in that turn)
// sat unread until the whole reply finished, then landed as what looked like
// a brand new prompt rather than a continuation.
//
// drive's end_turn branch now polls PendingUser too (matching tool_use and
// max_tokens), so this exact window — a steer buffered before that response
// is treated as final — is caught IN-TURN: the model's now-not-actually-final
// reply still renders, then the steer's echo, then one more Continue, all
// inside the SAME bracket.
func TestEngineFoldsSteersArrivingDuringTheFinalCallIntoTheSameTurn(t *testing.T) {
	ts := fakeToolSet{"bash": func(ctx context.Context, in json.RawMessage) (string, error) {
		return "file.txt", nil
	}}
	bs := &blockingSender{
		// Body 1: tool_use (the turn's only tool iteration; its PendingUser
		// poll fires here, before body 2 is requested, and finds steerBuf
		// empty). Body 2: end_turn, the call we pause -- both steers land
		// while it is still in flight. Body 3: end_turn, the genuinely final
		// reply once the steer has been folded in.
		inner:   scriptedSender(t, sampleResp, sampleEndTurn, sampleEndTurn),
		blockAt: 2,
		started: make(chan struct{}),
		release: make(chan struct{}),
	}
	eng, out := newTestEngineWithSender(t, ts, bs)

	eng.HandlePrompt("go")
	<-bs.started // body 2 (end_turn) is in flight; steers sent now arrive
	// before drive() has polled PendingUser for that response.

	eng.HandleSteer("line one")
	eng.HandleSteer("line two")
	close(bs.release)

	eng.Wait()

	// The count of message_update frames is a wall-clock cadence
	// (streamFlushInterval), not a property of the turn — and this test holds a
	// call open long enough for an extra flush to land under load. Collapse the
	// consecutive repeats: the SHAPE is what this test is about.
	assertFrameTypesCollapsed(t, out.String(), []string{
		"message_start", "message_end", // user echo: "go"
		"agent_start",
		"message_start", "message_update", "message_end", // assistant iter 1 (tool_use)
		"tool_execution_start", "tool_execution_end",
		"message_start", "message_update", "message_end", // assistant iter 2 (end_turn, no longer final)
		"message_start", "message_end", // user echo: "line one"
		"message_start", "message_end", // user echo: "line two"
		"message_start", "message_update", "message_end", // assistant iter 3 (end_turn, genuinely final)
		"agent_end", "agent_settled",
	})

	texts := userMessageTexts(t, out.String())
	want := []string{"go", "line one", "line two"}
	assert.NewAborting(t).EqDiff(want, texts, "user messages = %v, want %v -- both steers echoed inside the one turn, "+
		"not requeued as a separate one", texts, want)
}

// TestEngineEmitsAgentErrorOnLoopFailure covers the brief-mandated
// agent_error emission: when agentloop.Run fails outright (not via abort),
// the engine must emit an agent_error frame between the turn's last frame
// and agent_end rather than silently dropping the failure.
func TestEngineEmitsAgentErrorOnLoopFailure(t *testing.T) {
	c := assert.NewAborting(t)
	ts := fakeToolSet{"bash": func(ctx context.Context, in json.RawMessage) (string, error) {
		return "file.txt", nil
	}}
	// Only one scripted body (the tool_use turn): the loop's second Continue
	// call finds the fake sender exhausted and fails the turn outright.
	eng, out := newTestEngine(t, ts, sampleResp)

	eng.HandlePrompt("go")
	eng.Wait()

	assertFrameTypesUpdatesCollapsed(t, out.String(), []string{
		"message_start", "message_end", // user echo
		"agent_start",
		"message_start", "message_update", "message_end", // assistant turn 1 (tool_use)
		"tool_execution_start", "tool_execution_end",
		"agent_error",
		"agent_end", "agent_settled",
	})

	var errFrame struct {
		Type  string `json:"type"`
		Error string `json:"error"`
	}
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	c.NoError(json.Unmarshal([]byte(lines[len(lines)-3]), &errFrame), "parse agent_error frame")
	c.Eq("agent_error", errFrame.Type, "frame type")
	c.StrContains(errFrame.Error, "scripted turns exhausted", "agent_error.error")
}

// recordingSink captures the native events an engine publishes, so a test can
// assert on the durable plane the same turn drives. Engine runs its worker on
// one goroutine and every Publish lands before Wait returns, so tests read the
// slice without a lock after Wait.
type recordingSink struct{ events []*rafikiv1.Event }

func (s *recordingSink) Publish(ev *rafikiv1.Event) { s.events = append(s.events, ev) }

// TestEnginePublishesNativeErrorEventOnLoopFailure pins the native-plane
// ErrorEvent: when agentloop.Run fails outright (not via abort), the engine
// must publish a native ErrorEvent carrying the error's text through the same
// NativeSink pipeline every other durable event rides — the only failure
// record a Connect StreamEvents subscriber gets, since the framed agent_error
// this test's companion (TestEngineEmitsAgentErrorOnLoopFailure) pins reaches
// only the child's stdout. The event must precede the turn_end AgentEnd
// publishes, mirroring the framed plane's agent_error-before-agent_end order.
func TestEnginePublishesNativeErrorEventOnLoopFailure(t *testing.T) {
	c := assert.NewAborting(t)
	ts := fakeToolSet{"bash": func(ctx context.Context, in json.RawMessage) (string, error) {
		return "file.txt", nil
	}}
	// Only one scripted body (the tool_use turn): the loop's second Continue
	// call finds the fake sender exhausted and fails the turn outright.
	sink := &recordingSink{}
	eng, _ := newTestEngineWithConfig(t, ts, scriptedSender(t, sampleResp), func(cfg *EngineConfig) {
		cfg.NativeSink = sink
	})

	eng.HandlePrompt("go")
	eng.Wait()

	errAt, turnEndAt, errCount := -1, -1, 0
	for i, ev := range sink.events {
		if ev.GetError() != nil {
			errAt = i
			errCount++
		}
		if ev.GetTurnEnd() != nil {
			turnEndAt = i
		}
	}
	c.GreaterOrEqual(0, errAt, "no native error event published for the failed turn; events:\n%+v", sink.events)
	c.Eq(1, errCount, "published %d native error events for the one failed turn, want exactly 1; events:\n%+v", errCount, sink.events)
	c.GreaterOrEqual(0, turnEndAt, "no turn_end published alongside the failure; AgentEnd must still close the turn")
	c.LessOrEqual(turnEndAt, errAt, "error event (idx")
	got := sink.events[errAt].GetError()
	c.NotEq("", got.GetCode(), "error.code is empty; a subscriber routes on it")
	c.StrContains(got.GetMessage(), "scripted turns exhausted", "error.message")
}

func TestLoadFakeSenderReplaysInOrderThenErrors(t *testing.T) {
	c := assert.NewAborting(t)
	s := scriptedSender(t, sampleResp, sampleEndTurn)
	req := &msg.Request{Model: "claude-x", MaxTokens: 16,
		Messages: []msg.Message{{Role: msg.User, Content: []msg.Block{msg.Text{Text: "hi"}}}}}
	first, err := s.Send(context.Background(), req, msg.EncodeOptions{})
	c.NoError(err)
	c.Eq("msg_1", first.ID, "first replayed message id")
	second, err := s.Send(context.Background(), req, msg.EncodeOptions{})
	c.NoError(err)
	c.Eq("msg_2", second.ID, "second replayed message id")
	if _, err := s.Send(context.Background(), req, msg.EncodeOptions{}); err == nil {
		t.Fatal("exhausted scripted sender returned no error")
	}
}

func TestLoadFakeSenderRejectsBadFile(t *testing.T) {
	c := assert.NewAborting(t)
	if _, err := LoadFakeSender(filepath.Join(t.TempDir(), "nope.ndjson")); err == nil {
		t.Fatal("missing file returned no error")
	}
	path := filepath.Join(t.TempDir(), "bad.ndjson")
	c.NoError(os.WriteFile(path, []byte("{not json}\n"), 0o600))
	_, err := LoadFakeSender(path)
	c.Error(err, "malformed body returned no error")
}

// blockOnCtxTool returns a fake tool function that signals started, then
// blocks until its own context is cancelled and reports the cancellation as
// an error result — the fixture shared by every "abort lands mid-tool" test
// below. A real tool observes cancellation and returns promptly (see the
// bash tool's process-group kill); this stands in for that without a real
// subprocess.
func blockOnCtxTool(started chan struct{}) func(ctx context.Context, in json.RawMessage) (string, error) {
	return func(ctx context.Context, in json.RawMessage) (string, error) {
		close(started)
		<-ctx.Done()
		return "", ctx.Err()
	}
}

// ctxCheckingSender fails fast on an already-cancelled context before
// delegating, mirroring the real Anthropic HTTP client's ctx-awareness — the
// plain fakeSender ignores ctx entirely, which would let a turn's Continue
// call silently succeed via the replay script even after HandleAbort landed.
// Failing without delegating also means it does NOT consume a scripted body,
// so a later turn can still replay it.
type ctxCheckingSender struct{ inner llm.Sender }

func (s ctxCheckingSender) Send(ctx context.Context, req *msg.Request, opts msg.EncodeOptions) (*msg.Response, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return s.inner.Send(ctx, req, opts)
}

func (s ctxCheckingSender) Stream(ctx context.Context, req *msg.Request, opts msg.EncodeOptions) (msg.StreamDecoder, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return s.inner.Stream(ctx, req, opts)
}

// TestEngineAbortMidTurnEndsCleanlyAndStaysReusable covers in-band abort end
// to end at the Engine layer: HandleAbort while a tool is genuinely blocked
// must (1) unblock the tool via ctx cancellation, (2) end the turn with
// tool_execution_end(isError) -> agent_end -> agent_settled and no
// agent_error frame (an abort is not a loop failure), and (3) leave the
// engine fully usable for the very next prompt — the entire point of
// in-band abort over Claude Code's SIGINT-and-respawn.
func TestEngineAbortMidTurnEndsCleanlyAndStaysReusable(t *testing.T) {
	c := assert.NewAborting(t)
	started := make(chan struct{})
	ts := fakeToolSet{"bash": blockOnCtxTool(started)}
	sender := ctxCheckingSender{inner: scriptedSender(t, sampleResp, sampleEndTurn)}
	eng, out := newTestEngineWithSender(t, ts, sender)

	eng.HandlePrompt("go")
	<-started // the tool is now blocked on its ctx; the turn is genuinely in flight

	eng.HandleAbort()
	eng.Wait()

	assertFrameTypesUpdatesCollapsed(t, out.String(), []string{
		"message_start", "message_end", // user echo: "go"
		"agent_start",
		"message_start", "message_update", "message_end", // assistant turn 1 (tool_use)
		"tool_execution_start", "tool_execution_end", // isError, checked below
		"agent_end", "agent_settled",
	})
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	var endFrame struct {
		Type    string `json:"type"`
		IsError bool   `json:"isError"`
	}
	c.NoError(json.Unmarshal([]byte(lines[len(lines)-3]), &endFrame), "parse tool_execution_end frame")
	c.False(endFrame.Type != "tool_execution_end" || !endFrame.IsError, "tool_execution_end frame = %+v, want isError true", endFrame)

	// The abort must not have poisoned the sender's replay position: the
	// second turn's Continue call reaches the still-unconsumed sampleEndTurn
	// body and finishes with a clean end_turn — no agent_error.
	eng.HandlePrompt("second")
	eng.Wait()

	allTypes := collapseStreamUpdates(frameTypes(t, out.String()))
	secondTurn := allTypes[len(allTypes)-8:]
	want := []string{
		"message_start", "message_end", // user echo: "second"
		"agent_start",
		"message_start", "message_update", "message_end", // assistant turn (end_turn)
		"agent_end", "agent_settled",
	}
	c.Eq(strings.Join(want, ","), strings.Join(secondTurn, ","), "second turn's frames:\n got %v\nwant %v (a clean run, no agent_error)", secondTurn, want)
}

// TestEngineAbortRepairsOrphanedToolUse is the wiring test the review found
// missing: every other abort test reaches RepairOrphans as a guaranteed
// no-op, because the fake tool persists its own ctx.Err() result before the
// cancelled branch runs (store-less conversations ignore ctx entirely — see
// orphans.go's doc comment). Deleting the RepairOrphans call from
// engine.go's cancelled-run branch must fail THIS test.
//
// It pre-seeds the conversation so the trailing assistant message already
// carries an unresolved tool_use (tu_1) before the turn under test even
// starts. The turn's own write-ahead user append (agentloop.Run's
// AppendUser of the prompt text) carries no tool_result blocks, so it
// doesn't resolve tu_1; and the turn's first (and only) Continue call is the
// one that observes the abort and fails, so drive() returns before ever
// extracting a tool_use batch to execute. tu_1 is therefore still genuinely
// unresolved when runTurn's cancelled branch fires, and RepairOrphans' real
// effect — a synthetic tool_result row — is asserted directly off
// conv.History, not via a call-counting spy.
func TestEngineAbortRepairsOrphanedToolUse(t *testing.T) {
	c := assert.NewAborting(t)
	ts := fakeToolSet{} // never invoked: the turn's Continue call fails on
	// the cancelled ctx before drive() reaches a tool_use batch.
	sender := &blockingSender{
		// ctxCheckingSender fails a cancelled-ctx call before delegating, so
		// once released after HandleAbort the blocked Continue call returns
		// context.Canceled without consuming the filler scripted body.
		inner:   ctxCheckingSender{inner: scriptedSender(t, sampleEndTurn)},
		blockAt: 1,
		started: make(chan struct{}),
		release: make(chan struct{}),
	}
	eng, _ := newTestEngineWithSender(t, ts, sender)

	ctx := context.Background()
	c.NoError(eng.conv.SeedHistory(ctx, []msg.Message{
		{Role: msg.User, Content: llm.UserText("seed")},
		{Role: msg.Assistant, Content: []msg.Block{
			msg.ToolUse{ID: "tu_1", Name: "bash", Input: json.RawMessage(`{}`)},
		}},
	}))

	eng.HandlePrompt("go")
	<-sender.started // the turn's only Continue call is now blocked — abort
	// lands strictly before any tool_use batch could be executed.

	eng.HandleAbort()
	close(sender.release)
	eng.Wait()

	history, err := eng.conv.History(ctx)
	c.NoError(err)
	last := history[len(history)-1]
	c.Eq(msg.User, last.Msg.Role, "trailing history row role")
	c.Len(last.Msg.Content, 1, "trailing row has %d blocks, want 1 synthesized tool_result", len(last.Msg.Content))
	tr, ok := nodeToolResult(last)
	if !ok || tr.ToolUseID != "tu_1" {
		t.Fatalf("trailing block = %+v, want a tool_result for tu_1", last.Msg.Content[0])
	}
	c.True(tr.IsError, "synthesized tool_result is not marked IsError")
	if len(tr.Content) != 1 || firstText(tr.Content) != "Tool execution aborted by user." {
		t.Fatalf("synthesized tool_result content = %+v, want the standard abort text", tr.Content)
	}
}

// writeFrame marshals v as one ndjson line and writes it to w, bounded by a
// timeout so a stuck reader loop fails the test instead of hanging it.
func writeFrame(t *testing.T, w io.Writer, v any) {
	t.Helper()
	c := assert.NewAborting(t)
	b, err := json.Marshal(v)
	c.NoError(err)
	b = append(b, '\n')
	done := make(chan error, 1)
	go func() {
		_, werr := w.Write(b)
		done <- werr
	}()
	select {
	case werr := <-done:
		c.NoError(werr, "write frame %s", v)
	case <-time.After(5 * time.Second):
		t.Fatal("write frame timed out; Frontend.Run's reader loop appears stuck")
	}
}

// TestFrontendDispatchesAbortFrameToInFlightTurn is Task 10's Requirement 4:
// the end-to-end contract no other test proves. Every other abort test calls
// eng.HandleAbort() directly from the test goroutine, which only guards the
// Handler-contract PRECONDITION (HandlePrompt returns promptly). This test
// drives a real "abort" ndjson frame down a real Frontend.Run's stdin reader
// loop while a turn is genuinely blocked in a tool, and proves the reader
// loop actually read and dispatched it — the only real evidence that in-band
// abort works over the wire, not just inside the Engine's own API.
func TestFrontendDispatchesAbortFrameToInFlightTurn(t *testing.T) {
	c := assert.NewAborting(t)
	silenceSlog(t)
	started := make(chan struct{})
	ts := fakeToolSet{"bash": blockOnCtxTool(started)}
	client, err := llm.NewClient(
		llm.WithProviderSender("anthropic", scriptedSender(t, sampleResp)),
		llm.WithDefaultModel("claude-x"))
	c.NoError(err)

	inR, inW := io.Pipe()
	out := &syncBuffer{}
	fe := NewFrontend(inR, out, nil)
	eng, err := NewEngine(EngineConfig{
		Client:   client,
		Tools:    ts,
		Provider: "anthropic",
		ModelID:  "claude-x",
		Name:     "w1",
		ConvOpts: []llm.ConvOption{llm.NewConversation("", "agent")},
	}, fe)
	c.NoError(err)
	eng.Start() // open the worker gate; the harness has no boot-time work
	fe.handler = eng

	runDone := make(chan error, 1)
	go func() { runDone <- fe.Run() }()

	writeFrame(t, inW, map[string]any{"type": "prompt", "message": "go"})
	<-started // proves Run's reader loop already read AND dispatched the prompt
	// frame (HandlePrompt queued it and the worker reached the blocking tool)
	// before we send the next line.

	writeFrame(t, inW, map[string]any{"type": "abort"})

	waitDone := make(chan struct{})
	go func() {
		eng.Wait()
		close(waitDone)
	}()
	select {
	case <-waitDone:
	case <-time.After(5 * time.Second):
		t.Fatal("engine never finished its turn after an abort frame was written to stdin; " +
			"Frontend.Run's reader loop did not dispatch it")
	}

	c.NoError(inW.Close())
	select {
	case err := <-runDone:
		c.NoError(err, "Frontend.Run returned an error")
	case <-time.After(5 * time.Second):
		t.Fatal("Frontend.Run did not return after stdin closed")
	}

	assertFrameTypesUpdatesCollapsed(t, out.String(), []string{
		"message_start", "message_end", // user echo: "go"
		"agent_start",
		"message_start", "message_update", "message_end", // assistant turn (tool_use)
		"tool_execution_start", "tool_execution_end", // isError: the tool observed the abort
		"agent_end", "agent_settled",
	})
}

func TestEffectiveMaxCostPrefersTheLiveAccessorOverTheCapturedValue(t *testing.T) {
	c := assert.NewAborting(t)
	e := &Engine{maxCost: 5.0}
	c.Eq(5.0, e.effectiveMaxCost(), "with no accessor configured, want the captured value 5.0, got")

	live := 500.0
	e.currentMaxCost = func() float64 { return live }
	c.Eq(500.0, e.effectiveMaxCost(), "with an accessor configured, want the LIVE value 500.0, got")

	// The whole point: a value the accessor returns AFTER construction must
	// be visible immediately, since Controller.SetChildBudget writes to
	// childstore between calls with nothing rebuilding the Engine.
	live = 1000.0
	c.Eq(1000.0, e.effectiveMaxCost(), "accessor must be called fresh each time, got")
}

func TestEventsShouldStopIsWiredFromCurrentMaxCostAlone(t *testing.T) {
	c := assert.NewCollecting(t)
	ts := fakeToolSet{}
	eng, _ := newTestEngineWithConfig(t, ts, scriptedSender(t, sampleEndTurn), func(cfg *EngineConfig) {
		// Deliberately leave MaxCost at its zero value — only CurrentMaxCost
		// is wired, mirroring exactly how Task 4 wires cmd/rafikid's
		// agentRuntimeOptions. This proves the closure calls
		// effectiveMaxCost() (which checks the accessor first), not e.maxCost
		// directly.
		cfg.CurrentMaxCost = func() float64 { return 5.0 }
	})
	ev, sendOpts := eng.events()
	_ = sendOpts
	c.Require().NotNil(ev.ShouldStop, "ShouldStop is nil; a CurrentMaxCost-only config can never be enforced")
	// No OnTurn has fired yet, so the running total is 0 — under any positive budget.
	stop, reason := ev.ShouldStop()
	c.False(stop, "ShouldStop fired with no usage recorded yet: stop=%v reason=%q", stop, reason)
}

// TestWorkerWaitsForStart pins the start gate. Between NewEngine and Start()
// the worker must run nothing — not the pre-fill, not startupResume, not a
// turn — because BuildEngine does its boot-time work in exactly that window:
// it acquires the conversation write lease and runs RepairOrphans, and a
// pre-fill writing r1/r2 there would (a) race the repair, which scans that
// same history and fabricates "aborted" results for r1's unresolved prefill_
// ids, and (b) run unfenced, before any write lease exists.
//
// Built directly on NewEngine — deliberately NOT through the test harnesses,
// which call Start() themselves — with a pre-fill configured so an ungated
// worker has immediate, observable work to do.
func TestWorkerWaitsForStart(t *testing.T) {
	c := assert.NewAborting(t)
	silenceSlog(t)
	sender := newCapturingSender(t, sampleEndTurn)
	client, err := llm.NewClient(
		llm.WithProviderSender("anthropic", sender),
		llm.WithDefaultModel("claude-x"))
	c.NoError(err)
	out := &syncBuffer{}
	fe := NewFrontend(strings.NewReader(""), out, nil)

	var mu sync.Mutex
	var reads int
	ts := fakeToolSet{
		"read": func(context.Context, json.RawMessage) (string, error) {
			mu.Lock()
			reads++
			mu.Unlock()
			return "/tmp/a.txt body", nil
		},
	}
	eng, err := NewEngine(EngineConfig{
		Client:   client,
		Tools:    ts,
		Provider: "anthropic",
		ModelID:  "claude-x",
		Name:     "w1",
		ConvOpts: []llm.ConvOption{llm.NewConversation("", "agent")},
		Prefill:  []protocol.PrefillRead{{Path: "/tmp/a.txt"}},
	}, fe)
	c.NoError(err)
	t.Cleanup(eng.Close)

	// No Start() yet: the worker is parked on the gate. The pre-fill must not
	// have executed its read or persisted a row. (Parked long enough that an
	// ungated worker — which runs the pre-fill the moment NewEngine starts it
	// — reliably trips this.)
	time.Sleep(300 * time.Millisecond)
	mu.Lock()
	if reads != 0 {
		mu.Unlock()
		t.Fatalf("the read tool ran %d times before Start(); the worker is not gated", reads)
	}
	mu.Unlock()
	if hist, err := eng.conv.History(context.Background()); err != nil || len(hist) != 0 {
		t.Fatalf("history before Start() = %d rows (%v), want 0 — the pre-fill wrote rows unfenced", len(hist), err)
	}

	// Start() releases the worker: the empty history classifies as
	// prefillEmpty and the pre-fill runs. A prompt queued right after Start()
	// serializes BEHIND it, so eng.Wait() proves both finished — and only
	// then does the test goroutine read the in-memory history, which the
	// conversation does not synchronize for concurrent readers/writers.
	eng.Start()
	eng.HandlePrompt("go")
	eng.Wait()

	mu.Lock()
	if reads != 1 {
		mu.Unlock()
		t.Fatalf("read ran %d times after Start(), want 1 (the pre-fill's single entry)", reads)
	}
	mu.Unlock()
	// Exactly one LLM call: the prompt turn. The pre-fill executes tools only.
	c.Eq(1, sender.callCount(), "the LLM was called")
	hist, err := eng.conv.History(context.Background())
	c.NoError(err, "history after Start()")
	c.Len(hist, 5, "history has %d rows, want 5 (r0, r1, r2, task, reply)", len(hist))
	if got := nodeText(hist[0]); got != PrefillPreamble {
		t.Fatalf("r0 = %+v, want the pre-fill preamble", hist[0].Msg.Content)
	}
	if tu, ok := nodeToolUse(hist[1]); !ok || tu.ID != "prefill_0001" {
		t.Fatalf("r1 block = %+v, want the pre-fill's tool_use prefill_0001", hist[1].Msg.Content)
	}
	if tr, ok := nodeToolResult(hist[2]); !ok || tr.ToolUseID != "prefill_0001" ||
		firstText(tr.Content) != "/tmp/a.txt body" {
		t.Fatalf("r2 block = %+v, want the pre-fill's real tool_result", hist[2].Msg.Content)
	}
	c.NotStrContains(out.String(), "agent_error", "unexpected agent_error frames")
}

func compactCommandInput(t *testing.T) (io.Reader, string) {
	t.Helper()
	c := assert.NewAborting(t)
	envelope, err := inject.Render(inject.KindHandover, "compaction cop_test from text\n\n/clear")
	c.NoError(err)
	raw, err := json.Marshal(map[string]any{"type": "compact", "id": "frame-id", "operation_id": "cop_test", "message": envelope, "handover_bytes": 6, "handover_source": "text"})
	c.NoError(err)
	return strings.NewReader(string(raw) + "\n"), envelope
}

func TestCompactCommandRunsAheadOfPendingPrompts(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	rec := &systemRecordingSender{inner: scriptedSender(t, sampleEndTurn, sampleEndTurn)}
	sender := &blockingSender{inner: rec, blockAt: 1, started: make(chan struct{}), release: make(chan struct{})}
	sink := &rowRefSink{}
	input, envelope := compactCommandInput(t)
	var finalized string
	eng, out := newTestEngineWithConfig(t, fakeToolSet{}, sender, func(cfg *EngineConfig) {
		cfg.NativeSink = sink
		cfg.CommitCompaction = func(_ context.Context, _ conv.TxExec, opID, boundaryID string) error {
			if opID != "cop_test" || boundaryID == "" {
				return errors.New("missing operation or actual boundary identity")
			}
			finalized = boundaryID
			return nil
		}
		cfg.RefreshSystemPrompt = func(context.Context) (llm.PreparedSystemPrompt, error) {
			return llm.PreparedSystemPrompt{Text: "refreshed prompt"}, nil
		}
	})
	defer eng.Close()
	var release sync.Once
	defer release.Do(func() { close(sender.release) })
	eng.HandlePrompt("in flight")
	select {
	case <-sender.started:
	case <-time.After(5 * time.Second):
		t.Fatal("first turn did not reach the provider")
	}
	eng.HandlePrompt("already pending")
	eng.fe.in = input
	c.NoError(eng.fe.Run())
	c.NotStrContains(out.String(), `"type":"compaction_start"`, "do not interrupt the current turn")
	release.Do(func() { close(sender.release) })
	eng.Wait()

	rows, err := eng.conv.History(ctx)
	c.NoError(err)
	c.Len(rows, 4)
	c.True(conv.IsClearBoundary(rows[0]))
	c.Eq(finalized, rows[0].ID)
	c.Eq(finalized, rows[1].ParentID)
	c.EqDeep([]msg.Block{msg.Text{Text: envelope}}, rows[1].Msg.Content)
	c.EqDeep([]msg.Block{msg.Text{Text: "already pending"}}, rows[2].Msg.Content)
	c.True(endsAtBoundary(rows[:2]), "crash recovery must not make a model call for the hand-over alone")
	c.False(endsAtBoundary(rows[:3]), "a real pending prompt is resumable")
	c.Eq("refreshed prompt", rec.last())
	c.Eq(2, sender.n, "compact itself makes no model call")
	c.EqDeep([]string{"agent_start", "agent_end", "compaction_start", "compaction_end", "agent_start", "agent_end"},
		slices.DeleteFunc(frameTypes(t, out.String()), func(s string) bool {
			return s != "agent_start" && s != "agent_end" && s != "compaction_start" && s != "compaction_end"
		}))
	c.EqDeep([]string{"compact"}, boundaryTriggers(&recordingSink{events: sink.events}))
	var boundary int
	var handovers int
	want := eventconv.EventsFromNodes("", rows)
	for i, ev := range sink.events {
		if proto.Equal(ev.GetUserMessage(), want[1].GetUserMessage()) {
			handovers++
		}

		c.Nil(ev.GetError())
		if b := ev.GetCompactionBoundary(); b != nil {
			boundary = i
			c.Eq("cop_test", b.OperationId)
			c.NotNil(b.HandoverBytes)
			c.Eq(int32(6), b.GetHandoverBytes())
			c.Eq("text", b.HandoverSource)
		}
	}
	c.Eq(1, handovers, "exactly one live hand-over for the persisted row")
	c.True(proto.Equal(sink.events[boundary+1].GetUserMessage(), want[1].GetUserMessage()), "hand-over must immediately follow the boundary")
	c.True(proto.Equal(sink.events[boundary+1].Ts, want[1].Ts), "hand-over must carry the committed timestamp")
	pending := slices.IndexFunc(sink.events, func(ev *rafikiv1.Event) bool {
		return proto.Equal(ev.GetUserMessage(), want[2].GetUserMessage())
	})
	c.True(pending > boundary+1, "pending input follows the hand-over")
	c.Eq(eng.conv.ID, sink.refs[1].ConversationID)
	c.Eq(rows[1].ID, sink.refs[1].NodeID)
}

func TestCompactCommandCommitFailures(t *testing.T) {
	for _, tc := range []struct {
		name      string
		err       error
		wantError bool
	}{
		{"phase conflict is silent", fmt.Errorf("lost CAS: %w", compactops.ErrPhase), false},
		{"other commit error rolls back", errors.New("commit unavailable"), true},
		{"missing hook refuses", nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewAborting(t)
			ctx := context.Background()
			sink := &recordingSink{}
			refreshes := 0
			eng, out := newTestEngineWithConfig(t, fakeToolSet{}, scriptedSender(t), func(cfg *EngineConfig) {
				cfg.NativeSink = sink
				if tc.err != nil {
					cfg.CommitCompaction = func(context.Context, conv.TxExec, string, string) error { return tc.err }
				}
				cfg.RefreshSystemPrompt = func(context.Context) (llm.PreparedSystemPrompt, error) {
					refreshes++
					return llm.PreparedSystemPrompt{Text: "new"}, nil
				}
			})
			defer eng.Close()
			seedFourRows(t, eng)
			before, err := eng.conv.History(ctx)
			c.NoError(err)
			eng.fe.in, _ = compactCommandInput(t)
			c.NoError(eng.fe.Run())
			eng.Wait()
			after, err := eng.conv.History(ctx)
			c.NoError(err)
			c.EqDeep(before, after)
			if tc.err == nil {
				c.Eq(0, refreshes)
			} else {
				c.Eq(1, refreshes, "prepare before attempting the commit")
			}
			c.Empty(boundaryTriggers(sink))
			nativeErrors := 0
			for _, ev := range sink.events {
				c.Nil(ev.GetUserMessage(), "failed commit must not publish a hand-over")
				if ev.GetError() != nil {
					nativeErrors++
				}
			}
			c.Eq(tc.wantError, nativeErrors == 1)
			frames := frameTypes(t, out.String())
			c.Eq(tc.wantError, slices.Contains(frames, "agent_error"))
			c.NotContains(frames, "agent_start")
			if tc.err != nil {
				want := []string{"compaction_start", "compaction_end"}
				if tc.wantError {
					want = []string{"compaction_start", "agent_error", "compaction_end"}
				}
				c.EqDeep(want, slashActivityFrames(frames))
			}
		})
	}
}

// The daemon reacts to agent_end on stdout; do not enqueue the compact frame
// while the original turn is still running (that only tests queue priority).
func TestCompactCommandAfterTerminalTool(t *testing.T) {
	for _, mode := range []string{"success", "retry", "render retry", "render abort retry", "phase conflict then kill", "kill during commit", "kill before frame"} {
		t.Run(mode, func(t *testing.T) {
			c := assert.NewAborting(t)
			ctx, kill := context.WithCancel(t.Context())
			defer kill()
			opts := fakeRuntimeOptions(t, t.TempDir())
			opts.FakeTurns = ""
			toolStarted, admit := make(chan struct{}), make(chan struct{})
			opts.Compact = compactServiceFunc(func(ctx context.Context, _, _, _ string) (string, bool, error) {
				close(toolStarted)
				select {
				case <-admit:
					return "admitted", true, nil
				case <-ctx.Done():
					return "", false, ctx.Err()
				}
			})
			input, envelope := compactCommandInput(t)
			retryRender := mode == "render retry" || mode == "render abort retry"
			attempts, renders, committed := 0, 0, false
			var generations []string
			var eng *Engine
			opts.PinsOperatorBlock = "launch pin"
			opts.RenderPins = func(context.Context) (string, string, string, error) {
				renders++
				if mode == "render retry" && renders == 1 {
					return "broken pin", "", "discarded", errors.New("temporary pin render failure")
				}
				if mode == "render abort retry" && renders == 1 {
					eng.HandleAbort()
				}
				return fmt.Sprintf("live pin %d", renders), "", fmt.Sprintf("generation-%d", renders), nil
			}
			opts.OnSystemInstalled = func(generation string) {
				generations = append(generations, generation)
				rows, err := eng.conv.History(ctx)
				if err != nil || len(rows) != 2 || !conv.IsClearBoundary(rows[0]) {
					t.Errorf("installation must follow the committed clear root and hand-over: rows=%d, err=%v", len(rows), err)
				}
			}
			commitEntered := make(chan struct{}, 1)
			opts.CommitCompaction = func(ctx context.Context, _ conv.TxExec, _ string, _ string) error {
				attempts++
				if renders == 0 || (retryRender && renders == 1) {
					t.Error("commit attempted before successful pin preparation")
				}
				commitEntered <- struct{}{}
				switch mode {
				case "retry":
					if attempts == 1 {
						return errors.New("temporary commit failure")
					}
				case "phase conflict then kill":
					return compactops.ErrPhase
				case "kill during commit":
					<-ctx.Done()
					return ctx.Err()
				}
				committed = true
				return nil
			}
			requests := make(chan *msg.Request, 8)
			opts.ProviderSenders = map[string]llm.Sender{"anthropic": compactRecordingSender{
				inner:    scriptedSender(t, compactToolResponse(compactToolBlock), sampleEndTurn, sampleEndTurn),
				requests: requests,
			}}
			var receipts []string
			opts.OnConsumed = func(ids []string) { receipts = append(receipts, ids...) }
			out := &compactFrameWatch{events: make(chan string, 16)}
			transcript := &syncBuffer{}
			fe := NewFrontend(strings.NewReader(""), io.MultiWriter(transcript, out), nil)
			var shutdown func()
			var err error
			eng, shutdown, err = BuildRuntime(ctx, fe, opts)
			c.NoError(err)
			defer func() {
				kill()
				if waitCompactTestEngine(eng) {
					eng.Close()
					shutdown()
				} else {
					t.Error("could not drain test engine during cleanup")
				}
			}()
			eng.HandlePromptID("first", "finish")
			awaitCompactTestSignal(t, toolStarted)
			<-requests // initial model request; its tool is now blocked
			eng.HandlePromptID("prompt", "pending prompt")
			eng.HandleSteerID("steer", "pending steer")
			close(admit)
			awaitEvent := func(want string) {
				t.Helper()
				select {
				case got := <-out.events:
					c.Eq(want, got)
				case <-time.After(5 * time.Second):
					t.Fatalf("no %s frame", want)
				}
			}
			noRequest := func() {
				t.Helper()
				select {
				case <-requests:
					t.Fatal("queued input reached the model before a committed hand-over")
				case <-time.After(75 * time.Millisecond):
				}
			}
			sendCompact := func(r io.Reader, wantCommit bool) {
				t.Helper()
				fe.in = r
				c.NoError(fe.Run()) // same decoder and queue as the daemon pipe
				if wantCommit {
					awaitCompactTestSignal(t, commitEntered)
				}
			}

			awaitEvent("agent_end") // this is what lets the daemon dispatch
			noRequest()             // daemon has NOT written the frame yet
			if mode != "kill before frame" {
				sendCompact(input, !retryRender)
				if mode == "retry" || retryRender || mode == "phase conflict then kill" {
					awaitEvent("compaction_end")
					noRequest() // status returned to idle, but nothing committed
					c.Empty(generations)
					if retryRender {
						c.Empty(commitEntered)
						c.Eq(0, attempts)
						if mode == "render retry" {
							c.StrContains(transcript.String(), "temporary pin render failure")
						} else {
							c.NotContains(frameTypes(t, transcript.String()), "agent_error")
						}
						rows, err := eng.conv.History(ctx)
						c.NoError(err)
						c.Len(rows, 3)
						c.False(conv.IsClearBoundary(rows[0]))
					}
				}
				if mode == "retry" || retryRender {
					retry, _ := compactCommandInput(t)
					sendCompact(retry, true)
				}
			}
			if strings.Contains(mode, "kill") {
				kill() // inproc.Runner.Kill cancels this exact lifetime context
			}
			c.True(waitCompactTestEngine(eng), "queue did not settle")
			if strings.Contains(mode, "kill") {
				c.False(committed)
				c.Empty(generations)
				c.Empty(requests)
				c.EqDeep([]string{"first"}, receipts, "unstarted input must be replayable")
				return
			}
			c.True(committed)
			c.EqDeep([]string{fmt.Sprintf("generation-%d", renders)}, generations)
			c.EqDeep([]string{"first", "prompt", "steer"}, receipts)
			c.Len(requests, 2)
			for _, want := range []string{"pending prompt", "pending steer"} {
				req := <-requests
				c.StrContains(req.System[0].Text, fmt.Sprintf("live pin %d", renders))
				c.NotStrContains(req.System[0].Text, "launch pin")
				var texts []string
				for _, m := range req.Messages {
					for _, b := range m.Content {
						if text, ok := b.(msg.Text); ok {
							texts = append(texts, text.Text)
						}
					}
				}
				c.StrContains(strings.Join(texts, "\n"), envelope)
				c.NotContains(texts, "finish")
				c.Eq(want, texts[len(texts)-1])
			}
		})
	}
}

// A missing frame must also time out with no pending input. Use the real
// worker deadline on a virtual clock; no short timeout knob in production.
func TestCompactCommandMissingFrameStopsWorker(t *testing.T) {
	for _, pending := range []bool{false, true} {
		t.Run(fmt.Sprintf("pending=%t", pending), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c := assert.NewAborting(t)
				cat := routing.NewModelCatalog(nil, time.Hour, nil)
				cat.SeedForTest([]routing.CatalogEntry{{ID: "anthropic/claude-x"}})
				client, err := llm.NewClient(llm.WithCatalog(cat), llm.WithProviderSender("anthropic", neverSender{}), llm.WithDefaultModel("claude-x"))
				c.NoError(err)
				fatal := make(chan error, 1)
				eng, err := NewEngine(EngineConfig{
					Client: client, Tools: fakeToolSet{}, Provider: "anthropic", ModelID: "claude-x",
					ConvOpts:   []llm.ConvOption{llm.NewConversation("", "agent")},
					OnFatal:    func(err error) { fatal <- err },
					OnConsumed: func([]string) { t.Error("timed-out gate consumed a queued prompt") },
				}, NewFrontend(strings.NewReader(""), io.Discard, nil))
				c.NoError(err)
				defer eng.Close()
				eng.compactDeadline = time.Now().Add(compactGateTimeout)
				if pending {
					eng.HandlePromptID("prompt", "queued")
				}
				eng.Start()
				select {
				case err := <-fatal:
					c.StrContains(err.Error(), "timed out awaiting a committed hand-over")
				case <-time.After(compactGateTimeout + time.Second):
					t.Fatal("missing compact frame did not stop the engine")
				}
				eng.Wait()
			})
		})
	}
}

func waitCompactTestEngine(eng *Engine) bool {
	done := make(chan struct{})
	go func() { eng.Wait(); close(done) }()
	select {
	case <-done:
		return true
	case <-time.After(5 * time.Second):
		return false
	}
}

func awaitCompactTestSignal(t *testing.T, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for compact test signal")
	}
}

type compactServiceFunc func(context.Context, string, string, string) (string, bool, error)

func (f compactServiceFunc) Compact(ctx context.Context, handover, file, memory string) (string, bool, error) {
	return f(ctx, handover, file, memory)
}

type compactRecordingSender struct {
	inner    llm.Sender
	requests chan<- *msg.Request
}

func (s compactRecordingSender) Send(ctx context.Context, req *msg.Request, opts msg.EncodeOptions) (*msg.Response, error) {
	s.requests <- req
	return s.inner.Send(ctx, req, opts)
}

func (s compactRecordingSender) Stream(ctx context.Context, req *msg.Request, opts msg.EncodeOptions) (msg.StreamDecoder, error) {
	s.requests <- req
	return s.inner.Stream(ctx, req, opts)
}

type compactFrameWatch struct{ events chan string }

func (w *compactFrameWatch) Write(p []byte) (int, error) {
	var frame struct{ Type string }
	if json.Unmarshal(p, &frame) == nil && (frame.Type == "agent_end" || frame.Type == "compaction_end") {
		w.events <- frame.Type
	}
	return len(p), nil
}

type testCompactService struct{ calls int }

func (s *testCompactService) Compact(context.Context, string, string, string) (string, bool, error) {
	s.calls++
	return "admitted", true, nil
}

type testPinService struct {
	tools.PinService
	calls int
}

func (s *testPinService) Pin(context.Context, string, string, string) (tools.PinResult, error) {
	s.calls++
	return tools.PinResult{Text: "pinned"}, nil
}

const compactToolBlock = `{"type":"tool_use","id":"toolu_compact","name":"compact","input":{"handover":"state"}}`
const pinToolBlock = `{"type":"tool_use","id":"toolu_pin","name":"pin","input":{"text":"rule","why":"remember"}}`

func compactToolResponse(blocks ...string) string {
	return `{"id":"msg_compact","type":"message","role":"assistant","model":"claude-x","stop_reason":"tool_use","content":[` +
		strings.Join(blocks, ",") + `],"usage":{"input_tokens":4,"output_tokens":2}}`
}

func TestCompactToolEndsTurnWithoutAnotherCall(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	opts := fakeRuntimeOptions(t, t.TempDir())
	service := &testCompactService{}
	sink := &recordingSink{}
	sender := &blockingSender{inner: scriptedSender(t, compactToolResponse(compactToolBlock))}
	opts.FakeTurns = ""
	opts.ProviderSenders = map[string]llm.Sender{"anthropic": sender}
	opts.Compact, opts.NativeSink = service, sink
	var outcomes []TurnOutcome
	opts.OnTurnEnded = func(o TurnOutcome) { outcomes = append(outcomes, o) }
	noticeCalls := 0
	opts.Notices = func(context.Context, int) (string, func(bool)) { noticeCalls++; return "not for terminal tool", nil }
	out := &syncBuffer{}
	eng, shutdown, err := BuildRuntime(ctx, NewFrontend(strings.NewReader(""), out, nil), opts)
	c.NoError(err)
	defer shutdown()
	eng.HandlePrompt("finish")
	eng.Wait()
	c.Eq(1, service.calls)
	c.Eq(1, sender.n)
	c.Eq(0, noticeCalls)
	c.EqDeep([]TurnOutcome{{Clean: true}}, outcomes)
	c.Contains(frameTypes(t, out.String()), "agent_end")
	turnEnds := 0
	for _, ev := range sink.events {
		if ev.GetTurnEnd() != nil {
			turnEnds++
		}
		c.Nil(ev.GetError())
	}
	c.Eq(1, turnEnds)
	rows, err := eng.conv.History(ctx)
	c.NoError(err)
	c.Len(rows, 3)
	result := rows[2].Msg.Content[0].(msg.ToolResult)
	c.False(result.IsError)
	c.Eq("admitted", result.Content[0].(msg.Text).Text)
}

func TestCompactToolExclusiveRuntimeMixedBatchRunsNothing(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	opts := fakeRuntimeOptions(t, t.TempDir())
	svc, pins := &testCompactService{}, &testPinService{}
	sink := &recordingSink{}
	opts.Compact, opts.Pins, opts.NativeSink = svc, pins, sink
	opts.FakeTurns = writeFakeTurns(t, compactToolResponse(compactToolBlock, pinToolBlock), sampleEndTurn)
	out := &syncBuffer{}
	eng, shutdown, err := BuildRuntime(ctx, NewFrontend(strings.NewReader(""), out, nil), opts)
	c.NoError(err)
	defer shutdown()
	eng.HandlePrompt("mixed")
	eng.Wait()
	c.Eq(0, svc.calls)
	c.Eq(0, pins.calls)
	rows, err := eng.conv.History(ctx)
	c.NoError(err)
	c.Len(rows, 5)
	for i, id := range []string{"toolu_compact", "toolu_pin"} {
		result := rows[2+i].Msg.Content[0].(msg.ToolResult)
		c.Eq(id, result.ToolUseID)
		c.True(result.IsError)
		c.StrContains(result.Content[0].(msg.Text).Text, "compact")
	}
	var users []*rafikiv1.Event
	for _, ev := range sink.events {
		c.Nil(ev.GetToolExecutionStart())
		c.Nil(ev.GetToolExecutionEnd())
		if ev.GetUserMessage() != nil {
			users = append(users, ev)
		}
	}
	c.Len(users, 3, "live stream needs the prompt and both persisted refusals")
	for i, row := range []*conv.Node{rows[0], rows[2], rows[3]} {
		c.True(proto.Equal(eventconv.EventFromNode("", row).GetUserMessage(), users[i].GetUserMessage()), "user event %d differs from history", i)
		c.True(row.CreatedAt.Equal(users[i].Ts.AsTime()), "user event %d must carry the persisted timestamp", i)
	}
	c.NotContains(frameTypes(t, out.String()), "agent_error")
}

func TestBuildRuntimeSystemRefreshReplacesPinsAndKeepsThemOnError(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	opts := fakeRuntimeOptions(t, t.TempDir())
	opts.SystemPromptOverride = "custom base"
	opts.NoSkills = false
	skillDir := t.TempDir()
	opts.SkillsDirs = []string{skillDir}
	opts.MemoryBlock = "memory marker"
	opts.PinsOperatorBlock, opts.PinsAgentBlock = "initial operator", "initial agent"
	refreshes := 0
	var eng *Engine
	var generations []string
	opts.OnSystemInstalled = func(generation string) { generations = append(generations, generation) }
	opts.RenderPins = func(context.Context) (string, string, string, error) {
		refreshes++
		switch refreshes {
		case 1:
			return "live operator", "live agent", "manual", nil
		case 2:
			return "not installed", "not installed", "failed", errors.New("pin render failed")
		case 3:
			eng.HandleAbort()
			return "not installed", "not installed", "aborted", nil
		default:
			return "cleared operator", "cleared agent", "clear", nil
		}
	}
	rec := &systemRecordingSender{inner: scriptedSender(t, sampleEndTurn, sampleEndTurn, slashSummaryBody, sampleEndTurn, sampleEndTurn, sampleEndTurn, sampleEndTurn)}
	opts.FakeTurns = ""
	opts.ProviderSenders = map[string]llm.Sender{"anthropic": rec}
	out := &syncBuffer{}
	var shutdown func()
	var err error
	eng, shutdown, err = BuildRuntime(ctx, NewFrontend(strings.NewReader(""), out, nil), opts)
	c.NoError(err)
	defer shutdown()
	for _, prompt := range []string{"first", "second"} {
		eng.HandlePrompt(prompt)
		eng.Wait()
	}
	c.StrContains(rec.last(), "custom base\n\nmemory marker\n\ninitial operator\n\ninitial agent")
	eng.HandlePrompt("/compact")
	eng.HandlePrompt("after compaction")
	eng.Wait()
	c.Eq(1, refreshes)
	c.EqDeep([]string{"manual"}, generations)
	c.StrContains(rec.last(), "custom base\n\nmemory marker\n\nlive operator\n\nlive agent")
	c.NotStrContains(rec.last(), "initial operator")
	eng.HandlePrompt("/clear")
	eng.HandlePrompt("after clear")
	eng.Wait()
	c.Eq(2, refreshes)
	c.EqDeep([]string{"manual"}, generations)
	c.StrContains(out.String(), "pin render failed")
	c.StrContains(rec.last(), "live operator\n\nlive agent")
	c.NotStrContains(rec.last(), "not installed")
	// Rediscovery sees a new skill, but a canceled install must not expose it.
	mustWriteFile(t, filepath.Join(skillDir, "fresh", "SKILL.md"), "---\nname: fresh\ndescription: FRESH_SKILL_MARKER\n---\nFRESH_BODY")
	eng.HandlePrompt("/clear")
	eng.HandlePrompt("after aborted clear refresh")
	eng.Wait()
	c.EqDeep([]string{"manual"}, generations)
	c.StrContains(rec.last(), "live operator\n\nlive agent")
	c.NotStrContains(rec.last(), "FRESH_SKILL_MARKER")
	_, err = eng.tools.Execute(ctx, "skill", json.RawMessage(`{"skill":"fresh"}`))
	c.True(err != nil, "discarded prompt must not add the discovered skill tool")
	eng.HandlePrompt("/clear")
	eng.HandlePrompt("after successful clear")
	eng.Wait()
	c.EqDeep([]string{"manual", "clear"}, generations)
	c.StrContains(rec.last(), "cleared operator\n\ncleared agent")
	c.StrContains(rec.last(), "FRESH_SKILL_MARKER")
	result, err := eng.tools.Execute(ctx, "skill", json.RawMessage(`{"skill":"fresh"}`))
	c.NoError(err)
	c.StrContains(result.Text, "FRESH_BODY")
}
