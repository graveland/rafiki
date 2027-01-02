// SPDX-License-Identifier: Apache-2.0

package fundi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/conv"
	"go.graveland.dev/rafiki/pkg/fundi/tools"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/inject"
	"go.graveland.dev/rafiki/pkg/llm"
	"go.graveland.dev/rafiki/pkg/msg"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/providers"
	"go.graveland.dev/rafiki/pkg/routing"
	"go.graveland.dev/rafiki/pkg/skills"
)

// editRequestSender records every request before delegating, so a test can
// assert on the exact tool list and messages a call carried.
type editRequestSender struct {
	inner llm.Sender

	mu   sync.Mutex
	reqs []*msg.Request
}

func (s *editRequestSender) record(req *msg.Request) {
	s.mu.Lock()
	s.reqs = append(s.reqs, req)
	s.mu.Unlock()
}

func (s *editRequestSender) Send(ctx context.Context, req *msg.Request, opts msg.EncodeOptions) (*msg.Response, error) {
	s.record(req)
	return s.inner.Send(ctx, req, opts)
}

func (s *editRequestSender) Stream(ctx context.Context, req *msg.Request, opts msg.EncodeOptions) (msg.StreamDecoder, error) {
	s.record(req)
	return s.inner.Stream(ctx, req, opts)
}

func (s *editRequestSender) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.reqs)
}

func (s *editRequestSender) at(i int) *msg.Request {
	s.mu.Lock()
	defer s.mu.Unlock()
	if i < 0 || i >= len(s.reqs) {
		return nil
	}
	return s.reqs[i]
}

func (s *editRequestSender) last() *msg.Request {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.reqs) == 0 {
		return nil
	}
	return s.reqs[len(s.reqs)-1]
}

// editHarness is a BuildRuntime engine whose stored Selection is a variable,
// driven by a recording sender.
type editHarness struct {
	t        *testing.T
	sender   *editRequestSender
	engine   *Engine
	shutdown func()
	out      *syncBuffer
	fe       *Frontend
	cwd      string
	opts     RuntimeOptions

	mu  sync.Mutex
	sel Selection
}

// editSeededCatalog is a catalog that knows the test model, so no test reaches
// the network for pricing or a context window.
func editSeededCatalog() *routing.ModelCatalog {
	cat := routing.NewModelCatalog(nil, time.Hour, nil)
	cat.SeedForTest([]routing.CatalogEntry{{ID: "anthropic/claude-sonnet-4-5", Created: 1, ContextLength: 1_000_000}})
	return cat
}

func newEditHarnessWithSender(t *testing.T, inner llm.Sender, initial Selection, mutate func(*RuntimeOptions)) *editHarness {
	t.Helper()
	c := assert.NewAborting(t)
	silenceSlog(t)
	cwd := t.TempDir()
	h := &editHarness{t: t, cwd: cwd, sel: initial}
	h.sender = &editRequestSender{inner: inner}
	h.out = &syncBuffer{}
	opts := RuntimeOptions{
		Model:              "anthropic/claude-sonnet-4-5",
		Cwd:                cwd,
		Ref:                "edit-" + t.Name(),
		SpillDir:           t.TempDir(),
		NoSkills:           true,
		NoContextFiles:     true,
		NoLSP:              true,
		InProcessWorkspace: true,
		Providers:          providers.Default(),
		Catalog:            editSeededCatalog(),
		ProviderSenders:    map[string]llm.Sender{"anthropic": h.sender},
		Selection:          h.selection,
	}
	if mutate != nil {
		mutate(&opts)
	}
	h.opts = opts
	h.fe = NewFrontend(strings.NewReader(""), h.out, nil)
	eng, shutdown, err := BuildRuntime(context.Background(), h.fe, opts)
	c.Require().NoError(err, "BuildRuntime")
	h.engine = eng
	h.shutdown = shutdown
	t.Cleanup(func() {
		done := make(chan struct{})
		go func() {
			eng.Wait()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
		}
		eng.Close()
		shutdown()
	})
	return h
}

func newEditHarness(t *testing.T, initial Selection, mutate func(*RuntimeOptions), bodies ...string) *editHarness {
	t.Helper()
	return newEditHarnessWithSender(t, scriptedSender(t, bodies...), initial, mutate)
}

func (h *editHarness) selection() Selection {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.sel
}

func (h *editHarness) setSelection(sel Selection) {
	h.mu.Lock()
	h.sel = sel
	h.mu.Unlock()
}

// sendToolsFrame delivers {"type":"tools"} through the real frontend decoder,
// the path the daemon's frame takes.
func (h *editHarness) sendToolsFrame() {
	h.t.Helper()
	c := assert.NewAborting(h.t)
	h.fe.in = strings.NewReader(`{"type":"tools"}` + "\n")
	c.Require().NoError(h.fe.Run(), "dispatch tools frame")
}

func (h *editHarness) sendCompactFrame(operationID, message string) {
	h.t.Helper()
	c := assert.NewAborting(h.t)
	raw, err := json.Marshal(map[string]any{
		"type": "compact", "id": "frame-" + operationID, "operation_id": operationID,
		"message": message, "handover_bytes": len(message), "handover_source": "text",
	})
	c.Require().NoError(err, "marshal compact frame")
	h.fe.in = strings.NewReader(string(raw) + "\n")
	c.Require().NoError(h.fe.Run(), "dispatch compact frame")
}

// settle waits for everything the worker has queued, including a tool edit.
func (h *editHarness) settle() {
	h.t.Helper()
	done := make(chan struct{})
	go func() {
		h.engine.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(15 * time.Second):
		h.t.Fatal("engine did not settle")
	}
}

func (h *editHarness) prompt(text string) {
	h.t.Helper()
	h.engine.HandlePrompt(text)
	h.settle()
}

func (h *editHarness) history() []*conv.Node {
	h.t.Helper()
	rows, err := h.engine.conv.History(context.Background())
	assert.NewAborting(h.t).Require().NoError(err, "history")
	return rows
}

func (h *editHarness) toolbox() *tools.Toolbox {
	h.t.Helper()
	box, ok := h.engine.tools.(toolSetWithConvID).ToolSet.(*tools.Toolbox)
	assert.NewAborting(h.t).Require().True(ok, "engine tools must wrap a Toolbox")
	return box
}

func (h *editHarness) activeTool(name string) bool {
	return h.toolbox().Registry().Retains(name)
}

// toolNotices returns the rendered tools notices in the conversation, in order.
func (h *editHarness) toolNotices() []string {
	var out []string
	for _, n := range h.history() {
		if kind, body, ok := rowNoticeKind(n); ok && kind == inject.KindTools {
			out = append(out, body)
		}
	}
	return out
}

// rowNoticeKind classifies a user row holding exactly one injected envelope.
func rowNoticeKind(n *conv.Node) (inject.Kind, string, bool) {
	if n.Msg.Role != msg.User || len(n.Msg.Content) != 1 {
		return "", "", false
	}
	text, ok := n.Msg.Content[0].(msg.Text)
	if !ok {
		return "", "", false
	}
	return inject.Classify(text.Text)
}

func requestToolNames(req *msg.Request) []string {
	if req == nil {
		return nil
	}
	names := make([]string, 0, len(req.Tools))
	for _, d := range req.Tools {
		names = append(names, d.Name)
	}
	return names
}

// requestToolBytes renders a request's tool list so two lists can be compared
// byte for byte.
func requestToolBytes(req *msg.Request) []byte {
	if req == nil {
		return nil
	}
	b, err := json.Marshal(req.Tools)
	if err != nil {
		return nil
	}
	return b
}

// requestTranscript joins every text block of a request's messages in order.
func requestTranscript(req *msg.Request) string {
	if req == nil {
		return ""
	}
	var parts []string
	for _, m := range req.Messages {
		for _, b := range m.Content {
			if t, ok := b.(msg.Text); ok {
				parts = append(parts, t.Text)
			}
		}
	}
	return strings.Join(parts, "\n")
}

// toolResultsByID maps each tool_use id in the history to the text of its
// remembered result.
func toolResultsByID(rows []*conv.Node) map[string]string {
	out := map[string]string{}
	for _, n := range rows {
		for _, b := range n.Msg.Content {
			tr, ok := b.(msg.ToolResult)
			if !ok {
				continue
			}
			var parts []string
			for _, c := range tr.Content {
				if t, ok := c.(msg.Text); ok {
					parts = append(parts, t.Text)
				}
			}
			out[tr.ToolUseID] = strings.Join(parts, "")
		}
	}
	return out
}

// resultText returns the remembered result text of one tool call, failing the
// test when the call has none.
func resultText(t *testing.T, results map[string]string, id string) string {
	t.Helper()
	text, ok := results[id]
	assert.NewAborting(t).True(ok, "no tool result for %q; have %v", id, results)
	return text
}

// anthropicToolUseBody scripts an assistant message calling one tool.
func anthropicToolUseBody(id, name, input string) string {
	return fmt.Sprintf(`{"id":"msg_%s","type":"message","role":"assistant","model":"claude-x","stop_reason":"tool_use","content":[{"type":"tool_use","id":%q,"name":%q,"input":%s}],"usage":{"input_tokens":10,"output_tokens":5,"cache_read_input_tokens":0,"cache_creation_input_tokens":0}}`,
		id, id, name, input)
}

func strList(items ...string) *[]string {
	list := append([]string(nil), items...)
	return &list
}

func writeEditCwdFile(t *testing.T, cwd, name, body string) string {
	t.Helper()
	path := filepath.Join(cwd, name)
	assert.NewAborting(t).Require().NoError(os.WriteFile(path, []byte(body), 0o644), "write "+path)
	return path
}

func sortedNames(in []string) []string {
	out := append([]string(nil), in...)
	for i := 1; i < len(out); i++ {
		for j := i; j > 0 && out[j] < out[j-1]; j-- {
			out[j], out[j-1] = out[j-1], out[j]
		}
	}
	return out
}

func namesString(names []string) string {
	return "[" + strings.Join(sortedNames(names), " ") + "]"
}

func waitUntil(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestToolEditKeepsTheToolListUntilARebuild pins the cache rule: the request's
// tool list is byte-identical across an edit and differs at every rebuild
// (/clear, /compact, an agent-written compaction and a new BuildRuntime).
func TestToolEditKeepsTheToolListUntilARebuild(t *testing.T) {
	c := assert.NewAborting(t)
	h := newEditHarness(t, Selection{}, func(o *RuntimeOptions) {
		o.CommitCompaction = func(context.Context, conv.TxExec, string, string) error { return nil }
	},
		sampleEndTurn, sampleEndTurn, sampleEndTurn, sampleEndTurn, slashSummaryBody, sampleEndTurn, sampleEndTurn)

	h.prompt("first")
	c.Require().NotNil(h.sender.last(), "the first prompt's request")
	spawnBytes := requestToolBytes(h.sender.last())
	c.Contains(requestToolNames(h.sender.last()), "bash", "the spawn tool list must include bash")

	h.setSelection(Selection{Tools: strList("read")})
	h.sendToolsFrame()
	h.settle()
	h.prompt("second")
	afterEdit := requestToolBytes(h.sender.last())
	c.True(string(spawnBytes) == string(afterEdit), "the request's tool list changed across an edit:\n before %s\n after  %s", spawnBytes, afterEdit)

	h.prompt("/clear")
	h.prompt("after clear")
	afterClear := requestToolBytes(h.sender.last())
	c.Eq("[call_tool read]", namesString(requestToolNames(h.sender.last())), "the /clear rebuild must list the applied selection")
	c.False(string(afterClear) == string(spawnBytes), "/clear did not rebuild the tool list")

	// An edit after the clear changes the active tools without changing the
	// listed ones, so the next edit's list stays the same until a rebuild.
	h.setSelection(Selection{Tools: strList("bash")})
	h.sendToolsFrame()
	h.settle()
	h.prompt("after edit")
	afterSecondEdit := requestToolBytes(h.sender.last())
	c.True(string(afterSecondEdit) == string(afterClear), "a second edit changed the request's tool list")

	h.prompt("second after clear")
	h.prompt("/compact")
	h.prompt("after compact")
	afterCompact := requestToolBytes(h.sender.last())
	c.Eq("[bash call_tool]", namesString(requestToolNames(h.sender.last())), "the /compact rebuild must list the applied selection")
	c.False(string(afterCompact) == string(afterClear), "/compact did not rebuild the tool list")

	h.setSelection(Selection{Tools: strList("read", "Glob")})
	h.sendToolsFrame()
	h.settle()
	h.sendCompactFrame("op-edit-test", "handover text")
	h.settle()
	h.prompt("after agent compaction")
	afterAgentCompact := requestToolBytes(h.sender.last())
	c.Eq("[Glob call_tool read]", namesString(requestToolNames(h.sender.last())), "an agent-written compaction must list the applied selection")
	c.False(string(afterAgentCompact) == string(afterCompact), "an agent-written compaction did not rebuild the tool list")

	fresh := newEditHarness(t, Selection{Tools: strList("read", "Glob")}, nil, sampleEndTurn)
	fresh.prompt("fresh")
	c.Require().NotNil(fresh.sender.last(), "the fresh runtime's request")
	freshBytes := requestToolBytes(fresh.sender.last())
	c.False(string(freshBytes) == string(spawnBytes), "a new BuildRuntime must start from the edited list, not the old one")
	c.Eq("[Glob call_tool read]", namesString(requestToolNames(fresh.sender.last())), "a new BuildRuntime lists the selection")
}

// TestIdleToolEditMakesNoRequestAndCarriesTheNoticeIntoTheNextPrompt pins that
// an idle edit never wakes the agent: no model call, no turn frame, and the
// next prompt's request carries the notice before it.
func TestIdleToolEditMakesNoRequestAndCarriesTheNoticeIntoTheNextPrompt(t *testing.T) {
	c := assert.NewAborting(t)
	h := newEditHarness(t, Selection{}, nil, sampleEndTurn)

	h.setSelection(Selection{Tools: strList("read")})
	h.sendToolsFrame()
	h.settle()

	c.Eq(0, h.sender.count(), "an idle edit must not call the model")
	c.Eq("", strings.TrimSpace(h.out.String()), "an idle edit emits no turn frames")
	c.Len(h.toolNotices(), 1, "one notice message appended")

	h.prompt("go")
	c.Eq(1, h.sender.count(), "the next prompt makes the request")
	req := h.sender.at(0)
	text := requestTranscript(req)
	noticeAt := strings.Index(text, `source="tools"`)
	promptAt := strings.Index(text, "\ngo")
	c.Require().GreaterOrEqual(0, noticeAt, "the request must carry the tools notice; transcript:\n%s", text)
	c.True(promptAt < 0 || noticeAt < promptAt, "the notice must precede the prompt; transcript:\n%s", text)
	c.Contains(requestToolNames(req), "bash", "the edit must not change the request's tool list")
	c.Contains(requestToolNames(req), "read", "the edit must not change the request's tool list")
}

// TestToolEditDuringATurnAppliesAfterTheTurn pins the "current turn ends" rule:
// a tool removed by an edit made during a turn still runs in that turn and is
// refused in the next one.
func TestToolEditDuringATurnAppliesAfterTheTurn(t *testing.T) {
	c := assert.NewAborting(t)
	blocked := &blockingSender{started: make(chan struct{}), release: make(chan struct{}), blockAt: 1}
	h := newEditHarnessWithSender(t, blocked, Selection{}, nil)
	filePath := writeEditCwdFile(t, h.cwd, "data.txt", "read body")
	blocked.inner = scriptedSender(t,
		anthropicToolUseBody("t1", "read", fmt.Sprintf(`{"path":%q}`, filePath)),
		sampleEndTurn,
		anthropicToolUseBody("t2", "read", fmt.Sprintf(`{"path":%q}`, filePath)),
		sampleEndTurn,
	)

	h.engine.HandlePrompt("use the tool")
	select {
	case <-blocked.started:
	case <-time.After(5 * time.Second):
		t.Fatal("the turn's model call never arrived")
	}
	// The operator removes read while the turn is still waiting on the model.
	h.setSelection(Selection{Tools: strList("bash")})
	h.sendToolsFrame()
	close(blocked.release)
	h.settle()

	results := toolResultsByID(h.history())
	c.StrContains(resultText(t, results, "t1"), "read body", "a removed tool must still run in the turn it was removed during")
	c.Len(h.toolNotices(), 1, "the edit applied after the turn as one message")

	h.prompt("try again")
	results = toolResultsByID(h.history())
	c.Eq(`Error executing tool: "read" was removed by the operator`, resultText(t, results, "t2"),
		"a tool removed by the operator must be refused in the next turn")
}

// TestToolEditsInOneTurnAppendOneMessage pins coalescing: two stored edits
// during one turn append one message, and an edit put back before the turn ends
// appends none.
func TestToolEditsInOneTurnAppendOneMessage(t *testing.T) {
	t.Run("two edits", func(t *testing.T) {
		c := assert.NewAborting(t)
		blocked := &blockingSender{started: make(chan struct{}), release: make(chan struct{}), blockAt: 1}
		h := newEditHarnessWithSender(t, blocked, Selection{}, nil)
		blocked.inner = scriptedSender(t, anthropicToolUseBody("t1", "bash", `{"command":"true"}`), sampleEndTurn)

		h.engine.HandlePrompt("work")
		<-blocked.started
		h.setSelection(Selection{Tools: strList("read")})
		h.sendToolsFrame()
		h.setSelection(Selection{Tools: strList("bash")})
		h.sendToolsFrame()
		close(blocked.release)
		h.settle()

		notices := h.toolNotices()
		c.Require().Len(notices, 1, "two edits in one turn must append one message")
		c.StrContains(notices[0], "Removed:", "the notice must describe the change")
		c.NotStrContains(notices[0], "Removed: bash", "the notice must describe the final selection, not the first one")
		c.True(h.activeTool("bash"), "the final selection is active")
		c.False(h.activeTool("read"), "the first selection must not be active")
	})

	t.Run("edit put back", func(t *testing.T) {
		c := assert.NewAborting(t)
		blocked := &blockingSender{started: make(chan struct{}), release: make(chan struct{}), blockAt: 1}
		h := newEditHarnessWithSender(t, blocked, Selection{}, nil)
		blocked.inner = scriptedSender(t, anthropicToolUseBody("t1", "bash", `{"command":"true"}`), sampleEndTurn)

		h.engine.HandlePrompt("work")
		<-blocked.started
		h.setSelection(Selection{Tools: strList("read")})
		h.sendToolsFrame()
		h.setSelection(Selection{})
		h.sendToolsFrame()
		close(blocked.release)
		h.settle()

		c.Empty(h.toolNotices(), "an edit put back before the turn ends appends no message")
		c.NotStrContains(h.out.String(), "agent_error", "a put-back edit must not error")
		c.True(h.activeTool("bash"), "the applied tools stays the spawn's")
		c.True(h.activeTool("read"), "the applied tools stays the spawn's")
	})
}

// TestAutomaticCompactionInsideATurnKeepsTheAppliedSelection pins that a
// rebuild follows the selection last applied, not a newer stored one, and that
// the edit then applies after the turn.
func TestAutomaticCompactionInsideATurnKeepsTheAppliedSelection(t *testing.T) {
	c := assert.NewAborting(t)
	blocked := &blockingSender{started: make(chan struct{}), release: make(chan struct{}), blockAt: 1}
	h := newEditHarnessWithSender(t, blocked, Selection{Tools: strList("bash")}, func(o *RuntimeOptions) {
		o.ContextWindow = 100_000
	})
	blocked.inner = scriptedSender(t,
		slashSummaryBody, // the proactive compaction summary
		anthropicToolUseBody("t1", "bash", `{"command":"echo hi"}`),
		sampleEndTurn, // iteration 2, after the compaction's rebuild
		sampleEndTurn, // the prompt after the edit
	)
	big := strings.Repeat("x", 100_000)
	c.Require().NoError(h.engine.conv.SeedHistory(context.Background(), []msg.Message{
		{Role: msg.User, Content: []msg.Block{msg.Text{Text: big}}},
		{Role: msg.Assistant, Content: []msg.Block{msg.Text{Text: big}}},
		{Role: msg.User, Content: []msg.Block{msg.Text{Text: big}}},
		{Role: msg.Assistant, Content: []msg.Block{msg.Text{Text: big}}},
	}), "seed history")

	h.engine.HandlePrompt("go")
	<-blocked.started
	h.setSelection(Selection{Tools: strList("read")})
	h.sendToolsFrame()
	close(blocked.release)
	h.settle()

	// Request 0 is the summary; 1 is iteration 1 (whose own tool list was read
	// before the compaction); 2 is iteration 2, whose list the rebuild set.
	c.Require().GreaterOrEqual(h.sender.count(), 3, "expected the summary, iteration 1 and iteration 2 requests")
	rebuildReq := h.sender.at(2)
	c.Contains(requestToolNames(rebuildReq), "bash", "the rebuild must keep the applied selection's tool")
	c.NotContains(requestToolNames(rebuildReq), "read", "the rebuild must not use a newer stored selection")

	c.Len(h.toolNotices(), 1, "the edit applied after the turn")
	c.True(h.activeTool("read"), "the edit is active after the turn")
	c.False(h.activeTool("bash"), "the removed tool is inactive after the turn")

	h.prompt("next")
	after := h.sender.last()
	c.Eq("[bash call_tool]", namesString(requestToolNames(after)), "the edit did not change the request's tool list")
	c.StrContains(requestTranscript(after), "TOOLS CHANGED by the operator.", "the next prompt carries the notice")
}

// TestCompactionInsideATurnSendsTheNewMCPListOnTheNextCall pins that a
// compaction inside a turn changes the request's tool list at the rebuild and
// not one call later: the summary call keeps the previous list, and the FIRST
// real request after it carries the reloaded MCP tools. It fails if a send
// resolves its definitions at entry.
func TestCompactionInsideATurnSendsTheNewMCPListOnTheNextCall(t *testing.T) {
	c := assert.NewAborting(t)
	var calls atomic.Int32
	h := newEditHarness(t, Selection{}, func(o *RuntimeOptions) {
		o.ContextWindow = 100_000
		o.MCPSource = func(context.Context, []string, Selection) ([]tools.MCPServer, []string) {
			if calls.Add(1) == 1 {
				return []tools.MCPServer{editSavedMCPServer("srva", "a")}, nil
			}
			return []tools.MCPServer{editSavedMCPServer("srvb", "b")}, nil
		}
	},
		slashSummaryBody,
		anthropicToolUseBody("t1", "bash", `{"command":"echo hi"}`),
		sampleEndTurn,
	)
	big := strings.Repeat("x", 100_000)
	c.Require().NoError(h.engine.conv.SeedHistory(context.Background(), []msg.Message{
		{Role: msg.User, Content: []msg.Block{msg.Text{Text: big}}},
		{Role: msg.Assistant, Content: []msg.Block{msg.Text{Text: big}}},
		{Role: msg.User, Content: []msg.Block{msg.Text{Text: big}}},
		{Role: msg.Assistant, Content: []msg.Block{msg.Text{Text: big}}},
	}), "seed history")

	h.prompt("go")
	c.Require().GreaterOrEqual(h.sender.count(), 3, "expected the summary and both turn calls")
	summary := h.sender.at(0)
	c.Contains(requestToolNames(summary), "mcp__srva__a", "the summary call keeps the pre-compaction list")
	c.NotContains(requestToolNames(summary), "mcp__srvb__b", "the summary call must not send the new MCP list")
	first := h.sender.at(1)
	c.Contains(requestToolNames(first), "mcp__srvb__b", "the FIRST request after the summary sends the new MCP list")
	c.NotContains(requestToolNames(first), "mcp__srva__a", "that request must drop the old MCP list")
	c.True(calls.Load() >= 2, "the compaction's rebuild must re-resolve the MCP servers")
}

// editOverflowSender fails the first request of a turn as the API's
// prompt-too-large rejection and delegates every later one, so a test can take
// the reactive compaction path with a short history.
type editOverflowSender struct {
	inner llm.Sender

	mu     sync.Mutex
	failed bool
}

func (s *editOverflowSender) fail() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failed {
		return false
	}
	s.failed = true
	return true
}

func (s *editOverflowSender) Send(ctx context.Context, req *msg.Request, opts msg.EncodeOptions) (*msg.Response, error) {
	if s.fail() {
		return nil, &msg.APIError{Status: 413, Kind: msg.ErrPromptTooLarge, Message: "prompt is too long: too many tokens"}
	}
	return s.inner.Send(ctx, req, opts)
}

func (s *editOverflowSender) Stream(ctx context.Context, req *msg.Request, opts msg.EncodeOptions) (msg.StreamDecoder, error) {
	if s.fail() {
		return nil, &msg.APIError{Status: 413, Kind: msg.ErrPromptTooLarge, Message: "prompt is too long: too many tokens"}
	}
	return s.inner.Stream(ctx, req, opts)
}

// TestOverflowCompactionSendsTheNewMCPListOnTheFirstRequestAfterTheSummary
// pins the reactive compaction path with the same rule as the proactive one:
// the summary call keeps the pre-compaction tool list and the first real
// request after it sends the reloaded one. It fails if the overflow retry is
// assembled from the definitions the send resolved at entry.
func TestOverflowCompactionSendsTheNewMCPListOnTheFirstRequestAfterTheSummary(t *testing.T) {
	c := assert.NewAborting(t)
	var calls atomic.Int32
	inner := &editOverflowSender{inner: scriptedSender(t, slashSummaryBody, sampleEndTurn)}
	h := newEditHarnessWithSender(t, inner, Selection{}, func(o *RuntimeOptions) {
		o.ContextWindow = 100_000
		o.MCPSource = func(context.Context, []string, Selection) ([]tools.MCPServer, []string) {
			if calls.Add(1) == 1 {
				return []tools.MCPServer{editSavedMCPServer("srva", "a")}, nil
			}
			return []tools.MCPServer{editSavedMCPServer("srvb", "b")}, nil
		}
	})

	c.Require().NoError(h.engine.conv.SeedHistory(context.Background(), []msg.Message{
		{Role: msg.User, Content: []msg.Block{msg.Text{Text: "earlier question"}}},
		{Role: msg.Assistant, Content: []msg.Block{msg.Text{Text: "earlier answer"}}},
		{Role: msg.User, Content: []msg.Block{msg.Text{Text: "another question"}}},
		{Role: msg.Assistant, Content: []msg.Block{msg.Text{Text: "another answer"}}},
	}), "seed history")

	h.prompt("go")
	c.Require().GreaterOrEqual(h.sender.count(), 3, "expected the rejected request, the summary and the retried request")
	rejected := h.sender.at(0)
	c.Contains(requestToolNames(rejected), "mcp__srva__a", "the rejected request carried the pre-compaction list")
	summary := h.sender.at(1)
	c.StrContains(requestTranscript(summary), "CRITICAL: Respond with TEXT ONLY", "request 1 is the compaction summary")
	c.Contains(requestToolNames(summary), "mcp__srva__a", "the summary call keeps the pre-compaction list")
	c.NotContains(requestToolNames(summary), "mcp__srvb__b", "the summary call must not send the new MCP list")
	first := h.sender.at(2)
	c.Contains(requestToolNames(first), "mcp__srvb__b", "the FIRST request after the summary sends the new MCP list")
	c.NotContains(requestToolNames(first), "mcp__srva__a", "that request must drop the old MCP list")
	c.True(calls.Load() >= 2, "the compaction's rebuild must re-resolve the MCP servers")
}

// editSavedMCPServer builds an offline server with a saved tool list, so its
// tools register without a connection.
func editSavedMCPServer(name, tool string) tools.MCPServer {
	return tools.MCPServer{
		Name:   name,
		Digest: "digest-" + name,
		Dial: func(context.Context) (mcp.Transport, error) {
			return nil, errors.New("offline")
		},
		Load: func(context.Context) ([]tools.MCPTool, bool) {
			return []tools.MCPTool{{
				Name:        tool,
				Description: name + " " + tool,
				InputSchema: json.RawMessage(`{"type":"object"}`),
			}}, true
		},
	}
}

// TestCompactEntryRunsBeforeAPendingEdit pins queue order: a pending compact
// entry runs before the edit queued ahead of it.
func TestCompactEntryRunsBeforeAPendingEdit(t *testing.T) {
	c := assert.NewAborting(t)
	blocked := &blockingSender{started: make(chan struct{}), release: make(chan struct{}), blockAt: 1}
	h := newEditHarnessWithSender(t, blocked, Selection{}, func(o *RuntimeOptions) {
		o.CommitCompaction = func(context.Context, conv.TxExec, string, string) error { return nil }
	})
	blocked.inner = scriptedSender(t, anthropicToolUseBody("t1", "bash", `{"command":"true"}`), sampleEndTurn)

	h.engine.HandlePrompt("work")
	<-blocked.started
	h.setSelection(Selection{Tools: strList("read")})
	h.sendToolsFrame()
	h.sendCompactFrame("op-order", "handover text")
	close(blocked.release)
	h.settle()

	rows := h.history()
	noticeAt, boundaryAt := -1, -1
	for i, n := range rows {
		if kind, _, ok := rowNoticeKind(n); ok && kind == inject.KindTools {
			noticeAt = i
		}
		if conv.IsClearBoundary(n) {
			boundaryAt = i
		}
	}
	c.Require().GreaterOrEqual(0, noticeAt, "the edit message is missing")
	c.Require().GreaterOrEqual(0, boundaryAt, "the compaction boundary is missing")
	c.True(boundaryAt < noticeAt, "the pending compact entry must run before the edit (boundary at %d, notice at %d)", boundaryAt, noticeAt)
	c.True(h.activeTool("read"), "the edit applied after the compaction")
}

// TestToolAddedRunsThroughCallToolAndRefusals pins the call_tool path: a tool
// added after the rebuild is announced with its definition and called through
// call_tool, and a bad argument object, a string of arguments, call_tool
// itself, a removed tool and an unknown tool each answer one refusal.
func TestToolAddedRunsThroughCallToolAndRefusals(t *testing.T) {
	c := assert.NewAborting(t)
	dir := t.TempDir()
	filePath := writeEditCwdFile(t, dir, "data.txt", "read body")
	readCall := fmt.Sprintf(`{"name":"read","arguments":{"path":%q}}`, filePath)
	readStringCall := fmt.Sprintf(`{"name":"read","arguments":%q}`, fmt.Sprintf(`{"path":%q}`, filePath))
	h := newEditHarness(t, Selection{Tools: strList("bash")}, func(o *RuntimeOptions) {
		o.Cwd = dir
	},
		anthropicToolUseBody("c1", "call_tool", readCall),
		anthropicToolUseBody("c2", "call_tool", `{"name":"bash","arguments":{"command":"echo direct"}}`),
		anthropicToolUseBody("c3", "call_tool", `{"name":"bash","arguments":{}}`),
		anthropicToolUseBody("c4", "call_tool", `{"name":"call_tool","arguments":{}}`),
		anthropicToolUseBody("c5", "call_tool", readStringCall),
		sampleEndTurn,
		anthropicToolUseBody("c6", "call_tool", readCall),
		anthropicToolUseBody("c7", "call_tool", `{"name":"nope","arguments":{}}`),
		sampleEndTurn,
	)

	h.setSelection(Selection{Tools: strList("bash", "read")})
	h.sendToolsFrame()
	h.settle()
	notices := h.toolNotices()
	c.Require().Len(notices, 1, "one notice for the added tool")
	c.StrContains(notices[0], `"name":"read"`, "an added tool's definition must be announced")
	c.StrContains(notices[0], "Added. Call these through call_tool", "an added tool is called through call_tool")

	h.prompt("call the added tool")
	results := toolResultsByID(h.history())
	c.StrContains(resultText(t, results, "c1"), "read body", "an added tool runs through call_tool")
	c.StrContains(resultText(t, results, "c2"), "direct", "call_tool reaches a listed tool too")
	c.Eq(`Error executing tool: bash: arguments: missing required "command"`, resultText(t, results, "c3"), "bad arguments")
	c.Eq("Error executing tool: call_tool cannot call itself", resultText(t, results, "c4"), "call_tool naming itself")
	c.StrContains(resultText(t, results, "c5"), "read body", "arguments sent as a JSON string are accepted")

	// Remove read, then call it and an unknown tool through call_tool.
	h.setSelection(Selection{Tools: strList("bash")})
	h.sendToolsFrame()
	h.settle()
	h.prompt("after removal")
	results = toolResultsByID(h.history())
	c.Eq(`Error executing tool: "read" was removed by the operator`, resultText(t, results, "c6"), "a removed tool through call_tool")
	c.Eq(`Error executing tool: unknown tool "nope"`, resultText(t, results, "c7"), "an unknown tool through call_tool")
}

// toolFrameNames returns the tool name of every frame of the given type, in
// frame order.
func toolFrameNames(t *testing.T, out, frameType string) []string {
	t.Helper()
	c := assert.NewAborting(t)
	var names []string
	for _, l := range strings.Split(strings.TrimSpace(out), "\n") {
		if l == "" {
			continue
		}
		var f struct {
			Type     string `json:"type"`
			ToolName string `json:"toolName"`
		}
		c.NoError(json.Unmarshal([]byte(l), &f), "bad frame %q", l)
		if f.Type == frameType {
			names = append(names, f.ToolName)
		}
	}
	return names
}

// nativeToolStartNames returns the tool name of every ToolExecutionStart event
// the sink received, in order. ToolExecutionEnd carries no name: it answers the
// id its start named.
func nativeToolStartNames(events []*rafikiv1.Event) []string {
	var names []string
	for _, ev := range events {
		if ts := ev.GetToolExecutionStart(); ts != nil {
			names = append(names, ts.GetName())
		}
	}
	return names
}

// nativeToolEndIDs returns the tool use id of every ToolExecutionEnd event the
// sink received, in order.
func nativeToolEndIDs(events []*rafikiv1.Event) []string {
	var ids []string
	for _, ev := range events {
		if te := ev.GetToolExecutionEnd(); te != nil {
			ids = append(ids, te.GetToolUseId())
		}
	}
	return ids
}

// TestRefusedCallToolNamesTheRealToolInTheLiveEvents pins that a refused
// call_tool wears the name of the tool it asked for in everything a client
// watches live, exactly as history and the stored block already name it. The
// result is still the refusal and nothing executes.
func TestRefusedCallToolNamesTheRealToolInTheLiveEvents(t *testing.T) {
	c := assert.NewAborting(t)
	sink := &recordingSink{}
	h := newEditHarness(t, Selection{Tools: strList("bash", "read")}, func(o *RuntimeOptions) {
		o.NativeSink = sink
	},
		anthropicToolUseBody("c1", "call_tool", `{"name":"read","arguments":{"path":"/no/such/file"}}`),
		anthropicToolUseBody("c2", "call_tool", `{"name":"nope","arguments":{}}`),
		anthropicToolUseBody("c3", "call_tool", `{"name":"call_tool","arguments":{}}`),
		sampleEndTurn,
	)

	// Remove read so each call is refused: a removed tool, an unknown tool and
	// call_tool naming itself.
	h.setSelection(Selection{Tools: strList("bash")})
	h.sendToolsFrame()
	h.settle()
	h.prompt("call the removed tools")

	results := toolResultsByID(h.history())
	c.Eq(`Error executing tool: "read" was removed by the operator`, resultText(t, results, "c1"), "a removed tool's refusal")
	c.Eq(`Error executing tool: unknown tool "nope"`, resultText(t, results, "c2"), "an unknown tool's refusal")
	c.Eq("Error executing tool: call_tool cannot call itself", resultText(t, results, "c3"), "call_tool naming itself")

	want := []string{"read", "nope", "call_tool"}
	c.EqDeep(want, toolFrameNames(t, h.out.String(), "tool_execution_start"), "tool_execution_start names the real tool")
	c.EqDeep(want, toolFrameNames(t, h.out.String(), "tool_execution_end"), "tool_execution_end names the real tool")
	c.EqDeep(want, nativeToolStartNames(sink.events), "ToolExecutionStart names the real tool")
	c.EqDeep([]string{"c1", "c2", "c3"}, nativeToolEndIDs(sink.events), "ToolExecutionEnd answers the same calls")
}

// TestToolRemovedAndAddedBackIsCalledDirectly pins that a tool removed and
// later added back is announced as available again without its definition, and
// runs as a direct call because it is still listed.
func TestToolRemovedAndAddedBackIsCalledDirectly(t *testing.T) {
	c := assert.NewAborting(t)
	h := newEditHarness(t, Selection{Tools: strList("bash")}, nil,
		anthropicToolUseBody("d1", "bash", `{"command":"echo direct"}`),
		sampleEndTurn,
	)

	h.setSelection(Selection{Tools: strList()})
	h.sendToolsFrame()
	h.settle()
	notices := h.toolNotices()
	c.Require().Len(notices, 1, "the removal message")
	c.StrContains(notices[0], "Removed: bash", "the removal must name bash")

	h.setSelection(Selection{Tools: strList("bash")})
	h.sendToolsFrame()
	h.settle()
	notices = h.toolNotices()
	c.Require().Len(notices, 2, "the add-back message")
	c.StrContains(notices[1], "Available: bash. Call them directly.", "an added-back listed tool is called directly")
	c.NotStrContains(notices[1], "Added. Call these through call_tool", "no definition is announced for a listed tool")

	h.prompt("run bash")
	results := toolResultsByID(h.history())
	out := resultText(t, results, "d1")
	c.StrContains(out, "direct", "a removed and added back tool runs as a direct call")
	c.NotStrContains(out, "Error executing tool", "the direct call must succeed")
}

// TestToolEditFromNoToolsChangesTheListWithoutDefinitions pins an agent
// spawned with no tools: it has no call_tool, so its first edit changes the
// request's tool list and announces the new tools as directly callable.
func TestToolEditFromNoToolsChangesTheListWithoutDefinitions(t *testing.T) {
	c := assert.NewAborting(t)
	h := newEditHarness(t, Selection{}, func(o *RuntimeOptions) {
		o.NoBuiltinTools = true
	}, sampleEndTurn, sampleEndTurn)

	h.prompt("hi")
	c.Require().NotNil(h.sender.at(0), "the first request")
	c.Empty(requestToolNames(h.sender.at(0)), "an agent with no tools has an empty tool list")

	h.setSelection(Selection{Tools: strList("read")})
	h.sendToolsFrame()
	h.settle()
	notices := h.toolNotices()
	c.Require().Len(notices, 1, "one notice for the first tools")
	c.StrContains(notices[0], "Available: read. Call them directly.", "the added tool is called directly")
	c.NotStrContains(notices[0], "Added. Call these through call_tool", "no definitions when nothing was listed")

	h.prompt("again")
	last := h.sender.last()
	c.Eq("[call_tool read]", namesString(requestToolNames(last)), "an agent with no tools gets a rebuilt tool list")
	c.StrContains(requestTranscript(last), "TOOLS CHANGED by the operator.", "the next prompt carries the notice")
}

// editFailAppendBackend is an in-memory conversation backend that refuses
// every commit while fail is set, so a test can make the edit's message append
// fail. It ensures the conversation on first touch because it is handed in
// beside a real pool, where the conversation id is minted by the capture store.
type editFailAppendBackend struct {
	*conv.MemBackend
	fail atomic.Bool
}

func (b *editFailAppendBackend) State(ctx context.Context, convID string) (conv.State, error) {
	b.Ensure(convID)
	return b.MemBackend.State(ctx, convID)
}

func (b *editFailAppendBackend) Commit(ctx context.Context, c conv.Commit) (time.Time, error) {
	if b.fail.Load() {
		return time.Time{}, errors.New("append refused for test")
	}
	b.Ensure(c.ConversationID)
	return b.MemBackend.Commit(ctx, c)
}

// editCountingTransport counts the connections a dial made and closed, so a
// test can see that a failed edit closed the MCP client it created.
type editCountingTransport struct {
	inner  mcp.Transport
	dials  *atomic.Int32
	closes *atomic.Int32
}

func (t *editCountingTransport) Connect(ctx context.Context) (mcp.Connection, error) {
	conn, err := t.inner.Connect(ctx)
	if err != nil {
		return nil, err
	}
	t.dials.Add(1)
	return &editCountingConn{Connection: conn, closes: t.closes}, nil
}

type editCountingConn struct {
	mcp.Connection
	closes *atomic.Int32
}

func (c *editCountingConn) Close() error {
	c.closes.Add(1)
	return c.Connection.Close()
}

// editLiveMCPServer builds a reachable server whose connections are counted.
func editLiveMCPServer(t *testing.T, name, tool string, dials, closes *atomic.Int32) tools.MCPServer {
	t.Helper()
	server := mcp.NewServer(&mcp.Implementation{Name: name}, nil)
	mcp.AddTool(server, &mcp.Tool{Name: tool, Description: name + " " + tool},
		func(_ context.Context, _ *mcp.CallToolRequest, _ any) (*mcp.CallToolResult, any, error) {
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "ok"}}}, nil, nil
		})
	return tools.MCPServer{
		Name:   name,
		Digest: "digest-" + name,
		Dial: func(ctx context.Context) (mcp.Transport, error) {
			inner, err := inMemoryDial(server)(ctx, name, tools.MCPServerConfig{})
			if err != nil {
				return nil, err
			}
			return &editCountingTransport{inner: inner, dials: dials, closes: closes}, nil
		},
	}
}

// TestFailedToolEditAppendKeepsOldToolsClosesTheNewClientAndRetries pins the
// failure path: a failed append discards the prepared reload, closes the new
// MCP client, keeps the old tools and selection, emits a maintenance error,
// and the worker tries once more before the next prompt.
func TestFailedToolEditAppendKeepsOldToolsClosesTheNewClientAndRetries(t *testing.T) {
	c := assert.NewAborting(t)
	pool, _ := dbTestPool(t)
	backend := &editFailAppendBackend{MemBackend: conv.NewMemBackend()}
	var dials, closes atomic.Int32
	var warningsMu sync.Mutex
	var warnings []string
	newServer := editLiveMCPServer(t, "new", "newtool", &dials, &closes)
	h := newEditHarness(t, Selection{}, func(o *RuntimeOptions) {
		o.Pool = pool
		o.Ref = "edit-fail-append"
		o.ConvStore = conv.NewStore(backend, conv.Options{})
		o.MCPSource = func(_ context.Context, _ []string, sel Selection) ([]tools.MCPServer, []string) {
			if sel.MCPServers == nil {
				return []tools.MCPServer{editSavedMCPServer("old", "oldtool")}, nil
			}
			return []tools.MCPServer{newServer}, nil
		}
		o.MCPWarn = func(ws []string) {
			warningsMu.Lock()
			warnings = append(warnings, ws...)
			warningsMu.Unlock()
		}
	}, sampleEndTurn, sampleEndTurn)
	c.True(h.activeTool("mcp__old__oldtool"), "the spawn server's tool is active")
	h.prompt("start")

	backend.fail.Store(true)
	h.setSelection(Selection{MCPServers: strList("new")})
	h.sendToolsFrame()
	h.settle()

	c.Empty(h.toolNotices(), "a failed append must leave no message")
	c.True(h.activeTool("mcp__old__oldtool"), "a failed edit keeps the old tools")
	c.False(h.activeTool("mcp__new__newtool"), "a failed edit must not commit the new tools")
	waitUntil(t, "the discarded MCP client to close", func() bool { return closes.Load() >= 1 })
	c.StrContains(h.out.String(), `"type":"agent_error"`, "a failed edit emits a maintenance error")
	c.StrContains(h.out.String(), `"error":"tools: `, "the maintenance error is prefixed tools: ")
	c.StrContains(h.out.String(), "append refused for test", "the maintenance error names the failure")

	// The next prompt retries once before it runs, and its failure does not
	// stop the retry.
	backend.fail.Store(false)
	h.prompt("after")
	c.Eq(2, h.sender.count(), "the prompt ran after the retry")
	c.True(h.activeTool("mcp__new__newtool"), "the retry applied the edit")
	c.False(h.activeTool("mcp__old__oldtool"), "the retry removed the old tools")
	c.True(dials.Load() >= 2, "the retry dialled the new server again")
	notices := h.toolNotices()
	c.Require().Len(notices, 1, "the retry appended the notice")
	rows := h.history()
	c.Eq("after", firstUserText(t, rows[len(rows)-2]), "the prompt row follows the notice")
	kind, _, ok := rowNoticeKind(rows[len(rows)-3])
	c.True(ok && kind == inject.KindTools, "the retry's notice precedes the prompt row")
}

// firstUserText returns the first text block of a row.
func firstUserText(t *testing.T, n *conv.Node) string {
	t.Helper()
	for _, b := range n.Msg.Content {
		if text, ok := b.(msg.Text); ok {
			return text.Text
		}
	}
	t.Fatalf("row has no text block: %+v", n.Msg.Content)
	return ""
}

// TestUnreachableMCPServerIsLeftOutWithAWarning pins that an added server that
// cannot be reached and has no saved tool list is left out of the message and
// the operator gets the existing warning.
func TestUnreachableMCPServerIsLeftOutWithAWarning(t *testing.T) {
	c := assert.NewAborting(t)
	var warningsMu sync.Mutex
	var warnings []string
	h := newEditHarness(t, Selection{}, func(o *RuntimeOptions) {
		o.MCPSource = func(_ context.Context, _ []string, sel Selection) ([]tools.MCPServer, []string) {
			if sel.MCPServers == nil {
				return nil, nil
			}
			return []tools.MCPServer{{
				Name:   "gone",
				Digest: "digest-gone",
				Dial: func(context.Context) (mcp.Transport, error) {
					return nil, errors.New("offline")
				},
				Load: func(context.Context) ([]tools.MCPTool, bool) { return nil, false },
			}}, nil
		}
		o.MCPWarn = func(ws []string) {
			warningsMu.Lock()
			warnings = append(warnings, ws...)
			warningsMu.Unlock()
		}
	}, sampleEndTurn)

	h.setSelection(Selection{Tools: strList("read"), MCPServers: strList("gone")})
	h.sendToolsFrame()
	h.settle()

	warningsMu.Lock()
	got := append([]string(nil), warnings...)
	warningsMu.Unlock()
	c.True(len(got) > 0, "an unreachable server must warn through MCPWarn")
	c.StrContains(strings.Join(got, "\n"), `MCP server "gone" is not available and has no saved tool list`,
		"the warning must name the unreachable server")
	notices := h.toolNotices()
	c.Require().Len(notices, 1, "the edit still applies its other changes")
	c.NotStrContains(notices[0], "gone", "an unreachable server is left out of the message")
	c.True(h.activeTool("read"), "the reachable part of the edit applied")
}

// TestSteerArrivingDuringAnEditConnectIsDelivered pins that a steer buffered
// while the edit connects is requeued and delivered.
func TestSteerArrivingDuringAnEditConnectIsDelivered(t *testing.T) {
	c := assert.NewAborting(t)
	entered := make(chan struct{})
	release := make(chan struct{})
	h := newEditHarness(t, Selection{}, func(o *RuntimeOptions) {
		o.MCPSource = func(_ context.Context, _ []string, sel Selection) ([]tools.MCPServer, []string) {
			if sel.MCPServers == nil {
				return nil, nil
			}
			select {
			case <-entered:
			default:
				close(entered)
			}
			<-release
			return nil, nil
		}
	}, sampleEndTurn)

	h.setSelection(Selection{Tools: strList("read"), MCPServers: strList("s")})
	h.sendToolsFrame()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the edit never reached its connect")
	}
	h.engine.HandleSteer("mid edit steer")
	close(release)
	h.settle()

	c.Eq(1, h.sender.count(), "the buffered steer ran a turn")
	c.StrContains(requestTranscript(h.sender.at(0)), "mid edit steer", "the steer that arrived during the edit must be delivered")
}

// newDBEditHarness builds a DB-backed harness that reattaches its conversation
// by external ref, so a second one over the same ref is a restart.
func newDBEditHarness(t *testing.T, pool *pgxpool.Pool, ref string, mutate func(*RuntimeOptions), bodies ...string) *editHarness {
	t.Helper()
	c := assert.NewAborting(t)
	silenceSlog(t)
	cwd := t.TempDir()
	h := &editHarness{t: t, cwd: cwd, sel: Selection{}}
	h.sender = &editRequestSender{inner: scriptedSender(t, bodies...)}
	h.out = &syncBuffer{}
	h.fe = NewFrontend(strings.NewReader(""), h.out, nil)
	opts := RuntimeOptions{
		Model:              "anthropic/claude-sonnet-4-5",
		Cwd:                cwd,
		Ref:                ref,
		SpillDir:           t.TempDir(),
		Pool:               pool,
		AutoResume:         true,
		NoSkills:           true,
		NoContextFiles:     true,
		NoLSP:              true,
		InProcessWorkspace: true,
		Providers:          providers.Default(),
		Catalog:            editSeededCatalog(),
		ProviderSenders:    map[string]llm.Sender{"anthropic": h.sender},
		Selection:          h.selection,
	}
	if mutate != nil {
		mutate(&opts)
	}
	h.opts = opts
	eng, shutdown, err := BuildRuntime(context.Background(), h.fe, opts)
	c.Require().NoError(err, "BuildRuntime")
	h.engine = eng
	h.shutdown = shutdown
	t.Cleanup(func() {
		eng.Close()
		shutdown()
	})
	return h
}

// TestRestartAfterAToolEdit pins the three restart outcomes: an edit made at
// idle leaves the agent idle (no model call), an interrupted turn still
// resumes, and a prefilled agent does not run without its task.
func TestRestartAfterAToolEdit(t *testing.T) {
	t.Run("idle stays idle", func(t *testing.T) {
		c := assert.NewAborting(t)
		pool, _ := dbTestPool(t)
		ref := "edit-restart-idle"

		first := newDBEditHarness(t, pool, ref, nil, sampleEndTurn)
		first.prompt("hello")
		first.setSelection(Selection{Tools: strList("read")})
		first.sendToolsFrame()
		first.settle()
		c.Require().Len(first.toolNotices(), 1, "the edit message landed")

		second := newDBEditHarness(t, pool, ref, nil, sampleEndTurn)
		time.Sleep(500 * time.Millisecond)
		c.Eq(0, second.sender.count(), "a restart after an idle edit must not call the model for the notice")
	})

	t.Run("interrupted turn resumes", func(t *testing.T) {
		c := assert.NewAborting(t)
		pool, _ := dbTestPool(t)
		ref := "edit-restart-interrupted"
		ctx := context.Background()

		seed := prefillDBSeedClient(t, pool)
		seedConv, err := seed.Conversation(ctx, llm.Entrypoint("agent"), llm.ByExternalRef(ref))
		c.Require().NoError(err, "seed conversation")
		c.Require().NoError(seedConv.SeedHistory(ctx, []msg.Message{
			{Role: msg.User, Content: []msg.Block{msg.Text{Text: "interrupted work"}}},
			{Role: msg.Assistant, Content: []msg.Block{msg.ToolUse{ID: "toolu_1", Name: "bash", Input: json.RawMessage(`{"command":"true"}`)}}},
		}), "seed dangling tool_use")
		notice, err := inject.Render(inject.KindTools, "TOOLS CHANGED by the operator.\nRemoved: read. Calls to them are refused.")
		c.Require().NoError(err, "render notice")
		_, err = seedConv.AppendUser(ctx, []msg.Block{msg.Text{Text: notice}})
		c.Require().NoError(err, "append trailing tools notice")

		second := newDBEditHarness(t, pool, ref, nil, sampleEndTurn)
		waitUntil(t, "the interrupted turn to resume", func() bool { return second.sender.count() == 1 })
	})

	t.Run("prefilled agent does not run without its task", func(t *testing.T) {
		c := assert.NewAborting(t)
		pool, _ := dbTestPool(t)
		ref := "edit-restart-prefill"
		ctx := context.Background()

		seed := prefillDBSeedClient(t, pool)
		seedConv, err := seed.Conversation(ctx, llm.Entrypoint("agent"), llm.ByExternalRef(ref))
		c.Require().NoError(err, "seed conversation")
		c.Require().NoError(seedConv.SeedHistory(ctx, prefillSeedRows("/tmp/a.txt")), "seed prefill rows")
		notice, err := inject.Render(inject.KindTools, "TOOLS CHANGED by the operator.\nRemoved: read. Calls to them are refused.")
		c.Require().NoError(err, "render notice")
		_, err = seedConv.AppendUser(ctx, []msg.Block{msg.Text{Text: notice}})
		c.Require().NoError(err, "append trailing tools notice")

		second := newDBEditHarness(t, pool, ref, func(o *RuntimeOptions) {
			o.Prefill = []protocol.PrefillRead{{Path: "/tmp/a.txt"}}
		}, sampleEndTurn)
		time.Sleep(500 * time.Millisecond)
		c.Eq(0, second.sender.count(), "a restart after an edit must not continue a complete pre-fill")
		rows, err := second.engine.conv.History(ctx)
		c.Require().NoError(err, "history")
		c.Len(rows, 4, "the prefill rows and the notice are untouched")
	})
}

// TestWithSelectionMapsTheThreeStates pins the selection mapping: all clears
// the allowlist, none sets the No flag, and a list is comma-joined with the No
// flag cleared. A nil list leaves the spawn's own choice.
func TestWithSelectionMapsTheThreeStates(t *testing.T) {
	c := assert.NewAborting(t)
	base := RuntimeOptions{Tools: "bash,read", Skills: "one", NoBuiltinTools: true, NoSkills: true}

	same := base.WithSelection(Selection{})
	c.Eq("bash,read", same.Tools, "a nil Tools list leaves the spawn's allowlist")
	c.True(same.NoBuiltinTools, "a nil Tools list leaves the spawn's No flag")
	c.Eq("one", same.Skills, "a nil Skills list leaves the spawn's allowlist")
	c.True(same.NoSkills, "a nil Skills list leaves the spawn's No flag")

	all := base.WithSelection(Selection{Tools: strList("all"), Skills: strList("all")})
	c.Eq("", all.Tools, "tools all is the empty allowlist")
	c.False(all.NoBuiltinTools, "tools all clears the No flag")
	c.Eq("*", all.Skills, "skills all is *")
	c.False(all.NoSkills, "skills all clears the No flag")

	none := (RuntimeOptions{Tools: "bash", Skills: "one"}).WithSelection(Selection{Tools: strList(), Skills: strList()})
	c.True(none.NoBuiltinTools, "an empty Tools list is none")
	c.True(none.NoSkills, "an empty Skills list is none")

	list := (RuntimeOptions{Tools: "bash", NoBuiltinTools: true, Skills: "*", NoSkills: true}).WithSelection(Selection{
		Tools: strList("read", "Glob"), Skills: strList("rafiki:writing-plans"),
	})
	c.Eq("read,Glob", list.Tools, "a Tools list is comma-joined")
	c.False(list.NoBuiltinTools, "a Tools list clears the No flag")
	c.Eq("rafiki:writing-plans", list.Skills, "a Skills list is comma-joined")
	c.False(list.NoSkills, "a Skills list clears the No flag")
}

// TestChosenBuiltinThisAgentCannotHaveWarns pins the warning for a chosen
// built-in tool this agent cannot have, through the MCPWarn path.
func TestChosenBuiltinThisAgentCannotHaveWarns(t *testing.T) {
	c := assert.NewAborting(t)
	var warningsMu sync.Mutex
	var warnings []string
	h := newEditHarness(t, Selection{Tools: strList("bash")}, func(o *RuntimeOptions) {
		o.ToolsWeb = false
		o.MCPWarn = func(ws []string) {
			warningsMu.Lock()
			warnings = append(warnings, ws...)
			warningsMu.Unlock()
		}
	}, sampleEndTurn)

	h.setSelection(Selection{Tools: strList("bash", "webfetch")})
	h.sendToolsFrame()
	h.settle()

	warningsMu.Lock()
	got := strings.Join(warnings, "\n")
	warningsMu.Unlock()
	c.StrContains(got, `tool "webfetch" is not available to this agent`, "a chosen tool this agent cannot have must warn")
	c.True(h.activeTool("bash"), "the reachable choice still applies")
	c.False(h.activeTool("webfetch"), "the unavailable tool is not active")
}

// TestAnUnchangedSelectionEmitsNothing pins that a tools frame whose selection
// equals the applied one does nothing and makes no request.
func TestAnUnchangedSelectionEmitsNothing(t *testing.T) {
	c := assert.NewAborting(t)
	h := newEditHarness(t, Selection{Tools: strList("read")}, nil)

	h.sendToolsFrame()
	h.settle()
	c.Eq(0, h.sender.count(), "no model call")
	c.Empty(h.toolNotices(), "no message")
	c.Eq("", strings.TrimSpace(h.out.String()), "no frames")
}

// TestAbortedEditDuringMCPConnectKeepsOldToolsAndRetries pins the abort rule: a
// tools frame whose edit is cancelled while the new servers connect discards
// the prepared reload, keeps the old tools and applied selection, emits a
// maintenance error, and the same frame re-attempts the edit.
func TestAbortedEditDuringMCPConnectKeepsOldToolsAndRetries(t *testing.T) {
	c := assert.NewAborting(t)
	dialing := make(chan struct{}, 1)
	var blockDial atomic.Bool
	var sources atomic.Int32
	blockDial.Store(true)
	h := newEditHarness(t, Selection{Tools: strList("bash")}, func(o *RuntimeOptions) {
		o.MCPSource = func(ctx context.Context, _ []string, sel Selection) ([]tools.MCPServer, []string) {
			sources.Add(1)
			if sel.MCPServers == nil {
				return nil, nil
			}
			return []tools.MCPServer{{
				Name:   "slow",
				Digest: "digest-slow",
				Dial: func(dctx context.Context) (mcp.Transport, error) {
					if blockDial.Load() {
						select {
						case dialing <- struct{}{}:
						default:
						}
						<-dctx.Done()
						return nil, dctx.Err()
					}
					return nil, errors.New("offline")
				},
				Load: func(context.Context) ([]tools.MCPTool, bool) {
					return []tools.MCPTool{{
						Name:        "t",
						Description: "slow t",
						InputSchema: json.RawMessage(`{"type":"object"}`),
					}}, true
				},
			}}, nil
		}
	}, sampleEndTurn)

	h.setSelection(Selection{Tools: strList("bash"), MCPServers: strList("slow")})
	h.sendToolsFrame()
	select {
	case <-dialing:
	case <-time.After(5 * time.Second):
		t.Fatal("the edit never dialled the new server")
	}
	h.engine.HandleAbort()
	h.settle()

	c.StrContains(h.out.String(), `"error":"tools: `, "an aborted edit emits a maintenance error")
	c.Empty(h.toolNotices(), "an aborted edit appends no message")
	c.True(h.activeTool("bash"), "an aborted edit keeps the old tools")
	c.False(h.activeTool("mcp__slow__t"), "an aborted edit must not commit the new server's tools")

	// The selection was not committed, so the next frame applies the edit.
	blockDial.Store(false)
	before := sources.Load()
	h.sendToolsFrame()
	h.settle()
	c.True(sources.Load() > before, "the next frame re-attempted the edit")
	c.True(h.activeTool("mcp__slow__t"), "the retry applied the server's tools")
	c.Len(h.toolNotices(), 1, "the retry appended one notice")
}

// TestFailedRetryIsRearmedForEachLaterPromptUntilItApplies pins the design's
// "the next turn's start tries again": an unapplied edit is never stranded.
// Each later prompt retries at most once, ahead of the prompt itself, and the
// prompt still runs when the retry fails. Once the source recovers the edit
// applies, and no later prompt retries again.
func TestFailedRetryIsRearmedForEachLaterPromptUntilItApplies(t *testing.T) {
	c := assert.NewAborting(t)
	skillsDir := filepath.Join(t.TempDir(), "skills")
	c.Require().NoError(os.MkdirAll(skillsDir, 0o755), "mkdir skills dir")
	writeEditSkill(t, skillsDir, "one", "the first skill", "ONE_BODY_MARKER")

	// A skills dir that is a FILE fails os.ReadDir, so an edit that re-resolves
	// the skills fails at that one step and nothing else is touched.
	breakSkills := func() {
		c.Require().NoError(os.RemoveAll(skillsDir), "remove skills dir")
		c.Require().NoError(os.WriteFile(skillsDir, []byte("not a dir"), 0o644), "break skills dir")
	}
	restoreSkills := func() {
		c.Require().NoError(os.Remove(skillsDir), "remove the broken skills dir")
		c.Require().NoError(os.MkdirAll(skillsDir, 0o755), "recreate skills dir")
		writeEditSkill(t, skillsDir, "two", "the second skill", "TWO_BODY_MARKER")
	}

	h := newEditHarness(t, Selection{Tools: strList("bash", "read", "skill"), Skills: strList("one")}, func(o *RuntimeOptions) {
		o.NoSkills = false
		o.SkillsDirs = []string{skillsDir}
		o.ProjectContext = strPtr("")
	}, sampleEndTurn, sampleEndTurn, sampleEndTurn, sampleEndTurn)
	maintenanceErrors := func() int { return strings.Count(h.out.String(), `"error":"tools: `) }

	breakSkills()
	h.setSelection(Selection{Tools: strList("read", "skill"), Skills: strList("two")})
	h.sendToolsFrame()
	h.settle()
	c.Eq(1, maintenanceErrors(), "the failed edit emits one maintenance error")
	c.Empty(h.toolNotices(), "a failed edit appends no message")
	c.True(h.activeTool("bash"), "a failed edit keeps the old tools")

	// Each later prompt retries the edit once, ahead of the prompt, and the
	// prompt runs whether or not the retry succeeds.
	h.prompt("first")
	c.Eq(2, maintenanceErrors(), "the first prompt retried once and reported one error")
	c.Eq(1, h.sender.count(), "the first prompt ran after the failed retry")
	c.StrContains(requestTranscript(h.sender.at(0)), "first", "the first prompt reached the model")
	c.True(h.activeTool("bash"), "the unapplied edit still has not removed the tool")

	h.prompt("second")
	c.Eq(3, maintenanceErrors(), "the second prompt retried once more and reported one error")
	c.Eq(2, h.sender.count(), "the second prompt ran after the failed retry")
	c.StrContains(requestTranscript(h.sender.at(1)), "second", "the second prompt reached the model")
	c.Empty(h.toolNotices(), "no retry has applied yet")

	// The source recovers: the next prompt's retry applies the edit.
	restoreSkills()
	h.prompt("third")
	c.Eq(3, maintenanceErrors(), "the applying retry emits no maintenance error")
	c.Eq(3, h.sender.count(), "the third prompt ran")
	notices := h.toolNotices()
	c.Require().Len(notices, 1, "the retry appended the notice")
	c.StrContains(notices[0], "Skills added:", "the notice lists the added skill")
	c.False(h.activeTool("bash"), "the retry removed the tool")
	c.True(h.activeTool("skill"), "the retry kept the skill tool")

	// An applied edit is not retried: the selection matches what is applied.
	h.prompt("fourth")
	c.Eq(3, maintenanceErrors(), "a later prompt emits no further maintenance error")
	c.Eq(4, h.sender.count(), "the fourth prompt ran")
	c.Len(h.toolNotices(), 1, "a later prompt appends no further notice")
}

// strPtr returns a pointer to s.
func strPtr(s string) *string { return &s }

// writeEditSkill creates <dir>/<name>/SKILL.md for the skills-dir discovery.
func writeEditSkill(t *testing.T, dir, name, description, body string) {
	t.Helper()
	skillDir := filepath.Join(dir, name)
	c := assert.NewAborting(t)
	c.Require().NoError(os.MkdirAll(skillDir, 0o755), "mkdir skill dir")
	content := "---\nname: " + name + "\ndescription: " + description + "\n---\n" + body
	c.Require().NoError(os.WriteFile(filepath.Join(skillDir, "SKILL.md"), []byte(content), 0o644), "write SKILL.md")
}

// TestSkillEditReplacesTheSkillToolAndListsTheChange pins the skills branch of
// an edit: the skills are re-resolved from the engine's cached project tier
// (never by a refresh of it), the skill tool is added, replaced or removed, and
// the notice lists the skills added and removed.
func TestSkillEditReplacesTheSkillToolAndListsTheChange(t *testing.T) {
	c := assert.NewAborting(t)
	skillsDir := t.TempDir()
	writeEditSkill(t, skillsDir, "one", "the first skill", "ONE_BODY_MARKER")
	writeEditSkill(t, skillsDir, "two", "the second skill", "TWO_BODY_MARKER")
	var projectReads atomic.Int32
	h := newEditHarness(t, Selection{Skills: strList("one")}, func(o *RuntimeOptions) {
		o.NoSkills = false
		o.SkillsDirs = []string{skillsDir}
		o.ProjectContext = strPtr("")
		o.RefreshProjectContext = func(context.Context) (string, []skills.SkillMeta, error) {
			projectReads.Add(1)
			return "", nil, nil
		}
	}, sampleEndTurn)

	c.True(h.activeTool("skill"), "the spawn skills make the skill tool active")
	res, err := h.engine.tools.Execute(context.Background(), "skill", json.RawMessage(`{"skill":"one"}`))
	c.Require().NoError(err, "the spawn skill loads")
	c.StrContains(res.Text, "ONE_BODY_MARKER", "the spawn skill body")

	readsBefore := projectReads.Load()
	h.setSelection(Selection{Tools: strList("read", "skill"), Skills: strList("one")})
	h.sendToolsFrame()
	h.settle()
	c.Eq(readsBefore, projectReads.Load(), "a tools-only edit must not re-resolve the skills")
	c.True(h.activeTool("skill"), "a tools edit that keeps skill leaves the skill tool active")

	h.setSelection(Selection{Tools: strList("read", "skill"), Skills: strList("two")})
	h.sendToolsFrame()
	h.settle()
	c.Eq(readsBefore, projectReads.Load(), "a skills edit must not refresh the project tier")
	notices := h.toolNotices()
	c.Require().Len(notices, 2, "the tools edit and the skills edit each append one message")
	c.StrContains(notices[1], "Skills added:", "the notice lists the added skill")
	c.StrContains(notices[1], "two: the second skill", "the added skill is named with its description")
	c.StrContains(notices[1], "Skills removed: one", "the notice lists the removed skill")

	res, err = h.engine.tools.Execute(context.Background(), "skill", json.RawMessage(`{"skill":"two"}`))
	c.Require().NoError(err, "the replacement skill loads")
	c.StrContains(res.Text, "TWO_BODY_MARKER", "the skill tool was replaced with the new inventory")
	_, err = h.engine.tools.Execute(context.Background(), "skill", json.RawMessage(`{"skill":"one"}`))
	c.Require().Error(err, "the removed skill is no longer offered")

	h.setSelection(Selection{Tools: strList("read", "skill"), Skills: strList()})
	h.sendToolsFrame()
	h.settle()
	c.False(h.activeTool("skill"), "no skills removes the skill tool")
	c.StrContains(h.toolNotices()[2], "Skills removed: two", "the notice lists the removed skill")
	_, err = h.engine.tools.Execute(context.Background(), "skill", json.RawMessage(`{"skill":"two"}`))
	c.Require().Error(err, "a removed skill tool does not run")

	h.setSelection(Selection{Tools: strList("read", "skill"), Skills: strList("one")})
	h.sendToolsFrame()
	h.settle()
	c.True(h.activeTool("skill"), "giving the skills back restores the skill tool")
	c.StrContains(h.toolNotices()[3], "Available: skill. Call them directly.", "the restored listed tool is called directly")
	c.StrContains(h.toolNotices()[3], "Skills added:", "the notice lists the skill added back")
}

// TestSkillsEditNeverRefreshesTheProjectTierAndAppliesWithoutTheExecutor pins
// the two halves of the cached-resolution rule: a skills edit asks the executor
// nothing (RefreshProjectContext would bump the project generation, which can
// swallow a late bootstrap read of the workspace's instruction files), and an
// unreachable executor fails no part of the edit, the tool removals included.
func TestSkillsEditNeverRefreshesTheProjectTierAndAppliesWithoutTheExecutor(t *testing.T) {
	c := assert.NewAborting(t)
	skillsDir := t.TempDir()
	writeEditSkill(t, skillsDir, "one", "the first skill", "ONE_BODY_MARKER")
	writeEditSkill(t, skillsDir, "two", "the second skill", "TWO_BODY_MARKER")
	var projectReads atomic.Int32
	h := newEditHarness(t, Selection{Skills: strList("one")}, func(o *RuntimeOptions) {
		o.NoSkills = false
		o.SkillsDirs = []string{skillsDir}
		o.ProjectContext = strPtr("")
		o.RefreshProjectContext = func(context.Context) (string, []skills.SkillMeta, error) {
			projectReads.Add(1)
			return "", nil, errors.New("executor is unreachable")
		}
	}, sampleEndTurn)

	c.True(h.activeTool("bash"), "the spawn gave this agent the built-in tools")
	h.setSelection(Selection{Tools: strList("read", "skill"), Skills: strList("two")})
	h.sendToolsFrame()
	h.settle()

	c.Eq(0, int(projectReads.Load()), "a skills edit must not refresh the project tier")
	c.Eq(0, strings.Count(h.out.String(), `"error":"tools: `), "the edit emitted no maintenance error")
	c.False(h.activeTool("bash"), "the removed tool is inactive despite the unreachable executor")
	c.True(h.activeTool("read"), "the kept tool stays active")
	c.True(h.activeTool("skill"), "the edit still gives the agent the skill tool")
	notices := h.toolNotices()
	c.Require().Len(notices, 1, "one notice for the edit")
	c.StrContains(notices[0], "Removed: Glob, Grep, bash,", "the notice lists the removed tools")
	c.StrContains(notices[0], "Skills added:", "the notice lists the added skill")
	c.StrContains(notices[0], "two: the second skill", "the added skill is named with its description")
	c.StrContains(notices[0], "Skills removed: one", "the notice lists the removed skill")

	res, err := h.engine.tools.Execute(context.Background(), "skill", json.RawMessage(`{"skill":"two"}`))
	c.Require().NoError(err, "the cached resolution replaced the skill tool")
	c.StrContains(res.Text, "TWO_BODY_MARKER", "the skill tool serves the new inventory")
}

// TestSkillsEditUsesTheCachedProjectSkills pins that the cached project tier
// reaches an edit: the project skills the engine was built with are resolved
// again without a refresh, so a skills edit that names one gives the agent the
// skill tool entry and names it in the notice.
func TestSkillsEditUsesTheCachedProjectSkills(t *testing.T) {
	c := assert.NewAborting(t)
	skillsDir := t.TempDir()
	writeEditSkill(t, skillsDir, "one", "the first skill", "ONE_BODY_MARKER")
	var projectReads atomic.Int32
	h := newEditHarness(t, Selection{Tools: strList("read", "skill"), Skills: strList("one")}, func(o *RuntimeOptions) {
		o.NoSkills = false
		o.SkillsDirs = []string{skillsDir}
		o.ProjectContext = strPtr("")
		o.RemoteSkills = []skills.SkillMeta{{
			Name:        "projskill",
			Description: "the cached project skill",
			Remote:      true,
		}}
		o.RemoteSkillBody = func(context.Context, string) (string, string, error) {
			return "PROJECT_BODY_MARKER", "/remote/workspace", nil
		}
		o.RefreshProjectContext = func(context.Context) (string, []skills.SkillMeta, error) {
			projectReads.Add(1)
			return "", nil, nil
		}
	}, sampleEndTurn)

	if _, err := h.engine.tools.Execute(context.Background(), "skill", json.RawMessage(`{"skill":"projskill"}`)); err == nil {
		t.Fatal("the spawn allowlist must exclude the project skill")
	}

	h.setSelection(Selection{Tools: strList("read", "skill"), Skills: strList("one", "projskill")})
	h.sendToolsFrame()
	h.settle()
	c.Eq(0, int(projectReads.Load()), "a skills edit must not refresh the project tier")
	notices := h.toolNotices()
	c.Require().Len(notices, 1, "one notice for the edit")
	c.StrContains(notices[0], "projskill: the cached project skill", "the notice names the cached project skill")

	res, err := h.engine.tools.Execute(context.Background(), "skill", json.RawMessage(`{"skill":"projskill"}`))
	c.Require().NoError(err, "the cached project skill reaches the skill tool")
	c.StrContains(res.Text, "PROJECT_BODY_MARKER", "the cached project skill's body is served")
	c.StrContains(res.Text, "/remote/workspace", "the remote base directory is named")
}

// TestSkillsEditKeepsAProjectSkillARebuildRead pins the editor's cached tier: a
// rebuild that installs stores the project tier it just read, so a later skills
// edit resolves that tier rather than the launch-time snapshot. Without it the
// edit drops a project skill the operator explicitly kept and the notice claims
// the operator removed it.
func TestSkillsEditKeepsAProjectSkillARebuildRead(t *testing.T) {
	c := assert.NewAborting(t)
	skillsDir := t.TempDir()
	writeEditSkill(t, skillsDir, "one", "the first skill", "ONE_BODY_MARKER")
	writeEditSkill(t, skillsDir, "two", "the second skill", "TWO_BODY_MARKER")
	var refreshes atomic.Int32
	h := newEditHarness(t, Selection{}, func(o *RuntimeOptions) {
		o.NoSkills = false
		o.SkillsDirs = []string{skillsDir}
		o.ProjectContext = strPtr("")
		o.RemoteSkillBody = func(context.Context, string) (string, string, error) {
			return "PROJECT_BODY_MARKER", "/remote/workspace", nil
		}
		o.RefreshProjectContext = func(context.Context) (string, []skills.SkillMeta, error) {
			refreshes.Add(1)
			return "LIVE_PROJECT_INSTRUCTIONS", []skills.SkillMeta{{
				Name:        "projskill",
				Description: "the project skill",
				Remote:      true,
			}}, nil
		}
	}, sampleEndTurn)

	// The launch snapshot carries no project skill; only a rebuild reads one.
	if _, err := h.engine.tools.Execute(context.Background(), "skill", json.RawMessage(`{"skill":"projskill"}`)); err == nil {
		t.Fatal("the launch snapshot must not offer the project skill")
	}

	h.prompt("/clear")
	afterClear := refreshes.Load()
	c.True(afterClear >= 1, "the rebuild refreshed the project tier")
	res, err := h.engine.tools.Execute(context.Background(), "skill", json.RawMessage(`{"skill":"projskill"}`))
	c.Require().NoError(err, "the rebuild gave the agent the project skill")
	c.StrContains(res.Text, "PROJECT_BODY_MARKER", "the project skill's body")

	// The operator keeps the project skill and drops the second local one.
	h.setSelection(Selection{Skills: strList("one", "projskill")})
	h.sendToolsFrame()
	h.settle()

	c.Eq(afterClear, refreshes.Load(), "a skills edit must not refresh the project tier")
	notices := h.toolNotices()
	c.Require().Len(notices, 1, "the edit appends one message")
	c.StrContains(notices[0], "Skills removed: two", "the notice lists the skill the operator dropped")
	c.NotStrContains(notices[0], "projskill", "the notice must not claim the kept project skill was removed")
	c.True(h.activeTool("skill"), "the skill tool stays active")

	res, err = h.engine.tools.Execute(context.Background(), "skill", json.RawMessage(`{"skill":"projskill"}`))
	c.Require().NoError(err, "the kept project skill still runs after the edit")
	c.StrContains(res.Text, "PROJECT_BODY_MARKER", "the kept project skill's body")
	res, err = h.engine.tools.Execute(context.Background(), "skill", json.RawMessage(`{"skill":"one"}`))
	c.Require().NoError(err, "the kept local skill still runs")
	c.StrContains(res.Text, "ONE_BODY_MARKER", "the kept local skill's body")
}

// TestChosenSkillThisAgentCannotHaveWarns pins that an explicitly chosen skill
// the engine cannot resolve is reported, as an unavailable chosen tool is: the
// inventory simply drops it, and the operator hears about the choice. A list of
// "all" is not a name and never warns.
func TestChosenSkillThisAgentCannotHaveWarns(t *testing.T) {
	c := assert.NewAborting(t)
	skillsDir := t.TempDir()
	writeEditSkill(t, skillsDir, "one", "the first skill", "ONE_BODY_MARKER")
	var warningsMu sync.Mutex
	var warnings []string
	h := newEditHarness(t, Selection{Skills: strList("one")}, func(o *RuntimeOptions) {
		o.NoSkills = false
		o.SkillsDirs = []string{skillsDir}
		o.ProjectContext = strPtr("")
		o.MCPWarn = func(ws []string) {
			warningsMu.Lock()
			warnings = append(warnings, ws...)
			warningsMu.Unlock()
		}
	}, sampleEndTurn)

	h.setSelection(Selection{Skills: strList("one", "ghost")})
	h.sendToolsFrame()
	h.settle()

	got := joinedWarnings(&warningsMu, &warnings)
	c.StrContains(got, `skill "ghost" is not available to this agent`, "a chosen skill this agent cannot have must warn")
	c.NotStrContains(got, `skill "one" is not available`, "a resolved choice must not warn")
	c.True(h.activeTool("skill"), "the reachable choice still applies")
	res, err := h.engine.tools.Execute(context.Background(), "skill", json.RawMessage(`{"skill":"one"}`))
	c.Require().NoError(err, "the reachable skill still runs")
	c.StrContains(res.Text, "ONE_BODY_MARKER", "the reachable skill's body")

	// "all" is a state, not a skill name.
	h.setSelection(Selection{Skills: strList("all")})
	h.sendToolsFrame()
	h.settle()
	got = joinedWarnings(&warningsMu, &warnings)
	c.NotStrContains(got, `skill "all"`, "the all list is not a skill name")
}

// joinedWarnings flattens the collected warnings under the mutex.
func joinedWarnings(mu *sync.Mutex, warnings *[]string) string {
	mu.Lock()
	defer mu.Unlock()
	return strings.Join(*warnings, "\n")
}

// TestRebuiltPromptSectionsFollowTheActiveRegistry pins that a rebuild
// recomputes Recall, Wait, Outcome and CompactGuidance from the active
// registry an edit changed.
func TestRebuiltPromptSectionsFollowTheActiveRegistry(t *testing.T) {
	c := assert.NewAborting(t)
	h := newEditHarness(t, Selection{}, func(o *RuntimeOptions) {
		o.OwnerUserID = "owner"
		o.Recall = fakeRecallBinding{}
		o.Compact = &testCompactService{}
		o.Parent = testParentReporter{}
	}, sampleEndTurn, sampleEndTurn, sampleEndTurn)

	systemAt := func(req *msg.Request) string {
		var b strings.Builder
		for _, s := range req.System {
			b.WriteString(s.Text)
		}
		return b.String()
	}
	sections := []string{"## Recall", "## Waiting", "## Reporting back", "## Compaction"}
	check := func(req *msg.Request, want bool, label string) {
		sys := systemAt(req)
		for _, marker := range sections {
			if want {
				c.StrContains(sys, marker, "%s system prompt must contain %q", label, marker)
			} else {
				c.NotStrContains(sys, marker, "%s system prompt must not contain %q", label, marker)
			}
		}
	}

	h.prompt("first")
	c.Require().NotNil(h.sender.at(0), "the spawn request")
	check(h.sender.at(0), true, "spawn")

	// Keep only read: the recall, wait, outcome and compaction tools are gone.
	h.setSelection(Selection{Tools: strList("read")})
	h.sendToolsFrame()
	h.settle()
	h.prompt("/clear")
	h.prompt("after clear")
	check(h.sender.last(), false, "rebuilt")

	// All back, then another rebuild: the sections return.
	h.setSelection(Selection{Tools: strList("all")})
	h.sendToolsFrame()
	h.settle()
	h.prompt("/clear")
	h.prompt("after second clear")
	check(h.sender.last(), true, "rebuilt with everything")
}

// TestPanicOnTheToolEditRetryIsRecoveredThroughFatal pins that the one-shot
// retry runs before the next prompt is acknowledged, and inside a recover that
// ends the child through e.fatal instead of taking the worker goroutine down.
func TestPanicOnTheToolEditRetryIsRecoveredThroughFatal(t *testing.T) {
	c := assert.NewAborting(t)
	fatal := make(chan error, 1)
	var mu sync.Mutex
	var acked []string
	attempts := 0
	eng, out := newTestEngineWithConfig(t, fakeToolSet{}, scriptedSender(t, sampleEndTurn), func(cfg *EngineConfig) {
		cfg.OnFatal = func(err error) { fatal <- err }
		cfg.OnConsumed = func(ids []string) {
			mu.Lock()
			acked = append(acked, ids...)
			mu.Unlock()
		}
		cfg.ApplyToolEdit = func(context.Context, *llm.Conversation, *Emitter) error {
			attempts++
			if attempts == 1 {
				return errors.New("first attempt fails")
			}
			panic("retry boom")
		}
	})

	eng.handleTools()
	eng.HandlePromptID("frame-1", "go")

	select {
	case err := <-fatal:
		c.StrContains(err.Error(), "tool edit retry panicked: retry boom", "the retry panic reached e.fatal")
	case <-time.After(5 * time.Second):
		t.Fatal("the retry panic was not recovered through e.fatal")
	}
	mu.Lock()
	got := append([]string(nil), acked...)
	mu.Unlock()
	c.Empty(got, "the prompt must not be acknowledged before the retry runs")
	c.True(waitCompactTestEngine(eng), "Wait must return after the fatal")
	types := frameTypes(t, out.String())
	c.True(indexOf(types, "agent_error") >= 0, "the panic was reported, frames: %v", types)
	c.Eq(-1, indexOf(types, "agent_start"), "the prompt's turn must not start, frames: %v", types)
	c.Eq(2, attempts, "one queued edit attempt and one retry")
	eng.Close()
}
