// SPDX-License-Identifier: Apache-2.0

package integration_test

// An operator changing a fundi agent's tools, MCP servers and skills after
// spawn, end to end against the real daemon, a real enrolled executor and a
// real MCP server over loopback HTTP.
//
// Every scenario drives the product the way an operator does: the edit goes
// through SetSettings over the mounted Connect plane, the MCP server is one the
// test user owns as an MCP definition, the workspace is an enrolled executor
// process, and the model is an HTTP fake whose every answer the test scripts.
// The properties are the design's: an edit reaches the model as a message and
// leaves the request's tool list alone, an idle agent makes no model call, an
// added tool is reached through call_tool, and a removal refuses calls until
// the next rebuild.

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"go.graveland.dev/rafiki/pkg/executors"
	"go.graveland.dev/rafiki/pkg/executorsdb"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/gen/rafiki/v1/rafikiv1connect"
	"go.graveland.dev/rafiki/pkg/mcpdefs"
	"go.graveland.dev/rafiki/pkg/protocol"

	"github.com/multigres/testkit/assert"
)

// ─── the fake model ──────────────────────────────────────────────────────────

// editReply is one scripted answer of the fake model. An empty tool is a plain
// end_turn reply. A non-nil gate holds the answer until the test closes it,
// which is how a turn is kept open while an edit lands mid-turn.
type editReply struct {
	tool  string
	input string
	gate  chan struct{}
}

// editModel is an HTTP fake of the Messages API. It records every request body
// in arrival order and answers the n-th request with the n-th scripted reply,
// so a test can assert on the bytes a given call carried.
type editModel struct {
	srv *httptest.Server

	mu      sync.Mutex
	bodies  [][]byte
	replies []editReply
}

func newEditModel(t *testing.T, replies ...editReply) *editModel {
	t.Helper()
	m := &editModel{replies: replies}
	m.srv = httptest.NewServer(http.HandlerFunc(m.handle))
	t.Cleanup(m.srv.Close)
	return m
}

func (m *editModel) handle(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/v1/messages" || r.Method != http.MethodPost {
		http.NotFound(w, r)
		return
	}
	raw, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	m.mu.Lock()
	idx := len(m.bodies)
	m.bodies = append(m.bodies, raw)
	var rep editReply
	if idx < len(m.replies) {
		rep = m.replies[idx]
	}
	m.mu.Unlock()
	if rep.gate != nil {
		select {
		case <-rep.gate:
		case <-time.After(90 * time.Second):
		}
	}
	if rep.tool != "" {
		defsWriteToolUseSSE(w, rep.tool, rep.input, idx)
		return
	}
	replyFakeSSE(w, "done", 10, 5)
}

func (m *editModel) requests() [][]byte {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([][]byte, len(m.bodies))
	copy(out, m.bodies)
	return out
}

// waitRequests waits for at least n requests and returns every recorded body.
func (m *editModel) waitRequests(t *testing.T, n int, timeout time.Duration) [][]byte {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if got := m.requests(); len(got) >= n {
			return got
		}
		time.Sleep(50 * time.Millisecond)
	}
	got := m.requests()
	t.Fatalf("the fake model saw %d request(s), want at least %d", len(got), n)
	return nil
}

// callToolInput renders the input of a call_tool call naming one tool.
func callToolInput(name string, arguments string) string {
	return fmt.Sprintf(`{"name":%q,"arguments":%s}`, name, arguments)
}

// ─── the MCP server ──────────────────────────────────────────────────────────

// editMCPCall is one call that reached the MCP server.
type editMCPCall struct {
	Tool string
	Args map[string]any
}

// editMCPUpstream is a small streamable-HTTP MCP server on loopback with two
// tools. Every call it serves is counted and published, so a test can assert
// both that a call really arrived and that a refused one never did.
type editMCPUpstream struct {
	srv  *httptest.Server
	url  string
	call chan editMCPCall

	mu    sync.Mutex
	count int
}

func newEditMCPUpstream(t *testing.T) *editMCPUpstream {
	t.Helper()
	u := &editMCPUpstream{call: make(chan editMCPCall, 32)}
	srv := mcp.NewServer(&mcp.Implementation{Name: "tool-edit-upstream", Version: "1"}, nil)
	for _, toolName := range []string{"echo", "ping"} {
		name := toolName
		mcp.AddTool(srv, &mcp.Tool{Name: name, Description: name + " the message back"},
			func(_ context.Context, _ *mcp.CallToolRequest, in struct {
				Message string `json:"message"`
			}) (*mcp.CallToolResult, any, error) {
				u.mu.Lock()
				u.count++
				u.mu.Unlock()
				select {
				case u.call <- editMCPCall{Tool: name, Args: map[string]any{"message": in.Message}}:
				default:
				}
				return &mcp.CallToolResult{
					Content: []mcp.Content{&mcp.TextContent{Text: name + ": " + in.Message}},
				}, nil, nil
			})
	}
	handler := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return srv }, nil)
	u.srv = httptest.NewServer(handler)
	u.url = u.srv.URL + "/mcp"
	t.Cleanup(u.srv.Close)
	return u
}

func (u *editMCPUpstream) callCount() int {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.count
}

func (u *editMCPUpstream) waitCall(t *testing.T, timeout time.Duration) editMCPCall {
	t.Helper()
	select {
	case c := <-u.call:
		return c
	case <-time.After(timeout):
		t.Fatalf("the MCP server never received a call within %v", timeout)
		return editMCPCall{}
	}
}

// ─── the daemon, user and executor fixture ───────────────────────────────────

// toolEditFixture is a DB-backed daemon with the executor plane on, one user,
// one executor owned by that user, and the fake model behind the fakellm
// provider. Every child spawned here is owned by the user and lands on that
// executor, so its workspace tools are really served.
type toolEditFixture struct {
	t         *testing.T
	d         *daemon
	daemon    string
	pool      *pgxpool.Pool
	client    rafikiv1connect.ControlClient
	model     *editModel
	providers string

	userID  string
	token   string
	machine string
	execID  string
}

// newToolEditFixture boots the daemon. The policy mcpOAuthDaemonEnv carries
// allows this loopback MCP server: the definition's HTTP transport is the
// guarded client, so a plain-http loopback destination is refused without it.
func newToolEditFixture(t *testing.T, model *editModel) *toolEditFixture {
	t.Helper()
	providers := writeFakeSSEProviders(t, model.srv.URL)
	env := append(noRealProviderEnv(), mcpOAuthDaemonEnv(t)...)
	env = append(env,
		"RAFIKI_SECRETS_KEY="+mcpOAuthSecretsKey(t),
		"RAFIKI_EXECUTORS_ENABLED=1",
		"RAFIKI_PROVIDERS="+providers,
	)
	id := nextDaemonID()
	d := bootDaemonDB(t, id, env...)
	t.Cleanup(func() {
		d.stopDaemonNoRemove()
		os.RemoveAll(d.homeDir)
	})
	pool := openPool(t, os.Getenv("RAFIKI_TEST_DSN"))
	t.Cleanup(pool.Close)
	f := &toolEditFixture{
		t: t, d: d, daemon: id, pool: pool, client: d.connectClient(),
		model: model, providers: providers,
	}
	f.userID, f.token = createRecallUser(t, pool, "tool-edit-"+uniqueSuffix(), false)
	t.Cleanup(func() {
		if t.Failed() && f.d != nil && f.d.stderr != nil {
			t.Logf("daemon stderr:\n%s", f.d.stderr.tail(8000))
		}
	})
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		for _, q := range []string{
			`DELETE FROM conversations.mcp_tool_cache WHERE owner_key = $1`,
			`DELETE FROM conversations.mcp_definition WHERE owner_user_id = $1::uuid`,
		} {
			if _, err := pool.Exec(ctx, q, f.userID); err != nil {
				t.Logf("cleanup %q: %v", q, err)
			}
		}
	})
	f.enrollExecutor()
	return f
}

// enrollExecutor creates a durable executor row owned by the test user and
// starts a real `rafiki executor serve` process against it, then waits for it
// to be connected: a child spawned before that starts with no workspace, which
// would leave it with none of the built-in tools.
func (f *toolEditFixture) enrollExecutor() {
	f.t.Helper()
	c := assert.NewAborting(f.t)
	store := executorsdb.NewPostgresStore(f.pool)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	f.machine = "tool-edit-" + uniqueSuffix()
	row, cred, err := store.Create(ctx, executors.NewToken{
		Labels:        map[string]string{"machine": f.machine},
		OwnerUserID:   f.userID,
		WorkspaceMode: "pinned",
		Isolation:     "none",
	})
	c.NoError(err, "create executor %s", f.machine)
	f.execID = row.ID
	cmd := newTestExecutorCommand(f.t.TempDir(),
		[]string{"RAFIKI_EXECUTOR_CREDENTIAL=" + cred},
		"--root", f.t.TempDir(),
		"--connect-socket", filepath.Join(f.d.homeDir, "rafiki", "executor.sock"),
	)
	logs := &stderrBuf{}
	cmd.Stderr = logs
	c.NoError(cmd.Start(), "start executor %s", f.machine)
	f.t.Cleanup(func() {
		_ = cmd.Process.Signal(os.Kill)
		_ = cmd.Wait()
		dctx, dcancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer dcancel()
		if err := store.Delete(dctx, row.ID); err != nil {
			f.t.Logf("delete executor %s: %v", f.machine, err)
		}
	})
	f.waitExecutorConnected(logs)
}

func (f *toolEditFixture) waitExecutorConnected(logs *stderrBuf) {
	f.t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		resp, err := f.client.ListExecutors(ctx, connect.NewRequest(&rafikiv1.ListExecutorsRequest{}))
		cancel()
		if err == nil {
			for _, row := range resp.Msg.GetRows() {
				if row.GetId() == f.execID && row.GetConnected() {
					return
				}
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	f.t.Fatalf("executor %s never connected\n\nexecutor stderr:\n%s", f.machine, logs.tail(4000))
}

// putDefinition defines one HTTP MCP server for the test user.
func (f *toolEditFixture) putDefinition(name, url string) {
	f.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	_, err := f.client.PutMcpDefinition(ctx, authorize(f.token, connect.NewRequest(&rafikiv1.PutMcpDefinitionRequest{
		Definition: &rafikiv1.McpDefinition{Name: name, Method: "http", Url: url},
	})))
	assert.NewAborting(f.t).NoError(err, "PutMcpDefinition(%s)", name)
}

// serverName is a definition name unique to this run, so a leftover row from
// an earlier run can never collide with this one.
func serverName() string {
	return "tooledit" + strings.ReplaceAll(uniqueSuffix(), "-", "")
}

// mcpToolName is the name the agent sees for one tool of one server.
func mcpToolName(server, tool string) string {
	return "mcp__" + mcpdefs.NormalizeName(server) + "__" + tool
}

// spawnReadOnly spawns a fundi child whose only built-in tool is read, owned
// by the test user, with mutate applied to the request first.
func (f *toolEditFixture) spawnReadOnly(mutate func(*rafikiv1.SpawnRequest)) string {
	f.t.Helper()
	req := &rafikiv1.SpawnRequest{
		Cwd:       f.t.TempDir(),
		Kind:      protocol.KindFundi,
		Model:     "fakellm/mini",
		Name:      "tool-edit-" + uniqueSuffix(),
		ExtraArgs: []string{"--tools=read"},
		NoSession: true,
	}
	if mutate != nil {
		mutate(req)
	}
	c := assert.NewAborting(f.t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	resp, err := f.client.Spawn(ctx, authorize(f.token, connect.NewRequest(req)))
	c.NoError(err, "Spawn(%s)", req.GetName())
	c.NotEq("", resp.Msg.GetChildId(), "Spawn returned no child id")
	child := resp.Msg.GetChildId()
	f.t.Cleanup(func() { killChildren(f.t, f.client, child) })
	return child
}

// setMCPServers stores an operator's mcp_servers selection and returns the
// stored list the daemon echoes.
func (f *toolEditFixture) setMCPServers(childID string, items ...string) []string {
	f.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	resp, err := f.client.SetSettings(ctx, authorize(f.token, connect.NewRequest(&rafikiv1.SetSettingsRequest{
		ChildId:    childID,
		McpServers: &rafikiv1.StringList{Items: items},
	})))
	assert.NewAborting(f.t).NoError(err, "SetSettings(mcp_servers=%v)", items)
	return resp.Msg.GetMcpServers().GetItems()
}

// events opens a durable stream replaying the child's whole log, with every
// ordinal treated as live.
func (f *toolEditFixture) events(childID string) *eventStream {
	f.t.Helper()
	return f.d.openEvents(f.t, childEventsSubject(childID), map[string]int32{childID: -1}, -1)
}

// listAgentTools asks the daemon what the child's tools could be.
func (f *toolEditFixture) listAgentTools(childID string) *rafikiv1.ListAgentToolsResponse {
	f.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	resp, err := f.client.ListAgentTools(ctx, connect.NewRequest(&rafikiv1.ListAgentToolsRequest{ChildId: childID}))
	assert.NewAborting(f.t).NoError(err, "ListAgentTools(%s)", childID)
	return resp.Msg
}

// ─── event and history witnesses ─────────────────────────────────────────────

// waitTurnEnd waits for the child's next durable turn_end and returns the
// index just past it.
func waitTurnEnd(t *testing.T, es *eventStream, childID string, from int, timeout time.Duration) int {
	t.Helper()
	_, next := es.waitEventAfter(t, from, func(ev *rafikiv1.Event) bool {
		return ev.GetChildId() == childID && ev.GetTurnEnd() != nil
	}, timeout)
	return next
}

// waitToolNotice waits for the message the engine appends when it applies an
// edit. It is the witness that an edit has been applied and not merely stored:
// nothing else in the daemon writes this text.
func waitToolNotice(t *testing.T, es *eventStream, childID string, from int, timeout time.Duration) (string, int) {
	t.Helper()
	ev, next := es.waitEventAfter(t, from, userTextContainsAll(childID, "TOOLS CHANGED by the operator."), timeout)
	for _, text := range eventUserTexts(ev) {
		if strings.Contains(text, "TOOLS CHANGED by the operator.") {
			return text, next
		}
	}
	t.Fatalf("the tools notice event carried no text")
	return "", next
}

// waitClearBoundary waits for the durable boundary a /clear publishes, which
// is what proves the rebuild has relisted the tools.
func waitClearBoundary(t *testing.T, es *eventStream, childID string, from int, timeout time.Duration) int {
	t.Helper()
	_, next := es.waitEventAfter(t, from, func(ev *rafikiv1.Event) bool {
		cb := ev.GetCompactionBoundary()
		return ev.GetChildId() == childID && cb != nil && cb.GetTrigger() == "clear"
	}, timeout)
	return next
}

// assistantToolUse is the predicate for a durable assistant message carrying a
// tool_use block named want.
func assistantToolUse(childID, want string) func(*rafikiv1.Event) bool {
	return func(ev *rafikiv1.Event) bool {
		if ev.GetChildId() != childID {
			return false
		}
		for _, name := range assistantToolUseNames(ev) {
			if name == want {
				return true
			}
		}
		return false
	}
}

// assistantToolUseNames returns every tool_use name in one event's assistant
// message.
func assistantToolUseNames(ev *rafikiv1.Event) []string {
	am := ev.GetAssistantMessage()
	if am == nil {
		return nil
	}
	var out []string
	for _, b := range am.GetContent() {
		if tu := b.GetToolUse(); tu != nil {
			out = append(out, tu.GetName())
		}
	}
	return out
}

// waitHistoryToolUse waits until the child's stored history shows a tool_use
// named want.
func waitHistoryToolUse(t *testing.T, client rafikiv1connect.ControlClient, childID, want string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		for _, ev := range getHistoryEvents(t, client, childID) {
			if assistantToolUse(childID, want)(ev) {
				return
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("history of %s never showed a tool_use named %q", childID, want)
}

// waitHistoryToolResult waits until the child's stored history carries a
// tool_result whose text contains sub, and returns that text.
func waitHistoryToolResult(t *testing.T, client rafikiv1connect.ControlClient, childID, sub string, timeout time.Duration) string {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var last []*rafikiv1.Event
	for time.Now().Before(deadline) {
		last = getHistoryEvents(t, client, childID)
		for _, ev := range last {
			for _, text := range eventUserTexts(ev) {
				if strings.Contains(text, sub) {
					return text
				}
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("history of %s never showed a tool result containing %q; events:\n%v", childID, sub, last)
	return ""
}

// ─── 1. an added server reaches an idle agent as a message ───────────────────

// TestFundiToolEditAddServerWhileIdle: an operator adds an MCP server to an
// idle agent. No model call happens; the next prompt's request carries the same
// tools bytes as before the edit plus the announcement, and the tool the fake
// then calls through call_tool really runs on the server and is shown under its
// own name by both history and the event stream.
func TestFundiToolEditAddServerWhileIdle(t *testing.T) {
	t.Parallel()
	c := assert.NewAborting(t)
	up := newEditMCPUpstream(t)
	name := serverName()
	toolName := mcpToolName(name, "echo")
	model := newEditModel(t,
		editReply{},
		editReply{tool: "call_tool", input: callToolInput(toolName, `{"message":"hello"}`)},
		editReply{},
	)
	f := newToolEditFixture(t, model)

	child := f.spawnReadOnly(nil)
	es := f.events(child)

	// One turn before the edit, so there is a request whose tools bytes the
	// next one must match.
	sendPrompt(t, f.client, child, "hello")
	reqs := model.waitRequests(t, 1, 60*time.Second)
	before := defsRequestTools(t, reqs[0])
	c.True(defsToolsInclude(t, before, "read"), "the spawned agent must list read: %s", before)
	c.False(defsToolsInclude(t, before, toolName), "the server does not exist yet: %s", before)
	idx := waitTurnEnd(t, es, child, 0, 60*time.Second)

	// The operator adds the server while the agent is idle: the definition
	// first, then the selection.
	f.putDefinition(name, up.url)
	c.EqDiff([]string{name}, f.setMCPServers(child, name), "the stored mcp_servers selection")
	notice, idx := waitToolNotice(t, es, child, idx, 60*time.Second)
	c.StrContains(notice, "Added. Call these through call_tool", "the announcement must name call_tool")
	c.StrContains(notice, toolName, "the announcement must name the added tool")
	c.StrContains(notice, `"parameters"`, "the announcement must carry the added tool's definition")

	// An edit never wakes the agent.
	time.Sleep(2 * time.Second)
	c.Len(model.requests(), 1, "an edit must not make a model call")

	// The next prompt's request keeps the tool list and carries the notice.
	sendPrompt(t, f.client, child, "use the new server")
	reqs = model.waitRequests(t, 2, 60*time.Second)
	c.True(bytes.Equal(before, defsRequestTools(t, reqs[1])),
		"the request's tools changed on an edit:\n before: %s\n after:  %s", before, defsRequestTools(t, reqs[1]))
	c.StrContains(string(reqs[1]), "TOOLS CHANGED by the operator.", "the next request must carry the announcement")
	c.StrContains(string(reqs[1]), toolName, "the next request must carry the added tool's definition")

	// The call_tool call reaches the server for real.
	call := up.waitCall(t, 60*time.Second)
	c.Eq("echo", call.Tool, "the tool the MCP server received")
	c.Eq("hello", call.Args["message"], "the arguments the MCP server received")

	// The tool's answer goes back to the model, and the turn ends.
	reqs = model.waitRequests(t, 3, 60*time.Second)
	c.StrContains(string(reqs[2]), "echo: hello", "the model must receive the tool's answer")

	// History and the live event stream both name the real tool.
	waitHistoryToolUse(t, f.client, child, toolName, 30*time.Second)
	es.waitEvent(t, assistantToolUse(child, toolName), 30*time.Second)
	c.Eq(1, up.callCount(), "the server must have served exactly one call")
}

// ─── 2. an edit during a turn waits for the turn to end ──────────────────────

// TestFundiToolEditDuringATurnWaitsForTheTurnEnd: an edit stored while a turn
// is in flight reaches neither the request already in the turn nor the next
// one of that same turn; it is announced once the turn has ended, so the
// following turn carries it.
func TestFundiToolEditDuringATurnWaitsForTheTurnEnd(t *testing.T) {
	t.Parallel()
	c := assert.NewAborting(t)
	up := newEditMCPUpstream(t)
	name := serverName()
	gate := make(chan struct{})
	model := newEditModel(t,
		// The turn's first call: a call_tool naming a tool nothing has, which
		// the engine refuses and the loop continues past.
		editReply{tool: "call_tool", input: callToolInput("no-such-tool", `{}`), gate: gate},
		editReply{},
		editReply{},
	)
	f := newToolEditFixture(t, model)

	child := f.spawnReadOnly(nil)
	es := f.events(child)
	sendPrompt(t, f.client, child, "work")
	model.waitRequests(t, 1, 60*time.Second)

	// The edit lands while the turn is held open by the fake: the definition
	// first, then the selection.
	f.putDefinition(name, up.url)
	c.EqDiff([]string{name}, f.setMCPServers(child, name), "the stored mcp_servers selection")
	close(gate)

	reqs := model.waitRequests(t, 2, 60*time.Second)
	c.NotStrContains(string(reqs[1]), "TOOLS CHANGED by the operator.",
		"the next request of the same turn must not carry the announcement")

	// The turn ends and the edit is applied after it, with no model call.
	idx := waitTurnEnd(t, es, child, 0, 60*time.Second)
	notice, _ := waitToolNotice(t, es, child, idx, 60*time.Second)
	c.StrContains(notice, mcpToolName(name, "echo"), "the announcement must name the added tool")
	c.Len(model.requests(), 2, "applying a stored edit must not make a model call")

	sendPrompt(t, f.client, child, "next")
	reqs = model.waitRequests(t, 3, 60*time.Second)
	c.StrContains(string(reqs[2]), "TOOLS CHANGED by the operator.", "the next turn must carry the announcement")
	c.StrContains(string(reqs[2]), mcpToolName(name, "echo"), "the next turn must carry the added tool")
	c.Eq(0, up.callCount(), "the server must have received no call")
}

// ─── 3. a removal refuses calls until the next rebuild ───────────────────────

// TestFundiToolEditRemoveServerRefusesUntilTheNextRebuild: removing the server
// leaves its tools listed, so a call to one is refused by name and never
// reaches the server; after /clear the rebuild drops them from the request.
func TestFundiToolEditRemoveServerRefusesUntilTheNextRebuild(t *testing.T) {
	t.Parallel()
	c := assert.NewAborting(t)
	up := newEditMCPUpstream(t)
	name := serverName()
	toolName := mcpToolName(name, "echo")
	model := newEditModel(t,
		editReply{},
		editReply{tool: "call_tool", input: callToolInput(toolName, `{"message":"hello"}`)},
		editReply{},
		editReply{},
	)
	f := newToolEditFixture(t, model)
	f.putDefinition(name, up.url)

	// The server exists at spawn, so its tools are listed from the first
	// request on.
	child := f.spawnReadOnly(nil)
	es := f.events(child)
	sendPrompt(t, f.client, child, "hello")
	reqs := model.waitRequests(t, 1, 60*time.Second)
	first := defsRequestTools(t, reqs[0])
	c.True(defsToolsInclude(t, first, toolName), "the first request must list the server's tool: %s", first)
	idx := waitTurnEnd(t, es, child, 0, 60*time.Second)

	// Remove the server.
	c.Empty(f.setMCPServers(child), "the stored mcp_servers selection must be the empty set")
	notice, idx := waitToolNotice(t, es, child, idx, 60*time.Second)
	c.StrContains(notice, "Removed:", "the announcement must name the removed tools")
	c.StrContains(notice, toolName, "the announcement must name the removed tool")

	// A call to the removed tool is refused and never reaches the server.
	sendPrompt(t, f.client, child, "call it")
	reqs = model.waitRequests(t, 2, 60*time.Second)
	c.True(bytes.Equal(first, defsRequestTools(t, reqs[1])),
		"the removal changed the request's tool list:\n before: %s\n after:  %s", first, defsRequestTools(t, reqs[1]))
	refusal := waitHistoryToolResult(t, f.client, child, "was removed by the operator", 30*time.Second)
	c.StrContains(refusal, toolName, "the refusal must name the removed tool")
	c.Eq(0, up.callCount(), "a refused call must never reach the server")
	idx = waitTurnEnd(t, es, child, idx, 60*time.Second)

	// /clear rebuilds the listed tools from the applied selection.
	sendPrompt(t, f.client, child, "/clear")
	idx = waitClearBoundary(t, es, child, idx, 60*time.Second)
	sendPrompt(t, f.client, child, "after the clear")
	reqs = model.waitRequests(t, 4, 60*time.Second)
	after := defsRequestTools(t, reqs[3])
	c.False(defsToolsInclude(t, after, toolName), "the rebuilt tool list must not hold the removed tool: %s", after)
	c.True(defsToolsInclude(t, after, "read"), "the rebuilt tool list must keep the agent's own tool: %s", after)
	c.Eq(0, up.callCount(), "no call may reach the server after its removal")
}

// ─── 4. an edit survives a daemon restart ────────────────────────────────────

// TestFundiToolEditSurvivesADaemonRestart: an edit stored while the agent is
// idle is on the durable row, so the recovered agent rebuilds its tools from
// it. The recovery makes no model call, and the first request after the
// restart lists the added tool normally.
func TestFundiToolEditSurvivesADaemonRestart(t *testing.T) {
	t.Parallel()
	c := assert.NewAborting(t)
	up := newEditMCPUpstream(t)
	name := serverName()
	toolName := mcpToolName(name, "echo")
	model := newEditModel(t, editReply{}, editReply{})
	f := newToolEditFixture(t, model)

	child := f.spawnReadOnly(nil)
	es := f.events(child)
	sendPrompt(t, f.client, child, "hello")
	model.waitRequests(t, 1, 60*time.Second)
	idx := waitTurnEnd(t, es, child, 0, 60*time.Second)

	// The edit lands while the agent is idle: the notice is the last row.
	f.putDefinition(name, up.url)
	f.setMCPServers(child, name)
	waitToolNotice(t, es, child, idx, 60*time.Second)

	// SIGKILL the daemon while the agent is idle, then restart it on the same
	// home, daemon id and database.
	_ = f.d.proc.Process.Signal(syscall.SIGKILL)
	_, _ = f.d.proc.Process.Wait()
	d2 := restartResumeDaemon(t, f.d, f.daemon, f.providers)
	f.d = d2
	f.client = d2.connectClient()

	// The recovered agent comes back idle and makes no model call without a
	// prompt: the notice row is context, not a turn to resume.
	waitForStatus(t, d2, child, "idle", 60*time.Second)
	time.Sleep(2 * time.Second)
	c.Len(model.requests(), 1, "a recovered idle agent must make no model call without a prompt")

	// The first request lists the added tool.
	sendPrompt(t, f.client, child, "after the restart")
	reqs := model.waitRequests(t, 2, 60*time.Second)
	after := defsRequestTools(t, reqs[1])
	c.True(defsToolsInclude(t, after, toolName), "the first request after the restart must list the added tool: %s", after)
}

// ─── 5. a child inherits and can only narrow its parent's servers ────────────

// TestFundiToolEditChildNarrowsItsParentsServer: a parent holding one tool of
// the server spawns a child that asks for the whole server; the child keeps
// only the one tool, because a child can narrow what it inherited and never
// widen it.
func TestFundiToolEditChildNarrowsItsParentsServer(t *testing.T) {
	t.Parallel()
	c := assert.NewAborting(t)
	up := newEditMCPUpstream(t)
	name := serverName()
	echoName := mcpToolName(name, "echo")
	pingName := mcpToolName(name, "ping")
	model := newEditModel(t, editReply{}, editReply{})
	f := newToolEditFixture(t, model)
	f.putDefinition(name, up.url)

	parent := f.spawnReadOnly(nil)
	parentEvents := f.events(parent)
	c.EqDiff([]string{name + "/echo"}, f.setMCPServers(parent, name+"/echo"), "the parent's stored selection")
	// A rebuild is what relists, so the parent's own request is read after a
	// /clear: it holds the one tool and not the server's other one.
	waitToolNotice(t, parentEvents, parent, 0, 60*time.Second)
	sendPrompt(t, f.client, parent, "/clear")
	waitClearBoundary(t, parentEvents, parent, 0, 60*time.Second)
	sendPrompt(t, f.client, parent, "parent")
	reqs := model.waitRequests(t, 1, 60*time.Second)
	parentTools := defsRequestTools(t, reqs[0])
	c.True(defsToolsInclude(t, parentTools, echoName), "the parent must list the chosen tool: %s", parentTools)
	c.False(defsToolsInclude(t, parentTools, pingName), "the parent must not list the server's other tool: %s", parentTools)

	child := f.spawnReadOnly(func(req *rafikiv1.SpawnRequest) {
		req.ParentChildId = parent
		req.Name = "tool-edit-child-" + uniqueSuffix()
		req.McpServers = &rafikiv1.StringList{Items: []string{name}}
	})
	sendPrompt(t, f.client, child, "child")
	reqs = model.waitRequests(t, 2, 60*time.Second)
	childTools := defsRequestTools(t, reqs[1])
	c.True(defsToolsInclude(t, childTools, echoName), "the child must keep the tool it inherited: %s", childTools)
	c.False(defsToolsInclude(t, childTools, pingName),
		"the child asked for the whole server but may only narrow its parent's set: %s", childTools)
}

// ─── 6. a model switch keeps the edited servers ──────────────────────────────

// TestFundiToolEditModelSwitchKeepsTheEditedServers: `rafiki models switch`
// replaces the child by a fork, and the daemon carries the operator's edited
// server list onto the fork so no client has to.
func TestFundiToolEditModelSwitchKeepsTheEditedServers(t *testing.T) {
	t.Parallel()
	c := assert.NewAborting(t)
	up := newEditMCPUpstream(t)
	name := serverName()
	model := newEditModel(t, editReply{})
	f := newToolEditFixture(t, model)
	f.putDefinition(name, up.url)

	childName := "tool-edit-switch-" + uniqueSuffix()
	// The source starts with no MCP server at all, so the edit below really
	// adds one.
	source := f.spawnReadOnly(func(req *rafikiv1.SpawnRequest) {
		req.Name = childName
		req.McpServers = &rafikiv1.StringList{Items: []string{}}
	})
	sendPrompt(t, f.client, source, "hello")
	model.waitRequests(t, 1, 60*time.Second)
	waitForStatus(t, f.d, source, "idle", 60*time.Second)
	c.EqDiff([]string{name}, f.setMCPServers(source, name), "the source's stored selection")

	// The switch runs as the user, so the fork's owner matches the source's and
	// the daemon copies the selection.
	configDir := t.TempDir()
	writeCliProfile(t, configDir, f.d.socketPath)
	tokenDir := filepath.Join(configDir, "rafiki", "profiles", "it")
	c.NoError(os.MkdirAll(tokenDir, 0o700), "mkdir the profile token dir")
	c.NoError(os.WriteFile(filepath.Join(tokenDir, "token"), []byte(f.token+"\n"), 0o600), "write the profile token")

	out, err := cliCmdIn(t, f.d, configDir, "models", "switch", childName, "fakellm/mini").CombinedOutput()
	c.NoError(err, "rafiki models switch failed: %v\noutput: %s", err, out)

	switched := ""
	deadline := time.Now().Add(60 * time.Second)
	for time.Now().Before(deadline) && switched == "" {
		for _, ch := range listChildren(t, f.client) {
			if ch.GetName() == childName && ch.GetChildId() != source {
				switched = ch.GetChildId()
			}
		}
		if switched == "" {
			time.Sleep(100 * time.Millisecond)
		}
	}
	c.NotEq("", switched, "no child inherited the source's name %q; output: %s", childName, out)
	t.Cleanup(func() { killChildren(t, f.client, switched) })

	tools := f.listAgentTools(switched)
	c.EqDiff([]string{name}, tools.GetChosenMcpServers().GetItems(), "the switched child's chosen mcp_servers")
}

// ─── 7. a child credential is refused ────────────────────────────────────────

// TestFundiToolEditChildCredentialRefused: SetSettings and ListAgentTools are
// userOnly, so a real per-child secret is refused PermissionDenied by the
// policy gate on the mounted route.
func TestFundiToolEditChildCredentialRefused(t *testing.T) {
	t.Parallel()
	ck := assert.NewAborting(t)
	d, dumps := bootMCPChildDaemon(t)
	userToken := d.createMCPUser(t)
	child := mcpSpawnClaudeChild(t, mcpConnect(t, d.proxyURL, userToken), "tool-edit-refused")
	childToken := waitClaudeDump(t, d, dumps, child).envValue("RAFIKI_MCP_TOKEN")
	ck.NotEq("", childToken, "the spawned claude child's environment carries no RAFIKI_MCP_TOKEN")

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	client := d.connectClient()

	// The credential resolves: an anyCaller row admits it, so the refusals
	// below are the policy gate's and not a dead token's.
	if _, err := client.ListModels(ctx, authorize(childToken, connect.NewRequest(&rafikiv1.ListModelsRequest{}))); err != nil {
		t.Fatalf("ListModels as the child credential = %v, want it admitted: the refusals below would prove nothing", err)
	}

	servers := &rafikiv1.StringList{Items: []string{"all"}}
	_, err := client.SetSettings(ctx, authorize(childToken, connect.NewRequest(&rafikiv1.SetSettingsRequest{
		ChildId:    child,
		McpServers: servers,
	})))
	ck.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "SetSettings as a child credential = %v, want PermissionDenied", err)

	_, err = client.ListAgentTools(ctx, authorize(childToken, connect.NewRequest(&rafikiv1.ListAgentToolsRequest{ChildId: child})))
	ck.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "ListAgentTools as a child credential = %v, want PermissionDenied", err)

	// The operator's own credential is admitted on the same route, so neither
	// refusal came from the request shape.
	_, err = client.ListAgentTools(ctx, authorize(userToken, connect.NewRequest(&rafikiv1.ListAgentToolsRequest{ChildId: child})))
	ck.NoError(err, "ListAgentTools as the child's owner")
}
