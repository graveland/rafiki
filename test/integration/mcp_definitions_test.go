// SPDX-License-Identifier: Apache-2.0

package integration_test

// End-to-end tests for per-user MCP definitions on real daemons and real
// `rafiki executor serve` processes: ownership, selection, offline behavior,
// destination policy, the claude child's /mcp/s/<name> surface, RPC admission,
// daemon-host config files, and restart recovery.

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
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

// ─── daemon and user fixture ─────────────────────────────────────────────────

// defsFixture wraps a DB-backed daemon with the executor plane enabled and a
// persistent secrets key, plus a pool and a control client for setup.
type defsFixture struct {
	t      *testing.T
	d      *daemon
	pool   *pgxpool.Pool
	client rafikiv1connect.ControlClient
}

func newDefsFixture(t *testing.T, extra ...string) *defsFixture {
	t.Helper()
	env := []string{
		"RAFIKI_SECRETS_KEY=" + mcpOAuthSecretsKey(t),
		"RAFIKI_EXECUTORS_ENABLED=1",
	}
	env = append(env, extra...)
	d := bootDaemonDB(t, nextDaemonID(), env...)
	t.Cleanup(func() {
		d.stopDaemonNoRemove()
		os.RemoveAll(d.homeDir)
	})
	pool := openPool(t, os.Getenv("RAFIKI_TEST_DSN"))
	t.Cleanup(pool.Close)
	return &defsFixture{t: t, d: d, pool: pool, client: d.connectClient()}
}

// user creates a user directly in the users store (the only way to mint an
// admin bit in tests) and removes its definition rows on cleanup.
func (f *defsFixture) user(prefix string, admin bool) (id, token string) {
	f.t.Helper()
	id, token = createRecallUser(f.t, f.pool, prefix+"-"+uniqueSuffix(), admin)
	f.t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		if _, err := f.pool.Exec(ctx, `DELETE FROM conversations.mcp_tool_cache WHERE owner_key = $1`, id); err != nil {
			f.t.Logf("cleanup mcp tool cache for %s: %v", id, err)
		}
		if _, err := f.pool.Exec(ctx, `DELETE FROM conversations.mcp_definition WHERE owner_user_id = $1::uuid`, id); err != nil {
			f.t.Logf("cleanup mcp definitions for %s: %v", id, err)
		}
	})
	return id, token
}

// secret writes a rafiki-source secret definition and one field value.
func (f *defsFixture) secret(token, name, field, envName, value string) {
	f.t.Helper()
	c := assert.NewAborting(f.t)
	dropSecretDefinitions(f.t, name)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	_, err := f.d.connectClient().PutSecretDefinition(ctx, authorize(token, connect.NewRequest(&rafikiv1.PutSecretDefinitionRequest{
		Definition: &rafikiv1.SecretDefinition{
			Name:   name,
			Source: "rafiki",
			Fields: []*rafikiv1.SecretField{{Key: field, Env: envName}},
		},
	})))
	c.NoError(err, "PutSecretDefinition(%s)", name)
	_, err = f.d.connectClient().PutSecretValue(ctx, authorize(token, connect.NewRequest(&rafikiv1.PutSecretValueRequest{
		Name: name, Field: field, Value: []byte(value),
	})))
	c.NoError(err, "PutSecretValue(%s)", name)
}

func (f *defsFixture) put(token string, def *rafikiv1.McpDefinition) *rafikiv1.McpDefinitionRow {
	f.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	resp, err := f.client.PutMcpDefinition(ctx, authorize(token, connect.NewRequest(&rafikiv1.PutMcpDefinitionRequest{Definition: def})))
	assert.NewAborting(f.t).NoError(err, "PutMcpDefinition(%s)", def.GetName())
	return resp.Msg.GetRow()
}

func (f *defsFixture) list(token string) *rafikiv1.ListMcpDefinitionsResponse {
	f.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	resp, err := f.client.ListMcpDefinitions(ctx, authorize(token, connect.NewRequest(&rafikiv1.ListMcpDefinitionsRequest{})))
	assert.NewAborting(f.t).NoError(err, "ListMcpDefinitions")
	return resp.Msg
}

func (f *defsFixture) test(token, name string) *rafikiv1.TestMcpDefinitionResponse {
	f.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	resp, err := f.client.TestMcpDefinition(ctx, authorize(token, connect.NewRequest(&rafikiv1.TestMcpDefinitionRequest{Name: name})))
	assert.NewAborting(f.t).NoError(err, "TestMcpDefinition(%s)", name)
	return resp.Msg
}

// spawn starts a child through the control socket and returns its id and the
// spawn's non-fatal warnings.
func (f *defsFixture) spawn(token string, req *rafikiv1.SpawnRequest) (string, []string) {
	f.t.Helper()
	c := assert.NewAborting(f.t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	resp, err := f.d.connectClient().Spawn(ctx, authorize(token, connect.NewRequest(req)))
	c.NoError(err, "Spawn(%s)", req.GetName())
	c.NotEq("", resp.Msg.GetChildId(), "Spawn returned no child id")
	return resp.Msg.GetChildId(), resp.Msg.GetWarnings()
}

// events opens a durable stream replaying the child's whole log, with every
// ordinal treated as live.
func (f *defsFixture) events(childID string) *eventStream {
	f.t.Helper()
	return f.d.openEvents(f.t, childEventsSubject(childID), map[string]int32{childID: -1}, -1)
}

// ─── owned executors ─────────────────────────────────────────────────────────

// defsExec is one real `rafiki executor serve` process enrolled as a durable
// row owned by a user. It can be stopped and started again with the same
// credential and scratch.
type defsExec struct {
	id         string
	machine    string
	credential string
	scratch    string
	root       string
	env        []string
	store      executors.Store

	mu   sync.Mutex
	cmd  *testExecutorCommand
	logs *stderrBuf
}

func newDefsExec(f *defsFixture, ownerID, machine string, flags ...string) *defsExec {
	return newDefsExecEnv(f, ownerID, machine, nil, flags...)
}

// newDefsExecEnv is newDefsExec with extra executor-process environment (for a
// fixture claude binary or a dump directory).
func newDefsExecEnv(f *defsFixture, ownerID, machine string, env []string, flags ...string) *defsExec {
	f.t.Helper()
	c := assert.NewAborting(f.t)
	store := executorsdb.NewPostgresStore(f.pool)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	row, cred, err := store.Create(ctx, executors.NewToken{
		Labels:        map[string]string{"machine": machine},
		OwnerUserID:   ownerID,
		WorkspaceMode: "pinned",
		Isolation:     "none",
	})
	c.NoError(err, "create executor %s", machine)
	e := &defsExec{
		id: row.ID, machine: machine, credential: cred,
		scratch: f.t.TempDir(), root: f.t.TempDir(), env: env, store: store,
	}
	f.t.Cleanup(func() {
		e.stop(f.t)
		dctx, dcancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer dcancel()
		if err := store.Delete(dctx, row.ID); err != nil {
			f.t.Logf("delete executor %s: %v", machine, err)
		}
	})
	e.start(f.t, f.d, flags...)
	return e
}

func (e *defsExec) start(t *testing.T, d *daemon, flags ...string) {
	t.Helper()
	c := assert.NewAborting(t)
	e.mu.Lock()
	if e.cmd != nil {
		e.mu.Unlock()
		t.Fatalf("executor %s is already running", e.machine)
	}
	e.mu.Unlock()
	args := []string{
		"--root", e.root,
		"--connect-socket", filepath.Join(d.homeDir, "rafiki", "executor.sock"),
	}
	args = append(args, flags...)
	fixtureEnv := append([]string{"RAFIKI_EXECUTOR_CREDENTIAL=" + e.credential}, e.env...)
	cmd := newTestExecutorCommand(e.scratch, fixtureEnv, args...)
	logs := &stderrBuf{}
	cmd.Stderr = logs
	c.NoError(cmd.Start(), "start executor %s", e.machine)
	e.mu.Lock()
	e.cmd, e.logs = cmd, logs
	e.mu.Unlock()
}

func (e *defsExec) stop(t *testing.T) {
	t.Helper()
	e.mu.Lock()
	cmd := e.cmd
	e.cmd = nil
	e.mu.Unlock()
	if cmd == nil {
		return
	}
	_ = cmd.Process.Signal(os.Kill)
	_ = cmd.Wait()
}

func (f *defsFixture) waitExecutor(id string, want bool, timeout time.Duration) {
	f.t.Helper()
	deadline := time.Now().Add(timeout)
	var last []*rafikiv1.ExecutorRow
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		resp, err := f.d.connectClient().ListExecutors(ctx, connect.NewRequest(&rafikiv1.ListExecutorsRequest{}))
		cancel()
		if err == nil {
			last = resp.Msg.GetRows()
			for _, row := range last {
				if row.GetId() == id && row.GetConnected() == want {
					return
				}
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	f.t.Fatalf("executor %s connected=%v was never observed (rows: %v)", id, want, last)
}

// ─── MCP helpers ─────────────────────────────────────────────────────────────

const defsInitBody = `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"mcp-defs-it","version":"0"}}}`

func defsSha256(v string) string {
	sum := sha256.Sum256([]byte(v))
	return hex.EncodeToString(sum[:])
}

// defsConnectMCPURL opens an MCP client session against an arbitrary URL (the
// /mcp/s/<name> mount or an upstream fixture).
func defsConnectMCPURL(t *testing.T, url, token string) *mcp.ClientSession {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	transport := &mcp.StreamableClientTransport{
		Endpoint:   url,
		HTTPClient: &http.Client{Transport: mcpBearerTransport{token: token}},
	}
	sess, err := mcp.NewClient(&mcp.Implementation{Name: "mcp-defs-it", Version: "0.0.1"}, nil).Connect(ctx, transport, nil)
	assert.NewAborting(t).NoError(err, "mcp connect %s", url)
	t.Cleanup(func() { _ = sess.Close() })
	return sess
}

// defsRawPost sends one raw streamable-HTTP POST to url and returns the
// response (body already read) and its text.
func defsRawPost(t *testing.T, url, token, sessionID, body string) (*http.Response, string) {
	t.Helper()
	c := assert.NewAborting(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, strings.NewReader(body))
	c.NoError(err, "build request")
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if sessionID != "" {
		req.Header.Set("Mcp-Session-Id", sessionID)
	}
	resp, err := http.DefaultClient.Do(req)
	c.NoError(err, "POST %s", url)
	raw, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	c.NoError(err, "read body")
	return resp, string(raw)
}

// defsMCPUpstream is an in-process streamable-HTTP MCP server with one echo
// tool, recording the Authorization header of every request.
type defsMCPUpstream struct {
	srv   *httptest.Server
	url   string
	mu    sync.Mutex
	auths []string
}

func newDefsMCPUpstream(t *testing.T) *defsMCPUpstream {
	t.Helper()
	u := &defsMCPUpstream{}
	srv := mcp.NewServer(&mcp.Implementation{Name: "defs-upstream", Version: "1"}, nil)
	mcp.AddTool(srv, &mcp.Tool{Name: "echo", Description: "echo the message back"},
		func(_ context.Context, _ *mcp.CallToolRequest, in struct {
			Message string `json:"message"`
		}) (*mcp.CallToolResult, any, error) {
			return &mcp.CallToolResult{
				Content: []mcp.Content{&mcp.TextContent{Text: "echo: " + in.Message}},
			}, nil, nil
		})
	handler := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return srv }, nil)
	u.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		u.mu.Lock()
		u.auths = append(u.auths, r.Header.Get("Authorization"))
		u.mu.Unlock()
		handler.ServeHTTP(w, r)
	}))
	u.url = u.srv.URL + "/mcp"
	t.Cleanup(u.srv.Close)
	return u
}

func (u *defsMCPUpstream) authHeaders() []string {
	u.mu.Lock()
	defer u.mu.Unlock()
	return append([]string(nil), u.auths...)
}

// defsRecordingModel is an HTTP fake model that records every request body and
// answers each prompt with a tool_use turn (odd requests) or an end_turn reply
// (even requests), so a test can compare the tools array across turns.
type defsRecordingModel struct {
	srv       *httptest.Server
	toolName  string
	toolInput string

	mu     sync.Mutex
	bodies [][]byte
	calls  int
}

func newDefsRecordingModel(t *testing.T, toolName, toolInput string) *defsRecordingModel {
	t.Helper()
	m := &defsRecordingModel{toolName: toolName, toolInput: toolInput}
	m.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/messages" || r.Method != http.MethodPost {
			http.NotFound(w, r)
			return
		}
		raw, _ := io.ReadAll(r.Body)
		m.mu.Lock()
		idx := m.calls
		m.calls++
		m.bodies = append(m.bodies, raw)
		m.mu.Unlock()
		if idx%2 == 0 {
			defsWriteToolUseSSE(w, m.toolName, m.toolInput, idx)
			return
		}
		replyFakeSSE(w, "done", 10, 5)
	}))
	t.Cleanup(m.srv.Close)
	return m
}

func (m *defsRecordingModel) requests() [][]byte {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([][]byte, len(m.bodies))
	copy(out, m.bodies)
	return out
}

func (m *defsRecordingModel) waitRequests(t *testing.T, n int, timeout time.Duration) [][]byte {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if got := m.requests(); len(got) >= n {
			return got
		}
		time.Sleep(50 * time.Millisecond)
	}
	got := m.requests()
	t.Fatalf("recording model saw %d request(s), want at least %d", len(got), n)
	return nil
}

func defsWriteToolUseSSE(w http.ResponseWriter, toolName, toolInput string, n int) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.WriteHeader(http.StatusOK)
	partial, _ := json.Marshal(toolInput)
	events := []string{
		fmt.Sprintf("event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_fake_%d\",\"type\":\"message\",\"role\":\"assistant\",\"model\":\"mini\",\"content\":[],\"usage\":{\"input_tokens\":10,\"output_tokens\":1}}}\n\n", n),
		fmt.Sprintf("event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"tool_use\",\"id\":\"toolu_%d\",\"name\":%q,\"input\":{}}}\n\n", n, toolName),
		fmt.Sprintf("event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":%s}}\n\n", partial),
		"event: content_block_stop\ndata: {\"type\":\"content_block_stop\",\"index\":0}\n\n",
		"event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"tool_use\",\"stop_sequence\":null},\"usage\":{\"output_tokens\":5}}\n\n",
		"event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n",
	}
	for _, ev := range events {
		_, _ = io.WriteString(w, ev)
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
	}
}

// defsRequestTools returns the raw tools field of one recorded request body.
func defsRequestTools(t *testing.T, raw []byte) json.RawMessage {
	t.Helper()
	var body struct {
		Tools json.RawMessage `json:"tools"`
	}
	assert.NewAborting(t).NoError(json.Unmarshal(raw, &body), "decode recorded request")
	return body.Tools
}

// defsToolsInclude reports whether the raw tools array names toolName.
func defsToolsInclude(t *testing.T, toolsRaw json.RawMessage, toolName string) bool {
	t.Helper()
	var defs []struct {
		Name string `json:"name"`
	}
	assert.NewAborting(t).NoError(json.Unmarshal(toolsRaw, &defs), "decode recorded tools")
	for _, d := range defs {
		if d.Name == toolName {
			return true
		}
	}
	return false
}

// ─── file and marker helpers ─────────────────────────────────────────────────

func defsWriteFile(t *testing.T, path, body string) string {
	t.Helper()
	assert.NewAborting(t).NoError(os.WriteFile(path, []byte(body), 0o600), "write %s", path)
	return path
}

// writeDefsGlobalMCP writes the daemon's global mcp.json under its isolated
// config directory.
func writeDefsGlobalMCP(t *testing.T, d *daemon, body string) string {
	t.Helper()
	dir := filepath.Join(d.homeDir, "rafiki")
	assert.NewAborting(t).NoError(os.MkdirAll(dir, 0o700), "mkdir config dir")
	return defsWriteFile(t, filepath.Join(dir, "mcp.json"), body)
}

// defsWaitMarker waits until path exists (want=true) or stays absent for the
// whole window (want=false).
func defsWaitMarker(t *testing.T, path string, want bool, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		_, err := os.Stat(path)
		exists := err == nil
		if exists == want {
			return
		}
		if !time.Now().Before(deadline) {
			if want {
				t.Fatalf("marker %s never appeared within %v", path, timeout)
			}
			t.Fatalf("marker %s appeared but must not exist", path)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// ─── tests ───────────────────────────────────────────────────────────────────

// TestMCPDefinitionsTwoUsersSameNames: two users each own an executor and a
// definition of the same name; each agent reaches only its own definition and
// sees only its own token.
func TestMCPDefinitionsTwoUsersSameNames(t *testing.T) {
	t.Parallel()
	c := assert.NewAborting(t)
	f := newDefsFixture(t)
	fixture := buildMCPFixture(t)
	suffix := uniqueSuffix()
	defName := "srv-" + suffix
	norm := mcpdefs.NormalizeName(defName)
	toolName := "mcp__" + norm + "__env_sha256"
	script := fakeTurnsMCPCall(t, toolName, map[string]any{"name": "MCP_TOKEN"})

	type side struct {
		userID string
		token  string
		secret string
		exec   *defsExec
		digest string
	}
	var sides []side
	for _, label := range []string{"a", "b"} {
		userID, token := f.user("mcp-defs-"+label, false)
		secretName := "tok-" + label + "-" + suffix
		secretVal := "token-" + label + "-" + suffix
		f.secret(token, secretName, "token", "MCP_TOKEN", secretVal)
		machine := "mcpdefs-" + label + "-" + suffix
		ex := newDefsExec(f, userID, machine)
		f.waitExecutor(ex.id, true, 20*time.Second)
		f.put(token, &rafikiv1.McpDefinition{
			Name:     defName,
			Method:   "stdio",
			Executor: machine,
			Argv:     []string{fixture},
			Env:      map[string]string{"MCP_TOKEN": "{secret:" + secretName + ".token}"},
		})
		sides = append(sides, side{userID: userID, token: token, secret: secretVal, exec: ex, digest: defsSha256(secretVal)})
	}

	for i, s := range sides {
		child, _ := f.spawn(s.token, &rafikiv1.SpawnRequest{
			Cwd:       t.TempDir(),
			Kind:      protocol.KindFundi,
			Model:     "anthropic/claude-x",
			Name:      fmt.Sprintf("defs-owner-%d-%s", i, suffix),
			ExtraArgs: []string{"--fake-turns", script},
			NoSession: true,
		})
		es := f.events(child)
		sendPrompt(t, f.client, child, "go")
		es.waitEvent(t, userTextContainsAll(child, `"set":true`, `"sha256":"`+s.digest+`"`), 60*time.Second)
		es.mu.Lock()
		dump := es.dumpLocked()
		es.mu.Unlock()
		c.NotStrContains(dump, sides[1-i].digest, "user %d's agent saw the other user's token digest", i)

		// Each user's listing holds only their own definition.
		list := f.list(s.token)
		c.Len(list.GetRows(), 1, "user %d definitions", i)
		c.Eq(defName, list.GetRows()[0].GetDefinition().GetName(), "user %d definition name", i)
	}
}

// TestMCPDefinitionsTwoTokensOneMachine: two definitions of one stdio server
// run on one executor with their own tokens; one crash-loops and the other
// still answers.
func TestMCPDefinitionsTwoTokensOneMachine(t *testing.T) {
	t.Parallel()
	c := assert.NewAborting(t)
	f := newDefsFixture(t)
	fixture := buildMCPFixture(t)
	suffix := uniqueSuffix()
	userID, token := f.user("mcp-defs-two", false)
	secretA := "tok-a-" + suffix
	valA := "alpha-token-" + suffix
	secretB := "tok-b-" + suffix
	valB := "beta-token-" + suffix
	f.secret(token, secretA, "token", "MCP_TOKEN", valA)
	f.secret(token, secretB, "token", "MCP_TOKEN", valB)
	machine := "mcpdefs-two-" + suffix
	ex := newDefsExec(f, userID, machine)
	f.waitExecutor(ex.id, true, 20*time.Second)

	nameA := "alpha-" + suffix
	nameB := "beta-" + suffix
	f.put(token, &rafikiv1.McpDefinition{
		Name: nameA, Method: "stdio", Executor: machine,
		Argv: []string{fixture},
		Env:  map[string]string{"MCP_TOKEN": "{secret:" + secretA + ".token}"},
	})
	f.put(token, &rafikiv1.McpDefinition{
		Name: nameB, Method: "stdio", Executor: machine,
		Argv: []string{fixture, "-crash-on-start", "-report-env", "MCP_TOKEN"},
		Env:  map[string]string{"MCP_TOKEN": "{secret:" + secretB + ".token}"},
	})

	resA := f.test(token, nameA)
	c.True(resA.GetOk(), "alpha test with executor online: %s", resA.GetError())
	c.Contains(resA.GetTools(), "env_sha256", "alpha tools")

	// Three quick failures trip beta's crash-loop budget; the fourth attempt is
	// refused by the executor before anything is spawned.
	var errs []string
	for i := 0; i < 4; i++ {
		res := f.test(token, nameB)
		c.False(res.GetOk(), "beta attempt %d unexpectedly connected", i)
		errs = append(errs, res.GetError())
	}
	c.StrContains(errs[3], "refusing new spawns", "beta's fourth attempt must hit the crash-loop refusal")
	sawDigest := false
	for _, e := range errs {
		if strings.Contains(e, defsSha256(valB)) {
			sawDigest = true
		}
		c.NotStrContains(e, valB, "beta's crash diagnostic carried the token value")
	}
	c.True(sawDigest, "beta's crash diagnostic never reported its own token digest: %v", errs)

	// Alpha still connects after beta's crash loop.
	resA2 := f.test(token, nameA)
	c.True(resA2.GetOk(), "alpha must still connect after beta crash-looped: %s", resA2.GetError())

	// A child calls alpha's tool: it sees alpha's token and never beta's.
	normA := mcpdefs.NormalizeName(nameA)
	script := fakeTurnsMCPCall(t, "mcp__"+normA+"__env_sha256", map[string]any{"name": "MCP_TOKEN"})
	child, _ := f.spawn(token, &rafikiv1.SpawnRequest{
		Cwd:       t.TempDir(),
		Kind:      protocol.KindFundi,
		Model:     "anthropic/claude-x",
		Name:      "defs-two-" + suffix,
		ExtraArgs: []string{"--fake-turns", script},
		NoSession: true,
	})
	es := f.events(child)
	sendPrompt(t, f.client, child, "go")
	es.waitEvent(t, userTextContainsAll(child, `"set":true`, `"sha256":"`+defsSha256(valA)+`"`), 60*time.Second)
	es.mu.Lock()
	dump := es.dumpLocked()
	es.mu.Unlock()
	c.NotStrContains(dump, defsSha256(valB), "alpha's agent saw beta's token digest")
	c.NotStrContains(dump, valB, "alpha's agent saw beta's token value")
}

// TestMCPDefinitionsExecutorOfflineAtSpawn: with a saved tool list the agent
// starts while its executor is offline, has the tools, gets the unavailable
// error, and succeeds once the executor connects, with byte-identical tools
// in every model request.
func TestMCPDefinitionsExecutorOfflineAtSpawn(t *testing.T) {
	t.Parallel()
	c := assert.NewAborting(t)
	fixture := buildMCPFixture(t)
	suffix := uniqueSuffix()
	defName := "offline-" + suffix
	norm := mcpdefs.NormalizeName(defName)
	toolName := "mcp__" + norm + "__env_sha256"
	model := newDefsRecordingModel(t, toolName, `{"name":"MCP_TOKEN"}`)
	providers := writeProviderKeysProviders(t, model.srv.URL)
	f := newDefsFixture(t, "RAFIKI_PROVIDERS="+providers)
	userID, token := f.user("mcp-defs-offline", false)
	secretName := "tok-" + suffix
	secretVal := "offline-token-" + suffix
	f.secret(token, secretName, "token", "MCP_TOKEN", secretVal)
	machine := "mcpdefs-offline-" + suffix
	ex := newDefsExec(f, userID, machine)
	f.waitExecutor(ex.id, true, 20*time.Second)
	f.put(token, &rafikiv1.McpDefinition{
		Name: defName, Method: "stdio", Executor: machine,
		Argv: []string{fixture},
		Env:  map[string]string{"MCP_TOKEN": "{secret:" + secretName + ".token}"},
	})

	// Save the tool list while the executor is online.
	res := f.test(token, defName)
	c.True(res.GetOk(), "test with executor online: %s", res.GetError())

	ex.stop(t)
	f.waitExecutor(ex.id, false, 20*time.Second)

	child, _ := f.spawn(token, &rafikiv1.SpawnRequest{
		Cwd:       t.TempDir(),
		Kind:      protocol.KindFundi,
		Model:     providerKeysTestModel,
		Name:      "defs-offline-" + suffix,
		NoSession: true,
	})
	es := f.events(child)
	sendPrompt(t, f.client, child, "go")
	es.waitEvent(t, userTextContainsAll(child, "is unavailable", "executor", "offline"), 60*time.Second)

	reqs := model.waitRequests(t, 2, 60*time.Second)
	first := defsRequestTools(t, reqs[0])
	c.True(len(first) > 0 && string(first) != "null", "first request carried no tools array")
	c.True(defsToolsInclude(t, first, toolName), "first request tools missing %s", toolName)

	ex.start(t, f.d)
	f.waitExecutor(ex.id, true, 20*time.Second)
	time.Sleep(2100 * time.Millisecond) // past the failed-dial redial cooldown

	sendPrompt(t, f.client, child, "again")
	es.waitEvent(t, userTextContainsAll(child, `"set":true`, `"sha256":"`+defsSha256(secretVal)+`"`), 60*time.Second)

	reqs = model.waitRequests(t, 4, 60*time.Second)
	for i := range reqs {
		c.True(bytes.Equal(first, defsRequestTools(t, reqs[i])),
			"request %d tools array differs from the first", i)
	}
}

// TestMCPDefinitionsUnreachableNeverBlocksSpawn: a hanging server, a central
// via_executor entry with no executor, and a malformed global file never
// prevent a spawn from completing.
func TestMCPDefinitionsUnreachableNeverBlocksSpawn(t *testing.T) {
	t.Parallel()

	t.Run("hanging server", func(t *testing.T) {
		c := assert.NewAborting(t)
		f := newDefsFixture(t, mcpOAuthDaemonEnv(t)...)
		_, token := f.user("mcp-defs-hang", false)
		suffix := uniqueSuffix()
		stop := make(chan struct{})
		var stopOnce sync.Once
		hanging := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			select {
			case <-r.Context().Done():
			case <-stop:
			}
		}))
		stopServer := func() {
			stopOnce.Do(func() {
				close(stop)
				hanging.Close()
			})
		}
		t.Cleanup(stopServer)
		defName := "hang-" + suffix
		f.put(token, &rafikiv1.McpDefinition{Name: defName, Method: "http", Url: hanging.URL + "/mcp"})

		started := time.Now()
		child, warnings := f.spawn(token, &rafikiv1.SpawnRequest{
			Cwd: t.TempDir(), Kind: protocol.KindFundi, Model: "anthropic/claude-x",
			Name: "defs-hang-" + suffix, NoSession: true,
		})
		c.True(time.Since(started) < 15*time.Second, "spawn with a hanging server took %v", time.Since(started))
		c.NotEq("", child, "child id")
		joined := strings.Join(warnings, "\n")
		c.StrContains(joined, defName, "spawn warnings must name the unavailable server")
		c.StrContains(joined, "not available", "spawn warnings must say the server is unavailable")
		stopServer()
		killChildren(t, f.d.connectClient(), child)
	})

	t.Run("central via_executor with no executor", func(t *testing.T) {
		c := assert.NewAborting(t)
		f := newDefsFixture(t)
		_, token := f.user("mcp-defs-viaex", false)
		suffix := uniqueSuffix()
		name := "remote-" + suffix
		writeDefsGlobalMCP(t, f.d, fmt.Sprintf(`{"mcpServers":{%q:{"via_executor":{"selector":"machine=absent-%s","command":"whatever"}}}}`, name, suffix))

		started := time.Now()
		child, warnings := f.spawn(token, &rafikiv1.SpawnRequest{
			Cwd: t.TempDir(), Kind: protocol.KindFundi, Model: "anthropic/claude-x",
			Name: "defs-viaex-" + suffix, NoSession: true,
		})
		c.True(time.Since(started) < 15*time.Second, "spawn with an unreachable via_executor entry took %v", time.Since(started))
		c.NotEq("", child, "child id")
		joined := strings.Join(warnings, "\n")
		c.StrContains(joined, name, "spawn warnings must name the server")
		c.StrContains(joined, "not available", "spawn warnings must say the server is unavailable")
		killChildren(t, f.d.connectClient(), child)
	})

	t.Run("malformed global file", func(t *testing.T) {
		c := assert.NewAborting(t)
		f := newDefsFixture(t)
		_, token := f.user("mcp-defs-badfile", false)
		suffix := uniqueSuffix()
		writeDefsGlobalMCP(t, f.d, `{this is not json`)

		child, warnings := f.spawn(token, &rafikiv1.SpawnRequest{
			Cwd: t.TempDir(), Kind: protocol.KindFundi, Model: "anthropic/claude-x",
			Name: "defs-badfile-" + suffix, NoSession: true,
		})
		c.NotEq("", child, "child id")
		c.StrContains(strings.Join(warnings, "\n"), "could not be parsed", "spawn warnings must carry the parse warning")
		killChildren(t, f.d.connectClient(), child)
	})
}

// TestMCPDefinitionsPrivateAddressRefused: default destination policy refuses
// loopback, RFC 1918 and link-local metadata, and a redirect cannot reach a
// loopback target.
func TestMCPDefinitionsPrivateAddressRefused(t *testing.T) {
	t.Parallel()
	f := newDefsFixture(t)
	_, token := f.user("mcp-defs-private", false)
	suffix := uniqueSuffix()

	cases := []struct {
		name string
		url  string
		want string
	}{
		{"loopback", "http://127.0.0.1:9/mcp", "allow_http_hosts"},
		{"rfc1918", "https://10.0.0.1/mcp", "not public"},
		{"link-local metadata", "https://169.254.169.254/latest/meta-data", "not public"},
	}
	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewAborting(t)
			defName := fmt.Sprintf("priv-%d-%s", i, suffix)
			f.put(token, &rafikiv1.McpDefinition{Name: defName, Method: "http", Url: tc.url})
			res := f.test(token, defName)
			c.False(res.GetOk(), "%s: %s must be refused", tc.name, tc.url)
			c.StrContains(res.GetError(), tc.want, "%s refusal text", tc.name)
		})
	}

	t.Run("redirect to loopback", func(t *testing.T) {
		c := assert.NewAborting(t)
		// The operator allowance admits the initial loopback origin so the
		// request reaches the redirector; the redirect itself to a different
		// loopback origin must still be refused, and the target sees nothing.
		f2 := newDefsFixture(t, mcpOAuthDaemonEnv(t)...)
		_, token2 := f2.user("mcp-defs-redir", false)
		var targetHits atomic.Int32
		target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			targetHits.Add(1)
			http.Error(w, "must not be reached", http.StatusInternalServerError)
		}))
		t.Cleanup(target.Close)
		redirector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, target.URL+"/mcp", http.StatusFound)
		}))
		t.Cleanup(redirector.Close)
		defName := "redir-" + suffix
		f2.put(token2, &rafikiv1.McpDefinition{Name: defName, Method: "http", Url: redirector.URL + "/mcp"})
		res := f2.test(token2, defName)
		c.False(res.GetOk(), "a redirect to loopback must be refused")
		c.StrContains(res.GetError(), "redirect refused", "redirect refusal text")
		c.Eq(int32(0), targetHits.Load(), "the loopback redirect target received a request")
	})
}

// TestMCPDefinitionsClaudeChildHoldsNoToken: a claude child's argv, environment
// and staged config hold no definition secret, URL or argv; its servers are
// reached through /mcp/s/<name>.
func TestMCPDefinitionsClaudeChildHoldsNoToken(t *testing.T) {
	t.Parallel()
	c := assert.NewAborting(t)
	// Created before the daemon so its cleanup (and the upstream SSE stream the
	// daemon holds open) closes after the daemon is stopped.
	up := newDefsMCPUpstream(t)
	env := []string{"RAFIKI_SECRETS_KEY=" + mcpOAuthSecretsKey(t), "RAFIKI_EXECUTORS_ENABLED=1"}
	env = append(env, mcpOAuthDaemonEnv(t)...)
	d, dumps := bootMCPChildDaemon(t, env...)
	pool := openPool(t, os.Getenv("RAFIKI_TEST_DSN"))
	t.Cleanup(pool.Close)
	f := &defsFixture{t: t, d: d, pool: pool, client: d.connectClient()}

	userID, token := f.user("mcp-defs-claude", false)
	fixture := buildMCPFixture(t)
	suffix := uniqueSuffix()

	httpSecretName := "tok-http-" + suffix
	httpSecretVal := "http-secret-" + suffix
	stdioSecretName := "tok-stdio-" + suffix
	stdioSecretVal := "stdio-secret-" + suffix
	f.secret(token, httpSecretName, "token", "HTTP_TOKEN", httpSecretVal)
	f.secret(token, stdioSecretName, "token", "MCP_TOKEN", stdioSecretVal)

	bin := t.TempDir()
	c.Require().NoError(os.Symlink(fakeClaudeBin(t), filepath.Join(bin, "claude")), "symlink fake claude")
	execEnv := []string{
		"PATH=" + bin + string(os.PathListSeparator) + os.Getenv("PATH"),
		"FAKE_CLAUDE_DIR=" + dumps,
	}
	machine := "mcpdefs-claude-" + suffix
	ex := newDefsExecEnv(f, userID, machine, execEnv, "--launch", "claude")
	f.waitExecutor(ex.id, true, 20*time.Second)

	httpName := "http-" + suffix
	stdioName := "stdio-" + suffix
	httpNorm := mcpdefs.NormalizeName(httpName)
	stdioNorm := mcpdefs.NormalizeName(stdioName)
	argvMarker := "argv-marker-" + suffix
	f.put(token, &rafikiv1.McpDefinition{
		Name: httpName, Method: "http", Url: up.url,
		Headers: map[string]string{"Authorization": "Bearer {secret:" + httpSecretName + ".token}"},
	})
	f.put(token, &rafikiv1.McpDefinition{
		Name: stdioName, Method: "stdio", Executor: machine,
		Argv: []string{fixture, "-tag", argvMarker},
		Env:  map[string]string{"MCP_TOKEN": "{secret:" + stdioSecretName + ".token}"},
	})

	sess := mcpConnect(t, d.proxyURL, token)
	child := mcpSpawnClaudeChild(t, sess, "defs-claude-"+suffix)
	dump := waitClaudeDump(t, d, dumps, child)

	var mcpPath string
	for _, a := range dump.argv {
		if v, ok := strings.CutPrefix(a, "--mcp-config="); ok {
			mcpPath = v
		}
	}
	c.Require().NotEq("", mcpPath, "claude argv has no --mcp-config= element")
	cfgBytes, err := os.ReadFile(mcpPath)
	c.Require().NoError(err, "read staged MCP config %s", mcpPath)
	cfgText := string(cfgBytes)

	var doc struct {
		MCPServers map[string]struct {
			Type    string            `json:"type"`
			URL     string            `json:"url"`
			Headers map[string]string `json:"headers"`
		} `json:"mcpServers"`
	}
	c.Require().NoError(json.Unmarshal(cfgBytes, &doc), "decode staged MCP config")
	for _, norm := range []string{httpNorm, stdioNorm} {
		entry, ok := doc.MCPServers[norm]
		c.Require().True(ok, "staged config missing entry %q (servers %v)", norm, doc.MCPServers)
		c.Eq("http", entry.Type, "entry %s type", norm)
		c.Eq(d.proxyURL+"/mcp/s/"+norm, entry.URL, "entry %s url", norm)
		c.Eq("Bearer ${RAFIKI_MCP_TOKEN}", entry.Headers["Authorization"], "entry %s placeholder header", norm)
	}

	argvText := strings.Join(dump.argv, "\n")
	envText := strings.Join(dump.env, "\n")
	for _, forbidden := range []string{httpSecretVal, stdioSecretVal, up.url, argvMarker} {
		c.NotStrContains(argvText, forbidden, "claude argv leaked a definition secret, URL or argv")
		c.NotStrContains(envText, forbidden, "claude environment leaked a definition secret, URL or argv")
		c.NotStrContains(cfgText, forbidden, "claude MCP config leaked a definition secret, URL or argv")
	}
	childToken := dump.envValue("RAFIKI_MCP_TOKEN")
	c.Require().NotEq("", childToken, "child environment carries no RAFIKI_MCP_TOKEN")
	c.NotEq(httpSecretVal, childToken, "child token is the definition secret")

	// A call through /mcp/s/<name> works for both servers.
	httpSess := defsConnectMCPURL(t, d.proxyURL+"/mcp/s/"+httpNorm, childToken)
	res, text := mcpCallTool(t, httpSess, "echo", map[string]any{"message": "hi"})
	c.False(res.IsError, "echo through /mcp/s: %s", text)
	c.StrContains(text, "echo: hi", "echo result")
	auths := up.authHeaders()
	c.Require().NotEmpty(auths, "upstream saw no request")
	for _, a := range auths {
		c.Eq("Bearer "+httpSecretVal, a, "upstream Authorization header")
	}

	stdioSess := defsConnectMCPURL(t, d.proxyURL+"/mcp/s/"+stdioNorm, childToken)
	res, text = mcpCallTool(t, stdioSess, "env_sha256", map[string]any{"name": "MCP_TOKEN"})
	c.False(res.IsError, "env_sha256 through /mcp/s: %s", text)
	c.StrContains(text, `"sha256":"`+defsSha256(stdioSecretVal)+`"`, "stdio server saw its own secret")
}

// TestMCPDefinitionsClaudeChildScope: every refusal on /mcp/s/<name> through
// the mounted route is one identical 404.
func TestMCPDefinitionsClaudeChildScope(t *testing.T) {
	t.Parallel()
	c := assert.NewAborting(t)
	env := []string{"RAFIKI_SECRETS_KEY=" + mcpOAuthSecretsKey(t)}
	env = append(env, mcpOAuthDaemonEnv(t)...)
	d, dumps := bootMCPChildDaemon(t, env...)
	pool := openPool(t, os.Getenv("RAFIKI_TEST_DSN"))
	t.Cleanup(pool.Close)
	f := &defsFixture{t: t, d: d, pool: pool, client: d.connectClient()}

	_, token := f.user("mcp-defs-scope", false)
	up := newDefsMCPUpstream(t)
	suffix := uniqueSuffix()
	allowed := "allowed-" + suffix
	other := "other-" + suffix
	f.put(token, &rafikiv1.McpDefinition{Name: allowed, Method: "http", Url: up.url})
	f.put(token, &rafikiv1.McpDefinition{Name: other, Method: "http", Url: up.url})
	allowedNorm := mcpdefs.NormalizeName(allowed)

	// Child A is scoped to allowed-*; child B has no servers at all.
	spawnClaude := func(name string, servers *rafikiv1.StringList) claudeDump {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()
		resp, err := d.connectClient().Spawn(ctx, authorize(token, connect.NewRequest(&rafikiv1.SpawnRequest{
			Cwd:        t.TempDir(),
			Kind:       protocol.KindClaude,
			Model:      "anthropic/sonnet-latest",
			Name:       name,
			McpServers: servers,
			NoSession:  true,
		})))
		c.Require().NoError(err, "spawn claude child %s", name)
		return waitClaudeDump(t, d, dumps, resp.Msg.GetChildId())
	}
	dumpA := spawnClaude("defs-scope-a-"+suffix, &rafikiv1.StringList{Items: []string{allowed}})
	dumpB := spawnClaude("defs-scope-b-"+suffix, &rafikiv1.StringList{})
	tokenA := dumpA.envValue("RAFIKI_MCP_TOKEN")
	tokenB := dumpB.envValue("RAFIKI_MCP_TOKEN")
	bootToken := dumpA.envValue("ANTHROPIC_AUTH_TOKEN")
	c.Require().NotEq("", tokenA, "child A token")
	c.Require().NotEq("", tokenB, "child B token")
	c.Require().NotEq("", bootToken, "per-boot token")

	// Positive control: the child's own allowed server initializes.
	resp, body := defsRawPost(t, d.proxyURL+"/mcp/s/"+allowedNorm, tokenA, "", defsInitBody)
	c.Eq(http.StatusOK, resp.StatusCode, "allowed server initialize status (body %.200s)", body)
	c.True(strings.HasPrefix(resp.Header.Get("Content-Type"), "text/event-stream"), "allowed server answered %q", resp.Header.Get("Content-Type"))

	refusals := []struct {
		name  string
		url   string
		token string
	}{
		{"outside child A's set", d.proxyURL + "/mcp/s/" + mcpdefs.NormalizeName(other), tokenA},
		{"unknown name", d.proxyURL + "/mcp/s/no-such-" + suffix, tokenA},
		{"child B has no servers", d.proxyURL + "/mcp/s/" + allowedNorm, tokenB},
		{"user credential", d.proxyURL + "/mcp/s/" + allowedNorm, token},
		{"per-boot credential", d.proxyURL + "/mcp/s/" + allowedNorm, bootToken},
		{"extra path segment", d.proxyURL + "/mcp/s/" + allowedNorm + "/extra", tokenA},
	}
	var bodies []string
	for _, tc := range refusals {
		resp, body := defsRawPost(t, tc.url, tc.token, "", defsInitBody)
		c.Eq(http.StatusNotFound, resp.StatusCode, "%s: status (body %.200s)", tc.name, body)
		bodies = append(bodies, body)
	}
	for i := range bodies {
		c.Eq(bodies[0], bodies[i], "every /mcp/s refusal must answer the same body")
	}
	c.StrContains(bodies[0], "mcp server not found", "refusal body")
}

// TestMCPDefinitionsRPCAdmission: all four definition RPCs refuse a per-child
// and a per-boot credential through the mounted route and admit a user.
func TestMCPDefinitionsRPCAdmission(t *testing.T) {
	t.Parallel()
	ck := assert.NewAborting(t)
	d, dumps := bootMCPChildDaemon(t, "RAFIKI_SECRETS_KEY="+mcpOAuthSecretsKey(t))
	userToken := d.createMCPUser(t)
	child := mcpSpawnClaudeChild(t, mcpConnect(t, d.proxyURL, userToken), "defs-admission-child")
	dump := waitClaudeDump(t, d, dumps, child)
	childToken := dump.envValue("RAFIKI_MCP_TOKEN")
	bootToken := dump.envValue("ANTHROPIC_AUTH_TOKEN")
	ck.Require().NotEq("", childToken, "child environment carries no RAFIKI_MCP_TOKEN")
	ck.Require().NotEq("", bootToken, "child environment carries no ANTHROPIC_AUTH_TOKEN")

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	client := d.connectClient()
	suffix := uniqueSuffix()
	defName := "admission-" + suffix

	// Both credentials resolve: ListModels admits either.
	for name, tok := range map[string]string{"per-child": childToken, "per-boot": bootToken} {
		if _, err := client.ListModels(ctx, authorize(tok, connect.NewRequest(&rafikiv1.ListModelsRequest{}))); err != nil {
			t.Fatalf("ListModels as %s credential = %v, want it admitted: the refusals below would prove nothing", name, err)
		}
	}

	refused := func(where string, err error) {
		t.Helper()
		ck.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "%s must be PermissionDenied, got %v", where, err)
	}
	putReq := func() *connect.Request[rafikiv1.PutMcpDefinitionRequest] {
		return connect.NewRequest(&rafikiv1.PutMcpDefinitionRequest{Definition: &rafikiv1.McpDefinition{
			Name: defName, Method: "http", Url: "https://example.invalid/mcp",
		}})
	}

	for name, tok := range map[string]string{"per-child": childToken, "per-boot": bootToken} {
		_, err := client.PutMcpDefinition(ctx, authorize(tok, putReq()))
		refused("PutMcpDefinition as "+name, err)
		_, err = client.ListMcpDefinitions(ctx, authorize(tok, connect.NewRequest(&rafikiv1.ListMcpDefinitionsRequest{})))
		refused("ListMcpDefinitions as "+name, err)
		_, err = client.DeleteMcpDefinition(ctx, authorize(tok, connect.NewRequest(&rafikiv1.DeleteMcpDefinitionRequest{Name: defName})))
		refused("DeleteMcpDefinition as "+name, err)
		_, err = client.TestMcpDefinition(ctx, authorize(tok, connect.NewRequest(&rafikiv1.TestMcpDefinitionRequest{Name: defName})))
		refused("TestMcpDefinition as "+name, err)
	}

	// The unix socket's local trust is not a named user, so namedUser refuses it.
	_, err := client.ListMcpDefinitions(ctx, connect.NewRequest(&rafikiv1.ListMcpDefinitionsRequest{}))
	refused("ListMcpDefinitions over the unix socket", err)

	// A user credential is admitted through the same mounted route.
	list, err := client.ListMcpDefinitions(ctx, authorize(userToken, connect.NewRequest(&rafikiv1.ListMcpDefinitionsRequest{})))
	ck.NoError(err, "ListMcpDefinitions as a user")
	ck.Len(list.Msg.GetRows(), 0, "a fresh user has no definitions")
	_, err = client.PutMcpDefinition(ctx, authorize(userToken, putReq()))
	ck.NoError(err, "PutMcpDefinition as a user")
	t.Cleanup(func() {
		cctx, ccancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer ccancel()
		_, _ = client.DeleteMcpDefinition(cctx, authorize(userToken, connect.NewRequest(&rafikiv1.DeleteMcpDefinitionRequest{Name: defName})))
	})
	list, err = client.ListMcpDefinitions(ctx, authorize(userToken, connect.NewRequest(&rafikiv1.ListMcpDefinitionsRequest{})))
	ck.NoError(err, "ListMcpDefinitions after Put")
	ck.Len(list.Msg.GetRows(), 1, "the user's definition is listed")
	_, err = client.TestMcpDefinition(ctx, authorize(userToken, connect.NewRequest(&rafikiv1.TestMcpDefinitionRequest{Name: "absent-" + suffix})))
	ck.Eq(connect.CodeNotFound, connect.CodeOf(err), "TestMcpDefinition of an absent name")
	_, err = client.DeleteMcpDefinition(ctx, authorize(userToken, connect.NewRequest(&rafikiv1.DeleteMcpDefinitionRequest{Name: defName})))
	ck.NoError(err, "DeleteMcpDefinition as a user")
}

// TestMCPDefinitionsConfigPathNeedsAdmin: mcp_config, both extra_args spellings
// and <cwd>/.mcp.json are refused to a non-admin and honoured for an admin.
func TestMCPDefinitionsConfigPathNeedsAdmin(t *testing.T) {
	t.Parallel()
	c := assert.NewAborting(t)
	f := newDefsFixture(t)
	fixture := buildMCPFixture(t)
	suffix := uniqueSuffix()

	cfgFor := func(marker string) string {
		body, err := json.Marshal(map[string]any{
			"mcpServers": map[string]any{
				"marker": map[string]any{
					"command": fixture,
					"args":    []string{"-marker-file", marker},
				},
			},
		})
		c.NoError(err, "marshal config")
		return defsWriteFile(t, filepath.Join(t.TempDir(), "mcp.json"), string(body))
	}

	spawnErr := func(token string, req *rafikiv1.SpawnRequest) error {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_, err := f.d.connectClient().Spawn(ctx, authorize(token, connect.NewRequest(req)))
		return err
	}
	baseReq := func(cwd string) *rafikiv1.SpawnRequest {
		return &rafikiv1.SpawnRequest{
			Cwd: cwd, Kind: protocol.KindFundi, Model: "anthropic/claude-x",
			Name:      "defs-config-" + suffix + "-" + fmt.Sprint(time.Now().UnixNano()),
			NoSession: true,
		}
	}

	// Non-admin: every daemon-host config form is refused or ignored.
	_, userToken := f.user("mcp-defs-cfg-user", false)
	for _, name := range []string{"mcp_config", "extra_args space", "extra_args equals"} {
		marker := filepath.Join(t.TempDir(), "refused.marker")
		cfgPath := cfgFor(marker)
		r := baseReq(t.TempDir())
		switch name {
		case "mcp_config":
			r.McpConfig = cfgPath
		case "extra_args space":
			r.ExtraArgs = []string{"--mcp-config", cfgPath}
		case "extra_args equals":
			r.ExtraArgs = []string{"--mcp-config=" + cfgPath}
		}
		err := spawnErr(userToken, r)
		c.Error(err, "%s: a non-admin must be refused", name)
		c.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "%s refusal code", name)
		c.StrContains(err.Error(), "admin", "%s refusal text", name)
		c.False(fileExists(marker), "%s started a daemon-host server for a non-admin", name)
	}
	marker := filepath.Join(t.TempDir(), "cwd.marker")
	cwdCfgDir := t.TempDir()
	cfgBody, err := json.Marshal(map[string]any{
		"mcpServers": map[string]any{
			"marker": map[string]any{"command": fixture, "args": []string{"-marker-file", marker}},
		},
	})
	c.NoError(err, "marshal cwd config")
	defsWriteFile(t, filepath.Join(cwdCfgDir, ".mcp.json"), string(cfgBody))
	child, _ := f.spawn(userToken, &rafikiv1.SpawnRequest{
		Cwd: cwdCfgDir, Kind: protocol.KindFundi, Model: "anthropic/claude-x",
		Name: "defs-cfg-cwd-user-" + suffix, NoSession: true,
	})
	killChildren(t, f.d.connectClient(), child)
	time.Sleep(1500 * time.Millisecond)
	c.False(fileExists(marker), "a non-admin's <cwd>/.mcp.json started a daemon-host server")

	// Admin: each form starts the server and writes its marker.
	_, adminToken := f.user("mcp-defs-cfg-admin", true)
	for _, tc := range []struct {
		name   string
		marker string
	}{
		{"mcp_config", filepath.Join(t.TempDir(), "admin-a.marker")},
		{"extra_args space", filepath.Join(t.TempDir(), "admin-b.marker")},
		{"extra_args equals", filepath.Join(t.TempDir(), "admin-c.marker")},
		{"cwd .mcp.json", filepath.Join(t.TempDir(), "admin-d.marker")},
	} {
		cfgPath := cfgFor(tc.marker)
		r := baseReq(t.TempDir())
		switch tc.name {
		case "mcp_config":
			r.McpConfig = cfgPath
		case "extra_args space":
			r.ExtraArgs = []string{"--mcp-config", cfgPath}
		case "extra_args equals":
			r.ExtraArgs = []string{"--mcp-config=" + cfgPath}
		case "cwd .mcp.json":
			dir := t.TempDir()
			defsWriteFile(t, filepath.Join(dir, ".mcp.json"), readDefsFile(t, cfgPath))
			r.Cwd = dir
		}
		child, _ := f.spawn(adminToken, r)
		defsWaitMarker(t, tc.marker, true, 20*time.Second)
		killChildren(t, f.d.connectClient(), child)
	}
}

// TestMCPDefinitionsSurviveRestart: a resumed agent keeps its server set, and
// it starts while its server's executor is still disconnected.
func TestMCPDefinitionsSurviveRestart(t *testing.T) {
	t.Parallel()
	c := assert.NewAborting(t)
	fixture := buildMCPFixture(t)
	suffix := uniqueSuffix()
	allowedName := "allowed-" + suffix
	otherName := "other-" + suffix
	allowedTool := "mcp__" + mcpdefs.NormalizeName(allowedName) + "__env_sha256"
	otherTool := "mcp__" + mcpdefs.NormalizeName(otherName) + "__env_sha256"
	model := newDefsRecordingModel(t, allowedTool, `{"name":"MCP_TOKEN"}`)
	providers := writeProviderKeysProviders(t, model.srv.URL)

	id := nextDaemonID()
	d1 := bootDaemonDB(t, id,
		"RAFIKI_SECRETS_KEY="+mcpOAuthSecretsKey(t),
		"RAFIKI_EXECUTORS_ENABLED=1",
		"RAFIKI_PROVIDERS="+providers,
	)
	t.Cleanup(func() { os.RemoveAll(d1.homeDir) })
	pool := openPool(t, os.Getenv("RAFIKI_TEST_DSN"))
	t.Cleanup(pool.Close)
	f := &defsFixture{t: t, d: d1, pool: pool, client: d1.connectClient()}

	userID, token := f.user("mcp-defs-restart", false)
	secretName := "tok-" + suffix
	secretVal := "restart-token-" + suffix
	f.secret(token, secretName, "token", "MCP_TOKEN", secretVal)
	machine := "mcpdefs-restart-" + suffix
	ex := newDefsExec(f, userID, machine)
	f.waitExecutor(ex.id, true, 20*time.Second)
	for _, name := range []string{allowedName, otherName} {
		f.put(token, &rafikiv1.McpDefinition{
			Name: name, Method: "stdio", Executor: machine,
			Argv: []string{fixture},
			Env:  map[string]string{"MCP_TOKEN": "{secret:" + secretName + ".token}"},
		})
		res := f.test(token, name)
		c.True(res.GetOk(), "test %s with executor online: %s", name, res.GetError())
	}

	child, _ := f.spawn(token, &rafikiv1.SpawnRequest{
		Cwd:        t.TempDir(),
		Kind:       protocol.KindFundi,
		Model:      providerKeysTestModel,
		Name:       "defs-restart-" + suffix,
		McpServers: &rafikiv1.StringList{Items: []string{allowedName}},
		NoSession:  true,
	})
	es := f.events(child)
	sendPrompt(t, f.client, child, "go")
	es.waitEvent(t, userTextContainsAll(child, `"set":true`, `"sha256":"`+defsSha256(secretVal)+`"`), 60*time.Second)
	reqs := model.waitRequests(t, 2, 60*time.Second)
	first := defsRequestTools(t, reqs[0])
	c.True(defsToolsInclude(t, first, allowedTool), "first request tools missing %s", allowedTool)
	c.False(defsToolsInclude(t, first, otherTool), "first request tools included the excluded server %s", otherTool)

	// Take the server's executor away before the restart.
	ex.stop(t)
	f.waitExecutor(ex.id, false, 20*time.Second)
	_ = d1.proc.Process.Signal(syscall.SIGTERM)
	_ = d1.proc.Wait()

	d2 := restartResumeDaemon(t, d1, id, providers)
	f2 := &defsFixture{t: t, d: d2, pool: pool, client: d2.connectClient()}

	// The child resumes to idle while its server's executor is still offline.
	waitForStatus(t, d2, child, "idle", 60*time.Second)
	f2.waitExecutor(ex.id, false, 5*time.Second)

	// Reconnect the executor; the resumed agent still has its own set.
	ex.start(t, d2)
	f2.waitExecutor(ex.id, true, 20*time.Second)
	time.Sleep(2100 * time.Millisecond) // past the failed-dial redial cooldown

	es2 := f2.events(child)
	sendPrompt(t, f2.client, child, "again")
	es2.waitEvent(t, userTextContainsAll(child, `"set":true`, `"sha256":"`+defsSha256(secretVal)+`"`), 60*time.Second)
	reqs = model.waitRequests(t, 4, 60*time.Second)
	after := defsRequestTools(t, reqs[2])
	c.True(defsToolsInclude(t, after, allowedTool), "resumed request tools missing %s", allowedTool)
	c.False(defsToolsInclude(t, after, otherTool), "resumed request tools included the excluded server %s", otherTool)
	// The MCP tools must be byte-identical across the restart; other tools
	// (lsp_* from an online executor) may legitimately differ while the
	// executor is offline.
	c.True(bytes.Equal(defsMCPTools(t, first), defsMCPTools(t, after)), "the resumed agent's MCP tool definitions changed")
}

// defsMCPTools returns the tools array narrowed to the mcp__ entries, encoded
// byte-for-byte as the recorded request carried them.
func defsMCPTools(t *testing.T, toolsRaw json.RawMessage) []byte {
	t.Helper()
	var entries []json.RawMessage
	assert.NewAborting(t).NoError(json.Unmarshal(toolsRaw, &entries), "decode recorded tools")
	out := []byte{'['}
	for _, entry := range entries {
		var named struct {
			Name string `json:"name"`
		}
		assert.NewAborting(t).NoError(json.Unmarshal(entry, &named), "decode recorded tool")
		if !strings.HasPrefix(named.Name, "mcp__") {
			continue
		}
		if len(out) > 1 {
			out = append(out, ',')
		}
		out = append(out, entry...)
	}
	return append(out, ']')
}

// fileExists reports whether path exists.
func fileExists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

func readDefsFile(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	assert.NewAborting(t).NoError(err, "read %s", path)
	return string(b)
}
