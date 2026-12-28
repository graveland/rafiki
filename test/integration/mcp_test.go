// SPDX-License-Identifier: Apache-2.0

package integration_test

// End-to-end tests for the MCP agent-control surface (POST /mcp inside the
// proxy face). Everything here drives a REAL daemon subprocess over real HTTP:
// the auth middleware, the per-request server construction and the tool
// implementations are unit-tested elsewhere; only the seam between them is
// exercised here.
//
// Two rules from this package, restated because they bite exactly here:
//   - every run must pass -count=1, because go test caching cannot see through
//     to a daemon subprocess;
//   - a proxy-listener failure surfaces as a dead MCP face
//     endpoint rather than a meaningful error, so every fatal below carries the
//     daemon's captured stderr.

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"

	"github.com/multigres/testkit/assert"
)

// mcpSharedToolNames is the common part of the exact user and child inventories.
// The daemon under test is DB-backed, so recall is wired (startRecall runs unconditionally on
// a pool) and the shared recall/memory tools materialize. With no
// [embeddings]/[summaries] config they answer BM25-only, which still makes
// them real tools. The same DB is why the five sandbox tools materialize: the
// sandbox verbs need only the sandbox table (cmd/rafikid's sandboxStore), and
// they decline on a DB-less daemon — the same nil-means-decline rule the
// preset tools follow.
var mcpSharedToolNames = []string{
	"agent_spawn",
	"agent_list",
	"agent_view",
	"agent_send",
	"agent_kill",
	"agent_set_budget",
	"agent_route",
	"agent_models",
	"agent_tag",
	"agent_tags",
	"agent_untag",
	"sandbox_create",
	"sandbox_list",
	"sandbox_remove",
	"sandbox_sync",
	"sandbox_sync_repo",
	"task_add",
	"task_update",
	"task_drop",
	"task_list",
	"task_block",
	"task_claim",
	"task_frontier",
	"task_ledgers",
	"task_release",
	"quota_status",
	"conversation_search",
	"conversation_list",
	"conversation_export",
	"conversation_query",
	"preset_list",
	"preset_get",
	"preset_put",
	"preset_delete",
	"recall",
	"recall_context",
	"memory_put",
	"memory_get",
	"memory_tree",
	"memory_delete",
	"memory_read",
	"memory_edit",
	"memory_append",
	"memory_verify",
	"memory_paths",
	"memory_move",
	"memory_copy",
	"memory_delete_tree",
}

// The observed DB lifecycle store adds the bulk move only for user credentials.
var mcpToolNames = append(slices.Clone(mcpSharedToolNames), "memory_move_tree")

// mcpQuestionToolNames is the six operator-question tools. Only a TOP-LEVEL,
// OWNED child may ask (the asking-capable rule: registered, non-native, kind
// fundi or claude, no parent label, non-empty owner), so these are the one
// group that separates the two child inventories below. A user credential is
// offered none either: a question is asked by an agent, never by the operator.
var mcpQuestionToolNames = []string{
	"question_create", "question_update", "question_withdraw",
	"question_reply", "question_list", "question_get", "notify_operator",
}

// mcpChildToolNames is a TOP-LEVEL Claude child's inventory on the DB-backed
// MCP face: the shared owner-bound recall and memory tools (not the bulk move),
// reporting, notes, compact, schedules, watches, and the question tools.
// Task tools are listed for both callers, but
// task_claim requires a child ID.
var mcpChildToolNames = append(append(slices.Clone(mcpSharedToolNames),
	"agent_report", "agent_result",
	"pin", "unpin", "pins", "context_usage", "compact",
	"CronCreate", "CronDelete", "CronList", "ScheduleWakeup",
	"memory_watch", "memory_unwatch", "memory_watches"),
	mcpQuestionToolNames...)

// mcpParentedChildToolNames is a PARENTED child's inventory: the same set
// without the question tools. A child with a parent asks its coordinator with
// agent_report and is never asking-capable, so the daemon offers it no question
// tool at all. It is DERIVED from the top-level set rather than hand-listed, so
// a tool added to one cannot silently go missing from the other.
var mcpParentedChildToolNames = withoutToolNames(mcpChildToolNames, mcpQuestionToolNames)

// withoutToolNames returns have minus every name in drop, in have's order.
func withoutToolNames(have, drop []string) []string {
	out := make([]string, 0, len(have))
	for _, name := range have {
		if !slices.Contains(drop, name) {
			out = append(out, name)
		}
	}
	return out
}

// ─── harness: daemon with a known proxy port ─────────────────────────────────

// bootMCPDaemon boots the DB-backed daemon the MCP tests drive, over the
// shared bootDaemonDB path: migrations, an ephemeral loopback proxy port,
// stderr capture, and both readiness waits (control UDS accepting, proxy face
// announcing its resolved port on stderr — read back as d.proxyURL). What
// remains here is this file's business, not harness material: noRealProviderEnv,
// so a spawned child's turn can never reach (or spend against) a real
// provider, and removal of the state dir on cleanup, which bootDaemonDB
// deliberately skips so its restart tests can come back against the same tree.
func bootMCPDaemon(t *testing.T, extraEnv ...string) *daemon {
	t.Helper()
	d := bootDaemonDB(t, nextDaemonID(), append(noRealProviderEnv(), extraEnv...)...)
	t.Cleanup(func() {
		// Stop first, then remove: this cleanup runs before bootDaemonDB's own
		// (LIFO), and stopping an already-stopped daemon is a no-op.
		d.stopDaemonNoRemove()
		os.RemoveAll(d.homeDir)
	})
	return d
}

// createMCPUser mints a user over the daemon's control socket with the generated Connect
// client (CreateUser) and returns its bearer token. The UDS is the daemon's
// trust boundary, so the call needs no credential; the token is what the MCP
// face authenticates with.
func (d *daemon) createMCPUser(t *testing.T) string {
	t.Helper()
	c := assert.NewAborting(t)
	username := "mcp-it-" + uniqueSuffix()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	resp, err := d.control(t).CreateUser(ctx, connect.NewRequest(&rafikiv1.CreateUserRequest{Username: username}))
	c.NoError(err, "CreateUser failed")
	c.NotEq("", resp.Msg.GetToken(), "CreateUser returned no token")
	// The token is shown exactly once by design, so there is nothing to
	// re-derive later; remove the user on cleanup so the shared test database
	// does not accumulate active test identities.
	t.Cleanup(func() {
		rctx, rcancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer rcancel()
		if _, err := d.control(t).RemoveUser(rctx, connect.NewRequest(&rafikiv1.RemoveUserRequest{Username: username})); err != nil {
			t.Logf("RemoveUser(%s): %v", username, err)
		}
	})
	return resp.Msg.GetToken()
}

// ─── MCP client plumbing ─────────────────────────────────────────────────────

// mcpBearerTransport injects the caller's token on every request — the same
// pattern pkg/fundi/tools/mcp.go's headerRoundTripper uses, because
// StreamableClientTransport has no headers field of its own.
type mcpBearerTransport struct {
	token string
}

func (t mcpBearerTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	r := req.Clone(req.Context())
	r.Header.Set("Authorization", "Bearer "+t.token)
	return http.DefaultTransport.RoundTrip(r)
}

// mcpConnect opens an MCP session over streamable HTTP against the daemon's
// /mcp mount. No http.Client.Timeout: the client holds a long-lived standalone
// SSE stream open, which a whole-client timeout would kill.
func mcpConnect(t *testing.T, proxyURL, token string) *mcp.ClientSession {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	transport := &mcp.StreamableClientTransport{
		Endpoint:   proxyURL + "/mcp",
		HTTPClient: &http.Client{Transport: mcpBearerTransport{token: token}},
	}
	sess, err := mcp.NewClient(&mcp.Implementation{Name: "mcp-it", Version: "0.0.1"}, nil).Connect(ctx, transport, nil)
	assert.NewAborting(t).NoError(err, "mcp connect")
	t.Cleanup(func() { _ = sess.Close() })
	return sess
}

// mcpCallTool invokes one tool and returns its flattened text along with the
// result, so callers can assert on IsError themselves (the MCP contract makes
// a tool failure a result with IsError, never a transport error).
func mcpCallTool(t *testing.T, sess *mcp.ClientSession, name string, args map[string]any) (*mcp.CallToolResult, string) {
	t.Helper()
	c := assert.NewAborting(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	res, err := sess.CallTool(ctx, &mcp.CallToolParams{Name: name, Arguments: args})
	c.NoError(err, "%s: transport error", name)
	c.NotNil(res, "%s: nil result", name)
	return res, mcpResultText(res)
}

// mcpOK calls a tool and fails the test if the tool reported an error,
// returning the result text on success.
func mcpOK(t *testing.T, sess *mcp.ClientSession, name string, args map[string]any) string {
	t.Helper()
	res, text := mcpCallTool(t, sess, name, args)
	assert.NewAborting(t).False(res.IsError, "%s: tool error: %s", name, text)
	return text
}

func mcpResultText(res *mcp.CallToolResult) string {
	var sb strings.Builder
	for _, c := range res.Content {
		if tc, ok := c.(*mcp.TextContent); ok {
			sb.WriteString(tc.Text)
		}
	}
	return sb.String()
}

// ─── the tests ───────────────────────────────────────────────────────────────

// TestMCPSurfaceEndToEnd drives the whole agent-control surface over real
// streamable HTTP against a real daemon: list the exact tool set, spawn a
// child through MCP, confirm it through the EXISTING Connect control plane
// (a surface that agrees with itself proves nothing), walk every read/steer
// verb and the task ledger, assert the parented-child budget refusal, and
// finish with a kill that reaches exited.
func TestMCPSurfaceEndToEnd(t *testing.T) {
	t.Parallel()
	ck := assert.NewAborting(t)
	fake := newBlockingFakeLLM(t)
	d := bootMCPDaemon(t, "RAFIKI_PROVIDERS="+writeFakeSSEProviders(t, fake.srv.URL))
	release := releaseBlockedOnce(fake)
	t.Cleanup(release)
	t.Cleanup(func() {
		if t.Failed() {
			t.Log(d.stderr.String())
		}
	})
	token := d.createMCPUser(t)
	sess := mcpConnect(t, d.proxyURL, token)

	// 3. ListTools must be the exact mcpToolNames pins.
	list, err := sess.ListTools(context.Background(), nil)
	ck.NoError(err, "ListTools")
	got := make([]string, 0, len(list.Tools))
	for _, tl := range list.Tools {
		got = append(got, tl.Name)
	}
	mcpAssertExactToolNames(t, "ListTools", mcpToolNames, got)

	// An operator session cannot invoke child-only watch tools by name either.
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	for _, name := range []string{"memory_watch", "memory_unwatch", "memory_watches"} {
		args := map[string]any{}
		if name != "memory_watches" {
			args["prefix"] = "projects"
		}
		_, err := sess.CallTool(ctx, &mcp.CallToolParams{Name: name, Arguments: args})
		ck.True(err != nil, "user token unexpectedly reached %s", name)
		ck.StrContains(err.Error(), fmt.Sprintf("unknown tool %q", name))
	}

	// 4. Spawn an actual child with a blocking loopback sender. No external
	// provider is needed to keep it live for the steering and kill checks.
	spawnText := mcpOK(t, sess, "agent_spawn", map[string]any{
		"prompt": "One sentence on what 2+2 is, then stop. Integration-test transcript filler.",
		"name":   "mcp-e2e",
		"cwd":    "/tmp",
		"model":  "fakellm/mini",
		"kind":   "fundi",
	})
	childID := mcpFirstAgentID(t, spawnText)
	ck.NotEq("", childID, "agent_spawn returned no agent id; output:\n%s", spawnText)
	select {
	case <-fake.arrived:
	case <-ctx.Done():
		t.Fatal("child never reached the loopback sender")
	}

	// Cross-check through the EXISTING Connect control plane over the UDS.
	confirmChild := func(wantStatus string) {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		resp, err := d.connectClient().ListChildren(ctx, connect.NewRequest(&rafikiv1.ListChildrenRequest{}))
		ck.NoError(err, "ListChildren")
		for _, c := range resp.Msg.GetChildren() {
			if c.GetChildId() != childID {
				continue
			}
			ck.False(wantStatus == "" && c.GetStatus() == "exited", "child %s unexpectedly exited before the kill step", childID)
			if wantStatus != "" && c.GetStatus() != wantStatus {
				t.Fatalf("child %s status = %q, want %q", childID, c.GetStatus(), wantStatus)
			}
			if c.GetKind() != "fundi" || c.GetName() != "mcp-e2e" {
				t.Errorf("child %s = kind %q name %q, want fundi/mcp-e2e", childID, c.GetKind(), c.GetName())
			}
			return
		}
		t.Fatalf("child %s missing from Connect ListChildren", childID)
	}
	confirmChild("")

	// 5. Every read/steer verb and the task ledger, in order.
	listText := mcpOK(t, sess, "agent_list", nil)
	ck.StrContains(listText, childID, "agent_list missing child")

	viewText := mcpOK(t, sess, "agent_view", map[string]any{"agent": childID})
	ck.NotEq("", strings.TrimSpace(viewText), "agent_view returned an empty transcript")

	sendText := mcpOK(t, sess, "agent_send", map[string]any{"agent": childID, "message": "integration-test steer"})
	ck.StrContains(sendText, "delivered", "agent_send: unexpected output")

	mcpOK(t, sess, "agent_models", nil)
	mcpOK(t, sess, "quota_status", nil)

	for _, verb := range []string{"task_add", "task_list", "task_update", "task_drop"} {
		res, text := mcpCallTool(t, sess, verb, map[string]any{})
		ck.True(res.IsError, "%s accepted a user token without a default ledger", verb)
		ck.StrContains(text, verb+": no default ledger for a caller without a child id; pass ledger")
	}

	// 6. Budgets: a top-level child's budget is the MCP caller's to change; a
	// parented child's belongs to the agent that spawned it, and the refusal
	// must name that parent.
	budgetText := mcpOK(t, sess, "agent_set_budget", map[string]any{"agent": childID, "max_cost": 5.0})
	ck.StrContains(budgetText, "5.00", "agent_set_budget: unexpected output")

	kidID := d.spawnChildUnder(t, childID)
	res, kidText := mcpCallTool(t, sess, "agent_set_budget", map[string]any{"agent": kidID, "max_cost": 5.0})
	ck.True(res.IsError, "agent_set_budget on parented child %s succeeded; want IsError; output:\n%s", kidID, kidText)
	ck.StrContains(kidText, "was spawned by agent "+childID, "agent_set_budget refusal does not name the parent %s; output:\n", childID)

	release()

	// 7. agent_kill waits for the shutdown to be recorded; the exit is then
	// confirmed through the Connect plane, not through MCP.
	killText := mcpOK(t, sess, "agent_kill", map[string]any{"agent": childID})
	ck.StrContains(killText, childID, "agent_kill: unexpected output")
	confirmChild("exited")
}

// mcpFirstAgentID extracts the agent id from RenderAgents output: the id is
// the first field of the first agent line (line two; line one is the count).
func mcpFirstAgentID(t *testing.T, text string) string {
	t.Helper()
	lines := strings.Split(strings.TrimRight(text, "\n"), "\n")
	if len(lines) < 2 {
		return ""
	}
	fields := strings.Fields(lines[1])
	if len(fields) == 0 {
		return ""
	}
	return fields[0]
}

// TestMCPSurfaceRejectsAMissingToken proves the face's authentication is the
// proxy face's own middleware and not something the MCP handler does later:
// with no credential, and with a garbage credential, the initialize request is
// answered 401 by the HTTP layer, the response is not a stream and carries no
// JSON-RPC payload — so no server object was ever built and no tool ran.
func TestMCPSurfaceRejectsAMissingToken(t *testing.T) {
	t.Parallel()
	c := assert.NewCollecting(t)
	d := bootMCPDaemon(t)

	initBody := `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"mcp-it","version":"0"}}}`
	for name, token := range map[string]string{"no credential": "", "garbage credential": "mcp-it-not-a-real-token"} {
		resp, body := mcpRawBody(t, d.proxyURL, token, "", initBody)
		c.Eq(http.StatusUnauthorized, resp.StatusCode, "%s: initialize status = %d, want 401 (body: %.200s)", name, resp.StatusCode, body)
		ct := resp.Header.Get("Content-Type")
		c.False(strings.HasPrefix(ct, "text/event-stream"), "%s: rejected request answered with %q; an unauthenticated caller must never get a stream", name, ct)
		c.NotStrContains(body, `"result"`, "%s: 401 body carries a JSON-RPC result; no tool may run without a credential (body: %.200s)", name, body)
	}

	// The go-sdk client on the same credentials must fail to establish a
	// session at all, which is what a real MCP caller would experience.
	for name, token := range map[string]string{"no credential": "", "garbage credential": "mcp-it-not-a-real-token"} {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		transport := &mcp.StreamableClientTransport{
			Endpoint:   d.proxyURL + "/mcp",
			HTTPClient: &http.Client{Transport: mcpBearerTransport{token: token}},
		}
		_, err := mcp.NewClient(&mcp.Implementation{Name: "mcp-it", Version: "0.0.1"}, nil).Connect(ctx, transport, nil)
		cancel()
		c.Error(err, "%s: mcp client established a session without a valid credential", name)
	}
}

// sseLegTimeout bounds how long a server→client SSE message may take. The
// daemon flushes each event as it is written; anything approaching this bound
// means the flush is lost, not slow.
const sseLegTimeout = 15 * time.Second

// TestMCPSurfaceFlushesTheSSELeg proves the SSE leg actually flushes, with a
// raw streamable-HTTP client (no SDK) so the wire is visible.
//
// What this actually proves: the daemon answers a POST carrying a JSON-RPC
// call with Content-Type text/event-stream, and the JSON-RPC response is
// delivered as an SSE data frame within a bounded wall-clock budget — for both
// initialize and a tools/list on the same session. A lost flush has NO error
// signature anywhere (the handler succeeds, the bytes sit in a buffer), and
// reads exactly as a client that never receives anything, which is why the
// assertion is on receipt time rather than on handler internals. It does not
// prove anything about server-initiated pushes on the standalone GET stream:
// this surface currently has no server→client notification it can produce on
// demand, so the POST response stream is the leg that can be exercised.
func TestMCPSurfaceFlushesTheSSELeg(t *testing.T) {
	t.Parallel()
	c := assert.NewAborting(t)
	d := bootMCPDaemon(t)
	token := d.createMCPUser(t)

	// initialize — the response names the session and carries the result as a
	// flushed SSE data frame.
	initBody := `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"mcp-it-raw","version":"0"}}}`
	resp := mcpRawPost(t, d.proxyURL, token, "", initBody)
	c.Eq(http.StatusOK, resp.StatusCode, "initialize status")
	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
		t.Fatalf("initialize Content-Type = %q, want text/event-stream", ct)
	}
	sid := resp.Header.Get("Mcp-Session-Id")
	c.NotEq("", sid, "initialize response carried no Mcp-Session-Id")
	mcpReadSSEData(t, resp, 1)

	// The client's initialized notification (no call in it) is accepted
	// out-of-band with 202 and no stream.
	notifResp := mcpRawPost(t, d.proxyURL, token, sid, `{"jsonrpc":"2.0","method":"notifications/initialized"}`)
	_, _ = io.Copy(io.Discard, notifResp.Body)
	_ = notifResp.Body.Close()
	c.Eq(http.StatusAccepted, notifResp.StatusCode, "notifications/initialized status")

	// tools/list — its response must arrive over the stream within the bound.
	resp = mcpRawPost(t, d.proxyURL, token, sid, `{"jsonrpc":"2.0","id":2,"method":"tools/list"}`)
	c.Eq(http.StatusOK, resp.StatusCode, "tools/list status")
	data := mcpReadSSEData(t, resp, 2)
	mcpAssertExactToolNames(t, "tools/list over SSE", mcpToolNames, mcpSSEToolNames(t, data))
}

// mcpRawPost issues one raw streamable-HTTP POST against the /mcp mount and
// returns the response with its body UNREAD, so a streaming caller reads it as
// an SSE stream as it arrives. The caller closes the body.
func mcpRawPost(t *testing.T, proxyURL, token, sessionID, body string) *http.Response {
	t.Helper()
	c := assert.NewAborting(t)
	ctx, cancel := context.WithTimeout(context.Background(), sseLegTimeout)
	t.Cleanup(cancel)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, proxyURL+"/mcp", strings.NewReader(body))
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
	c.NoError(err, "POST /mcp")
	return resp
}

// mcpRawBody is mcpRawPost for callers that want the whole body (auth
// rejections, non-streaming responses) and closes it.
func mcpRawBody(t *testing.T, proxyURL, token, sessionID, body string) (*http.Response, string) {
	t.Helper()
	resp := mcpRawPost(t, proxyURL, token, sessionID, body)
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(resp.Body)
	assert.NewAborting(t).NoError(err, "read response body")
	return resp, string(raw)
}

// mcpReadSSEData reads the response as an SSE stream to its end and returns
// the first data frame whose JSON-RPC id matches wantID, failing if none
// arrives before the stream (or its context) ends. Receipt time is measured
// from the start of the read: a lost flush shows up here as a timeout, not as
// an error from the handler. Reading to EOF (the server closes the POST
// response stream once its responses are delivered) also lets the daemon's own
// handler return normally, which is what records the session binding on the
// face.
func mcpReadSSEData(t *testing.T, resp *http.Response, wantID float64) json.RawMessage {
	t.Helper()
	defer func() { _ = resp.Body.Close() }()
	start := time.Now()
	var found json.RawMessage
	scanner := bufio.NewScanner(resp.Body)
	// The tools/list frame is one SSE line carrying every tool's full
	// description, past bufio.Scanner's default 64KB line cap.
	scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	for scanner.Scan() {
		data, ok := strings.CutPrefix(scanner.Text(), "data:")
		if !ok || found != nil {
			continue
		}
		data = strings.TrimSpace(data)
		var msg map[string]any
		if err := json.Unmarshal([]byte(data), &msg); err != nil {
			continue // SSE comments and keep-alives
		}
		if id, ok := msg["id"].(float64); ok && id == wantID {
			found = json.RawMessage(data)
			t.Logf("SSE data frame for id %v received after %s", wantID, time.Since(start).Round(time.Millisecond))
		}
	}
	if found != nil {
		return found
	}
	err := scanner.Err()
	if err == nil {
		err = fmt.Errorf("stream ended without a data frame for id %v", wantID)
	}
	if ctxErr := resp.Request.Context().Err(); ctxErr != nil {
		err = fmt.Errorf("%v (after %s; a lost flush reads as a client that never receives anything)", err, time.Since(start).Round(time.Millisecond))
	}
	t.Fatalf("reading SSE stream: %v", err)
	return nil
}
