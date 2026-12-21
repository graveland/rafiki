// SPDX-License-Identifier: Apache-2.0

package integration_test

// End-to-end tests for the CHILD surface of the MCP agent-control face: the
// per-child RAFIKI_MCP_TOKEN minted at spawn (Controller.mintMCPToken),
// delivered to the child by environment only, and served by mcp_face.go's
// ProvenanceChildToken arm.
//
// What only this file can prove, because everything below drives a REAL daemon
// subprocess over real HTTP and a REAL child process:
//   - the token a real spawn actually delivered to a real child authenticates
//     a real MCP session, and tools/list is exactly the child tool set its
//     SHAPE pins: mcpChildToolNames for a top-level child (the shared set plus
//     agent_report/agent_result, the four schedule tools, the watches and the
//     six question tools) and mcpParentedChildToolNames for a parented one
//     (the same set without the question tools, which only an asking-capable
//     top-level child gets);
//   - that session binds a CONTROLLER spawner scoped to the child's own
//     subtree, not a user spawner with daemon-wide scope (coordinator
//     amendment A1) — the regression the unit tests cannot see;
//   - the bare per-boot proxy secret, the child's billing bearer, is NOT an
//     agent-control credential (amendment A2);
//   - a session id is bound to the (UserID, ChildID) principal that created
//     it, so a sibling presenting it is refused (403);
//   - agent_kill across a sibling edge is refused by position in the tree;
//   - AppendSystemPrompt and ExtraArgs survive the daemon's spawn path into
//     the child's actual argv.
//
// The claude children are the fake-claude.sh fixture, selected at daemon boot
// with CLAUDE_BINARY (resolveClaudeBinary's override chain): the daemon's
// local-subprocess claude path execs it, and it records the env and argv it
// was launched with for the tests to read. The harness has no executor pool,
// so every claude child here takes that local path; the daraja path this
// surface also runs on builds argv through the same claudeargv builder, and
// TestClaudeArgvIdenticalAcrossPaths pins the two byte-identical.
//
// Same rules as mcp_test.go: -count=1 always (go test caching cannot see
// through to a daemon subprocess), and every fatal carries the daemon's
// captured stderr, because a proxy-face failure reads as a dead endpoint.

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"go.graveland.dev/rafiki/pkg/claudeargv"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/inject"
	"go.graveland.dev/rafiki/pkg/paths"

	"github.com/multigres/testkit/assert"
)

// ─── harness: daemon + fake claude children ──────────────────────────────────

// bootMCPChildDaemon boots an MCP daemon whose claude children are the
// fake-claude fixture, and returns the daemon plus the directory the fixture
// dumps into. CLAUDE_BINARY selects the fixture for every spawn on this
// daemon (resolveClaudeBinary's override chain) — the wire spawn request
// carries no binary override on either plane, so the boot-level env is the
// one selection path. Everything else matches bootMCPDaemon:
// noRealProviderEnv, stop-then-remove cleanup, and both readiness waits.
func bootMCPChildDaemon(t *testing.T, extraEnv ...string) (*daemon, string) {
	t.Helper()
	dumps := t.TempDir()
	// Executors must be off: a DB-backed daemon builds an executor pool by
	// default, and a claude child then REQUIRES an executor that advertises
	// claude launch — refused outright against a pool with zero live
	// executors. RAFIKI_EXECUTORS_ENABLED=0 removes the pool entirely, which
	// is what routes claude spawns down the local-subprocess path the
	// fake-claude fixture observes (claudeRunner's documented lone-developer
	// topology). Nothing these tests assert touches the executor plane.
	extra := append(noRealProviderEnv(),
		"RAFIKI_EXECUTORS_ENABLED=0",
		"CLAUDE_BINARY="+fakeClaudeBin(t),
		"FAKE_CLAUDE_DIR="+dumps,
	)
	d := bootDaemonDB(t, nextDaemonID(), append(extra, extraEnv...)...)
	t.Cleanup(func() {
		d.stopDaemonNoRemove()
		os.RemoveAll(d.homeDir)
	})
	return d, dumps
}

// fakeClaudeBin locates the committed fixture. Absolute, so the daemon
// subprocess — which inherits the test process's cwd — always resolves it.
func fakeClaudeBin(t *testing.T) string {
	t.Helper()
	p := filepath.Join(repoRoot, "test", "integration", "fake-claude.sh")
	_, err := os.Stat(p)
	assert.NewAborting(t).NoError(err, "fake-claude.sh not found at %s", p)
	return p
}

// claudeDump is what one fake-claude child recorded about its own launch: the
// argv it was exec'd with (before the marker, each element base64-encoded — a
// value may contain newlines, which a raw line-per-element dump cannot
// represent) and its effective environment (after it).
type claudeDump struct {
	path string
	argv []string
	env  []string
}

// envValue returns a single-line K=V from the recorded environment, or "".
// Only single-line keys are readable this way; ANTHROPIC_CUSTOM_HEADERS is
// deliberately multi-line (FormatHeaders joins with raw newlines) and is read
// through sessionHeader instead.
func (c claudeDump) envValue(key string) string {
	for _, l := range c.env {
		if v, ok := strings.CutPrefix(l, key+"="); ok {
			return v
		}
	}
	return ""
}

// sessionHeader returns the X-Rafiki-Session value inside the recorded
// ANTHROPIC_CUSTOM_HEADERS — the attribution the proxy face bills /v1/messages
// through, and the second way a dump names the child that wrote it. The
// header's value carries a raw newline, so `env` prints the first header
// glued onto the ANTHROPIC_CUSTOM_HEADERS= line and the rest bare; match the
// prefix anywhere on the line rather than only at line start.
func (c claudeDump) sessionHeader() string {
	const marker = "X-Rafiki-Session: "
	for _, l := range c.env {
		if i := strings.LastIndex(l, marker); i >= 0 {
			return strings.TrimSpace(l[i+len(marker):])
		}
	}
	return ""
}

// parseClaudeDump splits one dump file into its argv and env halves, decoding
// each argv line from base64. The fixture opens its dump file (truncating)
// before it writes argv, and the env half comes from a forked env(1) that
// appends only after the marker flushes, so a dump caught mid-write carries
// argv without the marker — or with the marker and no env at all: ok is false
// and the caller must keep polling (the second shape is caught by the
// RAFIKI_MCP_TOKEN requirement in waitClaudeDump, not here). A marker-less
// file is a child that started but has not finished recording, never a
// fixture change (the marker is printf'd before the fork, so a real fixture
// change cannot produce an argv-carrying file without one). An undecodable
// argv line gets the same treatment: the file predates the fixture change,
// not evidence of a real launch.
func parseClaudeDump(_ *testing.T, path string) (claudeDump, bool) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return claudeDump{}, false
	}
	lines := strings.Split(string(raw), "\n")
	for i, l := range lines {
		if l != "---ENV---" {
			continue
		}
		argv := make([]string, 0, i)
		for _, a := range lines[:i] {
			decoded, err := base64.StdEncoding.DecodeString(a)
			if err != nil {
				return claudeDump{}, false
			}
			argv = append(argv, string(decoded))
		}
		return claudeDump{path: path, argv: argv, env: lines[i+1:]}, true
	}
	return claudeDump{}, false
}

// waitClaudeDump polls the dump directory until a fake-claude child whose
// RAFIKI_CHILD_ID (buildEnv sets it on every child) names childID has recorded
// its launch — env half INCLUDED: a dump is accepted only once it carries
// RAFIKI_MCP_TOKEN. The marker flushes before the forked env(1) appends the
// env half, so a dump that names the child but carries no token is still
// mid-write; accepting it read as "the child carries no per-child secret" and
// failed the token assertions below intermittently (observed once as
// TestMCPChildKillNonDescendantRefused). Every dump-writing child on these
// daemons mints the secret — bootDaemonDB always serves the proxy face and
// proxyChildEnv mints unconditionally for kind=claude when a proxy URL is set
// — and every caller of this waiter reads the token, so the requirement here
// cannot mask a legitimate absence. A child that died at startup — a broken
// fixture, a spawn plan that refused it — never writes one, so the failure
// carries the daemon's stderr: the only place the real cause is written.
func waitClaudeDump(t *testing.T, d *daemon, dumpDir, childID string) claudeDump {
	t.Helper()
	deadline := time.Now().Add(60 * time.Second) // full-suite parallel load slows spawns well past 20s
	for time.Now().Before(deadline) {
		matches, _ := filepath.Glob(filepath.Join(dumpDir, "claude-*.dump"))
		for _, p := range matches {
			dump, ok := parseClaudeDump(t, p)
			if !ok {
				continue // caught mid-write; the child is still recording
			}
			if dump.envValue(paths.ChildID) != childID {
				continue
			}
			if dump.envValue("RAFIKI_MCP_TOKEN") == "" {
				continue // env half not flushed yet; the child is still recording
			}
			return dump
		}
		time.Sleep(100 * time.Millisecond)
	}
	// Diagnose before failing: every dump that DID land names the child that
	// wrote it, so list them — a dump naming a different child is a spawn
	// bookkeeping bug, no dump at all is a child that died before recording.
	if entries, err := os.ReadDir(dumpDir); err == nil {
		for _, e := range entries {
			if b, err := os.ReadFile(filepath.Join(dumpDir, e.Name())); err == nil {
				t.Logf("dump %s:\n%s", e.Name(), b)
			}
		}
	} else {
		t.Logf("read dump dir %s: %v", dumpDir, err)
	}
	// The daemon's per-child log tree records what it saw the child do.
	if entries, err := os.ReadDir(filepath.Join(d.logsDir, childID)); err == nil {
		for _, e := range entries {
			if b, err := os.ReadFile(filepath.Join(d.logsDir, childID, e.Name())); err == nil && len(b) > 0 {
				t.Logf("child log %s:\n%.2000s", e.Name(), b)
			}
		}
	} else {
		t.Logf("read child log dir %s: %v", filepath.Join(d.logsDir, childID), err)
	}
	t.Fatalf("no fake-claude dump naming child %s appeared in %s within 60s\nstderr:\n%s",
		childID, dumpDir, d.stderr.tail(4000))
	return claudeDump{}
}

// mcpSpawnClaudeChild spawns one claude child through an MCP session — the
// user-token session for top-level children, a child-token session for
// descendants — and returns its child id.
func mcpSpawnClaudeChild(t *testing.T, sess *mcp.ClientSession, name string) string {
	t.Helper()
	text := mcpOK(t, sess, "agent_spawn", map[string]any{
		"prompt": "Integration-test filler; the fake claude child never answers it.",
		"name":   name,
		"cwd":    "/tmp",
		"model":  "anthropic/sonnet-latest",
		"kind":   "claude",
	})
	id := mcpFirstAgentID(t, text)
	assert.NewAborting(t).NotEq("", id, "agent_spawn(%s) returned no agent id; output:\n%s", name, text)
	return id
}

// mcpRawInitialize establishes a raw streamable-HTTP session with token and
// returns its Mcp-Session-Id. The initialize stream is read to EOF before
// returning: the face records the session→principal binding only after its
// handler returns, so a request pipelined ahead of that would read as an
// unknown session.
func mcpRawInitialize(t *testing.T, d *daemon, token string, id int) string {
	t.Helper()
	body := fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"mcp-child-it","version":"0"}}}`, id)
	resp := mcpRawPost(t, d.proxyURL, token, "", body)
	if resp.StatusCode != http.StatusOK {
		b := mcpDrain(t, resp)
		t.Fatalf("child-token initialize status = %d, want 200 (body: %.200s)\nstderr:\n%s", resp.StatusCode, b, d.stderr.tail(2000))
	}
	sid := resp.Header.Get("Mcp-Session-Id")
	assert.NewAborting(t).NotEq("", sid, "child-token initialize response carried no Mcp-Session-Id")
	mcpReadSSEData(t, resp, float64(id))
	return sid
}

// mcpRawToolsListNames issues a raw tools/list POST and decodes the tool names
// out of its SSE response. Status and stream-shape failures carry the body.
func mcpRawToolsListNames(t *testing.T, d *daemon, token, sid string, id int) []string {
	t.Helper()
	resp := mcpRawPost(t, d.proxyURL, token, sid, fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"method":"tools/list"}`, id))
	if resp.StatusCode != http.StatusOK {
		b := mcpDrain(t, resp)
		t.Fatalf("tools/list status = %d, want 200 (body: %.200s)", resp.StatusCode, b)
	}
	return mcpSSEToolNames(t, mcpReadSSEData(t, resp, float64(id)))
}

func mcpSSEToolNames(t *testing.T, data []byte) []string {
	t.Helper()
	var payload struct {
		Result struct {
			Tools []struct {
				Name string `json:"name"`
			} `json:"tools"`
		} `json:"result"`
	}
	assert.NewAborting(t).NoError(json.Unmarshal(data, &payload), "decode tools/list SSE frame")
	names := make([]string, 0, len(payload.Result.Tools))
	for _, tl := range payload.Result.Tools {
		names = append(names, tl.Name)
	}
	return names
}

// mcpDrain closes a response whose body is a plain error page, returning its
// text for failure messages.
func mcpDrain(t *testing.T, resp *http.Response) string {
	t.Helper()
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(resp.Body)
	assert.NewAborting(t).NoError(err, "read response body")
	return string(raw)
}

func mcpAssertExactToolNames(t *testing.T, where string, inventory, got []string) {
	t.Helper()
	want := slices.Clone(inventory)
	slices.Sort(want)
	slices.Sort(got)
	assert.NewAborting(t).EqDiff(want, got, "%s: tools/list = %v, want exactly", where, got)
}

// ─── the tests ───────────────────────────────────────────────────────────────

// TestMCPChildTokenReachesTheAgentControlSurface is the test whose failure was
// the whole bug: a child spawned through the daemon holds a per-child MCP
// secret, and a session established with it must reach the full agent-control
// tool surface.
//
// The negative legs carry the two coordinator amendments:
//
//	A1 — the child-token session binds a CONTROLLER spawner: agent_list
//	     through it shows the child's own subtree and omits a top-level
//	     non-descendant, while the owner's user-token session sees that
//	     non-descendant. A regression substituting newUserSpawner into the
//	     child-token arm of getServer passes every unit test and fails here.
//	A2 — the bare per-boot proxy secret (the child's ANTHROPIC_AUTH_TOKEN,
//	     no X-Rafiki-Session header) is NOT an agent-control credential:
//	     tools/list with it alone gets 403, never a tool list or a stream.
func TestMCPChildTokenReachesTheAgentControlSurface(t *testing.T) {
	t.Parallel()
	c := assert.NewCollecting(t)
	fake := newBlockingFakeLLM(t)
	d, dumps := bootMCPChildDaemon(t, "RAFIKI_PROVIDERS="+writeFakeSSEProviders(t, fake.srv.URL))
	releaseBlockedOnce(fake)()
	token := d.createMCPUser(t)
	userSess := mcpConnect(t, d.proxyURL, token)

	// Compare both credentials on this same DB-backed daemon. The user
	// inventory requires memory_move_tree; the exact child list excludes it.
	userTools, err := userSess.ListTools(t.Context(), nil)
	c.Require().NoError(err, "user-token ListTools")
	var userNames []string
	for _, tl := range userTools.Tools {
		userNames = append(userNames, tl.Name)
	}
	mcpAssertExactToolNames(t, "user-token session", mcpToolNames, userNames)

	// The child must be spawned through a path that RECORDS an owner:
	// ChildForMCPToken refuses an anonymous spawn, so a child created over the
	// unauthenticated UDS could never resolve its own secret. The owner's MCP
	// session is the path a real child credential holder is minted through.
	childA := mcpSpawnClaudeChild(t, userSess, "mcp-child-a")
	dumpA := waitClaudeDump(t, d, dumps, childA)

	// The attribution header the /v1/messages face bills through names this
	// same child — the id the MCP secret resolves onto.
	c.Eq(childA, dumpA.sessionHeader(), "X-Rafiki-Session in the child's environment")

	mcpToken := dumpA.envValue("RAFIKI_MCP_TOKEN")
	c.Require().NotEq("", mcpToken, "the spawned claude child's environment carries no RAFIKI_MCP_TOKEN; the spawn path delivered no per-child secret")
	c.Require().NotEq(token, mcpToken, "the per-child secret must not be the owner's user token")
	// The per-boot proxy bearer rides the same environment (it is the billing
	// credential on every child path) and must stay a DIFFERENT secret from
	// the per-child one — its presence here is what makes A2's negative leg
	// below a real credential rather than a guess.
	bootToken := dumpA.envValue("ANTHROPIC_AUTH_TOKEN")
	c.Require().False(bootToken == "" || bootToken == mcpToken, "ANTHROPIC_AUTH_TOKEN = %q; the per-boot proxy bearer must be present and distinct from the per-child secret", bootToken)

	// Headline: tools/list through the child-token session is exactly the
	// child tool set mcpChildToolNames pins — no more, no fewer.
	sessA := mcpConnect(t, d.proxyURL, mcpToken)
	tools, err := sessA.ListTools(context.Background(), nil)
	c.Require().NoError(err, "child-token ListTools")
	var got []string
	for _, tl := range tools.Tools {
		got = append(got, tl.Name)
	}
	mcpAssertExactToolNames(t, "child-token session", mcpChildToolNames, got)
	// Listing alone is not an authority boundary: calling by name must also
	// fail at dispatch, before any lifecycle operation can run.
	_, err = sessA.CallTool(t.Context(), &mcp.CallToolParams{
		Name: "memory_move_tree", Arguments: map[string]any{},
	})
	c.Require().True(err != nil, "child token unexpectedly reached memory_move_tree")
	c.StrContains(err.Error(), `unknown tool "memory_move_tree"`)

	// A1: seed a child parented OUTSIDE the spawned child — a top-level row.
	outsider := d.spawnChild(t)

	// A1's strong half: the child-token list must SHOW the child's own
	// subtree, so a vacuously-empty list cannot pass the omission below. This
	// also exercises the child-token spawn path: the daemon must parent this
	// child under A, never top-level.
	underText := mcpOK(t, sessA, "agent_spawn", map[string]any{
		"prompt": "Integration-test filler; exists only to appear in its parent's subtree.",
		"name":   "mcp-under-a",
		"cwd":    "/tmp",
		"model":  "fakellm/mini",
	})
	underA := mcpFirstAgentID(t, underText)
	c.Require().NotEq("", underA, "agent_spawn through the child-token session returned no id; output:\n%s", underText)

	listA := mcpOK(t, sessA, "agent_list", nil)
	c.Require().StrContains(listA, underA, "child-token agent_list omits the child's own descendant")
	c.Require().NotStrContains(listA, outsider, "child-token agent_list leaked the non-descendant")
	listUser := mcpOK(t, userSess, "agent_list", nil)
	c.Require().NotStrContains(listUser, outsider, "non-admin user-token agent_list leaked the unowned row")
	c.Require().StrContains(listUser, underA, "non-admin user-token agent_list omits an owned descendant")
	c.Require().StrContains(listUser, childA, "user-token agent_list does not see the spawned child")

	// A2: the bare per-boot proxy secret is a billing credential, not an
	// agent-control one. No X-Rafiki-Session header means nothing attributes
	// it to a child, so it resolves to an identity with no provenance, and
	// the face must answer 403 before any server object is built.
	resp, body := mcpRawBody(t, d.proxyURL, bootToken, "", `{"jsonrpc":"2.0","id":9,"method":"tools/list"}`)
	c.Eq(http.StatusForbidden, resp.StatusCode, "bare per-boot secret tools/list status = %d, want 403 (body: %.200s)", resp.StatusCode, body)
	c.NotStrContains(body, `"result"`, "the bare per-boot secret got a JSON-RPC result; an unentitled credential must never reach the tool surface (body")
	ct := resp.Header.Get("Content-Type")
	c.False(strings.HasPrefix(ct, "text/event-stream"), "the bare per-boot secret was answered with %q; an unentitled credential must never get a stream", ct)
}

// TestMCPGrandchildTokenReachesTheAgentControlSurface is the second-hop twin
// of TestMCPChildTokenReachesTheAgentControlSurface: the child spawned BY
// another child holds a per-child MCP secret too, but its childstore row
// carries no OwnerUserID — the controller spawner spawns with an empty
// identity, and only the display-only owner LABEL propagates down the
// lineage — so the secret's lookup must find the owner through the parent
// chain. Before that walk, every agent-spawned descendant's MCP call answered
// 401 ("unknown token") even though the daemon minted and delivered exactly
// the credential its --mcp-config references: the top-most agent of a
// coordinator tree worked, and everything beneath it could not reach the
// surface at all.
func TestMCPGrandchildTokenReachesTheAgentControlSurface(t *testing.T) {
	t.Parallel()
	c := assert.NewAborting(t)
	d, dumps := bootMCPChildDaemon(t)
	token := d.createMCPUser(t)
	userSess := mcpConnect(t, d.proxyURL, token)

	// The top-level child is spawned through the owner's user session, so its
	// row records OwnerUserID and its own secret resolves (the first-hop case
	// TestMCPChildTokenReachesTheAgentControlSurface pins). This test is about
	// the second hop: A spawning its own claude child through its child-token
	// session — the coordinator shape — and that child using ITS secret.
	childA := mcpSpawnClaudeChild(t, userSess, "mcp-gc-top")
	sessA := mcpConnect(t, d.proxyURL, waitClaudeDump(t, d, dumps, childA).envValue("RAFIKI_MCP_TOKEN"))
	grandchild := mcpSpawnClaudeChild(t, sessA, "mcp-gc-under")

	tokGC := waitClaudeDump(t, d, dumps, grandchild).envValue("RAFIKI_MCP_TOKEN")
	c.NotEq("", tokGC, "the agent-spawned grandchild's environment carries no RAFIKI_MCP_TOKEN; the spawn path delivered no per-child secret")
	c.NotEq(token, tokGC, "the grandchild's per-child secret must not be the owner's user token")

	// Headline: the grandchild's own secret establishes a session and reaches
	// the full agent-control tool set. The failure this guards used to be a
	// 401 on the initialize itself.
	sessGC := mcpConnect(t, d.proxyURL, tokGC)
	tools, err := sessGC.ListTools(context.Background(), nil)
	c.NoError(err, "grandchild-token ListTools")
	var got []string
	for _, tl := range tools.Tools {
		got = append(got, tl.Name)
	}
	// A grandchild is spawned BY a child, so its row carries a parent label and
	// it is not asking-capable: its inventory is the parented one. Getting this
	// wrong in the other direction (offering it the question tools) would be a
	// real authority bug, which is why the set is exact rather than a subset.
	mcpAssertExactToolNames(t, "grandchild-token session", mcpParentedChildToolNames, got)

	// The spawner bound to the grandchild's secret is scoped to ITS position:
	// agent_list shows its own subtree — empty, it has spawned nothing — and
	// must not leak its parent or anything above it.
	listGC := mcpOK(t, sessGC, "agent_list", nil)
	c.NotStrContains(listGC, childA, "grandchild-token agent_list leaked its own parent")
}

// TestMCPChildKillNonDescendantRefused: two sibling children; A's secret
// calling agent_kill on B is refused — the controller spawner authorizes by
// position in the tree, and a sibling is not a descendant. The positive
// control (the same session and verb against A's OWN descendant) keeps the
// refusal from passing for a kill verb that is simply broken.
func TestMCPChildKillNonDescendantRefused(t *testing.T) {
	t.Parallel()
	c := assert.NewAborting(t)
	d, dumps := bootMCPChildDaemon(t)
	token := d.createMCPUser(t)
	userSess := mcpConnect(t, d.proxyURL, token)

	childA := mcpSpawnClaudeChild(t, userSess, "mcp-killer-a")
	childB := mcpSpawnClaudeChild(t, userSess, "mcp-sibling-b")
	tokA := waitClaudeDump(t, d, dumps, childA).envValue("RAFIKI_MCP_TOKEN")
	c.NotEq("", tokA, "child A's environment carries no RAFIKI_MCP_TOKEN")

	sessA := mcpConnect(t, d.proxyURL, tokA)
	res, text := mcpCallTool(t, sessA, "agent_kill", map[string]any{"agent": childB})
	c.True(res.IsError, "agent_kill on sibling %s succeeded; a child may only kill its own subtree (output:\n%s)", childB, text)
	c.StrContains(text, "not a descendant", "agent_kill refusal does not state the non-descendant reason; output:\n")

	// Positive control: A's own descendant must be killable by A's secret.
	underA := mcpSpawnClaudeChild(t, sessA, "mcp-under-killer")
	killText := mcpOK(t, sessA, "agent_kill", map[string]any{"agent": underA})
	c.StrContains(killText, underA, "agent_kill on A's own descendant")
}

// TestMCPChildSessionNotShared: A's secret establishes a session; B's secret
// presenting A's Mcp-Session-Id is refused, because the face keys sessions on
// the (UserID, ChildID) principal — two children of one owner share a UserID,
// and a UserID-keyed map would let B execute against A's bound spawner.
func TestMCPChildSessionNotShared(t *testing.T) {
	t.Parallel()
	c := assert.NewCollecting(t)
	d, dumps := bootMCPChildDaemon(t)
	token := d.createMCPUser(t)
	userSess := mcpConnect(t, d.proxyURL, token)

	childA := mcpSpawnClaudeChild(t, userSess, "mcp-sess-a")
	childB := mcpSpawnClaudeChild(t, userSess, "mcp-sess-b")
	tokA := waitClaudeDump(t, d, dumps, childA).envValue("RAFIKI_MCP_TOKEN")
	tokB := waitClaudeDump(t, d, dumps, childB).envValue("RAFIKI_MCP_TOKEN")
	c.Require().False(tokA == "" || tokB == "", "child secrets missing (A=%q B=%q)", tokA, tokB)
	c.Require().NotEq(tokB, tokA, "two children minted the same MCP secret")

	// A establishes a session; the initialize stream is read to EOF, which is
	// what lets the daemon's handler return and record the binding.
	sid := mcpRawInitialize(t, d, tokA, 1)

	// B's token presenting A's session id: 403, never a dispatch.
	resp, body := mcpRawBody(t, d.proxyURL, tokB, sid, `{"jsonrpc":"2.0","id":2,"method":"tools/list"}`)
	c.Eq(http.StatusForbidden, resp.StatusCode, "sibling presenting another child's Mcp-Session-Id: status = %d, want 403 (body: %.200s)", resp.StatusCode, body)
	c.NotStrContains(body, `"result"`, "the hijacked session carried a JSON-RPC result (body")

	// The principal check is what refused it, not the session id or the verb:
	// A's own token on its own session still lists the full tool set...
	// A is a top-level child (spawned through the owner's user session).
	mcpAssertExactToolNames(t, "own principal on its own session", mcpChildToolNames,
		mcpRawToolsListNames(t, d, tokA, sid, 3))

	// ...and B can establish its OWN session on its own credential — siblings
	// coexist; only the cross-principal reuse is refused.
	sidB := mcpRawInitialize(t, d, tokB, 4)
	mcpAssertExactToolNames(t, "sibling's own session", mcpChildToolNames,
		mcpRawToolsListNames(t, d, tokB, sidB, 5))
}

// TestMCPChildArgvFlagsSurviveDaraja: a child spawned with AppendSystemPrompt
// and ExtraArgs set has both in its ACTUAL argv — the wire-to-process hop no
// unit test observes. Despite the name, the harness has no executor pool, so
// this child takes the LOCAL-subprocess path and the assertion is about the
// daemon's spawn composition; the daraja-side hops are pinned separately
// (TestLaunchCarriesAppendSystemPromptAndExtraArgs at the ps level,
// TestDarajaServeDropsTheSeparatorAndKeepsThePositionals at the serve parse),
// and TestClaudeArgvIdenticalAcrossPaths pins local and daraja argv
// byte-identical — which is what makes local-path evidence carry the daraja
// surface.
func TestMCPChildArgvFlagsSurviveDaraja(t *testing.T) {
	t.Parallel()
	d, dumps := bootMCPChildDaemon(t)
	pool, err := pgxpool.New(t.Context(), os.Getenv("RAFIKI_TEST_DSN"))
	assert.NewAborting(t).NoError(err)
	t.Cleanup(pool.Close)
	_, token := createRecallUser(t, pool, "mcp-argv-"+uniqueSuffix(), false)

	for _, tc := range []struct{ name, token string }{
		{name: "ownerless"}, {name: "eligible", token: token},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewCollecting(t)
			const wantPrompt = "integration-test system prompt appendix"
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			resp, err := d.control(t).Spawn(ctx, authorize(tc.token, connect.NewRequest(&rafikiv1.SpawnRequest{
				Cwd:                "/tmp",
				NoSession:          true,
				Kind:               "claude",
				Model:              "anthropic/sonnet-latest",
				AppendSystemPrompt: wantPrompt,
				ExtraArgs:          []string{"--foo", "bar"},
			})))
			c.Require().NoError(err, "spawn (claude, argv flags) failed")
			childID := resp.Msg.GetChildId()
			c.Require().NotEq("", childID, "spawn returned empty childId")

			dump := waitClaudeDump(t, d, dumps, childID)
			for _, want := range []string{"--append-system-prompt-file", "--foo", "bar"} {
				c.Contains(dump.argv, want, "claude argv")
			}
			c.NotContains(dump.argv, "--append-system-prompt", "claude argv: the appendix must ride --append-system-prompt-file, not the inline flag")
			// The caller's appendix and the daemon's coordination prompt ride ONE
			// staged FILE (--append-system-prompt is last-wins, so the merge must be one
			// text; a second element would silently drop one of the two), which keeps
			// the text off argv where `ps` shows it. The coordination prompt rides
			// because this daemon serves the proxy face, so the child carries the MCP
			// agent-control surface the prompt names.
			appendPath := argvValue(dump.argv, "--append-system-prompt-file")
			c.Require().NotEq("", appendPath, "claude argv has no --append-system-prompt-file value")
			appendContent, err := os.ReadFile(appendPath)
			c.Require().NoError(err, "read staged appendix %s", appendPath)
			appendFlags := 0
			for _, arg := range dump.argv {
				if arg == "--append-system-prompt-file" {
					appendFlags++
				}
			}
			c.Eq(1, appendFlags, "staged appendix flag count")
			prompt := string(appendContent)
			c.Eq(1, strings.Count(prompt, wantPrompt), "caller appendix count")
			const recallStart, schedulerStart = " If recall tools", " For work due at a TIME"
			before, rest, found := strings.Cut(claudeargv.CoordinationPrompt, recallStart)
			c.Require().True(found, "missing opening boundary of the recall nudge")
			_, after, found := strings.Cut(rest, schedulerStart)
			c.Require().True(found, "missing closing boundary of the recall nudge")
			wantBase := before + schedulerStart + after + "\n\n" + wantPrompt + "\n\n" + inject.CompactionGuidance("mcp__rafiki__compact")
			if tc.token != "" {
				const memoryHeading = "\n\n# Memory\n"
				memory, ok := strings.CutPrefix(prompt, wantBase+memoryHeading)
				c.Require().True(ok, "eligible launch must carry coordination without the recall nudge, then caller appendix and compaction guidance, then memory")
				c.Eq(1, strings.Count(prompt, memoryHeading), "memory block count")
				c.NotStrContains(prompt, recallStart, "the rendered memory block replaces the legacy recall nudge")
				c.StrContains(memory, "Save durable facts with memory_put")
				c.StrContains(memory, "read a body with memory_get")
			} else {
				c.Eq(wantBase, prompt, "ownerless launch must omit only memory guidance")
			}

			// The same dump pins the security invariant on the real launch: the
			// per-child secret travels by ENVIRONMENT only. It must appear in the env
			// half and never in the argv half, whose --mcp-config points at a staged
			// file carrying only the ${RAFIKI_MCP_TOKEN} placeholder (ps renders argv
			// world-readable).
			tok := dump.envValue("RAFIKI_MCP_TOKEN")
			c.Require().NotEq("", tok, "the child's environment carries no RAFIKI_MCP_TOKEN")
			c.NotContains(dump.argv, tok, "the per-child MCP secret appears in the child's argv")
			var mcpPath string
			for _, a := range dump.argv {
				if v, ok := strings.CutPrefix(a, "--mcp-config="); ok {
					mcpPath = v
				}
			}
			c.Require().NotEq("", mcpPath, "claude argv has no --mcp-config= element")
			mcpContent, err := os.ReadFile(mcpPath)
			c.Require().NoError(err, "read staged MCP config %s", mcpPath)
			c.StrContains(string(mcpContent), "${RAFIKI_MCP_TOKEN}", "staged MCP config")
		})
	}
}
