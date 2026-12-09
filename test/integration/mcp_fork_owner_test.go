// SPDX-License-Identifier: Apache-2.0

package integration_test

import (
	"os"
	"strings"
	"testing"
	"time"

	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/gen/rafiki/v1/rafikiv1connect"
)

// waitUserText polls a child's durable history until a user message whose text
// is exactly want is stored.
func waitUserText(t *testing.T, client rafikiv1connect.ControlClient, childID, want string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		for _, text := range userTexts(getHistoryEvents(t, client, childID)) {
			if text == want {
				return
			}
		}
		time.Sleep(40 * time.Millisecond)
	}
	t.Fatalf("user message %q never reached %s", want, childID)
}

// Calling tools through real authenticated MCP sessions pins the NULL-owner
// decision: losing identity between HTTP authentication and tool dispatch must
// not make a non-admin look like the trusted local socket.
func TestMCPUserForkAndTagSourceOwnership(t *testing.T) {
	t.Parallel()
	ck := assert.NewAborting(t)
	seat := newForkSeat(t)
	d := forkDaemon(t, seat)
	client := d.connectClient()
	pool := openPool(t, os.Getenv("RAFIKI_TEST_DSN"))
	userID, a := createRecallUser(t, pool, "fork-a-"+nextDaemonID(), false)
	_, b := createRecallUser(t, pool, "fork-b-"+nextDaemonID(), false)
	adminID, admin := createRecallUser(t, pool, "fork-admin-"+nextDaemonID(), true)
	own := forkChild(t, client, a, "")
	foreign := forkChild(t, client, b, "")
	unowned := forkChild(t, client, "", "")
	unknown := "c_missing_" + nextDaemonID()
	markers := map[string]string{}
	for _, id := range []string{own, foreign, unowned} {
		markers[id] = "source-" + id
		sendPrompt(t, client, id, markers[id])
		waitAssistantTurn(t, client, id, "done", 30*time.Second)
	}

	user := mcpConnect(t, d.proxyURL, a)
	op := mcpConnect(t, d.proxyURL, admin)
	suffix := uniqueSuffix()
	spawnArgs := func(id, name string) map[string]any {
		return map[string]any{"cwd": "/tmp", "model": "fakeor/mini", "prompt": "continue the fork", "name": name,
			"fork_from": map[string]any{"child_id": id}}
	}
	tagArgs := func(id, name string) map[string]any {
		return map[string]any{"child_id": id, "scope": "owner", "name": name}
	}
	toolCases := []struct {
		name string
		args func(string, string) map[string]any
	}{{"agent_spawn", spawnArgs}, {"agent_tag", tagArgs}}
	assertNoCreates := func(t *testing.T, name string) {
		t.Helper()
		ck := assert.NewAborting(t)
		var n int
		ck.NoError(pool.QueryRow(t.Context(), `SELECT
			(SELECT count(*) FROM conversations.child WHERE name=$1) +
			(SELECT count(*) FROM conversations.agent_tag WHERE name=$1)`, name).Scan(&n))
		ck.Eq(0, n, "refusal must not spawn or write a tag under %q", name)
	}

	for _, tool := range toolCases {
		t.Run(tool.name, func(t *testing.T) {
			ck := assert.NewAborting(t)
			name := "denied-" + suffix
			var missing string
			for i, id := range []string{unknown, foreign, unowned} {
				res, out := mcpCallTool(t, user, tool.name, tool.args(id, name))
				ck.True(res.IsError, "%s admitted %s: %s", tool.name, id, out)
				ck.StrContains(out, "agent "+id+" is not visible to you")
				if i == 0 {
					missing = out
				}
				ck.Eq(missing, strings.ReplaceAll(out, id, unknown))
			}
			assertNoCreates(t, name)
		})
	}

	type tagHead struct{ id, node, source, owner string }
	readHead := func(t *testing.T, name string) tagHead {
		t.Helper()
		var h tagHead
		assert.NewAborting(t).NoError(pool.QueryRow(t.Context(), `SELECT tag_id::text, node_id::text, source_child_id, owner_user_id::text
			FROM conversations.agent_tag WHERE name=$1 AND superseded_at IS NULL AND deleted_at IS NULL`, name).
			Scan(&h.id, &h.node, &h.source, &h.owner))
		return h
	}
	// Include superseded/deleted rows and every column, not just the live
	// pointer: a refused move must not append a revision or rewrite history.
	readRevisions := func(t *testing.T, h tagHead) string {
		t.Helper()
		var snapshot string
		assert.NewAborting(t).NoError(pool.QueryRow(t.Context(), `SELECT jsonb_agg(to_jsonb(r) ORDER BY r.id)::text
			FROM conversations.agent_tag r WHERE tag_id=$1::uuid`, h.id).Scan(&snapshot))
		return snapshot
	}
	moveArgs := func(h tagHead, dest string) map[string]any {
		return map[string]any{"tag_id": h.id, "expect_node_id": h.node, "child_id": dest}
	}

	// Only admins (or local trust) may use a NULL-owner source. Admins do
	// not get a general cross-owner history exception.
	for _, p := range []struct {
		id, label, owner string
		admin            bool
	}{{own, "own", userID, false}, {unowned, "unowned", adminID, true}} {
		sess := user
		if p.admin {
			sess = op
		}
		name := p.label + "-" + suffix
		fork := mcpFirstAgentID(t, mcpOK(t, sess, "agent_spawn", spawnArgs(p.id, name)))
		waitUserText(t, client, fork, "continue the fork", 30*time.Second)
		ck.EqDeep([]string{markers[p.id], "continue the fork"}, userTexts(getHistoryEvents(t, client, fork)))
		mcpOK(t, sess, "agent_tag", tagArgs(p.id, name))
		initial := readHead(t, name)
		ck.Eq(p.id, initial.source)
		ck.Eq(p.owner, initial.owner)

		if !t.Run(p.label+"/move-refusals", func(t *testing.T) {
			ck := assert.NewAborting(t)
			before := readRevisions(t, initial)
			ids := []string{unknown, foreign}
			if !p.admin {
				ids = append(ids, unowned)
			}
			var missing string
			for i, id := range ids {
				res, out := mcpCallTool(t, sess, "agent_tag", moveArgs(initial, id))
				ck.True(res.IsError, "tag move admitted %s: %s", id, out)
				ck.StrContains(out, "agent "+id+" is not visible to you")
				if i == 0 {
					missing = out
				}
				ck.Eq(missing, strings.ReplaceAll(out, id, unknown))
				ck.Eq(initial, readHead(t, name), "refused move changed the live pointer")
				ck.Eq(before, readRevisions(t, initial), "refused move changed revision history")
			}
		}) {
			continue // An unexpected write invalidates the expected node.
		}

		// Use a separate completed source owned by this caller, without
		// relying on when the fork finishes its first non-borrowed turn.
		targetToken := a
		if p.admin {
			targetToken = admin
		}
		target := forkChild(t, client, targetToken, "")
		sendPrompt(t, client, target, "authorized tag move to "+target)
		waitAssistantTurn(t, client, target, "done", 30*time.Second)
		mcpOK(t, sess, "agent_tag", moveArgs(initial, target))
		moved := readHead(t, name)
		ck.Eq(initial.id, moved.id)
		ck.Eq(p.owner, moved.owner)
		ck.Eq(target, moved.source)
		ck.NotEq(initial.node, moved.node)
		if p.admin {
			// Unlike a non-admin, an admin may also move onto the unowned
			// source (and restore the original node for this fixture).
			mcpOK(t, sess, "agent_tag", moveArgs(moved, unowned))
			ck.Eq(initial, readHead(t, name))
		}
	}
	for _, tool := range toolCases {
		name := "admin-foreign-" + suffix
		res, out := mcpCallTool(t, op, tool.name, tool.args(foreign, name))
		ck.True(res.IsError)
		ck.StrContains(out, "agent "+foreign+" is not visible to you")
		assertNoCreates(t, name)
	}
}
