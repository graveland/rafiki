// SPDX-License-Identifier: Apache-2.0

package integration_test

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/multigres/testkit/assert"
)

// Calling tools through real authenticated MCP sessions pins the NULL-owner
// decision: losing identity between HTTP authentication and tool dispatch must
// not make a non-admin look like the trusted local socket.
func TestMCPUserForkAndTagSourceOwnership(t *testing.T) {
	t.Parallel()
	seat := newForkSeat(t)
	d := forkDaemon(t, seat)
	client := d.connectClient()
	pool := openPool(t, os.Getenv("RAFIKI_TEST_DSN"))
	_, a := createRecallUser(t, pool, "fork-a-"+nextDaemonID(), false)
	_, b := createRecallUser(t, pool, "fork-b-"+nextDaemonID(), false)
	adminID, admin := createRecallUser(t, pool, "fork-admin-"+nextDaemonID(), true)
	own := forkChild(t, peerSendClient(d), a, "")
	foreign := forkChild(t, peerSendClient(d), b, "")
	unowned := forkChild(t, client, "", "")
	unknown := "c_missing_" + nextDaemonID()
	markers := map[string]string{}
	for _, id := range []string{own, foreign, unowned} {
		markers[id] = "source-" + id
		sendPrompt(t, client, id, markers[id])
		waitAssistantTurn(t, client, id, "done", 30*time.Second)
	}

	ck := assert.NewAborting(t)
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
			var n int
			ck.NoError(pool.QueryRow(t.Context(), `SELECT
				(SELECT count(*) FROM conversations.child WHERE name=$1) +
				(SELECT count(*) FROM conversations.agent_tag WHERE name=$1)`, name).Scan(&n))
			ck.Eq(0, n, "refusals must not spawn or write a tag")
		})
	}

	// Only admins (or local trust) may use a NULL-owner source. Admins do
	// not get a general cross-owner history exception.
	for _, p := range []struct {
		id, label string
		admin     bool
	}{{own, "own", false}, {unowned, "unowned", true}} {
		sess := user
		if p.admin {
			sess = op
		}
		name := p.label + "-" + suffix
		fork := mcpFirstAgentID(t, mcpOK(t, sess, "agent_spawn", spawnArgs(p.id, name)))
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		waitPeerMessage(t, ctx, client, "", fork, "continue the fork", "")
		cancel()
		ck.EqDeep([]string{markers[p.id], "continue the fork"}, userTexts(getHistoryEvents(t, client, fork)))
		mcpOK(t, sess, "agent_tag", tagArgs(p.id, name))
		var taggedSource, tagOwner string
		ck.NoError(pool.QueryRow(t.Context(), `SELECT source_child_id, owner_user_id::text FROM conversations.agent_tag WHERE name=$1`, name).Scan(&taggedSource, &tagOwner))
		ck.Eq(p.id, taggedSource)
		if p.admin {
			ck.Eq(adminID, tagOwner)
		} else {
			ck.Eq(agentSendOwner(t, pool, own), tagOwner)
		}
	}
	for _, tool := range toolCases {
		res, out := mcpCallTool(t, op, tool.name, tool.args(foreign, "admin-foreign-"+suffix))
		ck.True(res.IsError)
		ck.StrContains(out, "agent "+foreign+" is not visible to you")
	}
}
