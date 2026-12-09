// SPDX-License-Identifier: Apache-2.0

package integration_test

import (
	"os"
	"strings"
	"testing"

	"github.com/multigres/testkit/assert"
)

// TestMCPUserOwnerScope drives the agent verbs through the mounted MCP face
// with real user tokens: a non-admin user lists and acts on only its own
// agents, and is refused another user's agent, an unknown id and an unowned
// agent with one refusal that reads the same for all three apart from the id.
// An admin lists every agent and is not owner-guarded.
func TestMCPUserOwnerScope(t *testing.T) {
	t.Parallel()
	ck := assert.NewAborting(t)
	seat := newForkSeat(t)
	d := forkDaemon(t, seat)
	t.Cleanup(func() {
		if t.Failed() {
			t.Log(d.stderr.String())
		}
	})
	client := d.connectClient()
	pool := openPool(t, os.Getenv("RAFIKI_TEST_DSN"))
	_, tokenA := createRecallUser(t, pool, "owner-a-"+nextDaemonID(), false)
	_, tokenB := createRecallUser(t, pool, "owner-b-"+nextDaemonID(), false)
	_, tokenAdmin := createRecallUser(t, pool, "owner-admin-"+nextDaemonID(), true)

	own := forkChild(t, client, tokenA, "")
	foreign := forkChild(t, client, tokenB, "")
	unowned := forkChild(t, client, "", "")
	unknown := "c_missing_" + nextDaemonID()

	user := mcpConnect(t, d.proxyURL, tokenA)
	admin := mcpConnect(t, d.proxyURL, tokenAdmin)

	listA := mcpOK(t, user, "agent_list", nil)
	ck.StrContains(listA, own, "agent_list omits the caller's own agent")
	ck.NotStrContains(listA, foreign, "agent_list leaked another user's agent")
	ck.NotStrContains(listA, unowned, "agent_list leaked an unowned agent")

	listAdmin := mcpOK(t, admin, "agent_list", nil)
	for _, id := range []string{own, foreign, unowned} {
		ck.StrContains(listAdmin, id, "admin agent_list omits %s", id)
	}

	verbs := []struct {
		tool string
		args func(id string) map[string]any
	}{
		{"agent_view", func(id string) map[string]any { return map[string]any{"agent": id} }},
		{"agent_send", func(id string) map[string]any { return map[string]any{"agent": id, "message": "probe"} }},
		{"agent_set_budget", func(id string) map[string]any { return map[string]any{"agent": id, "max_cost": 3.0} }},
		{"agent_route", func(id string) map[string]any { return map[string]any{"agent_id": id, "spec": "sort=price"} }},
		{"agent_kill", func(id string) map[string]any { return map[string]any{"agent": id} }},
	}
	for _, v := range verbs {
		t.Run(v.tool, func(t *testing.T) {
			ck := assert.NewAborting(t)
			var first string
			for i, id := range []string{unknown, foreign, unowned} {
				res, out := mcpCallTool(t, user, v.tool, v.args(id))
				ck.True(res.IsError, "%s admitted %s: %s", v.tool, id, out)
				ck.StrContains(out, "agent "+id+" is not owned by you")
				if i == 0 {
					first = out
				}
				ck.Eq(first, strings.ReplaceAll(out, id, unknown), "%s must answer %s like an unknown id", v.tool, id)
			}
		})
	}

	// The refusals had no effect: the foreign and unowned agents are still
	// live, with no budget, and the admin still acts on them.
	listAdmin = mcpOK(t, admin, "agent_list", nil)
	for _, id := range []string{foreign, unowned} {
		ck.StrContains(listAdmin, id, "refused kill removed %s", id)
	}
	for _, line := range strings.Split(listAdmin, "\n") {
		if strings.Contains(line, foreign) {
			ck.NotStrContains(line, "exited", "refused agent_kill stopped %s", foreign)
		}
	}
	mcpOK(t, admin, "agent_view", map[string]any{"agent": foreign})
	ck.StrContains(mcpOK(t, admin, "agent_set_budget", map[string]any{"agent": unowned, "max_cost": 4.0}), "4.00")

	// The owner acts on its own agent.
	mcpOK(t, user, "agent_view", map[string]any{"agent": own})
	ck.StrContains(mcpOK(t, user, "agent_set_budget", map[string]any{"agent": own, "max_cost": 2.0}), "2.00")
}
