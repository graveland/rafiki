// SPDX-License-Identifier: Apache-2.0

package main

import (
	"testing"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/protocol"

	"github.com/multigres/testkit/assert"
)

// A switch continues the same work on the same machine, so the fork keeps the
// source's home executor: --cwd and CLAUDE.md only exist there, and letting the
// daemon re-resolve home could land the continuation on a different executor
// (or on none, with a warning). An unlabelled source carries none, leaving the
// daemon to resolve it.
func TestHomeExecutorCarriedIntoAModelSwitch(t *testing.T) {
	c := assert.NewAborting(t)

	labelled := switchSpawnRequest(&rafikiv1.ChildSummary{
		ChildId: "c_01SRC",
		Cwd:     "/work/proj",
		Labels: map[string]string{
			"rafiki/home-executor": "greyshift",
			"team":                 "review",
		},
	}, "c_01SRC", "fakeor/mini")

	c.Eq("greyshift", labelled.GetHomeExecutor(),
		"a labelled source's home must ride the switch's fork request")
	c.Eq("fakeor/mini", labelled.GetModel(), "the fork runs on the requested model")
	c.Eq(protocol.KindFundi, labelled.GetKind(), "a switch always lands on fundi")
	c.Eq("c_01SRC", labelled.GetForkFrom().GetChildId(), "the fork's source")
	c.Eq("review", labelled.GetLabels()["team"],
		"the user label carries over alongside the home")
	c.Eq("", labelled.GetLabels()["rafiki/home-executor"],
		"a daemon-namespace label must not be re-sent as a user label")

	unlabelled := switchSpawnRequest(&rafikiv1.ChildSummary{
		ChildId: "c_01SRC",
		Cwd:     "/work/proj",
		Labels:  map[string]string{},
	}, "c_01SRC", "fakeor/mini")

	c.Eq("", unlabelled.GetHomeExecutor(),
		"an unlabelled source must leave the home to the daemon")
}

// A switch always lands on fundi while the source's preset may be of another
// kind, so the preset rides along with the kind override instead of being
// dropped or refused as a conflict.
func TestSwitchSpawnRequestCarriesThePresetWithKindOverride(t *testing.T) {
	c := assert.NewCollecting(t)
	labels := map[string]string{"rafiki/preset": "claude:coordinator"}

	req := switchSpawnRequest(&rafikiv1.ChildSummary{Kind: protocol.KindClaude, Labels: labels}, "c_01SRC", "fakeor/mini")
	c.Eq("c_01SRC", req.GetCarrySchedulesFrom(), "the switch moves schedules from the source")
	c.Eq("c_01SRC", req.GetAdoptChildrenFrom(), "the switch adopts workers from the source")
	c.Eq("claude:coordinator", req.GetPreset(), "the preset is carried")
	c.True(req.GetPresetKindOverride(), "the override is set so the daemon accepts the kind mismatch")

	none := switchSpawnRequest(&rafikiv1.ChildSummary{Kind: protocol.KindClaude, Labels: map[string]string{}}, "c_01SRC", "fakeor/mini")
	c.False(none.GetPresetKindOverride(), "no preset, no override")
}

// A switch sends no provider keys unless the caller passed --key: the daemon
// ranks the source's selection above preset, default and central, so a
// profile's keys must never be merged into a switch's spawn.
func TestSwitchSendsOnlyExplicitProviderKeys(t *testing.T) {
	c := assert.NewAborting(t)
	src := &rafikiv1.ChildSummary{ChildId: "c_01SRC", Labels: map[string]string{}}

	req := switchSpawnRequest(src, "c_01SRC", "fakeor/mini")
	c.Nil(req.GetProviderKeys(), "a switch without --key sends no provider keys")

	c.Nil(switchProviderKeys(nil), "no explicit keys stay absent")
	got := switchProviderKeys(map[string]string{"openrouter": "acme", "anthropic": "central"})
	c.Require().NotNil(got, "explicit keys are present")
	c.EqDiff(map[string]string{"openrouter": "acme", "anthropic": "central"}, got.GetKeys(), "explicit keys")
}

// A switch always lands on fundi, so a claude source's own tool selection is
// left out: only a claude child may carry claude_mcp_servers and claude_tools,
// and the daemon refuses both on any other kind.
func TestSwitchLeavesOutClaudeToolSelection(t *testing.T) {
	c := assert.NewAborting(t)

	src := &rafikiv1.ChildSummary{
		ChildId:          "c_01SRC",
		Kind:             protocol.KindClaude,
		Labels:           map[string]string{},
		ClaudeMcpServers: &rafikiv1.StringList{Items: []string{"all"}},
		ClaudeTools:      &rafikiv1.StringList{Items: []string{"Read"}},
	}
	req := switchSpawnRequest(src, "c_01SRC", "fakeor/mini")
	c.Eq(protocol.KindFundi, req.GetKind(), "a switch lands on fundi")
	c.Nil(req.GetClaudeMcpServers(), "claude_mcp_servers must be left out for another kind")
	c.Nil(req.GetClaudeTools(), "claude_tools must be left out for another kind")
}
