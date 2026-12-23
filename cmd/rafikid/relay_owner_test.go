// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"testing"

	"go.graveland.dev/rafiki/pkg/executors"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/providers"
	"go.graveland.dev/rafiki/pkg/sandbox"
	"go.graveland.dev/rafiki/pkg/users"

	"github.com/multigres/testkit/assert"
)

const (
	relayOwnerA = "11111111-1111-1111-1111-111111111111"
	relayOwnerB = "22222222-2222-2222-2222-222222222222"
)

// relayExec is one executor advertising both the "hesabu" command and the
// "vmlx" proxy, so the same pool exercises both relays.
func relayExec(id, owner string) fakeMCPExec {
	return fakeMCPExec{
		token:       "t_" + id,
		exec:        executors.Executor{ID: id, Enabled: true, OwnerUserID: owner, Labels: map[string]string{"role": "workstation"}},
		mcpCommands: []string{"hesabu"},
		proxies:     []string{"vmlx"},
	}
}

// relaySandbox is relayExec as a sandbox row: same labels and advertised names,
// which is what an agent choosing its own image and labels can produce.
func relaySandbox(id, owner string) fakeMCPExec {
	e := relayExec(id, owner)
	e.exec.Labels[sandbox.RowLabelSandbox] = "sb"
	return e
}

// Every executor here matches on labels and name, so ownership and order are
// the only things that can decide.
func TestRelayOwnershipDecidesTheExecutor(t *testing.T) {
	const cfg = `{"mcpServers":{"hesabu":{"via_executor":{"selector":"role=workstation","command":"hesabu"}}}}`
	provider := providers.Provider{
		Name: "vmlx",
		Kind: providers.KindAnthropic,
		ViaExecutor: &providers.ViaExecutor{
			Selector: "role=workstation",
			Proxy:    "vmlx",
		},
	}

	for _, tc := range []struct {
		name  string
		owner string
		execs []fakeMCPExec
		want  string // "" = refused
	}{
		{"own executor, not a lower-id foreign one", relayOwnerB, []fakeMCPExec{relayExec("exec-1", relayOwnerA), relayExec("exec-2", relayOwnerB)}, "exec-2"},
		{"foreign executor is refused as the only match", relayOwnerB, []fakeMCPExec{relayExec("exec-1", relayOwnerA)}, ""},
		{"unowned executor serves an owned child", relayOwnerB, []fakeMCPExec{relayExec("exec-1", relayOwnerA), relayExec("exec-2", "")}, "exec-2"},
		{"own executor beats a lower-id unowned one", relayOwnerB, []fakeMCPExec{relayExec("exec-1", ""), relayExec("exec-2", relayOwnerB)}, "exec-2"},
		{"ownerless child uses an unowned executor", "", []fakeMCPExec{relayExec("exec-1", relayOwnerA), relayExec("exec-2", "")}, "exec-2"},
		{"own sandbox never beats a shared executor", relayOwnerB, []fakeMCPExec{relaySandbox("exec-1", relayOwnerB), relayExec("exec-2", "")}, "exec-2"},
		{"own sandbox is refused as the only match", relayOwnerB, []fakeMCPExec{relaySandbox("exec-1", relayOwnerB)}, ""},
		{"unowned sandbox is refused", relayOwnerB, []fakeMCPExec{relaySandbox("exec-1", "")}, ""},
		{"ownerless child is refused an owned executor", "", []fakeMCPExec{relayExec("exec-1", relayOwnerA)}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewCollecting(t)
			pool := newMCPPool(t, tc.execs...)

			got, err := resolveMCPExecutor("hesabu", viaCommandSel("role=workstation", "hesabu"), tc.owner, pool)
			rt, rtErr := relayTransport(provider, tc.owner, pool)

			if tc.want == "" {
				c.Require().Error(err, "mcp server resolved on an executor that may not relay")
				c.NotStrContains(err.Error(), "exec-1", "error discloses a foreign executor")
				c.Require().Error(rtErr, "provider relayed through an executor that may not relay")
				c.Nil(rt, "transport beside a refusal")
				c.NotStrContains(rtErr.Error(), "exec-1", "error discloses a foreign executor")
				return
			}
			c.Require().NoError(err, "resolveMCPExecutor")
			c.Eq(got, tc.want, "mcp executor")
			c.Require().NoError(rtErr, "relayTransport")
			c.NotNil(rt, "relay transport")
			c.Eq(relayCandidates(pool, tc.owner)[0].Executor.ID, tc.want, "first relay candidate")
		})
	}
}

// providerSenders must hand relayTransport the spawn's owner, not drop it.
func TestProviderSendersRefusesAForeignRelay(t *testing.T) {
	c := assert.NewCollecting(t)
	set := &providers.Set{
		DefaultProvider: "vmlx",
		Providers: map[string]providers.Provider{"vmlx": {
			Name:        "vmlx",
			Kind:        providers.KindAnthropic,
			BaseURL:     "http://localhost:8005",
			ViaExecutor: &providers.ViaExecutor{Selector: "role=workstation", Proxy: "vmlx"},
		}},
	}
	pool := newMCPPool(t, relayExec("exec-1", relayOwnerA))

	_, err := providerSenders(set, pool, "vmlx/qwen", relayOwnerB, nil)
	c.Error(err, "owner B's spawn relayed through owner A's executor")
	senders, err := providerSenders(set, pool, "vmlx/qwen", relayOwnerA, nil)
	c.NoError(err, "owner A's own executor")
	c.HasKey(senders, "vmlx", "owner A's sender")
}

// The runtime builder must bound both relays by credentialOwner, the stored
// or authenticated id, and not by the attribution owner beside it, which a
// resume can derive from a username label.
func TestAgentRuntimeOptionsBoundsRelaysByCredentialOwner(t *testing.T) {
	c := assert.NewCollecting(t)
	ctrl := newTestController(t)
	ctrl.execPoolConn = newMCPPool(t, relayExec("exec-1", relayOwnerA))
	req := protocol.SpawnRequest{
		Kind:  protocol.KindFundi,
		Cwd:   t.TempDir(),
		Model: "anthropic/claude-sonnet-4-5",
		MCPConfig: writeMCPConfig(t,
			`{"mcpServers":{"hesabu":{"via_executor":{"selector":"role=workstation","command":"hesabu"}}}}`),
	}

	ctrl.users = &mcpAdminListStore{owners: []users.User{
		{ID: relayOwnerA, IsAdmin: true},
		{ID: relayOwnerB, IsAdmin: true},
	}}

	roForeign, err := ctrl.agentRuntimeOptionsFor(req, "c_relay_foreign", false, "", relayOwnerA, relayOwnerB, "")
	c.Require().NoError(err, "foreign credential owner builds options")
	servers, _ := roForeign.MCPSource(context.Background(), nil)
	c.Require().Eq(1, len(servers), "central server resolved")
	_, err = servers[0].Dial(context.Background())
	c.Error(err, "foreign credential owner relayed through owner A's executor")

	ro, err := ctrl.agentRuntimeOptionsFor(req, "c_relay_own", false, "", relayOwnerA, relayOwnerA, "")
	c.Require().NoError(err, "own executor")
	c.True(ro.MCPSource != nil, "no MCP source for the owner's own executor")
	servers, _ = ro.MCPSource(context.Background(), nil)
	c.Require().Eq(1, len(servers), "central server resolved for the owner")
	tr, err := servers[0].Dial(context.Background())
	c.NoError(err, "own executor dials")
	c.NotNil(tr, "transport for the owner's own executor")

	ctrl.providers = &providers.Set{
		DefaultProvider: "vmlx",
		Providers: map[string]providers.Provider{"vmlx": {
			Name:        "vmlx",
			Kind:        providers.KindAnthropic,
			BaseURL:     "http://localhost:8005",
			ViaExecutor: &providers.ViaExecutor{Selector: "role=workstation", Proxy: "vmlx"},
		}},
	}
	req.Model, req.MCPConfig, req.NoMCP = "vmlx/qwen", "", true
	_, err = ctrl.agentRuntimeOptionsFor(req, "c_provider_foreign", false, "", relayOwnerA, relayOwnerB, "")
	c.Error(err, "provider relayed through an executor of the attribution owner")
	ro, err = ctrl.agentRuntimeOptionsFor(req, "c_provider_own", false, "", relayOwnerA, relayOwnerA, "")
	c.Require().NoError(err, "provider on the owner's own executor")
	c.HasKey(ro.ProviderSenders, "vmlx", "provider sender")
}
