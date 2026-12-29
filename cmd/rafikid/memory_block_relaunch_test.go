// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/child"
	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/daraja"
	"go.graveland.dev/rafiki/pkg/darajapool"
	"go.graveland.dev/rafiki/pkg/eventlog"
	pb "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/gen/rafiki/v1/rafikiv1connect"
	"go.graveland.dev/rafiki/pkg/inbox"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/proxyenv"
	"go.graveland.dev/rafiki/pkg/users"
)

func memoryClaudeWitness(t *testing.T) (binary, prompt, stdin string) {
	t.Helper()
	dir := t.TempDir()
	binary, prompt, stdin = filepath.Join(dir, "claude"), filepath.Join(dir, "appendix"), filepath.Join(dir, "stdin")
	body := `#!/bin/sh
trap 'exit 130' INT
mcp=no
for a in "$@"; do case "$a" in --mcp-config=*) mcp=yes;; esac; done
while [ "$#" -gt 1 ]; do
 if [ "$1" = --append-system-prompt-file ]; then
  { printf 'mcp=%s\n' "$mcp"; cat "$2"; } > '` + prompt + `.new'
  mv '` + prompt + `.new' '` + prompt + `'
  break
 fi
 shift
done
printf '%s\n' '{"type":"system","subtype":"init","session_id":"memory-witness","model":"claude-sonnet-4-5"}'
while IFS= read -r line; do printf '%s\n' "$line" >> '` + stdin + `'; done
`
	assert.NewAborting(t).NoError(os.WriteFile(binary, []byte(body), 0700))
	return
}

func memoryWitnessText(t *testing.T, path, needle string) string {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if b, err := os.ReadFile(path); err == nil && strings.Contains(string(b), needle) {
			return string(b)
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("file %s did not show %q", filepath.Base(path), needle)
	return ""
}

const launchWarning = "memory block omitted on relaunch: memory tools are not available in the launch configuration"

func TestMemoryBlockClaudeRelaunchLossAndRestore(t *testing.T) {
	f := memoryBlockFixture(t)
	c := f.ctrl
	ck := assert.NewAborting(t)
	memoryClaudeProxy(t, c)
	binary, prompt, input := memoryClaudeWitness(t)
	c.inboxStore = inbox.NewMemory()
	c.inbox = c.newInboxQueue(c.inboxStore)
	c.evlog = eventlog.NewMemory()
	srv := connectapi.NewServer(nil)
	srv.SetChildOps(connectChildOps{c: c})
	srv.SetInbox(c.connectInbox())
	srv.SetEventSource(c.nativeEventSource())
	srv.SetEventLog(c.evlog)
	srv.SetLineage(c)
	sock := filepath.Join(shortTempDir(t), "warn.sock")
	ln, err := serveConnectUDS(t.Context(), srv, nil, newStreamRegistry(), nil, sock, nil)
	ck.NoError(err)
	defer ln.Close()
	client := rafikiv1connect.NewControlClient(udsHTTPClient(sock), "http://connect.rafiki.invalid")
	// Select every server so the spawn needs no Claude Code listing; this test
	// is about the memory block, not the tool selection.
	allServers := []string{"all"}
	res, err := c.Spawn(t.Context(), protocol.SpawnRequest{Kind: protocol.KindClaude, Cwd: t.TempDir(), PiBinary: binary, NoSession: true, AppendSystemPrompt: "operator appendix", ClaudeMCPServers: &allServers}, users.Identity{UserID: f.owner})
	ck.NoError(err)
	id := res.ChildID
	block := readSpawnMemoryBlock(t, f, id)
	original := memoryWitnessText(t, prompt, block.Body)
	ck.StrContains(original, "mcp=yes")
	ck.NotStrContains(original, "If recall tools")
	waitForMemoryClaudeSession(t, c, id)

	_, registered := c.claudeDeliveries.register(id, "queued-message-uuid", "", "queued work survives capability loss", nil)
	ck.True(registered)
	t.Setenv("RAFIKI_PROXY_KINDS", "none")
	_, err = client.Send(t.Context(), connect.NewRequest(&pb.SendRequest{ChildId: id, Mode: pb.SendMode_SEND_MODE_ABORT}))
	ck.NoError(err, "capability loss must not refuse a relaunch")
	streamCtx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	stream, err := client.StreamEvents(streamCtx, connect.NewRequest(&pb.StreamEventsRequest{
		Subject: &pb.EventSubject{Scope: &pb.EventSubject_Child{Child: id}},
		Types:   []string{"warning"}, Cursor: &pb.EventCursor{Ordinals: map[string]int32{id: -1}},
	}))
	defer cancel()
	ck.NoError(err)
	defer stream.Close()
	ck.True(stream.Receive(), "mounted stream did not replay abort diagnostic: %v", stream.Err())
	ck.Eq(launchWarning, stream.Msg().GetWarning().GetMessage())
	lost := memoryWitnessText(t, prompt, "mcp=no")
	ck.NotStrContains(lost, "# Memory")
	ck.NotStrContains(lost, "If recall tools")
	ck.StrContains(lost, "operator appendix")
	memoryWitnessText(t, input, "queued work survives capability loss")
	_, err = c.Kill(t.Context(), id, time.Second, time.Second)
	ck.NoError(err)
	response, err := c.RespawnChild(t.Context(), id, "memory-witness")
	ck.NoError(err)
	ck.EqDeep([]string{launchWarning}, response.Warnings)
	_, err = c.Kill(t.Context(), id, time.Second, time.Second)
	ck.NoError(err)
	mounted, err := client.Resume(t.Context(), connect.NewRequest(&pb.ResumeRequest{ChildId: id}))
	ck.NoError(err)
	ck.Eq(id, mounted.Msg.GetChildId())
	ck.EqDeep([]string{launchWarning}, mounted.Msg.GetWarnings())
	_, err = c.Kill(t.Context(), id, time.Second, time.Second)
	ck.NoError(err)
	t.Setenv("RAFIKI_PROXY_KINDS", "claude")
	ck.NoError(os.Remove(prompt))
	_, err = f.pool.Exec(t.Context(), `ALTER TABLE conversations.child_memory_block RENAME TO unavailable_child_memory_block`)
	ck.NoError(err)
	_, err = c.Resume(t.Context(), id, "")
	ce := controllerError(t, err)
	ck.Eq(protocol.ErrSpawnFailed, ce.Code)
	ck.Eq("memory block: could not load artifact", ce.Message)
	_, err = os.Stat(prompt)
	ck.ErrorIs(err, os.ErrNotExist)
	ck.Eq(0, len(c.cm.LiveIDs()))
	_, err = f.pool.Exec(t.Context(), `ALTER TABLE conversations.unavailable_child_memory_block RENAME TO child_memory_block`)
	ck.NoError(err)
	putSpawnMemory(t, f, "user", "new hook must not appear on resume")
	_, err = c.Resume(t.Context(), id, "")
	ck.NoError(err)
	ck.Eq(original, memoryWitnessText(t, prompt, block.Body))
	ck.EqDeep(block, readSpawnMemoryBlock(t, f, id))
	waitForMemoryClaudeSession(t, c, id)
	_, err = c.Kill(t.Context(), id, time.Second, time.Second)
	ck.NoError(err)
	ck.NoError(os.Remove(prompt))
	runtime := c.recall
	c.recall = nil
	unwired, err := c.Resume(t.Context(), id, "")
	ck.NoError(err)
	ck.EqDeep([]string{"memory block omitted on relaunch: memory is not wired"}, unwired.Warnings)
	unwiredText := memoryWitnessText(t, prompt, "operator appendix")
	ck.NotStrContains(unwiredText, "# Memory")
	ck.NotStrContains(unwiredText, "If recall tools")
	c.recall = runtime
	ck.EqDeep(block, readSpawnMemoryBlock(t, f, id))
}

func assertNoRelaunchWarning(t *testing.T, c *Controller, id string) {
	t.Helper()
	ck := assert.NewAborting(t)
	records, err := c.evlog.Read(t.Context(), id, -1, 1000)
	ck.NoError(err)
	for _, record := range records {
		ck.NotEq("warning", record.Type)
	}
}

func TestMemoryBlockClaudeRelaunchKeepsStoredEmptyArtifact(t *testing.T) {
	f := memoryBlockFixture(t)
	c := f.ctrl
	ck := assert.NewAborting(t)
	memoryClaudeProxy(t, c)
	c.evlog = eventlog.NewMemory()
	binary, prompt, _ := memoryClaudeWitness(t)
	t.Setenv("RAFIKI_PROXY_KINDS", "none")
	// Select every server so the spawn and its relaunches need no Claude Code
	// listing; this test is about the memory block, not the tool selection.
	allServers := []string{"all"}
	res, err := c.Spawn(t.Context(), protocol.SpawnRequest{Kind: protocol.KindClaude, Cwd: t.TempDir(), PiBinary: binary, NoSession: true, AppendSystemPrompt: "operator appendix", ClaudeMCPServers: &allServers}, users.Identity{UserID: f.owner})
	ck.NoError(err)
	id := res.ChildID
	block := readSpawnMemoryBlock(t, f, id)
	ck.False(block.Eligible)
	ck.Eq("", block.Body)
	memoryWitnessText(t, prompt, "mcp=no")
	waitForMemoryClaudeSession(t, c, id)
	_, err = c.Kill(t.Context(), id, time.Second, time.Second)
	ck.NoError(err)
	t.Setenv("RAFIKI_PROXY_KINDS", "claude")
	for _, path := range []string{"resume", "respawn", "abort"} {
		t.Run(path, func(t *testing.T) {
			ck := assert.NewAborting(t)
			ck.NoError(os.Remove(prompt))
			var resp protocol.SpawnResponseData
			var err error
			switch path {
			case "resume":
				resp, err = c.Resume(t.Context(), id, "")
			case "respawn":
				resp, err = c.RespawnChild(t.Context(), id, "memory-witness")
			case "abort":
				err = c.handleClaudeAbort(id)
			}
			ck.NoError(err)
			if path == "resume" {
				t.Cleanup(func() {
					_, err := c.Kill(context.WithoutCancel(t.Context()), id, time.Second, time.Second)
					assert.NewCollecting(t).NoError(err)
				})
			}
			ck.Eq(0, len(resp.Warnings))
			got := memoryWitnessText(t, prompt, "mcp=yes")
			ck.StrContains(got, "operator appendix")
			ck.NotStrContains(got, "If recall tools")
			ck.NotStrContains(got, "# Memory")
			assertNoRelaunchWarning(t, c, id)
			ck.EqDeep(block, readSpawnMemoryBlock(t, f, id))
			waitForMemoryClaudeSession(t, c, id)
		})
	}
}

func waitForMemoryClaudeSession(t *testing.T, c *Controller, id string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if ch, ok := c.cm.Get(id); ok && ch.Metadata().SessionID != "" {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("Claude did not announce its session")
}

func TestMemoryBlockDarajaAbortUsesLaunchConfiguration(t *testing.T) {
	for _, tc := range []struct {
		name             string
		launchMCP, owner bool
		legacy, empty    bool
	}{
		{name: "retains fixed MCP", launchMCP: true, owner: true},
		{name: "does not gain MCP", owner: true},
		{name: "ownerless", launchMCP: true},
		{name: "stored empty with MCP", launchMCP: true, owner: true, empty: true},
		{name: "legacy without MCP", owner: true, legacy: true},
		{name: "legacy nudge", launchMCP: true, owner: true, legacy: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := memoryBlockFixture(t)
			c := f.ctrl
			ck := assert.NewAborting(t)
			memoryClaudeProxy(t, c)
			binary, prompt, _ := memoryClaudeWitness(t)
			id := "c_" + uniqueForkName("daraja-memory")
			owner := ""
			if tc.owner {
				owner = f.owner
			}
			params := c.darajaClaudeParams(protocol.SpawnRequest{Kind: protocol.KindClaude, AppendSystemPrompt: "operator appendix"}, id)
			if !tc.launchMCP {
				params.ProxyUrl = ""
			}
			var block string
			var err error
			if !tc.legacy {
				// Stored artifact can come from an earlier eligible launch; the fixed
				// configuration of the live daraja (not that historical launch) wins.
				block, err = c.spawnMemoryBlock(t.Context(), protocol.SpawnRequest{}, id, f.owner, !tc.empty, false, false, nil)
				ck.NoError(err)
			}
			env, values := proxyenv.ClaudeEnv(os.Environ(), proxyenv.ClaudeOptions{ManagedChild: true, URL: params.ProxyUrl})
			host := daraja.NewHost(daraja.HostOptions{Binary: binary, Env: env, EnvOverride: true, MCPConfig: values.MCPConfig, Spec: daraja.ChildSpec{Kind: daraja.KindClaude, AppendSystemPrompt: "initial host appendix"}})
			ck.NoError(host.Start())
			defer func() {
				_, _, err := host.Shutdown(100 * time.Millisecond)
				assert.NewCollecting(t).NoError(err, "shut down Daraja host")
			}()
			memoryWitnessText(t, prompt, "initial host appendix")
			reg := darajapool.NewRegistry()
			c.darajaPool = darajapool.New(reg)
			c.evlog = eventlog.NewMemory()
			ticket, err := reg.MintTicket(id)
			ck.NoError(err)
			socket := filepath.Join(testSocketDir(t), "da.sock")
			listener, err := net.Listen("unix", socket)
			ck.NoError(err)
			web := &http.Server{Handler: c.darajaPool.UpgradeHandler()}
			go func() { _ = web.Serve(listener) }()
			defer web.Close()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			_, routes := daraja.NewServer(host).Routes()
			live := make(chan struct{}, 1)
			stop := c.darajaPool.OnConnect(func(id string) {
				select {
				case live <- struct{}{}:
				default:
				}
			})
			defer stop()
			go func() {
				_ = daraja.Connect(ctx, daraja.ConnectOptions{SocketPath: socket, ChildID: id, Ticket: ticket, Handler: routes})
			}()
			select {
			case <-live:
			case <-time.After(5 * time.Second):
				t.Fatal("daraja did not connect")
			}
			runner, err := darajapool.NewRunner(c.darajaPool, id)
			ck.NoError(err)
			ch, err := child.Spawn(t.Context(), child.SpawnSpec{ChildID: id, Cwd: t.TempDir(), Provider: child.ClaudeProvider{}, Runner: &darajaClaudeRunner{Runner: runner, mcpConfigured: params.ProxyUrl != ""}})
			ck.NoError(err)
			defer func() {
				_, err := ch.Shutdown(time.Second, time.Second)
				assert.NewCollecting(t).NoError(err, "shut down Daraja child")
			}()
			if tc.launchMCP {
				t.Setenv("RAFIKI_PROXY_KINDS", "none")
			}
			snap := childstore.Snapshot{ChildID: id, Kind: protocol.KindClaude, OwnerUserID: owner, SessionID: "memory-witness", AppendSystemPrompt: "operator appendix"}
			if tc.name == "retains fixed MCP" {
				_, err = f.pool.Exec(t.Context(), `ALTER TABLE conversations.child_memory_block RENAME TO unavailable_child_memory_block`)
				ck.NoError(err)
				pid := host.PID()
				refusal := controllerError(t, c.handleDarajaClaudeAbort(id, ch, snap))
				ck.Eq(protocol.ErrSpawnFailed, refusal.Code)
				ck.Eq("memory block: could not load artifact", refusal.Message)
				ck.Eq(pid, host.PID())
				_, err = f.pool.Exec(t.Context(), `ALTER TABLE conversations.unavailable_child_memory_block RENAME TO child_memory_block`)
				ck.NoError(err)
			}
			ck.NoError(c.handleDarajaClaudeAbort(id, ch, snap))
			if !tc.legacy && !tc.empty && (!tc.launchMCP || !tc.owner) {
				records, err := c.evlog.Read(t.Context(), id, -1, 8)
				ck.NoError(err)
				ck.Eq(1, len(records))
				ck.Eq("warning", records[0].Type)
			} else {
				assertNoRelaunchWarning(t, c, id)
			}
			got := memoryWitnessText(t, prompt, "operator appendix")
			ck.Eq(tc.launchMCP, strings.Contains(got, "mcp=yes"))
			ck.Eq(tc.launchMCP, strings.Contains(got, "mcp__rafiki__agent_spawn"))
			ck.Eq(tc.legacy && tc.launchMCP, strings.Contains(got, "If recall tools"))
			ck.Eq(1, strings.Count(got, "operator appendix"))
			if tc.launchMCP && tc.owner && !tc.legacy && !tc.empty {
				ck.True(strings.HasSuffix(got, block))
			} else {
				ck.NotStrContains(got, "# Memory")
			}
		})
	}
}
