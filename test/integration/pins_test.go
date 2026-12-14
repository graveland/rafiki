// SPDX-License-Identifier: Apache-2.0

package integration_test

import (
	"context"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/multigres/testkit/assert"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/pins"
	"go.graveland.dev/rafiki/pkg/pinsdb"
)

func TestPinsSpawnDeliversOperatorBlock(t *testing.T) {
	const instruction = "Retain the exact deployment approval rule."
	observed := make(chan string, 1)
	fake := newObservedFakeLLM(t, func(r *http.Request) {
		var payload struct {
			System json.RawMessage `json:"system"`
		}
		if json.NewDecoder(r.Body).Decode(&payload) == nil {
			select {
			case observed <- string(payload.System):
			default:
			}
		}
	})
	d := bootMCPDaemon(t, "RAFIKI_PROVIDERS="+writeFakeSSEProviders(t, fake.srv.URL))
	t.Cleanup(releaseBlockedOnce(fake))
	sess := mcpConnect(t, d.proxyURL, d.createMCPUser(t))
	result := mcpOK(t, sess, "agent_spawn", map[string]any{"prompt": "Run one fake turn.", "kind": "fundi", "model": "fakellm/mini", "cwd": "/tmp", "pins": []map[string]string{{"text": instruction, "why": "approval policy"}}})
	if mcpFirstAgentID(t, result) == "" {
		t.Fatal("spawn returned no child id")
	}
	select {
	case system := <-observed:
		if !strings.Contains(system, "## Pinned instructions") || !strings.Contains(system, instruction) {
			t.Fatal("actual provider request omitted checked pin section")
		}
	case <-time.After(20 * time.Second):
		t.Fatal("fundi did not reach the fake provider")
	}
}

func TestPinsLocalClaudeLaunchWitness(t *testing.T) {
	d, dumps := bootMCPChildDaemon(t)
	token := d.createMCPUser(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	const body = "Keep this local approval rule."
	resp, err := d.control(t).Spawn(ctx, authorize(token, connect.NewRequest(&rafikiv1.SpawnRequest{
		Cwd: "/tmp", Kind: "claude", Model: "anthropic/sonnet-latest", NoSession: true,
		Pins: []*rafikiv1.PinSpec{{Text: body, Why: "local witness fixture"}},
	})))
	if err != nil {
		t.Fatal(err)
	}
	dump := waitClaudeDump(t, d, dumps, resp.Msg.GetChildId())
	appendix, err := os.ReadFile(argvValue(dump.argv, "--append-system-prompt-file"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(appendix), body) {
		t.Fatal("the launched local process did not get the pin")
	}
	session := mcpConnect(t, d.proxyURL, dump.envValue("RAFIKI_MCP_TOKEN"))
	text := mcpOK(t, session, "pins", nil)
	if !strings.Contains(text, "Active pins: confirmed;") || !strings.Contains(text, body) {
		t.Fatal("the authenticated child did not see its confirmed launch")
	}
}

func TestPinsDarajaLaunchWitnessAndRepeatedInterrupts(t *testing.T) {
	dsn := requireExecutorDB(t)
	d, _ := agentSendDaemon(t, "RAFIKI_EXECUTORS_ENABLED=1", "RAFIKI_CONTROL_LISTEN=", "RAFIKI_PROXY_KINDS=claude")
	a := assert.NewAborting(t)
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	pool := openPool(t, dsn)
	t.Cleanup(pool.Close)
	owner, token := createRecallUser(t, pool, "pins-daraja-"+uniqueSuffix(), false)
	root, bin, events := t.TempDir(), t.TempDir(), t.TempDir()
	// Capture the child credential in a private fixture file, without adding
	// it to argv, event logs, or the fake Claude fixture's output.
	a.NoError(os.WriteFile(filepath.Join(bin, "claude"), []byte(`#!/bin/sh
umask 077
printf '%s' "$RAFIKI_MCP_TOKEN" > "$FAKE_CLAUDE_DIR/token-$$"
exec "$PINS_FAKE_CLAUDE" "$@"
`), 0700))
	startLocalExecutorWith(t, d, dsn, root, owner, []string{"--launch", "claude"}, []string{
		"PATH=" + bin + string(os.PathListSeparator) + os.Getenv("PATH"),
		"FAKE_CLAUDE_DIR=" + events, "PINS_FAKE_CLAUDE=" + buildFakeClaude(t),
		"FAKE_CLAUDE_TURNS=0", "FAKE_CLAUDE_REJECT_REPLAY=0", "FAKE_CLAUDE_KEEP_RESUMED_SESSION=1",
	})
	client := peerSendClient(d)
	const body = "Keep this rule on the executor-hosted process."
	for _, tc := range []struct {
		name   string
		pinned bool
	}{{"pinned", true}, {"pinless", false}} {
		t.Run(tc.name, func(t *testing.T) {
			a := assert.NewAborting(t)
			req := &rafikiv1.SpawnRequest{Kind: "claude", Cwd: root, Model: "anthropic/sonnet-latest", ExecutorSelector: "machine=compaction-local"}
			if tc.pinned {
				req.Pins = []*rafikiv1.PinSpec{{Text: body, Why: "remote witness"}}
			}
			seen := map[int]bool{}
			for _, ev := range fakeEvents(t, events) {
				if ev.Event == "launch" {
					seen[ev.Pid] = true
				}
			}
			nextLaunch := func() fakeEvent {
				ev := waitFakeEvent(t, events, "start a new executor-hosted process", func(ev fakeEvent) bool { return ev.Event == "launch" && !seen[ev.Pid] })
				seen[ev.Pid] = true
				path := argvValue(ev.Argv, "--append-system-prompt-file")
				a.NotEq("", path)
				raw, err := os.ReadFile(path)
				a.NoError(err)
				a.Eq(tc.pinned, strings.Contains(string(raw), body))
				return ev
			}
			spawned, err := client.Spawn(ctx, authorize(token, connect.NewRequest(req)))
			a.NoError(err)
			id := spawned.Msg.GetChildId()
			a.NotEq("", id)
			t.Cleanup(func() {
				if t.Failed() {
					t.Logf("daemon: %s", d.stderr.tail(14000))
					for _, e := range fakeEvents(t, events) {
						t.Logf("fake event %s pid %d", e.Event, e.Pid)
					}
				}
				killChildren(t, d.control(t), id)
			})
			initial := nextLaunch()
			credential, err := os.ReadFile(filepath.Join(events, "token-"+strconv.Itoa(initial.Pid)))
			a.NoError(err)
			a.True(len(credential) > 0, "executor did not deliver a child credential")
			session := mcpConnect(t, d.proxyURL, string(credential))
			store := pinsdb.New(pool)
			if tc.pinned {
				var intent string
				a.NoError(pool.QueryRow(ctx, `SELECT labels->>'rafiki/daraja-notice-launch' FROM conversations.child WHERE child_id=$1`, id).Scan(&intent))
				active, snapshot, err := store.LoadActive(ctx, id)
				a.NoError(err)
				a.NotEq("", intent)
				a.Eq(intent, active)
				a.StrContains(snapshot.Section(), body)
				text := mcpOK(t, session, "pins", nil)
				a.StrContains(text, "Active pins: confirmed;")
				a.StrContains(text, body)
			}
			a.NoError(peerSend(ctx, client, token, id, "establish the fake session", rafikiv1.SendMode_SEND_MODE_PROMPT))
			waitForChildSessionID(t, d.control(t), id, "fake-session-"+strconv.Itoa(initial.Pid), 10*time.Second)
			for i := 1; i <= pins.MaxLaunches+1; i++ {
				a.NoError(peerSend(ctx, client, token, id, "", rafikiv1.SendMode_SEND_MODE_ABORT), "interrupt %d", i)
				restarted := nextLaunch()
				a.Eq("fake-session-"+strconv.Itoa(initial.Pid), argvValue(restarted.Argv, "--resume"))
				text := mcpOK(t, session, "pins", nil)
				a.StrContains(text, "Active pins: unknown")
				a.NotStrContains(text, "Active pins: confirmed")
				ids, err := store.ListLaunchIDs(ctx, id, "")
				a.NoError(err)
				want := 0
				if tc.pinned {
					want = min(i+1, pins.MaxLaunches)
				}
				a.Len(ids, want)
			}
		})
	}
}
