// SPDX-License-Identifier: Apache-2.0

package integration_test

import (
	"context"
	"encoding/json"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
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

func TestPinsDarajaLaunchWitness(t *testing.T) {
	d, dumps := bootMCPChildDaemon(t)
	token := d.createMCPUser(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	const body = "Keep this remote approval rule."
	resp, err := d.control(t).Spawn(ctx, authorize(token, connect.NewRequest(&rafikiv1.SpawnRequest{
		Cwd: "/tmp", Kind: "claude", Model: "anthropic/sonnet-latest", NoSession: true,
		Pins: []*rafikiv1.PinSpec{{Text: body, Why: "remote witness fixture"}},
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
		t.Fatal("the launched remote process did not get the pin")
	}
	session := mcpConnect(t, d.proxyURL, dump.envValue("RAFIKI_MCP_TOKEN"))
	text := mcpOK(t, session, "pins", nil)
	if !strings.Contains(text, "Active pins: confirmed;") || !strings.Contains(text, body) {
		t.Fatal("the authenticated child did not see its confirmed launch")
	}
}
