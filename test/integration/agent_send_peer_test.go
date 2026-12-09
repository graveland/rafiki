// SPDX-License-Identifier: Apache-2.0

package integration_test

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/multigres/testkit/assert"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/gen/rafiki/v1/rafikiv1connect"
)

func peerSendClient(d *daemon) rafikiv1connect.ControlClient {
	return rafikiv1connect.NewControlClient(&http.Client{Transport: epochTransport{base: http.DefaultTransport}}, d.proxyURL)
}

func peerSend(ctx context.Context, client rafikiv1connect.ControlClient, token, target, text string, mode rafikiv1.SendMode) error {
	_, err := client.Send(ctx, authorize(token, connect.NewRequest(&rafikiv1.SendRequest{
		ChildId: target, Mode: mode, Blocks: []*rafikiv1.ContentBlock{{Block: &rafikiv1.ContentBlock_Text{Text: &rafikiv1.TextBlock{Text: text}}}},
	})))
	return err
}

func waitPeerMessage(t *testing.T, ctx context.Context, client rafikiv1connect.ControlClient, token, target, want, kind string) {
	t.Helper()
	ticker := time.NewTicker(40 * time.Millisecond)
	defer ticker.Stop()
	for {
		events, err := ownerScopedHistory(ctx, client, token, target)
		if err == nil {
			for _, ev := range events {
				user := ev.GetUserMessage()
				if user == nil {
					continue
				}
				blocks := user.GetContent()
				if kind != "" {
					blocks = user.GetInjected()
				}
				for _, b := range blocks {
					if b.GetInjectedKind() == kind && b.GetText().GetText() == want {
						return
					}
				}
			}
		}
		select {
		case <-ctx.Done():
			t.Fatalf("message for %s: want kind %q and exact %d-byte body; last history error %v", target, kind, len(want), err)
		case <-ticker.C:
		}
	}
}

func TestAgentSendPeerSiblingReceivesAttributedMessage(t *testing.T) {
	t.Parallel()
	d, dumps := agentNoteDaemon(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	client := peerSendClient(d)
	token := d.createMCPUser(t)
	const name = "send-peer-a"
	a, credential := ownerScopedCredentialChild(t, d, dumps, token, name)
	b := ownerScopedSpawnFundi(t, ctx, client, token, "send-peer-b")
	text := uniqueMarker("peer") + " quick update"
	assert.NewAborting(t).NoError(peerSend(ctx, client, credential, b, text, rafikiv1.SendMode_SEND_MODE_PROMPT))
	waitPeerMessage(t, ctx, client, token, b, fmt.Sprintf("from %s (%s): %s", name, a, text), "message")

	// The same child credential and sibling also go through the mounted MCP
	// face, whose sender binding must agree with the Connect scope.
	mcpText := uniqueMarker("peer-mcp") + " same sender through MCP"
	sess := mcpConnect(t, d.proxyURL, credential)
	mcpOK(t, sess, "agent_send", map[string]any{"agent": b, "message": mcpText})
	waitPeerMessage(t, ctx, client, token, b, fmt.Sprintf("from %s (%s): %s", name, a, mcpText), "message")
}

func TestAgentSendPeerLargeMessageIsUntruncated(t *testing.T) {
	t.Parallel()
	d, dumps := agentNoteDaemon(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	client := peerSendClient(d)
	token := d.createMCPUser(t)
	const name = "send-large-a"
	a, credential := ownerScopedCredentialChild(t, d, dumps, token, name)
	b := ownerScopedSpawnFundi(t, ctx, client, token, "send-large-b")
	text := strings.Repeat("0123456789abcdef", 1280)
	assert.NewAborting(t).NoError(peerSend(ctx, client, credential, b, text, rafikiv1.SendMode_SEND_MODE_STEER))
	waitPeerMessage(t, ctx, client, token, b, fmt.Sprintf("from %s (%s): %s", name, a, text), "message")
}

func TestAgentSendPeerUserCredentialStaysPlain(t *testing.T) {
	t.Parallel()
	d, _ := agentNoteDaemon(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	client := peerSendClient(d)
	token := d.createMCPUser(t)
	b := ownerScopedSpawnFundi(t, ctx, client, token, "send-user-b")
	text := uniqueMarker("operator") + " operator text"
	assert.NewAborting(t).NoError(peerSend(ctx, client, token, b, text, rafikiv1.SendMode_SEND_MODE_PROMPT))
	waitPeerMessage(t, ctx, client, token, b, text, "")
}

func TestAgentSendPeerRefusesAbortAndForeign(t *testing.T) {
	t.Parallel()
	dsn := os.Getenv("RAFIKI_TEST_DSN")
	if dsn == "" {
		t.Skip("RAFIKI_TEST_DSN not set")
	}
	d, dumps := agentNoteDaemon(t)
	pool := openPool(t, dsn)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	client := peerSendClient(d)
	token := d.createMCPUser(t)
	_, credential := ownerScopedCredentialChild(t, d, dumps, token, "send-refuse-a")
	sibling := ownerScopedSpawnFundi(t, ctx, client, token, "send-refuse-b")
	_, otherToken := createRecallUser(t, pool, "send-other-"+nextDaemonID(), false)
	foreign := ownerScopedSpawnFundi(t, ctx, client, otherToken, "send-refuse-foreign")
	unknown := "c_missing_" + nextDaemonID()
	ck := assert.NewAborting(t)
	err := peerSend(ctx, client, credential, sibling, "", rafikiv1.SendMode_SEND_MODE_ABORT)
	ck.Eq(connect.CodePermissionDenied, connect.CodeOf(err))
	ck.Eq("an agent may not abort another agent; send it a message instead", err.(*connect.Error).Message())
	foreignErr := peerSend(ctx, client, credential, foreign, "m", rafikiv1.SendMode_SEND_MODE_PROMPT)
	unknownErr := peerSend(ctx, client, credential, unknown, "m", rafikiv1.SendMode_SEND_MODE_PROMPT)
	ck.Eq(connect.CodePermissionDenied, connect.CodeOf(foreignErr))
	ck.Eq(connect.CodePermissionDenied, connect.CodeOf(unknownErr))
	ck.Eq(strings.ReplaceAll(foreignErr.Error(), foreign, unknown), unknownErr.Error())
	ck.Empty(agentNoteInboxRows(t, pool, sibling, foreign, unknown), "refusals must not queue anything")
}

// The first response is a tool call, not a final answer. The second request
// must contain both its result and the incoming steer; the test holds that
// response as well, so the turn cannot already have ended when we inspect it.
func TestAgentSendPeerMidTurnTargetGetsItInTheTurn(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	type arrival struct {
		number int32
		body   string
	}
	arrived := make(chan arrival, 4)
	releaseFirst, releaseSecond := make(chan struct{}), make(chan struct{})
	firstOnce, secondOnce := sync.Once{}, sync.Once{}
	first := func() { firstOnce.Do(func() { close(releaseFirst) }) }
	second := func() { secondOnce.Do(func() { close(releaseSecond) }) }
	var n atomic.Int32
	fake := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/messages" || r.Method != http.MethodPost {
			http.NotFound(w, r)
			return
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, "bad request", 400)
			return
		}
		call := n.Add(1)
		if call <= 2 {
			arrived <- arrival{call, string(body)}
		}
		block := `{"type":"text","text":"done"}`
		stop := "end_turn"
		var release <-chan struct{} = releaseSecond
		if call == 1 {
			release = releaseFirst
			block = `{"type":"tool_use","id":"toolu_peer_fixture","name":"agent_list","input":{}}`
			stop = "tool_use"
		}
		select {
		case <-release:
		case <-r.Context().Done():
			return
		case <-ctx.Done():
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = fmt.Fprintf(w, "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_peer_%d\",\"type\":\"message\",\"role\":\"assistant\",\"model\":\"mini\",\"content\":[],\"usage\":{\"input_tokens\":10,\"output_tokens\":1}}}\n\n", call)
		_, _ = fmt.Fprintf(w, "event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":%s}\n\n", block)
		_, _ = io.WriteString(w, "event: content_block_stop\ndata: {\"type\":\"content_block_stop\",\"index\":0}\n\n")
		_, _ = fmt.Fprintf(w, "event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":%q},\"usage\":{\"output_tokens\":5}}\n\n", stop)
		_, _ = io.WriteString(w, "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n")
	}))
	t.Cleanup(fake.Close)
	d, dumps := agentNoteDaemon(t, "RAFIKI_PROVIDERS="+writeFakeSSEProviders(t, fake.URL))
	t.Cleanup(first)
	t.Cleanup(second)
	client := peerSendClient(d)
	token := d.createMCPUser(t)
	const name = "send-busy-a"
	a, credential := ownerScopedCredentialChild(t, d, dumps, token, name)
	b := agentNoteFundi(t, ctx, client, token, "send-busy-b", "fakellm/mini")
	ck := assert.NewAborting(t)
	waitArrival := func() arrival {
		select {
		case req := <-arrived:
			return req
		case <-ctx.Done():
			t.Fatalf("upstream request did not arrive\nstderr:\n%s", d.stderr.tail(4000))
			return arrival{}
		}
	}
	ck.NoError(peerSend(ctx, client, token, b, "start work", rafikiv1.SendMode_SEND_MODE_PROMPT))
	ck.Eq(int32(1), waitArrival().number)
	text := uniqueMarker("midturn") + " add this to the ongoing turn"
	ck.NoError(peerSend(ctx, client, credential, b, text, rafikiv1.SendMode_SEND_MODE_PROMPT))
	first()
	req := waitArrival()
	ck.Eq(int32(2), req.number)
	ck.StrContains(req.body, "toolu_peer_fixture", "the next request continues the same turn's tool call")
	ck.True(strings.Contains(req.body, fmt.Sprintf("from %s (%s): %s", name, a, text)), "the next LLM request in the running turn must include the attributed steer")
	second()
}
