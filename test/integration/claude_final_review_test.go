// SPDX-License-Identifier: Apache-2.0

package integration_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"image"
	"image/color"
	"image/png"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/multigres/testkit/assert"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/protocol"
)

func TestClaudeContinuityMounted(t *testing.T) {
	for _, transport := range []string{"local", "daraja"} {
		for _, scenario := range []string{"early resume", "no-uuid", "assistant"} {
			t.Run(transport+"/"+scenario, func(t *testing.T) {
				ck := assert.NewAborting(t)
				dsn := requireExecutorDB(t)
				root := t.TempDir()
				fixture := append(noRealProviderEnv(), "FAKE_CLAUDE_EARLY_INIT=1", "FAKE_CLAUDE_BAD_CLEAR="+scenario)
				env := append(append([]string{}, fixture...), "RAFIKI_EXECUTORS_ENABLED=0", "CLAUDE_BINARY="+fakePiBin(t))
				if transport == "daraja" {
					env = append(env, "RAFIKI_EXECUTORS_ENABLED=1", "RAFIKI_CONTROL_LISTEN=")
				}
				d := bootDaemonDB(t, nextDaemonID(), env...)
				client := d.control(t)
				req := &rafikiv1.SpawnRequest{Cwd: root, Kind: protocol.KindClaude, Model: "anthropic/sonnet-latest", NoSession: true}
				if transport == "daraja" {
					bin := t.TempDir()
					ck.NoError(os.Symlink(fakePiBin(t), filepath.Join(bin, "claude")))
					startLocalExecutorWith(t, d, dsn, root, "", []string{"--launch", "claude"}, append(fixture, "PATH="+bin+string(os.PathListSeparator)+os.Getenv("PATH")))
					req.ExecutorSelector = "machine=compaction-local"
				}
				ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
				defer cancel()
				res, err := client.Spawn(ctx, connect.NewRequest(req))
				ck.Require().NoError(err)
				id := res.Msg.GetChildId()
				t.Cleanup(func() { killChildren(t, client, id) })
				first := waitForChildSessionID(t, client, id, "early-accepted", 5*time.Second)
				ck.Eq(transport == "daraja", first.GetLabels()["rafiki/executor"] != "")
				if scenario == "early resume" {
					killChildren(t, client, id)
					_, err := client.Resume(ctx, connect.NewRequest(&rafikiv1.ResumeRequest{ChildId: id}))
					ck.Require().NoError(err)
				} else {
					imageErr := peerSend(ctx, client, "", id, "/clear", rafikiv1.SendMode_SEND_MODE_PROMPT, peerSendImage(t))
					ck.Eq(connect.CodeInvalidArgument, connect.CodeOf(imageErr))
					assertSlashInboxCount(t, id, "/clear", 0)
					sendPromptRow(t, client, id, "/clear")
				}
				last := waitForChildStatus(t, client, id, "exited", 10*time.Second)
				ck.Eq("early-accepted", last.GetSessionId(), "mismatching socket input is not a resume token")
				ck.NotEq("", last.GetLabels()["rafiki/session-error"], "exit is the continuity refusal, not a silent fixture crash")
				pool := openPool(t, dsn)
				defer pool.Close()
				var saved string
				ck.Require().NoError(pool.QueryRow(ctx, `SELECT session_id FROM conversations.child WHERE child_id=$1`, id).Scan(&saved))
				ck.Eq("early-accepted", saved)
			})
		}
	}
}

// The peer uses a genuine same-owner Claude credential, the operator a user
// credential. Hold the first request at its terminator so these sends have no
// later assistant or request witness before abort. Inspect the replacement's
// actual provider JSON, not a receipt or transcript rendering.
func TestClaudeMixedAbortRecoveryModelInput(t *testing.T) {
	ck := assert.NewAborting(t)
	up := newCaptureUpstream(t)
	finish := up.holdCompletion(0)
	defer close(finish)
	credDir := t.TempDir()
	d, dumps := claudeDeliveryDaemon(t, "FAKE_CLAUDE_TEST_CREDENTIAL_DIR="+credDir, "ANTHROPIC_API_KEY=fixture-only", "RAFIKI_PROVIDERS="+writeAnthropicBaseProviders(t, up.srv.URL), "FAKE_CLAUDE_TURNS=1", "FAKE_CLAUDE_REQUEST_MODEL=claude-haiku-4-5", "FAKE_CLAUDE_RESPECT_RESUME=1", "FAKE_CLAUDE_PRESERVE_TEST_IMAGES=1")
	pool := openPool(t, requireExecutorDB(t))
	t.Cleanup(pool.Close)
	_, token := createRecallUser(t, pool, "mixed-abort-"+nextDaemonID(), false)
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	client := peerSendClient(d)
	spawn := func(name string) string {
		res, err := client.Spawn(ctx, authorize(token, connect.NewRequest(&rafikiv1.SpawnRequest{Name: name, Cwd: t.TempDir(), Kind: protocol.KindClaude, Model: "anthropic/sonnet-latest", NoSession: true})))
		ck.Require().NoError(err)
		return res.Msg.GetChildId()
	}
	sender, target := spawn("recovery-peer"), spawn("recovery-target")
	deadline := time.Now().Add(5 * time.Second)
	var credential string
	for credential == "" && time.Now().Before(deadline) {
		raw, _ := os.ReadFile(filepath.Join(credDir, sender))
		credential = string(raw)
		if credential == "" {
			time.Sleep(10 * time.Millisecond)
		}
	}
	if credential == "" {
		t.Fatal("fixture received no child credential")
	}
	ck.Require().NoError(peerSend(ctx, client, token, target, "initial request", rafikiv1.SendMode_SEND_MODE_PROMPT))
	expectRecoveryRequest(t, up, d, 0)
	first := waitFakeEvent(t, dumps, "initial acknowledged request", func(e fakeEvent) bool { return e.Event == "assistant" })
	session := "fake-session-" + strconv.Itoa(first.Pid)
	waitForChildSessionID(t, d.control(t), target, session, 5*time.Second)
	const operator = "operator exact\nsecond line"
	const peer = "peer exact\nsecond line"
	operatorImage := peerSendImage(t)
	peerImage := distinctRecoveryImage(t)

	ck.Require().NoError(peerSend(ctx, client, token, target, operator, rafikiv1.SendMode_SEND_MODE_STEER, operatorImage))
	waitFakeEvent(t, dumps, "operator echo", func(e fakeEvent) bool { return e.Event == "echo" && e.Text == operator })
	ck.Require().NoError(peerSend(ctx, client, credential, target, peer, rafikiv1.SendMode_SEND_MODE_STEER, peerImage))
	waitFakeEvent(t, dumps, "peer echo", func(e fakeEvent) bool { return e.Event == "echo" && strings.Contains(e.Text, "peer exact") })
	ck.Require().NoError(peerSend(ctx, client, token, target, "", rafikiv1.SendMode_SEND_MODE_ABORT))
	expectRecoveryRequest(t, up, d, 1)
	var got struct {
		Messages []struct {
			Content []struct {
				Type, Text string
				Source     struct {
					MediaType string `json:"media_type"`
					Data      string
				}
			}
		}
	}
	ck.Require().NoError(json.Unmarshal([]byte(up.body(1)), &got))
	ck.Require().Len(got.Messages, 1)
	want := "<rafiki-event source=\"undelivered\">\nThese 2 messages were not confirmed in a request before your previous turn was interrupted. These are separate messages, oldest first.\n\n[message 1 of 2, with 1 image attached below]\n" + operator + "\n\n[message 2 of 2, with 1 image attached below]\n<rafiki-event source=\"message\">\nfrom " + sender + " (\"recovery-peer\"): peer exact\n  second line\n</rafiki-event>\n\n</rafiki-event>"
	blocks := got.Messages[0].Content
	ck.Require().Len(blocks, 3)
	for i, image := range []*rafikiv1.ImageBlock{operatorImage, peerImage} {
		ck.Eq("image", blocks[i].Type)
		ck.Eq(image.GetMediaType(), blocks[i].Source.MediaType)
		ck.Eq(base64.StdEncoding.EncodeToString(image.GetData()), blocks[i].Source.Data, "images preserved byte-for-byte in send order")
	}
	ck.Eq("text", blocks[2].Type)
	ck.Eq(want, blocks[2].Text, "exact provider-facing recovery prompt")
}

func expectRecoveryRequest(t *testing.T, up *captureUpstream, d *daemon, n int) {
	t.Helper()
	select {
	case got := <-up.arrived:
		assert.NewAborting(t).Eq(n, got)
	case <-time.After(8 * time.Second):
		t.Fatalf("no request %d at upstream:\n%s", n, d.stderr.tail(3000))
	}
}

func distinctRecoveryImage(t *testing.T) *rafikiv1.ImageBlock {
	t.Helper()
	im := image.NewRGBA(image.Rect(0, 0, 2, 2))
	im.Set(1, 1, color.RGBA{R: 255, A: 255})
	var buf bytes.Buffer
	assert.NewAborting(t).NoError(png.Encode(&buf, im))
	return &rafikiv1.ImageBlock{MediaType: "image/png", Data: buf.Bytes()}
}

// Verify the daemon accepts and translates the observed busy-clear order on
// both transports. This fixture reproduces stdout order, not the binary's
// input scheduling; the loopback probe is the evidence for that scheduling.
func TestClaudeBusyClearObservedOrderMounted(t *testing.T) {
	for _, transport := range []string{"local", "daraja"} {
		t.Run(transport, func(t *testing.T) {
			ck := assert.NewAborting(t)
			dsn := requireExecutorDB(t)
			root := t.TempDir()
			frames := filepath.Join(repoRoot, "pkg/child/testdata/claude")
			firstPath, secondPath := filepath.Join(frames, "clear_reset.jsonl"), filepath.Join(frames, "clear_reset_echo.jsonl")
			for _, path := range []string{firstPath, secondPath} {
				_, err := os.ReadFile(path)
				ck.Require().NoError(err)
			}
			replay := []string{"FAKE_CLAUDE_CLEAR_CAPTURE=" + firstPath, "FAKE_CLAUDE_BUSY_ECHO_CAPTURE=" + secondPath}
			env := append(noRealProviderEnv(), replay...)
			env = append(env, "CLAUDE_BINARY="+fakePiBin(t), "RAFIKI_EXECUTORS_ENABLED=0")
			if transport == "daraja" {
				env = append(env, "RAFIKI_EXECUTORS_ENABLED=1", "RAFIKI_CONTROL_LISTEN=")
			}
			d := bootDaemonDB(t, nextDaemonID(), env...)
			client := d.control(t)
			req := &rafikiv1.SpawnRequest{Cwd: root, Kind: protocol.KindClaude, Model: "anthropic/sonnet-latest", NoSession: true}
			if transport == "daraja" {
				bin := t.TempDir()
				ck.Require().NoError(os.Symlink(fakePiBin(t), filepath.Join(bin, "claude")))
				startLocalExecutorWith(t, d, dsn, root, "", []string{"--launch", "claude"}, append(append(noRealProviderEnv(), replay...), "PATH="+bin+string(os.PathListSeparator)+os.Getenv("PATH")))
				req.ExecutorSelector = "machine=compaction-local"
			}
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			spawn, err := client.Spawn(ctx, connect.NewRequest(req))
			ck.Require().NoError(err)
			id := spawn.Msg.GetChildId()
			t.Cleanup(func() { killChildren(t, client, id) })
			sendPromptRow(t, client, id, "__clear_capture_busy")
			first := waitForChildStatus(t, client, id, "streaming", 5*time.Second)
			ck.Eq(transport == "daraja", first.GetLabels()["rafiki/executor"] != "")
			waitForChildSessionID(t, client, id, "e68a8ffe-9ddf-4e60-b752-02c9bfbad3ef", 5*time.Second)
			es := d.openEvents(t, childEventsSubject(id), nil, eventWatermark(t, client, id))
			row := sendPromptRow(t, client, id, "/clear")
			es.waitEvent(t, deliveredEvent(id, row), 5*time.Second)
			es.waitEvent(t, agentStatusEvent(id, "maintenance"), 5*time.Second)
			second := waitForChildSessionID(t, client, id, "95b9c084-3d7c-4559-af56-1d962c0623e1", 5*time.Second)
			ck.Eq(first.GetPid(), second.GetPid(), "busy clear did not restart the process")
		})
	}
}
