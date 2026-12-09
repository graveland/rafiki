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
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/eventlogdb"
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
	testClaudeAbortRecoveryModelInput(t, "local", "")
}

func TestClaudeAbortDoesNotReplayClear(t *testing.T) {
	for _, transport := range []string{"local", "daraja"} {
		for _, echo := range []string{"unechoed", "echo", "reset", "exit", "exit-unechoed"} {
			t.Run(transport+"/"+echo, func(t *testing.T) { testClaudeAbortRecoveryModelInput(t, transport, echo) })
		}
	}
}

func testClaudeAbortRecoveryModelInput(t *testing.T, transport, clearEcho string) {
	t.Helper()
	ck := assert.NewAborting(t)
	up := newCaptureUpstream(t)
	finish := up.holdCompletion(0)
	defer func() {
		if finish != nil {
			close(finish)
		}
	}()
	credDir := t.TempDir()
	dsn := requireExecutorDB(t)
	pool := openPool(t, dsn)
	t.Cleanup(pool.Close)
	owner, token := createRecallUser(t, pool, "mixed-abort-"+nextDaemonID(), false)
	root, dumps := t.TempDir(), t.TempDir()
	fixture := []string{"FAKE_CLAUDE_TEST_CREDENTIAL_DIR=" + credDir, "FAKE_CLAUDE_DIR=" + dumps, "FAKE_CLAUDE_TURNS=1", "FAKE_CLAUDE_REQUEST_MODEL=claude-haiku-4-5", "FAKE_CLAUDE_RESPECT_RESUME=1", "FAKE_CLAUDE_PRESERVE_TEST_IMAGES=1", "FAKE_CLAUDE_ABORT_CLEAR=" + clearEcho}
	env := append([]string{"ANTHROPIC_API_KEY=fixture-only", "RAFIKI_PROVIDERS=" + writeAnthropicBaseProviders(t, up.srv.URL), "RAFIKI_EXECUTORS_ENABLED=0", "CLAUDE_BINARY=" + buildFakeClaude(t)}, fixture...)
	if transport == "daraja" {
		env = append(env, "RAFIKI_EXECUTORS_ENABLED=1", "RAFIKI_CONTROL_LISTEN=")
	}
	d := bootDaemonDB(t, nextDaemonID(), env...)
	if transport == "daraja" {
		bin := t.TempDir()
		ck.Require().NoError(os.Symlink(buildFakeClaude(t), filepath.Join(bin, "claude")))
		startLocalExecutorWith(t, d, dsn, root, owner, []string{"--launch", "claude"}, append(fixture, "FAKE_CLAUDE_TEST_UPSTREAM="+up.srv.URL, "PATH="+bin+string(os.PathListSeparator)+os.Getenv("PATH")))
	}
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	client := peerSendClient(d)
	spawn := func(name string) string {
		req := &rafikiv1.SpawnRequest{Name: name, Cwd: root, Kind: protocol.KindClaude, Model: "anthropic/sonnet-latest", NoSession: true}
		if transport == "daraja" {
			req.ExecutorSelector = "machine=compaction-local"
		}
		res, err := client.Spawn(ctx, authorize(token, connect.NewRequest(req)))
		ck.Require().NoError(err)
		return res.Msg.GetChildId()
	}
	sender, target := spawn("recovery-peer"), spawn("recovery-target")
	t.Cleanup(func() { killChildren(t, d.control(t), sender, target) })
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
	live := waitForChildSessionID(t, d.control(t), target, session, 5*time.Second)
	ck.Eq(transport == "daraja", live.GetLabels()["rafiki/executor"] != "", "prove selected launch transport")
	const operator = "operator exact\nsecond line"
	const peer = "peer exact\nsecond line"
	operatorImage := peerSendImage(t)
	peerImage := distinctRecoveryImage(t)

	watermark := eventWatermark(t, d.control(t), target)
	opRow, err := peerSendResponse(ctx, client, token, target, operator, rafikiv1.SendMode_SEND_MODE_STEER, operatorImage)
	ck.Require().NoError(err)
	waitFakeEvent(t, dumps, "operator echo", func(e fakeEvent) bool { return e.Event == "echo" && e.Text == operator })
	var clearRow string
	if clearEcho != "" {
		resp, err := peerSendResponse(ctx, client, token, target, "/clear", rafikiv1.SendMode_SEND_MODE_PROMPT)
		ck.Require().NoError(err)
		clearRow = resp.Msg.GetMessageId()
		ck.Require().NotEq("", clearRow)
		held := waitFakeEvent(t, dumps, "clear read", func(e fakeEvent) bool { return e.Event == "clear_held" && e.Pid == first.Pid })
		ck.NotEq("", held.UUID)
		if clearEcho == "reset" {
			waitForChildSessionID(t, d.control(t), target, session+"-cleared", 5*time.Second)
		}
	}
	peerRow, err := peerSendResponse(ctx, client, credential, target, peer, rafikiv1.SendMode_SEND_MODE_STEER, peerImage)
	ck.Require().NoError(err)
	waitFakeEvent(t, dumps, "peer echo", func(e fakeEvent) bool { return e.Event == "echo" && strings.Contains(e.Text, "peer exact") })
	if clearRow != "" {
		// The peer echo follows the held clear on stdout. Wait for its
		// durable receipt so we do not race parsing the optional clear echo.
		es := d.openEvents(t, childEventsSubject(target), nil, watermark)
		es.waitEvent(t, deliveredEvent(target, peerRow.Msg.GetMessageId()), 5*time.Second)
	}
	if strings.HasPrefix(clearEcho, "exit") {
		close(finish)
		finish = nil
		_, err := client.Kill(ctx, authorize(token, connect.NewRequest(&rafikiv1.KillRequest{ChildId: target})))
		ck.Require().NoError(err)
		waitForChildStatus(t, d.control(t), target, "exited", 5*time.Second)
		assertClaudeClearRetirement(t, pool, target, watermark, clearRow, opRow.Msg.GetMessageId(), peerRow.Msg.GetMessageId(), clearEcho, transport)
		return
	}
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
	if clearRow == "" {
		return
	}
	ck.False(strings.Contains(up.body(1), "/clear"), "no clear-as-model-text")
	assertClaudeClearRetirement(t, pool, target, watermark, clearRow, opRow.Msg.GetMessageId(), peerRow.Msg.GetMessageId(), clearEcho, transport)
	if transport == "daraja" && clearEcho == "echo" {
		replacement := waitFakeEvent(t, dumps, "replacement launched", func(e fakeEvent) bool {
			return e.Event == "launch" && e.Pid != first.Pid && argvValue(e.Argv, "--resume") == session
		})
		ck.NotEq(first.Pid, replacement.Pid, "the diagnosed launch was replaced")
	}
}

func assertClaudeClearRetirement(t *testing.T, pool *pgxpool.Pool, target string, watermark int32, clearRow, opRow, peerRow, mode, transport string) {
	t.Helper()
	ck := assert.NewAborting(t)
	reason := "abort"
	if transport == "local" || strings.HasPrefix(mode, "exit") {
		reason = "child exit"
	} else if transport == "daraja" {
		reason = "retirement during abort"
	}
	rows, err := eventlogdb.New(pool).Read(t.Context(), target, watermark, 100)
	ck.Require().NoError(err)
	diagnostics := 0
	diagnosticOrdinal, exitOrdinal := int32(-1), int32(-1)
	received := make(map[string]int)
	for _, row := range rows {
		if row.Ref != nil {
			continue
		} // only inline errors and receipts are relevant here
		ev, err := row.Decode()
		ck.Require().NoError(err)
		if msg := ev.GetMessageDelivered(); msg != nil {
			received[msg.GetMessageId()]++
		}
		if ev.GetChildExited() != nil {
			exitOrdinal = row.Ordinal
		}
		if failure := ev.GetError(); failure.GetCode() == "claude_clear_outcome_unknown" {
			diagnostics++
			diagnosticOrdinal = row.Ordinal
			ck.Eq("Claude /clear (inbox row "+clearRow+"): execution is unknown after "+reason+". The daemon did not carry it forward as model text; a pending inbox row may still be redelivered.", failure.GetMessage())
		}
	}
	ck.Eq(1, received[opRow], "operator receipt remains exactly once")
	ck.Eq(1, received[peerRow], "peer receipt remains exactly once")
	if mode == "unechoed" || mode == "exit-unechoed" {
		ck.Eq(0, received[clearRow], "no false clear receipt")
	} else {
		ck.Eq(1, received[clearRow], "one real clear receipt")
	}
	if mode == "reset" {
		ck.Eq(0, diagnostics, "no diagnostic after witnessed reset")
	} else {
		ck.Eq(1, diagnostics, "one durable outcome-unknown diagnostic")
		if reason == "child exit" {
			ck.True(diagnosticOrdinal >= 0 && diagnosticOrdinal < exitOrdinal, "diagnostic must precede durable ChildExited")
		}
	}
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
