// SPDX-License-Identifier: Apache-2.0

package integration_test

// Exercise queued and synchronously handled commands on the mounted control socket.

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"

	"go.graveland.dev/rafiki/pkg/anthropicreq"
	"go.graveland.dev/rafiki/pkg/capture"
	"go.graveland.dev/rafiki/pkg/eventlogdb"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/gen/rafiki/v1/rafikiv1connect"
	"go.graveland.dev/rafiki/pkg/protocol"

	"github.com/multigres/testkit/assert"
)

// fakePiBin locates the committed fake-pi.sh fixture. Absolute, so the daemon
// subprocess — which inherits the test process's cwd — always resolves it.
func fakePiBin(t *testing.T) string {
	t.Helper()
	p := filepath.Join(repoRoot, "test", "integration", "fake-pi.sh")
	_, err := os.Stat(p)
	assert.NewAborting(t).NoError(err, "fake-pi.sh not found at %s", p)
	return p
}

// waitForChildSessionID polls the live child until its row carries want,
// failing the test at the deadline with the last observed summary or GetChild
// error (a child that died mid-wait reads as NotFound, which is itself the
// symptom worth printing).
func waitForChildSessionID(t *testing.T, client rafikiv1connect.ControlClient, childID, want string, timeout time.Duration) *rafikiv1.ChildSummary {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var last *rafikiv1.ChildSummary
	var lastErr error
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		resp, err := client.GetChild(ctx, connect.NewRequest(&rafikiv1.GetChildRequest{ChildId: childID}))
		cancel()
		if err != nil {
			lastErr = err
		} else {
			last = resp.Msg.GetChild()
			lastErr = nil
			if last.GetSessionId() == want {
				return last
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	if lastErr != nil {
		t.Fatalf("child %s never reported session id %q: GetChild failed: %v", childID, want, lastErr)
	}
	t.Fatalf("child %s never reported session id %q; last = session_id %q, status %q, labels %v",
		childID, want, last.GetSessionId(), last.GetStatus(), last.GetLabels())
	return nil
}

// waitForChildStatus polls the live child until its status reaches want,
// failing the test at the deadline. ListChildren enumerates exited rows too
// (an exited child stays visible so a cockpit can offer resume/close), so a
// child "leaving the live list" is observed here as its status leaving the
// live set for protocol.StatusExited.
func waitForChildStatus(t *testing.T, client rafikiv1connect.ControlClient, childID, want string, timeout time.Duration) *rafikiv1.ChildSummary {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var last *rafikiv1.ChildSummary
	var lastErr error
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		resp, err := client.GetChild(ctx, connect.NewRequest(&rafikiv1.GetChildRequest{ChildId: childID}))
		cancel()
		if err != nil {
			lastErr = err
		} else {
			last = resp.Msg.GetChild()
			lastErr = nil
			if last.GetStatus() == want {
				return last
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	if lastErr != nil {
		t.Fatalf("child %s never reached status %q: GetChild failed: %v", childID, want, lastErr)
	}
	t.Fatalf("child %s never reached status %q; last = status %q, session_id %q, labels %v",
		childID, want, last.GetStatus(), last.GetSessionId(), last.GetLabels())
	return nil
}

// sendHandledSlashPrompt checks the wire contract for a fully handled command.
func sendHandledSlashPrompt(t *testing.T, client rafikiv1connect.ControlClient, childID, text string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	resp, err := client.Send(ctx, connect.NewRequest(&rafikiv1.SendRequest{
		ChildId: childID,
		Mode:    rafikiv1.SendMode_SEND_MODE_PROMPT,
		Blocks: []*rafikiv1.ContentBlock{{
			Block: &rafikiv1.ContentBlock_Text{Text: &rafikiv1.TextBlock{Text: text}},
		}},
	}))
	ck := assert.NewAborting(t)
	ck.NoError(err, "Send(%q)", text)
	ck.Eq(rafikiv1.SendMode_SEND_MODE_PROMPT, resp.Msg.GetEffectiveMode(), "handled command keeps PROMPT mode")
	ck.Eq("", resp.Msg.GetMessageId(), "handled command has no inbox row id")
}

// TestSlashExitKillsTheChild: a `/exit` prompt sent through the Connect Send
// verb ends the child — its status leaves the live set — but the row is NOT
// closed: closed_at stays NULL, so the child is still resumable. Kill and
// Close are different lifecycle events, and /exit must only do the former.
func TestSlashExitKillsTheChild(t *testing.T) {
	t.Parallel()
	ck := assert.NewAborting(t)

	d := bootDaemonDB(t, nextDaemonID(), noRealProviderEnv()...)
	t.Cleanup(func() { os.RemoveAll(d.homeDir) })

	child := d.spawnChild(t)
	client := d.control(t)

	sendHandledSlashPrompt(t, client, child, "/exit")

	waitForChildStatus(t, client, child, string(protocol.StatusExited), 15*time.Second)

	pool := openPool(t, os.Getenv("RAFIKI_TEST_DSN"))
	defer pool.Close()
	assertSlashInboxCount(t, child, "/exit", 0)
	var closedAt *time.Time
	ck.NoError(pool.QueryRow(context.Background(),
		`SELECT closed_at FROM conversations.child WHERE child_id = $1`, child).Scan(&closedAt),
		"read the /exit child's row")
	ck.Nil(closedAt, "a /exit child must stay resumable: closed_at = %v, want NULL", closedAt)
}

// Both daemon spawn paths use the actual captured stdout sequence (the reset's
// input UUID is rewritten to the UUID on the managed stdin message). Nothing
// talks to a provider; the real daemon, executor, Daraja and SDK are unchanged.
func TestSlashClearCapturedReplay(t *testing.T) {
	for _, transport := range []string{"local", "daraja"} {
		t.Run(transport, func(t *testing.T) {
			ck := assert.NewAborting(t)
			dsn := requireExecutorDB(t)
			capturePath := filepath.Join(repoRoot, "pkg/child/testdata/claude/clear_reset.jsonl")
			_, err := os.ReadFile(capturePath) // include the replay in the test cache key
			ck.NoError(err)
			replay := "FAKE_CLAUDE_CLEAR_CAPTURE=" + capturePath
			env := append(noRealProviderEnv(), "RAFIKI_EXECUTORS_ENABLED=0", "CLAUDE_BINARY="+fakePiBin(t), replay)
			root := t.TempDir()
			if transport == "daraja" {
				env = append(env, "RAFIKI_EXECUTORS_ENABLED=1", "RAFIKI_CONTROL_LISTEN=")
			}
			d := bootDaemonDB(t, nextDaemonID(), env...)
			client := d.control(t)
			req := &rafikiv1.SpawnRequest{Cwd: root, Kind: protocol.KindClaude, Model: "anthropic/sonnet-latest", NoSession: true}
			if transport == "daraja" {
				bin := t.TempDir()
				ck.NoError(os.Symlink(fakePiBin(t), filepath.Join(bin, "claude")))
				startLocalExecutorWith(t, d, dsn, root, "", []string{"--launch", "claude"}, append(noRealProviderEnv(), replay, "PATH="+bin+string(os.PathListSeparator)+os.Getenv("PATH")))
				req.ExecutorSelector = "machine=compaction-local"
			}
			ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
			defer cancel()
			spawn, err := client.Spawn(ctx, connect.NewRequest(req))
			ck.NoError(err, "spawn on %s: %s", transport, d.stderr.tail(4000))
			id := spawn.Msg.GetChildId()
			t.Cleanup(func() { killChildren(t, client, id) })
			cs := openCompactionStream(t, d, id)
			waitIdleAfter := func(before int32) {
				idle := agentStatusEvent(id, "idle")
				_, cs.idx = cs.es.waitEventAfter(t, cs.idx, func(ev *rafikiv1.Event) bool {
					return ev.Ordinal != nil && *ev.Ordinal > before && idle(ev)
				}, 10*time.Second)
			}
			before := eventWatermark(t, client, id)
			sendPromptRow(t, client, id, "__clear_capture_first")
			waitIdleAfter(before)
			first := waitForChildSessionID(t, client, id, "e68a8ffe-9ddf-4e60-b752-02c9bfbad3ef", 5*time.Second)
			ck.Eq(transport == "daraja", first.GetLabels()["rafiki/executor"] != "", "prove selected transport")

			pool := openPool(t, dsn)
			defer pool.Close()
			captures := capture.NewCaptureStore(pool)
			conv, err := captures.EnsureConversationByExternalRef(ctx, capture.ConversationRef{OriginEntrypoint: "claude", DrivenBy: "client", ExternalRef: id})
			ck.Require().NoError(err)
			decompose := func(text string) string {
				req, err := anthropicreq.Parse([]byte(`{"model":"claude","messages":[{"role":"user","content":"` + text + `"}]}`))
				ck.Require().NoError(err)
				turn, created, err := captures.InsertTurnIntent(ctx, capture.TurnIntent{ConversationID: conv, PrefixHash: req.PrefixHash(), Protocol: "anthropic"})
				ck.Require().NoError(err)
				head, err := captures.DecomposeRequest(ctx, conv, turn, created, "", req, "")
				ck.Require().NoError(err)
				var kind string
				ck.Require().NoError(pool.QueryRow(ctx, `SELECT coalesce(kind, '') FROM conversations.conversation_message WHERE id=$1`, head).Scan(&kind))
				return kind
			}
			pending := func() bool {
				var marked bool
				ck.Require().NoError(pool.QueryRow(ctx, `SELECT clear_pending FROM conversations.conversation WHERE id=$1`, conv).Scan(&marked))
				return marked
			}
			decompose("prior history")
			for _, mode := range []rafikiv1.SendMode{rafikiv1.SendMode_SEND_MODE_PROMPT, rafikiv1.SendMode_SEND_MODE_STEER} {
				var images []*rafikiv1.ImageBlock
				if mode == rafikiv1.SendMode_SEND_MODE_PROMPT {
					images = append(images, peerSendImage(t))
				}
				ck.Eq(connect.CodeInvalidArgument, connect.CodeOf(peerSend(ctx, client, "", id, "/clear", mode, images...)))
				ck.False(pending(), "refusal cannot mark capture")
			}
			ck.NotEq("clear", decompose("after refused clear"), "no false clear root")
			assertSlashInboxCount(t, id, "/clear", 0)
			before = eventWatermark(t, client, id)
			py, unavailable := findSDKPython(t)
			var row string
			if py == "" {
				t.Logf("Python unavailable: %s", unavailable)
				row = sendPromptRow(t, client, id, "/clear")
			} else {
				proc := exec.CommandContext(ctx, py, "-B", "-c", `
import sys
from rafiki import Client
c = Client(sys.argv[1]); child = sys.argv[2]
row = c.send(child, "/clear")
assert row
assert c.wait([child], timeout=8) == {child: "idle"}
print(row)
`, d.socketPath, id)
				proc.Env = []string{"PYTHONPATH=" + filepath.Join(repoRoot, "sdk/python"), "HOME=" + t.TempDir()}
				out, err := proc.CombinedOutput()
				ck.NoError(err, "Python send/wait: %s", out)
				t.Log("mounted Python send/wait passed")
				row = strings.TrimSpace(string(out))
			}
			waitIdleAfter(before)
			second := waitForChildSessionID(t, client, id, "f81aa1e1-1806-4bcf-a379-212579eb4372", 5*time.Second)
			ck.Eq(first.GetPid(), second.GetPid(), "clear must not replace the process")
			ck.Eq("", second.GetLabels()["rafiki/session-error"])
			ck.True(pending(), "accepted clear marked capture before forwarding")
			ck.Eq("clear", decompose("after witnessed clear"))
			ck.False(pending(), "root write consumes mark")
			read := func(after int32) (statuses, receipts []string) {
				rows, err := eventlogdb.New(pool).Read(ctx, id, after, 100)
				ck.NoError(err)
				for _, r := range rows {
					ev, err := r.Decode()
					ck.NoError(err)
					if s := ev.GetAgentStatus(); s != nil {
						statuses = append(statuses, s.GetState())
					}
					if m := ev.GetMessageDelivered(); m != nil {
						receipts = append(receipts, m.GetMessageId())
					}
				}
				return statuses, receipts
			}
			statuses, receipts := read(before)
			ck.EqDeep([]string{"maintenance", "idle"}, statuses)
			ck.EqDeep([]string{row}, receipts)
			assertSlashInboxCount(t, id, "/clear", 1)
			t.Logf("%s capture produced %v and one receipt", transport, statuses)

			before = eventWatermark(t, client, id)
			sendPromptRow(t, client, id, "__clear_capture_next")
			waitIdleAfter(before)
			statuses, _ = read(before)
			ck.EqDeep([]string{"streaming", "idle"}, statuses, "next captured normal turn")
		})
	}
}

func TestSlashModelRelaunchesWithoutQueuingPrompt(t *testing.T) {
	t.Parallel()
	ck := assert.NewAborting(t)
	d, observations := claudeDeliveryDaemon(t, noRealProviderEnv()...)
	client := d.control(t)
	child := spawnClaudeChild(t, d)
	first := waitFakeEvent(t, observations, "start", func(e fakeEvent) bool { return e.Event == "launch" })

	// Establish a session through a genuine queued prompt and verify it is
	// stored. The relaunch can requeue unfinished input, so match the slash
	// command's own text rather than counting unrelated relaunch rows.
	const prompt = "establish a session"
	sendPromptRow(t, client, child, prompt)
	session := "fake-session-" + strconv.Itoa(first.Pid)
	waitForChildSessionID(t, client, child, session, 15*time.Second)
	assertSlashInboxCount(t, child, prompt, 1)

	const model = "claude-opus-4-6"
	sendHandledSlashPrompt(t, client, child, "/model "+model)
	second := waitFakeEvent(t, observations, "relaunch for /model", func(e fakeEvent) bool {
		return e.Event == "launch" && e.Pid != first.Pid
	})
	ck.Eq(session, argvValue(second.Argv, "--resume"), "the relaunched fake resumes the same session")
	ck.Eq(model, argvValue(second.Argv, "--model"), "the relaunched fake uses the requested model")
	assertSlashInboxCount(t, child, "/model "+model, 0)
}

func assertSlashInboxCount(t *testing.T, child, text string, want int) {
	t.Helper()
	ck := assert.NewAborting(t)
	pool := openPool(t, os.Getenv("RAFIKI_TEST_DSN"))
	defer pool.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var count int
	ck.NoError(pool.QueryRow(ctx,
		`SELECT count(*) FROM conversations.agent_inbox WHERE child_id = $1 AND body = $2`, child, text).Scan(&count),
		"count inbox rows for %s with body %q", child, text)
	ck.Eq(want, count, "inbox rows for body %q", text)
}

// sdkSendAndWaitSlash exercises the installed SDK's public wait API over the
// mounted UDS, with generated response types and the real event stream.
func sdkSendAndWaitSlash(t *testing.T, py string, d *daemon, child, command, activity string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	const driver = `
import sys
from rafiki import Client
from rafiki._gen import control_pb, event_pb
socket, child, command, activity = sys.argv[1:]
c = Client(socket)
before = c.get(child).latest_ordinal
row = c.send(child, command)
assert row, f"{command}: no queued inbox row"
print(f"{command}: queued inbox row {row}", flush=True)
assert c.wait([child], timeout=10) == {child: "idle"}
after = c.get(child).latest_ordinal
assert after > before, (before, after)
request = control_pb.StreamEventsRequest(
    subject=control_pb.EventSubject(child=child),
    tier="EVENT_TIER_DURABLE",
    cursor=control_pb.EventCursor(ordinals={child: before}),
)
statuses = []
for payload in c._conn.stream("StreamEvents", request.to_dict(), read_timeout=5):
    event = event_pb.Event.from_dict(payload)
    assert event.turn_start is None and event.turn_end is None, event
    if event.agent_status is not None:
        statuses.append(event.agent_status.state)
    if event.ordinal == after:
        break
assert statuses == [activity, "idle"], statuses
`
	proc := exec.CommandContext(ctx, py, "-B", "-c", driver, d.socketPath, child, command, activity)
	proc.Env = []string{"PYTHONPATH=" + filepath.Join(repoRoot, "sdk", "python"), "HOME=" + t.TempDir()}
	out, err := proc.CombinedOutput()
	assert.NewAborting(t).NoError(err, "Python send/wait for %s:\n%s", command, out)
}
