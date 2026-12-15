// SPDX-License-Identifier: Apache-2.0

package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/child"
	"go.graveland.dev/rafiki/pkg/inbox"
	"go.graveland.dev/rafiki/pkg/inject"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/server"
)

func TestClaudeClearWhileTurnEndIsGated(t *testing.T) {
	for _, tc := range []struct {
		name, release, delivery string
		failAdoption            bool
	}{
		{name: "capture-report"},
		{name: "capture-failure-and-delivery-failure", release: "failure", delivery: "failure"},
		{name: "unwired-capture-and-delivered-notice", release: "unwired", delivery: "success"},
		{name: "adoption-write-fails", failAdoption: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			testClaudeClearWhileTurnEndIsGated(t, tc.release, tc.delivery, tc.failAdoption)
		})
	}
}

func testClaudeClearWhileTurnEndIsGated(t *testing.T, release, delivery string, failAdoption bool) {
	t.Helper()
	a := assert.NewAborting(t)
	f, id := usageFixture(t)
	c := f.ctrl
	c.contextWarning = 0.8
	const oldID, newID = "claude-before-clear", "claude-after-clear"
	dir := t.TempDir()
	binary := filepath.Join(dir, "claude.sh")
	// The three reads are test barriers. The child uses the real Claude
	// translator, gate and callbacks; only Claude's stdin/stdout is scripted.
	a.NoError(os.WriteFile(binary, []byte(`read -r prompt || exit 0
printf '%s\n' '{"type":"system","subtype":"init","session_id":"`+oldID+`"}' \
  '{"type":"assistant","message":{"id":"msg_old","content":[{"type":"text","text":"old"}],"usage":{"input_tokens":55,"cache_read_input_tokens":30}}}' \
  '{"type":"result","subtype":"success","session_id":"`+oldID+`"}'
read -r clear || exit 0
printf '%s\n' '{"type":"conversation_reset","trigger":"clear","session_id":"`+oldID+`"}' \
  '{"type":"system","subtype":"init","session_id":"`+newID+`"}' \
  '{"type":"result","subtype":"success","session_id":"`+newID+`"}'
read -r prompt || exit 0
printf '%s\n' '{"type":"assistant","message":{"id":"msg_new","content":[{"type":"text","text":"new"}],"usage":{"input_tokens":60,"cache_read_input_tokens":30}}}' \
  '{"type":"result","subtype":"success","session_id":"`+newID+`"}'
read -r done
`), 0o600))

	metas := make(chan string, 8)
	spec := child.SpawnSpec{ChildID: id, Cwd: dir, PiBinary: "/bin/sh", Argv: []string{binary}, Provider: child.ClaudeProvider{}}
	c.installChildHooks(&spec, protocol.KindClaude)
	onMeta := spec.OnMeta
	spec.OnMeta = func(md child.SnifferMetadata) {
		onMeta(md)
		metas <- md.SessionID
	}
	ch, err := child.Spawn(t.Context(), spec)
	a.NoError(err)
	t.Cleanup(func() {
		c.cm.Remove(id)
		_, _ = ch.Shutdown(time.Second, time.Second)
	})
	c.cm.Add(id, ch)
	awaitMeta := func(want string) {
		t.Helper()
		select {
		case got := <-metas:
			a.Eq(want, got)
		case <-time.After(5 * time.Second):
			t.Fatalf("no Claude metadata for %s", want)
		}
	}
	readRow := func() (sid string, warned bool) {
		a.NoError(f.pool.QueryRow(t.Context(), `SELECT session_id,context_warned FROM conversations.child WHERE child_id=$1`, id).Scan(&sid, &warned))
		return
	}
	turnCount := func() int {
		var n int
		a.NoError(f.pool.QueryRow(t.Context(), `SELECT count(*) FROM conversations.event_log WHERE child_id=$1 AND type='turn_end'`, id).Scan(&n))
		return n
	}
	nextTool := func() string {
		text, finish := c.toolNoticesFor(id)(t.Context(), 2048)
		if finish != nil {
			finish(true)
		}
		return text
	}
	c.queueToolNotice(id, inject.KindPins, "pin-before")
	a.NoError(ch.Send([]byte(`{"type":"prompt","message":"old prompt"}`)))
	awaitMeta(oldID) // init
	awaitMeta(oldID) // result: TurnEnd has run through emitNative
	a.Eq(0, turnCount(), "the old TurnEnd must be held by the real gate")
	handled, err := c.handleSlashCommand(t.Context(), inbox.Inbound{ChildID: id, Mode: inbox.ModePrompt, Text: "/clear"})
	a.NoError(err)
	a.False(handled)
	if failAdoption {
		// The old durable bit is clear: even if the reset write fails, neither
		// the released old sample nor a new sample may claim its dedup cycle.
		_, err := f.pool.Exec(t.Context(), `ALTER TABLE conversations.child ADD CHECK (session_id <> 'claude-after-clear')`)
		a.NoError(err)
	}
	var settle func(bool)
	if delivery != "" {
		// Stand in for a previously rendered MCP response. The real queue
		// owns this reservation until the success/failure callback settles it.
		c.queueToolNotice(id, inject.KindContextUsage, "already in flight")
		text, finish := c.toolNoticesFor(id)(t.Context(), 2048)
		a.StrContains(text, "already in flight")
		a.StrContains(text, "pin-before")
		a.True(finish != nil)
		settle = finish
		// Unblock adoption even if an assertion below aborts the test.
		defer settle(false)
	}
	a.NoError(ch.Send([]byte(`{"type":"prompt","message":"/clear"}`)))
	if settle != nil {
		// Observe the real queue reset while the reservation is still owned.
		// Seeing that mark is a barrier, not a sleep-based ordering assumption.
		deadline := time.NewTimer(5 * time.Second)
		defer deadline.Stop()
		tick := time.NewTicker(time.Millisecond)
		defer tick.Stop()
		for {
			c.toolNotices.mu.Lock()
			q := c.toolNotices.children[id]
			reset := q != nil && q.dropContextBefore > 0
			c.toolNotices.mu.Unlock()
			if reset {
				break
			}
			select {
			case <-tick.C:
			case <-deadline.C:
				t.Fatal("adoption did not fence the in-flight notice")
			}
		}
		sid, _ := readRow()
		a.Eq(oldID, sid, "adoption must wait for the notice outcome")
		settle(delivery == "success")
	}
	awaitMeta(newID) // init: must adopt before the gate releases
	awaitMeta(newID) // empty clear result
	sid, warned := readRow()
	wantDurableID := newID
	if failAdoption {
		wantDurableID = oldID
	}
	a.Eq(wantDurableID, sid)
	a.Eq(newID, mustSnapshot(t, c, id).SessionID)
	a.False(warned)
	a.Eq(0, turnCount())
	c.queueToolNotice(id, inject.KindPins, "pin-after")
	queueNewTurn := func() {
		a.NoError(ch.Send([]byte(`{"type":"prompt","message":"new prompt"}`)))
		awaitMeta(newID)
	}
	if release == "" {
		// The new-root turn can also finish before either capture reports.
		// Reporting the old message must release only the old prefix.
		queueNewTurn()
		a.Eq(0, turnCount())
	}
	switch release {
	case "failure":
		c.CaptureReported(server.CaptureReport{Session: id, Err: "capture failed"})
	case "unwired":
		c.cm.Remove(id)
		c.CaptureReported(server.CaptureReport{Session: id, ResponseMessageID: "msg_old"})
		a.Eq(0, turnCount(), "no registered gate for this report")
		// Without capture wiring, exit drains the real gate's held events.
		_, err := ch.Shutdown(time.Second, time.Second)
		a.NoError(err)
		<-ch.Done()
	default:
		c.CaptureReported(server.CaptureReport{Session: id, ResponseMessageID: "msg_old"})
	}
	a.Eq(2, turnCount(), "both held TurnEnds must still be appended")
	_, warned = readRow()
	if warned {
		t.Error("delayed old TurnEnd re-set durable dedup")
	}
	text := nextTool()
	if strings.Contains(text, "Your context is") {
		t.Errorf("delayed old TurnEnd requeued a warning: %s", text)
	}
	a.False(strings.Contains(text, "already in flight"))
	a.StrContains(text, "pin-after")
	if delivery == "success" {
		a.False(strings.Contains(text, "pin-before"), "delivered pin must not replay")
	} else {
		a.True(strings.Index(text, "pin-before") >= 0 && strings.Index(text, "pin-before") < strings.Index(text, "pin-after"), "pins out of order: %s", text)
	}
	if release == "unwired" {
		return
	}
	if release != "" {
		queueNewTurn()
	}
	c.CaptureReported(server.CaptureReport{Session: id, ResponseMessageID: "msg_new"})
	a.Eq(3, turnCount())
	text = nextTool()
	if failAdoption {
		_, warned = readRow()
		a.False(warned, "new sample must not write against the old durable session")
		a.Eq("", text)
	} else if !strings.Contains(text, "Your context is 90.0% full") {
		t.Errorf("new root could not warn: %s", text)
	}
	a.Eq("", nextTool())
}
