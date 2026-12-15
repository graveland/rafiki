package main

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"log/slog"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/capture"
	"go.graveland.dev/rafiki/pkg/child"
	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/inject"
	"go.graveland.dev/rafiki/pkg/pinsdb"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/server"
)

func countQueuedPinNotices(c *Controller, id string) int {
	c.toolNotices.mu.Lock()
	defer c.toolNotices.mu.Unlock()
	count := 0
	if q := c.toolNotices.children[id]; q != nil {
		for _, entry := range q.entries {
			if entry.kind == inject.KindPins {
				count++
			}
		}
	}
	return count
}

func TestClaudePinBoundaryRecordedThroughCapture(t *testing.T) {
	pool := openTestPool(t)
	h := newCaptureHarness(t)
	c := h.c
	c.pins = pinsdb.New(pool)
	mux, _ := captureMounted(t, c, capture.NewCaptureStore(pool), nil, nil)
	fixture, err := filepath.Abs("../../pkg/child/testdata/claude/manual-compact-2.1.316.jsonl")
	assert.NewAborting(t).NoError(err)
	for _, tc := range []struct {
		name, kind                 string
		stdout, captureFirst, held bool
		want                       int
	}{
		{"recorded_then_summary", protocol.KindClaude, true, false, false, 1},
		{"summary_then_status", protocol.KindClaude, true, true, false, 1},
		{"capture_only", protocol.KindClaude, false, false, false, 1},
		{"fundi", protocol.KindFundi, false, false, false, 0},
		{"daemon_compaction", protocol.KindClaude, false, false, true, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := assert.NewAborting(t)
			var logs bytes.Buffer
			logger := slog.Default()
			slog.SetDefault(slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelWarn})))
			t.Cleanup(func() { slog.SetDefault(logger) })
			id := "c_" + uuid.NewString()
			c.st.Insert(&childstore.Session{ChildID: id, Kind: tc.kind, Status: protocol.StatusIdle})
			runner := &child.Child{ID: id}
			if tc.stdout {
				var err error
				runner, err = child.Spawn(t.Context(), child.SpawnSpec{
					ChildID: id, Cwd: t.TempDir(), PiBinary: "/bin/cat", Argv: []string{fixture}, Provider: child.ClaudeProvider{},
				})
				a.NoError(err)
				t.Cleanup(func() { _, _ = runner.Shutdown(time.Second, time.Second) })
				captureAwait(t, runner.Done())
			}
			c.cm.Add(id, runner)
			t.Cleanup(func() { c.cm.Remove(id) })
			applyStdout := func() {
				for _, tr := range runner.DrainTransitions() {
					if tr.To == protocol.StatusCompacting || tr.From == protocol.StatusCompacting {
						c.handleStatusChange(id, tr.To, tr.From)
					}
				}
			}
			if tc.held {
				c.holdCompaction(id, "test-op")
			}
			if tc.stdout && !tc.captureFirst {
				applyStdout()
				a.Eq(1, countQueuedPinNotices(c, id))
			}
			// The probe's next request did not declare tools. Keep the exact
			// opening, not the transcript or the probe's system prompt.
			request := func(text string, tools bool) {
				r := captureHTTPRequestMessages(t.Context(), id, "", []map[string]any{{
					"role": "user",
					"content": []map[string]string{
						{"type": "text", "text": "<system-reminder>\nTest reminder\n</system-reminder>\n"},
						{"type": "text", "text": text},
					},
				}}, tools)
				w := httptest.NewRecorder()
				mux.ServeHTTP(w, r)
				a.Eq(200, w.Code)
			}
			const summary = "This session is being continued from a previous conversation. A test summary."
			if !tc.stdout || tc.captureFirst {
				// Establish a normal main request before simulating a boundary
				// whose start has not been observed on stdout yet.
				request("A normal first prompt.", true)
				a.Eq(0, countQueuedPinNotices(c, id))
			}
			request(summary, false)
			a.Eq(tc.want, countQueuedPinNotices(c, id))
			if tc.captureFirst {
				applyStdout()
			}
			if tc.held {
				c.releaseCompaction(id)
			}
			request(summary, false)
			a.Eq(tc.want, countQueuedPinNotices(c, id))
			if tc.stdout {
				a.Eq(pinBoundaryPaired, c.claudePinBoundaries[id].signal)
			}
			if tc.name == "recorded_then_summary" || tc.want == 0 {
				a.Eq(0, strings.Count(logs.String(), "Claude Code compaction frame shape"))
			}
		})
	}
}

var pinBoundaryTestVersion atomic.Uint64

func TestClaudePinBoundarySummaryReplayAfterExit(t *testing.T) {
	var logs bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelWarn})))
	t.Cleanup(func() { slog.SetDefault(prev) })
	c := &Controller{st: childstore.New(), pins: pinsdb.New(nil)}
	id := "replay"
	version := fmt.Sprintf("2.1.%d", 80000000+pinBoundaryTestVersion.Add(1))
	c.st.Insert(&childstore.Session{ChildID: id, Kind: protocol.KindClaude, Status: protocol.StatusIdle})
	request := func(summary string) {
		r := server.CapturedMainRequest{Session: id}
		if summary != "" {
			r.Summary = sha256.Sum256([]byte(summary))
		}
		c.compactMu.Lock()
		defer c.compactMu.Unlock()
		c.reconcileClaudePinRequest(r, version)
	}
	const summary = "summary from the prior compaction"
	a := assert.NewAborting(t)
	c.observeClaudePinStatus(id, protocol.StatusCompacting, protocol.StatusIdle)
	c.observeClaudePinStatus(id, protocol.StatusIdle, protocol.StatusCompacting)
	request(summary)
	a.Eq(1, countQueuedPinNotices(c, id))
	request(summary)
	a.Eq(1, countQueuedPinNotices(c, id))

	// Retire the per-launch slot as finishChildExit does.
	c.compactMu.Lock()
	delete(c.claudePinBoundaries, id)
	c.compactMu.Unlock()
	request(summary)
	if got := countQueuedPinNotices(c, id); got != 1 || logs.Len() != 0 {
		t.Fatalf("replay on a new launch: got %d pin notices, want 1; WARN log (want empty): %s", got, logs.String())
	}
	request(summary)
	a.Eq(1, countQueuedPinNotices(c, id))
	a.Eq("", logs.String())

	c.observeClaudePinStatus(id, protocol.StatusCompacting, protocol.StatusIdle)
	request("a different summary on the new launch")
	a.Eq(2, countQueuedPinNotices(c, id))
	c.observeClaudePinStatus(id, protocol.StatusIdle, protocol.StatusCompacting)
	a.Eq(2, countQueuedPinNotices(c, id))
}

func TestClaudePinBoundaryFirstSummaryAfterStart(t *testing.T) {
	for _, tc := range []struct {
		name       string
		firstPlain bool
	}{
		{"summary_is_first_request", false},
		{"plain_first_request", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := assert.NewAborting(t)
			c := &Controller{st: childstore.New(), pins: pinsdb.New(nil)}
			const id = "fresh"
			version := fmt.Sprintf("2.1.%d", 80000000+pinBoundaryTestVersion.Add(1))
			c.st.Insert(&childstore.Session{ChildID: id, Kind: protocol.KindClaude, Status: protocol.StatusIdle})
			request := func(summary [sha256.Size]byte) {
				c.compactMu.Lock()
				defer c.compactMu.Unlock()
				c.reconcileClaudePinRequest(server.CapturedMainRequest{Session: id, Summary: summary}, version)
			}
			if tc.firstPlain {
				request([sha256.Size]byte{})
			}
			c.observeClaudePinStatus(id, protocol.StatusCompacting, protocol.StatusIdle)
			a.Eq(0, countQueuedPinNotices(c, id))
			summary := sha256.Sum256([]byte("a new compaction summary"))
			request(summary)
			a.Eq(1, countQueuedPinNotices(c, id))
			c.observeClaudePinStatus(id, protocol.StatusIdle, protocol.StatusCompacting)
			request(summary)
			a.Eq(1, countQueuedPinNotices(c, id))
		})
	}
}

func TestClaudePinBoundaryStdoutOnlyWarnsOnNextRequest(t *testing.T) {
	a := assert.NewAborting(t)
	var logs bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelWarn})))
	t.Cleanup(func() { slog.SetDefault(prev) })
	c := &Controller{st: childstore.New(), pins: pinsdb.New(nil)}
	id := "isolated"
	// -count repeats tests in the same process, and so does the dedup set.
	version := fmt.Sprintf("2.1.%d", 80000000+pinBoundaryTestVersion.Add(1))
	c.st.Insert(&childstore.Session{ChildID: id, Kind: protocol.KindClaude, Status: protocol.StatusIdle})
	for range 2 {
		c.observeClaudePinStatus(id, protocol.StatusCompacting, protocol.StatusIdle)
		c.observeClaudePinStatus(id, protocol.StatusIdle, protocol.StatusCompacting)
		c.compactMu.Lock()
		c.reconcileClaudePinRequest(server.CapturedMainRequest{Session: id}, version)
		c.compactMu.Unlock()
	}
	a.Eq(2, countQueuedPinNotices(c, id))
	a.Eq(1, strings.Count(logs.String(), "problem=stdout_compaction_end_without_summary"))
	c.compactMu.Lock()
	c.reconcileClaudePinRequest(server.CapturedMainRequest{Session: id, Summary: sha256.Sum256([]byte("a distinct later boundary"))}, version)
	c.compactMu.Unlock()
	a.Eq(3, countQueuedPinNotices(c, id))
	a.Eq(1, strings.Count(logs.String(), "problem=summary_without_stdout_compaction_end"))
}
