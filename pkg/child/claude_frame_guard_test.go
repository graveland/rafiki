package child

import (
	"bytes"
	"log/slog"
	"os"
	"strings"
	"testing"

	"github.com/multigres/testkit/assert"
)

func frameGuardLogs(t *testing.T) *bytes.Buffer {
	t.Helper()
	// Isolate the process-wide budget so -count and the order of other Claude
	// tests do not affect this test's evidence.
	claudeWarnings.Lock()
	previous := claudeWarnings.seen
	claudeWarnings.seen = nil
	claudeWarnings.Unlock()
	var logs bytes.Buffer
	logger := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelWarn})))
	t.Cleanup(func() {
		slog.SetDefault(logger)
		claudeWarnings.Lock()
		claudeWarnings.seen = previous
		claudeWarnings.Unlock()
	})
	return &logs
}

func TestClaudeFrameGuardRecordedManual(t *testing.T) {
	a := assert.NewAborting(t)
	logs := frameGuardLogs(t)
	data, err := os.ReadFile("testdata/claude/manual-compact-2.1.316.jsonl")
	a.NoError(err)
	c := &Child{ID: "recorded", provider: newClaudeProvider(), sm: NewStateMachine(), idle: make(chan struct{})}
	for _, line := range bytes.Split(bytes.TrimSpace(data), []byte{'\n'}) {
		c.handleFrame(line)
	}
	a.Eq("2.1.316", c.ClaudeCodeVersion())
	a.Eq("", logs.String())
}

func TestClaudeFrameGuardKnownInformationalSubtypes(t *testing.T) {
	a := assert.NewAborting(t)
	logs := frameGuardLogs(t)
	p := ClaudeProvider{}
	var g claudeFrameGuard
	for _, subtype := range []string{"thinking_tokens", "hook_started", "hook_response", "commands_changed"} {
		p.parse([]byte(`{"type":"system","subtype":"`+subtype+`"}`), func(f claudeFrame) { g.observe("test", f) })
	}
	a.Eq("", logs.String())
}

func TestClaudeFrameGuardTripwires(t *testing.T) {
	const start = `{"type":"system","subtype":"status","status":"compacting"}`
	const end = `{"type":"system","subtype":"status","status":null}`
	const result = `{"type":"result","result":"do not log this"}`
	const boundary = `{"type":"system","subtype":"compact_boundary","compact_metadata":{"trigger":"auto"}}`
	for _, tc := range []struct {
		name   string
		frames []string
	}{
		{"missing_compact_boundary", []string{start, end, result}},
		{"missing_compact_boundary", []string{start, result}},
		{"missing_compact_boundary", []string{start, end, start}},
		{"boundary_without_compacting_status", []string{boundary}},
		{"missing_compact_metadata", []string{start, `{"type":"system","subtype":"compact_boundary"}`, result}},
		{"missing_compact_trigger", []string{start, `{"type":"system","subtype":"compact_boundary","compact_metadata":{}}`, result}},
		{"unknown_compact_trigger", []string{start, `{"type":"system","subtype":"compact_boundary","compact_metadata":{"trigger":"do not log this"}}`, result}},
		{"unknown_system_subtype", []string{`{"type":"system","subtype":"do not log this"}`}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := assert.NewAborting(t)
			logs := frameGuardLogs(t)
			const init = `{"type":"system","subtype":"init","claude_code_version":"2.1.316"}`
			for _, id := range []string{"first", "second"} {
				var g claudeFrameGuard
				p := ClaudeProvider{}
				for _, line := range append([]string{init}, tc.frames...) {
					frame := []byte(line)
					a.EqDeep(p.Parse(frame), p.parse(frame, func(f claudeFrame) { g.observe(id, f) }))
				}
			}
			out := logs.String()
			a.Eq(1, strings.Count(out, "level=WARN"))
			a.Eq(1, strings.Count(out, "problem="+tc.name))
			a.Eq(1, strings.Count(out, "child=first claude_code_version=2.1.316"))
			a.Eq(0, strings.Count(out, "do not log this"))
		})
	}
}

func TestClaudeFrameGuardUnknownSubtypeNamesAndDeduplicates(t *testing.T) {
	a := assert.NewAborting(t)
	logs := frameGuardLogs(t)
	for _, version := range []string{"2.1.316", "2.1.317"} {
		var g claudeFrameGuard
		g.version.Store(&version)
		for _, subtype := range []string{"first.shape", "first.shape", "other-shape", "do not log this", "\n", strings.Repeat("x", 65)} {
			g.observe("test", claudeFrame{Type: "system", Subtype: subtype})
		}
	}
	out := logs.String()
	a.Eq(8, strings.Count(out, "level=WARN"))
	a.Eq(2, strings.Count(out, "subtype=first.shape"))
	a.Eq(2, strings.Count(out, "subtype=other-shape"))
	a.Eq(2, strings.Count(out, "subtype=invalid"))
	a.Eq(2, strings.Count(out, "subtype="+strings.Repeat("x", 64)))
	a.Eq(0, strings.Count(out, strings.Repeat("x", 65)))
	a.Eq(0, strings.Count(out, "do not log this"))
}
