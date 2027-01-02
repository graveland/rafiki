package fundi

import (
	"bytes"
	"encoding/json"
	"io"
	"strings"
	"testing"

	"go.graveland.dev/rafiki/pkg/child"
	"go.graveland.dev/rafiki/pkg/protocol"

	"github.com/multigres/testkit/assert"
)

type fakeHandler struct {
	prompts, steers []string
	aborts          int
}

func (h *fakeHandler) HandlePrompt(t string) { h.prompts = append(h.prompts, t) }
func (h *fakeHandler) HandleSteer(t string)  { h.steers = append(h.steers, t) }
func (h *fakeHandler) HandleAbort()          { h.aborts++ }
func (h *fakeHandler) State() StateData {
	return StateData{SessionID: "conv-abc", SessionName: "w1", ModelID: "m1", Provider: "anthropic"}
}

func TestGetStateResponseSniffableByDaemon(t *testing.T) {
	c := assert.NewAborting(t)
	in := strings.NewReader(`{"type":"get_state","id":"__bootstrap__"}` + "\n")
	var out bytes.Buffer
	f := NewFrontend(in, &out, &fakeHandler{})
	c.NoError(f.Run())
	line := strings.TrimSpace(out.String())
	// the daemon's real sniffer must extract our session id + model
	md, ok := child.ExtractMetadata([]byte(line))
	c.False(!ok || md.SessionID != "conv-abc" || md.Model != "anthropic/m1", "sniff failed: ok=%v md=%+v line=%s", ok, md, line)
	// and identityProvider must see it as the readiness signal
	c.True((child.IdentityProvider{}).Parse([]byte(line)).FirstResponse, "get_state response did not signal FirstResponse")
}

func TestPromptSteerAbortDispatch(t *testing.T) {
	c := assert.NewAborting(t)
	in := strings.NewReader(
		`{"type":"prompt","message":"do the thing"}` + "\n" +
			`{"type":"steer","message":"also this"}` + "\n" +
			`{"type":"abort"}` + "\n")
	h := &fakeHandler{}
	f := NewFrontend(in, &bytes.Buffer{}, h)
	c.NoError(f.Run())
	if len(h.prompts) != 1 || h.prompts[0] != "do the thing" {
		t.Fatalf("prompts: %v", h.prompts)
	}
	if len(h.steers) != 1 || h.steers[0] != "also this" {
		t.Fatalf("steers: %v", h.steers)
	}
	c.Eq(1, h.aborts, "aborts")
}

func TestEmitMarshalFailureWritesFallbackFrame(t *testing.T) {
	c := assert.NewAborting(t)
	var out bytes.Buffer
	f := NewFrontend(strings.NewReader(""), &out, &fakeHandler{})

	// chan int is not JSON-marshalable, forcing Emit's fallback path.
	f.Emit(struct {
		Ch chan int `json:"ch"`
	}{Ch: make(chan int)})

	line := strings.TrimSpace(out.String())
	c.NotEq("", line, "Emit wrote nothing on marshal failure")
	var resp struct {
		Type  string `json:"type"`
		Error string `json:"error"`
	}
	err := json.Unmarshal([]byte(line), &resp)
	c.NoError(err, "fallback frame is not valid JSON: %v (line=%s)", err, line)
	c.Eq("agent_error", resp.Type, "fallback frame type")
	c.NotEq("", resp.Error, "fallback frame error field is empty")
}

func TestUnknownRequestGetsErrorResponse(t *testing.T) {
	c := assert.NewAborting(t)
	in := strings.NewReader(`{"type":"set_model","id":"7"}` + "\n")
	var out bytes.Buffer
	f := NewFrontend(in, &out, &fakeHandler{})
	_ = f.Run()
	var resp struct {
		Type    string
		Command string
		ID      string
		Success bool
	}
	c.NoError(json.Unmarshal(out.Bytes(), &resp))
	c.False(resp.Type != "response" || resp.Command != "set_model" || resp.ID != "7" || resp.Success, "bad error response: %+v", resp)
}

// idRecorder implements IDHandler as well as Handler, recording which of the
// two pairs Frontend.Run actually called: an entry is "<id>|<text>", and the
// plain methods record an empty id. A handler that never sees the frame id
// cannot ack an inbox row, so this is the seam the durable inbox rests on.
type idRecorder struct {
	prompts []string
	steers  []string
}

func (r *idRecorder) HandlePrompt(text string)       { r.prompts = append(r.prompts, "|"+text) }
func (r *idRecorder) HandleSteer(text string)        { r.steers = append(r.steers, "|"+text) }
func (r *idRecorder) HandlePromptID(id, text string) { r.prompts = append(r.prompts, id+"|"+text) }
func (r *idRecorder) HandleSteerID(id, text string)  { r.steers = append(r.steers, id+"|"+text) }
func (r *idRecorder) HandleAbort()                   {}
func (r *idRecorder) State() StateData               { return StateData{} }

func TestFrontendPassesFrameIDToAnIDHandler(t *testing.T) {
	rec := &idRecorder{}
	in := strings.NewReader(
		`{"type":"prompt","id":"F1","message":"hi"}` + "\n" +
			`{"type":"steer","id":"F2","message":"stop"}` + "\n")
	assert.NewAborting(t).NoError(NewFrontend(in, io.Discard, rec).Run(), "Run")
	if len(rec.prompts) != 1 || rec.prompts[0] != "F1|hi" {
		t.Errorf("prompts = %v, want [F1|hi]", rec.prompts)
	}
	if len(rec.steers) != 1 || rec.steers[0] != "F2|stop" {
		t.Errorf("steers = %v, want [F2|stop]", rec.steers)
	}
}

// TestFrontendFallsBackToThePlainHandler is the other half of the extension:
// a Handler that does not implement IDHandler keeps working untouched, which
// is why the id is an extension rather than a widened Handler.
func TestFrontendFallsBackToThePlainHandler(t *testing.T) {
	h := &fakeHandler{}
	in := strings.NewReader(
		`{"type":"prompt","id":"F1","message":"hi"}` + "\n" +
			`{"type":"steer","id":"F2","message":"stop"}` + "\n")
	assert.NewAborting(t).NoError(NewFrontend(in, io.Discard, h).Run(), "Run")
	if len(h.prompts) != 1 || h.prompts[0] != "hi" {
		t.Errorf("prompts = %v, want [hi]", h.prompts)
	}
	if len(h.steers) != 1 || h.steers[0] != "stop" {
		t.Errorf("steers = %v, want [stop]", h.steers)
	}
}

// An oversized frame must not end the child. This is the failure that killed a
// live conversation: bufio.Scanner returned "token too long", Run returned, the
// daemon's next write hit a broken pipe, and the row behind the frame came back
// to pending — so every resume replayed it and killed the next child too.
//
// The frame is REPORTED (an agent_error frame, which is how the sender learns
// which message was dropped) and SKIPPED, and the prompt after it still runs.
func TestOversizedFrameIsReportedAndSkipped(t *testing.T) {
	c := assert.NewAborting(t)
	oversized := strings.Repeat("a", protocol.MaxFrameBytes+1)
	in := strings.NewReader(
		`{"type":"prompt","id":"F1","message":"` + oversized + `"}` + "\n" +
			`{"type":"prompt","id":"F2","message":"still here"}` + "\n")
	var out bytes.Buffer
	h := &idRecorder{}
	c.NoError(NewFrontend(in, &out, h).Run(), "Run must survive an oversized frame")

	if len(h.prompts) != 1 || h.prompts[0] != "F2|still here" {
		t.Fatalf("prompts = %v, want [F2|still here] -- the frame after the oversized one must run", h.prompts)
	}
	var found bool
	for _, line := range strings.Split(strings.TrimSpace(out.String()), "\n") {
		var f struct {
			Type  string `json:"type"`
			Error string `json:"error"`
		}
		if json.Unmarshal([]byte(line), &f) == nil && f.Type == "agent_error" && f.Error != "" {
			found = true
		}
	}
	if !found {
		t.Fatalf("no agent_error frame reported the dropped message; output:\n%s", out.String())
	}
}

// toolsRecorder implements toolsHandler beside Handler, counting the tool-edit
// frames Frontend.Run dispatches to it.
type toolsRecorder struct {
	fakeHandler
	tools int
}

func (r *toolsRecorder) handleTools() { r.tools++ }

// A {"type":"tools"} frame is an optional extension, like compact: a handler
// that implements it receives the edit, and one that does not gets an
// agent_error rather than silence.
func TestFrontendDispatchesTheToolsFrame(t *testing.T) {
	c := assert.NewAborting(t)
	rec := &toolsRecorder{}
	in := strings.NewReader(`{"type":"tools"}` + "\n")
	c.NoError(NewFrontend(in, io.Discard, rec).Run(), "Run")
	c.Eq(1, rec.tools, "tools frame deliveries")

	var out bytes.Buffer
	c.NoError(NewFrontend(strings.NewReader(`{"type":"tools"}`+"\n"), &out, &fakeHandler{}).Run(), "Run without a tools handler")
	var frame struct {
		Type  string `json:"type"`
		Error string `json:"error"`
	}
	c.Require().NoError(json.Unmarshal(bytes.TrimSpace(out.Bytes()), &frame), "response frame %q", out.String())
	c.Eq("agent_error", frame.Type, "frame type")
	c.Eq("tools: unsupported by this runtime", frame.Error, "frame error")
}
