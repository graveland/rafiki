// Package fundi implements fundi's native direct-API agent runtime: the
// child process that speaks pi's rpc protocol on stdio in place of Claude
// Code.
package fundi

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"

	"go.graveland.dev/rafiki/pkg/llm"
	"go.graveland.dev/rafiki/pkg/protocol"
)

// Frontend speaks pi's rpc protocol over stdio: ndjson frames in (prompt,
// steer, abort, get_state), AgentSessionEvent frames out. It is the only
// writer to out; Emit is safe from any goroutine.
type Frontend struct {
	in      io.Reader
	out     io.Writer
	mu      sync.Mutex
	handler Handler
}

// Handler drives turn execution in response to inbound frames. Implemented by
// the Engine (Task 7); Frontend only dispatches to it.
//
// Run calls these methods synchronously, inline in its reader loop.
// Implementations MUST return promptly: queue the work and drive the actual
// turn (e.g. an LLM call) on their own goroutine. A Handler that blocks for
// the duration of a turn stalls the reader loop, so it can no longer read an
// inbound "abort" or "steer" frame until the call returns — breaking in-band
// abort/steer entirely.
type Handler interface {
	HandlePrompt(text string)
	HandleSteer(text string)
	HandleAbort()
	State() StateData
}

// IDHandler is the durable-inbox extension of Handler: the id is the daemon's
// inbox FRAME id, and a handler implementing this acks it when the message
// enters a turn.
//
// It is an extension rather than a wider Handler because the id is a transport
// concern of whatever queued the message, not part of what an agent runtime
// fundamentally does. A runtime with no inbox behind it — a test, a standalone
// `rafikid fundi` on a terminal — should not thread an empty string through
// every call forever. The type assertion lives in exactly one place: Run
// resolves it once, before its reader loop.
type IDHandler interface {
	Handler
	HandlePromptID(id, text string)
	HandleSteerID(id, text string)
}

// AttachmentHandler is the extension for prompts carrying non-text payloads.
//
// Extension rather than a wider IDHandler for the same reason IDHandler is one:
// a runtime that never sees an attachment should not thread a nil slice through
// every call. Run resolves it once; a handler that does not implement it gets
// the text and the attachments are reported as dropped rather than vanishing.
type AttachmentHandler interface {
	HandlePromptWithAttachments(id, text string, images []llm.UserImage)
	HandleSteerWithAttachments(id, text string, images []llm.UserImage)
}

// StateData feeds the get_state response the daemon sniffs for session id +
// model (internal/child/sniff.go expects data.sessionId and data.model{id,provider}).
type StateData struct {
	SessionID   string
	SessionName string
	ModelID     string
	Provider    string
}

// NewFrontend constructs a Frontend reading inbound ndjson frames from in and
// writing outbound frames to out, dispatching to h.
func NewFrontend(in io.Reader, out io.Writer, h Handler) *Frontend {
	return &Frontend{in: in, out: out, handler: h}
}

// Emit marshals v and writes it as one ndjson line to out. Safe to call
// concurrently from any goroutine; writes are mutex-serialized so lines never
// interleave. A marshal failure is reported as an agent_error frame rather
// than silently dropped.
func (f *Frontend) Emit(v any) {
	b, err := json.Marshal(v)
	if err != nil {
		f.mu.Lock()
		defer f.mu.Unlock()
		if _, werr := fmt.Fprintf(f.out, `{"type":"agent_error","error":%q}`+"\n", err.Error()); werr != nil {
			slog.Warn("agent frontend write failed", "error", werr)
		}
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, err := f.out.Write(b); err != nil {
		slog.Warn("agent frontend write failed", "error", err)
		return
	}
	if _, err := io.WriteString(f.out, "\n"); err != nil {
		slog.Warn("agent frontend newline write failed", "error", err)
	}
}

// stateResponse is the get_state reply shape internal/child/sniff.go parses:
// data.sessionId, data.sessionFile, data.sessionName, data.model{id,provider}.
type stateResponse struct {
	Type    string    `json:"type"`
	Command string    `json:"command"`
	ID      string    `json:"id,omitempty"`
	Success bool      `json:"success"`
	Data    stateData `json:"data"`
}

type stateData struct {
	SessionID   string     `json:"sessionId"`
	SessionFile string     `json:"sessionFile"`
	SessionName string     `json:"sessionName"`
	Model       modelField `json:"model"`
}

type modelField struct {
	ID       string `json:"id"`
	Provider string `json:"provider"`
}

// compactFrame is an already-admitted daemon command, not an inbox prompt.
// The frame id is for correlation; operationID is the durable CAS key.
type compactFrame struct {
	ID             string `json:"id"`
	OperationID    string `json:"operation_id"`
	Message        string `json:"message"`
	HandoverBytes  int32  `json:"handover_bytes"`
	HandoverSource string `json:"handover_source"`
}

type compactHandler interface {
	handleCompact(compactFrame)
}

// toolsHandler is the optional extension for a tool edit: {"type":"tools"} asks
// the engine to apply the operator's current selection between turns.
type toolsHandler interface {
	handleTools()
}

// Run reads ndjson frames from in until EOF, dispatching each to the
// handler, and blocks until stdin is exhausted or a read error occurs.
// Dispatch to the Handler is synchronous and inline, so the Handler contract
// (see Handler) requires prompt returns to keep the reader loop responsive to
// abort/steer frames while a turn is in flight.
//
// A frame larger than protocol.MaxFrameBytes is REPORTED and skipped, never
// fatal: the cap is the daemon's to respect (it refuses an oversized prompt
// before writing), but a runtime that died on one bad line would take the
// conversation down with it — and the row behind the frame would be
// redelivered on resume, killing the next child the same way. Skipping keeps
// the child alive for the next prompt; the agent_error frame is how the
// sender learns which message was dropped and why.
func (f *Frontend) Run() error {
	// Resolved once per connection rather than per frame: the handler is fixed
	// for a Frontend's lifetime, so this is the ONE type assertion IDHandler's
	// doc comment promises.
	idh, isID := f.handler.(IDHandler)
	// Resolved once, beside IDHandler and for the same reason: a type assertion
	// per frame in the reader loop is a cost paid on every message forever.
	ah, _ := f.handler.(AttachmentHandler)
	ch, _ := f.handler.(compactHandler)
	th, _ := f.handler.(toolsHandler)
	fr := protocol.NewFrameReader(f.in, protocol.MaxFrameBytes)
	for {
		line, err := fr.ReadFrame()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if errors.Is(err, protocol.ErrFrameTooLarge) {
			f.Emit(map[string]any{"type": "agent_error", "error": fmt.Sprintf(
				"inbound frame exceeded %d bytes and was discarded; send fewer or smaller attachments",
				protocol.MaxFrameBytes)})
			continue
		}
		if err != nil {
			return err
		}
		var hdr struct {
			Type        string `json:"type"`
			ID          string `json:"id,omitempty"`
			Message     string `json:"message,omitempty"`
			Attachments []struct {
				MediaType string `json:"media_type"`
				Data      []byte `json:"data"`
			} `json:"attachments,omitempty"`
		}
		if err := json.Unmarshal(line, &hdr); err != nil {
			continue // unparseable input is dropped, matching pi's tolerance
		}
		switch hdr.Type {
		case "get_state":
			s := f.handler.State()
			f.Emit(stateResponse{Type: "response", Command: "get_state", ID: hdr.ID, Success: true,
				Data: stateData{SessionID: s.SessionID, SessionFile: "", SessionName: s.SessionName,
					Model: modelField{ID: s.ModelID, Provider: s.Provider}}})
		case "prompt":
			switch {
			case len(hdr.Attachments) > 0 && ah != nil:
				imgs := make([]llm.UserImage, 0, len(hdr.Attachments))
				for _, a := range hdr.Attachments {
					imgs = append(imgs, llm.UserImage{MediaType: a.MediaType, Data: a.Data})
				}
				ah.HandlePromptWithAttachments(hdr.ID, hdr.Message, imgs)
			case isID:
				if len(hdr.Attachments) > 0 {
					// Never silent: the sender was told this was delivered.
					slog.Warn("fundi: runtime cannot take attachments; delivering text only",
						"count", len(hdr.Attachments))
				}
				idh.HandlePromptID(hdr.ID, hdr.Message)
			default:
				f.handler.HandlePrompt(hdr.Message)
			}
		case "steer":
			switch {
			case len(hdr.Attachments) > 0 && ah != nil:
				imgs := make([]llm.UserImage, 0, len(hdr.Attachments))
				for _, a := range hdr.Attachments {
					imgs = append(imgs, llm.UserImage{MediaType: a.MediaType, Data: a.Data})
				}
				ah.HandleSteerWithAttachments(hdr.ID, hdr.Message, imgs)
			case isID:
				if len(hdr.Attachments) > 0 {
					slog.Warn("fundi: runtime cannot take attachments; delivering steer text only",
						"count", len(hdr.Attachments))
				}
				idh.HandleSteerID(hdr.ID, hdr.Message)
			default:
				f.handler.HandleSteer(hdr.Message)
			}
		case "compact":
			if ch == nil {
				f.Emit(map[string]any{"type": "agent_error", "error": "compact: unsupported by this runtime"})
				continue
			}
			var frame compactFrame
			if err := json.Unmarshal(line, &frame); err != nil {
				f.Emit(map[string]any{"type": "agent_error", "error": "compact: malformed frame"})
				continue
			}
			ch.handleCompact(frame)
		case "tools":
			if th == nil {
				f.Emit(map[string]any{"type": "agent_error", "error": "tools: unsupported by this runtime"})
				continue
			}
			th.handleTools()
		case "abort":
			f.handler.HandleAbort()
		default:
			if hdr.ID != "" { // request-shaped: answer so clients don't hang
				f.Emit(map[string]any{"type": "response", "command": hdr.Type,
					"id": hdr.ID, "success": false, "error": "unsupported by rafikid fundi"})
			}
		}
	}
}
