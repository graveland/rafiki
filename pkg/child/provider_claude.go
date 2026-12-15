package child

import (
	"encoding/base64"
	"encoding/json"
)

// ClaudeProvider implements ProtocolProvider for Claude Code's stream-json stdio
// protocol (claude -p --input-format stream-json --output-format stream-json
// --verbose). It maps claude's system/assistant/user/result objects onto the
// daemon's normalized state-machine vocabulary, and encodes outbound prompts as
// claude stream-json user messages.
//
// ClaudeProvider is the stateless factory value stored in a SpawnSpec; its
// Fresh() yields a per-child *claudeProvider that carries the translation state
// (accumulated messages, pending tool calls, turn flag, model) used by
// BusFrames. The factory's own BusFrames is a no-op — only the per-child
// instance translates.
type ClaudeProvider struct{}

// Fresh returns a per-child stateful translator instance. Each Child gets its
// own so accumulated messages / pending tool calls never leak across children.
func (ClaudeProvider) Fresh() ProtocolProvider { return newClaudeProvider() }

// BootstrapFrame is nil: claude needs no kickoff RPC (unlike pi's get_state
// probe). It is ready for input the instant the process launches.
func (ClaudeProvider) BootstrapFrame() []byte { return nil }

// ReadyOnSpawn is true: an un-prompted `claude -p --input-format stream-json`
// emits NOTHING on stdout (verified: zero bytes with stdin open + no input) —
// the SessionStart hooks, system/init, and the turn all stream only once the
// first user message arrives. So there is no stdout signal that could drive
// spawning→idle; readiness is process-up. claude buffers stdin, so accepting a
// send the moment the process is live is safe (the message is processed, hooks
// and all, once claude reads it). session_id/model are unknown until that first
// turn's init and are synced to the store then (controller monitorChild).
func (ClaudeProvider) ReadyOnSpawn() bool { return true }

// BusFrames on the factory value is a no-op; translation happens on the
// per-child *claudeProvider returned by Fresh(). The real translator is added in
// Task 3.
func (ClaudeProvider) BusFrames(_ []byte, _ int64) [][]byte { return nil }

// claudeFrame is the minimal envelope shared by claude stream-json objects.
type claudeFrame struct {
	Type            string          `json:"type"`
	Subtype         string          `json:"subtype,omitempty"`
	Status          string          `json:"status,omitempty"`
	ClaudeVersion   json.RawMessage `json:"claude_code_version,omitempty"`
	CompactMetadata json.RawMessage `json:"compact_metadata,omitempty"`
	SessionID       string          `json:"session_id,omitempty"`
	Model           string          `json:"model,omitempty"`
	SlashCommands   []string        `json:"slash_commands,omitempty"`
	// UUID and IsReplay mark the acceptance echo of a user message the daemon
	// sent (see replayDeliveryUUID). Every other frame carries neither.
	UUID          string `json:"uuid,omitempty"`
	IsReplay      bool   `json:"isReplay,omitempty"`
	ResetTrigger  string `json:"trigger,omitempty"`
	ResetUserUUID string `json:"user_message_uuid,omitempty"`
	// ParentToolUseID names the Task tool call that produced a subagent frame.
	ParentToolUseID string `json:"parent_tool_use_id,omitempty"`
	// Content is decoded through claudeContent so BOTH wire shapes work: an
	// array (an assistant message, a tool result) and the plain STRING a
	// text-only echo carries. See claudeContent's doc comment.
	Message *struct {
		Content claudeContent `json:"content"`
	} `json:"message,omitempty"`
}

// replayDeliveryUUID reports the delivery uuid a user frame acknowledges, and
// false for every frame that acknowledges nothing: the echo must be marked
// isReplay and carry the uuid back (that is what NAMES the message), and a
// subagent frame belongs to a Task child's own traffic, never to a delivery
// this daemon made.
//
// Whether the uuid is one THIS daemon minted is deliberately not asked here:
// the parser is per-child and stateless, and an unknown uuid (a stale replay
// from a previous launch) is the controller's to drop.
func (f claudeFrame) replayDeliveryUUID() (string, bool) {
	if f.Type != "user" || !f.IsReplay || f.UUID == "" || f.ParentToolUseID != "" {
		return "", false
	}
	return f.UUID, true
}

// Normalizes is true: claude's stdout is its native stream-json, translated to
// pi vocabulary on the bus by the per-child translator. The raw ring is not
// renderable, so rendered reads are served from conversation_message
// (Controller.dbRecent), not from the child process.
func (ClaudeProvider) Normalizes() bool { return true }

// Parse classifies one claude stdout line:
//   - system/init                 → FirstResponse (+ session id, model)
//   - assistant (with content)    → agent_start, then one tool_execution_start
//     per tool_use content block
//   - user (with tool_result)     → one tool_execution_end per tool_result block
//   - user (isReplay)             → one user_replay carrying the echoed uuid —
//     an ACCEPTANCE echo, so it completes no tool call and is not content
//   - system/status               → compaction_start while claude reports
//     "compacting" (re-sent every 30s as a heartbeat), compaction_end once it
//     reports null
//   - result                      → agent_end (+ session id)
func (p ClaudeProvider) Parse(line []byte) ParseResult {
	return p.parse(line, nil)
}

func (ClaudeProvider) parse(line []byte, observe func(claudeFrame)) ParseResult {
	var res ParseResult
	var f claudeFrame
	if err := json.Unmarshal(line, &f); err != nil {
		return res
	}

	if observe != nil {
		observe(f)
	}

	switch f.Type {
	case "system":
		// system/init carries the resolved session id + model. It does NOT drive
		// readiness — claude is silent until prompted, so spawning→idle is
		// process-up (ReadyOnSpawn), fired by the Child on launch. init arrives
		// only with the first turn; FirstResponse here is harmless (the child is
		// already idle) and is kept so a future non-ReadyOnSpawn path still works.
		if f.Subtype == "status" {
			if f.Status == "compacting" {
				res.Events = append(res.Events, ParsedEvent{Type: "compaction_start"})
			} else {
				res.Events = append(res.Events, ParsedEvent{Type: "compaction_end"})
			}
		}
		if f.Subtype == "init" {
			res.FirstResponse = true
			if f.SessionID != "" || f.Model != "" || len(f.SlashCommands) > 0 {
				res.Meta = SnifferMetadata{
					ClaudeInit:    true,
					SessionID:     f.SessionID,
					Model:         f.Model,
					SlashCommands: f.SlashCommands,
				}
				res.HasMeta = true
			}
		}

	case "conversation_reset":
		if f.ResetTrigger == "clear" && f.ResetUserUUID != "" && f.SessionID != "" {
			res.Meta = SnifferMetadata{ClaudeResetSession: f.SessionID, ClaudeResetUUID: f.ResetUserUUID}
			res.HasMeta = true
		}

	case "assistant":
		if f.Message != nil && len(f.Message.Content) > 0 {
			res.Events = append(res.Events, ParsedEvent{Type: "agent_start"})
			for _, blk := range f.Message.Content {
				if blk.Type == "tool_use" {
					res.Events = append(res.Events, ParsedEvent{Type: "tool_execution_start"})
				}
			}
		}

	case "user":
		if uuid, ok := f.replayDeliveryUUID(); ok {
			// claude accepted a message we sent into a turn and echoed it back with
			// the uuid we gave it. The echo is the acknowledgement and nothing
			// else: whatever content it echoes is content we already have (we
			// wrote it), so it must never re-open a turn, complete a tool call or
			// become transcript.
			res.Events = append(res.Events, ParsedEvent{Type: "user_replay", DeliveryUUID: uuid})
			break
		}
		if f.Message != nil {
			for _, blk := range f.Message.Content {
				if blk.Type == "tool_result" {
					res.Events = append(res.Events, ParsedEvent{Type: "tool_execution_end"})
				}
			}
		}

	case "result":
		res.Events = append(res.Events, ParsedEvent{Type: "agent_end"})
		if f.SessionID != "" {
			res.Meta = SnifferMetadata{SessionID: f.SessionID}
			res.HasMeta = true
		}
	}

	return res
}

// EncodeOutbound translates the daemon's normalized outbound frames into claude
// stream-json stdin messages. prompt/steer become a user message; everything
// else (including pi-only frames like set_session_name) is dropped, since claude
// has no equivalent and silently writing them would corrupt the input stream.
//
// A prompt/steer may carry `delivery_uuid`, which is copied to the envelope's
// top-level `uuid`: with --replay-user-messages (claudeargv.ReplayUserMessages)
// claude echoes that uuid back when the message is accepted into a turn, which
// is the delivery acknowledgement. The frame's own `id` is a different thing —
// fundi's runtime consumes it — and is never reused as the uuid, so a child that
// has no delivery uuid still emits exactly the bytes it always did.
func (ClaudeProvider) EncodeOutbound(frame []byte) []byte {
	var in struct {
		Type string `json:"type"`
		// DeliveryUUID names this message for the acknowledgement; absent for
		// frames no one acknowledges (a coalesced notification, an abort).
		DeliveryUUID string `json:"delivery_uuid,omitempty"`
		Message      string `json:"message"`
		Attachments  []struct {
			MediaType string `json:"media_type"`
			Data      []byte `json:"data"`
		} `json:"attachments"`
	}
	if err := json.Unmarshal(frame, &in); err != nil {
		return nil
	}
	switch in.Type {
	case "prompt", "steer":
		// claude -p --input-format stream-json accepts a user message with the
		// Anthropic message shape. String content is accepted (confirmed in
		// Task 0 Step 3.7), so a text-only prompt keeps that form; a prompt
		// carrying images needs the block array, images first to match
		// llm.UserContent.
		env := struct {
			Type    string `json:"type"`
			UUID    string `json:"uuid,omitempty"`
			Message struct {
				Role    string `json:"role"`
				Content any    `json:"content"`
			} `json:"message"`
		}{Type: "user", UUID: in.DeliveryUUID}
		env.Message.Role = "user"
		env.Message.Content = in.Message
		if len(in.Attachments) > 0 {
			type source struct {
				Type      string `json:"type"`
				MediaType string `json:"media_type"`
				Data      string `json:"data"`
			}
			type block struct {
				Type   string  `json:"type"`
				Text   string  `json:"text,omitempty"`
				Source *source `json:"source,omitempty"`
			}
			blocks := make([]block, 0, len(in.Attachments)+1)
			for _, a := range in.Attachments {
				blocks = append(blocks, block{Type: "image", Source: &source{
					Type: "base64", MediaType: a.MediaType, Data: base64.StdEncoding.EncodeToString(a.Data),
				}})
			}
			if in.Message != "" {
				blocks = append(blocks, block{Type: "text", Text: in.Message})
			}
			env.Message.Content = blocks
		}
		out, err := json.Marshal(env)
		if err != nil {
			return nil
		}
		return out
	default:
		return nil
	}
}

// OutboundEcho returns the user-message echo frames for a prompt/steer, without
// recording state. This stateless template is never the live per-child provider
// (Fresh returns a *claudeProvider whose OutboundEcho override also records the
// message for agent_end); it exists so a bare ClaudeProvider satisfies
// ProtocolProvider.
func (ClaudeProvider) OutboundEcho(frame []byte, ts int64) [][]byte {
	_, frames, _ := claudeUserEcho(frame, ts)
	return frames
}
