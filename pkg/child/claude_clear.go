// SPDX-License-Identifier: Apache-2.0

package child

import "encoding/json"

// A Claude clear is a local command, not an assistant turn. The 2.1.290
// capture reports reset(old, input UUID), init(new), an empty zero-turn result
// (new), then the next turn. Newer Claude also names the input on the result.
// Keep the witness on the stdout reader, never on admission or a timer.
type claudeClearSequence struct {
	input, old, next string
	lastResult       string
}

// observeClaudeClear returns false only for a stale result from the old
// session or an exact replay of the clear completion. Retain the raw frame.
func (c *Child) observeClaudeClear(line []byte, parsed *ParseResult) bool {
	s := &c.claudeClear
	var f struct {
		Type    string `json:"type"`
		Subtype string `json:"subtype"`
		Trigger string `json:"trigger"`
		Session string `json:"session_id"`
		UUID    string `json:"uuid"`

		Input    string  `json:"user_message_uuid"`
		Parent   string  `json:"parent_tool_use_id"`
		NumTurns *int    `json:"num_turns"`
		Result   *string `json:"result"`
		IsError  bool    `json:"is_error"`
	}
	if json.Unmarshal(line, &f) != nil || f.Parent != "" {
		return true
	}
	switch f.Type {
	case "conversation_reset":
		if f.Trigger == "clear" && f.Session != "" && f.Input != "" && c.onClaudeReset(f.Input, f.Session) {
			s.input, s.old, s.next = f.Input, f.Session, ""
		}
	case "system":
		if f.Subtype != "init" || s.old == "" || f.Session == "" || f.Session == s.old {
			return true
		}
		if s.next == "" {
			s.next = f.Session
			parsed.Meta.ClearFrom = s.old
		} else if s.next != f.Session {
			s.input, s.old, s.next = "", "", ""
		}
	case "assistant":
		// Once an assistant starts, an empty result is no longer evidence of
		// this local command. Never let a late result close a maintenance pair.
		s.input, s.old, s.next = "", "", ""
	case "result":
		if s.lastResult != "" && f.UUID == s.lastResult {
			return false
		}
		if s.old == "" {
			return true
		}
		if s.next == "" || f.Session != s.next {
			// After the changed init, an old-session result cannot move the
			// token back or idle the new session. Before init, an old result
			// can still close ordinary work; it grants no new authority.
			// The checked-in captures finish the old turn before reset.
			// There is no old-turn-scoped publisher for a late result:
			// both translators would settle shared state on the child.
			if s.next != "" && f.Session == s.old {
				return false
			}
			return true
		}
		if f.Input != "" && f.Input != s.input {
			return true
		}
		s.input, s.old, s.next = "", "", ""
		if f.Subtype == "success" && !f.IsError && f.NumTurns != nil && *f.NumTurns == 0 && f.Result != nil && *f.Result == "" {
			s.lastResult = f.UUID
			// Emit the complete pair only when the command finished. An exit or
			// abort between reset, init and result never leaves phantom activity.
			parsed.Events = append(parsed.Events, ParsedEvent{Type: "maintenance_start"}, ParsedEvent{Type: "maintenance_end"})
		}
	}
	return true
}
