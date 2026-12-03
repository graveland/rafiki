// SPDX-License-Identifier: Apache-2.0

package child

import "encoding/json"

func (c *Child) observeWorkerProgress(line []byte) {
	if c.onWorkerProgress != nil && (c.shouldObserveWorkerProgress == nil || c.shouldObserveWorkerProgress(c)) && isWorkerProgress(line) {
		c.onWorkerProgress(c)
	}
}

// isWorkerProgress recognizes positive evidence at stdout ingress. It does
// not count keepalive/status/replay frames or native Task thread output.
func isWorkerProgress(line []byte) bool {
	var f struct {
		Type     string `json:"type"`
		ToolID   string `json:"toolCallId"`
		Parent   string `json:"parent_tool_use_id"`
		PiParent string `json:"parentToolUseId"`
		IsReplay bool   `json:"isReplay"`
		Message  *struct {
			Role    string        `json:"role"`
			Content claudeContent `json:"content"`
		} `json:"message"`
	}
	if json.Unmarshal(line, &f) != nil || f.Parent != "" || f.PiParent != "" || f.IsReplay {
		return false
	}
	switch f.Type {
	// The managed Fundi emitter produces start/end, not incremental
	// tool_execution_update records with a verifiable new-output delta.
	case "tool_execution_start", "tool_execution_end":
		return f.ToolID != ""
	case "assistant", "user", "message_update", "message_end":
		if f.Message == nil {
			return false
		}
		for _, block := range f.Message.Content {
			switch block.Type {
			case "text", "thinking":
				if (f.Type == "assistant" || f.Message.Role == "assistant") && (block.Text != "" || block.Thinking != "") {
					return true
				}
			case "tool_use", "toolCall":
				if block.ID != "" && (f.Type == "assistant" || f.Message.Role == "assistant") {
					return true
				}
			case "tool_result":
				if f.Type == "user" && block.ToolUseID != "" {
					return true
				}
			}
		}
	}
	return false
}
