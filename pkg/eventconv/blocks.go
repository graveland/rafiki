// SPDX-License-Identifier: Apache-2.0

// Package eventconv converts persisted conversation state into the
// rafiki-native event vocabulary. It is deliberately pure: no database, no
// network, no clock, so every conversion rule is testable without a DSN.
package eventconv

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"

	"google.golang.org/protobuf/types/known/timestamppb"

	"go.graveland.dev/rafiki/pkg/calltool"
	"go.graveland.dev/rafiki/pkg/conv"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/msg"
)

// BlocksFromMsg converts a native message's content blocks into proto blocks,
// assigning each a rafiki-local index. The index is the block's source position
// within this message: a block that cannot be named
// is skipped and leaves a gap, so two messages with the same named blocks in the
// same order always carry the same indices.
func BlocksFromMsg(m msg.Message) []*rafikiv1.ContentBlock {
	return blocksFromMsg(m, nil)
}

// blocksFromMsg is BlocksFromMsg with the tool-call times of the node the
// message came from: a tool_result block whose tool_use id has times carries
// them, and one without carries none.
func blocksFromMsg(m msg.Message, toolTimes map[string]conv.ToolTime) []*rafikiv1.ContentBlock {
	out := make([]*rafikiv1.ContentBlock, 0, len(m.Content))
	for i, b := range m.Content {
		cb, ok := protoBlock(b, toolTimes)
		if !ok {
			continue
		}
		cb.Index = int32(i)
		out = append(out, cb)
	}
	return out
}

// protoBlock converts one native block into its proto form, reporting false for
// a kind the proto vocabulary cannot name. An opaque block is converted by its
// declared type when the proto has a field for that type — being kept verbatim
// for a field this model does not carry is not a reason to vanish from a
// transcript — and is skipped only for a type the proto cannot name.
func protoBlock(b msg.Block, toolTimes map[string]conv.ToolTime) (*rafikiv1.ContentBlock, bool) {
	switch t := b.(type) {
	case msg.Text:
		return &rafikiv1.ContentBlock{Block: &rafikiv1.ContentBlock_Text{
			Text: &rafikiv1.TextBlock{Text: t.Text},
		}}, true
	case msg.Thinking:
		return &rafikiv1.ContentBlock{Block: &rafikiv1.ContentBlock_Thinking{
			Thinking: &rafikiv1.ThinkingBlock{Thinking: t.Text, Signature: t.Sig.Value},
		}}, true
	case msg.ToolUse:
		// A tool added after spawn is called through call_tool, and the stored
		// block keeps that name verbatim. History and the live event show the
		// tool the call names, because Unwrap hands back anything it does not
		// unwrap unchanged, so a client never has to know about call_tool.
		name, input, _ := calltool.Unwrap(t.Name, t.Input)
		return &rafikiv1.ContentBlock{Block: &rafikiv1.ContentBlock_ToolUse{
			ToolUse: &rafikiv1.ToolUseBlock{
				Id:        t.ID,
				Name:      name,
				InputJson: inputJSON(input),
			},
		}}, true
	case msg.ToolResult:
		tr := &rafikiv1.ToolResultBlock{
			ToolUseId: t.ToolUseID,
			IsError:   t.IsError,
			Content:   toolResultContent(t.Content),
		}
		applyToolTimes(tr, t.ToolUseID, toolTimes)
		return &rafikiv1.ContentBlock{Block: &rafikiv1.ContentBlock_ToolResult{ToolResult: tr}}, true
	case msg.Image:
		return &rafikiv1.ContentBlock{Block: &rafikiv1.ContentBlock_Image{
			Image: &rafikiv1.ImageBlock{MediaType: t.MediaType, Data: t.Data},
		}}, true
	case msg.Opaque:
		return opaqueBlock(t.Raw, toolTimes)
	default:
		panic(fmt.Sprintf("eventconv: unmapped block %T", b))
	}
}

// opaqueBlock converts a block kept verbatim into its proto form when the proto
// vocabulary can name its declared type, reporting false otherwise. The decoded
// shape is the provider's block JSON, and each type is mapped exactly as the
// typed block of the same kind is.
func opaqueBlock(raw json.RawMessage, toolTimes map[string]conv.ToolTime) (*rafikiv1.ContentBlock, bool) {
	var head struct {
		Type string `json:"type"`
	}
	if err := json.Unmarshal(raw, &head); err != nil {
		return nil, false
	}
	switch head.Type {
	case "text":
		var b struct {
			Text string `json:"text"`
		}
		if err := json.Unmarshal(raw, &b); err != nil {
			return nil, false
		}
		return &rafikiv1.ContentBlock{Block: &rafikiv1.ContentBlock_Text{
			Text: &rafikiv1.TextBlock{Text: b.Text},
		}}, true
	case "thinking":
		var b struct {
			Thinking  string `json:"thinking"`
			Signature string `json:"signature"`
		}
		if err := json.Unmarshal(raw, &b); err != nil {
			return nil, false
		}
		return &rafikiv1.ContentBlock{Block: &rafikiv1.ContentBlock_Thinking{
			Thinking: &rafikiv1.ThinkingBlock{Thinking: b.Thinking, Signature: b.Signature},
		}}, true
	case "tool_use":
		var b struct {
			ID    string          `json:"id"`
			Name  string          `json:"name"`
			Input json.RawMessage `json:"input"`
		}
		if err := json.Unmarshal(raw, &b); err != nil {
			return nil, false
		}
		// The same unwrap the typed arm applies: a block kept verbatim keeps
		// call_tool as its stored name, and a reader is shown the tool the call
		// named whichever form the block arrived in.
		name, input, _ := calltool.Unwrap(b.Name, b.Input)
		return &rafikiv1.ContentBlock{Block: &rafikiv1.ContentBlock_ToolUse{
			ToolUse: &rafikiv1.ToolUseBlock{
				Id:        b.ID,
				Name:      name,
				InputJson: inputJSON(input),
			},
		}}, true
	case "tool_result":
		var b struct {
			ToolUseID string          `json:"tool_use_id"`
			IsError   bool            `json:"is_error"`
			Content   json.RawMessage `json:"content"`
		}
		if err := json.Unmarshal(raw, &b); err != nil {
			return nil, false
		}
		tr := &rafikiv1.ToolResultBlock{
			ToolUseId: b.ToolUseID,
			IsError:   b.IsError,
			Content:   opaqueToolResultContent(b.Content),
		}
		applyToolTimes(tr, b.ToolUseID, toolTimes)
		return &rafikiv1.ContentBlock{Block: &rafikiv1.ContentBlock_ToolResult{ToolResult: tr}}, true
	case "image":
		var b struct {
			Source struct {
				Type      string `json:"type"`
				MediaType string `json:"media_type"`
				Data      string `json:"data"`
			} `json:"source"`
		}
		if err := json.Unmarshal(raw, &b); err != nil {
			return nil, false
		}
		img := &rafikiv1.ImageBlock{}
		if b.Source.Type == "base64" {
			img.MediaType = b.Source.MediaType
			if data, err := base64.StdEncoding.DecodeString(b.Source.Data); err == nil {
				img.Data = data
			}
		}
		return &rafikiv1.ContentBlock{Block: &rafikiv1.ContentBlock_Image{Image: img}}, true
	}
	return nil, false
}

// opaqueToolResultContent maps a verbatim tool result's nested blocks. Only
// text and image have a proto form inside a tool result, matching
// toolResultContent: any other kind is skipped and leaves the gap its source
// position leaves there too. A string content is the API's one-block shorthand
// for a single text block, not an array.
func opaqueToolResultContent(raw json.RawMessage) []*rafikiv1.ContentBlock {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil
	}
	if trimmed[0] == '"' {
		var text string
		if err := json.Unmarshal(trimmed, &text); err != nil {
			return nil
		}
		return []*rafikiv1.ContentBlock{{
			Index: 0,
			Block: &rafikiv1.ContentBlock_Text{Text: &rafikiv1.TextBlock{Text: text}},
		}}
	}
	var raws []json.RawMessage
	if err := json.Unmarshal(trimmed, &raws); err != nil {
		return nil
	}
	out := make([]*rafikiv1.ContentBlock, 0, len(raws))
	for i, raw := range raws {
		cb, ok := opaqueBlock(raw, nil)
		if !ok {
			continue
		}
		switch cb.Block.(type) {
		case *rafikiv1.ContentBlock_Text, *rafikiv1.ContentBlock_Image:
			cb.Index = int32(i)
			out = append(out, cb)
		}
	}
	return out
}

// toolResultContent maps a tool result's nested blocks. Only text and image have
// a proto form inside a tool result, matching the SDK route: any other kind is
// skipped and leaves the gap its source position leaves there too.
func toolResultContent(blocks []msg.Block) []*rafikiv1.ContentBlock {
	out := make([]*rafikiv1.ContentBlock, 0, len(blocks))
	for i, b := range blocks {
		switch t := b.(type) {
		case msg.Text:
			out = append(out, &rafikiv1.ContentBlock{
				Index: int32(i),
				Block: &rafikiv1.ContentBlock_Text{Text: &rafikiv1.TextBlock{Text: t.Text}},
			})
		case msg.Image:
			out = append(out, &rafikiv1.ContentBlock{
				Index: int32(i),
				Block: &rafikiv1.ContentBlock_Image{
					Image: &rafikiv1.ImageBlock{MediaType: t.MediaType, Data: t.Data},
				},
			})
		}
	}
	return out
}

// applyToolTimes copies a tool call's known times onto its result block. A
// member that is not known is left unset, so an older daemon's event and a
// stored row that never recorded a time are distinguishable from a zero time.
func applyToolTimes(tr *rafikiv1.ToolResultBlock, toolUseID string, toolTimes map[string]conv.ToolTime) {
	t, ok := toolTimes[toolUseID]
	if !ok {
		return
	}
	if !t.StartedAt.IsZero() {
		tr.StartedAt = timestamppb.New(t.StartedAt)
	}
	if !t.EndedAt.IsZero() {
		tr.EndedAt = timestamppb.New(t.EndedAt)
	}
}

// inputJSON renders a tool use's arguments as compact JSON text. An absent input
// yields "", and an input that is not valid JSON is passed through verbatim so a
// malformed call still names its arguments.
func inputJSON(raw json.RawMessage) string {
	if len(bytes.TrimSpace(raw)) == 0 {
		return ""
	}
	var buf bytes.Buffer
	if err := json.Compact(&buf, raw); err != nil {
		return string(raw)
	}
	return buf.String()
}

// StopReasonFromString maps a provider's own stop-reason string onto rafiki's
// normalized enum. Anthropic and OpenAI spell the same outcomes differently;
// normalizing once here means no consumer has to know which provider answered.
// An unrecognized value maps to UNSPECIFIED and the caller keeps the raw text.
func StopReasonFromString(s string) rafikiv1.StopReason {
	switch s {
	case "end_turn", "stop":
		return rafikiv1.StopReason_STOP_REASON_END_TURN
	case "max_tokens", "length":
		return rafikiv1.StopReason_STOP_REASON_MAX_TOKENS
	case "tool_use", "tool_calls":
		return rafikiv1.StopReason_STOP_REASON_TOOL_USE
	case "stop_sequence":
		return rafikiv1.StopReason_STOP_REASON_STOP_SEQUENCE
	case "refusal", "content_filter":
		return rafikiv1.StopReason_STOP_REASON_REFUSAL
	default:
		return rafikiv1.StopReason_STOP_REASON_UNSPECIFIED
	}
}
