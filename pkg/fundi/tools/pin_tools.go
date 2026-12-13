// SPDX-License-Identifier: Apache-2.0

package tools

import (
	"context"
	"fmt"
	"strings"
)

// PinService manages the calling child's pins. The daemon binds the caller
// at construction; the tool arguments never carry a child identity.
type PinService interface {
	Pin(ctx context.Context, text, memoryPath, why string) (PinResult, error)
	Unpin(ctx context.Context, id string) (string, error)
	List(ctx context.Context) (string, error)
}

type PinResult struct {
	ID   string
	Text string // full tool result, including the ID
}

func init() {
	DefaultBlueprint.Register(&PinBlueprint{})
	DefaultBlueprint.Register(&UnpinBlueprint{})
	DefaultBlueprint.Register(&PinsBlueprint{})
}

type PinBlueprint struct{}

func (PinBlueprint) Name() string { return "pin" }
func (PinBlueprint) Description() string {
	return "Pin text or a memory so it is in your system prompt from your next launch or compaction on, verbatim, and survives every compaction. " +
		"Use it for the operator's exact decisions and standing rules and the handful of identifiers you must not lose. " +
		"A pinned memory is re-read at every launch. Pins you write are shown to you as your own notes, not as operator instructions. Budget: 32 pins, 32 KiB rendered."
}
func (PinBlueprint) InputSchema() Schema {
	return Schema{Type: "object", Properties: []SchemaProperty{
		{Name: "text", Type: "string", Description: "Verbatim text to pin. Omit when using memory."},
		{Name: "memory", Type: "string", Description: "Memory path to pin. Omit when using text."},
		{Name: "why", Type: "string", Description: "Why this pin should survive compaction."},
	}, Required: []string{"why"}}
}
func (PinBlueprint) Execute(context.Context, ToolInput) (ToolResult, error) {
	panic("blueprint: call Materialize first")
}
func (b PinBlueprint) Materialize(opts ToolOpts) (Tool, error) {
	if opts.Pins == nil {
		return nil, nil
	}
	return &pinTool{PinBlueprint: b, service: opts.Pins}, nil
}

type pinTool struct {
	PinBlueprint
	service PinService
}

func (t *pinTool) Execute(ctx context.Context, in ToolInput) (ToolResult, error) {
	var args struct {
		Text   string `json:"text"`
		Memory string `json:"memory"`
		Why    string `json:"why"`
	}
	if err := in.Unmarshal(&args); err != nil {
		return ToolResult{}, fmt.Errorf("pin: %w", err)
	}
	if (args.Text == "") == (args.Memory == "") {
		return ToolResult{}, fmt.Errorf("pin: provide exactly one of text or memory")
	}
	if strings.TrimSpace(args.Why) == "" {
		return ToolResult{}, fmt.Errorf("pin: why is required")
	}
	result, err := t.service.Pin(ctx, args.Text, args.Memory, args.Why)
	if err != nil {
		return ToolResult{}, err
	}
	return NewTextResult(result.Text), nil
}

type UnpinBlueprint struct{}

func (UnpinBlueprint) Name() string { return "unpin" }
func (UnpinBlueprint) Description() string {
	return "Remove a pin by ID. A pin already in your prompt stays there until the prompt is rebuilt."
}
func (UnpinBlueprint) InputSchema() Schema {
	return Schema{Type: "object", Properties: []SchemaProperty{
		{Name: "id", Type: "string", Description: "ID of the pin to remove."},
	}, Required: []string{"id"}}
}
func (UnpinBlueprint) Execute(context.Context, ToolInput) (ToolResult, error) {
	panic("blueprint: call Materialize first")
}
func (b UnpinBlueprint) Materialize(opts ToolOpts) (Tool, error) {
	if opts.Pins == nil {
		return nil, nil
	}
	return &unpinTool{UnpinBlueprint: b, service: opts.Pins}, nil
}

type unpinTool struct {
	UnpinBlueprint
	service PinService
}

func (t *unpinTool) Execute(ctx context.Context, in ToolInput) (ToolResult, error) {
	var args struct {
		ID string `json:"id"`
	}
	if err := in.Unmarshal(&args); err != nil {
		return ToolResult{}, fmt.Errorf("unpin: %w", err)
	}
	if strings.TrimSpace(args.ID) == "" {
		return ToolResult{}, fmt.Errorf("unpin: id is required")
	}
	text, err := t.service.Unpin(ctx, args.ID)
	return NewTextResult(text), err
}

type PinsBlueprint struct{}

func (PinsBlueprint) Name() string { return "pins" }
func (PinsBlueprint) Description() string {
	return "List your active and pending pins, their rendered sizes, and the remaining pin budget."
}
func (PinsBlueprint) InputSchema() Schema { return Schema{Type: "object"} }
func (PinsBlueprint) Execute(context.Context, ToolInput) (ToolResult, error) {
	panic("blueprint: call Materialize first")
}
func (b PinsBlueprint) Materialize(opts ToolOpts) (Tool, error) {
	if opts.Pins == nil {
		return nil, nil
	}
	return &pinsTool{PinsBlueprint: b, service: opts.Pins}, nil
}

type pinsTool struct {
	PinsBlueprint
	service PinService
}

func (t *pinsTool) Execute(ctx context.Context, _ ToolInput) (ToolResult, error) {
	text, err := t.service.List(ctx)
	return NewTextResult(text), err
}
