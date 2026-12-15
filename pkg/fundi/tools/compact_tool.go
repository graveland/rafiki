// SPDX-License-Identifier: Apache-2.0

package tools

import (
	"context"
	"fmt"
)

// CompactService admits a compaction for the child bound by the daemon.
type CompactService interface {
	// Compact returns the admission result. EndTurn is true when the caller's
	// turn must end after this result. Fundi stops the model loop; on the
	// MCP face the flag keeps this old-session result from claiming a notice.
	Compact(ctx context.Context, handover, file, memory string) (text string, endTurn bool, err error)
}

func init() { DefaultBlueprint.Register(&CompactBlueprint{}) }

type CompactBlueprint struct{}

func (CompactBlueprint) Name() string { return "compact" }
func (CompactBlueprint) Description() string {
	return "Replace your working context with a fresh one that starts from your pins and a hand-over you wrote. " +
		"Everything not in the hand-over or your pins is gone from your context (the old transcript stays searchable with recall). " +
		"Write the hand-over as state: what is in flight, what each thing waits on, what comes next, and which memories, files or cursors to read. " +
		"Call it alone: it ends your turn. Your next turn starts without the old prompt cache. " +
		"For Claude, compact requires a Daraja-hosted child with an established capture session. " +
		"A Task subagent call may initially be accepted but is refused after capture drains; only the main conversation can compact."
}
func (CompactBlueprint) InputSchema() Schema {
	return Schema{Type: "object", Properties: []SchemaProperty{
		{Name: "handover", Type: "string", Description: "Hand-over text. Use exactly one of handover, file, or memory."},
		{Name: "file", Type: "string", Description: "Path to the hand-over file, lexically within your workspace on your home executor. Relative paths resolve against that workspace."},
		{Name: "memory", Type: "string", Description: "Path to the hand-over memory."},
	}}
}
func (CompactBlueprint) Execute(context.Context, ToolInput) (ToolResult, error) {
	panic("blueprint: call Materialize first")
}
func (b CompactBlueprint) Materialize(opts ToolOpts) (Tool, error) {
	if opts.Compact == nil {
		return nil, nil
	}
	return &compactTool{CompactBlueprint: b, service: opts.Compact}, nil
}

type compactTool struct {
	CompactBlueprint
	service CompactService
}

func (t *compactTool) Execute(ctx context.Context, in ToolInput) (ToolResult, error) {
	var args struct {
		Handover string `json:"handover"`
		File     string `json:"file"`
		Memory   string `json:"memory"`
	}
	if err := in.Unmarshal(&args); err != nil {
		return ToolResult{}, fmt.Errorf("compact: %w", err)
	}
	sources := 0
	for _, source := range []string{args.Handover, args.File, args.Memory} {
		if source != "" {
			sources++
		}
	}
	if sources != 1 {
		return ToolResult{}, fmt.Errorf("compact: provide exactly one of handover, file, or memory")
	}
	text, endTurn, err := t.service.Compact(ctx, args.Handover, args.File, args.Memory)
	if err != nil {
		return ToolResult{}, err
	}
	return ToolResult{Text: text, EndTurn: endTurn}, nil
}
