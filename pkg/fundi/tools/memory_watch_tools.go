// SPDX-License-Identifier: Apache-2.0

package tools

import (
	"context"
	"encoding/json"
	"fmt"

	"go.graveland.dev/rafiki/pkg/recall"
)

// WatchBinding is bound by the daemon to one child and its owner.
type WatchBinding interface {
	Add(ctx context.Context, prefix string) error
	Remove(ctx context.Context, prefix string) error
	List(ctx context.Context) ([]string, error)
}

func init() {
	for _, bp := range MemoryWatchBlueprints() {
		DefaultBlueprint.Register(bp)
	}
}

// MemoryWatchBlueprints is shared by the fundi and MCP toolsets.
func MemoryWatchBlueprints() []Tool {
	return []Tool{
		memoryWatchTool{name: "memory_watch", description: "Get notified when anything under a memory path changes. A change by another agent or the user arrives as a memory event in your next turn; your own writes do not notify you. Watches end when you close. A notification is information, not a request: do not write under a path you watch just because it changed, or two watchers can wake each other until their budgets stop them."},
		memoryWatchTool{name: "memory_unwatch", description: "Stop watching a memory path prefix."},
		memoryWatchTool{name: "memory_watches", description: "List the memory path prefixes you are watching."},
	}
}

type memoryWatchTool struct {
	name, description string
	binding           WatchBinding
}

func (b memoryWatchTool) Name() string        { return b.name }
func (b memoryWatchTool) Description() string { return b.description }
func (b memoryWatchTool) InputSchema() Schema {
	if b.name == "memory_watches" {
		return Schema{Type: "object"}
	}
	return Schema{Type: "object", Required: []string{"prefix"}, Properties: []SchemaProperty{
		{Name: "prefix", Type: "string", Description: "Dot-separated memory path prefix."},
	}}
}
func (b memoryWatchTool) Materialize(opts ToolOpts) (Tool, error) {
	if opts.Watches == nil {
		return nil, nil
	}
	b.binding = opts.Watches
	return b, nil
}
func (b memoryWatchTool) Execute(ctx context.Context, input ToolInput) (ToolResult, error) {
	if b.name == "memory_watches" {
		prefixes, err := b.binding.List(ctx)
		if err != nil {
			return ToolResult{}, fmt.Errorf("%s: %w", b.name, err)
		}
		if prefixes == nil {
			prefixes = []string{}
		}
		out, err := json.Marshal(prefixes)
		return NewTextResult(string(out)), err
	}
	var in struct {
		Prefix string `json:"prefix"`
	}
	if err := input.Unmarshal(&in); err != nil {
		return ToolResult{}, fmt.Errorf("%s: invalid input: %w", b.name, err)
	}
	if err := recall.ValidPath(in.Prefix); err != nil {
		return ToolResult{}, fmt.Errorf("%s: %w", b.name, err)
	}
	verb, apply := "Watching", b.binding.Add
	if b.name == "memory_unwatch" {
		verb, apply = "Stopped watching", b.binding.Remove
	}
	if err := apply(ctx, in.Prefix); err != nil {
		return ToolResult{}, fmt.Errorf("%s: %w", b.name, err)
	}
	return NewTextResult(verb + " " + in.Prefix), nil
}
