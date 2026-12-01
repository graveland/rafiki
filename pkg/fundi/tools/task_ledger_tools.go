// SPDX-License-Identifier: Apache-2.0

package tools

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"go.graveland.dev/rafiki/pkg/recall"
	"go.graveland.dev/rafiki/pkg/tasks"
)

func init() {
	for _, blueprint := range TaskLedgerBlueprints() {
		DefaultBlueprint.Register(blueprint)
	}
}

// TaskLedgerBlueprints is shared by the native registry and the MCP face.
func TaskLedgerBlueprints() []Tool {
	metadata := SchemaProperty{Name: "metadata", Type: "object", Description: "Filter by metadata key=value pairs"}
	limit := SchemaProperty{Name: "limit", Type: "integer", Description: "Maximum number of tasks to return (default 100, maximum 2000)"}
	ref := SchemaProperty{Name: "ref", Type: "string", Description: "Task handle or name"}
	blockers := SchemaProperty{Name: "blocked_by", Type: "array", Items: &Schema{Type: "string"}, Description: "Replacement list of blocker handles or names in the same ledger; empty clears the list"}
	under := SchemaProperty{Name: "under", Type: "string", Description: "Only list ledger scopes under this path, including the path itself"}
	return []Tool{
		taskLedgerBlueprint{"task_frontier", "List the tasks of a ledger that are ready to start: pending, unclaimed, and with every blocker completed. Filter by metadata, e.g. {\"mode\": \"afk\"} to skip tasks that need a live human.", []SchemaProperty{taskLedgerProperty, metadata, limit}, nil},
		taskLedgerBlueprint{"task_claim", "Claim a task before working on it. Fails if another agent claimed it first; take the next one from task_frontier.", []SchemaProperty{taskLedgerProperty, ref}, []string{"ref"}},
		taskLedgerBlueprint{"task_release", "Release a claim and return the task to pending.", []SchemaProperty{taskLedgerProperty, ref}, []string{"ref"}},
		taskLedgerBlueprint{"task_block", "Replace the task's list of blockers in its ledger.", []SchemaProperty{taskLedgerProperty, ref, blockers}, []string{"ref", "blocked_by"}},
		taskLedgerBlueprint{"task_ledgers", "List your task ledgers and their status counts, optionally under a path.", []SchemaProperty{under}, nil},
	}
}

type taskLedgerBlueprint struct {
	name, description string
	properties        []SchemaProperty
	required          []string
}

func (b taskLedgerBlueprint) Name() string        { return b.name }
func (b taskLedgerBlueprint) Description() string { return b.description }
func (b taskLedgerBlueprint) InputSchema() Schema {
	return Schema{Type: "object", Properties: b.properties, Required: b.required}
}
func (taskLedgerBlueprint) Execute(context.Context, ToolInput) (ToolResult, error) {
	panic("blueprint: call Materialize first")
}
func (b taskLedgerBlueprint) Materialize(opts ToolOpts) (Tool, error) {
	return &taskLedgerTool{b, bindTaskTool(opts)}, nil
}

type taskLedgerTool struct {
	taskLedgerBlueprint
	taskToolBinding
}

func (t *taskLedgerTool) Execute(ctx context.Context, input ToolInput) (ToolResult, error) {
	var p struct {
		Ledger    string            `json:"ledger"`
		Ref       string            `json:"ref"`
		Metadata  map[string]string `json:"metadata"`
		Limit     int               `json:"limit"`
		BlockedBy []string          `json:"blocked_by"`
		Under     string            `json:"under"`
	}
	if err := input.Unmarshal(&p); err != nil {
		return ToolResult{}, fmt.Errorf("%s: invalid input: %w", t.Name(), err)
	}
	if err := ctx.Err(); err != nil {
		return ToolResult{}, err
	}
	if t.Name() == "task_ledgers" {
		return t.listLedgers(ctx, p.Under)
	}
	ledger, err := t.ledger(t.Name(), p.Ledger, false)
	if err != nil {
		return ToolResult{}, err
	}
	var rows []tasks.Task
	var row tasks.Task
	switch t.Name() {
	case "task_frontier":
		rows, err = t.store.Frontier(ctx, ledger, p.Metadata, min(p.Limit, tasks.FrontierMaxRows))
	case "task_claim":
		if t.assignee == "" {
			return ToolResult{}, fmt.Errorf("task_claim: needs a child id or authenticated user")
		}
		row, err = t.store.Claim(ctx, ledger, p.Ref, t.assignee)
	case "task_release":
		row, err = t.store.Release(ctx, ledger, p.Ref)
	case "task_block":
		if p.BlockedBy == nil {
			return ToolResult{}, fmt.Errorf("task_block: blocked_by is required; pass an empty list to clear")
		}
		row, err = t.store.SetBlockedBy(ctx, ledger, p.Ref, p.BlockedBy)
		// UUID lookup may distinguish another ledger in the same owner bucket.
		// An ownerless child does not hold that bucket's authority.
		if t.ownerlessScope() != "" && (errors.Is(err, tasks.ErrCrossLedger) || errors.Is(err, tasks.ErrNotFound)) {
			err = tasks.ErrNotFound
		}
	}
	if err != nil {
		return ToolResult{}, fmt.Errorf("%s: %w", t.Name(), err)
	}
	if row.Handle != "" {
		rows = []tasks.Task{row}
	}
	return NewTextResult(tasks.Render(rows, false)), nil
}

func (t *taskLedgerTool) listLedgers(ctx context.Context, under string) (ToolResult, error) {
	if err := t.checkStore(t.Name()); err != nil {
		return ToolResult{}, err
	}
	if under != "" {
		if err := recall.ValidPath(under); err != nil {
			return ToolResult{}, fmt.Errorf("task_ledgers: under: %w", err)
		}
	}
	own := t.ownerlessScope()
	if own != "" {
		if !tasks.ScopeContains(under, own) {
			return NewTextResult("[]"), nil
		}
		under = own
	}
	ledgers, err := t.store.Ledgers(ctx, t.owner, under)
	if err != nil {
		return ToolResult{}, fmt.Errorf("task_ledgers: %w", err)
	}
	type summary struct {
		Scope  string               `json:"scope"`
		Counts map[tasks.Status]int `json:"counts"`
	}
	out := make([]summary, 0, len(ledgers))
	for _, l := range ledgers {
		if own != "" && l.Ledger.Scope != own {
			continue
		}
		out = append(out, summary{l.Ledger.Scope, l.Counts})
	}
	body, err := json.Marshal(out)
	if err != nil {
		return ToolResult{}, err
	}
	return NewTextResult(string(body)), nil
}
