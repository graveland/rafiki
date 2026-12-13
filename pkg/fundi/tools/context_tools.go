// SPDX-License-Identifier: Apache-2.0

package tools

import "context"

// ContextService reports usage for the child bound by the daemon.
type ContextService interface {
	Usage(ctx context.Context) (string, error)
}

func init() { DefaultBlueprint.Register(&ContextUsageBlueprint{}) }

type ContextUsageBlueprint struct{}

func (ContextUsageBlueprint) Name() string { return "context_usage" }
func (ContextUsageBlueprint) Description() string {
	return "Report how full your context window is: the prompt size of your last completed model call against the model's window. Says unknown when either is not known."
}
func (ContextUsageBlueprint) InputSchema() Schema { return Schema{Type: "object"} }
func (ContextUsageBlueprint) Execute(context.Context, ToolInput) (ToolResult, error) {
	panic("blueprint: call Materialize first")
}
func (b ContextUsageBlueprint) Materialize(opts ToolOpts) (Tool, error) {
	if opts.Context == nil {
		return nil, nil
	}
	return &contextUsageTool{ContextUsageBlueprint: b, service: opts.Context}, nil
}

type contextUsageTool struct {
	ContextUsageBlueprint
	service ContextService
}

func (t *contextUsageTool) Execute(ctx context.Context, _ ToolInput) (ToolResult, error) {
	text, err := t.service.Usage(ctx)
	return NewTextResult(text), err
}
