// SPDX-License-Identifier: Apache-2.0

package tools

import (
	"context"
	"fmt"
	"strings"
)

func init() { DefaultBlueprint.Register(&NotifyOperatorBlueprint{}) }

// OperatorNotifier tells the operator something on behalf of one agent, bound to
// it by the daemon; nil means the agent may not, by the same rule as Questions.
type OperatorNotifier interface {
	// NotifyOperator answers with where the notice went, as a sentence.
	NotifyOperator(ctx context.Context, title, body string) (string, error)
}

type NotifyOperatorBlueprint struct{}

func (NotifyOperatorBlueprint) Name() string { return "notify_operator" }
func (NotifyOperatorBlueprint) Description() string {
	return "Send the operator a short notification, on their phone and in the open app, about " +
		"something they should know now and need not answer, while your work goes on: what they " +
		"wait for is ready, or something went wrong that you are handling. It interrupts them, " +
		"so never use it for routine progress. Use question_create when you need an answer, and " +
		"agent_result for how your work ended. A tap on it opens this conversation, so the " +
		"detail belongs there. At most five in ten minutes."
}

func (NotifyOperatorBlueprint) InputSchema() Schema {
	return Schema{
		Type: "object",
		Properties: []SchemaProperty{
			{Name: "title", Type: "string", Description: "What happened, on one line of at most 120 characters."},
			{Name: "body", Type: "string", Description: "What else they need to know, markdown, at most 1500 bytes. Omit when the title says it all."},
		},
		Required: []string{"title"},
	}
}

func (NotifyOperatorBlueprint) Execute(context.Context, ToolInput) (ToolResult, error) {
	panic("blueprint: call Materialize first")
}

func (NotifyOperatorBlueprint) Materialize(opts ToolOpts) (Tool, error) {
	if opts.Operator == nil {
		return nil, nil
	}
	return &notifyOperatorTool{operator: opts.Operator}, nil
}

type notifyOperatorTool struct {
	NotifyOperatorBlueprint
	operator OperatorNotifier
}

func (t *notifyOperatorTool) Execute(ctx context.Context, input ToolInput) (ToolResult, error) {
	var params struct {
		Title string `json:"title"`
		Body  string `json:"body,omitempty"`
	}
	if err := input.Unmarshal(&params); err != nil {
		return ToolResult{}, fmt.Errorf("notify_operator: invalid input: %w", err)
	}
	if strings.TrimSpace(params.Title) == "" {
		return ToolResult{}, fmt.Errorf("notify_operator: title is required")
	}
	said, err := t.operator.NotifyOperator(ctx, params.Title, params.Body)
	if err != nil {
		return ToolResult{}, fmt.Errorf("notify_operator: %w", err)
	}
	return NewTextResult(said), nil
}
