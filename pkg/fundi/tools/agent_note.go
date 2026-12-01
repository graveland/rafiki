package tools

import (
	"context"
	"errors"
	"fmt"
)

func init() {
	DefaultBlueprint.Register(&AgentNoteBlueprint{})
}

const agentNoteDescription = "Send a short, non-steering note to another agent that shares your owner: a sibling or any agent agent_list with scope=\"owner\" shows you can read, or one of your descendants. It is delivered as an injected message and wakes the agent if it is idle. Use it to coordinate shared resources (\"I am holding migration 027\", \"do not touch .worktrees/integration\"), never to give orders; agent_send steers agents you spawned. The note is refused if the agent has exited, or if your previous note to it has not been delivered yet. Replies come as notes back, not as results."

// AgentNoter is the daemon-side capability behind agent_note. The SENDER is
// the binding this value was built for, never an argument: the tool takes only
// a target and a message. The daemon provides the implementation.
type AgentNoter interface {
	// Note queues a note from the bound sender to childID. It returns once
	// the note is durable; delivery, waking and budget holding are the
	// inbox's job.
	Note(ctx context.Context, childID, message string) error
}

// --- agent_note ---

type AgentNoteBlueprint struct{}

func (AgentNoteBlueprint) Name() string        { return "agent_note" }
func (AgentNoteBlueprint) Description() string { return agentNoteDescription }
func (AgentNoteBlueprint) InputSchema() Schema {
	return agentIDSchema(SchemaProperty{
		Name: "message", Type: "string",
		Description: "The note text, a few sentences at most (4 KiB cap).",
	})
}

func (AgentNoteBlueprint) Execute(context.Context, ToolInput) (ToolResult, error) {
	panic("blueprint: call Materialize first")
}

func (AgentNoteBlueprint) Materialize(opts ToolOpts) (Tool, error) {
	if opts.Notes == nil {
		return nil, nil
	}
	return &agentNoteTool{noter: opts.Notes}, nil
}

type agentNoteTool struct {
	AgentNoteBlueprint
	noter AgentNoter
}

func (t *agentNoteTool) Execute(ctx context.Context, input ToolInput) (ToolResult, error) {
	var params struct {
		Agent   string `json:"agent"`
		Message string `json:"message"`
	}
	if err := input.Unmarshal(&params); err != nil {
		return ToolResult{}, fmt.Errorf("agent_note: invalid input: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return ToolResult{}, err
	}
	// An empty agent would otherwise reach the daemon as a lookup for the empty
	// id. Name the discovery tool instead of just refusing, so the model can
	// recover on its next call rather than guessing.
	if params.Agent == "" {
		return ToolResult{}, errors.New("agent_note: agent is required; use agent_list to find the id")
	}
	if params.Message == "" {
		return ToolResult{}, errors.New("agent_note: message is required")
	}
	if err := t.noter.Note(ctx, params.Agent, params.Message); err != nil {
		return ToolResult{}, fmt.Errorf("agent_note: %w", err)
	}
	return NewTextResult("note sent to " + params.Agent + "\n"), nil
}
