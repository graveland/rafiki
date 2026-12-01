package tools

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/multigres/testkit/assert"
)

// anFakeNoter records what the tool layer asked the daemon's AgentNoter to do.
// It enforces nothing: which senders may reach which targets, and what a note
// does to the inbox, live on the daemon side (Controller.Note), not here.
type anFakeNoter struct {
	err error

	notes []struct {
		ChildID string
		Message string
	}
}

func (f *anFakeNoter) Note(_ context.Context, childID, message string) error {
	if f.err != nil {
		return f.err
	}
	f.notes = append(f.notes, struct {
		ChildID string
		Message string
	}{childID, message})
	return nil
}

// anRun materializes just agent_note with n bound, the way the daemon adapter
// binds one, and executes it. It returns the registry's raw (text, error): the
// exact strings the model sees.
func anRun(t *testing.T, n *anFakeNoter, input string) (string, error) {
	t.Helper()
	reg := DefaultBlueprint.MaterializeOnly(ToolOpts{Notes: n}, []string{"agent_note"})
	res, err := reg.Execute(context.Background(), "agent_note", json.RawMessage(input))
	return res.Text, err
}

// TestAgentNotePassesTargetAndMessage: once the input is valid the tool is a
// pass-through, and the success line names the agent so the model can tell
// which call landed.
func TestAgentNotePassesTargetAndMessage(t *testing.T) {
	c := assert.NewCollecting(t)
	n := &anFakeNoter{}
	out, err := anRun(t, n, `{"agent":"c_sibling","message":"holding migration 027"}`)
	c.NoError(err, "agent_note")
	c.Eq("note sent to c_sibling\n", out, "result text")
	c.Len(n.notes, 1, "Note calls")
	c.Eq("c_sibling", n.notes[0].ChildID, "target")
	c.Eq("holding migration 027", n.notes[0].Message, "message")
}

// TestAgentNoteRequiresAgent: an empty target would otherwise reach the daemon
// as a lookup for the empty id. The refusal names agent_list so the model can
// find an id rather than guess one.
func TestAgentNoteRequiresAgent(t *testing.T) {
	c := assert.NewCollecting(t)
	n := &anFakeNoter{}
	_, err := anRun(t, n, `{"message":"x"}`)
	c.EqualError(err, "agent_note: agent is required; use agent_list to find the id")
	c.Empty(n.notes, "a note with no target must not reach Note")
}

// TestAgentNoteRequiresMessage: an empty note is a paid turn that delivers
// nothing.
func TestAgentNoteRequiresMessage(t *testing.T) {
	c := assert.NewCollecting(t)
	n := &anFakeNoter{}
	_, err := anRun(t, n, `{"agent":"c_a"}`)
	c.EqualError(err, "agent_note: message is required")
	c.Empty(n.notes, "an empty message must not reach Note")
}

// TestAgentNoteRefusesInvalidInput: a body that does not decode is reported
// with the tool name, so the model knows which call it malformed.
func TestAgentNoteRefusesInvalidInput(t *testing.T) {
	c := assert.NewCollecting(t)
	_, err := anRun(t, &anFakeNoter{}, `{"agent":`)
	c.Error(err, "malformed input")
	if err != nil {
		c.StrContains(err.Error(), "agent_note: invalid input:", "error prefix")
	}
}

// TestAgentNoteWrapsNoteError: the daemon's refusal (a pending note, an exited
// target) is wrapped with the tool name and its own words intact, so the model
// can act on the reason.
func TestAgentNoteWrapsNoteError(t *testing.T) {
	c := assert.NewCollecting(t)
	n := &anFakeNoter{err: errors.New("note_pending: your previous note has not been delivered yet")}
	_, err := anRun(t, n, `{"agent":"c_a","message":"x"}`)
	c.EqualError(err, "agent_note: note_pending: your previous note has not been delivered yet")
}

// TestAgentNoteDeclinesWithoutNoter: a caller with no note capability (a user
// credential on the MCP face, the standalone fundi process) gets no tool at
// all, rather than one that can only answer "not configured".
func TestAgentNoteDeclinesWithoutNoter(t *testing.T) {
	c := assert.NewCollecting(t)
	tool, err := (AgentNoteBlueprint{}).Materialize(ToolOpts{})
	c.NoError(err, "agent_note: Materialize")
	c.Nil(tool, "agent_note must decline (nil, nil) without Notes")

	// Decline means ABSENT from the registry, not present-and-failing.
	reg := DefaultBlueprint.MaterializeAll(ToolOpts{Cwd: t.TempDir()})
	_, err = reg.Execute(context.Background(), "agent_note", json.RawMessage(`{}`))
	c.Error(err, "agent_note must not be registered without Notes")
	if err != nil {
		c.StrContains(err.Error(), "unknown tool", "absence message")
	}
}

// TestAgentNoteSchemaRequiresBothProperties: the schema's required list is what
// a model reads before calling, so both fields must be there and named.
func TestAgentNoteSchemaRequiresBothProperties(t *testing.T) {
	c := assert.NewCollecting(t)
	schema := AgentNoteBlueprint{}.InputSchema()
	c.EqDeep([]string{"agent", "message"}, schema.Required, "required properties")
	got := make([]string, 0, len(schema.Properties))
	for _, p := range schema.Properties {
		got = append(got, p.Name)
	}
	c.EqDeep([]string{"agent", "message"}, got, "properties")
}
