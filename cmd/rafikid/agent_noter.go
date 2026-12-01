// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"

	"go.graveland.dev/rafiki/pkg/fundi/tools"
)

// agentNoter binds agent_note to one child as SENDER. The note itself is
// Controller.Note, the same method the Connect Note verb runs, so the tool and
// the wire verb share one authorization and one flood guard rather than
// drifting apart.
//
// The sender id is bound at construction, never read from an argument: a
// self id passed as a tool argument is produced by an LLM that can be
// prompt-injected into naming somebody else, and a note that claims to be from
// another agent is worse than no note.
type agentNoter struct {
	c       *Controller
	childID string
}

var _ tools.AgentNoter = (*agentNoter)(nil)

// newAgentNoter binds the noter to one child, the same per-child rule
// newParentReporter follows.
func newAgentNoter(c *Controller, childID string) *agentNoter {
	return &agentNoter{c: c, childID: childID}
}

// Note queues this child's note to targetID. Whether the sender may reach the
// target, whether the target has exited and whether a previous note is still
// undelivered are all decided by Controller.Note.
func (n *agentNoter) Note(ctx context.Context, targetID, message string) error {
	return n.c.Note(ctx, n.childID, targetID, message)
}
