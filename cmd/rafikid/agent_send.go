// SPDX-License-Identifier: Apache-2.0

package main

import (
	"fmt"

	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/inbox"
	"go.graveland.dev/rafiki/pkg/inject"
	"go.graveland.dev/rafiki/pkg/protocol"
)

// sendsAsAgent reports whether childID's sends are agent messages: its
// stored row exists, is not a native thread child, and has kind fundi or
// claude. Every other sender keeps the strict-subtree program path.
func (c *Controller) sendsAsAgent(childID string) bool {
	row, ok := c.st.Get(childID)
	return ok && !row.Native && (row.Kind == protocol.KindFundi || row.Kind == protocol.KindClaude)
}

// authorizeAgentSend checks the address before the mode or step sites, so a
// caller cannot distinguish unreadable targets by changing the payload.
func (c *Controller) authorizeAgentSend(senderID, target string, mode inbox.Mode, steps []protocol.SendStep) error {
	if target == "" {
		return &connectapi.ControllerError{Code: protocol.ErrInvalidArgs, Message: "agent id is required"}
	}
	if target == senderID {
		return &connectapi.ControllerError{Code: protocol.ErrInvalidArgs, Message: "an agent cannot send a message to itself"}
	}
	if !c.canReadChild(senderID, target) {
		return &connectapi.ControllerError{Code: protocol.ErrPermissionDenied, Message: fmt.Sprintf(notReadableText, target)}
	}
	if mode == inbox.ModeAbort {
		return &connectapi.ControllerError{Code: protocol.ErrPermissionDenied, Message: "an agent may not abort another agent; send it a message instead"}
	}
	for _, step := range steps {
		if step.Where == protocol.StepSiteChild {
			return &connectapi.ControllerError{Code: protocol.ErrPermissionDenied, Message: "a where=child step runs in the target agent's workspace; an agent may only use where=sender steps"}
		}
	}
	return nil
}

// agentMessageText attributes the exact text, including any step output, to
// the stored sender. Unnamed senders are attributed by id alone.
func (c *Controller) agentMessageText(senderID, text string) (string, error) {
	row, _ := c.st.Get(senderID)
	return inject.Render(inject.KindMessage, noteFragment(row.Name, senderID, text))
}
