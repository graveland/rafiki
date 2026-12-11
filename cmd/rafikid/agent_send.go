// SPDX-License-Identifier: Apache-2.0

package main

import (
	"fmt"
	"strings"
	"unicode"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/inbox"
	"go.graveland.dev/rafiki/pkg/inject"
	"go.graveland.dev/rafiki/pkg/protocol"
)

// sendSenderSnapshot reads the one stored observation used to select the
// send authority path; the test override can hold an observation across a
// resume replacement without changing any other store read.
func (c *Controller) sendSenderSnapshot(id string) (childstore.Snapshot, bool) {
	if c.sendSenderLookup != nil {
		return c.sendSenderLookup(id)
	}
	return c.st.Get(id)
}

// classifySendSender chooses authority from one observed row. A missing row
// (including the gap during replacement) must never allow program sends,
// even if the later target authorization would see the replacement.
func classifySendSender(row childstore.Snapshot, found bool) (asAgent bool, err error) {
	if found && !row.Native {
		switch row.Kind {
		case protocol.KindFundi, protocol.KindClaude:
			return true, nil
		case protocol.KindScript:
			return false, nil
		}
	}
	return false, &connectapi.ControllerError{Code: protocol.ErrPermissionDenied, Message: "sender is not a registered agent or script"}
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

// agentMessageText uses the stored sender in the header. The untrusted text,
// including any step output, is copied apart from continuation indentation.
// The plain-text frame is not proof of origin to a recipient.
//
// The sender's secret values are refused here, before the header is added and
// before the message is accepted: a delivered message cannot be recalled, so a
// pasted value is refused while the model can still refer to its environment
// variable instead. The owner comes from the STORED sender row, so an ownerless
// lineage is never refused for a set it does not have.
//
// Scope: only an AGENT message is checked. A registered script's send is a
// plain steer to a descendant, and a script is not a model repeating a value it
// was handed in a prompt; it can read its own environment deliberately, which
// the design's threat model already places out of scope.
func (c *Controller) agentMessageText(senderID, text string) (string, error) {
	owner, _ := c.OwnerUserIDForChild(senderID)
	if err := c.refuseSecretInput(owner, text); err != nil {
		return "", err
	}
	row, _ := c.st.Get(senderID)
	return renderAgentMessage(senderID, row.Name, text)
}

func renderAgentMessage(senderID, name, text string) (string, error) {
	// Put the credential-bound ID first, outside the untrusted display name.
	header := "from " + senderID
	if name != "" {
		header += ` ("` + agentHeaderName(name) + `")`
	}
	return inject.Render(inject.KindMessage, indentContinuationLines(header+": "+text))
}

// agentHeaderName keeps ordinary names readable but encodes anything that could
// be a header delimiter, markup or invisible control. Encode the backslash
// itself too, so a literal escape spelling cannot collide with an encoded rune.
func agentHeaderName(name string) string {
	var b strings.Builder
	runes := []rune(name)
	for i, r := range runes {
		switch {
		case isHeaderWord(r), r == ' ', r == '-', r == '.':
			b.WriteRune(r)
		case r == '_' && i > 0 && i+1 < len(runes) &&
			isHeaderWord(runes[i-1]) && isHeaderWord(runes[i+1]): // no intraword Markdown emphasis
			b.WriteRune(r)
		case r <= 0xffff:
			fmt.Fprintf(&b, `\u%04X`, r)
		default:
			fmt.Fprintf(&b, `\U%08X`, r)
		}
	}
	return b.String()
}

func isHeaderWord(r rune) bool {
	// Modifier letters include punctuation lookalikes (e.g. U+02D0, ː).
	return (unicode.IsLetter(r) && !unicode.Is(unicode.Lm, r)) || unicode.IsNumber(r)
}

// indentContinuationLines adds two spaces after LF, CRLF, or CR,
// leaving each terminator exactly as it was written. The indentation
// is written only when a continuation actually follows, so a fragment never
// ends in whitespace that the sender did not type.
func indentContinuationLines(s string) string {
	var b strings.Builder
	b.Grow(len(s) + 16)
	for i := 0; i < len(s); i++ {
		c := s[i]
		b.WriteByte(c)
		if i+1 >= len(s) {
			break
		}
		switch c {
		case '\n':
			b.WriteString("  ")
		case '\r':
			// A CRLF's LF writes the indent for that line; a lone CR is its own
			// line terminator and must be treated the same way.
			if s[i+1] != '\n' {
				b.WriteString("  ")
			}
		}
	}
	return b.String()
}
