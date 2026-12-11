// SPDX-License-Identifier: Apache-2.0

package main

import (
	"fmt"
	"strings"

	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/protocol"
)

// secretMarkerPrefix begins every replacement pkg/secrets/scrub writes.
const secretMarkerPrefix = "[secret:"

// refuseSecretInput returns an InvalidArgument refusal when text carries one of
// owner's secret VALUES, and nil when it does not.
//
// A tool whose input is STORED or DELIVERED is where an accidental paste has to
// stop. Scrubbing cannot reach it later: memory is source data that is never
// deleted, and a message delivered to another agent is out of rafiki's hands.
// Rewriting the value to its marker instead of refusing would deliver
// [secret:github.token] to a reader who cannot use it, and the memory row would
// keep the marker as if that were the content. The refusal names the definition
// and field so the model knows which environment variable to refer to, and it
// never names the value: the refusal is itself delivered to a model and stored
// in a tool result.
//
// An empty owner means there is no set to check against (an ownerless lineage,
// a daemon with no secret store), and the input is never refused for it.
func (c *Controller) refuseSecretInput(owner, text string) error {
	if owner == "" || text == "" {
		return nil
	}
	scrubbed := c.scrubOwner(owner)(text)
	if scrubbed == text {
		return nil
	}
	label, ok := secretMarkerAt(text, scrubbed)
	if !ok {
		// The scrubber changed the text without leaving a marker at the change.
		// Refuse anyway: a value was found, and a refusal with no label is
		// still better than letting the value through.
		return &connectapi.ControllerError{
			Code:    protocol.ErrInvalidArgs,
			Message: "this input contains the value of a secret; refer to its environment variable instead of the value",
		}
	}
	return &connectapi.ControllerError{
		Code: protocol.ErrInvalidArgs,
		Message: fmt.Sprintf(
			"this input contains the value of secret %s; refer to its environment variable instead of the value", label),
	}
}

// refuseChildSecretPayload is refuseSecretInput for a child-supplied payload
// that arrives JSON-encoded: a report's message, a result, anything the daemon
// decodes before showing it. The check reads the DECODED text, which is what a
// reader will see; an undecodable payload is checked verbatim. An unknown or
// ownerless child has no set, so nothing is refused for it here and the caller's
// own unknown-child error answers instead.
func (c *Controller) refuseChildSecretPayload(childID, payload string) error {
	owner, ok := c.OwnerUserIDForChild(childID)
	if !ok {
		return nil
	}
	return c.refuseSecretInput(owner, renderJSONPayload(payload))
}

// secretMarkerAt returns the <name>.<field> of the FIRST replacement scrubbing
// made in text.
//
// The first byte that differs is where the first replacement starts, because
// scrubbing copies everything before its first match unchanged. The marker is
// read from THERE rather than from the first marker in the output: a model
// quoting an earlier refusal, or text that already carried a redaction, would
// otherwise name a definition that is not the one it leaked.
func secretMarkerAt(text, scrubbed string) (string, bool) {
	i := 0
	for i < len(text) && i < len(scrubbed) && text[i] == scrubbed[i] {
		i++
	}
	rest := scrubbed[i:]
	if !strings.HasPrefix(rest, secretMarkerPrefix) {
		return "", false
	}
	body := rest[len(secretMarkerPrefix):]
	end := strings.IndexByte(body, ']')
	if end <= 0 {
		return "", false
	}
	return body[:end], true
}
