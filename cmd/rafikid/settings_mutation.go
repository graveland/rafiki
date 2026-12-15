// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"

	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/protocol"
)

// SetChildSettings applies an operator's partial update to childID's
// executor set, secret set and notify policy. See settings_mutation.go's
// real body.
func (c *Controller) SetChildSettings(ctx context.Context, childID string, change protocol.SettingsChange) (protocol.SettingsResult, error) {
	return protocol.SettingsResult{}, &connectapi.ControllerError{Code: protocol.ErrInternal, Message: "settings: not implemented"}
}
