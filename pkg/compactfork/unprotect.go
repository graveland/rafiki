// SPDX-License-Identifier: Apache-2.0

package compactfork

import (
	"context"
	"fmt"

	"connectrpc.com/connect"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/gen/rafiki/v1/rafikiv1connect"
	"go.graveland.dev/rafiki/pkg/protocol"
)

// Unprotect clears the close protection of a child that a fork replaces, which
// carries the protection on. It runs after the fork exists and before the child
// is stopped: Close would refuse a protected child, and by then it is stopped.
// On an error the caller must leave the child running.
//
// A child that cannot be read counts as unprotected, because Close has the
// last word.
func Unprotect(ctx context.Context, c rafikiv1connect.ControlClient, childID string) error {
	resp, err := c.GetChild(ctx, connect.NewRequest(&rafikiv1.GetChildRequest{ChildId: childID}))
	if err != nil || !protocol.CloseProtected(resp.Msg.GetChild().GetLabels()) {
		return nil
	}
	if _, err := c.SetLabels(ctx, connect.NewRequest(&rafikiv1.SetLabelsRequest{
		ChildId: childID, Remove: []string{protocol.LabelCloseProtection},
	})); err != nil {
		return fmt.Errorf("clear the close protection of %s: %w", childID, err)
	}
	return nil
}
