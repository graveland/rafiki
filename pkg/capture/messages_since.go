// SPDX-License-Identifier: Apache-2.0

package capture

import (
	"context"
	"time"

	"go.graveland.dev/rafiki/pkg/conv"
	"go.graveland.dev/rafiki/pkg/store"
)

// MessagesSince returns the conversation's rows created at or after since:
// the rows one capture turn wrote, read back rather than collected from
// insert results, so a retried or lost-acknowledgement insert still counts.
func (s *CaptureStore) MessagesSince(ctx context.Context, convID string, since time.Time) ([]*conv.Node, error) {
	var out []*conv.Node
	err := retryDB(ctx, "messagesSince", func(ctx context.Context) error {
		var lerr error
		out, lerr = store.NewMessages(s.pool).LoadSince(ctx, convID, since)
		return lerr
	})
	if err != nil {
		return nil, err
	}
	// The live projection needs tree edges for the synthetic clear pair.
	// The ordinary read-back is flat; hydrate only these rare candidates.
	for i, n := range out {
		if n.Origin != conv.OriginClaudeCode || !conv.IsClearBoundary(n) || i+1 == len(out) {
			continue
		}
		pair, _, err := s.convs.FetchNodes(ctx, convID, []string{n.ID, out[i+1].ID})
		if err != nil {
			return nil, err
		}
		if root, child := pair[n.ID], pair[out[i+1].ID]; root != nil && child != nil {
			out[i], out[i+1] = root, child
		}
	}
	return out, nil
}
