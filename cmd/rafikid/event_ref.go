// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/eventconv"
	"go.graveland.dev/rafiki/pkg/eventlog"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
)

var _ connectapi.MessageResolver = (*Controller)(nil)

func (c *Controller) canReferenceEvent(childID string, ev *rafikiv1.Event, ref eventlog.MessageRef) bool {
	if c.convs == nil || ev.GetChildId() != childID || ev.GetTs().CheckValid() != nil {
		return false
	}
	if ev.GetUserMessage().GetMessageId() != "" {
		return false
	}
	if am := ev.GetAssistantMessage(); am != nil && am.CostUsd != nil {
		return false
	}
	return ref.Validate(eventlog.TypeName(ev), ev.Ts.AsTime()) == nil
}

// Resolve implements the StreamEvents reference resolver. The admitted log
// row supplies the owning conversation and node, not the child or its head.
func (c *Controller) Resolve(ctx context.Context, childID string, ref eventlog.MessageRef, ts time.Time, typ string) (*rafikiv1.Event, error) {
	if c.convs == nil {
		return nil, errors.New("conversation store unavailable")
	}
	// Don't serve stale cached content if the backing node was deleted.
	n, err := c.convs.FetchNode(ctx, ref.ConversationID, ref.NodeID)
	if err != nil {
		return nil, err
	}
	if n == nil {
		return nil, errors.New("referenced message is missing")
	}
	ev := eventconv.EventFromNode(childID, n)
	if ev == nil || eventlog.TypeName(ev) != typ {
		return nil, errors.New("referenced node has the wrong event type")
	}
	ev.Ordinal = nil // The replay reader supplies the child event-log ordinal.
	ev.Ts = timestamppb.New(ts)
	return ev, nil
}
