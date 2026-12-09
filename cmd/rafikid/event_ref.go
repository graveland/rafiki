// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/conv"
	"go.graveland.dev/rafiki/pkg/eventconv"
	"go.graveland.dev/rafiki/pkg/eventlog"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
)

func (c *Controller) wireEventReplay(srv *connectapi.Server) {
	srv.SetLineage(c)
	srv.SetEventLog(c.evlog)
}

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
	return renderMessageRef(childID, n, ts, typ)
}

// ResolveMessages loads a page's admitted references once per owning
// conversation, independent of the current head and cache.
func (c *Controller) ResolveMessages(ctx context.Context, childID string, records []eventlog.Record) []connectapi.MessageResolution {
	out := make([]connectapi.MessageResolution, len(records))
	groups := make(map[string][]int)
	for i, rec := range records {
		groups[rec.Ref.ConversationID] = append(groups[rec.Ref.ConversationID], i)
	}
	for id, indexes := range groups {
		if c.convs == nil {
			for _, i := range indexes {
				out[i].Err = errors.New("conversation store unavailable")
			}
			continue
		}
		ids := make([]string, len(indexes))
		for j, i := range indexes {
			ids[j] = records[i].Ref.NodeID
		}
		nodes, failures, err := c.convs.FetchNodes(ctx, id, ids)
		for _, i := range indexes {
			if err != nil {
				out[i].Err = err
				continue
			}
			rec := records[i]
			if rowErr := failures[rec.Ref.NodeID]; rowErr != nil {
				out[i].Err = rowErr
				continue
			}
			out[i].Event, out[i].Err = renderMessageRef(childID, nodes[rec.Ref.NodeID], rec.RefTimestamp, rec.Type)
		}
	}
	return out
}

func renderMessageRef(childID string, n *conv.Node, ts time.Time, typ string) (*rafikiv1.Event, error) {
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
