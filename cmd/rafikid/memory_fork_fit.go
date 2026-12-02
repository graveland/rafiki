// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/eventlog"
	"go.graveland.dev/rafiki/pkg/protocol"
)

type memoryForkFitKey struct{}

var errMemoryForkOverflow = errors.New("destination memory does not fit the fork")

type memoryForkFit struct{ history, window int64 }

// forkMemoryFitContext runs only after the fork source was authorized. Event
// ordinals do not identify conversation nodes; a non-tip fork has no usage
// witness in this event log and deliberately retains fail-open behavior.
func (c *Controller) forkMemoryFitContext(ctx context.Context, req protocol.SpawnRequest, source string) context.Context {
	if c.pool == nil || source == "" || req.ForkFrom == nil || req.ForkFrom.Cursor != "" {
		return ctx
	}
	window, _, known := c.ContextWindow(req.Model)
	if !known || window <= 0 {
		return ctx
	}
	read, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	var rec eventlog.Record
	rec.ChildID = source
	// Bound the ordinal walk and return only a turn-end event, not message bodies.
	err := c.pool.QueryRow(read, `SELECT ordinal,payload,created_at FROM conversations.event_log
 WHERE child_id=$1 AND type='turn_end'
 AND ordinal >= (SELECT max(ordinal)-4095 FROM conversations.event_log WHERE child_id=$1)
 ORDER BY ordinal DESC LIMIT 1`, source).Scan(&rec.Ordinal, &rec.Payload, &rec.CreatedAt)
	if err != nil {
		return ctx
	}
	event, err := rec.Decode()
	if err != nil {
		return ctx
	}
	usage := event.GetTurnEnd().GetUsage()
	if usage == nil {
		return ctx
	}
	var history int64
	for _, v := range []int64{usage.GetInputTokens(), usage.GetCacheReadTokens(), usage.GetCacheWriteTokens()} {
		if v < 0 || v > math.MaxInt64-history {
			return ctx
		}
		history += v
	}
	if history == 0 {
		return ctx
	}
	return context.WithValue(ctx, memoryForkFitKey{}, memoryForkFit{history, int64(window)})
}

func checkMemoryForkFit(ctx context.Context, block string) error {
	fit, ok := ctx.Value(memoryForkFitKey{}).(memoryForkFit)
	if !ok {
		return nil
	}
	added := int64(len(block) / 4)
	if fit.history <= fit.window-added {
		return nil
	}
	return &connectapi.ControllerError{Code: protocol.ErrFailedPrecondition, Err: errMemoryForkOverflow,
		Message: fmt.Sprintf("fork prompt exceeds the destination context window: source %d tokens + destination memory ~%d tokens > %d tokens; compact the history or choose a larger model", fit.history, added, fit.window)}
}
