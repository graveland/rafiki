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
	"go.graveland.dev/rafiki/pkg/fundi"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/recall"
	"go.graveland.dev/rafiki/pkg/recalldb"
)

type memoryForkFitKey struct{}

var errMemoryForkOverflow = errors.New("destination memory does not fit the fork")

type memoryForkFit struct {
	history, window int64
}

// forkMemoryFitContext runs only after the fork source was authorized. Event
// ordinals do not identify conversation nodes; a non-tip fork has no usage
// witness in this event log and deliberately retains fail-open behavior.
func (c *Controller) forkMemoryFitContext(ctx context.Context, req protocol.SpawnRequest, source, owner string) context.Context {
	if c.pool == nil || c.recall == nil || c.recall.render == nil || c.disableMemoryAutoload || owner == "" || source == "" || req.ForkFrom == nil || req.ForkFrom.Cursor != "" {
		return ctx
	}
	// The same argv parser as the fundi runtime handles last-wins ExtraArgs
	// for both the destination model and built-in tools; no cwd is accessed.
	const planningID = "c_forkfit"
	argv := appendDaemonRef(buildAgentArgv(req, planningID, c.stateDir), planningID)
	flags, err := parseAgentFlags(argv[1:])
	if err != nil || !fundiAllowsMemoryTools(fundi.RuntimeOptions{Tools: flags.tools, NoBuiltinTools: flags.noBuiltinTools}) {
		return ctx
	}
	window, _, _ := c.ContextWindow(flags.model)
	if dir, id := c.ownerChatGPTModels(owner, c.providers, flags.model); dir != nil {
		if ownerWindow := dir.contextWindow(id); ownerWindow > 0 {
			window = ownerWindow
		}
	}
	if window <= 0 {
		return ctx
	}
	read, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	src, err := c.forkSource(read, source)
	if err != nil || src.Kind != protocol.KindFundi {
		return ctx
	}
	var rec eventlog.Record
	rec.ChildID = source
	// The latest relevant event must be a turn with usage. Both /clear and
	// compaction emit a compaction_boundary and invalidate older turn usage.
	// Bound the scan for unclosed children. A closed source's retained witness
	// can be separated from the head by an arbitrarily large ordinal gap.
	err = c.pool.QueryRow(read, `SELECT ordinal,payload,created_at FROM conversations.event_log
 WHERE child_id=$1 AND type IN ('turn_end','compaction_boundary')
 AND ($2 OR ordinal >= (SELECT max(ordinal)-4095 FROM conversations.event_log WHERE child_id=$1))
 ORDER BY ordinal DESC LIMIT 1`, source, src.Closed).Scan(&rec.Ordinal, &rec.Payload, &rec.CreatedAt)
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
	// A history-only overflow uses the existing reactive compaction path.
	if history == 0 || history > int64(window) {
		return ctx
	}
	old, found, err := c.recall.render.MemoryBlock(read, source)
	if err != nil || (found && old.OwnerUserID != src.OwnerUserID) {
		return ctx
	}
	// This is prompt usage, not transcript-only usage: it already counts the
	// old fundi block. Subtract its bytes/4 estimate before adding replacement
	// bytes. If the block was withheld on relaunch, subtraction errs toward
	// admitting; missing usage or an unreadable/inconsistent artifact also
	// cannot prove overflow. This is an estimate, not actual tokenization.
	if found {
		history = max(0, history-int64(len(old.Body)/4))
	}
	return context.WithValue(ctx, memoryForkFitKey{}, memoryForkFit{
		history: history, window: int64(window),
	})
}

// checkForkMemoryLowerBound runs before sandbox creation or any workspace
// binding. Its snapshot must not ask for project facts, guess a cwd, or
// supply bytes to the eventual prompt. The exact launch render stays separate.
func (c *Controller) checkForkMemoryLowerBound(ctx context.Context, owner string) error {
	fit, ok := ctx.Value(memoryForkFitKey{}).(memoryForkFit)
	if !ok {
		return nil
	}
	n := recall.UserBlockLowerBound(nil)
	if err := checkMemoryForkFitBytes(fit, n, "at least "); err != nil {
		return err
	}
	err := c.recall.render.WithRenderSnapshot(ctx, owner, func(reader recalldb.RenderReader) error {
		rows, _, err := reader.Instructions(ctx, "", false)
		if err == nil {
			n = recall.UserBlockLowerBound(rows)
		}
		return err
	})
	if err != nil {
		// No user instruction witness at preflight; the exact render still
		// enforces its normal failure policy.
		return nil
	}
	return checkMemoryForkFitBytes(fit, n, "at least ")
}

func checkMemoryForkFit(ctx context.Context, block string) error {
	fit, ok := ctx.Value(memoryForkFitKey{}).(memoryForkFit)
	if !ok {
		return nil
	}
	return checkMemoryForkFitBytes(fit, len(block), "")
}

func checkMemoryForkFitBytes(fit memoryForkFit, n int, qualifier string) error {
	added := int64(n / 4)
	if added == 0 || fit.history > fit.window || fit.history <= fit.window-added {
		return nil
	}
	return &connectapi.ControllerError{Code: protocol.ErrFailedPrecondition, Err: errMemoryForkOverflow,
		Message: fmt.Sprintf("fork prompt exceeds the destination context window: source ~%d tokens after replacing its memory block + %sdestination memory ~%d tokens > %d tokens (memory estimated as bytes/4); compact the history or choose a larger model", fit.history, qualifier, added, fit.window)}
}
