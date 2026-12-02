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
	memoryTools     bool
}

// forkMemoryFitContext runs only after the fork source was authorized. Event
// ordinals do not identify conversation nodes; a non-tip fork has no usage
// witness in this event log and deliberately retains fail-open behavior.
func (c *Controller) forkMemoryFitContext(ctx context.Context, req protocol.SpawnRequest, source, owner string) context.Context {
	if c.pool == nil || source == "" || req.ForkFrom == nil || req.ForkFrom.Cursor != "" {
		return ctx
	}
	// The same argv parser as the fundi runtime handles last-wins ExtraArgs
	// for both the destination model and built-in tools; no cwd is accessed.
	const planningID = "c_forkfit"
	argv := appendDaemonRef(buildAgentArgv(req, planningID, c.stateDir), planningID)
	flags, err := parseAgentFlags(argv[1:])
	if err != nil {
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
	var rec eventlog.Record
	rec.ChildID = source
	// Bound the ordinal walk and return only a turn-end event, not message bodies.
	err = c.pool.QueryRow(read, `SELECT ordinal,payload,created_at FROM conversations.event_log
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
	return context.WithValue(ctx, memoryForkFitKey{}, memoryForkFit{
		history: history, window: int64(window), memoryTools: fundiAllowsMemoryTools(fundi.RuntimeOptions{Tools: flags.tools, NoBuiltinTools: flags.noBuiltinTools}),
	})
}

// checkSandboxForkMemoryBound runs before sandboxCreateForSpawn. Its snapshot
// must never ask for project facts, borrow a host path as the sandbox cwd, or
// supply bytes to the eventual prompt. The exact launch render stays separate.
func (c *Controller) checkSandboxForkMemoryBound(ctx context.Context, owner string) error {
	fit, ok := ctx.Value(memoryForkFitKey{}).(memoryForkFit)
	if !ok || !fit.memoryTools || owner == "" || c.recall == nil || c.recall.render == nil {
		return nil
	}
	n := recall.UserBlockLowerBound(nil)
	if err := checkMemoryForkFitBytes(fit, n, "at least "); err != nil || c.disableMemoryAutoload {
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
	if fit.history <= fit.window-added {
		return nil
	}
	return &connectapi.ControllerError{Code: protocol.ErrFailedPrecondition, Err: errMemoryForkOverflow,
		Message: fmt.Sprintf("fork prompt exceeds the destination context window: source %d tokens + %sdestination memory ~%d tokens > %d tokens; compact the history or choose a larger model", fit.history, qualifier, added, fit.window)}
}
