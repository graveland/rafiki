// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"crypto/sha256"
	"errors"
	"log/slog"
	"time"

	"connectrpc.com/connect"

	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/fundi"
	"go.graveland.dev/rafiki/pkg/fundi/tools"
	"go.graveland.dev/rafiki/pkg/projectctx"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/recall"
	"go.graveland.dev/rafiki/pkg/recalldb"
)

const spawnProjectFactsTimeout = 3 * time.Second

var errNoProjectExecutor = errors.New("no executor could read the working directory")

type projectFactsFetcher interface {
	ProjectFacts(context.Context) (projectctx.Facts, error)
}

type projectFactsLookup func(context.Context) (projectctx.Facts, error)

// projectFactsWithMachine stamps the admitted executor's machine label, never
// an executor ID or an unchecked peer-provided name.
func projectFactsWithMachine(lookup projectFactsLookup, machine string) projectFactsLookup {
	return func(ctx context.Context) (projectctx.Facts, error) {
		facts, err := lookup(ctx)
		facts.MachineName = machine
		return facts, err
	}
}

func fetchProjectFacts(ctx context.Context, client any) (projectctx.Facts, error) {
	if pf, ok := client.(projectFactsFetcher); ok {
		return pf.ProjectFacts(ctx)
	}
	return projectctx.Facts{}, errNoProjectExecutor
}

func (c *Controller) spawnMemoryBlock(ctx context.Context, req protocol.SpawnRequest, childID, owner string, memoryTools, taskTools, containerSource bool, lookup projectFactsLookup) (string, error) {
	if c.recall == nil || c.recall.render == nil {
		return "", nil
	}
	store := c.recall.render
	block := recall.MemoryBlock{
		ChildID: childID, OwnerUserID: owner, RendererVersion: recall.RendererVersion,
		Rule: recall.RuleNone, Eligible: owner != "" && memoryTools,
	}
	if block.Eligible {
		var inherited *recall.ProjectMatch
		if containerSource && req.ParentChildID != "" {
			parent, found, err := store.MemoryBlock(ctx, req.ParentChildID)
			if err != nil {
				return "", memoryBlockError("could not load parent artifact", err)
			}
			if found && parent.OwnerUserID == owner && parent.Project != "" {
				inherited = &recall.ProjectMatch{Slug: parent.Project, Rule: recall.RuleInherited}
			}
		}
		var facts projectctx.Facts
		var factsErr error
		if inherited == nil && req.Cwd != "" {
			facts, factsErr = spawnProjectFacts(ctx, lookup)
		}
		result, match, err := c.renderMemoryBlock(ctx, owner, facts, factsErr, inherited, memoryRenderProfile{
			TaskTools: taskTools, OwnLedger: "child." + childID,
		})
		if err != nil {
			return "", memoryBlockError("could not render", err)
		}
		block.Body, block.Project, block.Rule = result.Text, match.Slug, match.Rule

	}
	if err := checkMemoryForkFit(ctx, block.Body); err != nil {
		return "", err
	}
	digest := sha256.Sum256([]byte(block.Body))
	block.Digest = digest[:]
	if err := ctx.Err(); err != nil {
		return "", memoryBlockError("could not persist artifact", err)
	}
	// Do not race request cancellation against a short database commit.
	writeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	// Refused spawns leave their artifacts for age-gated housekeeping.
	if err := store.PutMemoryBlock(writeCtx, block); err != nil {
		return "", memoryBlockError("could not persist artifact", err)
	}
	return block.Body, nil
}

// Bound the executor request before the snapshot: the workspace client relies
// on its caller's context and an executor need not send any response at all.
func spawnProjectFacts(ctx context.Context, lookup projectFactsLookup) (projectctx.Facts, error) {
	if lookup == nil {
		return projectctx.Facts{}, errNoProjectExecutor
	}
	ctx, cancel := context.WithTimeout(ctx, spawnProjectFactsTimeout)
	defer cancel()
	facts, err := lookup(ctx)
	switch {
	case ctx.Err() != nil:
		return projectctx.Facts{}, ctx.Err()
	case errors.Is(err, context.DeadlineExceeded) || connect.CodeOf(err) == connect.CodeDeadlineExceeded:
		// Connect forwards a relative timeout; the peer's deadline response
		// can arrive before the daemon's context expires. Return only the
		// canonical category, not the executor's message.
		return projectctx.Facts{}, context.DeadlineExceeded
	case err != nil:
		// A remote transport or local git error can contain connection or
		// working-directory details. The prompt only needs the failure class.
		return projectctx.Facts{}, errNoProjectExecutor
	}
	// Even a sandbox peer can supply arbitrary facts. Discard them before
	// renderMemoryBlock opens its snapshot so only the user index is read.
	if err := projectctx.ValidateRenderFacts(facts); err != nil {
		if errors.Is(err, projectctx.ErrRenderFactsUTF8) {
			return projectctx.Facts{}, errors.New("executor project facts contain invalid UTF-8")
		}
		return projectctx.Facts{}, errors.New("executor project facts exceed render limits")
	}
	return facts, nil
}

func localProjectFacts(cwd string) projectFactsLookup {
	return func(ctx context.Context) (projectctx.Facts, error) {
		return runLocalProjectFacts(ctx, func(ctx context.Context) (projectctx.Facts, error) {
			return projectctx.LoadFacts(ctx, cwd)
		})
	}
}

// Local filesystem calls can outlive cancellation. Bound the total number of
// such lookups across spawns, not just the number waiting for their results.
var localProjectFactsSlots = make(chan struct{}, 4)

func runLocalProjectFacts(ctx context.Context, lookup projectFactsLookup) (projectctx.Facts, error) {
	select {
	case localProjectFactsSlots <- struct{}{}:
	case <-ctx.Done():
		return projectctx.Facts{}, ctx.Err()
	}

	type result struct {
		facts projectctx.Facts
		err   error
	}
	done := make(chan result, 1)
	go func() {
		defer func() { <-localProjectFactsSlots }()
		// Admission can race with cancellation. Do not start I/O if the
		// request has already expired.
		if err := ctx.Err(); err != nil {
			done <- result{err: err}
			return
		}
		facts, err := lookup(ctx)
		done <- result{facts: facts, err: err}
	}()
	select {
	case r := <-done:
		return r.facts, r.err
	case <-ctx.Done():
		return projectctx.Facts{}, ctx.Err()
	}
}

// A nil artifact is a missing legacy row, not a stored empty one.
func (c *Controller) loadMemoryBlock(ctx context.Context, childID string) (*recall.MemoryBlock, error) {
	wired := c.recall != nil && c.recall.render != nil
	var store *recalldb.Store
	switch {
	case wired:
		store = c.recall.render
	case c.pool != nil:
		// Storage can still attest that a block is being withheld, even
		// when the daemon cannot provide memory tools.
		store = recalldb.New(c.pool)
	default:
		return nil, nil
	}
	block, found, err := store.MemoryBlock(ctx, childID)
	if err != nil && wired {
		return nil, memoryBlockError("could not load artifact", err)
	}
	if err != nil || !found {
		return nil, nil
	}
	return &block, nil
}

type memoryBlockFailure struct{ cause error }

func (e *memoryBlockFailure) Error() string { return e.cause.Error() }
func (e *memoryBlockFailure) Unwrap() error { return e.cause }

func memoryBlockError(reason string, err error) *connectapi.ControllerError {
	return &connectapi.ControllerError{Code: protocol.ErrSpawnFailed, Message: "memory block: " + reason, Err: &memoryBlockFailure{cause: err}}
}

func (c *Controller) fundiSpawnMemoryBlock(ctx context.Context, req protocol.SpawnRequest, childID, owner string, opts fundi.RuntimeOptions) (string, error) {
	var lookup projectFactsLookup
	var containerSource bool
	if be, ok := opts.Executor.(*boundExecutor); ok {
		// Read the source and verification handle together. Classification and
		// lookup must not choose independently, even if the binding changes.
		id, ws := be.projectSourceWorkspace()
		if id != "" {
			row, known := c.executorRow(id)
			if !known {
				// Disconnection does not change a durable executor's isolation.
				rowCtx, cancel := context.WithTimeout(ctx, spawnProjectFactsTimeout)
				row, known = c.executorRowByID(rowCtx, id)
				cancel()
			}
			// An unreadable row is not evidence that the source is native.
			if known {
				containerSource = row.Isolation == "container"
				lookup = projectFactsWithMachine(func(ctx context.Context) (projectctx.Facts, error) {
					return be.projectFactsOn(ctx, id, ws)
				}, row.Labels["machine"])
			}
		}
	} else if c.execPool == nil {
		lookup = localProjectFacts(req.Cwd)
	}
	// The rendered directions name both tools: one saves the memory and
	// the other reads the indexed body before the child relies on it.
	memoryTools := fundiMemoryTools(opts)
	return c.spawnMemoryBlock(ctx, req, childID, owner, memoryTools,
		opts.AllowsBuiltin((tools.TaskListBlueprint{}).Name()), containerSource, lookup)
}

func fundiMemoryTools(opts fundi.RuntimeOptions) bool {
	return opts.Recall != nil && fundiAllowsMemoryTools(opts)
}

func fundiAllowsMemoryTools(opts fundi.RuntimeOptions) bool {
	return opts.AllowsBuiltin((tools.MemoryPutBlueprint{}).Name()) && opts.AllowsBuiltin((tools.MemoryGetBlueprint{}).Name())
}

func (c *Controller) claudeMCPEnabled(kind string) bool {
	url, _ := c.proxyEndpoint()
	return url != "" && proxyRoutesKind(kind)
}

func (c *Controller) suppressRecallNudge(owner string) bool {
	return owner == "" || c.recall == nil || c.recall.render == nil
}

// A relaunch never changes the stored artifact. Eligibility controls only this
// launch, including the legacy nudge if no artifact exists.
func (c *Controller) relaunchMemory(childID string, artifact *recall.MemoryBlock, owner string, memoryTools bool, warnOut ...*[]string) (string, bool) {
	var missing string
	switch {
	case c.recall == nil || c.recall.render == nil:
		missing = "memory is not wired"
	case owner == "":
		missing = "child has no owner"
	case artifact != nil && artifact.OwnerUserID != owner:
		missing = "saved artifact belongs to a different owner"
	case !memoryTools:
		missing = "memory tools are not available in the launch configuration"
	default:
		if artifact == nil {
			return "", false // Only an eligible legacy child gets the generic nudge.
		}
		if artifact.Eligible {
			return artifact.Body, true
		}
		return "", true
	}
	if artifact == nil || !artifact.Eligible || artifact.Body == "" {
		return "", true
	}
	warning := "memory block omitted on relaunch: " + missing
	if len(warnOut) != 0 && warnOut[0] != nil {
		*warnOut[0] = append(*warnOut[0], warning)
	} else {
		slog.Warn("resume warning", "childId", childID, "warning", warning)
	}
	return "", true
}
