// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/projectctx"
	"go.graveland.dev/rafiki/pkg/recall"
	"go.graveland.dev/rafiki/pkg/server"
	"go.graveland.dev/rafiki/pkg/users"
)

// errRecallUnwired is the adapter's refusal when the daemon's recall runtime
// is absent. Unreachable through the Connect wiring — the manager is set only
// when ctrl.recall is non-nil — and never by request action; recallError maps
// it to CodeInternal, the honest code for a daemon-side gap.
var errRecallUnwired = errors.New("recall: backend not wired")

// connectRecall adapts *Controller to connectapi.RecallManager, modelled on
// connectPresets: the caller's identity comes from the request CONTEXT
// (server.IdentityFromContext), never from a request field. An anonymous
// unix-socket caller resolves to the zero identity, which the scope rule
// degrades to the zero Scope (the store refuses it with ErrInvalidScope
// before any SQL) and the memory rule to an empty owner (ErrNoOwner) — the
// same fail-closed shape the in-process recall tools give that caller.
type connectRecall struct{ c *Controller }

var _ connectapi.RecallManager = connectRecall{}

// recallIdentity resolves the caller exactly as connectPresets does, keeping
// IsAdmin — which spawnOwner drops and which the scope rule (admin → all) and
// the backfill gate need. A child credential is admitted by the owner-scoped
// policy and resolves to its OWNER's non-admin identity (recallOwner) — a
// child of an admin is bound to that admin's own rows, never Scope{All: true}.
func recallIdentity(ctx context.Context) users.Identity {
	id := server.IdentityFromContext(ctx)
	if id == nil || (!id.IsUserCredential() && (id.Via != server.ProvenanceChildToken || id.ChildID == "")) {
		return users.Identity{}
	}
	return recallOwner(id)
}

// recallScopeFor is newRecallBinding's rule: admin → everything, a named user
// → their own rows, anyone else → the zero Scope that admits nothing.
func recallScopeFor(owner users.Identity) recall.Scope {
	switch {
	case owner.IsAdmin:
		return recall.Scope{All: true}
	case owner.UserID != "":
		return recall.Scope{OwnerUserID: owner.UserID}
	default:
		return recall.Scope{}
	}
}

// runtime returns the daemon's wired recall subsystem.
func (m connectRecall) runtime() (*recallRuntime, error) {
	if m.c.recall == nil {
		return nil, errRecallUnwired
	}
	return m.c.recall, nil
}

// Recall runs the caller's search. The adapter OVERWRITES q.Scope and
// q.MemoryOwner from the resolved identity — the wire carries no scope, and
// if it ever did, trusting it would let any caller widen their reach. The
// memory owner is always the caller's own id, admin included.
func (m connectRecall) Recall(ctx context.Context, q recall.SearchQuery, limit int) ([]recall.Hit, error) {
	ctx = m.c.bindControlMemoryActor(ctx)
	rt, err := m.runtime()
	if err != nil {
		return nil, err
	}
	// The database has no bm25 access method: refuse the same way the
	// in-process binding does, so a CLI recall and a tool recall agree.
	if rt.searchOff {
		return nil, recall.ErrSearchUnavailable
	}
	owner := recallIdentity(ctx)
	q.Scope = recallScopeFor(owner)
	q.MemoryOwner = recall.ActorFromContext(ctx).OwnerUserID
	return recall.Search(ctx, rt.st, rt.emb, q, limit)
}

// RecallContext expands one hit id through the same binding the in-process
// recall tools use, so the CLI and the tools render a hit identically.
func (m connectRecall) RecallContext(ctx context.Context, id string, before, after, maxChars int) (string, error) {
	ctx = m.c.bindControlMemoryActor(ctx)
	if _, err := m.runtime(); err != nil {
		return "", err
	}
	actor := recall.ActorFromContext(ctx)
	b := makeRecallBinding(m.c, recallIdentity(ctx), actor, false)
	if b == nil {
		return "", errRecallUnwired
	}
	return b.expandContext(ctx, id, before, after, maxChars, actor.Kind != recall.ActorChildAgent)
}

// GetMemory inspects one of the caller's memories. The owner is resolved from
// ctx, never a request field, so an admin's get reaches only their own rows.
func (m connectRecall) GetMemory(ctx context.Context, path string) (recall.Memory, error) {
	ctx = m.c.bindControlMemoryActor(ctx)
	rt, err := m.runtime()
	if err != nil {
		return recall.Memory{}, err
	}
	if err := memoryKeyAccess(ctx, rt.st, path); err != nil {
		return recall.Memory{}, err
	}
	actor := recall.ActorFromContext(ctx)
	return rt.st.InspectMemory(ctx, actor.OwnerUserID, path)
}

// MemoryTree lists the caller's memories under a path.
func (m connectRecall) MemoryTree(ctx context.Context, path string, opts recall.TreeOpts) (recall.TreePage, error) {
	ctx = m.c.bindControlMemoryActor(ctx)
	rt, err := m.runtime()
	if err != nil {
		return recall.TreePage{}, err
	}
	return rt.st.MemoryTree(ctx, recall.ActorFromContext(ctx).OwnerUserID, path, opts)
}

// RenderMemory previews the top-level block for the caller, including for admins.
func (m connectRecall) RenderMemory(ctx context.Context, facts projectctx.Facts, factsErr error) (recall.RenderResult, recall.ProjectMatch, error) {
	ctx = m.c.bindControlMemoryActor(ctx)
	return m.c.renderMemoryBlock(ctx, recall.ActorFromContext(ctx).OwnerUserID, facts, factsErr, nil, memoryRenderProfile{
		TopLevel: true, TaskTools: true,
	})
}

// PutMemory saves a memory owned by the caller.
func (m connectRecall) PutMemory(ctx context.Context, mem recall.Memory, opts recall.PutOpts) (recall.Memory, error) {
	ctx = m.c.bindControlMemoryActor(ctx)
	rt, err := m.runtime()
	if err != nil {
		return recall.Memory{}, err
	}
	if err := recall.ValidWritePath(mem.Path); err != nil {
		return recall.Memory{}, err
	}
	if err := memoryMutationAccess(ctx, rt.st, mem.Path); err != nil {
		return recall.Memory{}, err
	}
	opts.Writer = actorMemoryWriter(ctx)
	return rt.st.PutMemory(ctx, recall.ActorFromContext(ctx).OwnerUserID, mem, opts)
}

// DeleteMemory tombstones the caller's memory at path.
func (m connectRecall) DeleteMemory(ctx context.Context, path string) error {
	_, err := m.DeleteMemoryWithReview(ctx, path)
	return err
}

func (m connectRecall) DeleteMemoryWithReview(ctx context.Context, path string) (recall.ReviewDisposition, error) {
	ctx = m.c.bindControlMemoryActor(ctx)
	rt, err := m.runtime()
	if err != nil {
		return recall.ReviewNone, err
	}
	return deleteMemoryWithReview(ctx, rt.st, path)
}

// Backfill arms the summary backfill. Admin-only: any other caller reads as
// recall.ErrInvalidScope, which recallError maps to PermissionDenied. A
// positive budget is REQUIRED — recallError maps connectapi.ErrNoBackfillBudget
// to InvalidArgument — so a wire RecallBackfillRequest{} (both fields zero)
// can never arm an all-history, budgetless backfill; since epoch is the
// deliberate "from the beginning" spelling of an operator who typed a
// timestamp. Arming is three state writes — backfill_since (RFC3339),
// backfill_budget_usd, and backfill_spent_usd reset to "0" so a previous
// backfill's spend does not count against the new budget — followed by one
// indexer nudge, which is what turns the new lower bound into work.
//
// A database without pg_textsearch can never turn an armed backfill into work —
// there is no indexer running and no bm25 index to fill — so it is refused with
// recall.ErrSearchUnavailable (recallError → CodeUnavailable) rather than
// answering success for an arming nothing will consume. Authorization and
// request validation come first: a non-admin is PermissionDenied and a
// non-positive budget InvalidArgument on every database, so the refusal order
// never tells a caller what the operator's Postgres has before it tells them
// they may not call the verb at all.
func (m connectRecall) Backfill(ctx context.Context, since time.Time, maxCostUSD float64) error {
	rt, err := m.runtime()
	if err != nil {
		return err
	}
	if !recallIdentity(ctx).IsAdmin {
		return recall.ErrInvalidScope
	}
	if maxCostUSD <= 0 {
		return fmt.Errorf("%w: got %v", connectapi.ErrNoBackfillBudget, maxCostUSD)
	}
	// No search, no indexer: refuse before the first state write so nothing is
	// armed that no one will consume.
	if rt.searchOff {
		return recall.ErrSearchUnavailable
	}
	if err := rt.st.SetState(ctx, "backfill_since", since.UTC().Format(time.RFC3339)); err != nil {
		return err
	}
	if err := rt.st.SetState(ctx, "backfill_budget_usd", strconv.FormatFloat(maxCostUSD, 'f', -1, 64)); err != nil {
		return err
	}
	if err := rt.st.SetState(ctx, "backfill_spent_usd", "0"); err != nil {
		return err
	}
	rt.indexer.Nudge()
	return nil
}

// Status reads the store's counts plus the two models the store does not
// know: the embedder's model (empty when search is BM25-only) and the
// configured summarizer model (empty when summaries are off).
func (m connectRecall) Status(ctx context.Context) (connectapi.RecallStatus, error) {
	rt, err := m.runtime()
	if err != nil {
		return connectapi.RecallStatus{}, err
	}
	st, err := rt.st.Status(ctx)
	if err != nil {
		return connectapi.RecallStatus{}, err
	}
	out := connectapi.RecallStatus{Status: st, SummaryModel: rt.summaryModel}
	if rt.emb != nil {
		out.EmbeddingModel = rt.emb.Model()
	}
	return out, nil
}

func (m connectRecall) EditMemory(ctx context.Context, path, oldString, newString string) (recall.Memory, error) {
	ctx = m.c.bindControlMemoryActor(ctx)
	rt, err := m.runtime()
	if err != nil {
		return recall.Memory{}, err
	}
	if err := memoryMutationAccess(ctx, rt.st, path); err != nil {
		return recall.Memory{}, err
	}
	return rt.st.EditMemory(ctx, recall.ActorFromContext(ctx).OwnerUserID, path, oldString, newString, actorMemoryWriter(ctx))
}

func (m connectRecall) AppendMemory(ctx context.Context, path, text string) (recall.Memory, error) {
	ctx = m.c.bindControlMemoryActor(ctx)
	rt, err := m.runtime()
	if err != nil {
		return recall.Memory{}, err
	}
	if err := memoryMutationAccess(ctx, rt.st, path); err != nil {
		return recall.Memory{}, err
	}
	return rt.st.AppendMemory(ctx, recall.ActorFromContext(ctx).OwnerUserID, path, text, actorMemoryWriter(ctx))
}

func (m connectRecall) VerifyMemory(ctx context.Context, path string) (recall.Memory, error) {
	ctx = m.c.bindControlMemoryActor(ctx)
	rt, err := m.runtime()
	if err != nil {
		return recall.Memory{}, err
	}
	if err := memoryMutationAccess(ctx, rt.st, path); err != nil {
		return recall.Memory{}, err
	}
	return rt.st.VerifyMemory(ctx, recall.ActorFromContext(ctx).OwnerUserID, path)
}

func (m connectRecall) MemoryPaths(ctx context.Context, prefix string, opts recall.PathsOpts) (recall.PathsPage, error) {
	ctx = m.c.bindControlMemoryActor(ctx)
	rt, err := m.runtime()
	if err != nil {
		return recall.PathsPage{}, err
	}
	owner := recall.ActorFromContext(ctx).OwnerUserID
	if opts.Paged() {
		return rt.st.MemoryPathsPage(ctx, owner, prefix, opts)
	}
	paths, err := rt.st.MemoryPaths(ctx, owner, prefix, opts.Depth)
	return recall.PathsPage{Paths: paths}, err
}

func (m connectRecall) MoveMemory(ctx context.Context, fromPath, toPath string, expectSourceID *string) (recall.Memory, error) {
	ctx = m.c.bindControlMemoryActor(ctx)
	rt, err := m.runtime()
	if err != nil {
		return recall.Memory{}, err
	}
	if err := memoryMutationAccess(ctx, rt.st, fromPath); err != nil {
		return recall.Memory{}, err
	}
	if err := recall.ValidWritePath(toPath); err != nil {
		return recall.Memory{}, err
	}
	if err := memoryMutationAccess(ctx, rt.st, toPath); err != nil {
		return recall.Memory{}, err
	}
	return rt.st.MoveMemory(ctx, recall.ActorFromContext(ctx).OwnerUserID, fromPath, toPath, actorMemoryWriter(ctx), expectSourceID)
}

func (m connectRecall) CopyMemory(ctx context.Context, fromPath, toPath string) (recall.Memory, error) {
	ctx = m.c.bindControlMemoryActor(ctx)
	rt, err := m.runtime()
	if err != nil {
		return recall.Memory{}, err
	}
	if err := memoryMutationAccess(ctx, rt.st, fromPath); err != nil {
		return recall.Memory{}, err
	}
	if err := recall.ValidWritePath(toPath); err != nil {
		return recall.Memory{}, err
	}
	if err := memoryMutationAccess(ctx, rt.st, toPath); err != nil {
		return recall.Memory{}, err
	}
	return rt.st.CopyMemory(ctx, recall.ActorFromContext(ctx).OwnerUserID, fromPath, toPath, actorMemoryWriter(ctx))
}

func (m connectRecall) DeleteMemoryTree(ctx context.Context, path string, expectCount *int32) (recall.DeleteTreeResult, error) {
	ctx = m.c.bindControlMemoryActor(ctx)
	kind := recall.ActorFromContext(ctx).Kind
	if kind == recall.ActorInvalid || kind == recall.ActorChildAgent {
		return recall.DeleteTreeResult{}, recall.ErrInvalidScope
	}
	rt, err := m.runtime()
	if err != nil {
		return recall.DeleteTreeResult{}, err
	}
	if err := requireGuardedMemory(rt.st); err != nil {
		return recall.DeleteTreeResult{}, err
	}
	return rt.st.DeleteMemoryTree(recall.WithWriterChild(ctx, recall.ActorFromContext(ctx).ChildID), recall.ActorFromContext(ctx).OwnerUserID, path, expectCount)
}

func (m connectRecall) DeleteMemories(ctx context.Context, ids []string) (int, error) {
	ctx = m.c.bindControlMemoryActor(ctx)
	kind := recall.ActorFromContext(ctx).Kind
	if kind == recall.ActorInvalid {
		return 0, recall.ErrInvalidScope
	}
	rt, err := m.runtime()
	if err != nil {
		return 0, err
	}
	if err := requireGuardedMemory(rt.st); err != nil {
		return 0, err
	}
	keys, err := rt.st.DeleteMemoriesByID(recall.WithWriterChild(ctx, recall.ActorFromContext(ctx).ChildID), recall.ActorFromContext(ctx).OwnerUserID, ids)
	return len(keys), err
}
