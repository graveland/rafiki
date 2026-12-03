// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"slices"

	"connectrpc.com/connect"
	"go.graveland.dev/rafiki/pkg/connectapi"

	"go.graveland.dev/rafiki/pkg/projectctx"
	"go.graveland.dev/rafiki/pkg/recall"
	"go.graveland.dev/rafiki/pkg/recalldb"
)

type memoryRenderProfile struct {
	TopLevel       bool
	TaskTools      bool
	OwnLedger      string
	IncludePending bool
}

func memoryAutoloadDisabledAtStartup() bool {
	return os.Getenv("RAFIKI_DISABLE_MEMORY_AUTOLOAD") == "1"
}

var _ connectapi.MemoryPreviewRenderer = connectRecall{}

func (m connectRecall) RenderMemoryPreview(ctx context.Context, facts projectctx.Facts, factsErr error, opts recall.RenderOptions) (recall.RenderResult, recall.ProjectMatch, error) {
	owner := recallIdentity(ctx).UserID
	if owner == "" {
		return recall.RenderResult{}, recall.ProjectMatch{}, recall.ErrNoOwner
	}
	if opts.IncludePending {
		a := recall.ActorFromContext(ctx)
		if !a.NamedHuman() || a.OwnerUserID != owner {
			return recall.RenderResult{}, recall.ProjectMatch{}, connect.NewError(connect.CodePermissionDenied, errors.New("a named human credential is required for this memory operation"))
		}
		if m.c.disableMemoryAutoload {
			return recall.RenderResult{}, recall.ProjectMatch{}, connect.NewError(connect.CodeUnavailable, errors.New("memory auto-load is disabled"))
		}
	}
	if !opts.MemoryTools {
		return recall.RenderResult{}, recall.ProjectMatch{Rule: recall.RuleNone}, nil
	}
	return m.c.renderMemoryBlock(ctx, owner, facts, factsErr, nil, memoryRenderProfile{TopLevel: opts.TopLevel, TaskTools: opts.TaskTools, IncludePending: opts.IncludePending})
}

// renderMemoryBlock matches facts to a project and renders the block in one snapshot.
// An inherited match takes precedence over facts, which can be absent for a sandbox.
func (c *Controller) renderMemoryBlock(ctx context.Context, owner string, facts projectctx.Facts, factsErr error, inherited *recall.ProjectMatch, p memoryRenderProfile) (recall.RenderResult, recall.ProjectMatch, error) {
	if c.recall == nil || c.recall.render == nil {
		return recall.RenderResult{}, recall.ProjectMatch{}, nil
	}
	in := recall.RenderInput{TopLevel: p.TopLevel, TaskTools: p.TaskTools, OwnLedger: p.OwnLedger}
	var candidates []recall.ProjectCandidate
	var pending []recall.PendingMemory
	err := c.recall.render.WithRenderSnapshot(ctx, owner, func(r recalldb.RenderReader) error {
		switch {
		case inherited != nil:
			in.Match = *inherited
			candidates = append(candidates, recall.ProjectCandidate{Rule: inherited.Rule, Slug: inherited.Slug})
		case factsErr != nil:
			in.Match = recall.ProjectMatch{Rule: recall.RuleNone, Problems: []string{"project lookup failed: " + factsErr.Error()}}
		case facts.Cwd == "":
			in.Match = recall.ProjectMatch{Rule: recall.RuleNone, Problems: []string{"project lookup failed: no working directory"}}
		default:
			names, err := r.ExistingProjects(ctx, recall.RemoteRepoSlugs(facts.Remotes))
			if err != nil {
				return err
			}
			var identities []recall.ProjectIdentity
			if !c.disableMemoryAutoload {
				identities, err = r.Identities(ctx)
				if err != nil {
					return err
				}
			}
			in.Match, candidates = recall.ResolveProjectIdentity(facts, names, identities)
		}
		if in.Match.Rule == recall.RuleNone && (factsErr != nil || facts.Cwd == "") {
			in.LookupProblem = in.Match.Problems[0]
		}
		var err error
		if !c.disableMemoryAutoload {
			in.Instructions, in.InstructionMore, err = r.Instructions(ctx, in.Match.Slug, p.IncludePending)
			if err != nil {
				return err
			}
			if p.IncludePending {
				pending, err = r.RenderPending(ctx, in.Match.Slug)
				if err != nil {
					return err
				}
			}
		}
		in.Index, in.IndexIDs, in.IndexOverflow, err = r.IndexDetails(ctx, in.Match.Slug)
		if err != nil {
			return err
		}
		if p.TopLevel && in.Match.Slug != "" {
			in.Directory, in.DirectoryOverflow, err = r.DirectoryDetails(ctx)
		}
		return err
	})
	if err != nil {
		return recall.RenderResult{}, recall.ProjectMatch{}, err
	}
	if slices.Contains(in.Match.Problems, recall.MalformedRemoteProblem) {
		slog.WarnContext(ctx, recall.MalformedRemoteProblem)
	}
	result := recall.Render(in)
	result.Candidates, result.Pending = candidates, pending
	return result, in.Match, nil
}
