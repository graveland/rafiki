// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"

	"go.graveland.dev/rafiki/pkg/projectctx"
	"go.graveland.dev/rafiki/pkg/recall"
	"go.graveland.dev/rafiki/pkg/recalldb"
)

type memoryRenderProfile struct {
	TopLevel  bool
	TaskTools bool
	OwnLedger string
}

// renderMemoryBlock matches facts to a project and renders the block in one snapshot.
// An inherited match takes precedence over facts, which can be absent for a sandbox.
func (c *Controller) renderMemoryBlock(ctx context.Context, owner string, facts projectctx.Facts, factsErr error, inherited *recall.ProjectMatch, p memoryRenderProfile) (recall.RenderResult, recall.ProjectMatch, error) {
	if c.recall == nil || c.recall.render == nil {
		return recall.RenderResult{}, recall.ProjectMatch{}, nil
	}
	in := recall.RenderInput{TopLevel: p.TopLevel, TaskTools: p.TaskTools, OwnLedger: p.OwnLedger}
	err := c.recall.render.WithRenderSnapshot(ctx, owner, func(r recalldb.RenderReader) error {
		switch {
		case inherited != nil:
			in.Match = *inherited
		case factsErr != nil:
			in.Match = recall.ProjectMatch{Rule: recall.RuleNone, Problems: []string{"project lookup failed: " + factsErr.Error()}}
		case facts.Cwd == "":
			in.Match = recall.ProjectMatch{Rule: recall.RuleNone, Problems: []string{"project lookup failed: no working directory"}}
		default:
			names, err := r.ProjectNames(ctx)
			if err != nil {
				return err
			}
			in.Match = recall.ResolveProject(facts, names)
		}
		var err error
		in.Index, in.IndexMore, err = r.Index(ctx, in.Match.Slug)
		if err != nil {
			return err
		}
		if p.TopLevel {
			in.Directory, err = r.Directory(ctx)
		}
		return err
	})
	if err != nil {
		return recall.RenderResult{}, recall.ProjectMatch{}, err
	}
	return recall.Render(in), in.Match, nil
}
