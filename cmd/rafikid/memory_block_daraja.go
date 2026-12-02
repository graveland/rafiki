// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"

	"go.graveland.dev/rafiki/pkg/projectctx"
	"go.graveland.dev/rafiki/pkg/protocol"
)

type workdirProjectFactsFetcher interface {
	ProjectFactsForWorkdir(context.Context, string) (projectctx.Facts, error)
}

// Native Claude tools use the daraja launch host, not the fundi home resolver.
func (c *Controller) darajaProjectFacts(req protocol.SpawnRequest, executorID string) projectFactsLookup {
	return func(ctx context.Context) (projectctx.Facts, error) {
		if c.execPool == nil {
			return projectctx.Facts{}, errNoProjectExecutor
		}
		// The probe must use the machine label on the selected launch row,
		// not the executor ID or an untrusted peer value. An absent label
		// gives wildcard mappings only. Never choose another executor here.
		row, _ := c.executorRow(executorID)
		client, err := c.execPool.ClientFor(executorID)
		if err != nil {
			return projectctx.Facts{}, err
		}
		fetcher, ok := client.(workdirProjectFactsFetcher)
		if !ok {
			return projectctx.Facts{}, errNoProjectExecutor
		}
		facts, err := fetcher.ProjectFactsForWorkdir(ctx, req.Cwd)
		if err != nil {
			return projectctx.Facts{}, err
		}
		// An older executor may ignore workdir. Do not match partial facts or
		// fall back to provisioning when it cannot read the child's directory.
		if facts.Cwd == "" {
			return projectctx.Facts{}, errNoProjectExecutor
		}
		facts.MachineName = row.Labels["machine"]
		return facts, nil
	}
}
