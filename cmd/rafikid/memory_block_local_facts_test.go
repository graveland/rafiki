// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/projectctx"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/recall"
	"go.graveland.dev/rafiki/pkg/users"
)

func TestMemoryBlockSaturatedLocalFactsFallsBack(t *testing.T) {
	f := memoryBlockFixture(t)
	ck := assert.NewAborting(t)
	putSpawnMemory(t, f, "user", "user hook")
	putSpawnMemory(t, f, "projects.demo", "project hook")
	req := protocol.SpawnRequest{Kind: protocol.KindFundi, Model: forkTestModel, Cwd: memoryBlockRepo(t)}
	owner := users.Identity{UserID: f.owner}

	// Model filesystem operations that do not return on context cancellation.
	const workers = 4
	entered := make(chan struct{}, workers)
	finished := make(chan error, workers)
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	for range workers {
		go func() {
			_, err := runLocalProjectFacts(ctx, func(context.Context) (projectctx.Facts, error) {
				entered <- struct{}{}
				<-release
				return projectctx.Facts{}, nil
			})
			finished <- err
		}()
	}
	ready := time.NewTimer(2 * time.Second)
	defer ready.Stop()
	for range workers {
		select {
		case <-entered:
		case <-ready.C:
			t.Fatal("four local facts workers did not start")
		}
	}
	cancel()
	returned := time.NewTimer(2 * time.Second)
	defer returned.Stop()
	for range workers {
		select {
		case err := <-finished:
			ck.True(errors.Is(err, context.Canceled), "abandoned lookup returned %v", err)
		case <-returned.C:
			t.Fatal("cancelled local lookup caller is still blocked by underlying work")
		}
	}

	// A real spawn using a healthy repo must time out waiting for admission,
	// even though the four callers above have already returned.
	spawnCtx, stopSpawn := context.WithTimeout(t.Context(), 6*time.Second)
	defer stopSpawn()
	start := time.Now()
	res, err := f.ctrl.Spawn(spawnCtx, req, owner)
	ck.NoError(err)
	elapsed := time.Since(start)
	ck.True(elapsed >= spawnProjectFactsTimeout && elapsed < 5*time.Second, "saturated spawn took %v", elapsed)
	block := readSpawnMemoryBlock(t, f, res.ChildID)
	ck.Eq(recall.RuleNone, block.Rule)
	ck.StrContains(block.Body, "Project: none (user memories only).")
	ck.StrContains(block.Body, "context deadline exceeded")
	ck.StrContains(block.Body, "user hook")
	ck.NotStrContains(block.Body, "project hook")
}
