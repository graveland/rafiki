// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"sync"
)

// keptWorkspaces holds, per child, the workspaces that outlive a relaunch
// because one of the child's background jobs ran in them when its process was
// stopped. Releasing a workspace kills its jobs and removes their output, and
// the relaunched child gets a new workspace, so nothing else names a kept one:
// it is released here, when the child exits for good.
type keptWorkspaces struct {
	mu      sync.Mutex
	byChild map[string]map[jobWorkspace]struct{}
}

// keep adds workspaces to what childID keeps.
func (k *keptWorkspaces) keep(childID string, spaces []jobWorkspace) {
	if len(spaces) == 0 {
		return
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.byChild == nil {
		k.byChild = make(map[string]map[jobWorkspace]struct{})
	}
	kept := k.byChild[childID]
	if kept == nil {
		kept = make(map[jobWorkspace]struct{})
		k.byChild[childID] = kept
	}
	for _, ws := range spaces {
		kept[ws] = struct{}{}
	}
}

// has reports whether some child keeps ws.
func (k *keptWorkspaces) has(ws jobWorkspace) bool {
	k.mu.Lock()
	defer k.mu.Unlock()
	for _, kept := range k.byChild {
		if _, ok := kept[ws]; ok {
			return true
		}
	}
	return false
}

// take removes and returns what childID keeps.
func (k *keptWorkspaces) take(childID string) []jobWorkspace {
	k.mu.Lock()
	defer k.mu.Unlock()
	kept := k.byChild[childID]
	delete(k.byChild, childID)
	out := make([]jobWorkspace, 0, len(kept))
	for ws := range kept {
		out = append(out, ws)
	}
	return out
}

// releaseKeptWorkspaces releases what childID kept across its relaunches, and
// with it the jobs still running there. It is for a child that stays exited.
func (c *Controller) releaseKeptWorkspaces(childID string) {
	for _, ws := range c.keptWorkspaces.take(childID) {
		ctx, cancel := context.WithTimeout(context.Background(), releaseTimeout)
		c.releaseWorkspace(ctx, ws.executorID, ws.workspaceID)
		cancel()
	}
}
