// SPDX-License-Identifier: Apache-2.0

// Package executorinstalltest checks the shared executor install store contract.
package executorinstalltest

import (
	"testing"

	"github.com/google/uuid"
	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/executorinstall"
)

// CheckListLiveByLauncher checks launcher scoping across owners and tombstones.
func CheckListLiveByLauncher(t *testing.T, s executorinstall.Store) {
	t.Helper()
	c := assert.NewAborting(t)
	ctx := t.Context()
	launcher := uuid.NewString()
	add := func(owner, via string) executorinstall.Row {
		r := executorinstall.Row{
			ID: uuid.NewString(), ExecutorID: uuid.NewString(), OwnerUserID: owner, LauncherExecutorID: via,
			Target: "target", Instance: "default", Platform: "linux/amd64",
		}
		c.Require().NoError(s.Insert(ctx, r), "insert recipe")
		return r
	}
	// As with the store's other tests, explicitly tombstone before returning
	// so the fixture does not leave live rows in the shared scratch database.
	a := add("alice", launcher)
	b := add("bob", launcher)
	removed := add("", launcher)
	other := add("alice", uuid.NewString())
	defer func() {
		for _, r := range []executorinstall.Row{a, b, other} {
			c.NoError(s.Tombstone(ctx, r.ID), "remove fixture recipe")
		}
	}()
	c.Require().NoError(s.Tombstone(ctx, removed.ID), "tombstone recipe")
	rows, err := s.ListLiveByLauncher(ctx, launcher)
	c.Require().NoError(err, "list recipes for launcher")
	got := make(map[string]bool, len(rows))
	for _, r := range rows {
		got[r.ID] = true
	}
	c.Eq(2, len(rows), "exactly two matching live recipes")
	c.True(got[a.ID] && got[b.ID], "both owners' recipes are returned")
}
