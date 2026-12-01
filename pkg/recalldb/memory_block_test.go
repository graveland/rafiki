// SPDX-License-Identifier: Apache-2.0

package recalldb

import (
	"context"
	"crypto/sha256"
	"testing"

	"github.com/google/uuid"
	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/recall"
)

func TestMemoryBlockImmutableRoundTrip(t *testing.T) {
	s, pool := testStore(t)
	c := assert.NewAborting(t)
	ctx := context.Background()
	owner := insertUser(t, pool, uuid.NewString())
	b := recall.MemoryBlock{
		ChildID: "c_" + uuid.NewString(), OwnerUserID: owner, RendererVersion: recall.RendererVersion,
		Project: "demo", Rule: recall.RuleRepoName, Eligible: true,
		Digest: []byte("caller-supplied digest"), Body: "# Memory\nrendered bytes\n",
	}
	_, found, err := s.MemoryBlock(ctx, b.ChildID)
	c.NoError(err, "legacy lookup")
	c.False(found, "missing artifact")
	c.NoError(s.PutMemoryBlock(ctx, b), "insert artifact before its child exists")
	other := b
	other.Body = "replacement"
	c.ErrorIs(s.PutMemoryBlock(ctx, other), ErrMemoryBlockExists, "refuse overwrite")
	got, found, err := s.MemoryBlock(ctx, b.ChildID)
	c.NoError(err, "read persisted artifact")
	c.True(found, "artifact present")
	c.EqDeep(b, got, "stored bytes and digest are unchanged")
}

func TestMemoryBlockIneligibleFound(t *testing.T) {
	s, _ := testStore(t)
	c := assert.NewAborting(t)
	ctx := context.Background()
	digest := sha256.Sum256(nil)
	b := recall.MemoryBlock{ChildID: "c_" + uuid.NewString(), RendererVersion: recall.RendererVersion, Rule: recall.RuleNone, Digest: digest[:]}
	c.NoError(s.PutMemoryBlock(ctx, b), "insert ineligible artifact with nullable fields")
	got, found, err := s.MemoryBlock(ctx, b.ChildID)
	c.NoError(err, "read ineligible artifact")
	c.True(found, "deliberately empty artifact is present")
	c.EqDeep(b, got, "round trip with no owner, project or body")
}
