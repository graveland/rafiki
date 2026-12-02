// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"

	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/recall"
	"go.graveland.dev/rafiki/pkg/server"
)

// memoryIngressActor accepts only identities from the server authenticator.
// For a child token the authenticator already resolved the owner from the
// verified child credential and lineage. A parentless child is still a child.
// The caller selects the named-user interpretation by ingress, not the peer.
func (c *Controller) memoryIngressActor(ctx context.Context, userKind recall.ActorKind) recall.Actor {
	id := server.IdentityFromContext(ctx)
	if id == nil || id.UserID == "" {
		return recall.Actor{}
	}
	if id.IsUserCredential() {
		return recall.Actor{Kind: userKind, OwnerUserID: id.UserID}
	}
	if id.Via != server.ProvenanceChildToken || id.ChildID == "" {
		return recall.Actor{}
	}
	return recall.Actor{
		Kind: recall.ActorChildAgent, OwnerUserID: id.UserID, ChildID: id.ChildID,
		ConversationID: c.memoryChildConversation(id.ChildID),
	}
}

// Only use a daemon-known conversation ID. A fundi turn can also supply its
// own engine-stamped ID through the in-process binding. Claude's SessionID
// is not a conversation ID. Its optional attribution stays absent here.
func (c *Controller) memoryChildConversation(childID string) string {
	if c.st != nil {
		if snap, ok := c.st.Get(childID); ok && snap.Kind == protocol.KindFundi {
			return snap.SessionID
		}
	}
	return ""
}

// Control memory operations (including a lifecycle adapter) always overwrite
// any memory actor already carried by the request context.
func (c *Controller) bindControlMemoryActor(ctx context.Context) context.Context {
	return recall.WithActor(ctx, c.memoryIngressActor(ctx, recall.ActorHuman))
}

func actorMemoryWriter(ctx context.Context) recall.Writer {
	a := recall.ActorFromContext(ctx)
	return recall.Writer{ChildID: a.ChildID, ConversationID: a.ConversationID}
}

func memoryKeyAccess(ctx context.Context, st recall.Store, path, name string) error {
	if recall.ClassifyKey(path, name) == recall.KeyOrdinary {
		return nil
	}
	if recall.ActorFromContext(ctx).Kind == recall.ActorInvalid {
		return recall.ErrInvalidScope
	}
	return requireGuardedMemory(st)
}

// The protected store and observer arrive together. In their absence don't
// execute a protected operation against the historical unguarded backend.
func requireGuardedMemory(st recall.Store) error {
	if _, ok := st.(connectapi.MemoryReviewHandler); !ok {
		return connectapi.ErrMemoryGuardUnavailable
	}
	return nil
}

// Install the review/identity port off the OBSERVED store, never the raw SQL
// store used for render snapshots. No second mux or independent observer.
func wireConnectMemory(s *connectapi.Server, c *Controller) {
	if c.recall == nil {
		return
	}
	s.SetRecallManager(connectRecall{c: c})
	s.SetTreeWatcher(connectTree{c: c})
	if review, ok := c.recall.st.(connectapi.MemoryReviewHandler); ok {
		s.SetMemoryReviewHandler(review)
	}
}

// A guarded store succeeds on an agent instruction write only by staging a
// proposal, even for equal text. In particular the legacy DeleteMemory store
// signature has no result. Classify its successful receipt without re-reading
// a row (the human could already have reviewed it by then).
func agentWriteDisposition(actor recall.Actor, path, name string) recall.ReviewDisposition {
	if (actor.Kind == recall.ActorChildAgent || actor.Kind == recall.ActorTopLevelAgent) && recall.ClassifyKey(path, name) == recall.KeyInstruction {
		return recall.ReviewPending
	}
	return recall.ReviewNone
}

func (m connectRecall) MemoryDeleteDisposition(ctx context.Context, path, name string) recall.ReviewDisposition {
	return agentWriteDisposition(m.c.memoryIngressActor(ctx, recall.ActorHuman), path, name)
}

func (b *recallBinding) MemoryDeleteDisposition(_ context.Context, path, name string) recall.ReviewDisposition {
	return agentWriteDisposition(b.actor, path, name)
}
