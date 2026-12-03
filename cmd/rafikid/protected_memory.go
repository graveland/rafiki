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

// Classification is only needed for the fallback guard. The store owns
// existing-key validation, including noncanonical child IDs.
func protectedMemoryKey(path string) bool {
	return recall.ValidWritePath(path) == nil && recall.ClassifyKey(path) != recall.KeyOrdinary
}

func memoryKeyAccess(ctx context.Context, st recall.Store, path string) error {
	if !protectedMemoryKey(path) {
		return nil
	}
	if recall.ActorFromContext(ctx).Kind == recall.ActorInvalid {
		return recall.ErrInvalidScope
	}
	return requireGuardedMemory(st)
}

// The protected store and observer arrive together. In their absence don't
// execute a protected operation against an unguarded backend.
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

// Protected row writes require the receipt accessor as well as the guarded store.
func memoryMutationAccess(ctx context.Context, st recall.Store, path string) error {
	if err := memoryKeyAccess(ctx, st, path); err != nil {
		return err
	}
	if protectedMemoryKey(path) {
		if _, ok := any(recall.Memory{}).(interface {
			WriteReviewDisposition() recall.ReviewDisposition
		}); !ok {
			return connectapi.ErrMemoryGuardUnavailable
		}
	}
	return nil
}

func deleteMemoryWithReview(ctx context.Context, st recall.Store, path string) (recall.ReviewDisposition, error) {
	if err := memoryKeyAccess(ctx, st, path); err != nil {
		return recall.ReviewNone, err
	}
	a := recall.ActorFromContext(ctx)
	ctx = recall.WithWriterChild(ctx, a.ChildID)
	if reviewer, ok := st.(interface {
		DeleteMemoryWithReview(context.Context, string, string) (recall.ReviewDisposition, error)
	}); ok {
		return reviewer.DeleteMemoryWithReview(ctx, a.OwnerUserID, path)
	}
	if protectedMemoryKey(path) {
		return recall.ReviewNone, connectapi.ErrMemoryGuardUnavailable
	}
	return recall.ReviewNone, st.DeleteMemory(ctx, a.OwnerUserID, path)
}
