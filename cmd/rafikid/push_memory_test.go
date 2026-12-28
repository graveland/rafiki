// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5"

	"go.graveland.dev/rafiki/pkg/push"
	"go.graveland.dev/rafiki/pkg/recall"
	"go.graveland.dev/rafiki/pkg/recalldb"
)

// memories returns the memory store of the fixture's user, whose phone takes
// proposals from now on, with the context of an agent and of the user.
func (f *pushFixture) memories() (store *recalldb.Store, agent, human context.Context) {
	f.t.Helper()
	d := f.phone()
	d.Kinds = push.Kinds
	_, err := f.service.Put(f.t.Context(), f.caller, d)
	f.c.NoError(err)
	f.step()
	f.t.Cleanup(func() {
		_, _ = f.pool.Exec(context.Background(), `DELETE FROM conversations.memory WHERE owner_user_id = $1::uuid`, f.caller.Owner)
	})
	store = recalldb.New(f.pool)
	store.SetProposalQueue(f.service.store)
	as := func(kind recall.ActorKind, child string) context.Context {
		return recall.WithActor(f.t.Context(), recall.Actor{Kind: kind, OwnerUserID: f.caller.Owner, ChildID: child})
	}
	return store, as(recall.ActorChildAgent, "c_push"), as(recall.ActorHuman, "")
}

func (f *pushFixture) decide(store *recalldb.Store, human context.Context, path string, approve bool) {
	f.t.Helper()
	page, err := store.ListPendingMemories(human, recall.LifecyclePage{})
	f.c.NoError(err)
	for _, p := range page.Pending {
		if p.Path != path {
			continue
		}
		proof := recall.ReviewProof{ID: p.ID, ExpectReviewGeneration: p.ReviewGeneration,
			ExpectLiveSHA256: recall.MemorySHA256(p.LiveBody), ExpectPendingSHA256: recall.MemorySHA256(p.PendingBody)}
		if approve {
			_, err = store.ApproveMemory(human, proof)
		} else {
			_, err = store.RejectMemory(human, proof)
		}
		f.c.NoError(err)
		return
	}
	f.t.Fatalf("no proposal for %s", path)
}

// ended checks that the phone gets the number count and hears that id is closed.
func (f *pushFixture) ended(count int, id string) {
	f.t.Helper()
	got := f.step()
	f.c.Eq(2, len(got))
	for _, seen := range got {
		if seen.Kind == "count" {
			f.c.Eq(count, *seen.Count)
		} else {
			f.c.EqDeep([]string{id}, f.open(seen).Closed)
		}
	}
}

func TestPushTellsOfProposalsAndTheirEnd(t *testing.T) {
	f := newPushFixture(t)
	store, agent, human := f.memories()
	propose := func(path, body string) recall.Memory {
		t.Helper()
		m, err := store.PutMemory(agent, f.caller.Owner, recall.Memory{Path: path, Body: body}, recall.PutOpts{})
		f.c.NoError(err)
		return m
	}
	f.ask("one")
	f.step()
	style, deploy := propose("user.auto-load.style", "Be terse."), propose("user.auto-load.deploy", "Deploy on Friday.")
	got := f.step()
	f.c.Eq(1, len(got), "one notification for the proposals of one agent")
	m := f.open(got[0])
	f.c.True(m.Kind == push.KindMemory && m.ID == style.ID && m.Title == "user.auto-load.style" && m.Body == "Be terse." && m.AgentID == "c_push", "%+v", m)
	f.c.EqDeep([]string{deploy.ID}, m.Also)
	f.c.Eq(3, *got[0].Count)

	// A rejected new memory leaves a tombstone, and an approved one stays.
	f.decide(store, human, "user.auto-load.deploy", false)
	f.ended(2, deploy.ID)
	f.decide(store, human, "user.auto-load.style", true)
	f.ended(1, style.ID)

	f.c.NoError(store.DeleteMemory(agent, f.caller.Owner, "user.auto-load.style"))
	got = f.step()
	f.c.Eq(1, len(got))
	m = f.open(got[0])
	f.c.True(m.ID == style.ID && m.Body == "" && len(m.Closed) == 0, "a proposed deletion has no text: %+v", m)
	f.c.Eq(0, len(f.step()), "nothing is said twice")
}

func TestPushSaysNothingOfADecidedProposal(t *testing.T) {
	f := newPushFixture(t)
	store, agent, human := f.memories()
	_, err := store.PutMemory(agent, f.caller.Owner, recall.Memory{Path: "user.auto-load.style", Body: "x"}, recall.PutOpts{})
	f.c.NoError(err)
	f.decide(store, human, "user.auto-load.style", true)
	f.c.Eq(0, len(f.step()))
	_, err = store.PutMemory(human, f.caller.Owner, recall.Memory{Path: "user.auto-load.style", Body: "y"}, recall.PutOpts{})
	f.c.NoError(err)
	f.c.Eq(0, len(f.step()), "what the user writes needs no approval")
}

type brokenProposals struct{}

func (brokenProposals) ProposalChangedTx(ctx context.Context, tx pgx.Tx, _ recalldb.Proposal) error {
	_, err := tx.Exec(ctx, `SELECT 1/0`)
	return err
}

func TestAFailingQueueDoesNotCostTheProposal(t *testing.T) {
	f := newPushFixture(t)
	store, agent, human := f.memories()
	store.SetProposalQueue(brokenProposals{})
	_, err := store.PutMemory(agent, f.caller.Owner, recall.Memory{Path: "user.auto-load.style", Body: "x"}, recall.PutOpts{})
	f.c.NoError(err)
	f.decide(store, human, "user.auto-load.style", true)
}
