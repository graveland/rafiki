// SPDX-License-Identifier: Apache-2.0

package recalldb

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/recall"
)

func TestAutoLoadRealReviewTransitionsAcrossSnapshot(t *testing.T) {
	s, pool := testStore(t)
	ck := assert.NewAborting(t)
	ctx := t.Context()
	owner := insertUser(t, pool, uuid.NewString())
	human := recall.WithActor(ctx, recall.Actor{Kind: recall.ActorHuman, OwnerUserID: owner})
	agent := recall.WithActor(ctx, recall.Actor{Kind: recall.ActorTopLevelAgent, OwnerUserID: owner})
	const path = "user.auto-load"
	put := func(ctx context.Context, name, body string) {
		_, err := s.PutMemory(ctx, owner, recall.Memory{Path: path + "." + name, Body: body}, recall.PutOpts{})
		ck.NoError(err)
	}
	put(human, "reject", "old")
	put(human, "remove", "until approved")
	put(agent, "add", "new")
	put(agent, "reject", "never published")
	_, err := s.DeleteMemoryWithReview(agent, owner, path+"."+"remove")
	ck.NoError(err)
	proof := func(r recall.PendingMemory) recall.ReviewProof {
		return recall.ReviewProof{ID: r.ID, ExpectReviewGeneration: r.ReviewGeneration, ExpectPendingSHA256: recall.MemorySHA256(r.PendingBody), ExpectLiveSHA256: recall.MemorySHA256(r.LiveBody)}
	}
	bodies := func(r RenderReader, prospective bool) map[string]string {
		rows, more, err := r.Instructions(human, "", prospective)
		ck.NoError(err)
		ck.Eq(recall.ScanRemainder{}, more)
		out := map[string]string{}
		for _, v := range rows {
			out[recall.Leaf(v.Path)] = v.Body
		}
		return out
	}
	wantOld := map[string]string{"reject": "old", "remove": "until approved"}
	wantPreview := map[string]string{"add": "new", "reject": "never published"}
	ck.NoError(s.WithRenderSnapshot(ctx, owner, func(r RenderReader) error {
		ck.EqDeep(wantOld, bodies(r, false))
		ck.EqDeep(wantPreview, bodies(r, true))
		proposals, err := r.RenderPending(human, "")
		ck.NoError(err)
		ck.Eq(3, len(proposals))
		for _, v := range proposals {
			if recall.Leaf(v.Path) == "reject" {
				_, err = s.RejectMemory(human, proof(v))
			} else {
				_, err = s.ApproveMemory(human, proof(v))
			}
			ck.NoError(err)
		}
		ck.EqDeep(wantOld, bodies(r, false))
		ck.EqDeep(wantPreview, bodies(r, true))
		return nil
	}))
	ck.NoError(s.WithRenderSnapshot(ctx, owner, func(r RenderReader) error {
		settled := map[string]string{"add": "new", "reject": "old"}
		ck.EqDeep(settled, bodies(r, false))
		ck.EqDeep(settled, bodies(r, true))
		rows, _, err := r.Instructions(human, "", false)
		ck.NoError(err)
		rendered := recall.Render(recall.RenderInput{Instructions: rows})
		ck.StrContains(rendered.AutoLoadText, "new\n\nold")
		ck.NotStrContains(rendered.AutoLoadText, "never published")
		ck.NotStrContains(rendered.AutoLoadText, "until approved")
		return nil
	}))
	var deleted bool
	ck.NoError(pool.QueryRow(ctx, `SELECT deleted_at IS NOT NULL FROM conversations.memory WHERE owner_user_id=$1 AND path='user.auto-load.remove'`, owner).Scan(&deleted))
	ck.True(deleted)
}
