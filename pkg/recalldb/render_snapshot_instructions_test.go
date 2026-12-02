// SPDX-License-Identifier: Apache-2.0

package recalldb

import (
	"testing"

	"github.com/google/uuid"
	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/recall"
)

func TestAutoLoadSnapshotPinsIdentityAndPublishedRows(t *testing.T) {
	s, pool := testStore(t)
	ck := assert.NewAborting(t)
	ctx := t.Context()
	owner := insertUser(t, pool, uuid.NewString())
	_, err := pool.Exec(ctx, `INSERT INTO conversations.memory(owner_user_id,path,name,body,meta,valid_until)
 VALUES ($1,'projects.demo','identity','anchor','{"dirs":["*:/demo"]}',NULL),
 ($1,'user.auto-load','expired','expired','{}',now()-interval '1 second'),
 ($1,'projects.demo.auto-load','live','old body','{}',NULL)`, owner)
	ck.NoError(err)
	ck.NoError(s.WithRenderSnapshot(ctx, owner, func(r RenderReader) error {
		ids, err := r.Identities(ctx)
		ck.NoError(err)
		ck.Eq("demo", ids[0].Slug)
		_, err = pool.Exec(ctx, `UPDATE conversations.memory SET body='new body' WHERE owner_user_id=$1 AND name='live'`, owner)
		ck.NoError(err)
		rows, more, err := r.Instructions(ctx, "demo", false)
		ck.NoError(err)
		ck.Eq(0, more)
		ck.Eq(1, len(rows))
		ck.Eq("old body", rows[0].Body)
		_, _, err = r.Instructions(ctx, "demo", true)
		ck.ErrorIs(err, recall.ErrNoOwner)
		return nil
	}))
	_, err = pool.Exec(ctx, `INSERT INTO conversations.memory(owner_user_id,path,name,body) SELECT $1,'user.auto-load','test-'||i,'text'
 FROM generate_series(1,$2) i`, owner, recall.InstructionScanLimit+6)
	ck.NoError(err)
	ck.NoError(s.WithRenderSnapshot(ctx, owner, func(r RenderReader) error {
		rows, more, err := r.Instructions(ctx, "demo", false)
		ck.NoError(err)
		ck.Eq(2, more)
		ck.Eq(recall.InstructionScanLimit+recall.InstructionNoticeKeys, len(rows))
		got := recall.Render(recall.RenderInput{Instructions: rows, InstructionMore: more})
		ck.StrContains(got.AutoLoadText, rows[recall.InstructionScanLimit].Name)
		ck.StrContains(got.AutoLoadText, "(2 more omitted)")
		ck.Eq(7, got.Stats.AutoLoadOmitted)
		ck.Eq("user.auto-load", rows[0].Path)
		return nil
	}))
}
