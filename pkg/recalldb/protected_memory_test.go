// SPDX-License-Identifier: Apache-2.0

package recalldb

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/recall"
)

func humanMemoryContext(ctx context.Context, owner string) context.Context {
	return recall.WithActor(ctx, recall.Actor{Kind: recall.ActorHuman, OwnerUserID: owner})
}

func pendingProof(p recall.PendingMemory) recall.ReviewProof {
	return recall.ReviewProof{ID: p.ID, ExpectReviewGeneration: p.ReviewGeneration, ExpectLiveSHA256: recall.MemorySHA256(p.LiveBody), ExpectPendingSHA256: recall.MemorySHA256(p.PendingBody)}
}

// contentChanges collects the changes to live content, and checks that the
// announcement of a proposal carries none of its text.
func contentChanges(c *assert.C, changes *[]recall.Change) func(recall.Change) {
	return func(change recall.Change) {
		if change.Op == recall.OpProposal {
			c.Eq("", change.FirstLine)
			c.True(change.HumanOnly())
			return
		}
		*changes = append(*changes, change)
	}
}

func TestProtectedMemoryTransitionsAndVisibility(t *testing.T) {
	c := assert.NewAborting(t)
	st, owner := memoryFixture(t)
	h := humanMemoryContext(t.Context(), owner)
	a := recall.WithActor(t.Context(), recall.Actor{Kind: recall.ActorChildAgent, OwnerUserID: owner, ChildID: "c_test"})
	foreign := humanMemoryContext(t.Context(), insertUser(t, st.pool, "foreign-review"))
	var changes []recall.Change
	obs := recall.Observing(st, contentChanges(c, &changes))
	review := obs.(recall.MemoryReviewStore)
	rule := recall.Memory{Path: "user.auto-load.rules", Body: "publishedtext", Meta: []byte(`{"flag":true}`)}
	put := func(ctx context.Context, m recall.Memory, o recall.PutOpts) recall.Memory {
		out, err := obs.PutMemory(ctx, owner, m, o)
		c.NoError(err)
		return out
	}
	live := put(h, rule, recall.PutOpts{})
	proposed := rule
	proposed.Body = "proposalsecret\n  é"
	proposed.Meta = nil
	_, err := obs.PutMemory(t.Context(), owner, proposed, recall.PutOpts{Writer: recall.Writer{ChildID: "c_test"}})
	c.ErrorIs(err, recall.ErrNoOwner)
	_, err = obs.PutMemory(foreign, owner, proposed, recall.PutOpts{})
	c.ErrorIs(err, recall.ErrNoOwner)
	wrongVersion := live.Version + 1
	_, err = obs.PutMemory(a, owner, proposed, recall.PutOpts{ExpectVersion: &wrongVersion})
	c.ErrorIs(err, recall.ErrVersionMismatch)
	bad := proposed
	bad.Meta = []byte(`{"flag":false}`)
	_, err = obs.PutMemory(a, owner, bad, recall.PutOpts{})
	c.ErrorIs(err, recall.ErrInvalidInstruction)
	bad = proposed
	bad.ValidUntil = new(time.Now())
	for _, ctx := range []context.Context{h, a} {
		_, err = obs.PutMemory(ctx, owner, bad, recall.PutOpts{})
		c.ErrorIs(err, recall.ErrInvalidInstruction)
	}
	receipt := put(a, proposed, recall.PutOpts{ExpectVersion: &live.Version, ExpectMemoryID: &live.ID, Writer: recall.Writer{ChildID: "spoof"}})
	type proposalReceipt interface {
		WriteReviewDisposition() recall.ReviewDisposition
	}
	c.Eq(recall.ReviewPending, any(receipt).(proposalReceipt).WriteReviewDisposition())
	encoded, err := json.Marshal(receipt)
	c.NoError(err)
	c.True(!strings.Contains(string(encoded), "ReviewDisposition"))
	c.True(!strings.Contains(string(encoded), "proposalsecret"))
	c.Eq(live.Version, receipt.Version)
	c.Eq(live.Body, receipt.Body)
	c.EqDeep(live.Meta, receipt.Meta)
	c.Eq(1, len(changes))
	for _, read := range []func(context.Context, string, string) (recall.Memory, error){obs.GetMemory, obs.InspectMemory} {
		effective, err := read(a, owner, rule.Path)
		c.NoError(err)
		c.Eq(proposed.Body, effective.Body)
		c.Eq(recall.ReviewNone, effective.WriteReviewDisposition(), "effective read is not a proposal receipt")
		c.True(effective.ReadAt == nil, "reading pending text must not update read_at")
		got, err := read(h, owner, rule.Path)
		c.NoError(err)
		c.Eq(live.Body, got.Body)
		c.Eq(recall.ReviewNone, got.WriteReviewDisposition(), "human read is not a proposal receipt")
	}
	got, err := obs.MemoryByID(a, owner, live.ID)
	c.NoError(err)
	c.Eq(live.Body, got.Body)
	c.Eq(recall.ReviewNone, got.WriteReviewDisposition())
	c.True(got.ReadAt == nil)
	placeholder := proposed
	placeholder.Path = testSiblingKey(placeholder.Path, "placeholder")
	pendingOnly := put(a, placeholder, recall.PutOpts{})
	c.Eq("", pendingOnly.Body)
	c.Eq(1, len(changes))
	_, err = obs.MemoryByID(a, owner, pendingOnly.ID)
	c.ErrorIs(err, recall.ErrNotFound)
	_, err = obs.InspectMemory(h, owner, placeholder.Path)
	c.ErrorIs(err, recall.ErrNotFound)
	c.ErrorIs(obs.DeleteMemory(a, owner, placeholder.Path), recall.ErrPendingLocked)
	tree, err := st.MemoryTree(a, owner, "user.auto-load", recall.TreeOpts{})
	c.NoError(err)
	c.Eq(2, len(tree.Rows))
	for _, row := range tree.Rows {
		c.Eq(recall.ReviewNone, row.WriteReviewDisposition())
		if row.ID == live.ID {
			c.Eq(live.Body, row.Body)
		} else {
			c.Eq(pendingOnly.ID, row.ID)
			c.Eq("", row.Body)
		}
	}
	embeds, err := st.pendingMemoryEmbeds(t.Context(), "model", "", false, 25)
	c.NoError(err)
	c.Eq(1, len(embeds))
	c.True(strings.HasSuffix(embeds[0].Text, live.Body))
	hits, err := st.SearchBM25(a, recall.SearchQuery{MemoryOwner: owner, Text: "proposalsecret", Limit: 10}, recall.SourceMemory)
	c.NoError(err)
	c.Eq(0, len(hits))
	hits, err = st.SearchBM25(a, recall.SearchQuery{MemoryOwner: owner, Text: live.Body}, recall.SourceMemory)
	c.NoError(err)
	c.Eq(1, len(hits))
	c.True(strings.Contains(hits[0].Snippet, live.Body))
	c.True(!strings.Contains(hits[0].Snippet, "proposalsecret"))
	page, err := review.ListPendingMemories(h, recall.LifecyclePage{Limit: 1})
	c.NoError(err)
	c.Eq(1, len(page.Pending))
	c.True(page.NextPageToken != "")
	second, err := review.ListPendingMemories(h, recall.LifecyclePage{Limit: 1, PageToken: page.NextPageToken})
	c.NoError(err)
	c.Eq(1, len(second.Pending))
	c.Eq("", second.NextPageToken)
	for _, token := range []string{uuid.NewString(), uuid.Nil.String()} {
		bad, err := review.ListPendingMemories(h, recall.LifecyclePage{Limit: 1, PageToken: token})
		c.ErrorIs(err, recall.ErrTreePage)
		c.Len(bad.Pending, 0)
		c.Eq("", bad.NextPageToken)
	}
	page.Pending = append(page.Pending, second.Pending...)
	var p, q recall.ReviewProof
	for _, candidate := range page.Pending {
		c.Eq("c_test", candidate.Proposer.ChildID)
		if candidate.ID == live.ID {
			p = pendingProof(candidate)
		} else {
			q = pendingProof(candidate)
		}
	}
	_, err = review.ListPendingMemories(a, recall.LifecyclePage{})
	c.ErrorIs(err, recall.ErrProtectedMemory)
	_, err = review.ApproveMemory(foreign, p)
	c.ErrorIs(err, recall.ErrStaleReview)
	_, err = review.RejectMemory(a, p)
	c.ErrorIs(err, recall.ErrProtectedMemory)
	_, err = review.ApproveMemory(t.Context(), p)
	c.ErrorIs(err, recall.ErrProtectedMemory)
	for _, ctx := range []context.Context{a, h} {
		_, err = obs.PutMemory(ctx, owner, rule, recall.PutOpts{})
		c.ErrorIs(err, recall.ErrPendingLocked)
		_, err = obs.EditMemory(ctx, owner, rule.Path, live.Body, "edit", recall.Writer{})
		c.ErrorIs(err, recall.ErrPendingLocked)
		_, err = obs.AppendMemory(ctx, owner, rule.Path, "append", recall.Writer{})
		c.ErrorIs(err, recall.ErrPendingLocked)
		_, err = obs.VerifyMemory(ctx, owner, rule.Path)
		c.ErrorIs(err, recall.ErrPendingLocked)
		_, err = obs.CopyMemory(ctx, owner, rule.Path, "p.out", recall.Writer{})
		c.ErrorIs(err, recall.ErrPendingLocked)
		c.ErrorIs(obs.DeleteMemory(ctx, owner, rule.Path), recall.ErrPendingLocked)
	}
	badLive := p
	badLive.ExpectLiveSHA256 = recall.MemorySHA256(live.Body + " ")
	badPending := p
	badPending.ExpectPendingSHA256 = recall.MemorySHA256(strings.TrimSpace(proposed.Body) + "\n")
	for _, bad := range []recall.ReviewProof{badLive, badPending} {
		_, err = review.RejectMemory(h, bad)
		c.ErrorIs(err, recall.ErrStaleReview)
		_, err = review.ApproveMemory(h, bad)
		c.ErrorIs(err, recall.ErrStaleReview)
	}
	_, err = review.RejectMemory(h, p)
	c.NoError(err)
	_, err = review.ApproveMemory(h, p)
	c.ErrorIs(err, recall.ErrStaleReview)
	rejected, err := review.RejectMemory(h, q)
	c.NoError(err)
	c.True(rejected.Memory == nil && rejected.BatchID != "")
	c.Eq(1, len(changes))
	recreated := put(h, placeholder, recall.PutOpts{ExpectVersion: new(int64)})
	c.True(recreated.ID != pendingOnly.ID)
	_, err = review.ApproveMemory(h, q)
	c.ErrorIs(err, recall.ErrStaleReview)
	put(a, proposed, recall.PutOpts{ExpectVersion: &live.Version})
	_, err = review.ApproveMemory(h, p)
	c.ErrorIs(err, recall.ErrStaleReview)
	_, err = review.RejectMemory(h, p)
	c.ErrorIs(err, recall.ErrStaleReview)
	page, err = review.ListPendingMemories(h, recall.LifecyclePage{})
	c.NoError(err)
	c.Eq(1, len(page.Pending))
	c.True(page.Pending[0].ReviewGeneration > p.ExpectReviewGeneration)
	approved, err := review.ApproveMemory(h, pendingProof(page.Pending[0]))
	c.NoError(err)
	c.Eq(live.Version+1, approved.Memory.Version)
	c.Eq(proposed.Body, approved.Memory.Body)
	c.Eq(recall.ReviewNone, approved.Memory.WriteReviewDisposition(), "approved live result is not a proposal receipt")
	c.Eq(3, len(changes))
	c.Eq("proposalsecret", changes[2].FirstLine)
	type reviewedDelete interface {
		DeleteMemoryWithReview(context.Context, string, string) (recall.ReviewDisposition, error)
	}
	d := obs.(reviewedDelete)
	outcome, err := d.DeleteMemoryWithReview(a, owner, rule.Path)
	c.NoError(err)
	c.Eq(recall.ReviewPending, outcome)
	c.Eq(3, len(changes))
	outcome, err = d.DeleteMemoryWithReview(h, owner, rule.Path)
	c.ErrorIs(err, recall.ErrPendingLocked)
	c.Eq(recall.ReviewNone, outcome)
	c.Eq(3, len(changes))
	_, err = obs.GetMemory(a, owner, rule.Path)
	c.ErrorIs(err, recall.ErrNotFound)
	got, err = obs.GetMemory(h, owner, rule.Path)
	c.NoError(err)
	c.Eq(proposed.Body, got.Body)
	page, err = review.ListPendingMemories(h, recall.LifecyclePage{})
	c.NoError(err)
	c.Eq(1, len(page.Pending))
	c.Eq("", page.Pending[0].PendingBody)
	deleted, err := review.ApproveMemory(h, pendingProof(page.Pending[0]))
	c.NoError(err)
	c.True(deleted.Memory == nil)
	c.Eq(4, len(changes))
	c.Eq("delete", changes[3].Op)
	var stamped int
	c.NoError(st.pool.QueryRow(h, `SELECT count(*) FROM conversations.memory WHERE id=$1::uuid AND deleted_at IS NOT NULL AND deleted_by_kind='human' AND deleted_by_user=owner_user_id AND approved_by_user=owner_user_id AND delete_batch_id=$2::uuid`, live.ID, deleted.BatchID).Scan(&stamped))
	c.Eq(1, stamped)
	outcome, err = d.DeleteMemoryWithReview(h, owner, placeholder.Path)
	c.NoError(err)
	c.Eq(recall.ReviewNone, outcome)
	c.Eq(5, len(changes))
	c.Eq(placeholder.Path, changes[4].Path)
	outcome, err = d.DeleteMemoryWithReview(h, owner, placeholder.Path)
	c.ErrorIs(err, recall.ErrNotFound)
	c.Eq(recall.ReviewNone, outcome)
	c.Eq(5, len(changes))
}

func TestProtectedMemoryConcurrentPuts(t *testing.T) {
	c := assert.NewAborting(t)
	st, owner := memoryFixture(t)
	h := humanMemoryContext(t.Context(), owner)
	a := recall.WithActor(t.Context(), recall.Actor{Kind: recall.ActorTopLevelAgent, OwnerUserID: owner})
	for _, key := range []string{"published", "fresh"} {
		m := recall.Memory{Path: "projects.repo.auto-load.rules." + key, Body: "old"}
		if key == "published" {
			_, err := st.PutMemory(h, owner, m, recall.PutOpts{})
			c.NoError(err)
		}
		put := func(body string) func(context.Context) error {
			return func(ctx context.Context) error {
				candidate := m
				candidate.Body = body
				_, err := st.PutMemory(recall.WithActor(ctx, recall.ActorFromContext(a)), owner, candidate, recall.PutOpts{})
				return err
			}
		}
		errs := blockedMemoryWrites(t, st, func(ctx context.Context, tx pgx.Tx) error {
			return LockMemoryNamespace(ctx, tx, owner)
		}, put("left"), put("right"))
		c.True((errs[0] == nil && errors.Is(errs[1], recall.ErrPendingLocked)) || (errs[1] == nil && errors.Is(errs[0], recall.ErrPendingLocked)), "results: %v", errs)
	}
}

func TestProjectIdentityConcurrentKeysAndTransitions(t *testing.T) {
	c := assert.NewAborting(t)
	st, owner := memoryFixture(t)
	h := humanMemoryContext(t.Context(), owner)
	a := recall.WithActor(t.Context(), recall.Actor{Kind: recall.ActorTopLevelAgent, OwnerUserID: owner})
	var notice recall.Change
	review := recall.Observing(st, func(change recall.Change) { notice = change }).(recall.MemoryReviewStore)
	id := recall.ProjectIdentity{Slug: "first", Dirs: []string{"*:/path/to/../repo"}, Remotes: []string{"git@github.com:org/repo.git"}}
	first, err := review.PutProjectIdentity(h, id)
	c.NoError(err)
	c.Eq("projects.first.identity", first.Path)
	c.Eq(first.Path, notice.Path)
	_, err = st.InspectMemory(a, owner, first.Path)
	c.ErrorIs(err, recall.ErrProtectedMemory)
	_, err = st.VerifyMemory(a, owner, first.Path)
	c.ErrorIs(err, recall.ErrProtectedMemory)
	_, err = review.PutProjectIdentity(a, id)
	c.ErrorIs(err, recall.ErrProtectedMemory)
	_, err = st.CopyMemory(a, owner, first.Path, "p.copied", recall.Writer{})
	c.ErrorIs(err, recall.ErrProtectedMemory)
	_, err = st.CopyMemory(h, owner, first.Path, "projects.dupe.identity", recall.Writer{})
	c.ErrorIs(err, recall.ErrInvalidProjectIdentity)
	second, err := st.MoveMemory(h, owner, first.Path, "projects.second.identity", recall.Writer{}, &first.ID)
	c.NoError(err)
	var replaced bool
	c.NoError(st.pool.QueryRow(h, `SELECT moved_to_memory_id=$2::uuid AND deleted_by_kind='human' AND deleted_by_user=owner_user_id AND delete_batch_id IS NOT NULL FROM conversations.memory WHERE id=$1::uuid`, first.ID, second.ID).Scan(&replaced))
	c.True(replaced)
	out, err := st.MoveMemory(h, owner, second.Path, "ordinary.mapping", recall.Writer{}, &second.ID)
	c.NoError(err)
	_, err = st.MoveMemory(a, owner, out.Path, "projects.denied.identity", recall.Writer{}, nil)
	c.ErrorIs(err, recall.ErrProtectedMemory)
	_, err = st.PutMemory(h, owner, recall.Memory{Path: "projects.malformed.identity", Meta: []byte(`{"dirs":[null]}`)}, recall.PutOpts{})
	c.ErrorIs(err, recall.ErrInvalidProjectIdentity)
	_, err = st.CopyMemory(h, owner, out.Path, "projects.valid.identity", recall.Writer{})
	c.NoError(err)
	c.NoError(st.DeleteMemory(h, owner, "projects.valid.identity"))
	// Concurrent candidates are different live-key rows, so the live-key
	// uniqueness constraint and per-row locks cannot serialize their mappings.
	for _, duplicate := range []string{"dirs", "remotes"} {
		create := func(slug string) func(context.Context) error {
			return func(ctx context.Context) error {
				candidate := recall.ProjectIdentity{Slug: slug}
				if duplicate == "dirs" {
					candidate.Dirs = []string{"*:/contested"}
				} else {
					candidate.Remotes = []string{"org/contested"}
				}
				_, err := st.PutProjectIdentity(humanMemoryContext(ctx, owner), candidate)
				return err
			}
		}
		errs := blockedMemoryWrites(t, st, func(ctx context.Context, tx pgx.Tx) error { return LockMemoryNamespace(ctx, tx, owner) }, create(duplicate+"-left"), create(duplicate+"-right"))
		c.True((errs[0] == nil && errors.Is(errs[1], recall.ErrInvalidProjectIdentity)) || (errs[1] == nil && errors.Is(errs[0], recall.ErrInvalidProjectIdentity)), "results: %v", errs)
	}
}

func TestProtectedMemoryTransfersAndEmbeddingFence(t *testing.T) {
	c := assert.NewAborting(t)
	st, owner := memoryFixture(t)
	h := humanMemoryContext(t.Context(), owner)
	a := recall.WithActor(t.Context(), recall.Actor{Kind: recall.ActorTopLevelAgent, OwnerUserID: owner})
	var changes []recall.Change
	obs := recall.Observing(st, contentChanges(c, &changes))
	p := recall.Memory{Path: "work.a", Body: "transfer", Meta: []byte(`{"custom":true}`)}
	src, err := obs.PutMemory(h, owner, p, recall.PutOpts{})
	c.NoError(err)
	copied, err := obs.CopyMemory(a, owner, "work.a", "projects.repo.auto-load.copy", recall.Writer{})
	c.NoError(err)
	c.Eq(recall.ReviewPending, copied.WriteReviewDisposition())
	c.Eq("", copied.Body)
	c.Eq(1, len(changes))
	_, err = obs.CopyMemory(a, owner, "work.a", copied.Path, recall.Writer{})
	c.ErrorIs(err, recall.ErrPendingLocked)
	moved, err := obs.MoveMemory(a, owner, "work.a", "user.auto-load.moved", recall.Writer{}, &src.ID)
	c.NoError(err)
	c.Eq(recall.ReviewPending, moved.WriteReviewDisposition())
	c.Eq("", moved.Body)
	c.Eq(2, len(changes))
	c.Eq("delete", changes[1].Op)
	c.Eq("", changes[1].FirstLine)
	var stamp bool
	c.NoError(st.pool.QueryRow(a, `SELECT moved_to_memory_id=$2::uuid AND deleted_by_kind='top_level_agent' AND deleted_by_user=owner_user_id AND delete_batch_id IS NOT NULL FROM conversations.memory WHERE id=$1::uuid`, src.ID, moved.ID).Scan(&stamp))
	c.True(stamp)
	p.Path = "user.auto-load.live"
	live, err := obs.PutMemory(h, owner, p, recall.PutOpts{})
	c.NoError(err)
	_, err = obs.MoveMemory(a, owner, live.Path, "work.back", recall.Writer{}, nil)
	c.ErrorIs(err, recall.ErrProtectedMemory)
	out, err := obs.CopyMemory(a, owner, live.Path, "work.back", recall.Writer{})
	c.NoError(err)
	c.Eq(live.Body, out.Body)
	p.Path = "work.expire"
	p.ValidUntil = new(time.Now())
	_, err = st.PutMemory(h, owner, p, recall.PutOpts{})
	c.NoError(err)
	_, err = st.CopyMemory(h, owner, p.Path, testSiblingKey(live.Path, "no-expiry"), recall.Writer{})
	c.ErrorIs(err, recall.ErrInvalidInstruction)
	_, err = st.CopyMemory(a, owner, p.Path, testSiblingKey(live.Path, "no-expiry"), recall.Writer{})
	c.ErrorIs(err, recall.ErrInvalidInstruction)
	p.Path = "User.auto-load.case"
	p.ValidUntil = nil
	ordinary, err := st.PutMemory(a, owner, p, recall.PutOpts{})
	c.NoError(err)
	c.Eq(recall.ReviewNone, ordinary.WriteReviewDisposition())
	// A live input fetched before a proposal is still valid; fabricated pending
	// bytes and embeds spanning a subsequently approved live change are not.
	old := recall.EmbedItem{ID: live.ID, Source: recall.SourceMemory, Text: live.Path + "\n\n" + live.Body}
	edit, err := obs.EditMemory(a, owner, live.Path, live.Body, "different", recall.Writer{})
	c.NoError(err)
	c.Eq(live.Body, edit.Body)
	c.Eq(recall.ReviewPending, edit.WriteReviewDisposition())
	fabricated := old
	fabricated.Text = live.Path + "\n\ndifferent"
	blank := recall.EmbedItem{ID: copied.ID, Source: recall.SourceMemory, Text: copied.Path + "\n\n"}
	vec := [][]float32{{1, 0, 0}}
	c.NoError(st.SetEmbeddings(a, "reject", []recall.EmbedItem{fabricated}, vec))
	c.NoError(st.SetEmbeddings(a, "reject", []recall.EmbedItem{blank}, vec))
	var n int
	c.NoError(st.pool.QueryRow(a, `SELECT count(*) FROM conversations.memory WHERE embedding_model='reject'`).Scan(&n))
	c.Eq(0, n)
	c.NoError(st.SetEmbeddings(a, "accept", []recall.EmbedItem{old}, vec))
	c.NoError(st.pool.QueryRow(a, `SELECT count(*) FROM conversations.memory WHERE embedding_model='accept'`).Scan(&n))
	c.Eq(1, n)
	review := obs.(recall.MemoryReviewStore)
	page, err := review.ListPendingMemories(h, recall.LifecyclePage{})
	c.NoError(err)
	for _, row := range page.Pending {
		if row.ID == live.ID {
			_, err := review.ApproveMemory(h, pendingProof(row))
			c.NoError(err)
		}
	}
	c.NoError(st.SetEmbeddings(a, "reject", []recall.EmbedItem{old}, vec))
	c.NoError(st.pool.QueryRow(a, `SELECT count(*) FROM conversations.memory WHERE embedding_model IS NOT NULL`).Scan(&n))
	c.Eq(0, n)
	appended, err := obs.AppendMemory(a, owner, live.Path, "line", recall.Writer{})
	c.NoError(err)
	c.Eq("different", appended.Body)
	c.Eq(recall.ReviewPending, appended.WriteReviewDisposition())
	effective, err := obs.GetMemory(a, owner, live.Path)
	c.NoError(err)
	c.Eq("different\nline", effective.Body)
}

func TestProtectedMemoryWaitsForActualPendingState(t *testing.T) {
	c := assert.NewAborting(t)
	st, owner := memoryFixture(t)
	h := humanMemoryContext(t.Context(), owner)
	m := recall.Memory{Path: "user.auto-load.race.rule", Body: "same text"}
	live, err := st.PutMemory(h, owner, m, recall.PutOpts{})
	c.NoError(err)
	// The blocker does not take the namespace lock (it acts as a DB fixture).
	// Its pending write is uncommitted; a pre-read would see a live unset row.
	errs := blockedMemoryWrites(t, st, func(ctx context.Context, tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `UPDATE conversations.memory SET pending_body='pending',pending_by_kind='top_level_agent',pending_at=now(),review_generation=nextval('conversations.memory_review_generation_seq') WHERE id=$1::uuid`, live.ID)
		return err
	}, func(ctx context.Context) error {
		_, err := st.PutMemory(humanMemoryContext(ctx, owner), owner, m, recall.PutOpts{})
		return err
	}, func(ctx context.Context) error {
		_, err := st.VerifyMemory(humanMemoryContext(ctx, owner), owner, m.Path)
		return err
	})
	for _, err := range errs {
		c.ErrorIs(err, recall.ErrPendingLocked)
	}
	_, err = st.DeleteMemoryTree(h, owner, m.Path, new(int32(1)))
	c.ErrorIs(err, recall.ErrPendingLocked)
	_, err = st.DeleteMemoriesByID(h, owner, []string{live.ID})
	c.ErrorIs(err, recall.ErrPendingLocked)
}
