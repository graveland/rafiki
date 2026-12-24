// SPDX-License-Identifier: Apache-2.0

package questions

import (
	"context"
	"errors"
)

// The store's refusals. They are sentinels so a face can map them to one
// wire-level answer without reading their text.
var (
	// ErrNotFound means no question with that id belongs to the caller's owner.
	// A foreign id and a missing one are the same answer, deliberately.
	ErrNotFound = errors.New("questions: not found")
	// ErrStale means the caller named a revision the question has moved past.
	// Nothing was written.
	ErrStale = errors.New("questions: question changed")
	// ErrNotOpen means the question is final, so it cannot be edited, answered
	// or withdrawn. Replies remain allowed.
	ErrNotOpen = errors.New("questions: question is not open")
	// ErrNotAsker means the caller is not the child that asked this question.
	ErrNotAsker = errors.New("questions: not the asker")
	// ErrGroup means a group precondition failed: an id outside the group, a
	// question not awaiting the operator, a missing recommendation, or a list
	// that repeats an id. AnswerGroup writes nothing when it is returned.
	ErrGroup = errors.New("questions: group precondition failed")
)

// Store is the question record's storage contract.
//
// Every method that names an owner filters by it before anything else, so a
// foreign id answers exactly like a missing one. The four methods that name
// only an asker (ReseqOpenForAsker, HasOpenOperatorTurn, CatchUp, ClosedAskers) are
// scoped by that child instead: a child id is unique across owners. Every write
// is one transaction, and every write that can deliver returns whether it
// inserted the asker's inbox row, so the caller can kick delivery after the
// commit. The question it returns names the asker (AskedBy), which is the child
// to kick.
//
// Every returned Question carries its Events in seq order. A write that
// delivered also carries the advanced DeliveredSeq, so a caller publishing the
// returned record publishes the state that committed.
type Store interface {
	// Create writes a new question and its create event. askerName is the
	// asker's name at creation. An empty in.Ledger defaults to the asker's own
	// child ledger, the way task_add defaults.
	Create(ctx context.Context, owner, asker, askerName string, in CreateInput) (Question, error)

	// Update rewrites an open question the asker owns, bumping its revision.
	Update(ctx context.Context, owner, asker, id string, expectRev int64, in UpdateInput) (Question, error)

	// Reply appends a thread entry. An asker's reply bumps the revision; an
	// operator's does not, and is delivered to the asker.
	Reply(ctx context.Context, owner string, actor Actor, id string, rev int64, text string) (Question, bool, error)

	// Answer records the operator's final decision and delivers it.
	Answer(ctx context.Context, owner, user, id string, rev int64, key, text string) (Question, bool, error)

	// AnswerGroup accepts the recommended option for exactly the listed
	// questions, in one transaction. It refuses the whole call unless every id
	// is distinct, in the group, open, awaiting the operator, at the listed
	// revision and carrying a recommendation. It never answers a question the
	// caller did not list.
	AnswerGroup(ctx context.Context, owner, user, groupID string, items []GroupItem) ([]Question, bool, error)

	// Withdraw closes an open question without an answer. An operator's
	// withdrawal is delivered; the asker's is not.
	Withdraw(ctx context.Context, owner string, actor Actor, id string, expectRev int64) (Question, bool, error)

	// Get returns one question with its thread.
	Get(ctx context.Context, owner, id string) (Question, error)

	// List returns a page of questions ordered by creation, and the token for
	// the next page (empty at the end). The turn filter is computed by the
	// store from the thread, not from a stored column.
	List(ctx context.Context, owner string, f ListFilter) ([]Question, string, error)

	// ReseqOpenForAsker advances the seq of one asker's open questions and
	// returns them, oldest first. It is for a change that lives outside the
	// record (the asker closing): watchers apply only a higher seq, so without
	// one the republished question is discarded.
	ReseqOpenForAsker(ctx context.Context, askedBy string) ([]Question, error)

	// HasOpenOperatorTurn reports whether the asker has an open question
	// waiting on the operator, and the newest such question's title.
	HasOpenOperatorTurn(ctx context.Context, askedBy string) (bool, string, error)

	// ClosedAskers reports which of the given askers have a DURABLY closed
	// child row (conversations.child.closed_at set). A row that does not exist,
	// or exists and is not closed, is absent from the result: an asker owned by
	// another daemon and absent from this daemon's live store is still
	// reachable, so a client must not disable reply for it. Closure is durable
	// state, never a question of which daemon holds the child in memory.
	ClosedAskers(ctx context.Context, askedBy []string) (map[string]bool, error)

	// CatchUp delivers everything an asker has not been given yet, one
	// transaction per question, and reports whether it inserted any inbox row.
	// It covers a question answered while another daemon owned the asker.
	CatchUp(ctx context.Context, askedBy string) (bool, error)
}
