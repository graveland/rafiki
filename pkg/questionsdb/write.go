// SPDX-License-Identifier: Apache-2.0

package questionsdb

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/jackc/pgx/v5"

	"go.graveland.dev/rafiki/pkg/questions"
)

// lockQuestion reads one question FOR UPDATE, owner first. Every decision that
// writes reads through here, so two actors racing the same question serialize
// on the row instead of both deciding from the same stale read.
func lockQuestion(ctx context.Context, tx pgx.Tx, owner, id string) (questions.Question, error) {
	q, err := scanQuestion(tx.QueryRow(ctx,
		`SELECT `+questionColumns+` FROM conversations.question q
		  WHERE q.owner = $1 AND q.id = $2 FOR UPDATE`, owner, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return questions.Question{}, notFound(id)
	}
	if err != nil {
		return questions.Question{}, fmt.Errorf("questions: lock %s: %w", id, err)
	}
	return q, nil
}

// Create writes a new question and its create event.
func (s *Store) Create(ctx context.Context, owner, asker, askerName string, in questions.CreateInput) (questions.Question, error) {
	if owner == "" {
		return questions.Question{}, &questions.ValidationError{Field: "owner", Msg: "is required"}
	}
	if asker == "" {
		return questions.Question{}, &questions.ValidationError{Field: "asked_by", Msg: "is required"}
	}
	if in.Ledger == "" {
		in.Ledger = defaultLedger(owner, asker)
	}
	if err := questions.Validate(in); err != nil {
		return questions.Question{}, err
	}
	id := newID()
	var out questions.Question
	err := s.inTx(ctx, func(tx pgx.Tx) error {
		groupID, err := resolveGroup(ctx, tx, owner, asker, in)
		if err != nil {
			return err
		}
		var group any
		if groupID != "" {
			group = groupID
		}
		if _, err := tx.Exec(ctx, `INSERT INTO conversations.question
			(id, owner, ledger, group_id, asked_by, asked_by_name, title, body, options,
			 recommended, reason, rev, seq, delivered_seq, state)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, 1, 1, 0, 'open')`,
			id, owner, in.Ledger, group, asker, askerName, in.Title, in.Body,
			optionsJSON(in.Options), in.Recommended, in.Reason); err != nil {
			return fmt.Errorf("questions: create: %w", err)
		}
		// create is seq 1 and the asker's own entry; the record carries the
		// content, so the event carries no text.
		if err := insertEvent(ctx, tx, id, 1, questions.AuthorAsker, asker, questions.EventCreate, 1, ""); err != nil {
			return err
		}
		out, err = s.get(ctx, tx, owner, id)
		if err != nil {
			return err
		}
		s.queueChange(ctx, tx, out)
		return nil
	})
	return out, err
}

// Update rewrites an open question the asker owns, bumping its revision.
func (s *Store) Update(ctx context.Context, owner, asker, id string, expectRev int64, in questions.UpdateInput) (questions.Question, error) {
	if err := questions.ValidateUpdate(in); err != nil {
		return questions.Question{}, err
	}
	var out questions.Question
	err := s.inTx(ctx, func(tx pgx.Tx) error {
		q, err := lockQuestion(ctx, tx, owner, id)
		if err != nil {
			return err
		}
		if q.AskedBy != asker {
			return fmt.Errorf("%w: question %s", questions.ErrNotAsker, id)
		}
		if !q.Open() {
			return notOpen(id)
		}
		if q.Rev != expectRev {
			return stale(id, q.Rev)
		}
		newRev, newSeq := q.Rev+1, q.Seq+1
		if _, err := tx.Exec(ctx, `UPDATE conversations.question
			  SET title = $3, body = $4, options = $5, recommended = $6, reason = $7,
			      rev = $8, seq = $9, updated_at = now()
			 WHERE id = $1 AND owner = $2`,
			id, owner, in.Title, in.Body, optionsJSON(in.Options), in.Recommended, in.Reason,
			newRev, newSeq); err != nil {
			return fmt.Errorf("questions: update: %w", err)
		}
		if err := insertEvent(ctx, tx, id, newSeq, questions.AuthorAsker, asker, questions.EventEdit, expectRev, ""); err != nil {
			return err
		}
		out, err = s.get(ctx, tx, owner, id)
		if err != nil {
			return err
		}
		s.queueChange(ctx, tx, out)
		return nil
	})
	return out, err
}

// Reply appends a thread entry. An asker's reply bumps the revision and is not
// delivered; an operator's leaves the revision alone and is delivered.
//
// A reply to a closed asker commits with no inbox row. Whether the operator is
// offered a reply box at all is the client's rule (a closed asker cannot be
// reached), not the record's: the store's job is the thread and the delivery.
func (s *Store) Reply(ctx context.Context, owner string, actor questions.Actor, id string, rev int64, text string) (questions.Question, bool, error) {
	if !actor.Kind.Valid() {
		return questions.Question{}, false, &questions.ValidationError{Field: "author_kind", Msg: "must be operator or asker"}
	}
	if err := questions.ValidateReply(text); err != nil {
		return questions.Question{}, false, err
	}
	var out questions.Question
	var inserted bool
	err := s.inTx(ctx, func(tx pgx.Tx) error {
		q, err := lockQuestion(ctx, tx, owner, id)
		if err != nil {
			return err
		}
		if actor.Kind == questions.AuthorAsker && actor.ID != q.AskedBy {
			return fmt.Errorf("%w: question %s", questions.ErrNotAsker, id)
		}
		// A reply is append-only and allowed on a final question, but it still
		// names the revision it was written against: a reply to a version of
		// the question nobody has any more is a misread.
		if q.Rev != rev {
			return stale(id, q.Rev)
		}
		newSeq := q.Seq + 1
		newRev := q.Rev
		if actor.Kind == questions.AuthorAsker {
			newRev = q.Rev + 1
		}
		if _, err := tx.Exec(ctx, `UPDATE conversations.question
			  SET rev = $3, seq = $4, updated_at = now()
			 WHERE id = $1 AND owner = $2`, id, owner, newRev, newSeq); err != nil {
			return fmt.Errorf("questions: reply: %w", err)
		}
		if err := insertEvent(ctx, tx, id, newSeq, actor.Kind, actor.ID, questions.EventReply, rev, text); err != nil {
			return err
		}
		out, err = s.get(ctx, tx, owner, id)
		if err != nil {
			return err
		}
		s.queueChange(ctx, tx, out)
		if actor.Kind == questions.AuthorOperator {
			inserted, err = s.deliver(ctx, tx, out, newSeq)
			if inserted {
				out.DeliveredSeq = newSeq
			}
		}
		return err
	})
	return out, inserted, err
}

// Answer records the operator's final decision and delivers it.
func (s *Store) Answer(ctx context.Context, owner, user, id string, rev int64, key, text string) (questions.Question, bool, error) {
	if user == "" {
		return questions.Question{}, false, &questions.ValidationError{Field: "answered_by", Msg: "is required"}
	}
	var out questions.Question
	var inserted bool
	err := s.inTx(ctx, func(tx pgx.Tx) error {
		q, err := lockQuestion(ctx, tx, owner, id)
		if err != nil {
			return err
		}
		if !q.Open() {
			return notOpen(id)
		}
		// An answer binds to the revision the operator selected it on. The
		// operator may answer on either turn; only the revision has to be the
		// one they read.
		if q.Rev != rev {
			return stale(id, q.Rev)
		}
		if err := questions.ValidateAnswer(key, text, q.Options); err != nil {
			return err
		}
		newSeq := q.Seq + 1
		if _, err := tx.Exec(ctx, `UPDATE conversations.question
			  SET state = 'answered', answer_key = $3, answer_text = $4, answered_rev = $5,
			      answered_at = now(), answered_by = $6, seq = $7, updated_at = now()
			 WHERE id = $1 AND owner = $2`,
			id, owner, key, text, rev, user, newSeq); err != nil {
			return fmt.Errorf("questions: answer: %w", err)
		}
		if err := insertEvent(ctx, tx, id, newSeq, questions.AuthorOperator, user, questions.EventAnswer, rev, text); err != nil {
			return err
		}
		out, err = s.get(ctx, tx, owner, id)
		if err != nil {
			return err
		}
		s.queueChange(ctx, tx, out)
		inserted, err = s.deliver(ctx, tx, out, newSeq)
		if inserted {
			out.DeliveredSeq = newSeq
		}
		return err
	})
	return out, inserted, err
}

// AnswerGroup accepts the recommended option for exactly the listed questions.
func (s *Store) AnswerGroup(ctx context.Context, owner, user, groupID string, items []questions.GroupItem) ([]questions.Question, bool, error) {
	if owner == "" {
		return nil, false, &questions.ValidationError{Field: "owner", Msg: "is required"}
	}
	if user == "" {
		return nil, false, &questions.ValidationError{Field: "answered_by", Msg: "is required"}
	}
	if groupID == "" {
		return nil, false, &questions.ValidationError{Field: "group_id", Msg: "is required"}
	}
	if len(items) == 0 {
		return nil, false, fmt.Errorf("%w: no questions listed", questions.ErrGroup)
	}
	ids := make([]string, 0, len(items))
	revs := make(map[string]int64, len(items))
	for _, it := range items {
		if it.ID == "" {
			return nil, false, &questions.ValidationError{Field: "items.id", Msg: "is required"}
		}
		if _, dup := revs[it.ID]; dup {
			return nil, false, fmt.Errorf("%w: duplicate id %s", questions.ErrGroup, it.ID)
		}
		revs[it.ID] = it.Rev
		ids = append(ids, it.ID)
	}
	// Lock in id order, the same order in every concurrent caller: two group
	// calls over overlapping sets then queue instead of deadlocking.
	slices.Sort(ids)

	var out []questions.Question
	var inserted bool
	err := s.inTx(ctx, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `SELECT `+questionColumns+`
			  FROM conversations.question q
			 WHERE q.owner = $1 AND q.id = ANY($2)
			 ORDER BY q.id FOR UPDATE`, owner, ids)
		if err != nil {
			return fmt.Errorf("questions: lock group: %w", err)
		}
		locked, err := collectQuestions(rows)
		if err != nil {
			return fmt.Errorf("questions: lock group: %w", err)
		}
		byID := make(map[string]*questions.Question, len(locked))
		ptrs := make([]*questions.Question, len(locked))
		for i := range locked {
			ptrs[i] = &locked[i]
			byID[locked[i].ID] = &locked[i]
		}
		if len(locked) != len(ids) {
			for _, id := range ids {
				if _, ok := byID[id]; !ok {
					return notFound(id)
				}
			}
		}
		if err := loadEvents(ctx, tx, ptrs); err != nil {
			return err
		}
		// Check every listed question before writing any of them: the call is
		// refused whole or answered whole.
		for _, id := range ids {
			q := byID[id]
			if q.GroupID != groupID {
				return fmt.Errorf("%w: question %s is not in group %s", questions.ErrGroup, id, groupID)
			}
			if !q.Open() {
				return notOpen(id)
			}
			if q.Rev != revs[id] {
				return stale(id, q.Rev)
			}
			if questions.DeriveTurn(q.State, q.Events) != questions.TurnOperator {
				return fmt.Errorf("%w: question %s is waiting on its asker", questions.ErrGroup, id)
			}
			if q.Recommended == "" {
				return fmt.Errorf("%w: question %s has no recommendation", questions.ErrGroup, id)
			}
		}
		for _, id := range ids {
			q := byID[id]
			newSeq := q.Seq + 1
			if _, err := tx.Exec(ctx, `UPDATE conversations.question
				  SET state = 'answered', answer_key = $3, answer_text = '', answered_rev = $4,
				      answered_at = now(), answered_by = $5, seq = $6, updated_at = now()
				 WHERE id = $1 AND owner = $2`,
				id, owner, q.Recommended, revs[id], user, newSeq); err != nil {
				return fmt.Errorf("questions: answer group: %w", err)
			}
			if err := insertEvent(ctx, tx, id, newSeq, questions.AuthorOperator, user, questions.EventAnswer, revs[id], ""); err != nil {
				return err
			}
		}
		out = make([]questions.Question, 0, len(ids))
		for _, id := range ids {
			q, err := s.get(ctx, tx, owner, id)
			if err != nil {
				return err
			}
			s.queueChange(ctx, tx, q)
			ok, err := s.deliver(ctx, tx, q, q.Seq)
			if err != nil {
				return err
			}
			if ok {
				q.DeliveredSeq = q.Seq
			}
			inserted = inserted || ok
			out = append(out, q)
		}
		return nil
	})
	return out, inserted, err
}

// Withdraw closes an open question without an answer.
func (s *Store) Withdraw(ctx context.Context, owner string, actor questions.Actor, id string, expectRev int64) (questions.Question, bool, error) {
	if !actor.Kind.Valid() {
		return questions.Question{}, false, &questions.ValidationError{Field: "author_kind", Msg: "must be operator or asker"}
	}
	var out questions.Question
	var inserted bool
	err := s.inTx(ctx, func(tx pgx.Tx) error {
		q, err := lockQuestion(ctx, tx, owner, id)
		if err != nil {
			return err
		}
		if actor.Kind == questions.AuthorAsker && actor.ID != q.AskedBy {
			return fmt.Errorf("%w: question %s", questions.ErrNotAsker, id)
		}
		if !q.Open() {
			return notOpen(id)
		}
		if q.Rev != expectRev {
			return stale(id, q.Rev)
		}
		newSeq := q.Seq + 1
		if _, err := tx.Exec(ctx, `UPDATE conversations.question
			  SET state = 'withdrawn', seq = $3, updated_at = now()
			 WHERE id = $1 AND owner = $2`, id, owner, newSeq); err != nil {
			return fmt.Errorf("questions: withdraw: %w", err)
		}
		if err := insertEvent(ctx, tx, id, newSeq, actor.Kind, actor.ID, questions.EventWithdraw, expectRev, ""); err != nil {
			return err
		}
		out, err = s.get(ctx, tx, owner, id)
		if err != nil {
			return err
		}
		s.queueChange(ctx, tx, out)
		// The asker withdrew its own question: there is nothing to tell it.
		if actor.Kind == questions.AuthorOperator {
			inserted, err = s.deliver(ctx, tx, out, newSeq)
			if inserted {
				out.DeliveredSeq = newSeq
			}
		}
		return err
	})
	return out, inserted, err
}
