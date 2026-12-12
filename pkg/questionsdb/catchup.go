// SPDX-License-Identifier: Apache-2.0

package questionsdb

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"

	"go.graveland.dev/rafiki/pkg/questions"
)

// CatchUp delivers everything an asker has not been given yet.
//
// It is the answer to "the asker was down, or another daemon owned it, when the
// operator acted": each question whose delivered_seq sits below its newest
// operator event is re-rendered as it now stands and inserted as one inbox row,
// in one transaction per question. A question that is up to date costs a read
// and nothing else, so calling it on every resume and at boot is cheap.
//
// The scan is scoped by the asker, not by an owner: the daemon calls it for a
// child it owns, and a child id is unique across owners.
func (s *Store) CatchUp(ctx context.Context, askedBy string) (bool, error) {
	if askedBy == "" {
		return false, &questions.ValidationError{Field: "asked_by", Msg: "is required"}
	}
	ids, err := s.behindIDs(ctx, askedBy)
	if err != nil {
		return false, err
	}
	inserted := false
	for _, id := range ids {
		ok, err := s.catchUpOne(ctx, askedBy, id)
		if err != nil {
			return inserted, err
		}
		inserted = inserted || ok
	}
	return inserted, nil
}

func (s *Store) behindIDs(ctx context.Context, askedBy string) ([]string, error) {
	rows, err := s.pool.Query(ctx, `SELECT q.id
	  FROM conversations.question q
	 WHERE q.asked_by = $1
	   AND q.delivered_seq < coalesce((
	         SELECT max(e.seq) FROM conversations.question_event e
	          WHERE e.question_id = q.id AND e.author_kind = 'operator'), 0)
	 ORDER BY q.created_at, q.id`, askedBy)
	if err != nil {
		return nil, fmt.Errorf("questions: catch up: %w", err)
	}
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("questions: catch up: %w", err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("questions: catch up: %w", err)
	}
	return ids, nil
}

// catchUpOne re-checks one question under its row lock and delivers it. The
// scan above is a hint: between it and this transaction another operator action
// may have delivered, and the lock is what makes the second answer a no-op
// rather than a duplicate frame.
func (s *Store) catchUpOne(ctx context.Context, askedBy, id string) (bool, error) {
	var inserted bool
	err := s.inTx(ctx, func(tx pgx.Tx) error {
		q, err := scanQuestion(tx.QueryRow(ctx,
			`SELECT `+questionColumns+` FROM conversations.question q
			  WHERE q.id = $1 AND q.asked_by = $2 FOR UPDATE`, id, askedBy))
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("questions: catch up %s: %w", id, err)
		}
		if err := loadEvents(ctx, tx, []*questions.Question{&q}); err != nil {
			return err
		}
		latest := questions.LatestOperatorSeq(q.Events)
		if latest <= q.DeliveredSeq {
			return nil
		}
		inserted, err = s.deliver(ctx, tx, q, latest)
		return err
	})
	return inserted, err
}
