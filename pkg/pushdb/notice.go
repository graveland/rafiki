// SPDX-License-Identifier: Apache-2.0

package pushdb

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/oklog/ulid/v2"

	"go.graveland.dev/rafiki/pkg/push"
)

const (
	// noticeBurst is how many notices one agent can make within noticeWindow.
	noticeBurst  = 5
	noticeWindow = 10 * time.Minute
	// noticeLife is how long a notice is kept.
	noticeLife = 7 * 24 * time.Hour
	// maxNotices bounds what a watcher that was away gets at once.
	maxNotices = 50
)

// NoticeLimitError means that an agent has made as many notices as it may.
type NoticeLimitError struct{ After time.Duration }

func (e *NoticeLimitError) Error() string {
	return fmt.Sprintf("at most %d notices in %d minutes; the next one is possible in %s",
		noticeBurst, int(noticeWindow.Minutes()), max(e.After, time.Second).Round(time.Second))
}

// AddNotice stores n and queues it for the phones of its owner. phones is how
// many that are.
func (s *Store) AddNotice(ctx context.Context, n push.Notice) (out push.Notice, phones int, err error) {
	n.ID = "n_" + ulid.Make().String()
	err = s.inTx(ctx, func(tx pgx.Tx) error {
		// Two calls of one agent at the same time would each count without the other.
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended('notice ' || $1, 0))`, n.AgentID); err != nil {
			return err
		}
		var wait float64
		err := tx.QueryRow(ctx, `SELECT extract(epoch FROM created_at + $2::interval - now())::float8 FROM conversations.operator_notice
			WHERE agent_id = $1 AND created_at > now() - $2::interval ORDER BY created_at DESC OFFSET $3 LIMIT 1`,
			n.AgentID, noticeWindow, noticeBurst-1).Scan(&wait)
		if err == nil {
			return &NoticeLimitError{After: time.Duration(wait * float64(time.Second))}
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		if err := tx.QueryRow(ctx, `INSERT INTO conversations.operator_notice (id, owner, agent_id, agent_name, title, body)
			VALUES ($1, $2, $3, $4, $5, $6) RETURNING created_at`,
			n.ID, n.Owner, n.AgentID, n.Agent, n.Title, n.Body).Scan(&n.CreatedAt); err != nil {
			return err
		}
		// Here and not in Sweep, which a daemon that does not push never calls.
		if _, err := tx.Exec(ctx, `DELETE FROM conversations.operator_notice WHERE owner = $1 AND created_at < now() - $2::interval`,
			n.Owner, noticeLife); err != nil {
			return err
		}
		tag, err := tx.Exec(ctx, `INSERT INTO conversations.push_outbox (device_id, kind, record_id, agent_id, due_at)
			SELECT d.id, $4, $2, $3, now() + CASE WHEN EXISTS (SELECT 1 FROM conversations.push_activity a
			                                                    WHERE a.owner = $1 AND a.active_until > now())
			                                      THEN $5::interval ELSE interval '0' END
			  FROM conversations.push_device_live d WHERE d.owner = $1 AND $4 = ANY (d.kinds)`,
			n.Owner, n.ID, n.AgentID, rowNotice, activeDelay)
		phones = int(tag.RowsAffected())
		return err
	})
	if err != nil {
		return push.Notice{}, 0, fmt.Errorf("pushdb: add notice: %w", err)
	}
	return n, phones, nil
}

const noticeColumns = `id, owner, agent_id, agent_name, title, body, created_at`

// Notices returns the notices of owner that came after the one with ID after and
// that nobody has seen at a computer, oldest first.
func (s *Store) Notices(ctx context.Context, owner, after string) ([]push.Notice, error) {
	rows, err := s.pool.Query(ctx, `SELECT * FROM (
		SELECT `+noticeColumns+` FROM conversations.operator_notice
		 WHERE owner = $1 AND id > $2 AND seen_at IS NULL ORDER BY id DESC LIMIT $3) n ORDER BY id`,
		owner, after, maxNotices)
	if err != nil {
		return nil, fmt.Errorf("pushdb: read notices: %w", err)
	}
	out, err := pgx.CollectRows(rows, pgx.RowToStructByPos[push.Notice])
	if err != nil {
		return nil, fmt.Errorf("pushdb: read notices: %w", err)
	}
	return out, nil
}

// LastNotice returns the ID of the newest notice of owner, or an ID before all
// others.
func (s *Store) LastNotice(ctx context.Context, owner string) (string, error) {
	var id string
	if err := s.pool.QueryRow(ctx, `SELECT coalesce(max(id), 'n_') FROM conversations.operator_notice WHERE owner = $1`, owner).
		Scan(&id); err != nil {
		return "", fmt.Errorf("pushdb: last notice: %w", err)
	}
	return id, nil
}

// UnseenNotice returns one notice of owner. ok is false when it was seen at a
// computer or is no longer kept.
func (s *Store) UnseenNotice(ctx context.Context, owner, id string) (n push.Notice, ok bool, err error) {
	rows, err := s.pool.Query(ctx, `SELECT `+noticeColumns+` FROM conversations.operator_notice
		WHERE owner = $1 AND id = $2 AND seen_at IS NULL`, owner, id)
	if err == nil {
		n, err = pgx.CollectExactlyOneRow(rows, pgx.RowToStructByPos[push.Notice])
	}
	if errors.Is(err, pgx.ErrNoRows) {
		return push.Notice{}, false, nil
	}
	if err != nil {
		return push.Notice{}, false, fmt.Errorf("pushdb: read notice: %w", err)
	}
	return n, true, nil
}

// SeeNotice notes that owner saw a notice at a computer. A phone that has not
// been told of it yet is not told any more.
func (s *Store) SeeNotice(ctx context.Context, owner, id string) error {
	tag, err := s.pool.Exec(ctx, `UPDATE conversations.operator_notice SET seen_at = coalesce(seen_at, now())
		WHERE owner = $1 AND id = $2`, owner, id)
	if err != nil {
		return fmt.Errorf("pushdb: see notice: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}
