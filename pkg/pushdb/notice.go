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
	// troubleEvery is how often a phone hears of the same trouble of one agent, which
	// a schedule can cause every few minutes.
	troubleEvery = time.Hour
)

// NoticeLimitError means that an agent has made as many notices as it may.
type NoticeLimitError struct{ After time.Duration }

func (e *NoticeLimitError) Error() string {
	return fmt.Sprintf("at most %d notices in %d minutes; the next one is possible in %s",
		noticeBurst, int(noticeWindow.Minutes()), max(e.After, time.Second).Round(time.Second))
}

// AddNotice stores what an agent said and queues it for the phones of its owner.
// phones is how many that are.
func (s *Store) AddNotice(ctx context.Context, n push.Notice) (out push.Notice, phones int, err error) {
	n.Kind = push.KindNotice
	err = s.inTx(ctx, func(tx pgx.Tx) error {
		if err := lockNotices(ctx, tx, n.AgentID); err != nil {
			return err
		}
		var wait float64
		err := tx.QueryRow(ctx, `SELECT extract(epoch FROM created_at + $2::interval - now())::float8 FROM conversations.operator_notice
			WHERE agent_id = $1 AND kind = $4 AND created_at > now() - $2::interval ORDER BY created_at DESC OFFSET $3 LIMIT 1`,
			n.AgentID, noticeWindow, noticeBurst-1, rowNotice).Scan(&wait)
		if err == nil {
			return &NoticeLimitError{After: time.Duration(wait * float64(time.Second))}
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		if err := insertNotice(ctx, tx, &n); err != nil {
			return err
		}
		phones, err = queueNotice(ctx, tx, n, 0)
		return err
	})
	if err != nil {
		return push.Notice{}, 0, fmt.Errorf("pushdb: add notice: %w", err)
	}
	return n, phones, nil
}

// OpenState stores the trouble or the result of an agent in place of its earlier
// one, whose ID it returns in closed. added is false when the same is open
// already, as after a restart of the daemon.
func (s *Store) OpenState(ctx context.Context, n push.Notice) (out push.Notice, added bool, closed []string, err error) {
	err = s.inTx(ctx, func(tx pgx.Tx) error {
		if err := lockNotices(ctx, tx, n.AgentID); err != nil {
			return err
		}
		var same, repeated bool
		if err := tx.QueryRow(ctx, `SELECT coalesce(bool_or(closed_at IS NULL AND title = $3 AND body = $4), false),
			       coalesce(bool_or(title = $3 AND created_at > now() - $5::interval), false)
			  FROM conversations.operator_notice WHERE agent_id = $1 AND kind = $2`,
			n.AgentID, string(n.Kind), n.Title, n.Body, troubleEvery).Scan(&same, &repeated); err != nil {
			return err
		}
		if same && n.Kind == push.KindTrouble {
			return nil
		}
		if closed, err = closeStates(ctx, tx, n.Owner, n.AgentID, n.Kind, true); err != nil {
			return err
		}
		if err := insertNotice(ctx, tx, &n); err != nil {
			return err
		}
		added = true
		if repeated && n.Kind == push.KindTrouble {
			return nil
		}
		_, err := queueNotice(ctx, tx, n, settle)
		return err
	})
	if err != nil {
		return push.Notice{}, false, nil, fmt.Errorf("pushdb: open %s: %w", n.Kind, err)
	}
	return n, added, closed, nil
}

// CloseState closes the trouble or the result of an agent and returns the IDs of
// those that nobody has seen.
func (s *Store) CloseState(ctx context.Context, owner, agentID string, kind push.Kind) (closed []string, err error) {
	err = s.inTx(ctx, func(tx pgx.Tx) error {
		closed, err = closeStates(ctx, tx, owner, agentID, kind, false)
		return err
	})
	if err != nil {
		return nil, fmt.Errorf("pushdb: close %s: %w", kind, err)
	}
	return closed, nil
}

// lockNotices makes the writers of the notices of one agent take turns, because
// each decides by the ones that are there.
func lockNotices(ctx context.Context, tx pgx.Tx, agentID string) error {
	_, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended('notice ' || $1, 0))`, agentID)
	return err
}

func insertNotice(ctx context.Context, tx pgx.Tx, n *push.Notice) error {
	n.ID = "n_" + ulid.Make().String()
	if err := tx.QueryRow(ctx, `INSERT INTO conversations.operator_notice (id, owner, agent_id, agent_name, title, body, kind)
		VALUES ($1, $2, $3, $4, $5, $6, $7) RETURNING created_at`,
		n.ID, n.Owner, n.AgentID, n.Agent, n.Title, n.Body, string(n.Kind)).Scan(&n.CreatedAt); err != nil {
		return err
	}
	// Here and not in Sweep, which a daemon that does not push never calls.
	_, err := tx.Exec(ctx, `DELETE FROM conversations.operator_notice WHERE owner = $1 AND created_at < now() - $2::interval`,
		n.Owner, noticeLife)
	return err
}

// queueNotice queues n for the phones that take its kind, and returns how many
// that are. wait is how long it can still be replaced before it is sent.
func queueNotice(ctx context.Context, tx pgx.Tx, n push.Notice, wait time.Duration) (int, error) {
	tag, err := tx.Exec(ctx, `INSERT INTO conversations.push_outbox (device_id, kind, record_id, agent_id, due_at)
		SELECT d.id, $4, $2, $3, now() + CASE WHEN EXISTS (SELECT 1 FROM conversations.push_activity a
		                                                    WHERE a.owner = $1 AND a.active_until > now())
		                                      THEN $5::interval ELSE $6::interval END
		  FROM conversations.push_device_live d WHERE d.owner = $1 AND $4 = ANY (d.kinds)`,
		n.Owner, n.ID, n.AgentID, string(n.Kind), activeDelay, wait)
	return int(tag.RowsAffected()), err
}

// closeStates closes the trouble or the result of an agent. It returns, and tells
// phones of, the ones that nobody has seen: for the others that happened then. One
// that is replaced leaves the number on the icon as it is.
func closeStates(ctx context.Context, tx pgx.Tx, owner, agentID string, kind push.Kind, replaced bool) ([]string, error) {
	rows, err := tx.Query(ctx, `WITH closed AS (
		UPDATE conversations.operator_notice SET closed_at = now()
		 WHERE agent_id = $1 AND kind = $2 AND kind <> 'notice' AND closed_at IS NULL RETURNING id, seen_at)
		SELECT id FROM closed WHERE seen_at IS NULL ORDER BY id`, agentID, string(kind))
	if err != nil {
		return nil, err
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, err
	}
	counts := !replaced && kind == push.KindResult
	for _, id := range ids {
		if err := closedTx(ctx, tx, string(kind), counts, owner, id); err != nil {
			return nil, err
		}
	}
	return ids, nil
}

// openNoticeSQL says whether notice n still is news to the operator.
const openNoticeSQL = `(n.seen_at IS NULL AND n.closed_at IS NULL)`

const noticeColumns = `id, kind, owner, agent_id, agent_name, title, body, created_at`

// Notices returns the open notices of owner of these kinds that came after the one
// with ID after, oldest first.
func (s *Store) Notices(ctx context.Context, owner, after string, kinds []push.Kind) ([]push.Notice, error) {
	rows, err := s.pool.Query(ctx, `SELECT * FROM (
		SELECT `+noticeColumns+` FROM conversations.operator_notice n
		 WHERE owner = $1 AND id > $2 AND kind = ANY ($4) AND `+openNoticeSQL+` ORDER BY id DESC LIMIT $3) n ORDER BY id`,
		owner, after, maxNotices, kinds)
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

// OpenNotice returns one notice of owner. ok is false when it is no longer open or
// no longer kept.
func (s *Store) OpenNotice(ctx context.Context, owner, id string) (n push.Notice, ok bool, err error) {
	rows, err := s.pool.Query(ctx, `SELECT `+noticeColumns+` FROM conversations.operator_notice n
		WHERE owner = $1 AND id = $2 AND `+openNoticeSQL, owner, id)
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

// SeeNotice notes that owner saw a notice. Phones that were not told of it yet are
// not told any more, and the others take it away.
func (s *Store) SeeNotice(ctx context.Context, owner, id string) error {
	err := s.inTx(ctx, func(tx pgx.Tx) error {
		var kind string
		var first bool
		err := tx.QueryRow(ctx, `UPDATE conversations.operator_notice n SET seen_at = coalesce(n.seen_at, now())
			  FROM (SELECT id, seen_at FROM conversations.operator_notice WHERE owner = $1 AND id = $2 FOR UPDATE) was
			 WHERE n.id = was.id RETURNING n.kind, was.seen_at IS NULL`, owner, id).Scan(&kind, &first)
		if err != nil || !first {
			return err
		}
		return closedTx(ctx, tx, kind, kind == rowResult, owner, id)
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrNotFound
	}
	if err != nil {
		return fmt.Errorf("pushdb: see notice: %w", err)
	}
	return nil
}
