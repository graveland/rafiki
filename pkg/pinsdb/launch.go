// SPDX-License-Identifier: Apache-2.0

package pinsdb

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"go.graveland.dev/rafiki/pkg/pins"
)

// Staging, activation and retirement serialize on the authoritative child row.
// Never acquire a conversation lock after this lock.
func lockLaunchOwner(ctx context.Context, tx pgx.Tx, childID, daemonID string, closedAt *time.Time) (string, error) {
	var active string
	err := tx.QueryRow(ctx, `SELECT coalesce(active_pin_launch_id,'') FROM conversations.child
 WHERE child_id=$1 AND daemon_id=$2 AND closed_at IS NOT DISTINCT FROM $3::timestamptz
 FOR UPDATE`, childID, daemonID, closedAt).Scan(&active)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", pins.ErrActiveConflict
	}
	return active, err
}

func (s *Store) SaveLaunch(ctx context.Context, childID, daemonID, launchID string, launch pins.Launch) error {
	if childID == "" || daemonID == "" || launchID == "" {
		return pins.ErrInvalid
	}
	raw, err := pins.EncodeLaunchForChild(launch, childID)
	if err != nil {
		return err
	}
	if _, err := pins.DecodeSnapshot(raw, childID); err != nil {
		return err
	}
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if _, err := lockLaunchOwner(ctx, tx, childID, daemonID, nil); err != nil {
			return err
		}
		var match bool
		err := tx.QueryRow(ctx, `SELECT snapshot=$3::jsonb FROM conversations.child_pin_launch
 WHERE child_id=$1 AND launch_id=$2`, childID, launchID, raw).Scan(&match)
		if err == nil {
			if !match {
				return pins.ErrLaunchConflict
			}
			return nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		var count int
		if err := tx.QueryRow(ctx, `SELECT count(*) FROM (SELECT 1 FROM conversations.child_pin_launch
 WHERE child_id=$1 LIMIT $2) AS existing`, childID, pins.MaxLaunches).Scan(&count); err != nil {
			return err
		}
		if count >= pins.MaxLaunches {
			return pins.ErrLaunchLimit
		}
		_, err = tx.Exec(ctx, `INSERT INTO conversations.child_pin_launch (child_id, launch_id, snapshot)
 VALUES ($1, $2, $3::jsonb)`, childID, launchID, raw)
		return err
	})
}

func (s *Store) LoadLaunch(ctx context.Context, childID, launchID string) (pins.Snapshot, error) {
	return loadLaunch(ctx, s.pool, childID, launchID)
}

func loadLaunch(ctx context.Context, q interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}, childID, launchID string) (pins.Snapshot, error) {
	var raw []byte
	err := q.QueryRow(ctx, `SELECT snapshot FROM conversations.child_pin_launch WHERE child_id = $1 AND launch_id = $2`, childID, launchID).Scan(&raw)
	if errors.Is(err, pgx.ErrNoRows) {
		return pins.Snapshot{}, pins.ErrNotFound
	}
	if err != nil {
		return pins.Snapshot{}, fmt.Errorf("pinsdb: read staged launch: %w", err)
	}
	return pins.DecodeSnapshot(raw, childID)
}

func (s *Store) ActivateLaunch(ctx context.Context, childID, daemonID, prior, launchID string) error {
	if childID == "" || daemonID == "" || launchID == "" {
		return pins.ErrInvalid
	}
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		active, err := lockLaunchOwner(ctx, tx, childID, daemonID, nil)
		if err != nil {
			return err
		}
		if active != prior && active != launchID {
			return pins.ErrActiveConflict
		}
		if _, err := loadLaunch(ctx, tx, childID, launchID); err != nil {
			if errors.Is(err, pins.ErrNotFound) {
				return pins.ErrActiveConflict
			}
			return err
		}
		if active == launchID {
			return nil
		}
		_, err = tx.Exec(ctx, `UPDATE conversations.child SET active_pin_launch_id=$2 WHERE child_id=$1`, childID, launchID)
		return err
	})
}

func (s *Store) LoadActive(ctx context.Context, childID string) (string, pins.Snapshot, error) {
	var launchID string
	var raw []byte
	err := s.pool.QueryRow(ctx, `SELECT a.launch_id, a.snapshot FROM conversations.child c
 JOIN conversations.child_pin_launch a ON a.child_id = c.child_id AND a.launch_id = c.active_pin_launch_id
 WHERE c.child_id = $1 AND c.closed_at IS NULL`, childID).Scan(&launchID, &raw)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", pins.Snapshot{}, pins.ErrNotFound
	}
	if err != nil {
		return "", pins.Snapshot{}, fmt.Errorf("pinsdb: read active launch: %w", err)
	}
	snap, err := pins.DecodeSnapshot(raw, childID)
	if err != nil {
		return "", pins.Snapshot{}, err
	}
	return launchID, snap, nil
}

func (s *Store) ListLaunchIDs(ctx context.Context, childID, after string) ([]string, error) {
	rows, err := s.pool.Query(ctx, `SELECT launch_id FROM conversations.child_pin_launch
 WHERE child_id=$1 AND launch_id>$2 ORDER BY launch_id LIMIT $3`, childID, after, pins.MaxLaunches)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

func (s *Store) RetireLaunches(ctx context.Context, childID, daemonID string, closedAt time.Time, ids []string) (int, error) {
	if childID == "" || daemonID == "" || len(ids) > pins.MaxLaunches || slices.Contains(ids, "") {
		return 0, pins.ErrInvalid
	}
	if len(ids) == 0 {
		return 0, nil
	}
	var tombstone *time.Time
	if !closedAt.IsZero() {
		tombstone = &closedAt
	}
	var retired int
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		active, err := lockLaunchOwner(ctx, tx, childID, daemonID, tombstone)
		if err != nil {
			return err
		}
		if slices.Contains(ids, active) {
			if tombstone == nil {
				return pins.ErrActiveConflict
			}
			if _, err := tx.Exec(ctx, `UPDATE conversations.child SET active_pin_launch_id=NULL WHERE child_id=$1`, childID); err != nil {
				return err
			}
		}
		tag, err := tx.Exec(ctx, `DELETE FROM conversations.child_pin_launch WHERE child_id=$1 AND launch_id=ANY($2)`, childID, ids)
		retired = int(tag.RowsAffected())
		return err
	})
	if err != nil {
		return 0, err
	}
	return retired, nil
}
