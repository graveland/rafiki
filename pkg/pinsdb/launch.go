// SPDX-License-Identifier: Apache-2.0

package pinsdb

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"go.graveland.dev/rafiki/pkg/pins"
)

func (s *Store) SaveLaunch(ctx context.Context, childID, launchID string, launch pins.Launch) error {
	if !launch.Checked() {
		return pins.ErrPolicy
	}
	if childID == "" || launchID == "" {
		return pins.ErrInvalid
	}
	snapshot := launch.Snapshot()
	for _, entry := range snapshot.Entries {
		if entry.Pin.ChildID != childID {
			return pins.ErrInvalid
		}
	}
	tag, err := s.pool.Exec(ctx, `INSERT INTO conversations.child_pin_launch (child_id, launch_id, snapshot)
 VALUES ($1, $2, $3::jsonb) ON CONFLICT DO NOTHING`, childID, launchID, snapshot)
	if err != nil {
		return fmt.Errorf("pinsdb: stage launch: %w", err)
	}
	if tag.RowsAffected() == 1 {
		return nil
	}
	// Separate statement: a concurrent insert may have committed after the
	// first statement took its snapshot. An identical replay changes nothing.
	var match bool
	err = s.pool.QueryRow(ctx, `SELECT snapshot = $3::jsonb FROM conversations.child_pin_launch
 WHERE child_id = $1 AND launch_id = $2`, childID, launchID, snapshot).Scan(&match)
	if err != nil {
		return fmt.Errorf("pinsdb: confirm staged launch: %w", err)
	}
	if !match {
		return pins.ErrLaunchConflict
	}
	return nil
}

func (s *Store) LoadLaunch(ctx context.Context, childID, launchID string) (pins.Snapshot, error) {
	var snap pins.Snapshot
	err := s.pool.QueryRow(ctx, `SELECT snapshot FROM conversations.child_pin_launch WHERE child_id = $1 AND launch_id = $2`, childID, launchID).Scan(&snap)
	if errors.Is(err, pgx.ErrNoRows) {
		return pins.Snapshot{}, pins.ErrNotFound
	}
	if err != nil {
		return pins.Snapshot{}, fmt.Errorf("pinsdb: read staged launch: %w", err)
	}
	return snap, nil
}

func (s *Store) ActivateLaunch(ctx context.Context, childID, daemonID, prior, launchID string) error {
	if childID == "" || launchID == "" {
		return pins.ErrInvalid
	}
	// At READ COMMITTED PostgreSQL rechecks this row predicate after a
	// concurrent activation, closure or adoption commits. Accept the exact
	// same generation on replay, never fall back to a different artifact.
	tag, err := s.pool.Exec(ctx, `UPDATE conversations.child SET active_pin_launch_id = $4
 WHERE child_id = $1 AND closed_at IS NULL AND coalesce(daemon_id,'') = $2
 AND coalesce(active_pin_launch_id,'') IN ($3, $4)
 AND EXISTS (SELECT 1 FROM conversations.child_pin_launch WHERE child_id = $1 AND launch_id = $4)`, childID, daemonID, prior, launchID)
	if err != nil {
		return fmt.Errorf("pinsdb: activate launch: %w", err)
	}
	if tag.RowsAffected() != 1 {
		return pins.ErrActiveConflict
	}
	return nil
}

func (s *Store) LoadActive(ctx context.Context, childID string) (string, pins.Snapshot, error) {
	var launchID string
	var snap pins.Snapshot
	err := s.pool.QueryRow(ctx, `SELECT a.launch_id, a.snapshot FROM conversations.child c
 JOIN conversations.child_pin_launch a ON a.child_id = c.child_id AND a.launch_id = c.active_pin_launch_id
 WHERE c.child_id = $1 AND c.closed_at IS NULL`, childID).Scan(&launchID, &snap)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", pins.Snapshot{}, pins.ErrNotFound
	}
	if err != nil {
		return "", pins.Snapshot{}, fmt.Errorf("pinsdb: read active launch: %w", err)
	}
	return launchID, snap, nil
}
