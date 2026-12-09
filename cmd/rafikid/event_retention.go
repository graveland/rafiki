// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"go.graveland.dev/rafiki/pkg/eventlogdb"
	"go.graveland.dev/rafiki/pkg/paths"
)

type eventSweeper interface {
	Sweep(ctx context.Context, cutoff time.Time, batch int) (int64, error)
}

var _ eventSweeper = (*eventlogdb.Store)(nil)

func readEventRetention() (time.Duration, error) {
	value, ok := os.LookupEnv(paths.EventRetention)
	if !ok {
		return eventlogdb.DefaultRetention, nil
	}
	d, err := time.ParseDuration(value)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", paths.EventRetention, err)
	}
	if d < 0 {
		return 0, fmt.Errorf("%s must not be negative", paths.EventRetention)
	}
	return d, nil
}

func (c *Controller) runEventRetentionSweep(ctx context.Context) {
	if ctx.Err() != nil || c.eventSweeper == nil {
		return
	}
	now := c.now()
	c.at(eventRetentionSweepKey, now.Add(eventRetentionSweepInterval), func() { c.runEventRetentionSweep(ctx) })
	sctx, cancel := context.WithTimeout(ctx, 30*time.Minute)
	defer cancel()
	var cutoff time.Time
	if c.eventRetention > 0 {
		cutoff = now.Add(-c.eventRetention)
	}
	start := time.Now()
	deleted, err := c.eventSweeper.Sweep(sctx, cutoff, 10000)
	duration := time.Since(start)
	if err != nil {
		var pgErr *pgconn.PgError
		var sqlstate string
		if errors.As(err, &pgErr) {
			sqlstate = pgErr.Code
		}
		slog.Warn("event retention sweep failed", "deleted", deleted, "duration", duration,
			"deadlineExceeded", errors.Is(err, context.DeadlineExceeded), "sqlstate", sqlstate)
		return
	}
	slog.Info("event retention sweep complete", "deleted", deleted, "duration", duration)
}
