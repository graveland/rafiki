// SPDX-License-Identifier: Apache-2.0

package eventlogdb

import (
	"context"
	"errors"
	"fmt"
	"io"
	"testing"
	"testing/synctest"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/multigres/testkit/assert"
)

func TestAppendRetriesOnlyOrdinalCollisions(t *testing.T) {
	for _, tt := range []struct {
		name    string
		err     error
		retries bool
	}{
		{"ordinal", fmt.Errorf("wrapped: %w", ordinalCollision()), true},
		{"other constraint", &pgconn.PgError{Code: "23505", SchemaName: "conversations", TableName: "event_log", ConstraintName: "other_key"}, false},
		{"other table", &pgconn.PgError{Code: "23505", SchemaName: "conversations", TableName: "other", ConstraintName: "event_log_pkey"}, false},
		{"other schema", &pgconn.PgError{Code: "23505", SchemaName: "other", TableName: "event_log", ConstraintName: "event_log_pkey"}, false},
		{"other code", &pgconn.PgError{Code: "23514", SchemaName: "conversations", TableName: "event_log", ConstraintName: "event_log_pkey"}, false},
		{"ambiguous transport failure", io.ErrUnexpectedEOF, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c := assert.NewAborting(t)
				calls := 0
				ord, err := appendWithRetry(t.Context(), func() (int32, error) {
					calls++
					if calls == 1 {
						return 0, tt.err
					}
					return 42, nil
				})
				if tt.retries {
					c.NoError(err)
					c.Eq(2, calls)
					c.Eq(int32(42), ord)
				} else {
					c.True(errors.Is(err, tt.err), "lost error: %v", err)
					c.Eq(1, calls, "must not replay")
				}
			})
		})
	}
}

func TestAppendRetryBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := assert.NewAborting(t)
		start := time.Now()
		calls := 0
		collision := ordinalCollision()
		_, err := appendWithRetry(t.Context(), func() (int32, error) {
			elapsed := time.Since(start)
			if calls > 0 {
				bound := min(time.Millisecond<<min(calls-1, 6), maxAppendBackoff)
				c.True(elapsed >= bound/2 && elapsed < bound, "attempt %d waited %v, want [%v, %v)", calls+1, elapsed, bound/2, bound)
			}
			start = time.Now()
			calls++
			return 0, collision
		})
		c.True(errors.Is(err, collision), "lost collision after exhaustion: %v", err)
		c.Eq(maxAppendAttempts, calls)
		c.Eq(time.Duration(0), time.Since(start), "slept after last attempt")
	})
}

func TestAppendRetryStopsDuringBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := assert.NewAborting(t)
		ctx, cancel := context.WithTimeout(t.Context(), 100*time.Microsecond)
		defer cancel()
		start := time.Now()
		calls := 0
		_, err := appendWithRetry(ctx, func() (int32, error) {
			calls++
			return 0, ordinalCollision()
		})
		c.True(errors.Is(err, context.DeadlineExceeded), "lost deadline: %v", err)
		c.Eq(1, calls, "retried after deadline")
		c.Eq(100*time.Microsecond, time.Since(start), "did not stop at the deadline")
	})
}

func ordinalCollision() *pgconn.PgError {
	return &pgconn.PgError{Code: "23505", SchemaName: "conversations", TableName: "event_log", ConstraintName: "event_log_pkey"}
}
