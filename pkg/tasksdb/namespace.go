// SPDX-License-Identifier: Apache-2.0

package tasksdb

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.graveland.dev/rafiki/pkg/recall"
	"go.graveland.dev/rafiki/pkg/tasks"
)

const (
	MemoryNamespaceWait    = 5 * time.Second
	memoryStatementTimeout = 15 * time.Second
)

// LockMemoryNamespace must be taken before row or ledger locks by transactions
// that write the namespace. It installs transaction-local bounds for subsequent
// statements (including enlisted lifecycle/ledger work). The caller must
// roll back on error. Keep the owner canonical across all callers.
func LockMemoryNamespace(ctx context.Context, tx pgx.Tx, owner string) error {
	id, err := uuid.Parse(owner)
	if err != nil || id == uuid.Nil {
		return recall.ErrNoOwner
	}
	wait, cancel := context.WithTimeout(ctx, MemoryNamespaceWait)
	defer cancel()
	if _, err := tx.Exec(wait, `SELECT set_config('lock_timeout', $1, true), set_config('statement_timeout', $2, true)`, MemoryNamespaceWait.String(), memoryStatementTimeout.String()); err != nil {
		return MapMemoryNamespaceWaitError(ctx, wait, err)
	}
	_, err = tx.Exec(wait, `SELECT pg_advisory_xact_lock(hashtextextended('rafiki.memory.namespace:' || $1::uuid::text, 0))`, id.String())
	return MapMemoryNamespaceWaitError(ctx, wait, err)
}

func MapMemoryNamespaceWaitError(ctx, wait context.Context, err error) error {
	// The internal advisory acquisition timer may fire before the caller's
	// context. There has been no mutation at this point.
	if err != nil && ctx.Err() == nil && wait.Err() == context.DeadlineExceeded && errors.Is(err, context.DeadlineExceeded) {
		return recall.ErrMemoryWriteTimeout
	}
	return MapGuardedMemoryError(ctx, err)
}

// MapGuardedMemoryError normalizes known database timeout failures at guarded
// transaction boundaries, including caller-owned/enlisted lifecycle writes.
// Call after rollback/commit has returned. Do not turn unknown/ambiguous
// transaction failures into a retry suggestion or retain raw PostgreSQL text.
func MapGuardedMemoryError(ctx context.Context, err error) error {
	switch {
	case errors.Is(err, context.Canceled):
		return context.Canceled
	case errors.Is(err, context.DeadlineExceeded):
		return context.DeadlineExceeded
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && (pgErr.Code == "55P03" || pgErr.Code == "57014") {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return recall.ErrMemoryWriteTimeout
	}
	return err
}

// BeginNamespaceWrite bounds pool acquisition before a namespace transaction.
// The separate acquisition context is never used for statements or commit.
func BeginNamespaceWrite(ctx context.Context, pool *pgxpool.Pool) (pgx.Tx, error) {
	wait, cancel := context.WithTimeout(ctx, MemoryNamespaceWait)
	defer cancel()
	tx, err := pool.BeginTx(wait, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	return tx, MapMemoryNamespaceWaitError(ctx, wait, err)
}

func LockLedgers(ctx context.Context, tx pgx.Tx, owner string, scopes ...string) error {
	keys := make([]string, 0, len(scopes))
	if owner != "" {
		u, err := uuid.Parse(owner)
		if err != nil || u == uuid.Nil {
			return recall.ErrNoOwner
		}
		owner = u.String()
	}
	for _, scope := range scopes {
		keys = append(keys, "tasks-ledger|"+lockKey(tasks.Ledger{OwnerUserID: owner, Scope: scope}))
	}
	slices.Sort(keys)
	for _, key := range slices.Compact(keys) {
		if err := lock(ctx, tx, key, false); err != nil {
			return err
		}
	}
	return nil
}

func lockTaskNamespace(ctx context.Context, tx pgx.Tx, owner string) error {
	if owner != "" {
		return LockMemoryNamespace(ctx, tx, owner)
	}
	// Ownerless tasks never share a memory namespace. They still get bounded
	// waits on their own namespace and cannot race an orphan transfer.
	if _, err := tx.Exec(ctx, `SELECT set_config('lock_timeout',$1,true),set_config('statement_timeout',$2,true)`, MemoryNamespaceWait.String(), memoryStatementTimeout.String()); err != nil {
		return err
	}
	return lock(ctx, tx, "tasks-unowned-namespace", false)
}

func ledgerTx[T any](ctx context.Context, pool *pgxpool.Pool, l tasks.Ledger, fn func(pgx.Tx) (T, error)) (T, error) {
	out, err := inTx(ctx, pool, func(tx pgx.Tx) (T, error) {
		var zero T
		if err := lockTaskNamespace(ctx, tx, l.OwnerUserID); err != nil {
			return zero, err
		}
		if err := LockLedgers(ctx, tx, l.OwnerUserID, l.Scope); err != nil {
			return zero, err
		}
		return fn(tx)
	})
	return out, MapGuardedMemoryError(ctx, err)
}
