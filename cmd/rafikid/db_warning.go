// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"log/slog"

	"github.com/jackc/pgx/v5/pgconn"
)

// warnDBFailure logs a fixed operation and safe metadata supplied by the
// caller. Driver errors may contain credentials, query parameters or row data.
func warnDBFailure(operation string, err error, attrs ...any) {
	slog.Warn(operation, append(attrs, "sqlstate", dbWarningSQLState(err),
		"deadlineExceeded", errors.Is(err, context.DeadlineExceeded),
		"canceled", errors.Is(err, context.Canceled))...)
}

func dbWarningSQLState(err error) string {
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || len(pgErr.Code) != 5 {
		return ""
	}
	for _, c := range pgErr.Code {
		if !(c >= '0' && c <= '9' || c >= 'A' && c <= 'Z') {
			return ""
		}
	}
	return pgErr.Code
}
