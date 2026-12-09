// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/multigres/testkit/assert"
)

func TestWarnDBFailureClassifiesWrappedErrors(t *testing.T) {
	for _, tc := range []struct {
		name   string
		cause  error
		fields string
	}{
		{"deadline", context.DeadlineExceeded, `sqlstate="" deadlineExceeded=true canceled=false`},
		{"canceled", context.Canceled, `sqlstate="" deadlineExceeded=false canceled=true`},
		{"malformed SQLSTATE", &pgconn.PgError{Code: "private-code-sentinel"}, `sqlstate="" deadlineExceeded=false canceled=false`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ck := assert.NewAborting(t)
			logs := captureLogs(t)
			warnDBFailure("test operation", fmt.Errorf("private-wrap-sentinel: %w", tc.cause))
			got := logs.String()
			ck.StrContains(got, `msg="test operation" `+tc.fields)
			ck.False(strings.Contains(got, "private-"))
		})
	}
}
