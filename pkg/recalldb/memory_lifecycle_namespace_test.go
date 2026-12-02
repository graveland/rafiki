// SPDX-License-Identifier: Apache-2.0

package recalldb

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/recall"
	"go.graveland.dev/rafiki/pkg/tasks"
	"go.graveland.dev/rafiki/pkg/tasksdb"
)

func TestMemoryLifecycleSharedNamespaceTimesOutMemoryAndTaskWriters(t *testing.T) {
	st, pool := testStore(t)
	ck := assert.NewAborting(t)
	owner := insertUser(t, pool, "namespace-owner")
	ledger := tasks.Ledger{OwnerUserID: strings.ToUpper(owner), Scope: "projects.same-owner"}
	tasksStore := tasksdb.NewPostgresStore(pool)
	ctx, cancel := context.WithTimeout(humanMemoryContext(t.Context(), owner), 15*time.Second)
	defer cancel()
	holder, err := pool.Begin(ctx)
	ck.NoError(err)
	defer func() { _ = holder.Rollback(context.Background()) }()
	// Use a noncanonical spelling through the public recalldb API. Both actual
	// writer entrypoints must block on this holder's canonical advisory key.
	ck.NoError(LockMemoryNamespace(ctx, holder, strings.ToUpper(owner)))
	var lockTimeout, statementTimeout string
	ck.NoError(holder.QueryRow(ctx, `SELECT current_setting('lock_timeout'),current_setting('statement_timeout')`).Scan(&lockTimeout, &statementTimeout))
	ck.Eq("5s", lockTimeout)
	ck.Eq("15s", statementTimeout)
	put := func() error {
		_, err := st.PutMemory(ctx, owner, recall.Memory{Path: "projects.same-owner", Name: "proof", Body: "memory writer"}, recall.PutOpts{})
		return err
	}
	add := func() error {
		_, err := tasksStore.Add(ctx, ledger, "", []tasks.NewTask{{Content: "task writer"}})
		return err
	}
	memDone, taskDone := make(chan error, 1), make(chan error, 1)
	go func() { memDone <- put() }()
	go func() { taskDone <- add() }()
	tick := time.NewTicker(5 * time.Millisecond)
	defer tick.Stop()
	for {
		var blocked int
		ck.NoError(holder.QueryRow(ctx, `SELECT count(*) FROM pg_locks WHERE locktype='advisory' AND NOT granted AND pg_backend_pid()=ANY(pg_blocking_pids(pid))`).Scan(&blocked))
		if blocked == 2 {
			break
		}
		select {
		case err := <-memDone:
			t.Fatalf("memory write finished before both sessions were blocked: %v", err)
		case err := <-taskDone:
			t.Fatalf("task write finished before both sessions were blocked: %v", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-tick.C:
		}
	}
	for _, result := range []<-chan error{memDone, taskDone} {
		select {
		case err := <-result:
			ck.Eq(error(recall.ErrMemoryWriteTimeout), err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	var memories, taskRows int
	ck.NoError(holder.QueryRow(ctx, `SELECT (SELECT count(*) FROM conversations.memory WHERE owner_user_id=$1::uuid),(SELECT count(*) FROM conversations.tasks WHERE owner_user_id=$1::uuid)`, owner).Scan(&memories, &taskRows))
	ck.Eq(0, memories)
	ck.Eq(0, taskRows)
	ck.NoError(holder.Rollback(ctx))
	ck.NoError(put())
	ck.NoError(add())
	m, err := st.GetMemory(ctx, owner, "projects.same-owner", "proof")
	ck.NoError(err)
	ck.Eq("memory writer", m.Body)
	rows, err := tasksStore.List(ctx, tasks.ListFilter{Ledger: &ledger})
	ck.NoError(err)
	ck.Len(rows, 1)
	ck.Eq("task writer", rows[0].Content)
}
