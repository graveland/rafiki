package main

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/recall"
	"go.graveland.dev/rafiki/pkg/recalldb"
	"go.graveland.dev/rafiki/pkg/tasks"
	"go.graveland.dev/rafiki/pkg/tasksdb"
)

func TestTaskResolutionMountedMCPAtomicWithSingleConnection(t *testing.T) {
	f := newForkFixture(t)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	ck := assert.NewAborting(t)
	cfg := f.pool.Config()
	cfg.MaxConns = 1
	cfg.MinConns = 0
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	ck.NoError(err)
	defer pool.Close()
	f.ctrl.tasks = tasksdb.NewPostgresStore(pool)
	raw := recalldb.New(pool)
	f.ctrl.watchQueue = make(chan recall.Change, 1024)
	f.ctrl.recall = &recallRuntime{st: recall.Observing(raw, f.ctrl.publishTreeChange), render: raw}
	l := tasks.Ledger{OwnerUserID: f.owner, Scope: "projects.atomic"}
	_, err = f.ctrl.tasks.Add(ctx, l, "", []tasks.NewTask{{Content: "do", Name: "alias"}, {Content: "other", Name: "occupied"}})
	ck.NoError(err)
	_, mux := mountedMemoryLifecycle(t, f, newMCPFace(discardLogger(), nil, "test"))
	sid := mcpHandshake(t, mux, proxyUserToken)
	call := func(id int, changes string) bool {
		_, _, messages := mcpPost(t, mux, sid, proxyUserToken, fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"method":"tools/call","params":{"name":"task_update","arguments":{"ledger":"projects.atomic","changes":%s}}}`, id, changes))
		_, failed := mcpResultText(t, messages, float64(id))
		return failed
	}
	ck.True(call(3, `[{"handle":"alias","name":"occupied","status":"completed","resolution":"rolled back"}]`))
	a := recall.WithActor(ctx, recall.Actor{Kind: recall.ActorHuman, OwnerUserID: f.owner})
	_, err = raw.GetMemory(a, f.owner, "projects.atomic.tasks.1.resolution")
	ck.ErrorIs(err, recall.ErrNotFound)
	ck.Eq(0, len(f.ctrl.watchQueue))
	rows, err := f.ctrl.tasks.List(ctx, tasks.ListFilter{Ledger: &l})
	ck.NoError(err)
	ck.Eq(tasks.StatusPending, rows[0].Status)
	ck.False(call(4, `[{"handle":"alias","name":"renamed","status":"completed","resolution":"committed"}]`))
	m, err := raw.GetMemory(a, f.owner, "projects.atomic.tasks.1.resolution")
	ck.NoError(err)
	ck.Eq("committed", m.Body)
	rows, err = f.ctrl.tasks.List(ctx, tasks.ListFilter{Ledger: &l})
	ck.NoError(err)
	ck.Eq("renamed", rows[0].Name)
	ck.Eq(tasks.StatusCompleted, rows[0].Status)
	ck.Eq(2, len(f.ctrl.watchQueue))
	for _, want := range []struct{ kind, path string }{
		{"memory", l.Scope + ".tasks.1.resolution"},
		{"task", l.Scope + ".tasks.1"},
	} {
		ch := <-f.ctrl.watchQueue
		ck.Eq(want.kind, ch.Kind)
		ck.Eq(want.path, ch.Path)
	}
}
