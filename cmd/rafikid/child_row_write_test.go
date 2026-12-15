// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/protocol"
)

type childRowBarrierStore struct {
	childstore.ChildStore
	entered chan childstore.ChildRecord
	release chan struct{}
}

func (s *childRowBarrierStore) Upsert(ctx context.Context, rec childstore.ChildRecord) error {
	s.entered <- rec
	if rec.ChildID == "c_same" && rec.Model == "first" {
		select {
		case <-s.release:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

func insertChildRowFixture(c *Controller, id, name, model string) {
	c.st.Insert(&childstore.Session{
		ChildID: id, Name: name, Model: model, Kind: protocol.KindFundi,
		Status: protocol.StatusIdle, StartedAt: time.Now(),
	})
}

func TestChildRowWriteSerializesSnapshotAndUpsert(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ck := assert.NewAborting(t)
		s := &childRowBarrierStore{entered: make(chan childstore.ChildRecord, 3), release: make(chan struct{})}
		release := sync.OnceFunc(func() { close(s.release) })
		defer release()
		c := &Controller{st: childstore.New(), children: s, daemonID: "test-daemon"}
		insertChildRowFixture(c, "c_same", "named", "first")
		insertChildRowFixture(c, "c_other", "other", "first")
		start := func(id string) <-chan error {
			done := make(chan error, 1)
			go func() { done <- c.writeRecord(id) }()
			return done
		}

		first := start("c_same")
		ck.Eq("first", (<-s.entered).Model, "first write in flight")
		ck.NoError(c.st.Update("c_same", func(s *childstore.Session) { s.Model = "middle" }))
		second := start("c_same")
		synctest.Wait()
		ck.Eq(0, len(s.entered), "second same-child write entered Upsert while first in flight")

		other := start("c_other")
		synctest.Wait()
		ck.Eq(1, len(s.entered), "different child must reach Upsert before releasing first")
		ck.Eq("c_other", (<-s.entered).ChildID)
		ck.NoError(<-other)

		// While the second writer is waiting, the current snapshot changes again.
		// Locking only Upsert would persist "middle" rather than "latest".
		ck.NoError(c.st.Update("c_same", func(s *childstore.Session) { s.Model = "latest" }))
		release()
		ck.NoError(<-first)
		ck.NoError(<-second)
		ck.Eq("latest", (<-s.entered).Model, "second writer must read after acquiring the lock")
	})
}
