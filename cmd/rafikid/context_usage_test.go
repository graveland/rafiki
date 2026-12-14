// SPDX-License-Identifier: Apache-2.0

package main

import (
	"strings"
	"testing"
	"time"

	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/eventlogdb"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/inboxdb"
	"go.graveland.dev/rafiki/pkg/protocol"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func usageFixture(t *testing.T) (*forkFixture, string) {
	t.Helper()
	f := newForkFixture(t)
	id := uniqueForkName("context")
	f.ctrl.daemonID = uniqueForkName("daemon")
	f.ctrl.evlog = eventlogdb.New(f.pool)
	f.ctrl.SetCatalog(seedTestCatalog(t, map[string]int{"anthropic/claude-opus-5": 100}))
	f.ctrl.st.Insert(&childstore.Session{ChildID: id, OwnerUserID: f.owner, Kind: protocol.KindClaude, Provider: "anthropic", Model: "claude-opus-5", StartedAt: time.Now(), Status: protocol.StatusIdle, Labels: map[string]string{"rafiki/daemon": f.ctrl.daemonID}})
	assert.NewAborting(t).NoError(f.ctrl.writeRecord(id))
	return f, id
}

func usageTurn(id string, n int64) *rafikiv1.Event {
	cache := int64(30)
	return &rafikiv1.Event{ChildId: id, Ts: timestamppb.Now(), Payload: &rafikiv1.Event_TurnEnd{TurnEnd: &rafikiv1.TurnEnd{Usage: &rafikiv1.Usage{InputTokens: &n, CacheReadTokens: &cache}}}}
}
func usageBoundary(id string) *rafikiv1.Event {
	return &rafikiv1.Event{ChildId: id, Ts: timestamppb.Now(), Payload: &rafikiv1.Event_CompactionBoundary{CompactionBoundary: &rafikiv1.CompactionBoundary{}}}
}

func TestContextUsageLastTurnAndBoundary(t *testing.T) {
	a := assert.NewAborting(t)
	f, id := usageFixture(t)
	svc := contextService{f.ctrl, id}
	check := func(want string) { text, err := svc.Usage(t.Context()); a.NoError(err); a.StrContains(text, want) }
	check("prompt: unknown")
	f.ctrl.publishEvent(id, usageTurn(id, 50))
	check("prompt: 80 tokens (last call, anthropic/claude-opus-5,")
	check("used: 80.0%")
	f.ctrl.publishEvent(id, usageBoundary(id))
	check("unknown since the last compaction")
}

func TestContextWarningThresholdResetAndDisabled(t *testing.T) {
	a := assert.NewAborting(t)
	f, id := usageFixture(t)
	c := f.ctrl
	c.contextWarning = 0.8
	source := c.toolNoticesFor(id)
	deliver := func(warn bool) {
		text, finish := source(t.Context(), 2048)
		a.Eq(warn, strings.Contains(text, "Your context is 80.0% full"))
		if finish != nil {
			finish(true)
		}
	}
	c.publishEvent(id, usageTurn(id, 49))
	deliver(false)
	c.publishEvent(id, usageTurn(id, 50))
	deliver(true)
	c.publishEvent(id, usageTurn(id, 50))
	deliver(false)
	c.publishEvent(id, usageBoundary(id))
	c.publishEvent(id, usageTurn(id, 50))
	deliver(true)
	c.publishEvent(id, usageBoundary(id))
	c.contextWarning = 0
	c.publishEvent(id, usageTurn(id, 50))
	deliver(false)
	pending, err := inboxdb.New(f.pool).Pending(t.Context(), id)
	a.NoError(err)
	a.Len(pending, 0)
}
