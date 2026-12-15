package main

import (
	"strings"
	"sync"
	"testing"
	"time"

	"go.graveland.dev/rafiki/pkg/store"

	"github.com/multigres/testkit/assert"
)

// TestRenewThenKillOrdersAndParallelises pins both halves of the fix: every
// lease is renewed before any child is killed, and the kills run concurrently.
// A takeover invalidates leases in bulk, so a serial kill loop can outlast the
// TTL of the leases it has not renewed yet.
func TestRenewThenKillOrdersAndParallelises(t *testing.T) {
	c := assert.NewCollecting(t)
	var mu sync.Mutex
	var order []string
	entered, release, done := make(chan struct{}, 3), make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()

	lost := func(childID string) {
		mu.Lock()
		order = append(order, "kill:"+childID)
		mu.Unlock()
		entered <- struct{}{}
		<-release
	}
	renew := func(childID string) (bool, error) {
		mu.Lock()
		order = append(order, "renew:"+childID)
		mu.Unlock()
		return false, nil
	}

	held := map[string]store.Lease{
		"c1": {ConversationID: "v1", Token: "t1"},
		"c2": {ConversationID: "v2", Token: "t2"},
		"c3": {ConversationID: "v3", Token: "t3"},
	}

	go func() {
		renewThenKill(held, renew, lost)
		close(done)
	}()
	guard := time.NewTimer(3 * time.Second)
	defer guard.Stop()
	for range held {
		select {
		case <-entered:
		case <-guard.C:
			unblock()
			<-done
			t.Fatal("not all kill callbacks entered before release (serial kills)")
		}
	}
	unblock()
	<-done

	mu.Lock()
	defer mu.Unlock()

	c.Require().Len(order, 6, "recorded %d events, want 6", len(order))
	for i, ev := range order[:3] {
		if !strings.HasPrefix(ev, "renew:") {
			t.Errorf("event %d = %q, want a renew — every renewal must precede every kill", i, ev)
		}
	}
}
