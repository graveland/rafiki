package main

import (
	"testing"
	"testing/synctest"

	"go.graveland.dev/rafiki/pkg/store"

	"github.com/multigres/testkit/assert"
)

// TestRenewThenKillOrdersAndParallelises pins both halves of the fix: every
// lease is renewed before any child is killed, and the kills run concurrently.
// A takeover invalidates leases in bulk, so a serial kill loop can outlast the
// TTL of the leases it has not renewed yet.
func TestRenewThenKillOrdersAndParallelises(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := assert.NewAborting(t)
		held := map[string]store.Lease{
			"c1": {ConversationID: "v1", Token: "t1"},
			"c2": {ConversationID: "v2", Token: "t2"},
			"c3": {ConversationID: "v3", Token: "t3"},
		}
		type call struct {
			childID string
			kill    bool
		}
		calls := make(chan call, 2*len(held))
		releaseKills := make(chan struct{})
		done := make(chan struct{})
		go func() {
			defer close(done)
			renewThenKill(held, func(childID string) (bool, error) {
				calls <- call{childID: childID}
				return false, nil
			}, func(childID string) {
				calls <- call{childID: childID, kill: true}
				<-releaseKills
			})
		}()

		// Even a serial implementation becomes quiescent, but only its first
		// kill can enter. Snapshot the calls, then release before asserting so
		// the serial case fails normally without stranding a goroutine.
		synctest.Wait()
		var beforeRelease []call
		for len(calls) > 0 {
			beforeRelease = append(beforeRelease, <-calls)
		}
		close(releaseKills)
		<-done

		c.Len(beforeRelease, 2*len(held), "all renewals and kills must enter before any kill can finish: %v", beforeRelease)
		renewed, killed := map[string]bool{}, map[string]bool{}
		for i, call := range beforeRelease {
			c.Eq(i >= len(held), call.kill, "call %d (%s): every renewal must precede every kill", i, call.childID)
			seen := renewed
			if call.kill {
				seen = killed
			}
			_, known := held[call.childID]
			c.True(known, "call for unknown lease %s", call.childID)
			c.False(seen[call.childID], "duplicate call: %+v", call)
			seen[call.childID] = true
		}
	})
}
