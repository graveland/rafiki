// SPDX-License-Identifier: Apache-2.0

package main

import (
	"sync"
	"testing"
	"time"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/routepolicy"
	"go.graveland.dev/rafiki/pkg/routing"

	"github.com/multigres/testkit/assert"
)

// routingSourceController builds the minimal Controller liveRoutingSource needs.
func routingSourceController() *Controller {
	return &Controller{st: childstore.New(), cm: newChildManager()}
}

// TestRoutingSourceFallsBackToSpawnSpecWhenRowMissing pins the fallback: when
// the child's row is gone the closure returns the spawn-time spec rather than
// the zero spec.
func TestRoutingSourceFallsBackToSpawnSpecWhenRowMissing(t *testing.T) {
	ck := assert.NewAborting(t)
	c := routingSourceController()
	want, err := routing.ParseSpec("sort=price")
	ck.NoError(err, "ParseSpec spawn spec")

	src := c.liveRoutingSource("c_missing", "z-ai/glm-5.3-flash", "sort=price")
	ck.EqDeep(want, src(), "a missing row must fall back to the spawn-time spec")
}

// TestRoutingSourceFallbackMergesLivePolicy pins the missing-row arm with a
// policy present: the fallback is the spawn-time spec merged UNDER the live
// rows, not the bare spawn spec — a data flag added after a row was lost must
// still hold.
func TestRoutingSourceFallbackMergesLivePolicy(t *testing.T) {
	ck := assert.NewAborting(t)
	c := routingSourceController()
	p := routepolicy.NewPolicy()
	ck.NoError(p.Load([]routepolicy.Row{{ModelLine: "*", Spec: "zdr"}}), "policy Load")
	c.SetRoutePolicy(p)

	src := c.liveRoutingSource("c_missing", "z-ai/glm-5.3-flash", "sort=price")
	want, err := routing.ParseSpec("sort=price,zdr")
	ck.NoError(err, "ParseSpec")
	ck.EqDeep(want, src(), "the missing-row fallback must still merge the live policy")
}

// TestRoutingSourceReflectsStoreUpdate pins the steer leg: an operator's
// steering write (childstore.Store.SetRouting, which Controller.SetChildRouting
// drives) is visible on the NEXT read, not frozen at spawn.
func TestRoutingSourceReflectsStoreUpdate(t *testing.T) {
	ck := assert.NewAborting(t)
	c := routingSourceController()
	c.st.Insert(&childstore.Session{
		ChildID: "c1", Status: protocol.StatusIdle, Kind: protocol.KindFundi, StartedAt: time.Now(),
	})
	ck.NoError(c.st.SetRouting("c1", "sort=price,nodata"), "seed stored spec")

	src := c.liveRoutingSource("c1", "z-ai/glm-5.3-flash", "sort=price")
	first, err := routing.ParseSpec("sort=price,nodata")
	ck.NoError(err, "ParseSpec first")
	ck.EqDeep(first, src(), "the closure must read the stored spec")

	ck.NoError(c.st.SetRouting("c1", "sort=throughput"), "steer")
	second, err := routing.ParseSpec("sort=throughput")
	ck.NoError(err, "ParseSpec second")
	ck.EqDeep(second, src(), "after a steer the closure must return the new spec")
}

// TestRoutingSourceAppliesLivePolicy pins the other half: the routing policy is
// resolved on EVERY read, so a row written after the spawn — or a row whose
// sort is changed later — governs the child's next request. This is what makes
// `rafiki providers route set` a live fix for a broken provider/setting; baking
// the policy into the stored spec at spawn would leave it unable to change.
func TestRoutingSourceAppliesLivePolicy(t *testing.T) {
	ck := assert.NewAborting(t)
	c := routingSourceController()
	p := routepolicy.NewPolicy()
	ck.NoError(p.Load([]routepolicy.Row{
		{ModelLine: "*", Spec: "sort=price"},
		{ModelLine: "z-ai/glm-flash-latest", Spec: "exclude=relace"},
	}), "policy Load")
	c.SetRoutePolicy(p)
	// The child is spawned with NO declaration of its own: the policy is all it
	// has, exactly the shape that put a live child on a bad provider.
	c.st.Insert(&childstore.Session{
		ChildID: "c1", Status: protocol.StatusIdle, Kind: protocol.KindFundi, StartedAt: time.Now(),
	})

	src := c.liveRoutingSource("c1", "openrouter/~z-ai/glm-flash-latest", "")
	first, err := routing.ParseSpec("sort=price,exclude=relace")
	ck.NoError(err, "ParseSpec first")
	ck.EqDeep(first, src(), "the line row and the global row must both apply")

	// An operator edits the policy: the exclusion stays (monotone), the sort
	// CHANGES. Both must reach the running child, not only the newly-added key.
	ck.NoError(p.Load([]routepolicy.Row{
		{ModelLine: "*", Spec: "sort=latency"},
		{ModelLine: "z-ai/glm-flash-latest", Spec: "exclude=relace"},
	}), "policy Load (edited)")
	second, err := routing.ParseSpec("sort=latency,exclude=relace")
	ck.NoError(err, "ParseSpec second")
	ck.EqDeep(second, src(), "a changed policy sort must reach the running child")

	// A declaration still wins per key over the live policy: the child's own
	// sort is not overridden by the global row.
	ck.NoError(c.st.SetRouting("c1", "sort=throughput"), "declared sort")
	third, err := routing.ParseSpec("sort=throughput,exclude=relace")
	ck.NoError(err, "ParseSpec third")
	ck.EqDeep(third, src(), "declared keys win; the policy fills the rest")

	// The declared string is now cached, so the next read takes the cache-hit
	// path — and must still merge a policy edit made since. A merge that rode
	// only the re-parse branches would freeze the policy for every cache hit.
	ck.NoError(p.Load([]routepolicy.Row{
		{ModelLine: "*", Spec: "sort=latency,nodata"},
		{ModelLine: "z-ai/glm-flash-latest", Spec: "exclude=relace"},
	}), "policy Load (after cache warm)")
	fourth, err := routing.ParseSpec("sort=throughput,exclude=relace,nodata")
	ck.NoError(err, "ParseSpec fourth")
	ck.EqDeep(fourth, src(), "a cache-hit read must still merge the live policy")
}

// TestRoutingSourceConcurrentReadsAndWritesAreRaceFree runs the closure's cache
// against a concurrent steering writer under -race: eight readers vs a writer
// calling SetRouting.
func TestRoutingSourceConcurrentReadsAndWritesAreRaceFree(t *testing.T) {
	ck := assert.NewAborting(t)
	c := routingSourceController()
	c.st.Insert(&childstore.Session{
		ChildID: "c1", Status: protocol.StatusIdle, Kind: protocol.KindFundi, StartedAt: time.Now(),
	})
	ck.NoError(c.st.SetRouting("c1", "sort=price"), "seed stored spec")

	src := c.liveRoutingSource("c1", "z-ai/glm-5.3-flash", "sort=price")

	var wg sync.WaitGroup
	stop := make(chan struct{})
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					_ = src()
				}
			}
		}()
	}

	for i := range 200 {
		spec := "sort=price"
		if i%2 == 1 {
			spec = "sort=throughput"
		}
		if err := c.st.SetRouting("c1", spec); err != nil {
			t.Fatalf("SetRouting: %v", err)
		}
	}
	close(stop)
	wg.Wait()

	want, err := routing.ParseSpec("sort=throughput")
	ck.NoError(err, "ParseSpec final")
	ck.EqDeep(want, src(), "the final read must reflect the last write")
}
