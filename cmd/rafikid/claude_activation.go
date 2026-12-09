// SPDX-License-Identifier: Apache-2.0

package main

import (
	"sync"

	"go.graveland.dev/rafiki/pkg/child"
)

// A ReadyOnSpawn Claude closes Idle independently of stdout. Let stdout
// sniff early, but do not run OnMeta against an absent or previous row. The
// first callback waits here, preserving frame order without sampling raw
// metadata or buffering an unbounded sequence of unvalidated tokens.
type claudeMetaGate struct {
	ready  chan struct{}
	once   sync.Once
	active bool // written before close(ready), read only after it
}

func gateClaudeMeta(spec *child.SpawnSpec, generation uint64) *claudeMetaGate {
	if generation == 0 {
		return nil
	}
	g := &claudeMetaGate{ready: make(chan struct{})}
	onMeta := spec.OnMeta
	spec.OnMeta = func(md child.SnifferMetadata) {
		<-g.ready
		if g.active {
			onMeta(md)
		}
	}
	return g
}

func (g *claudeMetaGate) finish(active bool) {
	if g != nil {
		g.once.Do(func() { g.active = active; close(g.ready) })
	}
}

func (r *claudeDeliveryRegistry) isCurrent(id string, gen uint64) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.gens[id] == gen
}
