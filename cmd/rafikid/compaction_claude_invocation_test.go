// SPDX-License-Identifier: Apache-2.0

package main

import (
	"testing"

	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/compactops"
	"go.graveland.dev/rafiki/pkg/server"
)

func TestCompactionClaudeInvocationWitness(t *testing.T) {
	a := assert.NewAborting(t)
	f := &captureFlights{}
	cut := &captureCut{child: "c_fixture", retired: "current"}
	key := compactops.Invocation("handover", "", "")
	other := compactops.Invocation("", "handover", "")
	duplicate := compactops.Invocation("dup", "", "")
	stale := compactops.Invocation("stale", "", "")
	subagent := compactops.Invocation("", "HANDOVER.md", "")
	f.save(cut.child, captureFlight{generation: 2, closing: cut})
	report := func(session string, generation uint64, native bool, args ...[32]byte) {
		f.recordCompactCalls(server.CaptureReport{Session: cut.child, ClaudeSession: session, Generation: generation, CompactCalls: args, CompactSubagent: native})
	}
	report("retired", 2, false, other)
	report("current", 1, false, stale)
	report("current", 2, false, key, duplicate)
	report("current", 2, false, key)
	report("current", 2, true, subagent, duplicate)
	a.Eq(errCompactWitness, f.consumeCompactCall(cut, other))
	a.Eq(errCompactWitness, f.consumeCompactCall(cut, stale))
	a.Eq(errCompactTask, f.consumeCompactCall(cut, duplicate))
	a.Eq(errCompactWitness, f.consumeCompactCall(cut, duplicate), "the refusal consumed both matching witnesses")
	a.Eq(errCompactTask, f.consumeCompactCall(cut, subagent))
	report("current", 2, false, subagent)
	a.NoError(f.consumeCompactCall(cut, subagent), "a new main-thread request may use the same file")
	a.NoError(f.consumeCompactCall(cut, key))
	a.Eq(errCompactWitness, f.consumeCompactCall(cut, key))
}

func TestCompactionClaudeInvocationWitnessEvictsOldest(t *testing.T) {
	a := assert.NewAborting(t)
	f := &captureFlights{}
	cut := &captureCut{child: "c_fixture", retired: "current"}
	f.save(cut.child, captureFlight{generation: 2, closing: cut})
	var digests [65][32]byte
	for i := range digests {
		digests[i][0] = byte(i + 1)
		f.recordCompactCalls(server.CaptureReport{Session: cut.child, ClaudeSession: cut.retired, Generation: 2, CompactCalls: digests[i : i+1]})
	}
	a.Eq(errCompactWitness, f.consumeCompactCall(cut, digests[0]))
	a.NoError(f.consumeCompactCall(cut, digests[1]), "the second-oldest entry is still usable")
	a.NoError(f.consumeCompactCall(cut, digests[64]), "new witnesses still enter a full map")
}
