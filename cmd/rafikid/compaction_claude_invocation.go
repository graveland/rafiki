// SPDX-License-Identifier: Apache-2.0

package main

import (
	"errors"

	"go.graveland.dev/rafiki/pkg/compactops"
	pb "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/server"
	"google.golang.org/protobuf/types/known/timestamppb"
)

var (
	errCompactTask    = errors.New("compact acts on the main conversation; a Task subagent cannot call it")
	errCompactWitness = errors.New("compact: cannot establish a unique unused tool request in the current Claude session")
)

type compactCallKey struct {
	session string
	args    [32]byte
}

type compactCallState struct {
	subagent  bool
	ambiguous bool
	used      bool
}

// Before each permit's Done, retain exact tool requests from the committed
// response. Do not drop entries on overflow: that could hide a competing match.
// A restart loses only authority, never grants it.
func (f *captureFlights) recordCompactCalls(r server.CaptureReport) {
	if r.Generation == 0 || r.ClaudeSession == "" || len(r.CompactCalls) == 0 {
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	s := f.flight(r.Session)
	if s.generation != r.Generation || s.compactOverflow {
		return
	}
	if s.compactCalls == nil {
		s.compactCalls = make(map[compactCallKey]compactCallState)
	}
	for _, args := range r.CompactCalls {
		k := compactCallKey{session: r.ClaudeSession, args: args}
		if call, exists := s.compactCalls[k]; exists {
			call.ambiguous = true
			s.compactCalls[k] = call
		} else if len(s.compactCalls) >= 64 {
			s.compactOverflow = true
			break
		} else {
			s.compactCalls[k] = compactCallState{subagent: r.CompactSubagent}
		}
	}
	f.save(r.Session, s)
}

func (f *captureFlights) consumeCompactCall(cut *captureCut, args [32]byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	s := f.flight(cut.child)
	k := compactCallKey{session: cut.retired, args: args}
	call, ok := s.compactCalls[k]
	if args == ([32]byte{}) || s.closing != cut || s.count != 0 || s.compactOverflow || !ok || call.used || call.ambiguous {
		return errCompactWitness
	}
	call.used = true
	s.compactCalls[k] = call
	if call.subagent {
		return errCompactTask
	}
	return nil
}

func (c *Controller) failClaudePreStop(op compactops.Op, run *compactionRun, err error, drainFailure string) {
	if errors.Is(err, errCompactTask) || errors.Is(err, errCompactWitness) {
		c.publishClaudeCompactionFailure(op, run, err.Error())
		return
	}
	c.failClaudeCompaction(op, run, drainFailure)
}

func (c *Controller) publishCompactInvocationRefusal(id, reason string) {
	if reason != errCompactTask.Error() && reason != errCompactWitness.Error() {
		return
	}
	c.publishEvent(id, &pb.Event{ChildId: id, Ts: timestamppb.Now(), Payload: &pb.Event_Error{Error: &pb.ErrorEvent{
		Code: "invalid_argument", Message: reason,
	}}})
}
