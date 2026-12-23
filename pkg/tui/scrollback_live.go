// SPDX-License-Identifier: Apache-2.0

package tui

import (
	"slices"
	"time"

	tea "charm.land/bubbletea/v2"
	"google.golang.org/protobuf/proto"

	pb "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/tui/session"
)

// Bound accumulated layout and content in an attached pane as well as at
// first attach. Leave headroom between rolls; they each read one durable page.
const liveHistoryHighWater = 4 * transcriptPageSize

type rollHistoryMsg struct {
	id         string
	owner      *scrollback
	navigation uint64
	events     []*pb.Event
	err        error
}

func (c *Cockpit) maybeRollHistory() tea.Cmd {
	id := c.focusChild
	if id == "" || id != c.viewing() {
		return nil
	}
	p, s := c.panes[id], c.sessions[id]
	if p == nil || s == nil || p.scrollback == nil || !p.atBottom {
		return nil
	}
	b := p.scrollback
	if b.page != 0 || b.inFlight || b.rolling || b.byConversation ||
		s.Finalized < liveHistoryHighWater || s.Finalized-b.rollAttempt < transcriptPageSize {
		return nil
	}
	b.rolling, b.rollAttempt = true, s.Finalized
	navigation := b.navigation
	return func() tea.Msg {
		events, err := c.getTranscriptPage(id, false, time.Time{})
		return rollHistoryMsg{id: id, owner: b, navigation: navigation, events: events, err: err}
	}
}

func (c *Cockpit) applyHistoryRoll(m rollHistoryMsg) {
	p := c.panes[m.id]
	if p == nil || p.scrollback != m.owner || !m.owner.rolling {
		return
	}
	b := m.owner
	b.rolling = false
	if m.err != nil {
		return // keep everything; a failed optional read does not stop live viewing
	}
	if b.page != 0 || b.inFlight || b.navigation != m.navigation || !p.atBottom {
		b.rollAttempt = 0 // try again once the reader is following live
		return
	}
	s := c.sessions[m.id]
	if s == nil || len(m.events) < transcriptPageSize {
		return
	}
	// Keep the streamed side of the seam, not the RPC's copy: the latter
	// might have raced ahead or be behind. Cursor, linked sends, durations,
	// provisional rows and anything streamed during the RPC stay untouched.
	cut, bound := historySeam(s, m.events)
	if cut == 0 {
		return
	}
	s.Blocks = slices.Delete(s.Blocks, 0, cut)
	// Make the oversized backing array collectible as well as its payloads.
	s.Blocks = slices.Clone(s.Blocks)
	s.Finalized -= cut
	p.invalidate()
	p.scrollback = &scrollback{
		before:        bound,
		newestResults: unmatchedHistoryResults(s, m.events),
	}
}

// historySeam requires the whole durable page's visible content to match
// live blocks in order, by timestamp and content. The cut then uses an
// exact chat message as its anchor and keeps its entire timestamp group.
// Neither ordinal space provides a join key for this comparison.
func historySeam(s *session.Session, events []*pb.Event) (int, time.Time) {
	if s.Finalized < liveHistoryHighWater {
		return 0, time.Time{}
	}
	anchors := historyAnchors(s, events)
	if len(anchors) == 0 {
		return 0, time.Time{}
	}
	// The suffix minimum detects an out-of-order row on the retained side,
	// which would otherwise also be returned by the strictly-older RPC.
	suffixMin := make([]time.Time, len(s.Blocks))
	minAt := s.Blocks[len(s.Blocks)-1].At
	for i := len(s.Blocks) - 1; i >= 0; i-- {
		if at := s.Blocks[i].At; at.Before(minAt) {
			minAt = at
		}
		suffixMin[i] = minAt
	}
	var prefixMax time.Time
	for i, block := range s.Blocks[:s.Finalized] {
		at := block.At
		if i >= transcriptPageSize && len(s.Blocks)-i >= transcriptPageSize/2 &&
			prefixMax.Before(at) && !suffixMin[i].Before(at) && anchors[at.UTC()] {
			return i, at
		}
		if at.After(prefixMax) {
			prefixMax = at
		}
	}
	return 0, time.Time{}
}

// historyAnchors matches each visible stored block to a distinct live block
// in order. Extra live blocks (for example diagnostics) are fine, but a
// missing, changed or timestamp-shifted stored block invalidates the roll.
// A page ahead of the live stream also fails this check; keep the live tail
// rather than trying to splice in rows from a different snapshot.
func historyAnchors(s *session.Session, events []*pb.Event) map[time.Time]bool {
	archived := session.New(s.ChildID)
	var prev time.Time
	for _, ev := range events {
		ts := ev.GetTs()
		if ts == nil || !ts.IsValid() {
			return nil
		}
		at := ts.AsTime()
		if at.Unix() <= 0 || at.Before(prev) {
			return nil
		}
		prev = at
		archived.ApplyHistory(ev)
	}
	anchors := make(map[time.Time]bool)
	next := 0
	for _, stored := range archived.Blocks {
		for next < len(s.Blocks) && !sameHistoryWitness(s.Blocks[next], stored) {
			next++
		}
		if next == len(s.Blocks) {
			return nil
		}
		if next < s.Finalized && (stored.Kind == session.KindUser || stored.Kind == session.KindAssistant) {
			anchors[stored.At.UTC()] = true
		}
		next++
	}
	return anchors
}

func sameHistoryWitness(live, stored session.Block) bool {
	if live.Kind != stored.Kind || !live.Final || live.Provisional || live.Text != stored.Text || !live.At.Equal(stored.At) {
		return false
	}
	switch live.Kind {
	case session.KindAssistant:
		return live.StopReason == stored.StopReason && slices.EqualFunc(live.Content, stored.Content, func(a, b *pb.ContentBlock) bool { return proto.Equal(a, b) })
	case session.KindUser:
		return slices.EqualFunc(live.Images, stored.Images, func(a, b *pb.ImageBlock) bool { return proto.Equal(a, b) })
	case session.KindInjected:
		return live.InjectedKind == stored.InjectedKind
	case session.KindSystem:
		return true
	case session.KindResult:
		return true
	}
	return false
}
