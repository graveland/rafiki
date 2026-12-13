// SPDX-License-Identifier: Apache-2.0

package tui

import (
	"context"
	"time"

	tea "charm.land/bubbletea/v2"
	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	pb "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/tui/session"
)

const transcriptPageSize = 128

// Scrollback pages are newest-first, and deliberately separate from the live
// session. Only the current page is laid out, so returning from deep history
// (or changing the rail width there) never reflows every page already read.
// Page zero is the newest transcript; historical pages are numbered from one.
const historyCacheRadius = 2

type historyPage struct {
	before  time.Time // request bound; retained even after the content is evicted
	session *session.Session
	// Orphan results on this page may answer calls on the next older page.
	results map[string]*pb.ToolResultBlock
}

type scrollback struct {
	byConversation bool
	before         time.Time
	pages          []historyPage // excludes the live page
	newestResults  map[string]*pb.ToolResultBlock
	page           int
	reader         *paneState
	inFlight       bool
	rolling        bool
	rollAttempt    int
	navigation     uint64
}

type olderHistoryMsg struct {
	id         string
	owner      *scrollback
	navigation uint64
	from, page int
	older      bool
	before     time.Time
	results    map[string]*pb.ToolResultBlock
	events     []*pb.Event
	err        error
}

func (c *Cockpit) getTranscriptPage(id string, byConversation bool, before time.Time) ([]*pb.Event, error) {
	req := &pb.GetHistoryRequest{Limit: proto.Int32(transcriptPageSize)}
	if byConversation {
		req.ConversationId = id
	} else {
		req.ChildId = id
	}
	if !before.IsZero() {
		req.Before = timestamppb.New(before)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	resp, err := c.client.GetHistory(ctx, connect.NewRequest(req))
	if err != nil {
		return nil, err
	}
	return resp.Msg.GetEvents(), nil
}

func olderTranscriptBound(events []*pb.Event) time.Time {
	// The server widens ties at the cut. A short page is terminal; an
	// exactly full page might need one empty probe to prove exhaustion.
	if len(events) < transcriptPageSize {
		return time.Time{}
	}
	if ts := events[0].GetTs(); ts != nil && ts.IsValid() {
		return ts.AsTime()
	}
	return time.Time{}
}

func (c *Cockpit) seedScrollback(id string, byConversation bool, s *session.Session, events []*pb.Event) {
	b := &scrollback{byConversation: byConversation, before: olderTranscriptBound(events)}
	if !b.before.IsZero() {
		b.newestResults = unmatchedHistoryResults(s, events)
	}
	c.pane(id).scrollback = b
}

func unmatchedHistoryResults(s *session.Session, events []*pb.Event) map[string]*pb.ToolResultBlock {
	ids := make(map[string]bool)
	for _, block := range s.Blocks {
		for _, call := range block.ToolCalls {
			ids[call.ID] = true
		}
	}
	var results map[string]*pb.ToolResultBlock
	remember := func(id string, tr *pb.ToolResultBlock) {
		if id != "" && !ids[id] && results[id] == nil {
			if results == nil {
				results = make(map[string]*pb.ToolResultBlock)
			}
			results[id] = tr
		}
	}
	// Keep boundary results close to their source so scrollback eviction
	// drops the original payload, too.
	for i := len(events) - 1; i >= 0; i-- {
		for _, cb := range events[i].GetUserMessage().GetContent() {
			if tr := cb.GetToolResult(); tr != nil {
				remember(tr.GetToolUseId(), tr)
			}
		}
	}
	return results
}

func (c *Cockpit) olderHistoryCmd(id string, b *scrollback, page int) tea.Cmd {
	if b.inFlight {
		return nil
	}
	before := b.before
	if page <= len(b.pages) {
		before = b.pages[page-1].before
	}
	if before.IsZero() {
		return nil
	}
	from, navigation, byConversation := b.page, b.navigation, b.byConversation
	var results map[string]*pb.ToolResultBlock
	var readNewer time.Time
	if page == 1 {
		results = b.newestResults
	} else if newer := b.pages[page-2]; newer.session != nil {
		results = newer.results
	} else {
		readNewer = newer.before
	}
	b.inFlight = true
	return func() tea.Msg {
		m := olderHistoryMsg{id: id, owner: b, navigation: navigation, from: from, page: page, older: page > from, before: before, results: results}
		if !readNewer.IsZero() {
			// A cache miss on the boundary's newer side needs that page's
			// orphan results as well, not its renderer or viewport.
			events, err := c.getTranscriptPage(id, byConversation, readNewer)
			if err != nil {
				m.err = err
				return m
			}
			s := session.New(id)
			for _, ev := range events {
				s.ApplyHistory(ev)
			}
			m.results = unmatchedHistoryResults(s, events)
		}
		m.events, m.err = c.getTranscriptPage(id, byConversation, before)
		return m
	}
}

func (c *Cockpit) applyOlderHistory(msg olderHistoryMsg) {
	root := c.panes[msg.id]
	b := msg.owner
	if root == nil || root.scrollback != b || !b.inFlight {
		return // the session was evicted or its latest page was replaced
	}
	b.inFlight = false
	visible := c.viewing() == msg.id || (c.searchOpen && c.searchConv == msg.id)
	if msg.err != nil {
		if visible {
			c.setNotice("history unavailable: " + trimRPCError(msg.err))
		}
		return
	}
	for _, ev := range msg.events {
		if ts := ev.GetTs(); ts == nil || !ts.IsValid() || !ts.AsTime().Before(msg.before) {
			// A daemon ignoring the bound must not loop or duplicate rows.
			if msg.page > len(b.pages) {
				b.before = time.Time{}
			}
			if visible {
				c.setNotice("daemon did not return an older history page")
			}
			return
		}
	}
	if msg.page > len(b.pages) {
		b.before = olderTranscriptBound(msg.events)
		if len(msg.events) == 0 {
			return
		}
		b.pages = append(b.pages, historyPage{before: msg.before})
	}
	s := session.New(msg.id)
	for _, ev := range msg.events {
		s.ApplyHistory(ev)
	}
	s.FinishHistoryPage(msg.results)
	b.pages[msg.page-1] = historyPage{before: msg.before, session: s, results: unmatchedHistoryResults(s, msg.events)}
	p := root.displayPane()
	atEdge := (msg.older && p.vp.AtTop()) || (!msg.older && p.vp.AtBottom())
	if b.page == msg.from && b.navigation == msg.navigation && atEdge {
		c.showHistoryPage(root, msg.page, msg.older)
	} else {
		b.trim()
	}
}

func (b *scrollback) trim() {
	for i := range b.pages {
		if page := i + 1; page < b.page-historyCacheRadius || page > b.page+historyCacheRadius {
			b.pages[i].session, b.pages[i].results = nil, nil
		}
	}
}

func (p *paneState) displayPane() *paneState {
	if p.scrollback != nil && p.scrollback.page != 0 {
		return p.scrollback.reader
	}
	return p
}

func (p *paneState) displaySession(s *session.Session) *session.Session {
	if p.scrollback != nil && p.scrollback.page != 0 {
		return p.scrollback.pages[p.scrollback.page-1].session
	}
	return s
}

// Enter an older page at its bottom and a newer one at its top: the reader
// lands next to the page boundary in either direction. End returns to live.
func (c *Cockpit) showHistoryPage(root *paneState, page int, bottom bool) {
	b := root.scrollback
	b.page = page
	b.navigation++
	b.trim()
	if page == 0 {
		b.reader = nil
		root.vp.GotoTop()
		root.atBottom = root.vp.AtBottom()
		return
	}
	b.reader = c.newPane()
	b.reader.atBottom = bottom
	if !bottom {
		// An empty viewport reports AtBottom irrespective of intent. The
		// first fill must honor the reader's requested edge instead.
		b.reader.topOnFill = true
	}
}

func (c *Cockpit) pageTranscript(id string, older bool) tea.Cmd {
	root := c.panes[id]
	if root == nil || root.scrollback == nil {
		return nil
	}
	b := root.scrollback
	page := b.page - 1
	if older {
		page = b.page + 1
	}
	if page < 0 {
		return nil
	}
	if page == 0 || (page <= len(b.pages) && b.pages[page-1].session != nil) {
		c.showHistoryPage(root, page, older)
		return nil
	}
	return c.olderHistoryCmd(id, b, page)
}
