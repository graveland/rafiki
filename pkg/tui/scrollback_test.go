// SPDX-License-Identifier: Apache-2.0

package tui

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	tea "charm.land/bubbletea/v2"
	"connectrpc.com/connect"
	"github.com/multigres/testkit/assert"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	pb "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/gen/rafiki/v1/rafikiv1connect"
	"go.graveland.dev/rafiki/pkg/tui/session"
)

type transcriptFixture struct {
	rafikiv1connect.ControlClient
	events []*pb.Event
	reads  []*pb.GetHistoryRequest
}

func (f *transcriptFixture) GetHistory(_ context.Context, req *connect.Request[pb.GetHistoryRequest]) (*connect.Response[pb.GetHistoryResponse], error) {
	m := req.Msg
	f.reads = append(f.reads, m)
	var events []*pb.Event
	for _, ev := range f.events {
		if m.Before == nil || ev.GetTs().AsTime().Before(m.Before.AsTime()) {
			events = append(events, ev)
		}
	}
	if first := len(events) - int(m.GetLimit()); m.GetLimit() > 0 && first > 0 {
		for first > 0 && proto.Equal(events[first-1].Ts, events[first].Ts) {
			first--
		}
		events = events[first:]
	}
	return connect.NewResponse(&pb.GetHistoryResponse{Events: events}), nil
}

func transcriptFixtureFor(n int) *transcriptFixture {
	f := &transcriptFixture{}
	for i := range n {
		f.events = append(f.events, &pb.Event{
			Ts: timestamppb.New(time.Unix(1_800_000_000+int64(i), 0)), Ordinal: proto.Int32(int32(i)),
			Payload: &pb.Event_UserMessage{UserMessage: &pb.UserMessage{Content: []*pb.ContentBlock{
				{Block: &pb.ContentBlock_Text{Text: &pb.TextBlock{Text: fmt.Sprintf("fixture row %04d", i)}}},
			}}},
		})
	}
	return f
}

func liveTranscriptFixture(t *testing.T, f *transcriptFixture) *Cockpit {
	t.Helper()
	c := newTestCockpit("child")
	c.client = f
	c.rail.Seed([]*pb.ChildSummary{summaryFor("child", "one", 42), summaryFor("other", "two", 0)})
	c.railHidden = true
	c.Update(tea.WindowSizeMsg{Width: 100, Height: 30})
	c.Update(c.historyCmd("child")())
	t.Cleanup(func() {
		if c.stopFocus != nil {
			c.stopFocus()
		}
	})
	return c
}

func transcriptKey(c *Cockpit, k rune) tea.Cmd {
	_, cmd := c.Update(tea.KeyPressMsg{Code: k})
	return cmd
}

func TestTranscriptPagesKeepLiveCursorAndOnlyRenderTheActivePage(t *testing.T) {
	ck := assert.NewAborting(t)
	f := transcriptFixtureFor(2 * transcriptPageSize)
	// Stretch the newest page by one event, just as a transaction can.
	f.events[transcriptPageSize-1].Ts = f.events[transcriptPageSize].Ts
	c := liveTranscriptFixture(t, f)
	root := c.pane("child")
	live := c.sessions["child"]
	ck.Eq(int32(transcriptPageSize), f.reads[0].GetLimit())
	ck.Eq("child", f.reads[0].GetChildId())
	ck.Eq(int32(42), live.Cursor)
	ck.Eq(transcriptPageSize+1, len(live.Blocks))
	ck.True(strings.Contains(c.View().Content, "fixture row 0255"))
	transcriptKey(c, tea.KeyHome)
	cmd := transcriptKey(c, tea.KeyPgUp)
	ck.True(cmd != nil)
	ck.True(transcriptKey(c, tea.KeyPgUp) == nil, "second movement must not double-fetch")
	c.Update(cmd())
	ck.True(proto.Equal(f.events[transcriptPageSize].Ts, f.reads[1].GetBefore()))
	b := root.scrollback
	ck.Eq(1, b.page)
	ck.Eq(transcriptPageSize-1, len(root.displaySession(live).Blocks))
	ck.True(b.before.IsZero(), "short page is terminal")
	ve := c.View().Content
	ck.True(strings.Contains(ve, "fixture row 0126"), "start at bottom of older page")
	ck.True(!strings.Contains(ve, "fixture row 0255"))
	ck.Eq(int32(42), live.Cursor, "older history must not advance the stream")
	ck.Eq("child", c.focusChild)

	// Typing still goes to the same live child, and live events continue
	// updating the newest page while the archived page stays put.
	ev := proto.CloneOf(transcriptFixtureFor(1).events[0])
	ev.ChildId, ev.Ordinal = "child", proto.Int32(43)
	c.applyEvent(ev)
	ck.Eq(1, b.page)
	ck.Eq(int32(43), live.Cursor)
	transcriptKey(c, tea.KeyTab)
	ck.True(strings.Contains(c.View().Content, "fixture row 0126"), "rail reflows the displayed page only")
	transcriptKey(c, tea.KeyTab)
	transcriptKey(c, tea.KeyEnd)
	ck.Eq(0, b.page)
	ck.True(root.displayPane() == root)
}

func TestTranscriptEvictsRemotePagesAndReloadsTheirCursor(t *testing.T) {
	ck := assert.NewAborting(t)
	const pages = 8
	f := transcriptFixtureFor(pages * transcriptPageSize)
	c := liveTranscriptFixture(t, f)
	root := c.pane("child")
	b := root.scrollback
	for i := 1; i < pages; i++ {
		c.View()
		transcriptKey(c, tea.KeyHome)
		cmd := transcriptKey(c, tea.KeyPgUp)
		ck.True(cmd != nil, "request page %d", i)
		c.Update(cmd())
		ck.Eq(i, b.page)
	}
	ck.True(b.pages[0].session == nil, "a distant page must release its content")
	first := b.pages[0].before
	c.View()
	transcriptKey(c, tea.KeyEnd)
	ck.True(b.pages[pages-2].session == nil, "End also releases distant content")
	c.View()
	transcriptKey(c, tea.KeyHome)
	cmd := transcriptKey(c, tea.KeyPgUp)
	ck.True(cmd != nil)
	c.Update(cmd())
	ck.Eq(1, b.page)
	ck.Eq(first, f.reads[len(f.reads)-1].GetBefore().AsTime())
	ck.True(b.pages[0].session != nil)
}

func TestTranscriptOlderResponseCannotUndoEnd(t *testing.T) {
	ck := assert.NewAborting(t)
	c := liveTranscriptFixture(t, transcriptFixtureFor(2*transcriptPageSize))
	c.View()
	transcriptKey(c, tea.KeyHome)
	cmd := transcriptKey(c, tea.KeyPgUp)
	ck.True(cmd != nil)
	transcriptKey(c, tea.KeyEnd)
	c.Update(cmd())
	b := c.pane("child").scrollback
	ck.Eq(0, b.page)
	ck.Eq(1, len(b.pages), "the completed read is available, but not shown")
}

func TestTranscriptPreviewPagesByConversationAndJoinsBoundaryResults(t *testing.T) {
	ck := assert.NewAborting(t)
	f := transcriptFixtureFor(transcriptPageSize + 1)
	typ := "test-tool-id"
	f.events[0].Payload = &pb.Event_AssistantMessage{AssistantMessage: &pb.AssistantMessage{Content: []*pb.ContentBlock{{
		Block: &pb.ContentBlock_ToolUse{ToolUse: &pb.ToolUseBlock{Id: typ, Name: "something"}},
	}}}}
	f.events[1].GetUserMessage().Content = []*pb.ContentBlock{{
		Block: &pb.ContentBlock_ToolResult{ToolResult: &pb.ToolResultBlock{ToolUseId: typ, IsError: true, Content: []*pb.ContentBlock{{
			Block: &pb.ContentBlock_Text{Text: &pb.TextBlock{Text: "result over the boundary"}},
		}}}},
	}}
	c := newTestCockpit("child")
	c.client = f
	c.Update(tea.WindowSizeMsg{Width: 100, Height: 30})
	c.search = newSearchRail()
	c.setFocus(focusRail)
	c.searchOpen, c.searchReading, c.searchConv = true, true, "conversation"
	c.Update(c.searchHistoryCmd("conversation")())
	c.readonlyTranscript("conversation", 100, 30)
	transcriptKey(c, tea.KeyHome)
	cmd := transcriptKey(c, tea.KeyPgUp)
	ck.True(cmd != nil)
	c.Update(cmd())
	ck.Eq("conversation", f.reads[1].GetConversationId())
	ck.Eq("", f.reads[1].GetChildId())
	root := c.pane("conversation")
	s := root.displaySession(c.sessions["conversation"])
	ck.Eq(1, len(s.Blocks))
	ck.Eq(1, s.Finalized)
	ck.Eq("result over the boundary", s.Blocks[0].ToolCalls[0].Result)
	ck.True(s.Blocks[0].ToolCalls[0].IsError)
	ck.True(!s.HasCursor)
}

func TestTranscriptLiveWindowRollsWithoutReplacingTheStream(t *testing.T) {
	ck := assert.NewAborting(t)
	f := transcriptFixtureFor(liveHistoryHighWater + 1)
	all := f.events
	f.events = all[:transcriptPageSize]
	c := liveTranscriptFixture(t, f)
	root, live := c.pane("child"), c.sessions["child"]
	c.View()
	for i, row := range all[transcriptPageSize:liveHistoryHighWater] {
		ev := proto.CloneOf(row)
		ev.ChildId, ev.Ordinal = "child", proto.Int32(int32(43+i))
		c.applyEvent(ev)
	}
	ck.Eq(liveHistoryHighWater, live.Finalized)
	f.events = all[:liveHistoryHighWater]
	cmd := c.maybeRollHistory()
	ck.True(cmd != nil)
	m := cmd() // the database sampled its page; a newer live row races the reply
	ev := proto.CloneOf(all[liveHistoryHighWater])
	ev.ChildId, ev.Ordinal = "child", proto.Int32(live.Cursor+1)
	c.applyEvent(ev)
	c.Update(m)
	ck.True(c.sessions["child"] == live)
	ck.Eq(ev.GetOrdinal(), live.Cursor)
	ck.Eq(transcriptPageSize+1, len(live.Blocks))
	ck.Eq(all[liveHistoryHighWater-transcriptPageSize].Ts.AsTime(), root.scrollback.before)
	c.View()
	transcriptKey(c, tea.KeyHome)
	cmd = transcriptKey(c, tea.KeyPgUp)
	ck.True(cmd != nil)
	c.Update(cmd())
	older := root.displaySession(live)
	ck.Eq(transcriptPageSize, len(older.Blocks))
	ck.Eq("fixture row 0383", older.Blocks[len(older.Blocks)-1].Text)
	ck.Eq("fixture row 0384", live.Blocks[0].Text)
	ck.Eq("fixture row 0512", live.Blocks[len(live.Blocks)-1].Text)
}

func TestTranscriptLiveWindowRequiresDurableOverlapAndLeavesScrolledViewAlone(t *testing.T) {
	ck := assert.NewAborting(t)
	f := transcriptFixtureFor(liveHistoryHighWater)
	c := liveTranscriptFixture(t, f)
	root, live := c.pane("child"), c.sessions["child"]
	for _, row := range f.events[:liveHistoryHighWater-transcriptPageSize] {
		live.ApplyHistory(row) // the same rows but out of order, so no safe seam
	}
	c.View()
	b := root.scrollback
	cmd := c.maybeRollHistory()
	ck.True(cmd != nil)
	c.Update(cmd())
	ck.Eq(liveHistoryHighWater, len(live.Blocks))
	ck.True(root.scrollback == b)
	b.rollAttempt = 0
	transcriptKey(c, tea.KeyHome)
	ck.True(c.maybeRollHistory() == nil)
}

func TestTranscriptLiveRollKeepsLinkedPromptAndReplyTogether(t *testing.T) {
	ck := assert.NewAborting(t)
	// Make the latest page start at a capture transaction that wrote both
	// the linked prompt and the reply. The earlier viewport shows neither.
	const promptAt = liveHistoryHighWater
	f := transcriptFixtureFor(promptAt + transcriptPageSize)
	all := f.events
	prompt, reply := all[promptAt], all[promptAt+1]
	reply.Ts = prompt.Ts
	promptText := prompt.GetUserMessage().GetContent()[0].GetText().GetText()
	reply.Payload = &pb.Event_AssistantMessage{AssistantMessage: &pb.AssistantMessage{
		RawStopReason: "end_turn",
		Content:       []*pb.ContentBlock{{Block: &pb.ContentBlock_Text{Text: &pb.TextBlock{Text: "captured reply"}}}},
	}}
	f.events = all[:transcriptPageSize]
	c := liveTranscriptFixture(t, f)
	root, live := c.pane("child"), c.sessions["child"]
	c.View()
	for i, row := range all[transcriptPageSize:] {
		ev := proto.CloneOf(row)
		ev.ChildId, ev.Ordinal = "child", proto.Int32(int32(43+i))
		if row == prompt {
			live.InsertProvisional("linked", promptText)
			live.Blocks[len(live.Blocks)-1].At = prompt.Ts.AsTime().Add(-time.Second)
			ev.GetUserMessage().MessageId = "linked"
		}
		c.applyEvent(ev)
	}
	ck.True(live.Blocks[promptAt].At.Equal(prompt.Ts.AsTime()), "capture must replace the receipt time, without moving the prompt")
	f.events = all
	cmd := c.maybeRollHistory()
	ck.True(cmd != nil)
	c.Update(cmd())
	ck.Eq(transcriptPageSize, len(live.Blocks))
	ck.Eq(promptText, live.Blocks[0].Text)
	ck.Eq("captured reply", live.Blocks[1].Text)
	ck.Eq(prompt.Ts.AsTime(), root.scrollback.before)
	c.View()
	transcriptKey(c, tea.KeyHome)
	cmd = transcriptKey(c, tea.KeyPgUp)
	ck.True(cmd != nil)
	c.Update(cmd())
	older := root.displaySession(live)
	ck.Eq("fixture row 0511", older.Blocks[len(older.Blocks)-1].Text)
}

func TestTranscriptLiveRollRefusesIncompleteDurablePageMatch(t *testing.T) {
	f := transcriptFixtureFor(liveHistoryHighWater + transcriptPageSize)
	const edge = liveHistoryHighWater
	f.events[edge+1].Ts = f.events[edge].Ts
	for _, tc := range []struct {
		name string
		fold func(*session.Session, int, *pb.Event)
	}{
		{"timestamp shifted inside tie", func(s *session.Session, i int, row *pb.Event) {
			s.ApplyHistory(row)
			if i == edge {
				s.Blocks[len(s.Blocks)-1].At = row.Ts.AsTime().Add(-time.Second)
			}
		}},
		{"durable row absent", func(s *session.Session, i int, row *pb.Event) {
			if i != edge {
				s.ApplyHistory(row)
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := session.New("child")
			for i, row := range f.events {
				tc.fold(s, i, row)
			}
			cut, bound := historySeam(s, f.events[edge:])
			ck := assert.NewAborting(t)
			ck.Eq(0, cut)
			ck.True(bound.IsZero())
		})
	}
}
