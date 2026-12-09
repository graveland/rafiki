// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/multigres/testkit/assert"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/conv"
	"go.graveland.dev/rafiki/pkg/eventconv"
	"go.graveland.dev/rafiki/pkg/eventlog"
	"go.graveland.dev/rafiki/pkg/eventlogdb"
	pb "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/inject"
	"go.graveland.dev/rafiki/pkg/msg"
	"go.graveland.dev/rafiki/pkg/nativebus"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/server"
	"go.graveland.dev/rafiki/pkg/store"
)

func TestEventRefReplayEqualsLive(t *testing.T) {
	ck := assert.NewAborting(t)
	ctx := t.Context()
	pool := scratchPool(t)
	ctrl := &Controller{st: childstore.New(), cm: newChildManager(), native: nativebus.New(), evlog: eventlogdb.New(pool), convs: conv.NewStore(store.NewConvBackend(pool), conv.Options{})}
	parent := "c_" + uuid.NewString()
	thread := threadChildID(parent, "thread")
	fundiID := "c_" + uuid.NewString()
	for _, child := range []string{parent, thread, fundiID} {
		ctrl.st.Insert(&childstore.Session{ChildID: child, Kind: protocol.KindClaude, Status: protocol.StatusIdle})
		t.Cleanup(func() {
			_, err := pool.Exec(context.Background(), `DELETE FROM conversations.event_log WHERE child_id = $1`, child)
			ck.NoError(err)
		})
	}
	newConversation := func() string {
		id := insertStampLedgerConversation(t, pool, uuid.NewString())
		return id
	}
	appendNodes := func(id string, ns ...conv.NewNode) []*conv.Node {
		res, err := ctrl.convs.Open(id).Append(ctx, conv.Append{FromHead: true, Nodes: ns})
		ck.NoError(err)
		var out []*conv.Node
		for _, n := range res.Nodes {
			read, err := ctrl.convs.FetchNode(ctx, id, n.ID)
			ck.NoError(err)
			ck.NotNil(read)
			out = append(out, read)
		}
		return out
	}
	injected, err := inject.Render(inject.KindNote, "note from a sibling")
	ck.NoError(err)
	node := func(origin conv.Origin, role msg.Role, content ...msg.Block) conv.NewNode {
		return conv.NewNode{Origin: origin, Msg: msg.Message{Role: role, Content: content}}
	}
	check := func(child string, ch <-chan *pb.Event, wants ...bool) []*pb.Event {
		rows, err := ctrl.evlog.Read(ctx, child, -1, 20)
		ck.NoError(err)
		ck.Len(rows, len(wants))
		var live []*pb.Event
		for i, row := range rows {
			ck.Eq(int32(i), row.Ordinal)
			var got *pb.Event
			if wants[i] {
				ck.NotNil(row.Ref)
				ck.True(row.Payload == nil)
				got, err = ctrl.Resolve(ctx, child, *row.Ref, row.RefTimestamp, row.Type)
			} else {
				ck.Nil(row.Ref)
				got, err = row.Decode()
			}
			ck.NoError(err)
			got.Ordinal = proto.Int32(row.Ordinal)
			select {
			case ev := <-ch:
				ck.True(proto.Equal(ev, got), "live %v differs from replay %v", ev, got)
				live = append(live, ev)
			case <-time.After(time.Second):
				t.Fatal("no live event")
			}
		}
		return live
	}

	mainID := newConversation()
	mainRows := appendNodes(mainID,
		node(conv.OriginClaudeCode, msg.User, msg.Text{Text: "linked prompt"}),
		node(conv.OriginClaudeCode, msg.Assistant, msg.Text{Text: "assistant reply"}),
		node(conv.OriginClaudeCode, msg.User, msg.Text{Text: injected}),
	)
	mainCh, cancel := ctrl.native.Subscribe(parent)
	defer cancel()
	seedBound(t, &ctrl.claudeDeliveries, parent, "response", claudeDelivery{rowID: "inbox-row", text: "linked prompt"})
	ctrl.CaptureReported(server.CaptureReport{Session: parent, ConversationID: mainID, Rows: mainRows, ResponseMessageID: "response"})
	live := check(parent, mainCh, false, true, true)
	ck.Eq("inbox-row", live[0].GetUserMessage().GetMessageId())
	ck.Eq(string(inject.KindNote), live[2].GetUserMessage().GetInjected()[0].GetInjectedKind())

	branchID := newConversation()
	const relay = "(no output)\n\n<system-reminder>\nThe user sent a new message while you were working:\nrelayed words\n\nThis is how Claude Code surfaces messages the user sends mid-turn, rather than as a separate conversation turn. Address the message above as you continue this turn.\n</system-reminder>"
	branchRows := appendNodes(branchID,
		node(conv.OriginClaudeCode, msg.Assistant, msg.Text{Text: "thread assistant"}),
		node(conv.OriginClaudeCode, msg.User, msg.ToolResult{ToolUseID: "toolu_1", Content: []msg.Block{msg.Text{Text: relay}}}),
	)
	threadCh, stopThread := ctrl.native.Subscribe(thread)
	defer stopThread()
	ctrl.CaptureReported(server.CaptureReport{Session: parent, ThreadID: "thread", ConversationID: branchID, Rows: branchRows})
	// Retract the user row from the current head before replay, then delete it
	// to show the resolver does not return a cached copy of a missing node.
	last := branchRows[1]
	ck.NoError(ctrl.convs.Open(branchID).RetractHead(ctx, last.ID))
	live = check(thread, threadCh, true, true)
	ck.Eq("relayed words", live[1].GetUserMessage().GetContent()[1].GetText().GetText())
	_, err = pool.Exec(ctx, `DELETE FROM conversations.conversation_message WHERE conversation_id = $1 AND id = $2`, branchID, last.ID)
	ck.NoError(err)
	_, err = ctrl.Resolve(ctx, thread, eventlog.MessageRef{ConversationID: branchID, NodeID: last.ID}, last.CreatedAt, "user_message")
	ck.ErrorContains(err, "referenced message is missing")

	fundiConv := newConversation()
	fundiCh, stopFundi := ctrl.native.Subscribe(fundiID)
	defer stopFundi()
	sink := controllerNativeSink{c: ctrl, childID: fundiID}
	for _, content := range [][]msg.Block{
		{msg.Text{Text: "prompt"}, msg.Text{Text: injected}},
		{msg.Text{Text: "steer"}},
		{msg.ToolResult{ToolUseID: "toolu_2", Content: []msg.Block{msg.Text{Text: "tool output"}}}},
		{msg.Text{Text: "halted prompt"}},
	} {
		n := appendNodes(fundiConv, node(conv.OriginFundi, msg.User, content...))[0]
		ref := eventlog.MessageRef{ConversationID: fundiConv, NodeID: n.ID}
		sink.PublishMessageRef(&pb.Event{Ts: timestamppb.New(n.CreatedAt), Payload: &pb.Event_UserMessage{UserMessage: eventconv.UserMessageFrom(conv.OriginFundi, msg.Message{Role: msg.User, Content: content})}}, ref)
	}
	n := appendNodes(fundiConv, node(conv.OriginFundi, msg.User, msg.Text{Text: "stored"}))[0]
	ev := eventconv.EventFromNode(fundiID, n)
	ev.GetUserMessage().Content[0].GetText().Text = "live differs"
	sink.PublishMessageRef(ev, eventlog.MessageRef{ConversationID: fundiConv, NodeID: n.ID})
	sink.Publish(&pb.Event{Ts: timestamppb.Now(), Payload: &pb.Event_AssistantMessage{AssistantMessage: &pb.AssistantMessage{CostUsd: proto.Float64(0)}}})
	live = check(fundiID, fundiCh, true, true, true, true, false, false)
	ck.NotNil(live[5].GetAssistantMessage().CostUsd)
}

func TestEventRefFailedAppendPublishesFullEventWithoutOrdinal(t *testing.T) {
	ck := assert.NewAborting(t)
	fail := &failingRefAppendStore{Memory: eventlog.NewMemory()}
	ctrl := &Controller{native: nativebus.New(), evlog: fail, convs: &conv.Store{}}
	ch, cancel := ctrl.native.Subscribe("c_1")
	defer cancel()
	ts := timestamppb.New(time.Now().Truncate(time.Microsecond))
	ev := &pb.Event{ChildId: "c_1", Ordinal: proto.Int32(7), Ts: ts, Payload: &pb.Event_UserMessage{UserMessage: &pb.UserMessage{}}}
	want := proto.CloneOf(ev)
	want.Ordinal = nil
	ctrl.publishEventWithRef("c_1", ev, eventlog.MessageRef{ConversationID: uuid.NewString(), NodeID: uuid.NewString()})
	ck.Eq(1, fail.attempts)
	_, err := fail.Latest(t.Context(), "c_1")
	ck.ErrorIs(err, eventlog.ErrNotFound)
	select {
	case got := <-ch:
		ck.True(proto.Equal(want, got))
	case <-time.After(time.Second):
		t.Fatal("failed append suppressed live event")
	}
}

type failingRefAppendStore struct {
	*eventlog.Memory
	attempts int
}

func (s *failingRefAppendStore) AppendRef(context.Context, string, string, time.Time, eventlog.MessageRef) (int32, error) {
	s.attempts++
	return 0, context.DeadlineExceeded
}

func TestEventRefTimestampAbsentStaysInline(t *testing.T) {
	ck := assert.NewAborting(t)
	ctrl := &Controller{evlog: eventlog.NewMemory(), convs: &conv.Store{}}
	ev := &pb.Event{ChildId: "c_1", Payload: &pb.Event_UserMessage{UserMessage: &pb.UserMessage{}}}
	ctrl.publishEventWithRef("c_1", ev, eventlog.MessageRef{ConversationID: uuid.NewString(), NodeID: uuid.NewString()})
	rows, err := ctrl.evlog.Read(t.Context(), "c_1", -1, 1)
	ck.NoError(err)
	ck.Len(rows, 1)
	ck.Nil(rows[0].Ref)
	ck.True(len(rows[0].Payload) > 0)
	ck.Nil(ev.Ts)
}
