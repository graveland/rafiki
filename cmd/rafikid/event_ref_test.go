// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/google/uuid"
	"github.com/multigres/testkit/assert"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"go.graveland.dev/rafiki/pkg/capture"
	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/compactops"
	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/conv"
	"go.graveland.dev/rafiki/pkg/conv/convtest"
	"go.graveland.dev/rafiki/pkg/eventconv"
	"go.graveland.dev/rafiki/pkg/eventlog"
	"go.graveland.dev/rafiki/pkg/eventlogdb"
	"go.graveland.dev/rafiki/pkg/fundi"
	pb "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/gen/rafiki/v1/rafikiv1connect"
	"go.graveland.dev/rafiki/pkg/inject"
	"go.graveland.dev/rafiki/pkg/msg"
	"go.graveland.dev/rafiki/pkg/nativebus"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/providers"
	"go.graveland.dev/rafiki/pkg/server"
	"go.graveland.dev/rafiki/pkg/store"
)

func TestEventRefReplayEqualsLive(t *testing.T) {
	ck := assert.NewAborting(t)
	ctx := t.Context()
	pool := scratchPool(t)
	backend := convtest.NewCounting(store.NewConvBackend(pool))
	ctrl := &Controller{st: childstore.New(), cm: newChildManager(), native: nativebus.New(), evlog: eventlogdb.New(pool), convs: conv.NewStore(backend, conv.Options{})}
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
		since := time.Now().Add(-time.Minute)
		_, err := ctrl.convs.Open(id).Append(ctx, conv.Append{FromHead: true, Nodes: ns})
		ck.NoError(err)
		rows, err := capture.NewCaptureStore(pool).MessagesSince(ctx, id, since)
		ck.NoError(err)
		return rows[len(rows)-len(ns):]
	}
	srv := connectapi.NewServer(nil)
	ctrl.wireEventReplay(srv)
	path, handler := connectControlRoute(srv, newStreamRegistry(), nil)
	mux := http.NewServeMux()
	mux.Handle(path, handler)
	ts := httptest.NewServer(mux)
	defer ts.Close()
	client := rafikiv1connect.NewControlClient(epochClient(ts.Client()), ts.URL)
	openReplay := func(child string, ord int32) *connect.ServerStreamForClient[pb.Event] {
		stream, err := client.StreamEvents(ctx, connect.NewRequest(&pb.StreamEventsRequest{
			Subject: &pb.EventSubject{Scope: &pb.EventSubject_Child{Child: child}},
			Cursor:  &pb.EventCursor{Ordinals: map[string]int32{child: ord, "c_" + uuid.NewString(): -1}},
		}))
		ck.NoError(err)
		return stream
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
		stream := openReplay(child, -1)
		defer stream.Close()
		var live []*pb.Event
		for i, row := range rows {
			ck.Eq(int32(i), row.Ordinal)
			if wants[i] {
				ck.NotNil(row.Ref)
				ck.True(row.Payload == nil)
			} else {
				ck.Nil(row.Ref)
			}
			ck.True(stream.Receive(), "receive replay ordinal %d: %v", i, stream.Err())
			got := stream.Msg()
			select {
			case ev := <-ch:
				ck.True(proto.Equal(ev, got), "live %v differs from replay %v", ev, got)
				live = append(live, ev)
			case <-time.After(time.Second):
				t.Fatal("no live event")
			}
		}
		ck.False(stream.Receive())
		ck.NoError(stream.Err())
		return live
	}

	mainID := newConversation()
	mainRows := appendNodes(mainID,
		node(conv.OriginClaudeCode, msg.User, msg.Text{Text: "linked prompt"}),
		node(conv.OriginClaudeCode, msg.Assistant, msg.Text{Text: "assistant reply"}),
		node(conv.OriginClaudeCode, msg.User, msg.Text{Text: injected}, msg.Text{Text: "<system-reminder>\nclaude-only context\n</system-reminder>"}),
	)
	mainCh, cancel := ctrl.native.Subscribe(parent)
	defer cancel()
	seedBound(t, &ctrl.claudeDeliveries, parent, "response", claudeDelivery{rowID: "inbox-row", text: "linked prompt"})
	ctrl.CaptureReported(server.CaptureReport{Session: parent, ConversationID: mainID, Rows: mainRows, ResponseMessageID: "response"})
	live := check(parent, mainCh, false, true, true)
	ck.Eq("inbox-row", live[0].GetUserMessage().GetMessageId())
	injections := live[2].GetUserMessage().GetInjected()
	ck.Len(injections, 2)
	ck.Eq(string(inject.KindNote), injections[0].GetInjectedKind())
	ck.Eq("claude-only context", injections[1].GetText().GetText())
	ck.Len(live[2].GetUserMessage().GetContent(), 0)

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
	// A single child's cursor can cover messages from different conversations.
	const assistantType = "assistant_message"
	exact := time.Unix(123, 987654321).UTC()
	for _, n := range []*conv.Node{mainRows[1], branchRows[0], mainRows[1]} {
		ord, err := ctrl.evlog.AppendRef(ctx, thread, assistantType, exact, eventlog.MessageRef{ConversationID: n.ConversationID, NodeID: n.ID})
		ck.NoError(err)
		want := eventconv.EventFromNode(thread, n)
		want.Ts = timestamppb.New(exact)
		want.Ordinal = proto.Int32(ord)
		ctrl.native.Publish(thread, want)
	}
	backend.Reset()
	live = check(thread, threadCh, true, true, true, true, true)
	ck.Eq(2, backend.Counts()["Fetch"], "five references from two conversations use two backend queries")
	ck.Eq("relayed words", live[1].GetUserMessage().GetContent()[1].GetText().GetText())
	checkBadRef := func() {
		backend.Reset()
		failed := openReplay(thread, -1)
		defer failed.Close()
		ck.True(failed.Receive(), "valid ordinal before damaged node: %v", failed.Err())
		ck.Eq(int32(0), failed.Msg().GetOrdinal())
		ck.False(failed.Receive())
		ck.Eq(connect.CodeInternal, connect.CodeOf(failed.Err()))
		var wireErr *connect.Error
		ck.True(errors.As(failed.Err(), &wireErr))
		// Compare the entire wire message: neither the stored node ID nor
		// any database/decoder cause may appear, including in error details.
		ck.Eq("cannot replay message for child "+thread+" at ordinal 1", wireErr.Message())
		ck.Len(wireErr.Details(), 0)
		ck.Eq(2, backend.Counts()["Fetch"], "bad reference does not trigger an extra query")
	}
	_, err = pool.Exec(ctx, `UPDATE conversations.conversation_message SET content = '42'::jsonb WHERE conversation_id = $1 AND id = $2`, branchID, last.ID)
	ck.NoError(err)
	checkBadRef()
	_, err = pool.Exec(ctx, `DELETE FROM conversations.conversation_message WHERE conversation_id = $1 AND id = $2`, branchID, last.ID)
	ck.NoError(err)
	checkBadRef()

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
		backend.Reset()
		started := time.Now()
		sink.PublishMessageRef(&pb.Event{Ts: timestamppb.New(n.CreatedAt), Payload: &pb.Event_UserMessage{UserMessage: eventconv.UserMessageFrom(conv.OriginFundi, msg.Message{Role: msg.User, Content: content}, nil)}}, ref)
		ck.Eq(1, backend.Counts()["Fetch"])
		t.Logf("fundi publish (verification fetch plus event append): %s", time.Since(started))
	}
	n := appendNodes(fundiConv, node(conv.OriginFundi, msg.User, msg.Text{Text: "stored"}))[0]
	ev := eventconv.EventFromNode(fundiID, n)
	ev.GetUserMessage().Content[0].GetText().Text = "live differs"
	sink.PublishMessageRef(ev, eventlog.MessageRef{ConversationID: fundiConv, NodeID: n.ID})
	sink.Publish(&pb.Event{Ts: timestamppb.Now(), Payload: &pb.Event_AssistantMessage{AssistantMessage: &pb.AssistantMessage{CostUsd: proto.Float64(0)}}})
	invalid := &pb.Event{Ts: timestamppb.Now(), Payload: &pb.Event_UserMessage{UserMessage: &pb.UserMessage{}}}
	backend.Reset()
	sink.PublishMessageRef(invalid, eventlog.MessageRef{ConversationID: fundiConv, NodeID: "not-a-uuid"})
	ck.Eq(0, backend.Counts()["Fetch"])
	live = check(fundiID, fundiCh, true, true, true, true, false, false, false)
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

func TestFundiCompactHandoverReplaysCommittedRow(t *testing.T) {
	ck := assert.NewAborting(t)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	pool := scratchPool(t)
	ctrl := &Controller{st: childstore.New(), cm: newChildManager(), native: nativebus.New(), evlog: eventlogdb.New(pool), convs: conv.NewStore(store.NewConvBackend(pool), conv.Options{})}
	childID := "c_" + uuid.NewString()
	ctrl.st.Insert(&childstore.Session{ChildID: childID, Kind: protocol.KindFundi, Status: protocol.StatusIdle})
	live, unsubscribe := ctrl.native.Subscribe(childID)
	defer unsubscribe()

	const body = "hand-over µ\n  with whitespace"
	const opID = "cop_test"
	envelope, err := inject.Render(inject.KindHandover, "compaction "+opID+" from text\n\n"+body)
	ck.NoError(err)
	frame := fmt.Sprintf(`{"type":"compact","operation_id":%q,"message":%q,"handover_bytes":%d,"handover_source":"text"}`+"\n", opID, envelope, len(body))
	in := strings.NewReader("")
	fe := fundi.NewFrontend(in, io.Discard, nil)
	cwd := t.TempDir()
	fake := filepath.Join(cwd, "turns.ndjson")
	ck.NoError(os.WriteFile(fake, []byte(`{"id":"msg_1","type":"message","role":"assistant","model":"claude-sonnet-4-5","stop_reason":"end_turn","content":[{"type":"text","text":"done"}],"usage":{"input_tokens":4,"output_tokens":2}}`+"\n"), 0600))
	var conversationID string
	commitCalls := 0
	eng, shutdown, err := fundi.BuildRuntime(ctx, fe, fundi.RuntimeOptions{
		Model: "anthropic/claude-sonnet-4-5", Cwd: cwd, SpillDir: cwd, Ref: childID, Providers: providers.Default(),
		NoSkills: true, NoContextFiles: true, NoMCP: true, FakeTurns: fake, Pool: pool,
		NativeSink: controllerNativeSink{c: ctrl, childID: childID},
		CommitCompaction: func(ctx context.Context, tx conv.TxExec, op, boundary string) error {
			commitCalls++
			if op != opID || boundary == "" {
				return errors.New("missing operation or boundary ID")
			}
			// Model the operation's transactional phase CAS on this fixture row.
			n, err := tx.Exec(ctx, `UPDATE conversations.conversation SET resume_attempts = 1 WHERE id = $1 AND COALESCE(resume_attempts, 0) = 0`, conversationID)
			if err == nil && n == 0 {
				return compactops.ErrPhase
			}
			return err
		},
	})
	ck.NoError(err)
	defer shutdown()
	defer eng.Close()
	conversationID = eng.State().SessionID
	// The existing transcript predates this event stream. Its row makes the
	// transcript ordinal and the event-log ordinal deliberately different.
	_, err = ctrl.convs.Open(conversationID).Append(ctx, conv.Append{FromHead: true, Nodes: []conv.NewNode{{
		Origin: conv.OriginFundi, Msg: msg.Message{Role: msg.User, Content: []msg.Block{msg.Text{Text: "old context"}}},
	}}})
	ck.NoError(err)
	// Abort immediately after PostgreSQL commits, before Append returns to fundi.
	// The row must still be published, and retrying the same operation must not
	// publish (or commit) either row a second time.
	commits := 0
	stop := store.ObserveMessageCommits(func(id string) {
		if id == conversationID {
			commits++
			if len(live) != 0 {
				t.Error("published before the append returned from commit")
			}
			eng.HandleAbort()
		}
	})
	defer stop()
	for range 2 {
		in.Reset(frame)
		ck.NoError(fe.Run())
		eng.Wait()
	}
	ck.Eq(2, commitCalls)
	ck.Eq(1, commits)
	nodes, err := ctrl.convs.Page(ctx, conversationID, conv.PageQuery{})
	ck.NoError(err)
	ck.Len(nodes, 3, "the retry must not store a second root")
	nodes = nodes[1:]
	want := eventconv.EventsFromNodes(childID, nodes)
	ck.Len(want, 2)
	ck.Eq("compact", want[0].GetCompactionBoundary().GetTrigger())
	ck.Len(want[1].GetUserMessage().GetContent(), 0)
	ck.Len(want[1].GetUserMessage().GetInjected(), 1)

	records, err := ctrl.evlog.Read(ctx, childID, -1, 20)
	ck.NoError(err)
	if len(records) != 2 {
		t.Fatalf("durable replay needs boundary and hand-over, got %d record(s)", len(records))
	}
	ck.Eq(int32(0), records[0].Ordinal)
	ck.Eq(int32(1), records[1].Ordinal)
	ck.EqDeep(&eventlog.MessageRef{ConversationID: conversationID, NodeID: nodes[1].ID}, records[1].Ref)
	ck.True(records[1].Payload == nil, "replay must resolve the actual hand-over row")

	srv := connectapi.NewServer(nil)
	ctrl.wireEventReplay(srv)
	path, handler := connectControlRoute(srv, newStreamRegistry(), nil)
	mux := http.NewServeMux()
	mux.Handle(path, handler)
	ts := httptest.NewServer(mux)
	defer ts.Close()
	client := rafikiv1connect.NewControlClient(epochClient(ts.Client()), ts.URL)
	stream, err := client.StreamEvents(ctx, connect.NewRequest(&pb.StreamEventsRequest{
		Subject: &pb.EventSubject{Scope: &pb.EventSubject_Child{Child: childID}},
		Cursor:  &pb.EventCursor{Ordinals: map[string]int32{childID: -1, "c_" + uuid.NewString(): -1}},
	}))
	ck.NoError(err)
	defer stream.Close()
	for i, record := range records {
		ck.True(stream.Receive(), "receive replay ordinal %d: %v", i, stream.Err())
		got := stream.Msg()
		select {
		case ev := <-live:
			ck.True(proto.Equal(ev, got), "live %v differs from replay %v", ev, got)
		case <-ctx.Done():
			t.Fatal("no live event")
		}
		ck.Eq(record.Ordinal, got.GetOrdinal())
		if i == 0 {
			ck.True(proto.Equal(want[i].GetCompactionBoundary(), got.GetCompactionBoundary()))
		} else {
			ck.Eq(int32(2), want[i].GetOrdinal())
			want[i].Ordinal = got.Ordinal // history and the event log have distinct cursors
			ck.True(proto.Equal(want[i], got), "committed history %v differs from replay %v", want[i], got)
		}
	}
	ck.False(stream.Receive())
	ck.NoError(stream.Err())
	ck.Empty(live, "no duplicate live hand-over or boundary")
}
