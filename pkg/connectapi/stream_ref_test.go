// SPDX-License-Identifier: Apache-2.0

package connectapi_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/multigres/testkit/assert"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"go.graveland.dev/rafiki/pkg/eventlog"
	pb "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
)

type replayRefLineage struct {
	fakeLineage
	resolve func(context.Context, string, eventlog.MessageRef, time.Time, string) (*pb.Event, error)
}

func (l *replayRefLineage) Resolve(ctx context.Context, child string, ref eventlog.MessageRef, ts time.Time, typ string) (*pb.Event, error) {
	return l.resolve(ctx, child, ref, ts, typ)
}

func replayRefRequest() *connect.Request[pb.StreamEventsRequest] {
	return connect.NewRequest(&pb.StreamEventsRequest{
		Subject: &pb.EventSubject{Scope: &pb.EventSubject_Child{Child: "c_1"}},
		Cursor:  &pb.EventCursor{Ordinals: map[string]int32{"c_1": -1, "c_foreign": -1}},
	})
}

func TestReplayResolvesRefRows(t *testing.T) {
	ck := assert.NewAborting(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	s := eventlog.NewMemory()
	at := time.Unix(123, 987654321).UTC()
	ref := eventlog.MessageRef{ConversationID: "owner-conv", NodeID: "old-node"}
	_, err := s.Append(ctx, "c_1", statusEvent("c_1", "before"))
	ck.NoError(err)
	_, err = s.AppendRef(ctx, "c_1", "user_message", at, ref)
	ck.NoError(err)
	_, err = s.AppendRef(ctx, "c_foreign", "user_message", at, ref)
	ck.NoError(err)

	entered := make(chan bool, 1)
	release := make(chan struct{})
	ln := &replayRefLineage{resolve: func(ctx context.Context, child string, r eventlog.MessageRef, ts time.Time, typ string) (*pb.Event, error) {
		select {
		case entered <- child == "c_1" && r == ref && ts.Equal(at) && typ == "user_message":
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		select {
		case <-release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		return &pb.Event{ChildId: child, Ts: timestamppb.New(ts), Ordinal: proto.Int32(100), Payload: &pb.Event_UserMessage{UserMessage: &pb.UserMessage{}}}, nil
	}}
	src := &fakeSource{ch: make(chan *pb.Event, 3)}
	client := setupStreamServer(t, ln, s, src)
	stream, err := client.StreamEvents(ctx, replayRefRequest())
	ck.NoError(err)
	ck.True(stream.Receive(), "initial replay event: %v", stream.Err())
	ck.Eq(int32(0), stream.Msg().GetOrdinal())
	select {
	case ok := <-entered:
		ck.True(ok, "wrong reference resolved")
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	// Replay already fetched its short page. Publish the replay's duplicate
	// and two new events while the ref is being resolved. Drop ordinal 2
	// from the bus to make the live cursor backfill a reference too.
	_, err = s.AppendRef(ctx, "c_1", "user_message", at, ref)
	ck.NoError(err)
	last := statusEvent("c_1", "after")
	ord, err := s.Append(ctx, "c_1", last)
	ck.NoError(err)
	src.ch <- &pb.Event{ChildId: "c_1", Ordinal: proto.Int32(1), Payload: &pb.Event_UserMessage{UserMessage: &pb.UserMessage{}}}
	last.Ordinal = proto.Int32(ord)
	src.ch <- last
	close(src.ch)
	close(release)
	for _, ordinal := range []int32{1, 2, 3} {
		ck.True(stream.Receive(), "ordinal %d: %v", ordinal, stream.Err())
		ck.Eq(ordinal, stream.Msg().GetOrdinal())
		if ordinal < 3 {
			ck.NotNil(stream.Msg().GetUserMessage())
			ck.Eq(at, stream.Msg().GetTs().AsTime())
		}
	}
	ck.False(stream.Receive())
	ck.NoError(stream.Err())
	ck.True(<-entered, "wrong backfill reference resolved")
}

func TestReplayInlineRowUnchanged(t *testing.T) {
	ck := assert.NewAborting(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	s := eventlog.NewMemory()
	ev := statusEvent("c_1", "inline")
	ev.Ts = timestamppb.Now()
	ord, err := s.Append(ctx, "c_1", ev)
	ck.NoError(err)
	ev.Ordinal = proto.Int32(ord)
	client := setupStreamServer(t, &fakeLineage{}, s, nil)
	stream, err := client.StreamEvents(ctx, replayRefRequest())
	ck.NoError(err)
	ck.True(stream.Receive())
	ck.True(proto.Equal(ev, stream.Msg()))
	ck.False(stream.Receive())
	ck.NoError(stream.Err())
}

func TestReplayMissingNodeFailsVisibly(t *testing.T) {
	ck := assert.NewAborting(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	s := eventlog.NewMemory()
	_, err := s.AppendRef(ctx, "c_1", "assistant_message", time.Now().Truncate(time.Microsecond), eventlog.MessageRef{ConversationID: "owner", NodeID: "deleted"})
	ck.NoError(err)
	ln := &replayRefLineage{resolve: func(context.Context, string, eventlog.MessageRef, time.Time, string) (*pb.Event, error) {
		return nil, errors.New("backend metadata must not reach client")
	}}
	client := setupStreamServer(t, ln, s, nil)
	stream, err := client.StreamEvents(ctx, replayRefRequest())
	ck.NoError(err)
	ck.False(stream.Receive())
	ck.Eq(connect.CodeInternal, connect.CodeOf(stream.Err()))
	ck.ErrorContains(stream.Err(), "cannot replay message for child c_1 at ordinal 0")
	var ce *connect.Error
	ck.True(errors.As(stream.Err(), &ce))
	ck.Eq("cannot replay message for child c_1 at ordinal 0", ce.Message())
}

func TestReplayFloorUsesAppendTimeForOldMessageRef(t *testing.T) {
	ck := assert.NewAborting(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	s := eventlog.NewMemory()
	old := timestamppb.New(time.Unix(123, 123456789))
	floor := timestamppb.Now()
	_, err := s.AppendRef(ctx, "c_1", "user_message", old.AsTime(), eventlog.MessageRef{ConversationID: "owner", NodeID: "old"})
	ck.NoError(err)
	ln := &replayRefLineage{
		fakeLineage: fakeLineage{labels: map[string]map[string]string{"c_1": {}}},
		resolve: func(_ context.Context, child string, _ eventlog.MessageRef, ts time.Time, _ string) (*pb.Event, error) {
			return &pb.Event{ChildId: child, Ts: timestamppb.New(ts), Payload: &pb.Event_UserMessage{UserMessage: &pb.UserMessage{}}}, nil
		},
	}
	client := setupStreamServer(t, ln, s, nil)
	stream, err := client.StreamEvents(ctx, connect.NewRequest(&pb.StreamEventsRequest{
		Subject: &pb.EventSubject{Scope: &pb.EventSubject_All{All: true}},
		Cursor:  &pb.EventCursor{Floor: floor},
	}))
	ck.NoError(err)
	ck.True(stream.Receive(), "the old message's new append is after the floor: %v", stream.Err())
	want := &pb.Event{ChildId: "c_1", Ts: old, Ordinal: proto.Int32(0), Payload: &pb.Event_UserMessage{UserMessage: &pb.UserMessage{}}}
	ck.True(proto.Equal(want, stream.Msg()), "exact timestamp: got %v, want %v", stream.Msg(), want)
	ck.False(stream.Receive())
	ck.NoError(stream.Err())
}
