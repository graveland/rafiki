// SPDX-License-Identifier: Apache-2.0

package connectapi

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/multigres/testkit/assert"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/gen/rafiki/v1/rafikiv1connect"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/recall"
)

type testTreeWatcher func(context.Context, string) (TreeSubscription, error)

func (f testTreeWatcher) WatchTree(ctx context.Context, prefix string) (TreeSubscription, error) {
	return f(ctx, prefix)
}

type watchOwnerKey struct{}

func watchClient(t *testing.T, s *Server) rafikiv1connect.ControlClient {
	t.Helper()
	_, handler := s.Routes()
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handler.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), watchOwnerKey{}, r.Header.Get("Owner"))))
	}))
	t.Cleanup(ts.Close)
	return rafikiv1connect.NewControlClient(ts.Client(), ts.URL)
}

func TestWatchTreeMapsChangeAndCancelsSubscription(t *testing.T) {
	ck := assert.NewAborting(t)
	s := NewServer(nil)
	at := time.Unix(1234, 5678)
	canceled := make(chan struct{})
	type call struct{ owner, prefix string }
	opened := make(chan call, 1)
	s.SetTreeWatcher(testTreeWatcher(func(ctx context.Context, prefix string) (TreeSubscription, error) {
		owner, _ := ctx.Value(watchOwnerKey{}).(string)
		opened <- call{owner, prefix}
		ch := make(chan recall.Change, 1)
		ch <- recall.Change{OwnerUserID: "owner", Path: "p.q", Kind: "memory", Name: "n", Op: "put", WriterChildID: "c_w", FirstLine: "hello", At: at}
		return TreeSubscription{Changes: ch, Cancel: func() { close(canceled) }}, nil
	}))
	s.SetTreeWatcher(nil) // A nil setter never replaces the installed watcher.
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	r := connect.NewRequest(&rafikiv1.WatchTreeRequest{Prefix: "p"})
	r.Header().Set("Owner", "owner")
	stream, err := watchClient(t, s).WatchTree(ctx, r)
	ck.NoError(err)
	defer func() { _ = stream.Close() }()
	ck.True(stream.Receive(), "%v", stream.Err())
	ck.Eq("1", stream.ResponseHeader().Get(protocol.WatchTreeReadyHeader))
	ck.Eq(call{"owner", "p"}, <-opened, "passes request context and prefix")
	m := stream.Msg()
	ck.Eq("p.q", m.GetPath())
	ck.Eq("memory", m.GetKind())
	ck.Eq("n", m.GetName())
	ck.Eq("put", m.GetOp())
	ck.Eq("c_w", m.GetWriterChildId())
	ck.Eq("hello", m.GetFirstLine())
	ck.True(at.Equal(m.GetAt().AsTime()))
	cancel()
	select {
	case <-canceled:
	case <-time.After(5 * time.Second):
		ck.True(false, "client disconnect did not remove subscription")
	}
}

func TestWatchTreeReturnsResourceExhaustedOnDrop(t *testing.T) {
	ck := assert.NewAborting(t)
	s := NewServer(nil)
	dropped := make(chan struct{})
	close(dropped)
	s.SetTreeWatcher(testTreeWatcher(func(context.Context, string) (TreeSubscription, error) {
		return TreeSubscription{Dropped: dropped, Cancel: func() {}}, nil
	}))
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	stream, err := watchClient(t, s).WatchTree(ctx, connect.NewRequest(&rafikiv1.WatchTreeRequest{}))
	ck.NoError(err)
	defer func() { _ = stream.Close() }()
	ck.False(stream.Receive())
	ck.Eq(connect.CodeResourceExhausted, connect.CodeOf(stream.Err()))
}

func TestWatchTreeRefusalDoesNotAdvertiseReady(t *testing.T) {
	ck := assert.NewAborting(t)
	s := NewServer(nil)
	s.SetTreeWatcher(testTreeWatcher(func(context.Context, string) (TreeSubscription, error) {
		return TreeSubscription{}, connect.NewError(connect.CodePermissionDenied, nil)
	}))
	stream, err := watchClient(t, s).WatchTree(t.Context(), connect.NewRequest(&rafikiv1.WatchTreeRequest{}))
	ck.NoError(err)
	defer func() { _ = stream.Close() }()
	ck.False(stream.Receive())
	ck.Eq(connect.CodePermissionDenied, connect.CodeOf(stream.Err()))
	ck.Eq("", stream.ResponseHeader().Get(protocol.WatchTreeReadyHeader))
}

func TestWatchTreeRefusesSharedPrefix(t *testing.T) {
	c := assert.NewAborting(t)
	s := NewServer(nil)
	s.SetTreeWatcher(testTreeWatcher(func(context.Context, string) (TreeSubscription, error) {
		t.Error("shared prefix reached the watcher")
		return TreeSubscription{}, connect.NewError(connect.CodeInternal, nil)
	}))
	client := watchClient(t, s)
	for _, prefix := range []string{"shared", "shared.x"} {
		stream, err := client.WatchTree(t.Context(), connect.NewRequest(&rafikiv1.WatchTreeRequest{Prefix: prefix}))
		c.NoError(err)
		c.False(stream.Receive())
		c.Eq(connect.CodeInvalidArgument, connect.CodeOf(stream.Err()))
		c.Eq("", stream.ResponseHeader().Get(protocol.WatchTreeReadyHeader))
		c.NoError(stream.Close())
	}
}
