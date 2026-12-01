// SPDX-License-Identifier: Apache-2.0

package connectapi

import (
	"context"
	"errors"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/types/known/timestamppb"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/recall"
)

// TreeWatcher subscribes to the calling owner's live tree changes.
type TreeWatcher interface {
	WatchTree(ctx context.Context, prefix string) (TreeSubscription, error)
}

// TreeSubscription receives matching changes until Cancel or backpressure.
// Dropped closes when the producer evicts this subscriber for falling behind.
type TreeSubscription struct {
	Changes <-chan recall.Change
	Dropped <-chan struct{}
	Cancel  func()
}

func (s *Server) SetTreeWatcher(w TreeWatcher) {
	if w != nil {
		s.treeWatcher.Store(&w)
	}
}

func (s *Server) WatchTree(ctx context.Context, req *connect.Request[rafikiv1.WatchTreeRequest], stream *connect.ServerStream[rafikiv1.TreeChange]) error {
	prefix := req.Msg.GetPrefix()
	if prefix != "" {
		if err := recall.ValidPath(prefix); err != nil {
			return connect.NewError(connect.CodeInvalidArgument, err)
		}
	}
	watcher := s.treeWatcher.Load()
	if watcher == nil {
		return connect.NewError(connect.CodeUnavailable, errors.New("tree watcher not wired"))
	}
	sub, err := (*watcher).WatchTree(ctx, prefix)
	if err != nil {
		return err
	}
	defer sub.Cancel()
	// A Connect error can also use streaming response headers. Advertise
	// readiness only after subscribing, then flush even on a quiet tree.
	stream.ResponseHeader().Set(protocol.WatchTreeReadyHeader, "1")
	if err := stream.Send(nil); err != nil {
		return err
	}
	overflow := func() error {
		return connect.NewError(connect.CodeResourceExhausted, errors.New("tree watch subscriber fell behind"))
	}
	for {
		select {
		case <-sub.Dropped:
			return overflow()
		default:
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-sub.Dropped:
			return overflow()
		case ch := <-sub.Changes:
			if err := stream.Send(&rafikiv1.TreeChange{Kind: ch.Kind, Path: ch.Path, Name: ch.Name, Op: ch.Op,
				WriterChildId: ch.WriterChildID, FirstLine: ch.FirstLine, At: timestamppb.New(ch.At)}); err != nil {
				return err
			}
		}
	}
}
