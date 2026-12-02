// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"connectrpc.com/connect"
	"github.com/multigres/testkit/assert"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	pb "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/gen/rafiki/v1/rafikiv1connect"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/rpcreason"
)

type memoryLifecycleCLIStub struct {
	rafikiv1connect.UnimplementedControlHandler
	requests chan proto.Message
	legacy   bool
}

func (s *memoryLifecycleCLIStub) ListPendingMemories(_ context.Context, r *connect.Request[pb.ListPendingMemoriesRequest]) (*connect.Response[pb.ListPendingMemoriesResponse], error) {
	s.requests <- r.Msg
	return connect.NewResponse(&pb.ListPendingMemoriesResponse{NextPageToken: "next", Pending: []*pb.PendingMemory{{Id: "proposal", Path: "user.auto-load", Name: "policy", ReviewGeneration: 42, LiveSha256: strings.Repeat("a", 64), PendingSha256: strings.Repeat("b", 64), LiveBody: "prior\n", PendingBody: "edited\n"}}}), nil
}
func (s *memoryLifecycleCLIStub) ApproveMemory(_ context.Context, r *connect.Request[pb.ApproveMemoryRequest]) (*connect.Response[pb.ApproveMemoryResponse], error) {
	s.requests <- r.Msg
	return connect.NewResponse(&pb.ApproveMemoryResponse{BatchId: "approved-delete"}), nil
}
func (s *memoryLifecycleCLIStub) RejectMemory(_ context.Context, r *connect.Request[pb.RejectMemoryRequest]) (*connect.Response[pb.RejectMemoryResponse], error) {
	s.requests <- r.Msg
	return nil, rpcreason.Attach(connect.NewError(connect.CodeFailedPrecondition, errors.New("stale")), protocol.ErrMemoryStaleReview)
}
func (s *memoryLifecycleCLIStub) PutProjectIdentity(_ context.Context, r *connect.Request[pb.PutProjectIdentityRequest]) (*connect.Response[pb.PutProjectIdentityResponse], error) {
	s.requests <- r.Msg
	return connect.NewResponse(&pb.PutProjectIdentityResponse{}), nil
}
func (s *memoryLifecycleCLIStub) ListMemoryTrash(ctx context.Context, r *connect.Request[pb.ListMemoryTrashRequest]) (*connect.Response[pb.ListMemoryTrashResponse], error) {
	s.requests <- r.Msg
	if s.legacy {
		return s.UnimplementedControlHandler.ListMemoryTrash(ctx, r)
	}
	return connect.NewResponse(&pb.ListMemoryTrashResponse{Entries: []*pb.MemoryTrashEntry{{Id: "tombstone", BatchId: "batch", Path: "user", Name: "note"}}}), nil
}
func (s *memoryLifecycleCLIStub) RestoreMemory(_ context.Context, r *connect.Request[pb.RestoreMemoryRequest]) (*connect.Response[pb.RestoreMemoryResponse], error) {
	s.requests <- r.Msg
	if r.Msg.GetId() == "occupied" {
		return connect.NewResponse(&pb.RestoreMemoryResponse{Conflicts: []*pb.MemoryConflict{{Kind: pb.MemoryConflictKind_MEMORY_CONFLICT_KIND_OCCUPIED, Path: "user", Name: "existing"}}}), nil
	}
	return connect.NewResponse(&pb.RestoreMemoryResponse{Restored: 2, BatchId: "restore-batch"}), nil
}
func (s *memoryLifecycleCLIStub) MoveMemoryTree(_ context.Context, r *connect.Request[pb.MoveMemoryTreeRequest]) (*connect.Response[pb.MoveMemoryTreeResponse], error) {
	s.requests <- r.Msg
	zero := int64(0)
	if r.Msg.GetSource() == "mismatch" {
		return connect.NewResponse(&pb.MoveMemoryTreeResponse{ActualCount: &zero}), nil
	}
	return connect.NewResponse(&pb.MoveMemoryTreeResponse{MovedMemories: 1, MovedTasks: 2, BatchId: "rename", Warnings: []string{"old slug still in use"}}), nil
}
func (s *memoryLifecycleCLIStub) DeleteMemoryTree(_ context.Context, r *connect.Request[pb.DeleteMemoryTreeRequest]) (*connect.Response[pb.DeleteMemoryTreeResponse], error) {
	if s.legacy {
		// Model the old decoder: it sees path/count and would perform a
		// successful write even if a new caller also supplied lift_caps.
		s.requests <- &pb.DeleteMemoryTreeRequest{Path: r.Msg.GetPath(), ExpectCount: r.Msg.ExpectCount}
		return connect.NewResponse(&pb.DeleteMemoryTreeResponse{Deleted: 1}), nil
	}
	s.requests <- r.Msg
	return connect.NewResponse(&pb.DeleteMemoryTreeResponse{Deleted: 1, BatchId: "deleted"}), nil
}

func setupMemoryLifecycleCLI(t *testing.T, legacy bool) *memoryLifecycleCLIStub {
	t.Helper()
	isolateProfiles(t)
	resetProfileCache()
	dir, err := os.MkdirTemp("", "rafiki-life")
	assert.NewAborting(t).NoError(err)
	t.Cleanup(func() { os.RemoveAll(dir) })
	sock := filepath.Join(dir, "c.sock")
	stub := &memoryLifecycleCLIStub{legacy: legacy, requests: make(chan proto.Message, 32)}
	route, h := rafikiv1connect.NewControlHandler(stub)
	serveConnectOnUnixSocket(t, sock, route, h)
	writeTokenedProfile(t, sock, "rfk_tok")
	return stub
}

func execMemoryCLI(args ...string) (string, string, error) {
	root := newRootCmd()
	root.SetArgs(append([]string{"memory"}, args...))
	var out, stderr bytes.Buffer
	root.SetOut(&out)
	root.SetErr(&stderr)
	err := root.Execute()
	return out.String(), stderr.String(), err
}

func expectMemoryCLIRequest(t *testing.T, requests <-chan proto.Message, want proto.Message) {
	t.Helper()
	var got proto.Message
	select {
	case got = <-requests:
	default:
		t.Fatal("no wire request")
	}
	if !proto.Equal(want, got) {
		t.Fatalf("wire request = %T %v, want %T %v", got, got, want, want)
	}
}

func TestMemoryLifecycleCLIReview(t *testing.T) {
	c := assert.NewAborting(t)
	stub := setupMemoryLifecycleCLI(t, false)
	out, stderr, err := execMemoryCLI("pending", "--page-size", "2", "--page-token", "prev", "-j")
	c.NoError(err)
	c.Eq("", stderr)
	expectMemoryCLIRequest(t, stub.requests, &pb.ListPendingMemoriesRequest{Limit: 2, PageToken: "prev"})
	var page pb.ListPendingMemoriesResponse
	c.NoError(protojson.Unmarshal([]byte(out), &page))
	c.Eq("next", page.GetNextPageToken())
	c.Len(page.GetPending(), 1)
	p := page.GetPending()[0]
	c.Eq("edited\n", p.GetPendingBody())
	c.Eq("prior\n", p.GetLiveBody())
	proof := []string{p.GetId(), "--generation", "42", "--pending-sha256", p.GetPendingSha256(), "--live-sha256", p.GetLiveSha256()}
	out, stderr, err = execMemoryCLI(append([]string{"approve"}, proof...)...)
	c.NoError(err)
	c.Eq("", stderr)
	c.StrContains(out, "approved-delete")
	expectMemoryCLIRequest(t, stub.requests, &pb.ApproveMemoryRequest{Id: p.GetId(), ExpectReviewGeneration: 42, ExpectPendingSha256: p.GetPendingSha256(), ExpectLiveSha256: p.GetLiveSha256()})
	out, _, err = execMemoryCLI(append([]string{"reject"}, proof...)...)
	c.ErrorContains(err, "review again")
	c.Eq("", out)
	expectMemoryCLIRequest(t, stub.requests, &pb.RejectMemoryRequest{Id: p.GetId(), ExpectReviewGeneration: 42, ExpectPendingSha256: p.GetPendingSha256(), ExpectLiveSha256: p.GetLiveSha256()})
	c.Len(stub.requests, 0, "must not refetch or retry stale proof")
}

func TestMemoryLifecycleCLIRequests(t *testing.T) {
	stub := setupMemoryLifecycleCLI(t, false)
	path, name, batch := "user", "a/b", "batch"
	zero := int64(0)
	deleteCount := int32(1)
	lift := true
	for _, tc := range []struct {
		args          []string
		want          proto.Message
		text, warning string
	}{
		{[]string{"identity", "put", "proj", "--dir", "*:/work,a", "--dir", "host:/dir", "--remote", "git@example.com:org/repo"}, &pb.PutProjectIdentityRequest{Slug: "proj", Dirs: []string{"*:/work,a", "host:/dir"}, Remotes: []string{"git@example.com:org/repo"}}, "replaced identity", ""},
		{[]string{"identity", "put", "proj"}, &pb.PutProjectIdentityRequest{Slug: "proj"}, "replaced identity", ""},
		{[]string{"trash", "--batch", batch}, &pb.ListMemoryTrashRequest{BatchId: &batch}, "tombstone", ""},
		{[]string{"restore", "one", "--as", path + "/" + name}, &pb.RestoreMemoryRequest{Target: &pb.RestoreMemoryRequest_Id{Id: "one"}, RestoreAsPath: &path, RestoreAsName: &name}, "restore-batch", ""},
		{[]string{"restore", "--batch", batch, "--select", "one", "--select", "two"}, &pb.RestoreMemoryRequest{Target: &pb.RestoreMemoryRequest_BatchId{BatchId: batch}, SelectedIds: []string{"one", "two"}}, "restored 2", ""},
		{[]string{"move-tree", "a", "b", "--expect-count", "0", "--lift-caps"}, &pb.MoveMemoryTreeRequest{Source: "a", Destination: "b", ExpectCount: &zero, LiftCaps: &lift}, "moved 1 memories and 2 tasks", "warning: old slug still in use\n"},
		{[]string{"move-tree", "--undo", "rename"}, &pb.MoveMemoryTreeRequest{InverseBatchId: "rename"}, "rename", "warning: old slug still in use\n"},
		{[]string{"rm", "-r", "a", "--expect-count", "1", "--lift-caps"}, &pb.DeleteMemoryTreeRequest{Path: "a", ExpectCount: &deleteCount, LiftCaps: &lift}, "(batch deleted)", ""},
	} {
		t.Run(strings.Join(tc.args, " "), func(t *testing.T) {
			c := assert.NewAborting(t)
			out, stderr, err := execMemoryCLI(tc.args...)
			c.NoError(err)
			c.StrContains(out, tc.text)
			c.Eq(tc.warning, stderr)
			if tc.args[0] == "rm" {
				expectMemoryCLIRequest(t, stub.requests, &pb.ListMemoryTrashRequest{Limit: 1})
			}
			expectMemoryCLIRequest(t, stub.requests, tc.want)
			c.Len(stub.requests, 0)
		})
	}
	c := assert.NewAborting(t)
	out, _, err := execMemoryCLI("move-tree", "mismatch", "to", "--expect-count", "1", "-j")
	c.ErrorContains(err, "actual 0")
	c.Eq("", out)
	out, _, err = execMemoryCLI("restore", "occupied", "-J")
	c.ErrorContains(err, "nothing restored")
	c.ErrorContains(err, "user/existing")
	c.Eq("", out)
}

func TestMemoryLifecycleCLIInvalidFlags(t *testing.T) {
	stub := setupMemoryLifecycleCLI(t, false)
	for _, args := range [][]string{{"approve", "id"}, {"reject", "id", "--generation", "1", "--pending-sha256", "broken", "--live-sha256", "broken"}, {"restore", "--batch=", "one"}, {"restore", "--batch", "batch", "--as", "a/b"}, {"restore", "one", "--select", "two"}, {"restore", "one", "--as", "broken"}, {"move-tree", "a", "b", "--undo", "batch"}, {"move-tree", "--undo", "batch", "--lift-caps"}, {"move-tree", "a", "b", "--expect-count", "-1"}, {"trash", "--batch="}, {"identity", "put"}, {"rm", "-r", "a", "--lift-caps"}} {
		t.Run(strings.Join(args, " "), func(t *testing.T) {
			c := assert.NewAborting(t)
			out, _, err := execMemoryCLI(args...)
			c.True(err != nil)
			c.Eq("", out)
			c.Len(stub.requests, 0)
		})
	}
}

func TestMemoryLifecycleCLIOldDaemonDoesNotWrite(t *testing.T) {
	c := assert.NewAborting(t)
	stub := setupMemoryLifecycleCLI(t, true)
	out, _, err := execMemoryCLI("rm", "-r", "user", "--expect-count", "0", "--lift-caps")
	c.ErrorContains(err, "upgrade the daemon")
	c.Eq("", out)
	expectMemoryCLIRequest(t, stub.requests, &pb.ListMemoryTrashRequest{Limit: 1})
	c.Len(stub.requests, 0, "must not call legacy delete")

	// Positive control: the same endpoint does accept the legacy delete RPC.
	one := int32(1)
	out, _, err = execMemoryCLI("rm", "-r", "user", "--expect-count", "1")
	c.NoError(err)
	c.Eq("deleted 1 memories\n", out)
	expectMemoryCLIRequest(t, stub.requests, &pb.DeleteMemoryTreeRequest{Path: "user", ExpectCount: &one})
	c.Len(stub.requests, 0, "normal legacy delete needs no probe")
}
