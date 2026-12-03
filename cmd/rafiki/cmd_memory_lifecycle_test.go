// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"connectrpc.com/connect"
	"github.com/multigres/testkit/assert"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	pb "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/gen/rafiki/v1/rafikiv1connect"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/recall"
	"go.graveland.dev/rafiki/pkg/rpcreason"
)

const memoryCLIEscapedName = "policy\x1b[2K\u202e spoof"

type memoryLifecycleCLIStub struct {
	rafikiv1connect.UnimplementedControlHandler
	requests chan proto.Message
	legacy   bool
	// pendingPages replaces the fixture pending list when set; the empty key
	// is the first page.
	pendingPages map[string]*pb.ListPendingMemoriesResponse
	rejectOK     bool
}

func (s *memoryLifecycleCLIStub) ListPendingMemories(_ context.Context, r *connect.Request[pb.ListPendingMemoriesRequest]) (*connect.Response[pb.ListPendingMemoriesResponse], error) {
	s.requests <- r.Msg
	if s.pendingPages != nil {
		page, ok := s.pendingPages[r.Msg.GetPageToken()]
		if !ok {
			return connect.NewResponse(&pb.ListPendingMemoriesResponse{}), nil
		}
		return connect.NewResponse(page), nil
	}
	if r.Msg.GetPageToken() == "escaped" {
		return connect.NewResponse(&pb.ListPendingMemoriesResponse{Pending: []*pb.PendingMemory{
			{Id: "same", Path: "user.auto-load" + "." + memoryCLIEscapedName, LiveBody: "same\n\x1b[2K", PendingBody: "same\n\x1b[2K"},
			{Id: "delete", Path: "user.auto-load.delete me", LiveBody: "line\n", PendingDelete: true},
		}}), nil
	}
	return connect.NewResponse(&pb.ListPendingMemoriesResponse{NextPageToken: "next", Pending: []*pb.PendingMemory{{Id: "proposal", Path: "user.auto-load.policy", ReviewGeneration: 42, LiveSha256: strings.Repeat("a", 64), PendingSha256: strings.Repeat("b", 64), LiveBody: "prior\n", PendingBody: "edited\n"}}}), nil
}
func (s *memoryLifecycleCLIStub) ApproveMemory(_ context.Context, r *connect.Request[pb.ApproveMemoryRequest]) (*connect.Response[pb.ApproveMemoryResponse], error) {
	s.requests <- r.Msg
	return connect.NewResponse(&pb.ApproveMemoryResponse{BatchId: "approved-delete"}), nil
}
func (s *memoryLifecycleCLIStub) RejectMemory(_ context.Context, r *connect.Request[pb.RejectMemoryRequest]) (*connect.Response[pb.RejectMemoryResponse], error) {
	s.requests <- r.Msg
	if s.rejectOK {
		return connect.NewResponse(&pb.RejectMemoryResponse{}), nil
	}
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
	return connect.NewResponse(&pb.ListMemoryTrashResponse{Entries: []*pb.MemoryTrashEntry{{Id: "tombstone", BatchId: "batch", Path: "user" + "." + memoryCLIEscapedName}}}), nil
}
func (s *memoryLifecycleCLIStub) PutMemory(_ context.Context, r *connect.Request[pb.PutMemoryRequest]) (*connect.Response[pb.PutMemoryResponse], error) {
	s.requests <- r.Msg
	pending := pb.MemoryReviewDisposition_MEMORY_REVIEW_DISPOSITION_PENDING
	return connect.NewResponse(&pb.PutMemoryResponse{ReviewDisposition: &pending}), nil
}
func (s *memoryLifecycleCLIStub) DeleteMemory(_ context.Context, r *connect.Request[pb.DeleteMemoryRequest]) (*connect.Response[pb.DeleteMemoryResponse], error) {
	s.requests <- r.Msg
	pending := pb.MemoryReviewDisposition_MEMORY_REVIEW_DISPOSITION_PENDING
	return connect.NewResponse(&pb.DeleteMemoryResponse{ReviewDisposition: &pending}), nil
}

func (s *memoryLifecycleCLIStub) RestoreMemory(_ context.Context, r *connect.Request[pb.RestoreMemoryRequest]) (*connect.Response[pb.RestoreMemoryResponse], error) {
	s.requests <- r.Msg
	switch r.Msg.GetId() {
	case "deadline":
		return nil, connect.NewError(connect.CodeDeadlineExceeded, errors.New("fixture deadline"))
	case "canceled":
		return nil, connect.NewError(connect.CodeCanceled, errors.New("fixture canceled"))
	case "internal":
		return nil, connect.NewError(connect.CodeInternal, errors.New("fixture internal"))
	case "unknown":
		return nil, connect.NewError(connect.CodeUnknown, errors.New("fixture unknown"))
	case "unavailable":
		return nil, connect.NewError(connect.CodeUnavailable, errors.New("fixture unavailable"))
	}
	if r.Msg.GetId() == "occupied" {
		return connect.NewResponse(&pb.RestoreMemoryResponse{Conflicts: []*pb.MemoryConflict{{Kind: pb.MemoryConflictKind_MEMORY_CONFLICT_KIND_OCCUPIED, Path: "user.existing"}}}), nil
	}
	return connect.NewResponse(&pb.RestoreMemoryResponse{Restored: 2, BatchId: "restore-batch"}), nil
}
func (s *memoryLifecycleCLIStub) MoveMemoryTree(_ context.Context, r *connect.Request[pb.MoveMemoryTreeRequest]) (*connect.Response[pb.MoveMemoryTreeResponse], error) {
	s.requests <- r.Msg
	if r.Msg.GetInverseBatchId() == "large-rename" {
		if !r.Msg.GetLiftCaps() {
			return connect.NewResponse(&pb.MoveMemoryTreeResponse{Conflicts: []*pb.MemoryConflict{{Kind: pb.MemoryConflictKind_MEMORY_CONFLICT_KIND_CAP}}}), nil
		}
		return connect.NewResponse(&pb.MoveMemoryTreeResponse{MovedMemories: 25, MovedTasks: 1, BatchId: "inverse", Warnings: []string{"old slug: " + memoryCLIEscapedName + "\nnext"}}), nil
	}
	if r.Msg.GetInverseBatchId() == "deadline" {
		return nil, connect.NewError(connect.CodeDeadlineExceeded, errors.New("fixture inverse deadline"))
	}
	zero := int64(0)
	if r.Msg.GetSource() == "occupied" {
		return connect.NewResponse(&pb.MoveMemoryTreeResponse{Conflicts: []*pb.MemoryConflict{{Kind: pb.MemoryConflictKind_MEMORY_CONFLICT_KIND_OCCUPIED, Path: "user" + "." + memoryCLIEscapedName}}}), nil
	}
	if r.Msg.GetSource() == "from" {
		return connect.NewResponse(&pb.MoveMemoryTreeResponse{MovedMemories: 25, MovedTasks: 1, BatchId: "large-rename"}), nil
	}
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
	switch r.Msg.GetPath() {
	case "count-mismatch":
		zero := int64(0)
		return connect.NewResponse(&pb.DeleteMemoryTreeResponse{ActualCount: &zero}), nil
	case "count-withheld":
		return nil, rpcreason.Attach(connect.NewError(connect.CodeFailedPrecondition, errors.New("memory lifecycle conflict")), protocol.ErrMemoryLifecycleConflict)
	case "pending":
		return connect.NewResponse(&pb.DeleteMemoryTreeResponse{Conflicts: []*pb.MemoryConflict{{Kind: pb.MemoryConflictKind_MEMORY_CONFLICT_KIND_PENDING, Path: "user.auto-load" + "." + memoryCLIEscapedName}}}), nil
	}
	return connect.NewResponse(&pb.DeleteMemoryTreeResponse{Deleted: 1, BatchId: "deleted"}), nil
}

func setupMemoryLifecycleCLI(t *testing.T, legacy bool) *memoryLifecycleCLIStub {
	t.Helper()
	stub := &memoryLifecycleCLIStub{legacy: legacy, requests: make(chan proto.Message, 32)}
	route, h := rafikiv1connect.NewControlHandler(stub)
	serveMemoryLifecycleCLI(t, route, h)
	return stub
}

func serveMemoryLifecycleCLI(t *testing.T, route string, h http.Handler) {
	t.Helper()
	isolateProfiles(t)
	resetProfileCache()
	dir, err := os.MkdirTemp("", "rafiki-life")
	assert.NewAborting(t).NoError(err)
	t.Cleanup(func() { os.RemoveAll(dir) })
	sock := filepath.Join(dir, "c.sock")
	serveConnectOnUnixSocket(t, sock, route, h)
	writeTokenedProfile(t, sock, "rfk_tok")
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

func pendingLifecycleRow(id string, generation int64, live, proposed string) *pb.PendingMemory {
	return &pb.PendingMemory{Id: id, Path: "user.auto-load" + "." + id, LiveBody: live, PendingBody: proposed, ReviewGeneration: generation,
		LiveSha256: recall.MemorySHA256(live), PendingSha256: recall.MemorySHA256(proposed)}
}

func TestMemoryLifecycleCLIReviewByID(t *testing.T) {
	c := assert.NewAborting(t)
	stub := setupMemoryLifecycleCLI(t, false)
	row := pendingLifecycleRow("proposal", 7, "prior\n", "edited\n")
	stub.pendingPages = map[string]*pb.ListPendingMemoriesResponse{
		"":    {Pending: []*pb.PendingMemory{pendingLifecycleRow("other", 1, "x", "y")}, NextPageToken: "two"},
		"two": {Pending: []*pb.PendingMemory{row}},
	}
	out, stderr, err := execMemoryCLI("approve", "proposal", "--yes")
	c.NoError(err)
	c.Eq("", stderr)
	c.Eq("approved proposal proposal (batch approved-delete)\n", out)
	expectMemoryCLIRequest(t, stub.requests, &pb.ListPendingMemoriesRequest{})
	expectMemoryCLIRequest(t, stub.requests, &pb.ListPendingMemoriesRequest{PageToken: "two"})
	expectMemoryCLIRequest(t, stub.requests, &pb.ApproveMemoryRequest{Id: "proposal", ExpectReviewGeneration: 7, ExpectPendingSha256: row.GetPendingSha256(), ExpectLiveSha256: row.GetLiveSha256()})
	c.Len(stub.requests, 0, "one decision, no retry or refetch")

	stub.pendingPages = map[string]*pb.ListPendingMemoriesResponse{"": {Pending: []*pb.PendingMemory{row}}}
	stub.rejectOK = true
	out, stderr, err = execMemoryCLI("reject", "proposal", "-y")
	c.NoError(err)
	c.Eq("", stderr)
	c.Eq("rejected proposal proposal\n", out)
	expectMemoryCLIRequest(t, stub.requests, &pb.ListPendingMemoriesRequest{})
	expectMemoryCLIRequest(t, stub.requests, &pb.RejectMemoryRequest{Id: "proposal", ExpectReviewGeneration: 7, ExpectPendingSha256: row.GetPendingSha256(), ExpectLiveSha256: row.GetLiveSha256()})
	c.Len(stub.requests, 0)
}

func TestMemoryLifecycleCLIReviewByIDRefusesUnverifiableProof(t *testing.T) {
	c := assert.NewAborting(t)
	stub := setupMemoryLifecycleCLI(t, false)
	stub.pendingPages = map[string]*pb.ListPendingMemoriesResponse{"": {Pending: []*pb.PendingMemory{pendingLifecycleRow("other", 1, "x", "y")}}}
	out, _, err := execMemoryCLI("approve", "missing", "--yes")
	c.ErrorContains(err, `no pending proposal with id "missing"`)
	c.ErrorContains(err, "rafiki memory pending")
	c.Eq("", out)
	expectMemoryCLIRequest(t, stub.requests, &pb.ListPendingMemoriesRequest{})
	c.Len(stub.requests, 0, "an unknown ID never reaches the mutation")

	// A body that no longer hashes to the digest the daemon listed is refused
	// before the decision: only a fetched, self-consistent proof is sent.
	stub.pendingPages = map[string]*pb.ListPendingMemoriesResponse{"": {Pending: []*pb.PendingMemory{{
		Id: "tampered", Path: "user.auto-load.tampered", LiveBody: "live\n", PendingBody: "changed\n", ReviewGeneration: 3,
		LiveSha256: recall.MemorySHA256("live\n"), PendingSha256: recall.MemorySHA256("other\n"),
	}}}}
	out, _, err = execMemoryCLI("reject", "tampered", "--yes")
	c.ErrorContains(err, "proof does not match its text")
	c.ErrorContains(err, "review again")
	c.Eq("", out)
	expectMemoryCLIRequest(t, stub.requests, &pb.ListPendingMemoriesRequest{})
	c.Len(stub.requests, 0)
}

func TestMemoryLifecycleCLIReviewPartialProofFlags(t *testing.T) {
	stub := setupMemoryLifecycleCLI(t, false)
	for _, args := range [][]string{
		{"approve", "id", "--generation", "2"},
		{"approve", "id", "--generation", "2", "--pending-sha256", strings.Repeat("a", 64)},
		{"reject", "id", "--live-sha256", strings.Repeat("a", 64)},
	} {
		t.Run(strings.Join(args, " "), func(t *testing.T) {
			c := assert.NewAborting(t)
			out, _, err := execMemoryCLI(args...)
			c.ErrorContains(err, "or none of them")
			c.Eq("", out)
			c.Len(stub.requests, 0, "partial proof never dials")
		})
	}
}

func TestMemoryLifecycleCLIReviewByIDNeedsTerminalOrYes(t *testing.T) {
	c := assert.NewAborting(t)
	stub := setupMemoryLifecycleCLI(t, false)
	stub.pendingPages = map[string]*pb.ListPendingMemoriesResponse{"": {Pending: []*pb.PendingMemory{pendingLifecycleRow("id", 1, "a", "b")}}}
	out, _, err := execMemoryCLI("approve", "id")
	c.ErrorContains(err, "without --yes (no interactive terminal)")
	c.Eq("", out)
	c.Len(stub.requests, 0, "a non-interactive refusal reads nothing and decides nothing")
}

func TestMemoryDecisionConfirmation(t *testing.T) {
	c := assert.NewAborting(t)
	pending := pendingLifecycleRow("id", 4, "prior\n", "edited\n")
	var out bytes.Buffer
	confirmed, err := confirmMemoryDecision(&out, strings.NewReader("y\n"), true, false, "approve", pending)
	c.NoError(err)
	c.True(confirmed)
	c.StrContains(out.String(), `Proposal id: "user.auto-load.id" (generation 4)`)
	c.StrContains(out.String(), `Live:    "prior\n"`)
	c.StrContains(out.String(), `Pending: "edited\n"`)

	for _, answer := range []string{"n\n", "\n", "", "maybe\n"} {
		out.Reset()
		confirmed, err = confirmMemoryDecision(&out, strings.NewReader(answer), true, false, "approve", pending)
		c.NoError(err)
		c.False(confirmed, "answer %q must not decide", answer)
	}

	out.Reset()
	if _, err := confirmMemoryDecision(&out, strings.NewReader("y\n"), false, false, "reject", pending); err == nil {
		t.Fatal("a non-terminal without --yes must refuse")
	}
	c.Eq("", out.String(), "a refusal prints no prompt")

	out.Reset()
	confirmed, err = confirmMemoryDecision(&out, strings.NewReader("n\n"), true, true, "reject", pending)
	c.NoError(err)
	c.True(confirmed, "--yes skips the prompt")
	c.Eq("", out.String(), "--yes never prompts")

	out.Reset()
	deleting := pendingLifecycleRow("gone", 5, "old\n", "")
	deleting.PendingDelete = true
	confirmed, err = confirmMemoryDecision(&out, strings.NewReader("y\n"), true, false, "approve", deleting)
	c.NoError(err)
	c.True(confirmed)
	c.StrContains(out.String(), "Pending: (delete)")
}

func TestMemoryLifecycleCLIRequests(t *testing.T) {
	stub := setupMemoryLifecycleCLI(t, false)
	batch := "batch"
	zero := int64(0)
	deleteCount := int32(1)
	lift := true
	for _, tc := range []struct {
		args          []string
		want          proto.Message
		text, warning string
	}{
		{[]string{"identity", "put", "proj", "--dir", "*:/work,a", "--dir", "host:/dir", "--remote", "git@example.com:org/repo"}, &pb.PutProjectIdentityRequest{Slug: "proj", Dirs: []string{"*:/work,a", "host:/dir"}, Remotes: []string{"git@example.com:org/repo"}}, "replaced identity associations for proj\n", ""},
		{[]string{"identity", "put", "proj"}, &pb.PutProjectIdentityRequest{Slug: "proj"}, "replaced identity associations for proj\n", ""},
		{[]string{"trash", "--batch", batch}, &pb.ListMemoryTrashRequest{BatchId: &batch}, "tombstone", ""},
		{[]string{"restore", "--batch", batch, "--select", "one", "--select", "two"}, &pb.RestoreMemoryRequest{Target: &pb.RestoreMemoryRequest_BatchId{BatchId: batch}, SelectedIds: []string{"one", "two"}}, "restored 2 memories (batch restore-batch)\n", ""},
		{[]string{"move-tree", "a", "b", "--expect-count", "0", "--lift-caps"}, &pb.MoveMemoryTreeRequest{Source: "a", Destination: "b", ExpectCount: &zero, LiftCaps: &lift}, "moved 1 memories and 2 tasks (batch rename)\n", "warning: old slug still in use\n"},
		{[]string{"move-tree", "--undo", "rename"}, &pb.MoveMemoryTreeRequest{InverseBatchId: "rename"}, "moved 1 memories and 2 tasks (batch rename)\n", "warning: old slug still in use\n"},
		{[]string{"rm", "-r", "a", "--expect-count", "1", "--lift-caps"}, &pb.DeleteMemoryTreeRequest{Path: "a", ExpectCount: &deleteCount, LiftCaps: &lift}, "deleted 1 memories (batch deleted)\n", ""},
	} {
		t.Run(strings.Join(tc.args, " "), func(t *testing.T) {
			c := assert.NewAborting(t)
			out, stderr, err := execMemoryCLI(tc.args...)
			c.NoError(err)
			if tc.args[0] == "trash" {
				c.StrContains(out, tc.text)
			} else {
				c.Eq(tc.text, out)
			}
			c.Eq(tc.warning, stderr)
			if tc.args[0] == "rm" {
				expectMemoryCLIRequest(t, stub.requests, &pb.ListMemoryTrashRequest{Limit: 1})
			}
			expectMemoryCLIRequest(t, stub.requests, tc.want)
			c.Len(stub.requests, 0)
		})
	}
}

func TestMemoryLifecycleCLIInverseRequiresExplicitLift(t *testing.T) {
	stub := setupMemoryLifecycleCLI(t, false)
	c := assert.NewAborting(t)
	lift := true
	// A successful forward lift does not carry over to a subsequent inverse.
	out, _, err := execMemoryCLI("move-tree", "from", "to", "--lift-caps")
	c.NoError(err)
	c.Eq("moved 25 memories and 1 tasks (batch large-rename)\n", out)
	expectMemoryCLIRequest(t, stub.requests, &pb.MoveMemoryTreeRequest{Source: "from", Destination: "to", LiftCaps: &lift})
	c.Len(stub.requests, 0)

	out, stderr, err := execMemoryCLI("move-tree", "--undo", "large-rename")
	c.ErrorContains(err, "nothing moved\n  cap")
	c.Eq("", out)
	c.Eq("", stderr)
	expectMemoryCLIRequest(t, stub.requests, &pb.MoveMemoryTreeRequest{InverseBatchId: "large-rename"})
	c.Len(stub.requests, 0, "must not retry with inferred lift")

	out, stderr, err = execMemoryCLI("move-tree", "--undo", "large-rename", "--lift-caps")
	c.NoError(err)
	c.Eq("moved 25 memories and 1 tasks (batch inverse)\n", out)
	c.Eq(`warning: old slug: policy\x1b[2K\u202e spoof\nnext`+"\n", stderr)
	expectMemoryCLIRequest(t, stub.requests, &pb.MoveMemoryTreeRequest{InverseBatchId: "large-rename", LiftCaps: &lift})
	c.Len(stub.requests, 0)

	out, _, err = execMemoryCLI("move-tree", "--undo", "deadline", "--lift-caps")
	c.ErrorContains(err, "outcome is unknown")
	c.Eq("", out)
	expectMemoryCLIRequest(t, stub.requests, &pb.MoveMemoryTreeRequest{InverseBatchId: "deadline", LiftCaps: &lift})
	c.Len(stub.requests, 0, "must not replay an ambiguous inverse")
}

func TestMemoryLifecycleCLIInvalidFlags(t *testing.T) {
	stub := setupMemoryLifecycleCLI(t, false)
	for _, args := range [][]string{{"approve", "id"}, {"reject", "id", "--generation", "1", "--pending-sha256", "broken", "--live-sha256", "broken"}, {"restore", "--batch=", "one"}, {"restore", "--batch", "batch", "--as", "a/b"}, {"restore", "one", "--select", "two"}, {"restore", "one", "--as", "broken"}, {"move-tree", "a", "b", "--undo", "batch"}, {"move-tree", "--undo", "batch", "--expect-count", "0", "--lift-caps"}, {"move-tree", "a", "b", "--expect-count", "-1"}, {"trash", "--batch="}, {"identity", "put"}, {"rm", "-r", "a", "--lift-caps"}} {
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

func TestMemoryLifecycleCLIRefusalsKeepStructuredReceipts(t *testing.T) {
	stub := setupMemoryLifecycleCLI(t, false)
	c := assert.NewAborting(t)
	for _, tc := range []struct {
		args      []string
		msg       proto.Message
		errorText string
	}{
		{[]string{"move-tree", "mismatch", "to", "--expect-count", "1", "-j"}, &pb.MoveMemoryTreeResponse{}, "expected 1, actual 0"},
		{[]string{"move-tree", "mismatch", "to", "-J"}, &pb.MoveMemoryTreeResponse{}, "without an expected count: actual 0"},
		{[]string{"move-tree", "occupied", "to", "-J"}, &pb.MoveMemoryTreeResponse{}, "nothing moved"},
		{[]string{"restore", "occupied", "-J"}, &pb.RestoreMemoryResponse{}, "nothing restored"},
		{[]string{"rm", "-r", "pending", "--expect-count", "1", "-j"}, &pb.DeleteMemoryTreeResponse{}, "nothing deleted"},
	} {
		out, stderr, err := execMemoryCLI(tc.args...)
		c.ErrorContains(err, tc.errorText)
		c.Eq("", stderr) // main prints returned errors to stderr.
		c.NoError(protojson.Unmarshal([]byte(out), tc.msg))
		switch msg := tc.msg.(type) {
		case *pb.MoveMemoryTreeResponse:
			if tc.args[1] == "mismatch" {
				c.True(msg.ActualCount != nil)
				c.Eq(int64(0), msg.GetActualCount())
				c.NotStrContains(err.Error(), "expected 0")
			} else {
				c.Len(msg.GetConflicts(), 1)
				c.Eq("user."+memoryCLIEscapedName, msg.GetConflicts()[0].GetPath())
			}
		case *pb.RestoreMemoryResponse:
			c.Len(msg.GetConflicts(), 1)
			c.Eq("user.existing", msg.GetConflicts()[0].GetPath())
		case *pb.DeleteMemoryTreeResponse:
			c.Len(msg.GetConflicts(), 1)
			c.Eq("user.auto-load."+memoryCLIEscapedName, msg.GetConflicts()[0].GetPath())
		}
		c.NotStrContains(err.Error(), "\x1b")
	}
	c.Len(stub.requests, 5)
	out, _, err := execMemoryCLI("rm", "-r", "pending", "--expect-count", "1")
	c.ErrorContains(err, "nothing deleted")
	c.Eq("", out)
}

func TestMemoryCLITreeDeleteRequiresFreshConfirmation(t *testing.T) {
	stub := setupMemoryLifecycleCLI(t, false)
	c := assert.NewAborting(t)
	one := int32(1)
	for _, mode := range []string{"", "-j", "-J"} {
		args := []string{"rm", "-r", "count-mismatch", "--expect-count", "1"}
		if mode != "" {
			args = append(args, mode)
		}
		out, _, err := execMemoryCLI(args...)
		c.ErrorContains(err, "expected 1, actual 0 live memories; nothing deleted")
		c.ErrorContains(err, "list the subtree again and confirm a fresh count before retrying")
		if mode == "" {
			c.Eq("", out)
		} else {
			msg := &pb.DeleteMemoryTreeResponse{}
			c.NoError(protojson.Unmarshal([]byte(out), msg))
			c.True(msg.ActualCount != nil)
			c.Eq(int64(0), msg.GetActualCount())
			c.Eq(int32(0), msg.GetDeleted())
			c.Eq("", msg.GetBatchId())
		}
		expectMemoryCLIRequest(t, stub.requests, &pb.DeleteMemoryTreeRequest{Path: "count-mismatch", ExpectCount: &one})
		c.Len(stub.requests, 0, "no implicit listing, count acceptance, or retry")
	}

	out, _, err := execMemoryCLI("-j", "rm", "-r", "count-withheld", "--expect-count", "1")
	c.ErrorContains(err, "memory lifecycle conflict")
	c.True(connect.IsWireError(err))
	c.Eq(connect.CodeFailedPrecondition, connect.CodeOf(err))
	c.Eq(protocol.ErrMemoryLifecycleConflict, rpcreason.Reason(err))
	c.NotStrContains(err.Error(), "actual")
	c.Eq("", out, "no synthetic count or receipt on a wire refusal")
	expectMemoryCLIRequest(t, stub.requests, &pb.DeleteMemoryTreeRequest{Path: "count-withheld", ExpectCount: &one})
	c.Len(stub.requests, 0)
}

func TestMemoryLifecycleCLIReviewEscapesAndStagedReceipts(t *testing.T) {
	stub := setupMemoryLifecycleCLI(t, false)
	c := assert.NewAborting(t)
	out, stderr, err := execMemoryCLI("pending", "--page-token", "escaped", "--color", "never")
	c.NoError(err)
	c.Eq("", stderr)
	c.NotStrContains(out, "\x1b")
	c.NotStrContains(out, "\u202e")
	c.StrContains(out, strconv.Quote("user.auto-load."+memoryCLIEscapedName))
	c.StrContains(out, "no text change")
	c.StrContains(out, `Live:    "same\n\x1b[2K"`)
	c.StrContains(out, `Pending: "same\n\x1b[2K"`)
	c.StrContains(out, "Pending: (delete)")
	expectMemoryCLIRequest(t, stub.requests, &pb.ListPendingMemoriesRequest{PageToken: "escaped"})
	out, stderr, err = execMemoryCLI("trash", "--color", "never")
	c.NoError(err)
	c.Eq("", stderr)
	c.NotStrContains(out, "\x1b")
	c.NotStrContains(out, "\u202e")
	c.StrContains(out, strconv.Quote("user."+memoryCLIEscapedName))
	expectMemoryCLIRequest(t, stub.requests, &pb.ListMemoryTrashRequest{})
	out, stderr, err = execMemoryCLI("put", "user.auto-load.policy", "--body", "hi")
	c.NoError(err)
	c.Eq("", stderr)
	c.Eq(recall.PendingReviewReminder+"\n", out)
	expectMemoryCLIRequest(t, stub.requests, &pb.PutMemoryRequest{Path: "user.auto-load.policy", Body: "hi"})
	out, stderr, err = execMemoryCLI("delete", "user.auto-load.policy")
	c.NoError(err)
	c.Eq("", stderr)
	c.Eq(recall.PendingReviewReminder+"\n", out)
	expectMemoryCLIRequest(t, stub.requests, &pb.DeleteMemoryRequest{Path: "user.auto-load.policy"})
}

func TestMemoryLifecycleCLIAmbiguousMutation(t *testing.T) {
	c := assert.NewAborting(t)
	stub := setupMemoryLifecycleCLI(t, false)
	for _, tc := range []struct {
		id   string
		code connect.Code
	}{
		{"deadline", connect.CodeDeadlineExceeded},
		{"canceled", connect.CodeCanceled},
		{"internal", connect.CodeInternal},
		{"unknown", connect.CodeUnknown},
		{"unavailable", connect.CodeUnavailable},
	} {
		t.Run(tc.id, func(t *testing.T) {
			c := assert.NewAborting(t)
			out, _, err := execMemoryCLI("-j", "restore", tc.id)
			c.ErrorContains(err, "outcome is unknown")
			c.ErrorContains(err, "inspect current state")
			c.ErrorContains(err, "before retrying")
			c.ErrorContains(err, "fixture "+tc.id)
			c.Eq(tc.code, connect.CodeOf(err))
			c.True(connect.IsWireError(err), "must exercise a server-sent Connect error")
			c.Eq("", out, "RPC errors have no JSON receipt")
			expectMemoryCLIRequest(t, stub.requests, &pb.RestoreMemoryRequest{Target: &pb.RestoreMemoryRequest_Id{Id: tc.id}})
			c.Len(stub.requests, 0, "no automatic replay, refetch, or fallback")
		})
	}
	c.ErrorContains(memoryMutationRPCError(connect.NewError(connect.CodeUnavailable, errors.New("connection reset")), "fixture"), "inspect current state")
}

func TestMemoryCLISingleKeyMutationErrors(t *testing.T) {
	version := int64(2)
	for _, tc := range []struct {
		name, procedure string
		args            []string
		want            proto.Message
	}{
		{"put", rafikiv1connect.ControlPutMemoryProcedure, []string{"put", "user.key", "--body", "text"}, &pb.PutMemoryRequest{Path: "user.key", Body: "text"}},
		{"guarded_put", rafikiv1connect.ControlPutMemoryGuardedProcedure, []string{"put", "user.key", "--body", "text", "--expect-version", "2"}, &pb.PutMemoryRequest{Path: "user.key", Body: "text", ExpectVersion: &version}},
		{"single_delete", rafikiv1connect.ControlDeleteMemoryProcedure, []string{"delete", "user.key"}, &pb.DeleteMemoryRequest{Path: "user.key"}},
		{"edit", rafikiv1connect.ControlEditMemoryProcedure, []string{"edit", "user.key", "--old", "old", "--new", "new"}, &pb.EditMemoryRequest{Path: "user.key", OldString: "old", NewString: "new"}},
		{"move", rafikiv1connect.ControlMoveMemoryProcedure, []string{"mv", "user.key", "other.copy"}, &pb.MoveMemoryRequest{FromPath: "user.key", ToPath: "other.copy"}},
		{"copy", rafikiv1connect.ControlCopyMemoryProcedure, []string{"cp", "user.key", "other.copy"}, &pb.CopyMemoryRequest{FromPath: "user.key", ToPath: "other.copy"}},
		{"append", rafikiv1connect.ControlAppendMemoryProcedure, []string{"append", "user.key", "text"}, &pb.AppendMemoryRequest{Path: "user.key", Text: "text"}},
		{"verify", rafikiv1connect.ControlVerifyMemoryProcedure, []string{"verify", "user.key"}, &pb.VerifyMemoryRequest{Path: "user.key"}},
	} {
		for _, status := range []connect.Code{connect.CodeInternal, connect.CodeUnavailable, connect.CodeFailedPrecondition} {
			t.Run(tc.name+"/"+status.String(), func(t *testing.T) {
				c := assert.NewAborting(t)
				requests := make(chan proto.Message, 8)
				procedures := make(chan string, 8)
				wireErr := connect.NewError(status, errors.New("fixture "+status.String()))
				if status == connect.CodeFailedPrecondition {
					wireErr = rpcreason.Attach(wireErr, protocol.ErrMemoryPendingLocked)
				}
				inject := connect.UnaryInterceptorFunc(func(connect.UnaryFunc) connect.UnaryFunc {
					return func(_ context.Context, req connect.AnyRequest) (connect.AnyResponse, error) {
						procedures <- req.Spec().Procedure
						requests <- req.Any().(proto.Message)
						return nil, wireErr
					}
				})
				route, h := rafikiv1connect.NewControlHandler(rafikiv1connect.UnimplementedControlHandler{}, connect.WithInterceptors(inject))
				serveMemoryLifecycleCLI(t, route, h)
				out, _, err := execMemoryCLI(append([]string{"-j"}, tc.args...)...)
				c.ErrorContains(err, "fixture "+status.String())
				c.Eq(status, connect.CodeOf(err))
				c.True(connect.IsWireError(err), "must exercise a server-sent Connect error")
				if status == connect.CodeFailedPrecondition {
					c.Eq("failed_precondition: fixture failed_precondition", err.Error())
					c.Eq(protocol.ErrMemoryPendingLocked, rpcreason.Reason(err))
				} else {
					c.ErrorContains(err, "outcome is unknown")
					c.ErrorContains(err, "inspect current state")
					c.ErrorContains(err, "before retrying")
					c.ErrorContains(err, "'rafiki memory get'")
					if tc.name == "move" || tc.name == "copy" {
						c.ErrorContains(err, "both source and destination keys")
					}
				}
				c.Eq("", out, "no success JSON on RPC error")
				expectMemoryCLIRequest(t, requests, tc.want)
				c.Len(procedures, 1, "no replay, refetch or fallback")
				c.Eq(tc.procedure, <-procedures)
				c.Len(requests, 0)
			})
		}
	}
}

func TestMemoryLifecycleCLIPlain404IsNotAnAmbiguousWrite(t *testing.T) {
	c := assert.NewAborting(t)
	requests := make(chan string, 2)
	serveMemoryLifecycleCLI(t, "/rafiki.v1.Control/", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests <- r.URL.Path
		http.NotFound(w, r)
	}))
	out, stderr, err := execMemoryCLI("restore", "missing-route")
	c.ErrorContains(err, "upgrade the daemon")
	c.NotStrContains(err.Error(), "outcome is unknown")
	c.Eq(connect.CodeUnimplemented, connect.CodeOf(err))
	c.True(!connect.IsWireError(err), "old mux uses plain HTTP 404, not a Connect error")
	c.Eq("", out)
	c.Eq("", stderr)
	c.Len(requests, 1)
	c.Eq(rafikiv1connect.ControlRestoreMemoryProcedure, <-requests)
}

func TestMemoryCLIMutationNonWireErrors(t *testing.T) {
	for _, cmd := range []struct {
		name, procedure string
		args            []string
	}{
		{"put", rafikiv1connect.ControlPutMemoryProcedure, []string{"put", "user.key", "--body", "fixture-private-memory-body"}},
		{"restore", rafikiv1connect.ControlRestoreMemoryProcedure, []string{"restore", "fixture-id"}},
		{"mv", rafikiv1connect.ControlMoveMemoryProcedure, []string{"mv", "user.fixture-private-source", "other.fixture-private-destination"}},
		{"cp", rafikiv1connect.ControlCopyMemoryProcedure, []string{"cp", "user.fixture-private-source", "other.fixture-private-destination"}},
	} {
		for _, tc := range []struct {
			name      string
			httpCode  int // zero aborts after reading the request, without sending a response
			code      connect.Code
			uncertain bool
		}{
			{"plain_401", http.StatusUnauthorized, connect.CodeUnauthenticated, false},
			{"plain_403", http.StatusForbidden, connect.CodePermissionDenied, false},
			{"plain_400", http.StatusBadRequest, connect.CodeInternal, true},
			{"plain_503", http.StatusServiceUnavailable, connect.CodeUnavailable, true},
			{"dropped_response", 0, 0, true},
		} {
			t.Run(cmd.name+"/"+tc.name, func(t *testing.T) {
				c := assert.NewAborting(t)
				requests := make(chan string, 8)
				serveMemoryLifecycleCLI(t, "/rafiki.v1.Control/", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if _, err := io.Copy(io.Discard, r.Body); err != nil {
						t.Error(err)
					}
					requests <- r.URL.Path
					if tc.httpCode == 0 {
						panic(http.ErrAbortHandler)
					}
					http.Error(w, "fixture-private-http-body", tc.httpCode)
				}))
				out, stderr, err := execMemoryCLI(append([]string{"-j"}, cmd.args...)...)
				if tc.uncertain {
					c.ErrorContains(err, "outcome is unknown")
					c.ErrorContains(err, "before retrying")
					switch cmd.name {
					case "put":
						c.ErrorContains(err, "'rafiki memory get'")
					case "mv", "cp":
						c.ErrorContains(err, "'rafiki memory get'")
						c.ErrorContains(err, "both source and destination keys")
					}
				} else {
					c.ErrorContains(err, http.StatusText(tc.httpCode))
					c.NotStrContains(err.Error(), "outcome is unknown")
					c.NotStrContains(err.Error(), "inspect current state")
					c.NotStrContains(err.Error(), "rafiki memory get")
				}
				if tc.code != 0 {
					c.Eq(tc.code, connect.CodeOf(err))
				}
				if tc.httpCode == http.StatusUnauthorized {
					c.ErrorContains(err, "rafiki login")
				}
				c.True(!connect.IsWireError(err), "fixture must not send a Connect error")
				c.NotStrContains(err.Error(), "fixture-private-")
				c.NotStrContains(err.Error(), "rfk_tok")
				c.Eq("", out, "no JSON receipt on a transport error")
				c.Eq("", stderr, "Cobra returns the diagnostic without printing it")
				c.Len(requests, 1, "no replay, refetch, or fallback")
				c.Eq(cmd.procedure, <-requests)
			})
		}
	}
}

func TestMemoryCLIUsesFullKey(t *testing.T) {
	stub := setupMemoryLifecycleCLI(t, false)
	a := assert.NewAborting(t)
	const key = "projects.rafiki.gotchas.dial-timeout"
	_, _, err := execMemoryCLI("put", key, "--body", "fixture")
	a.NoError(err)
	expectMemoryCLIRequest(t, stub.requests, &pb.PutMemoryRequest{Path: key, Body: "fixture"})
	const legacy = "child.noncanonical.x"
	_, _, err = execMemoryCLI("delete", legacy)
	a.NoError(err)
	expectMemoryCLIRequest(t, stub.requests, &pb.DeleteMemoryRequest{Path: legacy})
}

func TestMemoryRestoreAsSendsFullPath(t *testing.T) {
	stub := setupMemoryLifecycleCLI(t, false)
	a := assert.NewAborting(t)
	path := "projects.rafiki.gotchas.dial-timeout"
	out, _, err := execMemoryCLI("restore", "one", "--as", path)
	a.NoError(err)
	a.StrContains(out, path)
	expectMemoryCLIRequest(t, stub.requests, &pb.RestoreMemoryRequest{
		Target: &pb.RestoreMemoryRequest_Id{Id: "one"}, RestoreAsPath: &path,
	})
	_, _, err = execMemoryCLI("restore", "one", "--as", "projects.rafiki")
	a.Error(err)
	a.Len(stub.requests, 0)
}

func TestMemoryPendingPrintsFullKeyNoSlash(t *testing.T) {
	stub := setupMemoryLifecycleCLI(t, false)
	a := assert.NewAborting(t)
	out, _, err := execMemoryCLI("pending", "--color", "never")
	a.NoError(err)
	a.StrContains(out, "user.auto-load.policy")
	a.NotStrContains(out, "/")
	expectMemoryCLIRequest(t, stub.requests, &pb.ListPendingMemoriesRequest{})
}
