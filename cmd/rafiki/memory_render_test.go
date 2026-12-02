// SPDX-License-Identifier: Apache-2.0

package main

import (
	"strings"
	"testing"

	"connectrpc.com/connect"
	"github.com/multigres/testkit/assert"
	"google.golang.org/protobuf/proto"

	pb "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/paths"
)

func TestMemoryRenderCLIPreviewProfiles(t *testing.T) {
	c := assert.NewAborting(t)
	stub, dir := memoryRenderPromptFixtureWithReply(t, 5, func(*pb.RenderMemoryRequest) (*connect.Response[pb.RenderMemoryResponse], error) {
		return connect.NewResponse(&pb.RenderMemoryResponse{
			Text: " byte-exact\n", Stats: &pb.MemoryRenderStats{AutoLoadBudgetBytes: 32768, OmittedCount: 5},
			Candidates: []*pb.MemoryProjectCandidate{{Slug: "project", Rule: "mapping", Detail: "fixture"}},
			Entries:    []*pb.MemoryRenderEntry{{Path: "user.auto-load", Name: "entry", Section: "auto-load", Bytes: 15, Omitted: true}},
			Pending:    []*pb.PendingMemory{{Path: "user.auto-load", Name: "pending-only", Id: "proposal", PendingBody: "pending-metadata"}},
		}), nil
	})
	t.Setenv(paths.ExecutorName, "real-executor")
	child := pb.MemoryPreviewKind_MEMORY_PREVIEW_KIND_CHILD
	interactive := pb.MemoryPreviewKind_MEMORY_PREVIEW_KIND_INTERACTIVE
	for _, tc := range []struct {
		flags   []string
		profile *pb.MemoryPreviewProfile
		pending bool
		section string
	}{
		{nil, nil, false, "all"},
		{[]string{"--preview-child"}, &pb.MemoryPreviewProfile{Kind: child}, false, "all"},
		{[]string{"--preview-child", "--preview-tool="}, &pb.MemoryPreviewProfile{Kind: child, ToolSubset: &pb.MemoryPreviewToolSubset{}}, false, "all"},
		{[]string{"--preview-tool", "memory_get", "--preview-tool", "memory_put", "--include-pending", "--section", "auto-load", "--stats"}, &pb.MemoryPreviewProfile{Kind: interactive, ToolSubset: &pb.MemoryPreviewToolSubset{Names: []string{"memory_get", "memory_put"}}}, true, "auto-load"},
		{[]string{"--format", "prompt"}, nil, false, "all"},
	} {
		out, stderr, err := execMemoryCLI(append([]string{"render", "--cwd", dir}, tc.flags...)...)
		c.NoError(err)
		c.Eq("", stderr)
		var req *pb.RenderMemoryRequest
		select {
		case req = <-stub.requests:
		default:
			t.Fatal("missing render request")
		}
		c.Eq(tc.section, req.GetSection())
		c.Eq(tc.pending, req.GetIncludePending())
		c.Eq(dir, req.GetFacts().GetCwd())
		c.Eq("real-executor", req.GetFacts().GetMachineName())
		c.True(proto.Equal(tc.profile, req.GetPreviewProfile()))
		if tc.pending {
			c.True(strings.HasPrefix(out, " byte-exact\n"))
			c.StrContains(out, "Total omissions counted: 5 (more may exist)")
			c.StrContains(out, "Candidate: mapping project (fixture)")
			c.StrContains(out, "15 bytes (omitted)")
			c.StrContains(out, "pending-only")
		} else {
			c.Eq(" byte-exact\n", out)
		}
		c.NotStrContains(out, "pending-metadata")
	}
	for _, flag := range []string{"--stats=false", "--include-pending", "--preview-child=false", "--preview-tool="} {
		out, _, err := execMemoryCLI("render", "--format", "prompt", flag)
		c.ErrorContains(err, "cannot be used with --format prompt")
		c.Eq("", out)
	}
	c.Len(stub.requests, 0)
}

func TestMemoryRenderCLIAdvancedPreviewRefusesLegacyReceipt(t *testing.T) {
	c := assert.NewAborting(t)
	stub, dir := memoryRenderPromptFixture(t, 2)
	for _, flag := range []string{"--include-pending", "--preview-child"} {
		out, _, err := execMemoryCLI("render", "--cwd", dir, flag)
		c.ErrorContains(err, "did not acknowledge")
		c.Eq("", out)
	}
	c.Len(stub.requests, 2)
}
