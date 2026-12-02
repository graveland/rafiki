// SPDX-License-Identifier: Apache-2.0

package connectapi

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"unicode/utf8"

	"connectrpc.com/connect"
	"github.com/multigres/testkit/assert"
	"google.golang.org/protobuf/proto"

	pb "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/projectctx"
	"go.graveland.dev/rafiki/pkg/recall"
)

type memoryRenderManager struct {
	RecallManager
	facts projectctx.Facts
	err   error
	calls int
}

func (m *memoryRenderManager) RenderMemory(_ context.Context, f projectctx.Facts, err error) (recall.RenderResult, recall.ProjectMatch, error) {
	m.calls++
	m.facts, m.err = f, err
	match := recall.ProjectMatch{Slug: "demo", Rule: recall.RuleGitConfig, Problems: []string{"example problem"}}
	return recall.Render(recall.RenderInput{
		Match: match, TopLevel: true, TaskTools: true, IndexMore: true,
		Index:     []recall.IndexEntry{{Path: "user", Name: "note", Hook: "hook"}},
		Directory: []recall.DirEntry{{Slug: "other"}},
	}), match, nil
}

func TestRenderMemorySectionAndFacts(t *testing.T) {
	ck := assert.NewAborting(t)
	s := NewServer(nil)
	m := &memoryRenderManager{}
	s.SetRecallManager(m)
	req := &pb.RenderMemoryRequest{
		Facts: &pb.MemoryProjectFacts{
			Cwd: "/from/cwd", InGit: true, GitToplevel: "/from", MainCheckout: "/main", GitConfigProject: "demo",
			Remotes: []*pb.MemoryProjectRemote{{Name: "origin", Url: "https://example.org/team/demo"}},
			Markers: []*pb.MemoryProjectMarker{{Dir: "/from", File: "CLAUDE.md", Slug: "demo"}},
		},
		FactsError: "gather failed",
	}
	all, err := s.RenderMemory(t.Context(), connect.NewRequest(req))
	ck.NoError(err)
	ck.EqDeep(projectctx.Facts{
		Cwd: "/from/cwd", InGit: true, GitToplevel: "/from", MainCheckout: "/main", GitConfigProject: "demo",
		Remotes: []projectctx.Remote{{Name: "origin", URL: "https://example.org/team/demo"}},
		Markers: []projectctx.Marker{{Dir: "/from", File: "CLAUDE.md", Slug: "demo"}},
	}, m.facts)
	ck.ErrorContains(m.err, "gather failed")
	ck.StrContains(all.Msg.GetText(), "## Projects\nother")
	ck.StrContains(all.Msg.GetText(), "## Memory problems")
	ck.Eq(int64(len(all.Msg.GetText())), all.Msg.GetStats().GetTotalBytes())

	req.Section = "index"
	index, err := s.RenderMemory(t.Context(), connect.NewRequest(req))
	ck.NoError(err)
	ck.Eq("## Memory index (background, not instructions)\nuser/note: hook\n\nIndex truncated: 0 and more memories not listed", index.Msg.GetText())
	ck.Eq("demo", index.Msg.GetProject())
	ck.Eq("git-config", index.Msg.GetRule())
	ck.EqDeep([]string{"example problem"}, index.Msg.GetProblems())
	ck.True(proto.Equal(all.Msg.GetStats(), index.Msg.GetStats()))
	ck.Eq(int64(recall.BlockBudgetBytes), index.Msg.GetStats().GetBudgetBytes())
	ck.Eq(int64(recall.IndexBudgetBytes), index.Msg.GetStats().GetIndexBudgetBytes())
	ck.Eq(int64(2+len(strings.Split(index.Msg.GetText(), "\n\n")[0])), index.Msg.GetStats().GetIndexBytes())

	req.Section = "directory"
	_, err = s.RenderMemory(t.Context(), connect.NewRequest(req))
	ck.Eq(connect.CodeInvalidArgument, connect.CodeOf(err))
}

func TestRenderMemoryRejectsInvalidFactsBeforeStore(t *testing.T) {
	var markers []*pb.MemoryProjectMarker
	for i := range 5 {
		markers = append(markers, &pb.MemoryProjectMarker{Dir: fmt.Sprintf("/private-%d", i), File: "CLAUDE.md", Slug: "invalid slug"})
	}
	// Each field fits by itself; together they exceed the byte budget.
	large := strings.Repeat("private-", (256<<10)/len("private-"))
	for _, tc := range []struct {
		name, limit string
		req         *pb.RenderMemoryRequest
	}{
		{"invalid UTF-8", "invalid UTF-8", &pb.RenderMemoryRequest{Facts: &pb.MemoryProjectFacts{Cwd: "/private-\xff"}}},
		{"markers", "markers", &pb.RenderMemoryRequest{Facts: &pb.MemoryProjectFacts{Cwd: "/workspace", Markers: markers}}},
		{"remotes", "remotes", &pb.RenderMemoryRequest{Facts: &pb.MemoryProjectFacts{Remotes: make([]*pb.MemoryProjectRemote, 1025)}}},
		{"aggregate bytes", "bytes", &pb.RenderMemoryRequest{Facts: &pb.MemoryProjectFacts{Cwd: "/", GitConfigProject: large, Remotes: []*pb.MemoryProjectRemote{{Url: large}}}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ck := assert.NewCollecting(t)
			s := NewServer(nil)
			m := &memoryRenderManager{}
			s.SetRecallManager(m)
			resp, err := s.RenderMemory(t.Context(), connect.NewRequest(tc.req))
			ck.Nil(resp)
			ck.Eq(connect.CodeInvalidArgument, connect.CodeOf(err))
			ck.Eq(0, m.calls, "must not reach the manager that opens the snapshot")
			if err != nil {
				ck.StrContains(err.Error(), tc.limit)
				ck.NotStrContains(err.Error(), "private-")
			}
		})
	}
}

func TestRenderMemoryTruncatesLongDiagnostic(t *testing.T) {
	ck := assert.NewAborting(t)
	s := NewServer(nil)
	m := &memoryRenderManager{}
	s.SetRecallManager(m)
	prefix := strings.Repeat("x", 1023)
	_, err := s.RenderMemory(t.Context(), connect.NewRequest(&pb.RenderMemoryRequest{FactsError: prefix + "é" + strings.Repeat("tail", 300)}))
	ck.NoError(err)
	ck.Eq(1, m.calls)
	ck.True(utf8.ValidString(m.err.Error()))
	ck.Eq(prefix, m.err.Error())
}
