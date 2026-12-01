// SPDX-License-Identifier: Apache-2.0

package connectapi

import (
	"context"
	"strings"
	"testing"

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
}

func (m *memoryRenderManager) RenderMemory(_ context.Context, f projectctx.Facts, err error) (recall.RenderResult, recall.ProjectMatch, error) {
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
