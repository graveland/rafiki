package execpool

import (
	"context"
	"errors"
	"net/http/httptest"
	"strings"
	"testing"

	"connectrpc.com/connect"
	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/executorpb"
	"go.graveland.dev/rafiki/pkg/executorpb/executorpbconnect"
	"go.graveland.dev/rafiki/pkg/projectctx"
)

type projectFactsFixture struct {
	executorpbconnect.UnimplementedExecutorServiceHandler
}

func (projectFactsFixture) ProjectFacts(_ context.Context, req *connect.Request[executorpb.ProjectFactsRequest]) (*connect.Response[executorpb.ProjectFactsResponse], error) {
	workspaceID, workdir := req.Msg.GetWorkspaceId(), req.Msg.GetWorkdir()
	byWorkspace := workspaceID == "ws_test" && workdir == ""
	byWorkdir := workspaceID == "" && workdir == "/worktree/sub"
	if !byWorkspace && !byWorkdir {
		return nil, connect.NewError(connect.CodeNotFound, errors.New("unknown workspace"))
	}
	return connect.NewResponse(&executorpb.ProjectFactsResponse{
		Cwd: "/worktree/sub", InGit: true, GitToplevel: "/worktree",
		MainCheckout: "/main", GitConfigProject: "configured",
		Remotes: []*executorpb.ProjectRemote{
			{Name: "mirror", Url: "https://example.org/group/mirror.git"},
			{Name: "origin", Url: "https://example.org/group/repo.git"},
		},
		Markers: []*executorpb.ProjectMarker{
			{Dir: "/worktree/sub", File: "CLAUDE.md", Slug: "deep"},
			{Dir: "/worktree", File: "AGENTS.md", Slug: "root"},
		},
	}), nil
}

func TestProjectFactsClientRoundTrip(t *testing.T) {
	c := assert.NewCollecting(t)
	_, handler := executorpbconnect.NewExecutorServiceHandler(projectFactsFixture{})
	s := httptest.NewServer(handler)
	defer s.Close()
	client := &workspaceClient{
		executorClient: &executorClient{facts: newProjectFactsClient(s.Client(), s.URL)},
		workspaceID:    "ws_test",
	}

	got, err := client.ProjectFacts(t.Context())
	c.Require().NoError(err)
	c.EqDeep(projectctx.Facts{
		Cwd: "/worktree/sub", InGit: true, GitToplevel: "/worktree",
		MainCheckout: "/main", GitConfigProject: "configured",
		Remotes: []projectctx.Remote{
			{Name: "mirror", URL: "https://example.org/group/mirror.git"},
			{Name: "origin", URL: "https://example.org/group/repo.git"},
		},
		Markers: []projectctx.Marker{
			{Dir: "/worktree/sub", File: "CLAUDE.md", Slug: "deep"},
			{Dir: "/worktree", File: "AGENTS.md", Slug: "root"},
		},
	}, got)

	byWorkdir, err := client.ProjectFactsForWorkdir(t.Context(), "/worktree/sub")
	c.Require().NoError(err)
	c.EqDeep(got, byWorkdir)

	client.workspaceID = "ws_nope"
	got, err = client.ProjectFacts(t.Context())
	c.Eq(connect.CodeNotFound, connect.CodeOf(err))
	c.EqDeep(projectctx.Facts{}, got)
}

type fixedProjectFactsResponse struct {
	executorpbconnect.UnimplementedExecutorServiceHandler
	msg *executorpb.ProjectFactsResponse
}

func (f fixedProjectFactsResponse) ProjectFacts(context.Context, *connect.Request[executorpb.ProjectFactsRequest]) (*connect.Response[executorpb.ProjectFactsResponse], error) {
	return connect.NewResponse(f.msg), nil
}

func TestProjectFactsClientRejectsOversizedResponse(t *testing.T) {
	markers := make([]*executorpb.ProjectMarker, 10_000)
	for i := range markers {
		markers[i] = &executorpb.ProjectMarker{File: "CLAUDE.md"}
	}
	for _, tc := range []struct {
		name string
		code connect.Code
		msg  *executorpb.ProjectFactsResponse
	}{
		{"message bytes", connect.CodeResourceExhausted, &executorpb.ProjectFactsResponse{Cwd: "/private", GitConfigProject: strings.Repeat("private", 160_000)}},
		{"marker count", connect.CodeUnknown, &executorpb.ProjectFactsResponse{Cwd: "/private", Markers: markers}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ck := assert.NewAborting(t)
			_, handler := executorpbconnect.NewExecutorServiceHandler(fixedProjectFactsResponse{msg: tc.msg})
			srv := httptest.NewServer(handler)
			defer srv.Close()
			client := &executorClient{facts: newProjectFactsClient(srv.Client(), srv.URL)}
			got, err := client.ProjectFactsForWorkdir(t.Context(), "/worktree/sub")
			ck.True(err != nil)
			ck.Eq(tc.code, connect.CodeOf(err))
			ck.EqDeep(projectctx.Facts{}, got)
			ck.NotStrContains(err.Error(), "private")
		})
	}
}
