// SPDX-License-Identifier: Apache-2.0

package main

import (
	"errors"
	"path/filepath"
	"testing"

	"connectrpc.com/connect"
	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/connectapi"
	pb "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/gen/rafiki/v1/rafikiv1connect"
	"go.graveland.dev/rafiki/pkg/projectctx"
	"go.graveland.dev/rafiki/pkg/recall"
	"go.graveland.dev/rafiki/pkg/server"
)

func TestRenderMemoryOwnerIsolationAndFactsFailure(t *testing.T) {
	ck := assert.NewAborting(t)
	pool := scratchPool(t)
	admin := insertOwnerUser(t, pool, "render-admin", true)
	other := insertOwnerUser(t, pool, "render-other", false)
	c := &Controller{recall: buildRecallRuntime(pool, nil, nil, nil, recallCaps{})}
	for _, row := range []struct{ owner, path, body string }{
		{admin, "user", "admin user hook\nfull body omitted"},
		{admin, "projects.zulu", "admin project hook"},
		{other, "user", "other user hook"},
		{other, "projects.alpha", "other project hook"},
		{other, "projects.foreign-only", "foreign only hook"},
	} {
		actor := recall.Actor{Kind: recall.ActorHuman, OwnerUserID: row.owner}
		_, err := c.recall.st.PutMemory(recall.WithActor(t.Context(), actor), row.owner, recall.Memory{Path: row.path + ".note", Body: row.body}, recall.PutOpts{})
		ck.NoError(err)
	}
	s := connectapi.NewServer(nil)
	s.SetRecallManager(connectRecall{c: c})
	facts := &pb.MemoryProjectFacts{Cwd: "/workspace", Remotes: []*pb.MemoryProjectRemote{
		{Url: "https://example.com/org/alpha"}, {Url: "https://example.com/org/zulu"},
	}}
	adminCtx := server.WithIdentity(t.Context(), &server.Identity{UserID: admin, IsAdmin: true, Via: server.ProvenanceUser})
	otherCtx := server.WithIdentity(t.Context(), &server.Identity{UserID: other, Via: server.ProvenanceUser})
	a, err := s.RenderMemory(adminCtx, connect.NewRequest(&pb.RenderMemoryRequest{Facts: facts}))
	ck.NoError(err)
	ck.Eq("zulu", a.Msg.GetProject(), "only admin's existing projects can break a remote tie")
	ck.StrContains(a.Msg.GetText(), "admin user hook")
	ck.StrContains(a.Msg.GetText(), "admin project hook")
	ck.StrContains(a.Msg.GetText(), "## Task ledgers")
	ck.NotStrContains(a.Msg.GetText(), "full body omitted")
	ck.NotStrContains(a.Msg.GetText(), "other user hook")
	ck.NotStrContains(a.Msg.GetText(), "foreign-only")
	b, err := s.RenderMemory(otherCtx, connect.NewRequest(&pb.RenderMemoryRequest{Facts: facts}))
	ck.NoError(err)
	ck.Eq("alpha", b.Msg.GetProject())
	ck.StrContains(b.Msg.GetText(), "other user hook")
	ck.StrContains(b.Msg.GetText(), "other project hook")
	ck.NotStrContains(b.Msg.GetText(), "admin user hook")

	for _, req := range []*pb.RenderMemoryRequest{
		{Facts: facts, FactsError: "executor timed out"},
		{Facts: &pb.MemoryProjectFacts{GitConfigProject: "zulu"}},
	} {
		want := req.GetFactsError()
		if want == "" {
			want = "no working directory"
		}
		fallback, err := s.RenderMemory(adminCtx, connect.NewRequest(req))
		ck.NoError(err)
		ck.Eq("", fallback.Msg.GetProject())
		ck.Eq("none", fallback.Msg.GetRule())
		ck.EqDeep([]string{"project lookup failed: " + want}, fallback.Msg.GetProblems())
		ck.StrContains(fallback.Msg.GetText(), "Project: none (user memories only).")
		ck.StrContains(fallback.Msg.GetText(), "project lookup failed: "+want)
		ck.StrContains(fallback.Msg.GetText(), "admin user hook")
		ck.NotStrContains(fallback.Msg.GetText(), "admin project hook")
		ck.NotStrContains(fallback.Msg.GetText(), "## Projects")
	}

	inherited := recall.ProjectMatch{Slug: "zulu", Rule: recall.RuleInherited}
	result, match, err := c.renderMemoryBlock(adminCtx, admin, projectctx.Facts{Cwd: "/other", GitConfigProject: "alpha"}, errors.New("facts unavailable"), &inherited, memoryRenderProfile{})
	ck.NoError(err)
	ck.EqDeep(inherited, match)
	ck.StrContains(result.Text, "admin project hook")
	ck.NotStrContains(result.Text, "## Projects")
	ck.NotStrContains(result.Text, "## Task ledgers")
}

func TestMemoryRenderUnwired(t *testing.T) {
	ck := assert.NewAborting(t)
	for _, c := range []*Controller{{}, {recall: &recallRuntime{}}} {
		result, match, err := c.renderMemoryBlock(t.Context(), "owner", projectctx.Facts{}, nil, nil, memoryRenderProfile{TopLevel: true, TaskTools: true})
		ck.NoError(err)
		ck.EqDeep(recall.RenderResult{}, result)
		ck.EqDeep(recall.ProjectMatch{}, match)
	}
}

func TestRenderMemoryRejectsChildCredentials(t *testing.T) {
	ck := assert.NewAborting(t)
	client := proxyFaceConnectRoute(t)
	for _, cred := range childCredentials() {
		req := connect.NewRequest(&pb.RenderMemoryRequest{})
		cred.set(req.Header())
		_, err := client.RenderMemory(t.Context(), req)
		ck.Eq(connect.CodePermissionDenied, connect.CodeOf(err), cred.name)
	}
}

func TestRenderMemoryRejectsAnonymousUDSWithoutOwner(t *testing.T) {
	ck := assert.NewAborting(t)
	pool := scratchPool(t)
	c := &Controller{recall: buildRecallRuntime(pool, nil, nil, nil, recallCaps{})}
	s := connectapi.NewServer(nil)
	s.SetRecallManager(connectRecall{c: c})

	sock := filepath.Join(shortTempDir(t), "s")
	ln, err := serveConnectUDS(t.Context(), s, nil, newStreamRegistry(), nil, sock, nil)
	ck.NoError(err)
	defer ln.Close()

	client := rafikiv1connect.NewControlClient(udsHTTPClient(sock), "http://connect.rafiki.invalid")
	resp, err := client.RenderMemory(t.Context(), connect.NewRequest(&pb.RenderMemoryRequest{
		Facts: &pb.MemoryProjectFacts{Cwd: "/workspace"},
	}))
	ck.Nil(resp)
	ck.Eq(connect.CodeInvalidArgument, connect.CodeOf(err))
	ck.ErrorContains(err, recall.ErrNoOwner.Error())
}
