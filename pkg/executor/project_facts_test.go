package executor

import (
	"bytes"
	"context"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/executorpb"
	"go.graveland.dev/rafiki/pkg/executorpb/executorpbconnect"
)

func TestProjectFactsReadsWorkdir(t *testing.T) {
	c := assert.NewCollecting(t)
	t.Setenv("GIT_CONFIG_GLOBAL", os.DevNull)
	t.Setenv("GIT_CONFIG_NOSYSTEM", "1")
	root, err := filepath.EvalSymlinks(t.TempDir())
	c.Require().NoError(err)
	repo := filepath.Join(root, "repo")
	workdir := filepath.Join(repo, "sub")
	c.Require().NoError(os.MkdirAll(workdir, 0o700))
	for _, args := range [][]string{
		{"init"},
		{"config", "rafiki.project", "configured"},
		{"remote", "add", "origin", "https://token:secret@example.org/org/repo.git?key=secret#secret"},
	} {
		cmd := exec.CommandContext(t.Context(), "git", args...)
		cmd.Dir = repo
		out, err := cmd.CombinedOutput()
		c.Require().NoError(err, "git fixture: %s", out)
	}
	c.Require().NoError(os.WriteFile(filepath.Join(workdir, "CLAUDE.md"), []byte("rafiki-project: marked\n"), 0o600))

	s := NewServer(Options{Root: root, NoLSP: true})
	defer func() { _ = s.Close() }()
	prov, err := s.Provision(t.Context(), connect.NewRequest(&executorpb.ProvisionRequest{
		ChildId: "c_test", Workdir: workdir,
	}))
	c.Require().NoError(err)
	for _, tc := range []struct {
		name string
		req  *executorpb.ProjectFactsRequest
	}{
		{"workspace handle", &executorpb.ProjectFactsRequest{WorkspaceId: prov.Msg.GetWorkspaceId()}},
		{"validated path", &executorpb.ProjectFactsRequest{Workdir: workdir}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewCollecting(t)
			resp, err := s.ProjectFacts(t.Context(), connect.NewRequest(tc.req))
			c.Require().NoError(err)
			msg := resp.Msg
			c.Eq(workdir, msg.GetCwd())
			c.True(msg.GetInGit())
			c.Eq(repo, msg.GetGitToplevel())
			c.Eq(repo, msg.GetMainCheckout())
			c.Eq("configured", msg.GetGitConfigProject())
			c.Require().Eq(1, len(msg.GetRemotes()))
			c.Eq("origin", msg.Remotes[0].GetName())
			c.Eq("https://example.org/org/repo.git", msg.Remotes[0].GetUrl())
			c.Require().Eq(1, len(msg.GetMarkers()))
			c.Eq(workdir, msg.Markers[0].GetDir())
			c.Eq("CLAUDE.md", msg.Markers[0].GetFile())
			c.Eq("marked", msg.Markers[0].GetSlug())
		})
	}
}

func TestProjectFactsRedactsNonDirectoryWorkdirError(t *testing.T) {
	c := assert.NewCollecting(t)
	root := t.TempDir()
	workdir := filepath.Join(root, "private-workdir")
	c.Require().NoError(os.Mkdir(workdir, 0o700))
	s := NewServer(Options{Root: root, NoLSP: true})
	defer func() { _ = s.Close() }()
	prov, err := s.Provision(t.Context(), connect.NewRequest(&executorpb.ProvisionRequest{
		ChildId: "c_test", Workdir: workdir,
	}))
	c.Require().NoError(err)

	// Provision validates the workdir, but it can be replaced before the lookup.
	c.Require().NoError(os.Remove(workdir))
	c.Require().NoError(os.WriteFile(workdir, nil, 0o600))

	var logs bytes.Buffer
	captureSlog(t, &logs)
	_, handler := executorpbconnect.NewExecutorServiceHandler(s, connect.WithInterceptors(NewRPCInterceptor()))
	httpServer := httptest.NewServer(handler)
	defer httpServer.Close()
	client := executorpbconnect.NewExecutorServiceClient(httpServer.Client(), httpServer.URL)
	_, err = client.ProjectFacts(t.Context(), connect.NewRequest(&executorpb.ProjectFactsRequest{
		WorkspaceId: prov.Msg.GetWorkspaceId(),
	}))
	httpServer.Close()

	c.Require().Eq(connect.CodeInternal, connect.CodeOf(err))
	c.False(strings.Contains(err.Error(), filepath.Base(workdir)), "RPC error must not disclose the workdir")
	entry := parseLogLine(t, logs.String())
	c.Eq(executorpbconnect.ExecutorServiceProjectFactsProcedure, entry["rpc"])
	c.Eq("internal", entry["code"])
	c.False(strings.Contains(logs.String(), filepath.Base(workdir)), "RPC log must not disclose the workdir")
}

func TestProjectFactsMapsContextErrors(t *testing.T) {
	c := assert.NewCollecting(t)
	s := NewServer(Options{Root: t.TempDir(), NoLSP: true})
	defer func() { _ = s.Close() }()
	prov, err := s.Provision(t.Context(), connect.NewRequest(&executorpb.ProvisionRequest{ChildId: "c_test"}))
	c.Require().NoError(err)
	req := connect.NewRequest(&executorpb.ProjectFactsRequest{WorkspaceId: prov.Msg.GetWorkspaceId()})

	// Call the handler directly so a transport cannot return its own context
	// error before the lookup runs. A past deadline needs no sleeps or test seam.
	t.Run("deadline", func(t *testing.T) {
		ctx, cancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
		defer cancel()
		_, err := s.ProjectFacts(ctx, req)
		assert.NewCollecting(t).Eq(connect.CodeDeadlineExceeded, connect.CodeOf(err))
	})
	t.Run("canceled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		_, err := s.ProjectFacts(ctx, req)
		assert.NewCollecting(t).Eq(connect.CodeCanceled, connect.CodeOf(err))
	})
}

func TestProjectFactsRejectsUnknownWorkspace(t *testing.T) {
	s := NewServer(Options{Root: t.TempDir(), NoLSP: true})
	defer func() { _ = s.Close() }()
	_, err := s.ProjectFacts(t.Context(), connect.NewRequest(&executorpb.ProjectFactsRequest{WorkspaceId: "ws_nope"}))
	assert.NewCollecting(t).Eq(connect.CodeNotFound, connect.CodeOf(err))
}

func TestProjectFactsRejectsInvalidWorkdirRequests(t *testing.T) {
	c := assert.NewAborting(t)
	root := t.TempDir()
	file := filepath.Join(root, "private-test-file")
	c.NoError(os.WriteFile(file, nil, 0o600))
	s := NewServer(Options{Root: root, NoLSP: true})
	defer func() { _ = s.Close() }()
	var logs bytes.Buffer
	captureSlog(t, &logs)
	_, handler := executorpbconnect.NewExecutorServiceHandler(s, connect.WithInterceptors(NewRPCInterceptor()))
	server := httptest.NewServer(handler)
	defer server.Close()
	client := executorpbconnect.NewExecutorServiceClient(server.Client(), server.URL)
	for _, tc := range []struct {
		name, id, dir, private string
	}{
		{"relative existing directory", "", ".", ""},
		{"missing directory", "", filepath.Join(root, "private-missing-dir"), "private-missing-dir"},
		{"not a directory", "", file, "private-test-file"},
		{"both", "ws_nope", root, ""},
		{"neither", "", "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewAborting(t)
			_, err := client.ProjectFacts(t.Context(), connect.NewRequest(&executorpb.ProjectFactsRequest{
				WorkspaceId: tc.id, Workdir: tc.dir,
			}))
			c.Eq(connect.CodeInvalidArgument, connect.CodeOf(err))
			if tc.private != "" {
				c.NotStrContains(err.Error(), tc.private)
			}
		})
	}
	server.Close()
	c.NotStrContains(logs.String(), "private-missing-dir")
	c.NotStrContains(logs.String(), "private-test-file")
}
