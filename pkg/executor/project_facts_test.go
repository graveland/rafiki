package executor

import (
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"connectrpc.com/connect"
	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/executorpb"
)

func TestProjectFactsReadsProvisionedWorkdir(t *testing.T) {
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
	resp, err := s.ProjectFacts(t.Context(), connect.NewRequest(&executorpb.ProjectFactsRequest{
		WorkspaceId: prov.Msg.GetWorkspaceId(),
	}))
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
}

func TestProjectFactsRejectsUnknownWorkspace(t *testing.T) {
	s := NewServer(Options{Root: t.TempDir(), NoLSP: true})
	defer func() { _ = s.Close() }()
	for _, id := range []string{"", "ws_nope"} {
		_, err := s.ProjectFacts(t.Context(), connect.NewRequest(&executorpb.ProjectFactsRequest{WorkspaceId: id}))
		assert.NewCollecting(t).Eq(connect.CodeNotFound, connect.CodeOf(err), "workspace id %q", id)
	}
}
