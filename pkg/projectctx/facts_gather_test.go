package projectctx

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/multigres/testkit/assert"
)

func isolateFactsGit(t *testing.T) {
	t.Helper()
	if _, err := exec.LookPath("git"); errors.Is(err, exec.ErrNotFound) {
		t.Skip("git not on PATH")
	} else {
		assert.NewCollecting(t).Require().NoError(err)
	}
	t.Setenv("GIT_CONFIG_GLOBAL", os.DevNull)
	t.Setenv("GIT_CONFIG_NOSYSTEM", "1")
}

func runFactsGit(t *testing.T, dir string, args ...string) {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), "git", append([]string{"-C", dir}, args...)...)
	out, err := cmd.CombinedOutput()
	assert.NewCollecting(t).Require().NoError(err, "git %v: %s", args, out)
}

func TestLoadFactsGit(t *testing.T) {
	isolateFactsGit(t)
	c := assert.NewCollecting(t)
	root := t.TempDir()
	gitRoot, err := filepath.EvalSymlinks(root)
	c.Require().NoError(err)
	runFactsGit(t, root, "init")
	runFactsGit(t, root, "remote", "add", "z-origin", "https://token:secret@example.org/org/repo.git")
	runFactsGit(t, root, "remote", "add", "a-mirror", "git@example.org:group/repo.git")
	runFactsGit(t, root, "config", "rafiki.project", "foo")

	cwd := filepath.Join(root, "sub")
	c.Require().NoError(os.Mkdir(cwd, 0o700))
	for path, text := range map[string]string{
		filepath.Join(cwd, "CLAUDE.md"):  "@other.md\n  rafiki-project: deep  \nrafiki-project: ignored\n",
		filepath.Join(cwd, "other.md"):   "rafiki-project: included\n",
		filepath.Join(cwd, "AGENTS.md"):  "rafiki-project: deep-agent\n",
		filepath.Join(root, "CLAUDE.md"): "rafiki-project: top\n",
		filepath.Join(root, "AGENTS.md"): "rafiki-project: top-agent\n",
	} {
		c.Require().NoError(os.WriteFile(path, []byte(text), 0o600))
	}
	got, err := LoadFacts(t.Context(), cwd)
	c.Require().NoError(err)
	c.EqDeep(Facts{
		Cwd: cwd, InGit: true, GitToplevel: gitRoot, MainCheckout: gitRoot, GitConfigProject: "foo",
		Remotes: []Remote{{"a-mirror", "git@example.org:group/repo.git"}, {"z-origin", "https://example.org/org/repo.git"}},
		Markers: []Marker{{cwd, "CLAUDE.md", "deep"}, {cwd, "AGENTS.md", "deep-agent"}, {gitRoot, "CLAUDE.md", "top"}, {gitRoot, "AGENTS.md", "top-agent"}},
	}, got)
	rootFacts, err := LoadFacts(t.Context(), root)
	c.Require().NoError(err)
	c.EqDeep([]Marker{{root, "CLAUDE.md", "top"}, {root, "AGENTS.md", "top-agent"}}, rootFacts.Markers)
}

func TestLoadFactsWorktree(t *testing.T) {
	isolateFactsGit(t)
	c := assert.NewCollecting(t)
	root := t.TempDir()
	runFactsGit(t, root, "init")
	runFactsGit(t, root, "-c", "user.name=Fixture", "-c", "user.email=fixture@example.org", "commit", "--no-gpg-sign", "--allow-empty", "-m", "initial")
	tree := filepath.Join(t.TempDir(), "linked")
	runFactsGit(t, root, "worktree", "add", "--detach", tree)
	main, err := LoadFacts(t.Context(), root)
	c.Require().NoError(err)
	linked, err := LoadFacts(t.Context(), tree)
	c.Require().NoError(err)
	linkedRoot, err := filepath.EvalSymlinks(tree)
	c.Require().NoError(err)
	c.True(linked.InGit)
	c.Eq(main.MainCheckout, linked.MainCheckout)
	c.Eq(linkedRoot, linked.GitToplevel)
	c.Eq("", linked.GitConfigProject)
	c.Eq(0, len(linked.Remotes))
}

func TestLoadFactsBare(t *testing.T) {
	isolateFactsGit(t)
	c := assert.NewCollecting(t)
	root := t.TempDir()
	runFactsGit(t, root, "init", "--bare")
	gitRoot, err := filepath.EvalSymlinks(root)
	c.Require().NoError(err)
	got, err := LoadFacts(t.Context(), root)
	c.Require().NoError(err)
	c.EqDeep(Facts{Cwd: root, InGit: true, MainCheckout: gitRoot}, got)
}

func TestLoadFactsNonGitAndInvalidCwd(t *testing.T) {
	isolateFactsGit(t)
	c := assert.NewCollecting(t)
	cwd := t.TempDir()
	file := filepath.Join(cwd, "AGENTS.md")
	c.Require().NoError(os.WriteFile(file, []byte("rafiki-project: standalone\n"), 0o600))
	got, err := LoadFacts(t.Context(), cwd)
	c.Require().NoError(err)
	c.EqDeep(Facts{Cwd: cwd, Markers: []Marker{{cwd, "AGENTS.md", "standalone"}}}, got)
	for _, invalid := range []string{".", file, filepath.Join(cwd, "absent")} {
		_, err := LoadFacts(t.Context(), invalid)
		c.True(err != nil, "accepted cwd %q", invalid)
	}
}

func TestLoadFactsRedactsRemoteUserinfo(t *testing.T) {
	c := assert.NewCollecting(t)
	for raw, want := range map[string]string{
		"https://token@example.org/group/repo":          "https://example.org/group/repo",
		"https://user:pa%2Fss@example.org:8443/g/r.git": "https://example.org:8443/g/r.git",
		"git@example.org:group/repo":                    "git@example.org:group/repo",
		"git:secret@example.org:group/repo":             "example.org:group/repo",
	} {
		c.Eq(want, redactRemoteUserinfo(raw))
	}
}

func TestLoadFactsCancellationIsNotNonGit(t *testing.T) {
	isolateFactsGit(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := LoadFacts(ctx, t.TempDir())
	assert.NewCollecting(t).ErrorIs(err, context.Canceled)
}
