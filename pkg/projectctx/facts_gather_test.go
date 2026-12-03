package projectctx

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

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
		c.Eq(want, sanitizeRemoteURL(raw))
	}
}

func TestLoadFactsCancellationIsNotNonGit(t *testing.T) {
	isolateFactsGit(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := LoadFacts(ctx, t.TempDir())
	assert.NewCollecting(t).ErrorIs(err, context.Canceled)
}

func TestLoadFactsCancellationBoundsInheritedGitPipes(t *testing.T) {
	ck := assert.NewAborting(t)
	dir := t.TempDir()
	pidFile := filepath.Join(dir, "descendant-pid")
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("FACTS_TEST_PID_FILE", pidFile)
	ck.NoError(os.WriteFile(filepath.Join(dir, "git"), []byte(`#!/bin/sh
/bin/sleep 10 &
printf '%s\n' "$!" > "$FACTS_TEST_PID_FILE"
wait
`), 0700))
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := LoadFacts(ctx, dir)
		done <- err
	}()
	var pid int
	assert.Eventually(t, 3*time.Second, "git descendant to inherit the pipes", func() error {
		data, err := os.ReadFile(pidFile)
		if err != nil {
			return err
		}
		pid, err = strconv.Atoi(strings.TrimSpace(string(data)))
		return err
	})
	ck.True(pid > 0)
	t.Cleanup(func() { _ = syscall.Kill(pid, syscall.SIGKILL) })
	cancel()
	select {
	case err := <-done:
		ck.True(errors.Is(err, context.Canceled), "lookup returned %v", err)
	case <-time.After(3 * time.Second):
		t.Fatal("cancelled git lookup is still waiting for inherited pipes")
	}
}

func TestLoadFactsBoundsMarkerInputs(t *testing.T) {
	isolateFactsGit(t)
	for _, tc := range []struct {
		name   string
		create func(string) error
		want   string
	}{
		{"fifo", func(path string) error { return syscall.Mkfifo(path, 0o600) }, ""},
		{"device symlink", func(path string) error { return os.Symlink(os.DevNull, path) }, ""},
		{"marker past cap", func(path string) error {
			return os.WriteFile(path, []byte(strings.Repeat("x", 64<<10)+"\nrafiki-project: outside\n"), 0o600)
		}, ""},
		{"early marker in oversized file", func(path string) error {
			return os.WriteFile(path, []byte("rafiki-project: early\n"+strings.Repeat("x", 65<<10)), 0o600)
		}, "early"},
		{"partial marker at cap", func(path string) error {
			marker := "rafiki-project: truncated"
			return os.WriteFile(path, []byte(strings.Repeat("x", (64<<10)-len(marker)-1)+"\n"+marker+"-suffix\n"), 0o600)
		}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewAborting(t)
			dir := t.TempDir()
			marker := filepath.Join(dir, "CLAUDE.md")
			c.NoError(tc.create(marker))
			if tc.name == "device symlink" {
				info, err := os.Stat(marker)
				c.NoError(err)
				c.True(info.Mode()&os.ModeDevice != 0)
				// An empty slice would mean the device was opened and read to EOF.
				data, err := readMarkerFile(t.Context(), marker)
				c.NoError(err)
				c.True(data == nil, "nonregular marker was read")
			}
			c.NoError(os.WriteFile(filepath.Join(dir, "AGENTS.md"), []byte("rafiki-project: ordinary\n"), 0o600))
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			type result struct {
				facts Facts
				err   error
			}
			done := make(chan result, 1)
			go func() { facts, err := LoadFacts(ctx, dir); done <- result{facts, err} }()
			select {
			case got := <-done:
				c.NoError(got.err)
				var want []Marker
				if tc.want != "" {
					want = append(want, Marker{dir, "CLAUDE.md", tc.want})
				}
				want = append(want, Marker{dir, "AGENTS.md", "ordinary"})
				c.EqDeep(want, got.facts.Markers)
			case <-ctx.Done():
				t.Fatal("marker lookup did not return promptly")
			}
		})
	}
}

func TestLoadFactsIgnoresInheritedRepository(t *testing.T) {
	isolateFactsGit(t)
	c := assert.NewAborting(t)
	cwd, other := t.TempDir(), t.TempDir()
	runFactsGit(t, cwd, "init")
	runFactsGit(t, cwd, "config", "rafiki.project", "expected")
	runFactsGit(t, other, "init")
	runFactsGit(t, other, "config", "rafiki.project", "wrong")
	top, err := filepath.EvalSymlinks(cwd)
	c.NoError(err)
	for key, value := range map[string]string{"GIT_DIR": filepath.Join(other, ".git"), "GIT_COMMON_DIR": filepath.Join(other, ".git"), "GIT_WORK_TREE": other} {
		t.Run(key, func(t *testing.T) {
			c := assert.NewAborting(t)
			t.Setenv(key, value)
			got, err := LoadFacts(t.Context(), cwd)
			c.NoError(err)
			c.True(got.InGit)
			c.Eq(top, got.GitToplevel)
			c.Eq(top, got.MainCheckout)
			c.Eq("expected", got.GitConfigProject)
		})
	}
}

func TestFactsGitEnvDropsIndexedConfigEntries(t *testing.T) {
	c := assert.NewAborting(t)
	// Indexed entries must not be inherited even when COUNT is absent.
	c.True(skipFactsGitEnv("GIT_CONFIG_KEY_7=rafiki.project"))
	c.True(skipFactsGitEnv("GIT_CONFIG_VALUE_7=injected"))
	c.False(skipFactsGitEnv("GIT_CONFIG_GLOBAL=/etc/example"))
	c.False(skipFactsGitEnv("GIT_CONFIG_NOSYSTEM=1"))
}

func TestLoadFactsIgnoresInheritedConfigAndDiscoveryOverrides(t *testing.T) {
	isolateFactsGit(t)
	c := assert.NewAborting(t)
	root := t.TempDir()
	cwd := filepath.Join(root, "nested")
	c.NoError(os.Mkdir(cwd, 0o700))
	top, err := filepath.EvalSymlinks(root)
	c.NoError(err)
	runFactsGit(t, root, "init")
	runFactsGit(t, root, "config", "rafiki.project", "from-repo")
	runFactsGit(t, root, "config", "remote.origin.url", "https://host.example/repo/origin.git")
	// Normal config files, including an explicitly selected global config,
	// still contribute values. Only inherited command-level overrides are removed.
	global := filepath.Join(t.TempDir(), "gitconfig")
	t.Setenv("GIT_CONFIG_GLOBAL", global)
	runFactsGit(t, root, "config", "--global", "remote.global.url", "https://host.example/repo/global.git")
	for _, tc := range []struct {
		name string
		env  map[string]string
	}{
		{"parameters", map[string]string{"GIT_CONFIG_PARAMETERS": "'rafiki.project'='injected' 'remote.injected.url'='https://host.example/foreign.git'"}},
		{"indexed", map[string]string{
			"GIT_CONFIG_COUNT": "2", "GIT_CONFIG_KEY_0": "rafiki.project", "GIT_CONFIG_VALUE_0": "injected",
			"GIT_CONFIG_KEY_1": "remote.injected.url", "GIT_CONFIG_VALUE_1": "https://host.example/foreign.git",
		}},
		{"ceiling", map[string]string{"GIT_CEILING_DIRECTORIES": top}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for key, value := range tc.env {
				t.Setenv(key, value)
			}
			c := assert.NewAborting(t)
			got, err := LoadFacts(t.Context(), cwd)
			c.NoError(err)
			c.True(got.InGit)
			c.Eq(top, got.GitToplevel)
			c.Eq("from-repo", got.GitConfigProject)
			c.EqDeep([]Remote{{"global", "https://host.example/repo/global.git"}, {"origin", "https://host.example/repo/origin.git"}}, got.Remotes)
		})
	}
}

func TestLoadFactsOmitsAmbiguousRemoteCredentials(t *testing.T) {
	isolateFactsGit(t)
	c := assert.NewAborting(t)
	cwd := t.TempDir()
	runFactsGit(t, cwd, "init")
	for key, value := range map[string]string{
		"slash":     "https://user:fake-secret/hidden@host.example/group/repo.git",
		"scp-slash": "user:fake-secret/hidden@host.example:group/repo.git",
		"scp-at":    "user:fake-secret@hidden@host.example:group/repo.git",
		"query":     "https://user:fake-secret?hidden@host.example/group/repo.git",
		"fragment":  "ssh://user:fake-secret#hidden@host.example/group/repo.git",
		"valid":     "ssh://user:fake-secret%2Fstuff@host.example:2222/group/repo.git?token=query-sensitive#fragment-sensitive",
		"scp":       "git@host.example:group/repo.git",
		"scp-query": "git@host.example:group/repo.git?token=query-sensitive",
		"scp-frag":  "git@host.example:group/repo.git#fragment-sensitive",
		"plain":     "https://host.example/group/repo.git?ref=main",
		"signed":    "https://host.example/group/repo%3F%23.git?private_token=query-sensitive",
		"anchor":    "https://host.example/group/repo.git#fragment-sensitive",
	} {
		runFactsGit(t, cwd, "config", "remote."+key+".url", value)
	}
	got, err := LoadFacts(t.Context(), cwd)
	c.NoError(err)
	for _, remote := range got.Remotes {
		c.NotStrContains(remote.URL, "fake-secret")
		c.NotStrContains(remote.URL, "query-sensitive")
		c.NotStrContains(remote.URL, "fragment-sensitive")
	}
	c.EqDeep([]Remote{
		{}, // all rejected network remotes collapse to one redacted record
		{"anchor", "https://host.example/group/repo.git"},
		{"plain", "https://host.example/group/repo.git"},
		{"scp", "git@host.example:group/repo.git"},
		{"scp-at", "host.example:group/repo.git"},
		{"signed", "https://host.example/group/repo%3F%23.git"},
		{"valid", "ssh://host.example:2222/group/repo.git"},
	}, got.Remotes)
}

func TestReadMarkerFileHonorsCancellation(t *testing.T) {
	c := assert.NewAborting(t)
	path := filepath.Join(t.TempDir(), "CLAUDE.md")
	c.NoError(os.WriteFile(path, []byte("rafiki-project: ignored\n"), 0o600))
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := readMarkerFile(ctx, path)
	c.ErrorIs(err, context.Canceled)
}

func TestLoadFactsRejectsAndReapsOversizedGit(t *testing.T) {
	for _, stream := range []string{"stdout", "stderr"} {
		t.Run(stream, func(t *testing.T) {
			isolateFactsGit(t)
			ck := assert.NewAborting(t)
			cwd, bin := t.TempDir(), t.TempDir()
			runFactsGit(t, cwd, "init")
			runFactsGit(t, cwd, "config", "rafiki.project", "normal")

			pidFile := filepath.Join(bin, "git.pid")
			payload := filepath.Join(bin, "payload")
			ck.NoError(os.WriteFile(payload, []byte(strings.Repeat("dummy-secret", 10_000)+"\n"), 0600))
			t.Setenv("FACTS_TEST_PID_FILE", pidFile)
			t.Setenv("FACTS_TEST_PAYLOAD", payload)
			t.Setenv("FACTS_TEST_STREAM", stream)
			path := os.Getenv("PATH")
			t.Setenv("PATH", bin+string(os.PathListSeparator)+path)
			ck.NoError(os.WriteFile(filepath.Join(bin, "git"), []byte(`#!/bin/sh
printf '%s\n' "$$" > "$FACTS_TEST_PID_FILE"
IFS= read -r payload < "$FACTS_TEST_PAYLOAD"
if [ "$FACTS_TEST_STREAM" = stderr ]; then
    printf '%s' "$payload" >&2
else
    printf '%s' "$payload"
fi
# Stay alive after writing, without spawning a second process.
exec /bin/sleep 30
`), 0700))

			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			facts, err := LoadFacts(ctx, cwd)
			pidText, pidErr := os.ReadFile(pidFile)
			ck.NoError(pidErr)
			pid, pidErr := strconv.Atoi(strings.TrimSpace(string(pidText)))
			ck.NoError(pidErr)
			ck.True(pid > 0)
			aliveErr := syscall.Kill(pid, 0)
			if aliveErr == nil {
				t.Cleanup(func() { _ = syscall.Kill(pid, syscall.SIGKILL) })
			}
			ck.ErrorContains(err, "git output exceeds project facts limit")
			ck.NotStrContains(err.Error(), "dummy-secret")
			ck.NoError(ctx.Err(), "overflow must stop git before the deadline")
			ck.ErrorIs(aliveErr, syscall.ESRCH, "git remained live or unreaped")
			ck.EqDeep(Facts{}, facts)

			t.Setenv("PATH", path)
			facts, err = LoadFacts(t.Context(), cwd)
			ck.NoError(err)
			ck.Eq("normal", facts.GitConfigProject)
		})
	}
}
