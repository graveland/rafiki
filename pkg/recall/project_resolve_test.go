package recall

import (
	"strings"
	"testing"

	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/projectctx"
)

func TestCanonicalRemoteKey(t *testing.T) {
	for _, tc := range []struct {
		name, remote string
		want         []string
	}{
		{"ssh", "ssh://user@example.org:2222/Team/Repo.git", []string{"team", "repo"}},
		{"scp", "git@example.org:Team/Repo.git", []string{"team", "repo"}},
		{"scp-no-user", "example.org:Team/Repo.git", []string{"team", "repo"}},
		{"https-credentials", "HTTPS://user:secret@example.org:8443/Team/Repo.git/", []string{"team", "repo"}},
		{"nested", "git://example.org//Group/Sub//Repo.git", []string{"group", "sub", "repo"}},
		{"http", "http://example.org/Repo", []string{"repo"}},
		{"file", "file:///tmp/repo.git", nil},
		{"absolute", "/tmp/repo.git", nil},
		{"dot-relative", "./tmp/repo.git", nil},
		{"home-relative", "~/tmp/repo.git", nil},
		{"relative", "tmp/repo.git", nil},
		{"empty-path", "ssh://example.org/", nil},
		{"unknown-scheme", "ftp://example.org/repo.git", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewCollecting(t)
			got, ok := CanonicalRemoteKey(tc.remote)
			c.Eq(tc.want != nil, ok)
			c.EqDeep(tc.want, got)
		})
	}
}

func TestProjectSlugs(t *testing.T) {
	c := assert.NewCollecting(t)
	for input, want := range map[string]string{
		"": "", "Foo.JS": "foo-js", "A_é B": "a_---b", "Auto-Load": "auto-load-repo",
		strings.Repeat("A", 260): strings.Repeat("a", 256),
	} {
		c.Eq(want, SlugFromName(input))
	}
	for _, bad := range []string{"", "auto-load", "foo.js", strings.Repeat("a", 257)} {
		c.ErrorIs(ValidSlug(bad), ErrInvalidPath)
	}
	c.NoError(ValidSlug("Foo_2-js"))
}

func TestSlugSharedIsOrdinary(t *testing.T) {
	c := assert.NewAborting(t)
	c.Eq("shared", SlugFromName("shared"))
	c.NoError(ValidSlug("shared"))
	c.Eq("auto-load-repo", SlugFromName("auto-load"))
	c.ErrorIs(ValidSlug("auto-load"), ErrInvalidPath)
}

func TestResolveProject(t *testing.T) {
	deep := projectctx.Marker{Dir: "/root/sub", File: "CLAUDE.md", Slug: "deeper"}
	root := projectctx.Marker{Dir: "/root", File: "CLAUDE.md", Slug: "root"}
	agent := projectctx.Marker{Dir: "/root", File: "AGENTS.md", Slug: "agent"}
	invalid := projectctx.Marker{Dir: deep.Dir, File: deep.File, Slug: "bad.slug"}
	api := projectctx.Remote{Name: "origin", URL: "git@example.org:org/api.git"}
	mirror := projectctx.Remote{Name: "mirror", URL: "https://example.org/org/api-mirror.git"}
	conflict := "remotes name different repositories (api, api-mirror); using "
	for _, tc := range []struct {
		name     string
		facts    projectctx.Facts
		existing map[string]bool
		want     ProjectMatch
	}{
		{"config wins", projectctx.Facts{GitConfigProject: "configured", Markers: []projectctx.Marker{root}}, nil,
			ProjectMatch{"configured", RuleGitConfig, "git config rafiki.project", nil}},
		{"invalid config falls through", projectctx.Facts{GitConfigProject: "auto-load", Markers: []projectctx.Marker{root}}, nil,
			ProjectMatch{"root", RuleMarker, "CLAUDE.md in /root", []string{`invalid project slug "auto-load" in git config rafiki.project`}}},
		{"deep marker wins", projectctx.Facts{Markers: []projectctx.Marker{deep, root}, Remotes: []projectctx.Remote{api}}, nil,
			ProjectMatch{"deeper", RuleMarker, "CLAUDE.md in /root/sub", nil}},
		{"claude wins conflict", projectctx.Facts{Markers: []projectctx.Marker{agent, root}}, nil,
			ProjectMatch{"root", RuleMarker, "CLAUDE.md in /root", []string{"CLAUDE.md and AGENTS.md in /root name different projects (root, agent); using CLAUDE.md"}}},
		{"invalid marker falls through", projectctx.Facts{Markers: []projectctx.Marker{invalid, root}}, nil,
			ProjectMatch{"root", RuleMarker, "CLAUDE.md in /root", []string{`invalid project slug "bad.slug" in CLAUDE.md in /root/sub`}}},
		{"remote names agree", projectctx.Facts{Remotes: []projectctx.Remote{
			{Name: "z-last", URL: "git@example.org:brent/x"}, {Name: "a-first", URL: "https://user:secret@example.org/org/x"},
		}}, nil, ProjectMatch{"x", RuleRepoName, "org/x", nil}},
		{"prefer existing remote candidate", projectctx.Facts{Remotes: []projectctx.Remote{mirror, api}}, map[string]bool{"api-mirror": true},
			ProjectMatch{"api-mirror", RuleRepoName, "org/api-mirror", []string{conflict + "api-mirror"}}},
		{"choose lowest remote candidate", projectctx.Facts{Remotes: []projectctx.Remote{mirror, api}}, nil,
			ProjectMatch{"api", RuleRepoName, "org/api", []string{conflict + "api"}}},
		{"worktree basename", projectctx.Facts{InGit: true, GitToplevel: "/slot-2", MainCheckout: "/Checkout"}, nil,
			ProjectMatch{"checkout", RuleBasename, "/Checkout", nil}},
		{"cwd basename", projectctx.Facts{Cwd: "/some/Working.Dir"}, nil,
			ProjectMatch{"working-dir", RuleBasename, "/some/Working.Dir", nil}},
		{"shared derived slug", projectctx.Facts{Remotes: []projectctx.Remote{{Name: "origin", URL: "https://example.org/org/shared.git"}}}, nil,
			ProjectMatch{"shared", RuleRepoName, "org/shared", nil}},
		{"no match at root", projectctx.Facts{Cwd: "/"}, nil,
			ProjectMatch{Rule: RuleNone, Problems: []string{"no project could be derived from /"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.NewCollecting(t).EqDeep(tc.want, ResolveProject(tc.facts, tc.existing))
		})
	}
}

func TestResolveProjectBoundsProblems(t *testing.T) {
	c := assert.NewCollecting(t)
	f := projectctx.Facts{Cwd: "/repo", GitConfigProject: strings.Repeat("!", 310)}
	for i := range 10 {
		f.Markers = append(f.Markers, projectctx.Marker{Dir: "/repo/" + string(rune('a'+i)), File: "AGENTS.md", Slug: "!"})
	}
	got := ResolveProject(f, nil)
	c.Eq(RuleBasename, got.Rule)
	c.Eq(8, len(got.Problems))
	c.Eq(300, len(got.Problems[0]))
	c.Eq(`invalid project slug "!" in AGENTS.md in /repo/a`, got.Problems[1])
	c.Eq(`invalid project slug "!" in AGENTS.md in /repo/g`, got.Problems[7])
}

func TestResolveMarkerInterleavedDirectories(t *testing.T) {
	ck := assert.NewAborting(t)
	first := projectctx.Marker{Dir: "/first", File: "AGENTS.md", Slug: "agents"}
	second := projectctx.Marker{Dir: "/second", File: "CLAUDE.md", Slug: "fallback"}
	// The first unlike-file sibling is selected; neither kind of duplicate
	// changes it. The interleaved /second must not reorder /first.
	markers := []projectctx.Marker{first, second,
		{Dir: first.Dir, File: first.File, Slug: "ignored-agents"},
		{Dir: first.Dir, File: "CLAUDE.md", Slug: "winner"},
		{Dir: first.Dir, File: "CLAUDE.md", Slug: "ignored-claude"},
	}
	facts := projectctx.Facts{Markers: markers}
	ck.EqDeep(ProjectMatch{"winner", RuleMarker, "CLAUDE.md in /first", []string{
		"CLAUDE.md and AGENTS.md in /first name different projects (winner, agents); using CLAUDE.md",
	}}, ResolveProject(facts, nil))
	markers[3].Slug = "bad.slug"
	ck.EqDeep(ProjectMatch{"fallback", RuleMarker, "CLAUDE.md in /second", []string{
		"CLAUDE.md and AGENTS.md in /first name different projects (bad.slug, agents); using CLAUDE.md",
		`invalid project slug "bad.slug" in CLAUDE.md in /first`,
	}}, ResolveProject(facts, nil))
}
