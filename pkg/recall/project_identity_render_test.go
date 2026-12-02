// SPDX-License-Identifier: Apache-2.0

package recall

import (
	"strings"
	"testing"

	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/projectctx"
)

func TestProjectIdentityRulePriority(t *testing.T) {
	ck := assert.NewAborting(t)
	const remote = "ssh://alice:secret@example.org:2222/Team/Sub/Repo.git"
	f := projectctx.Facts{Cwd: "/native/project/sub", MachineName: "actual-host", GitConfigProject: "config", InGit: true, MainCheckout: "/clone/Main", Remotes: []projectctx.Remote{{URL: remote}, {URL: "git@example.org:org/other.git"}}, Markers: []projectctx.Marker{{Dir: "/native/project", File: "CLAUDE.md", Slug: "outer"}, {Dir: "/native/project/sub", File: "AGENTS.md", Slug: "agents"}, {Dir: "/native/project/sub", File: "CLAUDE.md", Slug: "inner"}}}
	identities := []ProjectIdentity{
		{Slug: "near-but-not-boundary", Dirs: []string{"*:/native/project/su"}},
		{Slug: "short", Dirs: []string{"actual-host:/native"}},
		{Slug: "wildcard", Dirs: []string{"*:/native/project"}},
		{Slug: "machine", Dirs: []string{"actual-host:/native/project"}},
		{Slug: "linked-z", Remotes: []string{"team/sub/repo"}},
		{Slug: "linked-a", Remotes: []string{"org/other"}},
	}
	existing := map[string]bool{"repo": true}
	m, candidates := ResolveProjectIdentity(f, existing, identities)
	ck.Eq(RuleGitConfig, m.Rule)
	ck.Eq("machine", candidates[1].Slug)
	ck.Eq("inner", candidates[2].Slug)
	ck.Eq("linked-a", candidates[3].Slug)
	ck.Eq("repo", candidates[4].Slug)
	ck.Eq("", candidates[5].Slug)
	ck.NotStrContains(strings.Join(m.Problems, "\n"), "secret")
	ck.Eq("team/sub/repo", candidates[4].Detail)
	ck.True(len(m.Problems) > 0)
	f.GitConfigProject = ""
	f.MachineName = ""
	m, _ = ResolveProjectIdentity(f, existing, identities)
	ck.Eq("wildcard", m.Slug)
	f.Cwd = "/native/project-neighbor"
	m, _ = ResolveProjectIdentity(f, existing, identities)
	ck.Eq(RuleMarker, m.Rule)
	f.Markers = nil
	m, _ = ResolveProjectIdentity(f, existing, identities)
	ck.Eq(RuleLinkedRemote, m.Rule)
	for _, raw := range []string{"file:/tmp/foo.git", "C:/temp/repo.git", "host:path?credential", "host:/a/../repo"} {
		_, ok := CanonicalRemoteKey(raw)
		ck.False(ok)
	}
}

func TestProjectIdentityPrecedenceIsNotAProblem(t *testing.T) {
	ck := assert.NewAborting(t)
	f := projectctx.Facts{Cwd: "/top/nested", MachineName: "native", GitConfigProject: "explicit", Remotes: []projectctx.Remote{{URL: "git@example.com:org/heuristic"}}}
	ids := []ProjectIdentity{{Slug: "outer", Dirs: []string{"native:/top"}}, {Slug: "wild", Dirs: []string{"*:/top/nested"}}, {Slug: "inner", Dirs: []string{"native:/top/nested"}}}
	m, candidates := ResolveProjectIdentity(f, nil, ids)
	ck.Eq("explicit", m.Slug)
	ck.Empty(m.Problems)
	ck.Eq("heuristic", candidates[4].Slug)
	ck.Eq("", candidates[5].Slug)
	f.GitConfigProject = ""
	m, _ = ResolveProjectIdentity(f, nil, ids)
	ck.Eq("inner", m.Slug)
	ck.Empty(m.Problems)
	m, _ = ResolveProjectIdentity(f, nil, append(ids, ProjectIdentity{Slug: "equal-rank", Dirs: []string{"native:/top/nested"}}))
	ck.Eq("equal-rank", m.Slug)
	ck.Eq(1, len(m.Problems))
	ck.StrContains(m.Problems[0], "dir-mapping matches different projects")
}
