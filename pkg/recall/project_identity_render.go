// SPDX-License-Identifier: Apache-2.0

package recall

import (
	"cmp"
	"path/filepath"
	"slices"
	"strings"

	"go.graveland.dev/rafiki/pkg/projectctx"
)

// ProjectCandidate records the safe evidence for one resolution rule, whether or not it won.
type ProjectCandidate struct {
	Rule         ProjectRule
	Slug, Detail string
}

// MalformedRemoteProblem is safe to render and log without any remote metadata.
const MalformedRemoteProblem = "ignored malformed Git remote configuration"

// ResolveProjectIdentity gathers evidence for all rules before choosing the first winner.
func ResolveProjectIdentity(f projectctx.Facts, existing map[string]bool, identities []ProjectIdentity) (ProjectMatch, []ProjectCandidate) {
	m := ProjectMatch{Rule: RuleNone}
	dirs := []ProjectCandidate{}
	links := []ProjectCandidate{}
	keys := make(map[string]bool, len(f.Remotes))
	validRemotes := make([]repoRemote, 0, len(f.Remotes))
	malformed := false
	for _, r := range f.Remotes {
		parts, bad := projectctx.RemoteKey(r)
		malformed = malformed || bad
		if len(parts) != 0 {
			key := strings.Join(parts, "/")
			keys[key] = true
			validRemotes = append(validRemotes, repoRemote{r.Name, key, SlugFromName(parts[len(parts)-1])})
		}
	}
	if malformed {
		m.addProblem(MalformedRemoteProblem)
	}
	cwd := filepath.Clean(f.Cwd)
	for _, raw := range identities {
		id, err := NormalizeProjectIdentity(raw)
		if err != nil {
			m.addProblem("invalid identity mapping for %q", raw.Slug)
			continue
		}
		for _, mapping := range id.Dirs {
			machine, prefix, _ := strings.Cut(mapping, ":")
			if f.Cwd != "" && (machine == "*" || machine == f.MachineName) && (cwd == prefix || strings.HasPrefix(cwd, strings.TrimSuffix(prefix, "/")+"/")) {
				dirs = append(dirs, ProjectCandidate{RuleDirMapping, id.Slug, mapping})
			}
		}
		for _, key := range id.Remotes {
			if keys[key] {
				links = append(links, ProjectCandidate{RuleLinkedRemote, id.Slug, key})
			}
		}
	}
	slices.SortFunc(dirs, func(a, b ProjectCandidate) int {
		return cmp.Or(compareMappingRank(a, b), cmp.Compare(a.Slug, b.Slug), cmp.Compare(a.Detail, b.Detail))
	})
	slices.SortFunc(links, func(a, b ProjectCandidate) int {
		return cmp.Or(cmp.Compare(a.Slug, b.Slug), cmp.Compare(a.Detail, b.Detail))
	})
	candidates := []ProjectCandidate{{Rule: RuleGitConfig}, {Rule: RuleDirMapping}, {Rule: RuleMarker}, {Rule: RuleLinkedRemote}, {Rule: RuleRepoName}, {Rule: RuleBasename}, {Rule: RuleInherited}}
	if f.GitConfigProject != "" {
		if ValidSlug(f.GitConfigProject) == nil {
			candidates[0].Slug = f.GitConfigProject
			candidates[0].Detail = "git config rafiki.project"
		} else {
			m.addProblem("invalid project slug in git config rafiki.project")
		}
	}
	for i, group := range [][]ProjectCandidate{dirs, links} {
		if len(group) == 0 {
			continue
		}
		candidates[1+2*i] = group[0]
		for _, other := range group[1:] {
			if i == 0 && compareMappingRank(group[0], other) != 0 {
				break
			}
			if other.Slug != group[0].Slug {
				m.addProblem("%s matches different projects (%s, %s); using %s", group[0].Rule, group[0].Slug, other.Slug, group[0].Slug)
				break
			}
		}
	}
	markers := slices.Clone(f.Markers)
	slices.SortStableFunc(markers, func(a, b projectctx.Marker) int {
		return cmp.Compare(strings.Count(filepath.Clean(b.Dir), "/"), strings.Count(filepath.Clean(a.Dir), "/"))
	})
	if marker, ok := resolveMarker(markers, &m); ok {
		candidates[2] = ProjectCandidate{RuleMarker, marker.Slug, marker.File + " in " + marker.Dir}
	}
	candidates[4].Slug, candidates[4].Detail = resolveRepoName(validRemotes, existing, &m)
	dir := f.Cwd
	if f.InGit {
		dir = f.MainCheckout
	}
	if len(keys) == 0 && dir != "" && filepath.Base(dir) != "/" && filepath.Base(dir) != "." {
		candidates[5] = ProjectCandidate{RuleBasename, SlugFromName(filepath.Base(dir)), dir}
	}
	for i := range candidates {
		candidates[i].Detail = renderContext(candidates[i].Detail)
		cand := candidates[i]
		if cand.Slug == "" {
			continue
		}
		if m.Rule == RuleNone {
			m = m.choose(cand.Slug, cand.Rule, cand.Detail)
		}
	}
	if m.Rule == RuleNone {
		m.addProblem("no project could be derived from the working directory")
	}
	return m, candidates
}

func compareMappingRank(a, b ProjectCandidate) int {
	am, ap, _ := strings.Cut(a.Detail, ":")
	bm, bp, _ := strings.Cut(b.Detail, ":")
	return cmp.Or(cmp.Compare(len(bp), len(ap)), cmp.Compare(mappingWildcard(am), mappingWildcard(bm)))
}

func mappingWildcard(machine string) int {
	if machine == "*" {
		return 1
	}
	return 0
}

// RemoteRepoSlugs returns the bounded facts' distinct candidate project labels.
func RemoteRepoSlugs(remotes []projectctx.Remote) []string {
	seen := make(map[string]bool, len(remotes))
	var out []string
	for _, r := range remotes {
		if parts, _ := projectctx.RemoteKey(r); len(parts) != 0 {
			slug := SlugFromName(parts[len(parts)-1])
			if !seen[slug] {
				out = append(out, slug)
				seen[slug] = true
			}
		}
	}
	return out
}
