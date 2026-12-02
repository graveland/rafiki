package recall

import (
	"fmt"
	"net/url"
	"path/filepath"
	"slices"
	"strings"
	"unicode/utf8"

	"go.graveland.dev/rafiki/pkg/projectctx"
)

// CanonicalRemoteKey returns the repository path without host or userinfo.
func CanonicalRemoteKey(raw string) ([]string, bool) {
	if raw == "" || strings.ContainsAny(raw, "\\\x00\r\n\t ") || strings.ContainsRune("/.~", rune(raw[0])) {
		return nil, false
	}
	var path string
	if _, _, ok := strings.Cut(raw, "://"); ok {
		u, err := url.Parse(raw)
		if err != nil || u.Hostname() == "" {
			return nil, false
		}
		switch strings.ToLower(u.Scheme) {
		case "ssh", "git", "https", "http":
			path = u.EscapedPath()
		default:
			return nil, false
		}
	} else {
		// A slash before the separator makes this a local path, not scp syntax.
		separator := strings.IndexAny(raw, ":/[")
		if separator >= 0 && raw[separator] == '[' {
			if end := strings.IndexByte(raw[separator:], ']'); end >= 0 {
				separator += end + 1
			}
		}
		if separator <= 0 || separator >= len(raw) || raw[separator] != ':' || strings.HasSuffix(raw[:separator], "@") {
			return nil, false
		}
		if (separator == 1 && !strings.Contains(raw[:separator], "@")) || strings.EqualFold(raw[:separator], "file") || strings.ContainsAny(raw[:separator], "?#") {
			return nil, false
		}
		path = raw[separator+1:]
	}
	path = strings.TrimSuffix(strings.TrimRight(strings.ToLower(path), "/"), ".git")
	var parts []string
	for part := range strings.SplitSeq(path, "/") {
		if part == "." || part == ".." || strings.ContainsAny(part, ":@?#") {
			return nil, false
		}
		if part != "" {
			parts = append(parts, part)
		}
	}
	return parts, len(parts) != 0
}

const maxLabelBytes = 256

func reservedProjectSlug(s string) bool { return s == "auto-load" || s == "shared" }

// SlugFromName converts a name to a project path label.
func SlugFromName(name string) string {
	b := []byte(strings.ToLower(name))
	b = b[:min(len(b), maxLabelBytes)]
	for i, c := range b {
		switch {
		case c >= 'a' && c <= 'z', c >= '0' && c <= '9', c == '_', c == '-':
		default:
			b[i] = '-'
		}
	}
	s := string(b)
	if reservedProjectSlug(s) {
		return s + "-repo"
	}
	return s
}

// ValidSlug checks that s can name a project without colliding with reserved paths.
func ValidSlug(s string) error {
	if len(s) > maxLabelBytes || !validLabel(s) || reservedProjectSlug(s) {
		return fmt.Errorf("%w: invalid project slug %q", ErrInvalidPath, s)
	}
	return nil
}

// ResolveProject applies the active project matching rules in priority order.
func ResolveProject(f projectctx.Facts, existing map[string]bool) ProjectMatch {
	m := ProjectMatch{Rule: RuleNone}
	if s := f.GitConfigProject; s != "" {
		if ValidSlug(s) == nil {
			return m.choose(s, RuleGitConfig, "git config rafiki.project")
		}
		m.addProblem("invalid project slug %q in git config rafiki.project", s)
	}
	if marker, ok := resolveMarker(f.Markers, &m); ok {
		return m.choose(marker.Slug, RuleMarker, marker.File+" in "+marker.Dir)
	}
	if slug, key := resolveRepoName(f.Remotes, existing, &m); slug != "" {
		return m.choose(slug, RuleRepoName, key)
	}
	dir := f.Cwd
	if f.InGit {
		dir = f.MainCheckout
	}
	if dir != "" {
		base := filepath.Base(dir)
		if base != string(filepath.Separator) {
			return m.choose(SlugFromName(base), RuleBasename, dir)
		}
	}
	m.addProblem("no project could be derived from %s", dir)
	return m
}

func (m ProjectMatch) choose(slug string, rule ProjectRule, detail string) ProjectMatch {
	m.Slug, m.Rule, m.Detail = slug, rule, detail
	return m
}

func (m *ProjectMatch) addProblem(format string, args ...any) {
	if len(m.Problems) == 8 {
		return
	}
	s := fmt.Sprintf(format, args...)
	if len(s) > 300 {
		n := 300
		for !utf8.RuneStart(s[n]) {
			n--
		}
		s = s[:n]
	}
	m.Problems = append(m.Problems, s)
}

func resolveMarker(markers []projectctx.Marker, m *ProjectMatch) (projectctx.Marker, bool) {
	// Record the first marker and its first sibling from a different file
	// per directory, even when markers from several directories interleave.
	// Walk the original slice again to keep first-seen directory precedence.
	type group struct{ first, sibling int } // sibling is one-based; zero means absent
	groups := make(map[string]group)
	for i, marker := range markers {
		g, ok := groups[marker.Dir]
		if !ok {
			groups[marker.Dir] = group{first: i}
		} else if g.sibling == 0 && marker.File != markers[g.first].File {
			g.sibling = i + 1
			groups[marker.Dir] = g
		}
	}
	for i, marker := range markers {
		g := groups[marker.Dir]
		if i != g.first {
			continue
		}
		if g.sibling != 0 {
			other := markers[g.sibling-1]
			if other.File == "CLAUDE.md" {
				marker, other = other, marker
			}
			if other.Slug != marker.Slug {
				m.addProblem("CLAUDE.md and AGENTS.md in %s name different projects (%s, %s); using CLAUDE.md", marker.Dir, marker.Slug, other.Slug)
			}
		}
		if ValidSlug(marker.Slug) == nil {
			return marker, true
		}
		m.addProblem("invalid project slug %q in %s in %s", marker.Slug, marker.File, marker.Dir)
	}
	return projectctx.Marker{}, false
}

func resolveRepoName(remotes []projectctx.Remote, existing map[string]bool, m *ProjectMatch) (string, string) {
	type candidate struct{ name, key string }
	bySlug := make(map[string]candidate)
	var slugs []string
	for _, remote := range remotes {
		parts, ok := CanonicalRemoteKey(remote.URL)
		if !ok {
			continue
		}
		slug := SlugFromName(parts[len(parts)-1])
		key := strings.Join(parts, "/")
		prev, found := bySlug[slug]
		if !found {
			slugs = append(slugs, slug)
		}
		if !found || remote.Name < prev.name || (remote.Name == prev.name && key < prev.key) {
			bySlug[slug] = candidate{remote.Name, key}
		}
	}
	if len(slugs) == 0 {
		return "", ""
	}
	slices.Sort(slugs)
	chosen := slugs[0]
	if len(slugs) > 1 {
		for _, slug := range slugs {
			if existing[slug] {
				chosen = slug
				break
			}
		}
		m.addProblem("remotes name different repositories (%s); using %s", strings.Join(slugs, ", "), chosen)
	}
	return chosen, bySlug[chosen].key
}
