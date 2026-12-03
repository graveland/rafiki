// SPDX-License-Identifier: Apache-2.0

package projectctx

import (
	"testing"

	"github.com/multigres/testkit/assert"
)

func TestLoadFactsRemoteClassification(t *testing.T) {
	isolateFactsGit(t)
	const valid = "git@[2001:db8::1]:Team/Repo.git"
	for _, tc := range []struct {
		name, remote string
		malformed    bool
	}{
		{"local-unclosed-bracket", "dir[notes/path:literal", false},
		{"local-closed-bracket-after-slash", "dir[notes/path]:literal", false},
		{"local-bracket-at-start", "[notes/path:literal", false},
		{"local-backslash-before-colon", `dir[notes\path:literal`, false},
		{"helper-nested-url", "hg::https://synthetic-user:synthetic-pass@helper.invalid/Private/Repo.git?token=synthetic-token", false},
		{"helper-command", "ext::ssh -i synthetic-key helper.invalid %S 'Private/Repo.git'", false},
		{"helper-custom-transport", "custom+v2.beta-helper::Private/Repo.git", false},
		{"helper-single-letter", "a::Private/Repo.git", false},
		{"helper-digit-first", "9x::Private/Repo.git", false},
		{"not-helper-leading-plus", "+x::Private/Repo.git", true},
		{"not-helper-leading-minus", "-x::Private/Repo.git", true},
		{"local-leading-dot", ".x::Private/Repo.git", false},
		{"https-invalid-port", "https://synthetic-user:synthetic-pass@remote.invalid:bad/Private/Repo.git?token=synthetic-token", true},
		{"scp-double-colon-after-user-host", "synthetic-user@remote.invalid::Private/Repo.git", true},
		{"scp-unclosed-host", "[2001:db8::1/Team/Repo.git", true},
		{"scp-unclosed-host-with-user", "synthetic-user@[2001:db8::1/Team/Repo.git", true},
		{"scp-closed-host-empty-path", "synthetic-user@[2001:db8::1]:", true},
		{"scp-ambiguous-credential", "synthetic-user@[2001:db8::1]:Team/Repo.git?token=synthetic-token", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Run("caller", func(t *testing.T) {
				c := assert.NewAborting(t)
				parts, malformed := RemoteKey(Remote{Name: "candidate", URL: tc.remote})
				c.Eq(tc.malformed, malformed)
				c.Empty(parts)
			})
			t.Run("git", func(t *testing.T) {
				c := assert.NewAborting(t)
				cwd := t.TempDir()
				runFactsGit(t, cwd, "init")
				runFactsGit(t, cwd, "config", "--", "remote.candidate.url", tc.remote)
				runFactsGit(t, cwd, "config", "remote.alternate.url", valid)
				facts, err := LoadFacts(t.Context(), cwd)
				c.NoError(err)
				// Exact equality also rules out leaking any ignored or rejected
				// remote fields into the gathered facts. The alternate survives.
				want := []Remote{{Name: "alternate", URL: valid}}
				if tc.malformed {
					want = append([]Remote{{}}, want...)
				}
				c.EqDeep(want, facts.Remotes)
				key, bad := RemoteKey(facts.Remotes[len(facts.Remotes)-1])
				c.False(bad)
				c.EqDeep([]string{"team", "repo"}, key)
			})
		})
	}
}
