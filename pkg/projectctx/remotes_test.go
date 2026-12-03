// SPDX-License-Identifier: Apache-2.0

package projectctx

import (
	"testing"

	"github.com/multigres/testkit/assert"
)

func TestLoadFactsBracketedLocalPathsAndSCP(t *testing.T) {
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
		{"scp-unclosed-host", "[2001:db8::1/Team/Repo.git", true},
		{"scp-unclosed-host-with-user", "synthetic-user@[2001:db8::1/Team/Repo.git", true},
		{"scp-closed-host-empty-path", "synthetic-user@[2001:db8::1]:", true},
		{"scp-ambiguous-credential", "synthetic-user@[2001:db8::1]:Team/Repo.git?token=synthetic-token", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewAborting(t)
			// Check the caller-provided path separately from Git collection.
			parts, malformed := RemoteKey(Remote{Name: "candidate", URL: tc.remote})
			c.Eq(tc.malformed, malformed)
			c.Empty(parts)

			cwd := t.TempDir()
			runFactsGit(t, cwd, "init")
			runFactsGit(t, cwd, "config", "remote.candidate.url", tc.remote)
			runFactsGit(t, cwd, "config", "remote.alternate.url", valid)
			facts, err := LoadFacts(t.Context(), cwd)
			c.NoError(err)
			// Exact equality ensures neither local paths nor any malformed
			// remote fields can be serialized. The valid alternate survives.
			want := []Remote{{Name: "alternate", URL: valid}}
			if tc.malformed {
				want = append([]Remote{{}}, want...)
			}
			c.EqDeep(want, facts.Remotes)
			key, bad := RemoteKey(Remote{URL: valid})
			c.False(bad)
			c.EqDeep([]string{"team", "repo"}, key)
		})
	}
}
