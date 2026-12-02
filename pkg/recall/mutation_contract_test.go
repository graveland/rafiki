// SPDX-License-Identifier: Apache-2.0

package recall

import (
	"testing"

	"github.com/multigres/testkit/assert"
)

func TestNormalizeProjectIdentityRemoteKeys(t *testing.T) {
	a := assert.NewAborting(t)
	input := ProjectIdentity{Slug: "demo", Remotes: []string{
		"https://user:test-secret@host.example:8443/ORG.EXAMPLE/Team/repo.git",
		"git@other.example:Org.Example/TEAM/repo.git",
		"ssh://git@ssh.example:2222/org.example/team/repo",
		"org.example/team/repo",
		"example.com/org/other",
	}}
	got, err := NormalizeProjectIdentity(input)
	a.NoError(err)
	a.EqDeep([]string{"org.example/team/repo", "example.com/org/other"}, got.Remotes)
	twice, err := NormalizeProjectIdentity(got)
	a.NoError(err)
	a.EqDeep(got, twice)
	for _, input := range []string{"file:///org/repo", "file:relative/repo", "C:/org/repo", "C:relative/repo", `C:\org\repo`, "/org/repo", "../org/repo", "org/bad key", "https://host.example/org/../repo.git", "git@host.example:org/foo@bar.git", "ssh:///org/repo.git", "host.example:org/sub:repo"} {
		_, err := NormalizeProjectIdentity(ProjectIdentity{Slug: "demo", Remotes: []string{input}})
		a.Eq(ErrInvalidProjectIdentity, err, "input %q", input)
	}
	a.Eq("Not saved: an earlier change to this entry is still waiting for the user's approval.", ErrPendingLocked.Error())
}
