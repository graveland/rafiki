// SPDX-License-Identifier: Apache-2.0

package secrets

import (
	"testing"

	"github.com/multigres/testkit/assert"
)

func TestPatternIsLiteral(t *testing.T) {
	ck := assert.NewCollecting(t)
	cases := []struct {
		pattern string
		want    bool
	}{
		{"github", true},
		{"prod.db", true},
		{"none", true}, // a name; the CLI's none literal is handled before patterns
		{"", true},
		{"all", false},
		{"*", false},
		{"?", false},
		{"aws-*", false},
		{"prod.?", false},
	}
	for _, tc := range cases {
		ck.Eq(tc.want, IsLiteral(tc.pattern), "IsLiteral(%q)", tc.pattern)
	}
}

func TestPatternValid(t *testing.T) {
	ck := assert.NewCollecting(t)
	ok := []string{"all", "github", "prod.db", "aws-*", "prod.*", "a?c", "*", "?", "..*", "a-b_c"}
	for _, p := range ok {
		ck.NoError(ValidPattern(p), "ValidPattern(%q)", p)
	}
	bad := []struct {
		pattern string
		wantErr string
	}{
		{"", "empty"},
		{"**", "**"},
		{"a**b", "**"},
		{"AWS", "not a name character"},
		{"a/b", "not a name character"},
		{"a b", "not a name character"},
		{"a$", "not a name character"},
	}
	for _, tc := range bad {
		err := ValidPattern(tc.pattern)
		ck.Error(err, "ValidPattern(%q) must be refused", tc.pattern)
		if err != nil {
			ck.StrContains(err.Error(), tc.wantErr, "ValidPattern(%q) message", tc.pattern)
		}
	}
}

func TestPatternMatch(t *testing.T) {
	ck := assert.NewCollecting(t)
	cases := []struct {
		pattern, name string
		want          bool
	}{
		{"all", "github", true},
		{"all", "prod.db", true},
		{"github", "github", true},
		{"github", "git", false},
		{"github", "github2", false},

		// A . in a name is an ordinary character, so prod.* is a soft namespace.
		{"prod.*", "prod.db", true},
		{"prod.*", "prod.aws", true},
		{"prod.*", "prod", false},
		{"prod.*", "prodxdb", false},
		{"prod.?.", "prod.db", false},

		// * matches an empty run, so aws-* matches aws- itself.
		{"aws-*", "aws-", true},
		{"aws-*", "aws-prod", true},
		{"aws-*", "aws", false},

		// ? is exactly one character.
		{"?", "", false},
		{"?", "a", true},
		{"?", "ab", false},
		{"a?c", "abc", true},
		{"a?c", "ac", false},
		{"prod.?", "prod.x", true},
		{"prod.?", "prod.db", false},

		{"*", "", true},
		{"a*b*c", "axxbyyc", true},
		{"a*b*c", "abc", true},
		{"a*b*c", "ac", false},
	}
	for _, tc := range cases {
		ck.Eq(tc.want, Match(tc.pattern, tc.name), "Match(%q, %q)", tc.pattern, tc.name)
	}
}

func TestPatternSetMatches(t *testing.T) {
	ck := assert.NewCollecting(t)
	ck.False(SetMatches(nil, "github"), "a nil set matches nothing")
	ck.False(SetMatches([]string{}, "github"), "an empty set matches nothing")
	ck.True(SetMatches([]string{"github"}, "github"), "a literal")
	ck.True(SetMatches([]string{"aws-*", "github"}, "aws-prod"), "the second pattern need not match")
	ck.False(SetMatches([]string{"aws-*", "github"}, "npm"), "neither pattern matches")
	ck.True(SetMatches([]string{"all"}, "anything"), "all")
}

func TestPatternChainAllows(t *testing.T) {
	ck := assert.NewCollecting(t)
	ck.False(ChainAllows(nil, "github"), "an empty chain allows nothing")
	ck.False(ChainAllows([][]string{}, "github"), "an empty chain allows nothing")
	ck.True(ChainAllows([][]string{{"all"}}, "github"), "one all set")
	ck.True(ChainAllows([][]string{{"all"}, {"github"}}, "github"), "every set matches")
	ck.False(ChainAllows([][]string{{"all"}, {"github"}}, "npm"), "an ancestor does not match")
	ck.False(ChainAllows([][]string{{"all"}, {"github"}, {}}, "github"), "an empty child set (none) matches nothing")
	ck.True(ChainAllows([][]string{{"all"}, {"aws-*"}}, "aws-prod"), "a glob matches in the ancestor")
}
