// SPDX-License-Identifier: Apache-2.0

package secrets

import (
	"fmt"
	"strings"
)

// LiteralPattern is the one pattern that stands for every definition an owner
// has, including ones created later.
const LiteralPattern = "all"

// IsLiteral reports whether pattern names exactly one definition rather than
// globbing. It is what spawn-time typo checking keys off: a literal that
// matches nothing today is a mistake, while a glob may match later.
func IsLiteral(pattern string) bool {
	return !strings.ContainsAny(pattern, "*?") && pattern != LiteralPattern
}

// ValidPattern reports whether p is a usable set pattern: all, or a string
// whose non-wildcard characters are name characters. Names are flat, so ** is
// refused.
func ValidPattern(p string) error {
	if p == LiteralPattern {
		return nil
	}
	if p == "" {
		return fmt.Errorf("empty secret pattern")
	}
	if strings.Contains(p, "**") {
		return fmt.Errorf("invalid secret pattern %q: ** matches nothing names can nest under", p)
	}
	for _, r := range p {
		if r == '*' || r == '?' {
			continue
		}
		if !isNameRune(r) {
			return fmt.Errorf("invalid secret pattern %q: %q is not a name character", p, r)
		}
	}
	return nil
}

// isNameRune is the character class of a definition name, without the
// first-character restriction: the same characters a bare pattern may contain.
func isNameRune(r rune) bool {
	return (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '.' || r == '_' || r == '-'
}

// Match reports whether name matches pattern. all matches everything, * matches
// any run of characters (possibly empty), and ? matches exactly one.
func Match(pattern, name string) bool {
	if pattern == LiteralPattern {
		return true
	}
	p := []rune(pattern)
	n := []rune(name)
	// Greedy glob match with backtracking to the last star; linear-ish and
	// easy to read. Names and patterns are short.
	pi, ni := 0, 0
	star, restart := -1, 0
	for ni < len(n) {
		switch {
		case pi < len(p) && (p[pi] == '?' || p[pi] == n[ni]):
			pi++
			ni++
		case pi < len(p) && p[pi] == '*':
			star = pi
			restart = ni
			pi++
		case star >= 0:
			pi = star + 1
			restart++
			ni = restart
		default:
			return false
		}
	}
	for pi < len(p) && p[pi] == '*' {
		pi++
	}
	return pi == len(p)
}

// SetMatches reports whether any pattern in set matches name. A nil or empty
// set matches nothing.
func SetMatches(set []string, name string) bool {
	for _, pattern := range set {
		if Match(pattern, name) {
			return true
		}
	}
	return false
}

// ChainAllows reports whether name is allowed by a child's own set and every
// ancestor's: every set in the chain must match. An empty chain allows
// nothing, and an empty set (none) matches nothing.
func ChainAllows(chain [][]string, name string) bool {
	if len(chain) == 0 {
		return false
	}
	for _, set := range chain {
		if !SetMatches(set, name) {
			return false
		}
	}
	return true
}
