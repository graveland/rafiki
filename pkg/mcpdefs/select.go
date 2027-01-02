// SPDX-License-Identifier: Apache-2.0

package mcpdefs

import (
	"strings"

	"go.graveland.dev/rafiki/pkg/secrets"
)

// SplitPattern separates a <server>/<tool> entry at its first slash. tool is ""
// for an entry that names whole servers.
func SplitPattern(p string) (server, tool string) {
	if i := strings.IndexByte(p, '/'); i >= 0 {
		return p[:i], p[i+1:]
	}
	return p, ""
}

// patternAllows says how one entry relates to server. whole is true when the
// entry names the server outright, which allows every tool of it, whether or
// not the entry contains a slash: a central server name may contain one. tool
// is the tool half of a <server>/<tool> entry that names the server. ok is
// false when the entry does not name the server at all.
func patternAllows(p, server string) (whole bool, tool string, ok bool) {
	if secrets.Match(p, server) {
		return true, "", true
	}
	serverPattern, toolPattern := SplitPattern(p)
	if toolPattern == "" || !secrets.Match(serverPattern, server) {
		return false, "", false
	}
	return false, toolPattern, true
}

// setAllowsServer reports whether one set allows server, whole or in part.
func setAllowsServer(set []string, server string) bool {
	for _, p := range set {
		if _, _, ok := patternAllows(p, server); ok {
			return true
		}
	}
	return false
}

// ChainAllowsServer reports whether every set allows the server, whole or in
// part. An empty chain allows nothing, and an empty set allows nothing.
func ChainAllowsServer(chain [][]string, server string) bool {
	if len(chain) == 0 {
		return false
	}
	for _, set := range chain {
		if !setAllowsServer(set, server) {
			return false
		}
	}
	return true
}

// denyAllTools is the filter for a chain that keeps no tool of a server.
func denyAllTools(string) bool { return false }

// ChainToolFilter returns which tools of an allowed server the chain keeps. nil
// means all of them, which is the case when every set names the server whole: a
// server named outright allows every tool it has. A tool must be allowed by
// every set, so two sets that each name one different tool keep none, and a
// chain that does not allow the server keeps none either.
func ChainToolFilter(chain [][]string, server string) func(tool string) bool {
	if len(chain) == 0 {
		return denyAllTools
	}
	// One set's allowance: whole means it allows every tool of the server, and
	// tools holds the tool patterns of the entries naming the server in part.
	type allowance struct {
		whole bool
		tools []string
	}
	allows := make([]allowance, 0, len(chain))
	allWhole := true
	for _, set := range chain {
		var a allowance
		for _, p := range set {
			whole, toolPattern, ok := patternAllows(p, server)
			if !ok {
				continue
			}
			if whole {
				a.whole = true
				break
			}
			a.tools = append(a.tools, toolPattern)
		}
		if !a.whole {
			allWhole = false
		}
		allows = append(allows, a)
	}
	if allWhole {
		return nil
	}
	return func(tool string) bool {
		for _, a := range allows {
			if a.whole {
				continue
			}
			kept := false
			for _, pattern := range a.tools {
				if secrets.Match(pattern, tool) {
					kept = true
					break
				}
			}
			if !kept {
				return false
			}
		}
		return true
	}
}
