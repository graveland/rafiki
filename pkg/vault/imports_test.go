// SPDX-License-Identifier: Apache-2.0

package vault_test

import (
	"go/parser"
	"go/token"
	"os"
	"strconv"
	"strings"
	"testing"

	"github.com/multigres/testkit/assert"
)

// TestVaultImportsOnlyStdlib pins pkg/vault's zero-dependency promise. The CLI
// imports this package to mint a JWT, so a third-party import here would ride
// into the pgx-free client.
func TestVaultImportsOnlyStdlib(t *testing.T) {
	c := assert.NewAborting(t)
	entries, err := os.ReadDir(".")
	c.NoError(err, "ReadDir")

	seen := map[string]bool{}
	for _, e := range entries {
		name := e.Name()
		if e.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		f, perr := parser.ParseFile(token.NewFileSet(), name, nil, parser.ImportsOnly)
		c.NoError(perr, "parse %s", name)
		for _, imp := range f.Imports {
			path, uerr := strconv.Unquote(imp.Path.Value)
			c.NoError(uerr, "unquote %s", imp.Path.Value)
			seen[path] = true
		}
	}
	for path := range seen {
		if strings.Contains(path, ".") {
			c.Fail("pkg/vault imports %s; the package must stay stdlib-only", path)
		}
	}
}
