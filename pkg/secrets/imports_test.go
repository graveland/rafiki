// SPDX-License-Identifier: Apache-2.0

package secrets

import (
	"go/parser"
	"go/token"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"

	"github.com/multigres/testkit/assert"
)

// pkg/secrets rides into pkg/execpool, which is pgx-free, so the package must
// link no database driver. This is a linker-level assertion: it shells out to
// `go list` rather than importing anything, because a test that imported the
// offending package would itself be the violation. Mirrors
// TestClientDoesNotLinkPostgres in cmd/rafiki and TestSkillsDoesNotLinkPostgres
// in pkg/skills.
//
// It FAILS, never skips, when the Go toolchain is missing: a guard that
// silently skips is not a guard, and the repo cannot be built without a
// toolchain.
func TestSecretsDoesNotLinkPostgres(t *testing.T) {
	out, err := exec.Command("go", "list", "-deps", "go.graveland.dev/rafiki/pkg/secrets").Output()
	if err != nil {
		t.Fatalf("go list -deps go.graveland.dev/rafiki/pkg/secrets could not run; "+
			"the pgx-link guard cannot be evaluated without the Go toolchain on PATH: %v", err)
	}
	for _, dep := range strings.Split(string(out), "\n") {
		if strings.Contains(dep, "jackc/pgx") || strings.Contains(dep, "lib/pq") {
			t.Errorf("pkg/secrets links %s. It is the secrets domain package and must never open a "+
				"database; the store lives in pkg/secretsdb. Find the path with: "+
				"go list -deps go.graveland.dev/rafiki/pkg/secrets | grep -B5 pgx", dep)
		}
	}
}

// TestSecretsImportsOnlyStdlib pins the package's zero-dependency promise: it
// holds domain types and validation rules, and every import is stdlib. A
// third-party import here would ride into the pgx-free executor plane.
func TestSecretsImportsOnlyStdlib(t *testing.T) {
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
		first, _, _ := strings.Cut(path, "/")
		if strings.Contains(first, ".") {
			t.Errorf("pkg/secrets imports %s. The package is stdlib-only so the pgx-free "+
				"executor plane can link it", path)
		}
	}
}
