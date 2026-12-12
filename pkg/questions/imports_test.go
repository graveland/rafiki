// SPDX-License-Identifier: Apache-2.0

package questions_test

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

// pkg/questions is the question domain: the pgx-free client, the TUI and the
// daemon all import it, and the store that opens a pool lives in
// pkg/questionsdb. This is a linker-level assertion, so it shells out to
// `go list` rather than importing anything: a test that imported the offending
// package would itself be the violation. Mirrors TestSecretsDoesNotLinkPostgres.
//
// It FAILS, never skips, when the Go toolchain is missing: a guard that
// silently skips is not a guard.
func TestQuestionsDoesNotLinkPostgres(t *testing.T) {
	out, err := exec.Command("go", "list", "-deps", "go.graveland.dev/rafiki/pkg/questions").Output()
	if err != nil {
		t.Fatalf("go list -deps go.graveland.dev/rafiki/pkg/questions could not run; "+
			"the pgx-link guard cannot be evaluated without the Go toolchain on PATH: %v", err)
	}
	for _, dep := range strings.Split(string(out), "\n") {
		if strings.Contains(dep, "jackc/pgx") || strings.Contains(dep, "lib/pq") {
			t.Errorf("pkg/questions links %s. It is the question domain and must never open a "+
				"database; the store lives in pkg/questionsdb. Find the path with: "+
				"go list -deps go.graveland.dev/rafiki/pkg/questions | grep -B5 pgx", dep)
		}
	}
}

// TestQuestionsImportsOnlyStdlibAndInject pins the package's dependency
// promise: stdlib plus pkg/inject, which is what lets the pgx-free client and
// the TUI render and recognise a question without the daemon's world.
func TestQuestionsImportsOnlyStdlibAndInject(t *testing.T) {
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
	c.True(len(seen) > 0, "no imports scanned; the pin would pass vacuously")

	for path := range seen {
		if path == "go.graveland.dev/rafiki/pkg/inject" {
			continue
		}
		first, _, _ := strings.Cut(path, "/")
		if strings.Contains(first, ".") {
			t.Errorf("pkg/questions imports %s. The package is stdlib plus pkg/inject so the "+
				"pgx-free client and the TUI can link it", path)
		}
	}
}
