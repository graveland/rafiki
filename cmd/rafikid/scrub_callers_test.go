// SPDX-License-Identifier: Apache-2.0

package main

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"github.com/multigres/testkit/assert"
)

// scrubbedCaller marks a ConnectClientFor caller whose output is scrubbed with
// the executor owner's set before anything uses it.
const scrubbedCaller = "scrubbed through Pool.ScrubFor"

// connectClientForTable is the complete list of non-test files under
// cmd/rafikid and pkg that call (or declare) ConnectClientFor, and why each one
// is either scrubbed or safe to leave raw.
//
// The raw client bypasses the pool's scrubbing executorClient, so every use is
// a place a secret value could reach a model, an inbox row or a stored row
// unscrubbed. Adding a caller means deciding which it is.
var connectClientForTable = map[string]string{
	// Tool output that reaches a model or a store: scrubbed by hand.
	"cmd/rafikid/send_steps.go":       scrubbedCaller,
	"cmd/rafikid/mcp_pymodule_run.go": scrubbedCaller,

	// Byte transfer between executors of one owner: a tree, a skill corpus, a
	// pymodule corpus, a repo checkout or a resolved commit. The bytes are
	// written to the same owner's machine and are never rendered to a model or
	// stored by the daemon, so there is nothing to scrub.
	"cmd/rafikid/path_sync.go":    "byte transfer between executors of one owner, never shown to a model or stored",
	"cmd/rafikid/reposync.go":     "byte transfer between executors of one owner, never shown to a model or stored",
	"cmd/rafikid/pymodulesync.go": "byte transfer between executors of one owner, never shown to a model or stored",
	"cmd/rafikid/skillsync.go":    "byte transfer between executors of one owner, never shown to a model or stored",

	// The executor-install launcher runs an install recipe's argv on the
	// launcher machine and reports whether it succeeded; the output is an
	// install status, not a tool result.
	"cmd/rafikid/main.go": "executor-install launcher: runs an install recipe on the launcher machine, never a tool result",

	// The pool's own accessor. It hands out the raw client so the pool's
	// scrubbing clients (executorClient) can be built over it, and exists for
	// callers that need an RPC the tools.ExecutorClient facade does not carry.
	"pkg/execpool/pool.go": "the pool's accessor, wrapped by its own scrubbing clients",
}

// TestScrubCallersEveryCallerIsClassified fails when a new file calls
// ConnectClientFor without saying what happens to its output.
func TestScrubCallersEveryCallerIsClassified(t *testing.T) {
	ck := assert.NewAborting(t)
	root := filepath.Join("..", "..")
	found, err := scanConnectClientForRefs(root, "cmd/rafikid", "pkg")
	ck.NoError(err, "scan sources")

	for path, lines := range found {
		if _, ok := connectClientForTable[path]; !ok {
			t.Errorf("%s:%v calls ConnectClientFor but is not classified: route its output through "+
				"Pool.ScrubFor (or the pool's scrubbing client) before using it, or add it to "+
				"connectClientForTable with a reason it never needs scrubbing", path, lines)
		}
	}
	for path := range connectClientForTable {
		if _, ok := found[path]; !ok {
			t.Errorf("%s is in connectClientForTable but no longer calls or declares "+
				"ConnectClientFor; remove the stale entry", path)
		}
	}
}

// TestScrubCallersDetectorFindsANewCaller pins the detector itself, on source
// text rather than by writing a file into the tree.
func TestScrubCallersDetectorFindsANewCaller(t *testing.T) {
	ck := assert.NewAborting(t)

	caller := `package main

func use(p *pool) {
	client, err := p.ConnectClientFor("e1")
	_ = client
	_ = err
}
`
	lines, err := connectClientForRefsInFile("fixture.go", []byte(caller))
	ck.NoError(err, "parse a calling fixture")
	ck.EqDeep([]int{4}, lines, "the detector finds the call")

	decl := `package execpool

func (p *Pool) ConnectClientFor(id string) (Client, error) { return p.clientFor(id) }
`
	lines, err = connectClientForRefsInFile("fixture.go", []byte(decl))
	ck.NoError(err, "parse a declaring fixture")
	ck.EqDeep([]int{3}, lines, "the detector finds the declaration")

	quiet := `package main

// ConnectClientFor is mentioned here and nowhere else.
func use(other *pool) { other.ClientFor("e1") }
`
	lines, err = connectClientForRefsInFile("fixture.go", []byte(quiet))
	ck.NoError(err, "parse a fixture with no reference")
	ck.Empty(lines, "a comment or a different method is not a reference")
}

// scanConnectClientForRefs walks the non-test Go sources under each dir
// (relative to root) and returns the module-relative path of every file that
// references ConnectClientFor, with the lines.
func scanConnectClientForRefs(root string, dirs ...string) (map[string][]int, error) {
	found := make(map[string][]int)
	for _, dir := range dirs {
		base := filepath.Join(root, dir)
		err := filepath.WalkDir(base, func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if d.IsDir() {
				name := d.Name()
				if path != base && (name == "testdata" || name == "node_modules" || name == "vendor" || strings.HasPrefix(name, ".")) {
					return fs.SkipDir
				}
				return nil
			}
			if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
				return nil
			}
			src, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			lines, err := connectClientForRefsInFile(path, src)
			if err != nil {
				return err
			}
			if len(lines) == 0 {
				return nil
			}
			rel, err := filepath.Rel(root, path)
			if err != nil {
				return err
			}
			found[filepath.ToSlash(rel)] = lines
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	return found, nil
}

// connectClientForRefsInFile reports the lines of src that call or declare
// ConnectClientFor. It is syntax-only on purpose: the test must see a caller
// the compiler would reject too.
func connectClientForRefsInFile(name string, src []byte) ([]int, error) {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, name, src, parser.SkipObjectResolution)
	if err != nil {
		return nil, err
	}
	var lines []int
	ast.Inspect(file, func(n ast.Node) bool {
		switch n := n.(type) {
		case *ast.CallExpr:
			if isConnectClientForRef(n.Fun) {
				lines = append(lines, fset.Position(n.Pos()).Line)
			}
		case *ast.FuncDecl:
			if n.Name != nil && n.Name.Name == "ConnectClientFor" {
				lines = append(lines, fset.Position(n.Pos()).Line)
			}
		}
		return true
	})
	sort.Ints(lines)
	return lines, nil
}

func isConnectClientForRef(e ast.Expr) bool {
	switch e := e.(type) {
	case *ast.Ident:
		return e.Name == "ConnectClientFor"
	case *ast.SelectorExpr:
		return e.Sel != nil && e.Sel.Name == "ConnectClientFor"
	}
	return false
}
