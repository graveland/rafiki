// SPDX-License-Identifier: Apache-2.0

package main

import (
	"fmt"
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

// scrubbedCaller marks a raw executor-client caller whose output is scrubbed
// with the executor owner's set before anything uses it.
const scrubbedCaller = "scrubbed through Pool.ScrubFor"

// executorClientSymbols are every way this tree obtains a client that talks to
// an executor: the pool's accessor, the two generated Connect constructors, and
// the legacy local-socket dial. Each one bypasses the pool's scrubbing
// executorClient, so each is a place a secret value could reach a model, an
// inbox row or a stored row unscrubbed.
var executorClientSymbols = []string{
	"ConnectClientFor",
	"executorpbconnect.NewExecutorServiceClient",
	"adminpbconnect.NewAdminServiceClient",
	"executorclient.Dial",
}

// executorClientEntry is one classified file: why its references are safe (or
// scrubbed) and how many it holds.
//
// The COUNT is part of the guard, not bookkeeping: the table is per FILE, so a
// second raw use inside an already-exempt file (the pool's accessor, the
// install launcher) would otherwise be a new unscrubbed path nobody classified.
type executorClientEntry struct {
	Reason string
	Refs   int
}

// executorClientTable is the complete list of non-test files under cmd/rafikid
// and pkg that reference one of executorClientSymbols, why each is either
// scrubbed or safe to leave raw, and how many references it holds.
//
// Adding a caller means deciding which it is.
var executorClientTable = map[string]executorClientEntry{
	// Tool output that reaches a model or a store: scrubbed by hand.
	"cmd/rafikid/compaction_read.go":  {scrubbedCaller, 1},
	"cmd/rafikid/send_steps.go":       {scrubbedCaller, 1},
	"cmd/rafikid/mcp_pymodule_run.go": {scrubbedCaller, 1},
	// A venv build's error text goes into the pymodule_put/delete tool result,
	// and the RPC error text reaches a log.
	"cmd/rafikid/pymodulesync.go": {scrubbedCaller, 1},
	// Descriptions, skill metadata and bodies, venv output and every error
	// string reach pymodule_list, the skill store and the log.
	"cmd/rafikid/reposync.go": {scrubbedCaller, 2},

	// Byte transfer between executors of one owner: a tree or a skill corpus.
	// The bytes are written to the same owner's machine and are never rendered
	// to a model or stored by the daemon, so there is nothing to scrub.
	"cmd/rafikid/path_sync.go": {"byte transfer between executors of one owner, never shown to a model or stored", 1},
	"cmd/rafikid/skillsync.go": {"byte transfer between executors of one owner, never shown to a model or stored", 1},

	// The executor-install launcher runs an install recipe's argv on the
	// launcher machine and reports whether it succeeded; the output is an
	// install status, not a tool result.
	"cmd/rafikid/main.go": {"executor-install launcher: runs an install recipe on the launcher machine, never a tool result", 1},

	// The pool's own accessors and client construction. The ExecutorService
	// client it builds IS the scrubbing one (executorClient.decodeResult and
	// failureError), and the admin client carries install/upgrade status only.
	"pkg/execpool/pool.go": {"the pool's own accessors, wrapped by its scrubbing clients", 3},

	// A legacy local-socket client with no caller in this tree. It does NOT
	// scrub, so a new caller must go through Pool.ClientFor (which does)
	// rather than executorclient.Dial.
	"pkg/executorclient/client.go": {"legacy unscrubbed client with no caller; new callers must use Pool.ClientFor", 1},
}

// TestScrubCallersEveryCallerIsClassified fails when a new file obtains an
// executor client, or an already-classified file gains another reference,
// without saying what happens to its output.
func TestScrubCallersEveryCallerIsClassified(t *testing.T) {
	ck := assert.NewAborting(t)
	root := filepath.Join("..", "..")
	found, err := scanExecutorClientRefs(root, "cmd/rafikid", "pkg")
	ck.NoError(err, "scan sources")

	for _, msg := range executorClientViolations(found, executorClientTable) {
		t.Error(msg)
	}
}

// TestScrubCallersExtraReferenceInAClassifiedFileIsRefused pins the count rule
// on a fixture: a second reference inside an exempt file is a new unscrubbed
// path, and it fails with the same guidance as an unclassified file.
func TestScrubCallersExtraReferenceInAClassifiedFileIsRefused(t *testing.T) {
	ck := assert.NewAborting(t)
	found := map[string][]executorClientRef{
		"cmd/rafikid/send_steps.go": {
			{Line: 10, Symbol: "ConnectClientFor"},
		},
		"cmd/rafikid/path_sync.go": {
			{Line: 4, Symbol: "ConnectClientFor"},
			{Line: 9, Symbol: "executorpbconnect.NewExecutorServiceClient"},
		},
	}
	table := map[string]executorClientEntry{
		"cmd/rafikid/send_steps.go": {scrubbedCaller, 1},
		"cmd/rafikid/path_sync.go":  {"byte transfer between executors of one owner", 1},
	}

	msgs := executorClientViolations(found, table)
	ck.Len(msgs, 1, "want one violation for the extra reference, got %v", msgs)
	ck.StrContains(msgs[0], "cmd/rafikid/path_sync.go", "the violation names the file, got")
	ck.StrContains(msgs[0], "Pool.ScrubFor", "the violation carries the same guidance as an unclassified file, got")

	// The same fixture with the count raised is clean.
	table["cmd/rafikid/path_sync.go"] = executorClientEntry{"byte transfer between executors of one owner", 2}
	ck.Empty(executorClientViolations(found, table), "a raised count admits the reference")
}

// executorClientViolations applies the table to a scan: one message per
// unclassified file, per stale entry, and per file whose reference count moved.
func executorClientViolations(found map[string][]executorClientRef, table map[string]executorClientEntry) []string {
	var msgs []string
	for path, refs := range found {
		entry, ok := table[path]
		if !ok {
			msgs = append(msgs, fmt.Sprintf("%s:%v references an executor client (%s) but is not classified: "+
				"route its output through Pool.ScrubFor (or the pool's scrubbing client) before using it, or add "+
				"it to executorClientTable with a reason it never needs scrubbing",
				path, refs, strings.Join(refSymbols(refs), ", ")))
			continue
		}
		if len(refs) != entry.Refs {
			msgs = append(msgs, fmt.Sprintf("%s now holds %d executor-client reference(s) (%s), want %d: "+
				"a new use in an already-classified file is a new unscrubbed path. Route it through "+
				"Pool.ScrubFor, or raise the count in executorClientTable with a reason it never needs "+
				"scrubbing", path, len(refs), strings.Join(refSymbols(refs), ", "), entry.Refs))
		}
	}
	for path := range table {
		if _, ok := found[path]; !ok {
			msgs = append(msgs, fmt.Sprintf("%s is in executorClientTable but no longer references an "+
				"executor client; remove the stale entry", path))
		}
	}
	sort.Strings(msgs)
	return msgs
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
	refs, err := executorClientRefsInFile("fixture.go", []byte(caller))
	ck.NoError(err, "parse a calling fixture")
	ck.EqDeep([]executorClientRef{{Line: 4, Symbol: "ConnectClientFor"}}, refs, "the detector finds the method call")

	constructor := `package main

func use(client connect.HTTPClient) {
	inner := executorpbconnect.NewExecutorServiceClient(client, "http://executor")
	_ = inner
}
`
	refs, err = executorClientRefsInFile("fixture.go", []byte(constructor))
	ck.NoError(err, "parse a constructor fixture")
	ck.EqDeep([]executorClientRef{{Line: 4, Symbol: "executorpbconnect.NewExecutorServiceClient"}}, refs,
		"the detector finds the generated constructor")

	decl := `package execpool

func (p *Pool) ConnectClientFor(id string) (Client, error) { return p.clientFor(id) }
`
	refs, err = executorClientRefsInFile("fixture.go", []byte(decl))
	ck.NoError(err, "parse a declaring fixture")
	ck.EqDeep([]executorClientRef{{Line: 3, Symbol: "ConnectClientFor"}}, refs, "the detector finds the declaration")

	quiet := `package main

// ConnectClientFor is mentioned here and nowhere else.
func use(other *pool) { other.ClientFor("e1") }
`
	refs, err = executorClientRefsInFile("fixture.go", []byte(quiet))
	ck.NoError(err, "parse a fixture with no reference")
	ck.Empty(refs, "a comment or a different method is not a reference")
}

// executorClientRef is one reference to an executor client: its line and the
// symbol that matched.
type executorClientRef struct {
	Line   int
	Symbol string
}

func refSymbols(refs []executorClientRef) []string {
	out := make([]string, 0, len(refs))
	for _, r := range refs {
		out = append(out, r.Symbol)
	}
	sort.Strings(out)
	return out
}

// scanExecutorClientRefs walks the non-test Go sources under each dir (relative
// to root) and returns the module-relative path of every file that references
// an executor client, with the references.
func scanExecutorClientRefs(root string, dirs ...string) (map[string][]executorClientRef, error) {
	found := make(map[string][]executorClientRef)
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
			refs, err := executorClientRefsInFile(path, src)
			if err != nil {
				return err
			}
			if len(refs) == 0 {
				return nil
			}
			rel, err := filepath.Rel(root, path)
			if err != nil {
				return err
			}
			found[filepath.ToSlash(rel)] = refs
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	return found, nil
}

// executorClientRefsInFile reports every reference to an executor client in
// src: a CALL of one of executorClientSymbols, or a function DECLARATION of one
// (the pool's own accessor). It is syntax-only on purpose: the test must see a
// caller the compiler would reject too.
func executorClientRefsInFile(name string, src []byte) ([]executorClientRef, error) {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, name, src, parser.SkipObjectResolution)
	if err != nil {
		return nil, err
	}
	var refs []executorClientRef
	ast.Inspect(file, func(n ast.Node) bool {
		switch n := n.(type) {
		case *ast.CallExpr:
			bare, dotted := calleeNames(n.Fun)
			for _, sym := range executorClientSymbols {
				if bare == sym || dotted == sym {
					refs = append(refs, executorClientRef{Line: fset.Position(n.Pos()).Line, Symbol: sym})
					break
				}
			}
		case *ast.FuncDecl:
			if n.Name == nil {
				return true
			}
			for _, sym := range executorClientSymbols {
				if n.Name.Name == sym {
					refs = append(refs, executorClientRef{Line: fset.Position(n.Pos()).Line, Symbol: sym})
					break
				}
			}
		}
		return true
	})
	sort.Slice(refs, func(i, j int) bool { return refs[i].Line < refs[j].Line })
	return refs, nil
}

// calleeNames returns the bare name of a call's callee (the last selector, or a
// plain identifier) and, when it is a package-qualified path, the dotted form.
// A method call on a variable yields a dotted form starting with the variable,
// which never matches a package symbol, and its bare form matches the method
// name.
func calleeNames(e ast.Expr) (bare, dotted string) {
	switch e := e.(type) {
	case *ast.Ident:
		return e.Name, e.Name
	case *ast.SelectorExpr:
		if q, ok := dottedName(e); ok {
			return e.Sel.Name, q
		}
		return e.Sel.Name, ""
	}
	return "", ""
}

func dottedName(e ast.Expr) (string, bool) {
	switch e := e.(type) {
	case *ast.Ident:
		return e.Name, true
	case *ast.SelectorExpr:
		if left, ok := dottedName(e.X); ok {
			return left + "." + e.Sel.Name, true
		}
	}
	return "", false
}
