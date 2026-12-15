// SPDX-License-Identifier: Apache-2.0

package integration_test

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"go.graveland.dev/rafiki/pkg/paths"
)

// testExecutorCommand owns the only Start path for a native executor fixture.
// In particular it does not embed *exec.Cmd (which would expose unguarded Run,
// Output and CombinedOutput). The caller owns the scratch's lifetime; pass it
// again only when restarting the same executor.
type testExecutorCommand struct {
	cmd     *exec.Cmd
	scratch string
	Env     []string
	Stderr  io.Writer
	Process *os.Process
}

func newTestExecutorCommand(scratch string, fixtureEnv []string, args ...string) *testExecutorCommand {
	// Inherit executable discovery, not the operator's RAFIKI_*, provider,
	// proxy, git or shell-startup settings. Only the fixture supplies extras.
	env := append([]string{"PATH=" + os.Getenv("PATH")}, fixtureEnv...)
	env = append(env,
		"HOME="+scratch,
		"XDG_CONFIG_HOME="+filepath.Join(scratch, "config"),
		"XDG_DATA_HOME="+filepath.Join(scratch, "data"),
		"XDG_STATE_HOME="+filepath.Join(scratch, "state"),
		"XDG_RUNTIME_DIR="+filepath.Join(scratch, "run"),
		"XDG_CACHE_HOME="+scratch,
		"TMPDIR="+scratch,
		paths.ExecutorEnvFileEnv+"="+filepath.Join(scratch, "unused-executor.env"),
		paths.ExecutorOverridesFileEnv+"="+filepath.Join(scratch, "unused-executor-overrides.env"),
	)
	return &testExecutorCommand{
		cmd:     exec.Command(cliBinary(), append([]string{"executor", "serve"}, args...)...),
		scratch: scratch,
		Env:     env,
	}
}

func (c *testExecutorCommand) Start() error {
	if c.Env == nil {
		return fmt.Errorf("refusing unsafe test executor: explicit environment is required")
	}
	c.cmd.Dir, c.cmd.Env, c.cmd.Stderr = c.scratch, c.Env, c.Stderr
	if err := guardTestExecutor(c.scratch, c.cmd.Args[3:], c.cmd.Environ()); err != nil {
		return fmt.Errorf("refusing unsafe test executor: %w", err)
	}
	if err := c.cmd.Start(); err != nil {
		return err
	}
	c.Process = c.cmd.Process
	return nil
}

func (c *testExecutorCommand) Wait() error { return c.cmd.Wait() }

func guardTestExecutor(scratch string, args, env []string) error {
	// Cmd.Environ uses the same last-entry-wins de-duplication as Start.
	values := make(map[string]string, len(env))
	for _, entry := range env {
		key, value, _ := strings.Cut(entry, "=")
		values[key] = value
	}
	// This fixture supports only the default instance, each in its own tree.
	// Reject profile switches so the guard uses the same resolver as serve.
	if values["RAFIKI_PROFILE"] != "" {
		return fmt.Errorf("RAFIKI_PROFILE must be empty")
	}
	for _, arg := range args {
		if arg == "--profile" || strings.HasPrefix(arg, "--profile=") || (strings.HasPrefix(arg, "-") && !strings.HasPrefix(arg, "--") && strings.Contains(arg, "P")) {
			return fmt.Errorf("profile flags are not supported by the test executor fixture")
		}
	}
	if !filepath.IsAbs(scratch) || filepath.Clean(scratch) != scratch {
		return fmt.Errorf("executor scratch must be absolute")
	}
	// A platform temp parent can be a symlink (e.g. macOS /tmp). Accept that
	// prefix, but inspect only descendants of this private root, never paths
	// outside it. Refuse symlinks inside the tree, including dangling links.
	if info, err := os.Lstat(scratch); err != nil || !info.IsDir() {
		return fmt.Errorf("executor scratch must be an existing directory, not a symlink")
	}
	root, err := filepath.EvalSymlinks(scratch)
	if err != nil {
		return fmt.Errorf("resolve executor scratch: %w", err)
	}
	check := func(name, path string) error {
		rel, err := filepath.Rel(scratch, path)
		if !filepath.IsAbs(path) || filepath.Clean(path) != path || err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
			return fmt.Errorf("%s is outside executor scratch", name)
		}
		resolved := root
		for part := range strings.SplitSeq(rel, string(filepath.Separator)) {
			resolved = filepath.Join(resolved, part)
			fi, err := os.Lstat(resolved)
			if os.IsNotExist(err) { // remaining components cannot exist yet
				return nil
			}
			if err != nil {
				return fmt.Errorf("check %s: %w", name, err)
			}
			if fi.Mode()&os.ModeSymlink != 0 {
				return fmt.Errorf("%s traverses a symlink in executor scratch", name)
			}
		}
		return nil
	}
	dataDir := paths.DefaultDataDirForEnv(func(key string) string { return values[key] })
	if err := check("resolved executor data directory", dataDir); err != nil {
		return err
	}
	for _, name := range []string{"HOME", "XDG_CONFIG_HOME", "XDG_DATA_HOME", "XDG_STATE_HOME", "XDG_RUNTIME_DIR", "XDG_CACHE_HOME", "TMPDIR"} {
		if err := check(name, values[name]); err != nil {
			return err
		}
	}
	// An env file can rewrite XDG after Start, so merely isolating the initial
	// env is not enough. The fixture explicitly selects absent scratch files.
	for _, name := range []string{paths.ExecutorEnvFileEnv, paths.ExecutorOverridesFileEnv} {
		if err := check(name, values[name]); err != nil {
			return err
		}
		if _, err := os.Lstat(values[name]); !os.IsNotExist(err) {
			return fmt.Errorf("%s must point to an absent file in executor scratch", name)
		}
	}
	return nil
}

// TestExecutorCommandGuardRejectsUnsafeEnv exercises the actual fixture Start
// entry point. Even if the guard regresses, an intentionally nonexistent
// executable makes it impossible for this test to launch anything.
func TestExecutorCommandGuardRejectsUnsafeEnv(t *testing.T) {
	t.Parallel()
	outside := t.TempDir() // stand-in for an operator's HOME; never use the real one
	for _, tc := range []struct {
		name string
		edit func(*testExecutorCommand)
		want string
	}{
		{"host fallback", func(c *testExecutorCommand) {
			c.Env = append(c.Env, "HOME="+outside, "XDG_DATA_HOME=")
		}, "resolved executor data directory is outside"},
		{"missing XDG data even with safe HOME", func(c *testExecutorCommand) {
			c.Env = slices.DeleteFunc(c.Env, func(s string) bool { return strings.HasPrefix(s, "XDG_DATA_HOME=") })
		}, "XDG_DATA_HOME is outside"},
		{"later XDG data entry wins", func(c *testExecutorCommand) {
			c.Env = append(c.Env, "XDG_DATA_HOME="+outside)
		}, "resolved executor data directory is outside"},
		{"symlink in resolved data path", func(c *testExecutorCommand) {
			link := filepath.Join(c.scratch, "data")
			if err := os.Symlink(outside, link); err != nil {
				t.Fatal(err)
			}
		}, "resolved executor data directory traverses a symlink"},
		{"parent environment fallback", func(c *testExecutorCommand) { c.Env = nil }, "refusing unsafe test executor"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newTestExecutorCommand(t.TempDir(), nil)
			if err := guardTestExecutor(c.scratch, nil, c.Env); err != nil {
				t.Fatalf("unmodified fixture should pass: %v", err)
			}
			c.cmd.Path = filepath.Join(c.scratch, "never-exists")
			tc.edit(c)
			if err := c.Start(); err == nil || !strings.Contains(err.Error(), tc.want) || c.Process != nil {
				t.Fatalf("wanted pre-Start refusal %q, got %v (process %v)", tc.want, err, c.Process)
			}
		})
	}
}

// checkTestCLICallSites runs before TestMain builds or runs fixtures, including
// filtered runs. Account for accesses to the binary itself, not just literal
// argv: a split argv builder or a cliBinary alias would otherwise evade it.
func checkTestCLICallSites(dir string) error {
	allowed := map[string]int{
		"buildinputs_test.go:cliBinary:cliBinary":                   1, // declaration
		"buildinputs_test.go:cliBinary:cliPath":                     1, // tracked build path
		"integration_test.go::cliPath":                              1, // declaration
		"integration_test.go:TestMain:cliPath":                      1, // set after build
		"cli_integration_test.go:cliCmdContextIn:cliBinary":         1, // runtime rejects executor serve
		"executor_command_test.go:newTestExecutorCommand:cliBinary": 1, // guarded launch
	}
	// The Python SDK fixture links the CLI for the SDK's executable lookup.
	// Pin that call site's enclosing function as well.
	allowed["python_sdk_test.go:sdkBinDir:cliBinary"] = 1
	files, err := filepath.Glob(filepath.Join(dir, "*.go"))
	if err != nil {
		return err
	}
	fset := token.NewFileSet()
	for _, file := range files {
		parsed, err := parser.ParseFile(fset, file, nil, 0)
		if err != nil {
			return err
		}
		for _, decl := range parsed.Decls {
			var fn string
			if d, ok := decl.(*ast.FuncDecl); ok {
				fn = d.Name.Name
			}
			var invalid *ast.Ident
			ast.Inspect(decl, func(n ast.Node) bool {
				id, ok := n.(*ast.Ident)
				if !ok || (id.Name != "cliBinary" && id.Name != "cliPath") || invalid != nil {
					return invalid == nil
				}
				key := filepath.Base(file) + ":" + fn + ":" + id.Name
				if allowed[key] == 0 {
					invalid = id
					return false
				}
				allowed[key]--
				return true
			})
			if invalid != nil {
				return fmt.Errorf("%s: unreviewed %s access; use cliCmd or newTestExecutorCommand", fset.Position(invalid.Pos()), invalid.Name)
			}
		}
	}
	for key, remaining := range allowed {
		if remaining != 0 {
			return fmt.Errorf("missing CLI binary access %s; update the fixture inventory", key)
		}
	}
	return nil
}
