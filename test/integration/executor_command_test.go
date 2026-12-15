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
	unguardedCmd *exec.Cmd
	scratch      string
	Env          []string
	Stderr       io.Writer
	Process      *os.Process
}

func newTestExecutorCommand(scratch string, fixtureEnv []string, args ...string) *testExecutorCommand {
	// Inherit executable discovery, not the operator's RAFIKI_*, provider,
	// proxy, git or shell-startup settings. Only the fixture supplies extras.
	env := append([]string{"PATH=" + os.Getenv("PATH")}, fixtureEnv...)
	env = append(env, testProcessRoots(scratch, filepath.Join(scratch, "config"))...)

	return &testExecutorCommand{
		unguardedCmd: exec.Command(cliBinary(), append([]string{"executor", "serve"}, args...)...),
		scratch:      scratch,
		Env:          env,
	}
}

func (c *testExecutorCommand) Start() error {
	if c.Env == nil {
		return fmt.Errorf("refusing unsafe test executor: explicit environment is required")
	}
	cmd := c.unguardedCmd
	cmd.Dir, cmd.Env, cmd.Stderr = c.scratch, c.Env, c.Stderr
	if err := guardTestExecutor(c.scratch, cmd.Args[3:], cmd.Environ()); err != nil {
		return fmt.Errorf("refusing unsafe test executor: %w", err)
	}
	if err := cmd.Start(); err != nil {
		return err
	}
	c.Process = cmd.Process
	return nil
}

func (c *testExecutorCommand) Wait() error { return c.unguardedCmd.Wait() }

// testProcessRoots pins the roots shared by CLI, SDK and native executor
// fixtures. Keep the cache and temporary sockets directly under scratch.
func testProcessRoots(scratch, configDir string) []string {
	return []string{
		"HOME=" + scratch,
		"XDG_CONFIG_HOME=" + configDir,
		"XDG_DATA_HOME=" + filepath.Join(scratch, "data"),
		"XDG_STATE_HOME=" + filepath.Join(scratch, "state"),
		"XDG_RUNTIME_DIR=" + filepath.Join(scratch, "run"),
		"XDG_CACHE_HOME=" + scratch,
		"TMPDIR=" + scratch,
		// Do not allow a host override file to redirect a descendant.
		paths.ExecutorEnvFileEnv + "=" + filepath.Join(scratch, "unused-executor.env"),
		paths.ExecutorOverridesFileEnv + "=" + filepath.Join(scratch, "unused-executor-overrides.env"),
	}
}

func testProcessEnvValues(env []string) map[string]string {
	values := make(map[string]string, len(env))
	for _, entry := range env {
		key, value, _ := strings.Cut(entry, "=")
		values[key] = value
	}
	return values
}

func guardTestExecutor(scratch string, args, env []string) error {
	// Cmd.Environ uses the same last-entry-wins de-duplication as Start.
	values := testProcessEnvValues(env)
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
	type guardCase struct {
		name string
		edit func(*testing.T, *testExecutorCommand)
		want string
	}
	cases := []guardCase{
		{"host fallback", func(_ *testing.T, c *testExecutorCommand) {
			c.Env = append(c.Env, "HOME="+outside, "XDG_DATA_HOME=")
		}, "resolved executor data directory is outside"},
		{"missing XDG data even with safe HOME", func(_ *testing.T, c *testExecutorCommand) {
			c.Env = slices.DeleteFunc(c.Env, func(s string) bool { return strings.HasPrefix(s, "XDG_DATA_HOME=") })
		}, "XDG_DATA_HOME is outside"},
		{"later XDG data entry wins", func(_ *testing.T, c *testExecutorCommand) {
			c.Env = append(c.Env, "XDG_DATA_HOME="+outside)
		}, "resolved executor data directory is outside"},
		{"symlink in resolved data path", func(t *testing.T, c *testExecutorCommand) {
			link := filepath.Join(c.scratch, "data")
			if err := os.Symlink(outside, link); err != nil {
				t.Fatal(err)
			}
		}, "resolved executor data directory traverses a symlink"},
		{"parent environment fallback", func(_ *testing.T, c *testExecutorCommand) { c.Env = nil }, "refusing unsafe test executor"},
		{"profile from env", func(_ *testing.T, c *testExecutorCommand) {
			c.Env = append(c.Env, "RAFIKI_PROFILE=operator")
		}, "RAFIKI_PROFILE must be empty"},
		{"relative scratch", func(_ *testing.T, c *testExecutorCommand) {
			c.scratch = "relative"
		}, "executor scratch must be absolute"},
		{"unclean scratch", func(_ *testing.T, c *testExecutorCommand) {
			c.scratch += "/."
		}, "executor scratch must be absolute"},
	}
	for _, name := range []string{"HOME", "XDG_CONFIG_HOME", "XDG_STATE_HOME", "XDG_RUNTIME_DIR", "XDG_CACHE_HOME", "TMPDIR"} {
		cases = append(cases, guardCase{name + " outside scratch", func(_ *testing.T, c *testExecutorCommand) {
			c.Env = append(c.Env, name+"="+outside)
		}, name + " is outside"})
	}
	for _, name := range []string{paths.ExecutorEnvFileEnv, paths.ExecutorOverridesFileEnv} {
		cases = append(cases, guardCase{name + " existing", func(t *testing.T, c *testExecutorCommand) {
			file := testProcessEnvValues(c.Env)[name]
			if err := os.WriteFile(file, nil, 0o600); err != nil {
				t.Fatal(err)
			}
		}, name + " must point to an absent file"})
	}
	for _, args := range [][]string{{"-P", "operator"}, {"--profile", "operator"}, {"--profile=operator"}} {
		cases = append(cases, guardCase{args[0], func(_ *testing.T, c *testExecutorCommand) {
			c.unguardedCmd.Args = append(c.unguardedCmd.Args, args...)
		}, "profile flags are not supported"})
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := newTestExecutorCommand(t.TempDir(), nil)
			if err := guardTestExecutor(c.scratch, nil, c.Env); err != nil {
				t.Fatalf("unmodified fixture should pass: %v", err)
			}
			c.unguardedCmd.Path = filepath.Join(c.scratch, "never-exists")
			tc.edit(t, c)
			if err := c.Start(); err == nil || !strings.HasPrefix(err.Error(), "refusing unsafe test executor") || !strings.Contains(err.Error(), tc.want) || c.Process != nil {
				t.Fatalf("wanted pre-Start refusal %q, got %v (process %v)", tc.want, err, c.Process)
			}
		})
	}
}

// checkTestCLICallSites runs before TestMain builds or runs fixtures, including
// filtered runs. Account for accesses to the binary itself, not just literal
// argv: a split argv builder or a cliBinary alias would otherwise evade it.
// Likewise, inventory every access to the raw command, including aliases,
// so only the guarded wrapper can launch it.
func checkTestCLICallSites(dir string) error {
	allowed := map[string]int{
		"buildinputs_test.go:cliBinary:cliBinary":                                        1, // declaration
		"buildinputs_test.go:cliBinary:cliPath":                                          1, // tracked build path
		"integration_test.go::cliPath":                                                   1, // declaration
		"integration_test.go:TestMain:cliPath":                                           1, // set after build
		"cli_integration_test.go:cliCmdContextIn:cliBinary":                              1, // runtime rejects executor serve
		"executor_command_test.go:newTestExecutorCommand:cliBinary":                      1, // guarded launch
		"executor_command_test.go::unguardedCmd":                                         1, // field declaration
		"executor_command_test.go:newTestExecutorCommand:unguardedCmd":                   1,
		"executor_command_test.go:Start:unguardedCmd":                                    1,
		"executor_command_test.go:Wait:unguardedCmd":                                     1,
		"executor_command_test.go:TestExecutorCommandGuardRejectsUnsafeEnv:unguardedCmd": 3, // inert argv / executable edits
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
				if !ok || (id.Name != "cliBinary" && id.Name != "cliPath" && id.Name != "unguardedCmd") || invalid != nil {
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
			return fmt.Errorf("missing CLI fixture access %s; update the fixture inventory", key)
		}
	}
	return nil
}

// Parse representative bypasses without compiling or executing them. Include
// an extra use inside the wrapper file so a file-wide exemption cannot pass.
func TestExecutorCommandInventoryRejectsRawAccess(t *testing.T) {
	for _, tc := range []struct{ file, access string }{
		{"caller_test.go", "c.unguardedCmd.Start()"},
		{"caller_test.go", "c.unguardedCmd.Run()"},
		{"caller_test.go", "c.unguardedCmd.Output()"},
		{"caller_test.go", "c.unguardedCmd.CombinedOutput()"},
		{"executor_command_test.go", "raw := c.unguardedCmd; raw.Run()"},
	} {
		t.Run(tc.access, func(t *testing.T) {
			dir := t.TempDir()
			source := "package integration_test\nfunc bypass(c *testExecutorCommand) { " + tc.access + " }\n"
			if err := os.WriteFile(filepath.Join(dir, tc.file), []byte(source), 0o600); err != nil {
				t.Fatal(err)
			}
			if err := checkTestCLICallSites(dir); err == nil || !strings.Contains(err.Error(), "unreviewed unguardedCmd access") {
				t.Fatalf("wanted raw command access refusal, got %v", err)
			}
		})
	}
}
