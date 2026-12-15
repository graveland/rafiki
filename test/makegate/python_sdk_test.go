// SPDX-License-Identifier: Apache-2.0

package makegate_test

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/multigres/testkit/assert"
)

// Exercise the actual recipe (not a text pattern or make -n) with inert Go
// commands. Read the source during the test so Go rechecks it on cache hits.
func TestPythonSDKMakeGate(t *testing.T) {
	// The SDK gate runs in a recursive make, which exits 2 when its Go command fails.
	const sdkFailure = "Python SDK gate failed (exit 2)"
	const suiteFailure = "Go suite failed (exit 8)"
	for _, tt := range []struct {
		name, sdkExit, suiteExit string
		wantFailures             []string
	}{
		{"success", "0", "0", nil},
		{"SDK fails", "7", "0", []string{sdkFailure}},
		{"Go suite fails", "0", "8", []string{suiteFailure}},
		{"both fail", "7", "8", []string{sdkFailure, suiteFailure}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			copyFixture(t, dir, "../../Makefile")
			goBin := writeFixture(t, dir, "go", `#!/bin/sh
printf 'go-call: %s\n' "$*"
case " $* " in
    *' ./test/integration '*) exit "$SDK_EXIT" ;;
    *' ./... '*) exit "$SUITE_EXIT" ;;
    *) exit 99 ;;
esac
`, 0o700)
			cmd := exec.CommandContext(t.Context(), "make", "-s", "--no-print-directory", "test", "GO="+goBin)
			cmd.Dir = dir
			// Do not source the developer's .env or inherit MAKEFLAGS/GOFLAGS.
			cmd.Env = []string{"PATH=" + dir + string(os.PathListSeparator) + os.Getenv("PATH"), "SDK_EXIT=" + tt.sdkExit, "SUITE_EXIT=" + tt.suiteExit}
			out, err := cmd.CombinedOutput()
			t.Logf("make test: %v\n%s", err, out)
			var calls, failures []string
			for line := range strings.SplitSeq(string(out), "\n") {
				if args, ok := strings.CutPrefix(line, "go-call: "); ok {
					calls = append(calls, args)
				}
				if strings.HasPrefix(line, "Python SDK gate failed") || strings.HasPrefix(line, "Go suite failed") {
					failures = append(failures, line)
				}
			}
			ck := assert.NewCollecting(t)
			ck.EqDiff([]string{"test -race -count=1 -v -run ^TestPythonSDKUnitTests$ ./test/integration", "test -race -timeout 20m ./..."}, calls)
			ck.EqDiff(tt.wantFailures, failures)
			if tt.sdkExit == "0" && tt.suiteExit == "0" {
				ck.NoError(err)
			} else {
				ck.Error(err)
			}
		})
	}
}

func TestPythonSDKCacheScriptRejectsInitialReplay(t *testing.T) {
	dir := t.TempDir()
	script := copyFixture(t, dir, "../integration/check-python-sdk-venv-cache.sh")
	goBin := writeFixture(t, dir, "go", `#!/bin/sh
case "$1" in
    env) printf '%s\n' "$PWD" ;;
    test)
        echo 'SDK unit pytest executed 62 passing tests'
        echo 'ok example/test/integration (cached)'
        ;;
    *) exit 99 ;;
esac
`, 0o700)
	writeFixture(t, dir, "uv", "#!/bin/sh\nprintf '%s\\n' /unused/python\n", 0o700)
	cmd := exec.CommandContext(t.Context(), "bash", script)
	cmd.Dir = dir
	cmd.Env = []string{"PATH=" + dir + string(os.PathListSeparator) + os.Getenv("PATH"), "GO=" + goBin, "TMPDIR=" + dir}
	out, err := cmd.CombinedOutput()
	ck := assert.NewCollecting(t)
	ck.Error(err)
	ck.StrContains(string(out), "initial SDK run reused a cached test result")
}

func copyFixture(t *testing.T, dir, source string) string {
	t.Helper()
	data, err := os.ReadFile(source)
	assert.NewAborting(t).NoError(err)
	return writeFixture(t, dir, filepath.Base(source), string(data), 0o600)
}

func writeFixture(t *testing.T, dir, name, content string, mode os.FileMode) string {
	t.Helper()
	path := filepath.Join(dir, name)
	assert.NewAborting(t).NoError(os.WriteFile(path, []byte(content), mode))
	return path
}
