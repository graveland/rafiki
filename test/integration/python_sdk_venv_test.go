// SPDX-License-Identifier: Apache-2.0

package integration_test

import (
	"bufio"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/multigres/testkit/assert"
)

const sdkUVSync = "sync --quiet --frozen --no-install-project --no-default-groups --group dev --link-mode copy --no-config --no-python-downloads"

type sdkVenvInputs struct {
	manifest []byte
	lock     []byte
}

func (in sdkVenvInputs) cachePath(cache, interpreter string) string {
	// Fixed-size file digests distinguish boundaries, even for arbitrary contents.
	key := fmt.Sprintf("%x:%x:%s:%s:%s:%s", sha256.Sum256(in.manifest), sha256.Sum256(in.lock),
		runtime.GOOS, runtime.GOARCH, interpreter, sdkUVSync)
	return filepath.Join(cache, "rafiki", "test-sdk-venvs", fmt.Sprintf("%x", sha256.Sum256([]byte(key))))
}

var errSDKVenvReady = errors.New("unusable SDK venv ready link")

func buildSDKVenv() (python, skip string, fatal error) {
	uv, err := exec.LookPath("uv")
	if err != nil {
		return "", fmt.Sprintf("sdk/python tests skipped: no uv on PATH (%v); install uv, or set RAFIKI_TEST_SDK_PYTHON to an interpreter with httpx and pytest", err), nil
	}
	python, err = prepareSDKVenv(uv)
	if errors.Is(err, errSDKVenvReady) {
		return "", "", err
	}
	if err != nil {
		return "", fmt.Sprintf("sdk/python tests skipped: could not prepare the SDK Python environment: %v", err), nil
	}
	return python, "", nil
}

func prepareSDKVenv(uv string) (string, error) {
	cache, err := os.UserCacheDir()
	if err != nil {
		return "", err
	}
	// Run uv against the bytes used for the key, not an editable worktree.
	project, err := os.MkdirTemp("", "rafiki-python-sdk-inputs-")
	if err != nil {
		return "", err
	}
	defer os.RemoveAll(project)
	sdk := filepath.Join(repoRoot, "sdk", "python")
	var in sdkVenvInputs
	for name, content := range map[string]*[]byte{"pyproject.toml": &in.manifest, "uv.lock": &in.lock} {
		*content, err = os.ReadFile(filepath.Join(sdk, name))
		if err != nil {
			return "", err
		}
		if err = os.WriteFile(filepath.Join(project, name), *content, 0o600); err != nil {
			return "", err
		}
	}

	findArgs := []string{"python", "find", "--system", "--resolve-links", "--no-config"}
	if requested := os.Getenv("UV_PYTHON"); requested != "" {
		findArgs = append(findArgs, "--", requested)
	}
	out, err := sdkUVCommand(uv, project, findArgs...).Output()
	if err != nil {
		var exit *exec.ExitError
		if errors.As(err, &exit) {
			return "", fmt.Errorf("uv python find: %w: %s", err, strings.TrimSpace(string(exit.Stderr)))
		}
		return "", fmt.Errorf("uv python find: %w", err)
	}
	base := strings.TrimSpace(string(out))
	info, err := os.Stat(base)
	if err != nil {
		return "", err
	}
	// The executable path and metadata distinguish version/ABI installations,
	// including an interpreter replaced in place by the system package manager.
	interpreter := sdkInterpreterIdentity(base, info)
	return publishSDKVenv(in.cachePath(cache, interpreter), func(venv string) error {
		args := append(strings.Fields(sdkUVSync), "--python", base)
		cmd := sdkUVCommand(uv, project, args...)
		cmd.Env = append(cmd.Env, "UV_PROJECT_ENVIRONMENT="+venv)
		if out, err := cmd.CombinedOutput(); err != nil {
			return fmt.Errorf("uv sync: %w: %s", err, strings.TrimSpace(string(out)))
		}
		return nil
	})
}

func sdkInterpreterIdentity(base string, info fs.FileInfo) string {
	return fmt.Sprintf("%q:%d:%d", base, info.Size(), info.ModTime().UnixNano())
}

func sdkUVCommand(uv, project string, args ...string) *exec.Cmd {
	cmd := exec.Command(uv, args...)
	cmd.Dir = project
	for _, value := range os.Environ() {
		name, _, _ := strings.Cut(value, "=")
		switch name {
		case "VIRTUAL_ENV", "CONDA_PREFIX", "PYTHONHOME", "PYTHONPATH":
		case "UV_CACHE_DIR", "UV_OFFLINE", "UV_SYSTEM_CERTS":
			cmd.Env = append(cmd.Env, value)
		default:
			// Ambient uv options must not change the dependencies installed for
			// this cache key. Network and certificate settings may still apply.
			if !strings.HasPrefix(name, "UV_") {
				cmd.Env = append(cmd.Env, value)
			}
		}
	}
	return cmd
}

// publishSDKVenv never resyncs a published environment. Build at a unique
// permanent path (venv scripts embed that path), then atomically publish its
// relative symlink. Identical keys may build in parallel, but losers discard
// only their own candidates. A failed or interrupted build cannot edit a live
// environment or advertise a partial one.
func publishSDKVenv(root string, syncVenv func(string) error) (string, error) {
	ready := filepath.Join(root, "ready")
	resolve := func() (string, error) {
		name, err := os.Readlink(ready)
		if errors.Is(err, fs.ErrNotExist) {
			return "", err
		}
		if err != nil {
			return "", fmt.Errorf("%w %q: %v", errSDKVenvReady, ready, err)
		}
		python, err := exec.LookPath(filepath.Join(root, name, "bin", "python"))
		if err != nil {
			return "", fmt.Errorf("%w %q (target %q): %v", errSDKVenvReady, ready, name, err)
		}
		return python, nil
	}
	// Only an absent ready entry permits a build. An unusable target is not
	// an absent entry, and replacing it could race readers of the old venv.
	if python, err := resolve(); !errors.Is(err, fs.ErrNotExist) {
		return python, err
	}
	if err := os.MkdirAll(root, 0o700); err != nil {
		return "", err
	}
	candidate, err := os.MkdirTemp(root, "env-")
	if err != nil {
		return "", err
	}
	keep := false
	defer func() {
		if !keep {
			_ = os.RemoveAll(candidate)
		}
	}()
	if err := syncVenv(candidate); err != nil {
		return "", err
	}
	if _, err := exec.LookPath(filepath.Join(candidate, "bin", "python")); err != nil {
		return "", err
	}
	if err := os.Symlink(filepath.Base(candidate), ready); errors.Is(err, fs.ErrExist) {
		return resolve()
	} else if err != nil {
		return "", err
	}
	keep = true
	return resolve()
}

func TestPythonSDKVenvBrokenReadyFailsGate(t *testing.T) {
	trackInputsOnce.Do(openBuildInputs)
	ck := assert.NewAborting(t)
	// Isolate the SDK cache without redownloading or rebuilding Go dependencies.
	out, err := exec.CommandContext(t.Context(), "go", "env", "GOCACHE", "GOMODCACHE").Output()
	ck.NoError(err)
	caches := strings.Split(strings.TrimSpace(string(out)), "\n")
	ck.Len(caches, 2)
	t.Setenv("GOCACHE", caches[0])
	t.Setenv("GOMODCACHE", caches[1])

	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("XDG_CACHE_HOME", home)
	t.Setenv("TMPDIR", home)
	t.Setenv("RAFIKI_TEST_SDK_PYTHON", "")
	t.Setenv("PATH", home+string(os.PathListSeparator)+os.Getenv("PATH"))

	// Supply a candidate that can be built but cannot claim an occupied ready
	// link. The subprocess runs the actual SDK gate without needing uv or Python.
	base := filepath.Join(home, "base-python")
	ck.NoError(os.WriteFile(base, []byte("#!/bin/sh\nexit 1\n"), 0o700))
	t.Setenv("SDK_VENV_TEST_BASE", base)
	ck.NoError(os.WriteFile(filepath.Join(home, "uv"), []byte(`#!/bin/sh
set -eu
case "$1" in
    python) printf '%s\n' "$SDK_VENV_TEST_BASE" ;;
    sync) /bin/mkdir "$UV_PROJECT_ENVIRONMENT/bin"
          /bin/ln -s "$SDK_VENV_TEST_BASE" "$UV_PROJECT_ENVIRONMENT/bin/python" ;;
    *) exit 2 ;;
esac
`), 0o700))
	info, err := os.Stat(base)
	ck.NoError(err)
	manifest, err := os.ReadFile(filepath.Join(repoRoot, "sdk", "python", "pyproject.toml"))
	ck.NoError(err)
	lock, err := os.ReadFile(filepath.Join(repoRoot, "sdk", "python", "uv.lock"))
	ck.NoError(err)
	cache, err := os.UserCacheDir()
	ck.NoError(err)
	root := (sdkVenvInputs{manifest: manifest, lock: lock}).cachePath(cache, sdkInterpreterIdentity(base, info))
	ck.NoError(os.MkdirAll(filepath.Join(root, "env-stale", "bin"), 0o700))
	ready := filepath.Join(root, "ready")
	ck.NoError(os.Symlink("env-stale", ready))

	testBin, err := os.Executable()
	ck.NoError(err)
	cmd := exec.CommandContext(t.Context(), testBin, "-test.run=^TestPythonSDKUnitTests$", "-test.v")
	out, err = cmd.CombinedOutput()
	ck.Error(err, "the SDK gate must fail, not skip:\n%s", out)
	ck.True(strings.Contains(string(out), "--- FAIL: TestPythonSDKUnitTests"), "%s", out)
	ck.True(strings.Contains(string(out), "unusable SDK venv ready link"), "%s", out)
	ck.True(strings.Contains(string(out), ready), "%s", out)
	entries, err := os.ReadDir(root)
	ck.NoError(err)
	ck.Len(entries, 2, "do not replace or rebuild a published entry")
	name, err := os.Readlink(ready)
	ck.NoError(err)
	ck.Eq("env-stale", name)
}

func TestPythonSDKVenvIdentity(t *testing.T) {
	ck := assert.NewAborting(t)
	cache := t.TempDir()
	base := sdkVenvInputs{manifest: []byte("manifest a"), lock: []byte("lock a")}
	key := base.cachePath(cache, "python-a")
	ck.Eq(key, (sdkVenvInputs{manifest: []byte("manifest a"), lock: []byte("lock a")}).cachePath(cache, "python-a"))
	ck.NotEq(key, (sdkVenvInputs{manifest: base.manifest, lock: []byte("lock b")}).cachePath(cache, "python-a"))
	ck.NotEq(key, (sdkVenvInputs{manifest: []byte("manifest b"), lock: base.lock}).cachePath(cache, "python-a"))
	ck.NotEq(key, base.cachePath(cache, "python-b"))
}

// An in-flight interpreter defers its dependency read until a second lock
// has been prepared and the original lock has been resolved again.
func TestPythonSDKVenvKeepsRunningInterpreterIsolated(t *testing.T) {
	ck := assert.NewAborting(t)
	cache := t.TempDir()
	in := sdkVenvInputs{manifest: []byte("manifest"), lock: []byte("lock a")}
	a := in.cachePath(cache, "python")
	python, err := publishSDKVenv(a, stubSDKVenv("original"))
	ck.NoError(err)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, python)
	inPipe, err := cmd.StdinPipe()
	ck.NoError(err)
	outPipe, err := cmd.StdoutPipe()
	ck.NoError(err)
	ck.NoError(cmd.Start())
	t.Cleanup(func() { _ = cmd.Wait() })
	reader := bufio.NewReader(outPipe)
	line, err := reader.ReadString('\n')
	ck.NoError(err)
	ck.Eq("ready\n", line)

	in.lock = []byte("lock b")
	other, err := publishSDKVenv(in.cachePath(cache, "python"), stubSDKVenv("other"))
	ck.NoError(err)
	ck.NotEq(python, other)
	cached, err := publishSDKVenv(a, func(string) error { return errors.New("attempted to resync the live venv") })
	ck.NoError(err)
	ck.Eq(python, cached)
	_, err = fmt.Fprintln(inPipe)
	ck.NoError(err)
	ck.NoError(inPipe.Close())
	line, err = reader.ReadString('\n')
	ck.NoError(err)
	ck.Eq("original\n", line)
}

func stubSDKVenv(dependency string) func(string) error {
	return func(dir string) error {
		bin := filepath.Join(dir, "bin")
		if err := os.Mkdir(bin, 0o700); err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(dir, "dependency"), []byte(dependency+"\n"), 0o600); err != nil {
			return err
		}
		return os.WriteFile(filepath.Join(bin, "python"), []byte("#!/bin/sh\nprintf 'ready\\n'\nread -r _\ncat \"${0%/*}/../dependency\"\n"), 0o700)
	}
}

func TestPythonSDKVenvConcurrentPublishUsesOneCompleteCandidate(t *testing.T) {
	ck := assert.NewAborting(t)
	root := filepath.Join(t.TempDir(), "cache-key")
	started := make(chan string, 2)
	release := make(chan struct{})
	t.Cleanup(func() {
		select {
		case <-release:
		default:
			close(release)
		}
	})
	type result struct {
		python string
		err    error
	}
	results := make(chan result, 2)
	for _, payload := range []string{"first", "second"} {
		go func() {
			path, err := publishSDKVenv(root, func(candidate string) error {
				started <- candidate
				<-release
				return stubSDKVenv(payload)(candidate)
			})
			results <- result{path, err}
		}()
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	first, second := receiveSDKVenvTestResult(t, ctx, started), receiveSDKVenvTestResult(t, ctx, started)
	ck.NotEq(first, second, "concurrent syncs must not write to the same environment")
	_, err := os.Lstat(filepath.Join(root, "ready"))
	ck.ErrorIs(err, fs.ErrNotExist, "no partial environment can be observed")
	close(release)
	one, two := receiveSDKVenvTestResult(t, ctx, results), receiveSDKVenvTestResult(t, ctx, results)
	ck.NoError(one.err)
	ck.NoError(two.err)
	ck.Eq(one.python, two.python, "both callers resolve the winning environment")
	entries, err := os.ReadDir(root)
	ck.NoError(err)
	ck.Len(entries, 2, "only the winner and its publication link remain")
}

func receiveSDKVenvTestResult[T any](t *testing.T, ctx context.Context, results <-chan T) T {
	t.Helper()
	select {
	case r := <-results:
		return r
	case <-ctx.Done():
		t.Fatalf("Python SDK venv test did not reach its barrier: %v", ctx.Err())
		var zero T
		return zero
	}
}
