// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"go.graveland.dev/rafiki/internal/launchevidence"
	"go.graveland.dev/rafiki/pkg/paths"
)

func isolateServeLaunch(t *testing.T) {
	t.Helper()
	isolateProfiles(t)
	t.Cleanup(paths.ResetInstanceForTest)
	for _, key := range []string{paths.ExecutorEnvFileEnv, paths.ExecutorOverridesFileEnv, "RAFIKI_ENROLL_TOKEN", "RAFIKI_EXECUTOR_PYMODULE_GIT_SYNC"} {
		t.Setenv(key, "")
	}
	t.Setenv("RAFIKI_EXECUTOR_CREDENTIAL", "fixture-credential")
}

// The terminal response is a synchronous witness that serve reached its real
// reverse dial; no rafikid, database, or external network is involved.
func serveLaunchDialFixture(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "rafiki-launch-") // sun_path is short on macOS
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	sock := filepath.Join(dir, "dial.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer fixture-credential" {
			http.Error(w, "unexpected credential", http.StatusBadRequest)
			return
		}
		http.Error(w, "fixture refused upgrade", http.StatusUnauthorized)
	}), ReadHeaderTimeout: 5 * time.Second}
	done := make(chan struct{})
	go func() { defer close(done); _ = srv.Serve(ln) }()
	t.Cleanup(func() { _ = srv.Close(); <-done })
	return sock
}

func runServeLaunch(t *testing.T, sock string, flags ...string) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	cmd := newRootCmd()
	cmd.SetArgs(append([]string{"executor", "serve", "--connect-socket", sock, "--root", t.TempDir(), "--no-lsp"}, flags...))
	return cmd.ExecuteContext(ctx)
}

func TestExecutorServeScriptOnlyDialsWithUncreatableDataDir(t *testing.T) {
	isolateServeLaunch(t)
	// A regular-file ancestor guarantees ENOTDIR even when tests run as root.
	blocked := filepath.Join(t.TempDir(), "not-a-directory")
	if err := os.WriteFile(blocked, []byte("immutable fixture"), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("XDG_DATA_HOME", blocked)
	if err := runServeLaunch(t, serveLaunchDialFixture(t), "--launch", "script"); err == nil || !strings.Contains(err.Error(), "fixture refused upgrade") {
		t.Fatalf("script-only serve did not dial: %v", err)
	}
}

func TestExecutorServeLaunchRecovery(t *testing.T) {
	boot, err := launchevidence.BootID()
	if err != nil {
		t.Skipf("no boot identity for the evidence sweep fixture: %v", err)
	}
	// Deliberately from a different boot: the sweep can delete this record
	// without ever inspecting or signalling the PID, even if it is live.
	oldBoot := "11111111-1111-4111-8111-111111111111"
	if oldBoot == boot {
		oldBoot = "22222222-2222-4222-8222-222222222222"
	}
	for _, tc := range []struct {
		name    string
		flags   []string
		claude  bool
		invalid bool
	}{
		{name: "default"},
		{name: "script", flags: []string{"--launch=script"}},
		{name: "claude", flags: []string{"--launch=claude"}, claude: true},
		{name: "mixed", flags: []string{"--launch=script", "--launch=claude"}, claude: true},
		{name: "mixed-claude-first", flags: []string{"--launch=claude", "--launch=script"}, claude: true},
		{name: "unknown", flags: []string{"--launch=claude", "--launch=other"}, invalid: true},
		{name: "empty", flags: []string{"--launch="}, invalid: true},
		{name: "comma-separated", flags: []string{"--launch=script,claude"}, invalid: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			isolateServeLaunch(t)
			fakeClaude(t)
			dir := paths.DataDir()
			if err := os.MkdirAll(dir, 0700); err != nil {
				t.Fatal(err)
			}
			evidence := filepath.Join(dir, "claude-launches")
			record := launchevidence.Record{Key: launchevidence.Key{ChildID: "c_stale", LaunchID: "33333333-3333-4333-8333-333333333333"}, BootID: oldBoot, PID: 2, Start: 1}
			if err := record.Write(evidence); err != nil {
				t.Fatal(err)
			}
			sock := serveLaunchDialFixture(t)
			lockPath := filepath.Join(dir, "executor.lock")
			if tc.claude {
				heldLock, err := ownExecutorInstance(dir, -1)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = heldLock.Close() })
				if err := runServeLaunch(t, sock, tc.flags...); err == nil || !strings.Contains(err.Error(), "instance already held") {
					t.Fatalf("second Claude-capable instance not refused: %v", err)
				}
				if _, err := launchevidence.Read(record.Path(evidence)); err != nil {
					t.Fatalf("refused instance touched recovery evidence: %v", err)
				}
				if err := heldLock.Close(); err != nil {
					t.Fatal(err)
				}
				// Require the following successful start to create its own lock.
				if err := os.Remove(lockPath); err != nil {
					t.Fatal(err)
				}
			}
			want := "fixture refused upgrade"
			if tc.invalid {
				want = "invalid --launch"
			}
			if err := runServeLaunch(t, sock, tc.flags...); err == nil || !strings.Contains(err.Error(), want) {
				t.Fatalf("wanted %q, got %v", want, err)
			}
			if tc.claude {
				if _, err := os.Stat(lockPath); err != nil {
					t.Fatalf("Claude-capable serve skipped lock: %v", err)
				}
				if _, err := os.Stat(record.Path(evidence)); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("stale evidence was not swept: %v", err)
				}
			} else {
				if _, err := os.Stat(lockPath); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("created a lock without Claude: %v", err)
				}
				if got, err := launchevidence.Read(record.Path(evidence)); err != nil || got != record {
					t.Fatalf("changed evidence without Claude: %+v, %v", got, err)
				}
			}
		})
	}
}

func TestExecutorServeStdioSkipsLaunchRecovery(t *testing.T) {
	isolateServeLaunch(t)
	t.Setenv("RAFIKI_EXECUTOR_CREDENTIAL", "")
	blocked := filepath.Join(t.TempDir(), "not-a-directory")
	if err := os.WriteFile(blocked, nil, 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("XDG_DATA_HOME", blocked)
	stdin, logger := os.Stdin, slog.Default()
	os.Stdin = emptyPipe(t)
	t.Cleanup(func() { os.Stdin = stdin; slog.SetDefault(logger) })
	cmd := newRootCmd()
	cmd.SetArgs([]string{"executor", "serve", "--stdio", "--install-id", "fixture", "--no-lsp", "--root", t.TempDir(), "--launch=claude"})
	if err := cmd.ExecuteContext(t.Context()); err == nil || !strings.Contains(err.Error(), "reading the ticket from stdin") {
		t.Fatalf("stdio did not reach its existing ticket reader: %v", err)
	}
}

func TestExecutorServeClosesInheritedLockWithoutUnlockingParent(t *testing.T) {
	isolateServeLaunch(t)
	t.Setenv("RAFIKI_EXECUTOR_CREDENTIAL", "")
	dir := paths.DataDir()
	parent, held, err := acquireInstanceLock(dir)
	if err != nil || !held {
		t.Fatalf("parent flock: held %v, err %v", held, err)
	}
	defer parent.Close()
	lockFD, err := unix.Dup(int(parent.Fd()))
	if err != nil {
		t.Fatal(err)
	}
	ticket := emptyPipe(t)
	ticketFD, err := unix.Dup(int(ticket.Fd()))
	if err != nil {
		_ = unix.Close(lockFD)
		t.Fatal(err)
	}
	// The empty pipe stops the real detached-child path before any dial.
	cmd := newRootCmd()
	cmd.SetArgs([]string{"executor", "serve", "--connect=127.0.0.1:1", "--install-id=fixture", fmt.Sprintf("--ticket-fd=%d", ticketFD), fmt.Sprintf("--lock-fd=%d", lockFD)})
	if err := cmd.ExecuteContext(t.Context()); err == nil || !strings.Contains(err.Error(), "no install ticket on fd") {
		t.Fatalf("detached child did not adopt lock then read ticket: %v", err)
	}
	for _, fd := range []int{lockFD, ticketFD} {
		if err := requireOpenDescriptor(fd); !errors.Is(err, unix.EBADF) {
			t.Errorf("inherited fd %d still open: %v", fd, err)
		}
	}
	contender, held, err := acquireInstanceLock(dir)
	if contender != nil {
		contender.Close()
	}
	if held || err != nil {
		t.Fatalf("child exit released parent's flock: held %v, err %v", held, err)
	}
}
