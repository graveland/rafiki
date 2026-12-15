// SPDX-License-Identifier: Apache-2.0

//go:build darwin || linux

package main

import (
	"context"
	"crypto/sha256"
	"fmt"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/google/uuid"
	"golang.org/x/sys/unix"

	"go.graveland.dev/rafiki/internal/launchevidence"
	"go.graveland.dev/rafiki/pkg/adminpb"
	"go.graveland.dev/rafiki/pkg/adminpb/adminpbconnect"
	"go.graveland.dev/rafiki/pkg/daraja"
	"go.graveland.dev/rafiki/pkg/darajapb"
	"go.graveland.dev/rafiki/pkg/darajapool"
	"go.graveland.dev/rafiki/pkg/executor"
	"go.graveland.dev/rafiki/pkg/paths"
)

type evidenceAdminClient struct {
	adminpbconnect.AdminServiceClient
}

func (c evidenceAdminClient) AdminClientFor(string) (adminpbconnect.AdminServiceClient, error) {
	return c.AdminServiceClient, nil
}

func TestManagedLaunchEvidence(t *testing.T) {
	for _, mode := range []string{"ack", "lost-ack", "host-crash", "record-failure", "no-id"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			dir := t.TempDir()
			launchDir := filepath.Join(dir, "launches")
			if mode == "record-failure" {
				if err := os.WriteFile(launchDir, []byte("blocked"), 0600); err != nil {
					t.Fatal(err)
				}
			}
			shell := func(name, body string) string {
				t.Helper()
				p := filepath.Join(dir, name)
				if err := os.WriteFile(p, []byte("#!/bin/sh\n"+body+"\n"), 0700); err != nil {
					t.Fatal(err)
				}
				return p
			}
			// Re-exec the current Go test binary (contains every CLI build input).
			self := shell("rafiki", "exec "+strconv.Quote(os.Args[0])+` -test.run='^TestDarajaLifelineHelper$' -- "$@"`)
			session := uuid.NewString()
			var gate *os.File
			if mode == "lost-ack" {
				fifo := filepath.Join(dir, "shutdown-gate")
				if err := unix.Mkfifo(fifo, 0600); err != nil {
					t.Fatal(err)
				}
				fd, err := unix.Open(fifo, unix.O_RDWR|unix.O_CLOEXEC|unix.O_NONBLOCK, 0)
				if err != nil {
					t.Fatal(err)
				}
				gate = os.NewFile(uintptr(fd), fifo)
				defer gate.Close()
			}
			binary := shell("claude", fmt.Sprintf(`printf '%%s\n' '{"type":"system","subtype":"init","session_id":"%s"}'; while read -r line; do :; done`, session))
			if gate != nil {
				binary = shell("gated-claude", fmt.Sprintf(`printf '%%s\n' '{"type":"system","subtype":"init","session_id":"%s"}'; while read -r line; do :; done; : > "%s"; read -r line < "%s"`, session, filepath.Join(dir, "saw-eof"), gate.Name()))
			}
			if mode == "host-crash" {
				binary = shell("survivor", fmt.Sprintf(`printf '%%s\n' '{"type":"system","subtype":"init","session_id":"%s"}'; exec /bin/sleep 40`, session))
			}
			pool := darajapool.New(darajapool.NewRegistry())
			listener := httptest.NewTLSServer(pool.UpgradeHandler())
			defer listener.Close()
			addr := strings.TrimPrefix(listener.URL, "https://")
			opts := executor.AdminOptions{SelfBinary: self, ChildBinary: binary, LaunchKinds: []string{"claude"}, SocketDir: dir, LaunchDir: launchDir, ConnectAddr: addr,
				PinCert: fmt.Sprintf("%x", sha256.Sum256(listener.Certificate().Raw)), Env: append(os.Environ(), lifelineMode+"=host", "GORACE=atexit_sleep_ms=0")}
			admin := executor.NewAdminServer(opts)
			defer admin.Close()
			_, h := admin.Routes()
			wire := httptest.NewServer(h)
			defer wire.Close()
			client := adminpbconnect.NewAdminServiceClient(wire.Client(), wire.URL)
			key := launchevidence.Key{ChildID: "c_evidence", LaunchID: uuid.NewString()}
			spec := &darajapb.ChildSpec{Kind: darajapb.Kind_KIND_CLAUDE, Claude: &darajapb.ClaudeParams{}}
			launchID := key.LaunchID
			if mode == "no-id" {
				launchID = ""
			}
			params := darajapool.LaunchParams{ExecPool: evidenceAdminClient{client}, Pool: pool, Registry: pool.Reg(), DialAddr: addr, ExecutorID: "native", ChildID: key.ChildID, LaunchID: launchID, Cwd: dir, Spec: spec}
			result, err := darajapool.Launch(ctx, params)
			if err != nil {
				t.Fatal(err)
			}
			runner := result.NewRunner(pool)
			query := func(cli adminpbconnect.AdminServiceClient, k launchevidence.Key) bool {
				t.Helper()
				resp, err := cli.QueryLaunch(ctx, connect.NewRequest(&adminpb.QueryLaunchRequest{ChildId: k.ChildID, LaunchId: k.LaunchID}))
				if err != nil {
					t.Fatal(err)
				}
				if resp.Msg.GetChildId() != k.ChildID || resp.Msg.GetLaunchId() != k.LaunchID {
					t.Fatal("wrong query echo")
				}
				return resp.Msg.GetOutcome() == adminpb.LaunchOutcome_LAUNCH_OUTCOME_REAPED
			}
			until := func(check func() bool) {
				t.Helper()
				tick := time.NewTicker(10 * time.Millisecond)
				defer tick.Stop()
				for !check() {
					select {
					case <-ctx.Done():
						t.Fatal("missing expected evidence")
					case <-tick.C:
					}
				}
			}
			var rec launchevidence.Record
			if mode != "record-failure" && mode != "no-id" {
				until(func() bool {
					rec, err = launchevidence.Read(key.Path(launchDir))
					return err == nil && rec.SessionID == session
				})
				if rec.PID == int(result.Pid) || rec.Key != key {
					t.Fatalf("wrong observed process: %+v", rec)
				}
			}
			if query(client, key) {
				t.Fatal("active host is not terminal")
			}
			switch mode {
			case "host-crash":
				defer func() {
					start, gone, err := launchevidence.Process(rec.PID)
					if err == nil && !gone && start == rec.Start {
						_ = unix.Kill(rec.PID, unix.SIGKILL)
					}
				}()
				if err := unix.Kill(int(result.Pid), unix.SIGKILL); err != nil {
					t.Fatal(err)
				}
				until(func() bool {
					r, err := client.Status(ctx, connect.NewRequest(&adminpb.StatusRequest{ChildId: key.ChildID}))
					return err == nil && !r.Msg.GetRunning()
				})
				if _, gone, err := launchevidence.Process(rec.PID); err != nil || gone {
					t.Fatalf("Claude did not survive killed Host: %v", err)
				}
				if query(client, key) {
					t.Fatal("Host exit/EOF yielded proof")
				}
				admin.Close()
				second := executor.NewAdminServer(opts)
				defer second.Close()
				got, err := second.QueryLaunch(ctx, connect.NewRequest(&adminpb.QueryLaunchRequest{ChildId: key.ChildID, LaunchId: key.LaunchID}))
				if err != nil || got.Msg.GetOutcome() != adminpb.LaunchOutcome_LAUNCH_OUTCOME_REAPED {
					t.Fatalf("survivor not recovered: %v %v", got, err)
				}
				if _, gone, err := launchevidence.Process(rec.PID); err != nil || !gone {
					t.Fatalf("proof before survivor gone: %v", err)
				}
				third := executor.NewAdminServer(opts)
				defer third.Close()
				got, err = third.QueryLaunch(ctx, connect.NewRequest(&adminpb.QueryLaunchRequest{ChildId: key.ChildID, LaunchId: key.LaunchID}))
				if err != nil || got.Msg.GetOutcome() != adminpb.LaunchOutcome_LAUNCH_OUTCOME_UNKNOWN {
					t.Fatal("absence is not proof")
				}
			case "lost-ack":
				cli, err := pool.ClientFor(key.ChildID)
				if err != nil {
					t.Fatal(err)
				}
				callCtx, dropACK := context.WithCancel(ctx)
				defer dropACK()
				unacked := make(chan error, 1)
				go func() {
					_, err := cli.Shutdown(callCtx, connect.NewRequest(&darajapb.ShutdownRequest{}))
					unacked <- err
				}()
				until(func() bool { _, err := os.Stat(filepath.Join(dir, "saw-eof")); return err == nil })
				if query(client, key) {
					t.Fatal("unreaped Host returned proof")
				}
				dropACK()
				if err := <-unacked; err == nil {
					t.Fatal("fixture unexpectedly received Shutdown ACK")
				}
				pool.Evict(key.ChildID)
				if _, err := gate.WriteString("go\n"); err != nil {
					t.Fatal(err)
				}
				first := runner.Kill()
				if first == nil || runner.Kill() != first || runner.TerminalLaunchID() != "" {
					t.Fatalf("unconfirmed shutdown was not preserved: %v", first)
				}
				until(func() bool { return query(client, key) })
				// A REAL successor under the same child ID does not inherit proof.
				params.LaunchID = uuid.NewString()
				successor, err := darajapool.Launch(ctx, params)
				if err != nil {
					t.Fatal(err)
				}
				if !query(client, key) || query(client, launchevidence.Key{ChildID: key.ChildID, LaunchID: params.LaunchID}) {
					t.Fatal("successor and predecessor evidence confused")
				}
				if _, err := gate.WriteString("go\n"); err != nil {
					t.Fatal(err)
				}
				if err := successor.NewRunner(pool).Kill(); err != nil {
					t.Fatal(err)
				}
			case "no-id":
				if err := runner.Kill(); err != nil || runner.TerminalLaunchID() != "" || query(client, key) {
					t.Fatalf("unidentified ordinary kill must not claim proof: %v", err)
				}
				if _, err := os.Stat(launchDir); !os.IsNotExist(err) {
					t.Fatalf("unidentified Host wrote a record: %v", err)
				}
			default:
				if err := runner.Kill(); err != nil || runner.Kill() != nil || runner.TerminalLaunchID() != key.LaunchID {
					t.Fatalf("expected exact shutdown ACK, got %q: %v", runner.TerminalLaunchID(), err)
				}
				until(func() bool { return query(client, key) })
			}
			wrong := launchevidence.Key{ChildID: key.ChildID + "-other", LaunchID: key.LaunchID}
			if query(client, wrong) {
				t.Fatal("child mismatch accepted")
			}
			wrong = launchevidence.Key{ChildID: key.ChildID, LaunchID: uuid.NewString()}
			if query(client, wrong) {
				t.Fatal("successor launch got predecessor proof")
			}
		})
	}
}

func TestExecutorForegroundRefusesInstanceHolder(t *testing.T) {
	for _, holder := range []string{"service", "detached"} {
		t.Run(holder, func(t *testing.T) {
			isolateExecutorDataDir(t)
			scratch := t.TempDir()
			for _, key := range []string{"HOME", "XDG_CONFIG_HOME", "XDG_DATA_HOME", "XDG_STATE_HOME", "XDG_RUNTIME_DIR", "XDG_CACHE_HOME"} {
				t.Setenv(key, scratch)
			}
			for _, key := range []string{
				"RAFIKI_EXECUTOR_PYMODULE_GIT_SYNC", "RAFIKI_EXECUTOR_REPO_SYNC", "RAFIKI_EXECUTOR_PYMODULES_SYNC", "RAFIKI_EXECUTOR_SKILLS_SYNC",
				"RAFIKI_PROFILE", "RAFIKI_URL", "RAFIKI_ENROLL_TOKEN", "RAFIKI_EXECUTOR_CREDENTIAL",
				paths.ExecutorEnvFileEnv, paths.ExecutorOverridesFileEnv,
			} {
				t.Setenv(key, "")
			}
			dir := paths.DataDir()
			if dir != filepath.Join(scratch, "rafiki") {
				t.Fatal("foreground lock fixture resolved its data directory outside the expected scratch path")
			}
			var lock *os.File
			if holder == "detached" {
				inherited, held, err := acquireInstanceLock(dir)
				if err != nil || !held {
					t.Fatalf("fixture flock: %v", err)
				}
				defer inherited.Close()
				fd, err := unix.Dup(int(inherited.Fd()))
				if err != nil {
					t.Fatal(err)
				}
				lock, err = ownExecutorInstance(dir, fd)
				if err != nil {
					t.Fatal(err)
				}
			} else {
				var err error
				lock, err = ownExecutorInstance(dir, -1)
				if err != nil {
					t.Fatal(err)
				}
			}
			defer lock.Close()
			cmd := newRootCmd()
			cmd.SetArgs([]string{"executor", "serve", "--root", t.TempDir(), "--connect-socket", filepath.Join(dir, "not-running.sock"), "--launch", "claude"})
			err := cmd.ExecuteContext(t.Context())
			if err == nil || !strings.Contains(err.Error(), fmt.Sprintf("already held by pid %d", os.Getpid())) {
				t.Fatalf("did not name instance holder: %v", err)
			}
		})
	}
}

func TestDarajaClosedLifelineRefusesStartAfterInvalidation(t *testing.T) {
	life, writer, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer life.Close()
	defer writer.Close()
	control := &darajaControl{lifeFD: int(life.Fd()), proofFD: -1}
	dir := t.TempDir()
	binary := filepath.Join(dir, "claude")
	if err := os.WriteFile(binary, []byte("#!/bin/sh\nwhile read -r line; do :; done\n"), 0700); err != nil {
		t.Fatal(err)
	}
	launches := filepath.Join(dir, "launches")
	key := launchevidence.Key{ChildID: "c_lifeline", LaunchID: uuid.NewString()}
	samples := 0
	h := daraja.NewHost(daraja.HostOptions{
		Binary: binary, Spec: daraja.ChildSpec{Kind: daraja.KindClaude}, LaunchKey: key, LaunchDir: launches,
		BeforeStart: func() bool {
			samples++
			if samples == 2 {
				// Model a supervisor dying after invalidation but before Start,
				// with the watcher not yet scheduled. Only the real poll can bar Start.
				if r, err := launchevidence.Read(key.Path(launches)); err == nil {
					t.Errorf("lifeline sampled before old PID was invalidated: %+v", r)
				}
				if err := writer.Close(); err != nil {
					t.Error(err)
					return false
				}
			}
			return control.canStart()
		},
	})
	defer func() { _, _, _ = h.Shutdown(0) }()
	if err := h.Start(); err != nil {
		t.Fatal(err)
	}
	if r, err := launchevidence.Read(key.Path(launches)); err != nil || r.PID != h.PID() {
		t.Fatalf("missing original process evidence: %+v %v", r, err)
	}
	if _, err := h.Restart(daraja.ChildSpec{}, 0); err == nil || samples != 2 || h.PID() != 0 {
		t.Fatalf("replacement crossed a closed lifeline: %v, %d samples, PID %d", err, samples, h.PID())
	}
	if r, err := launchevidence.Read(key.Path(launches)); err == nil {
		t.Fatalf("sweep could read process evidence after refused Start: %+v", r)
	}
}

func TestExecutorRejectsInheritedLockOnDifferentInode(t *testing.T) {
	dir := t.TempDir()
	expected, other := filepath.Join(dir, "executor.lock"), filepath.Join(t.TempDir(), "executor.lock")
	contents := []byte("untouched\n")
	for _, path := range []string{expected, other} {
		if err := os.WriteFile(path, contents, 0600); err != nil {
			t.Fatal(err)
		}
	}
	wrong, err := os.OpenFile(other, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer wrong.Close()
	if err := unix.Flock(int(wrong.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		t.Fatal(err)
	}
	fd, err := unix.Dup(int(wrong.Fd()))
	if err != nil {
		t.Fatal(err)
	}
	lock, err := ownExecutorInstance(dir, fd)
	if lock != nil {
		lock.Close()
	}
	if err == nil || !strings.Contains(err.Error(), "does not name the instance lock") {
		t.Fatalf("same-named different lock inode was not rejected: %v", err)
	}
	for _, path := range []string{expected, other} {
		if b, err := os.ReadFile(path); err != nil || string(b) != string(contents) {
			t.Fatalf("refused adoption wrote holder PID to %s: %q %v", path, b, err)
		}
	}
}
