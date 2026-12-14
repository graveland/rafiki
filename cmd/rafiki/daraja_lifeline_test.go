// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/spf13/cobra"
	"golang.org/x/sys/unix"
)

const lifelineMode = "DARAJA_TEST_MODE"

// Re-exec the native test binary to inspect the actual inherited pipe inodes
// across exec, not whether those FD numbers might have been reused.
func TestDarajaLifelineHelper(t *testing.T) {
	mode := os.Getenv(lifelineMode)
	if mode == "" {
		return
	}
	if mode == "inspect" {
		if _, ok := os.LookupEnv(darajaControlEnv); ok {
			t.Fatal("control env escaped")
		}
		for _, desc := range strings.Fields(os.Getenv("DARAJA_TEST_PIPES")) {
			for fd := 3; fd < 32; fd++ {
				var st unix.Stat_t
				if unix.Fstat(fd, &st) == nil && desc == fmt.Sprintf("%d:%d", st.Dev, st.Ino) {
					t.Fatalf("private pipe escaped on fd %d", fd)
				}
			}
		}
		return
	}
	root := newRootCmd()
	root.PersistentPreRunE = func(*cobra.Command, []string) error {
		cmd := exec.Command(os.Args[0], "-test.run=^TestDarajaLifelineHelper$")
		cmd.Env = append(os.Environ(), lifelineMode+"=inspect")
		out, err := cmd.CombinedOutput()
		if err != nil {
			return fmt.Errorf("pre-run exec: %w: %s", err, out)
		}
		if mode == "script" {
			var st unix.Stat_t
			if err := unix.Fstat(3, &st); err != nil || fmt.Sprintf("%d:%d", st.Dev, st.Ino) != os.Getenv("DARAJA_TEST_HOLD") {
				return fmt.Errorf("repo hold missing or moved: %v", err)
			}
		}
		return nil
	}
	// Test harness args end at --; all remaining args are the CLI dispatch.
	for i, arg := range os.Args {
		if arg == "--" {
			os.Args = append([]string{os.Args[0]}, os.Args[i+1:]...)
			break
		}
	}
	err := executeDarajaAware(t.Context(), root)
	if mode == "invalid" {
		if err == nil || !strings.Contains(err.Error(), "control") {
			t.Fatalf("did not reject layout: %v", err)
		}
	} else if err != nil {
		t.Fatal(err)
	}
}

func pipeIdentity(t *testing.T, f *os.File) string {
	t.Helper()
	var st unix.Stat_t
	if err := unix.Fstat(int(f.Fd()), &st); err != nil {
		t.Fatal(err)
	}
	return fmt.Sprintf("%d:%d", st.Dev, st.Ino)
}

func TestDarajaLifeline(t *testing.T) {
	for _, mode := range []string{"early", "script", "respawn", "unexpected", "invalid", "dead-proof-reader"} {
		t.Run(mode, func(t *testing.T) {
			// The race-instrumented test binary is execed at least twice.
			ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
			defer cancel()
			lifeR, lifeW, err := os.Pipe()
			if err != nil {
				t.Fatal(err)
			}
			proofR, proofW, err := os.Pipe()
			if err != nil {
				t.Fatal(err)
			}
			for _, f := range []*os.File{lifeR, lifeW, proofR, proofW} {
				defer f.Close()
			}
			dir := t.TempDir()
			stub := filepath.Join(dir, "stub")
			seen := filepath.Join(dir, "seen")
			proofIDs := pipeIdentity(t, lifeR) + " " + pipeIdentity(t, proofW)
			body := fmt.Sprintf("#!/bin/sh\nDARAJA_TEST_MODE=inspect %s -test.run='^TestDarajaLifelineHelper$' >&2 || exit 9\necho $$ >> %s\n", strconv.Quote(os.Args[0]), strconv.Quote(seen))
			if mode == "respawn" {
				body += fmt.Sprintf("test -f %s || { : > %s; exit 7; }\n", strconv.Quote(seen+".once"), strconv.Quote(seen+".once"))
			}
			body += "while read -r line; do :; done\n"
			if err := os.WriteFile(stub, []byte(body), 0700); err != nil {
				t.Fatal(err)
			}
			kind, layout := "claude", "3,4"
			files := []*os.File{lifeR, proofW}
			holdID := ""
			if mode == "script" {
				kind, layout = "script", "4,5"
				hold, err := os.Open(stub)
				if err != nil {
					t.Fatal(err)
				}
				defer hold.Close()
				holdID = pipeIdentity(t, hold)
				files = append([]*os.File{hold}, files...)
			}
			if mode == "invalid" {
				layout = "4,3"
			}
			if mode == "early" || mode == "dead-proof-reader" {
				_ = lifeW.Close()
			}
			if mode == "dead-proof-reader" {
				_ = proofR.Close()
			}
			args := []string{"-test.run=^TestDarajaLifelineHelper$", "--", "daraja", "serve", "--child-id", "fixture", "--kind", kind, "--binary", stub, "--cwd", dir, "--connect-socket", filepath.Join(dir, "absent.sock"), "--", "ignored"}
			cmd := exec.CommandContext(ctx, os.Args[0], args...)
			cmd.ExtraFiles = files
			cmd.Env = append(os.Environ(), lifelineMode+"="+mode, darajaControlEnv+"="+layout, "DARAJA_TEST_PIPES="+proofIDs, "DARAJA_TEST_HOLD="+holdID, "RAFIKI_CHILD_SECRET=synthetic", "RAFIKI_DARAJA_TICKET=synthetic", "GORACE=atexit_sleep_ms=0")
			var log bytes.Buffer
			cmd.Stdout, cmd.Stderr = &log, &log
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}
			waited := false
			defer func() {
				if !waited {
					cancel()
					_ = cmd.Wait()
				}
			}()
			_ = lifeR.Close()
			_ = proofW.Close()
			if mode == "script" || mode == "respawn" || mode == "unexpected" {
				count := 1
				if mode == "respawn" {
					count = 2
				}
				for {
					b, _ := os.ReadFile(seen)
					if len(strings.Fields(string(b))) == count {
						break
					}
					select {
					case <-ctx.Done():
						_ = cmd.Wait()
						waited = true
						t.Fatalf("target never proved its exec FD/env boundary (%d/%d):\n%s", len(strings.Fields(string(b))), count, log.String())
					case <-time.After(20 * time.Millisecond):
					}
				}
				if mode == "unexpected" {
					if _, err := lifeW.Write([]byte{42}); err != nil {
						t.Fatal(err)
					}
				} else {
					// A separate owned OS process carries the last writer, like the
					// executor. No other open writer is allowed to mask its death.
					holder := exec.Command("/bin/sleep", "30")
					holder.ExtraFiles = []*os.File{lifeW}
					if err := holder.Start(); err != nil {
						t.Fatal(err)
					}
					_ = lifeW.Close()
					if err := holder.Process.Kill(); err != nil {
						t.Error(err)
					}
					_ = holder.Wait()
				}
			}
			err = cmd.Wait()
			waited = true
			if err != nil {
				t.Fatalf("Daraja: %v\n%s", err, log.String())
			}
			if mode == "early" || mode == "invalid" || mode == "dead-proof-reader" {
				if _, err := os.Stat(seen); !os.IsNotExist(err) {
					t.Fatalf("refused start ran target: %v", err)
				}
			}
			if mode == "dead-proof-reader" {
				return
			}
			_ = proofR.SetReadDeadline(time.Now().Add(time.Second))
			payload, err := io.ReadAll(io.LimitReader(proofR, 3))
			want := []byte{1}
			if mode == "invalid" {
				want = nil
			}
			if err != nil || !bytes.Equal(payload, want) {
				t.Fatalf("proof %x, want %x plus EOF: %v", payload, want, err)
			}
		})
	}
}
