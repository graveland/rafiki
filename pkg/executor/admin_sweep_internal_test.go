// SPDX-License-Identifier: Apache-2.0

//go:build darwin || linux

package executor

import (
	"bufio"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/google/uuid"
	"go.graveland.dev/rafiki/internal/launchevidence"
)

func TestSweepLaunchesOnlyVerifiedGone(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "launches")
	boot, err := launchevidence.BootID()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("/bin/sh", "-c", `trap '' TERM; echo ready; exec /bin/sleep 40`)
	ready, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cmd.Process.Kill(); _ = cmd.Wait() }()
	if line, err := bufio.NewReader(ready).ReadString('\n'); err != nil || line != "ready\n" {
		t.Fatalf("fixture did not install TERM ignore: %q, %v", line, err)
	}
	pid := cmd.Process.Pid
	start, gone, err := launchevidence.Process(pid)
	if err != nil || gone {
		t.Fatalf("fixture identity: %v", err)
	}
	absent := exec.Command("/usr/bin/true")
	if err := absent.Run(); err != nil {
		t.Fatal(err)
	}
	key := func() launchevidence.Key { return launchevidence.Key{ChildID: "c_sweep", LaunchID: uuid.NewString()} }
	for _, tt := range []struct {
		name string
		pid  int
		tick uint64
		boot string
	}{
		{"different boot", pid, start, uuid.NewString()}, {"different start", pid, start + 1, boot}, {"gone", absent.Process.Pid, 1, boot},
	} {
		t.Run(tt.name, func(t *testing.T) {
			k := key()
			if err := (launchevidence.Record{Key: k, PID: tt.pid, Start: tt.tick, BootID: tt.boot}).Write(dir); err != nil {
				t.Fatal(err)
			}
			if _, ok := sweepLaunches(dir)[k]; !ok {
				t.Fatal("verified-gone evidence lost")
			}
			if identity, gone, err := launchevidence.Process(pid); err != nil || gone || identity != start {
				t.Fatalf("nonmatching live PID changed: %v", err)
			}
			if _, err := os.Stat(k.Path(dir)); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("verified-gone record retained: %v", err)
			}
		})
	}
	blocked := key()

	if err := (launchevidence.Record{Key: blocked, PID: pid, Start: start, BootID: boot}).Write(dir); err != nil {
		t.Fatal(err)
	}
	corrupt, unreadable, pending, goneKey := key(), key(), key(), key()
	if err := os.WriteFile(corrupt.Path(dir), []byte("{corrupt"), 0600); err != nil {
		t.Fatal(err)
	}
	for _, k := range []launchevidence.Key{unreadable, goneKey} {
		if err := (launchevidence.Record{Key: k, PID: absent.Process.Pid, Start: 1, BootID: boot}).Write(dir); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Chmod(unreadable.Path(dir), 0000); err != nil {
		t.Fatal(err)
	}
	if err := (launchevidence.Record{Key: pending}).Write(dir); err != nil {
		t.Fatal(err)
	}
	reaped := sweepLaunches(dir)
	if _, ok := reaped[goneKey]; !ok || len(reaped) != 1 {
		t.Fatalf("unresolved records affected exact clean proof: %v", reaped)
	}
	for _, k := range []launchevidence.Key{blocked, corrupt, unreadable, pending} {
		if _, err := os.Stat(k.Path(dir)); err != nil {
			t.Fatalf("unresolved record removed: %v", err)
		}
	}
}
