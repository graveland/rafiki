// SPDX-License-Identifier: Apache-2.0

//go:build darwin || linux

package daraja

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.graveland.dev/rafiki/internal/launchevidence"
)

func TestReplacementInvalidatesBeforeLifeline(t *testing.T) {
	for _, mode := range []string{"replacement", "sweep-already-deleted", "unsafe-directory"} {
		t.Run(mode, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "launches")
			key := launchevidence.Key{ChildID: "c_host", LaunchID: uuid.NewString()}
			p := key.Path(dir)
			entered, release := make(chan struct{}), make(chan struct{})
			samples := 0
			h := NewHost(HostOptions{Binary: testChildBinary(t, `while read -r line; do :; done`), Spec: ChildSpec{Kind: KindClaude}, LaunchKey: key, LaunchDir: dir, RespawnBackoff: time.Hour,
				BeforeStart: func() bool {
					samples++
					if samples == 1 {
						return true
					}
					close(entered)
					<-release
					return false
				}})
			t.Cleanup(func() { _, _, _ = h.Shutdown(0) })
			if err := h.Start(); err != nil {
				t.Fatal(err)
			}
			old, err := launchevidence.Read(p)
			if err != nil || old.PID != h.PID() {
				t.Fatalf("missing original PID: %v", err)
			}
			gen := h.exitCh
			switch mode {
			case "sweep-already-deleted":
				if err := os.Remove(p); err != nil {
					t.Fatal(err)
				}
			case "unsafe-directory":
				if err := os.Chmod(dir, 0755); err != nil {
					t.Fatal(err)
				}
				if _, err := h.Restart(ChildSpec{}, 0); err == nil || samples != 1 || h.exitCh != gen {
					t.Fatalf("unsafe stale record permitted a replacement: %v", err)
				}
				return
			}
			done := make(chan error, 1)
			go func() { _, err := h.Restart(ChildSpec{}, 0); done <- err }()
			defer close(release)
			select {
			case <-entered:
			case err := <-done:
				t.Fatalf("Restart ended early: %v", err)
			case <-time.After(6 * time.Second):
				t.Fatal("no Start admission")
			}
			if r, err := launchevidence.Read(p); err == nil {
				t.Fatalf("successor sweep could read old PID at admission: %+v", r)
			}
			if mode == "sweep-already-deleted" {
				if _, err := os.Stat(p); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("invalidation recreated a deleted record: %v", err)
				}
			}
		})
	}
}

func TestLaunchEvidenceIgnoresOldStdoutGeneration(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "launches")
	key := launchevidence.Key{ChildID: "c_host", LaunchID: uuid.NewString()}
	h := NewHost(HostOptions{Binary: testChildBinary(t, `while read -r line; do :; done`), Spec: ChildSpec{Kind: KindClaude}, LaunchKey: key, LaunchDir: dir, RespawnBackoff: time.Hour})
	t.Cleanup(func() { _, _, _ = h.Shutdown(0) })
	if err := h.Start(); err != nil {
		t.Fatal(err)
	}
	old := h.stdoutGeneration
	first := uuid.NewString()
	h.recordSession(old, first)
	pid, err := h.Restart(ChildSpec{}, 0)
	if err != nil {
		t.Fatal(err)
	}
	h.recordSession(old, first)
	r, err := launchevidence.Read(key.Path(dir))
	if err != nil || r.PID != pid || r.SessionID != "" {
		t.Fatalf("obsolete pump overwrote replacement: %+v %v", r, err)
	}
	now := uuid.NewString()
	h.recordSession(h.stdoutGeneration, now)
	r, err = launchevidence.Read(key.Path(dir))
	if err != nil || r.PID != pid || r.SessionID != now {
		t.Fatalf("replacement session not observed: %+v %v", r, err)
	}
}

func TestEvidenceInitFrameBounds(t *testing.T) {
	id := uuid.NewString()
	line := []byte(fmt.Sprintf("{\"type\":\"system\",\"subtype\":\"init\",\"session_id\":%q}\n", id))
	var o initObserver
	if s := o.feed(append(bytes.Repeat([]byte{' '}, initFrameMax), line...)); s != "" {
		t.Fatal("oversized line accepted")
	}
	if s := o.feed(line[:len(line)-1]); s != "" {
		t.Fatal("unterminated line accepted")
	}
	if s := o.feed([]byte{'\n'}); s != id {
		t.Fatalf("complete init lost: %q", s)
	}
}

func TestReplacementUnlinksUnwritableRecord(t *testing.T) {
	for _, mode := range []string{"restart", "crash-respawn", "both-fail"} {
		t.Run(mode, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "launches")
			key := launchevidence.Key{ChildID: "c_host", LaunchID: uuid.NewString()}
			path := key.Path(dir)
			samples := 0
			h := NewHost(HostOptions{
				Binary: testChildBinary(t, "read -r line || exit 0\nexit 1"), Spec: ChildSpec{Kind: KindClaude},
				LaunchKey: key, LaunchDir: dir, RespawnBackoff: time.Millisecond,
				BeforeStart: func() bool {
					samples++
					if samples > 1 {
						if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
							t.Errorf("previous record not absent before replacement Start: %v", err)
						}
					}
					return true
				},
			})
			t.Cleanup(func() { _, _, _ = h.Shutdown(0) })
			if err := h.Start(); err != nil {
				t.Fatal(err)
			}
			old, err := launchevidence.Read(path)
			if err != nil || old.PID != h.PID() {
				t.Fatalf("missing original PID: %+v %v", old, err)
			}
			if mode == "both-fail" {
				// A directory at the leaf is neither a record nor safe to unlink.
				if err := os.Remove(path); err != nil {
					t.Fatal(err)
				}
				if err := os.Mkdir(path, 0700); err != nil {
					t.Fatal(err)
				}
				if _, err := h.Restart(ChildSpec{}, 0); err == nil || h.PID() != 0 || samples != 1 {
					t.Fatalf("replacement admitted with neither safe operation: %v", err)
				}
				if fi, err := os.Lstat(path); err != nil || !fi.IsDir() {
					t.Fatalf("unsafe leaf was changed: %v", err)
				}
				if _, err := launchevidence.Read(path); err == nil {
					t.Fatal("unreadable record certified as process evidence")
				}
				return
			}
			if err := os.Chmod(path, 0400); err != nil {
				t.Fatal(err)
			}
			var pid int
			if mode == "restart" {
				pid, err = h.Restart(ChildSpec{}, 0)
				if err != nil {
					t.Fatal(err)
				}
			} else {
				if err := h.WriteStdin([]byte("crash\n")); err != nil {
					t.Fatal(err)
				}
				deadline := time.After(6 * time.Second)
				for pid == 0 {
					select {
					case ev := <-h.Events():
						if ev.Restarted != nil {
							pid = *ev.Restarted
						}
					case <-h.Done():
						t.Fatal("evidence invalidation failure stopped crash-respawn")
					case <-deadline:
						t.Fatal("no crash-respawn")
					}
				}
			}
			if r, err := launchevidence.Read(path); err != nil || r.PID != pid || r.PID == old.PID {
				t.Fatalf("replacement did not publish its own PID: %+v %v", r, err)
			}
		})
	}
}
