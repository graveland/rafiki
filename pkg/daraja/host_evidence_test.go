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
	for _, mode := range []string{"replacement", "sweep-already-deleted", "unsafe-record"} {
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
			case "unsafe-record":
				if err := os.Chmod(p, 0400); err != nil {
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
