// SPDX-License-Identifier: Apache-2.0

package vaulttest

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// TestSyncBufferConcurrentWriteAndTail pins the capture's lock: the reader
// runs while a writer keeps appending, which is the shape a failed start has.
func TestSyncBufferConcurrentWriteAndTail(t *testing.T) {
	var b syncBuffer
	stop := make(chan struct{})
	wrote := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		_, _ = b.Write([]byte("line\n"))
		close(wrote)
		for {
			select {
			case <-stop:
				return
			default:
				_, _ = b.Write([]byte("line\n"))
			}
		}
	}()
	<-wrote
	for i := 0; i < 1000; i++ {
		_ = b.tail(8)
	}
	close(stop)
	wg.Wait()
	if got := b.tail(8); !strings.Contains(got, "line") {
		t.Fatalf("tail = %q, want the last written line", got)
	}
}

// TestLaunchFailureCapturesStderr exercises the start-failure branch: the
// child writes to stderr and never serves health, and launch must reap it,
// return an error, and report what it wrote.
func TestLaunchFailureCapturesStderr(t *testing.T) {
	if _, err := exec.LookPath("sh"); err != nil {
		t.Skip("sh is not on PATH; the failure-branch fixture needs a shell")
	}
	script := filepath.Join(t.TempDir(), "fake-vault")
	body := "#!/bin/sh\necho vault-start-failed >&2\nsleep 30\n"
	if err := os.WriteFile(script, []byte(body), 0o755); err != nil {
		t.Fatalf("write the fake vault binary: %v", err)
	}

	dev, cmd, stderr, err := launch(t, script, 500*time.Millisecond)
	if err == nil {
		t.Fatal("launch accepted a server that never becomes healthy")
	}
	if cmd != nil {
		t.Fatalf("launch returned a live process on failure: %v", cmd)
	}
	if dev == nil || !strings.HasPrefix(dev.Addr, "http://127.0.0.1:") {
		t.Fatalf("dev = %#v, want a loopback Dev", dev)
	}
	if !strings.Contains(err.Error(), "vault-start-failed") {
		t.Fatalf("start failure did not capture stderr: %v", err)
	}
	if stderr == nil || stderr.tail(4096) == "" {
		t.Fatal("stderr capture is empty")
	}
}
