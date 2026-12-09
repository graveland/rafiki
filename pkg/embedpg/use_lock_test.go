// SPDX-License-Identifier: Apache-2.0

package embedpg

import (
	"context"
	"errors"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

type offlineTransport struct{}

func (offlineTransport) RoundTrip(*http.Request) (*http.Response, error) {
	return nil, errors.New("offline")
}

// EnsureForUse must wait for Lock as long as its caller's context allows: a
// stale restart, the first binary download or a physical backup can hold Lock
// for minutes, and a daemon or CLI starting in that window has to wait for it
// rather than fail on a fixed deadline. The holder here keeps Lock for 45
// virtual seconds; EnsureForUse must get past Lock and fail only later, at the
// (offline) binary download.
func TestEnsureForUseWaitsForALongLockHolder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir := t.TempDir()
		s := Server{
			BinDir:   filepath.Join(dir, "bin"),
			DataDir:  filepath.Join(dir, "data"),
			LogPath:  filepath.Join(dir, "pg.log"),
			LockPath: filepath.Join(dir, "pg.lock"),
			BaseURL:  "http://embedpg.invalid",
			Client:   &http.Client{Transport: offlineTransport{}},
		}
		unlock, err := s.Lock(t.Context())
		if err != nil {
			t.Fatalf("holder Lock: %v", err)
		}
		const hold = 45 * time.Second
		go func() {
			time.Sleep(hold)
			unlock()
		}()

		start := time.Now()
		release, err := s.EnsureForUse(t.Context())
		if release != nil {
			release()
		}
		waited := time.Since(start)
		if err == nil {
			t.Fatal("EnsureForUse succeeded with no binaries available")
		}
		if errors.Is(err, context.DeadlineExceeded) || strings.Contains(err.Error(), "locking") {
			t.Fatalf("EnsureForUse gave up waiting for Lock after %v: %v", waited, err)
		}
		if waited < hold {
			t.Fatalf("EnsureForUse returned after %v, before the holder released Lock at %v: %v", waited, hold, err)
		}
	})
}
