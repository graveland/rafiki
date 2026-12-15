// SPDX-License-Identifier: Apache-2.0

package launchevidence

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/google/uuid"
	"golang.org/x/sys/unix"
)

func TestInvalidateFallsBackAfterTruncateFailure(t *testing.T) {
	for _, removeOK := range []bool{true, false} {
		name := "removed"
		if !removeOK {
			name = "unsafe-leaf"
		}
		t.Run(name, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "launches")
			k := Key{ChildID: "c_test", LaunchID: uuid.NewString()}
			want := Record{Key: k, PID: 2, Start: 1, BootID: uuid.NewString()}
			if err := want.Write(dir); err != nil {
				t.Fatal(err)
			}
			path := k.Path(dir)
			if got, err := Read(path); err != nil || got != want {
				t.Fatalf("fixture has no process evidence: %+v %v", got, err)
			}
			// Make the actual truncate syscall fail using a read-only handle
			// on the same inode, without relying on the test user's permissions.
			ro, err := os.Open(path)
			if err != nil {
				t.Fatal(err)
			}
			defer ro.Close()
			var truncateErr error
			err = k.invalidate(dir, func(_ *os.File, size int64) error {
				truncateErr = ro.Truncate(size)
				if truncateErr == nil {
					t.Fatal("read-only truncate unexpectedly succeeded")
				}
				if !removeOK {
					// An unrelated entry took the leaf. Unlink must refuse to
					// remove it even if the directory is empty.
					if err := os.Rename(path, path+".old"); err != nil {
						t.Fatal(err)
					}
					if err := os.Mkdir(path, 0700); err != nil {
						t.Fatal(err)
					}
				}
				return truncateErr
			})
			if truncateErr == nil {
				t.Fatal("did not exercise the truncate failure")
			}
			if removeOK {
				if err != nil {
					t.Fatalf("unlink did not clear truncate failure: %v", err)
				}
				if _, err := Read(path); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("removed record is not absent: %v", err)
				}
			} else {
				if !errors.Is(err, truncateErr) || (!errors.Is(err, unix.EPERM) && !errors.Is(err, unix.EISDIR)) {
					t.Fatalf("both failures not reported: %v", err)
				}
				if fi, err := os.Lstat(path); err != nil || !fi.IsDir() {
					t.Fatalf("unsafe entry was not preserved: %v", err)
				}
				if r, err := Read(path); err == nil {
					t.Fatalf("unsafe entry produced process evidence: %+v", r)
				}
			}
		})
	}
}
