//go:build unix

// SPDX-License-Identifier: Apache-2.0

package rafikidconfig

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestCheckPermissions(t *testing.T) {
	path := filepath.Join(t.TempDir(), "rafikid.toml")
	if got, err := CheckPermissions(path); got != "" || err != nil {
		t.Fatalf("missing config: warning %q, error %v", got, err)
	}
	if err := os.WriteFile(path, []byte("[log]\nlevel = 'warn'\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	uid := uint32(os.Geteuid())
	for _, tc := range []struct {
		name string
		mode os.FileMode
		uid  uint32
		want string
	}{
		{"owned and not writable by others", 0o644, uid, ""},
		{"group writable", 0o664, uid, "group or world writable (mode 0664)"},
		{"world writable", 0o606, uid, "group or world writable (mode 0606)"},
		{"wrong owner", 0o600, uid ^ 1, "owned by uid"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := os.Chmod(path, tc.mode); err != nil {
				t.Fatal(err)
			}
			var warning string
			var err error
			if tc.uid == uid {
				warning, err = CheckPermissions(path)
			} else {
				warning, err = checkPermissions(path, tc.uid)
			}
			if err != nil {
				t.Fatal(err)
			}
			if tc.want == "" {
				if warning != "" {
					t.Fatalf("unexpected warning: %s", warning)
				}
				return
			}
			for _, text := range []string{path, tc.want, "selects executables", "proxy endpoint children are sent to"} {
				if !strings.Contains(warning, text) {
					t.Errorf("warning %q does not contain %q", warning, text)
				}
			}
			if _, err := Load(path); err != nil {
				t.Fatalf("Load refused config: %v", err)
			}
		})
	}
}
