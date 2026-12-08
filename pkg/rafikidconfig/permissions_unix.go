//go:build unix

// SPDX-License-Identifier: Apache-2.0

package rafikidconfig

import (
	"fmt"
	"os"
	"strings"
	"syscall"
)

// CheckPermissions reports a warning if the config target is not owned by
// the daemon's effective uid or is writable by group or others. An absent
// config is fine. Callers should log diagnostics without refusing to load.
func CheckPermissions(path string) (warning string, err error) {
	return checkPermissions(path, uint32(os.Geteuid()))
}

func checkPermissions(path string, uid uint32) (string, error) {
	fi, err := os.Stat(path)
	if os.IsNotExist(err) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	var reasons []string
	if perm := fi.Mode().Perm(); perm&0o022 != 0 {
		reasons = append(reasons, fmt.Sprintf("group or world writable (mode %04o)", perm))
	}
	if st, ok := fi.Sys().(*syscall.Stat_t); ok && st.Uid != uid {
		reasons = append(reasons, fmt.Sprintf("owned by uid %d instead of daemon uid %d", st.Uid, uid))
	}
	if len(reasons) == 0 {
		return "", nil
	}
	return fmt.Sprintf("%s: config is %s; this file selects executables and the proxy endpoint children are sent to", path, strings.Join(reasons, " and ")), nil
}
