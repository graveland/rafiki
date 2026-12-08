//go:build unix

// SPDX-License-Identifier: Apache-2.0

package rafikidconfig

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
)

// CheckPermissions advises about the config target and directories that can
// replace its configured entry or resolved target. A missing file is fine.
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
	var findings []string
	if problems := unsafePermissions(fi, uid); problems != "" {
		findings = append(findings, "config is "+problems)
	}
	resolved, err := filepath.EvalSymlinks(path)
	if err != nil {
		return "", err
	}
	parent, targetParent := filepath.Dir(path), filepath.Dir(resolved)
	dirs := []string{parent}
	if targetParent != parent {
		dirs = append(dirs, targetParent)
	}
	for _, dir := range dirs {
		info, err := os.Stat(dir)
		if err != nil {
			return "", err
		}
		if problems := unsafePermissions(info, uid); problems != "" {
			findings = append(findings, fmt.Sprintf("config parent directory %s is %s and allows replacement", dir, problems))
		}
	}
	if len(findings) == 0 {
		return "", nil
	}
	return fmt.Sprintf("%s: %s; this file selects executables and the proxy endpoint children are sent to", path, strings.Join(findings, "; ")), nil
}

func unsafePermissions(fi os.FileInfo, uid uint32) string {
	var reasons []string
	if perm := fi.Mode().Perm(); perm&0o022 != 0 {
		reasons = append(reasons, fmt.Sprintf("group or world writable (mode %04o)", perm))
	}
	if st, ok := fi.Sys().(*syscall.Stat_t); ok && st.Uid != uid {
		reasons = append(reasons, fmt.Sprintf("owned by uid %d instead of daemon uid %d", st.Uid, uid))
	}
	return strings.Join(reasons, " and ")
}
