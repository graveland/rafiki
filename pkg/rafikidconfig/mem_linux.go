// SPDX-License-Identifier: Apache-2.0

package rafikidconfig

import "syscall"

func totalMemory() (uint64, error) {
	var info syscall.Sysinfo_t
	if err := syscall.Sysinfo(&info); err != nil {
		return 0, err
	}
	return uint64(info.Totalram) * uint64(info.Unit), nil
}
