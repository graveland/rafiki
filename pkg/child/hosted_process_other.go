//go:build !darwin && !linux

package child

import (
	"os"
	"runtime"
	"syscall"

	"golang.org/x/sys/unix"
)

// OpenBSD uses the same exclusive owned wait4/kill discipline. Other
// targets have no supported hosted process implementation.
const ownedProcessSupported = runtime.GOOS == "openbsd"

func signalOwnedProcess(_ *os.Process, pid int, group bool, sig syscall.Signal) error {
	if !ownedProcessSupported {
		return syscall.ENOSYS
	}
	if group {
		pid = -pid
	}
	return unix.Kill(pid, sig)
}
