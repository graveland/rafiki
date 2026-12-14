package child

import (
	"os"
	"syscall"

	"golang.org/x/sys/unix"
)

const ownedProcessSupported = true

func signalOwnedProcess(_ *os.Process, pid int, group bool, sig syscall.Signal) error {
	if group {
		pid = -pid
	}
	return unix.Kill(pid, sig)
}
