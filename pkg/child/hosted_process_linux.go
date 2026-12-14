package child

import (
	"errors"
	"os"
	"syscall"
)

const ownedProcessSupported = true

func signalOwnedProcess(process *os.Process, pid int, group bool, sig syscall.Signal) error {
	if group {
		return syscall.Kill(-pid, sig)
	}
	err := process.WithHandle(func(uintptr) {}) // Linux Process handles are pidfds.
	if err == nil {
		return process.Signal(sig)
	}
	if !errors.Is(err, os.ErrNoHandle) {
		return err
	}
	// Without pidfds the same exclusive wait4 lock pins this owned PID.
	return syscall.Kill(pid, sig)
}
