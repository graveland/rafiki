// SPDX-License-Identifier: Apache-2.0

package main

import (
	"fmt"
	"os"

	"golang.org/x/sys/unix"
)

func openPGTLSService(password string) (*os.File, error) {
	fd, err := unix.MemfdCreate("rafiki-libpq", unix.MFD_CLOEXEC|unix.MFD_ALLOW_SEALING)
	if err != nil {
		return nil, fmt.Errorf("create anonymous libpq service descriptor: %w", err)
	}
	f := os.NewFile(uintptr(fd), "rafiki-libpq")
	fail := func(err error) (*os.File, error) {
		_ = f.Close()
		return nil, err
	}
	if err := f.Chmod(0o600); err != nil {
		return fail(fmt.Errorf("set anonymous libpq service descriptor permissions: %w", err))
	}
	// Verify procfs access before writing any credential. There is no disk fallback.
	read, err := os.Open(fmt.Sprintf("/proc/self/fd/%d", fd))
	if err != nil {
		return fail(fmt.Errorf("anonymous libpq service descriptor requires /proc/self/fd: %w", err))
	}
	_ = read.Close()
	if _, err := f.WriteString("[rafiki]\nsslpassword=" + password + "\n"); err != nil {
		return fail(fmt.Errorf("write anonymous libpq service descriptor: %w", err))
	}
	if _, err := unix.FcntlInt(f.Fd(), unix.F_ADD_SEALS, unix.F_SEAL_WRITE|unix.F_SEAL_GROW|unix.F_SEAL_SHRINK|unix.F_SEAL_SEAL); err != nil {
		return fail(fmt.Errorf("seal anonymous libpq service descriptor: %w", err))
	}
	return f, nil
}
