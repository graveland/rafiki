// SPDX-License-Identifier: Apache-2.0

package launchevidence

import (
	"errors"

	"golang.org/x/sys/unix"
)

func BootID() (string, error) { return bootUUID(unix.Sysctl("kern.bootsessionuuid")) }

func process(pid int) (uint64, bool, error) {
	kp, err := unix.SysctlKinfoProc("kern.proc.pid", pid)
	if err != nil {
		return 0, false, err
	}
	p := kp.Proc
	t := p.P_starttime
	if p.P_pid != int32(pid) || p.P_stat < 1 || p.P_stat > 5 || t.Sec <= 0 || t.Usec < 0 || t.Usec >= 1_000_000 {
		return 0, false, errors.New("ambiguous kern.proc.pid identity")
	}
	const szomb = 5 // <sys/proc.h> SZOMB
	return uint64(t.Sec)*1_000_000 + uint64(t.Usec), p.P_stat == szomb, nil
}
