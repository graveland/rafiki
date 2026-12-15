// SPDX-License-Identifier: Apache-2.0

package launchevidence

import (
	"errors"
	"os"
	"strconv"
	"strings"
)

func BootID() (string, error) {
	b, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	return bootUUID(string(b), err)
}

func process(pid int) (uint64, bool, error) {
	b, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/stat")
	if err != nil {
		return 0, false, err
	}
	return parseStat(string(b), pid)
}

func parseStat(s string, pid int) (uint64, bool, error) {
	// comm (field 2) can contain whitespace and right parentheses.
	i := strings.LastIndexByte(s, ')')
	if i < 0 || !strings.HasPrefix(s, strconv.Itoa(pid)+" (") {
		return 0, false, errors.New("malformed proc stat header")
	}
	f := strings.Fields(s[i+1:]) // field 3 (state) … field 22 (starttime)
	if len(f) < 20 || len(f[0]) != 1 || !strings.Contains("RSDZTtXxKWPI", f[0]) {
		return 0, false, errors.New("malformed proc stat fields")
	}
	start, err := strconv.ParseUint(f[19], 10, 64)
	return start, strings.Contains("ZXx", f[0]), err
}
