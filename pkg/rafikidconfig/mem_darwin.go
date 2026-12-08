// SPDX-License-Identifier: Apache-2.0

package rafikidconfig

import (
	"encoding/binary"
	"fmt"
	"syscall"
)

func totalMemory() (uint64, error) {
	raw, err := syscall.Sysctl("hw.memsize")
	if err != nil {
		return 0, err
	}
	// Sysctl assumes a string and drops one trailing NUL. For hw.memsize
	// that byte can be the high byte of the little-endian uint64.
	if len(raw) == 7 {
		raw += "\x00"
	}
	if len(raw) != 8 {
		return 0, fmt.Errorf("hw.memsize: unexpected result length %d", len(raw))
	}
	return binary.LittleEndian.Uint64([]byte(raw)), nil
}
