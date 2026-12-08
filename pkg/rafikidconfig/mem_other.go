//go:build !darwin && !linux

// SPDX-License-Identifier: Apache-2.0

package rafikidconfig

import (
	"fmt"
	"runtime"
)

func totalMemory() (uint64, error) {
	return 0, fmt.Errorf("physical RAM probe is not supported on %s", runtime.GOOS)
}
