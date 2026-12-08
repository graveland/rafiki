// SPDX-License-Identifier: Apache-2.0

package rafikidconfig_test

import (
	"runtime"
	"testing"

	"go.graveland.dev/rafiki/pkg/rafikidconfig"
)

func TestTotalMemory(t *testing.T) {
	got, err := rafikidconfig.TotalMemory()
	if runtime.GOOS != "darwin" && runtime.GOOS != "linux" {
		if got != 0 || err == nil {
			t.Fatalf("TotalMemory() = %d bytes, %v; want zero and an error on %s", got, err, runtime.GOOS)
		}
		return
	}
	if err != nil || got < 128<<20 {
		t.Fatalf("TotalMemory() = %d bytes, %v; want at least 128 MiB", got, err)
	}
}
