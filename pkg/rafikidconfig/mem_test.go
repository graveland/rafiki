// SPDX-License-Identifier: Apache-2.0

package rafikidconfig_test

import (
	"testing"

	"go.graveland.dev/rafiki/pkg/rafikidconfig"
)

func TestTotalMemory(t *testing.T) {
	got, err := rafikidconfig.TotalMemory()
	if err != nil || got < 128<<20 {
		t.Fatalf("TotalMemory() = %d bytes, %v; want at least 128 MiB", got, err)
	}
}
