// SPDX-License-Identifier: Apache-2.0

package rafikidconfig

// TotalMemory reports the host's physical RAM in bytes.
func TotalMemory() (uint64, error) { return totalMemory() }
