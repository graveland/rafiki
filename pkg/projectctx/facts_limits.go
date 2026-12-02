// SPDX-License-Identifier: Apache-2.0

package projectctx

import "fmt"

const (
	maxRenderMarkers   = 4 // two files at up to two roots
	maxRenderRemotes   = 1024
	maxRenderFactBytes = 512 << 10
)

// ValidateRenderFactCounts guards conversion of repeated wire fields.
func ValidateRenderFactCounts(markers, remotes int) error {
	if markers > maxRenderMarkers {
		return fmt.Errorf("facts may contain at most %d markers", maxRenderMarkers)
	}
	if remotes > maxRenderRemotes {
		return fmt.Errorf("facts may contain at most %d remotes", maxRenderRemotes)
	}
	return nil
}

// ValidateRenderFacts bounds work for inputs from any source before rendering
// takes a DB connection. None of the errors include the supplied facts.
func ValidateRenderFacts(f Facts) error {
	if err := ValidateRenderFactCounts(len(f.Markers), len(f.Remotes)); err != nil {
		return err
	}
	n := len(f.Cwd) + len(f.GitToplevel) + len(f.MainCheckout) + len(f.GitConfigProject)
	for _, r := range f.Remotes {
		n += len(r.Name) + len(r.URL)
	}
	for _, m := range f.Markers {
		n += len(m.Dir) + len(m.File) + len(m.Slug)
	}
	if n > maxRenderFactBytes {
		return fmt.Errorf("facts may contain at most %d bytes of string data", maxRenderFactBytes)
	}
	return nil
}
