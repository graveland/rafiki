// SPDX-License-Identifier: Apache-2.0

package projectctx

import (
	"errors"
	"fmt"
	"unicode/utf8"
)

// ErrRenderFactsUTF8 indicates that facts cannot be encoded as protobuf strings.
var ErrRenderFactsUTF8 = errors.New("project facts contain invalid UTF-8")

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

// ValidateRenderFacts checks size and UTF-8 before protobuf encoding or
// opening a render snapshot. None of the errors include the supplied facts.
func ValidateRenderFacts(f Facts) error {
	if err := ValidateRenderFactCounts(len(f.Markers), len(f.Remotes)); err != nil {
		return err
	}
	remaining := maxRenderFactBytes
	check := func(fields ...string) error {
		for _, field := range fields {
			if len(field) > remaining {
				return fmt.Errorf("facts may contain at most %d bytes of string data", maxRenderFactBytes)
			}
			remaining -= len(field)
			if !utf8.ValidString(field) {
				return ErrRenderFactsUTF8
			}
		}
		return nil
	}
	if err := check(f.MachineName, f.Cwd, f.GitToplevel, f.MainCheckout, f.GitConfigProject); err != nil {
		return err
	}
	for _, r := range f.Remotes {
		if err := check(r.Name, r.URL); err != nil {
			return err
		}
	}
	for _, m := range f.Markers {
		if err := check(m.Dir, m.File, m.Slug); err != nil {
			return err
		}
	}
	return nil
}
