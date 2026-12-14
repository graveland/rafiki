// SPDX-License-Identifier: Apache-2.0

package presets

import (
	"fmt"
	"strings"

	"go.graveland.dev/rafiki/pkg/protocol"
)

// ValidatePinSpecs checks a single caller-supplied list without resolving,
// reordering or deduplicating it. Combined admission is a separate step.
func ValidatePinSpecs(specs []protocol.PinSpec) error {
	const maxSpecs = 32
	if len(specs) > maxSpecs {
		return fmt.Errorf("pins[%d]: at most %d pins may be supplied", maxSpecs, maxSpecs)
	}
	for i, spec := range specs {
		if (spec.Text == "") == (spec.MemoryPath == "") {
			return fmt.Errorf("pins[%d]: set exactly one of text or memory_path", i)
		}
		if strings.TrimSpace(spec.Why) == "" {
			return fmt.Errorf("pins[%d]: why is required", i)
		}
	}
	return nil
}
