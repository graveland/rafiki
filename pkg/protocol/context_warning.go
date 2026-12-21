// SPDX-License-Identifier: Apache-2.0

package protocol

import (
	"math"
	"strconv"
	"strings"
)

const (
	// ContextWarningDefault is the wire word for "use the adaptive default".
	ContextWarningDefault = "default"
	// ContextWarningMin and ContextWarningMax bound an explicit level, as a
	// fraction of the model window.
	ContextWarningMin = 0.3
	ContextWarningMax = 0.9
)

// NormalizeContextWarning resolves a warning level. "default" is level 0, the
// adaptive default; a decimal inside [ContextWarningMin, ContextWarningMax]
// is itself. The empty string, zero, NaN and anything unparsable report
// ok=false, so a request built from a zero-valued struct can never clear a
// child's setting.
func NormalizeContextWarning(s string) (level float64, ok bool) {
	s = strings.TrimSpace(s)
	if s == ContextWarningDefault {
		return 0, true
	}
	v, err := strconv.ParseFloat(s, 64)
	if err != nil || math.IsNaN(v) || v < ContextWarningMin || v > ContextWarningMax {
		return 0, false
	}
	return v, true
}

// FormatContextWarning renders a stored level for the wire: 0 is "default".
func FormatContextWarning(level float64) string {
	if level == 0 {
		return ContextWarningDefault
	}
	return strconv.FormatFloat(level, 'f', -1, 64)
}
