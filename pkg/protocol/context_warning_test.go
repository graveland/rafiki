// SPDX-License-Identifier: Apache-2.0

package protocol

import (
	"testing"

	"github.com/multigres/testkit/assert"
)

func TestNormalizeContextWarning(t *testing.T) {
	c := assert.NewAborting(t)
	accepted := []struct {
		in   string
		want float64
	}{
		{"default", 0},
		{" default ", 0},
		{"0.6", 0.6},
		{" 0.6 ", 0.6},
		{"0.3", 0.3},
		{"0.9", 0.9},
	}
	for _, tc := range accepted {
		got, ok := NormalizeContextWarning(tc.in)
		c.True(ok, "NormalizeContextWarning(%q) should accept, got ok=false", tc.in)
		c.Eq(tc.want, got, "NormalizeContextWarning(%q)", tc.in)
	}
	refused := []string{"", "0", "0.29", "0.91", "1", "-0.5", "abc", "NaN", "nan", "Inf", "+Inf", "Default"}
	for _, in := range refused {
		got, ok := NormalizeContextWarning(in)
		c.False(ok, "NormalizeContextWarning(%q) should refuse, got ok=true level=%v", in, got)
		c.Eq(0.0, got, "NormalizeContextWarning(%q) refused level", in)
	}
}

func TestFormatContextWarning(t *testing.T) {
	c := assert.NewAborting(t)
	c.Eq("default", FormatContextWarning(0), "zero level renders as default")
	c.Eq("0.6", FormatContextWarning(0.6), "0.6")
	c.Eq("0.35", FormatContextWarning(0.35), "0.35")
}
