// SPDX-License-Identifier: Apache-2.0

package inject_test

import (
	"strings"
	"testing"

	"go.graveland.dev/rafiki/pkg/inject"

	"github.com/multigres/testkit/assert"
)

func TestCompactionGuidanceCarriesTheHandoverRule(t *testing.T) {
	c := assert.NewAborting(t)
	g := inject.CompactionGuidance("compact")
	for _, want := range []string{
		"Use compact with a handover at the first safe checkpoint",
		"carry only what exists nowhere else",
		"not by re-reading",
		"Do not poll context usage routinely",
	} {
		c.True(strings.Contains(g, want), "CompactionGuidance must contain %q", want)
	}
}
