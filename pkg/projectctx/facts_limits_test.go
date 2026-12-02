// SPDX-License-Identifier: Apache-2.0

package projectctx

import (
	"testing"

	"github.com/multigres/testkit/assert"
)

func TestValidateRenderFactsRejectsInvalidUTF8InEveryString(t *testing.T) {
	const bad = "private-\xff"
	for name, facts := range map[string]Facts{
		"cwd":                {Cwd: bad},
		"git toplevel":       {GitToplevel: bad},
		"main checkout":      {MainCheckout: bad},
		"git config project": {GitConfigProject: bad},
		"remote name":        {Remotes: []Remote{{Name: bad}}},
		"remote URL":         {Remotes: []Remote{{URL: bad}}},
		"marker dir":         {Markers: []Marker{{Dir: bad}}},
		"marker file":        {Markers: []Marker{{File: bad}}},
		"marker slug":        {Markers: []Marker{{Slug: bad}}},
	} {
		t.Run(name, func(t *testing.T) {
			ck := assert.NewAborting(t)
			err := ValidateRenderFacts(facts)
			ck.True(err != nil)
			ck.Eq("project facts contain invalid UTF-8", err.Error())
		})
	}
}
