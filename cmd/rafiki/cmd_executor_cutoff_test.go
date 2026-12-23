// SPDX-License-Identifier: Apache-2.0

package main

import (
	"strings"
	"testing"

	"github.com/multigres/testkit/assert"
)

func TestWarnExecutorsCutOff(t *testing.T) {
	c := assert.NewCollecting(t)
	var out strings.Builder
	warnExecutorsCutOff(&out, 50, 50)
	warnExecutorsCutOff(&out, 3, 0) // a daemon that reports no total
	c.Eq("", out.String(), "a whole listing says nothing")
	warnExecutorsCutOff(&out, 50, 73)
	c.StrContains(out.String(), "Showing 50 of 73", "a cut-off listing says so")
}
