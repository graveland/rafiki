// SPDX-License-Identifier: Apache-2.0

package recall

import (
	"fmt"
	"strings"
	"testing"

	"github.com/multigres/testkit/assert"
)

func TestAutoLoadBudgetAndDeterministicWholeSuffix(t *testing.T) {
	ck := assert.NewAborting(t)
	in := RenderInput{Match: ProjectMatch{Slug: "demo", Rule: RuleGitConfig}, TopLevel: true, TaskTools: true}
	first := strings.Repeat("é", 8000)
	second := strings.Repeat("ü", 6700)
	in.Instructions = []InstructionEntry{
		{Path: "projects.demo.auto-load", Name: "a", Body: strings.Repeat("p", 4000)},
		{Path: "user.auto-load", Name: "b", Body: second},
		{Path: "user.auto-load", Name: "a", Body: first},
	}
	for i := range 6 {
		in.Instructions = append(in.Instructions, InstructionEntry{Path: "projects.demo.auto-load", Name: fmt.Sprintf("z%d", i), Body: "not even a byte of this"})
	}
	in.InstructionMore = 3
	in.Index = []IndexEntry{{Path: "user", Name: "facts", Hook: "ordinary"}}
	got := Render(in)
	ck.StrContains(got.AutoLoadText, "(user.auto-load, projects.demo.auto-load)\n\n"+first+"\n\n"+second)
	ck.StrContains(got.AutoLoadText, "projects.demo.auto-load/z3 (5 more omitted)")
	ck.NotStrContains(got.AutoLoadText, "projects.demo.auto-load/z4")
	ck.NotStrContains(got.AutoLoadText, "not even a byte")
	ck.True(got.Stats.AutoLoadBytes <= AutoLoadBudgetBytes)
	ck.True(len(got.Text) <= BlockBudgetBytes)
	ck.Eq(10, got.Stats.AutoLoadOmitted)
	ck.Eq(10, got.Stats.OmittedCount)
	ck.Eq(len(first), got.Entries[0].Bytes)
	ck.False(got.Entries[1].Omitted)
	ck.True(got.Entries[2].Omitted)
	ck.True(strings.Index(got.Text, first) < strings.Index(got.Text, "Memory is shared"))
}
