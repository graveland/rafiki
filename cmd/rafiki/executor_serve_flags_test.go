// SPDX-License-Identifier: Apache-2.0

package main

import (
	"cmp"
	"slices"
	"testing"

	"github.com/multigres/testkit/assert"
	"github.com/spf13/pflag"

	"go.graveland.dev/rafiki/test/executorflags"
)

// A flag that stops consuming its next word can hide a real -P switch from
// the fixture guard. Compare to the actual command, without executing it.
func TestExecutorServeFlagGrammar(t *testing.T) {
	c := assert.NewAborting(t)
	root := newRootCmd()
	serve, args, err := root.Find([]string{"executor", "serve"})
	c.NoError(err)
	c.Eq("rafiki executor serve", serve.CommandPath())
	c.Eq(0, len(args))
	c.Eq(false, serve.DisableFlagParsing)

	// Follow Cobra's execute order. Help merges inherited flags before adding
	// -h/--help, and only this command's own Version can add --version here.
	serve.InitDefaultHelpFlag()
	serve.InitDefaultVersionFlag()
	c.NoError(serve.ParseFlags(nil))
	var got []executorflags.Flag
	serve.Flags().VisitAll(func(f *pflag.Flag) {
		got = append(got, executorflags.Flag{
			Name: f.Name, Shorthand: f.Shorthand, Type: f.Value.Type(), NoOptDefVal: f.NoOptDefVal,
		})
	})
	want, err := executorflags.Inventory()
	c.NoError(err)
	byName := func(a, b executorflags.Flag) int { return cmp.Compare(a.Name, b.Name) }
	slices.SortFunc(got, byName)
	slices.SortFunc(want, byName)
	c.EqDiff(want, got, "executor serve flag grammar drifted from the fixture inventory")
}
