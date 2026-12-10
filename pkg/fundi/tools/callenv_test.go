// SPDX-License-Identifier: Apache-2.0

package tools

import (
	"context"
	"slices"
	"testing"

	"github.com/multigres/testkit/assert"
)

// TestCallEnvRoundTripsAndIsCopied pins the helper's contract: what a call
// attaches is what its tools read, an unset call env reads as nil (the
// "behaves exactly as before" case), an empty map attaches nothing, and the
// map is copied so a caller reusing it for the next call cannot rewrite the
// environment of a job that started under this one.
func TestCallEnvRoundTripsAndIsCopied(t *testing.T) {
	c := assert.NewAborting(t)

	c.True(CallEnvFrom(context.Background()) == nil, "unset call env")
	c.EqDeep([]string(nil), CallEnvEntries(context.Background()), "unset call env entries")

	ctx := WithCallEnv(context.Background(), map[string]string{"GH_TOKEN": "value"})
	c.EqDeep(map[string]string{"GH_TOKEN": "value"}, CallEnvFrom(ctx), "round trip")
	c.EqDeep([]string{"GH_TOKEN=value"}, CallEnvEntries(ctx), "entries")

	src := map[string]string{"GH_TOKEN": "value"}
	ctx = WithCallEnv(context.Background(), src)
	src["GH_TOKEN"] = "rewritten"
	c.Eq("value", CallEnvFrom(ctx)["GH_TOKEN"], "the attached map must be a copy")

	c.True(CallEnvFrom(WithCallEnv(context.Background(), map[string]string{})) == nil,
		"an empty call env attaches nothing")
}

// TestCallEnvEntriesAreSorted: the entries a subprocess receives must not
// depend on map iteration order, so a background job's environment is
// reproducible from call to call.
func TestCallEnvEntriesAreSorted(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := WithCallEnv(context.Background(), map[string]string{"PGPASSWORD": "p", "GH_TOKEN": "g", "AWS_KEY": "a"})
	got := CallEnvEntries(ctx)
	c.True(slices.IsSorted(got), "entries are sorted by name: %v", got)
	c.EqDeep([]string{"AWS_KEY=a", "GH_TOKEN=g", "PGPASSWORD=p"}, got, "entries")
}
