// SPDX-License-Identifier: Apache-2.0

package rail_test

import (
	"testing"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/tui/rail"

	"github.com/multigres/testkit/assert"
)

// Seed copies the operator-set summary fields on BOTH paths: the create path
// when a row first appears, and the update path when a later summary refreshes
// an existing row.
func TestRailSeedCopiesSettingsFields(t *testing.T) {
	ck := assert.NewAborting(t)
	r := rail.New()

	// Create path.
	first := summary("c_1", "worker", "", "idle", 1)
	first.ExecutorSet = &rafikiv1.StringList{Items: []string{"ex_1", "ex_2"}}
	first.SecretSet = []string{"github", "aws-*"}
	first.Notify = "result"
	first.Routing = "sort=price"
	r.Seed([]*rafikiv1.ChildSummary{first})

	n, ok := r.Get("c_1")
	ck.Require().True(ok, "c_1 missing after create seed")
	ck.True(n.ExecutorSetKnown, "ExecutorSetKnown on create path")
	ck.EqDeep([]string{"ex_1", "ex_2"}, n.ExecutorSet, "ExecutorSet on create path")
	ck.EqDeep([]string{"github", "aws-*"}, n.SecretSet, "SecretSet on create path")
	ck.Eq("result", n.Notify, "Notify on create path")
	ck.Eq("sort=price", n.Routing, "Routing on create path")

	// Update path.
	second := summary("c_1", "worker", "", "idle", 2)
	second.ExecutorSet = &rafikiv1.StringList{Items: []string{"ex_3"}}
	second.SecretSet = []string{"none-needed"}
	second.Notify = ""
	second.Routing = "prefer=fireworks"
	r.Seed([]*rafikiv1.ChildSummary{second})

	n, ok = r.Get("c_1")
	ck.Require().True(ok, "c_1 missing after update seed")
	ck.True(n.ExecutorSetKnown, "ExecutorSetKnown on update path")
	ck.EqDeep([]string{"ex_3"}, n.ExecutorSet, "ExecutorSet on update path")
	ck.EqDeep([]string{"none-needed"}, n.SecretSet, "SecretSet on update path")
	ck.Eq("", n.Notify, "Notify on update path")
	ck.Eq("prefer=fireworks", n.Routing, "Routing on update path")
}

// Seed copies ChildSummary.context_warning on both paths, and clears it when
// the summary reports the adaptive default.
func TestRailSeedCopiesContextWarning(t *testing.T) {
	ck := assert.NewAborting(t)
	r := rail.New()

	first := summary("c_1", "worker", "", "idle", 1)
	first.ContextWarning = "0.6"
	r.Seed([]*rafikiv1.ChildSummary{first})
	n, ok := r.Get("c_1")
	ck.Require().True(ok, "c_1 missing after create seed")
	ck.Eq("0.6", n.ContextWarning, "ContextWarning on create path")

	second := summary("c_1", "worker", "", "idle", 2)
	second.ContextWarning = "0.8"
	r.Seed([]*rafikiv1.ChildSummary{second})
	n, _ = r.Get("c_1")
	ck.Eq("0.8", n.ContextWarning, "ContextWarning on update path")

	cleared := summary("c_1", "worker", "", "idle", 3)
	cleared.ContextWarning = ""
	r.Seed([]*rafikiv1.ChildSummary{cleared})
	n, _ = r.Get("c_1")
	ck.Eq("", n.ContextWarning, "ContextWarning cleared by an empty summary value")
}

// An absent executor_set is a legacy selector row, not an empty set, and a
// later summary without one resets the row back to unknown.
func TestRailSeedNilExecutorSetIsUnknown(t *testing.T) {
	ck := assert.NewAborting(t)
	r := rail.New()

	s := summary("c_1", "legacy", "", "idle", 1)
	r.Seed([]*rafikiv1.ChildSummary{s})
	n, ok := r.Get("c_1")
	ck.Require().True(ok, "c_1 missing")
	ck.False(n.ExecutorSetKnown, "ExecutorSetKnown for an absent executor_set")
	ck.Nil(n.ExecutorSet, "ExecutorSet for an absent executor_set")

	known := summary("c_1", "legacy", "", "idle", 2)
	known.ExecutorSet = &rafikiv1.StringList{Items: []string{"ex_1"}}
	r.Seed([]*rafikiv1.ChildSummary{known})
	n, _ = r.Get("c_1")
	ck.True(n.ExecutorSetKnown, "ExecutorSetKnown after a present set")
	ck.EqDeep([]string{"ex_1"}, n.ExecutorSet, "ExecutorSet after a present set")

	back := summary("c_1", "legacy", "", "idle", 3)
	r.Seed([]*rafikiv1.ChildSummary{back})
	n, _ = r.Get("c_1")
	ck.False(n.ExecutorSetKnown, "ExecutorSetKnown after an absent set returns")
	ck.Nil(n.ExecutorSet, "ExecutorSet after an absent set returns")
}

// SetSettings patches only the non-nil arguments, and an executor patch marks
// the set known. An unknown id is a no-op.
func TestRailSetSettingsPatchesOnlyNonNil(t *testing.T) {
	ck := assert.NewAborting(t)
	r := rail.New()
	s := summary("c_1", "worker", "", "idle", 1)
	s.SecretSet = []string{"github"}
	s.Notify = "result"
	// No executor_set: the row starts as a legacy selector row (unknown), so
	// the ExecutorSetKnown side effect of an executor patch is visible.
	r.Seed([]*rafikiv1.ChildSummary{s})
	r.SetSettings("c_1", nil, nil, nil, nil)
	n, ok := r.Get("c_1")
	ck.Require().True(ok, "c_1 missing")
	ck.False(n.ExecutorSetKnown, "ExecutorSetKnown after an all-nil patch on a legacy row")
	ck.Nil(n.ExecutorSet, "ExecutorSet after an all-nil patch on a legacy row")
	ck.EqDeep([]string{"github"}, n.SecretSet, "SecretSet after an all-nil patch")
	ck.Eq("result", n.Notify, "Notify after an all-nil patch")
	ck.Eq("", n.ContextWarning, "ContextWarning after an all-nil patch")

	executors := []string{"ex_new"}
	r.SetSettings("c_1", &executors, nil, nil, nil)
	n, _ = r.Get("c_1")
	ck.EqDeep([]string{"ex_new"}, n.ExecutorSet, "ExecutorSet after an executor patch")
	ck.True(n.ExecutorSetKnown, "ExecutorSetKnown after an executor patch")
	ck.EqDeep([]string{"github"}, n.SecretSet, "SecretSet must be untouched by an executor patch")
	ck.Eq("result", n.Notify, "Notify must be untouched by an executor patch")

	secrets := []string{"aws-*"}
	r.SetSettings("c_1", nil, &secrets, nil, nil)
	n, _ = r.Get("c_1")
	ck.EqDeep([]string{"ex_new"}, n.ExecutorSet, "ExecutorSet must be untouched by a secrets patch")
	ck.EqDeep([]string{"aws-*"}, n.SecretSet, "SecretSet after a secrets patch")
	ck.Eq("result", n.Notify, "Notify must be untouched by a secrets patch")

	notify := "all"
	r.SetSettings("c_1", nil, nil, &notify, nil)
	n, _ = r.Get("c_1")
	ck.EqDeep([]string{"ex_new"}, n.ExecutorSet, "ExecutorSet must be untouched by a notify patch")
	ck.EqDeep([]string{"aws-*"}, n.SecretSet, "SecretSet must be untouched by a notify patch")
	ck.Eq("all", n.Notify, "Notify after a notify patch")

	r.SetSettings("c_unknown", &executors, &secrets, &notify, nil)
	_, ok = r.Get("c_unknown")
	ck.False(ok, "SetSettings created a row for an unknown id")
}

// SetSettings updates ContextWarning only when the argument is non-nil.
func TestRailSetSettingsUpdatesContextWarning(t *testing.T) {
	ck := assert.NewAborting(t)
	r := rail.New()
	s := summary("c_1", "worker", "", "idle", 1)
	s.ContextWarning = "0.6"
	r.Seed([]*rafikiv1.ChildSummary{s})

	r.SetSettings("c_1", nil, nil, nil, nil)
	n, ok := r.Get("c_1")
	ck.Require().True(ok, "c_1 missing")
	ck.Eq("0.6", n.ContextWarning, "ContextWarning after an all-nil patch")

	level := "0.8"
	r.SetSettings("c_1", nil, nil, nil, &level)
	n, _ = r.Get("c_1")
	ck.Eq("0.8", n.ContextWarning, "ContextWarning after a context warning patch")

	reset := "default"
	r.SetSettings("c_1", nil, nil, nil, &reset)
	n, _ = r.Get("c_1")
	ck.Eq("", n.ContextWarning, "echoed default must store as the empty adaptive default")
}
