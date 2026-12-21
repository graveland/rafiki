// SPDX-License-Identifier: Apache-2.0

package main

import (
	"testing"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/protocol"

	"github.com/multigres/testkit/assert"
)

func TestSnapshotToSummaryCarriesSettingsFields(t *testing.T) {
	c := assert.NewAborting(t)

	snap := childstore.Snapshot{ChildID: "c_1", Status: protocol.StatusIdle}
	cs := snapshotToSummary(snap, nil, nil)
	c.Nil(cs.ExecutorSet, "a nil stored executor set must stay absent")

	empty := []string{}
	snap.ExecutorSet = empty
	cs = snapshotToSummary(snap, nil, nil)
	c.Require().NotNil(cs.ExecutorSet, "an empty non-nil executor set must stay present")
	c.Len(*cs.ExecutorSet, 0, "ExecutorSet items")

	snap.ExecutorSet = nil
	snap.SecretSet = []string{"all", "db_*"}
	snap.NotifyPolicy = "result"
	snap.ContextWarning = 0.6
	cs = snapshotToSummary(snap, nil, nil)
	c.Nil(cs.ExecutorSet, "ExecutorSet must stay nil")
	c.EqDeep([]string{"all", "db_*"}, cs.SecretSet, "SecretSet")
	c.Eq("result", cs.Notify, "Notify")
	c.Eq("0.6", cs.ContextWarning, "ContextWarning")
}
