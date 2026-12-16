// SPDX-License-Identifier: Apache-2.0

package store

import "testing"

func TestMigrate0098ChildCompaction(t *testing.T) {
	testContextRelations(t, 98, "0098_child_compaction", "child_compaction", "child_compaction_one_unfinished", "child_compaction_by_daemon")
}
