// SPDX-License-Identifier: Apache-2.0

package recalldb

import "testing"

func TestTaskNoteStripsLeaf(t *testing.T) {
	for _, tc := range []struct{ path, handle string }{{"l.tasks.2.1", "2"}, {"l.tasks.2", ""}, {"l.tasks.2.1.n", "2.1"}} {
		key, ok := taskNote(tc.path)
		if ok != (tc.handle != "") || ok && (key.scope != "l" || key.handle != tc.handle) {
			t.Errorf("taskNote(%q) = %v, %t; want scope l and handle %q when present", tc.path, key, ok, tc.handle)
		}
	}
}
