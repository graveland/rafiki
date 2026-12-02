// SPDX-License-Identifier: Apache-2.0

package recalldb

import (
	"strings"
	"time"

	"go.graveland.dev/rafiki/pkg/recall"
	"go.graveland.dev/rafiki/pkg/tasksdb"
)

// The last interior tasks label belongs to the most specific ledger. Numeric
// labels then form one stable hierarchical handle; never resolve mutable task
// aliases or fall back from a missing descendant handle to its parent.
func taskNote(path string) (key taskNoteKey, reserved bool) {
	labels := strings.Split(path, ".")
	for i := len(labels) - 1; i > 0; i-- {
		if labels[i] != "tasks" {
			continue
		}
		key.scope = strings.Join(labels[:i], ".")
		end := i + 1
		for end < len(labels) && strings.Trim(labels[end], "0123456789") == "" && labels[end] != "" {
			end++
		}
		key.handle = strings.Join(labels[i+1:end], ".")
		return key, true
	}
	return key, false
}

type taskNoteKey struct{ scope, handle string }

func validateMovedNote(oldPath, newPath, source, destination string, created time.Time, members map[taskNoteKey]tasksdb.RenameMember) error {
	old, oldNote := taskNote(oldPath)
	next, newNote := taskNote(newPath)
	if !oldNote && !newNote {
		return nil
	}
	row, ok := members[old]
	if !oldNote || !newNote || !ok || row.CreatedAt.After(created) || !pathWithin(row.Scope, source) || next.scope != destination+strings.TrimPrefix(row.Scope, source) || next.handle != row.Handle {
		return recall.ErrLifecycleConflict
	}
	return nil
}

func renameEndpoint(a recall.Actor, path string) error {
	if err := treeEndpoint(a, path); err != nil {
		return err
	}
	if pathWithin(path, "child") {
		return recall.ErrProtectedMemory
	}
	if _, reserved := taskNote(path); reserved {
		return recall.ErrLifecycleConflict
	}
	return nil
}
