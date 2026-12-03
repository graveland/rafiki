// SPDX-License-Identifier: Apache-2.0

package recalldb

import (
	"strings"
	"time"

	"go.graveland.dev/rafiki/pkg/recall"
	"go.graveland.dev/rafiki/pkg/tasksdb"
)

// The last qualifying tasks label belongs to the most specific ledger. Only
// a numeric handle makes this a note; ordinary nonnumeric paths stay ordinary.
// Never resolve aliases or fall back from a missing descendant to its parent.
// Restore passes these exact keys to SQL rather than re-parsing paths there.
func taskNote(path string) (taskNoteKey, bool) {
	end := strings.LastIndexByte(path, '.')
	if end < 0 {
		return taskNoteKey{}, false
	}
	parent := path[:end]
	labels := strings.Split(parent, ".")
	for i := len(labels) - 1; i > 0; i-- {
		if labels[i] != "tasks" {
			continue
		}
		end := i + 1
		for end < len(labels) && labels[end] != "" && labels[end][0] != '0' && strings.Trim(labels[end], "0123456789") == "" {
			end++
		}
		if end > i+1 {
			return taskNoteKey{strings.Join(labels[:i], "."), strings.Join(labels[i+1:end], ".")}, true
		}
	}
	return taskNoteKey{}, false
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
	// A tree endpoint at the ledger root would detach all of its notes.
	if _, note := taskNote(path + ".note"); note || strings.HasSuffix(path, ".tasks") {
		return recall.ErrLifecycleConflict
	}
	return nil
}
