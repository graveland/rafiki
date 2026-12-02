// SPDX-License-Identifier: Apache-2.0

package tui

import (
	"context"
	"fmt"
	"slices"
	"strings"

	tea "charm.land/bubbletea/v2"
	"connectrpc.com/connect"
	pb "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
)

func (c *Cockpit) openMemoryTrash(batch *string) tea.Cmd {
	c.tree.panel = &memoryPanel{mode: "trash", batch: batch, selected: make(map[string]bool)}
	return c.readMemoryTrash(false)
}

func (c *Cockpit) readMemoryTrash(more bool) tea.Cmd {
	p, client := c.tree.panel, c.client
	req := &pb.ListMemoryTrashRequest{BatchId: p.batch}
	if more {
		if p.busy || p.trashToken == "" {
			return nil
		}
		req.PageToken = p.trashToken
	} else {
		// Only a successful ListMemoryTrash page can offer restore targets.
		// Restore-as may create a different live ID and leave an audit-only
		// tombstone. Never infer which IDs are still eligible from a receipt.
		p.trash, p.trashToken, p.trashLoaded = nil, "", false
		clear(p.selected)
	}
	return c.memoryPanelCmd(false, func(ctx context.Context) func() tea.Cmd {
		r, err := client.ListMemoryTrash(ctx, connect.NewRequest(req))
		return func() tea.Cmd {
			if err != nil {
				msg := memoryPanelError("Trash list", err) + "; r to refresh"
				if p.status != "" {
					msg = p.status + "\n" + msg
				}
				p.status = msg
				return nil
			}
			for _, row := range r.Msg.GetEntries() {
				if row != nil {
					p.trash = append(p.trash, row)
				}
			}
			p.cursor = max(0, min(p.cursor, len(p.trash)-1))
			p.trashToken = r.Msg.GetNextPageToken()
			p.trashLoaded = true
			return nil
		}
	})
}

func memoryTrashRow(row *pb.MemoryTrashEntry, cursor, marked bool) string {
	badge := "[ ] "
	if marked {
		badge = "[x] "
	}
	label := badge + row.GetPath() + "/" + row.GetName()
	if t := treeTimestamp(row.GetDeletedAt()); t != "" {
		label += " · " + t
	}
	if row.GetMoveTombstone() {
		label += " · move source"
	}
	return memoryPanelRow(cursor, label)
}

func (c *Cockpit) memoryTrashKey(k string) tea.Cmd {
	p := c.tree.panel
	if k == "esc" {
		return c.openMemoryTrash(nil)
	}
	if k == "r" {
		p.status, p.conflicts = "", ""
		return c.readMemoryTrash(false)
	}
	if !p.busy && len(p.trash) == 0 && (k == "down" || k == "j") {
		return c.readMemoryTrash(true)
	}
	if p.busy || !p.trashLoaded || p.cursor >= len(p.trash) {
		return nil
	}
	item := p.trash[p.cursor]
	key := item.GetPath() + "/" + item.GetName()
	switch k {
	case "up", "k":
		p.conflicts = ""
		p.cursor = max(0, p.cursor-1)
	case "down", "j":
		p.conflicts = ""
		if p.cursor == len(p.trash)-1 {
			p.status = ""
			return c.readMemoryTrash(true)
		}
		p.cursor++
	case "enter", "right":
		if id := item.GetBatchId(); p.batch == nil && id != "" {
			return c.openMemoryTrash(&id)
		}
	case "space":
		if p.batch != nil {
			p.selected[item.GetId()] = !p.selected[item.GetId()]
		}
	case "s":
		c.askMemoryRestore(&pb.RestoreMemoryRequest{Target: &pb.RestoreMemoryRequest_Id{Id: item.GetId()}}, "Restore "+key)
	case "R":
		id := item.GetBatchId()
		if p.batch != nil {
			id = *p.batch
		}
		if id == "" {
			p.status = "This row has no delete batch"
			return nil
		}
		req := &pb.RestoreMemoryRequest{Target: &pb.RestoreMemoryRequest_BatchId{BatchId: id}}
		for _, row := range p.trash {
			if p.selected[row.GetId()] {
				req.SelectedIds = append(req.SelectedIds, row.GetId())
			}
		}
		label := "Restore the entire batch " + id + " (including unlisted rows)"
		if len(req.SelectedIds) > 0 {
			label = fmt.Sprintf("Restore %d marked rows of batch %s", len(req.SelectedIds), id)
		}
		c.askMemoryRestore(req, label)
	case "a":
		return c.promptMemoryField("Restore "+key+" as path/name: ", key, func(value string) tea.Cmd {
			path, name, ok := strings.Cut(value, "/")
			if !ok || path == "" || name == "" {
				p.status = "Enter both path and name"
				return nil
			}
			c.askMemoryRestore(&pb.RestoreMemoryRequest{Target: &pb.RestoreMemoryRequest_Id{Id: item.GetId()}, RestoreAsPath: &path, RestoreAsName: &name}, "Restore "+key+" as "+value)
			return nil
		})
	}
	return nil
}

func (c *Cockpit) askMemoryRestore(req *pb.RestoreMemoryRequest, label string) {
	p, client := c.tree.panel, c.client
	p.confirm = label + "? y/n"
	p.conflicts = ""
	p.commit = func() tea.Cmd {
		return c.memoryPanelCmd(true, func(ctx context.Context) func() tea.Cmd {
			r, err := client.RestoreMemory(ctx, connect.NewRequest(req))
			return func() tea.Cmd {
				if err != nil {
					p.status = memoryPanelError("Restore", err) + "; checking current trash before another attempt"
					return tea.Batch(c.readMemoryTrash(false), c.treeReadCmd(c.tree.refresh()))
				}
				if conflicts := r.Msg.GetConflicts(); len(conflicts) > 0 {
					p.status = "Nothing restored. Try selected rows or restore-as."
					p.conflicts, p.top = memoryConflictLines(conflicts), 0
					if slices.ContainsFunc(conflicts, func(row *pb.MemoryConflict) bool {
						return row.GetKind() == pb.MemoryConflictKind_MEMORY_CONFLICT_KIND_INELIGIBLE
					}) {
						p.status = "Nothing restored. This selection includes an ineligible row; reloading trash."
						return c.readMemoryTrash(false)
					}
					return nil
				}
				p.status = fmt.Sprintf("Restored %d memories", r.Msg.GetRestored())
				return tea.Batch(c.readMemoryTrash(false), c.treeReadCmd(c.tree.refresh()))
			}
		})
	}
}

func memoryConflictLines(conflicts []*pb.MemoryConflict) string {
	var rows []string
	for _, conflict := range conflicts {
		key := conflict.GetPath()
		if name := conflict.GetName(); name != "" {
			key += "/" + name
		}
		if key == "" {
			key = conflict.GetId()
		}
		rows = append(rows, strings.ToLower(strings.TrimPrefix(conflict.GetKind().String(), "MEMORY_CONFLICT_KIND_"))+": "+key)
	}
	return strings.Join(rows, "\n")
}
