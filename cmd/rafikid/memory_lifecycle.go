// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/fundi/tools"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/recall"
)

type connectMemoryLifecycle struct {
	c     *Controller
	store recall.MemoryLifecycleStore
}

var _ connectapi.MemoryLifecycleHandler = connectMemoryLifecycle{}

func mountMemoryLifecycle(s *connectapi.Server, c *Controller) {
	wireConnectMemory(s, c)
	if c.recall != nil {
		if st, ok := recall.ObservedMemoryLifecycleBatch(c.recall.st, c.publishLifecycleChanges); ok {
			s.SetMemoryLifecycleHandler(connectMemoryLifecycle{c, st})
		}
	}
}

func (m connectMemoryLifecycle) ListMemoryTrash(ctx context.Context, q recall.MemoryTrashQuery) (recall.MemoryTrashPage, error) {
	return m.store.ListMemoryTrash(m.c.bindControlMemoryActor(ctx), q)
}
func (m connectMemoryLifecycle) RestoreMemory(ctx context.Context, spec recall.RestoreMemorySpec) (recall.LifecycleResult, error) {
	return m.store.RestoreMemory(m.c.bindControlMemoryActor(ctx), spec)
}
func (m connectMemoryLifecycle) DeleteMemoryTree(ctx context.Context, path string, count *int32, lift bool) (recall.LifecycleResult, error) {
	return m.store.DeleteMemoryTreeLifecycle(m.c.bindControlMemoryActor(ctx), path, count, lift)
}
func (m connectMemoryLifecycle) DeleteMemories(ctx context.Context, ids []string, lift bool) (recall.LifecycleResult, error) {
	return m.store.DeleteMemoriesLifecycle(m.c.bindControlMemoryActor(ctx), ids, lift)
}
func (m connectMemoryLifecycle) MoveMemoryTree(ctx context.Context, spec recall.MoveMemoryTreeSpec) (recall.LifecycleResult, error) {
	return m.move(m.c.bindControlMemoryActor(ctx), spec)
}
func (m connectMemoryLifecycle) move(ctx context.Context, spec recall.MoveMemoryTreeSpec) (recall.LifecycleResult, error) {
	r, err := m.store.MoveMemoryTree(ctx, spec)
	if err == nil && r.Memories+r.Tasks > 0 && strings.HasPrefix(spec.Source, "projects.") && m.c.st != nil && m.c.recall.render != nil {
		slug, _, _ := strings.Cut(strings.TrimPrefix(spec.Source, "projects."), ".")
		owner := recall.ActorFromContext(ctx).OwnerUserID
		check, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
		defer cancel()
		for _, ch := range m.c.st.List() {
			if ch.OwnerUserID != owner || ch.Status == protocol.StatusExited || check.Err() != nil {
				continue
			}
			block, ok, e := m.c.recall.render.MemoryBlock(check, ch.ChildID)
			if e == nil && ok && block.OwnerUserID == owner && block.Project == slug {
				r.Warnings = append(r.Warnings, "Live agents still use the old project slug and may recreate its ledger.")
				break
			}
		}
	}
	return r, err
}

type mcpMemoryMoveTree struct {
	lifecycle connectMemoryLifecycle
	actor     recall.Actor
}

func (m mcpMemoryMoveTree) Name() string { return "memory_move_tree" }
func (m mcpMemoryMoveTree) Description() string {
	return "Rename one deep memory subtree into an empty, disjoint subtree. At most 25 rows; protected paths are refused."
}
func (m mcpMemoryMoveTree) InputSchema() tools.Schema {
	return tools.Schema{Type: "object", Required: []string{"source", "destination"}, Properties: []tools.SchemaProperty{
		{Name: "source", Type: "string", Description: "Source tree prefix"},
		{Name: "destination", Type: "string", Description: "Destination tree prefix"},
		{Name: "expect_count", Type: "integer", Description: "Optional expected number of changed rows"},
	}}
}
func (m mcpMemoryMoveTree) Execute(ctx context.Context, in tools.ToolInput) (tools.ToolResult, error) {
	if m.actor.Kind != recall.ActorTopLevelAgent {
		return tools.ToolResult{}, recall.ErrProtectedMemory
	}
	var p struct {
		Source      string `json:"source"`
		Destination string `json:"destination"`
		ExpectCount *int64 `json:"expect_count"`
	}
	if err := in.Unmarshal(&p); err != nil {
		return tools.ToolResult{}, err
	}
	r, err := m.lifecycle.move(recall.WithActor(ctx, m.actor), recall.MoveMemoryTreeSpec{Source: p.Source, Destination: p.Destination, ExpectCount: p.ExpectCount})
	if err != nil {
		for _, safe := range []error{recall.ErrProtectedMemory, recall.ErrNotFound, recall.ErrLifecycleConflict, recall.ErrPendingLocked, recall.ErrInvalidPath, recall.ErrInvalidInstruction, recall.ErrMemoryWriteTimeout, recall.ErrExpectedCount, context.Canceled, context.DeadlineExceeded} {
			if errors.Is(err, safe) {
				return tools.ToolResult{}, safe
			}
		}
		return tools.ToolResult{}, errors.New("memory tree move failed")
	}
	b, err := json.Marshal(r)
	return tools.NewTextResult(string(b)), err
}
