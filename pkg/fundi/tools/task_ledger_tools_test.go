// SPDX-License-Identifier: Apache-2.0

package tools

import (
	"context"

	"encoding/json"
	"testing"

	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/recall"
	"go.graveland.dev/rafiki/pkg/tasks"
)

func TestTaskLedgerChildPathValidationOnlyOnAdd(t *testing.T) {
	a := assert.NewAborting(t)
	store := tasks.NewMemoryStore()
	legacy := tasks.Ledger{OwnerUserID: "owner", Scope: "child.legacy-name"}
	_, err := store.Add(t.Context(), legacy, "", []tasks.NewTask{{Content: "legacy"}})
	a.NoError(err)
	reg := DefaultBlueprint.MaterializeAll(ToolOpts{Tasks: store, OwnerUserID: "owner", ChildID: "c_self"})
	for _, scope := range []string{"child", legacy.Scope} {
		args, err := json.Marshal(map[string]any{"ledger": scope, "items": []any{map[string]string{"content": "no"}}})
		a.NoError(err)
		_, err = reg.Execute(t.Context(), "task_add", args)
		a.Error(err)
		a.StrContains(err.Error(), "second label must be a child id")
	}
	out, err := reg.Execute(t.Context(), "task_add", json.RawMessage(`{"ledger":"child.c_Valid.notes","items":[{"content":"yes"}]}`))
	a.NoError(err)
	a.StrContains(out.Text, "yes")
	for _, verb := range []string{"task_list", "task_frontier"} {
		out, err := reg.Execute(t.Context(), verb, json.RawMessage(`{"ledger":"child.legacy-name"}`))
		a.NoError(err, verb)
		a.StrContains(out.Text, "1 ☐ legacy")
	}
	out, err = reg.Execute(t.Context(), "task_ledgers", json.RawMessage(`{"under":"child.legacy-name"}`))
	a.NoError(err)
	a.StrContains(out.Text, legacy.Scope)
}

func TestTaskClaimUsesChildID(t *testing.T) {
	a := assert.NewAborting(t)
	store := tasks.NewMemoryStore()
	ledger := tasks.Ledger{OwnerUserID: "owner", Scope: "projects.demo"}
	_, err := store.Add(t.Context(), ledger, "", []tasks.NewTask{{Name: "first", Content: "work", Metadata: map[string]string{"mode": "afk"}}, {Name: "second", Content: "next"}})
	a.NoError(err)
	reg := DefaultBlueprint.MaterializeAll(ToolOpts{Tasks: store, OwnerUserID: ledger.OwnerUserID, ChildID: "c_writer"})
	for _, call := range []struct{ verb, args, want string }{
		{"task_block", `{"ledger":"projects.demo","ref":"second","blocked_by":["first"]}`, "next"},
		{"task_frontier", `{"ledger":"projects.demo","metadata":{"mode":"afk"},"limit":1}`, "1 task(s)"},
		{"task_claim", `{"ledger":"projects.demo","ref":"first","assignee":"c_wrong"}`, "[@c_writer]"},
		{"task_frontier", `{"ledger":"projects.demo"}`, "0 task(s)"},
		{"task_release", `{"ledger":"projects.demo","ref":"first"}`, "1 ☐ work"},
		{"task_block", `{"ledger":"projects.demo","ref":"second","blocked_by":[]}`, "next"},
		{"task_frontier", `{"ledger":"projects.demo"}`, "2 task(s)"},
	} {
		out, err := reg.Execute(t.Context(), call.verb, json.RawMessage(call.args))
		a.NoError(err, call.verb)
		a.StrContains(out.Text, call.want)
	}
}

type frontierLimitStore struct {
	tasks.Store
	limit int
}

func (s *frontierLimitStore) Frontier(_ context.Context, _ tasks.Ledger, _ map[string]string, limit int) ([]tasks.Task, error) {
	s.limit = limit
	return nil, nil
}

func TestTaskFrontierClampsLimit(t *testing.T) {
	a := assert.NewAborting(t)
	store := &frontierLimitStore{}
	reg := DefaultBlueprint.MaterializeAll(ToolOpts{Tasks: store, OwnerUserID: "owner", ChildID: "c_self"})
	for _, tc := range []struct {
		input string
		want  int
	}{
		{`{}`, 0}, {`{"limit":35}`, 35}, {`{"limit":9000}`, 2000},
	} {
		_, err := reg.Execute(t.Context(), "task_frontier", json.RawMessage(tc.input))
		a.NoError(err)
		a.Eq(tc.want, store.limit)
	}
}

func TestTaskLedgersRefusesSharedPrefix(t *testing.T) {
	reg := DefaultBlueprint.MaterializeAll(ToolOpts{Tasks: tasks.NewMemoryStore(), OwnerUserID: "owner"})
	_, err := reg.Execute(t.Context(), "task_ledgers", json.RawMessage(`{"under":"shared.x"}`))
	assert.NewAborting(t).ErrorIs(err, recall.ErrReservedPath)
}
