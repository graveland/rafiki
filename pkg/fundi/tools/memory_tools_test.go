// SPDX-License-Identifier: Apache-2.0

package tools

import (
	"context"
	"encoding/json"
	"slices"
	"testing"
	"time"

	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/recall"
)

func TestMemoryPutToolPassesExpectVersion(t *testing.T) {
	c := assert.NewAborting(t)
	fake := &fakeRecallBinding{putRec: recall.Memory{Version: 1}}
	tool, err := MemoryPutBlueprint{}.Materialize(ToolOpts{Recall: fake})
	c.NoError(err, "materialize")
	c.StrContains(tool.Description(), "omitting valid_until clears any expiry", "whole replacement description")
	_, err = tool.Execute(t.Context(), ToolInput(`{"path":"proj.fact","body":"text"}`))
	c.NoError(err, "unconditional put")
	c.Nil(fake.putVersion, "omitted version")
	c.Nil(fake.putMemoryID, "omitted ID")
	c.Nil(fake.putExpiry, "omitted expiry")
	result, err := tool.Execute(t.Context(), ToolInput(`{"path":"proj.fact","body":"text","expect_version":0,"expect_memory_id":"","valid_until":"2026-12-01T12:00:00Z"}`))
	c.NoError(err, "explicit preconditions")
	c.NotNil(fake.putMemoryID, "explicit empty ID")
	c.Eq("", *fake.putMemoryID)
	c.NotNil(fake.putVersion, "explicit version")
	c.Eq(int64(0), *fake.putVersion, "explicit zero")
	c.NotNil(fake.putExpiry, "explicit expiry")
	c.Eq("2026-12-01T12:00:00Z", fake.putExpiry.Format(time.RFC3339), "parsed expiry")
	c.Eq("saved memory proj.fact (version 1)", result.Text, "result includes stored version")
}

func TestRecallToolPassesStalenessFilters(t *testing.T) {
	c := assert.NewAborting(t)
	fake := &fakeRecallBinding{}
	tool, err := RecallBlueprint{}.Materialize(ToolOpts{Recall: fake})
	c.NoError(err, "materialize")
	_, err = tool.Execute(t.Context(), ToolInput(`{"query":"fact","under":"child.old","meta":{"tag":"fact"},"verified_since":"2026-12-01T12:00:00Z","exclude_expired":true}`))
	c.NoError(err, "search with filters")
	c.Eq("child.old", fake.recallQ.Under, "legacy prefix")
	c.Eq(`{"tag":"fact"}`, string(fake.recallQ.Meta), "metadata filter")
	c.NotNil(fake.recallQ.VerifiedSince, "verification filter")
	c.Eq("2026-12-01T12:00:00Z", fake.recallQ.VerifiedSince.Format(time.RFC3339), "parsed verification bound")
	c.True(fake.recallQ.ExcludeExpired, "expiry filter")
}

func TestMemoryGetToolIncludesCurrentFields(t *testing.T) {
	c := assert.NewAborting(t)
	when := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	fake := &fakeRecallBinding{getRec: recall.Memory{
		Version: 3, Size: 4, VerifiedAt: &when, ValidUntil: &when, ReadAt: &when, UpdatedByChildID: "c_Writer",
	}}
	tool, err := MemoryGetBlueprint{}.Materialize(ToolOpts{Recall: fake})
	c.NoError(err, "materialize")
	in := ToolInput(`{"path":"child.old.fact"}`)
	result, err := tool.Execute(t.Context(), in)
	c.NoError(err, "get legacy entry")
	var fields map[string]any
	c.NoError(json.Unmarshal([]byte(result.Text), &fields), "get result JSON")
	c.Eq(any(float64(3)), fields["version"], "version")
	c.Eq(any(float64(4)), fields["size"], "size")
	c.Eq(any("c_Writer"), fields["updated_by_child_id"], "child attribution")
	for _, key := range []string{"verified_at", "valid_until", "read_at"} {
		c.Eq(any(when.Format(time.RFC3339)), fields[key], key)
	}
	fake.getRec = recall.Memory{Version: 1}
	result, err = tool.Execute(t.Context(), in)
	c.NoError(err, "get entry with no optional fields")
	for _, key := range []string{"verified_at", "valid_until", "read_at", "updated_by_child_id"} {
		c.NotStrContains(result.Text, key, "omit unset field")
	}
}

func TestMemoryEditToolHandlesEmptyMatch(t *testing.T) {
	c := assert.NewAborting(t)
	tool, err := memoryEditBlueprint().(Materializer).Materialize(ToolOpts{Recall: &fakeRecallBinding{}})
	c.NoError(err, "materialize")
	_, err = tool.Execute(t.Context(), ToolInput(`{"path":"child.old.fact","old_string":"","new_string":"replacement"}`))
	c.ErrorIs(err, recall.ErrEditEmptyMatch, "empty old_string is refused before the binding")
	c.StrContains(err.Error(), "old_string must not be empty", "error names the field")
}

type memoryReadRecorder struct {
	RecallBinding
	path          string
	offset, limit int
}

func (m *memoryReadRecorder) MemoryRead(_ context.Context, path string, offset, limit int) (string, error) {
	m.path, m.offset, m.limit = path, offset, limit
	return "numbered lines", nil
}

func TestMemoryReadToolPassesLineRange(t *testing.T) {
	c := assert.NewAborting(t)
	fake := &memoryReadRecorder{}
	tool, err := memoryReadBlueprint().(Materializer).Materialize(ToolOpts{Recall: fake})
	c.NoError(err, "materialize")
	out, err := tool.Execute(t.Context(), ToolInput(`{"path":"child.old.fact","offset":2,"limit":3}`))
	c.NoError(err, "read range")
	c.Eq("child.old.fact", fake.path, "path")
	c.Eq(2, fake.offset, "offset")
	c.Eq(3, fake.limit, "limit")
	c.Eq("numbered lines", out.Text, "result text")
}

func TestMemoryToolDescriptions(t *testing.T) {
	c := assert.NewAborting(t)
	want := map[string]string{
		"memory_read":        "Read lines of one memory's body, like reading a file.",
		"memory_edit":        "Replace old_string with new_string inside one memory's body, atomically on the server. Fails if old_string is missing or appears more than once; include more context to make it unique. Prefer this over memory_put for changing part of an existing memory.",
		"memory_append":      "Append text to a memory, creating it if absent. Use for logs and running lists; it never conflicts with other writers.",
		"memory_verify":      "Record that a memory is still true without changing it. Re-verify entries before relying on old ones.",
		"memory_paths":       "List one line per path node, without bodies. Each line shows the path, a * after the path if the node is itself a live memory, and memory and task ledger counts at or below that node. The listing returns an error, not partial results, if it exceeds the node or byte limit. Narrow the prefix or use a smaller positive depth.",
		"memory_tree":        "List the memories under a path: first line, size and version of each, never full bodies. Use memory_read for a body.",
		"memory_delete_tree": "Tombstone every live memory at or below a path. Only a top-level MCP session authenticated with a user credential can use this tool. Child MCP sessions and fundi agents, even parentless ones, are refused. The caller needs an ordinary path at least three labels deep and may delete at most 25 live memories, with no cap lift. Protected or pending entries are refused without deletion; an over-cap request does not disclose the actual count. Call memory_paths with prefix set to the target's parent path and depth set to 1. Read expect_count from the memories count on the row whose path is exactly the target. Use that one row, not a sum. A mismatch deletes nothing and returns the actual live count.",
	}
	for _, tool := range MemoryBlueprints() {
		desc := tool.Description()
		if tool.Name() == "memory_put" {
			for _, phrase := range []string{"at most 16 KiB", "meta.ref", "expect_version", "an identical body, meta and valid_until only marks the memory verified", "omitting valid_until clears any expiry"} {
				c.StrContains(desc, phrase)
			}
		}
		if expected, ok := want[tool.Name()]; ok {
			c.Eq(expected, desc, tool.Name())
			delete(want, tool.Name())
		}
	}
	c.Len(want, 0)
}

type proposalDeleteBinding struct {
	*fakeRecallBinding
	err error
}

func (b proposalDeleteBinding) MemoryDeleteWithReview(context.Context, string) (recall.ReviewDisposition, error) {
	return recall.ReviewPending, b.err
}

func TestProtectedMemoryToolReceipt(t *testing.T) {
	ck := assert.NewAborting(t)
	input := ToolInput(`{"path":"user.auto-load.fact"}`)
	for _, err := range []error{nil, recall.ErrPendingLocked} {
		tool, buildErr := (MemoryDeleteBlueprint{}).Materialize(ToolOpts{Recall: proposalDeleteBinding{err: err}})
		ck.NoError(buildErr)
		out, got := tool.Execute(t.Context(), input)
		if err != nil {
			ck.ErrorIs(got, err)
			ck.Eq(err.Error(), got.Error())
			ck.Eq("", out.Text)
		} else {
			ck.NoError(got)
			ck.Eq(recall.PendingReviewReminder, out.Text)
		}
	}
}

func TestMemoryToolSchemasHaveNoName(t *testing.T) {
	type schema struct {
		Properties map[string]*schema `json:"properties"`
		Required   []string           `json:"required"`
		Items      *schema            `json:"items"`
	}
	for _, bp := range MemoryBlueprints() {
		t.Run(bp.Name(), func(t *testing.T) {
			var input schema
			if err := json.Unmarshal(bp.InputSchema().JSON(), &input); err != nil {
				t.Fatal(err)
			}
			var walk func(*schema)
			walk = func(node *schema) {
				if node == nil {
					return
				}
				for field, child := range node.Properties {
					switch field {
					case "name", "from_name", "to_name":
						t.Errorf("unexpected property %q", field)
					}
					walk(child)
				}
				walk(node.Items)
			}
			walk(&input)
			keys := []string{"path"}
			switch bp.Name() {
			case "memory_copy", "memory_move":
				keys = []string{"from_path", "to_path"}
			case "memory_paths":
				keys = nil // The prefix is optional for a root listing.
			}
			for _, key := range keys {
				if input.Properties[key] == nil || !slices.Contains(input.Required, key) {
					t.Errorf("missing required property %q", key)
				}
			}
		})
	}
}

type memoryPathsBinding struct {
	RecallBinding
	paths []recall.PathCount
	err   error
}

func (b memoryPathsBinding) MemoryPaths(context.Context, string, int) ([]recall.PathCount, error) {
	return b.paths, b.err
}

func TestMemoryPathsToolExplainsUnpagedLimit(t *testing.T) {
	const countHint = " If the parent listing is too large, memory_delete_tree reports the actual live count on an expect_count mismatch, without deleting anything, when the target is within the delete cap."
	for _, tc := range []struct {
		name, input, hint string
	}{
		{"depth omitted", `{"prefix":"p"}`, "Narrow the prefix or set a smaller positive depth."},
		{"depth one", `{"prefix":"p","depth":1}`, "Narrow the prefix."},
		{"depth three", `{"prefix":"p","depth":3}`, "Narrow the prefix or set a smaller positive depth."},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ck := assert.NewAborting(t)
			bound := &recall.MemoryPathsLimitError{MaxNodes: 200, MaxBytes: 16776704}
			tool, err := memoryPathsBlueprint().(Materializer).Materialize(ToolOpts{Recall: memoryPathsBinding{err: bound}})
			ck.NoError(err)
			out, err := tool.Execute(t.Context(), ToolInput(tc.input))
			ck.ErrorIs(err, recall.ErrTreePage)
			ck.Eq(bound, ck.ErrorAs[*recall.MemoryPathsLimitError](err))
			ck.Eq("", out.Text)
			ck.Eq("memory_paths: listing exceeds the limit of 200 nodes and 16776704 bytes. "+tc.hint+countHint, err.Error())
		})
	}
}

func TestMemoryPathsToolMarksMemoryNodes(t *testing.T) {
	ck := assert.NewAborting(t)
	when := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	fake := memoryPathsBinding{paths: []recall.PathCount{
		{Path: "p.a", Memory: true, Memories: 2, UpdatedAt: when},
		{Path: "p.c", Memories: 1, Tasks: 3, UpdatedAt: when},
	}}
	tool, err := memoryPathsBlueprint().(Materializer).Materialize(ToolOpts{Recall: fake})
	ck.NoError(err)
	out, err := tool.Execute(t.Context(), ToolInput(`{"prefix":"p"}`))
	ck.NoError(err)
	ck.Eq("p.a*  2 memories  0 tasks  updated 2026-12-03T12:00:00Z\np.c  1 memories  3 tasks  updated 2026-12-03T12:00:00Z", out.Text)
}

type existingMemoryBinding struct {
	RecallBinding
	path string
}

func (b *existingMemoryBinding) access(path string) (recall.Memory, error) {
	b.path = path
	if path == "child.old.fact" {
		return recall.Memory{Path: path, Version: 2}, nil
	}
	return recall.Memory{}, recall.ValidWritePath(path)
}

func (b *existingMemoryBinding) MemoryDelete(_ context.Context, path string) error {
	_, err := b.access(path)
	return err
}

func (b *existingMemoryBinding) MemoryEdit(_ context.Context, path, _, _ string) (recall.Memory, error) {
	return b.access(path)
}

func (b *existingMemoryBinding) MemoryAppend(_ context.Context, path, _ string) (recall.Memory, error) {
	return b.access(path)
}

func (b *existingMemoryBinding) MemoryVerify(_ context.Context, path string) (recall.Memory, error) {
	return b.access(path)
}

func TestMemoryToolsDelegateExistingKeyValidation(t *testing.T) {
	for _, tc := range []struct {
		bp   Materializer
		args string
	}{
		{MemoryDeleteBlueprint{}, ""},
		{memoryEditBlueprint().(Materializer), `,"old_string":"before","new_string":"after"`},
		{memoryAppendBlueprint().(Materializer), `,"text":"more"`},
		{memoryVerifyBlueprint().(Materializer), ""},
	} {
		fake := &existingMemoryBinding{}
		tool, err := tc.bp.Materialize(ToolOpts{Recall: fake})
		assert.NewAborting(t).NoError(err)
		t.Run(tool.Name(), func(t *testing.T) {
			ck := assert.NewAborting(t)
			out, err := tool.Execute(t.Context(), ToolInput(`{"path":"child.old.fact"`+tc.args+`}`))
			ck.NoError(err)
			ck.Eq("child.old.fact", fake.path)
			ck.StrContains(out.Text, "child.old.fact")

			_, err = tool.Execute(t.Context(), ToolInput(`{"path":"user.auto-load"`+tc.args+`}`))
			ck.ErrorIs(err, recall.ErrInvalidPath)
			ck.StrContains(err.Error(), "namespace")
			ck.Eq("user.auto-load", fake.path, "the backend validates namespace keys")
		})
	}
}

func TestMemoryDeleteRequiresReviewAwareBindingForProtectedKeys(t *testing.T) {
	ck := assert.NewAborting(t)
	fake := &existingMemoryBinding{}
	tool, err := MemoryDeleteBlueprint{}.Materialize(ToolOpts{Recall: fake})
	ck.NoError(err)
	for _, input := range []string{`{"path":"user.auto-load.entry"}`, `{"path":"projects.demo.identity"}`} {
		_, err = tool.Execute(t.Context(), ToolInput(input))
		ck.ErrorContains(err, "protected memory backend not wired")
		ck.Eq("", fake.path)
	}
}
