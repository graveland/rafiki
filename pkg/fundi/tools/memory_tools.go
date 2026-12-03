// SPDX-License-Identifier: Apache-2.0

package tools

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"go.graveland.dev/rafiki/pkg/recall"
)

const memoryKeyDescription = "Full dot-separated key, e.g. projects.rafiki.gotchas.dial-timeout. The last label is the memory's name."

const memoryPutDescription = `Save or replace one memory at its full key, a dot-separated path whose last label is the memory's name (e.g. projects.rafiki.gotchas.dial-timeout). Instruction entries are strict descendants of user.auto-load or projects.<slug>.auto-load. Namespace keys cannot be written: any single label, projects.<slug>, child.<id>, and any key ending in .auto-load. A memory holds one idea, ideally 2 to 4 KiB and at most 16 KiB: large documents belong in a repo or URL, so store a short description of the document (what it is, what it decides, the words someone would search for) and point at it with meta.ref, e.g. {"ref": {"kind": "file", "repo": "rafiki", "path": "docs/plans/x.md", "commit": "<hash>"}}. Search before writing; choose a leaf label by subject (postgres-version), not by event, so a repeat write updates the same entry. Pass expect_version (the version you read) to refuse if someone else changed it. Pass expect_memory_id (the id from memory_get) to refuse a missing or recreated row; an identical body, meta and valid_until only marks the memory verified. This is a whole replacement: omitting valid_until clears any expiry.`

const memoryGetDescription = "Fetch one memory you saved: its full body, metadata " +
	"and timestamps. Errors if no memory lives at that path."

const memoryTreeDescription = "List the memories under a path: first line, size and version of each, never full bodies. Use memory_read for a body."

const memoryDeleteDescription = "Remove a memory from your recall results: it stops " +
	"appearing in recall, memory_get and memory_tree. The memory is tombstoned, " +
	"not destroyed."

func init() {
	for _, bp := range MemoryBlueprints() {
		DefaultBlueprint.Register(bp)
	}
}

// MemoryBlueprints is the memory tool set shared by fundi and the MCP face.
func MemoryBlueprints() []Tool {
	return []Tool{
		MemoryPutBlueprint{}, MemoryGetBlueprint{}, MemoryTreeBlueprint{}, MemoryDeleteBlueprint{},
		memoryReadBlueprint(), memoryEditBlueprint(), memoryAppendBlueprint(), memoryVerifyBlueprint(),
		memoryPathsBlueprint(), memoryTransferBlueprint(true), memoryTransferBlueprint(false), memoryDeleteTreeBlueprint(),
	}
}

// memoryNotFoundError reports a missing memory with the tool-facing sentence
// while wrapping recall.ErrNotFound, so a caller can errors.Is against the
// domain sentinel without the sentinel's text leaking into the message.
type memoryNotFoundError struct {
	tool string
	path string
}

func (e *memoryNotFoundError) Error() string {
	return fmt.Sprintf("%s: no memory %s", e.tool, e.path)
}
func (e *memoryNotFoundError) Unwrap() error { return recall.ErrNotFound }

// memoryJSON is one memory as memory_get returns it. meta is always present
// JSON. The store normalizes an absent meta to "{}" (omitempty only guards
// a zero value no store path produces); timestamps are RFC3339 UTC, as
// preset_get renders its own.
type memoryJSON struct {
	ID               string          `json:"id"`
	Path             string          `json:"path"`
	Body             string          `json:"body"`
	Meta             json.RawMessage `json:"meta,omitempty"`
	CreatedAt        string          `json:"created_at"`
	UpdatedAt        string          `json:"updated_at"`
	Version          int64           `json:"version"`
	Size             int             `json:"size"`
	VerifiedAt       string          `json:"verified_at,omitempty"`
	ValidUntil       string          `json:"valid_until,omitempty"`
	ReadAt           string          `json:"read_at,omitempty"`
	UpdatedByChildID string          `json:"updated_by_child_id,omitempty"`
}

func memoryJSONOf(m recall.Memory) memoryJSON {
	return memoryJSON{
		ID:   m.ID,
		Path: m.Path,

		Body:      m.Body,
		Meta:      m.Meta,
		CreatedAt: m.CreatedAt.UTC().Format(time.RFC3339),
		UpdatedAt: m.UpdatedAt.UTC().Format(time.RFC3339),
		Version:   m.Version, Size: m.Size,
		VerifiedAt:       optionalMemoryTime(m.VerifiedAt),
		ValidUntil:       optionalMemoryTime(m.ValidUntil),
		ReadAt:           optionalMemoryTime(m.ReadAt),
		UpdatedByChildID: m.UpdatedByChildID,
	}
}

func optionalMemoryTime(t *time.Time) string {
	if t == nil {
		return ""
	}
	return t.UTC().Format(time.RFC3339Nano)
}

type MemoryPutBlueprint struct{}

func (MemoryPutBlueprint) Name() string        { return "memory_put" }
func (MemoryPutBlueprint) Description() string { return memoryPutDescription }
func (MemoryPutBlueprint) InputSchema() Schema {
	return Schema{
		Type: "object",
		Properties: []SchemaProperty{
			{Name: "path", Type: "string",
				Description: memoryKeyDescription},
			{Name: "body", Type: "string",
				Description: "The memory's text."},
			{Name: "meta", Type: "object",
				Description: "Optional JSON object with arbitrary metadata for the memory."},
			{Name: "expect_version", Type: "integer", Description: "Optional expected version; 0 requires that the memory does not exist."},
			{Name: "expect_memory_id", Type: "string", Description: "Optional live memory UUID from memory_get. Use with expect_version when saving an existing row."},
			{Name: "valid_until", Type: "string", Description: "Optional expiry as an RFC3339 timestamp."},
		},
		Required: []string{"path", "body"},
	}
}
func (MemoryPutBlueprint) Execute(context.Context, ToolInput) (ToolResult, error) {
	panic("blueprint: call Materialize first")
}
func (MemoryPutBlueprint) Materialize(opts ToolOpts) (Tool, error) {
	if opts.Recall == nil {
		return nil, nil
	}
	return &memoryPutTool{MemoryPutBlueprint: MemoryPutBlueprint{}, recall: opts.Recall}, nil
}

type memoryPutTool struct {
	MemoryPutBlueprint
	recall RecallBinding
}

type memoryPutInput struct {
	Path           string          `json:"path"`
	Body           string          `json:"body"`
	Meta           json.RawMessage `json:"meta"`
	ExpectVersion  *int64          `json:"expect_version"`
	ExpectMemoryID *string         `json:"expect_memory_id"`
	ValidUntil     rfc3339Time     `json:"valid_until"`
}

func (t *memoryPutTool) Execute(ctx context.Context, input ToolInput) (ToolResult, error) {
	var in memoryPutInput
	if err := input.Unmarshal(&in); err != nil {
		return ToolResult{}, fmt.Errorf("memory_put: invalid input: %w", err)
	}
	if in.Path == "" {
		return ToolResult{}, errors.New("memory_put: path is required")
	}
	if in.Body == "" {
		return ToolResult{}, errors.New("memory_put: body is required")
	}
	if err := ctx.Err(); err != nil {
		return ToolResult{}, err
	}
	if err := recall.ValidWritePath(in.Path); err != nil {
		return memoryToolStoreError("memory_put", in.Path, err)
	}
	meta, err := recall.OptionalMeta(in.Meta)
	if err != nil {
		return ToolResult{}, fmt.Errorf("memory_put: %w", err)
	}
	m, err := t.recall.MemoryPutOpts(ctx, in.Path, in.Body, meta, in.ValidUntil.Time, recall.PutOpts{ExpectVersion: in.ExpectVersion, ExpectMemoryID: in.ExpectMemoryID})
	if err != nil {
		if errors.Is(err, recall.ErrMemoryIDMismatch) {
			return ToolResult{}, fmt.Errorf("memory_put: %w; re-read with memory_get", err)
		}
		return memoryToolStoreError("memory_put", in.Path, err)
	}
	return memoryChangeResult("memory_put", "saved", in.Path, m, nil)
}

type MemoryGetBlueprint struct{}

func (MemoryGetBlueprint) Name() string        { return "memory_get" }
func (MemoryGetBlueprint) Description() string { return memoryGetDescription }
func (MemoryGetBlueprint) InputSchema() Schema {
	return Schema{
		Type: "object",
		Properties: []SchemaProperty{
			{Name: "path", Type: "string", Description: memoryKeyDescription},
		},
		Required: []string{"path"},
	}
}
func (MemoryGetBlueprint) Execute(context.Context, ToolInput) (ToolResult, error) {
	panic("blueprint: call Materialize first")
}
func (MemoryGetBlueprint) Materialize(opts ToolOpts) (Tool, error) {
	if opts.Recall == nil {
		return nil, nil
	}
	return &memoryGetTool{MemoryGetBlueprint: MemoryGetBlueprint{}, recall: opts.Recall}, nil
}

type memoryGetTool struct {
	MemoryGetBlueprint
	recall RecallBinding
}

type memoryGetInput struct {
	Path string `json:"path"`
}

func (t *memoryGetTool) Execute(ctx context.Context, input ToolInput) (ToolResult, error) {
	var in memoryGetInput
	if err := input.Unmarshal(&in); err != nil {
		return ToolResult{}, fmt.Errorf("memory_get: invalid input: %w", err)
	}
	if in.Path == "" {
		return ToolResult{}, errors.New("memory_get: path is required")
	}
	if err := ctx.Err(); err != nil {
		return ToolResult{}, err
	}
	m, err := t.recall.MemoryGet(ctx, in.Path)
	if err != nil {
		return memoryToolStoreError("memory_get", in.Path, err)
	}
	b, err := json.MarshalIndent(memoryJSONOf(m), "", "  ")
	if err != nil {
		return ToolResult{}, fmt.Errorf("memory_get: %w", err)
	}
	return NewTextResult(string(b)), nil
}

type MemoryTreeBlueprint struct{}

func (MemoryTreeBlueprint) Name() string        { return "memory_tree" }
func (MemoryTreeBlueprint) Description() string { return memoryTreeDescription }
func (MemoryTreeBlueprint) InputSchema() Schema {
	return Schema{
		Type: "object",
		Properties: []SchemaProperty{
			{Name: "path", Type: "string",
				Description: "Path prefix whose whole subtree to fetch, e.g. projects.rafiki."},
			{Name: "depth", Type: "integer",
				Description: "How deep under the path to fetch; 0 = unlimited."},
		},
		Required: []string{"path"},
	}
}
func (MemoryTreeBlueprint) Execute(context.Context, ToolInput) (ToolResult, error) {
	panic("blueprint: call Materialize first")
}
func (MemoryTreeBlueprint) Materialize(opts ToolOpts) (Tool, error) {
	if opts.Recall == nil {
		return nil, nil
	}
	return &memoryTreeTool{MemoryTreeBlueprint: MemoryTreeBlueprint{}, recall: opts.Recall}, nil
}

type memoryTreeTool struct {
	MemoryTreeBlueprint
	recall RecallBinding
}

type memoryTreeInput struct {
	Path  string `json:"path"`
	Depth int    `json:"depth"`
}

func (t *memoryTreeTool) Execute(ctx context.Context, input ToolInput) (ToolResult, error) {
	var in memoryTreeInput
	if err := input.Unmarshal(&in); err != nil {
		return ToolResult{}, fmt.Errorf("memory_tree: invalid input: %w", err)
	}
	if in.Path == "" {
		return ToolResult{}, errors.New("memory_tree: path is required")
	}
	if err := ctx.Err(); err != nil {
		return ToolResult{}, err
	}
	text, err := t.recall.MemoryTree(ctx, in.Path, in.Depth)
	if err != nil {
		return memoryToolStoreError("memory_tree", in.Path, err)
	}
	return NewTextResult(text), nil
}

type MemoryDeleteBlueprint struct{}

func (MemoryDeleteBlueprint) Name() string        { return "memory_delete" }
func (MemoryDeleteBlueprint) Description() string { return memoryDeleteDescription }
func (MemoryDeleteBlueprint) InputSchema() Schema {
	return Schema{
		Type: "object",
		Properties: []SchemaProperty{
			{Name: "path", Type: "string", Description: memoryKeyDescription},
		},
		Required: []string{"path"},
	}
}
func (MemoryDeleteBlueprint) Execute(context.Context, ToolInput) (ToolResult, error) {
	panic("blueprint: call Materialize first")
}
func (MemoryDeleteBlueprint) Materialize(opts ToolOpts) (Tool, error) {
	if opts.Recall == nil {
		return nil, nil
	}
	return &memoryDeleteTool{MemoryDeleteBlueprint: MemoryDeleteBlueprint{}, recall: opts.Recall}, nil
}

type memoryDeleteTool struct {
	MemoryDeleteBlueprint
	recall RecallBinding
}

type memoryDeleteInput struct {
	Path string `json:"path"`
}

func (t *memoryDeleteTool) Execute(ctx context.Context, input ToolInput) (ToolResult, error) {
	var in memoryDeleteInput
	if err := input.Unmarshal(&in); err != nil {
		return ToolResult{}, fmt.Errorf("memory_delete: invalid input: %w", err)
	}
	if in.Path == "" {
		return ToolResult{}, errors.New("memory_delete: path is required")
	}
	if err := ctx.Err(); err != nil {
		return ToolResult{}, err
	}
	var disposition recall.ReviewDisposition
	var err error
	// Guard reviewable keys only. The store validates existing keys, including
	// child keys that cannot be used as destinations.
	if reviewer, ok := t.recall.(interface {
		MemoryDeleteWithReview(context.Context, string) (recall.ReviewDisposition, error)
	}); ok {
		disposition, err = reviewer.MemoryDeleteWithReview(ctx, in.Path)
	} else if recall.ValidWritePath(in.Path) == nil && recall.ClassifyKey(in.Path) != recall.KeyOrdinary {
		err = errors.New("protected memory backend not wired")
	} else {
		err = t.recall.MemoryDelete(ctx, in.Path)
	}
	if err != nil {
		return memoryToolStoreError("memory_delete", in.Path, err)
	}
	if disposition == recall.ReviewPending {
		return NewTextResult(recall.PendingReviewReminder), nil
	}
	return NewTextResult(fmt.Sprintf("deleted memory %s", in.Path)), nil
}

// memoryToolStoreError wraps a memory store error for the model: a missing
// memory reads as the tool's own sentence while keeping the recall.ErrNotFound
// sentinel errors.Is-able; every other error, including recall.ErrInvalidPath, passes through under the
// tool's prefix.
func memoryToolStoreError(tool, path string, err error) (ToolResult, error) {
	if errors.Is(err, recall.ErrPendingLocked) {
		return ToolResult{}, recall.ErrPendingLocked
	}
	if errors.Is(err, recall.ErrEditEmptyMatch) {
		return ToolResult{}, fmt.Errorf("%s: supply non-empty text to match: %w", tool, err)
	}
	if errors.Is(err, recall.ErrNotFound) {
		return ToolResult{}, &memoryNotFoundError{tool: tool, path: path}
	}
	return ToolResult{}, fmt.Errorf("%s: %w", tool, err)
}

// memoryBlueprint binds a typed operation to the caller's recall binding.
type memoryBlueprint[I any] struct {
	name, description string
	schema            Schema
	run               func(context.Context, RecallBinding, I) (ToolResult, error)
	recall            RecallBinding
}

func (b memoryBlueprint[I]) Name() string        { return b.name }
func (b memoryBlueprint[I]) Description() string { return b.description }
func (b memoryBlueprint[I]) InputSchema() Schema { return b.schema }
func (b memoryBlueprint[I]) Materialize(opts ToolOpts) (Tool, error) {
	if opts.Recall == nil {
		return nil, nil
	}
	b.recall = opts.Recall
	return b, nil
}
func (b memoryBlueprint[I]) Execute(ctx context.Context, input ToolInput) (ToolResult, error) {
	if b.recall == nil {
		panic("blueprint: call Materialize first")
	}
	var in I
	if err := input.Unmarshal(&in); err != nil {
		return ToolResult{}, fmt.Errorf("%s: invalid input: %w", b.name, err)
	}
	if err := ctx.Err(); err != nil {
		return ToolResult{}, err
	}
	return b.run(ctx, b.recall, in)
}

func memoryKeySchema(extra []SchemaProperty, required ...string) Schema {
	return Schema{Type: "object", Properties: append([]SchemaProperty{
		{Name: "path", Type: "string", Description: memoryKeyDescription},
	}, extra...), Required: append([]string{"path"}, required...)}
}

func requireMemoryKey(tool string, key memoryGetInput) error {
	if key.Path == "" {
		return fmt.Errorf("%s: path is required", tool)
	}
	return nil
}

type memoryReadInput struct {
	memoryGetInput
	Offset int `json:"offset"`
	Limit  int `json:"limit"`
}

func memoryReadBlueprint() Tool {
	const name = "memory_read"
	return memoryBlueprint[memoryReadInput]{name: name,
		description: "Read lines of one memory's body, like reading a file.",
		schema: memoryKeySchema([]SchemaProperty{
			{Name: "offset", Type: "integer", Description: "First line to read (1-based, default 1)."},
			{Name: "limit", Type: "integer", Description: "Maximum lines to read (default 200)."},
		}),
		run: func(ctx context.Context, b RecallBinding, in memoryReadInput) (ToolResult, error) {
			if err := requireMemoryKey(name, in.memoryGetInput); err != nil {
				return ToolResult{}, err
			}
			text, err := b.MemoryRead(ctx, in.Path, in.Offset, in.Limit)
			if err != nil {
				return memoryToolStoreError(name, in.Path, err)
			}
			return NewTextResult(text), nil
		},
	}
}

type memoryEditInput struct {
	memoryGetInput
	OldString string  `json:"old_string"`
	NewString *string `json:"new_string"`
}

func memoryEditBlueprint() Tool {
	const name = "memory_edit"
	return memoryBlueprint[memoryEditInput]{name: name,
		description: "Replace old_string with new_string inside one memory's body, atomically on the server. Fails if old_string is missing or appears more than once; include more context to make it unique. Prefer this over memory_put for changing part of an existing memory.",
		schema: memoryKeySchema([]SchemaProperty{
			{Name: "old_string", Type: "string", Description: "The exact, non-empty text to replace."},
			{Name: "new_string", Type: "string", Description: "The replacement text; empty removes the match."},
		}, "old_string", "new_string"),
		run: func(ctx context.Context, b RecallBinding, in memoryEditInput) (ToolResult, error) {
			if err := requireMemoryKey(name, in.memoryGetInput); err != nil {
				return ToolResult{}, err
			}
			if in.OldString == "" {
				return memoryToolStoreError(name, in.Path, recall.ErrEditEmptyMatch)
			}
			if in.NewString == nil {
				return ToolResult{}, errors.New("memory_edit: new_string is required (use an empty string to remove the match)")
			}
			m, err := b.MemoryEdit(ctx, in.Path, in.OldString, *in.NewString)
			return memoryChangeResult(name, "edited", in.Path, m, err)
		},
	}
}

type memoryAppendInput struct {
	memoryGetInput
	Text string `json:"text"`
}

func memoryAppendBlueprint() Tool {
	const name = "memory_append"
	return memoryBlueprint[memoryAppendInput]{name: name,
		description: "Append text to a memory, creating it if absent. Use for logs and running lists; it never conflicts with other writers.",
		schema:      memoryKeySchema([]SchemaProperty{{Name: "text", Type: "string", Description: "The text to append."}}, "text"),
		run: func(ctx context.Context, b RecallBinding, in memoryAppendInput) (ToolResult, error) {
			if err := requireMemoryKey(name, in.memoryGetInput); err != nil {
				return ToolResult{}, err
			}
			if in.Text == "" {
				return ToolResult{}, errors.New("memory_append: text is required")
			}
			m, err := b.MemoryAppend(ctx, in.Path, in.Text)
			return memoryChangeResult(name, "appended to", in.Path, m, err)
		},
	}
}

func memoryVerifyBlueprint() Tool {
	const name = "memory_verify"
	return memoryBlueprint[memoryGetInput]{name: name,
		description: "Record that a memory is still true without changing it. Re-verify entries before relying on old ones.",
		schema:      memoryKeySchema(nil),
		run: func(ctx context.Context, b RecallBinding, in memoryGetInput) (ToolResult, error) {
			if err := requireMemoryKey(name, in); err != nil {
				return ToolResult{}, err
			}
			m, err := b.MemoryVerify(ctx, in.Path)
			if err != nil {
				return memoryToolStoreError(name, in.Path, err)
			}
			return NewTextResult(fmt.Sprintf("verified memory %s (version %d)", in.Path, m.Version)), nil
		},
	}
}

type memoryPathsInput struct {
	Prefix string `json:"prefix"`
	Depth  int    `json:"depth"`
}

type memoryPathsToolLimitError struct {
	bound *recall.MemoryPathsLimitError
	depth int
}

func (e *memoryPathsToolLimitError) Error() string {
	hint := "Narrow the prefix."
	if e.depth != 1 {
		hint = "Narrow the prefix or set a smaller positive depth."
	}
	return fmt.Sprintf("memory_paths: listing exceeds the limit of %d nodes and %d bytes. %s", e.bound.MaxNodes, e.bound.MaxBytes, hint) +
		" If the parent listing is too large, memory_delete_tree reports the actual live count on an expect_count mismatch, without deleting anything, when the target is within the delete cap."
}

func (e *memoryPathsToolLimitError) Unwrap() error { return e.bound }

func memoryPathsBlueprint() Tool {
	return memoryBlueprint[memoryPathsInput]{name: "memory_paths",
		description: "List one line per path node, without bodies. Each line shows the path, a * after the path if the node is itself a live memory, and memory and task ledger counts at or below that node. The listing returns an error, not partial results, if it exceeds the node or byte limit. Narrow the prefix or use a smaller positive depth.",
		schema: Schema{Type: "object", Properties: []SchemaProperty{
			{Name: "prefix", Type: "string", Description: "Path prefix to list; omit for all paths."},
			{Name: "depth", Type: "integer", Description: "How deep under the prefix to list; 0 = unlimited."},
		}},
		run: func(ctx context.Context, b RecallBinding, in memoryPathsInput) (ToolResult, error) {
			paths, err := b.MemoryPaths(ctx, in.Prefix, in.Depth)
			var bound *recall.MemoryPathsLimitError
			if errors.As(err, &bound) {
				return ToolResult{}, &memoryPathsToolLimitError{bound: bound, depth: in.Depth}
			}
			if err != nil {
				return memoryToolStoreError("memory_paths", in.Prefix, err)
			}
			return NewTextResult(formatMemoryPaths(in.Prefix, paths)), nil
		},
	}
}

func formatMemoryPaths(prefix string, paths []recall.PathCount) string {
	if len(paths) == 0 {
		if prefix == "" {
			prefix = "root"
		}
		return fmt.Sprintf("(no paths under %s)", prefix)
	}
	var out strings.Builder
	for _, p := range paths {
		marker := ""
		if p.Memory {
			marker = "*"
		}
		fmt.Fprintf(&out, "%s%s  %d memories  %d tasks  updated %s\n", p.Path, marker, p.Memories, p.Tasks, p.UpdatedAt.UTC().Format(time.RFC3339))
	}
	return strings.TrimSuffix(out.String(), "\n")
}

type memoryTransferInput struct {
	FromPath string `json:"from_path"`
	ToPath   string `json:"to_path"`
}

func memoryTransferBlueprint(move bool) Tool {
	name, action, description := "memory_copy", "copied", "Copy a memory to a new full path, keeping the source. Fails if the destination exists."
	if move {
		name, action, description = "memory_move", "moved", "Move a memory to a new full path, tombstoning the source. Fails if the destination exists."
	}
	return memoryBlueprint[memoryTransferInput]{name: name, description: description,
		schema: Schema{Type: "object", Properties: []SchemaProperty{
			{Name: "from_path", Type: "string", Description: "Full source memory key (dot-separated path)."},
			{Name: "to_path", Type: "string", Description: "Full destination memory key (dot-separated path)."},
		}, Required: []string{"from_path", "to_path"}},
		run: func(ctx context.Context, b RecallBinding, in memoryTransferInput) (ToolResult, error) {
			for _, field := range []struct{ key, value string }{
				{"from_path", in.FromPath}, {"to_path", in.ToPath},
			} {
				if field.value == "" {
					return ToolResult{}, fmt.Errorf("%s: %s is required", name, field.key)
				}
			}
			if err := recall.ValidWritePath(in.ToPath); err != nil {
				return memoryToolStoreError(name, in.ToPath, err)
			}
			transfer := b.MemoryCopy
			if move {
				transfer = b.MemoryMove
			}
			m, err := transfer(ctx, in.FromPath, in.ToPath)
			if err != nil {
				return memoryToolStoreError(name, in.FromPath, err)
			}
			return memoryChangeResult(name, action, in.ToPath, m, nil)
		},
	}
}

func memoryDeleteTreeBlueprint() Tool {
	const name = "memory_delete_tree"
	type args struct {
		Path        string `json:"path"`
		ExpectCount *int32 `json:"expect_count"`
	}
	return memoryBlueprint[args]{name: name,
		description: "Tombstone every live memory at or below a path. Only a top-level MCP session authenticated with a user credential can use this tool. Child MCP sessions and fundi agents, even parentless ones, are refused. The caller needs an ordinary path at least three labels deep and may delete at most 25 live memories, with no cap lift. Protected or pending entries are refused without deletion; an over-cap request does not disclose the actual count. Call memory_paths with prefix set to the target's parent path and depth set to 1. Read expect_count from the memories count on the row whose path is exactly the target. Use that one row, not a sum. A mismatch deletes nothing and returns the actual live count.",
		schema: Schema{Type: "object", Properties: []SchemaProperty{
			{Name: "path", Type: "string", Description: "Path of the subtree to delete."},
			{Name: "expect_count", Type: "integer", Description: "Expected live memory count, explicitly including zero."},
		}, Required: []string{"path", "expect_count"}},
		run: func(ctx context.Context, b RecallBinding, in args) (ToolResult, error) {
			if in.Path == "" {
				return ToolResult{}, errors.New("memory_delete_tree: path is required")
			}
			if in.ExpectCount == nil || *in.ExpectCount < 0 {
				return ToolResult{}, fmt.Errorf("memory_delete_tree: %w", recall.ErrExpectedCount)
			}
			result, err := b.MemoryDeleteTree(ctx, in.Path, in.ExpectCount)
			if err != nil {
				return memoryToolStoreError(name, in.Path, err)
			}
			if result.ActualCount != nil {
				return NewTextResult(fmt.Sprintf("count mismatch under %s: expected %d, actual %d live memories; nothing deleted", in.Path, *in.ExpectCount, *result.ActualCount)), nil
			}
			return NewTextResult(fmt.Sprintf("deleted %d memories under %s", result.Deleted, in.Path)), nil
		},
	}
}

func memoryChangeResult(tool, action, path string, m recall.Memory, err error) (ToolResult, error) {
	if err != nil {
		return memoryToolStoreError(tool, path, err)
	}
	if receipt, ok := any(m).(interface {
		WriteReviewDisposition() recall.ReviewDisposition
	}); ok && receipt.WriteReviewDisposition() == recall.ReviewPending {
		return NewTextResult(recall.PendingReviewReminder), nil
	}
	return NewTextResult(fmt.Sprintf("%s memory %s (version %d)", action, path, m.Version)), nil
}
