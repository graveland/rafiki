// SPDX-License-Identifier: Apache-2.0

package tools

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"go.graveland.dev/rafiki/pkg/recall"
)

// RecallBinding is recall + memories for one caller. Conversation-derived
// results use the caller's conversation scope; memories are always the
// caller's own.
type RecallBinding interface {
	Recall(ctx context.Context, q RecallQuery) (string, error) // formatted one-line hits
	Context(ctx context.Context, hitID string, before, after, maxChars int) (string, error)
	MemoryPutOpts(ctx context.Context, path, name, body string, meta json.RawMessage, validUntil *time.Time, expectVersion *int64) (recall.Memory, error)
	MemoryGet(ctx context.Context, path, name string) (recall.Memory, error)
	MemoryTree(ctx context.Context, path string, depth int) (string, error) // formatted outline
	MemoryDelete(ctx context.Context, path, name string) error
	MemoryRead(ctx context.Context, path, name string, offset, limit int) (string, error)
	MemoryEdit(ctx context.Context, path, name, oldString, newString string) (recall.Memory, error)
	MemoryAppend(ctx context.Context, path, name, text string) (recall.Memory, error)
	MemoryVerify(ctx context.Context, path, name string) (recall.Memory, error)
	MemoryPaths(ctx context.Context, prefix string, depth int) (string, error)
	MemoryMove(ctx context.Context, fromPath, fromName, toPath, toName string) (recall.Memory, error)
	MemoryCopy(ctx context.Context, fromPath, fromName, toPath, toName string) (recall.Memory, error)
	MemoryDeleteTree(ctx context.Context, path string, expectCount *int32) (recall.DeleteTreeResult, error)
}

// RecallQuery is one recall search. The daemon maps it onto recall.SearchQuery:
// the conversation sources read under the caller's scope, memories under the
// caller's own owner id. Sources are source names, not recall.Source values.
// Since/Until are RFC3339-time bounds; nil means unbounded.
type RecallQuery struct {
	Query          string
	Sources        []string
	Under          string
	Repo           string
	Since          *time.Time
	Until          *time.Time
	Limit          int
	Meta           json.RawMessage
	VerifiedSince  *time.Time
	ExcludeExpired bool
}

const recallDescription = "Search your past conversations and saved memories by keyword " +
	"and meaning. Returns one line per hit, never full text, each with an id (m:/s:/w:). " +
	"Summaries (s:) describe a whole past conversation; windows (w:) are an exact passage; " +
	"memories (m:) are facts saved with memory_put. Expand a hit with recall_context. " +
	"Conversation results cover what your credential can see; memories are always your own."

func init() { DefaultBlueprint.Register(&RecallBlueprint{}) }

type RecallBlueprint struct{}

func (RecallBlueprint) Name() string        { return "recall" }
func (RecallBlueprint) Description() string { return recallDescription }
func (RecallBlueprint) InputSchema() Schema {
	return Schema{
		Type: "object",
		Properties: []SchemaProperty{
			{Name: "query", Type: "string",
				Description: "What to look for: keywords or a phrase; the search matches both exactly and by meaning."},
			{Name: "sources", Type: "array", Items: &Schema{Type: "string"},
				Description: "Restrict the search to some of: memory, summary, window. Omit for all three."},
			{Name: "under", Type: "string",
				Description: "Memory path prefix (e.g. projects.rafiki); only memory hits under it."},
			{Name: "repo", Type: "string",
				Description: "Repo directory basename; only conversation hits from conversations in that repo."},
			{Name: "since", Type: "string",
				Description: "RFC3339 time; only hits with activity at or after this time."},
			{Name: "until", Type: "string",
				Description: "RFC3339 time; only hits with activity before this time."},
			{Name: "meta", Type: "object", Description: "Only memory hits whose metadata contains this JSON object."},
			{Name: "verified_since", Type: "string", Description: "RFC3339 time; only memory hits verified at or after this time. Uses update time for entries never verified."},
			{Name: "exclude_expired", Type: "boolean", Description: "Exclude expired memories from the results."},
			{Name: "limit", Type: "integer",
				Description: "Max hits per source (default 10, max 50)."},
		},
		Required: []string{"query"},
	}
}
func (RecallBlueprint) Execute(context.Context, ToolInput) (ToolResult, error) {
	panic("blueprint: call Materialize first")
}
func (RecallBlueprint) Materialize(opts ToolOpts) (Tool, error) {
	if opts.Recall == nil {
		return nil, nil
	}
	return &recallTool{RecallBlueprint: RecallBlueprint{}, recall: opts.Recall}, nil
}

type recallTool struct {
	RecallBlueprint
	recall RecallBinding
}

type recallInput struct {
	Query          string          `json:"query"`
	Sources        []string        `json:"sources"`
	Under          string          `json:"under"`
	Repo           string          `json:"repo"`
	Since          rfc3339Time     `json:"since"`
	Until          rfc3339Time     `json:"until"`
	Limit          int             `json:"limit"`
	Meta           json.RawMessage `json:"meta"`
	VerifiedSince  rfc3339Time     `json:"verified_since"`
	ExcludeExpired bool            `json:"exclude_expired"`
}

func (t *recallTool) Execute(ctx context.Context, input ToolInput) (ToolResult, error) {
	// The pre-cutover since_unix/until_unix keys are REFUSED, not ignored:
	// encoding/json drops unknown keys, so a legacy caller would otherwise
	// get an unbounded search with no error. Name the replacement argument
	// so the model can correct itself.
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(input, &raw); err == nil {
		for _, legacy := range [][2]string{{"since_unix", "since"}, {"until_unix", "until"}} {
			if _, ok := raw[legacy[0]]; ok {
				return ToolResult{}, fmt.Errorf(
					"recall: %s is no longer supported; use %s (an RFC3339 timestamp)", legacy[0], legacy[1])
			}
		}
	}
	var in recallInput
	if err := input.Unmarshal(&in); err != nil {
		return ToolResult{}, fmt.Errorf("recall: invalid input: %w", err)
	}
	if in.Query == "" {
		return ToolResult{}, errors.New("recall: query is required")
	}
	if err := ctx.Err(); err != nil {
		return ToolResult{}, err
	}
	limit := in.Limit
	switch {
	case limit <= 0:
		limit = recall.RecallDefaultLimit
	case limit > recall.RecallMaxLimit:
		limit = recall.RecallMaxLimit
	}
	meta, err := recall.OptionalMeta(in.Meta)
	if err != nil {
		return ToolResult{}, fmt.Errorf("recall: %w", err)
	}
	text, err := t.recall.Recall(ctx, RecallQuery{
		Query:          in.Query,
		Sources:        in.Sources,
		Under:          in.Under,
		Repo:           in.Repo,
		Since:          in.Since.Time,
		Until:          in.Until.Time,
		Limit:          limit,
		Meta:           meta,
		VerifiedSince:  in.VerifiedSince.Time,
		ExcludeExpired: in.ExcludeExpired,
	})
	if err != nil {
		return ToolResult{}, fmt.Errorf("recall: %w", err)
	}
	return NewTextResult(text), nil
}
