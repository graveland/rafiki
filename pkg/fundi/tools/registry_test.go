package tools

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/msg"
	"go.graveland.dev/rafiki/pkg/toolmeta"
)

func TestToolResultContentBlocksFromText(t *testing.T) {
	c := assert.NewAborting(t)
	r := NewTextResult("hello")
	blocks := r.ContentBlocks()
	c.Len(blocks, 1, "got %d blocks, want 1", len(blocks))
	tb, ok := blocks[0].(TextBlock)
	if !ok {
		t.Fatalf("got block type %T, want TextBlock", blocks[0])
	}
	c.Eq("hello", tb.Text, "got")
}

func TestToolResultContentBlocksEmptyTextYieldsNoBlocks(t *testing.T) {
	assert.NewAborting(t).Eq(0, len(ToolResult{}.ContentBlocks()), "got")
}

func TestToolResultContentBlocksPrefersExplicitBlocks(t *testing.T) {
	c := assert.NewAborting(t)
	r := ToolResult{Text: "ignored", Blocks: []ContentBlock{TextBlock{Text: "explicit"}}}
	blocks := r.ContentBlocks()
	c.Len(blocks, 1, "got %d blocks, want 1", len(blocks))
	c.Eq("explicit", blocks[0].(TextBlock).Text, "Blocks did not take precedence over Text")
}

func TestParseRTKMode(t *testing.T) {
	for _, tc := range []struct {
		in   string
		want RTKMode
	}{
		{"", RTKAuto},
		{"auto", RTKAuto},
		{"on", RTKOn},
		{"off", RTKOff},
		{"OFF", RTKOff},
		{"nonsense", RTKAuto},
	} {
		got := ParseRTKMode(tc.in)
		assert.NewAborting(t).Eq(tc.want, got, "ParseRTKMode(%q) = %q, want", tc.in, got)
	}
}

func toolNames(defs []msg.ToolDef) []string {
	names := make([]string, len(defs))
	for i, d := range defs {
		names[i] = d.Name
	}
	return names
}

// TestRegistryDefinitionsOrderIsStable pins the order Definitions returns:
// name-sorted, independent of registration order. The order is load-bearing,
// not cosmetic — the tools array is part of the Anthropic prompt-cache prefix,
// so a reorder silently busts the cache on every turn.
func TestRegistryDefinitionsOrderIsStable(t *testing.T) {
	r := NewRegistry()
	for _, name := range []string{"write", "bash", "read", "glob"} {
		r.Register(&testEchoTool{name: name, schema: Schema{Type: "object"}})
	}
	assert.NewAborting(t).EqDiff(
		[]string{"bash", "glob", "read", "write"},
		toolNames(r.Definitions()),
		"Definitions order")
}

func TestEditRequiresPriorRead(t *testing.T) {
	c := assert.NewAborting(t)
	dir := t.TempDir()
	p := filepath.Join(dir, "a.txt")
	c.NoError(os.WriteFile(p, []byte("hello world"), 0o644))
	r := DefaultBlueprint.MaterializeOnly(ToolOpts{FileTracker: NewFileTracker(), Cwd: dir},
		[]string{"read", "edit"})
	_, err := r.Execute(context.Background(), "edit",
		json.RawMessage(`{"path":"`+p+`","old_string":"hello","new_string":"bye"}`))
	c.False(err == nil || !strings.Contains(err.Error(), "read"), "expected read-before-edit error, got %v", err)
	if _, err := r.Execute(context.Background(), "read", json.RawMessage(`{"path":"`+p+`"}`)); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Execute(context.Background(), "edit",
		json.RawMessage(`{"path":"`+p+`","old_string":"hello","new_string":"bye"}`)); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(p)
	c.NoError(err)
	c.Eq("bye world", string(b), "edit result: %s", b)
}

func TestDefinitionsSortedByName(t *testing.T) {
	c := assert.NewAborting(t)
	r := DefaultBlueprint.MaterializeAll(ToolOpts{FileTracker: NewFileTracker(), Cwd: t.TempDir(), Executor: stubExecutorClient{}})
	defs := r.Definitions()
	names := toolNames(defs)
	c.True(sort.StringsAreSorted(names), "not sorted: %v", names)
	c.GreaterOrEqual(5, len(names), "expected at least 5 registered file tools, got %d: %v", len(names), names)
}

func TestRegisterAndExecute(t *testing.T) {
	c := assert.NewAborting(t)
	r := NewRegistry()
	r.Register(&testEchoTool{name: "echo", desc: "echoes its input", schema: schemaWithRequiredX(), result: "got:hi"})
	outRes, err := r.Execute(context.Background(), "echo", json.RawMessage(`{"x":"hi"}`))
	out := outRes.Text
	c.NoError(err)
	c.Eq("got:hi", out, "unexpected output")
}

func schemaWithRequiredX() Schema {
	return Schema{
		Type: "object",
		Properties: []SchemaProperty{
			{Name: "x", Type: "string"},
		},
		Required: []string{"x"},
	}
}

func TestExecuteUnknownTool(t *testing.T) {
	r := NewRegistry()
	_, err := r.Execute(context.Background(), "nope", json.RawMessage(`{}`))
	assert.NewAborting(t).Error(err, "expected error for unknown tool")
}

func TestBuildDefFromRegistryTest(t *testing.T) {
	c := assert.NewAborting(t)
	schema := Schema{
		Type: "object",
		Properties: []SchemaProperty{
			{Name: "path", Type: "string"},
		},
		Required: []string{"path"},
	}
	def := BuildDef(&testEchoTool{name: "mytool", desc: "does a thing", schema: schema})
	c.Eq("mytool", def.Name, "name =")
	c.Eq("does a thing", def.Description, "description =")
	var parsed struct {
		Required []string `json:"required"`
	}
	c.NoError(json.Unmarshal(def.InputSchema, &parsed), "input schema is not valid JSON")
	c.EqDeep([]string{"path"}, parsed.Required, "required")
}

// panickingTool panics in Execute for containment tests.
type panickingTool struct{ msg string }

func (p panickingTool) Name() string                                           { return p.msg }
func (p panickingTool) Description() string                                    { return "" }
func (p panickingTool) InputSchema() Schema                                    { return Schema{Type: "object"} }
func (p panickingTool) Execute(context.Context, ToolInput) (ToolResult, error) { panic(p.msg) }

// fineTool returns a fixed string.
type fineTool struct{}

func (fineTool) Name() string        { return "fine" }
func (fineTool) Description() string { return "works" }
func (fineTool) InputSchema() Schema { return Schema{Type: "object"} }
func (fineTool) Execute(context.Context, ToolInput) (ToolResult, error) {
	return NewTextResult("still here"), nil
}

func TestRegistryConcurrentExecute(t *testing.T) {
	r := NewRegistry()
	r.Register(&testEchoTool{name: "noop", result: "ok", schema: Schema{Type: "object"}})

	var wg sync.WaitGroup
	errCh := make(chan error, 64)
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = r.Definitions()
			if _, err := r.Execute(context.Background(), "noop", json.RawMessage(`{}`)); err != nil {
				errCh <- err
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		assert.NewAborting(t).NoError(err)
	}
}

func TestExecuteContainsAPanickingTool(t *testing.T) {
	c := assert.NewCollecting(t)
	r := NewRegistry()
	r.Register(panickingTool{msg: "boom"})
	r.Register(fineTool{})

	outRes, err := r.Execute(context.Background(), "boom", json.RawMessage(`{}`))
	out := outRes.Text
	c.Require().Error(err, "Execute returned a nil error for a panicking tool; the panic was not converted")
	c.Eq("", out, "Execute returned result")
	c.StrContains(err.Error(), "boom", "error %q does not carry the panic value; the model would learn nothing", err)
	c.StrContains(err.Error(), "boom", "error %q does not name the tool that panicked", err)

	outRes, err = r.Execute(context.Background(), "fine", json.RawMessage(`{}`))
	out = outRes.Text
	c.False(err != nil || out != "still here", "Execute(fine) = (%q, %v) after a contained panic, want (\"still here\", nil)", out, err)
}

func TestExecuteContainsAPanicFromConcurrentTools(t *testing.T) {
	r := NewRegistry()
	r.Register(panickingTool{msg: "boom"})

	const calls = 8
	var wg sync.WaitGroup
	errs := make([]error, calls)
	for i := range calls {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, errs[i] = r.Execute(context.Background(), "boom", json.RawMessage(`{}`))
		}()
	}
	wg.Wait()

	for i, err := range errs {
		assert.NewCollecting(t).Error(err, "concurrent call %d: nil error, want the contained panic", i)
	}
}

func TestNoticeAppendedOnlyToSuccess(t *testing.T) {
	c := assert.NewAborting(t)
	notice := "daemon notice"
	calls := 0
	r := DefaultBlueprint.MaterializeAll(ToolOpts{Notices: func() string { calls++; return notice }})
	r.Register(fineTool{})
	r.Register(panickingTool{msg: "panic-test"})
	ctx := context.Background()
	got, err := r.Execute(ctx, "fine", nil)
	c.NoError(err)
	c.Eq("still here\n\ndaemon notice", got.Text)
	c.Eq(1, calls)
	_, err = r.Execute(ctx, "panic-test", nil)
	c.StrContains(contextToolErrorText(err), "panicked")
	_, err = r.Execute(ctx, "missing-tool", nil)
	c.StrContains(contextToolErrorText(err), "unknown tool")
	r.Register(&unpinTool{})
	_, err = r.Execute(ctx, "unpin", json.RawMessage(`{}`))
	c.Eq("unpin: id is required", contextToolErrorText(err))
	c.Eq(1, calls)
	notice = ""
	got, err = r.Execute(ctx, "fine", nil)
	c.NoError(err)
	c.EqDeep(toolmeta.Result{Text: "still here"}, got)
	c.Eq(2, calls)
}

func TestNoticeAppendedAfterScrubAndClip(t *testing.T) {
	c := assert.NewAborting(t)
	scrubbed := false
	raw := strings.Repeat("sensitive-value", toolmeta.MaxToolResultSize)
	safe := strings.ReplaceAll(raw, "sensitive-value", "[hidden]")
	notice := strings.Repeat("n", 1024)
	r := DefaultBlueprint.MaterializeOnly(ToolOpts{
		Context: fakeContextService{text: raw},
		Scrub:   func(s string) string { c.Eq(raw, s); scrubbed = true; return safe },
		Notices: func() string { c.True(scrubbed); return notice },
	}, []string{"context_usage"})
	got, err := r.Execute(context.Background(), "context_usage", json.RawMessage(`{}`))
	c.NoError(err)
	c.True(got.HasNotice)
	c.Eq(toolmeta.ClipText(safe)+"\n\n"+notice, got.Text)
}
