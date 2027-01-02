// SPDX-License-Identifier: Apache-2.0

package fundi

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"go.graveland.dev/rafiki/pkg/conv"
	"go.graveland.dev/rafiki/pkg/inject"
	"go.graveland.dev/rafiki/pkg/llm"
	"go.graveland.dev/rafiki/pkg/msg"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/providers"
	"go.graveland.dev/rafiki/pkg/routing"

	"github.com/multigres/testkit/assert"
)

// prefillReadCmd parses a fake read call's input the way the real tool does.
type prefillReadCmd struct {
	Path   string `json:"path"`
	Offset int    `json:"offset"`
	Limit  int    `json:"limit"`
}

// prefillFakeRead returns a fake read tool that reports each call as
// "<path>@<offset>" (or fails, when failPaths says its path should).
func prefillFakeRead(failPaths map[string]bool) fakeToolSet {
	return fakeToolSet{
		"read": func(_ context.Context, in json.RawMessage) (string, error) {
			var cmd prefillReadCmd
			if err := json.Unmarshal(in, &cmd); err != nil {
				return "", fmt.Errorf("read: invalid input: %w", err)
			}
			if failPaths[cmd.Path] {
				return "", fmt.Errorf("read: open %s: no such file or directory", cmd.Path)
			}
			return fmt.Sprintf("%s@%d", cmd.Path, cmd.Offset), nil
		},
	}
}

// prefillSimpleEngine builds an engine over a fresh in-memory conversation
// with the given pre-fill entries, wired to a capturing sender scripted with
// one clean end_turn reply (so a prompt turn, if the test sends one,
// completes without further calls).
func prefillSimpleEngine(t *testing.T, ts fakeToolSet, entries []protocol.PrefillRead, extra ...func(*EngineConfig)) (*Engine, *syncBuffer, *capturingSender) {
	t.Helper()
	sender := newCapturingSender(t, sampleEndTurn)
	eng, out := newTestEngineWithConfig(t, ts, sender, func(cfg *EngineConfig) {
		cfg.Prefill = entries
		for _, fn := range extra {
			if fn != nil {
				fn(cfg)
			}
		}
	})
	return eng, out, sender
}

// assertPrefillRow checks one persisted pre-fill row's role and block types.
func assertPrefillRow(t *testing.T, n *conv.Node, ordinal int, role msg.Role, blockKind string) {
	t.Helper()
	c := assert.NewAborting(t)
	c.Eq(ordinal, n.Ordinal, "row")
	c.Eq(role, n.Msg.Role, "row %d role = %v, want", ordinal, n.Msg.Role)
	c.NotEmpty(n.Msg.Content, "row %d has no content blocks", ordinal)
	for i, b := range n.Msg.Content {
		switch blockKind {
		case "text":
			_, ok := b.(msg.Text)
			c.True(ok, "row %d block %d is not a text block", ordinal, i)
		case "tool_use":
			tu, ok := b.(msg.ToolUse)
			c.Require().True(ok, "row %d block %d is not a tool_use block", ordinal, i)
			c.Eq("read", tu.Name, "row %d block %d tool name = %q, want read", ordinal, i, tu.Name)
			if !strings.HasPrefix(tu.ID, "prefill_") {
				t.Fatalf("row %d block %d tool_use id %q lacks the prefill_ prefix", ordinal, i, tu.ID)
			}
		case "tool_result":
			tr, ok := b.(msg.ToolResult)
			c.Require().True(ok, "row %d block %d is not a tool_result block", ordinal, i)
			if !strings.HasPrefix(tr.ToolUseID, "prefill_") {
				t.Fatalf("row %d block %d tool_result id %q lacks the prefill_ prefix", ordinal, i, tr.ToolUseID)
			}
		default:
			t.Fatalf("unknown block kind %q", blockKind)
		}
	}
}

// TestPrefillRowsShape is the core contract: two entries produce exactly
// r0/r1/r2 with the preamble, the prefill_ ids and the read tool name, and
// the first prompt's request merges r2's tool_results with the task text
// into ONE user message, task text last.
func TestPrefillRowsShape(t *testing.T) {
	c := assert.NewAborting(t)
	eng, out, sender := prefillSimpleEngine(t, prefillFakeRead(nil),
		[]protocol.PrefillRead{{Path: "/tmp/a.txt"}, {Path: "/tmp/b.txt"}})

	eng.HandlePrompt("do the task")
	eng.Wait()

	hist, err := eng.conv.History(context.Background())
	c.NoError(err, "history")
	c.Len(hist, 5, "history has %d rows, want 5 (r0, r1, r2, task, reply)", len(hist))

	// r0: user, one text block, exactly the preamble.
	assertPrefillRow(t, hist[0], 0, msg.User, "text")
	c.Eq(PrefillPreamble, nodeText(hist[0]), "r0 text")

	// r1: assistant, only tool_use blocks named read with prefill_ ids.
	assertPrefillRow(t, hist[1], 1, msg.Assistant, "tool_use")
	wantIDs := []string{"prefill_0001", "prefill_0002"}
	for i, b := range hist[1].Msg.Content {
		tu, ok := b.(msg.ToolUse)
		c.Require().True(ok, "r1 block %d is not a tool_use", i)
		c.Eq(wantIDs[i], tu.ID, "r1 block %d id = %q, want", i, tu.ID)
		var cmd prefillReadCmd
		c.NoError(json.Unmarshal(tu.Input, &cmd), "unmarshal r1 block %d input", i)
		wantPath := "/tmp/a.txt"
		if i == 1 {
			wantPath = "/tmp/b.txt"
		}
		c.Eq(wantPath, cmd.Path, "r1 block %d input path = %q, want", i, cmd.Path)
		c.False(cmd.Offset != 1 || cmd.Limit != 1_000_000, "r1 block %d input offset/limit = %d/%d, want 1/1000000", i, cmd.Offset, cmd.Limit)
	}

	// r2: user, one tool_result per r1 id, same order, none an error.
	assertPrefillRow(t, hist[2], 2, msg.User, "tool_result")
	for i, b := range hist[2].Msg.Content {
		tr, ok := b.(msg.ToolResult)
		c.Require().True(ok, "r2 block %d is not a tool_result", i)
		c.Eq(wantIDs[i], tr.ToolUseID, "r2 block %d tool_use id = %q, want", i, tr.ToolUseID)
		c.False(tr.IsError, "r2 block %d is an error result", i)
	}

	// r3: the task prompt, appended by the normal loop — the pre-fill rows
	// sit at ordinals 0-2, strictly before it.
	assertPrefillRow(t, hist[3], 3, msg.User, "text")
	c.Eq("do the task", nodeText(hist[3]), "r3 text")
	c.Eq(msg.Assistant, hist[4].Msg.Role, "row 4 role")

	// No prefill activity is framed to the frontend, and no read leaked
	// before the prefill rows were in place.
	c.NotStrContains(out.String(), "agent_error", "unexpected agent_error frames")

	// The request the sender received: r2's tool_results and the task text
	// merged into ONE user message, task text last.
	params := sender.lastParams(t)
	c.Len(params.Messages, 3, "request has %d messages, want 3 (preamble, tool_use, merged tool_results+task)", len(params.Messages))
	merged := params.Messages[2]
	c.Eq(msg.User, merged.Role, "request message 2 role")
	c.Len(merged.Content, 3, "merged user message has %d blocks, want 2 tool_results + 1 text", len(merged.Content))
	for i, id := range wantIDs {
		tr, ok := merged.Content[i].(msg.ToolResult)
		c.False(!ok || tr.ToolUseID != id, "merged block %d is not a tool_result for %q", i, id)
	}
	last, ok := merged.Content[2].(msg.Text)
	c.False(!ok || last.Text != "do the task", "merged block 2 = %+v, want the task text last", merged.Content[2])
}

// TestPrefillMissingFileIsErrorResult: one existing and one missing file —
// the failed read is recorded as an is_error result and the walk continues;
// the child keeps running and its first turn still happens.
func TestPrefillMissingFileIsErrorResult(t *testing.T) {
	c := assert.NewAborting(t)
	eng, out, sender := prefillSimpleEngine(t, prefillFakeRead(map[string]bool{"/tmp/missing.txt": true}),
		[]protocol.PrefillRead{{Path: "/tmp/a.txt"}, {Path: "/tmp/missing.txt"}})

	eng.HandlePrompt("go")
	eng.Wait()

	hist, err := eng.conv.History(context.Background())
	c.NoError(err, "history")
	c.Len(hist, 5, "history has %d rows, want 5 — the engine must keep running past a failed read", len(hist))
	errResults := 0
	for i, b := range hist[2].Msg.Content {
		tr, ok := b.(msg.ToolResult)
		c.Require().True(ok, "r2 block %d is not a tool_result", i)
		if tr.IsError {
			errResults++
			c.StrContains(firstText(tr.Content), "no such file", "error result")
		}
	}
	c.Eq(1, errResults, "r2 has")
	c.Eq(1, sender.callCount(), "sender was called")
	c.NotStrContains(out.String(), "agent_error", "a failed read must not be fatal")
}

// TestPrefillAllReadsFailIsFatal: when every read failed the child gained
// nothing, so the pre-fill fails and the engine ends the child. The error
// carries the reads' own errors (which name the resolved path), capped, so a
// caller who got a relative path wrong can see where it actually pointed.
func TestPrefillAllReadsFailIsFatal(t *testing.T) {
	c := assert.NewAborting(t)
	paths := []string{"/tmp/a.txt", "/tmp/b.txt", "/tmp/c.txt", "/tmp/d.txt", "/tmp/e.txt"}
	fail := map[string]bool{}
	var entries []protocol.PrefillRead
	for _, p := range paths {
		fail[p] = true
		entries = append(entries, protocol.PrefillRead{Path: p})
	}
	fatalCalled := make(chan error, 1)
	eng, out, _ := prefillSimpleEngine(t, prefillFakeRead(fail), entries, func(cfg *EngineConfig) {
		cfg.OnFatal = func(err error) { fatalCalled <- err }
	})

	select {
	case err := <-fatalCalled:
		want := "prefill: every read failed: read: open /tmp/a.txt: no such file or directory; " +
			"read: open /tmp/b.txt: no such file or directory; " +
			"read: open /tmp/c.txt: no such file or directory (+2 more)"
		c.False(err == nil || err.Error() != want, "fatal error = %v, want %q", err, want)
	case <-time.After(10 * time.Second):
		t.Fatal("OnFatal was never called for an all-failing pre-fill")
	}
	c.StrContains(out.String(), "agent_error", "expected an agent_error frame, got")
	hist, err := eng.conv.History(context.Background())
	c.NoError(err, "history")
	c.Empty(hist, "history has %d rows, want none persisted on failure", len(hist))
}

// TestPrefillPagesLargeFile: an open-ended entry whose first read carries a
// continuation trailer pages again — two tool_use blocks for one entry, at
// offsets 1 and next.
func TestPrefillPagesLargeFile(t *testing.T) {
	c := assert.NewAborting(t)
	var cmds []prefillReadCmd
	ts := fakeToolSet{
		"read": func(_ context.Context, in json.RawMessage) (string, error) {
			var cmd prefillReadCmd
			if err := json.Unmarshal(in, &cmd); err != nil {
				return "", err
			}
			cmds = append(cmds, cmd)
			if cmd.Offset == 1 {
				return "     1\tfirst\n     2\tsecond" +
					"\n[showing lines 1-2; more lines remain — pass offset=3 to continue]\n", nil
			}
			return fmt.Sprintf("%s@%d full page", cmd.Path, cmd.Offset), nil
		},
	}
	eng, out, _ := prefillSimpleEngine(t, ts, []protocol.PrefillRead{{Path: "/tmp/big.txt"}})

	eng.HandlePrompt("go")
	eng.Wait()

	hist, err := eng.conv.History(context.Background())
	c.NoError(err, "history")
	c.Len(hist, 5, "history has %d rows, want 5 (prefill, task, reply)", len(hist))
	c.Len(hist[1].Msg.Content, 2, "r1 has %d blocks, want 2 pages for one entry", len(hist[1].Msg.Content))
	c.Len(cmds, 2, "fake read was called %d times, want 2", len(cmds))
	c.False(cmds[0].Offset != 1 || cmds[1].Offset != 3, "read calls at offsets %v, want [1 3]", cmds)
	if cmds[0].Limit != 1_000_000 || cmds[1].Limit != 1_000_000 {
		t.Fatalf("open-ended pages carry limit %d/%d, want the open limit both times", cmds[0].Limit, cmds[1].Limit)
	}
	c.NotStrContains(out.String(), "agent_error", "unexpected agent_error frames")
}

// TestPrefillBoundedRangeStopsAtEnd: a bounded entry (Start 10, End 20) is
// one call with offset 10 and limit 11, even when the result carries a
// trailer — next (21) is past End.
func TestPrefillBoundedRangeStopsAtEnd(t *testing.T) {
	c := assert.NewAborting(t)
	var cmds []prefillReadCmd
	ts := fakeToolSet{
		"read": func(_ context.Context, in json.RawMessage) (string, error) {
			var cmd prefillReadCmd
			if err := json.Unmarshal(in, &cmd); err != nil {
				return "", err
			}
			cmds = append(cmds, cmd)
			return "     10\tx" + "\n[showing lines 10-10; more lines remain — pass offset=21 to continue]\n", nil
		},
	}
	eng, out, _ := prefillSimpleEngine(t, ts, []protocol.PrefillRead{{Path: "/tmp/ranged.txt", Start: 10, End: 20}})

	eng.HandlePrompt("go")
	eng.Wait()

	c.Len(cmds, 1, "read was called %d times, want 1 (bounded range stops at End)", len(cmds))
	if cmds[0].Offset != 10 || cmds[0].Limit != 11 {
		t.Fatalf("read input offset/limit = %d/%d, want 10/11", cmds[0].Offset, cmds[0].Limit)
	}
	hist, err := eng.conv.History(context.Background())
	c.NoError(err, "history")
	c.Len(hist, 5, "history has %d rows, want 5 (prefill, task, reply)", len(hist))
	c.NotStrContains(out.String(), "agent_error", "unexpected agent_error frames")
}

// TestPrefillQuotedTrailerStopsPaging: a COMPLETE read whose last CONTENT
// line quotes the read trailer (e.g. a doc quoting rafiki's own trailer, or
// saved read output) parses as a continuation — ReadContinuation matches the
// trailer's tail anywhere — with an offset that does not advance past the
// page just shown. Paging must stop on the quote instead of re-reading the
// same page forever: exactly one recorded call per entry, open-ended and
// bounded ranges alike.
func TestPrefillQuotedTrailerStopsPaging(t *testing.T) {
	c := assert.NewAborting(t)
	var cmds []prefillReadCmd
	ts := fakeToolSet{
		"read": func(_ context.Context, in json.RawMessage) (string, error) {
			var cmd prefillReadCmd
			if err := json.Unmarshal(in, &cmd); err != nil {
				return "", err
			}
			cmds = append(cmds, cmd)
			// No real trailer: the last line is file CONTENT quoting the
			// trailer text with offset=1 — self-consistent with either
			// entry's first page, so paging it again makes no progress.
			return "     1\ta doc quoting our read trailer:\n     2\tpass offset=1 to continue]\n", nil
		},
	}
	eng, out, _ := prefillSimpleEngine(t, ts, []protocol.PrefillRead{
		{Path: "/tmp/quoted-open.txt"},
		{Path: "/tmp/quoted-ranged.txt", Start: 1, End: 10},
	})

	eng.HandlePrompt("go")
	eng.Wait()

	c.Len(cmds, 2, "read was called %d times, want 2 (one page per entry, none on the quote)", len(cmds))
	for i, cmd := range cmds {
		c.Eq(1, cmd.Offset, "call %d paged to offset %d, want a single page at 1", i, cmd.Offset)
	}
	hist, err := eng.conv.History(context.Background())
	c.NoError(err, "history")
	c.Len(hist, 5, "history has %d rows, want 5 (prefill, task, reply)", len(hist))
	c.Len(hist[1].Msg.Content, 2, "r1 has %d blocks, want 2 (one per entry)", len(hist[1].Msg.Content))
	c.NotStrContains(out.String(), "agent_error", "unexpected agent_error frames")
}

// TestPrefillGlobSortedAndExpanded: a glob entry expands to one open-ended
// read per match, in lexicographic order — not the tool's mtime order.
func TestPrefillGlobSortedAndExpanded(t *testing.T) {
	c := assert.NewAborting(t)
	var paths []string
	ts := fakeToolSet{
		"Glob": func(_ context.Context, in json.RawMessage) (string, error) {
			var gi struct {
				Pattern string `json:"pattern"`
				Path    string `json:"path"`
			}
			if err := json.Unmarshal(in, &gi); err != nil {
				return "", err
			}
			if gi.Pattern != "*.txt" || gi.Path != "/b" {
				return "", fmt.Errorf("glob input = %s, want pattern *.txt path /b", in)
			}
			return "/b/zzz.txt\n/b/aaa.txt\n/b/mmm.txt\n", nil
		},
		"read": func(_ context.Context, in json.RawMessage) (string, error) {
			var cmd prefillReadCmd
			if err := json.Unmarshal(in, &cmd); err != nil {
				return "", err
			}
			paths = append(paths, cmd.Path)
			return cmd.Path + " body", nil
		},
	}
	eng, out, _ := prefillSimpleEngine(t, ts, []protocol.PrefillRead{{Path: "/b/*.txt"}})

	eng.HandlePrompt("go")
	eng.Wait()

	want := []string{"/b/aaa.txt", "/b/mmm.txt", "/b/zzz.txt"}
	c.Eq(strings.Join(want, ","), strings.Join(paths, ","), "reads in order %v, want lexicographic %v", paths, want)
	hist, err := eng.conv.History(context.Background())
	c.NoError(err, "history")
	c.Len(hist, 5, "history has %d rows, want 5 (prefill, task, reply)", len(hist))
	// Glob calls are NOT recorded; r1 carries one tool_use per matched path.
	c.Len(hist[1].Msg.Content, 3, "r1 has %d blocks, want 3 reads (no glob block)", len(hist[1].Msg.Content))
	for i, b := range hist[1].Msg.Content {
		tu, ok := b.(msg.ToolUse)
		c.Require().True(ok, "r1 block %d is not a tool_use", i)
		var cmd prefillReadCmd
		c.NoError(json.Unmarshal(tu.Input, &cmd), "unmarshal r1 block %d", i)
		c.Eq(want[i], cmd.Path, "r1 block %d path = %q, want", i, cmd.Path)
	}
	c.NotStrContains(out.String(), "agent_error", "unexpected agent_error frames")
}

// TestPrefillGlobNoMatchIsFatal: a glob that matched nothing must not look
// like a completed pre-fill — the child ends with an agent_error instead.
func TestPrefillGlobNoMatchIsFatal(t *testing.T) {
	testPrefillGlobFatal(t, "No files found", "matched nothing")
}

// TestPrefillGlobOverflowIsFatal: an overflowing glob is refused rather than
// silently reading an arbitrary 100 of 4000 files.
func TestPrefillGlobOverflowIsFatal(t *testing.T) {
	testPrefillGlobFatal(t, "/b/a.txt\n/b/b.txt\n(Showing 2 of 4000 matching files; 3998 more are not listed. Narrow the pattern or path to see the rest.)", "more than 2 files")
}

func testPrefillGlobFatal(t *testing.T, globResult, wantErrPart string) {
	t.Helper()
	c := assert.NewAborting(t)
	ts := fakeToolSet{
		"Glob": func(context.Context, json.RawMessage) (string, error) { return globResult, nil },
		"read": func(context.Context, json.RawMessage) (string, error) {
			return "should not be reached", nil
		},
	}
	fatalCalled := make(chan error, 1)
	eng, out, _ := prefillSimpleEngine(t, ts, []protocol.PrefillRead{{Path: "/b/*.txt"}}, func(cfg *EngineConfig) {
		cfg.OnFatal = func(err error) { fatalCalled <- err }
	})

	select {
	case err := <-fatalCalled:
		c.StrContains(err.Error(), wantErrPart, "fatal error = %v, want it to name", err)
	case <-time.After(10 * time.Second):
		t.Fatal("OnFatal was never called for a failed glob")
	}
	c.StrContains(out.String(), "agent_error", "expected an agent_error frame, got")
	hist, err := eng.conv.History(context.Background())
	c.NoError(err, "history")
	c.Empty(hist, "history has %d rows, want none persisted on failure", len(hist))
}

// TestPrefillOverCapPersistsNothing: an estimated footprint beyond 60% of
// the model's context window (128000 fallback, catalog empty in tests)
// persists NOTHING and ends the child with the estimate, the cap and the
// five largest reads named.
func TestPrefillOverCapPersistsNothing(t *testing.T) {
	c := assert.NewAborting(t)
	huge := strings.Repeat("x", 76800*4+4000) // > 76800 tokens' worth of bytes
	ts := fakeToolSet{
		"read": func(context.Context, json.RawMessage) (string, error) { return huge, nil },
	}
	fatalCalled := make(chan error, 1)
	eng, out, _ := prefillSimpleEngine(t, ts, []protocol.PrefillRead{{Path: "/tmp/huge.txt"}}, func(cfg *EngineConfig) {
		cfg.OnFatal = func(err error) { fatalCalled <- err }
	})

	select {
	case err := <-fatalCalled:
		for _, part := range []string{"estimated", "exceeds", "/tmp/huge.txt"} {
			c.StrContains(err.Error(), part, "over-cap error")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("OnFatal was never called for an over-cap pre-fill")
	}
	c.StrContains(out.String(), "agent_error", "expected an agent_error frame, got")
	hist, err := eng.conv.History(context.Background())
	c.NoError(err, "history")
	c.Empty(hist, "history has %d rows, want NOTHING persisted before the cap check", len(hist))
}

// TestPrefillNeedsReadTool: without the read tool the pre-fill is refused at
// worker start and nothing is persisted.
func TestPrefillNeedsReadTool(t *testing.T) {
	testPrefillToolRefused(t, fakeToolSet{
		"grep": func(context.Context, json.RawMessage) (string, error) { return "", nil },
	}, []protocol.PrefillRead{{Path: "/tmp/a.txt"}}, "read tool")
}

// TestPrefillGlobNeedsGlobTool: a glob entry with a read tool but no Glob
// tool is refused the same way.
func TestPrefillGlobNeedsGlobTool(t *testing.T) {
	testPrefillToolRefused(t, prefillFakeRead(nil),
		[]protocol.PrefillRead{{Path: "/b/*.txt"}}, "Glob tool")
}

func testPrefillToolRefused(t *testing.T, ts fakeToolSet, entries []protocol.PrefillRead, wantErrPart string) {
	t.Helper()
	c := assert.NewAborting(t)
	fatalCalled := make(chan error, 1)
	eng, out, _ := prefillSimpleEngine(t, ts, entries, func(cfg *EngineConfig) {
		cfg.OnFatal = func(err error) { fatalCalled <- err }
	})

	select {
	case err := <-fatalCalled:
		c.StrContains(err.Error(), wantErrPart, "fatal error = %v, want it to name the missing", err)
	case <-time.After(10 * time.Second):
		t.Fatal("OnFatal was never called for a pre-fill with missing tools")
	}
	c.StrContains(out.String(), "agent_error", "expected an agent_error frame, got")
	hist, err := eng.conv.History(context.Background())
	c.NoError(err, "history")
	c.Empty(hist, "history has %d rows, want none persisted", len(hist))
}

// TestPrefillInputsAreByteStable: two runs over the same entries must
// produce byte-identical r1 content — SeedHistory's idempotence check (and
// every restart's HasR1 replay) relies on it.
func TestPrefillInputsAreByteStable(t *testing.T) {
	c := assert.NewAborting(t)
	entries := []protocol.PrefillRead{
		{Path: "/tmp/a.txt"},
		{Path: "/tmp/ranged.txt", Start: 10, End: 20},
	}
	hist1 := runPrefillInMemory(t, entries)
	hist2 := runPrefillInMemory(t, entries)

	got1, got2 := hist1[1].Content, hist2[1].Content
	c.Eq(string(got2), string(got1), "r1 stored content differs between runs:\n%s\nvs\n%s", got1, got2)
	c.StrContains(string(got1), `{"path":"/tmp/a.txt","offset":1,"limit":1000000}`, "r1 content does not carry the byte-stable field order")
}

// runPrefillInMemory runs one engine's pre-fill (via a prompt turn, which
// serialises behind it) and returns the resulting history.
func runPrefillInMemory(t *testing.T, entries []protocol.PrefillRead) []*conv.Node {
	t.Helper()
	c := assert.NewAborting(t)
	eng, out, _ := prefillSimpleEngine(t, prefillFakeRead(nil), entries)
	eng.HandlePrompt("go")
	eng.Wait()
	hist, err := eng.conv.History(context.Background())
	c.NoError(err, "history")
	c.Len(hist, 5, "history has %d rows, want 5 (prefill, task, reply)", len(hist))
	c.NotStrContains(out.String(), "agent_error", "unexpected agent_error frames")
	return hist
}

// prefillNumberedRead is a fake read tool whose output is numbered like the
// real one (`cat -n` style), so the text shape's verbatim contents are
// assertable. files maps absolute path to its lines; failPaths errors a read
// the way a missing file does.
func prefillNumberedRead(files map[string][]string, failPaths map[string]bool) fakeToolSet {
	return fakeToolSet{
		"read": func(_ context.Context, in json.RawMessage) (string, error) {
			var cmd prefillReadCmd
			if err := json.Unmarshal(in, &cmd); err != nil {
				return "", fmt.Errorf("read: invalid input: %w", err)
			}
			if failPaths[cmd.Path] {
				return "", fmt.Errorf("read: open %s: no such file or directory", cmd.Path)
			}
			var sb strings.Builder
			for i, line := range files[cmd.Path] {
				n := i + 1
				if n < cmd.Offset || n >= cmd.Offset+cmd.Limit {
					continue
				}
				fmt.Fprintf(&sb, "%6d\t%s\n", n, line)
			}
			return sb.String(), nil
		},
	}
}

// prefillToollessEngine is prefillSimpleEngine for the TEXT shape: the
// model's tool set has no read (the tool-less child) and the internal
// pre-fill reader is injected as EngineConfig.PrefillTools.
func prefillToollessEngine(t *testing.T, reader fakeToolSet, entries []protocol.PrefillRead, extra ...func(*EngineConfig)) (*Engine, *syncBuffer, *capturingSender) {
	t.Helper()
	modelTools := fakeToolSet{ // no read: the model cannot call it
		"bash": func(context.Context, json.RawMessage) (string, error) { return "", nil },
	}
	return prefillSimpleEngine(t, modelTools, entries, append([]func(*EngineConfig){
		func(cfg *EngineConfig) { cfg.PrefillTools = reader },
	}, extra...)...)
}

// TestPrefillToollessRendersTextRow is the core TEXT-shape contract: a child
// whose MODEL tool set lacks read (preset tools: []) carries a pre-fill — the
// reads run through the internal reader and persist as exactly ONE user text
// row (marker, then `=== <path> ===` sections with the numbered contents in
// call order), never as tool_use/tool_result rows; the task prompt lands as
// the next user row and merges with the text row into ONE wire user message,
// task text last.
func TestPrefillToollessRendersTextRow(t *testing.T) {
	c := assert.NewAborting(t)
	reader := prefillNumberedRead(map[string][]string{
		"/tmp/a.txt": {"alpha", "beta"},
		"/tmp/b.txt": {"gamma"},
	}, nil)
	eng, out, sender := prefillToollessEngine(t, reader,
		[]protocol.PrefillRead{{Path: "/tmp/a.txt"}, {Path: "/tmp/b.txt"}})

	eng.HandlePrompt("do the task")
	eng.Wait()

	hist, err := eng.conv.History(context.Background())
	c.NoError(err, "history")
	c.Len(hist, 3, "history has %d rows, want 3 (text prefill, task, reply)", len(hist))

	// r0: user, exactly ONE text block starting with the text marker.
	if hist[0].Ordinal != 0 || hist[0].Msg.Role != msg.User {
		t.Fatalf("row 0 = ordinal %d role %v, want user at 0", hist[0].Ordinal, hist[0].Msg.Role)
	}
	if len(hist[0].Msg.Content) != 1 {
		t.Fatalf("row 0 must be a single text block, got %d blocks", len(hist[0].Msg.Content))
	}
	text := nodeText(hist[0])
	if !strings.HasPrefix(text, PrefillTextPreamble) {
		t.Fatalf("row 0 text does not start with the text pre-fill marker: %q", text)
	}
	// Sections in call order, each header followed by the numbered contents.
	wantA := "=== /tmp/a.txt ===\n     1\talpha\n     2\tbeta\n"
	wantB := "=== /tmp/b.txt ===\n     1\tgamma\n"
	c.StrContains(text, wantA, "text row missing a.txt's header + numbered contents; got:\n")
	c.StrContains(text, wantB, "text row missing b.txt's header + numbered contents; got:\n")
	if ia, ib := strings.Index(text, "=== /tmp/a.txt ==="), strings.Index(text, "=== /tmp/b.txt ==="); ia < 0 || ia >= ib {
		t.Fatalf("sections out of order (a at %d, b at %d)", ia, ib)
	}

	// No tool_use or tool_result block anywhere in the history.
	for i, m := range hist {
		for j, b := range m.Msg.Content {
			switch b.(type) {
			case msg.ToolUse, msg.ToolResult:
				t.Fatalf("row %d block %d is a tool block; a tool-less pre-fill must be text only", i, j)
			}
		}
	}

	// r1: the task prompt; r2: the turn's reply.
	if got := nodeText(hist[1]); got != "do the task" {
		t.Fatalf("row 1 = %+v, want the task prompt", hist[1].Msg.Content)
	}
	c.Eq(msg.Assistant, hist[2].Msg.Role, "row 2 role")

	// The request: the text row and the task merged into ONE user message,
	// task text last.
	params := sender.lastParams(t)
	c.Len(params.Messages, 1, "request has %d messages, want 1 (the merged user message)", len(params.Messages))
	merged := params.Messages[0]
	c.Eq(msg.User, merged.Role, "request message 0 role")
	c.Len(merged.Content, 2, "merged user message has %d blocks, want prefill text + task", len(merged.Content))
	first, ok := merged.Content[0].(msg.Text)
	c.False(!ok || !strings.HasPrefix(first.Text, PrefillTextPreamble), "merged block 0 = %+v, want the pre-fill text", merged.Content[0])
	last, ok := merged.Content[1].(msg.Text)
	c.False(!ok || last.Text != "do the task", "merged block 1 = %+v, want the task text last", merged.Content[1])
	c.NotStrContains(out.String(), "agent_error", "unexpected agent_error frames")
}

// TestPrefillTextShapeGlobRangeAndError covers the text shape's trickier
// renders: a glob entry expands to sorted per-match sections; a bounded range
// names its span in the header; a missing file renders as an (error: …)
// section without taking the child down; and a paged open entry shows the
// span the trailer proved (lines 1-2) with the tail page unheadered.
func TestPrefillTextShapeGlobRangeAndError(t *testing.T) {
	c := assert.NewAborting(t)
	reader := prefillNumberedRead(map[string][]string{
		"/b/aaa.txt":      {"aaa body"},
		"/b/zzz.txt":      {"zzz body"},
		"/tmp/ranged.txt": {"l1", "l2", "l3", "l4", "l5", "l6", "l7", "l8", "l9", "l10", "l11", "l12", "l13"},
		"/tmp/paged.txt":  {"p1", "p2", "p3"},
	}, map[string]bool{"/tmp/missing.txt": true})
	reader["Glob"] = func(_ context.Context, in json.RawMessage) (string, error) {
		var gi struct {
			Pattern string `json:"pattern"`
			Path    string `json:"path"`
		}
		if err := json.Unmarshal(in, &gi); err != nil {
			return "", err
		}
		if gi.Pattern != "*.txt" || gi.Path != "/b" {
			return "", fmt.Errorf("glob input = %s, want pattern *.txt path /b", in)
		}
		return "/b/zzz.txt\n/b/aaa.txt\n", nil // unsorted: the walk must sort
	}
	// The paged entry: the first page ends at line 2 with a real trailer.
	innerRead := reader["read"]
	reader["read"] = func(ctx context.Context, in json.RawMessage) (string, error) {
		var cmd prefillReadCmd
		if err := json.Unmarshal(in, &cmd); err != nil {
			return "", err
		}
		if cmd.Path == "/tmp/paged.txt" && cmd.Offset == 1 {
			return "     1\tp1\n     2\tp2\n[showing lines 1-2; more lines remain — pass offset=3 to continue]\n", nil
		}
		return innerRead(ctx, in)
	}

	eng, out, _ := prefillToollessEngine(t, reader, []protocol.PrefillRead{
		{Path: "/b/*.txt"},
		{Path: "/tmp/ranged.txt", Start: 10, End: 12},
		{Path: "/tmp/paged.txt"},
		{Path: "/tmp/missing.txt"},
	})

	eng.HandlePrompt("go")
	eng.Wait()

	hist, err := eng.conv.History(context.Background())
	c.NoError(err, "history")
	c.Len(hist, 3, "history has %d rows, want 3 (text prefill, task, reply) — a failed read must not be fatal", len(hist))
	text := nodeText(hist[0])
	for _, want := range []string{
		"=== /b/aaa.txt ===\n     1\taaa body\n",
		"=== /b/zzz.txt ===\n     1\tzzz body\n",
		"=== /tmp/ranged.txt (lines 10-12) ===\n    10\tl10\n    11\tl11\n    12\tl12\n",
		"=== /tmp/paged.txt (lines 1-2) ===\n     1\tp1\n     2\tp2\n",
		"=== /tmp/paged.txt ===\n     3\tp3\n",
		"=== /tmp/missing.txt ===\n(error: read: open /tmp/missing.txt: no such file or directory)",
	} {
		c.StrContains(text, want, "text row missing section")
	}
	// Glob matches in lexicographic order, not the fake's output order.
	if ia, iz := strings.Index(text, "=== /b/aaa.txt ==="), strings.Index(text, "=== /b/zzz.txt ==="); ia < 0 || ia >= iz {
		t.Fatalf("glob matches not sorted (aaa at %d, zzz at %d)", ia, iz)
	}
	c.NotStrContains(out.String(), "agent_error", "a failed read must not be fatal")
}

// TestPrefillTextOverCapPersistsNothing: the token cap counts the RENDERED
// text (marker, headers and all). Over the cap nothing is persisted and the
// child ends with the estimate and the largest reads named.
func TestPrefillTextOverCapPersistsNothing(t *testing.T) {
	c := assert.NewAborting(t)
	huge := strings.Repeat("x", 76800*4+4000) // > 76800 tokens' worth of bytes
	reader := fakeToolSet{
		"read": func(context.Context, json.RawMessage) (string, error) { return huge, nil },
	}
	fatalCalled := make(chan error, 1)
	eng, out, _ := prefillToollessEngine(t, reader, []protocol.PrefillRead{{Path: "/tmp/huge.txt"}}, func(cfg *EngineConfig) {
		cfg.OnFatal = func(err error) { fatalCalled <- err }
	})

	select {
	case err := <-fatalCalled:
		for _, part := range []string{"estimated", "exceeds", "/tmp/huge.txt"} {
			c.StrContains(err.Error(), part, "over-cap error")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("OnFatal was never called for an over-cap text pre-fill")
	}
	c.StrContains(out.String(), "agent_error", "expected an agent_error frame, got")
	hist, err := eng.conv.History(context.Background())
	c.NoError(err, "history")
	c.Empty(hist, "history has %d rows, want NOTHING persisted before the cap check", len(hist))
}

// prefillTestRow wraps one native message as a fixture row for classifyPrefill.
func prefillTestRow(m msg.Message) *conv.Node { return &conv.Node{Msg: m} }

// TestPrefillClassify is the table over histories classifyPrefill must
// recognise — and, critically, must leave alone.
func TestPrefillClassify(t *testing.T) {
	user := func(s string) msg.Message {
		return msg.Message{Role: msg.User, Content: []msg.Block{msg.Text{Text: s}}}
	}
	r0 := user(PrefillPreamble)
	r1 := msg.Message{Role: msg.Assistant, Content: []msg.Block{
		msg.ToolUse{ID: "prefill_0001", Name: "read", Input: json.RawMessage(`{"path":"a.txt","offset":1,"limit":1000000}`)},
	}}
	r2 := msg.Message{Role: msg.User, Content: []msg.Block{
		msg.ToolResult{ToolUseID: "prefill_0001", Content: []msg.Block{msg.Text{Text: "body"}}},
	}}
	task := user("do it")
	wrongPreamble := user("please read these files first.")
	textPrefill := user(PrefillTextPreamble + "\n\n=== /tmp/a.txt ===\n     1\tbody\n")
	nearMarkerText := user("[rafiki prefill] some other preamble a user could have typed.")
	realID := msg.Message{Role: msg.Assistant, Content: []msg.Block{
		msg.ToolUse{ID: "toolu_01ABC", Name: "read", Input: json.RawMessage(`{"path":"a.txt","offset":1,"limit":1000000}`)},
	}}

	tests := []struct {
		name       string
		history    []*conv.Node
		configured bool
		want       prefillState
	}{
		{"empty configured", nil, true, prefillEmpty},
		{"empty unconfigured", nil, false, prefillNone},
		{"r0 only", []*conv.Node{prefillTestRow(r0)}, true, prefillHasR0},
		{"r0+r1", []*conv.Node{prefillTestRow(r0), prefillTestRow(r1)}, true, prefillHasR1},
		{"complete", []*conv.Node{prefillTestRow(r0), prefillTestRow(r1), prefillTestRow(r2)}, true, prefillComplete},
		// A pre-fill-SHAPED history is recognised even without the field, so
		// the shaped tail can never reach Resume.
		{"complete unconfigured", []*conv.Node{prefillTestRow(r0), prefillTestRow(r1), prefillTestRow(r2)}, false, prefillComplete},
		// The text shape a tool-less child persists: exactly ONE user row
		// starting with PrefillTextPreamble. Complete — with or without the
		// field — and it must never be confused with an r0 prefix of the
		// tool-call shape.
		{"text complete", []*conv.Node{prefillTestRow(textPrefill)}, true, prefillTextComplete},
		{"text complete unconfigured", []*conv.Node{prefillTestRow(textPrefill)}, false, prefillTextComplete},
		{"text complete plus task row", []*conv.Node{prefillTestRow(textPrefill), prefillTestRow(task)}, true, prefillNone},
		{"near-marker text row", []*conv.Node{prefillTestRow(nearMarkerText)}, true, prefillNone},
		{"complete plus task row", []*conv.Node{prefillTestRow(r0), prefillTestRow(r1), prefillTestRow(r2), prefillTestRow(task)}, true, prefillNone},
		{"wrong preamble", []*conv.Node{prefillTestRow(wrongPreamble)}, true, prefillNone},
		{"non-prefill id", []*conv.Node{prefillTestRow(r0), prefillTestRow(realID)}, true, prefillNone},
		{"four rows not shaped", []*conv.Node{prefillTestRow(r0), prefillTestRow(r1), prefillTestRow(r2), prefillTestRow(task)}, false, prefillNone},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := classifyPrefill(tc.history, tc.configured)
			assert.NewAborting(t).Eq(tc.want, got, "classifyPrefill(%d rows, configured=%v) = %d, want", len(tc.history), tc.configured, got)
		})
	}
}

// TestPrefillAssistantRowHasNoUsage: r1 is persisted with a nil meta, so the
// in-memory row carries no stop reason (the DB test pins the NULL tokens).
func TestPrefillAssistantRowHasNoUsage(t *testing.T) {
	c := assert.NewAborting(t)
	hist := runPrefillInMemory(t, []protocol.PrefillRead{{Path: "/tmp/a.txt"}})
	c.Eq("", hist[1].StopReason, "r1 stop reason")
	c.Eq(msg.Assistant, hist[1].Msg.Role, "r1 role =")
}

// TestPrefillContextWindowUsesProviderLocalID pins the id the cap asks the
// catalog about. The engine carries the provider-local id ("z-ai/glm-5.3-flash"
// for "openrouter/z-ai/glm-5.3-flash"); the catalog is keyed by OpenRouter-
// native ids, so querying with the provider prefix re-attached misses and the
// cap silently falls back to 60% of 128K, refusing a whole-repo pre-fill a 1M
// model could hold.
func TestPrefillContextWindowUsesProviderLocalID(t *testing.T) {
	c := assert.NewCollecting(t)
	cat := routing.NewModelCatalog(nil, time.Hour, nil)
	cat.SeedForTest([]routing.CatalogEntry{
		{ID: "z-ai/glm-5.3-flash", Created: 1, ContextLength: 1048576},
		{ID: "anthropic/claude-haiku-4.5", Created: 2, ContextLength: 200000},
	})
	client, err := llm.NewClient(llm.WithCatalog(cat), llm.WithDefaultModel("claude-x"))
	c.Require().NoError(err)
	for _, tc := range []struct {
		modelID string
		want    int
	}{
		{"z-ai/glm-5.3-flash", 1048576},
		{"claude-haiku-4-5", 200000}, // anthropic provider: bare id mapped by the catalog
		{"unknown/model", prefillFallbackContext},
	} {
		got := prefillContextWindow(client, providers.KindAnthropic, tc.modelID, 0)
		c.Eq(tc.want, got, "prefillContextWindow(%q) = %d, want", tc.modelID, got)
	}
}

// TestContextWindowOverrideCapsPrefill pins the pre-fill's CONSUMER side of the
// override: runPrefill computes its token cap from
// prefillContextWindow(e.client, e.kind, e.state.ModelID, e.contextWindow), so
// an override that never reached the Engine caps the pre-fill at 60% of the
// CATALOG's window instead. Nothing else observes that hop.
//
// It drives the REAL spawn path rather than runPrefill by hand: BuildRuntime
// starts the worker, and the worker is the only thing that may touch the
// conversation (calling runPrefill on a live engine races the worker's own
// history load). The worker runs the pre-fill before the first turn, and a
// refused pre-fill ends the child with an agent_error naming the cap, so the
// frames ARE the assertion.
//
// The fake read returns 300KB, about 75k estimated tokens: over the 60k cap a
// 100k override allows, comfortably inside the 600k cap the catalog's 1M window
// allows. Both builds go through BuildRuntime, so the override is supplied
// exactly where cmd/rafikid supplies it and nowhere else.
func TestContextWindowOverrideCapsPrefill(t *testing.T) {
	c := assert.NewCollecting(t)
	silenceSlog(t)
	cat := routing.NewModelCatalog(nil, time.Hour, nil)
	cat.SeedForTest([]routing.CatalogEntry{{ID: "anthropic/claude-sonnet-4-5", Created: 1, ContextLength: 1_000_000}})

	build := func(contextWindow int) (*Engine, *syncBuffer) {
		opts := fakeRuntimeOptions(t, t.TempDir())
		opts.ContextWindow = contextWindow
		opts.Catalog = cat
		opts.Prefill = []protocol.PrefillRead{{Path: "/repo/big.go"}}
		// The internal reader the pre-fill executes through. 300KB of read
		// output is the only thing this test needs from it.
		opts.PrefillTools = fakeToolSet{"read": func(_ context.Context, _ json.RawMessage) (string, error) {
			return strings.Repeat("y", 300_000), nil
		}}
		out := &syncBuffer{}
		eng, shutdown, err := BuildRuntime(context.Background(), NewFrontend(strings.NewReader(""), out, nil), opts)
		c.Require().NoError(err, "BuildRuntime with ContextWindow=%d", contextWindow)
		t.Cleanup(shutdown)
		return eng, out
	}

	// Refused: ~75k estimated tokens is past the 60k cap a 100k window allows.
	refused, refusedOut := build(100_000)
	refused.HandlePrompt("go")
	refused.Wait()
	c.StrContains(refusedOut.String(), "60000-token cap",
		"the pre-fill was not refused at 60%% of the 100k override; frames: %s", refusedOut.String())
	c.NotStrContains(refusedOut.String(), "agent_end",
		"a refused pre-fill must end the child before any turn runs")
	refusedHist, err := refused.conv.History(context.Background())
	c.Require().NoError(err, "history after a refused pre-fill")
	c.Len(refusedHist, 0, "a refused pre-fill must persist nothing, got %d rows", len(refusedHist))

	// Accepted: the SAME read fits inside 60% of the catalog's 1M window, so the
	// pre-fill lands and the turn runs. Without this half, a pre-fill that never
	// ran at all would look refused-free and the test would pass vacuously.
	accepted, acceptedOut := build(0)
	accepted.HandlePrompt("go")
	accepted.Wait()
	c.NotStrContains(acceptedOut.String(), "agent_error",
		"the pre-fill was refused even though the catalog's 1M window allows it; frames: %s", acceptedOut.String())
	c.StrContains(acceptedOut.String(), "agent_end", "the turn after an accepted pre-fill never ran")
	acceptedHist, err := accepted.conv.History(context.Background())
	c.Require().NoError(err, "history after an accepted pre-fill")
	c.Greater(2, len(acceptedHist),
		"history has %d rows, want the persisted pre-fill rows plus the task and reply", len(acceptedHist))
}

// TestPrefillMissingGlobNamesTheOldExecutor: an executor that predates Grep/Glob
// serves no Glob, and the failure must say so rather than only that the tool is
// unavailable.
func TestPrefillMissingGlobNamesTheOldExecutor(t *testing.T) {
	c := assert.NewAborting(t)
	eng, _, _ := prefillSimpleEngine(t, prefillFakeRead(nil), []protocol.PrefillRead{{Path: "/tmp/**/*.go"}})
	err := eng.prefillToolsAvailable()
	c.Error(err)
	c.StrContains(err.Error(), "Glob")
	c.StrContains(err.Error(), "predates Grep/Glob")
}

func TestStripToolNoticesDropsOnlyTrailingToolsRows(t *testing.T) {
	c := assert.NewAborting(t)
	notice, err := inject.Render(inject.KindTools, "TOOLS CHANGED by the operator.\nRemoved: bash. Calls to them are refused.")
	c.Require().NoError(err, "render tools notice")
	user := func(text string) *conv.Node {
		return &conv.Node{Msg: msg.Message{Role: msg.User, Content: []msg.Block{msg.Text{Text: text}}}}
	}
	assistant := &conv.Node{Msg: msg.Message{Role: msg.Assistant, Content: []msg.Block{msg.Text{Text: "done"}}}}
	other, err := inject.Render(inject.KindJob, "something else")
	c.Require().NoError(err, "render job notice")

	history := []*conv.Node{user("hello"), assistant, user(notice), user(notice)}
	trimmed := stripToolNotices(history)
	c.Len(trimmed, 2, "trailing tools notices must be stripped")
	c.Eq("hello", trimmed[0].Msg.Content[0].(msg.Text).Text, "leading row kept")

	// A notice that is not trailing stays: it is history the turn after it
	// already answered.
	history = []*conv.Node{user(notice), user("hello"), assistant}
	c.Len(stripToolNotices(history), 3, "a non-trailing notice must be kept")

	// Another injected kind is not a tools notice.
	history = []*conv.Node{user("hello"), assistant, user(other)}
	c.Len(stripToolNotices(history), 3, "another injected kind must be kept")

	// A user text mentioning the notice body without the envelope is ordinary
	// user text.
	history = []*conv.Node{user("TOOLS CHANGED by the operator.")}
	c.Len(stripToolNotices(history), 1, "plain user text must be kept")
}
