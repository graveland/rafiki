// SPDX-License-Identifier: Apache-2.0

package fundi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"sort"
	"strings"

	"go.graveland.dev/rafiki/pkg/agentloop"
	"go.graveland.dev/rafiki/pkg/conv"
	"go.graveland.dev/rafiki/pkg/fundi/tools"
	"go.graveland.dev/rafiki/pkg/inject"
	"go.graveland.dev/rafiki/pkg/llm"
	"go.graveland.dev/rafiki/pkg/msg"
	"go.graveland.dev/rafiki/pkg/prefill"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/providers"
)

// PrefillPreamble is the first row (r0) of a TOOL-shape persisted pre-fill:
// one user text block telling the model why files appear before its first
// turn, followed (r1/r2) by its own recorded read tool calls.
const PrefillPreamble = "[rafiki prefill] The files for this task were read for you before this conversation started; their contents follow."

// PrefillTextPreamble is the marker line of a TEXT-shape pre-fill row: the
// single user row a tool-less child's pre-fill persists, whose body is this
// line followed by one `=== <path> ===` section per read (the read tool's
// numbered output verbatim). A child whose model tool set offers no read
// cannot carry tool_use history for it, so its reads render as text instead.
const PrefillTextPreamble = "[rafiki prefill] The files for this task were read for you before this conversation started; their contents follow, each after an `=== <path> ===` header, numbered <line><TAB><text>."

const (
	// prefillIDPrefix marks the synthetic tool_use/tool_result rows the
	// pre-fill persists. The prefix on r1/r2 plus NULL usage on r1 is the
	// provenance marker distinguishing a pre-fill from a real turn.
	prefillIDPrefix = "prefill_"
	// prefillFallbackContext is the context window the token cap assumes when
	// the model catalog doesn't know the child's model.
	prefillFallbackContext = 128000
	// prefillCapPercent is the share of the context window the pre-fill's
	// estimated token footprint may not exceed.
	prefillCapPercent = 60
	// prefillOpenLimit is the line limit passed to read for an entry with no
	// End (an open-ended read). Larger than any real file: the tool's own
	// byte budget is what actually caps the result.
	prefillOpenLimit = 1_000_000
	// prefillFailuresShown caps how many read errors an all-failed pre-fill
	// quotes in its fatal error.
	prefillFailuresShown = 3
)

// prefillState classifies a conversation's history against the pre-fill row
// shapes — the tool-call shape (r0 preamble, r1 tool_use, r2 tool_result) and
// the text shape (one user row starting with PrefillTextPreamble) — so a
// restart can finish a pre-fill a dead process left partial, and so a
// pre-fill-shaped tail can never be handed to agentloop.Resume.
type prefillState int

const (
	// prefillNone: no pre-fill work to do. Either the history is empty and no
	// pre-fill is configured, or the history has grown past (or away from)
	// the pre-fill shape and must be left alone.
	prefillNone prefillState = iota
	// prefillEmpty: empty history, pre-fill configured — run the whole thing.
	prefillEmpty
	// prefillHasR0: only the preamble row exists — a previous process died
	// before persisting r1/r2. Persist the missing rows.
	prefillHasR0
	// prefillHasR1: r0+r1 exist — the process died after persisting the
	// tool_use row but before its results. Re-execute r1's inputs verbatim
	// and persist r2.
	prefillHasR1
	// prefillComplete: exactly r0, r1, r2. Nothing to run — and startupResume
	// must also skip: the tail is user tool_results, and Resume would
	// Continue, calling the model with the files and no task.
	prefillComplete
	// prefillTextComplete: exactly ONE user row starting with
	// PrefillTextPreamble — a complete TEXT-shape pre-fill (a tool-less
	// child's). Same rule as prefillComplete: nothing to run, no Resume. The
	// text shape is written as one row in one atomic write, so it has no
	// partial prefixes to complete.
	prefillTextComplete
)

// classifyPrefill maps a conversation's history to a prefillState. configured
// only separates the empty-history cases: a pre-fill-SHAPED history (either
// shape) is recognised even when the engine was rebuilt without the field, so
// the shaped tail is never misread as resumable work.
func classifyPrefill(history []*conv.Node, configured bool) prefillState {
	if len(history) == 0 {
		if configured {
			return prefillEmpty
		}
		return prefillNone
	}
	// The text shape is one row, complete: check it before the tool-call
	// shape's prefix states, which a text row can never match (different
	// marker text) but which would otherwise fall through to prefillNone and
	// send the row to startupResume.
	if len(history) == 1 && prefillRowIsTextPrefill(history[0]) {
		return prefillTextComplete
	}
	if len(history) > 3 {
		return prefillNone
	}
	if !prefillRowIsR0(history[0]) {
		return prefillNone
	}
	if len(history) == 1 {
		return prefillHasR0
	}
	if !prefillRowIsR1(history[1]) {
		return prefillNone
	}
	if len(history) == 2 {
		return prefillHasR1
	}
	if !prefillRowIsR2(history[2]) {
		return prefillNone
	}
	return prefillComplete
}

// prefillRowIsR0: user with exactly one text block equal to PrefillPreamble.
func prefillRowIsR0(n *conv.Node) bool {
	if n.Msg.Role != msg.User {
		return false
	}
	if len(n.Msg.Content) != 1 {
		return false
	}
	text, ok := n.Msg.Content[0].(msg.Text)
	return ok && text.Text == PrefillPreamble
}

// prefillRowIsR1: assistant whose blocks are all tool_use with prefill_ ids.
func prefillRowIsR1(n *conv.Node) bool {
	if n.Msg.Role != msg.Assistant {
		return false
	}
	if len(n.Msg.Content) == 0 {
		return false
	}
	for _, b := range n.Msg.Content {
		tu, ok := b.(msg.ToolUse)
		if !ok || !strings.HasPrefix(tu.ID, prefillIDPrefix) {
			return false
		}
	}
	return true
}

// prefillRowIsR2: user whose blocks are all tool_result with prefill_ ids.
func prefillRowIsR2(n *conv.Node) bool {
	if n.Msg.Role != msg.User {
		return false
	}
	if len(n.Msg.Content) == 0 {
		return false
	}
	for _, b := range n.Msg.Content {
		tr, ok := b.(msg.ToolResult)
		if !ok || !strings.HasPrefix(tr.ToolUseID, prefillIDPrefix) {
			return false
		}
	}
	return true
}

// prefillRowIsTextPrefill: a user row whose first block is text starting with
// PrefillTextPreamble — the complete TEXT-shape pre-fill a tool-less child
// persists. Exactly one row, written in one atomic write: the text shape has
// no partial prefixes to recognise.
func prefillRowIsTextPrefill(n *conv.Node) bool {
	if n.Msg.Role != msg.User {
		return false
	}
	if len(n.Msg.Content) == 0 {
		return false
	}
	text, ok := n.Msg.Content[0].(msg.Text)
	return ok && strings.HasPrefix(text.Text, PrefillTextPreamble)
}

// stripToolNotices returns history without trailing user rows whose only
// content is a tools notice. Such a row is context for the next prompt, so a
// restart must neither classify it as a turn to resume nor leave it for the
// model to answer.
func stripToolNotices(history []*conv.Node) []*conv.Node {
	end := len(history)
	for end > 0 && nodeIsToolNotice(history[end-1]) {
		end--
	}
	return history[:end]
}

// nodeIsToolNotice reports a user row carrying exactly one tools notice.
func nodeIsToolNotice(n *conv.Node) bool {
	if n.Msg.Role != msg.User || len(n.Msg.Content) != 1 {
		return false
	}
	text, ok := n.Msg.Content[0].(msg.Text)
	if !ok {
		return false
	}
	kind, _, ok := inject.Classify(text.Text)
	return ok && kind == inject.KindTools
}

// prefillReadInput marshals a read call's input. Field order is the byte
// stability contract: two runs over the same entries must produce identical
// r1 content, which is what makes `SeedHistory` match the rows a previous run
// already wrote by hash (and what `TestPrefillInputsAreByteStable` pins).
// `SeedHistory` compares by hash only; a divergent seed would become a sibling
// root rather than an error, which is unreachable because `classifyPrefill`
// gates the persisted content before anything is seeded.
type prefillReadInput struct {
	Path   string `json:"path"`
	Offset int    `json:"offset"`
	Limit  int    `json:"limit"`
}

// prefillGlobInput marshals a glob call's input, in the tool schema's field
// order. Glob calls are executed but never recorded as history.
type prefillGlobInput struct {
	Pattern string `json:"pattern"`
	Path    string `json:"path"`
}

// prefillCall is one read the pre-fill executed (or attempted), in call
// order: one tool_use block in r1 and one tool_result block in r2, or one
// `=== <path> ===` section in the text shape. Glob executions are never
// recorded — only the reads their matches expand to.
type prefillCall struct {
	id    string          // prefill_0001-style; assigned in call order
	input json.RawMessage // the marshalled tool_use input, byte-stable
	path  string          // for the over-cap listing and the text header
	// lineStart/lineEnd name the 1-based line span the call covered, for the
	// text shape's header: offset..(next-1) for a page a trailer proved the
	// end of, offset..end for a bounded range. lineEnd == 0 (and the error
	// case) renders the header without a range.
	lineStart int
	lineEnd   int
	result    string // the tool result, or the Go error's text
	isError   bool
}

// runPrefill executes the spawn's pre-fill and persists the synthetic rows.
// Called by worker() at engine start, before any queued prompt is consumed,
// on a history that is empty (prefillEmpty) or a partial pre-fill
// (prefillHasR0/prefillHasR1).
//
// Two persisted shapes. A child whose MODEL tool set offers read records the
// reads as its own tool calls (r0 preamble, r1 tool_use, r2 tool_result); a
// tool-less child renders them as ONE user text row (renderPrefillText). A
// PARTIAL pre-fill is always completed in the tool-call shape: its r0/r1 ids
// and inputs are already persisted, and only that shape can finish them.
//
// It emits NO frontend frames: an AgentStart/AgentEnd pair outside a turn
// would drive the settle path, and a child quietly reading its files before
// the first turn is exactly the intent.
func (e *Engine) runPrefill(ctx context.Context, history []*conv.Node, st prefillState) error {
	if err := e.prefillToolsAvailable(); err != nil {
		return err
	}
	textShape := st == prefillEmpty && !e.modelHasReadTool()

	// Build the call list. A persisted r1 is replayed verbatim — ids and
	// inputs come from history, so r2 matches what those ids promise.
	var calls []prefillCall
	if st == prefillHasR1 {
		for _, b := range history[1].Msg.Content {
			tu, ok := b.(msg.ToolUse)
			if !ok {
				continue // classifyPrefill guarantees all tool_use
			}
			result, execErr := e.prefillReader().Execute(tools.WithHomeDefault(ctx), "read", tu.Input)
			call := prefillCall{id: tu.ID, input: tu.Input, path: prefillInputPath(tu.Input), result: result.Text}
			if execErr != nil {
				call.isError = true
				call.result = execErr.Error()
			}
			calls = append(calls, call)
		}
	} else {
		var err error
		if calls, err = e.executePrefillEntries(ctx, e.prefill); err != nil {
			return err
		}
		for i := range calls {
			calls[i].id = fmt.Sprintf("prefill_%04d", i+1)
		}
	}

	// A child that gained nothing cannot start its task. The reads' own
	// errors name the resolved path, which is what a caller who mis-aimed a
	// relative path needs to see.
	if len(calls) == 0 {
		return errors.New("prefill: no reads to run")
	}
	var failures []string
	for _, c := range calls {
		if c.isError {
			failures = append(failures, c.result)
		}
	}
	if len(failures) == len(calls) {
		return fmt.Errorf("prefill: every read failed: %s", prefillFailureList(failures, prefillFailuresShown))
	}

	// Token cap, checked BEFORE any persistence: a pre-fill that overflows
	// the model's window must not poison the conversation with half of
	// itself. The text shape is capped on its RENDERED row — marker, headers
	// and (error: …) lines included, since those are exactly what the model
	// will read.
	total := 0
	var rendered string
	if textShape {
		rendered = renderPrefillText(calls)
		total = len(rendered)
	} else {
		for _, c := range calls {
			total += len(c.input) + len(c.result)
		}
	}
	est := (total + 3) / 4
	ctxLen := prefillContextWindow(e.client, e.kind, e.state.ModelID, e.contextWindow)
	tokenCap := ctxLen * prefillCapPercent / 100
	if est > tokenCap {
		return fmt.Errorf("prefill: estimated %d tokens exceeds the %d-token cap (%d%% of the model's context window); largest reads: %s",
			est, tokenCap, prefillCapPercent, prefillLargestCalls(calls, 5))
	}

	if textShape {
		// ONE user row = one atomic write: SeedHistory writes rows one at a
		// time, so a single-row shape has no partial prefix for a crash to
		// leave behind — a restart either re-runs the whole pre-fill (empty
		// history) or finds it complete (prefillTextComplete).
		r0 := msg.Message{Role: msg.User, Content: []msg.Block{msg.Text{Text: rendered}}}
		if err := e.conv.SeedHistory(ctx, []msg.Message{r0}); err != nil {
			return fmt.Errorf("prefill: seed history: %w", err)
		}
		slog.Info("agent: prefill complete", "conversation", e.conv.ID, "reads", len(calls), "est_tokens", est, "shape", "text")
		return nil
	}

	// Persist r0/r1/r2. In the resumed-partial cases the existing rows are
	// rebuilt from history block for block: SeedHistory matches by node hash,
	// and a rebuilt row with the same blocks hashes to the row already there,
	// so only the missing rows are new.
	r0 := msg.Message{Role: msg.User, Content: []msg.Block{msg.Text{Text: PrefillPreamble}}}
	r1 := msg.Message{Role: msg.Assistant}
	if st == prefillHasR1 {
		// r1 already carries its tool_use blocks — the calls were built FROM
		// them, so rebuilding from calls would duplicate every block.
		for _, b := range history[1].Msg.Content {
			if tu, ok := b.(msg.ToolUse); ok {
				r1.Content = append(r1.Content, msg.ToolUse{ID: tu.ID, Input: tu.Input, Name: tu.Name})
			}
		}
	} else {
		for _, c := range calls {
			r1.Content = append(r1.Content, msg.ToolUse{ID: c.id, Input: c.input, Name: "read"})
		}
	}
	r2 := msg.Message{Role: msg.User}
	for _, c := range calls {
		r2.Content = append(r2.Content, msg.ToolResult{
			ToolUseID: c.id, Content: []msg.Block{msg.Text{Text: c.result}}, IsError: c.isError,
		})
	}
	if err := e.conv.SeedHistory(ctx, []msg.Message{r0, r1, r2}); err != nil {
		return fmt.Errorf("prefill: seed history: %w", err)
	}

	slog.Info("agent: prefill complete", "conversation", e.conv.ID, "reads", len(calls), "est_tokens", est)
	return nil
}

// executePrefillEntries executes the configured entries in order, expanding
// globs and paging truncated reads. A glob that matched nothing, overflowed
// the tool's cap, or errored is FATAL (returned): silently reading nothing —
// or an arbitrary 200 of 4000 files — would look like a completed pre-fill
// while the child missed its own task context. A read's Go error, by
// contrast, is recorded as an is_error call and the walk continues: a
// missing file must not take the child down.
func (e *Engine) executePrefillEntries(ctx context.Context, entries []protocol.PrefillRead) ([]prefillCall, error) {
	var calls []prefillCall
	for _, entry := range entries {
		if prefill.IsGlob(entry.Path) {
			matches, err := e.executePrefillGlob(ctx, entry.Path)
			if err != nil {
				return nil, err
			}
			for _, path := range matches {
				pageCalls, err := e.readPrefillPath(ctx, path, 0, 0)
				if err != nil {
					return nil, err
				}
				calls = append(calls, pageCalls...)
			}
			continue
		}
		pageCalls, err := e.readPrefillPath(ctx, entry.Path, entry.Start, entry.End)
		if err != nil {
			return nil, err
		}
		calls = append(calls, pageCalls...)
	}
	return calls, nil
}

// readPrefillPath executes one read entry, following continuation trailers
// while the entry's range allows it. Every page is its own recorded call.
// A Go error from the tool is recorded (is_error) and the walk stops — a
// missing file is not fatal.
func (e *Engine) readPrefillPath(ctx context.Context, path string, start, end int) ([]prefillCall, error) {
	offset := start
	if offset == 0 {
		offset = 1
	}
	unbounded := end == 0
	limit := prefillOpenLimit
	if !unbounded {
		limit = end - offset + 1
	}
	reader := e.prefillReader()
	var calls []prefillCall
	for {
		input, err := json.Marshal(prefillReadInput{Path: path, Offset: offset, Limit: limit})
		if err != nil {
			return nil, fmt.Errorf("prefill: marshal read input for %q: %w", path, err)
		}
		call := prefillCall{input: input, path: path, lineStart: offset}
		result, execErr := reader.Execute(tools.WithHomeDefault(ctx), "read", input)
		call.result = result.Text
		if execErr != nil {
			call.isError = true
			call.result = execErr.Error()
			calls = append(calls, call)
			// No range in an error section's header: it names a span that
			// was never read.
			return calls, nil
		}
		calls = append(calls, call)
		next, ok := tools.ReadContinuation(call.result)
		// next > offset is the progress guard. ReadContinuation matches the
		// trailer's tail anywhere in a result, so a COMPLETE read whose last
		// content line merely quotes the trailer (with an offset pointing back
		// into the file) parses as a continuation without advancing — paging
		// it again would re-read the same page forever. A real trailer always
		// resumes past the page just shown (next = lastShown+1 > offset).
		if !ok || next <= offset || (!unbounded && next > end) {
			if !unbounded {
				// A bounded range's requested span is known from the input.
				calls[len(calls)-1].lineEnd = end
			}
			return calls, nil
		}
		// The page just shown ends where the trailer resumes, so the text
		// shape can name its span.
		calls[len(calls)-1].lineEnd = next - 1
		if !unbounded {
			limit = end - next + 1
		}
		offset = next
	}
}

// executePrefillGlob runs one glob entry and returns the matched paths,
// sorted lexicographically, each to be read as an open-ended entry.
func (e *Engine) executePrefillGlob(ctx context.Context, entry string) ([]string, error) {
	base, pattern := splitGlobEntry(entry)
	input, err := json.Marshal(prefillGlobInput{Pattern: pattern, Path: base})
	if err != nil {
		return nil, fmt.Errorf("prefill: marshal glob input for %q: %w", entry, err)
	}
	result, err := e.prefillReader().Execute(tools.WithHomeDefault(ctx), "Glob", input)
	if err != nil {
		return nil, fmt.Errorf("prefill: glob %q: %w", entry, err)
	}
	lines := strings.Split(strings.TrimRight(result.Text, "\n"), "\n")
	if len(lines) == 1 && lines[0] == "No files found" {
		return nil, fmt.Errorf("prefill: glob %q matched nothing", entry)
	}
	// Glob lists a bounded number of files and closes a longer result with a
	// "(Showing N of M matching files; ...)" line. Reading an arbitrary
	// prefix of the matches would be a silent partial pre-fill, so refuse.
	if last := lines[len(lines)-1]; strings.HasPrefix(last, "(Showing ") && strings.Contains(last, "matching files") {
		return nil, fmt.Errorf("prefill: glob %q matched more than %d files; narrow it", entry, len(lines)-1)
	}
	paths := make([]string, 0, len(lines))
	for _, l := range lines {
		if strings.TrimSpace(l) == "" {
			continue
		}
		paths = append(paths, l)
	}
	if len(paths) == 0 {
		return nil, fmt.Errorf("prefill: glob %q matched nothing", entry)
	}
	sort.Strings(paths)
	return paths, nil
}

// splitGlobEntry splits a glob entry into the base directory glob executes
// from and the pattern relative to it, at the first path segment that
// carries a glob metachar. base is "." when every segment is globby
// (e.g. "*.go"), and keeps the leading slash of an absolute path.
func splitGlobEntry(path string) (base, pattern string) {
	slashed := filepath.ToSlash(path)
	for off := 0; ; {
		idx := strings.IndexByte(slashed[off:], '/')
		seg := slashed[off:]
		if idx >= 0 {
			seg = slashed[off : off+idx]
		}
		if prefill.IsGlob(seg) {
			if off == 0 {
				return ".", slashed
			}
			return strings.TrimSuffix(slashed[:off], "/"), slashed[off:]
		}
		if idx < 0 {
			// No globby segment — unreachable for an entry IsGlob accepted,
			// but the safe split is everything as the pattern.
			return ".", slashed
		}
		off += idx + 1
	}
}

// prefillReader returns the tool set the pre-fill executes its reads
// through: the internal reader BuildRuntime materializes
// (EngineConfig.PrefillTools) when one was provided, else the model's own
// tool set. The fallback keeps engines built outside BuildRuntime (tests, a
// bare EngineConfig) working: their reads were always meant to run through
// Tools, and there the model's tool set gates the pre-fill exactly as before.
func (e *Engine) prefillReader() agentloop.ToolSet {
	if e.prefillTools != nil {
		return e.prefillTools
	}
	return e.tools
}

// modelHasReadTool reports whether the MODEL's tool set exposes read — the
// discriminator between the pre-fill's two persisted shapes. With read
// offered, the reads are recorded as tool_use/tool_result rows (the model
// could have made those calls); without it, they render as one text row,
// because a history full of tool_use for a tool the request never offered is
// rejected by some providers.
func (e *Engine) modelHasReadTool() bool {
	for _, d := range e.tools.Definitions() {
		if d.Name == "read" {
			return true
		}
	}
	return false
}

// prefillToolsAvailable re-checks, at worker start, that the INTERNAL
// pre-fill reader can actually carry out the reads: read always, Glob when
// any entry is a glob. The reader is materialized from the same executor
// routing as the model's tools, so it coming up empty means the executor
// cannot serve reads (no workspace tier, or a served set without read) —
// there is no filesystem the reads could run against. The MODEL's tool set
// is deliberately NOT checked here: a tool-less child's reads render as text
// (runPrefill's text shape) instead of tool calls.
func (e *Engine) prefillToolsAvailable() error {
	names := make(map[string]bool)
	for _, d := range e.prefillReader().Definitions() {
		names[d.Name] = true
	}
	if !names["read"] {
		return errors.New("prefill: the internal read tool is unavailable to this child")
	}
	for _, entry := range e.prefill {
		if prefill.IsGlob(entry.Path) && !names["Glob"] {
			return errors.New("prefill: the internal Glob tool is unavailable to this child; an executor that predates Grep/Glob serves only the lowercase glob and must be upgraded")
		}
	}
	return nil
}

// prefillCallHeader is the text shape's section header for one call: plain
// for an open-ended (or failed) read, spanned for a bounded range or a page
// whose end a trailer proved.
func prefillCallHeader(c prefillCall) string {
	if c.lineStart > 0 && c.lineEnd >= c.lineStart {
		return fmt.Sprintf("=== %s (lines %d-%d) ===", c.path, c.lineStart, c.lineEnd)
	}
	return "=== " + c.path + " ==="
}

// renderPrefillText renders the calls as ONE text row body: the marker line,
// then one section per call in call order — `=== <path> ===` (spanned for a
// bounded range or a proven page) and the read tool's numbered output
// verbatim; a failed read renders as `(error: <message>)`. Byte-stable by
// construction: the sections follow the calls' deterministic order.
func renderPrefillText(calls []prefillCall) string {
	var sb strings.Builder
	sb.WriteString(PrefillTextPreamble)
	for _, c := range calls {
		sb.WriteString("\n\n")
		sb.WriteString(prefillCallHeader(c))
		sb.WriteString("\n")
		if c.isError {
			fmt.Fprintf(&sb, "(error: %s)", c.result)
			continue
		}
		sb.WriteString(c.result)
	}
	return sb.String()
}

// prefillContextWindow returns the context window the token cap is computed
// against: the override when the serving provider reported one, else the
// catalog's figure for the child's model when it knows it, else
// prefillFallbackContext.
//
// modelID must be the provider-local id (EngineConfig.ModelID, already split
// and declaration-resolved by Providers.Split). The catalog indexes OpenRouter-native
// ids, so a provider-qualified "openrouter/z-ai/…" never matches and would
// silently cap every pre-fill at the fallback's 60%; the id goes through
// catalogModelID for the same reason, which is how a Responses-kind provider's
// bare "gpt-…" finds its "openai/gpt-…" entry.
func prefillContextWindow(client *llm.Client, kind providers.Kind, modelID string, override int) int {
	if override > 0 {
		return override
	}
	if cat := catalogOf(client); cat != nil {
		if ctxLen, _, ok := cat.ContextWindow(catalogModelID(kind, modelID)); ok {
			return ctxLen
		}
	}
	return prefillFallbackContext
}

// prefillInputPath extracts the path field from a persisted tool_use input
// for the over-cap listing. A parse failure yields the raw JSON — the
// listing is diagnostic, not load-bearing.
func prefillInputPath(input json.RawMessage) string {
	var in prefillReadInput
	if err := json.Unmarshal(input, &in); err != nil || in.Path == "" {
		return string(input)
	}
	return in.Path
}

// prefillFailureList joins the first n read errors, noting how many more
// were dropped.
func prefillFailureList(failures []string, n int) string {
	if len(failures) <= n {
		return strings.Join(failures, "; ")
	}
	return fmt.Sprintf("%s (+%d more)", strings.Join(failures[:n], "; "), len(failures)-n)
}

// prefillLargestCalls names the n biggest calls by estimated tokens, for the
// over-cap error.
func prefillLargestCalls(calls []prefillCall, n int) string {
	type sized struct {
		path   string
		tokens int
	}
	sizes := make([]sized, len(calls))
	for i, c := range calls {
		sizes[i] = sized{path: c.path, tokens: (len(c.input) + len(c.result) + 3) / 4}
	}
	sort.Slice(sizes, func(i, j int) bool {
		if sizes[i].tokens != sizes[j].tokens {
			return sizes[i].tokens > sizes[j].tokens
		}
		return sizes[i].path < sizes[j].path
	})
	if len(sizes) > n {
		sizes = sizes[:n]
	}
	parts := make([]string, len(sizes))
	for i, s := range sizes {
		parts[i] = fmt.Sprintf("%s ~%d tok", s.path, s.tokens)
	}
	return strings.Join(parts, ", ")
}
