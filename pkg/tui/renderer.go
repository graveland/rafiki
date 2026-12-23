// SPDX-License-Identifier: Apache-2.0

package tui

import (
	"encoding/json"
	"sort"
	"strings"
	"sync"
	"time"

	"charm.land/glamour/v2"
	glamouransi "charm.land/glamour/v2/ansi"
	"charm.land/glamour/v2/styles"
	"charm.land/lipgloss/v2"
	"github.com/charmbracelet/x/ansi"
	"github.com/charmbracelet/x/ansi/kitty"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/inject"
	"go.graveland.dev/rafiki/pkg/tui/session"
)

// toolArgKeys names the argument each tool is ABOUT, so a call renders as
// `bash $ go test ./...` rather than `bash`. Modelled on pi, whose per-tool
// renderCall does the same job with a hand-written function per tool
// (`formatBashCall` renders `$ <command>`); a key per tool gets most of that
// for a fraction of the surface, and anything unlisted falls back to compact
// JSON rather than to nothing.
//
// Seeing the argument is not cosmetic: it is the difference between watching an
// agent work and watching it say "bash" while you decide whether to abort.
// Every key here must name a REGISTERED tool: TestToolArgKeysNameRealTools
// checks each against tools.TierOf, because a map of guessed names silently
// degrades to the JSON fallback and looks like it is working.
var toolArgKeys = map[string][]string{
	"bash":        {"command"},
	"bash_start":  {"command"},
	"bash_output": {"id", "job_id"},
	"bash_kill":   {"id", "job_id"},
	"read":        {"path", "file_path"},
	"write":       {"path", "file_path"},
	"edit":        {"path", "file_path"},
	"ls":          {"path"},
	"Glob":        {"pattern"},
	"Grep":        {"pattern"},
	// The lowercase spellings are the names earlier versions stored; a resumed
	// child's history still holds those calls and must keep rendering.
	"glob":        {"pattern"},
	"grep":        {"pattern"},
	"websearch":   {"query"},
	"webfetch":    {"url"},
	"skill":       {"name"},
	"agent_spawn": {"name", "prompt"},
	"agent_send":  {"agent", "message"},
	"agent_view":  {"agent"},
	"agent_kill":  {"agent"},
}

// maxToolArgWidth is the FLOOR for the inline argument summary, used when the
// pane is too narrow to compute a real budget.
//
// It used to be the flat cap, which meant a 200-column terminal threw away
// half its width on every tool call -- and for a single-argument tool like
// bash, where the command IS the call, the tail of every long command was
// simply unreachable. argBudget derives the real number from the pane.
//
// A cap of some kind is still needed on this line specifically: the call line
// is written raw rather than through writeWrapped, so an over-long summary
// runs off the pane and bleeds into the rail.
const maxToolArgWidth = 100

// argBudget is how many columns the inline summary may take on the call line,
// after the gutter, the tool name, the duration and the status glyph.
func argBudget(width int, name string) int {
	// "  ⚒ " + name + " " + arg + " (1234ms)" + " ✓"
	b := width - 4 - len(name) - 1 - 9 - 2
	if b < maxToolArgWidth {
		return maxToolArgWidth
	}
	return b
}

// toolArgSummary renders a tool's arguments as ONE line.
//
// Preference order: the tool's own key, then any string field (a tool nobody
// listed is still usually about one string), then the compact JSON. An empty
// object renders as nothing rather than as "{}", so a no-argument tool does not
// gain a meaningless suffix.
func toolArgSummary(name, input string, budget int) string {
	input = strings.TrimSpace(input)
	if input == "" || input == "{}" || input == "null" {
		return ""
	}
	var args map[string]any
	if err := json.Unmarshal([]byte(input), &args); err != nil || len(args) == 0 {
		// Not an object: show it as-is. A model can emit anything here and the
		// point is to show what it emitted.
		return truncate(collapse(input), budget)
	}
	for _, k := range toolArgKeys[name] {
		if v, ok := args[k].(string); ok && v != "" {
			return truncate(collapse(v), budget)
		}
	}
	// Deterministic: ranging a map would reorder the summary between frames.
	keys := make([]string, 0, len(args))
	for k := range args {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		if v, ok := args[k].(string); ok && v != "" {
			return truncate(k+"="+collapse(v), budget)
		}
	}
	// No string anywhere. The batch tools (task_add's items, task_update's
	// changes) are arrays of objects, and their raw JSON is both long and
	// unreadable; a count is the honest one-line summary of a batch.
	for _, k := range keys {
		if v, ok := args[k].([]any); ok {
			return k + "×" + itoa(int64(len(v)))
		}
	}
	return truncate(collapse(input), budget)
}

// collapse folds whitespace so a multi-line argument stays on its one line.
// It runs through sanitizeControlChars first: an argument is echoed transcript
// content, and an escape sequence or a bare CR in a command would reach the
// terminal (Fields splits on whitespace, which drops CR but keeps the ESC
// bytes ansi.Strip exists to remove).
func collapse(s string) string {
	return strings.Join(strings.Fields(sanitizeControlChars(s)), " ")
}

// sanitizeControlChars makes text safe to draw as transcript content.
//
// Tool output — and, one door over, the model's own prose quoting it — is
// arbitrary bytes: a git rebase prints progress with bare \r, and anything
// that once talked to a tty leaks ANSI cursor movement. The wrapper preserves
// the sequences it skips over (wrapTo is ANSI-aware by design — it must keep
// glamour's styling), so without this those bytes sailed into the terminal
// and repainted the cockpit's own frame from inside the transcript. Observed
// 2026-09-09 during a 1029-commit rebase.
//
// Carriage returns fold to the newlines normalizeNewlines produces, which
// turns a \r-refreshed progress bar into the separate lines the head/tail
// elider already knows how to cap. Everything below 0x20 except \n and \t is
// dropped, as are DEL and the C1 controls U+0080–U+009F — spelled in UTF-8,
// they are control sequences all the same. Kitty's U+10EEEE placeholder maps
// to U+FFFD: printed as ordinary transcript text it would draw a cell the
// terminal treats as an image placeholder — with this renderer's grey
// (Color("8")) as its id, which in the 256-colour id space names image 8.
func sanitizeControlChars(s string) string {
	s = normalizeNewlines(s)
	s = ansi.Strip(s)
	return strings.Map(func(r rune) rune {
		if r == '\n' || r == '\t' {
			return r
		}
		if r == kitty.Placeholder {
			return '\uFFFD'
		}
		if r < 0x20 || r == 0x7f || (r >= 0x80 && r <= 0x9f) {
			return -1
		}
		return r
	}, s)
}

// imageLine is the one-line stand-in for an image. MediaType is data, not
// renderer output, so it is sanitized like any transcript text.
func imageLine(img *rafikiv1.ImageBlock) string {
	return sanitizeControlChars(session.ImagePlaceholder(img))
}

// imagePixels returns img's Kitty placeholder rows under gutter, or nil
// when this pane draws the one-line placeholder instead: images off, the
// thumbnail not ready (or failed), or gutter+cols wider than the pane.
// The rows are built from a thumbnail id — never from model or tool text —
// which is the only reason they skip sanitizeControlChars: sanitizing
// would strip the colour carrying the id.
func (r *renderer) imagePixels(gutter string, img *rafikiv1.ImageBlock) []string {
	if !r.drawImages || r.images == nil {
		return nil // placeholder mode never queues, so never decodes
	}
	t := r.images.lookup(img)
	if t == nil || ansi.StringWidth(ansi.Strip(gutter))+t.cols > r.width {
		return nil
	}
	rows := placeholderRows(t, r.smallIDs)
	out := make([]string, len(rows))
	for i, row := range rows {
		out[i] = gutter + row
	}
	return out
}

// headlineKey reports which argument toolArgSummary already put on the call
// line, so the detail list does not repeat it. It mirrors toolArgSummary's
// preference order exactly; the two drifting apart shows up as a duplicated
// or a missing argument, both of which are quiet.
func headlineKey(name string, args map[string]any) string {
	for _, k := range toolArgKeys[name] {
		if v, ok := args[k].(string); ok && v != "" {
			return k
		}
	}
	keys := make([]string, 0, len(args))
	for k := range args {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		if v, ok := args[k].(string); ok && v != "" {
			return k
		}
	}
	return ""
}

// toolArgLines renders every argument EXCEPT the headline one, sorted by key.
//
// Compact folds each value onto one line, marking how much was folded away.
// Expanded prints values in full, using the same head/tail window as a tool
// result -- a write's content is as long as its output would be and deserves
// the same budget.
func toolArgLines(name, input string, expanded bool, budget int) []string {
	input = strings.TrimSpace(input)
	if input == "" || input == "{}" || input == "null" {
		return nil
	}
	var args map[string]any
	if err := json.Unmarshal([]byte(input), &args); err != nil || len(args) == 0 {
		return nil
	}
	// The headline argument is on the call line already, so compact omits it
	// here. Expanded must NOT: that line is truncated, and for a
	// single-argument tool like bash it is the only argument there is -- so
	// skipping it in both modes made the full command unreachable from the
	// cockpit entirely, which is the one thing ^O exists to fix.
	skip := headlineKey(name, args)
	if expanded {
		skip = ""
	}

	keys := make([]string, 0, len(args))
	for k := range args {
		if k != skip {
			keys = append(keys, k)
		}
	}
	// Deterministic: ranging a map would reorder the list between frames.
	sort.Strings(keys)

	var out []string
	for _, k := range keys {
		// Sanitize before splitting: an expanded value is drawn one raw line at
		// a time, and a CR or escape in it would reach the terminal verbatim.
		raw := sanitizeControlChars(valueString(args[k]))
		if !expanded {
			out = append(out, k+": "+truncate(collapse(raw), budget)+sizeNote(raw))
			continue
		}
		vlines := strings.Split(strings.TrimRight(raw, "\n"), "\n")
		if len(vlines) == 1 {
			out = append(out, k+": "+raw)
			continue
		}
		out = append(out, k+":")
		head, tail, elided := elide(vlines)
		for _, l := range head {
			out = append(out, "  "+l)
		}
		if elided > 0 {
			out = append(out, "   [omitted "+itoa(int64(elided))+" lines]")
		}
		for _, l := range tail {
			out = append(out, "  "+l)
		}
	}
	return out
}

// valueString renders one JSON value as text. A string is itself; anything
// else is its compact JSON, because a model can put an object or an array
// here and showing "map[]" helps nobody.
func valueString(v any) string {
	if s, ok := v.(string); ok {
		return s
	}
	b, err := json.Marshal(v)
	if err != nil {
		return ""
	}
	return string(b)
}

// sizeNote appends a byte count when a value was folded or clipped, so the
// reader can tell a short argument from a whole file.
func sizeNote(raw string) string {
	if len(raw) <= maxToolArgWidth && !strings.ContainsAny(raw, "\n\r") {
		return ""
	}
	return " (" + itoa(int64(len(raw))) + " B)"
}

// elideRows bounds a block to a row budget, keeping BOTH ends.
func elideRows(rows []string, head, tail int) (h, t []string, elided int) {
	if len(rows) <= head+tail {
		return nil, rows, 0
	}
	return rows[:head], rows[len(rows)-tail:], len(rows) - head - tail
}

// elide splits lines into the head/tail window, sharing the tool result's
// budget so one long argument cannot outweigh the output it produced.
func elide(lines []string) (head, tail []string, elided int) {
	return elideRows(lines, toolResultHeadLines, toolResultTailLines)
}

// thinkHeadRows and thinkTailRows bound a thinking block, in WRAPPED ROWS
// rather than characters.
//
// The old cap was truncate(ThinkText, 120) -- one line, cut mid-sentence,
// which is where the reasoning gets interesting. A row budget bounds the
// screen cost the same way while letting a paragraph be a paragraph, and the
// tail is kept because that is where the model states what it decided.
// ^O lifts the budget entirely.
const (
	thinkHeadRows = 3
	thinkTailRows = 5
)

// toolResultHeadLines and toolResultTailLines bound how much of one tool
// result reaches the pane, showing BOTH ends.
//
// The tail alone was the old rule, on the reasoning that a command's ending
// is where its error is. True, and incomplete: a failing test run's banner and
// its first failure are in the head, and a head-less window makes a 300-line
// result unidentifiable. The elided middle is NOT reachable from the TUI --
// it lives in the event log and nothing surfaces it. That is a known
// limitation, not an oversight.
const (
	toolResultHeadLines = 4
	toolResultTailLines = 12
)

// renderer caches finalized blocks and re-renders the live tail on demand.
// It follows the two-axis design rule (2026-08-12 design §4.2):
//  1. Immutable finalized blocks → cached styled strings
//  2. One live tail block → re-rendered each coalescence tick
type renderer struct {
	md *glamour.TermRenderer
	mu sync.Mutex

	// cached holds rendered lines for blocks[:cachedUpTo], all finalized and
	// therefore immutable. The live tail is re-rendered per call and is never
	// stored here.
	cached        []string
	cachedUpTo    int
	cachedDivider time.Time // last divider in the finalized prefix

	lastFP  string
	liveOut []string

	// width the cache was built at. The viewport's SoftWrap is OFF (it re-wraps
	// every line on every Update AND every View: measured at 10.9ms and 10.6ms
	// on a 6933-line transcript, against 2.4µs and 167µs unwrapped), so the
	// renderer owns wrapping — which also puts the gutter on continuation rows,
	// where soft wrap left them bare.
	width int

	// expandArgs prints tool arguments in full rather than folded. Part of the
	// cache key via paneSig: flipping it must invalidate, or the toggle does
	// nothing visible.
	expandArgs bool

	// expandInjected draws injected messages at full length instead of their
	// first few rows. It is a LEVEL OF DETAIL, not a visibility switch: an
	// injected message is part of the conversation and is always drawn, because
	// a reader who cannot see that the daemon spoke cannot tell why the agent
	// did what it did. Part of the cache key via paneSig for the same reason as
	// expandArgs: flipping it changes how many rows a block renders.
	expandInjected bool

	// timeMode decides which timing rows and stamps are drawn (see
	// timestamps.go). Part of the cache key via paneSig, like the flags above:
	// it adds rows to blocks already cached.
	timeMode timeMode
	// clock replaces time.Now for the timing decoration; nil means the real
	// clock. Tests set it.
	clock func() time.Time

	// images is the shared Kitty thumbnail store, or nil when this renderer
	// must never draw pixels. drawImages and smallIDs are set per render by
	// linesFor, exactly like expandArgs — and like expandArgs they are part of
	// the cache key, so a mode change reaches only panes that rebuild.
	images     *imageStore
	drawImages bool
	smallIDs   bool
}

// proseStyle is glamour's dark style without the document margin and code
// block indent: assistant prose carries no leading columns, so copying it
// yields the text as written.
func proseStyle() glamouransi.StyleConfig {
	st := styles.DarkStyleConfig
	st.Document.Margin = nil
	st.CodeBlock.Margin = nil
	return st
}

func newRenderer() *renderer {
	r, _ := glamour.NewTermRenderer(
		glamour.WithStyles(proseStyle()),
		glamour.WithWordWrap(0), // let terminal wrap
	)
	return &renderer{md: r}
}

var (
	styleUser       = lipgloss.NewStyle().Foreground(lipgloss.Color("6")).Bold(true)                        // cyan
	styleMeta       = lipgloss.NewStyle().Foreground(lipgloss.Color("8"))                                   // grey
	styleTool       = lipgloss.NewStyle().Foreground(lipgloss.Color("3"))                                   // yellow
	styleThink      = lipgloss.NewStyle().Foreground(lipgloss.Color("8")).Italic(true)                      // grey italic
	styleError      = lipgloss.NewStyle().Foreground(lipgloss.Color("1"))                                   // red
	styleGhost      = lipgloss.NewStyle().Foreground(lipgloss.Color("7")).Background(lipgloss.Color("236")) // unacknowledged send
	stylePending    = lipgloss.NewStyle().Foreground(lipgloss.Color("3")).Italic(true)                      // yellow italic
	styleRunning    = lipgloss.NewStyle().Foreground(lipgloss.Color("6"))                                   // cyan
	styleToolResult = lipgloss.NewStyle().Foreground(lipgloss.Color("8"))                                   // grey
	styleToolArg    = lipgloss.NewStyle().Foreground(lipgloss.Color("7"))                                   // arg summary

	// styleResult tags a recorded agent_result verdict — the one block that is
	// the verdict itself rather than commentary. Green, unlike every other
	// gutter colour, so a result is findable in a long transcript at a glance.
	styleResult = lipgloss.NewStyle().Foreground(lipgloss.Color("2")).Bold(true)

	// styleWorking marks the transcript's tail spinner -- the only on-screen
	// cue that an agent is mid-turn during a stretch (composing a reply,
	// compacting) that streams no incremental content to render.
	styleWorking = lipgloss.NewStyle().Foreground(lipgloss.Color("6")).Bold(true) // cyan bold

	// styleAgentName/styleAgentPath give the status line's focused-agent
	// identity emphasis of its own rather than blending into the plain
	// status text beside it -- same cyan family as styleRunning/styleUser,
	// with weight instead of colour telling the name from its path.
	styleAgentName = lipgloss.NewStyle().Foreground(lipgloss.Color("6")).Bold(true)   // cyan bold
	styleAgentPath = lipgloss.NewStyle().Foreground(lipgloss.Color("6")).Italic(true) // cyan italic

	// A failed tool call is the thing you are scrolling to find. It gets a red
	// bar down its ENTIRE height — the call line and every row of output — so
	// it is findable at a glance rather than by reading for a ✗ among the ✓s.
	styleFailBar  = lipgloss.NewStyle().Foreground(lipgloss.Color("9")).Bold(true)
	styleFailText = lipgloss.NewStyle().Foreground(lipgloss.Color("1"))
	styleWarn     = lipgloss.NewStyle().Foreground(lipgloss.Color("3"))
	styleDivider  = lipgloss.NewStyle().Foreground(lipgloss.Color("8")).Render("───")

	// Focus is shown two ways because one was not enough: a reversed badge in
	// the footer, and an accent edge on the pane itself.
	styleFocusBadge = lipgloss.NewStyle().Foreground(lipgloss.Color("0")).
			Background(lipgloss.Color("6")).Bold(true)
	styleFocusEdge = lipgloss.NewStyle().Foreground(lipgloss.Color("6"))

	// The transcript's weights, by GUTTER rather than by background. pi
	// backgrounds its tool calls, which on a working agent is most of the
	// screen. Everything that is not the agent's prose carries a prefix; the
	// prose, the scarce thing, carries none and stands out by that absence.
	styleThinkBar = lipgloss.NewStyle().Foreground(lipgloss.Color("8"))

	// An injected message takes the user message's bar in a DARK grey: the shape
	// says "said to this agent", the weight says "not by your user". Darker than
	// plaintext is the whole point — the bar sits below the conversation's
	// brightness, so the block reads as an aside rather than competing with the
	// turn it interrupted.
	styleInjectedBar = lipgloss.NewStyle().Foreground(lipgloss.Color("8"))
	// The TITLE row carries the kind, and magenta is used nowhere else in the
	// transcript: an injected block is identifiable from its first row without
	// reading a word of it, and it cannot be mistaken for a user message (cyan),
	// prose (default), thinking (grey) or a tool line (yellow). The body is left
	// in ordinary text colour — dimming it made it illegible, and the title is
	// what identifies the block.
	styleInjectedKind = lipgloss.NewStyle().Foreground(lipgloss.Color("5")).Bold(true)
)

// injectedPreviewRows is how much of an injected message is drawn before ^O's last level.
// Three: enough for the one-line notices that are most of them, short enough
// that a pasted report does not bury the turn it interrupted.
const injectedPreviewRows = 3

// renderBlock converts one block into its styled string.
func (r *renderer) renderBlock(b session.Block) string {
	switch b.Kind {
	case session.KindPendingUser:
		return stylePending.Render("⏳ ") + stylePending.Render(sanitizeControlChars(b.Text))
	case session.KindUser:
		// A blank line ABOVE, so a prompt is separated from whatever the agent
		// was doing before it. A solid bar, matching the weight the assistant
		// and error gutters use, rather than a repeated "▸ " per line.
		//
		// Wrapping happens on PLAIN text and styling is applied per finished
		// row, not the other way around: ansi.Wordwrap does not reapply an
		// opening SGR code on a continuation row it creates by breaking a
		// single already-styled span, so styling the whole block first left
		// every wrapped continuation row -- and every logical line but the
		// message's first -- with no colour at all.
		var rows []string
		for _, img := range b.Images {
			if pix := r.imagePixels(styleUser.Render("▌ "), img); pix != nil {
				// As they are: lipgloss would restyle the cells and destroy the id
				// colour the placeholder rows carry.
				rows = append(rows, pix...)
			} else {
				for _, row := range wrapTo("▌ ", imageLine(img), r.width) {
					rows = append(rows, styleUser.Render(row))
				}
			}
		}
		if b.Text != "" || len(b.Images) == 0 {
			for _, line := range strings.Split(sanitizeControlChars(b.Text), "\n") {
				for _, row := range wrapTo("▌ ", line, r.width) {
					rows = append(rows, styleUser.Render(row))
				}
			}
		}
		if b.Provisional && len(rows) > 0 {
			// The send has left the pending overlay for the transcript, but
			// nothing stored has replaced it yet. One muted note on the first
			// row says which of the two rows on screen is which; the text
			// itself is drawn exactly like any other user message.
			rows[0] += styleMeta.Render(" ✓ delivered")
		}
		return "\n" + strings.Join(rows, "\n")
	case session.KindSystem:
		return styleMeta.Render("⚙  ") + styleMeta.Render(sanitizeControlChars(b.Text))
	case session.KindInjected:
		// A message, not a turn: it takes the user message's solid bar so it
		// reads as part of the conversation, in a dark grey rather than the
		// user's cyan — the bar says "this is something that was said to this
		// agent", the weight says "and it was not your user who said it".
		//
		// The KIND gets a row of its own rather than riding inline on the first
		// line of content. Inline, the label was both cramped against the text
		// and the only coloured thing in a paragraph that otherwise read as
		// prose; as a title it identifies the block before a single word of the
		// body is read, and the body can then stay in ordinary text colour
		// instead of being dimmed into illegibility. They are not
		// interchangeable: a daemon restart, a budget breach and a settled
		// subagent all arrive from the same "not you" direction and mean very
		// different things.
		//
		// Collapsed (the default) it shows a few rows of body and counts the
		// rest; the last ^O level shows all of it, one step past the level that
		// opens tool arguments. The title row is never counted or truncated.
		d := decorationFor(b.InjectedKind)
		bar := styleInjectedBar.Render("▌ ")
		pad := styleInjectedBar.Render("▌")
		title := pad
		if d.label != "" {
			title = bar + d.style.Render(d.glyph+" "+d.label)
		}
		body := strings.TrimRight(sanitizeControlChars(b.Text), "\n")
		if body == "" {
			body = "(empty)"
		}
		rows := []string{title}
		for _, line := range strings.Split(body, "\n") {
			rows = append(rows, wrapTo(bar, line, r.width)...)
		}
		// rows[0] is the title; the body is rows[1:].
		if bodyRows := len(rows) - 1; !r.expandInjected && bodyRows > injectedPreviewRows {
			rows = append(rows[:1+injectedPreviewRows],
				bar+styleMeta.Render("[+"+itoa(int64(bodyRows-injectedPreviewRows))+" lines]"))
		}
		// Breathing room below, drawn as the BAR rather than as a blank line:
		// the gutter runs unbroken through the padding, so the block reads as
		// one unit instead of a floating paragraph. A blank row would break the
		// line and let the message dissolve into whatever it landed next to.
		rows = append(rows, pad)
		return strings.Join(rows, "\n") + "\n"
	case session.KindScriptOutput:
		// A script's output IS the transcript's content, not commentary: raw,
		// never markdown (the glamour-joins-paragraphs trap), gutter weight
		// matching tool output. stderr is visually distinct — a `stderr| `
		// prefix in the failure colour, so a run's diagnostics are findable at
		// a glance without a second block stream.
		prefix, text := styleToolResult.Render("│ "), styleToolResult
		if b.Stream == "stderr" {
			prefix = styleFailText.Render("stderr│ ")
			text = styleFailText
		}
		var sb strings.Builder
		lines := strings.Split(strings.TrimRight(sanitizeControlChars(b.Text), "\n"), "\n")
		for _, line := range lines {
			r.writeWrapped(&sb, prefix, text.Render(line))
		}
		return sb.String()
	case session.KindResult:
		return r.renderResult(b)
	case session.KindAssistant:
		return r.renderAssistant(b)
	}
	return ""
}

// renderResult draws a top-level agent's recorded verdict: the same flush-left
// markdown prose an assistant reply gets, under its own tag row so it is never
// mistaken for a turn the model wrote. It is the one block type that says
// "this was the answer" — a live result arrives mid-turn, before the turn's
// own final assistant text, which is why it cannot simply be that text.
func (r *renderer) renderResult(b session.Block) string {
	var sb strings.Builder
	sb.WriteString("\n")
	sb.WriteString(styleResult.Render("✓ result"))
	sb.WriteString("\n")
	text := sanitizeControlChars(b.Text)
	rendered, err := r.md.Render(text)
	if err == nil {
		rendered = strings.TrimSpace(rendered)
		for _, line := range strings.Split(rendered, "\n") {
			r.writeWrapped(&sb, "", line)
		}
	} else {
		r.writeWrapped(&sb, "", text)
	}
	sb.WriteString("\n")
	return sb.String()
}

// renderAssistant renders an assistant turn with thinking, tool calls, and results.
func (r *renderer) renderAssistant(b session.Block) string {
	var sb strings.Builder

	if b.ThinkText != "" {
		gutter := styleThinkBar.Render("┊ ")
		rows := wrapTo(gutter, styleThink.Render("thinking… "+collapse(b.ThinkText)), r.width)
		// elideRows already returns (nil, rows, 0) when the block fits, so the
		// under-budget case needs no branch of its own.
		head, tail, elided := []string(nil), rows, 0
		if !r.expandArgs {
			head, tail, elided = elideRows(rows, thinkHeadRows, thinkTailRows)
		}
		for _, row := range head {
			sb.WriteString(row)
			sb.WriteString("\n")
		}
		if elided > 0 {
			sb.WriteString(gutter + styleMeta.Render(
				" [omitted "+itoa(int64(elided))+" lines]"))
			sb.WriteString("\n")
		}
		for _, row := range tail {
			sb.WriteString(row)
			sb.WriteString("\n")
		}
	}

	for _, tc := range b.ToolCalls {
		budget := argBudget(r.width, tc.Name)
		// The NAME is model-controlled text like any other transcript text; it
		// is sanitized for display while the RAW name stays the lookup key for
		// the argument summaries below.
		name := sanitizeControlChars(tc.Name)
		arg := toolArgSummary(tc.Name, tc.Input, budget)
		if arg != "" {
			arg = " " + arg
		}
		if tc.Running {
			sb.WriteString(styleRunning.Render("  ⚒ "+name) + styleToolArg.Render(arg) +
				styleRunning.Render(" …"))
			sb.WriteString("\n")
			for _, al := range toolArgLines(tc.Name, tc.Input, r.expandArgs, budget) {
				r.writeWrapped(&sb, styleToolResult.Render("    "), styleToolArg.Render(al))
			}
		} else {
			dur := ""
			if tc.DurationMs > 0 {
				dur = styleMeta.Render(" (" + durStr(tc.DurationMs) + ")")
			}
			var prefix string
			if tc.IsError {
				prefix = styleFailBar.Render("  ▌ ") +
					styleFailText.Render("⚒ "+name) + styleToolArg.Render(arg) +
					dur + styleError.Render(" ✗")
			} else if tc.HasResult {
				prefix = styleTool.Render("  ⚒ "+name) + styleToolArg.Render(arg) +
					dur + styleMeta.Render(" ✓")
			} else {
				// Ended, but no result ever arrived — interrupted, or its turn
				// cut short. Claiming ✓ here says the work finished, which is
				// the same false reassurance a swallowed error gave. The glyph
				// alone is the marker: absence of a ✓ is already the signal and
				// does not need words. ⋯ rather than ⊘, which the task box uses
				// for a blocked task.
				prefix = styleTool.Render("  ⚒ "+name) + styleToolArg.Render(arg) +
					dur + styleWarn.Render(" ⋯")
			}
			sb.WriteString(prefix)
			sb.WriteString("\n")
			for _, al := range toolArgLines(tc.Name, tc.Input, r.expandArgs, budget) {
				r.writeWrapped(&sb, styleToolResult.Render("    "), styleToolArg.Render(al))
			}
			if tc.Result != "" || len(tc.Images) > 0 {
				// Tool output is NOT markdown and must never be reflowed as
				// prose. glamour joins consecutive newline-separated lines
				// into one CommonMark paragraph, so "alpha\nbeta\ngamma"
				// rendered as "alpha beta gamma" and a 500-line grep collapsed
				// to a single ~6000-column line. Measured: plain
				// newline-separated input renders to exactly 1 line, while
				// fenced, indented and list input render to 500+.
				//
				// That also made the old tail-only cap inert for exactly the
				// output it was written for — one line is never over the cap —
				// so the cap only ever fired on tool results that happened to
				// look like markdown. Splitting the RAW result fixes both the
				// structure and the cap.
				// Both ends, not just the tail: the head carries a failing test
				// run's banner and its first failure, the tail how it ended.
				// The TAIL, not the head, was the old rule -- pi's
				// truncateToVisualLines does the same (`slice(-max)`), and it is
				// incomplete.
				//
				// sanitizeControlChars runs BEFORE the split, so a \r-refreshed
				// progress bar becomes the separate lines this window caps, and
				// an escape sequence that once drove a tty cannot repaint the
				// frame.
				lines := strings.Split(strings.TrimRight(sanitizeControlChars(tc.Result), "\n"), "\n")
				gutter := styleToolResult.Render("    │ ")
				text := styleToolResult
				if tc.IsError {
					gutter = styleFailBar.Render("  ▌ ") + styleToolResult.Render("│ ")
					text = styleFailText
				}
				if tc.Result != "" {
					head, tail, elided := elide(lines)
					for _, line := range head {
						r.writeWrapped(&sb, gutter, text.Render(line))
					}
					if elided > 0 {
						sb.WriteString(gutter + styleMeta.Render(
							" [omitted "+itoa(int64(elided))+" lines]"))
						sb.WriteString("\n")
					}
					for _, line := range tail {
						r.writeWrapped(&sb, gutter, text.Render(line))
					}
				}
				for _, img := range tc.Images {
					if pix := r.imagePixels(gutter, img); pix != nil {
						for _, row := range pix {
							sb.WriteString(row)
							sb.WriteString("\n")
						}
					} else {
						r.writeWrapped(&sb, gutter, text.Render(imageLine(img)))
					}
				}
			}
		}
	}

	if b.Text != "" || len(b.Images) > 0 {
		// The agent's prose is the one block with NO prefix: every other kind
		// carries a gutter, so its absence is the marker, and a selection copies
		// out as clean text. A blank line above and below separates it from
		// what surrounds it; the bar rows that used to frame it are gone.
		const bar = ""
		sb.WriteString("\n")
		// Prose is sanitized on the way IN — glamour's own styling is added on
		// the way out and must survive; what must not survive is an escape
		// sequence the model quoted out of a tool result.
		if b.Text != "" {
			text := sanitizeControlChars(b.Text)
			rendered, err := r.md.Render(text)
			if err == nil {
				rendered = strings.TrimSpace(rendered)
				for _, line := range strings.Split(rendered, "\n") {
					r.writeWrapped(&sb, bar, line)
				}
			} else {
				// The fallback draws the SAME sanitized text raw: glamour failed,
				// not the sanitizing.
				r.writeWrapped(&sb, bar, text)
			}
		}
		for _, img := range b.Images {
			if pix := r.imagePixels(bar, img); pix != nil {
				for _, row := range pix {
					sb.WriteString(row)
					sb.WriteString("\n")
				}
			} else {
				r.writeWrapped(&sb, bar, imageLine(img))
			}
		}
		sb.WriteString("\n")
	}

	// Only a stop reason worth reading. end_turn is the normal ending and
	// tool_use only repeats what the ⚒ line above already showed — printing
	// them put a "── tool_use" rule under EVERY block of a tool-calling turn,
	// which is most blocks, competing with the content for attention while
	// carrying none.
	// The turn's duration shares that row: it is the same footnote about how
	// the turn ended.
	var footer []string
	if b.Final && interestingStop(b.StopReason) {
		footer = append(footer, sanitizeControlChars(b.StopReason))
	}
	if r.timeMode != timeOff && b.Final && b.TurnDuration > 0 {
		footer = append(footer, turnDurStr(b.TurnDuration))
	}
	if len(footer) > 0 {
		sb.WriteString(styleMeta.Render("  ── " + strings.Join(footer, " · ")))
		sb.WriteString("\n")
	}

	return sb.String()
}

// injectedDecoration is how one kind of injected message is drawn: a glyph that
// appears on every row, a label that names the kind on the first, and the style
// both are rendered in.
type injectedDecoration struct {
	glyph string
	label string
	style lipgloss.Style
}

// decorationFor returns the decoration for one injected message's kind.
//
// The kinds are pkg/inject's, and the split that matters is urgency, not
// authorship: a budget breach, a rate-limit pause and a daemon restart all
// change what the agent can do next, so they are drawn in the warning colour
// rather than the grey the routine traffic uses. An unknown kind — a daemon
// newer than this build — still gets the plain gutter and its own name, so it
// is never mistaken for user text and never disappears.
func decorationFor(kind string) injectedDecoration {
	switch inject.Family(inject.Kind(kind)) {
	case inject.KindJob:
		return injectedDecoration{"▣", "job", styleInjectedKind}
	case inject.KindSubagent:
		return injectedDecoration{"⚑", "subagent", styleInjectedKind}
	case inject.KindHeartbeat:
		return injectedDecoration{"♥", "heartbeat", styleInjectedKind}
	case inject.KindMemory:
		return injectedDecoration{"▤", "memory", styleInjectedKind}
	case inject.KindSchedule:
		return injectedDecoration{"◷", "schedule", styleInjectedKind}
	case inject.KindExecutor:
		return injectedDecoration{"⌁", "executor", styleInjectedKind}
	case inject.KindScript:
		return injectedDecoration{"▶", "script", styleInjectedKind}
	case inject.KindNotification:
		return injectedDecoration{"✉", "notification", styleInjectedKind}
	case inject.KindDaemonRestart:
		return injectedDecoration{"⟳", "daemon restart", styleWarn}
	case inject.KindRateLimit:
		return injectedDecoration{"⏸", "rate limit", styleWarn}
	case inject.KindBudget:
		return injectedDecoration{"⊘", "budget", styleWarn}
	case inject.KindUndelivered:
		return injectedDecoration{"↩", "interrupted messages", styleWarn}
	case inject.KindContext:
		return injectedDecoration{"↳", "context", styleInjectedKind}
	case inject.KindPins, inject.KindHandover, inject.KindCompacted:
		return injectedDecoration{"↳", inject.Label(inject.Kind(kind)), styleInjectedKind}
	case inject.KindContextUsage:
		return injectedDecoration{"↳", inject.Label(inject.KindContextUsage), styleWarn}
	case inject.KindClaudeReminder:
		return injectedDecoration{"↳", "harness reminder", styleInjectedKind}
	case inject.KindClock:
		return injectedDecoration{"⏱", "clock", styleInjectedKind}
	}
	// An empty kind is an injected block whose wrapper named none (a claude
	// <system-reminder> from an older daemon, or a system-role row): no label,
	// rather than a dangling separator. A kind this build does not know keeps
	// its own name, so it is never mistaken for user text.
	if kind == "" {
		return injectedDecoration{"↳", "", styleInjectedKind}
	}
	return injectedDecoration{"↳", inject.Label(inject.Kind(kind)), styleInjectedKind}
}

// Lines renders the transcript as display lines: cached output for the
// finalized prefix, freshly rendered output for the live tail.
//
// Before this, every finalized block was re-rendered through glamour on every
// tick (250ms), and then all but the visible tail was discarded. Cost grew
// linearly with conversation length for output nobody saw. Returning LINES
// rather than one string is what lets viewport.SetContentLines take it
// directly, and makes a future prepend's YOffset shift exactly len(prepended).
func (r *renderer) Lines(blocks []session.Block, finalized, width int) []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.setWidth(width)

	if finalized < 0 {
		finalized = 0
	}
	if finalized > len(blocks) {
		finalized = len(blocks)
	}

	// Finalized moving backwards means this is a different transcript, not a
	// shorter one. Appending to the old cache would splice two together.
	if finalized < r.cachedUpTo {
		r.cached = nil
		r.cachedUpTo = 0
		r.lastFP = ""
		r.liveOut = nil
	}
	if r.cachedUpTo == 0 {
		r.cachedDivider = time.Time{}
	}
	prefixChanged := r.cachedUpTo != finalized
	for i := r.cachedUpTo; i < finalized; i++ {
		r.cached = append(r.cached, r.drawBlock(blocks[i], &r.cachedDivider)...)
	}
	r.cachedUpTo = finalized

	// Live tail: recompute when its fingerprint changed, when nothing is
	// cached, and when the tail is empty (so the cache empties rather than
	// stranding the last streaming fragment below finalized content).
	fp := session.LiveFingerprint(blocks, finalized)
	if prefixChanged || fp != r.lastFP || r.liveOut == nil || finalized >= len(blocks) {
		r.lastFP = fp
		lastDivider := r.cachedDivider
		var tail []string
		for i := finalized; i < len(blocks); i++ {
			tail = append(tail, r.drawBlock(blocks[i], &lastDivider)...)
		}
		r.liveOut = tail
	}

	// No blocks, no lines. An empty transcript is not a connection state and
	// this function cannot tell the difference anyway -- the shell knows
	// whether a stream is open and renders the empty case itself.
	if len(r.cached) == 0 && len(r.liveOut) == 0 {
		return nil
	}
	out := make([]string, 0, len(r.cached)+len(r.liveOut))
	out = append(out, r.cached...)
	out = append(out, r.liveOut...)
	return out
}

// setWidth adopts width, discarding a cache wrapped to the old one. Every
// cached line was folded to the previous width, so a resize invalidates the
// lot; it is one reset per resize rather than one per frame because width only
// changes on a terminal resize.
func (r *renderer) setWidth(width int) {
	if width == r.width {
		return
	}
	r.width = width
	r.cached, r.cachedUpTo, r.lastFP, r.liveOut = nil, 0, "", nil
}

// interestingStop reports whether a stop reason tells the reader something.
// The unusual endings — a truncated answer, a refusal, an error — all do.
func interestingStop(reason string) bool {
	switch reason {
	case "", "end_turn", "tool_use", "stop":
		return false
	}
	return true
}

// wrapTo folds one already-styled line to width, repeating prefix on every
// continuation row so a gutter survives wrapping. prefix is measured on its
// PLAIN width — it carries ANSI colour and counting the escapes would eat the
// text budget.
func wrapTo(prefix, text string, width int) []string {
	indent := ansi.StringWidth(ansi.Strip(prefix))
	avail := width - indent
	if avail < 8 {
		avail = 8
	}
	rows := foldToWidth(text, avail)
	out := make([]string, 0, len(rows))
	for _, row := range rows {
		out = append(out, prefix+row)
	}
	return out
}

// foldToWidth word-wraps text to at most avail cells per row.
//
// Two library behaviours have to be undone here, and both showed up as
// "mid-request." rendering as three rows: "mid", "-", "request.".
//
//   - ansi.Wordwrap can return a row ONE cell over the limit when the row ends
//     on a breakpoint character — it appends the hyphen after deciding the line
//     fits. That trailing character belongs to the word that follows, so it is
//     moved onto the next row rather than left hanging.
//   - ansi.Hardwrap, applied afterwards to catch an unbreakable word, then
//     stranded that lone hyphen on a row of its own.
//
// So: word-wrap, repair the one-over rows, and only then hard-split whatever
// is still too wide (a URL or a path, which has no breakpoint to fold at).
func foldToWidth(text string, avail int) []string {
	rows := strings.Split(strings.TrimRight(ansi.Wordwrap(text, avail, " -"), "\n"), "\n")
	for i := 0; i < len(rows); i++ {
		if ansi.StringWidth(rows[i]) <= avail {
			continue
		}
		// The row went over because it ends on a hyphen Wordwrap appended
		// after deciding the line fit. The whole hyphenated word belongs on
		// the next row, not just its final character: moving one character
		// gives "mid" / "-request.", which is as wrong as the stranded hyphen
		// it replaced. No separator is inserted — the two halves are one word.
		if strings.HasSuffix(rows[i], "-") {
			if cut := strings.LastIndexByte(rows[i], ' '); cut > 0 {
				tail := rows[i][cut+1:]
				rows[i] = rows[i][:cut]
				if i+1 < len(rows) {
					rows[i+1] = tail + rows[i+1]
				} else {
					rows = append(rows, tail)
				}
				continue
			}
		}
		// No hyphen to fold at: move one character so the row fits and let the
		// hard-split pass below deal with anything still too wide.
		r := []rune(rows[i])
		if len(r) == 0 {
			continue
		}
		last := r[len(r)-1]
		rows[i] = string(r[:len(r)-1])
		if i+1 < len(rows) {
			rows[i+1] = string(last) + rows[i+1]
			continue
		}
		rows = append(rows, string(last))
	}
	out := make([]string, 0, len(rows))
	for _, row := range rows {
		if ansi.StringWidth(row) <= avail {
			out = append(out, row)
			continue
		}
		out = append(out, strings.Split(ansi.Hardwrap(row, avail, true), "\n")...)
	}
	return out
}

// writeWrapped is wrapTo straight into the builder.
func (r *renderer) writeWrapped(sb *strings.Builder, prefix, text string) {
	for _, row := range wrapTo(prefix, text, r.width) {
		sb.WriteString(row)
		sb.WriteString("\n")
	}
}

// blockLines splits one rendered block into display lines, dropping the
// trailing empty element a block's final newline produces. Only that one
// terminator goes: a block that ends in a blank line (assistant prose) keeps
// it as its bottom margin.
func blockLines(s string) []string {
	if strings.Trim(s, "\n") == "" {
		return nil
	}
	return strings.Split(strings.TrimSuffix(s, "\n"), "\n")
}

func durStr(ms int64) string {
	if ms < 1000 {
		return itoa(ms) + "ms"
	}
	return itoa(ms/1000) + "." + itoa((ms%1000)/100) + "s"
}

func itoa(n int64) string {
	if n == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	neg := n < 0
	if neg {
		n = -n
	}
	for n > 0 {
		i--
		buf[i] = byte(n%10) + '0'
		n /= 10
	}
	if neg {
		i--
		buf[i] = '-'
	}
	return string(buf[i:])
}

// truncate shortens s to at most n runes, appending an ellipsis when it cuts.
//
// Runes, not bytes: this is called on model-produced thinking text, and the
// old s[:n-3] split multibyte characters and rendered mojibake on a line that
// is always on screen. Not ansi.Truncate — this text carries no escapes, and a
// rune budget is what the caller means.
func truncate(s string, n int) string {
	if n <= 0 {
		return ""
	}
	r := []rune(s)
	if len(r) <= n {
		return s
	}
	if n == 1 {
		return "…"
	}
	return string(r[:n-1]) + "…"
}
