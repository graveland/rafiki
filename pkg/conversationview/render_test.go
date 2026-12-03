// SPDX-License-Identifier: Apache-2.0

package conversationview

import (
	"bytes"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	"go.graveland.dev/rafiki/pkg/clientstate"
	"go.graveland.dev/rafiki/pkg/insightstypes"

	"github.com/multigres/testkit/assert"
)

// The renderers read client state (display currency) directly, so the whole
// package runs with XDG_STATE_HOME pointed at a temp dir: a developer's real
// client-state.json must not decide what these tests assert.
func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "conversationview-state")
	if err != nil {
		panic(err)
	}
	os.Setenv("XDG_STATE_HOME", dir)
	code := m.Run()
	os.RemoveAll(dir)
	os.Exit(code)
}

func sampleRenderStats() *insightstypes.Stats {
	return &insightstypes.Stats{
		Volume:   insightstypes.VolumeStats{Conversations: 3, Turns: 17},
		Adoption: insightstypes.AdoptionStats{PerOwner: []insightstypes.OwnerCount{{Owner: "alice", Conversations: 2, Turns: 11}}},
		Tokens:   insightstypes.TokenStats{InputTokens: 1000, OutputTokens: 200, CacheReadTokens: 3000, CacheCreationTokens: 500, CacheHitRatio: 0.75},
		Cost: []insightstypes.CostRow{
			{Model: "claude-sonnet-5", Turns: 12, InputTokens: 800, CostUSD: 0.042},
			{Model: "claude-haiku-4-5", Turns: 5, InputTokens: 200},
		},
		ByPath: map[string]insightstypes.TokenStats{
			"proxy": {InputTokens: 700, OutputTokens: 140, CacheReadTokens: 2400, CacheHitRatio: 0.77},
		},
	}
}

func sampleRenderSearch() []insightstypes.ConversationSummary {
	return []insightstypes.ConversationSummary{{
		ID: "conv-abc", Owner: "alice", Persona: "reviewer", Source: "cli", Model: "claude-sonnet-5",
		Status: "completed", DrivenBy: "client", CreatedAt: time.Unix(1716000000, 0),
		Turns: 7, InputTokens: 900, OutputTokens: 120, CacheReadTokens: 2400,
		CacheHitRatio: 0.727, TotalCostUSD: 0.042,
		FirstMessage: "why do the stats disagree",
	}}
}

// The migration onto pkg/table pins the one shared style: single-line
// borders. Rounded runes (go-pretty's StyleRounded) must be gone from every
// table, and no color is requested, so no ANSI escapes either.
func TestRenderTablesUseSingleLineBorders(t *testing.T) {
	c := assert.NewCollecting(t)
	for name, out := range map[string]string{
		"stats":  renderToString(t, func(w *bytes.Buffer) { _ = RenderStats(w, sampleRenderStats()) }),
		"search": renderToString(t, func(w *bytes.Buffer) { _ = RenderSearch(w, sampleRenderSearch()) }),
	} {
		c.False(!strings.Contains(out, "┌") || !strings.Contains(out, "│") || !strings.Contains(out, "└"), "%s: expected single-line borders, got:\n%s", name, out)
		for _, rounded := range []string{"╭", "╮", "╰", "╯"} {
			c.NotStrContains(out, rounded, "%s: rounded border rune %q survived the migration:\n", name, rounded)
		}
		c.False(strings.ContainsRune(out, '\x1b'), "%s: no color is requested, so no ANSI escapes expected:\n%q", name, out)
	}
}

// Cell strings are computed exactly as before the migration; only the
// renderer underneath changed.
func TestRenderStatsKeepsContentAndStructure(t *testing.T) {
	c := assert.NewCollecting(t)
	out := renderToString(t, func(w *bytes.Buffer) { _ = RenderStats(w, sampleRenderStats()) })
	for _, want := range []string{
		"Conversations: 3", "Owners", "alice", "1.0K", "75.0%", "Tokens",
		"Cost by model", "claude-sonnet-5", "claude-haiku-4-5", "TOTAL", "$0.04",
		"Reliability", "Latency", "Prefix cache",
	} {
		c.StrContains(out, want, "stats output missing")
	}
	// Section titles sit on their own line above each table, and the TOTAL
	// row closes the cost table (pkg/table has no footer row).
	for _, line := range []string{"Owners", "Tokens", "Cost by model"} {
		c.True(hasOwnLine(out, line), "expected %q as a standalone title line:\n%s", line, out)
	}
	var totalRow bool
	for _, line := range strings.Split(out, "\n") {
		if strings.HasPrefix(strings.Trim(line, "│ "), "TOTAL") && strings.Contains(line, "$0.04") {
			totalRow = true
		}
	}
	c.True(totalRow, "expected a TOTAL row carrying the summed cost:\n%s", out)
}

func TestRenderSearchKeepsContentAndStructure(t *testing.T) {
	c := assert.NewCollecting(t)
	rows := sampleRenderSearch()
	out := renderToString(t, func(w *bytes.Buffer) { _ = RenderSearch(w, rows) })
	for _, want := range []string{
		"Conversations (1)", "conv-abc", "alice", "reviewer", "claude-sonnet-5",
		"900", "72.7%", "why do the stats disagree",
	} {
		c.StrContains(out, want, "search output missing")
	}
	c.True(hasOwnLine(out, "Conversations (1)"), "expected the count line standalone above the table:\n%s", out)
	col := tableColumnIndex(t, out, "CREATED AT")
	c.Eq(rows[0].CreatedAt.Local().Format("2006-01-02 15:04"), tableCells(t, out, rows[0].ID)[col], "CREATED AT cell")
}

func TestRenderSearchConvertsCreatedAtToLocalTime(t *testing.T) {
	// Keep this top-level test serial: time.Local is process-wide. Use a
	// fixed offset so this doesn't depend on TZ or installed zoneinfo.
	original := time.Local
	t.Cleanup(func() { time.Local = original })
	time.Local = time.FixedZone("test UTC-06", -6*60*60)

	rows := sampleRenderSearch()
	rows[0].CreatedAt = time.Date(2024, time.May, 18, 2, 40, 0, 0, time.UTC)
	out := renderToString(t, func(w *bytes.Buffer) { _ = RenderSearch(w, rows) })
	col := tableColumnIndex(t, out, "CREATED AT")
	assert.NewAborting(t).Eq("2024-05-17 20:40", tableCells(t, out, rows[0].ID)[col], "localized CREATED AT cell")
}

// A finished conversation shows its closed time in the CLOSED column; an open
// one shows the dash placeholder (never a zero time).
func TestSearchTableShowsClosedColumn(t *testing.T) {
	c := assert.NewCollecting(t)
	closed := time.Unix(1716003600, 0)
	rows := []insightstypes.ConversationSummary{
		{ID: "c-closed", Status: "completed", CreatedAt: time.Unix(1716000000, 0), ClosedAt: &closed},
		{ID: "c-open", Status: "running", CreatedAt: time.Unix(1716000000, 0)},
	}
	out := renderToString(t, func(w *bytes.Buffer) { _ = RenderSearch(w, rows) })

	col := tableColumnIndex(t, out, "CLOSED")
	c.Eq(closed.Local().Format("2006-01-02 15:04"), tableCells(t, out, "c-closed")[col],
		"closed row's CLOSED cell")
	c.Eq("-", tableCells(t, out, "c-open")[col], "open row's CLOSED cell")
}

// The JSON arm carries closed_at only for the finished conversation: omitempty
// keeps an open row from growing a zero timestamp.
func TestSearchJSONOmitsClosedAtWhenOpen(t *testing.T) {
	c := assert.NewCollecting(t)
	closed := time.Unix(1716003600, 0)
	rows := []insightstypes.ConversationSummary{
		{ID: "c-closed", CreatedAt: time.Unix(1716000000, 0), ClosedAt: &closed},
		{ID: "c-open", CreatedAt: time.Unix(1716000000, 0)},
	}
	var b bytes.Buffer
	c.Require().NoError(RenderJSON(&b, rows, true))

	var back []map[string]any
	c.Require().NoError(json.Unmarshal(b.Bytes(), &back), "not valid JSON:\n%s", b.String())
	c.Require().Len(back, 2, "rows")
	_, closedHas := back[0]["closed_at"]
	c.True(closedHas, "the closed row must carry closed_at")
	_, openHas := back[1]["closed_at"]
	c.False(openHas, "an open row must omit closed_at, got %v", back[1]["closed_at"])
}

// tableColumnIndex returns the index of the column whose header equals header.
func tableColumnIndex(t *testing.T, out, header string) int {
	t.Helper()
	for _, line := range strings.Split(out, "\n") {
		cells := splitTableCells(line)
		for i, cell := range cells {
			if cell == header {
				return i
			}
		}
	}
	t.Fatalf("no column %q in:\n%s", header, out)
	return -1
}

// tableCells splits the data row containing id into its trimmed cells.
func tableCells(t *testing.T, out, id string) []string {
	t.Helper()
	for _, line := range strings.Split(out, "\n") {
		if strings.Contains(line, id) {
			return splitTableCells(line)
		}
	}
	t.Fatalf("no row containing %q in:\n%s", id, out)
	return nil
}

// splitTableCells splits a rendered table line on the column separator and
// trims the empty fragments outside the bordered cells.
func splitTableCells(line string) []string {
	cells := strings.Split(line, "│")
	if len(cells) > 0 && strings.TrimSpace(cells[0]) == "" {
		cells = cells[1:]
	}
	if len(cells) > 0 && strings.TrimSpace(cells[len(cells)-1]) == "" {
		cells = cells[:len(cells)-1]
	}
	for i := range cells {
		cells[i] = strings.TrimSpace(cells[i])
	}
	return cells
}

func TestRenderEmptyInputsUnchanged(t *testing.T) {
	c := assert.NewCollecting(t)
	var b bytes.Buffer
	c.Require().NoError(RenderStats(&b, &insightstypes.Stats{}))
	c.StrContains(b.String(), "no captured turns", "empty stats should say so, got")
	b.Reset()
	c.Require().NoError(RenderSearch(&b, nil))
	c.StrContains(b.String(), "no conversations found", "empty search should say so, got")
}

// The scoped currency preference must reach cost cells: save one with a
// distinctive rate, render, and restore the unset state.
func TestRenderSearchFormatsCostInScopedCurrency(t *testing.T) {
	clientstate.SaveScoped(clientstate.Scope{}, clientstate.State{
		Currency: &clientstate.Currency{Code: "CAD", Rate: 2},
	})
	defer clientstate.SaveScoped(clientstate.Scope{}, clientstate.State{})

	out := renderToString(t, func(w *bytes.Buffer) { _ = RenderSearch(w, sampleRenderSearch()) })
	assert.NewCollecting(t).StrContains(out, "$0.08 CAD", "expected CAD-converted cost cell, got:\n")
}

func renderToString(t *testing.T, f func(*bytes.Buffer)) string {
	t.Helper()
	var b bytes.Buffer
	f(&b)
	return b.String()
}

func hasOwnLine(out, line string) bool {
	for _, l := range strings.Split(out, "\n") {
		if strings.TrimSpace(l) == line {
			return true
		}
	}
	return false
}
