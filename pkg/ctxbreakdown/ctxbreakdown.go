// SPDX-License-Identifier: Apache-2.0

// Package ctxbreakdown measures what fills one model request: the overhead a
// request carries before any conversation (tool schemas, the system prompt,
// injected reminders) and the conversation itself. Sizes are bytes and token
// counts are estimates that add up to the provider's reported prompt size.
//
// The package is pure: no database, no network and no logging.
package ctxbreakdown

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"sort"
	"strings"

	"go.graveland.dev/rafiki/pkg/calltool"
	"go.graveland.dev/rafiki/pkg/conv"
	"go.graveland.dev/rafiki/pkg/harness"
	"go.graveland.dev/rafiki/pkg/inject"
	"go.graveland.dev/rafiki/pkg/msg"
)

// Item is one named part of a group: a tool, a skill or an instruction file.
type Item struct {
	Name   string `json:"name"`
	Count  int    `json:"count"`
	Bytes  int64  `json:"bytes"`
	Tokens int64  `json:"tokens"`
}

// Group is one kind of content in a request.
type Group struct {
	Section string `json:"section"` // "overhead" or "conversation"
	Kind    string `json:"kind"`
	Name    string `json:"name,omitempty"`
	Count   int    `json:"count"`
	Bytes   int64  `json:"bytes"`
	Tokens  int64  `json:"tokens"`
	Items   []Item `json:"items,omitempty"`
}

// Largest is one of the largest single conversation blocks.
type Largest struct {
	Ordinal int
	Label   string
	Bytes   int64
	Tokens  int64
}

// Report is a breakdown of one request.
type Report struct {
	PromptTokens   int64
	OverheadTokens int64
	OverheadBytes  int64
	Loading        bool
	Groups         []Group
	Largest        []Largest
}

const (
	sectionOverhead     = "overhead"
	sectionConversation = "conversation"
	kindImages          = "images"
	imageTokens         = int64(1600)
	maxLargest          = 10
	loadingAssistantMin = 3
)

var (
	skillsItemPattern       = regexp.MustCompile(`(?m)^- (\S+)(?: \([^)\n]*\))?(?::\s|$)`)
	instructionsItemPattern = regexp.MustCompile(`(?m)^Contents of (/[^\n]*?) \(`)
)

// Measure breaks one request into its overhead and conversation groups.
//
// envelope is the request JSON without messages, path is the messages sent in
// order, and promptTokens is what the provider reported, or 0 when unknown. A
// prompt total of 0 (or less) estimates tokens as bytes/4, with one image
// counted as 1600.
func Measure(envelope []byte, path []*conv.Node, promptTokens int64) (*Report, error) {
	trimmed := bytes.TrimSpace(envelope)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return nil, errors.New("ctxbreakdown: envelope is not a JSON object")
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(trimmed, &fields); err != nil {
		return nil, fmt.Errorf("ctxbreakdown: decode envelope: %w", err)
	}

	m := &measurer{
		table:     &groupTable{groups: map[groupKey]*groupAcc{}},
		toolNames: map[string]string{},
	}
	m.system(fields["system"])
	m.tools(fields["tools"])
	m.scan(path)
	return m.report(promptTokens), nil
}

type groupKey struct {
	section string
	kind    string
	name    string
}

type itemAcc struct {
	name  string
	count int
	bytes int64
}

type groupAcc struct {
	key     groupKey
	entries int
	bytes   int64
	items   map[string]*itemAcc
}

type groupTable struct {
	groups map[groupKey]*groupAcc
}

func (t *groupTable) add(section, kind, name string, n int64) *groupAcc {
	key := groupKey{section: section, kind: kind, name: name}
	g := t.groups[key]
	if g == nil {
		g = &groupAcc{key: key, items: map[string]*itemAcc{}}
		t.groups[key] = g
	}
	g.entries++
	g.bytes += n
	return g
}

func (g *groupAcc) addItem(name string, n int64) {
	it := g.items[name]
	if it == nil {
		it = &itemAcc{name: name}
		g.items[name] = it
	}
	it.count++
	it.bytes += n
}

type largestRaw struct {
	ordinal int
	label   string
	bytes   int64
	key     groupKey
}

type measurer struct {
	table      *groupTable
	largest    []largestRaw
	toolNames  map[string]string
	assistant  int
	seenAssist bool
}

// system adds the system prompt blocks. The value is a string, an array of
// strings, or an array of objects carrying a text string.
func (m *measurer) system(raw json.RawMessage) {
	for _, block := range systemBlocks(raw) {
		if block == "" {
			continue
		}
		m.table.add(sectionOverhead, "system", "", int64(len(block)))
	}
}

func systemBlocks(raw json.RawMessage) []string {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil
	}
	if trimmed[0] == '"' {
		var s string
		if json.Unmarshal(trimmed, &s) == nil {
			return []string{s}
		}
		return nil
	}
	var arr []json.RawMessage
	if json.Unmarshal(trimmed, &arr) != nil {
		return nil
	}
	out := make([]string, 0, len(arr))
	for _, el := range arr {
		el = bytes.TrimSpace(el)
		if len(el) == 0 {
			continue
		}
		if el[0] == '"' {
			var s string
			if json.Unmarshal(el, &s) == nil {
				out = append(out, s)
			}
			continue
		}
		var obj struct {
			Text *string `json:"text"`
		}
		if json.Unmarshal(el, &obj) == nil && obj.Text != nil {
			out = append(out, *obj.Text)
		}
	}
	return out
}

// tools adds one group per MCP server, with every other tool in "built-in".
// Each tool's size is the length of its compact JSON.
func (m *measurer) tools(raw json.RawMessage) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '[' {
		return
	}
	var defs []json.RawMessage
	if json.Unmarshal(trimmed, &defs) != nil {
		return
	}
	for _, def := range defs {
		server, item := toolGroup(toolName(def))
		n := compactLen(def)
		g := m.table.add(sectionOverhead, "tools", server, n)
		g.addItem(item, n)
	}
}

// toolGroup names the group a tool is counted under: its MCP server, read from
// an mcp__<server>__<item> name, or the built-in tools. The item is its name
// within that group.
func toolGroup(name string) (server, item string) {
	server, item = "built-in", name
	if rest, ok := strings.CutPrefix(name, "mcp__"); ok {
		if i := strings.Index(rest, "__"); i >= 0 {
			server, item = rest[:i], rest[i+2:]
		}
	}
	return server, item
}

func toolName(raw json.RawMessage) string {
	var obj map[string]json.RawMessage
	if json.Unmarshal(raw, &obj) != nil {
		return ""
	}
	for _, key := range []string{"name", "Name"} {
		v, ok := obj[key]
		if !ok {
			continue
		}
		var s string
		if json.Unmarshal(v, &s) == nil {
			return s
		}
	}
	return ""
}

func compactLen(raw json.RawMessage) int64 {
	var buf bytes.Buffer
	if err := json.Compact(&buf, raw); err != nil {
		return int64(len(raw))
	}
	return int64(buf.Len())
}

func (m *measurer) scan(path []*conv.Node) {
	for _, node := range path {
		if node == nil || conv.IsClearBoundary(node) {
			continue
		}
		marked := harness.For(node.Origin).Mark(node.Msg)
		isAssistant := marked.Role == msg.Assistant
		if isAssistant {
			m.assistant++
		}
		beforeAssistant := !m.seenAssist
		for _, b := range marked.Content {
			m.block(node, marked.Role, b, beforeAssistant)
		}
		if isAssistant {
			m.seenAssist = true
		}
	}
}

func (m *measurer) block(node *conv.Node, role msg.Role, b msg.Block, beforeAssistant bool) {
	switch v := b.(type) {
	case msg.Text:
		m.text(node, role, v, beforeAssistant)
	case *msg.Text:
		if v != nil {
			m.text(node, role, *v, beforeAssistant)
		}
	case msg.Thinking:
		m.thinking(node, v.Text)
	case *msg.Thinking:
		if v != nil {
			m.thinking(node, v.Text)
		}
	case msg.ToolUse:
		m.toolUse(node, v)
	case *msg.ToolUse:
		if v != nil {
			m.toolUse(node, *v)
		}
	case msg.ToolResult:
		m.toolResult(node, v)
	case *msg.ToolResult:
		if v != nil {
			m.toolResult(node, *v)
		}
	case msg.Image:
		m.image()
	case *msg.Image:
		if v != nil {
			m.image()
		}
	case msg.Opaque:
		m.opaque(node, v.Raw)
	case *msg.Opaque:
		if v != nil {
			m.opaque(node, v.Raw)
		}
	}
}

func (m *measurer) text(node *conv.Node, role msg.Role, t msg.Text, beforeAssistant bool) {
	if t.Text == "" {
		return
	}
	if role == msg.System {
		m.notice(node, int64(len(t.Text)))
		return
	}
	if role == msg.User && node.Kind == conv.KindCompactionSummary && !t.Injected {
		m.summary(node, int64(len(t.Text)))
		return
	}
	if t.Injected {
		switch inject.Kind(t.InjectedKind) {
		case inject.KindCompactionSummary:
			m.summary(node, int64(len(t.Text)))
			return
		case inject.KindClaudeReminder:
			if role == msg.User && beforeAssistant {
				m.injected(node, t)
				return
			}
		case inject.KindTools:
			m.toolNotice(node, t)
			return
		}
		m.notice(node, int64(len(t.Text)))
		return
	}
	switch role {
	case msg.User:
		m.conversation(node, "user", "user", int64(len(t.Text)))
	case msg.Assistant:
		m.conversation(node, "agent", "agent", int64(len(t.Text)))
	}
}

// toolNotice counts an operator's change of the agent's tools. The definitions
// it announces are the size of tool definitions, not conversation text: each
// one joins the tools group of the server its name belongs to, exactly as a
// definition in the request's tool list does, and only the rest of the
// message stays injected text. No byte is counted twice.
func (m *measurer) toolNotice(node *conv.Node, t msg.Text) {
	body := harness.For(node.Origin).Unwrap(t)
	var defs int64
	for _, d := range calltool.ParseAdded(body) {
		n := defBytes(d)
		server, item := toolGroup(d.Name)
		g := m.table.add(sectionOverhead, "tools", server, n)
		g.addItem(item, n)
		defs += n
	}
	if rest := int64(len(t.Text)) - defs; rest > 0 {
		m.notice(node, rest)
	}
}

// defBytes is the size of a definition as the notice carries it: the compact
// JSON line calltool.Render wrote.
func defBytes(d calltool.Def) int64 {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(d); err != nil {
		return 0
	}
	return int64(buf.Len() - 1) // Encode ends its line with a newline
}

func (m *measurer) injected(node *conv.Node, t msg.Text) {
	body := harness.For(node.Origin).Unwrap(t)
	kind := injectedKind(body)
	g := m.table.add(sectionOverhead, kind, "", int64(len(t.Text)))
	switch kind {
	case "skills":
		m.parseItems(g, body, skillsItemPattern)
	case "instructions":
		m.parseItems(g, body, instructionsItemPattern)
	}
}

func injectedKind(body string) string {
	switch {
	case strings.HasPrefix(body, "The following skills are available"):
		return "skills"
	case strings.HasPrefix(body, "Codebase and user instructions are shown below"):
		return "instructions"
	case strings.HasPrefix(body, "Available agent types"):
		return "agent-types"
	case strings.HasPrefix(body, "# MCP Server Instructions"):
		return "mcp-instructions"
	case strings.HasPrefix(body, "SessionStart hook"):
		return "hooks"
	default:
		return "other"
	}
}

// parseItems adds one item per regex match. An item runs from its match to the
// next match or the end of the body.
func (m *measurer) parseItems(g *groupAcc, body string, pattern *regexp.Regexp) {
	matches := pattern.FindAllStringSubmatchIndex(body, -1)
	for i, loc := range matches {
		name := body[loc[2]:loc[3]]
		start := loc[0]
		end := len(body)
		if i+1 < len(matches) {
			end = matches[i+1][0]
		}
		if end < start {
			end = start
		}
		g.addItem(name, int64(end-start))
	}
}

func (m *measurer) thinking(node *conv.Node, text string) {
	if text == "" {
		return
	}
	m.conversation(node, "thinking", "thinking", int64(len(text)))
}

func (m *measurer) toolUse(node *conv.Node, t msg.ToolUse) {
	// A tool added after spawn is called through call_tool. The call and its
	// result are counted under the tool the call names, so an added server's
	// share of the conversation is not hidden under call_tool.
	name, input, _ := calltool.Unwrap(t.Name, t.Input)
	n := int64(len(name) + len(input))
	g := m.table.add(sectionConversation, "tool-calls", "", n)
	g.addItem(name, n)
	m.largest = append(m.largest, largestRaw{
		ordinal: node.Ordinal,
		label:   name,
		bytes:   n,
		key:     groupKey{section: sectionConversation, kind: "tool-calls"},
	})
	if t.ID != "" {
		m.toolNames[t.ID] = name
	}
}

func (m *measurer) toolResult(node *conv.Node, t msg.ToolResult) {
	name, ok := m.toolNames[t.ToolUseID]
	if !ok {
		name = "unknown"
	}
	var size int64
	for _, b := range t.Content {
		switch v := b.(type) {
		case msg.Image:
			m.image()
		case *msg.Image:
			if v != nil {
				m.image()
			}
		default:
			size += toolResultBlockSize(b)
		}
	}
	g := m.table.add(sectionConversation, "tool-results", "", size)
	g.addItem(name, size)
	m.largest = append(m.largest, largestRaw{
		ordinal: node.Ordinal,
		label:   name,
		bytes:   size,
		key:     groupKey{section: sectionConversation, kind: "tool-results"},
	})
}

// toolResultBlockSize measures one block nested in a tool result. Images are
// counted as images by toolResult and contribute no bytes; every other block
// type contributes its measurable text or raw size so unrecognised content
// (a document or tool_reference decoded as Opaque) is reported, never dropped.
func toolResultBlockSize(b msg.Block) int64 {
	switch v := b.(type) {
	case msg.Text:
		return int64(len(v.Text))
	case *msg.Text:
		if v != nil {
			return int64(len(v.Text))
		}
	case msg.Opaque:
		return int64(len(v.Raw))
	case *msg.Opaque:
		if v != nil {
			return int64(len(v.Raw))
		}
	case msg.Thinking:
		return int64(len(v.Text))
	case *msg.Thinking:
		if v != nil {
			return int64(len(v.Text))
		}
	case msg.ToolUse:
		return int64(len(v.Name) + len(v.Input))
	case *msg.ToolUse:
		if v != nil {
			return int64(len(v.Name) + len(v.Input))
		}
	case msg.ToolResult:
		return toolResultContentSize(v.Content)
	case *msg.ToolResult:
		if v != nil {
			return toolResultContentSize(v.Content)
		}
	}
	return 0
}

// toolResultContentSize sums toolResultBlockSize over a nested block list.
func toolResultContentSize(blocks []msg.Block) int64 {
	var size int64
	for _, b := range blocks {
		size += toolResultBlockSize(b)
	}
	return size
}

func (m *measurer) image() {
	m.table.add(sectionConversation, kindImages, "", 0)
}

func (m *measurer) opaque(node *conv.Node, raw []byte) {
	if len(raw) == 0 {
		return
	}
	m.conversation(node, "other", "other", int64(len(raw)))
}

func (m *measurer) summary(node *conv.Node, n int64) {
	m.conversation(node, "summary", "summary", n)
}

func (m *measurer) notice(node *conv.Node, n int64) {
	m.conversation(node, "notices", "notices", n)
}

func (m *measurer) conversation(node *conv.Node, kind, label string, n int64) {
	m.table.add(sectionConversation, kind, "", n)
	m.largest = append(m.largest, largestRaw{
		ordinal: node.Ordinal,
		label:   label,
		bytes:   n,
		key:     groupKey{section: sectionConversation, kind: kind},
	})
}

func (m *measurer) report(promptTokens int64) *Report {
	keys := make([]groupKey, 0, len(m.table.groups))
	for key := range m.table.groups {
		keys = append(keys, key)
	}
	// Order the keys first so the token allocation's tie-breaks cannot depend
	// on map iteration order.
	sort.Slice(keys, func(i, j int) bool { return keyLess(keys[i], keys[j]) })

	groups := make([]*Group, 0, len(keys))
	byKey := make(map[groupKey]*Group, len(keys))
	for _, key := range keys {
		acc := m.table.groups[key]
		if acc.bytes == 0 && key.kind != kindImages {
			continue
		}
		g := &Group{Section: key.section, Kind: key.kind, Name: key.name, Bytes: acc.bytes}
		if len(acc.items) > 0 {
			items := make([]Item, 0, len(acc.items))
			count := 0
			for _, it := range acc.items {
				items = append(items, Item{Name: it.name, Count: it.count, Bytes: it.bytes})
				count += it.count
			}
			sort.Slice(items, func(i, j int) bool {
				if items[i].Bytes != items[j].Bytes {
					return items[i].Bytes > items[j].Bytes
				}
				return items[i].Name < items[j].Name
			})
			g.Items = items
			g.Count = count
		} else {
			g.Count = acc.entries
		}
		groups = append(groups, g)
		byKey[key] = g
	}

	images := byKey[groupKey{section: sectionConversation, kind: kindImages}]
	allocateTokens(groups, images, promptTokens)

	for _, g := range groups {
		if g.Bytes <= 0 {
			continue
		}
		for i := range g.Items {
			g.Items[i].Tokens = g.Tokens * g.Items[i].Bytes / g.Bytes
		}
	}

	sort.Slice(groups, func(i, j int) bool {
		a, b := groups[i], groups[j]
		if ra, rb := sectionRank(a.Section), sectionRank(b.Section); ra != rb {
			return ra < rb
		}
		if a.Tokens != b.Tokens {
			return a.Tokens > b.Tokens
		}
		if a.Kind != b.Kind {
			return a.Kind < b.Kind
		}
		return a.Name < b.Name
	})

	cands := make([]largestRaw, 0, len(m.largest))
	for _, c := range m.largest {
		if c.bytes > 0 {
			cands = append(cands, c)
		}
	}
	sort.SliceStable(cands, func(i, j int) bool {
		a, b := cands[i], cands[j]
		if a.bytes != b.bytes {
			return a.bytes > b.bytes
		}
		if a.ordinal != b.ordinal {
			return a.ordinal < b.ordinal
		}
		return a.label < b.label
	})
	if len(cands) > maxLargest {
		cands = cands[:maxLargest]
	}
	largest := make([]Largest, 0, len(cands))
	for _, c := range cands {
		tokens := int64(0)
		if g := byKey[c.key]; g != nil && g.Bytes > 0 {
			tokens = g.Tokens * c.bytes / g.Bytes
		}
		largest = append(largest, Largest{
			Ordinal: c.ordinal,
			Label:   c.label,
			Bytes:   c.bytes,
			Tokens:  tokens,
		})
	}

	out := &Report{
		PromptTokens: promptTokens,
		Loading:      m.assistant < loadingAssistantMin,
		Groups:       make([]Group, 0, len(groups)),
		Largest:      largest,
	}
	for _, g := range groups {
		out.Groups = append(out.Groups, *g)
		if g.Section == sectionOverhead {
			out.OverheadTokens += g.Tokens
			out.OverheadBytes += g.Bytes
		}
	}
	return out
}

// allocateTokens fills every group's Tokens so a known prompt total is shared
// out by bytes, with images reserved first, and adds the floor rounding
// remainder to the largest group.
func allocateTokens(groups []*Group, images *Group, promptTokens int64) {
	if promptTokens <= 0 {
		for _, g := range groups {
			if g == images {
				g.Tokens = imageTokens * int64(g.Count)
			} else {
				g.Tokens = g.Bytes / 4
			}
		}
		return
	}

	var imgCount int64
	if images != nil {
		imgCount = int64(images.Count)
	}
	imgTotal := imageTokens * imgCount
	if half := promptTokens / 2; imgTotal > half {
		imgTotal = half
	}
	if images != nil {
		images.Tokens = imgTotal
	}

	var otherBytes int64
	for _, g := range groups {
		if g == images {
			continue
		}
		otherBytes += g.Bytes
	}
	if otherBytes == 0 {
		if images != nil {
			images.Tokens = promptTokens
		}
		return
	}

	rest := promptTokens - imgTotal
	var assigned int64
	var largest *Group
	for _, g := range groups {
		if g == images {
			continue
		}
		if g.Bytes > 0 {
			g.Tokens = rest * g.Bytes / otherBytes
			assigned += g.Tokens
		}
		if largest == nil || g.Bytes > largest.Bytes ||
			(g.Bytes == largest.Bytes && keyLess(groupKeyOf(g), groupKeyOf(largest))) {
			largest = g
		}
	}
	if remainder := rest - assigned; remainder > 0 && largest != nil {
		largest.Tokens += remainder
	}
}

// groupKeyOf rebuilds a group's key for a deterministic tie-break.
func groupKeyOf(g *Group) groupKey {
	return groupKey{section: g.Section, kind: g.Kind, name: g.Name}
}

func sectionRank(section string) int {
	switch section {
	case sectionOverhead:
		return 0
	case sectionConversation:
		return 1
	default:
		return 2
	}
}

func keyLess(a, b groupKey) bool {
	if ra, rb := sectionRank(a.section), sectionRank(b.section); ra != rb {
		return ra < rb
	}
	if a.kind != b.kind {
		return a.kind < b.kind
	}
	return a.name < b.name
}
