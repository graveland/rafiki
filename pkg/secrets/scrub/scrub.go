// Package scrub removes known secret values from text before it leaves the
// daemon. It is deliberately standard-library only: pkg/execpool imports it,
// and pkg/execpool must stay free of pgx and every daemon package so the
// client binary can link it.
package scrub

import (
	"encoding/base64"
	"encoding/hex"
	"net/url"
	"strings"
)

// Value is one secret to hide, with the label used in its replacement.
type Value struct {
	Name  string // definition name
	Field string // field key
	Value []byte
}

// minimumForm is the shortest form worth matching. A shorter fragment turns up
// in ordinary text far too often to be useful: it would redact unrelated
// output and, worse, teach the reader to distrust the marker.
const minimumForm = 8

const replacementFormat = "[secret:"

// Scrubber hides a fixed set of values behind [secret:<name>.<field>]
// markers. A nil *Scrubber is valid and hides nothing.
type Scrubber struct {
	nodes  []acNode
	repl   []string
	maxLen int
}

// acNode is one state of the Aho-Corasick automaton. dict links a state to the
// nearest terminal state on its fail chain (excluding itself), so a scan finds
// every pattern ending at a position by walking only terminal states. depth is
// the length of the string this state spells, which is the length of a suffix
// of the scanned text that is a prefix of some form.
type acNode struct {
	next    map[byte]int
	fail    int
	dict    int
	term    int // index into Scrubber.repl, -1 when no pattern ends here
	termLen int
	depth   int
}

// matchInfo records the longest form starting at one position. The zero value
// means no form starts there.
type matchInfo struct {
	length int32
	label  int32
}

// New builds a Scrubber over every representation of the given values. It
// returns nil when nothing is worth hiding, which callers use to skip the work
// entirely.
func New(values []Value) *Scrubber {
	sc := &Scrubber{
		nodes: []acNode{{next: map[byte]int{}, term: -1}},
	}
	seen := make(map[string]struct{})
	for _, v := range values {
		replacement := replacementFormat + v.Name + "." + v.Field + "]"
		for _, form := range formsOf(v.Value) {
			if len(form) < minimumForm {
				continue
			}
			if _, dup := seen[form]; dup {
				continue
			}
			seen[form] = struct{}{}
			sc.insert(form, replacement)
			if len(form) > sc.maxLen {
				sc.maxLen = len(form)
			}
		}
	}
	if sc.maxLen == 0 {
		return nil
	}
	sc.buildFailLinks()
	return sc
}

// formsOf returns every representation of value that output could carry: the
// raw bytes, base64 at each of the three byte alignments, percent-encoded for a
// query and for a path, and both hex cases.
func formsOf(value []byte) []string {
	if len(value) == 0 {
		return nil
	}
	forms := []string{string(value)}
	for _, enc := range []*base64.Encoding{
		base64.StdEncoding,
		base64.RawStdEncoding,
		base64.URLEncoding,
		base64.RawURLEncoding,
	} {
		for prefix := 0; prefix < 3; prefix++ {
			padded := make([]byte, prefix, prefix+len(value))
			padded = append(padded, value...)
			encoded := enc.EncodeToString(padded)
			// Keep only the characters whose six bits all come from the
			// value's own bytes: the leading characters that mix in the
			// prefix byte and the trailing ones that mix in padding or the
			// next group are dropped. The remaining substring is identical
			// wherever the value sits in a longer encoded blob at this
			// alignment, which is what makes an embedded occurrence match.
			start := (8*prefix + 5) / 6
			end := 8 * (prefix + len(value)) / 6
			if start < end && end <= len(encoded) {
				forms = append(forms, encoded[start:end])
				// GNU base64 wraps its output at 76 columns. The wrapped
				// rendering is a different byte sequence once a line break
				// falls inside the kept range, so it is a form of its own.
				forms = append(forms, wrappedSlice(encoded, start, end))
			}
		}
	}
	query := url.QueryEscape(string(value))
	path := url.PathEscape(string(value))
	forms = append(forms,
		query, lowerPercentEscapes(query),
		path, lowerPercentEscapes(path),
	)
	h := hex.EncodeToString(value)
	forms = append(forms, h, strings.ToUpper(h))
	return forms
}

// wrappedSlice returns the characters of encoded[start:end] as GNU base64
// renders them: a newline after every 76th character of the whole encoding.
// A line break between two kept characters is part of the form; one at either
// edge is not.
func wrappedSlice(encoded string, start, end int) string {
	var out []byte
	n := 0
	for i := 0; i < len(encoded) && n < end; i++ {
		if n >= start {
			out = append(out, encoded[i])
		}
		n++
		if n%76 == 0 && n > start && n < end {
			out = append(out, '\n')
		}
	}
	return string(out)
}

// lowerPercentEscapes lowercases the hex digits of percent escapes and leaves
// every other byte alone. Some encoders render %2F as %2f; both occur in the
// wild.
func lowerPercentEscapes(s string) string {
	out := []byte(s)
	for i := 0; i+2 < len(out); i++ {
		if out[i] != '%' || !isHexDigit(out[i+1]) || !isHexDigit(out[i+2]) {
			continue
		}
		out[i+1] = lowerHexDigit(out[i+1])
		out[i+2] = lowerHexDigit(out[i+2])
		i += 2
	}
	return string(out)
}

func isHexDigit(b byte) bool {
	return (b >= '0' && b <= '9') || (b >= 'a' && b <= 'f') || (b >= 'A' && b <= 'F')
}

func lowerHexDigit(b byte) byte {
	if b >= 'A' && b <= 'F' {
		return b + ('a' - 'A')
	}
	return b
}

// insert adds one form to the trie. When two values produce the same form the
// first one keeps the label, since they are indistinguishable in text.
func (sc *Scrubber) insert(form, replacement string) {
	cur := 0
	for i := 0; i < len(form); i++ {
		b := form[i]
		next, ok := sc.nodes[cur].next[b]
		if !ok {
			next = len(sc.nodes)
			sc.nodes = append(sc.nodes, acNode{
				next:  map[byte]int{},
				term:  -1,
				depth: sc.nodes[cur].depth + 1,
			})
			sc.nodes[cur].next[b] = next
		}
		cur = next
	}
	if sc.nodes[cur].term >= 0 {
		return
	}
	sc.nodes[cur].term = len(sc.repl)
	sc.nodes[cur].termLen = len(form)
	sc.repl = append(sc.repl, replacement)
}

// buildFailLinks completes the automaton breadth first, so every node's fail
// and dict targets are set before any deeper node reads them.
func (sc *Scrubber) buildFailLinks() {
	queue := make([]int, 0, len(sc.nodes))
	for _, child := range sc.nodes[0].next {
		queue = append(queue, child)
	}
	for len(queue) > 0 {
		u := queue[0]
		queue = queue[1:]
		if fail := sc.nodes[u].fail; fail != 0 {
			if sc.nodes[fail].term >= 0 {
				sc.nodes[u].dict = fail
			} else {
				sc.nodes[u].dict = sc.nodes[fail].dict
			}
		}
		for b, child := range sc.nodes[u].next {
			fail := sc.nodes[u].fail
			for {
				if next, ok := sc.nodes[fail].next[b]; ok && next != child {
					sc.nodes[child].fail = next
					break
				}
				if fail == 0 {
					break
				}
				fail = sc.nodes[fail].fail
			}
			queue = append(queue, child)
		}
	}
}

// scan returns, for each byte position, the longest form that starts there,
// and the automaton state after the last byte. That state's string is the
// longest suffix of the text that is a prefix of some form.
func (sc *Scrubber) scan(text []byte) ([]matchInfo, int) {
	info := make([]matchInfo, len(text))
	node := 0
	for j := 0; j < len(text); j++ {
		b := text[j]
		for {
			if next, ok := sc.nodes[node].next[b]; ok {
				node = next
				break
			}
			if node == 0 {
				break
			}
			node = sc.nodes[node].fail
		}
		for t := node; t != 0; t = sc.nodes[t].dict {
			if sc.nodes[t].term < 0 {
				continue
			}
			start := j - sc.nodes[t].termLen + 1
			if start >= 0 && int(info[start].length) < sc.nodes[t].termLen {
				info[start] = matchInfo{
					length: int32(sc.nodes[t].termLen),
					label:  int32(sc.nodes[t].term),
				}
			}
		}
	}
	return info, node
}

// holdDepth is how many trailing bytes a streaming caller must keep: the
// longest suffix of the scanned text that is a PROPER prefix of some form, so
// a form could still complete from the next chunk. A suffix that is a complete
// form with no longer form extending it is scrubbed now instead of held, which
// is what keeps a running job's last line visible.
func (sc *Scrubber) holdDepth(state int) int {
	for n := state; n != 0; n = sc.nodes[n].fail {
		if len(sc.nodes[n].next) > 0 {
			return sc.nodes[n].depth
		}
	}
	return 0
}

// Scrub replaces every match with its [secret:<name>.<field>] marker. The
// longest form wins at each position, and matches that overlap are merged into
// one marker (the first match's label) so no byte of any matched form
// survives. A nil or empty Scrubber returns text unchanged.
func (sc *Scrubber) Scrub(text string) string {
	if sc == nil || sc.maxLen == 0 || len(text) == 0 {
		return text
	}
	info, _ := sc.scan([]byte(text))
	var out strings.Builder
	out.Grow(len(text))
	for i := 0; i < len(text); {
		m := info[i]
		if m.length == 0 {
			out.WriteByte(text[i])
			i++
			continue
		}
		// Merge every match that overlaps the region starting here. info[j]
		// is the longest match at j, so it bounds every match starting there.
		end := i + int(m.length)
		for j := i + 1; j < end; j++ {
			if n := info[j]; n.length > 0 && j+int(n.length) > end {
				end = j + int(n.length)
			}
		}
		out.WriteString(sc.repl[m.label])
		i = end
	}
	return out.String()
}

// MaxLen is the longest form the Scrubber knows, which is how far a streaming
// caller must hold text back to avoid emitting a partial match.
func (sc *Scrubber) MaxLen() int {
	if sc == nil {
		return 0
	}
	return sc.maxLen
}
