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
// every pattern ending at a position by walking only terminal states.
type acNode struct {
	next    map[byte]int
	fail    int
	dict    int
	term    int // index into Scrubber.repl, -1 when no pattern ends here
	termLen int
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
			}
		}
	}
	forms = append(forms,
		url.QueryEscape(string(value)),
		url.PathEscape(string(value)),
	)
	h := hex.EncodeToString(value)
	forms = append(forms, h, strings.ToUpper(h))
	return forms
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
			sc.nodes = append(sc.nodes, acNode{next: map[byte]int{}, term: -1})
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

// scan returns, for each byte position, the longest form that starts there.
func (sc *Scrubber) scan(text []byte) []matchInfo {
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
	return info
}

// Scrub replaces every match with its [secret:<name>.<field>] marker. The
// longest form wins at each position and overlapping matches are resolved left
// to right. A nil or empty Scrubber returns text unchanged.
func (sc *Scrubber) Scrub(text string) string {
	if sc == nil || sc.maxLen == 0 || len(text) == 0 {
		return text
	}
	info := sc.scan([]byte(text))
	var out strings.Builder
	out.Grow(len(text))
	for i := 0; i < len(text); {
		if m := info[i]; m.length > 0 {
			out.WriteString(sc.repl[m.label])
			i += int(m.length)
			continue
		}
		out.WriteByte(text[i])
		i++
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
