// SPDX-License-Identifier: Apache-2.0

// Package calltool names the tool a model reaches through call_tool, and
// renders the message that tells an agent about an operator's change of its
// tools.
//
// A fundi agent sends one tool list for its whole life, so a tool added after
// spawn is announced in a message and called through one small tool named
// call_tool whose input names the real tool and carries its arguments. The
// conversation keeps the call_tool block exactly as the model wrote it, and
// this package is the one place that decides which tool it names.
//
// The package is stdlib-only, so any of the client, the daemon and the TUI may
// import it.
package calltool

import (
	"bytes"
	"encoding/json"
	"slices"
	"strings"
)

// Name is the tool an added tool is called through.
const Name = "call_tool"

// Unwrap returns the tool a call_tool call names and its arguments. ok is false
// for any other tool, and for input that does not parse or names no tool, and
// the values are then returned unchanged. arguments may be an object or a JSON
// string holding an object; absent or null arguments are {}.
func Unwrap(name string, input json.RawMessage) (string, json.RawMessage, bool) {
	if name != Name {
		return name, input, false
	}
	trimmed := bytes.TrimSpace(input)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return name, input, false
	}
	var payload struct {
		Name      string          `json:"name"`
		Arguments json.RawMessage `json:"arguments"`
	}
	if err := json.Unmarshal(trimmed, &payload); err != nil {
		return name, input, false
	}
	if payload.Name == "" {
		return name, input, false
	}
	args, ok := argumentsObject(payload.Arguments)
	if !ok {
		return name, input, false
	}
	return payload.Name, args, true
}

// argumentsObject decodes a call_tool call's arguments: an object, or a JSON
// string holding one, which is how a model that was given the arguments as
// text sends them. Absent and null are no arguments. Anything else is refused,
// so a caller never hands a tool a value it was not given.
func argumentsObject(raw json.RawMessage) (json.RawMessage, bool) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return json.RawMessage(`{}`), true
	}
	if trimmed[0] == '"' {
		var text string
		if err := json.Unmarshal(trimmed, &text); err != nil {
			return nil, false
		}
		trimmed = bytes.TrimSpace([]byte(text))
	}
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return nil, false
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(trimmed, &obj); err != nil {
		return nil, false
	}
	return trimmed, true
}

// Def is one tool definition: the shape both the model and the operator's
// notice read.
type Def struct {
	Name        string          `json:"name"`
	Description string          `json:"description"`
	Parameters  json.RawMessage `json:"parameters"`
}

// Skill is one skill with the description the agent chooses it by.
type Skill struct{ Name, Description string }

// Notice is one applied edit, as the agent is told about it. Added holds the
// tools that are not in the request's tool list and are called through
// call_tool; AddedDirect holds the listed ones, which are called normally.
type Notice struct {
	Added         []Def
	AddedDirect   []string
	Removed       []string
	SkillsAdded   []Skill
	SkillsRemoved []string
}

// Empty reports a notice that changes nothing, which there is no reason to
// deliver.
func (n Notice) Empty() bool {
	return len(n.Added) == 0 && len(n.AddedDirect) == 0 && len(n.Removed) == 0 &&
		len(n.SkillsAdded) == 0 && len(n.SkillsRemoved) == 0
}

const (
	// header opens every notice.
	header = "TOOLS CHANGED by the operator."
	// addedAddress is the line the definitions follow. ParseAdded anchors on
	// it, so its text is part of the message's contract with this package.
	addedAddress = "Added. Call these through call_tool, using the exact name:"
)

// Render is the message body, without an envelope. Every list is sorted by
// name and an empty section is left out, so the same edit always renders the
// same bytes and the message never mentions a change it does not make.
func (n Notice) Render() string {
	lines := []string{header}
	if defs := sortedDefs(n.Added); len(defs) > 0 {
		lines = append(lines, addedAddress)
		for _, d := range defs {
			lines = append(lines, defLine(d))
		}
	}
	if names := sortedNames(n.AddedDirect); len(names) > 0 {
		lines = append(lines, "Available: "+strings.Join(names, ", ")+". Call them directly.")
	}
	if names := sortedNames(n.Removed); len(names) > 0 {
		lines = append(lines, "Removed: "+strings.Join(names, ", ")+". Calls to them are refused.")
	}
	if skills := sortedSkills(n.SkillsAdded); len(skills) > 0 {
		lines = append(lines, "Skills added:")
		for _, s := range skills {
			line := "- " + s.Name
			if s.Description != "" {
				line += ": " + oneLine(s.Description)
			}
			lines = append(lines, line)
		}
	}
	if names := sortedNames(n.SkillsRemoved); len(names) > 0 {
		lines = append(lines, "Skills removed: "+strings.Join(names, ", "))
	}
	return strings.Join(lines, "\n")
}

// ParseAdded returns the Added definitions of a rendered body. It reads only
// the lines after the exact line Render writes before the definitions
// (addedAddress) and stops at the first line that is not a definition, so a
// body with no Added block yields nil.
func ParseAdded(body string) []Def {
	lines := strings.Split(body, "\n")
	start := -1
	for i, line := range lines {
		if line == addedAddress {
			start = i + 1
			break
		}
	}
	if start < 0 {
		return nil
	}
	var out []Def
	for _, line := range lines[start:] {
		var d Def
		if err := json.Unmarshal([]byte(line), &d); err != nil || d.Name == "" {
			break
		}
		out = append(out, d)
	}
	return out
}

// defLine is one definition as the message carries it: one line of compact
// JSON, with HTML escaping off, so a description is the text the operator's
// tool declared and a newline in it cannot end the line.
//
// A parameters value that is absent, null, not JSON or not a JSON object
// renders as {}, and the name and description are always written. The line is
// also what ParseAdded reads a definition back from, and one that renders as
// anything else would end the list there and hide every definition after it.
func defLine(d Def) string {
	if !isParametersObject(d.Parameters) {
		d.Parameters = json.RawMessage(`{}`)
	}
	line, ok := encodeDef(d)
	if ok {
		return line
	}
	// A Def of strings and an object schema always encodes. If one ever did
	// not, this line keeps the name and the definitions after it readable.
	fallback, _ := encodeDef(Def{Name: d.Name, Description: d.Description, Parameters: json.RawMessage(`{}`)})
	return fallback
}

// encodeDef renders one definition as the single compact line the message
// carries, with HTML escaping off.
func encodeDef(d Def) (string, bool) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(d); err != nil {
		return "", false
	}
	return strings.TrimRight(buf.String(), "\n"), true
}

// isParametersObject reports whether raw is a JSON object, the shape a tool's
// parameter schema has.
func isParametersObject(raw json.RawMessage) bool {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return false
	}
	var obj map[string]json.RawMessage
	return json.Unmarshal(trimmed, &obj) == nil
}

// oneLine folds a description onto the one line a skill entry occupies, so a
// multi-line description cannot be read as another entry.
func oneLine(s string) string {
	return strings.TrimSpace(strings.NewReplacer("\r\n", " ", "\n", " ", "\r", " ").Replace(s))
}

func sortedDefs(in []Def) []Def {
	out := slices.Clone(in)
	slices.SortFunc(out, func(a, b Def) int { return strings.Compare(a.Name, b.Name) })
	return out
}

func sortedNames(in []string) []string {
	out := slices.Clone(in)
	slices.Sort(out)
	return out
}

func sortedSkills(in []Skill) []Skill {
	out := slices.Clone(in)
	slices.SortFunc(out, func(a, b Skill) int { return strings.Compare(a.Name, b.Name) })
	return out
}
