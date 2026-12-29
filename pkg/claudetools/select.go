// SPDX-License-Identifier: Apache-2.0

// Package claudetools chooses which of Claude Code's own MCP servers and
// built-in tools a claude child gets, and lists what Claude Code would load on
// the machine the child runs on.
//
// The package is standard-library only: the daemon and the executor both
// import it, and the client binaries link it too.
package claudetools

import (
	"errors"
	"fmt"
	"regexp"
	"slices"
	"sort"
	"strings"
)

// Tool is one tool a Claude Code process would send in a request. Name is the
// tool's name without the mcp__<server>__ prefix for an MCP tool, and the
// built-in's own name otherwise.
type Tool struct {
	Name  string `json:"name"`
	Bytes int64  `json:"bytes"`
}

// Server is one Claude Code MCP server and the tools it contributes. Name is
// the name as it appears in tool names: claude_ai_Linear. Status is Claude
// Code's own word for the server, such as connected or needs-auth.
type Server struct {
	Name   string `json:"name"`
	Status string `json:"status"`
	Tools  []Tool `json:"tools"`
}

// Inventory is what one listing run saw: Claude Code's MCP servers with their
// tools, and its built-in tools.
type Inventory struct {
	Servers  []Server `json:"servers"`
	Builtins []Tool   `json:"builtins"`
}

// Selection is a child's resolved choice. A nil list means everything, as
// Claude Code would load it; an empty one means none.
type Selection struct {
	Servers []string
	Tools   []string
}

// Launch is what a selection means for claude's command line.
type Launch struct {
	Tools     []string // --tools; nil leaves the flag out
	StrictMCP bool     // --strict-mcp-config
	Deny      []string // names for --disallowedTools
}

// All is the sentinel that selects everything, as a server or a tool list.
const All = "all"

// waitForMCP is the built-in Claude Code lists while MCP servers are still
// connecting. Its presence means the request's tool list is not final.
const waitForMCP = "WaitForMcpServers"

var (
	serverNameRe  = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)
	serverToolRe  = regexp.MustCompile(`^[A-Za-z0-9_.-]{1,128}$`)
	builtinNameRe = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)
)

// ShortName is the name a selection may use for a server: the lowercased name
// with its connector or plugin prefix removed. claude_ai_Linear and
// plugin_linear_linear are both linear, plugin_pg_pg-aiguide is pg-aiguide and
// claude_ai_Claude_Docs is claude_docs.
func ShortName(server string) string {
	s := server
	switch {
	case strings.HasPrefix(s, "claude_ai_"):
		s = strings.TrimPrefix(s, "claude_ai_")
	case strings.HasPrefix(s, "plugin_"):
		// plugin_<x>_<rest>: drop the packaging prefix and the owner slug.
		rest := strings.TrimPrefix(s, "plugin_")
		if _, after, ok := strings.Cut(rest, "_"); ok {
			s = after
		}
	}
	return strings.ToLower(s)
}

// ValidateServers checks a claude_mcp_servers selection. An entry is a server
// name, a server/tool name, or the sentinel all on its own.
func ValidateServers(entries []string) error {
	if len(entries) > 1 {
		for _, e := range entries {
			if e == All {
				return errors.New(`"all" cannot be combined with other names`)
			}
		}
	}
	for _, e := range entries {
		if e == All {
			continue
		}
		server, tool, hasTool := strings.Cut(e, "/")
		if !serverNameRe.MatchString(server) || (hasTool && !serverToolRe.MatchString(tool)) {
			return fmt.Errorf("claude_mcp_servers entry %q is not a server or server/tool name", e)
		}
	}
	return nil
}

// ValidateTools checks a claude_tools selection. An entry is a built-in tool
// name or the sentinel all on its own.
func ValidateTools(names []string) error {
	if len(names) > 1 {
		for _, n := range names {
			if n == All {
				return errors.New(`"all" cannot be combined with other names`)
			}
		}
	}
	for _, n := range names {
		if n == All {
			continue
		}
		if !builtinNameRe.MatchString(n) {
			return fmt.Errorf("claude_tools entry %q is not a tool name", n)
		}
	}
	return nil
}

// DefaultServers is the server selection a spawn gets when nobody chose one.
// A top-level child gets the documentation server; a subagent gets none, as a
// non-nil empty list rather than nil, which would mean every server.
func DefaultServers(topLevel bool) []string {
	if topLevel {
		return []string{"claude_docs"}
	}
	return []string{}
}

// DefaultTools is the built-in tool selection a spawn gets when nobody chose
// one. Without rafiki's workspace tools the child also needs Claude Code's own
// file and shell tools, because rafiki supplies no replacement for them.
func DefaultTools(rafikiWorkspace bool) []string {
	tools := []string{"Skill", "WebSearch", "WebFetch", "TaskStop"}
	if rafikiWorkspace {
		return tools
	}
	return append(tools,
		"Bash", "Read", "Write", "Edit", "NotebookEdit", "LSP",
		"EnterWorktree", "ExitWorktree", "Grep", "Glob",
	)
}

// NeedsInventory reports whether resolving the selection requires a listing of
// Claude Code's own servers. Only a real server list does: nil and all need no
// listing, and an empty list needs only the strict flag.
func NeedsInventory(s Selection) bool {
	if len(s.Servers) == 0 {
		return false
	}
	return len(s.Servers) != 1 || s.Servers[0] != All
}

// Resolve turns a selection into the flags claude's command line carries, and
// the warnings a human should see about entries that named nothing real. Every
// warning names one subject once, and Deny is sorted with no duplicates, so the
// same selection always produces the same argv.
//
// StrictMCP is set for an empty server list and for a needed inventory that
// could not be listed, and nowhere else: --strict-mcp-config drops every server
// not in --mcp-config, including the ones a partial selection asked for. A
// partial selection is enforced by Deny alone.
//
// inv may be nil when NeedsInventory is false. When it is needed and nil,
// Resolve answers strict with a warning: a child gets no Claude Code servers
// rather than all of them.
func Resolve(s Selection, inv *Inventory, gateway []string) (Launch, []string) {
	var launch Launch
	w := &warner{seen: map[string]bool{}}

	launch.Tools = resolvedTools(s.Tools)

	if s.Servers == nil || (len(s.Servers) == 1 && s.Servers[0] == All) {
		return launch, w.list
	}
	if len(s.Servers) == 0 {
		launch.StrictMCP = true
		return launch, w.list
	}
	if inv == nil {
		launch.StrictMCP = true
		w.add("could not list Claude Code's MCP servers; this agent starts without them")
		return launch, w.list
	}
	launch.Deny = resolveDeny(s.Servers, inv, gateway, w)
	return launch, w.list
}

// resolvedTools is the --tools list: nil or all leaves the flag out, and any
// other list is copied so the caller's slice is never aliased.
func resolvedTools(names []string) []string {
	if names == nil || (len(names) == 1 && names[0] == All) {
		return nil
	}
	out := make([]string, len(names))
	copy(out, names)
	return out
}

// serverEntry is one parsed claude_mcp_servers entry: a server, and a tool
// within it when the entry carried a slash.
type serverEntry struct {
	server  string
	tool    string
	hasTool bool
}

func parseEntry(raw string) serverEntry {
	server, tool, hasTool := strings.Cut(raw, "/")
	return serverEntry{server: server, tool: tool, hasTool: hasTool}
}

// serverMatches reports whether an entry's server part names the server. An
// exact name in the inventory wins over a short name: when some server is
// named exactly entry, only servers with that exact name match, so a config
// server named "linear" beside the claude_ai_Linear connector can be chosen
// without choosing the connector too. With no exact name, the short name is
// matched ignoring case, and may name several servers at once, such as a
// connector and its plugin twin.
func serverMatches(inv *Inventory, entry, name string) bool {
	if exactServerName(inv, entry) {
		return entry == name
	}
	return entry == name || strings.EqualFold(entry, ShortName(name))
}

// exactServerName reports whether any server in inv is named exactly entry.
func exactServerName(inv *Inventory, entry string) bool {
	if inv == nil {
		return false
	}
	for i := range inv.Servers {
		if inv.Servers[i].Name == entry {
			return true
		}
	}
	return false
}

// inGateway reports whether the gateway supplies this server. A server rafiki
// itself serves is never denied, whole or in part, because the child's own
// control surface rides it. The match is the exact name only: a gateway server
// named "linear" is a different tool name (mcp__linear__) from Claude Code's
// claude_ai_Linear connector, and denying the connector cannot touch it.
func inGateway(gateway []string, name string) bool {
	for _, g := range gateway {
		if g == name {
			return true
		}
	}
	return false
}

// resolveDeny computes the --disallowedTools names for a server selection that
// needs an inventory. A server named by no entry is denied whole; a server
// named whole is left alone; a server named tool by tool has every unselected
// tool denied, or the whole server when none of the chosen tools exists on it.
func resolveDeny(entries []string, inv *Inventory, gateway []string, w *warner) []string {
	parsed := make([]serverEntry, 0, len(entries))
	for _, e := range entries {
		parsed = append(parsed, parseEntry(e))
	}
	matched := make([]bool, len(parsed))

	var deny []string
	for i := range inv.Servers {
		srv := &inv.Servers[i]

		hits := make([]int, 0, 1)
		for j, e := range parsed {
			if serverMatches(inv, e.server, srv.Name) {
				hits = append(hits, j)
				matched[j] = true
			}
		}
		if inGateway(gateway, srv.Name) {
			continue
		}
		if len(hits) == 0 {
			deny = append(deny, "mcp__"+srv.Name)
			continue
		}

		whole := false
		for _, j := range hits {
			if !parsed[j].hasTool {
				whole = true
				break
			}
		}
		if len(srv.Tools) == 0 {
			w.add(notConnectedWarning(srv.Name, srv.Status))
		}
		if whole {
			continue
		}

		have := make(map[string]bool, len(srv.Tools))
		for _, t := range srv.Tools {
			have[t.Name] = true
		}
		selected := make(map[string]bool, len(hits))
		anyListed := false
		for _, j := range hits {
			name := parsed[j].tool
			selected[name] = true
			if have[name] {
				anyListed = true
				continue
			}
			w.add(fmt.Sprintf("MCP server %q has no tool %q", srv.Name, name))
		}
		if !anyListed {
			deny = append(deny, "mcp__"+srv.Name)
			continue
		}
		for _, t := range srv.Tools {
			if !selected[t.Name] {
				deny = append(deny, "mcp__"+srv.Name+"__"+t.Name)
			}
		}
	}

	for j, e := range parsed {
		if !matched[j] {
			w.add(fmt.Sprintf("Claude Code has no MCP server %q here", e.server))
		}
	}

	sort.Strings(deny)
	return slices.Compact(deny)
}

// notConnectedWarning words a matched server that sent no tools from its own
// status, so a connected server with an empty tool list is not called "not
// connected".
func notConnectedWarning(name, status string) string {
	if status == "" || strings.EqualFold(status, "connected") {
		return fmt.Sprintf("MCP server %q returned no tools", name)
	}
	return fmt.Sprintf("MCP server %q is not connected (%s)", name, status)
}

// warner collects warnings in first-seen order and drops repeats, so one
// subject raises one warning however many entries name it.
type warner struct {
	list []string
	seen map[string]bool
}

func (w *warner) add(msg string) {
	if w.seen[msg] {
		return
	}
	w.seen[msg] = true
	w.list = append(w.list, msg)
}
