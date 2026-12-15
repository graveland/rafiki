// SPDX-License-Identifier: Apache-2.0

package child

import (
	"encoding/json"
	"log/slog"
	"regexp"
	"sync"
	"sync/atomic"
)

const claudeWarningLimit = 128

type claudeWarningKey struct{ version, problem, subtype string }

var claudeWarnings struct {
	sync.Mutex
	seen map[claudeWarningKey]struct{}
}

// WarnClaudeFrameShape is shared by stdout and capture reconciliation. Problems
// are fixed diagnostic identifiers, not values taken from a frame. Once the
// process budget is exhausted, further distinct keys are suppressed rather
// than evicting keys and repeatedly warning for the same shape.
func WarnClaudeFrameShape(id, version, problem string) {
	warnClaudeFrameShape(id, version, problem, "")
}

func warnClaudeFrameShape(id, version, problem, subtype string) {
	if version == "" {
		version = "unknown"
	}
	key := claudeWarningKey{version: version, problem: problem, subtype: subtype}
	claudeWarnings.Lock()
	if _, seen := claudeWarnings.seen[key]; seen || len(claudeWarnings.seen) >= claudeWarningLimit {
		claudeWarnings.Unlock()
		return
	}
	if claudeWarnings.seen == nil {
		claudeWarnings.seen = make(map[claudeWarningKey]struct{})
	}
	claudeWarnings.seen[key] = struct{}{}
	claudeWarnings.Unlock()
	attrs := []any{"child", id, "claude_code_version", version, "problem", problem}
	if subtype != "" {
		attrs = append(attrs, "subtype", subtype)
	}
	slog.Warn("Claude Code compaction frame shape", attrs...)
}

var claudeVersionPattern = regexp.MustCompile(`^[0-9]{1,5}\.[0-9]{1,5}\.[0-9]{1,8}([-+][A-Za-z0-9.-]{1,24})?$`)

var claudeSubtypePattern = regexp.MustCompile(`^[A-Za-z0-9_.-]+$`)

func claudeDiagnosticSubtype(subtype string) string {
	if !claudeSubtypePattern.MatchString(subtype) {
		return "invalid"
	}
	return subtype[:min(len(subtype), 64)]
}

type claudeFrameGuard struct {
	version atomic.Pointer[string] // read by the controller off the stdout goroutine
	started bool                   // remaining state is owned by readStdout
	ended   bool
}

// ClaudeCodeVersion returns the last version observed on this process's stdout.
func (c *Child) ClaudeCodeVersion() string {
	if p, ok := c.provider.(*claudeProvider); ok {
		if version := p.guard.version.Load(); version != nil {
			return *version
		}
	}
	return ""
}

func (g *claudeFrameGuard) observe(id string, f claudeFrame) {
	var version string
	if v := g.version.Load(); v != nil {
		version = *v
	}
	warn := func(problem string) { WarnClaudeFrameShape(id, version, problem) }
	if f.Type == "result" {
		if g.started {
			warn("missing_compact_boundary")
		}
		g.started, g.ended = false, false
		return
	}
	if f.Type != "system" {
		return
	}
	switch f.Subtype {
	case "init":
		var version string
		if json.Unmarshal(f.ClaudeVersion, &version) == nil && claudeVersionPattern.MatchString(version) {
			g.version.Store(&version)
		}
	case "status":
		if f.Status == "compacting" {
			if g.started && g.ended {
				warn("missing_compact_boundary")
			}
			g.started, g.ended = true, false
		} else if g.started {
			// Claude Code 2.1.316 emits status:null, then init, then
			// compact_boundary. Give the boundary until result or the
			// next compacting start to arrive before warning.
			g.ended = true
		}
	case "compact_boundary":
		if !g.started {
			warn("boundary_without_compacting_status")
		}
		g.started, g.ended = false, false
		var metadata map[string]json.RawMessage
		if json.Unmarshal(f.CompactMetadata, &metadata) != nil || metadata == nil {
			warn("missing_compact_metadata")
			return
		}
		raw, ok := metadata["trigger"]
		var trigger string
		switch {
		case !ok || string(raw) == "null":
			warn("missing_compact_trigger")
		case json.Unmarshal(raw, &trigger) != nil || (trigger != "manual" && trigger != "auto"):
			warn("unknown_compact_trigger")
		}
	case "thinking_tokens", "hook_started", "hook_response", "commands_changed":
		// Known informational frames (see testdata/claude).
	default:
		warnClaudeFrameShape(id, version, "unknown_system_subtype", claudeDiagnosticSubtype(f.Subtype))
	}
}
