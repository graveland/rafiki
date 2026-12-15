// SPDX-License-Identifier: Apache-2.0

package compactops

import (
	"crypto/sha256"
	"encoding/json"
)

const ClaudeToolName = "mcp__rafiki__compact"

// Invocation binds the supplied argument, not the resolved file or memory.
// Keep only a digest in the daemon's capture-generation bookkeeping.
func Invocation(handover, file, memory string) [sha256.Size]byte {
	b, _ := json.Marshal([3]string{handover, file, memory})
	return sha256.Sum256(b)
}

// ParseInvocation accepts exactly one source argument (and no extra keys).
func ParseInvocation(raw json.RawMessage) ([sha256.Size]byte, bool) {
	var args map[string]string
	if json.Unmarshal(raw, &args) != nil || len(args) != 1 {
		return [sha256.Size]byte{}, false
	}
	h, f, m := args["handover"], args["file"], args["memory"]
	if h == "" && f == "" && m == "" {
		return [sha256.Size]byte{}, false
	}
	return Invocation(h, f, m), true
}
