// SPDX-License-Identifier: Apache-2.0

package compactops

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
)

const ClaudeToolName = "mcp__rafiki__compact"

// Invocation binds the supplied argument, not the resolved file or memory.
// Keep only a digest in the daemon's capture-generation bookkeeping.
func Invocation(handover, file, memory string) [sha256.Size]byte {
	b, _ := json.Marshal([3]string{handover, file, memory})
	return sha256.Sum256(b)
}

// Arguments are the normalized sources used by both the compact tool and
// capture admission. Unknown keys and null optional strings follow json.Unmarshal.
type Arguments struct {
	Handover string `json:"handover"`
	File     string `json:"file"`
	Memory   string `json:"memory"`
}

func DecodeArguments(raw json.RawMessage) (Arguments, error) {
	var args Arguments
	if err := json.Unmarshal(raw, &args); err != nil {
		return Arguments{}, err
	}
	sources := 0
	for _, source := range []string{args.Handover, args.File, args.Memory} {
		if source != "" {
			sources++
		}
	}
	if sources != 1 {
		return Arguments{}, errors.New("provide exactly one of handover, file, or memory")
	}
	return args, nil
}

// ParseInvocation derives the same digest the tool uses after decoding.
func ParseInvocation(raw json.RawMessage) ([sha256.Size]byte, bool) {
	args, err := DecodeArguments(raw)
	if err != nil {
		return [sha256.Size]byte{}, false
	}
	return Invocation(args.Handover, args.File, args.Memory), true
}
