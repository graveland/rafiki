// SPDX-License-Identifier: Apache-2.0

package server

import (
	"crypto/sha256"

	"go.graveland.dev/rafiki/pkg/anthropicreq"
	"go.graveland.dev/rafiki/pkg/capture"
)

// CapturedMainRequest identifies an authenticated main-thread capture at
// intake, not at stream completion (which can be reordered with stdout).
// Summary is zero unless the request opens with Claude Code's summary.
// No request content crosses this interface.
type CapturedMainRequest struct {
	Session, ClaudeSession string
	Generation             uint64
	Summary                [sha256.Size]byte
}

type captureMainRequestObserver interface {
	CaptureMainRequest(CapturedMainRequest)
}

func (p *MessagesProxy) observeCapturedMainRequest(in CaptureIntake, cr captureRef, req *anthropicreq.Request) {
	observer, ok := p.captureSink.(captureMainRequestObserver)
	if !ok || !in.Authenticated || !cr.on || cr.threadID != "" || cr.isSubagent {
		return
	}
	messages, err := req.Messages()
	if err != nil || len(messages) == 0 {
		return
	}
	var summary [sha256.Size]byte
	if messages[0].Role == "user" {
		summary = capture.CompactionSummaryKey(messages[0].Content)
	}
	if summary == ([sha256.Size]byte{}) && !req.DeclaresClientTools() {
		// An ordinary tool-less request might be a titler/quota probe.
		// It cannot consume the observation window. A summary-shaped root
		// CAN identify a continuation even in a tool-less Claude session.
		return
	}
	observer.CaptureMainRequest(CapturedMainRequest{
		Session: cr.session, ClaudeSession: cr.claudeSession, Generation: cr.generation, Summary: summary,
	})
}
