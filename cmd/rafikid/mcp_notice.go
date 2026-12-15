// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"sync"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"go.graveland.dev/rafiki/pkg/toolmeta"
)

func (p *mcpBashPosts) noticeDecorator(childID string, source toolmeta.NoticeSource, scrub func(string) string) func(context.Context, *mcp.CallToolRequest, *mcp.CallToolResult) {
	if source == nil {
		return nil
	}
	return func(ctx context.Context, req *mcp.CallToolRequest, result *mcp.CallToolResult) {
		if req == nil || req.Extra == nil || ctx.Err() != nil {
			return
		}
		v, ok := p.posts.Load(req.Extra.Header.Get(mcpBashPostHeader))
		if !ok {
			return
		}
		post := v.(mcpBashPost)
		if post.childID != childID || post.notices == nil {
			return
		}
		block := result.Content[0].(*mcp.TextContent) // bridge constructs exactly one text block
		text, finish := toolmeta.PrepareNotice(post.ctx, block.Text, source, scrub)
		if finish == nil {
			return
		}
		if !post.notices.attach(finish) {
			finish(false)
			return
		}
		block.Text = text
		result.Meta = mcp.Meta{mcpNoticeDeliveryKey: true}
	}
}

// Go MCP's handler returning does not witness delivery. The current streamable
// face writes each response as a complete SSE frame in one Write. Acknowledge
// only the successful result marked by the decorator, never an HTTP
// status, a progress event, or a successful write of another RPC in the POST.
// If the SDK changes its framing, unmatched claims are released, not lost.
// Flush is a server-side witness; no client receipt is available in MCP.
type mcpNoticeWriter struct {
	http.ResponseWriter
	ctx     context.Context
	mu      sync.Mutex
	closed  bool
	written bool
	finish  func(bool)
}

func (w *mcpNoticeWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *mcpNoticeWriter) attach(finish func(bool)) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed || w.finish != nil || w.ctx.Err() != nil {
		return false
	}
	w.finish = finish
	return true
}

func (w *mcpNoticeWriter) close() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.closed = true
	if w.finish != nil {
		w.finish(false)
		w.finish = nil
	}
}

// Bound each write/flush on this POST, including preceding progress frames:
// the SDK serializes them with the tool result. A client not reading its
// response must not hold a context-boundary fence indefinitely. No deadline
// runs while the tool itself is executing.
func (w *mcpNoticeWriter) writeDeadline() func() {
	rc := http.NewResponseController(w.ResponseWriter)
	_ = rc.SetWriteDeadline(time.Now().Add(5 * time.Second))
	return func() { _ = rc.SetWriteDeadline(time.Time{}) }
}

func (w *mcpNoticeWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	defer w.writeDeadline()()
	n, err := w.ResponseWriter.Write(p)
	if w.finish != nil && matchesNoticeResult(p) {
		if err == nil && n == len(p) {
			w.written = true
		} else {
			w.finish(false)
			w.finish = nil
		}
	}
	return n, err
}

// The SDK calls ResponseController.Flush after Write and ignores flush errors.
// Observe that same flush rather than adding a second one to the response path.
func (w *mcpNoticeWriter) FlushError() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	defer w.writeDeadline()()
	err := http.NewResponseController(w.ResponseWriter).Flush()
	if w.written && w.finish != nil {
		w.finish(err == nil)
		w.finish = nil
	}
	w.written = false
	return err
}

// Only server-produced result metadata can witness a notice; identical text in
// a sibling result (including a legacy JSON-RPC batch) cannot acknowledge it.
const mcpNoticeDeliveryKey = "rafiki/notice-delivery"

func matchesNoticeResult(frame []byte) bool {
	var payload []byte
	for line := range bytes.SplitSeq(frame, []byte("\n")) {
		if data, ok := bytes.CutPrefix(line, []byte("data: ")); ok {
			payload = data
			break
		}
	}
	var msg struct {
		ID     json.RawMessage
		Result struct {
			IsError bool
			Meta    map[string]json.RawMessage `json:"_meta"`
		}
	}
	return json.Unmarshal(payload, &msg) == nil && len(msg.ID) > 0 && !msg.Result.IsError &&
		bytes.Equal(msg.Result.Meta[mcpNoticeDeliveryKey], []byte("true"))
}
