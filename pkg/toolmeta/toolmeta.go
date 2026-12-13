// Package toolmeta holds the common result and call metadata shared by the
// tool and agent loop packages. It stays stdlib-only so binaries that run tools
// do not pull in the conversation runtime or its database dependencies.
package toolmeta

import (
	"context"
	"fmt"
	"strings"
	"unicode/utf8"
)

// Result is what a tool hands back to the agent loop. Text is the common case;
// Images ride alongside the text in the SAME tool_result block — a `read` of a
// PNG returns one — and travel both into the model's live request and into the
// durable conversation (the message row and the event log), so a resumed agent
// still sees the image.
//
// It lives here, not in pkg/fundi/tools, for the same dependency reason this
// package exists: the loop and the tools must agree on the shape, and neither
// may import the other.
type Result struct {
	Text   string
	Images []Image
	// PromotedJob is the handle of the bash job described by Text, if any.
	PromotedJob string
	// EndTurn ends the turn after this batch's results are persisted, without another model call.
	EndTurn bool
}

// Image is one image content block riding a tool result. MediaType is an IANA
// media type ("image/png"); Data is the raw bytes — base64 encoding is the
// transport's business, not the tool's.
type Image struct {
	MediaType string
	Data      []byte
}

// MaxToolResultSize caps tool result text, including any attached notice.
//
// A tool that budgets its own output must reserve headroom BELOW this number:
// the clip cuts from the tail, so a tool whose own budget equals this one gets
// its trailing "here is how to get the rest" hint silently removed — exactly
// the failure the per-tool budgets exist to prevent.
const MaxToolResultSize = 50 * 1024

// ClipText caps the tool body, breaking at a newline near the limit.
func ClipText(text string) string {
	return clipText(text, MaxToolResultSize)
}

func clipText(text string, limit int) string {
	if len(text) <= limit {
		return text
	}
	cut := limit - 100 // room for the truncation note
	if idx := strings.LastIndex(text[:cut], "\n"); idx > cut/2 {
		cut = idx
	}
	for cut > 0 && !utf8.RuneStart(text[cut]) {
		cut--
	}
	return text[:cut] + fmt.Sprintf("\n... (truncated, %d bytes omitted)", len(text)-cut)
}

type toolCallIDKey struct{}

// WithToolCallID marks ctx as executing the given tool_use id. The agent loop
// sets it; tools read it back with ToolCallID.
func WithToolCallID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, toolCallIDKey{}, id)
}

// ToolCallID returns the tool_use id of the call being executed on this context,
// or "" when called outside a tool execution.
func ToolCallID(ctx context.Context) string {
	id, _ := ctx.Value(toolCallIDKey{}).(string)
	return id
}
