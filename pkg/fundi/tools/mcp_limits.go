package tools

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"mime"
	"net/http"
)

const (
	// MaxMCPMessageBytes bounds one JSON-RPC message or one SSE event from an
	// MCP server: the SDK's own stdio line bound (DefaultMaxLineLength).
	MaxMCPMessageBytes = 16 << 20
	// maxMCPToolListBytes is the largest complete tool list one server may
	// produce, matching what mcpdefsdb.SaveTools accepts.
	maxMCPToolListBytes = 1 << 20
	// maxMCPToolListPages bounds how many tools/list pages one listing reads.
	maxMCPToolListPages = 100
)

// NewMCPResponseLimitTransport wraps base so every response body is bounded:
// a JSON body is one message capped at MaxMCPMessageBytes, and an SSE body is
// capped per event, resetting at each event boundary so a long-lived stream
// stays usable. The error names the limit.
func NewMCPResponseLimitTransport(base http.RoundTripper) http.RoundTripper {
	if base == nil {
		base = http.DefaultTransport
	}
	return &mcpResponseLimitTransport{base: base}
}

type mcpResponseLimitTransport struct {
	base http.RoundTripper
}

func (t *mcpResponseLimitTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := t.base.RoundTrip(req)
	if err != nil || resp == nil || resp.Body == nil {
		return resp, err
	}
	mediaType, _, _ := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	if mediaType == "text/event-stream" {
		resp.Body = &mcpLimitEventBody{r: resp.Body, limit: MaxMCPMessageBytes}
	} else {
		resp.Body = &mcpLimitTotalBody{r: resp.Body, limit: MaxMCPMessageBytes}
	}
	return resp, nil
}

// mcpLimitTotalBody bounds the whole response body as one message.
type mcpLimitTotalBody struct {
	r     io.ReadCloser
	limit int
	read  int
	err   error
}

func (b *mcpLimitTotalBody) Read(p []byte) (int, error) {
	if b.err != nil {
		return 0, b.err
	}
	remaining := b.limit - b.read
	if remaining <= 0 {
		b.err = fmt.Errorf("mcp: response body exceeds the %d-byte (16 MiB) limit", b.limit)
		return 0, b.err
	}
	if len(p) > remaining {
		p = p[:remaining]
	}
	n, err := b.r.Read(p)
	b.read += n
	if b.read >= b.limit && err == nil {
		b.err = fmt.Errorf("mcp: response body exceeds the %d-byte (16 MiB) limit", b.limit)
	}
	return n, err
}

func (b *mcpLimitTotalBody) Close() error { return b.r.Close() }

// mcpLimitEventBody bounds one SSE event, resetting the count at each blank
// line so a long-lived stream of small events is unaffected. Once an event
// crosses the limit the bytes that crossed it are returned so the SDK's own
// event scanner rejects the event with its limit error, and any later read
// answers the limit error directly.
type mcpLimitEventBody struct {
	r          io.ReadCloser
	limit      int
	eventBytes int
	lineHas    bool
	err        error
}

func (b *mcpLimitEventBody) Read(p []byte) (int, error) {
	if b.err != nil {
		return 0, b.err
	}
	n, err := b.r.Read(p)
	for i := 0; i < n; i++ {
		b.eventBytes++
		switch p[i] {
		case '\n':
			if !b.lineHas {
				b.eventBytes = 0
			}
			b.lineHas = false
		case '\r':
		default:
			b.lineHas = true
		}
	}
	if b.eventBytes > b.limit {
		b.err = fmt.Errorf("mcp: SSE event exceeds the %d-byte (16 MiB) limit", b.limit)
	}
	return n, err
}

func (b *mcpLimitEventBody) Close() error { return b.r.Close() }

// mcpScrubJSON scrubs the decoded JSON value: string values and object keys.
func mcpScrubJSON(raw json.RawMessage, scrub func(string) string) json.RawMessage {
	if len(raw) == 0 || scrub == nil {
		return raw
	}
	var generic any
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&generic); err != nil {
		return raw
	}
	out, err := json.Marshal(mcpScrubJSONValue(generic, scrub))
	if err != nil {
		return raw
	}
	return json.RawMessage(out)
}

func mcpScrubJSONValue(v any, scrub func(string) string) any {
	switch x := v.(type) {
	case string:
		return scrub(x)
	case []any:
		out := make([]any, len(x))
		for i, e := range x {
			out[i] = mcpScrubJSONValue(e, scrub)
		}
		return out
	case map[string]any:
		out := make(map[string]any, len(x))
		for k, e := range x {
			out[scrub(k)] = mcpScrubJSONValue(e, scrub)
		}
		return out
	default:
		return v
	}
}

// mcpSchemaAcceptable reports whether the SDK's AddTool accepts raw: a JSON
// object whose "type" key is exactly "object", matched the way the SDK's own
// remarshal into map[string]any does.
func mcpSchemaAcceptable(raw json.RawMessage) bool {
	if len(raw) == 0 {
		return false
	}
	var shape map[string]any
	if err := json.Unmarshal(raw, &shape); err != nil || shape == nil {
		return false
	}
	typ, ok := shape["type"].(string)
	return ok && typ == "object"
}

// scrubMCPTool returns t with its description and input schema scrubbed and
// the schema canonicalized. It reports false for a tool whose name carries a
// secret (the warning must not repeat the name either), and for a schema that
// scrubbing made unacceptable.
func scrubMCPTool(t MCPTool, scrub func(string) string) (MCPTool, bool) {
	if scrub != nil {
		if scrubbed := scrub(t.Name); scrubbed != t.Name {
			return MCPTool{}, false
		}
		t.Description = scrub(t.Description)
	}
	orig := canonicalSchemaJSON(t.InputSchema)
	out := mcpScrubJSON(orig, scrub)
	if !bytes.Equal(orig, out) && !mcpSchemaAcceptable(out) {
		return MCPTool{}, false
	}
	t.InputSchema = out
	return t, true
}

// warnMCPToolSkipped reports a dropped tool without repeating its name, which
// may be the very text that matched a secret.
func warnMCPToolSkipped(serverName string) {
	slog.Warn("agent/tools: mcp: skipping a tool whose name or scrubbed schema is unusable", "server", serverName)
}

// scrubMCPTools applies scrubMCPTool to a list, dropping rejected tools with a
// warning that names the server only.
func scrubMCPTools(serverName string, list []MCPTool, scrub func(string) string) []MCPTool {
	out := make([]MCPTool, 0, len(list))
	for _, t := range list {
		kept, ok := scrubMCPTool(t, scrub)
		if !ok {
			warnMCPToolSkipped(serverName)
			continue
		}
		out = append(out, kept)
	}
	return out
}
