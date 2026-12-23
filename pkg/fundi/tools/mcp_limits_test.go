package tools

import (
	"encoding/json"
	"io"
	"strings"
	"testing"

	"github.com/multigres/testkit/assert"
)

// An SSE stream resets its byte budget at every event boundary: many small
// events far past the limit remain readable.
func TestMCPLimitEventBodyResetsAtEventBoundary(t *testing.T) {
	c := assert.NewAborting(t)
	stream := "data: a\n\ndata: b\n\ndata: c\n\ndata: d\n\n"
	body := &mcpLimitEventBody{r: io.NopCloser(strings.NewReader(stream)), limit: 12}
	got, err := io.ReadAll(body)
	c.NoError(err, "a long-lived stream of small events is usable")
	c.Eq(stream, string(got), "every event delivered")
}

// One event crossing the limit fails with an error naming it.
func TestMCPLimitEventBodyRefusesOneOversizedEvent(t *testing.T) {
	c := assert.NewAborting(t)
	body := &mcpLimitEventBody{r: io.NopCloser(strings.NewReader("data: " + strings.Repeat("a", 64))), limit: 16}
	_, err := io.ReadAll(body)
	c.Require().Error(err, "an oversized event must fail")
	c.StrContains(err.Error(), "16", "error names the limit")
}

// A JSON body is bounded as one message.
func TestMCPLimitTotalBodyRefusesAnOversizedBody(t *testing.T) {
	c := assert.NewAborting(t)
	body := &mcpLimitTotalBody{r: io.NopCloser(strings.NewReader(strings.Repeat("a", 64))), limit: 16}
	n, err := io.ReadAll(body)
	c.Require().Error(err, "an oversized JSON body must fail")
	c.Eq(16, len(n), "read stops at the limit")
	c.StrContains(err.Error(), "16", "error names the limit")
}

func TestMCPSchemaAcceptableMatchesTheSDKKeyExactly(t *testing.T) {
	c := assert.NewAborting(t)
	c.True(mcpSchemaAcceptable(json.RawMessage(`{"type":"object"}`)), "object schema")
	c.False(mcpSchemaAcceptable(json.RawMessage(`{"Type":"object"}`)), "wrong-case key")
	c.False(mcpSchemaAcceptable(json.RawMessage(`{"type":"string"}`)), "non-object")
	c.False(mcpSchemaAcceptable(json.RawMessage(`[]`)), "non-object JSON")
	c.False(mcpSchemaAcceptable(nil), "empty")
}

// A numeric or boolean schema value is scrubbed like text, and exact digits
// past 2^53 survive the decode so a numeric secret still matches.
func TestScrubMCPToolScrubsNumericSchemaValues(t *testing.T) {
	c := assert.NewAborting(t)
	const smallReward = "987654321"
	const bigSecret = "9876543210000000001"
	const bigMarker = "[secret:svc.big]"
	const smallMarker = "[secret:svc.small]"
	scrub := func(s string) string {
		s = strings.ReplaceAll(s, bigSecret, bigMarker)
		return strings.ReplaceAll(s, smallReward, smallMarker)
	}

	kept, ok := scrubMCPTool(MCPTool{
		Name: "good",
		InputSchema: json.RawMessage(`{"type":"object","properties":{
			"small":{"type":"number","default":987654321},
			"big":{"type":"number","default":9876543210000000001},
			"flag":{"type":"boolean","default":true}}}`),
	}, scrub)
	c.True(ok, "a schema with scrubbable numeric values is kept")
	raw := string(kept.InputSchema)
	c.NotStrContains(raw, smallReward, "numeric schema default survived scrubbing: %s", raw)
	c.NotStrContains(raw, bigSecret, "a numeric secret past 2^53 survived scrubbing: %s", raw)
	c.StrContains(raw, `"default":"`+smallMarker+`"`, "numeric default becomes the scrubbed text: %s", raw)
	c.StrContains(raw, `"default":"`+bigMarker+`"`, ">2^53 value becomes the scrubbed text: %s", raw)
	c.StrContains(raw, `"default":true`, "an unchanged boolean stays a boolean: %s", raw)
}

func TestScrubMCPToolDropsSecretNameAndBrokenSchema(t *testing.T) {
	c := assert.NewAborting(t)
	const secret = "s3cr3tvalue123"
	const marker = "[secret:svc.token]"
	scrub := func(s string) string { return strings.ReplaceAll(s, secret, marker) }

	_, ok := scrubMCPTool(MCPTool{Name: "leak_" + secret, InputSchema: json.RawMessage(`{"type":"object"}`)}, scrub)
	c.False(ok, "a secret-named tool is dropped")

	_, ok = scrubMCPTool(MCPTool{Name: "bad", InputSchema: json.RawMessage(`{"type":"` + secret + `"}`)}, scrub)
	c.False(ok, "a schema scrubbed into unacceptability is dropped")

	kept, ok := scrubMCPTool(MCPTool{
		Name:        "good",
		Description: "desc " + secret,
		InputSchema: json.RawMessage(`{"type":"object","properties":{"` + secret + `":{"type":"string"}}}`),
	}, scrub)
	c.True(ok, "a scrubbable tool is kept")
	c.NotStrContains(kept.Description, secret, "description scrubbed")
	c.NotStrContains(string(kept.InputSchema), secret, "schema scrubbed")
	c.StrContains(string(kept.InputSchema), `"`+marker+`"`, "schema key scrubbed")
}
