// SPDX-License-Identifier: Apache-2.0

package prefixpart_test

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/prefixpart"
)

func lookupParts(parts []prefixpart.Part) func([32]byte) ([]byte, bool) {
	return func(hash [32]byte) ([]byte, bool) {
		for _, part := range parts {
			if part.Hash == hash {
				return part.Content, true
			}
		}
		return nil, false
	}
}

func checkRoundTrip(t *testing.T, envelope, rewritten []byte, parts []prefixpart.Part) []byte {
	t.Helper()
	c := assert.NewAborting(t)
	expanded, err := prefixpart.Expand(rewritten, lookupParts(parts))
	c.NoError(err)
	canonical, err := prefixpart.Canonical(envelope)
	c.NoError(err)
	c.Eq(string(canonical), string(expanded))
	return expanded
}

func TestSplitExpandRoundTrip(t *testing.T) {
	c := assert.NewAborting(t)
	long := strings.Repeat("documentation ", 250)
	envelope := fmt.Appendf(nil, `{
	  "model":"claude-sonnet", "metadata":{"user_id":"example","note":null},
	  "tools":[{"name":"read","description":%[1]q}, {"name":"write","description":%[1]q},
	           {"name":"list","description":%[1]q}, {"name":"exit"}],
	  "system":[{"type":"text","text":"x-anthropic-billing-header: cc_version=1"},
	            {"type":"text","text":%[1]q,"cache_control":{"type":"ephemeral"}}]
	}`, long)
	rewritten, parts, err := prefixpart.Split(envelope)
	c.NoError(err)
	c.Eq(4, len(parts))
	for _, part := range parts {
		c.Eq(sha256.Sum256(part.Content), part.Hash)
	}
	c.Eq(true, strings.Contains(string(rewritten), `{"name":"exit"}`))
	expanded := checkRoundTrip(t, envelope, rewritten, parts)
	c.Eq(true, strings.Contains(string(expanded), `"cache_control":{"type":"ephemeral"}`))
	c.Eq(true, strings.Contains(string(expanded), `"note":null`))
}

func TestSplitBoundary(t *testing.T) {
	c := assert.NewAborting(t)
	small := strings.Repeat("s", 1021)
	large := strings.Repeat("l", 1022)
	envelope := fmt.Appendf(nil, `{"small":%q,"large":%q}`, small, large)
	rewritten, parts, err := prefixpart.Split(envelope)
	c.NoError(err)
	c.Eq(1, len(parts))
	c.Eq(1024, len(parts[0].Content))
	c.Eq(fmt.Sprintf(`{"large":{"$part":"%x"},"small":%q}`, parts[0].Hash, small), string(rewritten))
}

func TestSplitSystemPerElement(t *testing.T) {
	c := assert.NewAborting(t)
	envelope := fmt.Appendf(nil, `{"system":[{"type":"text","text":"small"},{"text":%q}]}`, strings.Repeat("x", 2000))
	rewritten, parts, err := prefixpart.Split(envelope)
	c.NoError(err)
	c.Eq(1, len(parts))
	c.Eq(fmt.Sprintf(`{"system":[{"text":"small","type":"text"},{"$part":"%x"}]}`, parts[0].Hash), string(rewritten))
}

func TestSplitDedupesWithinEnvelope(t *testing.T) {
	c := assert.NewAborting(t)
	obj := fmt.Sprintf(`{"name":"read","description":%q}`, strings.Repeat("x", 2000))
	envelope := fmt.Appendf(nil, `{"tools":[%[1]s,[%[1]s]]}`, obj)
	rewritten, parts, err := prefixpart.Split(envelope)
	c.NoError(err)
	c.Eq(1, len(parts))
	c.Eq(fmt.Sprintf(`{"tools":[{"$part":"%[1]x"},[{"$part":"%[1]x"}]]}`, parts[0].Hash), string(rewritten))
	refs, err := prefixpart.Refs(rewritten)
	c.NoError(err)
	c.EqDeep([][32]byte{parts[0].Hash}, refs)
	checkRoundTrip(t, envelope, rewritten, parts)
}

func TestSplitReservedKey(t *testing.T) {
	c := assert.NewAborting(t)
	hex := strings.Repeat("a", 64)
	envelope := fmt.Appendf(nil, `{"$part":%[1]q,"a":{"$part":%[1]q,"x":1},"b":{"$part":%[1]q},"c":{"other":{"$part":%[1]q}},"d":[[{"$part":5}]]}`, hex)
	rewritten, parts, err := prefixpart.Split(envelope)
	c.NoError(err)
	c.Eq(3, len(parts))
	c.Eq(fmt.Sprintf(`{"$part":%q,"a":{"$part":"%x"},"b":{"$part":"%x"},"c":{"other":{"$part":%q}},"d":[[{"$part":"%x"}]]}`,
		hex, parts[0].Hash, parts[1].Hash, hex, parts[2].Hash), string(rewritten))
	refs, err := prefixpart.Refs(rewritten)
	c.NoError(err)
	c.EqDeep([][32]byte{parts[0].Hash, parts[1].Hash, parts[2].Hash}, refs)
	checkRoundTrip(t, envelope, rewritten, parts)
}

func TestSplitReadersRejectMalformedReferences(t *testing.T) {
	for _, tc := range []struct{ name, marker string }{
		{"uppercase", fmt.Sprintf(`{"$part":%q}`, strings.Repeat("A", 64))},
		{"nonhex", fmt.Sprintf(`{"$part":%q}`, strings.Repeat("g", 64))},
		{"short", `{"$part":"abc"}`},
		{"nonstring", `{"$part":5}`},
		{"extra member", fmt.Sprintf(`{"$part":%q,"extra":true}`, strings.Repeat("a", 64))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewAborting(t)
			envelope := fmt.Appendf(nil, `{"nested":[[%s]]}`, tc.marker)
			const want = "prefixpart: malformed part reference"
			_, err := prefixpart.Refs(envelope)
			c.Eq(want, fmt.Sprint(err))
			_, err = prefixpart.Expand(envelope, nil)
			c.Eq(want, fmt.Sprint(err))
			_, err = prefixpart.ExpandPrefix(t.Context(), nil, envelope, true)
			c.Eq(want, fmt.Sprint(err))
			legacy, err := prefixpart.ExpandPrefix(t.Context(), nil, envelope, false)
			c.NoError(err)
			c.Eq(string(envelope), string(legacy))
		})
	}
}

func TestExpandMissingPartFails(t *testing.T) {
	c := assert.NewAborting(t)
	hash := strings.Repeat("b", 64)
	_, err := prefixpart.Expand(fmt.Appendf(nil, `{"system":[{"$part":%q}]}`, hash), lookupParts(nil))
	c.Eq("prefixpart: missing part "+hash, fmt.Sprint(err))
}

func TestKeyIgnoresVolatileFields(t *testing.T) {
	c := assert.NewAborting(t)
	key := func(header, previous, messages, description string) string {
		v := fmt.Appendf(nil, `{
		  "system":[{"type":"text","text":%q},{"type":"text","text":"instructions"}],
		  "diagnostics":{"previous_message_id":%q}, "messages":[%q],
		  "tools":[{"name":"read","description":%q}]
		}`, header, previous, messages, description)
		k, err := prefixpart.Key(v)
		c.NoError(err)
		return k
	}
	a := key("x-anthropic-billing-header: cc_version=1; cch=a", "msg_a", "a", "read file")
	c.Eq(a, key("x-anthropic-billing-header: cc_version=2; cch=b", "msg_b", "a", "read file"))
	c.Eq(a, key("x-anthropic-billing-header: cc_version=1; cch=a", "msg_a", "b", "read file"))
	c.Eq(false, a == key("x-anthropic-billing-header: cc_version=1; cch=a", "msg_a", "a", "read document"))
	c.Eq(false, a == key("ordinary instructions", "msg_a", "a", "read file"))
	want := sha256.Sum256([]byte(`{"system":[{"text":"instructions","type":"text"}],"tools":[{"description":"read file","name":"read"}]}`))
	c.Eq(fmt.Sprintf("%x", want), a)
}

func TestKeyKeepsStringSystem(t *testing.T) {
	c := assert.NewAborting(t)
	envelope := []byte(`{"system":"x-anthropic-billing-header: is literal"}`)
	key, err := prefixpart.Key(envelope)
	c.NoError(err)
	c.Eq(fmt.Sprintf("%x", sha256.Sum256(envelope)), key)
}

func TestKeyNullEnvelope(t *testing.T) {
	c := assert.NewAborting(t)
	for _, input := range []string{"null", "", " \n"} {
		key, err := prefixpart.Key([]byte(input))
		c.NoError(err)
		c.Eq("", key)
	}
}

func TestCanonicalKeepsNumbers(t *testing.T) {
	c := assert.NewAborting(t)
	canonical, err := prefixpart.Canonical(json.RawMessage(`{"n": 12345678901234567890}`))
	c.NoError(err)
	c.Eq(`{"n":12345678901234567890}`, string(canonical))
}

func TestCanonicalRejectsTrailingData(t *testing.T) {
	c := assert.NewAborting(t)
	for _, input := range []string{`{} true`, `{} @`} {
		_, err := prefixpart.Canonical(json.RawMessage(input))
		c.Eq(true, err != nil, input)
	}
}

func TestEnvelopeShape(t *testing.T) {
	c := assert.NewAborting(t)
	for _, input := range []string{`null`, `[]`, `"text"`, `7`} {
		_, _, err := prefixpart.Split([]byte(input))
		c.Eq(true, err != nil, input)
		refs, err := prefixpart.Refs([]byte(input))
		c.NoError(err)
		c.Eq(0, len(refs))
	}
	expanded, err := prefixpart.Expand([]byte(` null `), nil)
	c.NoError(err)
	c.Eq("null", string(expanded))
}
