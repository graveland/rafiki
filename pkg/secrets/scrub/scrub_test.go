package scrub

import (
	"bytes"
	"encoding/base64"
	"testing"

	"github.com/multigres/testkit/assert"
)

const testSecret = "s3cr3t-Value/With+Symbols"

func TestEveryFormIsReplaced(t *testing.T) {
	c := assert.NewAborting(t)
	v := Value{Name: "github", Field: "token", Value: []byte(testSecret)}
	sc := New([]Value{v})
	c.NotNil(sc, "a value with forms builds a scrubber")

	checked := 0
	for _, form := range formsOf(v.Value) {
		if len(form) < minimumForm {
			continue
		}
		checked++
		got := sc.Scrub("prefix " + form + " suffix")
		c.Eq("prefix [secret:github.token] suffix", got, "form %q", form)
	}
	c.Greater(3, checked, "the raw, base64, percent and hex forms must all be exercised")
}

func TestNoFalsePositiveOnASharedPrefix(t *testing.T) {
	c := assert.NewAborting(t)
	sc := New([]Value{{Name: "github", Field: "token", Value: []byte("hunter2hunter2")}})
	const text = "the value hunter2hunter3 is not the secret"
	c.Eq(text, sc.Scrub(text), "a text sharing a long prefix must not be redacted")
}

func TestLongestFormWinsWhenOneValueContainsAnother(t *testing.T) {
	c := assert.NewAborting(t)
	sc := New([]Value{
		{Name: "short", Field: "f", Value: []byte("abcdefgh")},
		{Name: "long", Field: "f", Value: []byte("abcdefghijkl")},
	})
	c.Eq("xx[secret:long.f]zz", sc.Scrub("xxabcdefghijklzz"),
		"the longer value wins when both match at the same position")
	c.Eq("xx[secret:short.f]zz", sc.Scrub("xxabcdefghzz"),
		"the short value still matches on its own")
}

func TestBase64FormMatchesInsideALongerBlob(t *testing.T) {
	c := assert.NewAborting(t)
	value := []byte("raw-secret-value-123")
	sc := New([]Value{{Name: "vault", Field: "key", Value: value}})
	for prefix := 0; prefix < 3; prefix++ {
		blob := bytes.Repeat([]byte{0x00}, prefix)
		blob = append(blob, value...)
		blob = append(blob, []byte("trailing-bytes")...)
		encoded := base64.StdEncoding.EncodeToString(blob)

		start := (8*prefix + 5) / 6
		end := 8 * (prefix + len(value)) / 6
		want := encoded[:start] + "[secret:vault.key]" + encoded[end:]
		c.Eq(want, sc.Scrub(encoded), "base64 alignment offset %d", prefix)
	}
}

func TestValueSplitAcrossWritesIsReplacedAtEveryOffset(t *testing.T) {
	c := assert.NewAborting(t)
	value := []byte("stream-secret-value")
	sc := New([]Value{{Name: "n", Field: "f", Value: value}})
	text := "before " + string(value) + " after"
	want := "before [secret:n.f] after"

	for split := 0; split <= len(text); split++ {
		st := NewStream(sc)
		got := st.Write(text[:split]) + st.Write(text[split:]) + st.Flush()
		c.Eq(want, got, "split at byte %d", split)
	}
}

func TestEmptyScrubberIsANoOp(t *testing.T) {
	c := assert.NewAborting(t)
	var nilScrubber *Scrubber
	c.Eq("hello", nilScrubber.Scrub("hello"), "a nil scrubber passes text through")
	c.Eq(0, nilScrubber.MaxLen())

	empty := New(nil)
	c.Nil(empty, "nothing to hide builds no scrubber")
	c.Eq("hello", New([]Value{}).Scrub("hello"))

	st := NewStream(nil)
	c.Eq("a", st.Write("a"), "a nil scrubber makes the stream a passthrough")
	c.Eq("", st.Flush())
}

func TestMaxLenIsTheLongestForm(t *testing.T) {
	c := assert.NewAborting(t)
	value := []byte("max-length-secret")
	sc := New([]Value{{Name: "n", Field: "f", Value: value}})
	c.NotNil(sc)
	longest := 0
	for _, form := range formsOf(value) {
		if len(form) > longest {
			longest = len(form)
		}
	}
	c.Eq(longest, sc.MaxLen())
}
