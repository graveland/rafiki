package scrub

import (
	"bytes"
	"encoding/base64"
	"net/url"
	"strings"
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

func TestWrappedBase64FormIsReplaced(t *testing.T) {
	c := assert.NewAborting(t)
	// 75 bytes encode to 100 base64 characters, so GNU base64 breaks the line.
	value := []byte(strings.Repeat("wrapped-secret-", 5))
	sc := New([]Value{{Name: "n", Field: "f", Value: value}})
	wrapped := wrap76(base64.StdEncoding.EncodeToString(value))
	c.StrContains(wrapped, "\n", "the fixture must actually wrap")
	c.Eq("[secret:n.f]", sc.Scrub(wrapped))
}

func TestLowercasePercentFormIsReplaced(t *testing.T) {
	c := assert.NewAborting(t)
	value := []byte("/plus+space value/")
	sc := New([]Value{{Name: "n", Field: "f", Value: value}})
	escaped := url.QueryEscape(string(value))
	lower := lowerPercentEscapes(escaped)
	c.NotEq(escaped, lower, "the fixture must contain a percent escape")
	c.Eq("[secret:n.f]", sc.Scrub(lower))
}

func TestLowercasePathPercentFormIsReplaced(t *testing.T) {
	c := assert.NewAborting(t)
	// A path segment escapes space as %20 and slash as %2F, so this value
	// exercises the PATH encoder specifically: its lowercase rendering is not
	// the lowercase query rendering.
	value := []byte("/plus+space value/")
	sc := New([]Value{{Name: "n", Field: "f", Value: value}})
	escaped := url.PathEscape(string(value))
	lower := lowerPercentEscapes(escaped)
	c.NotEq(escaped, lower, "the fixture must contain a percent escape")
	c.StrContains(lower, "%2f", "the fixture must use a lowercased path escape")
	c.Eq("[secret:n.f]", sc.Scrub(lower))
}

func TestWrappedSliceExcludesALineBreakAtItsStart(t *testing.T) {
	c := assert.NewAborting(t)
	// 152 characters put line breaks after characters 76 and 152. Slicing from
	// 76 must not pick up the break that sits immediately before the slice.
	encoded := strings.Repeat("A", 152)
	c.Eq(strings.Repeat("A", 76), wrappedSlice(encoded, 76, 152),
		"a line break before the slice start is not part of the slice")
}

func TestOverlappingMatchesMergeIntoOneMarker(t *testing.T) {
	c := assert.NewAborting(t)
	sc := New([]Value{
		{Name: "a", Field: "f", Value: []byte("AAAAbbbbbbbb")},
		{Name: "b", Field: "f", Value: []byte("bbbbbbbbCCCCCCCC")},
	})
	c.Eq("..[secret:a.f]..", sc.Scrub("..AAAAbbbbbbbbCCCCCCCC.."),
		"overlapping matches merge so no tail of the second form survives")
}

func TestValueSplitAcrossWritesIsReplacedAtEveryOffset(t *testing.T) {
	c := assert.NewAborting(t)
	value := []byte("stream-secret-value")
	sc := New([]Value{{Name: "n", Field: "f", Value: value}})
	before := strings.Repeat("Q", 120)
	after := strings.Repeat("Z", 120)
	text := before + string(value) + after
	want := before + "[secret:n.f]" + after

	for split := 0; split <= len(text); split++ {
		st := NewStream(sc)
		first := st.Write(text[:split])
		if split > 0 {
			c.NotEmpty(first, "split at byte %d must release the filler prefix", split)
		}
		got := first + st.Write(text[split:]) + st.Flush()
		c.Eq(want, got, "split at byte %d", split)
	}
}

func TestStreamReleasesTextThatCannotBeginAForm(t *testing.T) {
	c := assert.NewAborting(t)
	sc := New([]Value{{Name: "n", Field: "f", Value: []byte("server-secret-12345")}})
	st := NewStream(sc)
	const text = "server ready on port 8080 now"
	c.Eq(text, st.Write(text), "a running job's last line must not be withheld")
	c.Eq(0, st.Buffered())
	c.Eq("", st.Flush())
}

func TestStreamScrubsACompleteFormImmediately(t *testing.T) {
	c := assert.NewAborting(t)
	sc := New([]Value{{Name: "n", Field: "f", Value: []byte("complete-form-secret")}})
	st := NewStream(sc)
	c.Eq("prefix [secret:n.f]", st.Write("prefix complete-form-secret"))
	c.Eq(0, st.Buffered(), "a complete form is scrubbed now, not held")
}

func TestStreamHoldsACrossingFormUntilItCanBeScrubbed(t *testing.T) {
	c := assert.NewAborting(t)
	sc := New([]Value{
		{Name: "a", Field: "f", Value: []byte("abcdefghijklmnop")},
		{Name: "b", Field: "f", Value: []byte("ijklmnopijklmnop")},
	})
	before := strings.Repeat("Q", 40)
	after := strings.Repeat("Z", 40)
	text := before + "abcdefghijklmnop" + "ijklmnopijklmnop" + after
	want := before + "[secret:a.f]" + after

	// Split at the end of the first form: the held suffix is "ijklmnop", a
	// proper prefix of the second form, and the first form crosses that
	// boundary. Without the crossing rule its first bytes would be emitted raw.
	split := len(before) + len("abcdefghijklmnop")
	st := NewStream(sc)
	first := st.Write(text[:split])
	c.Eq(before, first, "the first form must not be partially emitted")
	got := first + st.Write(text[split:]) + st.Flush()
	c.Eq(want, got)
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

// wrap76 renders s the way GNU base64 does, breaking after every 76
// characters.
func wrap76(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); i += 76 {
		end := i + 76
		if end > len(s) {
			end = len(s)
		}
		b.WriteString(s[i:end])
		if end < len(s) {
			b.WriteByte('\n')
		}
	}
	return b.String()
}
