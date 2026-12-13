package toolmeta

import (
	"context"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/multigres/testkit/assert"
)

func TestNoticeClipsOnlyBodyAndKeepsFullPinEnvelope(t *testing.T) {
	c := assert.NewAborting(t)
	notice := "<rafiki-event source=\"pins\">\n" + strings.Repeat("é", 16*1024) + "\n</rafiki-event>"
	body := strings.Repeat("🙂", MaxToolResultSize)
	got, finish := PrepareNotice(context.Background(), body, func(_ context.Context, maxBytes int) (string, func(bool)) {
		c.Eq(MaxNoticeSize, maxBytes)
		return notice, func(ok bool) { c.True(ok) }
	}, nil)
	c.True(len(got) <= MaxToolResultSize)
	c.True(utf8.ValidString(got))
	c.StrContains(got, "truncated")
	c.True(strings.HasSuffix(got, "\n\n"+notice))
	finish(true)
	finish(false) // only the first disposition reaches the source
}

func TestNoticeRejectsOversizeWithoutConsumingOrClipping(t *testing.T) {
	for _, tc := range []struct {
		name, notice string
		scrub        func(string) string
	}{
		{name: "before scrub", notice: strings.Repeat("x", MaxNoticeSize+1)},
		{name: "after scrub", notice: strings.Repeat("x", MaxNoticeSize), scrub: func(s string) string { return s + "!" }},
		{name: "invalid UTF8", notice: "\xff"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewAborting(t)
			calls := 0
			got, finish := PrepareNotice(context.Background(), "original body", func(context.Context, int) (string, func(bool)) {
				return tc.notice, func(delivered bool) { calls++; c.False(delivered) }
			}, tc.scrub)
			c.Eq("original body", got)
			c.True(finish == nil)
			c.Eq(1, calls)
		})
	}
}

func TestPrepareNoticeCancellationReleasesClaim(t *testing.T) {
	c := assert.NewAborting(t)
	const body, notice = "original body", "queued notice"
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	pending, claimed := true, false
	tries, acks, releases := 0, 0, 0
	source := func(claimCtx context.Context, _ int) (string, func(bool)) {
		tries++
		c.NoError(claimCtx.Err(), "do not claim with an already cancelled context")
		if !pending || claimed {
			return "", nil
		}
		claimed = true
		if tries == 1 {
			cancel() // The claim was acquired, but the caller cancelled during preparation.
		}
		return notice, func(delivered bool) {
			claimed = false
			if delivered {
				acks++
				pending = false
			} else {
				releases++
			}
		}
	}
	got, finish := PrepareNotice(ctx, body, source, nil)
	c.Eq(body, got)
	c.True(finish == nil)
	c.Eq([3]int{1, 0, 1}, [3]int{tries, acks, releases})
	got, finish = PrepareNotice(ctx, body, source, nil)
	c.Eq(body, got)
	c.True(finish == nil)
	c.Eq([3]int{1, 0, 1}, [3]int{tries, acks, releases}, "an already cancelled context must not reserve again")

	got, finish = PrepareNotice(context.Background(), body, source, nil)
	c.Eq(body+"\n\n"+notice, got)
	c.True(finish != nil)
	finish(true)
	finish(false)
	finish(true)
	c.Eq([3]int{2, 1, 1}, [3]int{tries, acks, releases}, "the retry can only be settled once")
	got, finish = PrepareNotice(context.Background(), body, source, nil)
	c.Eq(body, got)
	c.True(finish == nil)
}
