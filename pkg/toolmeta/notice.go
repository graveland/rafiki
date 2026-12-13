package toolmeta

import (
	"context"
	"log/slog"
	"sync"
	"unicode/utf8"
)

// MaxNoticeSize leaves room for a full 32 KiB pin render and its outer framing
// (and a small meter warning). Count UTF-8 bytes, including all delimiters.
const MaxNoticeSize = 33 * 1024

// NoticeSource non-blockingly reserves whole notice(s) of at most maxBytes for
// one caller. A reservation excludes other claims of the same entries even
// across faces/sessions. Return "", nil when none fit or a claim is in flight.
// finish(true) removes only the reserved entries; finish(false) releases them
// for retry. Neither may discard entries enqueued or replaced in the interim.
// Implementations must be concurrent-safe; finish must not need a live ctx.
type NoticeSource func(ctx context.Context, maxBytes int) (text string, finish func(delivered bool))

// NoticePreparer is the optional tool-set capability used at the agent loop's
// ordered write boundary. Wrappers around the tool set must forward it.
type NoticePreparer interface {
	PrepareToolNotice(context.Context, string) (string, func(bool))
}

// PrepareNotice is shared by the two delivery faces. It clips only the body,
// never the notice. A source violating the size/encoding contract is released
// without consuming the notice or altering the tool's ordinary result.
// Callers must finish every returned claim, even on failure.
func PrepareNotice(ctx context.Context, body string, source NoticeSource, scrub func(string) string) (string, func(bool)) {
	if source == nil || ctx.Err() != nil {
		return body, nil
	}
	notice, finish := source(ctx, MaxNoticeSize)
	if finish == nil {
		if notice != "" {
			slog.Warn("tool notice source returned text without a claim")
		}
		return body, nil
	}
	var once sync.Once
	settle := func(delivered bool) { once.Do(func() { finish(delivered) }) }
	prepared := false
	defer func() {
		if !prepared {
			settle(false)
		}
	}()
	if notice == "" || ctx.Err() != nil {
		return body, nil
	}
	if len(notice) > MaxNoticeSize || !utf8.ValidString(notice) {
		slog.Warn("tool notice retained: invalid encoding or size", "bytes", len(notice))
		return body, nil
	}
	original := body
	if scrub != nil {
		notice = scrub(notice)
		body = scrub(body)
	}
	if notice == "" || len(notice) > MaxNoticeSize || !utf8.ValidString(notice) {
		slog.Warn("tool notice retained: invalid encoding or size after scrubbing", "bytes", len(notice))
		return original, nil
	}
	const separator = "\n\n"
	prepared = true
	return clipText(body, MaxToolResultSize-len(separator)-len(notice)) + separator + notice, settle
}
