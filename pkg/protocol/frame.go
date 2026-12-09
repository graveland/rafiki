// Package protocol — JSONL framing primitives.
//
// Frames are newline-delimited. The only byte that splits frames is '\n' (0x0A).
// Unicode line-separator U+2028 and paragraph-separator U+2029 are NOT split
// points; they appear as multi-byte UTF-8 sequences inside JSON strings and
// must be left intact. Trailing '\r' before '\n' is accepted and stripped.

package protocol

import (
	"bufio"
	"bytes"
	"errors"
	"io"
)

// MaxFrameBytes is the protocol-wide per-frame size cap. Every frame reader
// enforces it, including the terminating LF, so no writer may emit a larger frame — response
// payloads that aggregate history (GetRecent) must be trimmed to fit.
const MaxFrameBytes = 16 << 20

// ErrFrameTooLarge is returned by ReadFrame when a frame exceeds the
// reader's configured maxBytes. The oversized frame is DISCARDED whole and
// the reader resynchronises on the next '\n', so a subsequent ReadFrame
// returns the frame after it — a caller that must stay alive (a child's
// stdin pump, its stdout reader) can report one bad frame and keep reading
// instead of tearing the child down. That resync is the whole reason this
// is a sentinel error rather than a fatal one.
var ErrFrameTooLarge = errors.New("frame too large")

// FrameReader reads LF-terminated frames from an underlying reader, enforcing
// a hard per-frame size cap. It only splits on '\n'; Unicode line-separator
// characters inside JSON payload are not treated as frame boundaries.
type FrameReader struct {
	r        *bufio.Reader
	maxBytes int
	buf      bytes.Buffer
}

// internalBufferSize is the initial size of the bufio.Reader backing each
// FrameReader. bufio.ReadSlice grows the buffer automatically, so this is just
// the starting allocation.
const internalBufferSize = 64 * 1024

// NewFrameReader creates a FrameReader that reads from r and rejects any
// single frame larger than maxBytes.
func NewFrameReader(r io.Reader, maxBytes int) *FrameReader {
	return &FrameReader{
		r:        bufio.NewReaderSize(r, internalBufferSize),
		maxBytes: maxBytes,
	}
}

// ReadFrame returns the next JSONL frame with the trailing '\n' (and optional
// '\r') removed. It returns (nil, io.EOF) only when the underlying reader is
// exhausted and no partial data remained. A partial frame at EOF (no trailing
// newline) is returned as a final frame on one call, then io.EOF on the next.
//
// A frame larger than maxBytes is discarded whole: the reader drains to the
// next '\n' without accumulating, returns ErrFrameTooLarge, and is left
// positioned at the following frame. Nothing is ever returned half a frame.
func (f *FrameReader) ReadFrame() ([]byte, error) {
	f.buf.Reset()
	tooLarge := false
	for {
		chunk, err := f.r.ReadSlice('\n')
		if len(chunk) > 0 {
			switch {
			case tooLarge:
				// Already over the cap: keep draining, never accumulate, so a
				// hostile or accidental multi-gigabyte line costs I/O but not
				// memory.
			case f.buf.Len()+len(chunk) > f.maxBytes:
				tooLarge = true
				f.buf.Reset()
			default:
				f.buf.Write(chunk)
			}
		}
		if err == bufio.ErrBufferFull {
			// Internal buffer filled before '\n' — keep accumulating.
			continue
		}
		if err == nil {
			if tooLarge {
				return nil, ErrFrameTooLarge
			}
			// Complete frame ending in '\n'.
			line := f.buf.Bytes()
			line = line[:len(line)-1] // drop trailing \n
			if len(line) > 0 && line[len(line)-1] == '\r' {
				line = line[:len(line)-1]
			}
			out := make([]byte, len(line))
			copy(out, line)
			return out, nil
		}
		if err == io.EOF {
			if tooLarge {
				return nil, ErrFrameTooLarge
			}
			if f.buf.Len() > 0 {
				// Partial frame without a terminating newline — return it once,
				// then the caller will get io.EOF on the next call.
				line := f.buf.Bytes()
				if len(line) > 0 && line[len(line)-1] == '\r' {
					line = line[:len(line)-1]
				}
				out := make([]byte, len(line))
				copy(out, line)
				f.buf.Reset()
				return out, nil
			}
			return nil, io.EOF
		}
		return nil, err
	}
}

// FrameBytes counts a payload and its line terminator as read by FrameReader.
func FrameBytes(payload []byte) int { return len(payload) + 1 }

// WriteFrame writes one JSONL frame: payload followed by '\n'.
// payload must not itself contain '\n'.
func WriteFrame(w io.Writer, payload []byte) error {
	if _, err := w.Write(payload); err != nil {
		return err
	}
	_, err := w.Write([]byte{'\n'})
	return err
}
