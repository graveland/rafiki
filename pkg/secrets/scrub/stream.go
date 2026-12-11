package scrub

// Stream scrubs text that arrives in pieces. Write returns only the prefix it
// can prove contains no partial form; Flush returns what is left once no more
// text is coming.
//
// A form can straddle any chunk boundary, so Write holds back the longest
// suffix that could still begin a form (the automaton state's proper-prefix
// depth) and, when a complete form would cross the emission point, everything
// from that form's start. Text that cannot begin a form is released at once,
// which is what keeps a running job's last line visible.
type Stream struct {
	s    *Scrubber
	held []byte
}

// NewStream returns a Stream over s. A nil s makes every Write a passthrough.
func NewStream(s *Scrubber) *Stream {
	return &Stream{s: s}
}

// Write appends chunk and returns the text safe to emit now.
func (st *Stream) Write(chunk string) string {
	if st.s == nil {
		return chunk
	}
	buf := make([]byte, 0, len(st.held)+len(chunk))
	buf = append(buf, st.held...)
	buf = append(buf, chunk...)

	info, state := st.s.scan(buf)
	safe := len(buf) - st.s.holdDepth(state)
	if safe < 0 {
		safe = 0
	}
	if safe > 0 {
		// Lowering safe can expose another crossing form, so settle the
		// boundary before emitting anything.
		for changed := true; changed; {
			changed = false
			for i := 0; i < safe; i++ {
				if m := info[i]; m.length > 0 && i+int(m.length) > safe {
					safe = i
					changed = true
					break
				}
			}
		}
	}
	st.held = append(st.held[:0], buf[safe:]...)
	return st.s.Scrub(string(buf[:safe]))
}

// Buffered is how many bytes Write is holding for the next call, so a one-shot
// caller such as a job-output poll can report where the reader must resume.
func (st *Stream) Buffered() int {
	return len(st.held)
}

// Flush scrubs and returns everything still held.
func (st *Stream) Flush() string {
	if st.s == nil {
		st.held = nil
		return ""
	}
	if len(st.held) == 0 {
		return ""
	}
	out := st.s.Scrub(string(st.held))
	st.held = nil
	return out
}
