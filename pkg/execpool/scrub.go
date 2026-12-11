package execpool

import (
	"go.graveland.dev/rafiki/pkg/executorclient"
	"go.graveland.dev/rafiki/pkg/executorpb"
	"go.graveland.dev/rafiki/pkg/secrets/scrub"
	"go.graveland.dev/rafiki/pkg/toolmeta"
)

// ScrubberFunc returns the scrubber for one executor owner (user id). It is
// called on every result; implementations cache. Nil or a nil return means no
// scrubbing.
type ScrubberFunc func(ownerUserID string) *scrub.Scrubber

// SetScrubber installs the per-owner scrubber lookup. It is stored atomically
// because it is installed after the pool starts serving connections.
func (p *Pool) SetScrubber(f ScrubberFunc) {
	if f == nil {
		p.scrubber.Store(nil)
		return
	}
	p.scrubber.Store(&f)
}

// scrubberFor resolves the current scrubber for an owner. An empty owner means
// an unowned executor, which is never scrubbed: there is no user whose secrets
// it could be leaking.
func (p *Pool) scrubberFor(ownerUserID string) *scrub.Scrubber {
	if p == nil || ownerUserID == "" {
		return nil
	}
	f := p.scrubber.Load()
	if f == nil {
		return nil
	}
	return (*f)(ownerUserID)
}

// ScrubFor returns the current scrub function for executorID's owner, or
// identity when that executor has no owner or no scrubber is installed. It is
// for callers of ConnectClientFor that read tool output themselves.
func (p *Pool) ScrubFor(executorID string) func(string) string {
	owner := ""
	p.mu.RLock()
	if lc, ok := p.live[executorID]; ok {
		owner = lc.executor.OwnerUserID
	}
	p.mu.RUnlock()
	if s := p.scrubberFor(owner); s != nil {
		return s.Scrub
	}
	return func(v string) string { return v }
}

// scrubber is the scrubber currently applicable to this connection, resolved
// per call so a value written after the connection was made is covered.
func (c *executorClient) scrubber() *scrub.Scrubber {
	if c == nil || c.scrubLookup == nil {
		return nil
	}
	return c.scrubLookup()
}

// decodeResult scrubs the result before handing it to the tool layer. Text
// blocks are scrubbed one at a time, and then the decoded Result.Text is
// scrubbed again: DecodeResult concatenates the blocks, so a form split across
// two adjacent blocks only becomes contiguous in the concatenation.
func (c *executorClient) decodeResult(res *executorpb.Result) toolmeta.Result {
	s := c.scrubber()
	if s != nil {
		for _, block := range res.GetContent() {
			if text, ok := block.GetBlock().(*executorpb.ContentBlock_Text); ok {
				text.Text = s.Scrub(text.Text)
			}
		}
	}
	result := executorclient.DecodeResult(res.GetContent())
	if s != nil {
		result.Text = s.Scrub(result.Text)
	}
	return result
}

// scrubText applies the connection's scrubber to one string that is bound for
// a model prompt, a tool result or the store, leaving it unchanged when no
// scrubber is installed. It is for executor results that are not an Execute
// Result: project instruction text, project skill metadata and skill bodies all
// terminate in the fundi prompt or a tool result, so a value an agent wrote
// into CLAUDE.md or a project SKILL.md would otherwise reach the LLM request
// and the conversation capture in plaintext.
func (c *executorClient) scrubText(s string) string {
	if sc := c.scrubber(); sc != nil {
		return sc.Scrub(s)
	}
	return s
}

// failureError scrubs the executor's message before wrapping it, because a
// tool error is still output.
func (c *executorClient) failureError(f *executorpb.Failure) error {
	if s := c.scrubber(); s != nil && f.GetMessage() != "" {
		return failureError(&executorpb.Failure{
			Code:    f.GetCode(),
			Message: s.Scrub(f.GetMessage()),
		})
	}
	return failureError(f)
}

// scrubJobData applies the connection's scrubber to one poll of job output. A
// running job holds back the tail a form could still complete into, and the
// caller must report a Total shortened by exactly those bytes so the next poll
// resumes before them. A finished job's output is scrubbed whole.
func (c *executorClient) scrubJobData(data string, total int64, exited bool) (string, int64) {
	s := c.scrubber()
	if s == nil {
		return data, total
	}
	if exited {
		return s.Scrub(data), total
	}
	st := scrub.NewStream(s)
	out := st.Write(data)
	return out, total - int64(st.Buffered())
}
