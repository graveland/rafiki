// SPDX-License-Identifier: Apache-2.0

package tools

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"testing"

	"github.com/multigres/testkit/assert"
)

// scrubSecretValue is the value the fake scrubber hides in these tests.
const scrubSecretValue = "s3cr3t-value-123"

// recordingScrubber is a scrub function that records every string it was asked
// to hide, so a test can prove the seam was actually consulted rather than that
// the text happened not to need it.
type recordingScrubber struct {
	mu   sync.Mutex
	seen []string
}

func (r *recordingScrubber) scrub(s string) string {
	r.mu.Lock()
	r.seen = append(r.seen, s)
	r.mu.Unlock()
	return strings.ReplaceAll(s, scrubSecretValue, "[secret:github.token]")
}

func (r *recordingScrubber) saw(needle string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, s := range r.seen {
		if strings.Contains(s, needle) {
			return true
		}
	}
	return false
}

// scrubPanicTool panics with a value the test controls, under a plain name.
type scrubPanicTool struct{ panicValue string }

func (scrubPanicTool) Name() string        { return "scrub_panic" }
func (scrubPanicTool) Description() string { return "" }
func (scrubPanicTool) InputSchema() Schema { return Schema{Type: "object"} }
func (p scrubPanicTool) Execute(context.Context, ToolInput) (ToolResult, error) {
	panic(p.panicValue)
}

// TestSecretScrubToolPanicLog pins the registry's panic recovery: the value a
// tool panicked with is scrubbed before it is logged AND before it becomes the
// failed result the model reads.
func TestSecretScrubToolPanicLog(t *testing.T) {
	c := assert.NewAborting(t)
	logged := captureSlog(t)
	rec := &recordingScrubber{}

	r := NewRegistry()
	r.SetScrub(rec.scrub)
	r.Register(scrubPanicTool{panicValue: "boom " + scrubSecretValue})

	_, err := r.Execute(context.Background(), "scrub_panic", json.RawMessage(`{}`))
	c.Require().Error(err, "a panic must be reported as a failed tool result")
	c.True(rec.saw(scrubSecretValue), "the registry never asked the scrubber about the panic value: saw %q", rec.seen)
	c.False(strings.Contains(err.Error(), scrubSecretValue),
		"the failed result still carries the value: %q", err.Error())
	c.StrContains(err.Error(), "[secret:github.token]", "the failed result carries the marker instead, got")
	c.StrContains(err.Error(), "scrub_panic", "the failed result still names the tool, got")

	c.True(strings.Contains(logged.String(), "[secret:github.token]"),
		"the log record carries no marker, got %q", logged.String())
	c.False(strings.Contains(logged.String(), scrubSecretValue),
		"the log record still carries the value: %q", logged.String())
}

// TestSecretScrubBashRunErrorLog pins the bash tool's run-error logging: the
// command it names is scrubbed with the owner's set before the record is
// emitted. The wait-delay branch is the reachable one of the two sites, and both
// call the same helper.
func TestSecretScrubBashRunErrorLog(t *testing.T) {
	c := assert.NewAborting(t)
	sleepArg := uniqueSleepArg()
	needle := "sleep " + sleepArg
	t.Cleanup(func() { killSurvivors(t, needle) })
	logged := captureSlog(t)
	rec := &recordingScrubber{}

	tool, err := (&BashBlueprint{}).Materialize(ToolOpts{
		OutputPolicy: OutputPolicy{Budget: 30000, SpillDir: t.TempDir()},
		Cwd:          t.TempDir(),
		Scrub:        rec.scrub,
	})
	c.Require().NoError(err, "Materialize")
	_, err = tool.Execute(context.Background(), ToolInput(json.RawMessage(
		`{"command":"echo `+scrubSecretValue+`; sleep `+sleepArg+` &"}`)))
	c.NoError(err, "a successful command that backgrounded a process is not a tool error")

	c.True(rec.saw(scrubSecretValue), "the bash tool never asked the scrubber about the command: saw %q", rec.seen)
	c.StrContains(logged.String(), "[secret:github.token]", "the log record carries no marker, got")
	c.False(strings.Contains(logged.String(), scrubSecretValue),
		"the log record still carries the value: %q", logged.String())
}
