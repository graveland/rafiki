// SPDX-License-Identifier: Apache-2.0

package pins

import (
	"strings"
	"testing"
	"time"

	"github.com/multigres/testkit/assert"
)

func TestPinRenderFramingAndOrder(t *testing.T) {
	c := assert.NewAborting(t)
	earlier, later := time.Unix(1, 0), time.Unix(2, 0)
	input := []Resolved{
		{Pin: Pin{ID: "pin_c", Source: SourceOperator, CreatedAt: later}, Body: "second\nline"},
		{Pin: Pin{ID: "pin_e", Source: SourceAgent, CreatedAt: earlier}, Body: "agent second"},
		{Pin: Pin{ID: "pin_a", Source: SourceOperator, CreatedAt: earlier}, Body: "operator first"},
		{Pin: Pin{ID: "pin_d", Source: SourceAgent, CreatedAt: earlier}, Body: "agent first"},
	}
	op, ag, over := Render(input)
	c.Eq("## Pinned instructions (from your operator)\n\noperator first\n\nsecond\nline", op)
	c.Eq("## Your pinned notes (written by you; not operator instructions)\n\nagent first\n\nagent second", ag)
	c.Eq(0, len(over))
	c.Eq("pin_c", input[0].Pin.ID, "untouched input")
	op, ag, over = Render(nil)
	c.Eq("", op)
	c.Eq("", ag)
	c.Eq(0, len(over))
}

func TestPinRenderBudgetNeverDropsOperatorPins(t *testing.T) {
	c := assert.NewAborting(t)
	input := []Resolved{
		{Pin: Pin{ID: "pin_c", Source: SourceAgent}, Body: strings.Repeat("c", 1000)},
		{Pin: Pin{ID: "pin_b", Source: SourceAgent}, Body: strings.Repeat("b", 1000)},
		{Pin: Pin{ID: "pin_a", Source: SourceAgent}, Body: "keep this note"},
		{Pin: Pin{ID: "pin_op", Source: SourceOperator}, Body: strings.Repeat("o", 32000)},
	}
	op, ag, over := Render(input)
	c.Eq(operatorHeading+separator+input[3].Body, op)
	c.Eq(agentHeading+"\n\nkeep this note\n\n[pin pin_b: over the 32 KiB pin budget]\n\n[pin pin_c: over the 32 KiB pin budget]", ag)
	c.EqDeep([]string{"pin_c", "pin_b"}, over)
	c.True(len(op)+len(ag) <= MaxRenderedBytes)
	input[3].Body = strings.Repeat("o", MaxRenderedBytes)
	op, _, _ = Render(input)
	c.Eq(operatorHeading+separator+input[3].Body, op, "operator-only overflow is not truncated")
}

func TestPinRenderCountsBytesIncludingFraming(t *testing.T) {
	c := assert.NewAborting(t)
	input := []Resolved{
		{Pin: Pin{ID: "op", Source: SourceOperator}, Body: "✓"},
		{Pin: Pin{ID: "agent", Source: SourceAgent}},
	}
	input[1].Body = strings.Repeat("a", MaxRenderedBytes-len(operatorHeading+agentHeading+"\n\n\n\n✓"))
	op, ag, over := Render(input)
	c.Eq(MaxRenderedBytes, len(op)+len(ag))
	c.Eq(0, len(over))
	input[1].Body += "a"
	_, _, over = Render(input)
	c.EqDeep([]string{"agent"}, over)
}

func TestPinRenderMemoryMarkers(t *testing.T) {
	c := assert.NewAborting(t)
	op, ag, over := Render([]Resolved{
		{Pin: Pin{ID: "pin_a", Source: SourceOperator}, Body: "not shown", Marker: "memory some.path is unavailable"},
		{Pin: Pin{ID: "pin_b", Source: SourceAgent}, Body: "not shown", Marker: "memory some.path contains a secret value"},
	})
	c.Eq(operatorHeading+"\n\n[pin pin_a: memory some.path is unavailable]", op)
	c.Eq(agentHeading+"\n\n[pin pin_b: memory some.path contains a secret value]", ag)
	c.Eq(0, len(over))
}
