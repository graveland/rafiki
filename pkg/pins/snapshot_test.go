// SPDX-License-Identifier: Apache-2.0

package pins

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/multigres/testkit/assert"
)

func TestPinSnapshotV1Literal(t *testing.T) {
	c := assert.NewAborting(t)
	const fixture = `{"version":1,"operator":"## Pinned instructions\n\n verbatim ✓\n","agent":"","entries":[{"pin":{"id":"pin_1","child_id":"child","owner_user_id":"owner","source":"operator","kind":"memory","body":"","path":"memory.path","why":"keep","created_at":"2026-12-13T12:03:00Z"},"text":" verbatim ✓\n","marker":""}],"over_budget":null}`
	got, err := DecodeSnapshot([]byte(fixture), "child")
	c.NoError(err)
	c.Eq(" verbatim ✓\n", got.Entries[0].Text)
	c.Eq("memory.path", got.Entries[0].Pin.Path)
	c.Eq(time.Date(2026, 12, 13, 12, 3, 0, 0, time.UTC), got.Entries[0].Pin.CreatedAt)
	for _, input := range []string{
		`{}`, `null`, `[]`, `{"Operator":"","Agent":"","Entries":null,"OverBudget":null}`,
		strings.Replace(fixture, `"version":1,`, "", 1),
		strings.Replace(fixture, `"version":1`, `"version":2`, 1),
		strings.Replace(fixture, `"version":1`, `"version":1,"version":1`, 1),
		strings.Replace(fixture, `"agent":""`, `"agent":null`, 1),
		strings.Replace(fixture, `"agent":"",`, "", 1),
		strings.Replace(fixture, `"why":"keep",`, "", 1),
		strings.Replace(fixture, `"path":`, `"pth":`, 1),
		strings.Replace(fixture, `"source":"operator"`, `"source":"unknown"`, 1),
		strings.Replace(fixture, `"text":" verbatim`, `"text":" different`, 1),
	} {
		s, err := DecodeSnapshot([]byte(input), "child")
		c.True(errors.Is(err, ErrSnapshot), "%s", input)
		c.EqDeep(Snapshot{}, s)
	}
	_, err = DecodeSnapshot([]byte(fixture), "foreign")
	c.True(errors.Is(err, ErrSnapshot))
	_, err = DecodeSnapshot([]byte(`{"version":1,"operator":"","agent":"","entries":null,"over_budget":null}`), "child")
	c.NoError(err)
}

func TestPinHistoricalRecheck(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := t.Context()
	policy := Policy{Check: func(context.Context, string) error { return nil }}
	policy.ResolveMemory = func(context.Context, Pin) (string, string, error) { return "historical-value", "", nil }
	launch, err := policy.BuildLaunch(ctx, []Pin{
		{ID: "pin-sensitive", ChildID: "child", Source: SourceOperator, Kind: KindMemory, Path: "memory.sensitive", Why: "why-sensitive"},
		{ID: "another", ChildID: "child", Source: SourceAgent, Kind: KindText, Body: "unchanged"},
	})
	c.NoError(err)
	before := launch.Snapshot()
	policy.ResolveMemory = func(context.Context, Pin) (string, string, error) {
		t.Fatal("read current memory for a historical snapshot")
		return "", "", nil
	}
	policy.Check = func(_ context.Context, value string) error {
		if strings.Contains(value, "sensitive") || strings.Contains(value, "historical-value") {
			return ErrSecret
		}
		return nil
	}
	safe, err := policy.Recheck(ctx, before)
	c.NoError(err)
	c.Eq("[pin: contains a secret value]", safe.Entries[0].Text)
	c.Eq("", safe.Entries[0].Pin.ID)
	c.Eq("", safe.Entries[0].Pin.Path)
	c.Eq("", safe.Entries[0].Pin.Why)
	c.True(strings.Contains(safe.Section(), "unchanged"))
	c.False(strings.Contains(safe.Section(), "historical-value"))
	c.EqDeep(launch.Snapshot(), before)
	// A secret visible only across framing is withheld, not silently displayed.
	policy.Check = func(_ context.Context, value string) error {
		if strings.Contains(value, "\n\nunchanged") {
			return ErrSecret
		}
		return nil
	}
	safe, err = policy.Recheck(ctx, before)
	c.True(errors.Is(err, ErrSecret))
	c.EqDeep(Snapshot{}, safe)
	outage := errors.New("check backend unavailable")
	policy.Check = func(context.Context, string) error { return outage }
	safe, err = policy.Recheck(ctx, before)
	c.True(errors.Is(err, outage))
	c.EqDeep(Snapshot{}, safe)
}
