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

func TestPinSnapshotWithheldLiteral(t *testing.T) {
	const fixture = `{"version":2,"operator":"[pin section withheld: contains a secret value]","agent":"","entries":null,"over_budget":null,"withheld":true}`
	t.Run("valid_withheld", func(t *testing.T) {
		c := assert.NewAborting(t)
		got, err := DecodeSnapshot([]byte(fixture), "child")
		c.NoError(err)
		c.EqDeep(Snapshot{Operator: "[pin section withheld: contains a secret value]", Withheld: true}, got)
	})
	// Each refusal is otherwise valid when its individual guard is removed.
	// In particular, [] is non-null even though its length is zero.
	for _, tc := range []struct{ name, raw string }{
		{"v1_withheld", `{"version":1,"operator":"[pin section withheld: contains a secret value]","agent":"","entries":null,"over_budget":null,"withheld":true}`},
		{"v1_explicit_false", `{"version":1,"operator":"","agent":"","entries":null,"over_budget":null,"withheld":false}`},
		{"v2_withheld_agent", `{"version":2,"operator":"[pin section withheld: contains a secret value]","agent":"unexpected note","entries":null,"over_budget":null,"withheld":true}`},
		{"v2_withheld_entries", `{"version":2,"operator":"[pin section withheld: contains a secret value]","agent":"","entries":[],"over_budget":null,"withheld":true}`},
		{"v2_withheld_over_budget", `{"version":2,"operator":"[pin section withheld: contains a secret value]","agent":"","entries":null,"over_budget":[],"withheld":true}`},
		{"v2_withheld_operator", `{"version":2,"operator":"unexpected marker","agent":"","entries":null,"over_budget":null,"withheld":true}`},
		{"v2_non_withheld_null_entries", `{"version":2,"operator":"","agent":"","entries":null,"over_budget":null}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewAborting(t)
			got, err := DecodeSnapshot([]byte(tc.raw), "child")
			c.True(errors.Is(err, ErrSnapshot), "got error %v, want ErrSnapshot", err)
			c.EqDeep(Snapshot{}, got)
		})
	}
}

func TestPinBuildLaunchRefusesMixedChildrenBeforeRedaction(t *testing.T) {
	c := assert.NewAborting(t)
	policy := Policy{Check: func(_ context.Context, value string) error {
		if value == "child-a" || value == "child-b" {
			return ErrSecret
		}
		return nil
	}}
	current := []Pin{
		{ID: "first", ChildID: "child-a", Source: SourceOperator, Kind: KindText, Body: "instruction"},
		{ID: "second", ChildID: "child-a", Source: SourceAgent, Kind: KindText, Body: "note"},
	}
	// The pins are valid for one child, and either child's ID is redacted.
	for _, childID := range []string{"child-a", "child-b"} {
		current[0].ChildID, current[1].ChildID = childID, childID
		launch, err := policy.BuildLaunch(t.Context(), current)
		c.NoError(err)
		entries := launch.Snapshot().Entries
		c.Eq(2, len(entries))
		c.Eq("", entries[0].Pin.ChildID)
		c.Eq("", entries[1].Pin.ChildID)
	}
	// Real identities still differ even though their projections would match.
	current[0].ChildID = "child-a"
	launch, err := policy.BuildLaunch(t.Context(), current)
	c.True(errors.Is(err, ErrInvalid), "got error %v, want ErrInvalid", err)
	c.False(launch.Checked())
	c.EqDeep(Snapshot{}, launch.Snapshot())
}

func TestPinRecheckWithheldMarker(t *testing.T) {
	const marker = "[pin section withheld: contains a secret value]"
	historical := Snapshot{Operator: marker, Withheld: true}
	outage := errors.New("check backend unavailable")
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"safe_marker", nil},
		{"flagged_marker", ErrSecret},
		{"checker_outage", outage},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewAborting(t)
			policy := Policy{Check: func(_ context.Context, value string) error {
				c.Eq(marker, value)
				return tc.err
			}}
			got, err := policy.Recheck(t.Context(), historical)
			if tc.err == nil {
				c.NoError(err)
				c.EqDeep(historical, got)
				return
			}
			c.True(errors.Is(err, tc.err), "got error %v, want %v", err, tc.err)
			c.EqDeep(Snapshot{}, got)
		})
	}
}

func TestPinHistoricalRecheck(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := t.Context()
	policy := Policy{CheckMemoryAccess: func(context.Context) error { return nil }, Check: func(context.Context, string) error { return nil }}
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
	c.NoError(err)
	c.EqDeep(Snapshot{Operator: withheldSection, Withheld: true}, safe)
	outage := errors.New("check backend unavailable")
	policy.Check = func(context.Context, string) error { return outage }
	safe, err = policy.Recheck(ctx, before)
	c.True(errors.Is(err, outage))
	c.EqDeep(Snapshot{}, safe)
}

func TestPinRelaunchDemotesNotesThenOperatorMemory(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := t.Context()
	body := map[string]string{"old": "old body", "middle": "m", "new": "n"}
	policy := Policy{
		Check:             func(context.Context, string) error { return nil },
		CheckMemoryAccess: func(context.Context) error { return nil },
		ResolveMemory:     func(_ context.Context, p Pin) (string, string, error) { return body[p.Path], "", nil },
	}
	memory := func(id string) Pin {
		return Pin{ID: id, ChildID: "child", Source: SourceOperator, Kind: KindMemory, Path: id}
	}
	fixed := Pin{ID: "text", ChildID: "child", Source: SourceOperator, Kind: KindText, Body: "  fixed ✓\n"}
	old, middle, newest := memory("old"), memory("middle"), memory("new")
	old.CreatedAt, middle.CreatedAt, newest.CreatedAt = time.Unix(1, 0), time.Unix(2, 0), time.Unix(3, 0)
	a := Pin{ID: "a", ChildID: "child", Source: SourceAgent, Kind: KindText, Body: "a"}
	b := a
	b.ID = "b"
	current := []Pin{fixed, newest, old, b, a, middle}
	c.NoError(policy.Admit(ctx, current, nil))
	body["middle"], body["new"] = strings.Repeat("m", MaxRenderedBytes), strings.Repeat("n", MaxRenderedBytes)
	launch, err := policy.BuildLaunch(ctx, current)
	c.NoError(err)
	snap := launch.Snapshot()
	c.EqDeep([]string{"b", "a", "new", "middle"}, snap.OverBudget)
	c.True(strings.Contains(snap.Operator, fixed.Body))
	c.True(strings.Contains(snap.Operator, body["old"]))
	raw, err := EncodeLaunch(launch)
	c.NoError(err)
	decoded, err := DecodeSnapshot(raw, "child")
	c.NoError(err)
	c.EqDeep(snap.OverBudget, decoded.OverBudget)
	for _, bad := range []string{`["b","a","middle","new"]`, `["b","a","new"]`, `["new","middle","b","a"]`} {
		_, err := DecodeSnapshot([]byte(strings.Replace(string(raw), `["b","a","new","middle"]`, bad, 1)), "child")
		c.True(errors.Is(err, ErrSnapshot), "accepted a malformed demotion list: %s", bad)
	}
	// Check both groups: an ID in the note block and the path of an
	// operator memory entry become secrets after the original launch.
	policy.Check = func(_ context.Context, value string) error {
		if value == "b" || value == "middle" {
			return ErrSecret
		}
		return nil
	}
	projection, err := policy.Recheck(ctx, decoded)
	c.NoError(err)
	c.EqDeep([]string{"a", "new"}, projection.OverBudget)
	c.False(strings.Contains(projection.Section(), "[pin b:"))
	c.False(strings.Contains(projection.Section(), "[pin middle:"))
	c.EqDeep([]string{"b", "a", "new", "middle"}, decoded.OverBudget)
}

func TestPinAdmissionReservesWorstCaseFramingAtMaxCount(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := t.Context()
	var diagnosticSize int
	shortSecret := false
	policy := Policy{
		Check: func(_ context.Context, value string) error {
			// Model a policy that flags a one-byte value; the production
			// scrubber ignores forms shorter than eight bytes.
			if shortSecret && value == "s" {
				return ErrSecret
			}
			return nil
		},
		CheckMemoryAccess: func(context.Context) error { return nil },
		ResolveMemory: func(_ context.Context, p Pin) (string, string, error) {
			if diagnosticSize != 0 {
				size := 256
				if p.ID == "unavailable" {
					size = diagnosticSize
				}
				return "", strings.Repeat("d", size-len("[pin "+p.ID+": ]")), nil
			}
			return "x", "", nil
		},
	}
	fixed := Pin{ID: "fixed", Kind: KindText, Source: SourceOperator}
	short := Pin{ID: "short", Kind: KindText, Source: SourceOperator, Body: "s"}
	mem := Pin{ID: "mem", Kind: KindMemory, Path: "path", Source: SourceOperator}
	unavailable := mem
	unavailable.ID = "unavailable"
	current := []Pin{mem, unavailable, short}
	note := Pin{Kind: KindText, Source: SourceAgent, Body: "n"}
	floor := len(operatorHeading) + len(agentHeading) + len(separator)*(MaxPins+1) + 2*256 + len(marker(short.ID, secretReason))
	for i := range MaxPins - 4 {
		note.ID = strings.Repeat("x", i) + "\r\n"
		size := len(marker(note.ID, overBudgetReason))
		note.Body = strings.Repeat("n", size)
		current = append(current, note)
		floor += size
	}
	fixed.Body = strings.Repeat("f", MaxRenderedBytes-floor)
	c.NoError(policy.Admit(ctx, current, []AdmissionPin{{Pin: fixed, Origin: OriginSpawn}}))
	tooBig := fixed
	tooBig.Body += "f"
	c.True(errors.Is(policy.Admit(ctx, current, []AdmissionPin{{Pin: tooBig, Origin: OriginSpawn}}), ErrLimit))
	current = append(current, fixed)
	// The notes are already as long as their demotions. Both exact-size
	// diagnostics and the new secret marker consume the full reservation.
	shortSecret = true
	for _, size := range []int{256, 257, MaxRenderedBytes} {
		diagnosticSize = size
		launch, err := policy.BuildLaunch(ctx, current)
		c.NoError(err)
		snap := launch.Snapshot()
		c.True(len(snap.Section()) <= MaxRenderedBytes)
		c.True(strings.Contains(snap.Operator, fixed.Body))
		c.True(strings.Contains(snap.Operator, marker(short.ID, secretReason)))
		c.Eq(MaxPins, len(snap.Entries))
		for _, e := range snap.Entries {
			if e.Pin.ID != unavailable.ID {
				continue
			}
			if size == 256 {
				c.Eq(MaxRenderedBytes, len(snap.Section()))
				c.Eq(256, len(e.Text))
			} else {
				c.Eq(unavailableReason, e.Marker)
			}
		}
	}
	_, err := policy.BuildLaunch(ctx, append(current, note))
	c.True(errors.Is(err, ErrLimit), "out-of-contract legacy pin count")
}

func TestPinLegacyExactFitCannotGrowANonemptyMarker(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := t.Context()
	body := "x"
	policy := Policy{
		Check:             func(context.Context, string) error { return nil },
		CheckMemoryAccess: func(context.Context) error { return nil },
		ResolveMemory:     func(context.Context, Pin) (string, string, error) { return body, "", nil },
	}
	fixed := Pin{ID: "fixed", Kind: KindText, Source: SourceOperator, Body: strings.Repeat("f", MaxRenderedBytes-len(operatorHeading)-2*len(separator)-1)}
	memory := Pin{ID: "memory", Kind: KindMemory, Path: "path", Source: SourceOperator}
	legacy := []Pin{fixed, memory}
	// An exact-fit set that could previously be admitted leaves just one
	// byte for memory's replacement; retaining every entry with a marker
	// and preserving fixed text are incompatible for this legacy row set.
	old, err := policy.BuildLaunch(ctx, legacy)
	c.NoError(err)
	c.Eq(MaxRenderedBytes, len(old.Snapshot().Section()))
	c.True(errors.Is(policy.Admit(ctx, legacy, nil), ErrLimit))
	body = strings.Repeat("x", MaxRenderedBytes)
	_, err = policy.BuildLaunch(ctx, legacy)
	c.True(errors.Is(err, ErrLimit))
	policy.Check = func(_ context.Context, value string) error {
		if value == "x" {
			return ErrSecret
		}
		return nil
	}
	withheld, err := policy.Recheck(ctx, old.Snapshot())
	c.True(errors.Is(err, ErrLimit))
	c.EqDeep(Snapshot{}, withheld)
}
