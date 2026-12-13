// SPDX-License-Identifier: Apache-2.0

package pins

import (
	"context"
	"errors"
	"unicode/utf8"
)

var (
	ErrLimit          = errors.New("pins: pin count or rendered byte budget exceeded")
	ErrSource         = errors.New("pins: invalid source")
	ErrInvalid        = errors.New("pins: invalid pin")
	ErrPolicy         = errors.New("pins: missing pin policy or unchecked snapshot")
	ErrSecret         = errors.New("pins: secret value in pin")
	ErrActiveConflict = errors.New("pins: launch activation lost ownership or generation CAS")
	ErrLaunchConflict = errors.New("pins: launch ID already bound to a different snapshot")
)

// Policy must be bound to the destination child's effective memory-read
// capability, non-admin owner, and secret set. ResolveMemory returns a
// diagnostic marker for unavailable memory, but an error for denied access or
// a backend failure. Check wraps refuseSecretInput, mapping secret matches to
// ErrSecret (an infrastructure error must not masquerade as a marker).
type Policy struct {
	ResolveMemory func(context.Context, Pin) (body, marker string, err error)
	Check         func(context.Context, string) error
}

// RenderedPin is exactly what appeared in the launch, including substitutions.
// Pin.Body is always empty; Text is the emitted body or diagnostic line.
type RenderedPin struct {
	Pin          Pin
	Text, Marker string
}

// Snapshot holds an exact checked prompt section and its per-pin membership.
// BuildLaunch creates a saveable Launch from checked bytes. An empty snapshot is
// meaningful and distinct from a missing artifact.
type Snapshot struct {
	Operator, Agent string
	Entries         []RenderedPin
	OverBudget      []string
}

func (s Snapshot) Section() string { return Join(s.Operator, s.Agent) }

// Launch is an immutable prepared snapshot.
// Snapshot returns a copy so the caller cannot alter what was checked.
type Launch struct {
	snapshot Snapshot
	checked  bool
}

func (l Launch) Snapshot() Snapshot {
	s := l.snapshot
	s.Entries = append([]RenderedPin(nil), s.Entries...)
	s.OverBudget = append([]string(nil), s.OverBudget...)
	return s
}

func (l Launch) Checked() bool { return l.checked }

// BuildLaunch resolves each memory once and checks exactly the bytes returned
// for launch. If replacement cannot make the section fit, fail the launch.
func (p Policy) BuildLaunch(ctx context.Context, current []Pin) (Launch, error) {
	snap, err := p.prepare(ctx, current, nil, true)
	if err != nil {
		return Launch{}, err
	}
	return Launch{snap, true}, nil
}

// Admit checks the full prospective section without budget demotion. Newly
// written pins containing secrets are refused, not persisted as markers.
func (p Policy) Admit(ctx context.Context, current, added []Pin) error {
	_, err := p.prepare(ctx, current, added, false)
	return err
}

func (p Policy) prepare(ctx context.Context, current, added []Pin, launch bool) (Snapshot, error) {
	if len(current)+len(added) > MaxPins {
		return Snapshot{}, ErrLimit
	}
	if p.Check == nil {
		return Snapshot{}, ErrPolicy
	}
	resolved := make([]Resolved, 0, len(current)+len(added))
	for i, pin := range append(append([]Pin(nil), current...), added...) {
		if pin.Source != SourceAgent && pin.Source != SourceOperator {
			return Snapshot{}, ErrSource
		}
		fresh := i >= len(current)
		// Metadata is also persisted/displayed; never write or expose a secret in it.
		for _, field := range []string{pin.ID, pin.Path, pin.Why} {
			if !utf8.ValidString(field) {
				return Snapshot{}, ErrInvalid
			}
			if err := p.Check(ctx, field); err != nil {
				return Snapshot{}, err
			}
		}
		r := Resolved{Pin: pin}
		switch pin.Kind {
		case KindText:
			if pin.Body == "" || pin.Path != "" {
				return Snapshot{}, ErrInvalid
			}
			r.Body = pin.Body
		case KindMemory:
			if pin.Body != "" || pin.Path == "" {
				return Snapshot{}, ErrInvalid
			}
			if p.ResolveMemory == nil {
				return Snapshot{}, ErrPolicy
			}
			body, marker, err := p.ResolveMemory(ctx, pin)
			if err != nil {
				return Snapshot{}, err
			}
			r.Body, r.Marker = body, marker
		default:
			return Snapshot{}, ErrInvalid
		}
		if !utf8.ValidString(r.Body) || !utf8.ValidString(r.Marker) {
			return Snapshot{}, ErrInvalid
		}
		if err := p.Check(ctx, r.Body); err != nil {
			if fresh || !errors.Is(err, ErrSecret) {
				return Snapshot{}, err
			}
			r.Marker = "contains a secret value"
		}
		if err := p.Check(ctx, r.Marker); err != nil {
			return Snapshot{}, err
		}
		resolved = append(resolved, r)
	}
	snap, err := render(resolved, launch)
	if err != nil {
		return Snapshot{}, err
	}
	section := snap.Section()
	if len(section) > MaxRenderedBytes {
		return Snapshot{}, ErrLimit
	}
	if err := p.Check(ctx, section); err != nil {
		return Snapshot{}, err
	}
	return snap, nil
}
