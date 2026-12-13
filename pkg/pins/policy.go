// SPDX-License-Identifier: Apache-2.0

package pins

import (
	"context"
	"errors"
	"unicode/utf8"
)

var (
	ErrMemoryUnavailable = errors.New("pins: memory unavailable")
	ErrLaunchLimit       = errors.New("pins: launch retention limit; reconcile outstanding generations")
	ErrAdmissionConflict = errors.New("pins: live pins changed during admission; retry")
	ErrSnapshot          = errors.New("pins: malformed or unsupported launch snapshot")
	ErrLimit             = errors.New("pins: pin count or rendered byte budget exceeded")
	ErrSource            = errors.New("pins: invalid source")
	ErrInvalid           = errors.New("pins: invalid pin")
	ErrPolicy            = errors.New("pins: missing pin policy or unchecked snapshot")
	ErrSecret            = errors.New("pins: secret value in pin")
	ErrActiveConflict    = errors.New("pins: launch activation lost ownership or generation CAS")
	ErrLaunchConflict    = errors.New("pins: launch ID already bound to a different snapshot")
)

// Policy must be bound to the destination child's effective memory-read
// capability, non-admin owner, and secret set. CheckMemoryAccess is required
// before processing any memory pin, even if no body will be read or shown.
// ResolveMemory must read as that owner, returning a
// diagnostic marker for unavailable memory, but an error for denied access or
// a backend failure. Check wraps refuseSecretInput, mapping secret matches to
// ErrSecret (an infrastructure error must not masquerade as a marker).
type Policy struct {
	CheckMemoryAccess func(context.Context) error
	ResolveMemory     func(context.Context, Pin) (body, marker string, err error)
	Check             func(context.Context, string) error
}

// RenderedPin is exactly what appeared in the launch, including substitutions.
// Pin.Body is always empty; Text is the emitted body or diagnostic line.
type RenderedPin struct {
	Pin    Pin    `json:"pin"`
	Text   string `json:"text"`
	Marker string `json:"marker"`
}

// Snapshot holds an exact checked prompt section and its per-pin membership.
// BuildLaunch creates a saveable Launch from checked bytes. An empty snapshot is
// meaningful and distinct from a missing artifact.
type Snapshot struct {
	Operator   string        `json:"operator"`
	Agent      string        `json:"agent"`
	Entries    []RenderedPin `json:"entries"`
	OverBudget []string      `json:"over_budget"`
	// Withheld means no individual pin was shown, not a confirmed empty set.
	Withheld bool `json:"withheld,omitzero"`
}

func (s Snapshot) Section() string { return Join(s.Operator, s.Agent) }

// Launch is an immutable prepared snapshot.
// Snapshot returns a copy so the caller cannot alter what was checked.
type Launch struct {
	snapshot Snapshot
	childID  string // internal staging binding, never encoded or projected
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
// for launch. Admission guarantees the fallback fits for newly admitted sets.
func (p Policy) BuildLaunch(ctx context.Context, current []Pin) (Launch, error) {
	var childID string
	if len(current) != 0 {
		childID = current[0].ChildID
		for _, pin := range current[1:] {
			if pin.ChildID != childID {
				return Launch{}, ErrInvalid
			}
		}
	}
	snap, err := p.prepare(ctx, current, nil, true, true)
	if err != nil {
		return Launch{}, err
	}
	return Launch{snapshot: snap, childID: childID, checked: true}, nil
}

// Admit checks the fallback reserve and the prospective render. A spawn batch
// can demote; the individual pin tool may insist on the undemoted size.
// Fresh secret input and a composed secret at admission are always refused.
func (p Policy) Admit(ctx context.Context, current []Pin, added []AdmissionPin) error {
	demote := len(added) != 0
	for _, a := range added {
		if a.Origin == OriginPin {
			demote = false
		}
	}
	_, err := p.prepare(ctx, current, added, false, demote)
	return err
}

func (p Policy) prepare(ctx context.Context, current []Pin, added []AdmissionPin, launch, demote bool) (Snapshot, error) {
	if len(current)+len(added) > MaxPins {
		return Snapshot{}, ErrLimit
	}
	if p.Check == nil {
		return Snapshot{}, ErrPolicy
	}
	resolved := make([]Resolved, 0, len(current)+len(added))
	for i := range len(current) + len(added) {
		var pin Pin
		var origin AdmissionOrigin
		fresh := i >= len(current)
		if fresh {
			a := added[i-len(current)]
			pin, origin = a.Pin, a.Origin
			if origin < OriginPin || origin > OriginFork {
				return Snapshot{}, ErrInvalid
			}
		} else {
			pin = current[i]
		}
		if pin.Source != SourceAgent && pin.Source != SourceOperator {
			return Snapshot{}, ErrSource
		}
		if pin.Kind == KindMemory {
			if p.CheckMemoryAccess == nil || p.ResolveMemory == nil {
				return Snapshot{}, ErrPolicy
			}
			if err := p.CheckMemoryAccess(ctx); err != nil {
				return Snapshot{}, err
			}
		}
		r := Resolved{Pin: pin}
		// Redact only the copy. Resolution and staging use the actual identity.
		if _, err := p.checkFields(ctx, fresh, &r.Pin.ChildID); err != nil {
			return Snapshot{}, err
		}
		marked, err := p.checkFields(ctx, fresh, &r.Pin.ID, &r.Pin.Path, &r.Pin.Why, &r.Pin.OwnerUserID)
		if err != nil {
			return Snapshot{}, err
		}
		if marked {
			// Do not ask the resolver to read an already redacted path or include
			// any of its diagnostic text in the stored artifact.
			r.Marker = secretReason
			resolved = append(resolved, r)
			continue
		}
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
			body, marker, err := p.ResolveMemory(ctx, pin)
			if err != nil {
				return Snapshot{}, err
			}
			if (origin == OriginPin || origin == OriginSpawn) && marker != "" {
				return Snapshot{}, ErrMemoryUnavailable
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
			r.Marker = secretReason
		}
		if err := p.Check(ctx, r.Marker); err != nil {
			if fresh || !errors.Is(err, ErrSecret) {
				return Snapshot{}, err
			}
			r.Marker = secretReason
		}
		if r.Marker != "" && r.Marker != secretReason &&
			(r.Marker == overBudgetReason || len(r.Marker) > diagnosticBytes || len(marker(pin.ID, r.Marker)) > diagnosticBytes) {
			// An unbounded resolver diagnostic cannot consume the budget.
			// Keep the checked path in pin metadata for attribution.
			r.Marker = unavailableReason
		}
		resolved = append(resolved, r)
	}
	if !launch && !fallbackFits(current, added) {
		return Snapshot{}, ErrLimit
	}
	snap, err := render(resolved, demote)
	if err != nil {
		return Snapshot{}, err
	}
	return p.checkSection(ctx, snap, launch)
}

const (
	withheldSection   = "[pin section withheld: contains a secret value]"
	secretReason      = "contains a secret value"
	unavailableReason = "memory unavailable"
	// Maximum rendered resolver diagnostic, including escaped characters and
	// its ID. For an unusually long ID the fixed markers themselves set the floor.
	diagnosticBytes = 256
)

// Reserve a complete worst-case fallback, not just the currently rendered
// bytes. Even a short note can grow when replaced by a marker. Check both
// headings, every separator, both kinds of markers and verbatim fixed text.
func fallbackFits(current []Pin, added []AdmissionPin) bool {
	var op, notes int
	reserve := func(pin Pin) {
		size := len(marker(pin.ID, secretReason))
		if pin.Source == SourceOperator && pin.Kind == KindText {
			size = max(size, len(pin.Body))
		} else {
			size = max(size, len(marker(pin.ID, overBudgetReason)))
			if pin.Kind == KindMemory {
				size = max(size, diagnosticBytes)
			}
		}
		if pin.Source == SourceOperator {
			if op == 0 {
				op = len(operatorHeading)
			}
			op += len(separator) + size
		} else {
			if notes == 0 {
				notes = len(agentHeading)
			}
			notes += len(separator) + size
		}
	}
	for _, pin := range current {
		reserve(pin)
	}
	for _, pin := range added {
		reserve(pin.Pin)
	}
	return sectionBytes(op, notes) <= MaxRenderedBytes
}

func (p Policy) checkFields(ctx context.Context, fresh bool, fields ...*string) (marked bool, err error) {
	for _, field := range fields {
		if !utf8.ValidString(*field) {
			return false, ErrInvalid
		}
		if err := p.Check(ctx, *field); err != nil {
			if !errors.Is(err, ErrSecret) {
				return false, err
			}
			if fresh {
				return false, ErrSecret
			}
			*field = ""
			marked = true
		}
	}
	return marked, nil
}

func (p Policy) checkSection(ctx context.Context, snap Snapshot, allowWithhold bool) (Snapshot, error) {
	section := snap.Section()
	if len(section) > MaxRenderedBytes {
		return Snapshot{}, ErrLimit
	}
	for _, entry := range snap.Entries {
		if entry.Marker != "" {
			if err := p.Check(ctx, entry.Marker); err != nil {
				return p.sectionRefusal(ctx, err, allowWithhold)
			}
		}
	}
	if err := p.Check(ctx, section); err != nil {
		return p.sectionRefusal(ctx, err, allowWithhold)
	}
	return snap, nil
}

func (p Policy) sectionRefusal(ctx context.Context, err error, allowWithhold bool) (Snapshot, error) {
	if !allowWithhold || !errors.Is(err, ErrSecret) {
		return Snapshot{}, err
	}
	if err := p.Check(ctx, withheldSection); err != nil {
		return Snapshot{}, err
	}
	return Snapshot{Operator: withheldSection, Withheld: true}, nil
}
