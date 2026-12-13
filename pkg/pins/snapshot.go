// SPDX-License-Identifier: Apache-2.0

package pins

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"slices"
)

const snapshotVersion = 1

type snapshotV1 struct {
	Version int `json:"version"`
	Snapshot
}

// EncodeLaunch encodes a checked artifact, never a display projection.
func EncodeLaunch(launch Launch) ([]byte, error) {
	if !launch.Checked() {
		return nil, ErrPolicy
	}
	raw, err := json.Marshal(snapshotV1{snapshotVersion, launch.snapshot}, json.FormatNilSliceAsNull(true))
	if err != nil {
		return nil, ErrSnapshot
	}
	return raw, nil
}

// DecodeSnapshot requires exactly the versioned shape, including empty fields.
// Do not return codec diagnostics: they may contain historical pin content.
func DecodeSnapshot(raw []byte, childID string) (Snapshot, error) {
	var v snapshotV1
	if err := json.Unmarshal(raw, &v, json.RejectUnknownMembers(true)); err != nil || v.Version != snapshotVersion {
		return Snapshot{}, ErrSnapshot
	}
	encoded, err := json.Marshal(v, json.FormatNilSliceAsNull(true))
	original, canonical := jsontext.Value(bytes.Clone(raw)), jsontext.Value(encoded)
	// Compare JSON values, not formatting (Postgres stores jsonb). This also
	// refuses missing or null scalar fields that would otherwise become zero.
	opts := []jsontext.Options{jsontext.CanonicalizeRawInts(false), jsontext.CanonicalizeRawFloats(false)}
	if err != nil || original.Canonicalize(opts...) != nil || canonical.Canonicalize(opts...) != nil || !bytes.Equal(original, canonical) {
		return Snapshot{}, ErrSnapshot
	}
	s := v.Snapshot
	if childID == "" || len(s.Entries) > MaxPins || len(s.Section()) > MaxRenderedBytes {
		return Snapshot{}, ErrSnapshot
	}
	var op, notes, demotedOp, demotedNotes []string
	seen := make(map[string]bool)
	for _, e := range s.Entries {
		if e.Pin.ChildID != childID || e.Pin.Body != "" || (e.Pin.ID == "" && e.Marker != secretReason) ||
			(e.Pin.Kind != KindText && e.Pin.Kind != KindMemory) || (e.Pin.Kind == KindText && e.Pin.Path != "") ||
			(e.Pin.Kind == KindMemory && e.Pin.Path == "" && e.Marker != secretReason) ||
			(e.Marker != "" && e.Text != marker(e.Pin.ID, e.Marker)) {
			return Snapshot{}, ErrSnapshot
		}
		if e.Pin.ID != "" && seen[e.Pin.ID] {
			return Snapshot{}, ErrSnapshot
		}
		seen[e.Pin.ID] = true
		switch e.Pin.Source {
		case SourceOperator:
			if len(notes) != 0 {
				return Snapshot{}, ErrSnapshot
			}
			op = append(op, e.Text)
			if e.Marker == overBudgetReason {
				if e.Pin.Kind != KindMemory {
					return Snapshot{}, ErrSnapshot
				}
				demotedOp = append(demotedOp, e.Pin.ID)
			}
		case SourceAgent:
			notes = append(notes, e.Text)
			if e.Marker == overBudgetReason {
				demotedNotes = append(demotedNotes, e.Pin.ID)
			}
		default:
			return Snapshot{}, ErrSnapshot
		}
	}
	slices.Reverse(demotedNotes)
	slices.Reverse(demotedOp)
	demoted := append(demotedNotes, demotedOp...)
	if s.Operator != block(operatorHeading, op) || s.Agent != block(agentHeading, notes) || !slices.Equal(demoted, s.OverBudget) {
		return Snapshot{}, ErrSnapshot
	}
	return s, nil
}

// Recheck returns a checked projection for new display/delivery, not a Launch.
// It never resolves memory, changes the input, or claims the redacted bytes
// were what the runtime received. The caller must withhold output on error
// and check any additional presentation framing or pending metadata it adds.
func (p Policy) Recheck(ctx context.Context, historical Snapshot) (Snapshot, error) {
	if p.Check == nil {
		return Snapshot{}, ErrPolicy
	}
	safe := Snapshot{Entries: slices.Clone(historical.Entries)}
	retain := make(map[string]bool, len(historical.OverBudget))
	var op, notes []string
	for i := range safe.Entries {
		e := &safe.Entries[i]
		marked, err := p.checkFields(ctx, false, &e.Pin.ID, &e.Pin.Path, &e.Pin.Why, &e.Pin.ChildID, &e.Pin.OwnerUserID, &e.Text, &e.Marker)
		if err != nil {
			return Snapshot{}, err
		}
		e.Pin.Body = ""
		if marked {
			e.Marker = secretReason
			e.Text = marker(e.Pin.ID, e.Marker)
		}
		switch e.Pin.Source {
		case SourceOperator:
			op = append(op, e.Text)
		case SourceAgent:
			notes = append(notes, e.Text)
		default:
			return Snapshot{}, ErrSource
		}
		if !marked && e.Marker == overBudgetReason {
			retain[e.Pin.ID] = true
		}
	}
	for _, id := range historical.OverBudget {
		if retain[id] {
			safe.OverBudget = append(safe.OverBudget, id)
		}
	}
	safe.Operator, safe.Agent = block(operatorHeading, op), block(agentHeading, notes)
	return p.checkSection(ctx, safe)
}
