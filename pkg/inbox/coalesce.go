// SPDX-License-Identifier: Apache-2.0

package inbox

import (
	"fmt"

	"go.graveland.dev/rafiki/pkg/inject"
)

// MemoryRefreshKey is outside the key space of ordinary tree fragments.
const MemoryRefreshKey = "!lifecycle-refresh"

// BatchConfig caps one delivered batch. Zero means unlimited for both fields.
type BatchConfig struct {
	MaxFragments     int
	MaxBytesPerFlush int
}

// Batch is one frame's worth of inbox rows.
//
// IDs is every row the batch ACCOUNTS FOR, which is not the same as every row
// whose text survived: a row superseded by a later write on the same key, or
// dropped by a cap, is still acked. Leaving it pending would redeliver it
// forever, and it has already been represented — by the newer text, or by the
// omission marker.
type Batch struct {
	ChildID string
	Mode    Mode
	Source  string
	// Peer marks a batch of peer rows (PeerSource): every fragment is an
	// already-wrapped agent message, and the frame renders them as one
	// envelope. Coalesce never sets it.
	Peer  bool
	IDs   []string
	Frags []string
	// Attachments from every row in the batch, in row order.
	//
	// In practice only a DIRECT message carries any — attachments come from a
	// human, and a direct message is never coalesced — so this is almost always
	// nil on the grouped path. It is carried there regardless rather than
	// dropped: silently discarding a payload is the failure shape this codebase
	// has had to fix repeatedly, and "cannot happen" is not a reason to make it
	// unrecoverable when it does.
	Attachments []Attachment
}

// Coalesce turns pending rows into the batches to deliver, in delivery order.
//
// Direct messages (Source == "") are never coalesced: each is its own batch,
// in arrival order, because a human's two prompts are two turns' worth of
// intent and merging them silently rewrites what was said. Fragments ARE
// coalesced, per source, which is the whole reason eventbuf exists — five
// workers finishing together cost one turn rather than five.
//
// This is a pure function over rows, which is the point: the coalesced shape
// is recomputed at delivery instead of persisted, so a crash mid-debounce
// loses nothing and re-coalesces correctly on restart.
func Coalesce(rows []Inbound, cfg BatchConfig) []Batch {
	var out []Batch

	type group struct {
		mode     Mode
		ids      []string
		keyed    map[string]string
		keyOrder []string
		unkeyed  []string
		attached []Attachment
	}
	type groupKey struct {
		source  string
		refresh bool
	}
	groups := make(map[groupKey]*group)
	var groupOrder []groupKey

	for _, r := range rows {
		if r.Source == "" {
			b := Batch{ChildID: r.ChildID, Mode: r.Mode, IDs: []string{r.ID}}
			if r.Mode != ModeAbort {
				b.Frags = []string{r.Text}
				b.Attachments = r.Attachments
			}
			out = append(out, b)
			continue
		}
		// Keep refreshes in their own coalescing group so a full ordinary
		// memory batch cannot account for one without delivering its text.
		k := groupKey{r.Source, r.Source == string(inject.KindMemory) && r.Key == MemoryRefreshKey}
		g := groups[k]
		if g == nil {
			g = &group{mode: ModePrompt, keyed: make(map[string]string)}
			groups[k] = g
			groupOrder = append(groupOrder, k)
		}
		g.ids = append(g.ids, r.ID)
		g.attached = append(g.attached, r.Attachments...)
		// Sticky steer, expressed as data rather than as buffer state: a group
		// holding any steer delivers as a steer, so a steer deferred behind a
		// later prompt cannot be quietly downgraded to a prompt.
		if r.Mode == ModeSteer {
			g.mode = ModeSteer
		}
		if r.Key != "" {
			if _, seen := g.keyed[r.Key]; !seen {
				g.keyOrder = append(g.keyOrder, r.Key)
			}
			g.keyed[r.Key] = r.Text
			continue
		}
		g.unkeyed = append(g.unkeyed, r.Text)
	}

	for _, k := range groupOrder {
		g := groups[k]
		var frags []string
		for _, k := range g.keyOrder {
			frags = append(frags, g.keyed[k])
		}
		frags = append(frags, g.unkeyed...)
		if !k.refresh {
			frags = applyCaps(frags, cfg)
		}
		out = append(out, Batch{
			ChildID:     rows[0].ChildID,
			Mode:        g.mode,
			Source:      k.source,
			IDs:         g.ids,
			Frags:       frags,
			Attachments: g.attached,
		})
	}
	return out
}

// applyCaps enforces MaxFragments and THEN MaxBytesPerFlush. Both apply: an
// early return from the fragment cap would skip the byte budget exactly when
// the batch is largest.
func applyCaps(all []string, cfg BatchConfig) []string {
	total := len(all)
	omitted := 0

	if cfg.MaxFragments > 0 && total > cfg.MaxFragments {
		kept := cfg.MaxFragments - 1
		if kept < 0 {
			kept = 0
		}
		omitted = total - kept
		all = all[:kept]
	}

	if cfg.MaxBytesPerFlush > 0 {
		used := 0
		for i, s := range all {
			if used+len(s) > cfg.MaxBytesPerFlush {
				omitted += len(all) - i
				all = all[:i]
				break
			}
			used += len(s)
		}
	}

	if omitted > 0 {
		all = append(all, fmt.Sprintf("[%d fragment(s) omitted]", omitted))
	}
	return all
}
