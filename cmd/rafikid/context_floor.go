// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/protocol"
)

const (
	// contextWarningHeadroom is how far past the floor a compaction left, as a
	// fraction of the window, a prompt must grow before the agent is warned again.
	contextWarningHeadroom = 0.15
	// contextWarningRepeat is how far past the last warning, as a fraction of the
	// window, a prompt must grow before an agent that has not compacted is warned
	// again. One notice is easy to miss among tool output.
	contextWarningRepeat = 0.10
	// compactMinGrowth is the growth since that floor, as a fraction of the
	// window, below which a further compaction is refused as unable to free space.
	compactMinGrowth = 0.10
	// contextWarningCap bounds the raised warning level, as a fraction of the window.
	contextWarningCap = 0.9
)

// contextFloor is what the latest completed compaction left behind.
type contextFloor struct {
	Found         bool  // a done compaction exists for the child
	Baseline      int64 // prompt tokens of the first complete call after it; 0 if none yet
	Current       int64 // prompt tokens of the latest complete call after it; 0 if none yet
	Calls         int   // complete calls since it
	Pending       int   // calls since it that have not completed
	HandoverBytes int   // length of its hand-over text
}

const contextFloorSQL = `WITH op AS (
  SELECT updated_at, length(handover) AS hb
    FROM conversations.child_compaction
   WHERE child_id=$1 AND phase='done'
   ORDER BY updated_at DESC LIMIT 1
), calls AS (
  SELECT t.created_at,
         t.input_tokens + coalesce(t.cache_read_tokens,0) + coalesce(t.cache_creation_tokens,0) AS prompt
    FROM conversations.conversation_turn t, op
   WHERE t.conversation_id=$2::uuid AND t.status='complete'
     AND t.input_tokens IS NOT NULL AND t.created_at > op.updated_at
)
SELECT op.hb,
       coalesce((SELECT prompt FROM calls ORDER BY created_at ASC  LIMIT 1), 0),
       coalesce((SELECT prompt FROM calls ORDER BY created_at DESC LIMIT 1), 0),
       (SELECT count(*) FROM calls),
       (SELECT count(*) FROM conversations.conversation_turn p, op
         WHERE p.conversation_id=$2::uuid AND p.status='pending' AND p.created_at > op.updated_at)
  FROM op`

func (c *Controller) contextFloorFor(ctx context.Context, childID string) (contextFloor, error) {
	snap, ok := c.st.Get(childID)
	if !ok {
		return contextFloor{}, nil
	}
	var convID string
	if snap.Kind == protocol.KindFundi {
		convID = snap.SessionID
	} else {
		var err error
		convID, err = c.lookupChildConversation(ctx, snap)
		if err != nil {
			return contextFloor{}, err
		}
	}
	if convID == "" {
		return contextFloor{}, nil
	}
	if c.pool == nil {
		return contextFloor{}, errors.New("context floor: no database")
	}
	var (
		handoverBytes  int64
		calls, pending int64
		f              contextFloor
	)
	err := c.pool.QueryRow(ctx, contextFloorSQL, childID, convID).Scan(&handoverBytes, &f.Baseline, &f.Current, &calls, &pending)
	if errors.Is(err, pgx.ErrNoRows) {
		return contextFloor{}, nil
	}
	if err != nil {
		return contextFloor{}, err
	}
	f.Found = true
	f.HandoverBytes = int(handoverBytes)
	f.Calls = int(calls)
	f.Pending = int(pending)
	return f, nil
}

// raisedWarningThreshold keeps a floor above the base level from re-warning
// on the first call after a compaction.
func raisedWarningThreshold(base float64, window int, baseline int64) float64 {
	if baseline <= 0 {
		return base
	}
	w := float64(window)
	return max(base, min(float64(baseline)+contextWarningHeadroom*w, contextWarningCap*w))
}

// floorNotice returns the notice text for a prompt of n tokens in a window of w,
// or "" when the standard notice applies.
func floorNotice(n int64, w int, f contextFloor) string {
	if !f.Found || f.Baseline <= 0 || f.Baseline*2 < n {
		return ""
	}
	floorPct := 100 * float64(f.Baseline) / float64(w)
	freed := max(int64(0), n-f.Baseline)
	handoverTokens := int64(f.HandoverBytes / 4)
	if handoverTokens*2 >= f.Baseline {
		return fmt.Sprintf("Your last compaction left you at %.0f%% (%d tokens), and the hand-over alone was about %d tokens. Compacting again frees at most %d tokens. Keep only what exists nowhere else; point to the ledgers and documents for the rest. Compact again only if it will free meaningful space.", floorPct, f.Baseline, handoverTokens, freed)
	}
	return fmt.Sprintf("Your last compaction left you at %.0f%% (%d tokens). After it your prompt grew %d tokens over %d calls; the hand-over was about %d tokens. Compacting again frees at most %d tokens. Write the next hand-over for the current step only and begin from it without re-reading. Compact again only if it will free meaningful space.", floorPct, f.Baseline, freed, f.Calls, handoverTokens, freed)
}

// refuseUselessCompaction fails closed on a compaction that cannot free space and
// open on any fault, so a database or catalog problem never blocks one. A prompt
// at or above the warning cap is admitted even when growth since the floor is
// small, so a floor above the cap cannot lock out an overflowing agent. A zero
// baseline or current is unknown usage, not a measured floor, and is admitted.
func (c *Controller) refuseUselessCompaction(ctx context.Context, snap childstore.Snapshot, childID string) error {
	w, _, known := c.childContextWindow(snap)
	if !known {
		return nil
	}
	fctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	f, err := c.contextFloorFor(fctx, childID)
	if err != nil {
		slog.Warn("compaction guard skipped", "childId", childID, "error", err)
		return nil
	}
	if !f.Found {
		return nil
	}
	if f.Pending > 0 {
		return nil
	}
	if f.Calls == 0 {
		return errors.New("compact: you compacted moments ago and have made no model call since; continue from your hand-over")
	}
	if f.Baseline <= 0 || f.Current <= 0 {
		return nil
	}
	if f.Current-f.Baseline < int64(compactMinGrowth*float64(w)) && f.Current < int64(contextWarningCap*float64(w)) {
		growth := max(int64(0), f.Current-f.Baseline)
		return fmt.Errorf("compact: your prompt is %d tokens, only %d above the %d it started at after your last compaction; compacting again frees at most that much. Continue the current step", f.Current, growth, f.Baseline)
	}
	return nil
}
