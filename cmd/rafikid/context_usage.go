// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"os"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/eventlog"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/inject"
	"go.graveland.dev/rafiki/pkg/paths"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/providers"
)

type contextService struct {
	c       *Controller
	childID string
}

func contextModel(s childstore.Snapshot) string {
	if s.Provider != "" && s.Model != "" {
		return s.Provider + "/" + s.Model
	}
	return s.Model
}

func (c *Controller) childContextWindow(s childstore.Snapshot) (int, string, bool) {
	model := contextModel(s)
	switch s.Kind {
	case protocol.KindClaude:
		w, _, ok := c.ContextWindow(model)
		if !ok || w <= 0 {
			return 0, "", false
		}
		if _, _, _, declared := c.declContextWindow(model); declared {
			return w, "provider", true
		}
		return w, "catalog", true
	case protocol.KindFundi:
		set := providersOrDefault(c.providers)
		if dir, id := c.ownerChatGPTModels(s.OwnerUserID, set, model); dir != nil {
			if w := dir.contextWindow(id); w > 0 {
				return w, "owner-models", true
			}
		}
		if c.catalog != nil && set != nil {
			name, id := providers.SplitRaw(model)
			if name == "" {
				name = set.DefaultProvider
			}
			if p, ok := set.Get(name); ok {
				if w, _, ok := c.catalog.ContextWindow(providers.CatalogModelID(p.Kind, id)); ok && w > 0 {
					return w, "catalog", true
				}
			}
		}
	}
	return 0, "", false
}

func promptTokens(u *rafikiv1.Usage) (int64, bool) {
	if u == nil || u.InputTokens == nil {
		return 0, false
	}
	var n int64
	for _, v := range []int64{u.GetInputTokens(), u.GetCacheReadTokens(), u.GetCacheWriteTokens()} {
		if v < 0 || v > math.MaxInt64-n {
			return 0, false
		}
		n += v
	}
	return n, true
}

func (s contextService) Usage(ctx context.Context) (string, error) {
	snap, ok := s.c.st.Get(s.childID)
	if !ok {
		return "", fmt.Errorf("context usage: child unavailable")
	}
	w, source, windowKnown := s.c.childContextWindow(snap)
	window := "unknown (model context window unavailable)"
	if windowKnown {
		window = fmt.Sprintf("%d tokens (%s)", w, source)
	}
	prompt, used := "unknown (no recorded usage)", "unknown (prompt size or window unavailable)"
	if s.c.pool != nil {
		var rec eventlog.Record
		rec.ChildID = s.childID
		err := s.c.pool.QueryRow(ctx, `SELECT ordinal,payload,created_at FROM conversations.event_log
 WHERE child_id=$1 AND type IN ('turn_end','compaction_boundary') ORDER BY ordinal DESC LIMIT 1`, s.childID).Scan(&rec.Ordinal, &rec.Payload, &rec.CreatedAt)
		if ev, decode := rec.Decode(); err == nil && decode == nil {
			if ev.GetCompactionBoundary() != nil {
				prompt = "unknown since the last compaction"
			}
			if n, ok := promptTokens(ev.GetTurnEnd().GetUsage()); ok {
				prompt = fmt.Sprintf("%d tokens (last call, %s, %s)", n, contextModel(snap), ev.GetTs().AsTime().UTC().Format(time.RFC3339))
				if windowKnown {
					used = fmt.Sprintf("%.1f%%", 100*float64(n)/float64(w))
				}
			}
		}
	}
	return fmt.Sprintf("prompt: %s\nwindow: %s\nused: %s", prompt, window, used), nil
}

const (
	adaptiveContextWarning         = -1
	defaultContextWarningMinTokens = 400_000
)

func resolveContextWarning() float64 {
	if v, err := strconv.ParseFloat(os.Getenv(paths.ContextWarning), 64); err == nil && v >= 0 && v <= 1 {
		return v
	}
	return adaptiveContextWarning
}

func resolveContextWarningMinTokens() int {
	if n, err := strconv.Atoi(os.Getenv(paths.ContextWarningMinTokens)); err == nil && n >= 0 {
		return n
	}
	return defaultContextWarningMinTokens
}

func contextWarningThreshold(setting float64, window, minTokens int) float64 {
	if setting == adaptiveContextWarning {
		w := float64(window)
		return min(0.8*w, max(0.5*w, float64(minTokens)))
	}
	return setting * float64(window)
}

// contextWarningLevel returns the prompt-token threshold at which the existing
// context warning fires for this child, as a float so comparisons with the
// caller's prompt match the sample path exactly. ok is false when warnings are
// off or the model window is unknown; the threshold is then 0.
//
// prompt, when non-negative, is the call's prompt size. A prompt below the
// unraised level never consults the compaction floor, matching the sample
// path; pass a negative prompt to resolve the raised level regardless. A floor
// lookup failure logs and leaves the unraised level.
func (c *Controller) contextWarningLevel(ctx context.Context, snap childstore.Snapshot, childID string, prompt int64) (threshold float64, window int, ok bool) {
	if c.pool == nil || c.contextWarning == 0 {
		return 0, 0, false
	}
	w, _, known := c.childContextWindow(snap)
	if !known {
		return 0, 0, false
	}
	base := contextWarningThreshold(c.contextWarning, w, c.contextWarningMinTokens)
	if snap.ContextWarning > 0 {
		base = snap.ContextWarning * float64(w)
	}
	if prompt >= 0 && float64(prompt) < base {
		return base, w, true
	}
	fctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	f, err := c.contextFloorFor(fctx, childID)
	if err != nil {
		warnDBFailure("context floor lookup", err, "childId", childID)
		return base, w, true
	}
	if f.Found && f.Baseline > 0 {
		return raisedWarningThreshold(base, w, f.Baseline), w, true
	}
	return base, w, true
}

// Resolve the runtime window before entering publishLocks: owner model
// discovery may read files. Only the ordinal-ordered flag write happens
// under that lock, and only after a successful durable append.
func (c *Controller) contextWarningSample(childID string, ev *rafikiv1.Event) (n int64, w int) {
	if c.pool == nil || c.contextWarning == 0 {
		return 0, 0
	}
	n, ok := promptTokens(ev.GetTurnEnd().GetUsage())
	if !ok {
		return 0, 0
	}
	snap, ok := c.st.Get(childID)
	if !ok {
		return 0, 0
	}
	threshold, w, ok := c.contextWarningLevel(c.controlContext(), snap, childID, n)
	if !ok || float64(n) < threshold {
		return 0, 0
	}
	return n, w
}

func (c *Controller) contextWarningAfterAppend(childID string, ev *rafikiv1.Event, n int64, w int, claudeSession *string) {
	boundary := ev.GetCompactionBoundary() != nil
	if c.pool == nil || (!boundary && w == 0) {
		return
	}
	ctx, cancel := context.WithTimeout(c.controlContext(), time.Second)
	defer cancel()
	// One indexed conditional write provides both the durable dedup and the
	// daemon fence. A stale daemon must not reset the new daemon's warning.
	query := `UPDATE conversations.child SET context_warned=$2, context_warned_tokens=$4
  FROM (SELECT child_id AS prev_id, context_warned AS prev_warned, context_warned_tokens AS prev_tokens
          FROM conversations.child WHERE child_id=$1 FOR UPDATE) prev
 WHERE child_id=prev_id AND closed_at IS NULL AND daemon_id=$3
   AND CASE WHEN $2 THEN NOT prev_warned OR $4 >= prev_tokens + $5 ELSE prev_warned END`
	args := []any{childID, !boundary, c.daemonID, n, int64(contextWarningRepeat * float64(w))}
	if claudeSession != nil {
		// Adoption uses the same publication stripe. Compare the live root
		// even if persisting the clear failed, then require that same root,
		// owner and launch in the conditional durable write.
		snap, ok := c.st.Get(childID)
		if !ok || snap.Kind != protocol.KindClaude || snap.SessionID != *claudeSession {
			return
		}
		query += ` AND kind='claude' AND coalesce(session_id,'')=$6
   AND coalesce(owner_user_id::text,'')=$7 AND coalesce(labels->>($8::text),'')=$9`
		args = append(args, *claudeSession, snap.OwnerUserID, childstore.DarajaLaunchLabel, snap.Labels[childstore.DarajaLaunchLabel])
	}
	var (
		repeat bool
		last   int64
	)
	err := c.pool.QueryRow(ctx, query+` RETURNING prev_warned, prev_tokens`, args...).Scan(&repeat, &last)
	if errors.Is(err, pgx.ErrNoRows) {
		return
	}
	if err != nil {
		warnDBFailure("context warning update", err, "childId", childID)
		return // do not manufacture a new dedup cycle on a failed reset
	}
	if boundary {
		return
	}
	guidance := inject.CompactionCheckpoint("compact")
	if ctx.Err() == nil {
		if f, ferr := c.contextFloorFor(ctx, childID); ferr == nil {
			if text := floorNotice(n, w, f); text != "" {
				guidance = text
			}
		}
	}
	if repeat && last > 0 {
		guidance = fmt.Sprintf("You were already warned at %d tokens and have not compacted since. %s", last, guidance)
	}
	c.queueToolNotice(childID, inject.KindContextUsage, fmt.Sprintf("Your context is %.1f%% full (%d of %d tokens). %s", 100*float64(n)/float64(w), n, w, guidance))
}

// persistClaudeClear records the new session and resets durable warning dedup
// together. The runtime has already cleared regardless of persistence, so the
// caller drops local advice even if this write can't attest a new root. Use an
// UPDATE rather than a snapshot upsert: never recreate or claim a row here.
func (c *Controller) persistClaudeClear(snap childstore.Snapshot, sessionID string) {
	if c.pool == nil {
		return
	}
	ctx, cancel := context.WithTimeout(c.controlContext(), 5*time.Second)
	defer cancel()
	tag, err := c.pool.Exec(ctx, `UPDATE conversations.child
 SET session_id=$2, context_warned=false, updated_at=now()
 WHERE child_id=$1 AND closed_at IS NULL AND kind='claude'
   AND daemon_id=$3 AND coalesce(owner_user_id::text,'')=$4
   AND coalesce(labels->>($5::text),'')=$6`, snap.ChildID, sessionID, c.daemonID,
		snap.OwnerUserID, childstore.DarajaLaunchLabel, snap.Labels[childstore.DarajaLaunchLabel])
	if err != nil {
		warnDBFailure("persist Claude /clear session id", err, "childId", snap.ChildID)
	} else if tag.RowsAffected() == 0 {
		slog.Warn("Claude /clear session id not persisted: no matching live child row", "childId", snap.ChildID)
	}
}
