// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"go.graveland.dev/rafiki/pkg/child"
	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/protocol"
)

type darajaNoticeBinding struct {
	launch string
	digest [sha256.Size]byte
}

const darajaInitialIntentLabel = "rafiki/daraja-initial-intent"

// Called under the controller's lifecycle claim on resume; fresh IDs are
// exclusive and reserved by an insert (never an overwrite). Postgres fences
// competing daemon/owner/generation/close writes before any Launch RPC.
func (c *Controller) beforeDarajaLaunch(req protocol.SpawnRequest, id, owner, executor string, snap *childstore.Snapshot) func(context.Context, [sha256.Size]byte) error {
	return func(ctx context.Context, digest [sha256.Size]byte) error {
		db, ok := c.children.(interface {
			CommitDarajaIntent(context.Context, childstore.ChildRecord, string, bool) error
		})
		if !ok {
			return errors.New("managed executor launch requires a durable child store")
		}
		launch, err := uuid.NewRandom()
		if err != nil {
			return fmt.Errorf("mint remote launch identity: %w", err)
		}
		rec := childstore.ChildRecord{ChildID: id, OwnerUserID: owner, DaemonID: c.daemonID,
			Name: req.Name, Cwd: req.Cwd, Kind: req.Kind, Status: string(protocol.StatusSpawning),
			SpawnedAt: c.now(), WorkspaceMode: "pinned", NotifyPolicy: req.Notify,
			Labels: copyLabels(req.RowLabels)}
		var prior string
		if snap != nil {
			rec.OwnerUserID = snap.OwnerUserID // use the durable owner, not credential fallback
			rec.Labels = copyLabels(snap.Labels)
			prior = rec.Labels[darajaNoticeLaunchLabel]
		}
		if rec.Labels == nil {
			rec.Labels = make(map[string]string)
		}
		rec.Labels[darajaNoticeLaunchLabel] = launch.String()
		rec.Labels[childstore.DarajaIntentLabel] = "true"
		rec.Labels["rafiki/executor"] = executor
		if c.daemonID != "" {
			rec.Labels["rafiki/daemon"] = c.daemonID
		}
		delete(rec.Labels, darajaExitConfirmedLabel)
		if snap == nil {
			rec.Labels[darajaInitialIntentLabel] = "true"
		}
		ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		if err := db.CommitDarajaIntent(ctx, rec, prior, snap == nil); err != nil {
			// The DB can lose the commit acknowledgement. No RPC was invoked,
			// so retire only our exact fresh reservation if it landed.
			if snap == nil && !errors.Is(err, childstore.ErrNameTaken) {
				if discard, ok := db.(interface {
					CancelUnsentDarajaIntent(context.Context, childstore.ChildRecord) error
				}); ok {
					repair, stop := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
					defer stop()
					if cleanupErr := discard.CancelUnsentDarajaIntent(repair, rec); cleanupErr != nil {
						slog.Warn("could not confirm cleanup of an unsent remote launch reservation", "childId", id, "error", cleanupErr)
					}
				}
			}
			return fmt.Errorf("commit remote launch intent: %w", err)
		}
		c.darajaNoticeBindings.Store(id, darajaNoticeBinding{launch.String(), digest})
		if snap != nil {
			snap.Labels = rec.Labels
			// The old in-memory placeholder must name the new generation even if
			// wrapping fails. The durable CAS, not this assignment, is the fence.
			if err := c.st.Update(id, func(s *childstore.Session) { s.Labels = copyLabels(rec.Labels) }); err != nil {
				return err
			}
		} else {
			c.wsLabelsMu.Lock()
			if c.wsLabels == nil {
				c.wsLabels = make(map[string]workspaceLabels)
			}
			labels := c.wsLabels[id]
			labels.darajaIntent = &rec
			c.wsLabels[id] = labels
			c.wsLabelsMu.Unlock()
		}
		return nil
	}
}

func (c *Controller) startupProbeWait() time.Duration {
	if c.startupProbeLimit > 0 {
		return c.startupProbeLimit
	}
	return 5 * time.Second
}

func (c *Controller) noticeStartupProbeTimeout(id string, ch *child.Child) {
	// Do not claim a stall if readiness or exit won concurrently. A missing
	// startup response, unlike silence during a turn, has a defined deadline.
	select {
	case <-ch.Idle():
		return
	case <-ch.Done():
		return
	default:
	}
	if c.evbuf == nil || c.stopping.Load() {
		return
	}
	snap, ok := c.st.Get(id)
	if !ok {
		return
	}
	if parent, ok := c.lifecycleParent(snap); ok {
		c.evbuf.Push(parent, subagentEventSource, id+":startup-probe",
			fmt.Sprintf("Child %s did not answer its startup readiness probe within 5 seconds. It may still be working or become ready; inspect its status and logs.", id))
	}
}
