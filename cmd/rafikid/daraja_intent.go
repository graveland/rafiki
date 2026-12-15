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
	"go.graveland.dev/rafiki/pkg/connectapi"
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
	return c.commitDarajaLaunch(req, id, owner, executor, snap, uuid.NewString())
}

func (c *Controller) commitDarajaLaunch(req protocol.SpawnRequest, id, owner, executor string, snap *childstore.Snapshot, launch string) func(context.Context, [sha256.Size]byte) error {
	return func(ctx context.Context, digest [sha256.Size]byte) error {
		db, ok := c.children.(interface {
			CommitDarajaIntent(context.Context, childstore.ChildRecord, string, bool) error
		})
		if !ok {
			return errors.New("managed executor launch requires a durable child store")
		}
		notify, notifyOK := protocol.NormalizeNotify(req.Notify)
		if !notifyOK {
			return fmt.Errorf("notify %q is not one of %q, %q", req.Notify, protocol.NotifyAll, protocol.NotifyResult)
		}
		if notify == protocol.NotifyAll {
			// The column stores the default as '' and its CHECK admits only '' and 'result'.
			notify = ""
		}
		rec := childstore.ChildRecord{ChildID: id, OwnerUserID: owner, DaemonID: c.daemonID,
			Name: req.Name, Cwd: req.Cwd, Kind: req.Kind, Status: string(protocol.StatusSpawning),
			SpawnedAt: c.now(), WorkspaceMode: "pinned", NotifyPolicy: notify,
			Labels: copyLabels(req.RowLabels)}
		var prior string
		if snap != nil {
			rec.OwnerUserID = snap.OwnerUserID // use the durable owner, not credential fallback
			rec.Labels = copyLabels(snap.Labels)
			prior = rec.Labels[darajaNoticeLaunchLabel]
			delete(rec.Labels, darajaInitialIntentLabel)
		}
		if rec.Labels == nil {
			rec.Labels = make(map[string]string)
		}
		delete(rec.Labels, claudeCutOpLabel)
		delete(rec.Labels, claudeCutHeadLabel)
		// Only an explicit fresh Resume may consume the Kill intent, in
		// the same CAS that installs its new generation.
		delete(rec.Labels, childstore.ClaudeKillOpLabel)
		if kill, ok := ctx.Value(resumeClaudeKillKey{}).(string); ok {
			rec.Labels[childstore.ClaudeKillOpLabel] = kill
		}
		if cut, ok := ctx.Value(claudeCutLaunchKey{}).(claudeCutLaunch); ok {
			if ctx.Err() != nil || !c.drivingClaudeCompaction(id, cut.run) {
				return context.Canceled
			}
			rec.Labels[claudeCutOpLabel] = cut.op.ID
			rec.Labels[claudeCutHeadLabel] = cut.run.claude.spec.PreviousHead
			if cut.run.claude.strictCapture {
				rec.Labels[claudeCutStrictCaptureLabel] = "true"
			}
		}
		rec.Labels[darajaNoticeLaunchLabel] = launch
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
			// A sibling-name conflict is a definitive refusal, handled by Spawn.
			if errors.Is(err, childstore.ErrNameTaken) {
				return err
			}
			slog.Warn("commit remote launch intent failed before RPC", "childId", id, "error", err)
			message := "commit remote launch intent failed; no launch RPC was sent"
			if snap == nil {
				// Cleanup can retire only our exact fresh reservation. Its own error
				// leaves us unable to say whether there is a durable row to publish.
				cleanupErr := errors.New("unsent reservation cleanup unavailable")
				if discard, ok := db.(interface {
					CancelUnsentDarajaIntent(context.Context, childstore.ChildRecord) error
				}); ok {
					repair, stop := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
					cleanupErr = discard.CancelUnsentDarajaIntent(repair, rec)
					stop()
				}
				if cleanupErr != nil {
					slog.Warn("could not confirm cleanup of an unsent remote launch reservation", "childId", id, "error", cleanupErr)
					message = fmt.Sprintf("child %s: remote launch reservation status uncertain; no launch RPC was sent. The reservation may hold the name and may not appear until daemon recovery; inspect and close it if present before retrying", id)
				}
			}
			// Keep the original cause for local classification, not in the caller's
			// message (store errors can contain connection details).
			return &connectapi.ControllerError{Code: protocol.ErrSpawnFailed, Message: message, Err: err}
		}
		delete(rec.Labels, childstore.ClaudeKillOpLabel)
		c.darajaNoticeBindings.Store(id, darajaNoticeBinding{launch, digest})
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
