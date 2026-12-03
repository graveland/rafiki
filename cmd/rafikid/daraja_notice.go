// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/inbox"
	"go.graveland.dev/rafiki/pkg/protocol"
)

const darajaNoticeLaunchLabel = childstore.DarajaLaunchLabel

func (c *Controller) noticeDarajaUncertain(snap childstore.Snapshot, observed string) {
	if !childstore.IsDaraja(snap.Labels) || snap.Labels[darajaExitConfirmedLabel] == "true" || !c.ownsChildRow(snap) {
		return
	}
	c.queueDarajaNotice(snap.ChildID, snap.Labels[darajaNoticeLaunchLabel], observed, false)
}

func (c *Controller) queueDarajaNotice(id, launch, observed string, closed bool) {
	kind := inbox.LifecycleUncertain
	if closed {
		kind = inbox.LifecycleClosed
	}
	c.tryDarajaNotice(id, launch, observed, kind, 2)
}

func (c *Controller) tryDarajaNotice(id, launch, observed string, kind inbox.LifecycleObservation, retries int) {
	db, ok := c.children.(interface {
		QueueDarajaNotice(context.Context, string, string, string, string, inbox.LifecycleObservation) (bool, error)
	})
	if !ok || c.stopping.Load() {
		return
	}
	body := fmt.Sprintf("Remote child %s: %s. The old execution may still be live or able to resume. Any unfinished assignments were not automatically released. Inspect the child and task ledger; verify the execution boundary stopped and cannot resume, then check results and side effects before releasing or reassigning work. Use your normal child, task, and executor authority; escalate only a specific action you cannot verify or perform.", id, observed)
	if kind == inbox.LifecycleLocalResumeFailure {
		body = fmt.Sprintf("Child %s: automatic local resume did not complete. Restart eligibility is unchanged; this is not a terminal outcome. Inspect the child and its tasks before deciding what to do.", id)
	}
	ctx, cancel := context.WithTimeout(c.baseCtx, 2*time.Second)
	defer cancel()
	queued, err := db.QueueDarajaNotice(ctx, id, c.daemonID, launch, body, kind)
	if err != nil {
		slog.Warn("queue remote child notice", "childId", id, "error", err)
		if !errors.Is(err, inbox.ErrStaleLifecycleObservation) && retries > 0 && c.baseCtx.Err() == nil {
			key := fmt.Sprintf("child-lifecycle:%s:%s:%d", id, launch, kind)
			c.at(key, c.now().Add(time.Second), func() { c.tryDarajaNotice(id, launch, observed, kind, retries-1) })
		}
		return
	}
	if queued {
		c.wakeDarajaNotices()
	}
}

func (c *Controller) wakeDarajaNotices() {
	select {
	case c.watchRefreshWake <- struct{}{}:
	default:
	}
}

// Called by the durable-inbox wake worker after budget seeding. Delivery
// still runs through the usual prompt-mode budget, readiness and lease gates.
func (c *Controller) deliverLifecycleNotices(ctx context.Context, ids []string) {
	if c.pool == nil || c.inbox == nil || len(ids) == 0 {
		return
	}
	rows, err := c.pool.Query(ctx, `SELECT DISTINCT child_id, source FROM conversations.agent_inbox
 WHERE child_id=ANY($1) AND state='pending' AND source=ANY($2)`, ids, []string{inbox.DarajaNoticeSource, inbox.WorkerSilenceSource})
	if err != nil {
		return
	}
	type recipient struct{ id, source string }
	var recipients []recipient
	for rows.Next() {
		var dst recipient
		if rows.Scan(&dst.id, &dst.source) == nil {
			recipients = append(recipients, dst)
		}
	}
	rows.Close()
	for _, dst := range recipients {
		id := dst.id
		if !c.ownsRefreshRecipient(id) {
			continue
		}
		snap, ok := c.st.Get(id)
		if !ok || snap.Status != protocol.StatusIdle {
			continue
		}
		attempt, cancel := context.WithTimeout(ctx, 2*time.Second)
		_ = c.inbox.Deliver(attempt, id, dst.source)
		cancel()
	}
}
