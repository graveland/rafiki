package main

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"connectrpc.com/connect"

	"go.graveland.dev/rafiki/pkg/adminpb"
	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/darajapool"
)

const darajaStateLabel = "rafiki/daraja-state"

// WireDaraja registers OnConnect and OnDisconnect callbacks on the given pool
// so that a disconnected daraja marks its child unreachable in the list, and
// a reconnect clears the label. It also records the registry (so Close and
// Kill can call Forget before the row vanishes), the pool itself, and the
// dial address — both needed by claudeRunner (agent_runtime.go) to launch a
// daraja from inside Spawn/Resume the same way the DarajaLaunch RPC does.
func (c *Controller) WireDaraja(pool *darajapool.Pool, reg *darajapool.Registry, dialAddr string) {
	if pool == nil || reg == nil {
		return
	}
	c.darajaReg = reg
	c.darajaPool = pool
	c.darajaDialAddr = dialAddr
	pool.OnConnect(c.onDarajaConnect)
	pool.OnLaunchDisconnect(c.onDarajaLaunchDisconnect)
	pool.OnLost(func(childID string) { c.darajaLost.Store(childID, struct{}{}) })
}

// relaunchLostDaraja resumes a claude child whose daraja stayed gone past the
// Runner's grace window. rec.Status is the child's pre-exit status, so a child
// that was mid-turn gets the continuation nudge and an idle one does not. The
// resume pends until the child's pinned executor is connected, and the
// executor-connect sweep launches it then. The exit that precedes this was
// recorded as an ordinary exit; a failed relaunch leaves the child exited.
func (c *Controller) relaunchLostDaraja(rec childstore.ChildRecord) {
	slog.Info("relaunching claude child after its daraja was lost",
		"childId", rec.ChildID, "executor", rec.Labels["rafiki/executor"])
	c.launchRecoveryResume(rec, ownedByMe)
}

// onDarajaConnect fires when a daraja (re-)connects for childID. It clears the
// unreachable label — if the child somehow survived a reconnect without being
// removed, leaving the label would be noise.
func (c *Controller) onDarajaConnect(childID string) {
	snap, ok := c.st.Get(childID)
	if !ok {
		// Child was closed/killed between disconnect and connect. Safe to drop.
		return
	}
	if snap.Labels[darajaStateLabel] == "" {
		// Already clean — no write needed.
		return
	}
	_, err := c.st.SetLabels(childID, map[string]string{}, []string{darajaStateLabel})
	if err != nil {
		slog.Warn("daraja: could not clear unreachable label",
			"childId", childID, "error", err)
	}
}

// onDarajaDisconnect fires when a daraja drops its connection for childID. It
// sets the unreachable label so rafiki list/get shows the child's true
// connectivity state rather than silently lying about streaming.
func (c *Controller) onDarajaLaunchDisconnect(childID string, digest [sha256.Size]byte) {
	if digest == ([sha256.Size]byte{}) { // test seam; real connections always have a digest
		c.onDarajaDisconnect(childID)
		return
	}
	value, ok := c.darajaNoticeBindings.Load(childID)
	if !ok {
		return
	}
	if value.(darajaNoticeBinding).digest != digest {
		slog.Warn("daraja: stale disconnect observation; a newer intent owns the row", "childId", childID)
		return
	}
	launch := value.(darajaNoticeBinding).launch
	// A disconnect can beat the initial wrapper install, so route the
	// observation by the committed intent, not the in-memory row.
	_ = c.st.Update(childID, func(s *childstore.Session) {
		if s.Labels[darajaNoticeLaunchLabel] == launch {
			s.Labels[darajaStateLabel] = "unreachable"
		}
	})
	// Reconnect may have won before the old relay's callback got here.
	if _, err := c.darajaPool.ClientFor(childID); err == nil {
		c.onDarajaConnect(childID)
		return
	}
	// A kill closes the relay itself. The exit handler still notifies if the
	// kill turns out not to have completed cleanly.
	if c.selfKilled.has(childID) {
		return
	}
	c.queueDarajaNotice(childID, launch, "the relay was disconnected when checked (it may have since reconnected; check current status)", false)
}

func (c *Controller) onDarajaDisconnect(childID string) {
	snap, ok := c.st.Get(childID)
	if !ok {
		// Child was already closed or exiting. The label write below would fail
		// ErrNotFound anyway — best effort, don't log.
		return
	}
	if !c.selfKilled.has(childID) {
		c.noticeDarajaUncertain(snap, "the relay disconnected")
	}
	if snap.Labels[darajaStateLabel] != "" {
		// Already marked. Don't write a duplicate.
		return
	}
	_, err := c.st.SetLabels(childID, map[string]string{
		darajaStateLabel: "unreachable",
	}, nil)
	if err != nil && !errors.Is(err, childstore.ErrNotFound) {
		// The child may have been deleted concurrently by Close. Best-effort.
		slog.Warn("daraja: could not mark child unreachable",
			"childId", childID, "error", err)
	}
}

// reapUnwrappedDaraja stops a known successful launch when no child.Child
// exists to shut it down. The executor resolves the group from its launch
// table by child ID; never signal a potentially recycled PGID from a label.
func (c *Controller) reapUnwrappedDaraja(childID, executorID string) {
	if c.darajaPool != nil {
		defer c.darajaPool.Evict(childID)
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(c.controlContext()), 8*time.Second)
	defer cancel()
	admin, err := c.execPoolConn.AdminClientFor(executorID)
	if err == nil {
		_, err = admin.Reap(ctx, connect.NewRequest(&adminpb.ReapRequest{ChildId: childID}))
	}
	if err != nil {
		slog.Warn("abort spawn: could not reap executor daraja", "childId", childID, "executor", executorID, "errorType", fmt.Sprintf("%T", err))
	}
}
