// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"fmt"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/types/known/durationpb"

	"go.graveland.dev/rafiki/pkg/adminpb"
	"go.graveland.dev/rafiki/pkg/child"
	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/darajapb"
	"go.graveland.dev/rafiki/pkg/protocol"
)

type claudeLaunchBinding struct{ executor, launch string }

// The context value is scoped to this one claimed resume (not an admission
// gate for ordinary Resume). Carry the old binding through to the intent CAS.
type exactClaudePredecessorKey struct{}

type claudeModelOverrideKey struct{}
type claudeModelOverride struct{ model, session string }

func bindingOf(snap childstore.Snapshot) claudeLaunchBinding {
	return claudeLaunchBinding{snap.Labels["rafiki/executor"], snap.Labels[childstore.DarajaLaunchLabel]}
}

var errDarajaBindingMismatch = errors.New("cannot verify ownership of the durable Claude launch")

func (c *Controller) checkDarajaBinding(ctx context.Context, snap childstore.Snapshot) error {
	if !c.ownsChildRow(snap) || c.pool == nil {
		return errDarajaBindingMismatch
	}
	b := bindingOf(snap)
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	var match bool
	err := c.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM conversations.child
  WHERE child_id=$1 AND closed_at IS NULL AND kind='claude'
    AND coalesce(daemon_id,'')=$2 AND coalesce(owner_user_id::text,'')=$3
    AND coalesce(labels->>'rafiki/executor','')=$4
    AND coalesce(labels->>($6::text),'')=$5)`, snap.ChildID, c.daemonID, snap.OwnerUserID, b.executor, b.launch, childstore.DarajaLaunchLabel).Scan(&match)
	if err == nil && !match {
		err = errDarajaBindingMismatch
	}
	if err != nil {
		return &connectapi.ControllerError{Code: protocol.ErrNotResumable, Message: "cannot verify current owned Claude launch binding", Err: err}
	}
	return ctx.Err()
}

const exactStopWindow = 16 * time.Second // full reconciliation budget after the stop attempt

func (c *Controller) queryDarajaReaped(ctx context.Context, id string, b claudeLaunchBinding) (bool, error) {
	if c.execPoolConn == nil || b.executor == "" || b.launch == "" {
		return false, errors.New("missing executor or exact launch binding")
	}
	admin, err := c.execPoolConn.AdminClientFor(b.executor)
	if err != nil {
		return false, err
	}
	resp, err := admin.QueryLaunch(ctx, connect.NewRequest(&adminpb.QueryLaunchRequest{ChildId: id, LaunchId: b.launch}))
	if err != nil {
		return false, err
	}
	msg := resp.Msg
	if msg.GetChildId() != id || msg.GetLaunchId() != b.launch {
		return false, errors.New("executor answered for a different launch")
	}
	return msg.GetOutcome() == adminpb.LaunchOutcome_LAUNCH_OUTCOME_REAPED, nil
}

func exactStopUnknown(id string, b claudeLaunchBinding, err error) error {
	return &connectapi.ControllerError{Code: protocol.ErrNotResumable,
		Message: fmt.Sprintf("Claude stop UNKNOWN for %s launch %q on executor %q; no replacement was started. Check the pinned executor and stop any surviving process before ordinary Resume", id, b.launch, b.executor), Err: err}
}

// Distinguish refusal before any stop/reconciliation from a failed stop.
var errClaudeStopNotAttempted = errors.New("stop not attempted")

func exactStopRefused(err error) error {
	return &connectapi.ControllerError{Code: protocol.ErrNotResumable,
		Message: "cannot verify current Claude launch; nothing was stopped", Err: errors.Join(errClaudeStopNotAttempted, err)}
}

// stopClaudeExactClaimed is shared with guarded compaction relaunch. The
// caller holds the lifecycle claim until it either refuses or installs the
// replacement; it must recheck Vault end-of-use after releasing the claim.
// Unlike operator Kill, this has no child-ID-only stop fallback. A caller
// without a wrapper can only query the durable current launch on its pin.
func (c *Controller) stopClaudeExactClaimed(ctx context.Context, snap childstore.Snapshot, ch *child.Child) error {
	id, b := snap.ChildID, bindingOf(snap)
	if err := ctx.Err(); err != nil {
		return exactStopRefused(err)
	}
	current, exists := c.st.Get(id)
	runner, _ := c.cm.Get(id)
	if !exists || current.Kind != protocol.KindClaude || current.Native || !c.ownsChildRow(current) ||
		bindingOf(current) != b || current.OwnerUserID != snap.OwnerUserID || runner != ch {
		return exactStopRefused(errors.New("current owned Claude child changed"))
	}
	remote := childstore.IsDaraja(snap.Labels) || b.executor != "" || (ch != nil && ch.IsManagedClaudeRunner())
	if remote {
		if err := c.checkDarajaBinding(ctx, current); err != nil {
			return exactStopRefused(err)
		}
		if ch != nil {
			launch, _ := ch.ManagedLaunch()
			if !ch.IsManagedClaudeRunner() || (launch != "" && launch != b.launch) {
				return exactStopRefused(errors.New("runner is not the current managed launch"))
			}
		}
	} else if ch == nil {
		return exactStopRefused(errors.New("previous local Claude process has no owned Wait; use ordinary Resume"))
	}

	var stopErr error
	var acked bool
	if ch != nil {
		if !remote {
			// Preserve Claude's interrupt/flush path before the local kill ladder.
			if err := ch.Interrupt(); err != nil {
				return fmt.Errorf("interrupt local Claude: %w", err)
			}
		}
		stopCtx, cancel := context.WithTimeout(ctx, exactStopWindow)
		_, stopErr = c.stopForKill(stopCtx, id, ch, false, abortShutdownGrace, abortKillGrace)
		cancel()
		_, terminal := ch.ManagedLaunch()
		acked = terminal != "" && terminal == b.launch
	}
	if !remote {
		if !ch.WaitedForLocalProcess() {
			return fmt.Errorf("local Claude stop unconfirmed: %w", errors.Join(stopErr, errors.New("owned Wait did not confirm exit")))
		}
	} else {
		// Even an exact Shutdown ACK precedes the Admin slot retirement. Query
		// is mandatory; also recovers an ACK lost in transit or across daemon boot.
		queryCtx, cancel := context.WithTimeout(ctx, exactStopWindow)
		defer cancel()
		ticker := time.NewTicker(50 * time.Millisecond)
		defer ticker.Stop()
		for {
			reaped, err := c.queryDarajaReaped(queryCtx, id, b)
			if err != nil {
				return exactStopQueryError(id, b, acked, errors.Join(stopErr, err))
			}
			if reaped {
				break
			}
			select {
			case <-queryCtx.Done():
				return exactStopQueryError(id, b, acked, errors.Join(stopErr, queryCtx.Err()))
			case <-ticker.C:
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	settled, ok := c.st.Get(id)
	_, live := c.cm.Get(id)
	if !ok || live || settled.Status != protocol.StatusExited || bindingOf(settled) != b || settled.OwnerUserID != snap.OwnerUserID || !c.ownsChildRow(settled) {
		return exactStopUnknown(id, b, errors.New("current wrapper has not finished settling"))
	}
	return nil
}

func exactStopQueryError(id string, b claudeLaunchBinding, acked bool, err error) error {
	if acked {
		return &connectapi.ControllerError{Code: protocol.ErrNotResumable, Message: fmt.Sprintf("Claude launch %s on executor %s acknowledged stop, but slot retirement is UNKNOWN; no replacement was started. Check the pinned executor before ordinary Resume", b.launch, b.executor), Err: err}
	}
	return exactStopUnknown(id, b, err)
}

func waitForClaimedStop(ctx context.Context, cm *ChildManager, ch *child.Child) bool {
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for {
		if current, _ := cm.Get(ch.ID); current != ch {
			return true
		}
		select {
		case <-ctx.Done():
			return false
		case <-ticker.C:
		}
	}
}

// Ordinary Kill still attempts the tracked Host even without a wrapper. A
// failed/absent relay is not success. An already recorded exact death may
// classify an exited child but is never a prerequisite to sending Shutdown.
func (c *Controller) stopUnwrappedDaraja(ctx context.Context, snap childstore.Snapshot) (protocol.KillResponseData, error) {
	if !c.ownsChildRow(snap) {
		if snap.Status == protocol.StatusExited {
			return protocol.KillResponseData{}, &connectapi.ControllerError{Code: protocol.ErrExitedStopUnconfirmed, Message: "remote Claude stop was not confirmed; child is owned by another daemon"}
		}
		return protocol.KillResponseData{}, errors.New("cannot stop a Claude child owned by another daemon")
	}
	id := snap.ChildID
	start := time.Now()
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), exactStopWindow)
	defer cancel()
	var stopErr error
	if c.darajaPool != nil {
		cli, err := c.darajaPool.ClientFor(id)
		if err == nil {
			resp, rpcErr := cli.Shutdown(ctx, connect.NewRequest(&darajapb.ShutdownRequest{Grace: durationpb.New(child.TermGrace)}))
			if rpcErr == nil && resp.Msg.GetExitCode() != -1 {
				out := protocol.KillResponseData{Signal: resp.Msg.GetSignal(), Duration: time.Since(start)}
				if out.Signal == "" {
					code := int(resp.Msg.GetExitCode())
					out.ExitCode = &code
				}
				return out, nil
			}
			err = rpcErr
		}
		stopErr = err
	}
	if reaped, _ := c.queryDarajaReaped(ctx, id, bindingOf(snap)); reaped {
		return protocol.KillResponseData{}, &connectapi.ControllerError{Code: protocol.ErrChildExited, Message: "child has already exited"}
	}
	code := protocol.ErrInternal
	if snap.Status == protocol.StatusExited {
		// The row can be closed or skipped in a sweep. This classification
		// says nothing about whether the remote process has actually stopped.
		code = protocol.ErrExitedStopUnconfirmed
	}
	return protocol.KillResponseData{}, &connectapi.ControllerError{Code: code, Message: "remote Claude stop was not confirmed; check the pinned executor", Err: stopErr}
}
