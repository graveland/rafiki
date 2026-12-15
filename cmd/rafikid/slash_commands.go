// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"fmt"
	"time"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/inbox"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/proxyenv"
	"go.graveland.dev/rafiki/pkg/server"
	"go.graveland.dev/rafiki/pkg/slashcmd"
)

// clearMarker is the capture seam a /clear needs: flag the child's main
// conversation so capture records the next divergent head as a clear boundary.
type clearMarker interface {
	MarkClearPending(ctx context.Context, externalRef string) error
}

// handleSlashCommand classifies in. handled is true when the command was
// fully executed here (nothing is queued; the returned id is empty). When
// handled is false and err is nil the caller continues with the normal
// persist-and-deliver path; the command's side effects are already done.
func (c *Controller) handleSlashCommand(ctx context.Context, in inbox.Inbound) (handled bool, err error) {
	if in.Mode != inbox.ModePrompt {
		return false, nil
	}
	cmd, args, ok := slashcmd.Parse(in.Text)
	if !ok {
		return false, nil
	}
	snap, found := c.st.Get(in.ChildID)
	if !found {
		return false, &connectapi.ControllerError{Code: protocol.ErrChildNotFound, Message: "child not found: " + in.ChildID}
	}
	if !slashcmd.Supports(snap.Kind, cmd) {
		return false, &connectapi.ControllerError{Code: protocol.ErrInvalidArgs, Message: "/" + string(cmd) + " is not supported for " + snap.Kind + " children"}
	}
	switch cmd {
	case slashcmd.Exit:
		_, err := c.Kill(ctx, in.ChildID, 5*time.Second, 5*time.Second)
		return true, err
	case slashcmd.Clear:
		if err := c.checkCompactionOpen(ctx, in.ChildID, false); err != nil {
			return true, err
		}
		if snap.Kind != protocol.KindClaude {
			// A fundi engine owns its history and moves its own horizon when the
			// prompt reaches it (pkg/fundi Engine.runSlash); there is no session
			// id to adopt and no capture boundary to flag.
			return false, nil
		}
		if _, finished := c.finishedCaptureSession(in.ChildID); finished {
			return false, nil
		}
		// Mark first, arm second: a failed mark must leave nothing armed, or
		// the next unrelated session id change would be adopted as a clear.
		if c.clearMarker != nil {
			if err := c.clearMarker.MarkClearPending(ctx, in.ChildID); err != nil {
				return false, err
			}
		}
		c.clearExpected.Store(in.ChildID, struct{}{})
		return false, nil
	case slashcmd.Model:
		if err := c.checkCompactionOpen(ctx, in.ChildID, false); err != nil {
			return true, err
		}
		return true, c.switchClaudeModel(ctx, snap, args)
	case slashcmd.Compact:
		// claude passthrough, or the fundi engine's own manual compaction:
		// either way the prompt falls through to the normal path with no side
		// effects here.
		return false, nil
	}
	return false, nil
}

// switchClaudeModel stops and replaces a Claude child under a single lifecycle
// claim. The model is applied to the resume candidate, not written to the old
// row before the stop or to a failed replacement.
func (c *Controller) switchClaudeModel(ctx context.Context, snap childstore.Snapshot, arg string) error {
	if id := server.IdentityFromContext(ctx); id != nil && !id.IsUserCredential() {
		return &connectapi.ControllerError{Code: protocol.ErrPermissionDenied, Message: "/model is an operator command"}
	}
	const fork = "; use `rafiki models switch` to move it with a fork"
	target, ok := proxyenv.RestartModel(arg)
	if !ok {
		return &connectapi.ControllerError{Code: protocol.ErrInvalidArgs,
			Message: fmt.Sprintf("/model: %q is not an Anthropic model id a running claude child can restart onto%s", arg, fork)}
	}
	childID := snap.ChildID
	if !c.spawnClaims.tryClaim(childID) {
		return closeLifecycleBusy(childID)
	}
	defer func() {
		c.spawnClaims.release(childID)
		c.endVaultAsync(childID)
	}()
	if err := c.checkCompactionOpen(ctx, childID, false); err != nil {
		return err
	}
	if err := c.checkRelaunchOpen(ctx, childID); err != nil {
		return err
	}
	if _, blocked := c.budgetHalted(childID); blocked {
		return &connectapi.ControllerError{Code: protocol.ErrBudgetExhausted, Message: "child budget exhausted"}
	}
	snap, ok = c.st.Get(childID)
	if !ok || snap.Kind != protocol.KindClaude || snap.Native || !c.ownsChildRow(snap) {
		return &connectapi.ControllerError{Code: protocol.ErrNotResumable, Message: "/model requires a current owned Claude child"}
	}
	if !proxyenv.AnthropicModel(snap.Model) {
		return &connectapi.ControllerError{Code: protocol.ErrInvalidArgs,
			Message: fmt.Sprintf("/model: this child runs %q, which was registered at launch and cannot be changed in place%s", snap.Model, fork)}
	}
	ch, _ := c.cm.Get(childID)
	sessionID := snap.SessionID
	if ch != nil {
		sessionID = liveOrRecordedSessionID(ch, snap)
	}
	if sessionID == "" {
		return &connectapi.ControllerError{Code: protocol.ErrInvalidArgs,
			Message: "/model: this child has no session yet (it has not taken a turn), so there is nothing to carry over; spawn it on the model you want"}
	}
	b := bindingOf(snap)
	remote := childstore.IsDaraja(snap.Labels) || b.executor != ""
	if !remote && c.claudeExecutorRouted() {
		return fmt.Errorf("/model: original local Claude execution mode is no longer available")
	}
	stopErr := c.stopClaudeExactClaimed(ctx, snap, ch)
	if errors.Is(stopErr, errClaudeStopNotAttempted) {
		return stopErr
	}
	if err := c.finishClaimedKill(ctx, childID, ch, protocol.KillResponseData{}, stopErr); err != nil {
		return err
	}
	if _, blocked := c.budgetHalted(childID); blocked {
		return &connectapi.ControllerError{Code: protocol.ErrBudgetExhausted, Message: "child budget exhausted"}
	}
	if remote {
		if !c.claudeExecutorRouted() {
			return exactStopUnknown(childID, b, fmt.Errorf("executor routing is unavailable"))
		}
		ctx = context.WithValue(ctx, exactClaudePredecessorKey{}, b)
	}
	ctx = context.WithValue(ctx, claudeModelOverrideKey{}, claudeModelOverride{target, sessionID})
	if _, err := c.resumeClaimed(ctx, childID, "", false); err != nil {
		return fmt.Errorf("/model: resume after confirmed stop: %w", err)
	}
	c.registerSchedules(ctx, childID, false)
	return nil
}
