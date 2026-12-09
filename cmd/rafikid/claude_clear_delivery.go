// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"go.graveland.dev/rafiki/pkg/child"
	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/inbox"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/slashcmd"
)

const claudeClearMarkTimeout = 5 * time.Second

func isClaudeClear(text string) bool {
	cmd, _, _ := slashcmd.Parse(text)
	return cmd == slashcmd.Clear
}

func validClaudeClear(mode inbox.Mode, text string, attachments []inbox.Attachment) bool {
	return mode == inbox.ModePrompt && len(attachments) == 0 && text == "/clear"
}

func invalidClaudeClear(reason string) error {
	return &connectapi.ControllerError{Code: protocol.ErrInvalidArgs, Message: "Claude /clear " + reason}
}

func (c *Controller) claudeClearTarget(id string) (*child.Child, childstore.Snapshot, error) {
	if err := c.validateSendTarget(id); err != nil {
		return nil, childstore.Snapshot{}, err
	}
	ch, live := c.cm.Get(id)
	snap, ok := c.st.Get(id)
	if !live || !ok || snap.Kind != protocol.KindClaude || !c.claudeDeliveries.hasInstance(ch) {
		return nil, snap, invalidClaudeClear("requires a tracked live launch")
	}
	if _, err := c.claudeRelaunchSession(ch, snap); err != nil {
		return nil, snap, invalidClaudeClear("requires an established, confirmed session")
	}
	return ch, snap, nil
}

func (r *claudeDeliveryRegistry) hasInstance(ch *child.Child) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	gen := r.insts[ch]
	return gen != 0 && r.gens[ch.ID] == gen
}

// Only a committed and deliverable single row reaches here. Register it for
// the exact instance we enqueue to; looking up the child again by ID after
// registration could write a command into a replacement without a witness.
func (c *Controller) deliverClaudeClear(ctx context.Context, b inbox.Batch) error {
	ch, snap, err := c.claudeClearTarget(b.ChildID)
	if err != nil {
		return err
	}
	u, err := uuid.NewV7()
	if err != nil {
		return fmt.Errorf("inbox: mint Claude /clear delivery UUID: %w", err)
	}
	gen, ok := c.claudeDeliveries.registerFor(ch, b.ChildID, u.String(), b.IDs[0], b.Frags[0], nil, true)
	if !ok {
		return invalidClaudeClear("launch changed before delivery")
	}
	frame, err := buildInjectionFrame(b, "", u.String())
	if err == nil {
		err = ch.SendBeforeEnqueue(frame, func() error {
			if err := ctx.Err(); err != nil {
				return err
			}
			// Recheck just before the marker: no marking on backpressure, known
			// retirement, an unconfirmed token or a refused inbox admission.
			current, found := c.st.Get(b.ChildID)
			if !found || current.SessionID != snap.SessionID || !c.claudeDeliveries.hasClear(ch, gen, u.String()) {
				return invalidClaudeClear("launch or session changed before delivery")
			}
			if _, err := c.claudeRelaunchSession(ch, current); err != nil {
				return err
			}
			if c.clearMarker != nil {
				markCtx, cancel := context.WithTimeout(ctx, claudeClearMarkTimeout)
				defer cancel()
				return c.clearMarker.MarkClearPending(markCtx, b.ChildID)
			}
			return nil
		})
	}
	if err != nil {
		c.claudeDeliveries.drop(b.ChildID, gen, u.String())
	}
	return err
}

func (r *claudeDeliveryRegistry) hasClear(ch *child.Child, gen uint64, id string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.insts[ch] == gen && r.gens[ch.ID] == gen && r.rows[claudeDeliveryKey{childID: ch.ID, gen: gen, uuid: id}].clear
}
