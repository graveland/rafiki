// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"

	"go.graveland.dev/rafiki/pkg/child"
	"go.graveland.dev/rafiki/pkg/compactops"
	"go.graveland.dev/rafiki/pkg/inbox"
	"go.graveland.dev/rafiki/pkg/inject"
)

// The ID is allocated by Admit and cannot be assigned by an ordinary inbox
// sender. Using it as the row ID makes insertion safe after a lost reply.
const claudeHandoverSource = string(inject.KindHandover)

func (c *Controller) ensureClaudeHandoverRow(ctx context.Context, op compactops.Op, envelope string) error {
	_, err := c.pool.Exec(ctx, `INSERT INTO conversations.agent_inbox
 (id, child_id, mode, source, coalesce_key, body)
 SELECT o.id, c.child_id, 'prompt', $4, o.id, $5
 FROM conversations.child c JOIN conversations.child_compaction o USING (child_id)
 WHERE o.id=$1 AND c.child_id=$2 AND c.daemon_id=$3 AND c.closed_at IS NULL
   AND o.phase='delivering' FOR SHARE OF c, o
 ON CONFLICT (id) DO NOTHING`, op.ID, op.ChildID, c.daemonID, claudeHandoverSource, envelope)
	return err
}

// Only the detached phase driver calls this, while holding the lifecycle
// claim. An ordinary queue batch (even one containing this row alone) never
// confers authority to write it. Keep the row pending until the durable
// request witness is accepted, not merely an echo or a successful stdin write.
func (c *Controller) writeClaudeHandover(ctx context.Context, op compactops.Op, run *compactionRun, ch *child.Child, envelope string) error {
	if _, halted := c.budgetHalted(op.ChildID); halted {
		return errInboxBudgetHeld
	}
	var stored string
	err := c.pool.QueryRow(ctx, `SELECT i.body FROM conversations.agent_inbox i
 JOIN conversations.child c USING (child_id) JOIN conversations.child_compaction o ON o.child_id=c.child_id AND o.id=i.id
 WHERE i.id=$1 AND c.child_id=$2 AND c.daemon_id=$3 AND c.closed_at IS NULL
   AND i.source=$4 AND i.mode='prompt' AND i.state='pending' AND o.phase='delivering'`,
		op.ID, op.ChildID, c.daemonID, claudeHandoverSource).Scan(&stored)
	if err != nil {
		return err
	}
	if stored != envelope || c.refuseSecretInput(op.OwnerUserID, stored) != nil {
		return errors.New("compact: stored hand-over does not match the checked envelope")
	}
	// The persisted body is already wrapped. Build one raw prompt, with the
	// same tracked delivery UUID as an ordinary direct Claude prompt.
	b := inbox.Batch{ChildID: op.ChildID, Mode: inbox.ModePrompt, IDs: []string{op.ID}, Frags: []string{stored}}
	uuid, gen, err := c.claudeDeliveryFor(b, "")
	if err != nil {
		return err
	}
	if uuid == "" {
		return errors.New("compact: no tracked Claude delivery generation")
	}
	frame, err := buildInjectionFrame(b, "", uuid, "")
	if err == nil {
		if ctx.Err() != nil || !c.compactionExemptRow(op.ChildID, op.ID) {
			err = errInboxCompactionHeld
		} else if current, _ := c.cm.Get(op.ChildID); current != ch {
			err = errors.New("compact: replacement instance changed")
		} else if _, halted := c.budgetHalted(op.ChildID); halted {
			err = errInboxBudgetHeld
		} else {
			// Stdin has no consumption ACK. Even an error can mean the
			// bytes landed, so only a new exact instance can redrive this row.
			run.claude.handoverAttempt = ch
			err = ch.Send(frame)
		}
	}
	if err != nil {
		c.claudeDeliveries.drop(op.ChildID, gen, uuid)
	}
	return err
}

// The clear-consuming append stores the synthetic root, the exact user
// envelope and the completed request attachment in one transaction. Start
// from the cut's actual predecessor, not the current head or a window of
// new messages. Later turns may have moved the conversation head away.
func (c *Controller) readClaudeHandoverWitness(ctx context.Context, spec captureHandoverSpec, boundary string, alternateText ...string) (captureHandoverWitness, bool, error) {
	rows, err := c.pool.Query(ctx, `WITH RECURSIVE cut_path AS (
 SELECT id, ordinal FROM conversations.conversation_message
 WHERE conversation_id=$1::uuid AND parent_id IS NULL AND derived_from_id=$2::uuid
   AND ($3='' OR id::text=$3)
 UNION ALL
 SELECT m.id,m.ordinal FROM conversations.conversation_message m JOIN cut_path p ON m.parent_id=p.id
 WHERE m.conversation_id=$1::uuid
 ) SELECT t.id::text,t.created_at FROM conversations.conversation_turn t
 JOIN cut_path p ON p.id=t.request_head_id
 WHERE t.conversation_id=$1::uuid AND t.protocol='anthropic' AND t.status='complete' AND t.error IS NULL
   AND t.thread_id IS NULL AND t.response_message_id IS NOT NULL
 ORDER BY t.response_ordinal,t.created_at,t.id LIMIT 32`, spec.Conversation, spec.PreviousHead, boundary)
	if err != nil {
		return captureHandoverWitness{}, false, err
	}
	var keys []captureHandoverWitness
	for rows.Next() {
		var w captureHandoverWitness
		if err := rows.Scan(&w.Turn, &w.CreatedAt); err != nil {
			rows.Close()
			return captureHandoverWitness{}, false, err
		}
		keys = append(keys, w)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return captureHandoverWitness{}, false, err
	}
	for _, w := range keys {
		a, err := c.captureStore.CompletedRequestAttachment(ctx, spec.Conversation, w.Turn, w.CreatedAt)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				continue
			}
			return captureHandoverWitness{}, false, fmt.Errorf("read hand-over attachment: %w", err)
		}
		root, user := a.HandoverNodes(spec.Text, spec.PreviousHead)
		for _, text := range alternateText {
			if root != nil {
				break
			}
			root, user = a.HandoverNodes(text, spec.PreviousHead)
		}
		if root == nil || (boundary != "" && boundary != root.ID) {
			continue
		}
		w.Conversation, w.RequestHead, w.Boundary, w.Handover = a.ConversationID, a.HeadID, root.ID, user.ID
		return w, true, nil
	}
	return captureHandoverWitness{}, false, nil
}

func sameClaudeHandoverWitness(a, b captureHandoverWitness) bool {
	return a.Conversation == b.Conversation && a.Boundary == b.Boundary && a.Handover == b.Handover && a.RequestHead == b.RequestHead
}
