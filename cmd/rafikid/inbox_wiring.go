// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/types/known/timestamppb"

	"go.graveland.dev/rafiki/pkg/connectapi"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/inbox"
	"go.graveland.dev/rafiki/pkg/inboxdb"
	"go.graveland.dev/rafiki/pkg/inject"
	"go.graveland.dev/rafiki/pkg/protocol"
)

// inboxStore returns a durable inbox store, or an in-memory one when there is
// no database. Mirrors eventLogStore.
func inboxStore(pool *pgxpool.Pool) inbox.Store {
	if pool == nil {
		return inbox.NewMemory()
	}
	return inboxdb.New(pool)
}

// sentFrame is one written-but-unconfirmed injection: the rows it accounts for
// and the child that owes an ack.
//
// It is deliberately NOT persisted. Losing it means the rows stay 'sent' and a
// restart returns them to pending, which is exactly the behaviour we want —
// the process that held the map is the process the child died with.
type sentFrame struct {
	childID string
	rowIDs  []string
}

// inboxBatchConfig reads the caps on one delivered batch.
//
// They are read here rather than into eventbuf.Config because coalescing
// happens at DELIVERY now, over the persisted rows: the buffer schedules, the
// rows decide what is in the batch. RAFIKI_EVENTBUF_MAX_BYTES_PER_FRAGMENT is
// the one cap that still belongs to the buffer, because it applies on the way
// in — an oversized fragment must never reach the store at all.
func inboxBatchConfig() inbox.BatchConfig {
	return inbox.BatchConfig{
		MaxFragments:     envInt("RAFIKI_EVENTBUF_MAX_FRAGMENTS", 30),
		MaxBytesPerFlush: envInt("RAFIKI_EVENTBUF_MAX_BYTES_PER_FLUSH", 65536),
	}
}

// errInboxDeferred is the sentinel deliverInbox returns for a script child:
// the batch is deliberately left PENDING (nothing was written, nothing was
// consumed) because the child's Receive stream is its delivery path, not its
// stdin. Callers that deliver opportunistically log it at Debug, never as a
// failure — a queued row behind a script child is the normal state.
var errInboxDeferred = errors.New("inbox: deferred to the child's Receive stream")

// errInboxBudgetHeld is the sentinel deliverInbox returns for a prompt-mode
// batch aimed at a child that is over budget (budgetHalted). Like
// errInboxDeferred it leaves the batch PENDING and is a normal, quiet outcome
// for every opportunistic caller; the rows go out when the budget is raised
// (releaseHeldInbox).
var errInboxBudgetHeld = errors.New("inbox: held, the child is over its budget")

// errInboxRelaunchHeld is the sentinel deliverInbox returns while a relaunch
// holds this claude child's inbox: a message written now would go to the
// process about to be stopped, so the row stays pending for the relaunch's
// own drain after the resume.
var errInboxRelaunchHeld = errors.New("inbox: held, the child is being relaunched")

// quietDeferral reports whether a delivery error is a queued-not-failed
// outcome: the batch stays pending and the caller has nothing to warn about.
func quietDeferral(err error) bool {
	return errors.Is(err, errInboxDeferred) || errors.Is(err, errInboxBudgetHeld) ||
		errors.Is(err, errInboxCompactionHeld) || errors.Is(err, errInboxRelaunchHeld)
}

// newInboxQueue builds the controller's queue. Validation runs before persist
// so a send to a dead child is still a clean error rather than a row nobody
// will consume.
func (c *Controller) newInboxQueue(store inbox.Store) *inbox.Queue {
	c.inboxStore = store
	return inbox.NewQueue(inbox.QueueConfig{
		Store:    store,
		Validate: c.validateSendTarget,
		Deliver:  c.deliverInbox,
		Batch:    c.inboxBatch,
	})
}

// validateSendTarget is the command-plane check: does this child exist and can
// it still be sent to. Shared by the queue (before persisting) and sendFrame
// (before writing), so the two cannot drift.
func (c *Controller) validateSendTarget(childID string) error {
	snap, ok := c.st.Get(childID)
	if !ok {
		return &connectapi.ControllerError{Code: protocol.ErrChildNotFound, Message: "child not found: " + childID}
	}
	if err := validateNativeSend(snap); err != nil {
		return err
	}
	if _, held := c.compactionHeld(childID); held && snap.Kind == protocol.KindClaude {
		// This is admission to the durable inbox, never delivery to the
		// retiring process. Every write path checks the same compaction hold.
		return nil
	}
	switch snap.Status {
	case protocol.StatusShuttingDown:
		// A relaunch's stop is not a death: the message stays queued durably
		// and the relaunch delivers it once after the resume.
		if snap.Kind == protocol.KindClaude && c.claudeRelaunchHeld(childID) {
			return nil
		}
		return &connectapi.ControllerError{Code: protocol.ErrChildShuttingDown, Message: "child is shutting down"}
	case protocol.StatusExited:
		// A resume/respawn claim in flight means this is not really a dead
		// child, just one whose stored status has not caught up yet (see
		// childClaimSet.relaunching). Rejecting here used to fail the durable
		// Accept for anything pushed at a child mid-crash-recovery, degrading
		// it to an in-memory orphan whose one retry hit this exact same
		// rejection a moment later and lost the message for good. Falling
		// through lets it queue durably instead, so replayInbox's post-resume
		// drain can still deliver it once the child is live again.
		if !c.spawnClaims.relaunching(childID) {
			return &connectapi.ControllerError{Code: protocol.ErrChildExited, Message: "child has exited"}
		}
	}
	return nil
}

// inboundFromFrame recognises the three frames that mean "work for a turn".
// Everything else — get_state, extension_ui_response, new_session — is a
// control frame and must keep going straight to the child.
func inboundFromFrame(childID string, frame json.RawMessage) (inbox.Inbound, bool) {
	var hdr struct {
		Type    string `json:"type"`
		Message string `json:"message"`
	}
	if err := json.Unmarshal(frame, &hdr); err != nil {
		return inbox.Inbound{}, false
	}
	switch hdr.Type {
	case "prompt":
		return inbox.Inbound{ChildID: childID, Mode: inbox.ModePrompt, Text: hdr.Message}, true
	case "steer":
		return inbox.Inbound{ChildID: childID, Mode: inbox.ModeSteer, Text: hdr.Message}, true
	case "abort":
		return inbox.Inbound{ChildID: childID, Mode: inbox.ModeAbort}, true
	}
	return inbox.Inbound{}, false
}

// buildInjectionFrame renders one batch as the child-facing frame.
//
// The id is the FRAME id, not a row id: a coalesced batch is many rows and one
// frame, and the child can only echo one identifier. The controller maps it
// back through sentFrames.
//
// An empty frameID is omitted rather than written as "": it means nothing acks
// this frame, which is the orphan path (no rows to retire) and the pre-durable
// behaviour for any runtime that does not speak the ack.
//
// An abort carries no id because nothing acks it — there is no turn for it to
// enter, only one to cancel.
//
// A batch with a Source is a message the DAEMON is injecting, not one a human
// typed, so it is wrapped in pkg/inject's envelope: the agent can tell it was
// not the user, and the kind rides in the opening element for the cockpit to
// decorate. A direct message (Source empty) is never wrapped — that text IS the
// user's own.
//
// clockLine, when non-empty, is prepended OUTSIDE the envelope so the child
// sees the delivery time without it being part of any event's body. The caller
// decides it (wake_clock.go), because only the controller knows the child's
// last stamp and last message.
//
// deliveryUUID names this message to a harness that acknowledges by echo (a
// claude child, see claude_delivery.go). It is written only where one echo can
// name one row, and omitted otherwise — so a frame that carried none is
// byte-identical to what it always was, and a fundi child's `id` (a FRAME id,
// which its own runtime consumes) is never confused with it.
//
// The source is COERCED, never refused. A render failure here would be a
// poison message: deliverInbox returns the error, Queue.deliver stops at the
// first one and leaves the batch pending, so it retries forever and blocks
// every later message to that child. A renamed kind is strictly better than a
// permanently stalled inbox, and every writer today passes a constant that
// needs no coercion at all.
func buildInjectionFrame(b inbox.Batch, frameID, deliveryUUID, clockLine string) (json.RawMessage, error) {
	if b.Mode == inbox.ModeAbort {
		return json.RawMessage(`{"type":"abort"}`), nil
	}
	kind := "prompt"
	if b.Mode == inbox.ModeSteer {
		kind = "steer"
	}
	body := strings.Join(b.Frags, "\n")
	if b.Peer {
		// Each peer row is already an agent message envelope; the batch is
		// one envelope carrying every fragment, in acceptance order.
		joined, err := renderPeerMessage(b.Frags)
		if err != nil {
			return nil, fmt.Errorf("inbox: render peer batch: %w", err)
		}
		body = joined
	} else if b.Source != "" {
		// Coerce cannot fail: it folds an unrepresentable source into the
		// charset, so there is no error arm to take here.
		source := b.Source
		if source == inbox.DarajaNoticeSource {
			source = string(inject.KindExecutor)
		}
		wrapped, err := inject.Render(inject.Coerce(source), body)
		if err != nil {
			// Unreachable, and deliberately not fatal: deliver the text
			// unwrapped rather than wedge this child's queue forever.
			slog.Warn("inbox: could not wrap an injected frame; delivering it unwrapped",
				"childId", b.ChildID, "source", b.Source, "error", err)
		} else {
			body = wrapped
		}
	}
	if clockLine != "" {
		body = clockLine + "\n" + body
	}
	// Attachments ride the frame beside the text. Omitted when empty so every
	// existing frame is byte-identical to what it was, which keeps a fundi
	// child built before this change parsing them unchanged.
	out, err := json.Marshal(struct {
		Type         string             `json:"type"`
		ID           string             `json:"id,omitempty"`
		DeliveryUUID string             `json:"delivery_uuid,omitempty"`
		Message      string             `json:"message"`
		Attachments  []inbox.Attachment `json:"attachments,omitempty"`
	}{kind, frameID, deliveryUUID, body, b.Attachments})
	if err != nil {
		return nil, fmt.Errorf("inbox: marshal injection frame: %w", err)
	}
	return out, nil
}

// childFrameLimit is the largest stdin frame childID's runtime will accept, or
// 0 for a runtime that imposes no limit of its own.
//
// fundi reads stdin through protocol.FrameReader at protocol.MaxFrameBytes, so
// a larger frame is one it discards. Refusing it before the write is what
// turns a silently dropped message into an error its sender can act on. A
// claude child has no such reader and a script child is never written to at
// all, so both keep their existing behaviour (0).
func (c *Controller) childFrameLimit(childID string) int {
	snap, ok := c.st.Get(childID)
	if !ok || snap.Kind != protocol.KindFundi {
		return 0
	}
	return protocol.MaxFrameBytes
}

// acceptFrameLimit is the limit a message is checked against at accept, and
// the bytes the written frame adds after the measured JSON. A peer message is
// capped for every target kind, because a batch of them is written as one
// frame, and counts the newline the reader counts.
func (c *Controller) acceptFrameLimit(in inbox.Inbound) (limit, newline int) {
	if in.Source == inbox.PeerSource {
		return protocol.MaxFrameBytes, 1
	}
	return c.childFrameLimit(in.ChildID), 0
}

// promptFrameBytes is the size the frame for in will be, rendered by the same
// builder delivery uses — so the estimate cannot drift from the real thing —
// with a REAL id, whose length delivery will also write. Minting one costs a
// rand read and keeps an at-the-limit prompt from passing here only to be
// refused at delivery. It materialises the base64 to measure it, which is the
// price of not duplicating the frame's shape: a send is one human action, and
// the payload is about to be marshalled for the inbox row anyway.
//
// The header is the recipient kind's: a claude frame names its message with a
// delivery uuid and carries no `id`, every other frame carries an `id`. A
// claude frame written with no live launch omits the uuid, so this is its
// largest shape.
func promptFrameBytes(in inbox.Inbound, kind string) (int, error) {
	id, uuidText := frameHeaderFor(kind)
	batch := inbox.Batch{
		ChildID:     in.ChildID,
		Mode:        in.Mode,
		Source:      in.Source,
		Peer:        in.Source == inbox.PeerSource,
		Frags:       []string{in.Text},
		Attachments: in.Attachments,
	}
	clockLine := ""
	if isDaemonEventFrame(batch) {
		clockLine = maxWakeClockLine()
	}
	frame, err := buildInjectionFrame(batch, id, uuidText, clockLine)
	if err != nil {
		return 0, err
	}
	return len(frame), nil
}

// frameHeaderFor returns a frame id and a delivery uuid of the lengths
// deliverInbox writes for a recipient of kind.
func frameHeaderFor(kind string) (frameID, deliveryUUID string) {
	if kind == protocol.KindClaude {
		return "", uuid.Nil.String()
	}
	id, _ := inbox.NewID()
	return id, ""
}

// rejectBatch retires rows the child can never be given, and says so on the
// child's own event stream.
//
// Not silent, and not a Drop: only this batch goes, so a message stuck behind
// it is still delivered. The event is the durable record — a direct sender
// already got ErrPayloadTooLarge at accept, but a row can also arrive from the
// event buffer or from a daemon that predates the check, and this is the one
// place an operator hears about that.
func (c *Controller) rejectBatch(b inbox.Batch, reason string) error {
	if c.inbox == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	n, err := c.inbox.Reject(ctx, b.ChildID, b.IDs, reason)
	if err != nil {
		return fmt.Errorf("inbox: reject oversized batch: %w", err)
	}
	if n == 0 {
		return nil
	}
	c.publishEvent(b.ChildID, &rafikiv1.Event{
		ChildId: b.ChildID,
		Ts:      timestamppb.Now(),
		Payload: &rafikiv1.Event_Error{Error: &rafikiv1.ErrorEvent{
			Code:    "inbox_too_large",
			Message: fmt.Sprintf("%d message(s) dropped: %s", n, reason),
		}},
	})
	return nil
}

// deliverInbox writes one batch to its child and reports whether an ack is
// coming.
//
// Only a fundi child confirms consumption: it is the only runtime that speaks a
// protocol with the seam. A claude child's rows are consumed on the write,
// which is exactly today's guarantee and no worse — but it is also why a
// claude child's queue does not survive a restart. What a claude child reports
// instead is an ACCEPTANCE RECEIPT, which changes no inbox state: the message
// is named with a delivery uuid (claude_delivery.go) and the echo that comes
// back publishes a durable event naming this row.
//
// A SCRIPT child gets neither: its stdin carries no frame protocol, so the
// write is skipped and the batch is left PENDING for its Receive stream to
// pull (the deferred sentinel). The stream's Pull takes the same per-child
// lock, so a message that arrives while a stream is open is delivered there,
// one row per message, and never written to stdin.
func (c *Controller) deliverInbox(ctx context.Context, b inbox.Batch) (bool, error) {
	// Honour the caller's deadline. Every deadline on this path is generous
	// and sendFrame itself never blocks, so this only ever fires part-way
	// through a multi-batch delivery whose store round trips already ran out
	// of time -- where writing one more frame is exactly the wrong move.
	if err := ctx.Err(); err != nil {
		return false, err
	}

	// The driver writes its own durable row. General queue admission may
	// neither coalesce it nor replay it after losing the phase hold.
	if _, held := c.compactionHeld(b.ChildID); held {
		return false, errInboxCompactionHeld
	}
	// A relaunch holds the inbox from the claim until the replacement is live:
	// writing to the process being stopped would consume the row and lose it.
	if c.claudeRelaunchHeld(b.ChildID) {
		return false, errInboxRelaunchHeld
	}
	if b.Source == claudeHandoverSource {
		if !claudeCompactionAvailable || c.pool == nil {
			return false, errInboxCompactionHeld
		}
		// Already inside the queue's child lock. Retire only inactive reserved
		// rows, with a durable owner/phase check against a concurrent re-drive.
		tag, err := c.pool.Exec(ctx, `WITH owned AS MATERIALIZED (
 SELECT child_id, labels->>'rafiki/compaction-op' AS cut FROM conversations.child
 WHERE child_id=$1 AND daemon_id=$2 AND closed_at IS NULL FOR UPDATE
 ) UPDATE conversations.agent_inbox i SET state='dropped', drop_reason='inactive compaction hand-over',updated_at=now()
 WHERE i.child_id=(SELECT child_id FROM owned) AND i.id=ANY($3) AND i.source='handover' AND i.state='pending'
 AND NOT EXISTS (SELECT 1 FROM conversations.child_compaction op WHERE op.child_id=i.child_id AND op.id=i.id
 AND (op.phase NOT IN ('cancelled','failed','done') OR (op.phase='done' AND op.id=(SELECT cut FROM owned))))`, b.ChildID, c.daemonID, b.IDs)
		if err != nil {
			return false, err
		}
		if tag.RowsAffected() != int64(len(b.IDs)) {
			return false, errInboxCompactionHeld
		}
		return false, nil // Queue's MarkConsumed is a no-op on dropped rows.
	}
	snap, ok := c.st.Get(b.ChildID)
	// This source never bypasses idle or budget through DeliverSteer.
	if b.Source == inbox.WorkerSilenceSource && b.Mode != inbox.ModePrompt {
		return false, errInboxDeferred
	}
	if b.Source == inbox.DarajaNoticeSource || b.Source == inbox.WorkerSilenceSource {
		c.schedGate.mu.Lock()
		ready := c.schedGate.open
		c.schedGate.mu.Unlock()
		if !ready || !ok || snap.Status != protocol.StatusIdle || !c.ownsRefreshRecipient(b.ChildID) {
			return false, errInboxDeferred
		}
	}

	if ok && snap.Kind == protocol.KindScript {
		// Deferred, not consumed and not written: a script child has no stdin
		// protocol, and its rows are the Receive stream's to pull. The
		// sentinel error makes deliver leave the batch pending — MarkSent and
		// MarkConsumed both run only on success — so a stream opened now or
		// later still sees it. Callers that deliver opportunistically treat
		// this sentinel as "queued, nothing to see here" (acceptAndDeliver,
		// flushInboxSource), not as a failure.
		c.fleet.deferred("script")
		return false, errInboxDeferred
	}

	// A stored abort aimed at a claude child is retired here rather than
	// written. sendFrame routes such a frame into handleClaudeAbort, which
	// SIGINTs, polls for the exit and respawns -- all while Queue.deliver
	// holds this child's lock, which handleChildExit needs to reset the same
	// child's unconfirmed rows. The abort would spin out its whole wait for a
	// cm.Remove that cannot happen until it lets go, then resume a child the
	// blocked exit path is about to remove from the manager.
	//
	// Controller.Send and connectAccepter both classify before persisting, so
	// no such row is created today. This is the guard on the one point every
	// delivery funnels through, which is where it survives a third submitter
	// -- and replaying a stored cancellation into an unrelated later turn was
	// never wanted regardless of the lock.
	if b.Mode == inbox.ModeAbort && c.isClaudeAbortTarget(b.ChildID) {
		slog.Warn("inbox: retiring a stored abort for a claude child rather than replaying an interrupt",
			"childId", b.ChildID, "rows", len(b.IDs))
		return false, nil
	}

	// A wake for a budget-dead child would run a whole turn (the wrap-up call
	// alone is a paid LLM request) only to be stopped again, so prompt-mode
	// batches wait in the durable queue until the budget is raised. Steers
	// pass: the breach notice itself is one, and a steer into a live turn
	// costs nothing extra. Scheduled fires hold the same way (schedules.go).
	if b.Mode == inbox.ModePrompt {
		if root, halted := c.budgetHalted(b.ChildID); halted {
			slog.Debug("inbox: holding a wake for a child over budget",
				"childId", b.ChildID, "budgetRoot", root, "rows", len(b.IDs))
			c.fleet.deferred("budget")
			return false, errInboxBudgetHeld
		}
	}

	clear, err := c.fencedClearBatch(b)
	if err != nil {
		return false, err
	}
	awaitAck := b.Mode != inbox.ModeAbort
	if !ok || snap.Kind != protocol.KindFundi {
		awaitAck = false
	}

	var frameID string
	if awaitAck {
		id, err := inbox.NewID()
		if err != nil {
			return false, err
		}
		frameID = id
	}

	// A claude child acknowledges by ECHOING the message it accepted, so the
	// message has to be named before it is written. Registered before the frame
	// is even built: the echo arrives on the child's own stdout goroutine and
	// can land before sendFrame returns, and an entry written afterwards would
	// be missing exactly the one the echo resolves. The registry is not
	// sentFrames — a claude row is consumed on the write below, so nothing here
	// waits for the ack and nothing here touches inbox state.
	clock := c.planWakeClock(ctx, b, c.now())
	deliveryUUID, deliveryGen, err := c.claudeDeliveryFor(b, clock.line)
	if err != nil {
		return false, err
	}

	frame, err := buildInjectionFrame(b, frameID, deliveryUUID, clock.line)
	if err != nil {
		if deliveryUUID != "" {
			c.claudeDeliveries.drop(b.ChildID, deliveryGen, deliveryUUID)
		}
		return false, err
	}

	// Never write a frame the child's reader will refuse. Without this the
	// frame is written, the reader discards it (or, on a build predating that,
	// dies), the child never acks, and releaseInboxOnExit returns the rows to
	// pending — so every resume replays the same message and kills the next
	// child too. Retiring exactly this batch keeps the child alive and leaves
	// everything queued behind it deliverable.
	if limit := c.childFrameLimit(b.ChildID); b.Peer && limit > 0 && len(frame)+1 > limit {
		// peerBatch sizes a peer batch to fit with its trailing newline, and a
		// peer row is never retired here: it stays pending for a smaller batch.
		if deliveryUUID != "" {
			c.claudeDeliveries.drop(b.ChildID, deliveryGen, deliveryUUID)
		}
		return false, fmt.Errorf("inbox: peer batch of %d bytes exceeds the frame limit", len(frame)+1)
	}
	if limit := c.childFrameLimit(b.ChildID); limit > 0 && len(frame) > limit {
		reason := fmt.Sprintf("message is %d bytes; the agent accepts at most %d per message",
			len(frame), limit)
		slog.Warn("inbox: refusing an oversized message", "childId", b.ChildID,
			"rows", len(b.IDs), "bytes", len(frame), "limit", limit)
		if deliveryUUID != "" {
			c.claudeDeliveries.drop(b.ChildID, deliveryGen, deliveryUUID)
		}
		if err := c.rejectBatch(b, reason); err != nil {
			return false, err
		}
		return false, nil
	}

	// Record the frame BEFORE the write. The ack arrives on the child's own
	// goroutine and, for an in-process fundi child, can land before sendFrame
	// has returned; a map written afterwards would be missing exactly the
	// entry that ack needs, and the rows would sit 'sent' until a restart.
	if awaitAck {
		c.sentMu.Lock()
		if c.sentFrames == nil {
			c.sentFrames = make(map[string]sentFrame)
		}
		c.sentFrames[frameID] = sentFrame{childID: b.ChildID, rowIDs: b.IDs}
		c.sentMu.Unlock()
	}

	if clear != nil {
		clear.mu.Lock()
		clear.uuid = deliveryUUID
		clear.mu.Unlock()
	}
	if err := c.sendChildFrame(b.ChildID, frame); err != nil {
		if clear != nil {
			clear.mu.Lock()
			clear.uuid = ""
			clear.mu.Unlock()
		}
		if awaitAck {
			c.sentMu.Lock()
			delete(c.sentFrames, frameID)
			c.sentMu.Unlock()
		}
		// Only THIS delivery's entry goes: the child may still be alive, and
		// the rows stay pending for the retry, which will mint its own uuid.
		if deliveryUUID != "" {
			c.claudeDeliveries.drop(b.ChildID, deliveryGen, deliveryUUID)
		}
		return false, err
	}
	c.noteWakeFrameDelivered(b, clock)
	return awaitAck, nil
}

// sendChildFrame writes one delivery frame to its child, honouring the
// sendFrameFn seam a test uses to reproduce an acceptance echo that lands before
// the write returns. Production always takes the real path.
func (c *Controller) sendChildFrame(childID string, frame json.RawMessage) error {
	if c.sendFrameFn != nil {
		return c.sendFrameFn(childID, frame)
	}
	return c.sendFrame(childID, frame)
}

// consumeFrames retires the rows behind frames the child confirmed it took
// into a turn.
//
// Row ids are grouped by CHILD before being retired. Queue.Consume takes the
// per-child lock on the childID it is given but hands the whole id slice to
// the store, which does not check ownership — so a childID borrowed from the
// first frame would take child A's lock while mutating child B's rows, the
// one cross-child mutation this design forbids everywhere. In practice an ack
// callback is bound to one child, but nothing in this signature enforces it.
func (c *Controller) consumeFrames(frameIDs []string) {
	if c.inbox == nil || len(frameIDs) == 0 {
		return
	}
	byChild := make(map[string][]string)
	var order []string
	c.sentMu.Lock()
	for _, f := range frameIDs {
		sf, ok := c.sentFrames[f]
		if !ok {
			continue
		}
		if _, seen := byChild[sf.childID]; !seen {
			order = append(order, sf.childID)
		}
		byChild[sf.childID] = append(byChild[sf.childID], sf.rowIDs...)
		delete(c.sentFrames, f)
	}
	c.sentMu.Unlock()
	if len(byChild) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for _, childID := range order {
		if err := c.inbox.Consume(ctx, childID, byChild[childID]); err != nil {
			slog.Warn("inbox: consume failed; rows stay sent and will replay",
				"childId", childID, "error", err)
		}
	}
}

// forgetFrames drops childID's unconfirmed frame bookkeeping. The ROWS are not
// touched: whether they are reset or dropped is the caller's decision.
func (c *Controller) forgetFrames(childID string) {
	c.sentMu.Lock()
	defer c.sentMu.Unlock()
	for id, sf := range c.sentFrames {
		if sf.childID == childID {
			delete(c.sentFrames, id)
		}
	}
}

// acceptAndDeliver persists a message and attempts immediate delivery.
//
// A delivery failure is NOT the caller's error: the message is durably
// accepted, and the child's next idle transition drains it. Only a validation
// or persistence failure is reported back.
func (c *Controller) acceptAndDeliver(ctx context.Context, in inbox.Inbound) (string, error) {
	// A sender is told, not silently queued behind a child that cannot run: a
	// coordinator that learns the child is over budget can raise it or stop
	// retrying. Abort still goes through (it spends nothing), and so does
	// everything the daemon pushes itself, which never takes this path — those
	// rows are held at delivery (deliverInbox) and released on a raise.
	if in.Mode != inbox.ModeAbort {
		if root, halted := c.budgetHalted(in.ChildID); halted {
			return "", &connectapi.ControllerError{
				Code: protocol.ErrBudgetExhausted,
				Message: fmt.Sprintf("agent %s is over budget (budget held by %s); nothing was queued. "+
					"Raise the budget with agent_set_budget, then send again", in.ChildID, root),
			}
		}
		// Same contract as the budget refusal, for a reason the child's own
		// reader would enforce anyway: a frame past its limit is discarded, so
		// queueing one delivers nothing and (before this check) killed the
		// child. Refused up front, the sender gets a real error and nothing is
		// persisted.
		if limit, lf := c.acceptFrameLimit(in); limit > 0 {
			target, _ := c.st.Get(in.ChildID)
			if n, err := promptFrameBytes(in, target.Kind); err == nil && n+lf > limit {
				n += lf
				return "", &connectapi.ControllerError{
					Code: protocol.ErrPayloadTooLarge,
					Message: fmt.Sprintf("message would be %d bytes; agent %s accepts at most %d bytes "+
						"per message. Nothing was queued — send fewer or smaller attachments, or split "+
						"the prompt into several messages", n, in.ChildID, limit),
				}
			}
		}
	}
	if in.Source == inbox.PeerSource {
		return c.acceptPeer(ctx, in)
	}
	id, err := c.inbox.Accept(ctx, in)
	if err != nil {
		return "", err
	}
	c.armSendLink(ctx, in)
	if derr := c.inbox.Deliver(ctx, in.ChildID, in.Source); derr != nil {
		if quietDeferral(derr) {
			// A script child's rows stay pending for its Receive stream, and
			// a budget-held child's wait for a raise — the expected shapes,
			// not failures.
			slog.Debug("inbox: delivery deferred; message stays queued",
				"childId", in.ChildID, "messageId", id, "reason", derr)
		} else {
			slog.Warn("inbox: immediate delivery failed; message stays queued",
				"childId", in.ChildID, "messageId", id, "error", derr)
		}
	}
	return id, nil
}

// flushInboxSource is eventbuf's FlushFn: the buffer decided it is time, the
// rows decide what goes.
func (c *Controller) flushInboxSource(childID, source string, orphans []inbox.Inbound) {
	if source == jobEventSource {
		// A store outage must not delay the live job-exit fallback on a read.
		c.deliverOrphans(childID, orphans)
		orphans = nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if c.inbox != nil {
		if err := c.inbox.Deliver(ctx, childID, source); err != nil {
			if quietDeferral(err) {
				slog.Debug("eventbuf: flush deferred; fragments stay queued",
					"childId", childID, "source", source, "reason", err)
			} else {
				slog.Warn("eventbuf: flush failed; fragments stay queued",
					"childId", childID, "source", source, "error", err)
			}
		}
	}
	c.deliverOrphans(childID, orphans)
}

// flushInboxSourceSteer is flushInboxSource for a batch that came due while its
// child was mid-turn: the rows are delivered as a steer, and orphans (rows whose
// durable write failed) are upgraded the same way so a database blip cannot turn
// the steer back into a message that waits for a turn that never ends.
func (c *Controller) flushInboxSourceSteer(childID, source string, orphans []inbox.Inbound) {
	steered := make([]inbox.Inbound, len(orphans))
	for i, o := range orphans {
		if o.Source != "" && o.Mode == inbox.ModePrompt {
			o.Mode = inbox.ModeSteer
		}
		steered[i] = o
	}
	if source == jobEventSource {
		c.deliverOrphans(childID, steered)
		steered = nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if c.inbox != nil {
		if err := c.inbox.DeliverSteer(ctx, childID, source); err != nil {
			if quietDeferral(err) {
				slog.Debug("eventbuf: steer flush deferred; fragments stay queued",
					"childId", childID, "source", source, "reason", err)
			} else {
				slog.Warn("eventbuf: steer flush failed; fragments stay queued",
					"childId", childID, "source", source, "error", err)
			}
		}
	}

	c.deliverOrphans(childID, steered)
}

// deliverOrphans injects fragments whose durable write failed. They have no
// rows, so they are never marked sent or consumed and never await an ack:
// delivered and forgotten.
//
// They go through inbox.Coalesce and buildInjectionFrame — the SAME code the
// durable path uses — rather than a hand-built frame. That is what keeps a
// PushSteer that lost its database a steer: Mode travels on the row, and a
// second frame builder with a hardcoded mode would silently downgrade it to a
// prompt exactly when the news was urgent enough to interrupt a turn.
func (c *Controller) deliverOrphans(childID string, orphans []inbox.Inbound) {
	if len(orphans) == 0 {
		return
	}
	if c.parkCompactionOrphans(childID, orphans) {
		return
	}
	// Serialize storing an outage fallback with budget-release draining, so a
	// release cannot run just before a held fragment becomes visible to it.
	c.heldSettleMu.Lock()
	var deliver []inbox.Inbound
	_, halted := c.budgetHalted(childID)
	for _, in := range orphans {
		if halted && in.Mode == inbox.ModePrompt && in.Source == subagentEventSource {
			if c.heldSettles == nil {
				c.heldSettles = make(map[string][]inbox.Inbound)
			}
			pending := c.heldSettles[childID]
			const maxHeld = 64
			if len(pending) == maxHeld {
				copy(pending, pending[1:])
				pending = pending[:maxHeld-1]
				slog.Warn("eventbuf: oldest non-durable settlement evicted from budget hold", "childId", childID)
			}
			c.heldSettles[childID] = append(pending, in)
		} else {
			deliver = append(deliver, in)
		}
	}
	c.heldSettleMu.Unlock()
	for _, b := range inbox.Coalesce(deliver, c.inboxBatch) {
		// No delivery uuid: an orphan has no row, so an echo could name
		// nothing. It is delivered and forgotten.
		clockCtx, cancel := context.WithTimeout(c.controlContext(), 5*time.Second)
		clock := c.planWakeClock(clockCtx, b, c.now())
		cancel()
		frame, err := buildInjectionFrame(b, "", "", clock.line)
		if err != nil {
			slog.Warn("eventbuf: marshal orphan frame", "childId", childID, "error", err)
			continue
		}
		if err := c.sendChildFrame(b.ChildID, frame); err != nil {
			slog.Warn("eventbuf: orphan injection failed",
				"childId", b.ChildID, "source", b.Source, "error", err)
			continue
		}
		c.noteWakeFrameDelivered(b, clock)
	}
}

// isClaudeAbortTarget reports whether an abort aimed at childID is the claude
// interrupt+resume cycle rather than a message.
//
// claude -p has no in-band abort frame: the only way to stop it is to signal
// the process and resume the session. That is a SIGNAL plus a lifecycle
// operation, not something with a place in a queue — which is why every entry
// point must recognise it BEFORE anything is persisted. One predicate, so the
// framed path and the Connect path cannot come to different conclusions.
func (c *Controller) isClaudeAbortTarget(childID string) bool {
	snap, ok := c.st.Get(childID)
	return ok && snap.Kind == protocol.KindClaude
}

// connectAccepter is the inbox seam the Connect face holds.
//
// It is NOT the bare queue. Controller.Send classifies before it persists, and
// a Connect Send that went straight to Queue.Accept skipped that: a claude
// abort became a row, and a crash or a failed delivery between Accept and
// delivery would leave it PENDING for the idle drain to replay — delivering a
// stored cancellation as SIGINT+resume into an unrelated later turn.
//
// It also keeps handleClaudeAbort out of Queue.deliver, which holds the
// per-child lock while it runs. handleClaudeAbort signals, polls for the exit,
// then respawns; the exit path takes that same per-child lock to reset the
// child's unconfirmed rows, from monitorChild's goroutine. Keeping claude
// aborts out of the queue makes that mutual wait unreachable by construction
// rather than survivable by timeout.
//
// The Controller is the right place for this: it is what knows child kinds.
// connectapi sees only inbox.Accepter and still cannot deliver or ack.
type connectAccepter struct{ c *Controller }

// Accept classifies, then delegates.
//
// A claude abort returns an EMPTY message id. SendResponse.message_id names a
// durable row the caller may quote back, and there is no row: the abort
// happened synchronously and completely, and there is nothing left to track.
// Minting an id here would hand the caller a handle that resolves to nothing
// in every store, which is worse than saying nothing.
func (a connectAccepter) Accept(ctx context.Context, in inbox.Inbound) (string, error) {
	if err := a.c.refuseNativeSend(in.ChildID); err != nil {
		return "", err
	}
	if in.Mode == inbox.ModeAbort && a.c.isClaudeAbortTarget(in.ChildID) {
		if _, held := a.c.compactionHeld(in.ChildID); held {
			return "", compactBusy()
		}
		return "", a.c.handleClaudeAbort(in.ChildID)
	}
	// The command layer classifies BEFORE the message is persisted, exactly as
	// the claude-abort branch above does: a /exit must not become a row, and a
	// /clear must arm the session-id guard before its prompt is queued.
	handled, err := a.c.handleSlashCommand(ctx, in)
	if err != nil {
		return "", err
	}
	if handled {
		// Nothing durable was written, so there is no row id to quote back —
		// the same reason the abort branch returns an empty id.
		return "", nil
	}
	// acceptAndDeliver, not a bare Accept: the framed path gives a submitter
	// persist-then-deliver, and a Connect submitter whose prompt only got
	// persisted would wait for the child's next idle transition to see it —
	// which for an already-idle child may never come.
	return a.c.acceptAndDeliver(ctx, in)
}

// connectInbox returns the accepter to hand to connectapi.Server.SetInbox.
func (c *Controller) connectInbox() inbox.Accepter { return connectAccepter{c: c} }

// inboxRetention is how long a consumed or dropped row stays readable. Long
// enough to answer "what did that agent receive this morning", short enough
// that the table does not become a second conversation store.
const inboxRetention = 24 * time.Hour

// drainInbox retries a DIRECT message (source "") still pending for childID.
// Called on the child's idle transition: it is the retry path for an
// immediate delivery that failed, and it costs one indexed read when there is
// nothing to do.
//
// Direct messages only — DeliverAll would undo eventbuf's own debouncing.
// handleStatusChange already calls evbuf.DrainIdle right before this, which
// deliberately releases only deferred-and-dirty (child, source) keys
// (buffer.go's own comment on Buffer.fire); a fragment whose debounce window
// has not elapsed yet is neither. DeliverAll's Pending() has no concept of
// "still debouncing" — it returns every pending row regardless of source — so
// calling it here executed exactly the delivery DrainIdle had just refused,
// one line later, defeating the coalescing eventbuf exists for. Recovery
// replay (replayInbox) keeps DeliverAll deliberately: there, the daemon that
// owned the scheduling state crashed, so there is no debounce window still
// running to respect — the only question is whether the rows go out at all.
//
// Only on the transition INTO idle, never on every status change. eventbuf's
// fragments are inbox rows, persisted on Push and held pending while the
// buffer debounces and while the child is mid-turn; a drain on any other
// transition would deliver them the moment the child started working, which
// bypasses the debounce and the busy gate together.
//
// The queue is a PARAMETER rather than a field read, because this is the one
// hook that runs detached: `go c.drainInbox(c.inbox, childID)` evaluates the
// argument on the goroutine that made the decision, so the queue this drain
// uses is the one that existed when the child went idle.
func (c *Controller) drainInbox(q *inbox.Queue, childID string) {
	if q == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := q.Deliver(ctx, childID, ""); err != nil {
		if quietDeferral(err) {
			slog.Debug("inbox: idle drain deferred; messages stay queued", "childId", childID, "reason", err)
		} else {
			slog.Warn("inbox: idle drain failed", "childId", childID, "error", err)
		}
	}
}

// releaseInboxOnExit returns childID's unconfirmed rows to pending.
//
// NOT a drop: an exited child can be resumed, and its queue is exactly what a
// resume should run. Dropping here would silently discard work a `rafiki
// resume` was about to perform. Scoped to this child — rows are shared across
// daemons, so an unscoped transition reaches into another daemon's traffic.
//
// forgetFrames goes with it, and covers more than the rows this call resets:
// a frame whose MarkSent failed is recorded in sentFrames and its rows stay
// pending, so nothing else would ever retire that entry. The child's death is
// the one moment every one of its entries is known to be dead.
func (c *Controller) releaseInboxOnExit(childID string) {
	if c.inbox == nil {
		return
	}
	// Serialized with a peer hand-off in flight, so the reset sees its rows
	// already marked; the next activation kicks delivery again.
	unlock := c.lockPeerInbox(childID)
	defer unlock()
	c.cancelTimer(peerTimerKey(childID))
	c.cancelTimer(peerKickKey(childID))
	c.forgetFrames(childID)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	n, err := c.inbox.Reset(ctx, childID)
	if err != nil {
		slog.Warn("inbox: reset on exit failed", "childId", childID, "error", err)
		return
	}
	if n > 0 {
		slog.Info("inbox: unconfirmed messages returned to the queue", "childId", childID, "count", n)
	}
}

// dropInboxForForgotten terminates childID's queue and records it in the
// durable event log.
//
// The event log is where a dropped message goes on the record: an operator
// asking "what happened to the prompt I sent" gets an answer with an ordinal
// rather than a log line that has already rotated away.
func (c *Controller) dropInboxForForgotten(childID, reason string) {
	c.forgetPeerInbox(childID)
	c.heldSettleMu.Lock()
	delete(c.heldSettles, childID)
	c.heldSettleMu.Unlock()
	c.forgetWakeClock(childID)
	if c.inbox == nil {
		return
	}
	c.forgetFrames(childID)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	n, err := c.inbox.Drop(ctx, childID, reason)
	if err != nil {
		slog.Warn("inbox: drop failed", "childId", childID, "error", err)
		return
	}
	c.reportInboxDrop(childID, reason, n)
}

func (c *Controller) reportInboxDrop(childID, reason string, n int) {
	if n == 0 {
		return
	}
	slog.Warn("inbox: dropped undelivered messages", "childId", childID, "count", n, "reason", reason)
	c.publishEvent(childID, &rafikiv1.Event{
		ChildId: childID,
		Ts:      timestamppb.Now(),
		Payload: &rafikiv1.Event_Error{Error: &rafikiv1.ErrorEvent{
			Code:    "inbox_dropped",
			Message: fmt.Sprintf("%d undelivered message(s) dropped: %s", n, reason),
		}},
	})
}

// resetUnconfirmedOnOwnership returns childID's unconfirmed ('sent') rows to
// pending the moment this daemon establishes ownership of its conversation —
// inside OnConversationResolved, synchronously, before BuildEngine returns
// and therefore before Frontend.Run can process a single frame.
//
// Ordering here is the whole fix for a duplicate-delivery bug: this used to
// run AFTER resumeWithAutoRecovery returned (see replayInbox, below), by
// which point the child had already reached idle — and that very idle
// transition fires its own drain (drainInbox) that can deliver a row and
// mark it 'sent' before this ever runs. A Reset that runs after that point
// cannot tell a row it just delivered apart from one genuinely stale from
// before a crash: both read 'sent', and an unscoped-by-TIME Reset flips both
// back to pending, so the freshly-delivered one goes out a SECOND time — a
// duplicate prompt and a duplicate turn. Running the Reset here instead
// closes the window by construction: nothing downstream of
// OnConversationResolved can mark a NEW row 'sent' before this call
// completes, so every 'sent' row it sees here is unconfirmed work that
// predates this engine — never something this engine itself just sent.
//
// Runs for every path through OnConversationResolved — a fresh top-level
// spawn, a manual `rafiki resume`, and an auto-recovery resume alike. A
// brand-new conversation has no 'sent' rows, so this is a harmless no-op
// there; a manual resume of a child recovery left "stays exited" (see
// recoverOne) gets exactly the same treatment a crash-recovery resume does,
// which is what makes that comment's "the idle drain would have delivered
// its rows" claim actually true rather than aspirational.
func (c *Controller) resetUnconfirmedOnOwnership(childID string) {
	if c.inbox == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	n, err := c.inbox.Reset(ctx, childID)
	if err != nil {
		slog.Warn("inbox: reset on ownership failed", "childId", childID, "error", err)
		return
	}
	if n > 0 {
		slog.Info("inbox: reset unconfirmed messages before this engine's first turn",
			"childId", childID, "count", n)
	}
}

// replayInbox delivers everything still queued for childID after a
// crash-recovery resume.
//
// Deliver-only now — see resetUnconfirmedOnOwnership's doc comment for why
// the Reset half moved to OnConversationResolved. By the time recoverOne
// calls this (after resumeWithAutoRecovery returns, which is after the child
// has reached idle), any DIRECT messages left stale by the crash have
// already had their reset-to-pending happen well before that idle
// transition, so the ordinary idle drain (drainInbox, direct-only) has very
// likely already delivered them — DeliverAll's own Pending() read simply
// will not find them here anymore, so calling it is not a second delivery,
// it is a no-op for those rows. What this call exists to catch is whatever
// the idle drain deliberately does not touch: fragment-sourced rows, whose
// delivery eventbuf's debounce/coalescing schedules — but the scheduler
// state that would normally do that died with the crashed daemon, so
// nothing else will ever ask for them again without this call.
func (c *Controller) replayInbox(ctx context.Context, childID string) {
	if c.inbox == nil {
		return
	}
	// Question catch-up runs BEFORE the delivery: an operator action taken while
	// this child was down, or while another daemon owned it, is not in the inbox
	// yet, so CatchUp inserts those rows here and the delivery below picks them
	// up. A failure is logged, not fatal: the rows stay undelivered and the next
	// resume or boot retries, which is the same posture as a failed delivery.
	if c.questionStore != nil {
		if _, err := c.questionStore.CatchUp(ctx, childID); err != nil {
			slog.Warn("questions: catch-up on resume failed; rows stay pending",
				"childId", childID, "error", err)
		}
	}
	// Peer rows are not in DeliverAll's read; their own scheduler takes them.
	defer c.kickPeerInbox(childID)
	if err := c.inbox.DeliverAll(ctx, childID); err != nil {
		slog.Warn("inbox: replay delivery failed; messages stay queued",
			"childId", childID, "error", err)
	}
}

// releaseHeldInbox delivers the queue held behind a budget breach: the
// breached node's and every live descendant's no-longer-halted rows. Run next
// to releaseHeldSchedules wherever a breach clears. A node still halted by
// another ancestor is skipped (deliverInbox would hold it again anyway).
func (c *Controller) releaseHeldInbox(rootID string) {
	if c.inbox == nil {
		return
	}
	ids := []string{rootID}
	for _, d := range c.st.Descendants(rootID) {
		ids = append(ids, d.ChildID)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for _, id := range ids {
		if _, halted := c.budgetHalted(id); halted {
			continue
		}
		if _, held := c.compactionHeld(id); held {
			continue
		}
		if snap, ok := c.st.Get(id); !ok || snap.Status == protocol.StatusExited {
			continue // an exited child's queue is replayed on resume
		}

		c.resetWorkerSilenceAfterHold(id)
		c.replayInbox(ctx, id)
		c.releaseVolatileSettles(id)
	}
}

// A budget clear while the parent is exited cannot deliver. The next idle
// activation on this daemon is also a release opportunity.
func (c *Controller) releaseVolatileSettles(id string) {
	ch, live := c.cm.Get(id)
	if !live || ch.Status() != protocol.StatusIdle || !c.ownsRefreshRecipient(id) {
		return
	}
	c.heldSettleMu.Lock()
	pending := c.heldSettles[id]
	delete(c.heldSettles, id)
	c.heldSettleMu.Unlock()
	c.deliverOrphans(id, pending)
}

// reconcileClosedInbox repairs durable tombstones without replaying the close
// lifecycle. A registered child belongs to the normal close path. After local
// removal, either path can win the guarded UPDATE and report the rows it
// actually changed. A late acceptance is picked up by a subsequent pass.
func (c *Controller) reconcileClosedInbox(ctx context.Context) error {
	db, ok := c.inboxStore.(*inboxdb.Store)
	if !ok {
		return nil
	}
	ids, err := db.ClosedWithUndelivered(ctx, c.daemonID)
	if err != nil {
		return err
	}
	const reason = "child forgotten"
	var firstErr error
	for _, id := range ids {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if _, registered := c.st.Get(id); registered {
			continue
		}
		n, err := db.DropClosed(ctx, c.daemonID, id, reason)
		if err != nil {
			// A failure on one queue must not permanently mask later queues.
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		c.reportInboxDrop(id, reason, n)
	}
	return firstErr
}

// sweepInbox runs terminal TTL before repair, with separate shutdown-cancellable
// budgets. Contended repair rows remain for the next minute, as do old rows
// newly terminalized by this tick.
func (c *Controller) sweepInbox(parent context.Context) {
	if c.inbox == nil || parent.Err() != nil {
		return
	}
	ttlCtx, cancelTTL := context.WithTimeout(parent, 30*time.Second)
	n, err := c.inbox.Sweep(ttlCtx, time.Now().Add(-inboxRetention))
	cancelTTL()
	if parent.Err() != nil {
		return
	}
	if err != nil {
		warnDBFailure("inbox: sweep failed", err)
	} else if n > 0 {
		slog.Debug("inbox: swept terminal rows", "count", n)
	}

	repairCtx, cancelRepair := context.WithTimeout(parent, 30*time.Second)
	defer cancelRepair()
	if err := c.reconcileClosedInbox(repairCtx); err != nil && parent.Err() == nil {
		warnDBFailure("inbox: closed queue reconciliation failed", err)
	}
}
