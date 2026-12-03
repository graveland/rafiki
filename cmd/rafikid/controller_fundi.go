package main

import (
	"context"
	"errors"
	"log/slog"

	"github.com/jackc/pgx/v5"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/fundi"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/ring"
)

// conversationIDForChild resolves the conversation holding a child's persisted
// message history. A fundi child's SessionID IS the conversation UUID
// (pkg/fundi/engine.go sets SessionID: conv.ID). A claude child's SessionID is
// its backend's own session id (the stream-json session_id the child reports,
// synced into the row by monitorChild) — not a conversation UUID and never
// resolvable as one — so its row is found by external_ref, which is the
// child id the proxy stamped into X-Rafiki-Session
// (cmd/rafikid/controller.go proxyChildEnv). Same route pkg/insights/subtree.go
// uses to correlate claude children for cost rollup.
func (c *Controller) conversationIDForChild(snap childstore.Snapshot) string {
	id, err := c.lookupChildConversation(context.Background(), snap)
	if err != nil {
		slog.Warn("conversationIDForChild: lookup failed", "child", snap.ChildID, "error", err)
	}
	return id
}

// Recovery needs to distinguish a missing conversation from a failed lookup:
// inferring “no history” on a DB outage can start a fresh Claude session.
func (c *Controller) lookupChildConversation(ctx context.Context, snap childstore.Snapshot) (string, error) {
	if snap.Kind == protocol.KindFundi {
		return snap.SessionID, nil
	}
	if c.pool == nil {
		return "", nil
	}
	var id string
	err := c.pool.QueryRow(ctx, `SELECT id::text FROM conversations.conversation
		  WHERE external_ref = $1 AND driven_by = 'client'
		  ORDER BY created_at LIMIT 1`, snap.ChildID).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil
	}
	return id, err
}

// dbSourced reports whether snap's transcript is read from its stored
// conversation, and that conversation's id ("" for a fundi child that has not
// yet persisted one). GetRecent and viewTranscript both decide with it, so the
// source a view is rendered from and the source it is paged from cannot drift.
func (c *Controller) dbSourced(snap childstore.Snapshot) (string, bool) {
	convID := c.conversationIDForChild(snap)
	return convID, convID != "" || snap.Kind == protocol.KindFundi
}

// dbRecent reads a conversation's transcript and converts it to pi vocabulary.
// Serves BOTH fundi and claude children: DBToPiFramesMessages emits exactly the
// message_start/message_end/tool_execution_* events that renderTranscript and
// the CLI's renderPiEvent consume, so one path serves agent_view, rafiki logs
// and rafiki tail.
//
// The read is the transcript along the conversation's head, so a row the head no
// longer reaches (a retracted prompt, a superseded reply) does not appear. It is
// not filtered by the compaction horizon, deliberately: callers render the full
// history with the boundary inline. The transcript drops compaction_tail copies
// (the tail shows once, via its original row), and DBToPiFramesMessages renders
// the compaction_summary node as a boundary divider rather than a plain user
// prompt.
//
// Honours q.Limit only. q.Since cannot be honoured here (DBToPiFrames stamps
// render-time timestamps, not capture time), q.Rendered has no raw alternative
// on this branch, and --raw on a resolvable child receives pi vocabulary rather
// than the child's backend frames.
func (c *Controller) dbRecent(conversationID string, q recentQuery) []ring.Event {
	if c.convs == nil || conversationID == "" {
		return nil
	}
	nodes, err := c.convs.Transcript(context.Background(), conversationID)
	if err != nil {
		slog.Warn("dbRecent: transcript read failed", "conversationID", conversationID, "error", err)
		return nil
	}
	frames := fundi.DBToPiFramesMessages(nodes)

	if q.Limit > 0 && len(frames) > q.Limit {
		frames = frames[len(frames)-q.Limit:]
	}

	out := make([]ring.Event, len(frames))
	for i, f := range frames {
		out[i] = ring.Event{Bytes: f}
	}
	return out
}
