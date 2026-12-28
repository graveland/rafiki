// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"unicode"
	"unicode/utf8"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/fundi/tools"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/push"
)

const (
	noticeMaxTitle = 120 // characters
	// noticeMaxBody leaves room in a push message, so a phone shows all of it.
	noticeMaxBody = 1500 // bytes
	// noticeWatchBuffer is far more than agents can make while a watcher is read.
	noticeWatchBuffer = 64
)

// noticeHub hands new and closed notices to the WatchNotices streams of their owner. Like
// questionHub it knows only what this daemon stored, and ends a stream that
// cannot keep up, whose client then asks for what it missed.
type noticeHub struct {
	mu   sync.Mutex
	subs map[*noticeSub]struct{}
}

type noticeSub struct {
	owner   string
	changes chan connectapi.NoticeChange
}

func (h *noticeHub) subscribe(owner string) connectapi.NoticeSubscription {
	sub := &noticeSub{owner: owner, changes: make(chan connectapi.NoticeChange, noticeWatchBuffer)}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.subs == nil {
		h.subs = make(map[*noticeSub]struct{})
	}
	h.subs[sub] = struct{}{}
	return connectapi.NoticeSubscription{Changes: sub.changes, Cancel: func() {
		h.mu.Lock()
		defer h.mu.Unlock()
		delete(h.subs, sub)
	}}
}

// publish returns how many streams of owner got change.
func (h *noticeHub) publish(owner string, change connectapi.NoticeChange) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	reached := 0
	for sub := range h.subs {
		if sub.owner != owner {
			continue
		}
		select {
		case sub.changes <- change:
			reached++
		default:
			close(sub.changes)
			delete(h.subs, sub)
		}
	}
	return reached
}

func (s *pushService) WatchNotices(owner string) connectapi.NoticeSubscription {
	return s.hub.subscribe(owner)
}

func (s *pushService) Notices(ctx context.Context, owner, after string, kinds []push.Kind) ([]push.Notice, error) {
	return s.store.Notices(ctx, owner, after, kinds)
}

func (s *pushService) LastNotice(ctx context.Context, owner string) (string, error) {
	return s.store.LastNotice(ctx, owner)
}

func (s *pushService) SeeNotice(ctx context.Context, owner, id string) error {
	if err := s.store.SeeNotice(ctx, owner, id); err != nil {
		return pushNotFound(err, "no such notice")
	}
	s.closed(owner, []string{id})
	return nil
}

// closed tells apps and phones of notices that are no longer open.
func (s *pushService) closed(owner string, ids []string) {
	for _, id := range ids {
		s.hub.publish(owner, connectapi.NoticeChange{Closed: id})
	}
	if len(ids) > 0 {
		s.kick()
	}
}

// open stores the trouble or the result of an agent and tells of it.
func (s *pushService) open(ctx context.Context, n push.Notice) error {
	n, added, closed, err := s.store.OpenState(ctx, n)
	if err != nil {
		return err
	}
	s.closed(n.Owner, closed)
	if added {
		s.hub.publish(n.Owner, connectapi.NoticeChange{Notice: n})
		s.kick()
	}
	return nil
}

// tellTrouble keeps the trouble of a top-level agent in step with its display
// state: it opens when the agent failed or used up its budget, and closes when the
// agent works again. It runs on the display-state worker, which sees the states in
// order.
func (c *Controller) tellTrouble(childID string, prev, now displayValue) {
	snap, ok := c.st.Get(childID)
	if !ok || c.push == nil || !askingCapable(snap) {
		return
	}
	ctx, cancel := context.WithTimeout(c.baseCtx, displayStateScheduleTimeout)
	defer cancel()
	n := push.Notice{Kind: push.KindTrouble, Owner: snap.OwnerUserID, AgentID: childID, Agent: snap.Name}
	switch {
	case now.state == protocol.DisplayFailed:
		n.Title, n.Body = "Stopped by an error", now.msg
	case now.state == protocol.DisplayWaiting && now.on == protocol.WaitingOnOperator:
		n.Title, n.Body = "Used up its budget", "Raise the budget to let it continue."
	case now.state == protocol.DisplayWorking || isTrouble(prev):
		closed, err := c.push.store.CloseState(ctx, n.Owner, childID, push.KindTrouble)
		if err != nil {
			slog.Warn("notices: close trouble", "childId", childID, "error", err)
		}
		c.push.closed(n.Owner, closed)
		return
	default:
		return
	}
	if err := c.push.open(ctx, n); err != nil {
		slog.Warn("notices: tell trouble", "childId", childID, "error", err)
	}
}

func isTrouble(v displayValue) bool {
	return v.state == protocol.DisplayFailed || v.state == protocol.DisplayWaiting && v.on == protocol.WaitingOnOperator
}

// tellResult tells the operator what a top-level agent recorded with agent_result.
// It stays open until the operator has seen it or the agent records another one,
// so it outlives the result on the row of the agent, which the next turn clears.
func (c *Controller) tellResult(ctx context.Context, snap childstore.Snapshot, resultJSON string) {
	if c.push == nil || !askingCapable(snap) {
		return
	}
	text := strings.TrimSpace(strings.ToValidUTF8(strings.ReplaceAll(renderJSONPayload(resultJSON), "\x00", ""), ""))
	title, body, _ := strings.Cut(text, "\n")
	title = strings.TrimSpace(strings.Map(func(r rune) rune {
		if unicode.IsControl(r) {
			return ' '
		}
		return r
	}, title))
	if title == "" {
		return
	}
	if utf8.RuneCountInString(title) > noticeMaxTitle {
		// The whole text, because the title has only a part of its first line.
		title, body = string([]rune(title)[:noticeMaxTitle-1])+"…", text
	}
	body = strings.TrimSpace(body)
	if len(body) > noticeMaxBody {
		body = strings.ToValidUTF8(body[:noticeMaxBody], "") + "…"
	}
	if err := c.push.open(ctx, push.Notice{
		Kind: push.KindResult, Owner: snap.OwnerUserID, AgentID: snap.ChildID, Agent: snap.Name, Title: title, Body: body,
	}); err != nil {
		slog.Warn("notices: tell result", "childId", snap.ChildID, "error", err)
	}
}

// childNotifier is notify_operator for one agent. Like childQuestionBinding it
// carries the id only, and whether the agent may reach the operator is decided on
// every call.
type childNotifier struct {
	c       *Controller
	childID string
}

// notifierForChild returns nil for an agent that may not reach the operator: the
// one that may not ask, because a worker reports to its parent.
func (c *Controller) notifierForChild(childID string) tools.OperatorNotifier {
	if c.push == nil || c.questionServiceForChild(childID) == nil {
		return nil
	}
	return childNotifier{c, childID}
}

// notifierForSpawn is notifierForChild before the row of the child is stored.
func (c *Controller) notifierForSpawn(req protocol.SpawnRequest, childID, ownerUserID string) tools.OperatorNotifier {
	if c.push == nil || c.questionServiceForSpawn(req, childID, ownerUserID) == nil {
		return nil
	}
	return childNotifier{c, childID}
}

func (n childNotifier) NotifyOperator(ctx context.Context, title, body string) (string, error) {
	snap, ok := n.c.st.Get(n.childID)
	if !ok || !askingCapable(snap) {
		return "", errors.New("only a top-level agent with an owner can notify the operator")
	}
	title, body = strings.TrimSpace(title), strings.TrimSpace(body)
	switch {
	case !utf8.ValidString(title) || !utf8.ValidString(body) || strings.ContainsRune(body, 0):
		return "", errors.New("title and body must be text")
	case title == "" || utf8.RuneCountInString(title) > noticeMaxTitle || strings.ContainsFunc(title, unicode.IsControl):
		return "", fmt.Errorf("title must be one line of 1 to %d characters", noticeMaxTitle)
	case len(body) > noticeMaxBody:
		return "", fmt.Errorf("body has %d bytes and at most %d fit; the detail belongs in this conversation, which the notification opens", len(body), noticeMaxBody)
	}
	for _, text := range []string{title, body} {
		if err := n.c.refuseSecretInput(snap.OwnerUserID, text); err != nil {
			return "", questionToolError(err)
		}
	}
	s := n.c.push
	notice, phones, err := s.store.AddNotice(ctx, push.Notice{
		Owner: snap.OwnerUserID, AgentID: n.childID, Agent: snap.Name, Title: title, Body: body,
	})
	if err != nil {
		return "", err
	}
	apps := s.hub.publish(notice.Owner, connectapi.NoticeChange{Notice: notice})
	s.kick()
	if s.off != "" {
		phones = 0
	}
	switch {
	case phones == 0 && apps == 0:
		return "Stored, but the operator has no phone set up for notifications and no app open now, so they may not see it.", nil
	case phones == 0:
		return "Shown in the operator's open app. They have no phone set up for notifications.", nil
	case apps == 0:
		return "Sent to the operator's phone.", nil
	}
	return "Shown in the operator's open app, and sent to their phone unless they see it there first.", nil
}
