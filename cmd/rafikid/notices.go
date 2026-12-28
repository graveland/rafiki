// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"unicode"
	"unicode/utf8"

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

// noticeHub hands new notices to the WatchNotices streams of their owner. Like
// questionHub it knows only what this daemon stored, and ends a stream that
// cannot keep up, whose client then asks for what it missed.
type noticeHub struct {
	mu   sync.Mutex
	subs map[*noticeSub]struct{}
}

type noticeSub struct {
	owner   string
	notices chan push.Notice
}

func (h *noticeHub) subscribe(owner string) connectapi.NoticeSubscription {
	sub := &noticeSub{owner: owner, notices: make(chan push.Notice, noticeWatchBuffer)}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.subs == nil {
		h.subs = make(map[*noticeSub]struct{})
	}
	h.subs[sub] = struct{}{}
	return connectapi.NoticeSubscription{Notices: sub.notices, Cancel: func() {
		h.mu.Lock()
		defer h.mu.Unlock()
		delete(h.subs, sub)
	}}
}

// publish returns how many streams got n.
func (h *noticeHub) publish(n push.Notice) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	reached := 0
	for sub := range h.subs {
		if sub.owner != n.Owner {
			continue
		}
		select {
		case sub.notices <- n:
			reached++
		default:
			close(sub.notices)
			delete(h.subs, sub)
		}
	}
	return reached
}

func (s *pushService) WatchNotices(owner string) connectapi.NoticeSubscription {
	return s.hub.subscribe(owner)
}

func (s *pushService) Notices(ctx context.Context, owner, after string) ([]push.Notice, error) {
	return s.store.Notices(ctx, owner, after)
}

func (s *pushService) LastNotice(ctx context.Context, owner string) (string, error) {
	return s.store.LastNotice(ctx, owner)
}

func (s *pushService) SeeNotice(ctx context.Context, owner, id string) error {
	return pushNotFound(s.store.SeeNotice(ctx, owner, id), "no such notice")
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
	apps := s.hub.publish(notice)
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
