// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"crypto/ed25519"
	"strings"
	"testing"
	"unicode/utf8"

	"connectrpc.com/connect"
	"github.com/multigres/testkit/assert"
	"github.com/oklog/ulid/v2"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/fundi/tools"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/push"
)

// notifier is notify_operator of a new top-level agent of f's user.
func (f *pushFixture) notifier() (*Controller, string, tools.OperatorNotifier) {
	f.t.Helper()
	c := questionCallerFixture(f.t)
	c.questionStore, c.push = f.questions, f.service
	id := "c_" + ulid.Make().String()
	insertQuestionChild(c, id, protocol.KindFundi, f.caller.Owner, "", false)
	f.t.Cleanup(func() {
		_, _ = f.pool.Exec(context.Background(), `DELETE FROM conversations.operator_notice WHERE owner = $1`, f.caller.Owner)
	})
	n := c.notifierForChild(id)
	f.c.NotNil(n)
	return c, id, n
}

func (f *pushFixture) wantNotices() {
	f.t.Helper()
	d := f.phone()
	d.Kinds = push.Kinds
	_, err := f.service.Put(f.t.Context(), f.caller, d)
	f.c.NoError(err)
	f.step()
}

func TestNoticesReachThePhoneOneByOne(t *testing.T) {
	f := newPushFixture(t)
	_, agent, n := f.notifier()
	said, err := n.NotifyOperator(t.Context(), "Deployed", "")
	f.c.NoError(err)
	f.c.StrContains(said, "no phone", "a phone that did not choose notices")
	f.wantNotices()

	said, err = n.NotifyOperator(t.Context(), " Deployed ", "Build **91** is out.")
	f.c.NoError(err)
	f.c.Eq("Sent to the operator's phone.", said)
	_, err = n.NotifyOperator(t.Context(), "Broken", "")
	f.c.NoError(err)
	got := f.step()
	f.c.Eq(2, len(got), "each has a text of its own")
	f.c.True(got[0].Collapse != got[1].Collapse && got[0].ExpiresIn > 0)
	_, key, err := f.service.client(t.Context())
	f.c.NoError(err)
	titles := map[string]push.Message{}
	for _, g := range got {
		m, err := push.Open(key.Public().(ed25519.PublicKey), f.key, g.Permit, g.Sealed)
		f.c.NoError(err)
		titles[m.Title] = m
	}
	m := titles["Deployed"]
	f.c.True(m.Kind == push.KindNotice && m.Body == "Build **91** is out." && m.AgentID == agent && m.ID != "" && m.Open == 0, "%+v", m)
	f.c.Eq(0, len(f.step()), "told once")
}

func TestANoticeSeenAtTheComputerStaysOffThePhone(t *testing.T) {
	f := newPushFixture(t)
	f.wantNotices()
	_, _, n := f.notifier()
	f.c.NoError(f.service.ReportActivity(t.Context(), f.caller.Owner, true))
	sub := f.service.WatchNotices(f.caller.Owner)
	defer sub.Cancel()
	other := f.service.WatchNotices("someone else")
	defer other.Cancel()

	said, err := n.NotifyOperator(t.Context(), "Deployed", "")
	f.c.NoError(err)
	f.c.StrContains(said, "open app")
	notice := (<-sub.Changes).Notice
	f.c.Eq("Deployed", notice.Title)
	f.c.Eq(0, len(other.Changes))
	var in float64
	f.c.NoError(f.pool.QueryRow(t.Context(), `SELECT extract(epoch FROM due_at - now())::float8 FROM conversations.push_outbox
		WHERE record_id = $1`, notice.ID).Scan(&in))
	f.c.True(in > 40 && in <= 45, "the phone waits: %v", in)

	f.c.Eq(connect.CodeNotFound, connect.CodeOf(f.service.SeeNotice(t.Context(), "someone else", notice.ID)))
	f.c.NoError(f.service.SeeNotice(t.Context(), f.caller.Owner, notice.ID))
	f.c.Eq(notice.ID, (<-sub.Changes).Closed)
	f.c.NoError(f.service.SeeNotice(t.Context(), f.caller.Owner, notice.ID), "a second Mac")
	<-sub.Changes
	f.c.Eq(0, len(f.step()))

	_, err = n.NotifyOperator(t.Context(), "Nobody looked", "")
	f.c.NoError(err)
	f.c.Eq(1, len(f.step()), "the phone is told when nobody saw it")
	missed, err := f.service.Notices(t.Context(), f.caller.Owner, "n_0", push.NoticeKinds)
	f.c.NoError(err)
	f.c.True(len(missed) == 1 && missed[0].Title == "Nobody looked", "%+v", missed)
	missed, err = f.service.Notices(t.Context(), f.caller.Owner, missed[0].ID, push.NoticeKinds)
	f.c.NoError(err)
	f.c.Eq(0, len(missed))
}

func TestNoticesAreLimitedAndChecked(t *testing.T) {
	f := newPushFixture(t)
	c, _, n := f.notifier()
	for title, body := range map[string]string{
		" ": "", "two\nlines": "", strings.Repeat("x", noticeMaxTitle+1): "", "ok": strings.Repeat("x", noticeMaxBody+1), "nul": "a\x00",
	} {
		_, err := n.NotifyOperator(t.Context(), title, body)
		f.c.True(err != nil, "%q", title)
	}
	for range 5 {
		_, err := n.NotifyOperator(t.Context(), "Again", "")
		f.c.NoError(err)
	}
	_, err := n.NotifyOperator(t.Context(), "Again", "")
	f.c.ErrorContains(err, "the next one is possible in 10m0s")
	_, err = f.pool.Exec(t.Context(), `UPDATE conversations.operator_notice SET created_at = created_at - interval '11 minutes' WHERE owner = $1`, f.caller.Owner)
	f.c.NoError(err)
	_, err = n.NotifyOperator(t.Context(), "Later", "")
	f.c.NoError(err)

	for _, child := range []string{"c_parented", "c_native", "c_script", "c_ownerless", "c_gone", ""} {
		f.c.True(c.notifierForChild(child) == nil, "%q reports to its parent or has no operator", child)
	}
	_, err = childNotifier{c, "c_parented"}.NotifyOperator(t.Context(), "Hello", "")
	f.c.ErrorContains(err, "top-level", "decided again on every call")
}

func TestNoticeWatcherThatFallsBehindIsEnded(t *testing.T) {
	c := assert.NewCollecting(t)
	var h noticeHub
	sub := h.subscribe("u")
	for range noticeWatchBuffer {
		c.Eq(1, h.publish("u", connectapi.NoticeChange{Closed: "n"}))
	}
	c.Eq(0, h.publish("u", connectapi.NoticeChange{Closed: "n"}))
	for range noticeWatchBuffer {
		<-sub.Changes
	}
	_, ok := <-sub.Changes
	c.False(ok)
	sub.Cancel()
}

// told opens the one push the relay got.
func (f *pushFixture) told() push.Message {
	f.t.Helper()
	got := f.step()
	f.c.Eq(1, len(got), "%+v", got)
	return f.open(got[0])
}

func TestTroubleIsToldOnceAndEnds(t *testing.T) {
	f := newPushFixture(t)
	c, agent, _ := f.notifier()
	c.baseCtx, c.displayLast = t.Context(), map[string]displayValue{}
	f.wantNotices()
	sub := f.service.WatchNotices(f.caller.Owner)
	defer sub.Cancel()
	state := func(status protocol.Status, failure string) {
		t.Helper()
		f.c.NoError(c.st.Update(agent, func(s *childstore.Session) { s.Status, s.LastTurnError = status, failure }))
		c.publishOneDisplayState(agent)
	}

	state(protocol.StatusStreaming, "")
	f.c.Eq(0, len(f.step()))
	state(protocol.StatusIdle, "credit is used up")
	m := f.told()
	f.c.True(m.Kind == push.KindTrouble && m.Title == "Stopped by an error" && m.Body == "credit is used up" && m.AgentID == agent, "%+v", m)
	f.c.Eq(m.ID, (<-sub.Changes).Notice.ID)

	// The next daemon knows no earlier state and finds the same.
	c.displayLast = map[string]displayValue{}
	c.publishOneDisplayState(agent)
	f.c.Eq(0, len(f.step()))
	f.c.Eq(0, len(sub.Changes))

	state(protocol.StatusStreaming, "")
	f.c.EqDeep([]string{m.ID}, f.told().Closed)
	f.c.Eq(m.ID, (<-sub.Changes).Closed)

	// An agent on a schedule fails every few minutes: an open app shows it, and the
	// phone has heard of it.
	state(protocol.StatusIdle, "credit is used up")
	f.c.Eq("Stopped by an error", (<-sub.Changes).Notice.Title)
	f.c.Eq(0, len(f.step()))

	f.c.NoError(c.st.Update("c_parented", func(s *childstore.Session) {
		s.Status, s.LastTurnError, s.OwnerUserID = protocol.StatusIdle, "x", f.caller.Owner
	}))
	c.publishOneDisplayState("c_parented")
	f.c.Eq(0, len(sub.Changes), "a worker's trouble is its parent's")
}

func TestUsedUpBudgetIsTrouble(t *testing.T) {
	f := newPushFixture(t)
	c, agent, _ := f.notifier()
	c.baseCtx, c.displayLast = t.Context(), map[string]displayValue{}
	f.wantNotices()
	f.c.NoError(c.st.Update(agent, func(s *childstore.Session) { s.Status, s.MaxCost = protocol.StatusIdle, 1 }))
	c.breaches.mark(agent)
	c.publishOneDisplayState(agent)
	m := f.told()
	f.c.Eq("Used up its budget", m.Title)
	c.breaches.clear(agent)
	c.publishOneDisplayState(agent)
	f.c.EqDeep([]string{m.ID}, f.told().Closed)
}

func TestTheLastResultStaysOpenUntilItIsSeen(t *testing.T) {
	f := newPushFixture(t)
	c, agent, _ := f.notifier()
	f.wantNotices()
	hub := scriptHub{c}
	f.c.NoError(hub.SetResult(t.Context(), agent, `"DONE_WITH_CONCERNS\n- one"`))
	f.c.NoError(hub.SetResult(t.Context(), agent, `"DONE\n\n- all of it"`))
	m := f.told()
	f.c.True(m.Kind == push.KindResult && m.Title == "DONE" && m.Body == "- all of it", "%+v", m)
	open, err := f.service.Notices(t.Context(), f.caller.Owner, "n_", push.NoticeKinds)
	f.c.NoError(err)
	f.c.True(len(open) == 1 && open[0].ID == m.ID, "%+v", open)
	open, err = f.service.Notices(t.Context(), f.caller.Owner, "n_", []push.Kind{push.KindNotice})
	f.c.NoError(err)
	f.c.Eq(0, len(open), "an app that does not know results")

	f.c.Eq(1, m.Open)
	f.c.NoError(f.service.SeeNotice(t.Context(), f.caller.Owner, m.ID))
	f.ended(0, m.ID)

	long := strings.Repeat("word ", 1000)
	f.c.NoError(hub.SetResult(t.Context(), agent, `"`+long+`"`))
	m = f.told()
	f.c.True(utf8.RuneCountInString(m.Title) == noticeMaxTitle && strings.HasPrefix(m.Body, "word word"), "%+v", m)

	f.c.NoError(hub.SetResult(t.Context(), "c_parented", `"DONE"`))
	f.c.Eq(0, len(f.step()), "a worker's result is its parent's")
}
