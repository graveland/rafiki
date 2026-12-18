// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/clock"
	"go.graveland.dev/rafiki/pkg/compactops"
	"go.graveland.dev/rafiki/pkg/inbox"
	"go.graveland.dev/rafiki/pkg/inject"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/schedules"
)

type wakeClockHarness struct {
	ctrl     *Controller
	clk      *clock.FakeClock
	frames   *[]string
	failSend bool
}

// newWakeClockHarness builds a controller with one idle fundi child whose owner
// is in America/Edmonton, a fake clock, and a captured frame sink.
func newWakeClockHarness(t *testing.T, now time.Time, ownerZone string) *wakeClockHarness {
	t.Helper()
	c := &Controller{
		st:         childstore.New(),
		clk:        clock.NewFakeClock(now),
		sentFrames: map[string]sentFrame{},
	}
	c.daemonZone = "UTC"
	mem := schedules.NewMemory()
	if ownerZone != "" {
		mem.SetOwnerTimezone("u1", ownerZone)
	}
	c.schedules = mem
	c.st.Insert(&childstore.Session{
		ChildID: "c_1", OwnerUserID: "u1", Kind: protocol.KindFundi, Status: protocol.StatusIdle,
	})
	frames := &[]string{}
	f, _ := c.clk.(*clock.FakeClock)
	h := &wakeClockHarness{ctrl: c, clk: f, frames: frames}
	c.sendFrameFn = func(_ string, raw json.RawMessage) error {
		if h.failSend {
			return errors.New("forced send failure")
		}
		var frame struct {
			Message string `json:"message"`
		}
		if err := json.Unmarshal(raw, &frame); err != nil {
			return err
		}
		*frames = append(*frames, frame.Message)
		return nil
	}
	return h
}

func (h *wakeClockHarness) deliver(t *testing.T, batch inbox.Batch) string {
	t.Helper()
	batch.ChildID = "c_1"
	_, err := h.ctrl.deliverInbox(context.Background(), batch)
	assert.NewAborting(t).NoError(err, "deliverInbox")
	return (*h.frames)[len(*h.frames)-1]
}

func (h *wakeClockHarness) timestamps(childID string) (stamp, message time.Time, hasStamp, hasMessage bool) {
	h.ctrl.wakeClock.mu.Lock()
	defer h.ctrl.wakeClock.mu.Unlock()
	stamp, hasStamp = h.ctrl.wakeClock.lastStampAt[childID]
	message, hasMessage = h.ctrl.wakeClock.lastMessageAt[childID]
	return
}

func TestWakeClockFrameWithCoalescedEventsGetsOneClockLine(t *testing.T) {
	ck := assert.NewAborting(t)
	now := time.Date(2026, 7, 15, 18, 0, 0, 0, time.UTC) // 12:00 MDT in Edmonton
	h := newWakeClockHarness(t, now, "America/Edmonton")
	got := h.deliver(t, inbox.Batch{
		Mode:   inbox.ModePrompt,
		Source: string(inject.KindJob),
		Frags:  []string{"job 1 exited 0", "job 2 exited 0", "job 3 exited 0", "job 4 exited 0", "job 5 exited 0"},
	})
	const line = "[now 2026-07-15T12:00:00-06:00]"
	ck.Eq(1, strings.Count(got, "[now "), "one clock line per frame: %s", got)
	ck.True(strings.HasPrefix(got, line+"\n<rafiki-event source=\"jobs\">"), "clock line must precede the envelope: %s", got)
	kind, body, ok := inject.Classify(got)
	ck.True(ok, "the stamped frame still classifies")
	ck.Eq(inject.KindJob, kind, "envelope kind")
	for _, want := range []string{"job 1 exited 0", "job 5 exited 0"} {
		ck.StrContains(body, want, "coalesced event body")
	}
	ck.NotStrContains(body, "[now ", "no second stamp inside the event")
}

func TestWakeClockMinGapSuppressesSecondStamp(t *testing.T) {
	ck := assert.NewAborting(t)
	h := newWakeClockHarness(t, time.Date(2026, 7, 15, 18, 0, 0, 0, time.UTC), "America/Edmonton")
	first := h.deliver(t, inbox.Batch{Mode: inbox.ModePrompt, Source: string(inject.KindJob), Frags: []string{"one"}})
	ck.True(strings.HasPrefix(first, "[now "), "first wake is stamped")

	h.clk.Advance(30 * time.Second)
	second := h.deliver(t, inbox.Batch{Mode: inbox.ModePrompt, Source: string(inject.KindJob), Frags: []string{"two"}})
	ck.NotStrContains(second, "[now ", "a frame within wakeStampMinGap carries no clock line")
	ck.True(strings.HasPrefix(second, "<rafiki-event source=\"jobs\">"), "second frame starts at its envelope: %s", second)
}

func TestWakeClockGapThresholdAddsMinutesOnlyAtTenMinutes(t *testing.T) {
	ck := assert.NewAborting(t)
	h := newWakeClockHarness(t, time.Date(2026, 7, 15, 18, 0, 0, 0, time.UTC), "America/Edmonton")
	h.deliver(t, inbox.Batch{Mode: inbox.ModePrompt, Source: string(inject.KindJob), Frags: []string{"one"}})

	// 30 s later: suppressed by the min gap and recorded as a message.
	h.clk.Advance(30 * time.Second)
	h.deliver(t, inbox.Batch{Mode: inbox.ModePrompt, Source: string(inject.KindJob), Frags: []string{"two"}})

	// 12 min after that message: stamped with the gap note.
	h.clk.Advance(12 * time.Minute)
	third := h.deliver(t, inbox.Batch{Mode: inbox.ModePrompt, Source: string(inject.KindJob), Frags: []string{"three"}})
	ck.StrContains(third, "[now 2026-07-15T12:12:30-06:00, +12m since last message]", "twelve-minute gap")

	// 5 min later: stamped, but under the threshold so no note.
	h.clk.Advance(5 * time.Minute)
	fourth := h.deliver(t, inbox.Batch{Mode: inbox.ModePrompt, Source: string(inject.KindJob), Frags: []string{"four"}})
	ck.True(strings.HasPrefix(fourth, "[now 2026-07-15T12:17:30-06:00]\n"), "no gap note under wakeGapThreshold: %s", fourth)

	// Exactly 10 min after that: the note appears.
	h.clk.Advance(10 * time.Minute)
	fifth := h.deliver(t, inbox.Batch{Mode: inbox.ModePrompt, Source: string(inject.KindJob), Frags: []string{"five"}})
	ck.StrContains(fifth, ", +10m since last message]", "ten-minute gap reaches the threshold")
}

func TestWakeClockMinGapBoundary(t *testing.T) {
	ck := assert.NewAborting(t)
	h := newWakeClockHarness(t, time.Date(2026, 7, 15, 18, 0, 0, 0, time.UTC), "America/Edmonton")
	h.deliver(t, inbox.Batch{Mode: inbox.ModePrompt, Source: string(inject.KindJob), Frags: []string{"one"}})

	h.clk.Advance(wakeStampMinGap - time.Nanosecond)
	under := h.deliver(t, inbox.Batch{Mode: inbox.ModePrompt, Source: string(inject.KindJob), Frags: []string{"under"}})
	ck.NotStrContains(under, "[now ", "one nanosecond under wakeStampMinGap is suppressed")

	h.clk.Advance(time.Nanosecond)
	at := h.deliver(t, inbox.Batch{Mode: inbox.ModePrompt, Source: string(inject.KindJob), Frags: []string{"exact"}})
	ck.True(strings.HasPrefix(at, "[now "), "exactly wakeStampMinGap stamps again: %s", at)
}

func TestWakeClockFailedSendLeavesTimestampsUnchangedAndRetryStamps(t *testing.T) {
	ck := assert.NewAborting(t)
	h := newWakeClockHarness(t, time.Date(2026, 7, 15, 18, 0, 0, 0, time.UTC), "America/Edmonton")
	batch := inbox.Batch{Mode: inbox.ModePrompt, Source: string(inject.KindJob), Frags: []string{"job"}}
	h.deliver(t, batch)
	t0 := h.clk.Now()
	stamp, message, hasStamp, hasMessage := h.timestamps("c_1")
	ck.True(hasStamp && hasMessage, "the first delivery recorded both timestamps")
	ck.Eq(t0, stamp, "lastStampAt")
	ck.Eq(t0, message, "lastMessageAt")

	h.clk.Advance(5 * time.Minute)
	h.failSend = true
	batch.ChildID = "c_1"
	_, err := h.ctrl.deliverInbox(context.Background(), batch)
	ck.Error(err, "forced send failure")
	stamp, message, _, _ = h.timestamps("c_1")
	ck.Eq(t0, stamp, "a failed send leaves lastStampAt unchanged")
	ck.Eq(t0, message, "a failed send leaves lastMessageAt unchanged")

	h.failSend = false
	retry := h.deliver(t, batch)
	ck.True(strings.HasPrefix(retry, "[now "), "the retry is stamped: %s", retry)
	stamp, message, _, _ = h.timestamps("c_1")
	ck.Eq(t0.Add(5*time.Minute), stamp, "the retry records its stamp")
	ck.Eq(t0.Add(5*time.Minute), message, "the retry records its message")
}

func TestWakeClockNoteNeverMovesTimestampsBackwards(t *testing.T) {
	ck := assert.NewAborting(t)
	h := newWakeClockHarness(t, time.Date(2026, 7, 15, 18, 0, 0, 0, time.UTC), "America/Edmonton")
	batch := inbox.Batch{ChildID: "c_1", Mode: inbox.ModePrompt, Source: string(inject.KindJob), Frags: []string{"job"}}
	t0 := h.clk.Now()
	older := h.ctrl.planWakeClock(context.Background(), batch, t0)
	newer := h.ctrl.planWakeClock(context.Background(), batch, t0.Add(time.Minute))
	ck.True(older.stamped && newer.stamped, "both plans stamp from the empty state")

	h.ctrl.noteWakeFrameDelivered(batch, newer)
	h.ctrl.noteWakeFrameDelivered(batch, older)
	stamp, message, _, _ := h.timestamps("c_1")
	ck.Eq(t0.Add(time.Minute), stamp, "an older plan finishing later must not regress lastStampAt")
	ck.Eq(t0.Add(time.Minute), message, "an older plan finishing later must not regress lastMessageAt")
}

func TestWakeClockNegativeGapStillStampsWithoutNote(t *testing.T) {
	ck := assert.NewAborting(t)
	h := newWakeClockHarness(t, time.Date(2026, 7, 15, 18, 0, 0, 0, time.UTC), "America/Edmonton")
	batch := inbox.Batch{Mode: inbox.ModePrompt, Source: string(inject.KindJob), Frags: []string{"one"}}
	h.deliver(t, batch)

	back := h.clk.Now().Add(-time.Hour)
	batch.ChildID = "c_1"
	p := h.ctrl.planWakeClock(context.Background(), batch, back)
	ck.True(p.stamped, "a backward wall-clock adjustment must not suppress the stamp")
	ck.Eq("[now 2026-07-15T11:00:00-06:00]", p.line, "negative gap stamps without a gap note")
}

func TestWakeClockForgetReleasesPerChildState(t *testing.T) {
	ck := assert.NewAborting(t)
	h := newWakeClockHarness(t, time.Date(2026, 7, 15, 18, 0, 0, 0, time.UTC), "America/Edmonton")
	h.deliver(t, inbox.Batch{Mode: inbox.ModePrompt, Source: string(inject.KindJob), Frags: []string{"job"}})
	_, _, hasStamp, hasMessage := h.timestamps("c_1")
	ck.True(hasStamp && hasMessage, "the delivery recorded state")

	h.ctrl.dropInboxForForgotten("c_1", "child forgotten")
	_, _, hasStamp, hasMessage = h.timestamps("c_1")
	ck.False(hasStamp, "lastStampAt is released on close/forget")
	ck.False(hasMessage, "lastMessageAt is released on close/forget")

	// A fresh controller has nil maps; forgetting must stay nil-safe.
	fresh := newWakeClockHarness(t, time.Date(2026, 7, 15, 18, 0, 0, 0, time.UTC), "America/Edmonton")
	fresh.ctrl.dropInboxForForgotten("c_1", "child forgotten")
}

func TestWakeClockUserPromptGetsNoClockLine(t *testing.T) {
	ck := assert.NewAborting(t)
	h := newWakeClockHarness(t, time.Date(2026, 7, 15, 18, 0, 0, 0, time.UTC), "America/Edmonton")
	prompt := h.deliver(t, inbox.Batch{Mode: inbox.ModePrompt, Frags: []string{"hello from the user"}})
	ck.Eq("hello from the user", prompt, "a direct user prompt frame carries no clock line")

	// A direct prompt still counts as a message for the next gap note.
	h.clk.Advance(10 * time.Minute)
	wake := h.deliver(t, inbox.Batch{Mode: inbox.ModePrompt, Source: string(inject.KindJob), Frags: []string{"job"}})
	ck.StrContains(wake, ", +10m since last message]", "the gap is measured from the user prompt too")

	// Even after a stamped wake and past the min gap, a user prompt is not
	// stamped; the exemption, not the min-gap suppression, decides it.
	other := newWakeClockHarness(t, time.Date(2026, 7, 15, 18, 0, 0, 0, time.UTC), "America/Edmonton")
	other.deliver(t, inbox.Batch{Mode: inbox.ModePrompt, Source: string(inject.KindJob), Frags: []string{"job"}})
	other.clk.Advance(5 * time.Minute)
	prompt2 := other.deliver(t, inbox.Batch{Mode: inbox.ModePrompt, Frags: []string{"second user prompt"}})
	ck.Eq("second user prompt", prompt2, "a user prompt gets no clock line even after a stamped wake")
}

func TestWakeClockShowsTheOffsetInEffectAtDelivery(t *testing.T) {
	ck := assert.NewAborting(t)
	winter := newWakeClockHarness(t, time.Date(2026, 1, 15, 18, 0, 0, 0, time.UTC), "America/Edmonton")
	gotWinter := winter.deliver(t, inbox.Batch{Mode: inbox.ModePrompt, Source: string(inject.KindJob), Frags: []string{"winter"}})
	ck.True(strings.HasPrefix(gotWinter, "[now 2026-01-15T11:00:00-07:00]\n"), "winter offset: %s", gotWinter)

	summer := newWakeClockHarness(t, time.Date(2026, 7, 15, 18, 0, 0, 0, time.UTC), "America/Edmonton")
	gotSummer := summer.deliver(t, inbox.Batch{Mode: inbox.ModePrompt, Source: string(inject.KindJob), Frags: []string{"summer"}})
	ck.True(strings.HasPrefix(gotSummer, "[now 2026-07-15T12:00:00-06:00]\n"), "summer offset: %s", gotSummer)
}

func TestWakeClockUsesDaemonZoneWhenOwnerHasNone(t *testing.T) {
	ck := assert.NewAborting(t)
	h := newWakeClockHarness(t, time.Date(2026, 7, 15, 18, 0, 0, 0, time.UTC), "")
	h.ctrl.daemonZone = "America/Edmonton"
	got := h.deliver(t, inbox.Batch{Mode: inbox.ModePrompt, Source: string(inject.KindJob), Frags: []string{"job"}})
	ck.True(strings.HasPrefix(got, "[now 2026-07-15T12:00:00-06:00]\n"), "daemon zone offset: %s", got)
}

// A frame that already carries a clock line (a compaction hand-over) is
// delivered as stored and never stamped a second time.
func TestWakeClockDoesNotStampAnAlreadyStampedFrame(t *testing.T) {
	ck := assert.NewAborting(t)
	h := newWakeClockHarness(t, time.Date(2026, 7, 15, 18, 0, 0, 0, time.UTC), "America/Edmonton")
	stamped := "[now 2026-07-15T12:00:00-06:00, America/Edmonton]\n" +
		`<rafiki-event source="handover">` + "\nbody\n</rafiki-event>"
	got := h.deliver(t, inbox.Batch{Mode: inbox.ModePrompt, Frags: []string{stamped}})
	ck.Eq(stamped, got, "the stored stamp is reproduced byte for byte")
	ck.Eq(1, strings.Count(got, "[now "), "no second stamp")
}

// The compaction hand-over opens with its own clock line, carrying the zone
// name as well as the offset, and the stamp is never repeated inside the
// envelope body.
func TestCompactionHandoverStartsWithClockLineAndZone(t *testing.T) {
	ck := assert.NewAborting(t)
	h := newWakeClockHarness(t, time.Date(2026, 7, 15, 18, 0, 0, 0, time.UTC), "America/Edmonton")
	stamp := h.ctrl.handoverClockLine(context.Background(), "u1", h.ctrl.now())
	ck.Eq("[now 2026-07-15T12:00:00-06:00, America/Edmonton]", stamp, "hand-over stamp")
	op := compactopsOpForTest("cop_1", stamp+"\n"+bodyText)
	got := compactionEnvelope(op, op.Handover)
	ck.True(strings.HasPrefix(got, stamp+"\n<rafiki-event source=\"handover\">\ncompaction cop_1 from text\n\n"+bodyText+"\n</rafiki-event>"), "hand-over message: %s", got)
	ck.Eq(1, strings.Count(got, "[now "), "one clock line, outside the envelope")

	withheld := withheldHandoverText(op)
	gotWithheld := compactionEnvelope(op, withheld)
	ck.True(strings.HasPrefix(gotWithheld, stamp+"\n<rafiki-event source=\"handover\">\ncompaction cop_1 from text\n\n"+withheldHandover+"\n</rafiki-event>"), "withheld hand-over keeps the stamp: %s", gotWithheld)
}

const bodyText = "hand-over body"

func compactopsOpForTest(id, handover string) compactops.Op {
	return compactops.Op{ID: id, Handover: handover, HandoverSource: "text"}
}

// The daemon resolves the owner's zone for a fundi child's system prompt through
// the same lookup cron uses, so the static time zone line agrees with the zone
// schedules are created in.
func TestAgentRuntimeOptionsCarriesOwnerZone(t *testing.T) {
	ck := assert.NewAborting(t)
	c := newTestController(t)
	mem := schedules.NewMemory()
	mem.SetOwnerTimezone("u_owner", "America/Edmonton")
	c.schedules = mem
	c.daemonZone = "UTC"
	ro, err := c.spawnAgentRuntimeOptions(protocol.SpawnRequest{
		Kind:  protocol.KindFundi,
		Cwd:   t.TempDir(),
		Model: "anthropic/claude-sonnet-4-5",
	}, "c_zone", false, "", "u_owner")
	ck.Require().NoError(err, "spawnAgentRuntimeOptions")
	ck.Eq("America/Edmonton", ro.TimeZone, "owner zone reaches RuntimeOptions")
}
