// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/conv"
	"go.graveland.dev/rafiki/pkg/server"
)

func TestCaptureInFlightCountsAndDrains(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ck := assert.NewAborting(t)
		h := newCaptureHarness(t)
		c := h.c
		const child, thread = "c_1", "th"
		gen := c.CaptureBegan(child, "")
		ck.NotEq(uint64(0), gen, "even the first launch stamps reports")
		ck.Eq(gen, c.CaptureBegan(child, thread), "the helper shares the launch")
		ck.NotEq(gen, c.bumpCaptureGeneration(child), "the new launch has a distinct generation")

		// Refusals and unstamped reports must not drain someone else's work.
		// The stale main report counts; the still-open helper counts against the
		// parent, even though no native child exists for the helper.
		c.CaptureReported(server.CaptureReport{Session: child, ThreadID: thread, ReleaseOnly: true})
		c.CaptureReported(server.CaptureReport{Session: child, Generation: gen, ReleaseOnly: true})
		ck.Eq(0, c.waitCapturesDrained(t.Context(), "other-child", 0))
		start := time.Now()
		ck.Eq(1, c.waitCapturesDrained(t.Context(), child, time.Second))
		ck.Eq(time.Second, time.Since(start), "an open capture waits until the deadline")

		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		ck.Eq(1, c.waitCapturesDrained(ctx, child, time.Hour), "cancellation returns the open count")

		drained := make(chan int, 1)
		start = time.Now()
		go func() { drained <- c.waitCapturesDrained(t.Context(), child, time.Hour) }()
		synctest.Wait()
		c.CaptureReported(server.CaptureReport{Session: child, ThreadID: thread, Generation: gen, ReleaseOnly: true})
		ck.Eq(0, <-drained)
		ck.Eq(time.Duration(0), time.Since(start), "the final report wakes a waiter without a timer tick")
		ck.Eq(0, c.waitCapturesDrained(t.Context(), child, time.Hour))
	})
}

func TestCaptureInFlightDrainWaitsForReportEffects(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ck := assert.NewCollecting(t)
		h := newCaptureHarness(t)
		c := h.c
		const childID, responseID = "c_1", "msg_old"
		gen := c.CaptureBegan(childID, "")

		log := &blockingEventLog{entered: make(chan struct{}, 1), release: make(chan struct{})}
		c.evlog = log
		gateEntered, releaseGate := make(chan struct{}), make(chan struct{})
		lookup := c.gateLookup
		c.gateLookup = func(id string) (heldEventReleaser, bool) {
			close(gateEntered)
			<-releaseGate
			return lookup(id)
		}

		reported := make(chan struct{})
		go func() {
			c.CaptureReported(server.CaptureReport{
				Session: childID, Generation: gen, ConversationID: "conv", ResponseMessageID: responseID,
				Rows: []*conv.Node{capRow(1, "assistant", time.Now(), "end_turn")},
			})
			close(reported)
		}()
		synctest.Wait()
		ck.Require().Eq(1, len(log.entered), "report is blocked in publication")

		drained := make(chan struct{})
		remaining, nextGeneration := 0, uint64(0)
		bumped := make(chan struct{})
		go func() {
			remaining = c.waitCapturesDrained(t.Context(), childID, time.Hour)
			close(drained)
			nextGeneration = c.bumpCaptureGeneration(childID)
			close(bumped)
		}()
		checkStillDraining := func(phase string) {
			synctest.Wait()
			select {
			case <-drained:
				t.Errorf("drain returned while %s was blocked", phase)
			default:
			}
		}
		checkStillDraining("publication")
		close(log.release)
		checkStillDraining("gate release")
		select {
		case <-gateEntered:
		default:
			t.Error("post-drain bump stranded the old gate before release")
		}
		close(releaseGate)

		<-bumped
		<-reported
		ck.Eq(0, remaining, "report completion drains the capture")
		ck.Eq(gen+1, nextGeneration, "generation advances after drain")
		ck.EqDeep([]string{"assistant:0", "persisted:" + responseID}, h.log, "publication and the old gate release finish before relaunch")
	})
}
