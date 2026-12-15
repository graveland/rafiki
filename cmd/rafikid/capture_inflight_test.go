// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/server"
)

const captureOld = "c8e8e680-20dd-4f32-a59e-65d48666f186"
const captureNew = "7d8a9142-50e5-4ba7-971c-bdb77b1a221d"

func TestCaptureInFlightCloseTimeoutReopensAndRetries(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ck := assert.NewAborting(t)
		c := &Controller{}
		in := server.CaptureIntake{Session: "child", ClaudeSession: captureOld, Authenticated: true, HasStore: true}
		permit, ok := c.ReserveCapture(t.Context(), in)
		ck.True(ok)
		done := make(chan error, 1)
		go func() { _, err := c.closeCaptureIntake(t.Context(), in.Session, captureOld, time.Second); done <- err }()
		synctest.Wait()
		_, ok = c.ReserveCapture(t.Context(), in)
		ck.False(ok, "closed intake rejects even while the admitted writer remains")
		ck.ErrorIs(<-done, context.DeadlineExceeded)
		next, ok := c.ReserveCapture(t.Context(), in)
		ck.True(ok, "old intake reopened on timeout")
		ck.Eq(permit.Generation, next.Generation)
		permit.Done()
		permit.Done()
		next.Done()
		cut, err := c.closeCaptureIntake(t.Context(), in.Session, captureOld, time.Second)
		ck.NoError(err)
		ck.True(c.bumpCaptureGeneration(cut, captureHandoverSpec{}))
		ck.False(c.bindCaptureReplacement(cut, captureOld), "resumed UUID is ambiguous")
		pending := make(chan bool, 1)
		nextIn := in
		nextIn.ClaudeSession = captureNew
		go func() {
			p, ok := c.ReserveCapture(t.Context(), nextIn)
			if ok {
				p.Done()
			}
			pending <- ok
		}()
		synctest.Wait()
		select {
		case <-pending:
			t.Fatal("candidate did not wait for binding")
		default:
		}
		ck.True(c.bindCaptureReplacement(cut, captureNew))
		ck.True(<-pending)
		_, ok = c.ReserveCapture(t.Context(), in)
		ck.False(ok)
	})
}

func TestCaptureMetadataWaitTimesOutOrRevalidates(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ck := assert.NewAborting(t)
		c := &Controller{}
		cut, err := c.closeCaptureIntake(t.Context(), "child", captureOld, time.Second)
		ck.NoError(err)
		ck.True(c.bumpCaptureGeneration(cut, captureHandoverSpec{}))
		input := server.CaptureIntake{Session: "child", ClaudeSession: captureNew, Authenticated: true, HasStore: true}
		before := time.Now()
		_, ok := c.ReserveCapture(t.Context(), input)
		ck.False(ok)
		ck.Eq(captureMetadataWait, time.Since(before))
		result := make(chan bool, 1)
		go func() {
			p, ok := c.ReserveCapture(t.Context(), input)
			if ok {
				p.Done()
			}
			result <- ok
		}()
		synctest.Wait()
		ck.False(c.resetCaptureIntake(cut))
		c.reopenCaptureIntake(cut)
		ck.True(c.bindCaptureReplacement(cut, captureNew))
		ck.True(<-result, "the pending waiter still needs trusted binding")
	})
}

func TestCaptureFinishedClearWaitsForExactAdoption(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ck := assert.NewAborting(t)
		c := &Controller{}
		const child = "child"
		cut, err := c.closeCaptureIntake(t.Context(), child, captureOld, time.Second)
		ck.NoError(err)
		ck.True(c.bumpCaptureGeneration(cut, captureHandoverSpec{Text: "handover"}))
		ck.True(c.bindCaptureReplacement(cut, captureNew))
		witness := captureHandoverWitness{Turn: "exact"}
		c.captureFlights.recordWitness(child, &witness)
		ck.True(c.finishCaptureCut(cut, witness))
		id, ok := c.finishedCaptureSession(child)
		ck.True(ok)
		ck.Eq(captureNew, id)
		closing, err := c.closeCaptureIntake(t.Context(), child, id, time.Second)
		ck.NoError(err)
		ck.True(c.armCaptureClear(closing))
		const adopted = "c8e8e680-20dd-4f32-a59e-65d48666f187"
		const unrelated = "c8e8e680-20dd-4f32-a59e-65d48666f188"
		reserve := func(session string) <-chan bool {
			result := make(chan bool, 1)
			go func() {
				p, ok := c.ReserveCapture(t.Context(), server.CaptureIntake{Session: child, ClaudeSession: session, Authenticated: true, HasStore: true})
				if ok {
					p.Done()
				}
				result <- ok
			}()
			return result
		}
		wanted, wrong := reserve(adopted), reserve(unrelated)
		synctest.Wait()
		ck.Eq(0, len(wanted), "early HTTP must wait for trusted metadata")
		ck.False(c.rebindCaptureAfterClear(cut, adopted), "original cut is not an adoption handle")
		ck.True(c.rebindCaptureAfterClear(closing, adopted))
		ck.True(<-wanted)
		ck.False(<-wrong)
		ck.False(<-reserve(captureOld))
		ck.False(<-reserve(captureNew))
	})
}
