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
		ck.True(c.resetCaptureIntake(cut))
		ck.False(<-result, "a waiter cannot fall back into ordinary intake after reset")
	})
}
