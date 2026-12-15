// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"strings"
	"testing"
	"testing/synctest"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/inject"
)

func TestToolNoticeReservation(t *testing.T) {
	c := &Controller{st: childstore.New()}
	source := c.toolNoticesFor("test-child")
	ctx := context.Background()
	c.queueToolNotice("test-child", inject.KindPins, "first")
	first, finish := source(ctx, 256)
	if !strings.Contains(first, "first") || finish == nil {
		t.Fatal("first claim missing")
	}
	c.queueToolNotice("test-child", inject.KindPins, "second")
	done := make(chan bool)
	go func() { concurrent, ack := source(ctx, 256); done <- concurrent == "" && ack == nil }()
	if !<-done {
		t.Fatal("concurrent claim was not excluded")
	}
	finish(false)
	retry, finish := source(ctx, len(first)+1)
	if retry != first {
		t.Fatal("failed claim not retried exactly")
	}
	finish(true)
	second, finish := source(ctx, 256)
	if !strings.Contains(second, "second") || strings.Contains(second, "first") {
		t.Fatal("ack removed later enqueue or duplicated first")
	}
	finish(true)
	if text, ack := source(ctx, 256); text != "" || ack != nil {
		t.Fatal("ack did not clear delivery")
	}
}

func TestToolNoticeOversizeDoesNotBlockFollowing(t *testing.T) {
	c := &Controller{st: childstore.New()}
	c.queueToolNotice("c_test", inject.KindPins, strings.Repeat("🦀", 256))
	c.queueToolNotice("c_test", inject.KindPins, "next")
	text, finish := c.toolNoticesFor("c_test")(context.Background(), 256)
	if len(text) > 256 || !strings.Contains(text, "Notice withheld") || !strings.Contains(text, "next") || strings.Contains(text, "🦀") {
		t.Fatal("oversized envelope was not safely replaced")
	}
	finish(true)
}

func TestToolNoticeResetDuringRendering(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := &Controller{st: childstore.New()}
		const id = "c_render"
		source := c.toolNoticesFor(id)
		c.queueToolNotice(id, inject.KindPins, "pin-one")
		started, resume := make(chan struct{}), make(chan struct{})
		c.queueToolNoticeRender(id, inject.KindContextUsage, func(context.Context) (string, error) {
			close(started)
			<-resume
			return "old-root", nil
		})
		go func() {
			text, finish := source(t.Context(), 2048)
			if finish != nil {
				finish(false)
			}
			if text != "" || finish != nil {
				t.Errorf("invalidated render escaped: %q", text)
			}
		}()
		<-started
		c.resetContextNotices(id)
		c.queueToolNotice(id, inject.KindPins, "pin-two")
		c.queueToolNotice(id, inject.KindContextUsage, "new-root")
		close(resume)
		synctest.Wait()
		text, finish := source(t.Context(), 2048)
		if finish == nil || strings.Contains(text, "old-root") || !strings.Contains(text, "new-root") ||
			strings.Index(text, "pin-one") < 0 || strings.Index(text, "pin-one") >= strings.Index(text, "pin-two") {
			t.Fatalf("lost or reordered entries: %q", text)
		}
		finish(true)
	})
}

func TestToolNoticeResetFencesDelivery(t *testing.T) {
	for _, delivered := range []bool{false, true} {
		t.Run(map[bool]string{false: "failure", true: "success"}[delivered], func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c := &Controller{st: childstore.New()}
				const id = "c_deliver"
				source := c.toolNoticesFor(id)
				c.queueToolNotice(id, inject.KindPins, "pin-claimed")
				c.queueToolNotice(id, inject.KindContextUsage, "old-root")
				text, finish := source(t.Context(), 2048)
				if finish == nil || !strings.Contains(text, "old-root") || !strings.Contains(text, "pin-claimed") {
					t.Fatalf("old claim missing: %q", text)
				}
				c.queueToolNotice(id, inject.KindPins, "pin-pending")
				reset := make(chan struct{})
				go func() { c.resetContextNotices(id); close(reset) }()
				synctest.Wait()
				select {
				case <-reset:
					t.Error("boundary overtook the in-flight response")
				default:
				}
				if text, ack := source(t.Context(), 2048); text != "" || ack != nil {
					t.Errorf("second claim bypassed the first: %q", text)
				}
				c.queueToolNotice(id, inject.KindContextUsage, "new-root")
				finish(delivered)
				<-reset
				finish(!delivered) // must not settle a second time
				text, finish = source(t.Context(), 2048)
				if finish == nil || strings.Contains(text, "old-root") || strings.Contains(text, "pin-claimed") == delivered ||
					strings.Index(text, "pin-pending") < 0 || strings.Index(text, "pin-pending") >= strings.Index(text, "new-root") {
					t.Fatalf("bad settlement after boundary: %q", text)
				}
				finish(true)
				if text, ack := source(t.Context(), 2048); text != "" || ack != nil {
					t.Fatalf("duplicate delivery: %q", text)
				}
			})
		})
	}
}

func TestToolNoticeResetDoesNotWaitForPinOnlyClaim(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := &Controller{st: childstore.New()}
		const id = "c_pin"
		source := c.toolNoticesFor(id)
		c.queueToolNotice(id, inject.KindPins, "pin-only")
		text, finish := source(t.Context(), 2048)
		if finish == nil || !strings.Contains(text, "pin-only") {
			t.Fatalf("pin claim missing: %q", text)
		}
		c.queueToolNotice(id, inject.KindContextUsage, "old-root")
		c.resetContextNotices(id)
		c.queueToolNotice(id, inject.KindContextUsage, "new-root")
		finish(true)
		text, finish = source(t.Context(), 2048)
		if finish == nil || strings.Contains(text, "pin-only") || strings.Contains(text, "old-root") || !strings.Contains(text, "new-root") {
			t.Fatalf("bad settlement after pin-only claim: %q", text)
		}
		finish(true)
	})
}
