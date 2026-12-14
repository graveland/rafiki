// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"strings"
	"testing"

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
