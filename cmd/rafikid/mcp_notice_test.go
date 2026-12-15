// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/inject"
	"go.graveland.dev/rafiki/pkg/server"
	"go.graveland.dev/rafiki/pkg/tasks"
	"go.graveland.dev/rafiki/pkg/toolmeta"
	"go.graveland.dev/rafiki/pkg/users"

	"github.com/multigres/testkit/assert"
)

type failNoticeWrite struct{ http.ResponseWriter }

func (w failNoticeWrite) Unwrap() http.ResponseWriter { return w.ResponseWriter }
func (w failNoticeWrite) Write(p []byte) (int, error) {
	if matchesNoticeResult(p) {
		return 0, io.ErrClosedPipe
	}
	return w.ResponseWriter.Write(p)
}

// shortNoticeWrite returns a short count without an error, so the notice
// writer cannot use err == nil alone as evidence of a complete write.
type shortNoticeWrite struct{ http.ResponseWriter }

func (w shortNoticeWrite) Unwrap() http.ResponseWriter { return w.ResponseWriter }
func (w shortNoticeWrite) Write(p []byte) (int, error) {
	return w.ResponseWriter.Write(p[:len(p)-1])
}

// failNoticeFlush accepts the full frame, then fails only its flush. Other
// frames (including SDK priming events) keep the normal flush behavior.
type failNoticeFlush struct {
	http.ResponseWriter
	marked   bool
	failures *atomic.Int32
}

func (w *failNoticeFlush) Write(p []byte) (int, error) {
	n, err := w.ResponseWriter.Write(p)
	w.marked = err == nil && n == len(p) && matchesNoticeResult(p)
	return n, err
}

func (w *failNoticeFlush) FlushError() error {
	if w.marked {
		w.marked = false
		w.failures.Add(1)
		return io.ErrClosedPipe
	}
	return http.NewResponseController(w.ResponseWriter).Flush()
}

const testMCPNotice = "<rafiki-event source=\"pins\">\nexact pin\n</rafiki-event>"

// Do not make finish idempotent here: repeated dispositions must be visible.
func pendingMCPNotice() (source toolmeta.NoticeSource, snapshot func() [3]int) {
	var mu sync.Mutex
	pending, claimed := true, false
	tries, acks, releases := 0, 0, 0
	source = func(context.Context, int) (string, func(bool)) {
		mu.Lock()
		defer mu.Unlock()
		tries++
		if !pending || claimed {
			return "", nil
		}
		claimed = true
		return testMCPNotice, func(ok bool) {
			mu.Lock()
			defer mu.Unlock()
			claimed = false
			if ok {
				pending = false
				acks++
			} else {
				releases++
			}
		}
	}
	snapshot = func() [3]int {
		mu.Lock()
		defer mu.Unlock()
		return [3]int{tries, acks, releases}
	}
	return source, snapshot
}

func TestMCPFaceNoticeAcknowledgesOnlyWrittenChildSuccess(t *testing.T) {
	c := assert.NewAborting(t)
	face, ledger := mcpFaceFixture(t)
	registerMCPChild(t, face.controller(), "u-owner", "c_a")
	registerMCPChild(t, face.controller(), "u-owner", "c_b")
	source, snapshot := pendingMCPNotice()
	face.noticesForChild = func(childID string) toolmeta.NoticeSource {
		if childID != "c_a" {
			return nil
		}
		return source
	}
	var flushFailures atomic.Int32
	auth := server.NewUserTokenAuth(&mcpStubUsers{tokens: map[string]users.Identity{
		"operator": {UserID: "u-owner", Username: "owner"},
	}}, "notice-secret", time.Second)
	auth.SetChildTokenLookup(func(token string) (string, string, bool) {
		switch token {
		case "notice-secret-a":
			return "c_a", "u-owner", true
		case "notice-secret-b":
			return "c_b", "u-owner", true
		default:
			return "", "", false
		}
	})
	mux := http.NewServeMux()
	h := &server.Handler{}
	h.MCPPath, h.MCP = face.Routes()
	h.Mount(mux, func(next http.Handler) http.Handler {
		return auth.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.Header.Get("X-Test-Broken-Writer") {
			case "write":
				w = failNoticeWrite{w}
			case "flush":
				w = &failNoticeFlush{ResponseWriter: w, failures: &flushFailures}
			}
			next.ServeHTTP(w, r)
		}))
	})
	sid := mcpHandshake(t, mux, "notice-secret-a")
	operator := mcpHandshake(t, mux, "operator")
	code, _, _ := mcpPost(t, mux, sid, "notice-secret-b", mcpTaskAddBody)
	c.Eq(http.StatusForbidden, code)
	_, _, msgs := mcpPost(t, mux, operator, "operator", `{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"agent_list","arguments":{}}}`)
	text, isErr := mcpResultText(t, msgs, 3)
	c.False(isErr)
	c.False(strings.Contains(text, testMCPNotice))
	_, _, msgs = mcpPost(t, mux, sid, "notice-secret-a", `{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"task_drop","arguments":{"handle":"1","reason":""}}}`)
	text, isErr = mcpResultText(t, msgs, 3)
	c.True(isErr)
	c.False(strings.Contains(text, testMCPNotice))
	c.Eq([3]int{}, snapshot())
	_, _, msgs = mcpPost(t, mux, sid, "notice-secret-a", mcpTaskAddBody, func(r *http.Request) { r.Header.Set("X-Test-Broken-Writer", "write") })
	c.Len(msgs, 0)
	c.Eq([3]int{1, 0, 1}, snapshot(), "failed HTTP write releases the claimed notice")
	childLedger := tasks.ChildLedger("u-owner", "c_a")
	c.Len(ledgerRows(t, ledger, childLedger), 1)
	code, _, msgs = mcpPost(t, mux, sid, "notice-secret-a", mcpTaskAddBody, func(r *http.Request) { r.Header.Set("X-Test-Broken-Writer", "flush") })
	c.Eq(http.StatusOK, code)
	c.Eq(int32(1), flushFailures.Load(), "the SDK flushed the fully written marked frame")
	// The recorder saw the complete write; a flush error leaves receipt
	// ambiguous. Even so, the claim is released, not acknowledged.
	text, isErr = mcpResultText(t, msgs, 3)
	c.False(isErr)
	c.Eq(1, strings.Count(text, testMCPNotice))
	c.Eq([3]int{2, 0, 2}, snapshot(), "failed flush releases exactly once, including after POST teardown")
	c.Len(ledgerRows(t, ledger, childLedger), 2, "the flush failure did not re-execute the tool")
	_, _, msgs = mcpPost(t, mux, sid, "notice-secret-a", mcpTaskAddBody)
	text, isErr = mcpResultText(t, msgs, 3)
	c.False(isErr)
	c.True(strings.HasSuffix(text, "\n\n"+testMCPNotice))
	c.Eq(1, strings.Count(text, testMCPNotice))
	c.Eq([3]int{3, 1, 2}, snapshot())
	_, _, msgs = mcpPost(t, mux, sid, "notice-secret-a", mcpTaskAddBody)
	text, isErr = mcpResultText(t, msgs, 3)
	c.False(isErr)
	c.False(strings.Contains(text, testMCPNotice))
	c.Eq([3]int{4, 1, 2}, snapshot())
	c.Len(ledgerRows(t, ledger, childLedger), 4, "each successful invocation executes once, including the lost response")
}

// The SDK always calls Flush after a complete SSE Write. Drive the face's
// POST boundary with a tiny handler to model no flush and to control precisely
// when cancellation lands, without racing SDK dispatch against POST teardown.
func TestMCPNoticePostReleasesWithoutDelivery(t *testing.T) {
	for _, failure := range []string{"no_flush", "cancel_before_attach"} {
		t.Run(failure, func(t *testing.T) {
			c := assert.NewAborting(t)
			source, snapshot := pendingMCPNotice()
			var posts mcpBashPosts
			post := func(fail bool) string {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				rec := httptest.NewRecorder()
				var scrub func(string) string
				if fail && failure == "cancel_before_attach" {
					// PrepareNotice has claimed and checked ctx by the time it scrubs.
					// Cancel the POST, not the SDK's distinct tool request context.
					scrub = func(s string) string { cancel(); return s }
				}
				decorate := posts.noticeDecorator("c_a", source, scrub)
				const body = "ordinary tool output"
				result := &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: body}}}
				posts.serve(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					decorate(context.Background(), &mcp.CallToolRequest{Extra: &mcp.RequestExtra{Header: r.Header}}, result)
					if fail && failure == "cancel_before_attach" {
						c.Eq(context.Canceled, ctx.Err())
						c.Eq(body, result.Content[0].(*mcp.TextContent).Text, "cancelled attach must not decorate the response")
						c.True(result.Meta == nil, "cancelled attach must not emit a delivery marker")
						c.Eq([3]int{1, 0, 1}, snapshot(), "rejected attach releases before the POST returns")
						return
					}
					c.Eq(body+"\n\n"+testMCPNotice, result.Content[0].(*mcp.TextContent).Text)
					payload, err := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": 3, "result": result})
					c.NoError(err)
					frame := []byte("data: " + string(payload) + "\n\n")
					n, err := w.Write(frame)
					c.NoError(err)
					c.Eq(len(frame), n)
					if fail {
						c.Eq([3]int{1, 0, 0}, snapshot(), "a full write alone does not settle the claim")
						return // POST teardown with no flush, not a flush that returns an error
					}
					c.NoError(http.NewResponseController(w).Flush())
					c.Eq([3]int{2, 1, 1}, snapshot(), "a proper flush acknowledges before teardown")
				}), rec, httptest.NewRequestWithContext(ctx, http.MethodPost, mcpFacePath, nil), "c_a", time.Now(), true)
				c.Eq(!fail, rec.Flushed)
				return result.Content[0].(*mcp.TextContent).Text
			}
			post(true)
			c.Eq([3]int{1, 0, 1}, snapshot(), "POST teardown leaves exactly one release")
			c.Eq(1, strings.Count(post(false), testMCPNotice))
			c.Eq([3]int{2, 1, 1}, snapshot(), "redelivery acknowledges exactly once")
			text, finish := source(context.Background(), toolmeta.MaxNoticeSize)
			c.Eq("", text)
			c.True(finish == nil)
		})
	}
}

const markedNoticeFrame = `data: {"jsonrpc":"2.0","id":1,"result":{"_meta":{"rafiki/notice-delivery":true}}}` + "\n\n"

func TestMCPNoticeShortWriteReleasesBeforeFlush(t *testing.T) {
	c := assert.NewAborting(t)
	source, snapshot := pendingMCPNotice()
	ctx := context.Background()
	rec := httptest.NewRecorder()
	w := &mcpNoticeWriter{ctx: ctx, ResponseWriter: shortNoticeWrite{rec}}
	_, finish := source(ctx, toolmeta.MaxNoticeSize)
	c.True(w.attach(finish))
	n, err := w.Write([]byte(markedNoticeFrame))
	c.NoError(err)
	c.Eq(len(markedNoticeFrame)-1, n)
	c.Eq([3]int{1, 0, 1}, snapshot(), "a short write releases even with a nil error")
	c.NoError(w.FlushError())
	c.True(rec.Flushed)
	w.close()
	c.Eq([3]int{1, 0, 1}, snapshot(), "flush and teardown must not settle a second time")
	text, finish := source(ctx, toolmeta.MaxNoticeSize)
	c.Eq(testMCPNotice, text)
	c.True(finish != nil)
	finish(false)
}

func TestMCPNoticeFlushDoesNotWitnessLaterClaim(t *testing.T) {
	c := assert.NewAborting(t)
	source, snapshot := pendingMCPNotice()
	var failures atomic.Int32
	ctx := context.Background()
	w := &mcpNoticeWriter{ctx: ctx, ResponseWriter: &failNoticeFlush{
		ResponseWriter: httptest.NewRecorder(), failures: &failures,
	}}
	// Two results can share a POST. A failed flush of the first must not
	// let an unmarked frame acknowledge the next reservation on that writer.
	marked := []byte(markedNoticeFrame)
	_, finish := source(ctx, toolmeta.MaxNoticeSize)
	c.True(w.attach(finish))
	n, err := w.Write(marked)
	c.NoError(err)
	c.Eq(len(marked), n)
	c.Eq(io.ErrClosedPipe, w.FlushError())
	c.Eq([3]int{1, 0, 1}, snapshot())

	text, finish := source(ctx, toolmeta.MaxNoticeSize)
	c.Eq(testMCPNotice, text)
	c.True(w.attach(finish))
	_, err = w.Write([]byte("event: message\ndata: {\"jsonrpc\":\"2.0\",\"id\":2,\"result\":{}}\n\n"))
	c.NoError(err)
	c.NoError(w.FlushError())
	c.Eq([3]int{2, 0, 1}, snapshot(), "unmarked flush cannot use stale write evidence")
	w.close()
	w.close()
	c.Eq([3]int{2, 0, 2}, snapshot(), "teardown releases the second claim only once")

	retry := &mcpNoticeWriter{ctx: ctx, ResponseWriter: httptest.NewRecorder()}
	text, finish = source(ctx, toolmeta.MaxNoticeSize)
	c.Eq(testMCPNotice, text)
	c.True(retry.attach(finish))
	_, err = retry.Write(marked)
	c.NoError(err)
	c.NoError(retry.FlushError())
	retry.close()
	c.Eq([3]int{3, 1, 2}, snapshot(), "a later marked flush acknowledges once")
}

func TestMCPNoticeBoundaryWaitsForFlush(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(map[bool]string{false: "success", true: "failure"}[fail], func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				a := assert.NewAborting(t)
				c := &Controller{st: childstore.New()}
				const id = "c_mcp"
				c.queueToolNotice(id, inject.KindPins, "pending pin")
				c.queueToolNotice(id, inject.KindContextUsage, "old root")
				var posts mcpBashPosts
				decorate := posts.noticeDecorator(id, c.toolNoticesFor(id), nil)
				var w http.ResponseWriter = httptest.NewRecorder()
				if fail {
					w = &failNoticeFlush{ResponseWriter: w, failures: new(atomic.Int32)}
				}
				posts.serve(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					block := &mcp.TextContent{Text: "ordinary result"}
					result := &mcp.CallToolResult{Content: []mcp.Content{block}}
					decorate(t.Context(), &mcp.CallToolRequest{Extra: &mcp.RequestExtra{Header: r.Header}}, result)
					a.StrContains(block.Text, "old root")
					payload, err := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": 1, "result": result})
					a.NoError(err)
					_, err = w.Write([]byte("data: " + string(payload) + "\n\n"))
					a.NoError(err)
					boundary := make(chan struct{})
					go func() { c.resetContextNotices(id); close(boundary) }()
					synctest.Wait()
					select {
					case <-boundary:
						t.Error("write alone must not let the boundary overtake the flush")
					default:
					}
					err = http.NewResponseController(w).Flush()
					a.Eq(fail, err != nil)
					<-boundary
				}), w, httptest.NewRequest(http.MethodPost, "/", nil), id, time.Now(), true)
				text, finish := c.toolNoticesFor(id)(t.Context(), 2048)
				if finish != nil {
					finish(true)
				}
				a.False(strings.Contains(text, "old root"))
				a.Eq(fail, strings.Contains(text, "pending pin"))
			})
		})
	}
}
