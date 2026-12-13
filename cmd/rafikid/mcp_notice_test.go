// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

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

func TestMCPFaceNoticeAcknowledgesOnlyWrittenChildSuccess(t *testing.T) {
	c := assert.NewAborting(t)
	face, ledger := mcpFaceFixture(t)
	registerMCPChild(t, face.controller(), "u-owner", "c_a")
	registerMCPChild(t, face.controller(), "u-owner", "c_b")
	var mu sync.Mutex
	pending, claimed := true, false
	tries, acks, releases := 0, 0, 0
	const notice = "<rafiki-event source=\"pins\">\nexact pin\n</rafiki-event>"
	face.noticesForChild = func(childID string) toolmeta.NoticeSource {
		if childID != "c_a" {
			return nil
		}
		return func(context.Context, int) (string, func(bool)) {
			mu.Lock()
			defer mu.Unlock()
			tries++
			if !pending || claimed {
				return "", nil
			}
			claimed = true
			return notice, func(ok bool) {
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
	}
	snapshot := func() [3]int { mu.Lock(); defer mu.Unlock(); return [3]int{tries, acks, releases} }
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
			if r.Header.Get("X-Test-Broken-Writer") == "1" {
				w = failNoticeWrite{w}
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
	c.False(strings.Contains(text, notice))
	_, _, msgs = mcpPost(t, mux, sid, "notice-secret-a", `{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"task_drop","arguments":{"handle":"1","reason":""}}}`)
	text, isErr = mcpResultText(t, msgs, 3)
	c.True(isErr)
	c.False(strings.Contains(text, notice))
	c.Eq([3]int{}, snapshot())
	_, _, msgs = mcpPost(t, mux, sid, "notice-secret-a", mcpTaskAddBody, func(r *http.Request) { r.Header.Set("X-Test-Broken-Writer", "1") })
	c.Len(msgs, 0)
	c.Eq([3]int{1, 0, 1}, snapshot(), "failed HTTP write releases the claimed notice")
	_, _, msgs = mcpPost(t, mux, sid, "notice-secret-a", mcpTaskAddBody)
	text, isErr = mcpResultText(t, msgs, 3)
	c.False(isErr)
	c.True(strings.HasSuffix(text, "\n\n"+notice))
	c.Eq(1, strings.Count(text, notice))
	c.Eq([3]int{2, 1, 1}, snapshot())
	_, _, msgs = mcpPost(t, mux, sid, "notice-secret-a", mcpTaskAddBody)
	text, isErr = mcpResultText(t, msgs, 3)
	c.False(isErr)
	c.False(strings.Contains(text, notice))
	c.Eq([3]int{3, 1, 1}, snapshot())
	c.Len(ledgerRows(t, ledger, tasks.ChildLedger("u-owner", "c_a")), 3, "each successful invocation executes once, including the lost response")
}
