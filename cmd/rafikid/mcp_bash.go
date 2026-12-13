// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"go.graveland.dev/rafiki/pkg/execpool"
	"go.graveland.dev/rafiki/pkg/fundi/tools"
	"go.graveland.dev/rafiki/pkg/inject"
)

// secretsBashBlueprint wraps one of the face's bash blueprints so the tool it
// materializes carries the `secrets` argument.
//
// The face's Bash does not go through tools.executorProxy: it is a daemon-side
// translator that calls the executor's own bash itself (claude_shaped.go), so
// the proxy's secrets handling never sees it. Wrapping the BLUEPRINT rather
// than the materialized tool keeps the decorator inside the per-call `executor`
// wrapper tools.BindToExecutor adds, which is what lets the resolver see the
// executor the call named.
//
// A child with no resolver (no executor binding, so no bash either) gets the
// inner tool unchanged: a schema property that can only fail is worse than an
// absent one.
type secretsBashBlueprint struct {
	tools.Tool
}

func (b secretsBashBlueprint) Materialize(opts tools.ToolOpts) (tools.Tool, error) {
	m, ok := b.Tool.(tools.Materializer)
	if !ok {
		return b.Tool, nil
	}
	inner, err := m.Materialize(opts)
	if err != nil || inner == nil || opts.Secrets == nil {
		return inner, err
	}
	return tools.WithSecrets(inner, opts.Secrets), nil
}

const (
	mcpBashPromoteBudget    = 50 * time.Second
	mcpBashProgressInterval = 15 * time.Second
	mcpBashPostHeader       = "X-Rafiki-Internal-Mcp-Post"
)

type mcpBashPost struct {
	ctx     context.Context
	arrived time.Time
	childID string
	notices *mcpNoticeWriter
}

type mcpBashPosts struct {
	seq   atomic.Uint64
	posts sync.Map // server-assigned key -> mcpBashPost
}

// The SDK uses a session context for RPCs. RequestExtra carries the HTTP
// headers but not the POST context, so correlate the two at the face. The
// key is overwritten after auth and session ownership checks, never accepted
// from the client. Keep the entry only while the SDK serves the POST.
func (p *mcpBashPosts) serve(sdk http.Handler, w http.ResponseWriter, r *http.Request, childID string, arrived time.Time, trackNotices bool) {
	key := strconv.FormatUint(p.seq.Add(1), 10)
	r = r.Clone(r.Context())
	r.Header.Set(mcpBashPostHeader, key)
	post := mcpBashPost{ctx: r.Context(), arrived: arrived, childID: childID}
	if trackNotices {
		post.notices = &mcpNoticeWriter{ResponseWriter: w, ctx: post.ctx}
		w = post.notices
		defer post.notices.close()
	}
	p.posts.Store(key, post)
	defer p.posts.Delete(key)
	sdk.ServeHTTP(w, r)
}

func (p *mcpBashPosts) middleware(childID string, interval time.Duration, lost func(childID, handle, text string)) mcp.Middleware {
	return func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			call, ok := req.(*mcp.CallToolRequest)
			if !ok || call.Extra == nil {
				return next(ctx, method, req)
			}
			// Bash is moved to a background job after the promote budget;
			// pymodule_run only gets progress and disconnect cancellation, since
			// a run holds state (a repo checkout's flock) that a job would not.
			name := call.Params.Name
			promotes := name == "Bash"
			if !promotes && name != mcpPyModuleRunToolName {
				return next(ctx, method, req)
			}
			v, ok := p.posts.Load(call.Extra.Header.Get(mcpBashPostHeader))
			if !ok || v.(mcpBashPost).childID != childID {
				// The POST may have gone away before the SDK dispatched the call.
				// Do not start a command we can no longer cancel on disconnect.
				return nil, context.Canceled
			}
			post := v.(mcpBashPost)
			ctx, cancel := context.WithCancel(ctx)
			defer cancel()
			stop := context.AfterFunc(post.ctx, cancel)
			defer stop()
			if err := post.ctx.Err(); err != nil {
				return nil, err
			}
			var handle, text string
			if promotes {
				ctx = execpool.WithPromoteDeadline(ctx, post.arrived.Add(mcpBashPromoteBudget))
				ctx = execpool.WithPromotedJobObserver(ctx, func(h, s string) { handle, text = h, s })
			}
			if token := call.Params.GetProgressToken(); token != nil {
				go mcpProgress(ctx, call.Session, token, interval, "Waiting for "+name)
			}
			result, err := next(ctx, method, req)
			if handle != "" && (ctx.Err() != nil || post.ctx.Err() != nil) {
				lost(childID, handle, text)
			}
			return result, err
		}
	}
}

// mcpProgress sends a progress notification on token every interval until ctx
// ends, so a client's request timeout is reset while a long call is waiting.
func mcpProgress(ctx context.Context, session *mcp.ServerSession, token any, interval time.Duration, message string) {
	start := time.Now()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			if ctx.Err() != nil {
				return
			}
			if err := session.NotifyProgress(ctx, &mcp.ProgressNotificationParams{
				ProgressToken: token,
				Progress:      now.Sub(start).Seconds(),
				Message:       message,
			}); err != nil {
				return
			}
		}
	}
}

func (c *Controller) noteMCPLostBashHandoff(childID, handle, text string) {
	if c.jobDeliverable(childID) {
		c.evbuf.Push(childID, string(inject.KindJobHandoff), handle, text)
	}
}
