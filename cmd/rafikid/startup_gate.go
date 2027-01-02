// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"slices"
	"time"

	"connectrpc.com/connect"

	"go.graveland.dev/rafiki/pkg/executorinstall"
	"go.graveland.dev/rafiki/pkg/executors"
	"go.graveland.dev/rafiki/pkg/paths"
)

const (
	// defaultExecutorStartupWait covers the executor's longest redial delay
	// (execpool's 30s backoff ceiling) plus its 10s upgrade deadline.
	defaultExecutorStartupWait = 40 * time.Second

	// executorSeenSlack is how far behind the most recently seen executor
	// another may be and still count as connected at the same moment. A live
	// executor is touched every 30s by the pool's health loop.
	executorSeenSlack = 90 * time.Second

	// executorSeenMaxAge bounds how old a last-seen time may be at startup.
	// Without it, a machine that is the only executor and has been off for a
	// week is its own most recent sighting and delays every start.
	executorSeenMaxAge = 10 * time.Minute

	executorWaitPoll = 100 * time.Millisecond
)

// startupGate holds client-facing control calls between the moment the ports
// open and the moment the daemon is usable: its children are loaded and the
// executors that were connected before the restart are back.
//
// The ports cannot simply stay closed until then. Remote executors arrive on
// the same TLS listener clients use, so closing it would make the daemon wait
// for connections it refuses.
//
// A nil gate is open, for a face built without a startup sequence.
type startupGate struct {
	ready chan struct{}
	// stop is the daemon's lifetime. A held call must not outlive it:
	// http.Server.Shutdown waits for active requests without cancelling them.
	stop <-chan struct{}
}

func newStartupGate(ctx context.Context) *startupGate {
	return &startupGate{ready: make(chan struct{}), stop: ctx.Done()}
}

// open releases every held call. Called exactly once.
func (g *startupGate) open() { close(g.ready) }

func (g *startupGate) isOpen() bool {
	if g == nil {
		return true
	}
	select {
	case <-g.ready:
		return true
	default:
		return false
	}
}

// wait blocks until the gate opens, the caller gives up, or the daemon stops.
func (g *startupGate) wait(ctx context.Context) error {
	if g.isOpen() {
		return nil
	}
	select {
	case <-g.ready:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-g.stop:
		return connect.NewError(connect.CodeUnavailable, errors.New("the daemon is shutting down"))
	}
}

func (g *startupGate) WrapUnary(next connect.UnaryFunc) connect.UnaryFunc {
	return func(ctx context.Context, req connect.AnyRequest) (connect.AnyResponse, error) {
		if err := g.wait(ctx); err != nil {
			return nil, err
		}
		return next(ctx, req)
	}
}

func (g *startupGate) WrapStreamingClient(next connect.StreamingClientFunc) connect.StreamingClientFunc {
	return next
}

func (g *startupGate) WrapStreamingHandler(next connect.StreamingHandlerFunc) connect.StreamingHandlerFunc {
	return func(ctx context.Context, conn connect.StreamingHandlerConn) error {
		if err := g.wait(ctx); err != nil {
			return err
		}
		return next(ctx, conn)
	}
}

// serveHealthz answers a readiness probe. It refuses rather than waits, so a
// probe with a short timeout reads "not ready" instead of "not answering".
func (g *startupGate) serveHealthz(w http.ResponseWriter, _ *http.Request) {
	if !g.isOpen() {
		http.Error(w, "starting: waiting for executors to reconnect", http.StatusServiceUnavailable)
		return
	}
	_, _ = w.Write([]byte("ok"))
}

// executorStartupWait is the limit on waiting for executors at startup.
// RAFIKI_EXECUTOR_STARTUP_WAIT overrides it with a Go duration; 0 disables the
// wait, and an invalid or negative value keeps the default.
func executorStartupWait() time.Duration {
	v := paths.Get(paths.ExecutorStartupWait)
	if v == "" {
		return defaultExecutorStartupWait
	}
	d, err := time.ParseDuration(v)
	if err != nil || d < 0 {
		slog.Warn("invalid executor startup wait; using the default",
			"env", paths.ExecutorStartupWait, "value", v, "default", defaultExecutorStartupWait)
		return defaultExecutorStartupWait
	}
	return d
}

// expectedExecutors picks the executors that were still connected when the
// previous daemon stopped, as id -> machine name. No row records that moment,
// so it is read from last-seen times: enabled rows seen within
// executorSeenSlack of the newest sighting, and within executorSeenMaxAge of
// now.
//
// skip names executors that do not reconnect by themselves.
func expectedExecutors(rows []executors.Executor, skip map[string]bool, now time.Time) map[string]string {
	eligible := func(e executors.Executor) bool {
		return e.Enabled && !e.LastSeenAt.IsZero() && !skip[e.ID]
	}
	var newest time.Time
	for _, e := range rows {
		if eligible(e) && e.LastSeenAt.After(newest) {
			newest = e.LastSeenAt
		}
	}
	cutoff := newest.Add(-executorSeenSlack)
	if oldest := now.Add(-executorSeenMaxAge); oldest.After(cutoff) {
		cutoff = oldest
	}
	out := map[string]string{}
	for _, e := range rows {
		if eligible(e) && !e.LastSeenAt.Before(cutoff) {
			out[e.ID] = e.Labels["machine"]
		}
	}
	return out
}

// loadExpectedExecutors must be called before any executor listener opens: a
// reconnect updates last_seen_at, which moves the newest sighting to now and
// would exclude every executor that has not reconnected yet.
//
// A failed read means no wait. The wait is a convenience for clients, never a
// reason to delay a daemon whose database is unwell.
func loadExpectedExecutors(ctx context.Context, store executors.Store, installs executorinstall.Store) map[string]string {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	rows, err := store.List(ctx)
	if err != nil {
		slog.Warn("could not list executors; not waiting for any to reconnect", "error", err)
		return nil
	}
	// An ssh-tunnelled executor is started by the daemon on its next use, so
	// nothing would bring it back during the wait.
	skip := map[string]bool{}
	if installs != nil {
		recipes, err := installs.ListLiveAll(ctx)
		if err != nil {
			slog.Warn("could not list installed executors; not waiting for any to reconnect", "error", err)
			return nil
		}
		for _, r := range recipes {
			if r.EffectiveMode() == executorinstall.ModeTunnel {
				skip[r.ExecutorID] = true
			}
		}
	}
	return expectedExecutors(rows, skip, time.Now())
}

// awaitExecutors blocks until every expected executor has been seen connected,
// limit passes, or ctx ends. It returns the ones that never appeared.
//
// An executor counts once seen, even if it leaves again: the wait is for the
// reconnect after a restart, and one that keeps dropping must not use up the
// whole limit.
func awaitExecutors(ctx context.Context, expected map[string]string, limit time.Duration, live func() []string) map[string]string {
	missing := maps.Clone(expected)
	timer := time.NewTimer(limit)
	defer timer.Stop()
	tick := time.NewTicker(executorWaitPoll)
	defer tick.Stop()
	for {
		for _, id := range live() {
			delete(missing, id)
		}
		if len(missing) == 0 {
			return nil
		}
		select {
		case <-tick.C:
		case <-timer.C:
			return missing
		case <-ctx.Done():
			return missing
		}
	}
}

// openWhenExecutorsReturn opens g once the expected executors are back or the
// limit passes. With nothing to wait for it opens before returning. Otherwise
// it waits on its own goroutine, because the caller still has to open the TLS
// listener those executors arrive on. beforeOpen runs in between: after the
// wait, while control calls are still held.
func openWhenExecutorsReturn(ctx context.Context, g *startupGate, expected map[string]string, limit time.Duration, live func() []string, beforeOpen func()) {
	if len(expected) == 0 || limit <= 0 {
		beforeOpen()
		g.open()
		return
	}
	slog.Info("waiting for executors to reconnect before answering control calls",
		"executors", executorNames(expected), "limit", limit)
	started := time.Now()
	go func() {
		missing := awaitExecutors(ctx, expected, limit, live)
		if ctx.Err() != nil {
			return
		}
		waited := time.Since(started).Round(time.Millisecond)
		if len(missing) > 0 {
			slog.Warn("executors did not reconnect in time; answering control calls without them",
				"missing", executorNames(missing), "waited", waited)
		} else {
			slog.Info("executors reconnected; answering control calls", "waited", waited)
		}
		beforeOpen()
		g.open()
	}()
}

func executorNames(m map[string]string) []string {
	out := make([]string, 0, len(m))
	for id, name := range m {
		if name == "" {
			out = append(out, id)
			continue
		}
		out = append(out, fmt.Sprintf("%s (%s)", name, id))
	}
	slices.Sort(out)
	return out
}
